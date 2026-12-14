//! The composition side: drain the held pool, simulate, and build the rich
//! Sync block; then carry out what became of it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use alloy_consensus::Header;
use alloy_eips::Encodable2718;
use alloy_primitives::{Address, B256, Bytes, TxHash, U256};
use async_trait::async_trait;
use eez_driver::L1BlockRef;
use eez_evm::EezEvmConfig;
use eez_l1::BundleTarget;
use reth_primitives_traits::{AlloyBlockHeader, SealedHeader};
use reth_storage_api::{BlockReader, StateProviderFactory, TransactionsProvider};
use tracing::{Level, event};

use super::budget::{
    BatchBudget, BlockGasFit, PostBatchGasBudget, block_gas_fit, declared_gas_limit,
    gas_limit_violation,
};
use super::nonces::{partition_stale, source_nonces_in_state};
use super::post_batch::merged_outbound_entry;
use super::{
    CandidateOutcome, Composer, CrossChainWiring, RichSyncBlock, SlotTarget, SyncDrain, SyncTicket,
};
use crate::disposition::{BatchDisposition, BatchTx};
use crate::held_pool::{HeldPool, HeldTx};
use crate::in_flight::{
    MAX_BUNDLE_ATTEMPTS, SettlementFailureSource, dispose, recover_prover_failure,
    recover_settlement_failure,
};
use crate::ingress::Direction;
use crate::local::{
    BuildError, BuiltSyncBlock, InboundL2TargetSession, L1ParentError, L1SlotState,
    L1TargetSession,
    build::{SyncBlockState, truncated_hex},
    build_sync_block, sync_block_candidates,
};
use crate::optimistic::AttemptCharge;
use crate::prover_retry::partition_retryable;
use crate::rollup::RollupPool;

/// The composition side of the cut: each rollup's held pool, the slot-scoped
/// simulation of its drained txs, and the rich Sync block they build. The
/// [`Batcher`](super::Batcher) drives it through [`Composer`].
pub struct LocalComposer<L2> {
    /// Per-rollup held txs keyed by rollup ID.
    rollups: HashMap<u64, RollupPool<L2>>,
    /// EVM config for the Sync block and its execution contexts.
    evm_config: EezEvmConfig,
    /// Cross-chain clients and execution context, guaranteed by the
    /// `eez-composer` entrypoint.
    cross_chain: CrossChainWiring,
    /// Each rollup's rich Sync block awaiting its outcome.
    candidates: Mutex<HashMap<u64, Candidate>>,
}

/// A rich Sync block's txs, and the slot they were composed for, until the
/// batcher says what became of the block.
struct Candidate {
    parent: SealedHeader<Header>,
    timestamp: u64,
    l1_parent: L1BlockRef,
    target: BundleTarget,
    survivors: Vec<HeldTx>,
}

/// A rich Sync block and the bodies of the txs it carries.
type Composed = (RichSyncBlock, Vec<HeldTx>);

/// What [`LocalComposer::requeue_in_flight`] returned to the pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InFlightRequeued {
    /// Txs of the rich Sync block that awaited its outcome.
    pub candidate_txs: usize,
    /// Batches whose txs were in flight.
    pub batches: usize,
    /// Txs of those batches whose nonces were still reserved.
    pub batch_txs: usize,
    /// Txs of those batches already released, kept only in case an L1 reorg
    /// returned them; dropped, since their nonces are spent.
    pub spent: usize,
}

impl<L2> LocalComposer<L2> {
    /// Constructs the composer. Synchronous — does no I/O.
    pub fn new(
        rollups: HashMap<u64, RollupPool<L2>>,
        evm_config: EezEvmConfig,
        cross_chain: CrossChainWiring,
    ) -> Self {
        Self {
            rollups,
            evm_config,
            cross_chain,
            candidates: Mutex::new(HashMap::new()),
        }
    }
}

impl<L2> std::fmt::Debug for LocalComposer<L2> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalComposer")
            .field("rollup_ids", &self.rollups.keys().collect::<Vec<_>>())
            .field("cross_chain", &self.cross_chain)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<L2> Composer for LocalComposer<L2>
where
    L2: BlockReader<Header = alloy_consensus::Header>
        + StateProviderFactory
        + Send
        + Sync
        + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    async fn compose_sync(&self, ticket: SyncTicket) -> Result<SyncDrain, String> {
        self.drain_and_compose(ticket).await
    }

    async fn candidate_outcome(
        &self,
        rollup_id: u64,
        outcome: CandidateOutcome,
    ) -> Result<Option<RichSyncBlock>, String> {
        let (rollup, candidate) = self.take_candidate(rollup_id, &outcome)?;
        match self.settle(rollup_id, rollup, candidate, outcome) {
            Some((rest, budget)) => Box::pin(self.recompose(rollup_id, rollup, rest, budget)).await,
            None => Ok(None),
        }
    }

    fn dispose(&self, rollup_id: u64, dispositions: Vec<BatchDisposition>) {
        match self.rollups.get(&rollup_id) {
            Some(rollup) => dispose(
                rollup_id,
                &rollup.held_pool,
                &rollup.in_flight,
                dispositions,
            ),
            None => unknown_rollup(rollup_id, "dispose"),
        }
    }

    fn refuse(&self, rollup_id: u64, hashes: Vec<TxHash>, height: u64) {
        match self.rollups.get(&rollup_id) {
            Some(rollup) => rollup.held_pool.refuse(hashes, height),
            None => unknown_rollup(rollup_id, "refuse"),
        }
    }
}

fn unknown_rollup(rollup_id: u64, call: &'static str) {
    event!(
        name: "eez.composer.unknown_rollup",
        Level::ERROR,
        rollup_id,
        call,
        "the composer holds no pool for this rollup",
    );
}

/// Evicts the nonce-chain suffix of `poison`, a culprit the prover named,
/// from `survivors` and from `pool`; returns the other survivors.
fn evict_culprit(
    rollup_id: u64,
    pool: &HeldPool,
    survivors: Vec<HeldTx>,
    poison: &HeldTx,
) -> Vec<HeldTx> {
    let (retry, evicted) = partition_retryable(survivors, poison);
    for in_flight in &evicted {
        event!(
            name: "eez.composer.prover.poison_in_flight_evicted",
            Level::ERROR,
            rollup_id,
            tx_hash = %in_flight.hash,
            sender = %in_flight.sender,
            direction = ?in_flight.direction,
            nonce = in_flight.nonce,
            gap_at = poison.nonce,
            "transaction belongs to a prover-attributed nonce-chain suffix; evicting for liveness",
        );
    }
    for queued in pool.evict_chain_at_or_above(poison.sender, poison.direction, poison.nonce) {
        event!(
            name: "eez.composer.prover.poison_queued_evicted",
            Level::ERROR,
            rollup_id,
            tx_hash = %queued.hash,
            sender = %queued.sender,
            direction = ?queued.direction,
            nonce = queued.nonce,
            gap_at = poison.nonce,
            "queued transaction depends on a prover-attributed nonce; evicting suffix for liveness",
        );
    }
    retry
}

/// Count one opaque settlement failure for every tx of a rejected candidate.
fn charge_opaque_rejection(pool: &HeldPool, rollup_id: u64, txs: Vec<HeldTx>) {
    let recovery = recover_settlement_failure(
        pool,
        rollup_id,
        txs,
        SettlementFailureSource::Prover,
        AttemptCharge::Settlement,
    );
    event!(
        name: "eez.composer.prover.failure_recovered",
        Level::WARN,
        rollup_id,
        requeued = recovery.requeued,
        evicted = recovery.evicted,
        "opaque prover failure recovered with bounded transaction eviction",
    );
}

/// Target sessions for one composition, keyed by the rollup they execute on.
type SlotSessions =
    HashMap<eez_protocol::RollupId, Box<dyn eez_protocol::TargetExecutionSession + Send>>;

/// A one-entry [`SlotSessions`] — every drain composition seeds exactly one
/// target chain.
fn seed_session(
    rollup_id: eez_protocol::RollupId,
    session: impl eez_protocol::TargetExecutionSession + 'static,
) -> SlotSessions {
    HashMap::from([(
        rollup_id,
        Box::new(session) as Box<dyn eez_protocol::TargetExecutionSession + Send>,
    )])
}

/// Compose one source tx over caller-owned, slot-scoped execution contexts.
///
/// The sessions come back with the composition: the caller commits their
/// effects on accept and drops them on eviction.
///
/// Third element is the probed target gas: the call runs again inside
/// `postAndVerifyBatch`, so the budget charges for it.
/// # Errors
///
/// Source-side executor failures and composition/finalize failures, classified
/// by the drain as poison, state-dependent, or transient. A source simulation
/// that merely reverts is not an error here — it finalizes to an empty
/// composition, classified downstream.
// Preserve the protocol crate's structured public error type.
#[allow(clippy::result_large_err)]
#[tracing::instrument(skip_all, fields(tx_len = raw_tx.len(), %entry_rollup_id))]
fn compose_crosschain(
    cc: &CrossChainWiring,
    entry_rollup_id: eez_protocol::RollupId,
    entry_client: &crate::local::LocalChainClient,
    raw_tx: &[u8],
    sessions: SlotSessions,
    source_state: &mut crate::local::sim::SimState,
    source_env: &reth_evm::EvmEnvFor<EezEvmConfig>,
) -> eez_protocol::ComposerResult<(eez_protocol::Composition, SlotSessions, u64)> {
    use eez_protocol::ChainClient as _;
    use eez_protocol::composition::Rollup;

    // Overlay snapshots are transaction-local. Clear every participating
    // client so an unbalanced stack cannot affect this composition.
    entry_client.reset_composition_state();
    for (client, _) in cc.rollups.values() {
        client.reset_composition_state();
    }

    tracing::info!(
        name: "composer.simulate.start",
        %entry_rollup_id,
        tx_len = raw_tx.len(),
        rollup_count = cc.rollups.len(),
        "starting composition pipeline"
    );

    let seeded: Vec<eez_protocol::RollupId> = sessions.keys().copied().collect();

    // Assemble registered clients and configs; the seeded sessions replace the
    // lazy ones for the rollups this direction dispatches to.
    let mut rollups: HashMap<eez_protocol::RollupId, Rollup> =
        HashMap::with_capacity(cc.rollups.len());
    for (rollup_id, (client, config)) in &cc.rollups {
        rollups.insert(
            *rollup_id,
            Rollup {
                client: Arc::clone(client),
                session: None,
                config: config.clone(),
            },
        );
    }

    let mut builder =
        eez_protocol::CompositionBuilder::new(entry_rollup_id, rollups).with_sessions(sessions);
    entry_client
        .simulate_source_tx_on(raw_tx.to_vec(), &mut builder, source_state, source_env)
        .map_err(eez_protocol::CompositionError::from)?;
    let recorded_count = builder.recorded_count();
    let target_gas = builder.recorded_gas_used();
    // Reclaimed before `finalize` consumes the builder — the accepted effects
    // live in the sessions, not in the composition.
    let sessions = builder.take_sessions();

    // A session on a rollup nobody seeded means the dispatch opened a lazy one
    // and ran UNCHAINED — off this slot's states (invariant 6/8). Entry-chain
    // sessions are legitimate: overlay re-entry opens them there.
    if let Some(unseeded) = sessions
        .keys()
        .find(|id| **id != entry_rollup_id && !seeded.contains(id))
    {
        // Unavailable ⇒ classified TRANSIENT: a wiring gap is not the tx's
        // fault, so the slot aborts and re-queues rather than evicting.
        return Err(eez_protocol::ExecutorError::Unavailable(format!(
            "composition dispatched to rollup {unseeded}, which has no slot session; \
                 it would execute unchained against chain state instead of this slot's state"
        ))
        .into());
    }

    let composition = builder.finalize()?;

    tracing::info!(
        name: "composer.simulate.complete",
        target_count = composition.targets.len(),
        recorded = recorded_count,
        target_gas,
        "composition complete"
    );

    Ok((composition, sessions, target_gas))
}

/// The refused pair's numbers, for the block-gas cut event.
#[derive(Debug, Clone, Copy)]
struct BlockGasCut {
    gas_used: u64,
    declared: u64,
}

/// The budget that ran out first and ended the drain.
#[derive(Debug, Clone, Copy)]
enum BudgetCut {
    /// The postBatch gas budget; the refused tx's projected cost, for the cut
    /// event.
    PostBatchGas { rejected_cost: u64 },
    /// The L2 block's gas, not the postBatch's.
    BlockGas(BlockGasCut),
    /// The blob byte budget.
    Blob,
}

/// How the cross-chain drain ended. The first refusal or failure ends it, so
/// at most one of a cut or a transient abort can happen.
enum DrainEnd {
    /// No cut or transient abort ended the drain early.
    Complete,
    /// A budget cut: `rest` is the tx that did not fit plus everything after
    /// it, owed back to the pool unpenalized.
    Cut {
        cut: BudgetCut,
        rest: Vec<(usize, HeldTx)>,
    },
    /// A transient failure aborts the slot: `rest` is the failing tx plus the
    /// unprocessed remainder of both phases, re-queued with the survivors.
    Transient {
        error: String,
        rest: Vec<(usize, HeldTx)>,
    },
}

/// Classify a [`compose_crosschain`] failure. `true` = DETERMINISTIC:
/// the composition is structurally invalid for this tx (no cross-chain
/// call / revert / bad encoding), so the tx is poison and must be
/// evicted before it can enter — and perpetually drop — a bundle.
/// `false` = STATE-DEPENDENT OR TRANSIENT, which a retry may clear. The drain
/// handles insufficient funds separately; other non-poison errors abort the
/// slot and re-queue. Capacity is deferred before this classification when an
/// accepted prefix exists; in an empty block it means the group cannot fit.
fn sim_error_is_poison(err: &eez_protocol::ComposerError) -> bool {
    use eez_protocol::{ComposerError, ExecutorError};
    match err {
        // Protocol failures = the composition itself is invalid
        // (EmptyCalls, broken chaining, unknown target, bad encoding) —
        // deterministic for this tx.
        ComposerError::Protocol(_) => true,
        // Executor failures: poison EXCEPT the clearly-transient ones.
        ComposerError::Executor(ee) => !matches!(
            ee,
            ExecutorError::Unavailable(_)
                | ExecutorError::Provider(_)
                | ExecutorError::Missing(_)
                | ExecutorError::InsufficientFunds { .. }
        ),
        // Lifecycle / internal (misconfigured, lock poisoned, double
        // register) — not the tx's fault → retry, don't evict.
        _ => false,
    }
}

fn sim_error_is_insufficient_funds(err: &eez_protocol::ComposerError) -> bool {
    use eez_protocol::{ComposerError, ExecutorError};
    matches!(
        err,
        ComposerError::Executor(error)
            if matches!(error, ExecutorError::InsufficientFunds { .. })
    )
}

/// L1-confirmed escrow (`rollups(rid).etherBalance`) an outbound withdrawal draws
/// down. `None` on any read failure, so the caller skips this early rejection;
/// the on-chain escrow check remains authoritative.
async fn read_rollup_escrow(
    provider: &alloy_provider::RootProvider,
    registry: Address,
    rid: u64,
) -> Option<U256> {
    crate::rollup::read_registered_rollup(provider, registry, rid)
        .await
        .ok()
        .map(|rollup| rollup.etherBalance)
}

fn poison_gap_for(gaps: &[(Address, Direction, u64)], tx: &HeldTx) -> Option<u64> {
    gaps.iter()
        .filter(|(sender, direction, nonce)| {
            tx.sender == *sender && tx.direction == *direction && tx.nonce > *nonce
        })
        .map(|(_, _, nonce)| *nonce)
        .min()
}

fn push_poison_root(
    poison: &mut Vec<HeldTx>,
    poison_gaps: &mut Vec<(Address, Direction, u64)>,
    tx: HeldTx,
) {
    let gap = (tx.sender, tx.direction, tx.nonce);
    if !poison_gaps.contains(&gap) {
        poison_gaps.push(gap);
    }
    poison.push(tx);
}

fn evict_gas_limit_violation(
    rollup_id: u64,
    tx_idx: usize,
    tx: HeldTx,
    declared: u64,
    cap: u64,
    poison: &mut Vec<HeldTx>,
    poison_gaps: &mut Vec<(Address, Direction, u64)>,
) {
    event!(
        name: "eez.composer.cc_compose.tx_gas_unfittable",
        Level::WARN,
        rollup_id,
        tx_idx,
        tx_hash = %tx.hash,
        direction = ?tx.direction,
        user_declared = declared,
        user_gas_limit_cap = cap,
        "user transaction exceeds the source chain's active per-transaction gas cap; evicting (resubmit with a lower gas limit)",
    );
    push_poison_root(poison, poison_gaps, tx);
}

fn push_deferred_root(
    deferred: &mut Vec<(usize, HeldTx)>,
    deferred_gaps: &mut Vec<(Address, Direction, u64)>,
    idx: usize,
    tx: HeldTx,
) {
    let gap = (tx.sender, tx.direction, tx.nonce);
    if !deferred_gaps.contains(&gap) {
        deferred_gaps.push(gap);
    }
    deferred.push((idx, tx));
}

/// Count one failed inclusion attempt at the point where the actual root is
/// classified as underfunded. Its untried nonce suffix never calls this helper.
fn advance_funding_retry(rollup_id: u64, mut tx: HeldTx) -> (HeldTx, bool) {
    tx.attempts = tx.attempts.saturating_add(1);
    let exhausted = tx.attempts >= MAX_BUNDLE_ATTEMPTS;
    if exhausted {
        event!(
            name: "eez.composer.cc_compose.funding_retry_exhausted",
            Level::ERROR,
            rollup_id,
            tx_hash = %tx.hash,
            sender = %tx.sender,
            nonce = tx.nonce,
            attempts = tx.attempts,
            "underfunded outbound tx exhausted MAX_BUNDLE_ATTEMPTS; evicting its nonce chain (resubmit after funding)",
        );
    } else {
        event!(
            name: "eez.composer.cc_compose.funding_retry",
            Level::INFO,
            rollup_id,
            tx_hash = %tx.hash,
            sender = %tx.sender,
            nonce = tx.nonce,
            attempts = tx.attempts,
            "temporarily underfunded outbound tx re-queued for a later slot",
        );
    }
    (tx, exhausted)
}

/// Drop the drain indices, restoring the pool's FIFO order. The drain composes
/// in two direction phases, so a re-queue must be re-sorted or it would hand
/// the pool back a permutation of what it dealt out.
fn restore_pool_order(mut txs: Vec<(usize, HeldTx)>) -> Vec<HeldTx> {
    txs.sort_by_key(|(idx, _)| *idx);
    txs.into_iter().map(|(_, tx)| tx).collect()
}

/// Everything a transient abort still owes the pool: the failing transaction
/// (absent when it was evicted as poison first), the rest of the current phase,
/// and the whole untouched other phase.
fn abort_rest(
    failing: Option<(usize, HeldTx)>,
    rest_of_phase: &mut impl Iterator<Item = (usize, HeldTx)>,
    other_phase: Vec<(usize, HeldTx)>,
) -> Vec<(usize, HeldTx)> {
    let mut rest: Vec<(usize, HeldTx)> = failing.into_iter().collect();
    rest.extend(rest_of_phase);
    rest.extend(other_phase);
    rest
}

/// Back to the pool front in FIFO order, no attempt counted: nothing failed.
/// One above a nonce evicted this drain is dropped; it can never land.
fn requeue_unprocessed(
    pool: &HeldPool,
    rollup_id: u64,
    poison_gaps: &[(Address, Direction, u64)],
    txs: Vec<(usize, HeldTx)>,
) {
    let mut requeue = restore_pool_order(txs);
    let mut cascade_evicted = Vec::new();
    requeue.retain(|tx| {
        let Some(gap_at) = poison_gap_for(poison_gaps, tx) else {
            return true;
        };
        event!(
            name: "eez.composer.cc_compose.poison_chain_evicted",
            Level::WARN,
            rollup_id,
            tx_hash = %tx.hash,
            sender = %tx.sender,
            nonce = tx.nonce,
            gap_at,
            "same-sender unprocessed tx above an evicted poison nonce; evicted instead of re-queued (resubmit in order)",
        );
        cascade_evicted.push(tx.clone());
        false
    });
    pool.release_in_flight_batch(&cascade_evicted);
    pool.push_front_batch(requeue);
}

/// Append `txs` to the Sync block under construction, stopping at the first one
/// that will not land. `Some((position, why))` means the block is half-extended
/// and must be reopened on the accepted list. `why` carries its class, so the
/// caller can tell a rejected tx from an unreachable backing store.
/// Append `txs` to the block and execute them. `Ok` carries their logs, so the
/// caller can check what a tx actually did against what it composed.
fn append_and_execute(
    prefix: &mut SyncBlockState,
    txs: &[eez_protocol::system_tx::PlannedTransaction],
    encoded: &mut Vec<Bytes>,
) -> Result<Vec<alloy_primitives::Log>, (usize, BuildError)> {
    let mut logs = Vec::new();
    for (at, plan) in txs.iter().enumerate() {
        let tx = prefix
            .materialize(plan)
            .map_err(|msg| (at, BuildError::ExecuteTx { idx: at, msg }))?;
        match prefix.execute_tx(&tx) {
            Ok(outcome) if outcome.success => logs.extend(outcome.logs),
            Ok(outcome) => {
                return Err((
                    at,
                    BuildError::ExecuteTx {
                        idx: at,
                        msg: format!("reverted: {}", truncated_hex(&outcome.output)),
                    },
                ));
            }
            Err(e) => return Err((at, e)),
        }
        encoded.push(tx);
    }
    Ok(logs)
}

/// Take the L1 session's accumulated effects for commit into the slot's state.
/// The payload shape is pinned by `L1TargetSession::checkpoint`: a boxed
/// `Cache` and nothing else.
fn take_l1_cache(
    sessions: &mut SlotSessions,
    l1_rollup_id: eez_protocol::RollupId,
) -> Result<evm2::evm::Cache, String> {
    let mut session = sessions
        .remove(&l1_rollup_id)
        .ok_or_else(|| format!("composition returned no session for L1 rollup {l1_rollup_id}"))?;
    let snapshot = session
        .checkpoint()
        .map_err(|e| format!("L1 session checkpoint: {e}"))?;
    snapshot
        .downcast::<evm2::evm::Cache>()
        .map(|cache| *cache)
        .map_err(|_e| "L1 session checkpoint payload is not a Cache".to_owned())
}

impl<L2> LocalComposer<L2>
where
    L2: BlockReader<Header = alloy_consensus::Header>
        + StateProviderFactory
        + Send
        + Sync
        + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    /// Steady Sync slot: drain the held pool and compose its transactions
    /// into a rich Sync block, re-queueing the drain if composition fails
    /// before classifying it. Nothing is drained unless this composer's L1
    /// node holds the ticket's L1 parent as its best block when the drain
    /// starts.
    /// A rich Sync block still awaiting its outcome goes back to the pool
    /// first.
    async fn drain_and_compose(&self, ticket: SyncTicket) -> Result<SyncDrain, String> {
        let SyncTicket {
            rollup_id,
            parent,
            timestamp,
            l1_parent,
            target,
            budget,
            cursor,
        } = ticket;
        let rollup = self
            .rollups
            .get(&rollup_id)
            .ok_or_else(|| format!("unknown rollup_id {rollup_id} in compose_sync"))?;
        let pool = rollup.held_pool.as_ref();
        self.release_unanswered(rollup_id, pool);
        let parent_number = parent.number();
        let pool_len_before = pool.len();
        // Only a drain composes against L1, so an empty pool pins nothing.
        let l1_state = if pool_len_before == 0 {
            None
        } else {
            self.pin_l1_parent(rollup_id, l1_parent)
        };
        // Caps how many held transactions one bundle attempts and therefore how
        // many an atomic-relay drop re-queues. L1 block gas remains the hard
        // protocol constraint, so deployments may need a lower cap.
        let drained = match l1_state {
            Some(_) => pool.pop_n(budget.max_user_txs),
            None => Vec::new(),
        };
        // An empty drain composes nothing, and the batcher posts a minimal
        // postBatch whose leading immediate entry advances L1's stored root to
        // the empty Sync block's final state root, so L1's view keeps pace with
        // L2.
        let drained_count = drained.len();
        // Per-slot drain visibility (pool depth vs how many txs this bundle
        // took).
        event!(
            name: "eez.composer.sync_slot.drain",
            Level::INFO,
            event_name = "eez.composer.sync_slot.drain",
            rollup_id,
            cursor,
            parent_number,
            l1_parent.number = l1_parent.number,
            l1_parent.hash = %l1_parent.hash,
            pool_len_before,
            drained_count,
            "drained held pool at Sync slot",
        );
        let Some(l1_state) = l1_state else {
            return Ok(SyncDrain {
                drained: 0,
                block: None,
            });
        };

        // Process held transactions through direction-specific nonce preflight
        // and simulation. The cross-chain path computes per-effect roots and
        // stitches state updates so their final endpoint equals the locally
        // built Sync-block root.
        //
        // This path composes the rich Sync block; the batcher registers its
        // survivors in the optimistic ledger and observes L1 settlement in the
        // background. Inbound source transactions execute through the L1
        // bundle; outbound source transactions execute as user halves of L2
        // Sync pairs.
        // Boxed: the drain holds two live execution contexts, so its future is
        // past the inline-size budget.
        let slot = SlotTarget {
            parent_header: &parent,
            timestamp,
            fee_recipient: rollup.config.fee_recipient,
            bundle_target: target,
        };
        let composed = Box::pin(self.compose_cross_chain_batch(
            &self.cross_chain,
            rollup_id,
            drained.clone(),
            slot,
            l1_state,
            budget,
        ))
        .await;
        let block = match composed {
            Ok(composed) => composed.map(|(rich, survivors)| {
                self.hold(
                    rollup_id,
                    Candidate {
                        parent,
                        timestamp,
                        l1_parent,
                        target,
                        survivors,
                    },
                );
                rich
            }),
            Err(err) => {
                // Errors occur before drain classification, so requeueing the
                // complete original batch is safe.
                pool.push_front_batch(drained);
                return Err(err);
            }
        };
        Ok(SyncDrain {
            drained: drained_count,
            block,
        })
    }

    /// Compose the drained transactions in canonical order over the slot's
    /// chained execution contexts, the L1 one `l1_state`, and build the rich
    /// Sync block, returned with the bodies of the txs it carries. `None` when
    /// nothing survived or a systemic step failed, after the pool work is done.
    ///
    /// Cadence: `CompositionBuilder::finalize` runs once per drained tx (via
    /// [`CrossChainDrain::compose_outbound`] and
    /// [`CrossChainDrain::compose_inbound`], each seeded with the slot's live
    /// sessions);
    /// the batcher's `prepare_post_batch_raw` runs once per slot, merging every
    /// survivor's `Composition`.
    ///
    /// # Errors
    /// Returns errors only before drain classification begins.
    async fn compose_cross_chain_batch(
        &self,
        cc: &CrossChainWiring,
        rollup_id: u64,
        drained: Vec<HeldTx>,
        slot: SlotTarget<'_>,
        l1_state: L1SlotState,
        budget: BatchBudget,
    ) -> Result<Option<Composed>, String> {
        let SlotTarget {
            parent_header,
            timestamp,
            fee_recipient: suggested_fee_recipient,
            bundle_target,
        } = slot;
        let ctx = cc.exec_ctx.as_ref();
        // Ordinary source nonces remain parent-state inputs; native identity
        // is derived from the pinned intended L1 parent below.
        let parent_hash = parent_header.hash();
        let rollup = self
            .rollups
            .get(&rollup_id)
            .ok_or_else(|| format!("unknown rollup_id {rollup_id} in compose_cross_chain_batch"))?;
        let pool = rollup.held_pool.as_ref();
        let state = rollup
            .l2_provider
            .state_by_block_hash(parent_hash)
            .map_err(|e| format!("state_by_block_hash({parent_hash}): {e}"))?;
        let stf_cfg = eez_protocol::system_tx::SystemTxContext {
            eezl2_address: ctx.eezl2_address,
            l2_chain_id: ctx.l2_chain_id,
            this_rollup_id: rollup_id,
        };

        // ── Optimistic chained compose (`docs/CHAINED-INTERSTATE-DESIGN.md` §4)
        // The Sync block commits to L2 immediately and a background task
        // observes the L1 bundle (see [`crate::optimistic`]). RICH when at
        // least one tx survives every build step; MINIMAL (postBatch with only
        // the leading immediate, empty Sync block) when the drain is empty, no
        // tx survives, or a build step fails.
        // The drain runs in canonical block order — all outbound, then all
        // inbound — over two slot-scoped states: the L1 state pinned at the
        // anchor and the Sync block under construction. Each tx simulates on a
        // FORK of both and, on accept, appends its canonical txs to the block
        // and commits its L1 effects to the state, so the next composition sees
        // its predecessors exactly as sequential execution will. Per tx: a
        // deterministic failure (sim, entry shape, reverting append) is POISON —
        // evict it plus its nonce cascade, rebuild the prefix, keep composing;
        // a transient failure aborts the slot — re-queue everything and degrade
        // to minimal.
        if drained.is_empty() {
            return Ok(None);
        }

        let outbound_source_nonces =
            source_nonces_in_state(state.as_ref(), rollup_id, &drained, Direction::Outbound);
        drop(state);
        // Applied here, before classification, so a blob budget that could not
        // be sized requeues the drain untouched.
        let budget = PostBatchGasBudget::try_from(budget)?;
        // ── Slot execution contexts (design §2) ──────────────────────
        // One L1 state pinned at the anchor and one live Sync-block prefix,
        // both advanced only by accepted transactions. Failing to open the
        // prefix, the L1 parent's state or the gas cap is transient: nothing
        // has been consumed, so the whole drain goes back to the pool untouched.
        let local = &cc.local;
        let l2_dyn: Arc<dyn crate::local::provider::StateSnapshotProvider> =
            rollup.l2_provider.clone();
        // Rebuilding from the accepted list — not restoring a cache — is what
        // keeps the prefix provably equal to the block the canonical rebuild
        // produces.
        let reopen = |txs: &[Bytes]| {
            SyncBlockState::open(
                l2_dyn.clone(),
                &self.evm_config,
                parent_header,
                timestamp,
                suggested_fee_recipient,
                txs,
            )
        };
        let slot_ctx = reopen(&[])
            .map_err(|e| format!("SyncBlockState::open: {e}"))
            .and_then(|draft| {
                if let BundleTarget::Exact { block, .. } = bundle_target
                    && l1_state.anchor.number().checked_add(1) != Some(block)
                {
                    return Err("live settlement must extend its intended L1 parent".into());
                }
                let cap = match bundle_target {
                    BundleTarget::Exact { timestamp, .. } => local
                        .l1_entry
                        .next_declared_tx_gas_limit_cap(l1_state.anchor.header(), timestamp),
                    // A target without a timestamp inherits the anchor's rules.
                    BundleTarget::NextBlock | BundleTarget::ExactBlock { .. } => local
                        .l1_entry
                        .declared_tx_gas_limit_cap_at(l1_state.anchor.header()),
                }
                .map_err(|error| format!("resolve L1 transaction gas cap: {error}"))?;
                let live_source = eez_protocol::native_source::SourceEntry::new(
                    ctx.l2_chain_id,
                    l1_state.anchor.hash(),
                    0,
                )?;
                let l1_parent_state = local
                    .l1_entry
                    .chain_provider()
                    .provider
                    .state_by_block_hash(l1_state.anchor.hash())
                    .map_err(|e| format!("L1 parent state: {e}"))?;
                Ok((draft, cap, live_source, l1_parent_state))
            });
        let (draft, inbound_gas_limit_cap, live_source, l1_parent_state) = match slot_ctx {
            Ok(contexts) => contexts,
            Err(e) => {
                event!(
                    name: "eez.composer.phase2.slot_setup_failed",
                    Level::WARN,
                    rollup_id,
                    error = %e,
                    drained = drained.len(),
                    "slot execution contexts unavailable; re-queueing the whole drain, degrading to minimal postBatch",
                );
                pool.push_front_batch(drained);
                return Ok(None);
            }
        };
        // Inbound nonces are read at the pinned L1 parent, the state the source
        // simulation checks them against: a nonce spent there is stale.
        let mut source_nonces = source_nonces_in_state(
            l1_parent_state.as_ref(),
            rollup_id,
            &drained,
            Direction::Inbound,
        );
        drop(l1_parent_state);
        source_nonces.extend(outbound_source_nonces);
        let (drained, stale) = partition_stale(drained, &source_nonces);
        for tx in &stale {
            event!(
                name: "eez.composer.cc_compose.stale_nonce_evicted",
                Level::WARN,
                event_name = "eez.composer.cc_compose.stale_nonce_evicted",
                rollup_id,
                tx_hash = %tx.hash,
                sender = %tx.sender,
                nonce = tx.nonce,
                direction = ?tx.direction,
                "held tx nonce is below its canonical source-chain nonce; evicting stale tx",
            );
        }
        pool.release_in_flight_batch(&stale);

        // The draft's EVM rules govern outbound envelopes.
        let outbound_gas_limit_cap = draft.declared_tx_gas_limit_cap();
        event!(
            name: "eez.composer.phase2.slot_anchored",
            Level::INFO,
            rollup_id,
            l1_anchor = l1_state.anchor.number(),
            l1_anchor_hash = %l1_state.anchor.hash(),
            drained = drained.len(),
            "L1 state pinned and Sync block prefix opened for this slot",
        );

        let mut drain = CrossChainDrain {
            rollup_id,
            live_source,
            l1_state,
            draft,
            sync_txs: Vec::new(),
            system_txs_appended: 0,
            survivors: Vec::with_capacity(drained.len()),
            survivor_comps: Vec::with_capacity(drained.len()),
            pending_out: Vec::new(),
            pending_in: Vec::new(),
            outbound_entries: Vec::new(),
            outbound_target_gas: 0,
            escrow_remaining: None,
            poison: Vec::new(),
            poison_gaps: Vec::new(),
            funding_deferred: Vec::new(),
            funding_gaps: Vec::new(),
            budget,
            end: DrainEnd::Complete,
        };

        // Canonical block order is all outbound pairs then all inbound
        // deliveries, and L1 splits the same way physically (postBatch
        // immediates run before the bundle's user txs), so the drain composes
        // in two phases. A sender's nonce chain is never reordered: the two
        // directions live on different chains, and poison-gap bookkeeping is
        // keyed per (sender, direction).
        let (outbounds, mut inbounds): (Vec<(usize, HeldTx)>, Vec<(usize, HeldTx)>) = drained
            .into_iter()
            .enumerate()
            .partition(|(_, held)| held.direction == Direction::Outbound);

        drain
            .compose_outbound(cc, &stf_cfg, outbound_gas_limit_cap, &reopen, outbounds)
            .await;
        // An outbound abort or cut moves the inbounds into its re-queue set.
        match &mut drain.end {
            DrainEnd::Cut { rest, .. } | DrainEnd::Transient { rest, .. } => {
                rest.append(&mut inbounds);
            }
            DrainEnd::Complete => {
                drain.compose_inbound(cc, &stf_cfg, inbound_gas_limit_cap, reopen, inbounds);
            }
        }
        Ok(self.finish_cross_chain_batch(rollup, slot, &stf_cfg, stale.len(), drain))
    }

    /// Settle the drain: run the budget-cut and poison dispositions, re-queue
    /// what stays held, then build the Sync block from the accepted prefix —
    /// or `None`, for a minimal postBatch, when nothing survived or a systemic
    /// step failed.
    fn finish_cross_chain_batch(
        &self,
        rollup: &RollupPool<L2>,
        slot: SlotTarget<'_>,
        stf_cfg: &eez_protocol::system_tx::SystemTxContext,
        evicted_stale: usize,
        mut drain: CrossChainDrain,
    ) -> Option<Composed> {
        let SlotTarget {
            parent_header,
            timestamp,
            fee_recipient: suggested_fee_recipient,
            ..
        } = slot;
        let pool = rollup.held_pool.as_ref();
        drain.handle_budget_cut();
        let CrossChainDrain {
            rollup_id,
            live_source,
            l1_state,
            draft,
            sync_txs,
            survivors,
            survivor_comps,
            pending_out,
            pending_in,
            outbound_entries,
            outbound_target_gas,
            poison,
            poison_gaps,
            mut funding_deferred,
            end,
            ..
        } = drain;

        // Evict the poison txs' gapped higher nonces from the pool — once
        // a sender's nonce N is evicted, N+1.. can never land.
        for tx in &poison {
            // Inclusive eviction releases the poison root's reservation too.
            let evicted = pool.evict_chain_at_or_above(tx.sender, tx.direction, tx.nonce);
            event!(
                name: "eez.composer.cc_compose.poison_eviction_completed",
                Level::WARN,
                event_name = "eez.composer.cc_compose.poison_eviction_completed",
                rollup_id,
                tx_hash = %tx.hash,
                sender = %tx.sender,
                nonce = tx.nonce,
                direction = ?tx.direction,
                "poison transaction and its nonce-chain suffix evicted",
            );
            for t in evicted {
                event!(
                    name: "eez.composer.cc_compose.poison_chain_evicted",
                    Level::WARN,
                    rollup_id,
                    tx_hash = %t.hash,
                    sender = %t.sender,
                    nonce = t.nonce,
                    gap_at = tx.nonce,
                    "same-sender tx above an evicted poison nonce; gapped chain can't land — evicted (resubmit in order)",
                );
            }
        }

        let deferred = match end {
            DrainEnd::Complete => Vec::new(),
            DrainEnd::Cut { rest, .. } => rest,
            // ── Transient abort: re-queue survivors + remainder, minimal. ──
            DrainEnd::Transient { error, rest } => {
                event!(
                    name: "eez.composer.phase2.transient",
                    Level::WARN,
                    rollup_id,
                    error = %error,
                    survivors = survivors.len(),
                    "transient compose failure; re-queueing and degrading to minimal postBatch this slot",
                );
                // Both phases contribute; the pool is owed its own FIFO order.
                let mut requeue = funding_deferred;
                requeue.extend(survivors);
                requeue.extend(rest);
                requeue_unprocessed(pool, rollup_id, &poison_gaps, requeue);
                return None;
            }
        };

        funding_deferred.extend(deferred);
        if !funding_deferred.is_empty() {
            requeue_unprocessed(pool, rollup_id, &poison_gaps, funding_deferred);
        }

        // Nothing composed (all evicted or deferred). Still post a minimal
        // batch so L1 keeps tracking L2's progression.
        if survivors.is_empty() {
            let evicted = poison.len() + evicted_stale;
            event!(
                name: "eez.composer.phase2.all_poison",
                Level::WARN,
                rollup_id,
                evicted,
                "no held tx survived the drain (stale, deterministic failure, temporarily underfunded, or over the gas budget); emitting minimal postBatch",
            );
            return None;
        }

        // Past the drain the pool's order is all that matters again.
        let survivors: Vec<HeldTx> = restore_pool_order(survivors);

        // Reconstruct canonical plans independently of the accepted byte list,
        // using the actual preceding gas recorded by the draft. A mismatch
        // aborts posting and requeues survivors without re-executing the block.
        let (pairs, canonical) = match eez_protocol::system_tx::build_cross_chain_sync_pairs(
            &pending_out,
            &pending_in,
            stf_cfg,
            live_source,
        )
        .and_then(|pairs| {
            let bytes = draft
                .materialize_prefix(&eez_protocol::system_tx::interleave_sync_block_txs(&pairs))?;
            Ok((pairs, bytes))
        }) {
            Ok(p) => p,
            Err(e) => {
                event!(
                    name: "eez.composer.phase2.sync_pairs_failed",
                    Level::WARN,
                    rollup_id,
                    error = %e,
                    "build_cross_chain_sync_pairs failed; re-queueing survivors, degrading to minimal postBatch",
                );
                pool.push_front_batch(survivors);
                return None;
            }
        };

        // ── KEYSTONE ─────────────────────────────────────────────────
        // The block this drain appended tx-by-tx must be exactly what the
        // canonical builder — and therefore the deriver and the proof signer —
        // reconstructs from the same entries. Inequality is a composer bug, not
        // an input condition, so it degrades the slot loudly instead of posting
        // a block nobody else can rebuild.
        if canonical != sync_txs {
            let first_divergent = canonical
                .iter()
                .zip(&sync_txs)
                .position(|(a, b)| a != b)
                .unwrap_or(canonical.len().min(sync_txs.len()));
            event!(
                name: "eez.composer.phase2.canonical_mismatch",
                Level::ERROR,
                rollup_id,
                canonical_len = canonical.len(),
                appended_len = sync_txs.len(),
                first_divergent,
                "the incrementally appended Sync block disagrees with the canonical rebuild — a composer bug, never bad input; re-queueing survivors, degrading to minimal postBatch",
            );
            pool.push_front_batch(survivors);
            return None;
        }

        // ── Build the rich Sync block + postBatch from survivors. A ──
        // ── build / prepare failure here is systemic (not one tx) →  ──
        // ── re-queue survivors and degrade to minimal.               ──
        let built = match build_sync_block(
            rollup.l2_provider.as_ref(),
            &self.evm_config,
            parent_header,
            timestamp,
            suggested_fee_recipient,
            &sync_txs,
        ) {
            Ok(b) => b,
            Err(e) => {
                event!(
                    name: "eez.composer.phase2.build_failed",
                    Level::WARN,
                    rollup_id,
                    error = %e,
                    "build_sync_block failed; re-queueing survivors, degrading to minimal postBatch",
                );
                pool.push_front_batch(survivors);
                return None;
            }
        };
        // Belt check: every tx was receipt-verified on the very prefix this
        // block re-executes, so a failure here means the block and the prefix
        // disagree. Nothing in this class may reach the proof signer.
        if let Some(first_failed) = built.tx_successes.iter().position(|success| !success) {
            event!(
                name: "eez.composer.phase2.final_receipt_failed",
                Level::ERROR,
                rollup_id,
                tx_index = first_failed,
                tx_count = built.tx_successes.len(),
                "a Sync-block tx reverted in the final build although it succeeded when appended; re-queueing survivors, degrading to minimal postBatch",
            );
            pool.push_front_batch(survivors);
            return None;
        }
        // Per-effect intermediate L2 roots: the prover requires each entry's
        // `newRoot` to be its own effect's root, not the final Sync-block root.
        // Failure here is systemic (like build/prepare) → degrade.
        let candidates = match sync_block_candidates(
            rollup.l2_provider.as_ref(),
            &self.evm_config,
            parent_header,
            timestamp,
            suggested_fee_recipient,
            &sync_txs,
        ) {
            Ok(r) => r,
            Err(e) => {
                event!(
                    name: "eez.composer.phase2.pair_roots_failed",
                    Level::WARN,
                    rollup_id,
                    error = %e,
                    "sync_block_candidates failed; re-queueing survivors, degrading to minimal postBatch",
                );
                pool.push_front_batch(survivors);
                return None;
            }
        };
        // Outbound user txs (the SyncPair user halves) travel in the sync-block
        // DA slot — the deriver can't reconstruct them from the postBatch entries
        // (only the system/load txs are). Empty for inbound-only.
        let outbound_user_txs: Vec<Bytes> =
            pairs.iter().filter_map(|p| p.user_tx.clone()).collect();
        // Only INBOUND survivors ride the L1 bundle (L1-signed, execute on L1).
        // Outbound survivors are L2-signed — they run in the L2 Sync block + DA,
        // never the L1 bundle (an L2 tx is invalid on L1).
        let inbound_l1_txs = survivors
            .iter()
            .filter(|h| h.direction == Direction::Inbound)
            .map(|h| h.raw_tx.clone())
            .collect();
        // The composer keeps the bodies; the ledger keeps what recovery decides on.
        let txs = survivors.iter().map(BatchTx::from).collect();
        let BuiltSyncBlock {
            payload,
            header,
            block,
            tx_successes: _,
        } = built;
        let rich = RichSyncBlock {
            payload,
            header,
            block,
            candidates,
            compositions: survivor_comps,
            outbound_entries,
            outbound_user_txs,
            outbound_target_gas,
            inbound_l1_txs,
            l1_context: eez_protocol::l1_context::LiveSettlementContext {
                parent_hash: l1_state.anchor.hash(),
                timestamp,
            },
            txs,
            evicted_poison: poison.len(),
            evicted_stale,
        };
        Some((rich, survivors))
    }

    /// Hold `rollup_id`'s rich Sync block until the batcher says what became
    /// of it.
    fn hold(&self, rollup_id: u64, candidate: Candidate) {
        let replaced = self
            .candidates
            .lock()
            .expect("candidates mutex poisoned")
            .insert(rollup_id, candidate);
        // A drain releases the last one first: two compositions ran at once.
        if let Some(replaced) = replaced {
            event!(
                name: "eez.composer.candidate.replaced",
                Level::ERROR,
                rollup_id,
                txs = replaced.survivors.len(),
                "a rich Sync block was held while another awaited its outcome; re-queueing the other's txs",
            );
            if let Some(rollup) = self.rollups.get(&rollup_id) {
                rollup.held_pool.push_front_batch(replaced.survivors);
            }
        }
    }

    /// Returns the txs of `rollup_id`'s rich Sync block still awaiting its
    /// outcome to `pool`, uncharged. The outcome comes before the next Sync
    /// ticket, so a block still held when one arrives gets none.
    fn release_unanswered(&self, rollup_id: u64, pool: &HeldPool) {
        let unanswered = self
            .candidates
            .lock()
            .expect("candidates mutex poisoned")
            .remove(&rollup_id);
        if let Some(unanswered) = unanswered {
            event!(
                name: "eez.composer.candidate.unanswered",
                Level::WARN,
                event_name = "eez.composer.candidate.unanswered",
                rollup_id,
                txs = unanswered.survivors.len(),
                "a rich Sync block got no outcome before the next Sync ticket; re-queued its {{txs}} txs uncharged",
            );
            pool.push_front_batch(unanswered.survivors);
        }
    }

    /// Takes `rollup_id`'s rich Sync block awaiting `outcome`, logged when
    /// there is none.
    fn take_candidate(
        &self,
        rollup_id: u64,
        outcome: &CandidateOutcome,
    ) -> Result<(&RollupPool<L2>, Candidate), String> {
        let Some(rollup) = self.rollups.get(&rollup_id) else {
            unknown_rollup(rollup_id, "candidate_outcome");
            return Err(format!(
                "unknown rollup_id {rollup_id} in candidate_outcome"
            ));
        };
        let candidate = self
            .candidates
            .lock()
            .expect("candidates mutex poisoned")
            .remove(&rollup_id);
        let Some(candidate) = candidate else {
            event!(
                name: "eez.composer.candidate.missing",
                Level::ERROR,
                rollup_id,
                outcome = ?outcome,
                "no rich Sync block awaits this outcome",
            );
            return Err(format!(
                "no rich Sync block of rollup {rollup_id} awaits an outcome"
            ));
        };
        Ok((rollup, candidate))
    }

    /// Carries out what became of `rollup_id`'s rich Sync block `candidate`
    /// on its txs. After a rejection naming one of them, the culprit's nonce
    /// suffix is evicted and the rest returned, with the budget to recompose
    /// it against.
    fn settle(
        &self,
        rollup_id: u64,
        rollup: &RollupPool<L2>,
        candidate: Candidate,
        outcome: CandidateOutcome,
    ) -> Option<(Candidate, BatchBudget)> {
        let pool = rollup.held_pool.as_ref();
        match outcome {
            CandidateOutcome::Staged { batch_id } => {
                rollup.in_flight.begin(batch_id, candidate.survivors);
            }
            CandidateOutcome::NotPosted => pool.push_front_batch(candidate.survivors),
            CandidateOutcome::BlockRefused => {
                let recovery = recover_settlement_failure(
                    pool,
                    rollup_id,
                    candidate.survivors,
                    SettlementFailureSource::Reth,
                    AttemptCharge::Settlement,
                );
                event!(
                    name: "eez.composer.candidate.block_refused",
                    Level::WARN,
                    event_name = "eez.composer.candidate.block_refused",
                    rollup_id,
                    requeued = recovery.requeued,
                    evicted = recovery.evicted,
                    "the sequencer's reth refused the rich Sync block; each of its txs is charged an attempt: {{requeued}} re-queued, {{evicted}} evicted",
                );
            }
            CandidateOutcome::ProverFailed { charge_attempt } => {
                let recovery =
                    recover_prover_failure(pool, rollup_id, candidate.survivors, charge_attempt);
                event!(
                    name: "eez.composer.prover.failure_recovered",
                    Level::WARN,
                    rollup_id,
                    requeued = recovery.requeued,
                    evicted = recovery.evicted,
                    "prover failure recovered",
                );
            }
            CandidateOutcome::Rejected { culprit: None, .. } => {
                charge_opaque_rejection(pool, rollup_id, candidate.survivors);
            }
            CandidateOutcome::Rejected {
                culprit: Some(culprit),
                budget,
            } => {
                let Some(poison) = candidate
                    .survivors
                    .iter()
                    .find(|tx| tx.hash == culprit)
                    .cloned()
                else {
                    event!(
                        name: "eez.composer.prover.culprit_unknown",
                        Level::ERROR,
                        rollup_id,
                        culprit = %culprit,
                        "the named culprit is not among the candidate's txs; counting one opaque settlement failure",
                    );
                    charge_opaque_rejection(pool, rollup_id, candidate.survivors);
                    return None;
                };
                let rest = evict_culprit(rollup_id, pool, candidate.survivors, &poison);
                return Some((
                    Candidate {
                        survivors: rest,
                        ..candidate
                    },
                    budget,
                ));
            }
        }
        None
    }

    /// Carries out what became of `rollup_id`'s rich Sync block on its txs,
    /// as [`Composer::candidate_outcome`] does, and composes nothing: after a
    /// rejection naming a culprit, the rest of its txs go back to the pool
    /// uncharged, for the next Sync slot. A composer process does this; its
    /// sequencer proves another composer's block in the meantime.
    pub fn settle_candidate(&self, rollup_id: u64, outcome: CandidateOutcome) {
        let Ok((rollup, candidate)) = self.take_candidate(rollup_id, &outcome) else {
            return;
        };
        if let Some((rest, _)) = self.settle(rollup_id, rollup, candidate, outcome) {
            event!(
                name: "eez.composer.candidate.rejected",
                Level::INFO,
                event_name = "eez.composer.candidate.rejected",
                rollup_id,
                requeued = rest.survivors.len(),
                "the prover rejected the rich Sync block naming a culprit; re-queued its {{requeued}} other txs uncharged for the next Sync slot",
            );
            rollup.held_pool.push_front_batch(rest.survivors);
        }
    }

    /// Returns every tx `rollup_id` holds in flight to the front of its held
    /// pool, with no attempt or exclusion counted and those counted before
    /// kept: those of its rich Sync block awaiting an outcome, and those of
    /// its batches in flight whose nonces are still reserved, in the order
    /// they were drained. The batcher they were held for is gone and will say
    /// nothing more of them. A tx that landed meanwhile is dropped by the next
    /// drain's stale-nonce check.
    pub fn requeue_in_flight(&self, rollup_id: u64) -> InFlightRequeued {
        let Some(rollup) = self.rollups.get(&rollup_id) else {
            unknown_rollup(rollup_id, "requeue_in_flight");
            return InFlightRequeued::default();
        };
        let candidate = self
            .candidates
            .lock()
            .expect("candidates mutex poisoned")
            .remove(&rollup_id)
            .map(|candidate| candidate.survivors)
            .unwrap_or_default();
        let batches = rollup.in_flight.take_all();
        let pool = rollup.held_pool.as_ref();
        let (reserved, spent) =
            pool.partition_reserved(batches.iter().flat_map(|(_, txs)| txs.clone()).collect());
        let requeued = InFlightRequeued {
            candidate_txs: candidate.len(),
            batches: batches.len(),
            batch_txs: reserved.len(),
            spent: spent.len(),
        };
        // Batches began before the candidate was drained.
        pool.push_front_batch(reserved.into_iter().chain(candidate).collect());
        requeued
    }

    /// Whether composing `rollup_id`'s Sync block against `l1_parent` should
    /// wait: the rollup holds txs to drain, queued or in a rich Sync block the
    /// next drain releases, and this composer's L1 node has no block at the
    /// parent's number yet.
    pub fn awaits_l1_parent(&self, rollup_id: u64, l1_parent: L1BlockRef) -> bool {
        let holds_txs = self
            .rollups
            .get(&rollup_id)
            .is_some_and(|rollup| !rollup.held_pool.is_empty())
            || self
                .candidates
                .lock()
                .expect("candidates mutex poisoned")
                .contains_key(&rollup_id);
        holds_txs
            && matches!(
                L1SlotState::open(&self.cross_chain.local.l1_entry, l1_parent),
                Err(L1ParentError::NotBest { best }) if best.number < l1_parent.number
            )
    }

    /// This composer's L1 state pinned at `l1_parent`, the block a slot's
    /// bundle is built on. `None`, logged, when this composer's L1 node does
    /// not hold it as its best block.
    fn pin_l1_parent(&self, rollup_id: u64, l1_parent: L1BlockRef) -> Option<L1SlotState> {
        let error = match L1SlotState::open(&self.cross_chain.local.l1_entry, l1_parent) {
            Ok(l1_state) => return Some(l1_state),
            Err(error) => error,
        };
        event!(
            name: "eez.composer.l1_parent.unavailable",
            Level::WARN,
            event_name = "eez.composer.l1_parent.unavailable",
            rollup_id,
            l1_parent.number = l1_parent.number,
            l1_parent.hash = %l1_parent.hash,
            %error,
            "not composing against L1 parent #{{l1_parent.number}}: {{error}}",
        );
        None
    }

    /// Recompose `candidate`, the rest of a rejected rich Sync block, for the
    /// same slot against `budget`.
    async fn recompose(
        &self,
        rollup_id: u64,
        rollup: &RollupPool<L2>,
        candidate: Candidate,
        budget: BatchBudget,
    ) -> Result<Option<RichSyncBlock>, String> {
        let pool = rollup.held_pool.as_ref();
        let Candidate {
            parent,
            timestamp,
            l1_parent,
            target,
            survivors: retry,
        } = candidate;

        // Each recursive attempt receives strictly fewer held
        // transactions, bounding recomposition by the original drain
        // size. Exact-slot attempts also retain the timestamp-based
        // proof cutoff.
        // The recursive call owns `retry`; retain this level's exact
        // set so a pre-classification error can requeue it locally.
        let retry_after_error = retry.clone();
        let Some(l1_state) = self.pin_l1_parent(rollup_id, l1_parent) else {
            pool.push_front_batch(retry);
            return Ok(None);
        };
        let slot = SlotTarget {
            parent_header: &parent,
            timestamp,
            fee_recipient: rollup.config.fee_recipient,
            bundle_target: target,
        };
        let recomposed = Box::pin(self.compose_cross_chain_batch(
            &self.cross_chain,
            rollup_id,
            retry,
            slot,
            l1_state,
            budget,
        ))
        .await;
        match recomposed {
            Ok(composed) => Ok(composed.map(|(rich, survivors)| {
                self.hold(
                    rollup_id,
                    Candidate {
                        parent,
                        timestamp,
                        l1_parent,
                        target,
                        survivors,
                    },
                );
                rich
            })),
            Err(error) => {
                event!(
                    name: "eez.composer.prover.recompose_failed",
                    Level::ERROR,
                    rollup_id,
                    error = %error,
                    retrying = retry_after_error.len(),
                    "recomposition failed before classifying its candidates; re-queueing only the remaining candidates",
                );
                pool.push_front_batch(retry_after_error);
                Err(error)
            }
        }
    }
}

/// Execution state and transaction disposition shared by the two drain phases
/// of [`LocalComposer::compose_cross_chain_batch`].
struct CrossChainDrain {
    /// The rollup being drained.
    rollup_id: u64,
    /// Native group identity anchored to the intended L1 parent.
    live_source: eez_protocol::native_source::SourceEntry,
    l1_state: L1SlotState,
    draft: SyncBlockState,
    /// The Sync block's txs in canonical order, exactly as accepted: the
    /// list the prefix is rebuilt from and the keystone assert compares the
    /// canonical rebuild against.
    sync_txs: Vec<Bytes>,
    /// One ordinal per complete native group in the original candidate.
    system_txs_appended: u64,
    /// Drain indices ride along so a re-queue can restore pool order across
    /// the two direction phases.
    survivors: Vec<(usize, HeldTx)>,
    /// Inbound survivors' compositions (their `source.batch` = the L1
    /// deferred entries) feed `prepare_post_batch_raw`'s merge.
    /// Keep each inbound composition attached to its HeldTx. The same
    /// compositions feed batch assembly and actionable entry resolution.
    survivor_comps: Vec<(eez_protocol::Composition, B256)>,
    /// Staged for the post-drain canonical rebuild, which must reproduce
    /// `sync_txs` byte-for-byte. `pending_out` pairs an outbound settlement
    /// group with its user tx; `pending_in` holds inbound target-side
    /// derivation entries; and `outbound_entries` holds settlement groups
    /// spliced into `postBatch`.
    pending_out: Vec<(Vec<eez_protocol::abi::ExecutionEntrySol>, Bytes)>,
    pending_in: Vec<eez_protocol::abi::ExecutionEntrySol>,
    outbound_entries: Vec<Vec<eez_protocol::abi::ExecutionEntrySol>>,
    /// Probed gas of the accepted outbound target calls; they re-execute
    /// inside postAndVerifyBatch, so its gas limit must cover them.
    outbound_target_gas: u64,
    /// Escrow drawn down per outbound withdrawal (read once, lazily) so several
    /// in one slot can't collectively over-drain. `None` = not yet read.
    escrow_remaining: Option<U256>,
    poison: Vec<HeldTx>,
    poison_gaps: Vec<(Address, Direction, u64)>,
    /// A temporarily underfunded outbound root and its same-sender nonce
    /// suffix stay held, while unrelated outbounds and all inbounds may
    /// still settle and change the balance for the next slot.
    funding_deferred: Vec<(usize, HeldTx)>,
    funding_gaps: Vec<(Address, Direction, u64)>,
    /// Gas and bytes, not the tx cap, bound this bundle; overflow stays
    /// held for later slots.
    budget: PostBatchGasBudget,
    /// Set by the cut or transient abort that ended the drain, if any.
    end: DrainEnd,
}

impl CrossChainDrain {
    /// Log the budget cut that ended the drain, if any, evicting the first
    /// held transaction when it alone exceeds the postBatch gas budget.
    fn handle_budget_cut(&mut self) {
        let rollup_id = self.rollup_id;
        // ── Budget cut: settle what fits, keep the rest held. ─────────
        // Normal under load. Before the poison sweep, so an eviction here rides
        // the same nonce cascade.
        if let DrainEnd::Cut { cut, rest } = &mut self.end {
            let deferred_count = rest.len();
            let accepted_count = self.survivors.len();
            // A block-gas cut needs gas on the block, which needs an accepted tx,
            // so the eviction branch below can only ever be an L1-budget cut.
            debug_assert!(
                accepted_count > 0 || !matches!(cut, BudgetCut::BlockGas(_)),
                "a block-gas cut cannot happen with nothing accepted"
            );
            let rejected_cost = match cut {
                BudgetCut::PostBatchGas { rejected_cost } => *rejected_cost,
                BudgetCut::BlockGas(_) | BudgetCut::Blob => 0,
            };
            if accepted_count == 0 && !matches!(cut, BudgetCut::Blob) {
                // It lost against the whole budget, so no slot is roomier and
                // re-queueing would block the FIFO forever. It sits first.
                let (_, head) = rest.remove(0);
                event!(
                    name: "eez.composer.sync_slot.gas_budget_cut",
                    Level::WARN,
                    rollup_id,
                    accepted_count,
                    deferred_count,
                    projected_gas = self.budget.projected,
                    rejected_cost,
                    budget = self.budget.cap,
                    tx_hash = %head.hash,
                    "the first held tx alone exceeds the postBatch gas budget; it can never settle — evicting it (resubmit a cheaper call)",
                );
                push_poison_root(&mut self.poison, &mut self.poison_gaps, head);
            } else if matches!(cut, BudgetCut::Blob) {
                event!(
                    name: "eez.composer.sync_slot.blob_budget_cut",
                    Level::INFO,
                    rollup_id,
                    accepted_count,
                    deferred_count,
                    blob = ?self.budget.blob,
                    "blob byte budget reached; remaining held transactions stay queued",
                );
            } else if let BudgetCut::BlockGas(BlockGasCut { gas_used, declared }) = *cut {
                event!(
                    name: "eez.composer.sync_slot.block_gas_cut",
                    Level::INFO,
                    rollup_id,
                    accepted_count,
                    deferred_count,
                    gas_used,
                    declared,
                    block_gas_limit = self.draft.gas_limit(),
                    "Sync block gas limit reached; {{deferred_count}} held tx(s) stay queued for a later Sync slot",
                );
            } else {
                event!(
                    name: "eez.composer.sync_slot.gas_budget_cut",
                    Level::INFO,
                    rollup_id,
                    accepted_count,
                    deferred_count,
                    projected_gas = self.budget.projected,
                    rejected_cost,
                    budget = self.budget.cap,
                    "postBatch gas budget reached; {{deferred_count}} held tx(s) stay queued for a later Sync slot",
                );
            }
        }
    }

    /// Phase 1: compose the outbound (L2→L1) transactions onto the drain.
    async fn compose_outbound(
        &mut self,
        cc: &CrossChainWiring,
        stf_cfg: &eez_protocol::system_tx::SystemTxContext,
        outbound_gas_limit_cap: Option<u64>,
        reopen: impl Fn(&[Bytes]) -> Result<SyncBlockState, BuildError>,
        outbounds: Vec<(usize, HeldTx)>,
    ) {
        let rollup_id = self.rollup_id;
        let local = &cc.local;
        let ctx = cc.exec_ctx.as_ref();
        // ── PHASE 1 — OUTBOUND (L2→L1) ───────────────────────────────
        // Source-sim runs on a fork of the Sync block against the L2 ENTRY
        // client (the L2 follower errors `Unavailable`); the L1 side executes
        // real `_processL2ToL1Calls` frames on a fork of the state. On accept the
        // canonical `[load, user]` pair extends the block and the L1 frames
        // commit to the state.
        let mut out_iter = outbounds.into_iter();
        while let Some((idx, held)) = out_iter.next() {
            if let Some(gap_at) = poison_gap_for(&self.poison_gaps, &held) {
                event!(
                    name: "eez.composer.cc_compose.poison_chain_evicted",
                    Level::WARN,
                    rollup_id,
                    tx_idx = idx,
                    tx_hash = %held.hash,
                    sender = %held.sender,
                    nonce = held.nonce,
                    gap_at,
                    "same-sender tx above an evicted poison nonce in the same drain; evicted (resubmit in order)",
                );
                self.poison.push(held);
                continue;
            }
            if let Some(gap_at) = poison_gap_for(&self.funding_gaps, &held) {
                event!(
                    name: "eez.composer.cc_compose.outbound_funding_chain_deferred",
                    Level::INFO,
                    rollup_id,
                    tx_idx = idx,
                    tx_hash = %held.hash,
                    sender = %held.sender,
                    nonce = held.nonce,
                    gap_at,
                    "same-sender tx above an underfunded outbound nonce; holding for a later slot",
                );
                self.funding_deferred.push((idx, held));
                continue;
            }

            // Reject against the draft's cap before simulation can mark it poison.
            let user_declared = declared_gas_limit(&held.raw_tx);
            if let Some((declared, cap)) =
                gas_limit_violation(user_declared, outbound_gas_limit_cap)
            {
                evict_gas_limit_violation(
                    rollup_id,
                    idx,
                    held,
                    declared,
                    cap,
                    &mut self.poison,
                    &mut self.poison_gaps,
                );
                continue;
            }

            let contexts = L1TargetSession::new(&self.l1_state, local.l1_entry.clone())
                .map_err(|e| format!("L1TargetSession::new: {e}"))
                .and_then(|exec| {
                    self.draft
                        .fork()
                        .map(|fork| (exec, fork))
                        .map_err(|e| format!("SyncBlockState::fork: {e}"))
                });
            let (l1_exec, mut l2_fork) = match contexts {
                Ok(contexts) => contexts,
                Err(e) => {
                    self.end = DrainEnd::Transient {
                        error: format!("outbound execution contexts tx#{idx}: {e}"),
                        rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                    };
                    break;
                }
            };
            let sessions = seed_session(cc.entry_rollup_id, l1_exec);
            let (state, env) = l2_fork.state_and_env();
            let sim = compose_crosschain(
                cc,
                eez_protocol::RollupId(rollup_id),
                &local.l2_entry,
                held.raw_tx.as_ref(),
                sessions,
                state,
                env,
            );
            match sim {
                Ok((composition, mut sessions, target_gas)) => {
                    // Only L1 calls settle in this postBatch; another target's
                    // entries would merge into the L1 settlement entry silently.
                    if let Some(other) = composition
                        .targets
                        .iter()
                        .find(|t| t.rollup_id != eez_protocol::RollupId::MAINNET)
                    {
                        event!(
                            name: "eez.composer.cc_compose.outbound_non_l1_target",
                            Level::WARN,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            target_rollup_id = other.rollup_id.0,
                            "outbound tx calls a rollup other than L1; evicting because only L1 calls settle from an outbound tx (resubmit required)",
                        );
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        continue;
                    }
                    let l1_entries: Vec<eez_protocol::abi::ExecutionEntrySol> = composition
                        .targets
                        .iter()
                        .filter(|t| t.rollup_id == eez_protocol::RollupId::MAINNET)
                        .flat_map(|t| t.batch.entries.iter().cloned())
                        .collect();
                    if l1_entries.is_empty() {
                        event!(
                            name: "eez.composer.cc_compose.outbound_no_entries",
                            Level::WARN,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            "outbound tx produced no L1 settlement entry; evicting (resubmit required)",
                        );
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        continue;
                    }
                    // Defer a withdrawal that currently exceeds the rollup's L1
                    // escrow; an inbound deposit may make it valid next slot.
                    // "ether out" is the amount of Ether being withdrawn across the group's calls.
                    // If missing, the entry is malformed and must be evicted.
                    // Review once reentrancy is available
                    let Some(need) = l1_entries.iter().try_fold(U256::ZERO, |total, entry| {
                        total.checked_add(eez_protocol::entries::outbound_ether_out(entry)?)
                    }) else {
                        event!(name: "eez.composer.cc_compose.outbound_ether_out_missing", Level::WARN, rollup_id, tx_idx = idx, tx_hash = %held.hash, "outbound tx is missing ether out entry, likely malformed; evicting");
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        continue;
                    };
                    // Check here (cheap early eviction, before any append work);
                    // the debit happens at accept below.
                    if need > U256::ZERO {
                        if self.escrow_remaining.is_none() {
                            self.escrow_remaining =
                                read_rollup_escrow(&ctx.l1_provider, ctx.eez_registry, rollup_id)
                                    .await;
                        }
                        if let Some(avail) = self.escrow_remaining
                            && need > avail
                        {
                            event!(
                                name: "eez.composer.cc_compose.outbound_over_escrow",
                                Level::INFO,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                need = %need,
                                escrow = %avail,
                                "outbound withdrawal exceeds current L1 rollup escrow; applying bounded funding retry to this sender's nonce chain",
                            );
                            let (held, exhausted) = advance_funding_retry(rollup_id, held);
                            if exhausted {
                                push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            } else {
                                push_deferred_root(
                                    &mut self.funding_deferred,
                                    &mut self.funding_gaps,
                                    idx,
                                    held,
                                );
                            }
                            continue;
                        } else if self.escrow_remaining.is_none() {
                            event!(
                                name: "eez.composer.cc_compose.escrow_read_failed",
                                Level::WARN,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                need = %need,
                                "escrow read returned None; over-escrow check skipped and withdrawal admitted (the bundle may revert on L1 if the rollup balance is insufficient)",
                            );
                        }
                    }
                    // `[load, user]` must fit the Sync block or `build_sync_block`
                    // hard-errors. Before the L1 budget, so a refusal costs nothing.
                    // Native loads use the remaining budget. The append below
                    // checks the user's declared limit after actual load gas.
                    let declared = user_declared;
                    match block_gas_fit(self.draft.gas_used(), declared, self.draft.gas_limit()) {
                        BlockGasFit::Accept => {}
                        BlockGasFit::Defer => {
                            self.end = DrainEnd::Cut {
                                cut: BudgetCut::BlockGas(BlockGasCut {
                                    gas_used: self.draft.gas_used(),
                                    declared,
                                }),
                                rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                            };
                            break;
                        }
                        BlockGasFit::Unfittable => {
                            event!(
                                name: "eez.composer.cc_compose.block_gas_unfittable",
                                Level::WARN,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                declared,
                                block_gas_limit = self.draft.gas_limit(),
                                "outbound [load, user] pair declares more gas than a whole L2 block; no slot can ever take it — evicting (resubmit with a lower gas limit)",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                    }
                    // Commit both projections only after the block append succeeds.
                    let mut candidate_budget = self.budget;
                    match candidate_budget.try_accept_da(rollup_id, &l1_entries, Some(&held.raw_tx))
                    {
                        Ok(BlockGasFit::Accept) => {}
                        Ok(BlockGasFit::Unfittable) => {
                            event!(
                                name: "eez.composer.cc_compose.blob_unfittable",
                                Level::WARN,
                                rollup_id,
                                tx_hash = %held.hash,
                                "held transaction alone exceeds blob capacity; evicting its nonce suffix",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                        Ok(BlockGasFit::Defer) => {
                            self.end = DrainEnd::Cut {
                                cut: BudgetCut::Blob,
                                rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                            };
                            break;
                        }
                        Err(error) => {
                            self.end = DrainEnd::Transient {
                                error,
                                rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                            };
                            break;
                        }
                    }
                    // Gate before accept: this entry settles inline, so over
                    // the cap the whole bundle dies silently (invariant 7).
                    // One merged entry in `batch.entries`, as the final check
                    // counts it; DA still carries each call with its result.
                    let settled = merged_outbound_entry(rollup_id, &l1_entries);
                    let cost = candidate_budget.tx_cost(
                        std::slice::from_ref(&settled),
                        &l1_entries,
                        &held.raw_tx,
                        target_gas,
                    );
                    if !candidate_budget.try_accept(cost) {
                        self.end = DrainEnd::Cut {
                            cut: BudgetCut::PostBatchGas {
                                rejected_cost: candidate_budget.standalone_cost(cost),
                            },
                            rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                        };
                        break;
                    }
                    // ── ACCEPT ───────────────────────────────────────
                    // Block first, state second: a pair evicted at append must
                    // leave the L1 state untouched. `build_outbound_pair` runs
                    // the shape gate itself, so an entry the Sync-block lowering
                    // cannot represent comes back as its `Err`.
                    let pairs_k = match eez_protocol::system_tx::build_outbound_pair(
                        &l1_entries,
                        &held.raw_tx,
                        stf_cfg,
                        self.live_source.with_index(self.system_txs_appended),
                    ) {
                        Ok(pairs) => pairs,
                        Err(e) => {
                            event!(
                                name: "eez.composer.cc_compose.shape_evicted",
                                Level::WARN,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                error = %e,
                                "outbound entry shape is not representable in a Sync block; evicting (resubmit required)",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                    };
                    let plans = eez_protocol::system_tx::interleave_sync_block_txs(&pairs_k);
                    let mut pair_txs = Vec::new();
                    let pair_logs = match append_and_execute(&mut self.draft, &plans, &mut pair_txs)
                    {
                        Ok(logs) => logs,
                        Err((at, why)) => {
                            if matches!(why, BuildError::Capacity) && !self.sync_txs.is_empty() {
                                self.end = DrainEnd::Cut {
                                    cut: BudgetCut::BlockGas(BlockGasCut {
                                        gas_used: self.draft.gas_used(),
                                        declared: user_declared,
                                    }),
                                    rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                                };
                                break;
                            }
                            // A backing-store failure says nothing about the tx —
                            // abort the slot instead of evicting a valid pair.
                            if matches!(&why, BuildError::Provider(_)) {
                                self.end = DrainEnd::Transient {
                                    error: format!("outbound append tx#{idx} at {at}: {why}"),
                                    rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                                };
                                break;
                            }
                            event!(
                                name: "eez.composer.cc_compose.append_reverted",
                                Level::WARN,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                appended_idx = at,
                                error = %why,
                                "outbound [load, user] pair does not execute on the Sync block prefix; evicting the tx and rebuilding the prefix",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            // A failed append may be half-applied; the accepted
                            // list is the only truth to rebuild from.
                            self.draft = match reopen(&self.sync_txs) {
                                Ok(rebuilt) => rebuilt,
                                Err(e) => {
                                    self.end = DrainEnd::Transient {
                                        error: format!(
                                            "Sync block prefix rebuild after tx#{idx}: {e}"
                                        ),
                                        rest: abort_rest(None, &mut out_iter, Vec::new()),
                                    };
                                    break;
                                }
                            };
                            continue;
                        }
                    };
                    // The entry was composed from a sim that ran WITHOUT the
                    // preceding load tx, so re-check it against what the user tx
                    // actually did here (`docs/issues/outbound-sim-divergence.md`).
                    let observed = eez_protocol::outbound_gate::observations_from_logs(
                        &pair_logs,
                        stf_cfg.eezl2_address,
                    );
                    if let Err(e) = eez_protocol::outbound_gate::verify_outbound_authorized(
                        &l1_entries,
                        &observed,
                        rollup_id,
                    ) {
                        event!(
                            name: "eez.composer.cc_compose.outbound_unobserved",
                            Level::WARN,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            error = %e,
                            "composed outbound entry does not match the call the tx made on the Sync block; evicting",
                        );
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        self.draft = match reopen(&self.sync_txs) {
                            Ok(rebuilt) => rebuilt,
                            Err(e) => {
                                self.end = DrainEnd::Transient {
                                    error: format!("Sync block prefix rebuild after tx#{idx}: {e}"),
                                    rest: abort_rest(None, &mut out_iter, Vec::new()),
                                };
                                break;
                            }
                        };
                        continue;
                    }
                    self.sync_txs.extend(pair_txs);
                    self.system_txs_appended += pairs_k.len() as u64;
                    // Debit at accept, not at the check above: a tx evicted in
                    // between never draws the escrow down on L1, and a budget
                    // reduced for it would evict later legitimate withdrawals.
                    if let Some(avail) = self.escrow_remaining {
                        self.escrow_remaining = Some(avail.saturating_sub(need));
                    }

                    // The state advances only now, behind the accepted block.
                    match take_l1_cache(&mut sessions, cc.entry_rollup_id) {
                        Ok(cache) => self.l1_state.cache = cache,
                        Err(e) => {
                            event!(
                                name: "eez.composer.cc_compose.l1_session_lost",
                                Level::ERROR,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                error = %e,
                                "the L1 execution session did not come back from the composition; the slot's L1 state can no longer chain — degrading",
                            );
                            self.end = DrainEnd::Transient {
                                error: format!("L1 session hand-off tx#{idx}: {e}"),
                                rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                            };
                            break;
                        }
                    }

                    self.budget = candidate_budget;
                    self.pending_out
                        .push((l1_entries.clone(), held.raw_tx.clone()));
                    self.outbound_entries.push(l1_entries);
                    self.outbound_target_gas = self.outbound_target_gas.saturating_add(target_gas);
                    // NOT pushed to `survivor_comps`: its `source.batch` is OUR
                    // L2's entries (a dest=MAINNET call that must not settle on
                    // L1). The L1 settlement is `outbound_entries`, spliced
                    // separately with dest=rid.
                    self.survivors.push((idx, held));
                }
                Err(e) if sim_error_is_insufficient_funds(&e) => {
                    event!(
                        name: "eez.composer.cc_compose.outbound_funding_deferred",
                        Level::INFO,
                        rollup_id,
                        tx_idx = idx,
                        tx_hash = %held.hash,
                        sender = %held.sender,
                        nonce = held.nonce,
                        error = %e,
                        "outbound target lacks funds; applying bounded funding retry while inbounds continue",
                    );
                    let (held, exhausted) = advance_funding_retry(rollup_id, held);
                    if exhausted {
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                    } else {
                        push_deferred_root(
                            &mut self.funding_deferred,
                            &mut self.funding_gaps,
                            idx,
                            held,
                        );
                    }
                }
                Err(e) if sim_error_is_poison(&e) => {
                    event!(
                        name: "eez.composer.cc_compose.outbound_poison",
                        Level::WARN,
                        rollup_id,
                        tx_idx = idx,
                        tx_hash = %held.hash,
                        error = %e,
                        "outbound tx fails simulation deterministically; evicting",
                    );
                    push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                }
                Err(e) => {
                    self.end = DrainEnd::Transient {
                        error: format!("compose_crosschain outbound tx#{idx}: {e}"),
                        rest: abort_rest(Some((idx, held)), &mut out_iter, Vec::new()),
                    };
                    break;
                }
            }
        }
    }

    /// Phase 2: compose the inbound (L1→L2) transactions onto the drain, after
    /// every outbound pair.
    fn compose_inbound(
        &mut self,
        cc: &CrossChainWiring,
        stf_cfg: &eez_protocol::system_tx::SystemTxContext,
        inbound_gas_limit_cap: Option<u64>,
        reopen: impl Fn(&[Bytes]) -> Result<SyncBlockState, BuildError>,
        inbounds: Vec<(usize, HeldTx)>,
    ) {
        let rollup_id = self.rollup_id;
        let local = &cc.local;
        // ── PHASE 2 — INBOUND (L1→L2) ────────────────────────────────
        // Source-sim runs the L1 user tx on a fork of the state; the L2 side
        // probes the canonical delivery on a fork of the block and reads the
        // claim off the real `EEZL2 → proxy` frame. On accept the delivery
        // extends the block and the source fork's writes become the state.
        // Skipped after a phase-1 abort or cut; the caller re-queues these txs.
        let mut in_iter = inbounds.into_iter();
        while let Some((idx, held)) = in_iter.next() {
            if let Some(gap_at) = poison_gap_for(&self.poison_gaps, &held) {
                event!(
                    name: "eez.composer.cc_compose.poison_chain_evicted",
                    Level::WARN,
                    rollup_id,
                    tx_idx = idx,
                    tx_hash = %held.hash,
                    sender = %held.sender,
                    nonce = held.nonce,
                    gap_at,
                    "same-sender tx above an evicted poison nonce in the same drain; evicted (resubmit in order)",
                );
                self.poison.push(held);
                continue;
            }

            // Source simulation is uncapped; enforce the L1 envelope cap first.
            let user_declared = declared_gas_limit(&held.raw_tx);
            if let Some((declared, cap)) = gas_limit_violation(user_declared, inbound_gas_limit_cap)
            {
                evict_gas_limit_violation(
                    rollup_id,
                    idx,
                    held,
                    declared,
                    cap,
                    &mut self.poison,
                    &mut self.poison_gaps,
                );
                continue;
            }

            let contexts = self
                .draft
                .fork()
                .map_err(|e| format!("SyncBlockState::fork: {e}"))
                .map(|fork| {
                    InboundL2TargetSession::new(
                        fork,
                        stf_cfg.clone(),
                        self.live_source.with_index(self.system_txs_appended),
                    )
                })
                .and_then(|probe| {
                    self.l1_state
                        .fork_state(&local.l1_entry)
                        .map(|source| (probe, source))
                        .map_err(|e| format!("L1SlotState::fork_state: {e}"))
                });
            let (probe, (mut l1_fork, l1_env)) = match contexts {
                Ok(contexts) => contexts,
                Err(e) => {
                    self.end = DrainEnd::Transient {
                        error: format!("inbound execution contexts tx#{idx}: {e}"),
                        rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                    };
                    break;
                }
            };
            let sessions = seed_session(eez_protocol::RollupId(rollup_id), probe);
            let sim = compose_crosschain(
                cc,
                cc.entry_rollup_id,
                &local.l1_entry,
                held.raw_tx.as_ref(),
                sessions,
                &mut l1_fork,
                &l1_env,
            );
            match sim {
                Ok((composition, _sessions, _probe_gas)) => {
                    let target_entries: Vec<eez_protocol::abi::ExecutionEntrySol> = composition
                        .targets
                        .iter()
                        .flat_map(|t| t.batch.entries.iter().cloned())
                        .collect();
                    // Shape gate at accept, both halves: an entry the delivery
                    // lowering cannot represent, or a nested recording on the
                    // source side, is this tx's problem, not the slot's.
                    let shape = target_entries
                        .iter()
                        .try_for_each(|entry| {
                            eez_protocol::system_tx::check_entry_shape(entry, "inbound")
                        })
                        .and_then(|()| {
                            match composition
                                .source
                                .batch
                                .entries
                                .iter()
                                .find(|entry| !entry.expectedL1ToL2Calls.is_empty())
                            {
                                Some(nested) => Err(format!(
                                    "inbound source entry records {} nested L1→L2 call(s); nested composition is parked",
                                    nested.expectedL1ToL2Calls.len(),
                                )),
                                None => Ok(()),
                            }
                        });
                    if let Err(e) = shape {
                        event!(
                            name: "eez.composer.cc_compose.shape_evicted",
                            Level::WARN,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            error = %e,
                            "inbound composition uses an unsupported entry shape; evicting (resubmit required)",
                        );
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        continue;
                    }

                    // Commit both projections only after the block append succeeds.
                    let mut candidate_budget = self.budget;
                    match candidate_budget.try_accept_da(rollup_id, &target_entries, None) {
                        Ok(BlockGasFit::Accept) => {}
                        Ok(BlockGasFit::Unfittable) => {
                            event!(
                                name: "eez.composer.cc_compose.blob_unfittable",
                                Level::WARN,
                                rollup_id,
                                tx_hash = %held.hash,
                                "held transaction alone exceeds blob capacity; evicting its nonce suffix",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                        Ok(BlockGasFit::Defer) => {
                            self.end = DrainEnd::Cut {
                                cut: BudgetCut::Blob,
                                rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                            };
                            break;
                        }
                        Err(error) => {
                            self.end = DrainEnd::Transient {
                                error,
                                rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                            };
                            break;
                        }
                    }
                    // Same gate, no target gas: a deferred entry only queues
                    // here, and its L1 half is a separate bundled tx.
                    let cost = candidate_budget.tx_cost(
                        &composition.source.batch.entries,
                        &target_entries,
                        &[],
                        0,
                    );
                    if !candidate_budget.try_accept(cost) {
                        self.end = DrainEnd::Cut {
                            cut: BudgetCut::PostBatchGas {
                                rejected_cost: candidate_budget.standalone_cost(cost),
                            },
                            rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                        };
                        break;
                    }
                    // ── ACCEPT ───────────────────────────────────────
                    let deliveries = match target_entries
                        .iter()
                        .map(eez_protocol::entries::InboundSidecar::try_from)
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|error| error.to_string())
                        .and_then(|inbound| {
                            eez_protocol::system_tx::build_inbound_system_txs(
                                &inbound,
                                stf_cfg,
                                self.live_source.with_index(self.system_txs_appended),
                            )
                        }) {
                        Ok(deliveries) if deliveries.is_empty() && !target_entries.is_empty() => {
                            event!(
                                name: "eez.composer.cc_compose.shape_evicted",
                                Level::WARN,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                entries = target_entries.len(),
                                "every inbound target entry was skipped as foreign, which cannot happen for own-rollup targets; evicting",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                        Ok(deliveries) => deliveries,
                        Err(e) => {
                            event!(
                                name: "eez.composer.cc_compose.shape_evicted",
                                Level::WARN,
                                rollup_id,
                                tx_idx = idx,
                                tx_hash = %held.hash,
                                error = %e,
                                "build_inbound_system_txs rejected the entries; evicting (resubmit required)",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                    };
                    // The delivery re-runs the on-chain claim compare, so this
                    // append IS the verifier: a revert means the claims and the
                    // block disagree and the tx must go.
                    let plans = deliveries
                        .into_iter()
                        .map(eez_protocol::system_tx::PlannedTransaction::Native)
                        .collect::<Vec<_>>();
                    let mut deliveries = Vec::new();
                    if let Err((at, why)) =
                        append_and_execute(&mut self.draft, &plans, &mut deliveries)
                    {
                        if matches!(why, BuildError::Capacity) && !self.sync_txs.is_empty() {
                            self.end = DrainEnd::Cut {
                                cut: BudgetCut::BlockGas(BlockGasCut {
                                    gas_used: self.draft.gas_used(),
                                    declared: eez_primitives::system_tx_gas_limit(
                                        self.draft.gas_limit(),
                                        0,
                                    ),
                                }),
                                rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                            };
                            break;
                        }
                        // A backing-store failure says nothing about the tx —
                        // abort the slot instead of evicting a valid delivery.
                        if matches!(&why, BuildError::Provider(_)) {
                            self.end = DrainEnd::Transient {
                                error: format!("inbound append tx#{idx} at {at}: {why}"),
                                rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                            };
                            break;
                        }
                        event!(
                            name: "eez.composer.cc_compose.append_reverted",
                            Level::WARN,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            appended_idx = at,
                            error = %why,
                            "inbound delivery does not execute on the Sync block prefix; evicting the tx and rebuilding the prefix",
                        );
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        self.draft = match reopen(&self.sync_txs) {
                            Ok(rebuilt) => rebuilt,
                            Err(e) => {
                                self.end = DrainEnd::Transient {
                                    error: format!("Sync block prefix rebuild after tx#{idx}: {e}"),
                                    rest: abort_rest(None, &mut in_iter, Vec::new()),
                                };
                                break;
                            }
                        };
                        continue;
                    }
                    self.system_txs_appended += deliveries.len() as u64;
                    self.sync_txs.extend(deliveries);
                    // The source fork carries the L1 user tx's committed writes;
                    // later inbound sims must observe them (design §4 step 6).
                    self.l1_state.cache = l1_fork.into_cache();

                    let target_count = target_entries.len();
                    self.pending_in.extend(target_entries);
                    event!(
                        name: "eez.composer.cc_compose.tx",
                        Level::INFO,
                        rollup_id,
                        tx_idx = idx,
                        target_count,
                        "composition produced {{target_count}} target(s) for held tx #{{tx_idx}}",
                    );
                    self.budget = candidate_budget;
                    self.survivor_comps.push((composition, held.hash));
                    self.survivors.push((idx, held));
                }
                Err(eez_protocol::ComposerError::Executor(
                    eez_protocol::ExecutorError::Capacity,
                )) if !self.sync_txs.is_empty() => {
                    self.end = DrainEnd::Cut {
                        cut: BudgetCut::BlockGas(BlockGasCut {
                            gas_used: self.draft.gas_used(),
                            declared: eez_primitives::system_tx_gas_limit(
                                self.draft.gas_limit(),
                                0,
                            ),
                        }),
                        rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                    };
                    break;
                }
                Err(e) if sim_error_is_poison(&e) => {
                    event!(
                        name: "eez.composer.cc_compose.poison_evicted",
                        Level::WARN,
                        rollup_id,
                        tx_idx = idx,
                        tx_hash = %held.hash,
                        sender = %held.sender,
                        nonce = held.nonce,
                        error = %e,
                        "held tx fails simulation deterministically (e.g. wrong proxy → EmptyCalls, or revert); evicting — it can never compose, resubmit required",
                    );
                    push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                }
                Err(e) => {
                    // Transient (provider / transport / unavailable) —
                    // abort the slot, re-queue this tx + the remainder.
                    self.end = DrainEnd::Transient {
                        error: format!("compose_crosschain inbound tx#{idx}: {e}"),
                        rest: abort_rest(Some((idx, held)), &mut in_iter, Vec::new()),
                    };
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "native_gas_tests.rs"]
mod native_gas_tests;

#[cfg(test)]
#[path = "candidate_tests.rs"]
mod candidate_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer::tests::held;
    use crate::prover_retry::{actionable_held_tx, validate_actionable_prover_failure};
    use alloy_sol_types::SolValue as _;
    use eez_prover::ActionableProverFailure;

    #[test]
    fn poison_gap_matches_only_same_chain_higher_nonce() {
        let sender = Address::repeat_byte(0xa);
        let other = Address::repeat_byte(0xb);
        let gaps = vec![(sender, Direction::Inbound, 3)];

        assert_eq!(
            poison_gap_for(&gaps, &held(sender, Direction::Inbound, 4, 1)),
            Some(3)
        );
        assert_eq!(
            poison_gap_for(&gaps, &held(sender, Direction::Inbound, 3, 2)),
            None
        );
        assert_eq!(
            poison_gap_for(&gaps, &held(sender, Direction::Outbound, 4, 3)),
            None
        );
        assert_eq!(
            poison_gap_for(&gaps, &held(other, Direction::Inbound, 4, 4)),
            None
        );
    }

    #[test]
    fn push_poison_root_records_gap_once() {
        let sender = Address::repeat_byte(0xc);
        let tx = held(sender, Direction::Inbound, 7, 1);
        let mut poison = Vec::new();
        let mut gaps = Vec::new();

        push_poison_root(&mut poison, &mut gaps, tx.clone());
        push_poison_root(&mut poison, &mut gaps, tx);

        assert_eq!(poison.len(), 2);
        assert_eq!(gaps, vec![(sender, Direction::Inbound, 7)]);
    }

    #[test]
    fn insufficient_target_funds_are_not_poison() {
        let error =
            eez_protocol::ComposerError::Executor(eez_protocol::ExecutorError::InsufficientFunds {
                available: U256::ZERO,
                required: U256::from(1),
            });

        assert!(sim_error_is_insufficient_funds(&error));
        assert!(!sim_error_is_poison(&error));
    }

    #[test]
    fn push_deferred_root_records_nonce_gap_and_index() {
        let sender = Address::repeat_byte(0xd);
        let tx = held(sender, Direction::Outbound, 2, 1);
        let mut deferred = Vec::new();
        let mut gaps = Vec::new();

        push_deferred_root(&mut deferred, &mut gaps, 4, tx.clone());
        push_deferred_root(&mut deferred, &mut gaps, 5, tx);

        assert_eq!(deferred.len(), 2);
        assert_eq!(deferred[0].0, 4);
        assert_eq!(deferred[1].0, 5);
        assert_eq!(gaps, vec![(sender, Direction::Outbound, 2)]);
    }

    #[test]
    fn funding_retry_exhausts_on_the_third_attempt() {
        let sender = Address::repeat_byte(0xd);
        for (attempts, expected, exhausted) in [(0, 1, false), (1, 2, false), (2, 3, true)] {
            let mut tx = held(sender, Direction::Outbound, 0, 1);
            tx.attempts = attempts;
            let (tx, actual_exhausted) = advance_funding_retry(1, tx);
            assert_eq!(tx.attempts, expected);
            assert_eq!(actual_exhausted, exhausted);
        }
    }

    #[test]
    fn funding_retry_limit_evicts_the_full_nonce_suffix() {
        let pool = HeldPool::new();
        let sender = Address::repeat_byte(0xd);
        let mut root = held(sender, Direction::Outbound, 0, 1);
        root.attempts = MAX_BUNDLE_ATTEMPTS - 1;
        let in_flight_suffix = held(sender, Direction::Outbound, 1, 2);
        let queued_suffix = held(sender, Direction::Outbound, 2, 3);
        let opposite_direction = held(sender, Direction::Inbound, 0, 4);
        let independent = held(Address::repeat_byte(0xe), Direction::Outbound, 0, 5);
        pool.push_contiguous(root, 0).unwrap();
        pool.push_contiguous(in_flight_suffix, 0).unwrap();
        pool.push_contiguous(queued_suffix, 0).unwrap();
        let mut deferred: Vec<_> = pool.pop_n(2).into_iter().enumerate().collect();
        pool.push_contiguous(opposite_direction.clone(), 0).unwrap();
        pool.push_contiguous(independent.clone(), 0).unwrap();

        let mut poison = Vec::new();
        let mut poison_gaps = Vec::new();
        let (_, root) = deferred.remove(0);
        let (root, exhausted) = advance_funding_retry(1, root);
        assert!(exhausted);
        push_poison_root(&mut poison, &mut poison_gaps, root);
        assert_eq!(poison.len(), 1);
        assert_eq!(poison_gaps, vec![(sender, Direction::Outbound, 0)]);
        for tx in &poison {
            let _ = pool.evict_chain_at_or_above(tx.sender, tx.direction, tx.nonce);
        }
        requeue_unprocessed(&pool, 1, &poison_gaps, deferred);

        let remaining = pool.pop_all();
        assert_eq!(
            remaining.iter().map(|tx| tx.hash).collect::<Vec<_>>(),
            vec![opposite_direction.hash, independent.hash]
        );
        pool.release_in_flight_batch(&remaining);
    }

    #[test]
    fn inbound_owner_mapping_follows_post_batch_entry_order() {
        fn entry(marker: u8) -> eez_protocol::abi::ExecutionEntrySol {
            eez_protocol::abi::ExecutionEntrySol {
                returnData: Bytes::from(vec![marker]),
                ..Default::default()
            }
        }

        fn composition(
            entries: Vec<eez_protocol::abi::ExecutionEntrySol>,
        ) -> eez_protocol::Composition {
            eez_protocol::Composition {
                source: eez_protocol::SourceComposition {
                    rollup_id: eez_protocol::RollupId(1),
                    batch: eez_protocol::EvmBatch {
                        entries,
                        ..Default::default()
                    },
                },
                targets: Vec::new(),
            }
        }

        let first = held(Address::repeat_byte(0xa), Direction::Inbound, 0, 0xa);
        let second = held(Address::repeat_byte(0xb), Direction::Inbound, 0, 0xb);
        let compositions = vec![
            (composition(vec![entry(0xa1), entry(0xa2)]), first.hash),
            (composition(vec![entry(0xb1)]), second.hash),
        ];

        let outbound = [entry(0x01), entry(0x02)];
        // Canonical postBatch order is anchor, outbound entries, then the
        // inbound entries grouped by their owning composition.
        let mut entries = vec![entry(0)];
        entries.extend(outbound.iter().cloned());
        entries.extend(
            compositions
                .iter()
                .flat_map(|(composition, _)| composition.source.batch.entries.iter().cloned()),
        );
        let batch = eez_protocol::EvmBatch {
            entries,
            ..Default::default()
        };
        assert_eq!(
            batch
                .entries
                .iter()
                .map(|entry| entry.returnData[0])
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 0xa1, 0xa2, 0xb1]
        );

        let survivors = vec![BatchTx::from(&first), BatchTx::from(&second)];
        for (entry_index, expected) in [(4, first.hash), (5, second.hash)] {
            let failure = ActionableProverFailure::Inbound {
                entry_index,
                entry_hash: alloy_primitives::keccak256(batch.entries[entry_index].abi_encode()),
            };
            validate_actionable_prover_failure(failure, &batch, None).unwrap();
            assert_eq!(
                actionable_held_tx(failure, &survivors, outbound.len(), &compositions)
                    .unwrap()
                    .hash,
                expected
            );
        }
    }
}
