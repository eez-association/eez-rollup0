//! The composition side: drain the held pool, simulate, and build the rich
//! Sync block; then carry out what became of it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use alloy_consensus::Header;
use alloy_eips::{BlockNumHash, Encodable2718};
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
    entry_call_bytes, gas_limit_violation, read_lookup_gas, tx_read_budget,
};
use super::nonces::source_nonce;
use super::post_batch::merged_outbound_entry;
use super::{
    CandidateOutcome, ComposeError, Composer, CrossChainWiring, RichSyncBlock, SlotTarget,
    SyncDrain, SyncTicket,
};
use crate::charges::{self, ChargeOutcome, MAX_BUNDLE_ATTEMPTS, SettlementFailureSource};
use crate::disposition::{BatchDisposition, BatchTx};
use crate::held_pool::{Drained, HeldPool, HeldTx};
use crate::ingress::Direction;
use crate::local::{
    BuildError, BuiltSyncBlock, InboundL2TargetSession, L1ParentError, L1SlotState,
    L1TargetSession,
    build::{SyncBlockState, truncated_hex},
    build_sync_block, sync_block_candidates,
};
use crate::optimistic::AttemptCharge;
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
    /// Each rollup's last rich Sync block, which an outcome may ask to
    /// recompose.
    candidates: Mutex<HashMap<u64, Candidate>>,
}

/// A rich Sync block and the slot it was composed for. Its txs are the held
/// txs the pool records as built into `block`.
struct Candidate {
    parent: SealedHeader<Header>,
    timestamp: u64,
    l1_parent: L1BlockRef,
    target: BundleTarget,
    block: BlockNumHash,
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
        match self.drain_and_compose(ticket).await {
            Ok(drain) => Ok(drain),
            // The single process builds on its own head: a parent that left
            // it has nothing to compose on.
            Err(ComposeError::NotReady(_)) => Ok(SyncDrain {
                drained: 0,
                block: None,
            }),
            Err(ComposeError::Failed(error)) => Err(error),
        }
    }

    async fn candidate_outcome(
        &self,
        rollup_id: u64,
        outcome: CandidateOutcome,
    ) -> Result<Option<RichSyncBlock>, String> {
        let (rollup, candidate) = self.take_candidate(rollup_id, &outcome)?;
        match self.settle(rollup_id, rollup, candidate.block, outcome) {
            Some((rest, budget)) => {
                Box::pin(self.recompose(rollup_id, rollup, candidate, rest, budget)).await
            }
            None => Ok(None),
        }
    }

    fn dispose(&self, rollup_id: u64, dispositions: Vec<BatchDisposition>) {
        match self.rollups.get(&rollup_id) {
            Some(rollup) => charges::dispose(rollup_id, &rollup.held_pool, dispositions),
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

/// Evicts `poison`, a culprit the prover named in the rejected `block`, with
/// its nonce-chain suffix.
fn evict_culprit(rollup_id: u64, pool: &HeldPool, block: BlockNumHash, poison: &HeldTx) {
    let evicted = pool.evict_with_later_nonces(poison.hash, Some(block));
    for evicted in evicted {
        event!(
            name: "eez.composer.prover.poison_evicted",
            Level::ERROR,
            event_name = "eez.composer.prover.poison_evicted",
            rollup_id,
            tx_hash = %evicted.hash,
            sender = %evicted.sender,
            direction = ?evicted.direction,
            nonce = evicted.nonce,
            gap_at = poison.nonce,
            "transaction is or follows a prover-attributed nonce; evicting for liveness",
        );
    }
}

/// Counts one settlement failure, which `source` reported, against each of
/// `txs`, the txs of `block`.
fn charge_block(
    pool: &HeldPool,
    rollup_id: u64,
    block: BlockNumHash,
    txs: &[HeldTx],
    source: SettlementFailureSource,
) -> ChargeOutcome {
    let hashes: Vec<TxHash> = txs.iter().map(|tx| tx.hash).collect();
    charges::charge(
        pool,
        rollup_id,
        &hashes,
        block,
        source,
        AttemptCharge::Settlement,
    )
}

/// Count one opaque settlement failure for every tx of a rejected block.
fn charge_opaque_rejection(pool: &HeldPool, rollup_id: u64, block: BlockNumHash, txs: &[HeldTx]) {
    let charged = charge_block(pool, rollup_id, block, txs, SettlementFailureSource::Prover);
    event!(
        name: "eez.composer.prover.failure_recovered",
        Level::WARN,
        rollup_id,
        charged = charged.charged,
        evicted = charged.evicted,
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
/// `postAndVerifyBatch`, so the budget charges for it. Fourth is
/// [`eez_protocol::CompositionBuilder::read_positions`]. Fifth is the gas the
/// source tx had left. L1-to-L2 reads consume `read_budget` even if the source
/// transaction fails.
///
/// # Errors
///
/// Source-side executor failures and composition/finalize failures, classified
/// by the drain as poison, state-dependent, or transient.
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
    read_budget: &mut u64,
) -> eez_protocol::ComposerResult<(
    eez_protocol::Composition,
    SlotSessions,
    u64,
    Vec<usize>,
    u64,
)> {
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

    let mut builder = eez_protocol::CompositionBuilder::new(entry_rollup_id, rollups)
        .with_sessions(sessions)
        .with_read_budget(*read_budget);
    let simulated =
        entry_client.simulate_source_tx_on(raw_tx.to_vec(), &mut builder, source_state, source_env);
    *read_budget = read_budget.saturating_sub(builder.read_gas_used().unwrap_or_default());
    let gas_left = simulated.map_err(eez_protocol::CompositionError::from)?;
    let recorded_count = builder.recorded_count();
    let target_gas = builder.recorded_gas_used();
    let read_positions = builder.read_positions();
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
        // fault, so the slot aborts rather than evicting.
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

    Ok((composition, sessions, target_gas, read_positions, gas_left))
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
    /// The call or blob byte budget.
    Bytes,
}

/// How the cross-chain drain ended. The first cut or failure ends it, so at
/// most one of a cut or a transient abort can happen. A tx set aside for its
/// bytes is no cut. Every tx it did not accept or evict stays held, uncharged.
enum DrainEnd {
    /// No cut or transient abort ended the drain early.
    Complete,
    /// A budget cut: `rest` is the tx that did not fit plus everything after
    /// it.
    Cut {
        cut: BudgetCut,
        rest: Vec<(usize, HeldTx)>,
    },
    /// A transient failure aborts the slot.
    Transient { error: String },
}

/// Classify a [`compose_crosschain`] failure. `true` = DETERMINISTIC:
/// the composition is structurally invalid for this tx (no cross-chain
/// call / revert / bad encoding), so the tx is poison and must be
/// evicted before it can enter — and perpetually drop — a bundle.
/// `false` = STATE-DEPENDENT OR TRANSIENT, which a retry may clear. The drain
/// handles insufficient funds separately; other non-poison errors abort the
/// slot. Capacity is deferred before this classification when an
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
            "temporarily underfunded outbound tx stays held for a later slot",
        );
    }
    (tx, exhausted)
}

/// Drop the drain indices, in the pool's order. The drain composes in two
/// direction phases, so its survivors must be re-sorted.
fn in_pool_order(mut txs: Vec<(usize, HeldTx)>) -> Vec<HeldTx> {
    txs.sort_by_key(|(idx, _)| *idx);
    txs.into_iter().map(|(_, tx)| tx).collect()
}

/// What a budget cut leaves for later slots: the tx that did not fit and the
/// rest of its phase.
fn cut_rest(
    failing: (usize, HeldTx),
    rest_of_phase: &mut impl Iterator<Item = (usize, HeldTx)>,
) -> Vec<(usize, HeldTx)> {
    std::iter::once(failing).chain(rest_of_phase).collect()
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
    /// Steady Sync slot: drain the usable held txs and compose them into a
    /// rich Sync block. Nothing is drained while every held tx is built into
    /// a block that stands on the chain of the ticket's parent, nor unless its
    /// L1 node holds the ticket's L1 parent as its best block when the drain
    /// starts. A tx the composition does not accept or evict stays held,
    /// uncharged.
    ///
    /// # Errors
    ///
    /// [`ComposeError::NotReady`] when the ticket's parent is not this
    /// composer's canonical block at its height; [`ComposeError::Failed`]
    /// when a step fails.
    pub async fn drain_and_compose(&self, ticket: SyncTicket) -> Result<SyncDrain, ComposeError> {
        let SyncTicket {
            rollup_id,
            parent,
            timestamp,
            l1_parent,
            target,
            budget,
            cursor,
        } = ticket;
        let rollup = self.rollups.get(&rollup_id).ok_or_else(|| {
            ComposeError::Failed(format!("unknown rollup_id {rollup_id} in compose_sync"))
        })?;
        let pool = rollup.held_pool.as_ref();
        let held = pool.len();
        // Only a drain composes against L1, so an empty pool pins nothing. The
        // cap bounds how many held txs one bundle attempts; L1 block gas
        // remains the hard protocol constraint, so deployments may need a
        // lower cap.
        let (l1_state, drained) = if held == 0 {
            (None, Drained::default())
        } else {
            self.drain(rollup_id, rollup, &parent, l1_parent, budget.max_user_txs)?
        };
        let Drained {
            usable,
            standing,
            waiting,
            skipped,
        } = drained;
        // An empty drain composes nothing, and the batcher posts a minimal
        // postBatch whose leading immediate entry advances L1's stored root to
        // the empty Sync block's final state root, so L1's view keeps pace with
        // L2.
        let drained_count = usable.len();
        event!(
            name: "eez.composer.sync_slot.drain",
            Level::INFO,
            event_name = "eez.composer.sync_slot.drain",
            rollup_id,
            cursor,
            parent_number = parent.number(),
            l1_parent.number = l1_parent.number,
            l1_parent.hash = %l1_parent.hash,
            held,
            standing,
            waiting,
            skipped,
            drained_count,
            "drained held pool at Sync slot",
        );
        let Some(l1_state) = l1_state else {
            return Ok(SyncDrain {
                drained: 0,
                block: None,
            });
        };

        // Process held transactions through simulation. The cross-chain path
        // computes per-effect roots and stitches state updates so their final
        // endpoint equals the locally built Sync-block root.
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
            usable,
            slot,
            l1_state,
            budget,
        ))
        .await
        .map_err(ComposeError::Failed)?;
        if let Some(rich) = &composed {
            let candidate = Candidate {
                parent,
                timestamp,
                l1_parent,
                target,
                block: rich.header.num_hash(),
            };
            self.hold(rollup_id, pool, rich, candidate);
        }
        Ok(SyncDrain {
            drained: drained_count,
            block: composed,
        })
    }

    /// Classifies `rollup`'s held txs for a ticket on `parent` and
    /// `l1_parent` ([`HeldPool::drain`]) and takes up to `max` usable ones,
    /// with the L1 state pinned at `l1_parent`. No L1 state, and nothing
    /// usable, when every held tx is built into a block that stands on the
    /// parent's chain, which pins nothing, or, logged, when its L1 node does
    /// not hold `l1_parent` as its best block.
    ///
    /// # Errors
    ///
    /// [`ComposeError::NotReady`] when `parent` is not this node's canonical
    /// block at its height, [`ComposeError::Failed`] when that block or this
    /// composer's L1 node cannot be read or a parent's state cannot be opened;
    /// both logged.
    fn drain(
        &self,
        rollup_id: u64,
        rollup: &RollupPool<L2>,
        parent: &SealedHeader<Header>,
        l1_parent: L1BlockRef,
        max: usize,
    ) -> Result<(Option<L1SlotState>, Drained), ComposeError> {
        let l2 = rollup.l2_provider.as_ref();
        let pool = rollup.held_pool.as_ref();
        let parent_ref = parent.num_hash();
        // The block-hash reads that decide whether a block stands describe the
        // parent's chain only while the parent is canonical.
        let canonical = l2.block_hash(parent_ref.number).map_err(|error| {
            event!(
                name: "eez.composer.drain.parent_unread",
                Level::WARN,
                event_name = "eez.composer.drain.parent_unread",
                rollup_id,
                parent.number = parent_ref.number,
                parent.hash = %parent_ref.hash,
                %error,
                "not draining: cannot read the canonical block at the ticket's parent height #{{parent.number}}: {{error}}",
            );
            ComposeError::Failed(format!(
                "cannot read the canonical block at the ticket's parent height #{}: {error}",
                parent_ref.number
            ))
        })?;
        if canonical != Some(parent_ref.hash) {
            event!(
                name: "eez.composer.drain.parent_not_canonical",
                Level::WARN,
                event_name = "eez.composer.drain.parent_not_canonical",
                rollup_id,
                parent.number = parent_ref.number,
                parent.hash = %parent_ref.hash,
                canonical = ?canonical,
                "not draining: the ticket's parent #{{parent.number}} is not this node's canonical block at its height",
            );
            return Err(ComposeError::NotReady(format!(
                "the ticket's parent #{} {} is not this composer's canonical block at its height",
                parent_ref.number, parent_ref.hash
            )));
        }
        // Each block is read once per drain, so the check below and the drain
        // find the same blocks standing.
        let mut standing_blocks: HashMap<BlockNumHash, bool> = HashMap::new();
        let mut stands = |block: BlockNumHash| {
            *standing_blocks.entry(block).or_insert_with(|| {
                if block.number > parent_ref.number {
                    return false;
                }
                match l2.block_hash(block.number) {
                    Ok(hash) => hash == Some(block.hash),
                    // Unread, the block is taken to stand: its txs wait a slot.
                    Err(error) => {
                        event!(
                            name: "eez.composer.drain.block_unread",
                            Level::WARN,
                            event_name = "eez.composer.drain.block_unread",
                            rollup_id,
                            block.number = block.number,
                            block.hash = %block.hash,
                            %error,
                            "cannot read the canonical block at #{{block.number}}; its held txs are not drained this slot",
                        );
                        true
                    }
                }
            })
        };
        // With every held tx settled by its standing block, none is usable and
        // there is nothing to pin the L1 parent for.
        if !pool.holds_tx_outside_standing_blocks(&mut stands) {
            let standing = Drained {
                standing: pool.len(),
                ..Drained::default()
            };
            return Ok((None, standing));
        }
        let Some(l1_state) = self
            .pin_l1_parent(rollup_id, l1_parent)
            .map_err(ComposeError::Failed)?
        else {
            return Ok((None, Drained::default()));
        };
        let states = l2
            .state_by_block_hash(parent_ref.hash)
            .map_err(|e| format!("L2 parent state: {e}"))
            .and_then(|l2_state| {
                self.cross_chain
                    .local
                    .l1_entry
                    .chain_provider()
                    .provider
                    .state_by_block_hash(l1_state.anchor.hash())
                    .map(|l1| (l2_state, l1))
                    .map_err(|e| format!("L1 parent state: {e}"))
            });
        let (l2_parent_state, l1_parent_state) = match states {
            Ok(states) => states,
            Err(error) => {
                event!(
                    name: "eez.composer.drain.state_unavailable",
                    Level::WARN,
                    event_name = "eez.composer.drain.state_unavailable",
                    rollup_id,
                    %error,
                    "not draining: a parent's state cannot be opened: {{error}}",
                );
                return Err(ComposeError::Failed(format!(
                    "a parent's state cannot be opened: {error}"
                )));
            }
        };
        let nonce = |sender: Address, direction: Direction| {
            let state = match direction {
                Direction::Inbound => l1_parent_state.as_ref(),
                Direction::Outbound => l2_parent_state.as_ref(),
            };
            source_nonce(state, rollup_id, sender, direction)
        };
        let drained = pool.drain(rollup_id, max, &mut stands, nonce);
        Ok((Some(l1_state), drained))
    }

    /// Compose the drained transactions in canonical order over the slot's
    /// chained execution contexts, the L1 one `l1_state`, and build the rich
    /// Sync block. `None` when nothing survived or a systemic step failed,
    /// after the poison is evicted.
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
    ) -> Result<Option<RichSyncBlock>, String> {
        let SlotTarget {
            parent_header,
            timestamp,
            fee_recipient: suggested_fee_recipient,
            bundle_target,
        } = slot;
        let ctx = cc.exec_ctx.as_ref();
        let rollup = self
            .rollups
            .get(&rollup_id)
            .ok_or_else(|| format!("unknown rollup_id {rollup_id} in compose_cross_chain_batch"))?;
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
        // a transient failure aborts the slot and degrades to minimal; every
        // tx not accepted or evicted stays held.
        if drained.is_empty() {
            return Ok(None);
        }

        // Applied here, before classification, so a blob budget that could not
        // be sized leaves the drain untouched.
        let budget = PostBatchGasBudget::try_from(budget)?;
        // ── Slot execution contexts (design §2) ──────────────────────
        // One L1 state pinned at the anchor and one live Sync-block prefix,
        // both advanced only by accepted transactions. Failing to open the
        // prefix or the gas cap is transient: nothing has been consumed.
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
                Ok((draft, cap, live_source))
            });
        let (draft, inbound_gas_limit_cap, live_source) = match slot_ctx {
            Ok(contexts) => contexts,
            Err(e) => {
                event!(
                    name: "eez.composer.phase2.slot_setup_failed",
                    Level::WARN,
                    rollup_id,
                    error = %e,
                    drained = drained.len(),
                    "slot execution contexts unavailable; the drained txs stay held, degrading to minimal postBatch",
                );
                return Ok(None);
            }
        };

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
            target: bundle_target,
            l1_state,
            draft,
            sync_txs: Vec::new(),
            system_txs_appended: 0,
            survivors: Vec::with_capacity(drained.len()),
            survivor_comps: Vec::with_capacity(drained.len()),
            read_positions: Vec::new(),
            pending_out: Vec::new(),
            pending_in: Vec::new(),
            outbound_entries: Vec::new(),
            outbound_target_gas: 0,
            escrow_remaining: None,
            poison: Vec::new(),
            poison_gaps: Vec::new(),
            funding_deferred: Vec::new(),
            funding_gaps: Vec::new(),
            bytes_gaps: Vec::new(),
            sent_to_back: Vec::new(),
            set_aside_gas: 0,
            range_budget: budget,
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
        // An outbound cut leaves the inbounds for later slots too.
        match &mut drain.end {
            DrainEnd::Cut { rest, .. } => rest.append(&mut inbounds),
            DrainEnd::Transient { .. } => {}
            DrainEnd::Complete => {
                drain.compose_inbound(cc, &stf_cfg, inbound_gas_limit_cap, reopen, inbounds);
            }
        }
        Ok(self.finish_cross_chain_batch(rollup, slot, &stf_cfg, drain))
    }

    /// Settle the drain: run the budget-cut and poison dispositions, keep the
    /// funding charges, then build the Sync block from the accepted prefix —
    /// or `None`, for a minimal postBatch, when nothing survived or a systemic
    /// step failed. Every tx not accepted or evicted stays held.
    fn finish_cross_chain_batch(
        &self,
        rollup: &RollupPool<L2>,
        slot: SlotTarget<'_>,
        stf_cfg: &eez_protocol::system_tx::SystemTxContext,
        mut drain: CrossChainDrain,
    ) -> Option<RichSyncBlock> {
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
            mut survivor_comps,
            read_positions,
            pending_out,
            pending_in,
            outbound_entries,
            outbound_target_gas,
            poison,
            funding_deferred,
            sent_to_back,
            end,
            ..
        } = drain;

        // Evict the poison txs' gapped higher nonces from the pool — once
        // a sender's nonce N is evicted, N+1.. can never land. A replacement
        // admitted at N during the drain leaves no gap, and stays.
        for tx in &poison {
            let evicted = pool.evict_with_later_nonces(tx.hash, None);
            // Still held, it was spared with its block, which the held pool logged.
            if evicted.is_empty() && pool.contains(&tx.hash) {
                continue;
            }
            if evicted.is_empty() {
                event!(
                    name: "eez.composer.cc_compose.poison_not_held",
                    Level::INFO,
                    event_name = "eez.composer.cc_compose.poison_not_held",
                    rollup_id,
                    tx_hash = %tx.hash,
                    sender = %tx.sender,
                    nonce = tx.nonce,
                    direction = ?tx.direction,
                    "poison transaction {{tx_hash}} is no longer held: replaced at its nonce, dropped or evicted since the drain took it; nothing evicted",
                );
                continue;
            }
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
            // The drain logged the poison it met itself.
            for t in evicted
                .iter()
                .filter(|t| !poison.iter().any(|met| met.hash == t.hash))
            {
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
        // A funding deferral charged its root an attempt.
        let funding_deferred: Vec<HeldTx> =
            funding_deferred.into_iter().map(|(_, tx)| tx).collect();
        pool.keep_counts(&funding_deferred);
        // Left in front, enough of them would be all that each drain takes.
        pool.send_to_back(&sent_to_back);

        // ── Transient abort: the drained txs stay held; minimal. ──
        if let DrainEnd::Transient { error } = end {
            event!(
                name: "eez.composer.phase2.transient",
                Level::WARN,
                rollup_id,
                error = %error,
                survivors = survivors.len(),
                "transient compose failure; the drained txs stay held, degrading to minimal postBatch this slot",
            );
            return None;
        }

        // Nothing composed (all evicted or deferred). Still post a minimal
        // batch so L1 keeps tracking L2's progression.
        if survivors.is_empty() {
            event!(
                name: "eez.composer.phase2.all_poison",
                Level::WARN,
                rollup_id,
                evicted = poison.len(),
                "no held tx survived the drain (deterministic failure, temporarily underfunded, or over the gas budget); emitting minimal postBatch",
            );
            return None;
        }

        // Past the drain the pool's order is all that matters again.
        let survivors: Vec<HeldTx> = in_pool_order(survivors);

        // Reconstruct canonical plans independently of the accepted byte list,
        // using the actual preceding gas recorded by the draft. A mismatch
        // aborts posting without re-executing the block.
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
                    "build_cross_chain_sync_pairs failed; survivors stay held, degrading to minimal postBatch",
                );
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
                "the incrementally appended Sync block disagrees with the canonical rebuild — a composer bug, never bad input; survivors stay held, degrading to minimal postBatch",
            );
            return None;
        }

        // ── Build the rich Sync block + postBatch from survivors. A ──
        // ── build / prepare failure here is systemic (not one tx) →  ──
        // ── survivors stay held; degrade to minimal.                 ──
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
                    "build_sync_block failed; survivors stay held, degrading to minimal postBatch",
                );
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
                "a Sync-block tx reverted in the final build although it succeeded when appended; survivors stay held, degrading to minimal postBatch",
            );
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
                    "sync_block_candidates failed; survivors stay held, degrading to minimal postBatch",
                );
                return None;
            }
        };
        // L1 answers a read only while the rollup's root is the one it ran on:
        // the root its last preceding effect left, else the anchor's.
        let reads = survivor_comps
            .iter_mut()
            .flat_map(|(composition, _)| &mut composition.source.batch.staticEntries);
        for (read, effects_before) in reads.zip(read_positions) {
            // A read left without a root is refused when the batch is built.
            let root = match effects_before.checked_sub(1) {
                None => Some(candidates.anchor),
                Some(last) => candidates.per_effect.get(last).copied(),
            };
            read.expectedRoots = root
                .map(|root| eez_protocol::abi::ExpectedRootPerRollupSol {
                    rollupId: rollup_id,
                    root,
                })
                .into_iter()
                .collect();
        }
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
        };
        Some(rich)
    }

    /// Records `rich`'s block on the held txs it carries and keeps it as
    /// `rollup_id`'s last rich Sync block, in place of the one before.
    fn hold(&self, rollup_id: u64, pool: &HeldPool, rich: &RichSyncBlock, candidate: Candidate) {
        let reads_only: Vec<TxHash> = rich
            .compositions
            .iter()
            .filter(|(composition, _)| {
                let source = &composition.source;
                source.rollup_id.is_mainnet() && source.batch.entries.is_empty()
            })
            .map(|(_, hash)| *hash)
            .collect();
        let with_entries: Vec<TxHash> = rich
            .txs
            .iter()
            .map(|tx| tx.hash)
            .filter(|hash| !reads_only.contains(hash))
            .collect();
        pool.record_block(&with_entries, candidate.block);
        pool.record_reads_only(&reads_only, candidate.block);
        self.candidates
            .lock()
            .expect("candidates mutex poisoned")
            .insert(rollup_id, candidate);
    }

    /// Takes `rollup_id`'s last rich Sync block for `outcome`, logged when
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

    /// Carries out what became of `block`, a rich Sync block of `rollup_id`,
    /// on the held txs built into it: a refused block, a failed proof that
    /// charges and a rejection without a culprit charge each an attempt. After
    /// a rejection naming one of them, the culprit leaves with its nonce
    /// suffix, and the rest are returned with the budget to recompose them
    /// against.
    fn settle(
        &self,
        rollup_id: u64,
        rollup: &RollupPool<L2>,
        block: BlockNumHash,
        outcome: CandidateOutcome,
    ) -> Option<(Vec<HeldTx>, BatchBudget)> {
        let pool = rollup.held_pool.as_ref();
        let txs = pool.built_into(block);
        match outcome {
            CandidateOutcome::Staged { .. } | CandidateOutcome::NotPosted => {}
            CandidateOutcome::BlockRefused => {
                let charged =
                    charge_block(pool, rollup_id, block, &txs, SettlementFailureSource::Reth);
                event!(
                    name: "eez.composer.candidate.block_refused",
                    Level::WARN,
                    event_name = "eez.composer.candidate.block_refused",
                    rollup_id,
                    block.number = block.number,
                    block.hash = %block.hash,
                    charged = charged.charged,
                    evicted = charged.evicted,
                    "the sequencer's reth refused the rich Sync block {{block.number}}; each of its txs is charged an attempt: {{charged}} stay held, {{evicted}} evicted",
                );
            }
            CandidateOutcome::ProverFailed { charge_attempt } => {
                // An unavailable backend has not rejected these txs.
                let charged = if charge_attempt {
                    charge_block(
                        pool,
                        rollup_id,
                        block,
                        &txs,
                        SettlementFailureSource::Prover,
                    )
                } else {
                    ChargeOutcome::default()
                };
                event!(
                    name: "eez.composer.prover.failure_recovered",
                    Level::WARN,
                    rollup_id,
                    charge_attempt,
                    charged = charged.charged,
                    evicted = charged.evicted,
                    "prover failure recovered",
                );
            }
            CandidateOutcome::Rejected { culprit: None, .. } => {
                charge_opaque_rejection(pool, rollup_id, block, &txs);
            }
            CandidateOutcome::Rejected {
                culprit: Some(culprit),
                budget,
            } => {
                let Some(poison) = txs.iter().find(|tx| tx.hash == culprit) else {
                    event!(
                        name: "eez.composer.prover.culprit_unknown",
                        Level::ERROR,
                        rollup_id,
                        culprit = %culprit,
                        "the named culprit is not among the block's txs; counting one opaque settlement failure",
                    );
                    charge_opaque_rejection(pool, rollup_id, block, &txs);
                    return None;
                };
                evict_culprit(rollup_id, pool, block, poison);
                return Some((pool.built_into(block), budget));
            }
        }
        None
    }

    /// Carries out what became of `block`, a rich Sync block this composer
    /// built for `rollup_id`, on the held txs built into it, as
    /// [`Composer::candidate_outcome`] does, and composes nothing: after a
    /// rejection naming a culprit, the rest of its txs stay held for the next
    /// Sync slot. A composer process does this; its sequencer proves another
    /// composer's block in the meantime.
    pub fn apply_outcome(&self, rollup_id: u64, block: BlockNumHash, outcome: CandidateOutcome) {
        let Some(rollup) = self.rollups.get(&rollup_id) else {
            unknown_rollup(rollup_id, "apply_outcome");
            return;
        };
        if let Some((rest, _)) = self.settle(rollup_id, rollup, block, outcome) {
            event!(
                name: "eez.composer.candidate.rejected",
                Level::INFO,
                event_name = "eez.composer.candidate.rejected",
                rollup_id,
                block.number = block.number,
                block.hash = %block.hash,
                held = rest.len(),
                "the prover rejected the rich Sync block {{block.number}} naming a culprit; its {{held}} other txs stay held, uncharged, for the next Sync slot",
            );
        }
    }

    /// Whether composing `rollup_id`'s Sync block against `l1_parent` should
    /// wait: the rollup holds a tx, inbound or outbound, built into no block
    /// on the canonical chain and not waiting for its passed nonce, which a
    /// drain may take into a block composed against `l1_parent`, and this
    /// composer's L1 node has no block at the parent's number yet.
    pub fn awaits_l1_parent(&self, rollup_id: u64, l1_parent: L1BlockRef) -> bool {
        let holds_drainable = self
            .rollups
            .get(&rollup_id)
            .is_some_and(|rollup| rollup.held_pool.holds_tx_a_drain_may_take());
        holds_drainable
            && matches!(
                L1SlotState::open(&self.cross_chain.local.l1_entry, l1_parent),
                Err(L1ParentError::NotBest { best }) if best.number < l1_parent.number
            )
    }

    /// This composer's L1 state pinned at `l1_parent`, the block a slot's
    /// bundle is built on. `None`, logged, when this composer's L1 node does
    /// not hold it as its best block.
    ///
    /// # Errors
    ///
    /// When this composer's L1 node cannot be read; logged.
    fn pin_l1_parent(
        &self,
        rollup_id: u64,
        l1_parent: L1BlockRef,
    ) -> Result<Option<L1SlotState>, String> {
        let error = match L1SlotState::open(&self.cross_chain.local.l1_entry, l1_parent) {
            Ok(l1_state) => return Ok(Some(l1_state)),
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
        match error {
            L1ParentError::NotBest { .. } => Ok(None),
            L1ParentError::Read(_) => Err(format!(
                "cannot read this composer's L1 node at the L1 parent #{}: {error}",
                l1_parent.number
            )),
        }
    }

    /// Recompose `rest`, the txs of `candidate` that a rejection naming a
    /// culprit left, for the same slot against `budget`. Every tx the
    /// recomposition does not accept or evict stays held.
    async fn recompose(
        &self,
        rollup_id: u64,
        rollup: &RollupPool<L2>,
        candidate: Candidate,
        rest: Vec<HeldTx>,
        budget: BatchBudget,
    ) -> Result<Option<RichSyncBlock>, String> {
        let Candidate {
            parent,
            timestamp,
            l1_parent,
            target,
            ..
        } = candidate;
        // Each recursive attempt receives strictly fewer held transactions,
        // bounding recomposition by the original drain size. Exact-slot
        // attempts also retain the timestamp-based proof cutoff.
        let Some(l1_state) = self.pin_l1_parent(rollup_id, l1_parent)? else {
            return Ok(None);
        };
        let slot = SlotTarget {
            parent_header: &parent,
            timestamp,
            fee_recipient: rollup.config.fee_recipient,
            bundle_target: target,
        };
        let retrying = rest.len();
        let recomposed = Box::pin(self.compose_cross_chain_batch(
            &self.cross_chain,
            rollup_id,
            rest,
            slot,
            l1_state,
            budget,
        ))
        .await;
        match recomposed {
            Ok(composed) => {
                if let Some(rich) = &composed {
                    let candidate = Candidate {
                        parent,
                        timestamp,
                        l1_parent,
                        target,
                        block: rich.header.num_hash(),
                    };
                    self.hold(rollup_id, rollup.held_pool.as_ref(), rich, candidate);
                }
                Ok(composed)
            }
            Err(error) => {
                event!(
                    name: "eez.composer.prover.recompose_failed",
                    Level::ERROR,
                    rollup_id,
                    error = %error,
                    retrying,
                    "recomposition failed before classifying its txs; they stay held",
                );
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
    /// The L1 block the bundle targets; L1 simulations run as that block.
    target: BundleTarget,
    l1_state: L1SlotState,
    draft: SyncBlockState,
    /// The Sync block's txs in canonical order, exactly as accepted: the
    /// list the prefix is rebuilt from and the keystone assert compares the
    /// canonical rebuild against.
    sync_txs: Vec<Bytes>,
    /// One ordinal per complete native group in the original candidate.
    system_txs_appended: u64,
    /// Drain indices ride along so the survivors come back in pool order
    /// across the two direction phases.
    survivors: Vec<(usize, HeldTx)>,
    /// Inbound survivors' compositions (their `source.batch` = the L1
    /// deferred entries) feed `prepare_post_batch_raw`'s merge.
    /// Keep each inbound composition attached to its HeldTx. The same
    /// compositions feed batch assembly and actionable entry resolution.
    survivor_comps: Vec<(eez_protocol::Composition, B256)>,
    /// How many of the block's effects precede each read in `survivor_comps`,
    /// in order.
    read_positions: Vec<usize>,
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
    /// The txs set aside for their bytes; their senders' later nonces wait
    /// with them, and the other held txs still settle.
    bytes_gaps: Vec<(Address, Direction, u64)>,
    /// Those of them that do not fit beside the committed range alone.
    sent_to_back: Vec<TxHash>,
    /// Gas limits of the txs this phase simulated only to set them aside; see
    /// [`Self::defer_for_bytes`].
    set_aside_gas: u64,
    /// `budget` before any held tx.
    range_budget: PostBatchGasBudget,
    /// Gas and bytes, not the tx cap, bound this bundle; overflow stays
    /// held for later slots.
    budget: PostBatchGasBudget,
    /// Set by the cut or transient abort that ended the drain, if any.
    end: DrainEnd,
}

impl CrossChainDrain {
    /// Sets `held` aside for a later slot, uncharged, as `entry_bytes` and the
    /// DA of `entries` and `reads` do not fit now. It keeps its place in the held pool if
    /// they fit beside the committed range alone, so a later drain takes it
    /// first. Counts `simulated_gas`, its gas limit if it was simulated, and
    /// returns whether its phase ends: the txs so set aside declare a whole L2
    /// block's gas, and more would use up the slot's time.
    fn defer_for_bytes(
        &mut self,
        idx: usize,
        held: &HeldTx,
        entry_bytes: usize,
        entries: &[eez_protocol::abi::ExecutionEntrySol],
        reads: &[eez_protocol::abi::StaticExecutionEntrySol],
        simulated_gas: u64,
    ) -> bool {
        let user = (held.direction == Direction::Outbound).then_some(&held.raw_tx);
        let mut range = self.range_budget;
        let fits_alone = matches!(
            range.try_accept_da(self.rollup_id, entry_bytes, entries, reads, user),
            Ok(BlockGasFit::Accept)
        );
        self.set_aside_gas = self.set_aside_gas.saturating_add(simulated_gas);
        event!(
            name: "eez.composer.cc_compose.bytes_deferred",
            Level::INFO,
            rollup_id = self.rollup_id,
            tx_idx = idx,
            tx_hash = %held.hash,
            sender = %held.sender,
            nonce = held.nonce,
            fits_alone,
            blob = ?self.budget.blob,
            call = ?self.budget.call,
            set_aside_gas = self.set_aside_gas,
            "held transaction does not fit the calldata or blob bytes left; it waits with its sender's later nonces",
        );
        self.bytes_gaps
            .push((held.sender, held.direction, held.nonce));
        if !fits_alone {
            self.sent_to_back.push(held.hash);
        }
        self.set_aside_gas >= self.draft.gas_limit()
    }

    /// Whether the bytes left cannot take even the raw tx of an outbound
    /// `held`, which its batch carries beside its entries: simulating it is no
    /// use. False when they are full or no slot could take it, which its
    /// simulation decides.
    fn raw_tx_waits(&self, held: &HeldTx) -> bool {
        let mut least = self.budget;
        !least.bytes_full()
            && matches!(
                least.try_accept_da(self.rollup_id, 0, &[], &[], Some(&held.raw_tx)),
                Ok(BlockGasFit::Defer)
            )
    }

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
                BudgetCut::BlockGas(_) | BudgetCut::Bytes => 0,
            };
            if accepted_count == 0 && !matches!(cut, BudgetCut::Bytes) {
                // It lost against the whole budget, so no slot is roomier and
                // keeping it would block the queue forever. It sits first.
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
            } else if matches!(cut, BudgetCut::Bytes) {
                event!(
                    name: "eez.composer.sync_slot.blob_budget_cut",
                    Level::INFO,
                    rollup_id,
                    accepted_count,
                    deferred_count,
                    blob = ?self.budget.blob,
                    call = ?self.budget.call,
                    "calldata or blob byte budget reached; remaining held transactions stay queued",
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
            if poison_gap_for(&self.bytes_gaps, &held).is_some() {
                // It waits, held, behind the tx that was set aside.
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

            if self.raw_tx_waits(&held) {
                self.defer_for_bytes(idx, &held, 0, &[], &[], 0);
                continue;
            }

            let contexts =
                L1TargetSession::new(&self.l1_state, local.l1_entry.clone(), self.target)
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
                // An L2 transaction makes no L1-to-L2 read.
                &mut 0,
            );
            match sim {
                Ok((composition, mut sessions, target_gas, _, _)) => {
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
                                rest: cut_rest((idx, held), &mut out_iter),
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
                    // One merged entry in `batch.entries`, as the final check
                    // counts it; DA still carries each call with its result.
                    let settled = merged_outbound_entry(rollup_id, &l1_entries);
                    let entry_bytes = entry_call_bytes(std::slice::from_ref(&settled), &[]);
                    match candidate_budget.try_accept_da(
                        rollup_id,
                        entry_bytes,
                        &l1_entries,
                        &[],
                        Some(&held.raw_tx),
                    ) {
                        Ok(BlockGasFit::Accept) => {}
                        Ok(BlockGasFit::Unfittable) => {
                            event!(
                                name: "eez.composer.cc_compose.blob_unfittable",
                                Level::WARN,
                                rollup_id,
                                tx_hash = %held.hash,
                                "held transaction alone exceeds the postBatch's calldata or blob capacity; evicting its nonce suffix",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                        Ok(BlockGasFit::Defer) if self.budget.bytes_full() => {
                            self.end = DrainEnd::Cut {
                                cut: BudgetCut::Bytes,
                                rest: cut_rest((idx, held), &mut out_iter),
                            };
                            break;
                        }
                        Ok(BlockGasFit::Defer) => {
                            if self.defer_for_bytes(
                                idx,
                                &held,
                                entry_bytes,
                                &l1_entries,
                                &[],
                                user_declared,
                            ) {
                                break;
                            }
                            continue;
                        }
                        Err(error) => {
                            self.end = DrainEnd::Transient { error };
                            break;
                        }
                    }
                    // Gate before accept: this entry settles inline, so over
                    // the cap the whole bundle dies silently (invariant 7).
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
                            rest: cut_rest((idx, held), &mut out_iter),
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
                                    rest: cut_rest((idx, held), &mut out_iter),
                                };
                                break;
                            }
                            // A backing-store failure says nothing about the tx —
                            // abort the slot instead of evicting a valid pair.
                            if matches!(&why, BuildError::Provider(_)) {
                                self.end = DrainEnd::Transient {
                                    error: format!("outbound append tx#{idx} at {at}: {why}"),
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
        // Its own: outbounds that do not fit must not hold up the inbounds.
        self.set_aside_gas = 0;
        // ── PHASE 2 — INBOUND (L1→L2) ────────────────────────────────
        // Source-sim runs the L1 user tx on a fork of the state; the L2 side
        // probes the canonical delivery on a fork of the block and reads the
        // claim off the real `EEZL2 → proxy` frame. On accept the delivery
        // extends the block and the source fork's writes become the state.
        // Skipped after a phase-1 abort or cut; these txs stay held.
        // Reads use no block gas, so they get an allowance of their own, as
        // large as the block's. A failed probe spends it too, up to one tx's
        // share.
        let mut read_budget = self.draft.gas_limit();
        let tx_read_budget = tx_read_budget(read_budget);
        // Reading txs left held for a later slot, whose later nonces wait too.
        let mut read_gaps = Vec::new();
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
            if let Some(gap_at) = poison_gap_for(&read_gaps, &held) {
                event!(
                    name: "eez.composer.cc_compose.inbound_read_chain_deferred",
                    Level::INFO,
                    rollup_id,
                    tx_idx = idx,
                    tx_hash = %held.hash,
                    sender = %held.sender,
                    nonce = held.nonce,
                    gap_at,
                    "same-sender tx above a deferred reading nonce; holding for a later slot",
                );
                continue;
            }

            if poison_gap_for(&self.bytes_gaps, &held).is_some() {
                // It waits, held, behind the tx that was set aside.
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
                        .fork_state(&local.l1_entry, self.target)
                        .map(|source| (probe, source))
                        .map_err(|e| format!("L1SlotState::fork_state: {e}"))
                });
            let (probe, (mut l1_fork, l1_env)) = match contexts {
                Ok(contexts) => contexts,
                Err(e) => {
                    self.end = DrainEnd::Transient {
                        error: format!("inbound execution contexts tx#{idx}: {e}"),
                    };
                    break;
                }
            };
            let sessions = seed_session(eez_protocol::RollupId(rollup_id), probe);
            let allowance = read_budget.min(tx_read_budget);
            let mut unspent = allowance;
            let sim = compose_crosschain(
                cc,
                cc.entry_rollup_id,
                &local.l1_entry,
                held.raw_tx.as_ref(),
                sessions,
                &mut l1_fork,
                &l1_env,
                &mut unspent,
            );
            read_budget -= allowance - unspent;
            match sim {
                // Retry on a fresh slot only if earlier probes left less than a
                // tx's share. A tx exceeding a full share is poison.
                Err(eez_protocol::ComposerError::Executor(
                    eez_protocol::ExecutorError::ReadCapacity,
                )) if allowance < tx_read_budget => {
                    event!(
                        name: "eez.composer.cc_compose.inbound_read_deferred",
                        Level::INFO,
                        rollup_id,
                        tx_idx = idx,
                        tx_hash = %held.hash,
                        sender = %held.sender,
                        nonce = held.nonce,
                        allowance,
                        "the slot's remaining L2 read budget is too small for this tx; holding it for a later slot",
                    );
                    read_gaps.push((held.sender, held.direction, held.nonce));
                }
                Ok((composition, _sessions, _probe_gas, read_positions, gas_left)) => {
                    let target_entries: Vec<eez_protocol::abi::ExecutionEntrySol> = composition
                        .targets
                        .iter()
                        .flat_map(|t| t.batch.entries.iter().cloned())
                        .collect();
                    let target_reads: Vec<eez_protocol::abi::StaticExecutionEntrySol> = composition
                        .targets
                        .iter()
                        .flat_map(|t| t.batch.staticEntries.iter().cloned())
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

                    // On L1 each read scans the static entries ahead of its own.
                    // With none of another tx's ahead, no slot is cheaper.
                    let reads = &composition.source.batch.staticEntries;
                    let least_lookup_gas = read_lookup_gas(reads, 0);
                    if gas_left < least_lookup_gas {
                        event!(
                            name: "eez.composer.cc_compose.read_gas_unfittable",
                            Level::WARN,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            gas_left,
                            lookup_gas = least_lookup_gas,
                            "the tx's gas limit does not cover its reads' lookups in any slot; evicting (resubmit with a higher gas limit)",
                        );
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        continue;
                    }
                    let lookup_gas = read_lookup_gas(reads, self.read_positions.len());
                    if gas_left < lookup_gas {
                        event!(
                            name: "eez.composer.cc_compose.inbound_read_deferred",
                            Level::INFO,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            sender = %held.sender,
                            nonce = held.nonce,
                            gas_left,
                            lookup_gas,
                            "the tx's gas limit does not cover its reads' lookups behind the reads ahead of them; holding it for a later slot",
                        );
                        read_gaps.push((held.sender, held.direction, held.nonce));
                        continue;
                    }

                    // Commit both projections only after the block append succeeds.
                    let mut candidate_budget = self.budget;
                    let source = &composition.source.batch;
                    let entry_bytes = entry_call_bytes(&source.entries, &source.staticEntries);
                    match candidate_budget.try_accept_da(
                        rollup_id,
                        entry_bytes,
                        &target_entries,
                        &target_reads,
                        None,
                    ) {
                        Ok(BlockGasFit::Accept) => {}
                        Ok(BlockGasFit::Unfittable) => {
                            event!(
                                name: "eez.composer.cc_compose.blob_unfittable",
                                Level::WARN,
                                rollup_id,
                                tx_hash = %held.hash,
                                "held transaction alone exceeds the postBatch's calldata or blob capacity; evicting its nonce suffix",
                            );
                            push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                            continue;
                        }
                        Ok(BlockGasFit::Defer) if self.budget.bytes_full() => {
                            self.end = DrainEnd::Cut {
                                cut: BudgetCut::Bytes,
                                rest: cut_rest((idx, held), &mut in_iter),
                            };
                            break;
                        }
                        Ok(BlockGasFit::Defer) => {
                            if self.defer_for_bytes(
                                idx,
                                &held,
                                entry_bytes,
                                &target_entries,
                                &target_reads,
                                user_declared,
                            ) {
                                break;
                            }
                            continue;
                        }
                        Err(error) => {
                            self.end = DrainEnd::Transient { error };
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
                    let cost = candidate_budget.with_reads(
                        cost,
                        &composition.source.batch.staticEntries,
                        &target_reads,
                    );
                    // No slot is roomier; a cut would hold back the queue.
                    if !candidate_budget.fits_alone(cost) {
                        event!(
                            name: "eez.composer.cc_compose.postbatch_gas_unfittable",
                            Level::WARN,
                            rollup_id,
                            tx_idx = idx,
                            tx_hash = %held.hash,
                            cost = candidate_budget.standalone_cost(cost),
                            budget = candidate_budget.cap,
                            "the tx alone exceeds the postBatch gas budget; evicting (resubmit a cheaper call)",
                        );
                        push_poison_root(&mut self.poison, &mut self.poison_gaps, held);
                        continue;
                    }
                    if !candidate_budget.try_accept(cost) {
                        self.end = DrainEnd::Cut {
                            cut: BudgetCut::PostBatchGas {
                                rejected_cost: candidate_budget.standalone_cost(cost),
                            },
                            rest: cut_rest((idx, held), &mut in_iter),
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
                                rest: cut_rest((idx, held), &mut in_iter),
                            };
                            break;
                        }
                        // A backing-store failure says nothing about the tx —
                        // abort the slot instead of evicting a valid delivery.
                        if matches!(&why, BuildError::Provider(_)) {
                            self.end = DrainEnd::Transient {
                                error: format!("inbound append tx#{idx} at {at}: {why}"),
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
                    // Effects run outbound first, then each inbound delivery.
                    let effects_before = self.outbound_entries.len() + self.pending_in.len();
                    self.read_positions
                        .extend(read_positions.into_iter().map(|at| effects_before + at));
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
                        rest: cut_rest((idx, held), &mut in_iter),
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
                    // abort the slot; this tx and the remainder stay held.
                    self.end = DrainEnd::Transient {
                        error: format!("compose_crosschain inbound tx#{idx}: {e}"),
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
