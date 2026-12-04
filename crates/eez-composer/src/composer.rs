//! Each rollup's cross-chain produce → prove → submit path, cut in two sides
//! that talk only through the [`Composer`] trait, in plain owned messages.
//!
//! - [`LocalComposer`] — the composition side. Drains the rollup's
//!   [`HeldPool`](crate::HeldPool), simulates eligible transactions over the
//!   slot's chained states, and builds the rich Sync block. Inbound survivors
//!   accompany `postBatch` in the L1 bundle; outbound survivors execute in the
//!   L2 Sync block and are carried in DA.
//! - [`Batcher`] — the sequencer side. `prepare_sync_slot`, called by the
//!   Sequencer on each Sync slot, decides what the slot emits, builds every
//!   empty Sync block itself, and hands the composer a [`SyncTicket`] for a
//!   rich one. It prepares, proves and signs the postBatch, tells the composer
//!   what became of the candidate, and stages the bundle; a background
//!   observer records the settlement verdict for later slot-context recovery
//!   (see [`crate::optimistic`]). [`Batcher::run`] follows the shared
//!   `L1Watcher` event stream, logging confirmed vs external `BatchPosted` for
//!   this rollup. The L1-confirmed cursor + batch index are advanced by the
//!   Deriver (sole writer of [`L1CanonicalHead`](eez_l1::L1CanonicalHead)).
//!
//! Each batch is attested by the shared [`AttestationQuorum`] and sent via the shared
//! [`Submitter`] bundle relay.

use std::collections::HashMap;
use std::sync::Arc;

use alloy_consensus::Header;
use alloy_eips::Encodable2718;
use alloy_primitives::{Address, B256, Bytes, TxHash};
use async_trait::async_trait;
use eez_driver::{
    BlockCommitterHandle, ParentContext, RollupTiming, SyncSlotBatcher, SyncSlotBlock, SyncSlotMode,
};
use eez_engine::EezEngineTypes;
use eez_evm::EezEvmConfig;
use eez_l1::{BundleTarget, L1Event, Submitter};
use eez_protocol::abi::ExecutionEntrySol;
use eez_protocol::l1_context::LiveSettlementContext;
use eez_timing::SharedClock;
use reth_primitives_traits::{AlloyBlockHeader, SealedHeader};
use reth_storage_api::{BlockReader, StateProviderFactory, TransactionsProvider};
use tokio::sync::broadcast;
use tracing::{Level, event};

use crate::attestation_quorum::AttestationQuorum;
use crate::disposition::{BatchDisposition, BatchTx};
use crate::local::{BuiltSyncBlock, SyncCandidates};
use crate::rollup::RollupState;

mod batcher;
mod blob;
mod budget;
mod compose;
pub(crate) mod nonces;
mod post_batch;
mod recovery;
pub use crate::in_flight::MAX_BUNDLE_ATTEMPTS;
use batcher::{
    EmissionLimits, NoPostReason, SlotEmission, SlotInputs, bundle_targets_for_slot,
    ensure_submission_identity, slot_emission,
};
pub use blob::BlobPostingConfig;
use blob::blob_fee;
pub use budget::{BatchBudget, BlobBytes};
pub use compose::LocalComposer;
use recovery::RecoveryOutcome;

/// The Sync slot a block is built for: the block it extends, its timestamp and
/// fee recipient, and the L1 block its bundle targets.
#[derive(Debug, Clone, Copy)]
struct SlotTarget<'a> {
    parent_header: &'a SealedHeader<Header>,
    timestamp: u64,
    fee_recipient: Address,
    bundle_target: BundleTarget,
}

/// The composition side as the [`Batcher`] drives it: compose a rich Sync
/// block, hear what became of it before commit, and carry out recovery's
/// decisions on the held pool. Every message is plain owned data.
#[async_trait]
pub trait Composer: Send + Sync + 'static {
    /// Drain the ticket's rollup's held pool and compose a rich Sync block.
    ///
    /// # Errors
    ///
    /// Fails before the drain is classified, with the drain re-queued
    /// untouched; the Sequencer then commits a plain Sync block with no post.
    async fn compose_sync(&self, ticket: SyncTicket) -> Result<SyncDrain, String>;

    /// What became of `rollup_id`'s last rich Sync block. `Some` only after a
    /// [`CandidateOutcome::Rejected`] that names a culprit: the rest of the
    /// candidate recomposed without it, for the batcher to prepare again.
    ///
    /// # Errors
    ///
    /// The recomposition failed before classifying its txs, which re-queue;
    /// or no rich Sync block of `rollup_id` awaits an outcome.
    async fn candidate_outcome(
        &self,
        rollup_id: u64,
        outcome: CandidateOutcome,
    ) -> Result<Option<RichSyncBlock>, String>;

    /// Discard unfinished composition before installing an HA checkpoint.
    /// Its transaction bodies must not be re-queued: the restored checkpoint
    /// owns the queue and in-flight obligations. The caller excludes production.
    fn discard_candidates(&self);

    /// Carry out recovery's decisions on `rollup_id`'s held pool in one pass.
    fn dispose(&self, rollup_id: u64, dispositions: Vec<BatchDisposition>);

    /// Keep `hashes` out of `rollup_id`'s L2 pool past `height`: the user txs
    /// of Sync blocks a reorg drops.
    fn refuse(&self, rollup_id: u64, hashes: Vec<TxHash>, height: u64);
}

/// What the batcher gives the composer for a rich Sync block.
#[derive(Debug, Clone)]
pub struct SyncTicket {
    /// The rollup whose held pool is drained.
    pub rollup_id: u64,
    /// The block the Sync block extends.
    pub parent: SealedHeader<Header>,
    /// The Sync block's timestamp.
    pub timestamp: u64,
    /// The L1 block the bundle targets.
    pub target: BundleTarget,
    /// The limits the drain charges against.
    pub budget: BatchBudget,
    /// The L1-confirmed cursor the slot read; the drain logs it.
    pub cursor: u64,
}

/// What the composer gives back for a [`SyncTicket`].
#[derive(Debug)]
pub struct SyncDrain {
    /// How many held txs the drain took from the pool.
    pub drained: usize,
    /// `None` when nothing survived or a systemic step failed after the drain
    /// was classified: the composer has done its pool work, and the batcher
    /// posts a minimal batch on an empty Sync block.
    pub block: Option<RichSyncBlock>,
}

/// A rich Sync block and everything its postBatch is built from.
#[derive(Debug)]
pub struct RichSyncBlock {
    /// The block: its payload, header, and the recovered block the terminal
    /// witness re-executes.
    pub built: BuiltSyncBlock,
    /// The claims: the anchor's candidate and one per effect.
    pub candidates: SyncCandidates,
    /// Each inbound survivor's composition with its held tx's hash, in drain
    /// order.
    pub compositions: Vec<(eez_protocol::Composition, TxHash)>,
    /// Outbound settlement entries, spliced into the postBatch after the anchor.
    pub outbound_entries: Vec<ExecutionEntrySol>,
    /// The user halves of the block's outbound pairs, carried in DA.
    pub outbound_user_txs: Vec<Bytes>,
    /// Probed gas of the outbound target calls the postBatch runs inline.
    pub outbound_target_gas: u64,
    /// The inbound survivors' L1 txs in pool order: the bundle's tail.
    pub inbound_l1_txs: Vec<Bytes>,
    /// The L1 parent and timestamp the block was composed against.
    pub l1_context: LiveSettlementContext,
    /// The txs the block carries, in pool order, as the ledger keeps them.
    pub txs: Vec<BatchTx>,
    /// Held txs the drain evicted as poison.
    pub evicted_poison: usize,
    /// Held txs the drain evicted with a stale nonce.
    pub evicted_stale: usize,
}

/// What became of a rich Sync block before commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CandidateOutcome {
    /// Its postBatch is signed and staged; `batch_id` is the postBatch hash.
    Staged {
        /// Hash of the batch's postBatch L1 tx.
        batch_id: B256,
    },
    /// No postBatch was built for it: its txs re-queue uncharged.
    NotPosted,
    /// The prover failed it; `charge_attempt` counts an attempt for each tx.
    ProverFailed {
        /// Whether each tx is charged an attempt.
        charge_attempt: bool,
    },
    /// The prover rejected it. A `culprit` is a held tx the batcher matched to a
    /// validated rejection: the composer evicts its nonce suffix and recomposes
    /// the rest against `budget`. Without one, every tx is charged an attempt.
    Rejected {
        /// The held tx the rejection names.
        culprit: Option<TxHash>,
        /// The limits the rest recomposes against, sized afresh.
        budget: BatchBudget,
    },
}

/// Shared contract identities and public L2 parameters for cross-chain
/// composition on Sync slots. Owned by `eez-node` at startup and carried
/// inside [`CrossChainWiring`].
#[derive(Clone)]
pub struct CrossChainExecCtx {
    /// `EEZL2` address, where SYSTEM_ADDRESS calls both
    /// `loadExecutionTable` and `executeIncomingCrossChainCall`.
    pub eezl2_address: Address,
    /// L2 chain id for native transaction replay protection.
    pub l2_chain_id: u64,
    /// Alloy provider for the L1 RPC: inbound senders' nonces and the
    /// rollup's escrow.
    pub l1_provider: alloy_provider::RootProvider,
    /// The EEZ registry, where the rollup's escrow is read.
    pub eez_registry: Address,
}

impl std::fmt::Debug for CrossChainExecCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CrossChainExecCtx")
            .field("system_address", &eez_primitives::SYSTEM_ADDRESS)
            .field("eezl2_address", &self.eezl2_address)
            .field("l2_chain_id", &self.l2_chain_id)
            .finish_non_exhaustive()
    }
}

/// The L1 submission resources the batcher signs and sends postBatch with.
/// Owned by `eez-node` at startup.
#[derive(Clone)]
pub struct L1Posting {
    /// Alloy provider for the L1 RPC. Used to sign the `postAndVerifyBatch`
    /// transaction (nonce + fee reads) and to read the attesters' settings.
    /// Submission goes through `submitter`.
    pub l1_provider: alloy_provider::RootProvider,
    /// Shared `Submitter` handle — the single L1 submission path.
    /// `Submitter` is internally `Arc<Inner>`, so `Clone` is cheap.
    /// `prepare_sync_slot` hands it `[postBatch, inbound_user_tx_1, …]` via
    /// `Submitter::send_bundle`; outbound user transactions execute in the L2
    /// Sync block instead. The Submitter owns the transport decision (atomic
    /// `eth_sendBundle` on supporting relays, the postBatch alone through the
    /// mempool on plain execution RPCs).
    pub submitter: eez_l1::Submitter,
    /// L1 EOA whose key signs the `postAndVerifyBatch` transaction. Different from
    /// the reserved L2 SYSTEM_ADDRESS. For dev
    /// smoke this is typically the hardhat #0 deployer key; in
    /// production this is the based-rollup composer's L1 wallet.
    pub l1_poster_signer: alloy_signer_local::PrivateKeySigner,
    /// L1 chain id for EIP-155 signing of the `postAndVerifyBatch` transaction.
    pub l1_chain_id: u64,
    /// L1 priority fee for the `postAndVerifyBatch` transaction, in wei per gas.
    /// Must exceed any held user `raw_tx`'s priority fee so that
    /// dev-reth's payload builder orders `postBatch` first in
    /// the L1 block. Default: 10 gwei (well above the smoke's
    /// `cast mktx --gas-price 2 gwei` user_tx).
    pub l1_post_batch_priority_fee: u128,
    /// The EEZ registry, which names the settled rollup's manager contract
    /// (`Rollup.sol`). Several attesters read its `threshold()` and their
    /// registration for every batch, since the owner may change them.
    pub eez_registry: Address,
    /// Blob posting configuration; `None` selects calldata.
    pub blob_posting: Option<BlobPostingConfig>,
}

impl std::fmt::Debug for L1Posting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("L1Posting")
            .field("poster", &self.l1_poster_signer.address())
            .field("l1_chain_id", &self.l1_chain_id)
            .field("eez_registry", &self.eez_registry)
            .field("blob_posting", &self.blob_posting.is_some())
            .finish_non_exhaustive()
    }
}

/// The cross-chain compose dependencies, wired together (all-or-
/// nothing) by `eez-node` startup when the embedded L1 is up.
pub struct CrossChainWiring {
    /// Rollup id of the entry chain.
    pub entry_rollup_id: eez_protocol::RollupId,
    /// All registered rollups (entry + followers). The entry is also
    /// in this map — composition orchestration uses it uniformly.
    pub rollups: HashMap<
        eez_protocol::RollupId,
        (
            Arc<dyn eez_protocol::executor::ChainClient + Send + Sync>,
            eez_protocol::TargetConfig,
        ),
    >,
    /// Runtime context for deriving and encoding L2 system transactions from
    /// composition batches.
    pub exec_ctx: Arc<CrossChainExecCtx>,
    /// Concrete local clients for slot-scoped chained composition, un-erased so
    /// the drain can reach `L1SlotState` and `simulate_source_tx_on`. The same
    /// instances registered in `rollups`; they share one overlay channel.
    pub local: crate::local::LocalComposeClients,
}

impl std::fmt::Debug for CrossChainWiring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CrossChainWiring")
            .field("entry_rollup_id", &self.entry_rollup_id)
            .field("rollups", &self.rollups.len())
            .finish()
    }
}

/// The sequencer side of the cut: the Sync-slot prelude, the batcher,
/// recovery and the optimistic ledger. Cheaply [`Clone`]able (`Arc<Inner>`).
#[derive(Clone)]
pub struct Batcher<L2: BlockReader> {
    inner: Arc<Inner<L2>>,
}

/// Invalid composer dependency wiring rejected at construction.
#[derive(Debug, thiserror::Error)]
pub enum ComposerConfigError {
    /// The submitter observes a different L1 account than the one signing
    /// `postAndVerifyBatch`, so the Composer could misattribute its own batch.
    #[error(
        "L1 submission identity mismatch: Submitter poster {submitter_poster} does not match postBatch signer {post_batch_signer}"
    )]
    SubmissionIdentityMismatch {
        /// Account whose receipts and `BatchPosted` events the Submitter tracks.
        submitter_poster: Address,
        /// Account signing the `postAndVerifyBatch` transaction.
        post_batch_signer: Address,
    },
}

struct Inner<L2: BlockReader> {
    observers: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// Per-rollup state keyed by rollup ID.
    rollups: HashMap<u64, RollupState<L2>>,
    /// Shared across rollups: one attester set, one submitter.
    quorum: AttestationQuorum,
    submitter: Submitter,
    /// What postBatch is signed and sent with.
    posting: L1Posting,
    /// EVM config — used by [`build_sync_block`](crate::local::build_sync_block) to construct
    /// every empty Sync block via reth-evm `BlockBuilder`.
    evm_config: EezEvmConfig,
    /// The composition side: rich Sync blocks and the held pool.
    composer: Arc<dyn Composer>,
    /// Handle to the binary-owned `BlockCommitter` actor (the sole engine-API
    /// owner), shared with the Sequencer and Deriver. Slot-context recovery
    /// uses it to reorg an optimistically committed Sync block after L1 failure.
    committer: BlockCommitterHandle<EezEngineTypes>,
    /// Per-block witnesses for [`eez_prover::ProvingContext::blocks`]. `None`
    /// means the configured in-process prover does not require block witnesses;
    /// it does not mean that the Composer has no prover.
    witness_source: Option<Arc<dyn eez_prover::ProvingWitnessSource>>,
    /// Bounds on what one postBatch may settle. Read from env once here so
    /// the emission decision, the boundary math, and the span guard in
    /// `prepare_post_batch_raw` can never disagree about the cap mid-run.
    emission: EmissionLimits,
    /// Wall clock for the proof-start cutoff.
    clock: SharedClock,
}

impl<L2: BlockReader> std::fmt::Debug for Batcher<L2> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Batcher")
            .field("rollup_ids", &self.inner.rollups.keys().collect::<Vec<_>>())
            .field("quorum", &self.inner.quorum)
            .field("submitter", &self.inner.submitter)
            .finish()
    }
}

impl<L2> Batcher<L2>
where
    L2: BlockReader<Header = alloy_consensus::Header> + Send + Sync + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    /// Constructs the umbrella. Synchronous — does no I/O.
    ///
    /// # Errors
    ///
    /// Returns [`ComposerConfigError::SubmissionIdentityMismatch`] when the
    /// cross-chain postBatch signer does not match the Submitter's poster.
    pub fn new(
        rollups: HashMap<u64, RollupState<L2>>,
        quorum: AttestationQuorum,
        evm_config: EezEvmConfig,
        posting: L1Posting,
        composer: Arc<dyn Composer>,
        committer: BlockCommitterHandle<EezEngineTypes>,
        witness_source: Option<Arc<dyn eez_prover::ProvingWitnessSource>>,
        timing: RollupTiming,
        clock: SharedClock,
    ) -> Result<Self, ComposerConfigError> {
        let submitter = posting.submitter.clone();
        let submitter_poster = submitter.poster_address();
        let post_batch_signer = posting.l1_poster_signer.address();
        ensure_submission_identity(submitter_poster, post_batch_signer)?;

        let emission = EmissionLimits::from_env(timing, quorum.len() as u64);
        Ok(Self {
            inner: Arc::new(Inner {
                observers: Arc::default(),
                rollups,
                quorum,
                submitter,
                posting,
                evm_config,
                composer,
                committer,
                witness_source,
                emission,
                clock,
            }),
        })
    }

    /// Clear transient work before restoring the application checkpoint.
    pub fn discard_candidates(&self) {
        self.inner.composer.discard_candidates();
    }

    /// Resume exact, already-authorized submissions after application replay.
    pub fn resume_deliveries(&self, conductor: &eez_conductor::Conductor) -> Result<(), String> {
        // Read before readiness: a pause landing in between must fence these
        // observers even after a same-term reactivation.
        let generation = conductor.generation();
        if !conductor.is_ready() {
            return Ok(());
        }
        for (id, bytes) in conductor.state().deliveries {
            let delivery: crate::recovery::Delivery =
                serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
            let rollup = self
                .inner
                .rollups
                .get(&delivery.rollup_id)
                .ok_or("unknown delivery rollup")?;
            self.start_observer(
                id.clone(),
                delivery,
                rollup.optimistic.clone(),
                None,
                Some(recovery::DeliveryAuthority {
                    conductor: conductor.clone(),
                    session: conductor.candidate().ok_or("leader changed")?,
                    generation,
                    id,
                }),
            );
        }
        Ok(())
    }

    /// Requeue restored settlements L1 no longer holds, before activation.
    ///
    /// A successor restores the last committed checkpoint, which can predate an
    /// L1 reorg this node already consumed. Nothing else revisits a settled
    /// entry above the cursor, so it would block emission forever. A post that
    /// still has a successful receipt stays: this node's L1 index may just lag.
    ///
    /// `true` when anything was re-queued: the restored L2 branch then carries a
    /// block L1 no longer backs, so the caller must retreat to the cursor.
    pub async fn reconcile_restored_settlements(
        &self,
        budget: std::time::Duration,
    ) -> Result<bool, String> {
        let mut rolled_out = false;
        for (rollup_id, rollup) in &self.inner.rollups {
            for (height, post) in rollup.optimistic.settled_above(rollup.l1_head.cursor()) {
                let receipt =
                    tokio::time::timeout(budget, self.inner.submitter.receipt_status(post))
                        .await
                        .map_err(|_| format!("receipt lookup for restored batch {post} timed out"))?
                        .map_err(|e| e.to_string())?;
                if receipt == Some(true) {
                    continue;
                }
                let Some(txs) = rollup.optimistic.take_settled(height, post) else {
                    continue;
                };
                rolled_out = true;
                event!(
                    name: "eez.composer.optimistic.restored_rollout",
                    Level::WARN,
                    rollup_id,
                    sync_height = height,
                    post_batch_hash = %post,
                    "restored settlement is no longer on L1; re-queueing its user_txs",
                );
                self.inner.composer.dispose(
                    *rollup_id,
                    vec![recovery::whole_batch(
                        post,
                        &txs,
                        crate::disposition::TxDisposition::Requeue,
                        false,
                    )],
                );
            }
        }
        Ok(rolled_out)
    }

    /// Run loop. Drains `l1_events` (subscribed by the caller before
    /// the `L1Watcher` starts): logs own/external
    /// `BatchPosted` attribution and drives optimistic recovery on
    /// `Reorg`/`Finalized` (the cursor and its retreats are owned by
    /// the Deriver via the shared `L1CanonicalHead`).
    ///
    /// Cross-chain Sync-slot composition is driven separately through
    /// the [`SyncSlotBatcher`] trait (the Sequencer calls
    /// `prepare_sync_slot` on its schedule), so this loop takes no
    /// batch-candidate input. Exits when the L1 event stream closes —
    /// the upstream `L1Watcher` task has exited.
    pub async fn run(self, mut l1_events: broadcast::Receiver<L1Event>) {
        let our_address = self.inner.submitter.poster_address();

        event!(
            name: "eez.composer.started",
            Level::INFO,
            rollup_count = self.inner.rollups.len(),
            our_address = %our_address,
            "composer umbrella loop started",
        );

        loop {
            let event = l1_events.recv().await;
            let closed = matches!(event, Err(broadcast::error::RecvError::Closed));
            let conductor = self
                .inner
                .committer
                .journal()
                .map(|j| j.conductor().clone());
            let _operation = if let Some(c) = &conductor {
                Some(c.operations.lock().await)
            } else {
                None
            };
            self.inner.on_l1_event(&event, our_address);
            if closed {
                break;
            }
        }
    }
}

#[async_trait]
impl<L2> SyncSlotBatcher for Batcher<L2>
where
    L2: BlockReader<Header = alloy_consensus::Header>
        + StateProviderFactory
        + Send
        + Sync
        + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    /// Decide what `rollup_id`'s Sync slot emits, have the composer drain its
    /// cross-chain `HeldPool` into a rich Sync block when it may, and hand the
    /// resulting Sync block back for the Sequencer to commit. Returns `None`
    /// (→ vanilla pool-driven Sync commit) when cross-chain composition is
    /// unavailable or cannot produce a block this slot.
    ///
    /// Each eligible transaction runs through cross-chain simulation. Inbound
    /// survivors execute through the L1 bundle; outbound survivors execute in
    /// the constructed L2 Sync block and are carried in DA.
    async fn prepare_sync_slot(
        &self,
        rollup_id: u64,
        parent: ParentContext,
        timestamp: u64,
        target_l1_block: Option<u64>,
        mode: SyncSlotMode,
    ) -> Option<SyncSlotBlock> {
        // Steady bundles pin both block and timestamp. Ordinary catch-up
        // markers remain next-available so an L1 reorg cannot strand them,
        // while cap-triggered historical chunks name the known next block
        // without a timestamp pin. None is reserved for deferred-late paths.
        let (bundle_target, historical_target) =
            bundle_targets_for_slot(target_l1_block, timestamp, mode);
        event!(
            name: "eez.composer.sync_slot.invoked",
            Level::INFO,
            event_name = "eez.composer.sync_slot.invoked",
            rollup_id,
            timestamp,
            mode = ?mode,
            "prepare_sync_slot invoked",
        );
        let rollup = self.inner.rollups.get(&rollup_id).or_else(|| {
            event!(
                name: "eez.composer.sync_slot.unknown_rollup",
                Level::ERROR,
                rollup_id,
                known_rollups = ?self.inner.rollups.keys().collect::<Vec<_>>(),
                "prepare_sync_slot called for unknown rollup_id",
            );
            None
        })?;
        let ctx = &self.inner.posting;
        // Use the Sequencer-supplied parent header directly (it reflects
        // the just-committed block via `last_header`'s mirror); a
        // best-block re-lookup can race reth's provider-index and build
        // on a stale parent (see [`eez_driver::ParentContext`]).
        let parent_header = parent.header;
        let parent_number = parent_header.number();
        let suggested_fee_recipient = rollup.config.fee_recipient;

        // Recovery runs before the decision: it changes the ledger the gate
        // reads, and it can move the head itself.
        let cursor = rollup.l1_head.cursor();
        if let Some(outcome) = self.reconcile_slot_batches(rollup_id, rollup, cursor).await {
            // A moved head makes this slot's parent stale — the Sequencer's bail
            // covers it. An UNCHANGED head (retained Failed entry / stale
            // verdict) still owes the slot a block, and returning None there
            // would let the mempool-fed commit_one fallback mint a tx-bearing
            // grid block.
            return match outcome {
                RecoveryOutcome::HeadUnchanged => {
                    self.build_empty_slot_block(rollup, &parent_header, timestamp)
                }
                RecoveryOutcome::HeadMoved => None,
            };
        }

        // ── What the decision reads ──────────────────────────────────
        let batch_in_flight = rollup.optimistic.blocking_height(cursor).is_some();
        let sync_height = parent_number + 1;
        self.log_settlement_backlog(rollup_id, cursor, sync_height, batch_in_flight);
        // An L1 read, so it is made only when the decision uses it: a batch in
        // flight decides the slot before the blob fee does.
        let blob_fee_error = match &ctx.blob_posting {
            Some(config) if !batch_in_flight => blob_fee(&ctx.l1_provider, config).await.err(),
            _ => None,
        };
        let emission = slot_emission(SlotInputs {
            mode,
            batch_in_flight,
            blob_fee_error,
            cursor,
            sync_height,
            max_blocks: self.inner.emission.max_blocks,
        });

        // ── Carry it out ─────────────────────────────────────────────
        let slot = SlotTarget {
            parent_header: &parent_header,
            timestamp,
            fee_recipient: suggested_fee_recipient,
            bundle_target,
        };
        match emission {
            SlotEmission::EmptyBlock(reason) => {
                match reason {
                    NoPostReason::BatchInFlight => event!(
                        name: "eez.composer.sync_slot.bundle_in_flight",
                        Level::INFO,
                        rollup_id,
                        cursor,
                        parent_number,
                        "previous postBatch unresolved; committing Sync block without emission this slot",
                    ),
                    NoPostReason::BlobFeeUnavailable(error) => event!(
                        name: "eez.composer.sync_slot.blob_fee_unavailable",
                        Level::WARN,
                        rollup_id,
                        error = %error,
                        "no landable blob fee; committing Sync block without emission this slot",
                    ),
                    NoPostReason::DeferredLate => {}
                }
                self.build_empty_slot_block(rollup, &parent_header, timestamp)
            }
            SlotEmission::HistoricalChunk => {
                if let Err(err) = self
                    .emit_historical_chunk(
                        ctx,
                        rollup_id,
                        rollup,
                        cursor,
                        sync_height,
                        historical_target,
                    )
                    .await
                {
                    event!(
                        name: "eez.composer.emission.historical_failed",
                        Level::ERROR,
                        rollup_id,
                        cursor,
                        sync_height,
                        error = %err,
                        "historical chunk emission failed; committing Sync block without emission — same bounded range retries next slot",
                    );
                }
                self.build_empty_slot_block(rollup, &parent_header, timestamp)
            }
            // A catch-up slot's bundle target is NextBlock (unpinned).
            SlotEmission::MinimalBatch => self
                .dispatch_minimal_postbatch(ctx, rollup_id, rollup, slot)
                .await
                .unwrap_or_else(|err| {
                    event!(
                        name: "eez.composer.catchup.minimal_failed",
                        Level::ERROR,
                        rollup_id,
                        error = %err,
                        "catchup minimal postBatch failed; Sequencer commits empty Sync",
                    );
                    None
                }),
            SlotEmission::Ticket => self.steady_slot(rollup_id, rollup, slot, cursor).await,
        }
    }

    /// Run recovery on every tick, not just Sync slots, so a mid-slot verdict
    /// isn't held for K blocks. Idempotent: no Failed entry means no work.
    async fn recover_failed(&self, rollup_id: u64) {
        let Some(rollup) = self.inner.rollups.get(&rollup_id) else {
            return;
        };
        // Deliberately ignored: a tick owes no block, and the Sequencer
        // re-reads the head right after this hook returns.
        let _ = self
            .recover_batches(rollup_id, rollup, rollup.l1_head.cursor())
            .await;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::held_pool::HeldTx;
    use crate::ingress::Direction;
    use alloy_primitives::U256;

    pub(crate) fn held(sender: Address, direction: Direction, nonce: u64, hash_byte: u8) -> HeldTx {
        HeldTx {
            raw_tx: Bytes::from(vec![hash_byte; 4]),
            hash: TxHash::repeat_byte(hash_byte),
            attempts: 0,
            max_fee_per_gas: u128::from(hash_byte),
            priority_fee_per_gas: u128::from(hash_byte),
            sender,
            nonce,
            direction,
        }
    }

    pub(super) fn signed_user_tx(gas_limit: u64) -> Bytes {
        use alloy_consensus::{SignableTransaction as _, TxEip1559, TxEnvelope};
        use alloy_network::{TxSignerSync as _, eip2718::Encodable2718 as _};
        use alloy_primitives::TxKind;
        use alloy_signer_local::PrivateKeySigner;

        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(1)).unwrap();
        let mut tx = TxEip1559 {
            chain_id: 6290,
            nonce: 0,
            gas_limit,
            max_fee_per_gas: 1,
            max_priority_fee_per_gas: 1,
            to: TxKind::Call(Address::ZERO),
            value: U256::ZERO,
            access_list: Default::default(),
            input: Bytes::new(),
        };
        let signature = signer.sign_transaction_sync(&mut tx).unwrap();
        Bytes::from(TxEnvelope::from(tx.into_signed(signature)).encoded_2718())
    }
}
