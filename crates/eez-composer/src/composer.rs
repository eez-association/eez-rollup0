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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use alloy_consensus::Header;
use alloy_eips::Encodable2718;
use alloy_primitives::{Address, B256, Bytes, TxHash};
use alloy_rpc_types_engine::ExecutionData;
use async_trait::async_trait;
use eez_driver::{
    BlockCommitterHandle, L1BlockRef, ParentContext, RollupTiming, SyncSlotBatcher, SyncSlotBlock,
    SyncSlotMode,
};
use eez_engine::EezEngineTypes;
use eez_evm::EezEvmConfig;
use eez_l1::{BundleTarget, L1Event, Submitter};
use eez_primitives::Block;
use eez_protocol::abi::ExecutionEntrySol;
use eez_protocol::l1_context::LiveSettlementContext;
use eez_timing::SharedClock;
use reth_primitives_traits::{AlloyBlockHeader, RecoveredBlock, SealedHeader};
use reth_storage_api::{BlockReader, StateProviderFactory, TransactionsProvider};
use tokio::sync::broadcast;
use tracing::{Level, event};

use crate::attestation_quorum::AttestationQuorum;
use crate::disposition::{BatchDisposition, BatchTx};
use crate::local::SyncCandidates;
use crate::rollup::RollupState;

mod batcher;
mod blob;
mod budget;
mod compose;
pub(crate) mod nonces;
mod post_batch;
mod recovery;
pub use crate::charges::{MAX_BUNDLE_ATTEMPTS, MAX_EXCLUSIONS};
use batcher::{
    EmissionLimits, NoPostReason, SlotEmission, SlotInputs, bundle_targets_for_slot,
    ensure_submission_identity, slot_can_post, slot_emission,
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
/// charges on the held pool. Every message is plain owned data.
#[async_trait]
pub trait Composer: Send + Sync + 'static {
    /// Compose a rich Sync block from the ticket's rollup's held txs.
    ///
    /// # Errors
    ///
    /// No rich Sync block: the drained txs stay held with the composer that
    /// drained them, or are each charged an attempt when the sequencer's reth
    /// refused the block. The Sequencer then commits a plain Sync block with
    /// no post.
    async fn compose_sync(&self, ticket: SyncTicket) -> Result<SyncDrain, String>;

    /// Hear what became of `rollup_id`'s last rich Sync block; the composer
    /// that built it carries the outcome out on its txs. `Some` is another
    /// rich Sync block for the batcher to prepare in its place: the rest of a
    /// local composer's block recomposed without the culprit a
    /// [`CandidateOutcome::Rejected`] names, or, after a
    /// [`CandidateOutcome::Rejected`] or a [`CandidateOutcome::BlockRefused`],
    /// another composer process's answer to the same ticket, before its
    /// deadline.
    ///
    /// # Errors
    ///
    /// The recomposition failed before classifying its txs, which stay held;
    /// or no rich Sync block of `rollup_id` awaits an outcome.
    async fn candidate_outcome(
        &self,
        rollup_id: u64,
        outcome: CandidateOutcome,
    ) -> Result<Option<RichSyncBlock>, String>;

    /// Carry out recovery's charges on `rollup_id`'s held pool. Each batch
    /// with txs comes once, when it leaves the ledger, also when recovery
    /// charges none of its txs.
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
    /// The L1 block the bundle is built on, the target's parent. A drain or
    /// recomposition starts only while it is the best block of this
    /// composer's L1 node, and then simulates on its state and reads inbound
    /// nonces there. The escrow read, and the L1 session a nested call back to
    /// L1 opens, read L1's latest state.
    pub l1_parent: L1BlockRef,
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
    /// How many usable held txs the drain took.
    pub drained: usize,
    /// `None` when nothing survived or a systemic step failed after the drain
    /// was classified: the composer has done its pool work, and the batcher
    /// posts a minimal batch on an empty Sync block.
    pub block: Option<RichSyncBlock>,
}

/// Why a composer drains nothing for a [`SyncTicket`] when it might hold a
/// usable tx.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComposeError {
    /// The ticket's parent is not this composer's canonical block at its
    /// height: it cannot build on the ticket yet.
    NotReady(String),
    /// A step failed.
    Failed(String),
}

/// A rich Sync block and everything its postBatch is built from.
#[derive(Debug)]
pub struct RichSyncBlock {
    /// The block's engine payload, the one the Sequencer commits.
    pub payload: ExecutionData,
    /// The block's sealed header.
    pub header: SealedHeader<Header>,
    /// The block with its senders, which the terminal witness re-executes.
    pub block: RecoveredBlock<Block>,
    /// The claims: the anchor's candidate and one per effect.
    pub candidates: SyncCandidates,
    /// Each inbound survivor's composition with its held tx's hash, in drain
    /// order.
    pub compositions: Vec<(eez_protocol::Composition, TxHash)>,
    /// Outbound settlement groups, one per outbound tx in drain order, each
    /// holding the tx's sibling calls; each group becomes one postBatch entry
    /// after the anchor.
    pub outbound_entries: Vec<Vec<ExecutionEntrySol>>,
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
}

/// What became of a rich Sync block before commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CandidateOutcome {
    /// Its postBatch is signed and staged; `batch_id` is the postBatch hash.
    Staged {
        /// Hash of the batch's postBatch L1 tx.
        batch_id: B256,
    },
    /// No postBatch was built for it, also when the proof-start cutoff had
    /// passed before its proof could start: its txs stay held, uncharged.
    NotPosted,
    /// The sequencer's reth refused the block when it imported it: each tx is
    /// charged an attempt, and one that reaches [`MAX_BUNDLE_ATTEMPTS`] leaves
    /// with its nonce suffix.
    BlockRefused,
    /// The prover could not finish its proof: it was unavailable, ran out of
    /// time or aborted. Its txs stay held; `charge_attempt` charges each an
    /// attempt.
    ProverFailed {
        /// Whether each tx is charged an attempt.
        charge_attempt: bool,
    },
    /// The prover rejected it. A `culprit` is a held tx the batcher matched to a
    /// validated rejection: the composer evicts its nonce suffix, and a local
    /// composer recomposes the rest against `budget`, a composer process
    /// leaves them held for the next Sync slot. Without one, as after a prover
    /// error that is not retryable, every tx is charged an attempt.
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
    /// Alloy provider for the L1 RPC, where the rollup's escrow is read.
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

    /// The gas limit every postBatch is signed with (`EEZ_MAX_POSTBATCH_GAS`).
    pub fn max_postbatch_gas(&self) -> u64 {
        self.inner.emission.max_gas
    }

    /// Each rollup's optimistic batch ledger, by rollup ID.
    pub fn ledgers(&self) -> BTreeMap<u64, Arc<crate::OptimisticallyIncluded>> {
        self.inner
            .rollups
            .iter()
            .map(|(&id, rollup)| (id, rollup.optimistic.clone()))
            .collect()
    }

    /// Resume exact, already-authorized submissions after application replay.
    pub fn resume_deliveries(&self) -> Result<(), String> {
        let Some(journal) = self.inner.committer.journal() else {
            return Ok(());
        };
        let authority = journal.authority();
        // Read before readiness: a pause landing in between must fence these
        // observers even after a same-term reactivation.
        let generation = authority.generation();
        if !authority.is_ready() {
            return Ok(());
        }
        let session = authority.local_session().map_err(|e| e.to_string())?;
        for (id, bytes) in authority.deliveries() {
            let delivery: crate::composer::recovery::Delivery =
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
                    authority: authority.clone(),
                    session,
                    generation,
                    id,
                }),
            );
        }
        Ok(())
    }

    /// Remove restored settlements L1 no longer holds, before activation.
    ///
    /// A successor restores the last committed checkpoint, which can predate an
    /// L1 reorg this node already consumed. Nothing else revisits a settled
    /// entry above the cursor, so it would block emission forever. A post that
    /// still has a successful receipt stays: this node's L1 index may just lag.
    /// A removed batch leaves uncharged, as an L1 reorg's rolled-out ones do.
    ///
    /// `true` when anything was removed: the restored L2 branch then carries a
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
                let Some(removed) = rollup.optimistic.take_settled(height, post) else {
                    continue;
                };
                rolled_out = true;
                event!(
                    name: "eez.composer.optimistic.restored_rollout",
                    Level::WARN,
                    rollup_id,
                    sync_height = height,
                    post_batch_hash = %post,
                    tx_count = removed.txs,
                    "restored settlement is no longer on L1; it leaves the ledger, uncharged",
                );
                self.inner.removed(*rollup_id, vec![removed]);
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
            let authority = self.inner.committer.journal().map(|j| j.authority());
            let _operation = if let Some(c) = &authority {
                Some(c.operations().lock().await)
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
        l1_parent: L1BlockRef,
        mode: SyncSlotMode,
    ) -> Option<SyncSlotBlock> {
        let (bundle_target, historical_target) =
            bundle_targets_for_slot(l1_parent, timestamp, mode);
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
        let mut inputs = SlotInputs {
            mode,
            batch_in_flight,
            blob_fee_error: None,
            cursor,
            sync_height,
            max_blocks: self.inner.emission.max_blocks,
        };
        // An L1 read, so it is made only when the decision uses it: on a slot
        // that cannot post, the block is empty whatever the fee.
        if let Some(config) = &ctx.blob_posting
            && slot_can_post(&inputs)
        {
            inputs.blob_fee_error = blob_fee(&ctx.l1_provider, config).await.err();
        }
        let emission = slot_emission(inputs);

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
                    NoPostReason::MissesL1Slot => {}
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
            SlotEmission::Ticket => {
                self.steady_slot(rollup_id, rollup, slot, l1_parent, cursor)
                    .await
            }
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

    /// A rich batch above the cursor that is not settled: its observer's
    /// verdict (L1's answer or a local send failure), the Deriver's rebuild
    /// of a partial settlement or the recovery of a failure is still to
    /// come, never from L2 progress.
    fn awaits_l1_verdict(&self, rollup_id: u64) -> bool {
        self.inner
            .rollups
            .get(&rollup_id)
            .is_some_and(|rollup| rollup.optimistic.awaits_l1_verdict(rollup.l1_head.cursor()))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::held_pool::HeldTx;
    use crate::ingress::Direction;
    use alloy_primitives::U256;
    use reth_chainspec::{ChainSpec, ChainSpecBuilder, MAINNET};

    /// The block gas limit of [`chain_spec`].
    pub(crate) const BLOCK_GAS_LIMIT: u64 = 30_000_000;

    /// Mainnet's forks through Cancun, on a genesis whose gas limit is
    /// [`BLOCK_GAS_LIMIT`].
    pub(crate) fn chain_spec() -> ChainSpec {
        ChainSpecBuilder::mainnet()
            .genesis(MAINNET.genesis().clone().with_gas_limit(BLOCK_GAS_LIMIT))
            .cancun_activated()
            .build()
    }

    pub(crate) fn held(sender: Address, direction: Direction, nonce: u64, hash_byte: u8) -> HeldTx {
        HeldTx {
            raw_tx: Bytes::from(vec![hash_byte; 4]),
            hash: TxHash::repeat_byte(hash_byte),
            attempts: 0,
            exclusions: 0,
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
