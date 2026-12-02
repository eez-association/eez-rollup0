//! Single-task actor that serializes every engine-API call to reth.
//!
//! Owns the `ConsensusEngineHandle`, the `PayloadBuilderHandle`,
//! the `last_header` watch, and the unsafe / safe / finalized hash cursors.
//! [`BlockCommitterHandle`] is a clone-cheap `mpsc::Sender` wrapper —
//! both the Sequencer and the Deriver hold clones, so all engine
//! traffic stays strictly ordered.
//!
//! Block commands are made of three steps: build on the head (FCU with
//! attributes, then resolve the payload), import (`newPayload`), and adopt
//! (head FCU, head mirror, optional witness feed).
//!
//! Commands:
//! - `Build` — build on a caller-named head; imports and adopts nothing.
//! - `RefreshForkchoice` — bare FCU to keep reth's view alive during quiet periods.
//! - `AdvanceSafeFinalized` — Deriver pushes safe/finalized cursors forward.
//! - `AdvanceHead` — the stateful prover selects a validated block reth already holds.
//! - `Derive` — import and adopt a block built elsewhere.
//!
//! `Build` can only build on the head: reth starts payload jobs on the FCU
//! head. A block on any other parent comes from the EVM, as
//! `eez_composer::local::build_sync_block` does.
//!
//! Until the Deriver speaks, `safe` and `finalized` stay at the boot anchors
//! (reth's persisted safe/finalized, or genesis on a fresh chain).

use core::fmt;
use eez_conductor::{Conductor, state::Session};
use std::sync::{Arc, OnceLock};

use alloy_primitives::B256;
use alloy_rpc_types_engine::{
    ForkchoiceState, ForkchoiceUpdateError, ForkchoiceUpdated, PayloadStatusEnum,
};
use reth_engine_primitives::{BeaconForkChoiceUpdateError, ConsensusEngineHandle};
use reth_ethereum_engine_primitives::EthPayloadAttributes;
use reth_payload_builder::PayloadBuilderHandle;
use reth_payload_primitives::{BuiltPayload, ExecutionPayload, PayloadKind, PayloadTypes};
use reth_primitives_traits::{HeaderTy, NodePrimitives, SealedHeader, SealedHeaderFor};
use reth_storage_api::{BlockIdReader, BlockReader};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{Level, event};

use crate::error::{DriverError, DriverResult};

/// Command-channel capacity. Small — both Sequencer and Deriver issue at
/// most one command per L1/L2 cycle and wait for the response; queueing
/// more than a couple at a time would indicate the engine is wedged
/// anyway.
const COMMAND_BUFFER: usize = 16;

/// Application adapter for commit-before-publication. Installed once at boot;
/// all handle clones and the actor share the same adapter.
#[async_trait::async_trait]
pub trait PayloadJournal<T: PayloadTypes>: Send + Sync {
    fn conductor(&self) -> &Conductor;
    async fn commit(
        &self,
        session: Session,
        payload: &T::ExecutionData,
        header: &SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<()>;
    async fn checkpoint(&self, session: Session) -> DriverResult<()>;
    async fn delivery(
        &self,
        session: Session,
        id: String,
        data: Vec<u8>,
        block: Option<(
            &T::ExecutionData,
            &SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        )>,
    ) -> DriverResult<()>;
}
type Journal<T> = Arc<OnceLock<Arc<dyn PayloadJournal<T>>>>;

/// A block the engine built on the committer's head, not yet imported or adopted.
pub struct BuiltBlock<T: PayloadTypes> {
    /// Header of the built block.
    pub header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    /// The same block as an engine payload, ready for `newPayload`.
    pub payload: T::ExecutionData,
}

impl<T: PayloadTypes> fmt::Debug for BuiltBlock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuiltBlock")
            .field("header", &self.header)
            .finish_non_exhaustive()
    }
}

/// Follower unsafe-head forkchoice result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkchoiceOutcome {
    /// Reth accepted the forkchoice as canonical.
    Valid,
    /// Reth accepted the target as a sync target and still needs to
    /// backfill/import blocks.
    Syncing,
    /// Reth rejected the forkchoice state as internally inconsistent.
    InvalidState,
}

enum CommitCommand<T: PayloadTypes> {
    Build {
        parent_hash: B256,
        attrs: EthPayloadAttributes,
        response: oneshot::Sender<DriverResult<BuiltBlock<T>>>,
    },
    RefreshForkchoice {
        response: oneshot::Sender<DriverResult<()>>,
    },
    AdvanceSafeFinalized {
        safe: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        finalized: B256,
        response: oneshot::Sender<DriverResult<()>>,
    },
    AdvanceHead {
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        response: oneshot::Sender<DriverResult<ForkchoiceOutcome>>,
    },
    SyncTo {
        target: B256,
        response: oneshot::Sender<DriverResult<ForkchoiceOutcome>>,
    },
    AdoptSynced {
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        response: oneshot::Sender<DriverResult<()>>,
    },
    Validate {
        payload: T::ExecutionData,
        response: oneshot::Sender<DriverResult<()>>,
    },
    Derive {
        session: Option<Session>,
        payload: <T as PayloadTypes>::ExecutionData,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        /// Emit this block to the prover witness feed. TRUE only for a PRODUCED
        /// block (e.g. `commit_one_prebuilt`); FALSE for a follower / L1-reconcile
        /// re-derive, so the prover is never double-fed the same block.
        feed_witness: bool,
        response: oneshot::Sender<DriverResult<DeriveOutcome>>,
    },
    /// Roll the canonical head back to `target_header`. Used by the
    /// composer when a Sync block's bundle didn't settle on L1: per the
    /// "L1 root is the finality oracle" model that block is
    /// unfinalized and must be rebuilt.
    ReorgTo {
        target_header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        response: oneshot::Sender<DriverResult<()>>,
    },
}

/// Successful result of [`BlockCommitterHandle::commit_derived`].
#[derive(Debug, Clone, Copy)]
pub struct DeriveOutcome {
    /// Hash of the block reth accepted as the new canonical head.
    pub block_hash: B256,
    /// Block number of the new canonical head.
    pub block_number: u64,
}

/// Clone-cheap handle to the spawned block-committer actor. Carries
/// a `watch` head mirror the actor writes on every head change
/// ([`Self::subscribe_head`] observes the latest) — fixes the `invalid payload attributes` race
/// (Sequencer reads the post-Derive head without `CanonStateNotification`
/// lag).
pub struct BlockCommitterHandle<T: PayloadTypes> {
    sender: mpsc::Sender<CommitCommand<T>>,
    journal: Journal<T>,
    last_header: watch::Receiver<SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>>,
    /// Held by the Deriver across a whole batch reconcile and by the
    /// Sequencer across each commit, so their head moves never interleave.
    /// [`Self::build`] holds it only while it sends the build.
    reconcile_lock: Arc<tokio::sync::Mutex<()>>,
}

impl<T: PayloadTypes> Clone for BlockCommitterHandle<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            journal: self.journal.clone(),
            last_header: self.last_header.clone(),
            reconcile_lock: Arc::clone(&self.reconcile_lock),
        }
    }
}

impl<T: PayloadTypes> fmt::Debug for BlockCommitterHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockCommitterHandle")
            .finish_non_exhaustive()
    }
}

impl<T> BlockCommitterHandle<T>
where
    T: PayloadTypes<PayloadAttributes = EthPayloadAttributes> + Send + Sync + 'static,
    <T::BuiltPayload as BuiltPayload>::Primitives: Send + Sync + 'static,
    SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>: Send,
{
    /// Spawn the actor. `safe_header` / `finalized_hash` seed the forkchoice
    /// anchors until the Deriver advances them; they must be durable canonical
    /// blocks (persisted safe/finalized or genesis), never the speculative
    /// head, which L1-derived replays can displace into a rejected FCU.
    #[must_use]
    pub fn spawn(
        initial_header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        safe_header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        finalized_hash: B256,
        to_engine: ConsensusEngineHandle<T>,
        payload_builder: PayloadBuilderHandle<T>,
        witness_sender: Option<mpsc::UnboundedSender<B256>>,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(COMMAND_BUFFER);
        let initial_hash = initial_header.hash();
        let (head_tx, last_header) = watch::channel(initial_header);
        let journal = Arc::new(OnceLock::new());
        let actor = Actor {
            journal: journal.clone(),
            receiver,
            to_engine,
            payload_builder,
            head_tx,
            unsafe_head_hash: initial_hash,
            safe_header,
            finalized_hash,
            witness_sender,
        };
        tokio::spawn(actor.run());
        Self {
            journal,
            sender,
            last_header,
            reconcile_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    pub fn install_journal(&self, journal: Arc<dyn PayloadJournal<T>>) -> DriverResult<()> {
        self.journal
            .set(journal)
            .map_err(|_| DriverError::Coordination("journal already installed".into()))
    }
    pub fn journal(&self) -> Option<Arc<dyn PayloadJournal<T>>> {
        self.journal.get().cloned()
    }

    /// [`Self::spawn`] with anchors read from `provider`: head from the best
    /// block, safe/finalized from reth's persisted forkchoice state, falling
    /// back to genesis when none is recorded yet.
    ///
    /// # Errors
    ///
    /// `provider` (lookup failure), `missing_header` (a referenced
    /// header is absent — brief startup race).
    pub fn spawn_from_provider<P>(
        provider: &P,
        to_engine: ConsensusEngineHandle<T>,
        payload_builder: PayloadBuilderHandle<T>,
        witness_sender: Option<mpsc::UnboundedSender<B256>>,
    ) -> DriverResult<Self>
    where
        <T::BuiltPayload as BuiltPayload>::Primitives: NodePrimitives,
        P: BlockReader<Header = HeaderTy<<T::BuiltPayload as BuiltPayload>::Primitives>>
            + BlockIdReader,
    {
        let best = provider
            .best_block_number()
            .map_err(|e| DriverError::Provider(e.to_string()))?;
        let initial_header = provider
            .sealed_header(best)
            .map_err(|e| DriverError::Provider(e.to_string()))?
            .ok_or(DriverError::MissingHeader { block_number: best })?;
        let genesis =
            || -> DriverResult<SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>> {
                provider
                    .sealed_header(0)
                    .map_err(|e| DriverError::Provider(e.to_string()))?
                    .ok_or(DriverError::MissingHeader { block_number: 0 })
            };
        let safe_header = match provider
            .safe_block_num_hash()
            .map_err(|e| DriverError::Provider(e.to_string()))?
        {
            Some(safe) => provider
                .header(safe.hash)
                .map_err(|e| DriverError::Provider(e.to_string()))?
                .map(|header| SealedHeader::new(header, safe.hash))
                .ok_or(DriverError::MissingHeader {
                    block_number: safe.number,
                })?,
            None => genesis()?,
        };
        let finalized_hash = match provider
            .finalized_block_num_hash()
            .map_err(|e| DriverError::Provider(e.to_string()))?
        {
            Some(finalized) => finalized.hash,
            None => genesis()?.hash(),
        };
        Ok(Self::spawn(
            initial_header,
            safe_header,
            finalized_hash,
            to_engine,
            payload_builder,
            witness_sender,
        ))
    }

    /// Hold across a multi-block reconcile, or across one commit's parent
    /// check and `commit_derived`, so no other holder moves the head between.
    /// A [`Self::build`] called meanwhile waits until the guard drops.
    pub async fn begin_reconcile(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.reconcile_lock).lock_owned().await
    }

    /// Clone of the actor's current canonical head mirror. Reflects the
    /// latest head write of any command — no broadcast lag.
    #[must_use]
    pub fn last_header(&self) -> SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>
    where
        SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>: Clone,
    {
        self.last_header.borrow().clone()
    }

    /// Receiver whose current value is the head now; `changed()` fires on
    /// every later head write. Keeps only the latest, so a slow subscriber never lags the actor.
    #[must_use]
    pub fn subscribe_head(
        &self,
    ) -> watch::Receiver<SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>> {
        let mut rx = self.last_header.clone();
        // The clone inherits this handle's stale seen-version; start from now.
        rx.mark_unchanged();
        rx
    }

    /// Builds a block on the head with `attrs` and returns it without
    /// importing or adopting it. The head, safe and finalized cursors and the
    /// witness feed stay as they are.
    ///
    /// The actor compares `parent_hash` with its head right before the FCU, so
    /// no other command can move the head in between. The block can still go
    /// stale later; whoever adopts it checks its parent again.
    ///
    /// It sends the build under the reconcile lock, so the build never queues
    /// between a reconcile's commands. It releases the lock before the
    /// payload builds. Called while holding the [`Self::begin_reconcile`]
    /// guard, it deadlocks.
    ///
    /// # Errors
    ///
    /// - [`DriverError::StaleParent`] when the head is not `parent_hash`; the
    ///   engine sees no call.
    /// - [`DriverError::InvalidForkchoice`] or [`DriverError::PayloadMissing`]
    ///   when reth starts no payload job or loses it.
    /// - Engine-API transport failures or `committer_closed`.
    pub async fn build(
        &self,
        parent_hash: B256,
        attrs: EthPayloadAttributes,
    ) -> DriverResult<BuiltBlock<T>> {
        let (response_tx, response_rx) = oneshot::channel();
        let guard = self.reconcile_lock.lock().await;
        self.sender
            .send(CommitCommand::Build {
                parent_hash,
                attrs,
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        drop(guard);
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }

    /// Re-publishes the current forkchoice state without attaching
    /// payload attributes. Used by the Sequencer's slow refresh timer
    /// to keep reth's engine view alive during quiet periods.
    ///
    /// # Errors
    ///
    /// - [`DriverError::EngineNotReady`] when reth answers SYNCING.
    /// - [`DriverError::InvalidForkchoice`] when reth rejects the forkchoice.
    /// - Engine-API transport failures or `committer_closed`.
    pub async fn refresh_forkchoice(&self) -> DriverResult<()> {
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(CommitCommand::RefreshForkchoice {
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }

    /// Updates the `safe` and `finalized` cursors and sends a fresh FCU
    /// with the same head reth currently has. Used by the Deriver
    /// (stage 3) to push L1-derived safe/finalized advances into reth.
    /// Takes the full safe header so a head demotion triggered by the
    /// update can repair the `last_header` parenting mirror too.
    ///
    /// # Errors
    ///
    /// [`DriverError::EngineNotReady`] on SYNCING, engine-API transport
    /// failures, or `committer_closed`. If reth rejects the updated triplet
    /// (e.g., the safe / finalized hashes aren't on its canonical chain),
    /// returns [`DriverError::InvalidForkchoice`].
    pub async fn advance_safe_finalized(
        &self,
        safe: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        finalized: B256,
    ) -> DriverResult<()> {
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(CommitCommand::AdvanceSafeFinalized {
                safe,
                finalized,
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }

    /// Roll the canonical L2 head back to `target_header` (FCU with
    /// this hash, dropping any blocks past it). reth unwinds silently, so
    /// its pool never gets the dropped blocks' txs back.
    ///
    /// On an L1 reorg retreat (`Deriver::on_l1_reorg`) the caller advances
    /// safe/finalized FIRST — the reverse order yields an FCU where
    /// safe ≠ ancestor(head), which reth rejects.
    ///
    /// # Errors
    ///
    /// - an engine-RPC error on transport failure.
    /// - an invalid-forkchoice error if reth rejects the
    ///   target hash (not on its canonical chain).
    /// - [`DriverError::EngineNotReady`] on `SYNCING`; the head mirror stays.
    /// - `committer_closed` if the actor is gone.
    pub async fn reorg_to(
        &self,
        target_header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<()> {
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(CommitCommand::ReorgTo {
                target_header,
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }

    /// Advances the unsafe head mirror through a bare FCU. Safe and
    /// finalized stay exactly where the committer last accepted them.
    ///
    /// A `SYNCING` response returns [`ForkchoiceOutcome::Syncing`] and moves
    /// nothing, so later FCUs don't carry a head reth lacks; the caller retries.
    ///
    /// # Errors
    ///
    /// Transport failures or `committer_closed`.
    pub async fn advance_unsafe_head(
        &self,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<ForkchoiceOutcome> {
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(CommitCommand::AdvanceHead {
                header,
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }

    /// Sends FCU `{head, safe, finalized} = target` so reth syncs to it.
    /// Changes no mirror, anchor or `unsafe_head_hash`: on `SYNCING` nothing
    /// is left behind, so the caller can repeat the call until `Valid`.
    ///
    /// # Errors
    ///
    /// Transport failures, [`DriverError::InvalidForkchoice`] on `INVALID`,
    /// or `committer_closed`.
    pub async fn sync_to(&self, target: B256) -> DriverResult<ForkchoiceOutcome> {
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(CommitCommand::SyncTo {
                target,
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }

    /// Points the head, safe and finalized mirrors at `header`, with no FCU.
    /// Call only after [`Self::sync_to`] returned `Valid` for this header: reth
    /// already holds head = safe = finalized = it.
    ///
    /// # Errors
    ///
    /// `committer_closed` if the actor is gone.
    pub async fn adopt_synced(
        &self,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<()> {
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(CommitCommand::AdoptSynced {
                header,
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }

    async fn production_session(&self) -> DriverResult<Option<Session>> {
        match self.journal.get() {
            Some(journal) => journal
                .conductor()
                .session()
                .await
                .map(Some)
                .map_err(|e| DriverError::Coordination(e.to_string())),
            None => Ok(None),
        }
    }
    /// Execute/validate a payload without changing forkchoice or authorizing
    /// publication. Used before durably authorizing a bundle containing it.
    pub async fn validate_payload(
        &self,
        payload: <T as PayloadTypes>::ExecutionData,
    ) -> DriverResult<()> {
        let (response, reply) = oneshot::channel();
        self.sender
            .send(CommitCommand::Validate { payload, response })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        reply.await.map_err(|_| DriverError::CommitterClosed)?
    }
    /// Commit a Deriver-built [`ExecutionData`] via `newPayloadV3` +
    /// head-FCU. `safe` / `finalized` are unchanged; move them via
    /// [`Self::advance_safe_finalized`].
    ///
    /// # Errors
    ///
    /// `engine_not_ready`, `invalid_payload`, `invalid_forkchoice`, or `committer_closed`.
    ///
    /// [`ExecutionData`]: reth_payload_primitives::PayloadTypes::ExecutionData
    pub async fn commit_derived(
        &self,
        payload: <T as PayloadTypes>::ExecutionData,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        feed_witness: bool,
    ) -> DriverResult<DeriveOutcome> {
        // L1 reconciliation and replica replay are authoritative independently
        // of production leadership. Witness capture must not imply journaling.
        self.send_derived(payload, header, feed_witness, None).await
    }

    /// Commit locally produced work under the caller's production authority.
    pub async fn commit_produced(
        &self,
        payload: <T as PayloadTypes>::ExecutionData,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<DeriveOutcome> {
        self.send_derived(payload, header, true, self.production_session().await?)
            .await
    }

    async fn send_derived(
        &self,
        payload: <T as PayloadTypes>::ExecutionData,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        feed_witness: bool,
        session: Option<Session>,
    ) -> DriverResult<DeriveOutcome> {
        let (response_tx, response_rx) = oneshot::channel();
        self.sender
            .send(CommitCommand::Derive {
                session,
                payload,
                header,
                feed_witness,
                response: response_tx,
            })
            .await
            .map_err(|_| DriverError::CommitterClosed)?;
        response_rx
            .await
            .map_err(|_| DriverError::CommitterClosed)?
    }
}

struct Actor<T: PayloadTypes> {
    journal: Journal<T>,
    receiver: mpsc::Receiver<CommitCommand<T>>,
    to_engine: ConsensusEngineHandle<T>,
    payload_builder: PayloadBuilderHandle<T>,
    /// Head mirror read by the handles. The actor is the sole writer, only via
    /// [`Self::set_head`].
    head_tx: watch::Sender<SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>>,
    /// Last head accepted by forkchoice. May point at a syncing unsafe head
    /// before reth has imported the canonical header.
    unsafe_head_hash: B256,
    /// Current safe anchor. The full header (not just the hash) so a
    /// head demotion can rewrite the head mirror to a valid parent.
    safe_header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    finalized_hash: B256,
    /// Prover-feed trigger (prover-chain P1): after a PRODUCED block
    /// canonicalizes, the actor hands its hash here so the out-of-loop witness
    /// task can re-execute it on parent state for the proof feed. `None` outside
    /// composer mode. The heavy re-exec is NOT done inline — that would stall the
    /// actor loop; only the trigger is emitted. Fired by `process_derive` ONLY
    /// when `feed_witness` is set (a produced block); a follower / L1-reconcile
    /// re-derive passes `feed_witness=false` so the prover isn't double-fed the
    /// same block.
    witness_sender: Option<mpsc::UnboundedSender<B256>>,
}

impl<T> Actor<T>
where
    T: PayloadTypes<PayloadAttributes = EthPayloadAttributes> + Send + Sync + 'static,
    <T::BuiltPayload as BuiltPayload>::Primitives: Send + Sync + 'static,
    SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>: Send,
{
    fn feed_witness(&self, block_hash: B256) {
        let Some(sender) = &self.witness_sender else {
            return;
        };
        if let Err(err) = sender.send(block_hash) {
            event!(
                name: "eez.committer.witness_feed.send_failed",
                Level::ERROR,
                block.hash = %block_hash,
                error = %err,
                "witness-feed channel closed; prover-capture task is gone — blocks will stop being proven and settlement will stall",
            );
        }
    }

    async fn run(mut self) {
        while let Some(cmd) = self.receiver.recv().await {
            match cmd {
                CommitCommand::Validate { payload, response } => {
                    let _ = response.send(self.import(payload).await);
                }
                CommitCommand::Build {
                    parent_hash,
                    attrs,
                    response,
                } => {
                    let result = self.process_build(parent_hash, attrs).await;
                    let _ = response.send(result);
                }
                CommitCommand::RefreshForkchoice { response } => {
                    let result = self.process_refresh_forkchoice().await;
                    let _ = response.send(result);
                }
                CommitCommand::AdvanceSafeFinalized {
                    safe,
                    finalized,
                    response,
                } => {
                    let result = self.process_advance_safe_finalized(safe, finalized).await;
                    let _ = response.send(result);
                }
                CommitCommand::AdvanceHead { header, response } => {
                    let result = self.process_advance_head(header).await;
                    let _ = response.send(result);
                }
                CommitCommand::SyncTo { target, response } => {
                    let result = self.process_sync_to(target).await;
                    let _ = response.send(result);
                }
                CommitCommand::AdoptSynced { header, response } => {
                    self.finalized_hash = header.hash();
                    self.safe_header = header.clone();
                    self.set_head(header);
                    let _ = response.send(Ok(()));
                }
                CommitCommand::Derive {
                    session,
                    payload,
                    header,
                    feed_witness,
                    response,
                } => {
                    let result = self
                        .process_derive(payload, header, feed_witness, session)
                        .await;
                    let _ = response.send(result);
                }
                CommitCommand::ReorgTo {
                    target_header,
                    response,
                } => {
                    let result = self.process_reorg_to(target_header).await;
                    let _ = response.send(result);
                }
            }
        }
    }

    async fn process_reorg_to(
        &mut self,
        target_header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<()> {
        let target_hash = target_header.hash();
        // safe/finalized unchanged — only L1 advances them, and a
        // dropped-bundle reorg can't invalidate an L1-confirmed block.
        let state = ForkchoiceState {
            head_block_hash: target_hash,
            safe_block_hash: self.safe_header.hash(),
            finalized_block_hash: self.finalized_hash,
        };
        let res = self
            .to_engine
            .fork_choice_updated(state, None)
            .await
            .map_err(|e| DriverError::EngineRpc(e.to_string()))?;
        if res.is_syncing() {
            return Err(DriverError::EngineNotReady(format!(
                "reorg_to({target_hash}): {res:?}"
            )));
        }
        if !res.is_valid() {
            return Err(DriverError::InvalidForkchoice(format!(
                "reorg_to({target_hash}): {res:?}"
            )));
        }
        // Mirror the head only AFTER reth accepted the FCU — writing it
        // first then erroring would leave every later compose building
        // on a head reth never adopted (permanent stale-parent loop).
        // `set_head` keeps `unsafe_head_hash` current: a bare
        // FCU (forkchoice_state reads `unsafe_head_hash`) fires on every
        // BatchPosted via `process_advance_safe_finalized`, and a stale
        // `unsafe_head_hash` would re-canonicalize the orphan we just
        // reorged away — silently undoing this recovery.
        self.set_head(target_header);
        Ok(())
    }

    /// The only head-mirror write: keeps `unsafe_head_hash` in lockstep and publishes.
    fn set_head(&mut self, header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>) {
        self.unsafe_head_hash = header.hash();
        self.head_tx.send_replace(header);
    }

    fn forkchoice_state(&self) -> ForkchoiceState {
        ForkchoiceState {
            head_block_hash: self.unsafe_head_hash,
            safe_block_hash: self.safe_header.hash(),
            finalized_block_hash: self.finalized_hash,
        }
    }

    /// Sends `state` via FCU; on an inconsistent-forkchoice rejection where
    /// the unsafe head (≠ safe) is the suspect, demote it to the safe anchor
    /// and retry once, rewriting both `unsafe_head_hash` and the head mirror so
    /// later ticks don't re-send the same bad triplet. `safe_header`'s hash
    /// must equal `state.safe_block_hash`.
    async fn forkchoice_or_demote_head(
        &mut self,
        mut state: ForkchoiceState,
        safe_header: &SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<ForkchoiceUpdated> {
        match self.to_engine.fork_choice_updated(state, None).await {
            Ok(res) => Ok(res),
            Err(BeaconForkChoiceUpdateError::ForkchoiceUpdateError(
                ForkchoiceUpdateError::InvalidState,
            )) if state.head_block_hash != state.safe_block_hash => {
                event!(
                    name: "eez.committer.unsafe_head.demoted",
                    Level::WARN,
                    head = %state.head_block_hash,
                    safe = %state.safe_block_hash,
                    "engine rejected forkchoice as inconsistent; demoting unsafe head to the safe anchor",
                );
                debug_assert_eq!(safe_header.hash(), state.safe_block_hash);
                self.set_head(safe_header.clone());
                state.head_block_hash = state.safe_block_hash;
                self.to_engine
                    .fork_choice_updated(state, None)
                    .await
                    .map_err(|e| DriverError::EngineRpc(e.to_string()))
            }
            Err(err) => Err(DriverError::EngineRpc(err.to_string())),
        }
    }

    async fn process_refresh_forkchoice(&mut self) -> DriverResult<()> {
        let state = self.forkchoice_state();
        let safe_header = self.safe_header.clone();
        let res = self.forkchoice_or_demote_head(state, &safe_header).await?;
        require_valid_forkchoice(&res)?;
        Ok(())
    }

    async fn process_advance_safe_finalized(
        &mut self,
        safe: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        finalized: B256,
    ) -> DriverResult<()> {
        let mut state = self.forkchoice_state();
        state.safe_block_hash = safe.hash();
        state.finalized_block_hash = finalized;
        let res = self.forkchoice_or_demote_head(state, &safe).await?;
        require_valid_forkchoice(&res)?;
        self.safe_header = safe;
        self.finalized_hash = finalized;
        Ok(())
    }

    async fn process_sync_to(&mut self, target: B256) -> DriverResult<ForkchoiceOutcome> {
        let state = ForkchoiceState {
            head_block_hash: target,
            safe_block_hash: target,
            finalized_block_hash: target,
        };
        let res = match self.to_engine.fork_choice_updated(state, None).await {
            Ok(res) => res,
            Err(BeaconForkChoiceUpdateError::ForkchoiceUpdateError(
                ForkchoiceUpdateError::InvalidState,
            )) => return Ok(ForkchoiceOutcome::InvalidState),
            Err(err) => return Err(DriverError::EngineRpc(err.to_string())),
        };
        classify_advance_head_response(&res)
    }

    async fn process_advance_head(
        &mut self,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
    ) -> DriverResult<ForkchoiceOutcome> {
        let mut state = self.forkchoice_state();
        state.head_block_hash = header.hash();
        let res = match self.to_engine.fork_choice_updated(state, None).await {
            Ok(res) => res,
            Err(BeaconForkChoiceUpdateError::ForkchoiceUpdateError(
                ForkchoiceUpdateError::InvalidState,
            )) => return Ok(ForkchoiceOutcome::InvalidState),
            Err(err) => return Err(DriverError::EngineRpc(err.to_string())),
        };
        let outcome = classify_advance_head_response(&res)?;
        if outcome == ForkchoiceOutcome::Valid {
            self.set_head(header);
        }
        Ok(outcome)
    }

    async fn process_derive(
        &mut self,
        payload: <T as PayloadTypes>::ExecutionData,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        feed_witness: bool,
        session: Option<Session>,
    ) -> DriverResult<DeriveOutcome> {
        if let Some(session) = session {
            self.journal
                .get()
                .expect("journal required for session")
                .conductor()
                .confirm(session)
                .await
                .map_err(|e| DriverError::Coordination(e.to_string()))?;
        }
        let block_hash = payload.block_hash();
        let block_number = payload.block_number();
        self.import(payload.clone()).await?;
        if let Some(session) = session {
            self.journal
                .get()
                .expect("journal required for session")
                .commit(session, &payload, &header)
                .await?;
        }
        self.adopt(header, feed_witness).await?;
        if session.is_some() {
            self.journal
                .get()
                .expect("journal required for session")
                .conductor()
                .progress()
                .await;
        }
        Ok(DeriveOutcome {
            block_hash,
            block_number,
        })
    }

    /// Refuses a stale parent before the engine sees any call.
    async fn process_build(
        &self,
        parent_hash: B256,
        attrs: EthPayloadAttributes,
    ) -> DriverResult<BuiltBlock<T>> {
        let head = self.head_tx.borrow().hash();
        if head != parent_hash {
            return Err(DriverError::StaleParent {
                expected: parent_hash,
                actual: head,
            });
        }
        self.build_on_head(attrs).await
    }

    /// Builds a block on the head through reth's payload service. Moves
    /// nothing: the FCU names the current head.
    async fn build_on_head(&self, attrs: EthPayloadAttributes) -> DriverResult<BuiltBlock<T>> {
        let state = ForkchoiceState {
            head_block_hash: self.head_tx.borrow().hash(),
            safe_block_hash: self.safe_header.hash(),
            finalized_block_hash: self.finalized_hash,
        };
        let fcu = self
            .to_engine
            .fork_choice_updated(state, Some(attrs))
            .await
            .map_err(|e| DriverError::EngineRpc(e.to_string()))?;
        if !fcu.is_valid() {
            return Err(DriverError::InvalidForkchoice(format!("{fcu:?}")));
        }
        let payload_id = fcu.payload_id.ok_or(DriverError::PayloadMissing)?;

        let built = self
            .payload_builder
            .resolve_kind(payload_id, PayloadKind::WaitForPending)
            .await
            .ok_or(DriverError::PayloadMissing)?
            .map_err(|e| DriverError::EngineRpc(e.to_string()))?;
        Ok(BuiltBlock {
            header: built.block().sealed_header().clone(),
            payload: T::block_to_payload(built.block().clone(), None),
        })
    }

    /// `newPayload` with no forkchoice update. SYNCING or ACCEPTED means
    /// reth has not validated the block yet.
    async fn import(&self, payload: <T as PayloadTypes>::ExecutionData) -> DriverResult<()> {
        let np = self
            .to_engine
            .new_payload(payload)
            .await
            .map_err(|e| DriverError::EngineRpc(e.to_string()))?;
        if matches!(
            np.status,
            PayloadStatusEnum::Syncing | PayloadStatusEnum::Accepted
        ) {
            return Err(DriverError::EngineNotReady(format!("{np:?}")));
        }
        if !np.is_valid() {
            return Err(DriverError::InvalidPayload(format!("{np:?}")));
        }
        Ok(())
    }

    /// Makes an imported block the head: head FCU, then the head mirror.
    /// Safe and finalized stay put. `feed_witness` is set only by the
    /// producer, so a re-derived block never feeds the prover twice.
    async fn adopt(
        &mut self,
        header: SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>,
        feed_witness: bool,
    ) -> DriverResult<()> {
        let block_hash = header.hash();
        let mut state = self.forkchoice_state();
        state.head_block_hash = block_hash;
        let fcu = self
            .to_engine
            .fork_choice_updated(state, None)
            .await
            .map_err(|e| DriverError::EngineRpc(e.to_string()))?;
        if fcu.is_syncing() {
            return Err(DriverError::EngineNotReady(format!("{fcu:?}")));
        }
        if !fcu.is_valid() {
            return Err(DriverError::InvalidForkchoice(format!("{fcu:?}")));
        }
        self.set_head(header);
        // The block is canonical now, so the witness task's
        // `recovered_block(hash)` resolves on the first try.
        if feed_witness {
            self.feed_witness(block_hash);
        }
        Ok(())
    }
}

/// `SYNCING` applied nothing, so it must not move safe/finalized anchors.
fn require_valid_forkchoice(res: &ForkchoiceUpdated) -> DriverResult<()> {
    match classify_advance_head_response(res)? {
        ForkchoiceOutcome::Valid => Ok(()),
        _ => Err(DriverError::EngineNotReady(format!("{res:?}"))),
    }
}

fn classify_advance_head_response(res: &ForkchoiceUpdated) -> DriverResult<ForkchoiceOutcome> {
    if res.is_valid() {
        Ok(ForkchoiceOutcome::Valid)
    } else if res.is_syncing() {
        Ok(ForkchoiceOutcome::Syncing)
    } else {
        Err(DriverError::InvalidForkchoice(format!("{res:?}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;
    use reth_engine_primitives::BeaconEngineMessage;
    use reth_ethereum_engine_primitives::EthEngineTypes;
    use reth_ethereum_primitives::BlockBody;
    use reth_primitives_traits::SealedBlock;

    use crate::test_engine::{self, EngineCall, MockEngine, MockStatus};

    #[tokio::test]
    async fn production_is_fenced_but_derived_witness_replay_is_allowed() {
        let dir = tempfile::tempdir().unwrap();
        let config = serde_json::json!({
            "id": 1, "cluster": "gate-test", "listen": "127.0.0.1:0",
            "peers": {"1": "http://127.0.0.1:1", "2": "http://127.0.0.1:2", "3": "http://127.0.0.1:3"},
            "storage": dir.path().join("raft.db"), "token": "trusted-test-cluster-secret-token"
        });
        let conductor = Conductor::start(serde_json::from_value(config).unwrap())
            .await
            .unwrap();
        let (engine_tx, mut engine_rx) = mpsc::unbounded_channel();
        let (witness_tx, mut witness_rx) = mpsc::unbounded_channel();
        let handle = BlockCommitterHandle::<EthEngineTypes>::spawn(
            sealed(0),
            sealed(0),
            B256::ZERO,
            ConsensusEngineHandle::new(engine_tx),
            PayloadBuilderHandle::new(mpsc::unbounded_channel().0),
            Some(witness_tx),
        );
        handle
            .install_journal(Arc::new(RejectJournal(conductor.clone())))
            .unwrap();
        let block = reth_ethereum_primitives::Block {
            header: Header {
                number: 1,
                ..Default::default()
            },
            body: BlockBody::default(),
        };
        let header = SealedHeader::seal_slow(block.header.clone());
        let payload =
            alloy_rpc_types_engine::ExecutionData::from_block_unchecked(header.hash(), &block);
        assert!(matches!(
            handle
                .commit_produced(payload.clone(), header.clone())
                .await,
            Err(DriverError::Coordination(_))
        ));
        // Work already queued before demotion must also fail at the actor's
        // commit-before-engine boundary. The engine channel is real; its RPC
        // responses are deliberately absent so an accidental send cannot pass.
        let (response, reply) = oneshot::channel();
        handle
            .sender
            .send(CommitCommand::Derive {
                payload: payload.clone(),
                header: header.clone(),
                feed_witness: true,
                session: Some(Session { term: 1, node: 1 }),
                response,
            })
            .await
            .unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(2), reply)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(DriverError::Coordination(_))));
        assert!(matches!(
            engine_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(handle.last_header().number, 0);
        tokio::spawn(async move {
            while let Some(msg) = engine_rx.recv().await {
                let valid =
                    alloy_rpc_types_engine::PayloadStatus::from_status(PayloadStatusEnum::Valid);
                match msg {
                    BeaconEngineMessage::NewPayload { tx, .. } => {
                        let _ = tx.send(Ok(valid));
                    }
                    BeaconEngineMessage::ForkchoiceUpdated { tx, .. } => {
                        let _ = tx.send(Ok(reth_engine_primitives::OnForkChoiceUpdated::valid(
                            valid,
                        )));
                    }
                    _ => {}
                }
            }
        });
        // Model composition holding mutable pool/ledger state. A Deriver
        // replacement must neither wait for this lock nor snapshot that state.
        let _operation = conductor.operations.lock().await;
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            handle.commit_derived(payload, header.clone(), true),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(witness_rx.recv().await, Some(header.hash()));
        assert_eq!(handle.last_header().hash(), header.hash());
        assert_eq!(
            conductor.state().revision,
            0,
            "derived replacement must not journal a checkpoint"
        );
        conductor.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn invalid_or_unvalidated_payloads_never_enter_the_journal() {
        use eez_conductor::state::{Branch, Change, Head};
        use std::sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        };
        type Events = Arc<Mutex<Vec<&'static str>>>;
        struct CheckedJournal {
            conductor: Conductor,
            events: Events,
            reject: Arc<AtomicBool>,
        }
        #[async_trait::async_trait]
        impl PayloadJournal<EthEngineTypes> for CheckedJournal {
            fn conductor(&self) -> &Conductor {
                &self.conductor
            }
            async fn commit(
                &self,
                session: Session,
                payload: &alloy_rpc_types_engine::ExecutionData,
                header: &SealedHeader,
            ) -> DriverResult<()> {
                self.events.lock().unwrap().push("journal");
                if self.reject.load(Ordering::Relaxed) {
                    return Err(DriverError::Coordination("injected write failure".into()));
                }
                self.conductor
                    .write(
                        session,
                        Change::Head {
                            expected: self.conductor.state().head.map(|h| h.hash),
                            branch: Branch {
                                settled: (header.number - 1, header.parent_hash.to_string()),
                                blocks: vec![Head {
                                    hash: header.hash().to_string(),
                                    parent: header.parent_hash.to_string(),
                                    number: header.number,
                                    anchor: None,
                                    payload: serde_json::to_vec(payload).unwrap(),
                                    header: serde_json::to_vec(header.header()).unwrap(),
                                }],
                            },
                            checkpoint: vec![],
                        },
                    )
                    .await
                    .map_err(|e| DriverError::Coordination(e.to_string()))
            }
            async fn checkpoint(&self, _: Session) -> DriverResult<()> {
                unreachable!()
            }
            async fn delivery(
                &self,
                _: Session,
                _: String,
                _: Vec<u8>,
                _: Option<(&alloy_rpc_types_engine::ExecutionData, &SealedHeader)>,
            ) -> DriverResult<()> {
                unreachable!()
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let sockets: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addresses: Vec<_> = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
        let peers: std::collections::BTreeMap<_, _> = addresses
            .iter()
            .enumerate()
            .map(|(i, a)| ((i + 1) as u64, format!("http://{a}")))
            .collect();
        drop(sockets);
        let mut members = Vec::new();
        for (i, address) in addresses.iter().enumerate() {
            members.push(Conductor::start(serde_json::from_value(serde_json::json!({
                "id": i + 1, "cluster": "validation-order", "listen": address, "peers": peers,
                "storage": dir.path().join(format!("{i}.db")), "token": "trusted-test-cluster-secret-token", "bootstrap": i == 0
            })).unwrap()).await.unwrap());
        }
        let conductor = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                for c in &members {
                    if let Some(session) = c.candidate()
                        && c.activate(session, 1, c.state().revision).await.is_ok()
                    {
                        return c.clone();
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let events: Events = Arc::default();
        let status = Arc::new(Mutex::new(PayloadStatusEnum::Valid));
        let reject = Arc::new(AtomicBool::new(false));
        let (engine_tx, mut engine_rx) = mpsc::unbounded_channel();
        let rec = events.clone();
        let response_status = status.clone();
        tokio::spawn(async move {
            while let Some(msg) = engine_rx.recv().await {
                match msg {
                    BeaconEngineMessage::NewPayload { tx, .. } => {
                        rec.lock().unwrap().push("validate");
                        let _ = tx.send(Ok(alloy_rpc_types_engine::PayloadStatus::from_status(
                            response_status.lock().unwrap().clone(),
                        )));
                    }
                    BeaconEngineMessage::ForkchoiceUpdated { tx, .. } => {
                        rec.lock().unwrap().push("publish");
                        let _ = tx.send(Ok(reth_engine_primitives::OnForkChoiceUpdated::valid(
                            alloy_rpc_types_engine::PayloadStatus::from_status(
                                PayloadStatusEnum::Valid,
                            ),
                        )));
                    }
                    _ => {}
                }
            }
        });
        let handle = spawn_committer(ConsensusEngineHandle::new(engine_tx), sealed(0));
        handle
            .install_journal(Arc::new(CheckedJournal {
                conductor: conductor.clone(),
                events: events.clone(),
                reject: reject.clone(),
            }))
            .unwrap();
        let header = sealed(1);
        let payload = <EthEngineTypes as PayloadTypes>::block_to_payload(
            SealedBlock::from_sealed_parts(header.clone(), BlockBody::default()),
            None,
        );
        for verdict in [
            PayloadStatusEnum::Invalid {
                validation_error: "bad state root".into(),
            },
            PayloadStatusEnum::Syncing,
            PayloadStatusEnum::Accepted,
        ] {
            *status.lock().unwrap() = verdict;
            events.lock().unwrap().clear();
            let error = handle
                .commit_produced(payload.clone(), header.clone())
                .await
                .unwrap_err();
            assert!(matches!(
                error,
                DriverError::InvalidPayload(_) | DriverError::EngineNotReady(_)
            ));
            assert_eq!(*events.lock().unwrap(), vec!["validate"]);
            assert!(conductor.state().head.is_none());
            // The bundle prevalidation entry point rejects the same payload too.
            assert!(handle.validate_payload(payload.clone()).await.is_err());
            assert_eq!(handle.last_header().number, 0);
        }
        *status.lock().unwrap() = PayloadStatusEnum::Valid;
        reject.store(true, Ordering::Relaxed);
        events.lock().unwrap().clear();
        assert!(
            handle
                .commit_produced(payload.clone(), header.clone())
                .await
                .is_err()
        );
        assert_eq!(*events.lock().unwrap(), vec!["validate", "journal"]);
        assert!(conductor.state().head.is_none());
        reject.store(false, Ordering::Relaxed);
        events.lock().unwrap().clear();
        handle
            .commit_produced(payload, header.clone())
            .await
            .unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            vec!["validate", "journal", "publish"]
        );
        assert_eq!(
            conductor.state().head.unwrap().hash,
            header.hash().to_string()
        );
        assert_eq!(handle.last_header().hash(), header.hash());
        for c in members {
            c.shutdown().await.unwrap();
        }
    }

    struct RejectJournal(Conductor);
    #[async_trait::async_trait]
    impl PayloadJournal<EthEngineTypes> for RejectJournal {
        fn conductor(&self) -> &Conductor {
            &self.0
        }
        async fn commit(
            &self,
            _: Session,
            _: &alloy_rpc_types_engine::ExecutionData,
            _: &SealedHeader,
        ) -> DriverResult<()> {
            Err(DriverError::Coordination("lost quorum".into()))
        }
        async fn checkpoint(&self, _: Session) -> DriverResult<()> {
            unreachable!()
        }
        async fn delivery(
            &self,
            _: Session,
            _: String,
            _: Vec<u8>,
            _: Option<(&alloy_rpc_types_engine::ExecutionData, &SealedHeader)>,
        ) -> DriverResult<()> {
            unreachable!()
        }
    }

    fn sealed(number: u64) -> SealedHeader {
        SealedHeader::seal_slow(Header {
            number,
            ..Default::default()
        })
    }

    type WitnessFeed = mpsc::UnboundedReceiver<B256>;
    type Payload = <EthEngineTypes as PayloadTypes>::ExecutionData;

    /// A committer on the mock engine that feeds witnesses to the returned receiver.
    fn fed_committer(
        head: &SealedHeader,
    ) -> (
        MockEngine,
        BlockCommitterHandle<EthEngineTypes>,
        WitnessFeed,
    ) {
        let (engine, to_engine, payload_builder) = MockEngine::spawn(head);
        let (witness_tx, witness_rx) = mpsc::unbounded_channel();
        let committer = BlockCommitterHandle::spawn(
            head.clone(),
            head.clone(),
            head.hash(),
            to_engine,
            payload_builder,
            Some(witness_tx),
        );
        (engine, committer, witness_rx)
    }

    /// Every block hash fed to the witness channel so far.
    fn fed(witness: &mut WitnessFeed) -> Vec<B256> {
        std::iter::from_fn(|| witness.try_recv().ok()).collect()
    }

    /// An empty child of `parent` and its engine payload.
    fn child(parent: &SealedHeader) -> (SealedHeader, Payload) {
        let header = SealedHeader::seal_slow(Header {
            parent_hash: parent.hash(),
            number: parent.number + 1,
            timestamp: parent.timestamp + 2,
            ..Default::default()
        });
        let block = SealedBlock::<reth_ethereum_primitives::Block>::from_sealed_parts(
            header.clone(),
            BlockBody::default(),
        );
        (
            header,
            <EthEngineTypes as PayloadTypes>::block_to_payload(block, None),
        )
    }

    #[tokio::test]
    async fn derive_is_import_then_adopt() {
        let genesis = test_engine::genesis();
        let (engine, committer, mut witness) = fed_committer(&genesis);
        let (produced, produced_payload) = child(&genesis);
        let (replayed, replayed_payload) = child(&produced);

        for (block, payload, feed_witness) in [
            (&produced, produced_payload, true),
            (&replayed, replayed_payload, false),
        ] {
            let outcome = committer
                .commit_derived(payload, block.clone(), feed_witness)
                .await
                .unwrap();
            assert_eq!(
                (outcome.block_hash, outcome.block_number),
                (block.hash(), block.number)
            );
            assert_eq!(committer.last_header().hash(), block.hash());
        }
        assert_eq!(
            engine.calls(),
            vec![
                EngineCall::NewPayload {
                    hash: produced.hash()
                },
                EngineCall::Fcu {
                    head: produced.hash(),
                    with_attrs: false
                },
                EngineCall::NewPayload {
                    hash: replayed.hash()
                },
                EngineCall::Fcu {
                    head: replayed.hash(),
                    with_attrs: false
                },
            ]
        );
        assert_eq!(fed(&mut witness), vec![produced.hash()]);
    }

    #[tokio::test]
    async fn derive_syncing_is_engine_not_ready() {
        let genesis = test_engine::genesis();
        let (engine, committer, mut witness) = fed_committer(&genesis);
        let (block, payload) = child(&genesis);

        engine.queue_new_payload(MockStatus::Syncing);
        let on_import = committer
            .commit_derived(payload.clone(), block.clone(), true)
            .await;
        // The import passes; the head FCU answers SYNCING.
        engine.queue_fcu(MockStatus::Syncing);
        let on_adopt = committer.commit_derived(payload, block, true).await;
        for result in [on_import, on_adopt] {
            assert!(
                matches!(result, Err(DriverError::EngineNotReady(_))),
                "{result:?}"
            );
        }
        assert_eq!(committer.last_header().hash(), genesis.hash());
        assert!(fed(&mut witness).is_empty());
    }

    #[tokio::test]
    async fn build_on_a_stale_parent_is_refused() {
        let genesis = test_engine::genesis();
        let (engine, committer, _witness) = fed_committer(&genesis);

        // The actor checks the parent: a build queued behind a head move
        // sees the new head, although the caller sent it on the old one.
        let (block, payload) = child(&genesis);
        let (derived, built) = tokio::join!(
            biased;
            committer.commit_derived(payload, block.clone(), false),
            committer.build(genesis.hash(), test_engine::attrs(1_002)),
        );
        derived.unwrap();
        assert!(
            matches!(built, Err(DriverError::StaleParent { expected, actual })
                if expected == genesis.hash() && actual == block.hash()),
            "{built:?}"
        );
        assert_eq!(
            engine.calls().len(),
            2,
            "only the derive reaches the engine"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn build_waits_for_a_running_reconcile() {
        let genesis = test_engine::genesis();
        let (engine, committer, _witness) = fed_committer(&genesis);

        let guard = committer.begin_reconcile().await;
        let build = tokio::spawn({
            let (committer, parent) = (committer.clone(), genesis.hash());
            async move { committer.build(parent, test_engine::attrs(1_002)).await }
        });
        // The paused clock moves only once every task is idle, so the build
        // has gone as far as it can.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert!(engine.calls().is_empty(), "{:?}", engine.calls());

        // The reconcile moves the head, so the waiting build is stale.
        let (block, payload) = child(&genesis);
        committer
            .commit_derived(payload, block.clone(), false)
            .await
            .unwrap();
        drop(guard);
        let built = build.await.unwrap();
        assert!(
            matches!(built, Err(DriverError::StaleParent { expected, actual })
                if expected == genesis.hash() && actual == block.hash()),
            "{built:?}"
        );
        assert_eq!(
            engine.calls().len(),
            2,
            "only the derive reaches the engine"
        );
    }

    #[tokio::test]
    async fn head_subscribers_see_every_head_write() {
        let (engine_tx, mut engine_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(msg) = engine_rx.recv().await {
                match msg {
                    BeaconEngineMessage::ForkchoiceUpdated { tx, .. } => {
                        let _ = tx.send(Ok(reth_engine_primitives::OnForkChoiceUpdated::valid(
                            alloy_rpc_types_engine::PayloadStatus::from_status(
                                alloy_rpc_types_engine::PayloadStatusEnum::Valid,
                            ),
                        )));
                    }
                    BeaconEngineMessage::NewPayload { tx, .. } => {
                        let _ = tx.send(Ok(alloy_rpc_types_engine::PayloadStatus::from_status(
                            alloy_rpc_types_engine::PayloadStatusEnum::Valid,
                        )));
                    }
                    _ => {}
                }
            }
        });

        let (h0, h1, h2) = (sealed(0), sealed(1), sealed(2));
        let handle = BlockCommitterHandle::<EthEngineTypes>::spawn(
            h0.clone(),
            h0,
            B256::ZERO,
            ConsensusEngineHandle::new(engine_tx),
            PayloadBuilderHandle::new(mpsc::unbounded_channel().0),
            None,
        );
        let mut rx = handle.subscribe_head();

        handle.reorg_to(h1.clone()).await.unwrap();
        rx.changed().await.unwrap();
        assert_eq!(rx.borrow_and_update().hash(), h1.hash());

        let block: SealedBlock<reth_ethereum_primitives::Block> =
            SealedBlock::from_sealed_parts(h2.clone(), BlockBody::default());
        let payload = <EthEngineTypes as PayloadTypes>::block_to_payload(block, None);
        handle
            .commit_derived(payload, h2.clone(), false)
            .await
            .unwrap();
        rx.changed().await.unwrap();
        assert_eq!(rx.borrow_and_update().hash(), h2.hash());
        assert_eq!(handle.last_header().hash(), h2.hash());
        assert!(!handle.subscribe_head().has_changed().unwrap());
    }

    type Seen = Arc<std::sync::Mutex<Vec<ForkchoiceState>>>;

    /// Mock engine answering every FCU with `syncing` or VALID, recording states.
    fn mock_engine(syncing: bool) -> (ConsensusEngineHandle<EthEngineTypes>, Seen) {
        let (engine_tx, mut engine_rx) = mpsc::unbounded_channel();
        let seen: Seen = Arc::default();
        let rec = seen.clone();
        tokio::spawn(async move {
            while let Some(msg) = engine_rx.recv().await {
                if let BeaconEngineMessage::ForkchoiceUpdated { state, tx, .. } = msg {
                    rec.lock().unwrap().push(state);
                    let _ = tx.send(Ok(if syncing {
                        reth_engine_primitives::OnForkChoiceUpdated::syncing()
                    } else {
                        reth_engine_primitives::OnForkChoiceUpdated::valid(
                            alloy_rpc_types_engine::PayloadStatus::from_status(
                                alloy_rpc_types_engine::PayloadStatusEnum::Valid,
                            ),
                        )
                    }));
                }
            }
        });
        (ConsensusEngineHandle::new(engine_tx), seen)
    }

    fn spawn_committer(
        engine: ConsensusEngineHandle<EthEngineTypes>,
        head: SealedHeader,
    ) -> BlockCommitterHandle<EthEngineTypes> {
        BlockCommitterHandle::<EthEngineTypes>::spawn(
            head.clone(),
            head,
            B256::ZERO,
            engine,
            PayloadBuilderHandle::new(mpsc::unbounded_channel().0),
            None,
        )
    }

    #[tokio::test]
    async fn sync_to_syncing_changes_nothing() {
        let (engine, seen) = mock_engine(true);
        let h0 = sealed(0);
        let handle = spawn_committer(engine, h0.clone());
        let target = B256::repeat_byte(7);

        assert_eq!(
            handle.sync_to(target).await.unwrap(),
            ForkchoiceOutcome::Syncing
        );
        assert_eq!(handle.last_header().hash(), h0.hash());
        let sent = seen.lock().unwrap()[0];
        assert_eq!(
            (
                sent.head_block_hash,
                sent.safe_block_hash,
                sent.finalized_block_hash
            ),
            (target, target, target)
        );

        assert!(matches!(
            handle.refresh_forkchoice().await,
            Err(DriverError::EngineNotReady(_))
        ));
        let next = seen.lock().unwrap()[1];
        assert_eq!(next.head_block_hash, h0.hash());
        assert_eq!(next.safe_block_hash, h0.hash());
    }

    #[tokio::test]
    async fn sync_to_valid_reports_valid() {
        let (engine, _seen) = mock_engine(false);
        let handle = spawn_committer(engine, sealed(0));
        assert_eq!(
            handle.sync_to(B256::repeat_byte(7)).await.unwrap(),
            ForkchoiceOutcome::Valid
        );
    }

    #[tokio::test]
    async fn adopt_synced_moves_every_mirror_without_an_fcu() {
        let (engine, seen) = mock_engine(false);
        let handle = spawn_committer(engine, sealed(0));
        let synced = sealed(5);

        handle.adopt_synced(synced.clone()).await.unwrap();
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(handle.last_header().hash(), synced.hash());

        handle.refresh_forkchoice().await.unwrap();
        let next = seen.lock().unwrap()[0];
        assert_eq!(
            (
                next.head_block_hash,
                next.safe_block_hash,
                next.finalized_block_hash
            ),
            (synced.hash(), synced.hash(), synced.hash())
        );
    }

    #[tokio::test]
    async fn reorg_to_syncing_keeps_the_head() {
        let (engine, _seen) = mock_engine(true);
        let h0 = sealed(0);
        let handle = spawn_committer(engine, h0.clone());

        assert!(matches!(
            handle.reorg_to(sealed(1)).await,
            Err(DriverError::EngineNotReady(_))
        ));
        assert_eq!(handle.last_header().hash(), h0.hash());
    }

    #[tokio::test]
    async fn advance_safe_finalized_syncing_keeps_anchors() {
        let (engine, seen) = mock_engine(true);
        let h0 = sealed(0);
        let handle = spawn_committer(engine, h0.clone());

        let res = handle
            .advance_safe_finalized(sealed(1), B256::repeat_byte(9))
            .await;
        assert!(matches!(res, Err(DriverError::EngineNotReady(_))));
        let _ = handle.refresh_forkchoice().await;
        let next = seen.lock().unwrap()[1];
        assert_eq!(next.safe_block_hash, h0.hash());
        assert_eq!(next.finalized_block_hash, B256::ZERO);
    }

    #[tokio::test]
    async fn advance_unsafe_head_syncing_keeps_head() {
        let (engine, seen) = mock_engine(true);
        let h0 = sealed(0);
        let handle = spawn_committer(engine, h0.clone());

        assert_eq!(
            handle.advance_unsafe_head(sealed(1)).await.unwrap(),
            ForkchoiceOutcome::Syncing
        );
        let _ = handle.refresh_forkchoice().await;
        assert_eq!(seen.lock().unwrap()[1].head_block_hash, h0.hash());
        assert_eq!(handle.last_header().hash(), h0.hash());
    }
}
