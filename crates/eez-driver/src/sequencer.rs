//! Engine-API consumer that advances the chain on a 2s cadence aligned to
//! wall-clock time, with **greedy backfill** of any timestamp slots that
//! were missed due to a reorg or downtime.
//!
//! [`Sequencer::run`] is the long-running loop. Each iteration handles one
//! of:
//!
//! 1. A scheduler tick. `Sequencer::advance` runs in a loop, producing
//!    blocks at deterministic `parent.timestamp() + BLOCK_TIME_SECS`
//!    slots until the chain catches up to the tick's wall-clock target.
//!    Most ticks produce a single block (the chain is on cadence); after
//!    a reorg or a stall, the same tick may produce several filler
//!    blocks to backfill the slots that passed during the rewind.
//! 2. A slower FCU-refresh timer, used to keep reth's engine view alive
//!    during quiet periods.
//!
//! The Sequencer does **not** keep a local mirror of the canonical head.
//! Every iteration of `advance` reads the current head from the
//! [`BlockCommitterHandle::last_header`] — the actor is the single source
//! of truth, updated synchronously inside every Derive and Reorg command.
//! This is what fixes the race where the Deriver-driven canonical change
//! was visible to the actor immediately, but the Sequencer's own mirror
//! lagged behind reth's `CanonStateNotification` broadcast — producing
//! "invalid payload attributes" errors when the Sequencer issued FCU+attrs
//! based on a stale parent.

use core::fmt;
use std::{sync::Arc, time::Duration};

use alloy_consensus::Header;
use reth_ethereum_engine_primitives::EthPayloadAttributes;
use reth_payload_primitives::{BuiltPayload, PayloadTypes};
use reth_primitives_traits::{AlloyBlockHeader, NodePrimitives, SealedHeader, SealedHeaderFor};
use tracing::{Level, event};

use tokio::sync::mpsc;

use crate::block_builder::BlockBuilder;
use crate::block_committer::{BlockCommitterHandle, BuiltBlock};
use crate::error::{DriverError, DriverResult};
use crate::slot::{SyncSlotBatcherHandle, SyncSlotMode};
use eez_timing::deadline::misses_l1_slot;
use eez_timing::{RollupTiming, SharedClock, SlotComposition, SlotEvent, SlotKind};

/// How often the sequencer re-publishes the current forkchoice state.
///
/// Even when no new block is being proposed, sending an FCU keeps reth's
/// engine convinced the chain is alive. Mirrors the cadence reth's own dev
/// miner uses.
const FCU_REFRESH: Duration = Duration::from_secs(1);

/// Most burst blocks one Raft write carries as unjournaled ancestors.
const MAX_DEFERRED: usize = 16;

/// Max speculative gap the Sequencer can run ahead of L1-confirmed
/// cursor. Pauses beyond this so reth's state-retention
/// window keeps recent ancestors alive for the Deriver's replay.
pub const DEFAULT_MAX_SPECULATIVE_DEPTH: u64 = 64;

/// Log a benign stale-parent skip: the head moved off the block's parent
/// while the block was built or committed, so the block is refused. The
/// caller bails (its backfill loop or the whole trigger) and the next trigger
/// rebuilds from the fresh head. `phase` names the commit site for attribution.
fn log_stale_parent(phase: &str) {
    event!(
        name: "eez.sequencer.stale_parent",
        Level::DEBUG,
        phase,
        "deriver advanced the chain under this commit; bailing — next trigger rebuilds from fresh head",
    );
}

/// Turns slot events into blocks: asks the [`BlockBuilder`] (or, on Sync
/// slots, the [`SyncSlotBatcher`](crate::SyncSlotBatcher)) for each block
/// and commits it through the [`BlockCommitter`](crate::BlockCommitterHandle).
/// Stateless w.r.t. head — reads `committer.last_header()` (the actor
/// writes synchronously on every Derive/Reorg).
pub struct Sequencer<T>
where
    T: PayloadTypes<PayloadAttributes = EthPayloadAttributes>,
{
    /// Builds the Live, Future and plain Sync blocks.
    builder: Arc<dyn BlockBuilder<T>>,
    schedule_rx: mpsc::Receiver<SlotEvent>,
    committer: BlockCommitterHandle<T>,
    /// Per-rollup timing (L1/L2 cadence, proof window, slack). Used to
    /// compute per-trigger Live/Future/Sync block composition and per-
    /// block timestamps.
    timing: RollupTiming,
    /// Wall clock for the defer-on-lateness check.
    clock: SharedClock,
    rollup_id: u64,
    composer: SyncSlotBatcherHandle,
    max_speculative_depth: u64,
    l1_head: Arc<eez_l1::L1CanonicalHead>,
    /// Consecutive Sync blocks skipped for off-grid drift. A skip self-heals
    /// next trigger; a run of them is a stall and must be loud (invariant 7).
    off_grid_skips: u32,
    /// The newest burst block adopted without its own Raft write. The burst's
    /// Sync block journals it as an ancestor; a burst that ends before its Sync
    /// block journals it in [`Self::flush_deferred`].
    deferred: Option<(alloy_rpc_types_engine::ExecutionData, SealedHeader<Header>)>,
    /// Blocks adopted since the last journaled one; bounds a write's branch.
    deferred_count: usize,
}

impl<T> fmt::Debug for Sequencer<T>
where
    T: PayloadTypes<PayloadAttributes = EthPayloadAttributes>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sequencer")
            .field("committer", &self.committer)
            .field("rollup_id", &self.rollup_id)
            .field("max_speculative_depth", &self.max_speculative_depth)
            .finish_non_exhaustive()
    }
}

impl<T> Sequencer<T>
where
    T: PayloadTypes<
            PayloadAttributes = EthPayloadAttributes,
            ExecutionData = alloy_rpc_types_engine::ExecutionData,
        > + Send
        + Sync
        + 'static,
    <T::BuiltPayload as BuiltPayload>::Primitives:
        NodePrimitives<BlockHeader = alloy_consensus::Header> + Send + Sync + 'static,
    SealedHeaderFor<<T::BuiltPayload as BuiltPayload>::Primitives>: Send,
{
    /// Construct an L1-anchored composer sequencer. All composer-only
    /// dependencies are mandatory and share the binary-owned committer with
    /// the Composer and Deriver.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn composer(
        builder: Arc<dyn BlockBuilder<T>>,
        committer: BlockCommitterHandle<T>,
        schedule_rx: mpsc::Receiver<SlotEvent>,
        timing: RollupTiming,
        clock: SharedClock,
        rollup_id: u64,
        composer: SyncSlotBatcherHandle,
        max_speculative_depth: u64,
        l1_head: Arc<eez_l1::L1CanonicalHead>,
    ) -> Self {
        Self {
            builder,
            schedule_rx,
            committer,
            timing,
            clock,
            rollup_id,
            composer,
            max_speculative_depth,
            l1_head,
            off_grid_skips: 0,
            deferred: None,
            deferred_count: 0,
        }
    }

    /// Runs the sequencer loop until cancellation. Errors during advance
    /// are logged and the loop continues; channel-closed = Scheduler
    /// task exited, Sequencer exits cleanly.
    pub async fn run(mut self) {
        let mut fcu_interval = tokio::time::interval(FCU_REFRESH);
        loop {
            tokio::select! {
                maybe_event = self.schedule_rx.recv() => {
                    let Some(event) = maybe_event else {
                        event!(
                            name: "eez.sequencer.schedule_rx.closed",
                            Level::ERROR,
                            "schedule channel closed; sequencer task exiting",
                        );
                        break;
                    };
                    if let Err(err) = self.advance_coordinated(event).await {
                        event!(
                            name: "eez.sequencer.advance.failed",
                            Level::ERROR,
                            error = %err,
                            "advance failed: {{error}}",
                        );
                    }
                }
                _ = fcu_interval.tick() => {
                    if let Err(err) = self.committer.refresh_forkchoice().await {
                        event!(
                            name: "eez.sequencer.fcu.failed",
                            Level::WARN,
                            error = %err,
                            "forkchoice refresh failed: {{error}}",
                        );
                    }
                }
            }
        }
    }

    async fn advance_coordinated(&mut self, event: SlotEvent) -> DriverResult<()> {
        let Some(journal) = self.committer.journal() else {
            return Box::pin(self.advance(event)).await;
        };
        let conductor = journal.conductor().clone();
        // Skip standby ticks instead of accumulating a stale schedule backlog.
        if !conductor.is_ready() {
            return Ok(());
        }
        let _operation = conductor.operations.lock().await;
        // Local check only: every durable effect of this tick goes through a
        // term-fenced Raft write before it is published.
        let session = match conductor.local_session() {
            Ok(session) => session,
            Err(error) => {
                tracing::warn!(%error, "sequencer session check failed; pausing for reconciliation");
                conductor.pause();
                return Ok(());
            }
        };
        conductor
            .scope(
                session,
                self.timing.l1_block_time() + conductor.health_timeout(),
                async {
                    let result = Box::pin(self.advance(event)).await;
                    if let Err(error) = &result {
                        // Retry unchanged application state without restoring or
                        // reactivating. Uncertain coordination and partial
                        // mutations still fail closed.
                        let state = conductor.state();
                        if matches!(error, DriverError::Coordination(_))
                            || state.head.as_ref().is_none_or(|head| {
                                head.hash != self.committer.last_header().hash().to_string()
                            })
                            || conductor.checkpoint_data().ok() != Some(state.checkpoint)
                        {
                            conductor.pause();
                        }
                        return result;
                    }
                    // A produced block's Head write already carried the
                    // checkpoint; write again only if this tick changed it since.
                    if conductor.checkpoint_data().ok() != Some(conductor.state().checkpoint)
                        && let Err(error) = journal.checkpoint(session).await
                    {
                        conductor.pause();
                        return Err(error);
                    }
                    conductor.progress().await;
                    result
                },
            )
            .await
    }

    /// Dispatch on slot event variant.
    async fn advance(&mut self, event: SlotEvent) -> DriverResult<()> {
        match event {
            SlotEvent::SyncSlot {
                block_height,
                timestamp,
                l1_head,
            } => {
                self.advance_sync_slot(block_height, timestamp, l1_head)
                    .await
            }
            SlotEvent::LiveTick {
                sync_slot_block_height,
            } => {
                self.advance_anchored_live_tick(sync_slot_block_height)
                    .await
            }
        }
    }

    /// L1-anchored wall-clock tick handler: commit exactly ONE Live
    /// block, and only while the head is below the live region of the
    /// next sync slot (`sync_slot_block_height - future_count - 1`).
    /// The Future + Sync reserve belongs to the anchor trigger
    /// ([`Self::advance_sync_slot`]); ticks no-op once the live region
    /// is full, so they can't outrun the anchor.
    async fn advance_anchored_live_tick(
        &mut self,
        sync_slot_block_height: u64,
    ) -> DriverResult<()> {
        let rollup_id = self.rollup_id;
        let composer = Arc::clone(&self.composer);
        // Before the head read: a mid-slot verdict would otherwise wait K
        // blocks, and recovery can reorg + substitute under us.
        composer.recover_failed(rollup_id).await;
        let last_header = self.committer.last_header();
        let head = last_header.number();
        // Reserve = Future blocks + the Sync block itself. Mirrors
        // `live_region_end` in `RollupTiming::per_trigger_composition`.
        let reserve = u64::from(self.timing.future_count()) + 1;
        let live_region_end = sync_slot_block_height.saturating_sub(reserve);
        if head >= live_region_end {
            // Live region full (steady state between anchor fire and
            // the next L1 head). Future + Sync come from the anchor.
            return Ok(());
        }
        if self.speculative_limit_paused(head) {
            return Ok(());
        }
        match self.commit_one(SlotKind::Live, &last_header, false).await {
            Ok(()) => Ok(()),
            Err(err) if matches!(&err, DriverError::StaleParent { .. }) => {
                log_stale_parent("live_tick");
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// True if the bundle (ready at ~`now + proof_time`) can't reach the
    /// relay by `sync_slot_timestamp − submission_slack`, i.e. it would miss
    /// the immediate next L1 slot. Steady state has headroom; fires only on
    /// a late trigger, where the slot is deferred.
    fn sync_block_misses_l1_slot(&self, sync_slot_timestamp: u64) -> bool {
        misses_l1_slot(self.timing, self.clock.now_unix_ms(), sync_slot_timestamp)
    }

    /// One skip self-heals next trigger; a run of them means production is
    /// wedged, so escalate past a few.
    fn note_off_grid_skip(&mut self) {
        self.off_grid_skips = self.off_grid_skips.saturating_add(1);
        if self.off_grid_skips >= 3 {
            event!(
                name: "eez.sequencer.sync_slot.off_grid_stalled",
                Level::ERROR,
                consecutive_skips = self.off_grid_skips,
                "consecutive Sync blocks skipped for off-grid drift; production is not advancing",
            );
        }
    }

    /// L1-anchored handler: read current head, compute the per-trigger
    /// Live/Future/Sync split via
    /// [`RollupTiming::per_trigger_composition`], produce accordingly.
    async fn advance_sync_slot(
        &mut self,
        sync_slot_block_height: u64,
        sync_slot_timestamp: u64,
        l1_head: u64,
    ) -> DriverResult<()> {
        let result = self
            .produce_sync_slot(sync_slot_block_height, sync_slot_timestamp, l1_head)
            .await;
        let flushed = self.flush_deferred().await;
        result.and(flushed)
    }

    /// Journal the deferred head (its write carries the deferred ancestors), so
    /// nothing stays adopted without a Raft write. Journal only: the block is
    /// already imported and adopted, and adopting it again would feed its
    /// witness to the prover twice. A head moved by another path is not ours.
    async fn flush_deferred(&mut self) -> DriverResult<()> {
        let Some((payload, header)) = self.deferred.take() else {
            return Ok(());
        };
        self.deferred_count = 0;
        let Some(journal) = self.committer.journal() else {
            return Ok(());
        };
        // Under the lock, as in `commit_one_prebuilt`: a Deriver retreat between
        // the check and the write would otherwise leave the write naming a
        // block the Deriver just removed.
        let _reconcile_guard = self.committer.begin_reconcile().await;
        if self.committer.last_header().hash() != header.hash() {
            return Ok(());
        }
        let session = journal
            .conductor()
            .local_session()
            .map_err(|e| DriverError::Coordination(e.to_string()))?;
        journal.commit(session, &payload, &header).await?;
        journal.conductor().progress().await;
        Ok(())
    }

    async fn produce_sync_slot(
        &mut self,
        sync_slot_block_height: u64,
        sync_slot_timestamp: u64,
        l1_head: u64,
    ) -> DriverResult<()> {
        let rollup_id = self.rollup_id;
        let composer = Arc::clone(&self.composer);
        // Before the composition: a pending verdict would seed the whole burst
        // on a doomed head, for prepare_sync_slot to reorg away at its end.
        composer.recover_failed(rollup_id).await;
        let head = self.committer.last_header().number();
        // Catchup ignores the speculative cap (a steady-state bound): a
        // dropped pb heals by recomposing next trigger, which freezing to
        // Idle would block. The steady (Slot) arm still enforces the cap.
        let comp = self.timing.per_trigger_composition(
            head,
            sync_slot_block_height,
            crate::MAX_BLOCKS_PER_CATCHUP,
        );

        event!(
            name: "eez.sequencer.sync_slot.composition",
            Level::INFO,
            head,
            sync_slot_block_height,
            sync_slot_timestamp,
            composition = ?comp,
            "computed per-trigger slot composition",
        );

        // Target an absolute height, not a count. The committer is shared, so a
        // count re-derived from a moved head would land the Sync block off-grid.
        let terminal = match comp {
            SlotComposition::Catchup { live } => Some(head + live + 1),
            SlotComposition::Slot { .. } | SlotComposition::Idle => None,
        };

        match comp {
            SlotComposition::Idle => {}
            SlotComposition::Catchup { live } => {
                // `live` is grid-snapped + capped by per_trigger_composition;
                // produce that many Live blocks then the terminal Sync.
                for _ in 0..live {
                    let last_header = self.committer.last_header();
                    match self.commit_one(SlotKind::Live, &last_header, true).await {
                        Ok(()) => {}
                        Err(err) if matches!(&err, DriverError::StaleParent { .. }) => {
                            log_stale_parent("catchup.live");
                            return Ok(());
                        }
                        Err(err) => return Err(err),
                    }
                }

                // A Catchup's batch may fall back to a historical chunk, which
                // settles a block below the Sync height and sends at once,
                // before the Sync write: journal the deferred Live tail first.
                self.flush_deferred().await?;

                // Terminal Sync block, parent-paced. Empty
                // (`SyncSlotMode::Catchup`): a behind block can't ts-align its
                // postBatch, so cross-chain waits for the next Slot.
                if terminal != Some(self.committer.last_header().number() + 1) {
                    event!(
                        name: "eez.sequencer.sync_slot.off_grid_skipped",
                        Level::WARN,
                        head_now = self.committer.last_header().number(),
                        terminal = ?terminal,
                        "head moved during the burst; skipping the Sync block rather than placing it off-grid",
                    );
                    self.note_off_grid_skip();
                    return Ok(());
                }
                let last_header = self.committer.last_header();
                let sync_ts = last_header
                    .timestamp()
                    .saturating_add(self.timing.l2_block_time().as_secs());

                let parent = crate::slot::ParentContext {
                    header: last_header.clone(),
                };
                let prebuilt = composer
                    // Supply the immediate next L1 block for a cap-triggered
                    // historical chunk. The ordinary catch-up marker remains
                    // unpinned so it can survive an L1 reorg.
                    .prepare_sync_slot(
                        rollup_id,
                        parent,
                        sync_ts,
                        Some(l1_head + 1),
                        SyncSlotMode::Catchup,
                    )
                    .await;
                if let Some(built) = prebuilt {
                    if let Err(err) = self.commit_one_prebuilt(SlotKind::Sync, built, false).await {
                        if matches!(&err, DriverError::StaleParent { .. }) {
                            log_stale_parent("catchup.sync.prebuilt");
                            return Ok(());
                        }
                        return Err(err);
                    }
                    self.off_grid_skips = 0;
                } else {
                    match self.commit_one(SlotKind::Sync, &last_header, false).await {
                        Ok(()) => {}
                        Err(err) if matches!(&err, DriverError::StaleParent { .. }) => {
                            log_stale_parent("catchup.sync");
                            return Ok(());
                        }
                        Err(err) => return Err(err),
                    }
                    self.off_grid_skips = 0;
                }
            }
            SlotComposition::Slot { live, future } => {
                for _ in 0..live {
                    let last_header = self.committer.last_header();
                    if self.speculative_limit_paused(last_header.number()) {
                        return Ok(()); // Defer Future + Sync to next trigger.
                    }
                    match self.commit_one(SlotKind::Live, &last_header, true).await {
                        Ok(()) => {}
                        Err(err) if matches!(&err, DriverError::StaleParent { .. }) => {
                            log_stale_parent("slot.live");
                            return Ok(());
                        }
                        Err(err) => return Err(err),
                    }
                }
                for _ in 0..future {
                    let last_header = self.committer.last_header();
                    if self.speculative_limit_paused(last_header.number()) {
                        return Ok(()); // Defer remaining Future + Sync to next trigger.
                    }
                    match self.commit_one(SlotKind::Future, &last_header, true).await {
                        Ok(()) => {}
                        Err(err) if matches!(&err, DriverError::StaleParent { .. }) => {
                            log_stale_parent("slot.future");
                            return Ok(());
                        }
                        Err(err) => return Err(err),
                    }
                }
                let last_header = self.committer.last_header();
                if self.speculative_limit_paused(last_header.number()) {
                    return Ok(()); // Defer the Sync (postBatch terminal) to next trigger.
                }
                let expected_sync_ts = last_header
                    .timestamp()
                    .saturating_add(self.timing.l2_block_time().as_secs());
                if expected_sync_ts != sync_slot_timestamp {
                    // The head moved under us. This block would settle, and an
                    // off-grid root wedges the deriver. Skip; next trigger realigns.
                    event!(
                        name: "eez.sequencer.sync_slot.off_grid_skipped",
                        Level::WARN,
                        expected = expected_sync_ts,
                        sync_slot_timestamp,
                        head = last_header.number(),
                        sync_slot_block_height,
                        "sync-slot drift: parent + L2_block_time != the L1-derived sync timestamp; skipping the Sync block rather than settling off-grid",
                    );
                    self.note_off_grid_skip();
                    return Ok(());
                }

                // Defer-on-lateness: a late trigger that can't land the bundle
                // in the next L1 slot commits an empty block and holds the pool
                // (next slot covers it). Else drain into a prebuilt Sync block.
                // Check against expected_sync_ts — the ts the bundle is pinned
                // to below — so an off-grid trigger already past its pin defers
                // instead of composing a bundle that can't make its slot.
                let prebuilt = if self.sync_block_misses_l1_slot(expected_sync_ts) {
                    event!(
                        name: "eez.sequencer.sync_slot.deferred_late",
                        Level::WARN,
                        sync_slot_block_height,
                        sync_slot_timestamp,
                        l1_head,
                        "trigger too late for the immediate L1 slot; committing an empty block and holding the pool — next slot's batch covers it",
                    );
                    // Empty mode keeps this grid height batch-boundary-eligible
                    // (a tx-bearing block is not). If the empty build fails,
                    // control falls through to the mempool-fed commit below.
                    let parent = crate::slot::ParentContext {
                        header: last_header.clone(),
                    };
                    composer
                        .prepare_sync_slot(
                            rollup_id,
                            parent,
                            expected_sync_ts,
                            None,
                            SyncSlotMode::Empty,
                        )
                        .await
                } else {
                    let parent = crate::slot::ParentContext {
                        header: last_header.clone(),
                    };
                    composer
                        // Steady: aim the immediate next L1 block, pinned to
                        // expected_sync_ts (re-derivable; == the L1 slot ts on-grid).
                        .prepare_sync_slot(
                            rollup_id,
                            parent,
                            expected_sync_ts,
                            Some(l1_head + 1),
                            SyncSlotMode::Steady,
                        )
                        .await
                };
                if let Some(built) = prebuilt {
                    match self.commit_one_prebuilt(SlotKind::Sync, built, false).await {
                        Ok(()) => {}
                        Err(err) if matches!(&err, DriverError::StaleParent { .. }) => {
                            log_stale_parent("slot.sync.prebuilt");
                        }
                        Err(err) => return Err(err),
                    }
                    self.off_grid_skips = 0;
                    return Ok(());
                }

                match self.commit_one(SlotKind::Sync, &last_header, false).await {
                    Ok(()) => {}
                    Err(err) if matches!(&err, DriverError::StaleParent { .. }) => {
                        log_stale_parent("slot.sync");
                        return Ok(());
                    }
                    Err(err) => return Err(err),
                }
                self.off_grid_skips = 0;
            }
        }
        Ok(())
    }

    /// True if the speculative-depth limit is reached; logged at DEBUG.
    fn speculative_limit_paused(&self, head_number: u64) -> bool {
        if self.max_speculative_depth == 0 {
            return false;
        }
        let confirmed = self.l1_head.cursor();
        let speculative_depth = head_number.saturating_sub(confirmed);
        if speculative_depth >= self.max_speculative_depth {
            event!(
                name: "eez.sequencer.speculative.paused",
                Level::DEBUG,
                head_number,
                confirmed,
                speculative_depth,
                max_depth = self.max_speculative_depth,
                "paused: speculative depth at cap; waiting for Deriver to catch up",
            );
            return true;
        }
        false
    }

    /// Commit a block built elsewhere — a Sync block from the
    /// [`SyncSlotBatcher`](crate::SyncSlotBatcher) or a block from the
    /// [`BlockBuilder`] — via `commit_derived`, the same engine-API tail the
    /// Deriver uses for L1-derived blocks. Holds the reconcile lock so the
    /// commit can't race with a deriver-side reconcile. Releases the
    /// block's bundle only after the commit; on any error it is withheld.
    /// A block reth rejects as invalid is reported as rejected.
    async fn commit_one_prebuilt(
        &mut self,
        kind: SlotKind,
        built: crate::slot::SyncSlotBlock,
        defer: bool,
    ) -> DriverResult<()> {
        let crate::slot::SyncSlotBlock {
            payload,
            header,
            release,
        } = built;
        // `commit_derived` doesn't take the lock itself (the Deriver
        // holds it via `begin_reconcile`), so hold it here too.
        let _reconcile_guard = self.committer.begin_reconcile().await;
        // Stale-parent check under the lock: the Deriver (or a failed-batch
        // recovery) can move the head between build and commit, and a
        // prebuilt block on a stale parent would silently reorg that newer
        // work via commit_derived's FCU.
        let current_head = self.committer.last_header().hash();
        let built_parent = header.parent_hash();
        if current_head != built_parent {
            return Err(DriverError::StaleParent {
                expected: built_parent,
                actual: current_head,
            });
        }
        let block_number = header.number();
        let block_hash = header.hash();
        let block_timestamp = header.timestamp();
        // Keep the payload-bearing production future out of each slot's stack.
        // A burst commits its blocks back to back; journaling each costs a quorum
        // write inside the bundle's deadline. The burst's Sync block write journals
        // the deferred ones atomically as ancestors instead.
        // Bound the branch one write carries: a long Catchup journals every
        // MAX_DEFERRED blocks instead of in one oversized Raft entry.
        let outcome = if defer && self.deferred_count < MAX_DEFERRED {
            let deferred = (payload.clone(), header.clone());
            let outcome = Box::pin(self.committer.commit_produced_deferred(payload, header)).await;
            if outcome.is_ok() {
                self.deferred = Some(deferred);
                self.deferred_count += 1;
            }
            outcome
        } else {
            // Cleared even on failure: the write may have landed before the
            // adopt failed, and flushing an ancestor would move the agreed head
            // back. The error path reconciles instead.
            self.deferred = None;
            self.deferred_count = 0;
            Box::pin(self.committer.commit_produced(payload, header)).await
        };
        match (&outcome, release) {
            (Ok(imported), Some(release)) => release.committed(imported.block_hash),
            // Reth rejected the block; any other error drops the release.
            (Err(DriverError::InvalidPayload(_)), Some(release)) => release.rejected(),
            _ => {}
        }
        outcome?;

        event!(
            name: "eez.sequencer.block.produced",
            Level::INFO,
            slot.kind = %kind,
            block.number = block_number,
            block.hash = %block_hash,
            block.timestamp = block_timestamp,
            "produced block {block_number} hash={block_hash} ts={block_timestamp} kind={kind}",
        );
        Ok(())
    }

    /// Build one block of the given kind at
    /// `parent.timestamp() + L2_block_time` through the [`BlockBuilder`] and
    /// commit it through [`Self::commit_one_prebuilt`].
    async fn commit_one(
        &mut self,
        kind: SlotKind,
        parent: &SealedHeader<Header>,
        defer: bool,
    ) -> DriverResult<()> {
        let next_ts = parent
            .timestamp()
            .saturating_add(self.timing.l2_block_time().as_secs());
        let BuiltBlock { header, payload } = self.builder.build(parent.clone(), next_ts).await?;
        let built = crate::slot::SyncSlotBlock {
            payload,
            header,
            release: None,
        };
        self.commit_one_prebuilt(kind, built, defer).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use alloy_primitives::B256;
    use alloy_rpc_types_engine::{ExecutionData, PayloadId};
    use async_trait::async_trait;
    use eez_l1::{BatchRecord, L1CanonicalHead, scan::PostId};
    use eez_timing::TokioClock;
    use reth_chainspec::ChainSpecBuilder;
    use reth_ethereum_engine_primitives::EthEngineTypes;

    use super::*;
    use crate::block_builder::{EthAttributesBuilder, LocalBlockBuilder};
    use crate::slot::{BundleRelease, ParentContext, SyncSlotBatcher, SyncSlotBlock};
    use crate::test_engine::{EngineCall, MockEngine, MockStatus};
    use tokio::sync::oneshot;

    /// 12 s L1, 2 s L2, proof 4000, slack 1500: live 3, future 2, K 6.
    const TIMING: RollupTiming = RollupTiming::new(12_000, 2_000, 4_000, 1_500);
    const GENESIS_TS: u64 = 1_700_000_000;
    /// The Sync block of the first slot: height 6, one L1 block after genesis.
    const SYNC_HEIGHT: u64 = 6;
    const SYNC_TS: u64 = GENESIS_TS + 12;
    const L1_HEAD: u64 = 500;
    /// The trigger instant, `proof_window_open` after the anchor head.
    const TRIGGER_MS: u64 = (GENESIS_TS + 6) * 1_000;
    /// The last instant at which the bundle still makes the L1 slot.
    const CUTOFF_MS: u64 = SYNC_TS * 1_000 - 1_500 - 4_000;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct ComposeCall {
        parent: u64,
        timestamp: u64,
        target: Option<u64>,
        mode: SyncSlotMode,
        /// Engine calls logged before this compose call.
        engine_calls: usize,
    }

    /// What the composer returns for the Sync block.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Prebuild {
        /// No block: the Sequencer builds the Sync block through its builder.
        NoBlock,
        /// A prebuilt child of the parent, with a bundle release.
        Child,
        /// A prebuilt child of a sibling of the parent.
        StaleChild,
    }

    type ReleaseTask = tokio::task::JoinHandle<Result<Option<B256>, oneshot::error::RecvError>>;

    /// Records every compose call and returns the [`Prebuild`] block.
    #[derive(Debug)]
    struct RecordingComposer {
        engine: MockEngine,
        calls: Mutex<Vec<ComposeCall>>,
        prebuild: Mutex<Prebuild>,
        /// Resolves when the prebuilt block's bundle is released or withheld.
        release: Mutex<Option<ReleaseTask>>,
    }

    impl RecordingComposer {
        /// A prebuilt child of `parent` whose release is logged in engine order.
        fn prebuilt(&self, parent: &SealedHeader, timestamp: u64) -> SyncSlotBlock {
            let header = SealedHeader::seal_slow(Header {
                parent_hash: parent.hash(),
                number: parent.number + 1,
                timestamp,
                gas_limit: parent.gas_limit,
                ..Default::default()
            });
            let block = reth_primitives_traits::SealedBlock::<
                reth_ethereum_primitives::Block,
            >::from_sealed_parts(header.clone(), Default::default());
            let (release, released) = BundleRelease::new();
            let engine = self.engine.clone();
            *self.release.lock().unwrap() = Some(tokio::spawn(async move {
                let hash = released.await?;
                if let Some(hash) = hash {
                    engine.note_release(hash);
                }
                Ok(hash)
            }));
            SyncSlotBlock {
                payload: <EthEngineTypes as PayloadTypes>::block_to_payload(block, None),
                header,
                release: Some(release),
            }
        }

        async fn released(&self) -> Result<Option<B256>, oneshot::error::RecvError> {
            let release = self
                .release
                .lock()
                .unwrap()
                .take()
                .expect("no prebuilt block");
            release.await.unwrap()
        }
    }

    #[async_trait]
    impl SyncSlotBatcher for RecordingComposer {
        async fn prepare_sync_slot(
            &self,
            _rollup_id: u64,
            parent: ParentContext,
            timestamp: u64,
            target_l1_block: Option<u64>,
            mode: SyncSlotMode,
        ) -> Option<SyncSlotBlock> {
            self.calls.lock().unwrap().push(ComposeCall {
                parent: parent.header.number(),
                timestamp,
                target: target_l1_block,
                mode,
                engine_calls: self.engine.calls().len(),
            });
            match *self.prebuild.lock().unwrap() {
                Prebuild::NoBlock => None,
                Prebuild::Child => Some(self.prebuilt(&parent.header, timestamp)),
                Prebuild::StaleChild => {
                    let mut sibling = parent.header.clone_header();
                    sibling.extra_data = vec![1].into();
                    Some(self.prebuilt(&SealedHeader::seal_slow(sibling), timestamp))
                }
            }
        }
    }

    /// An empty child of `parent` that differs from any block the engine
    /// builds on it, as the Deriver would commit.
    fn derived_child(parent: &SealedHeader) -> (SealedHeader, ExecutionData) {
        let header = SealedHeader::seal_slow(Header {
            parent_hash: parent.hash(),
            number: parent.number + 1,
            timestamp: parent.timestamp + 2,
            gas_limit: parent.gas_limit,
            extra_data: vec![1].into(),
            ..Default::default()
        });
        let block = reth_primitives_traits::SealedBlock::<reth_ethereum_primitives::Block>::from_sealed_parts(
            header.clone(),
            Default::default(),
        );
        let payload = <EthEngineTypes as PayloadTypes>::block_to_payload(block, None);
        (header, payload)
    }

    struct Fixture {
        engine: MockEngine,
        composer: Arc<RecordingComposer>,
        sequencer: Sequencer<EthEngineTypes>,
    }

    impl Fixture {
        fn new(now_ms: u64, max_speculative_depth: u64, l1_head: L1CanonicalHead) -> Self {
            let genesis = SealedHeader::seal_slow(Header {
                timestamp: GENESIS_TS,
                gas_limit: 30_000_000,
                ..Default::default()
            });
            let (engine, committer) = MockEngine::committer(&genesis);
            let composer = Arc::new(RecordingComposer {
                engine: engine.clone(),
                calls: Mutex::default(),
                prebuild: Mutex::new(Prebuild::NoBlock),
                release: Mutex::default(),
            });
            let chain_spec = Arc::new(ChainSpecBuilder::mainnet().build());
            let builder = Arc::new(LocalBlockBuilder::new(
                EthAttributesBuilder::new(chain_spec),
                committer.clone(),
            ));
            let (_schedule_tx, schedule_rx) = mpsc::channel(1);
            let sequencer = Sequencer::composer(
                builder,
                committer,
                schedule_rx,
                TIMING,
                Arc::new(TokioClock::starting_at(now_ms)),
                1,
                composer.clone(),
                max_speculative_depth,
                Arc::new(l1_head),
            );
            Self {
                engine,
                composer,
                sequencer,
            }
        }

        async fn sync_slot(&mut self, timestamp: u64) {
            self.try_sync_slot(timestamp).await.unwrap();
        }

        async fn try_sync_slot(&mut self, timestamp: u64) -> DriverResult<()> {
            self.sequencer
                .advance(SlotEvent::SyncSlot {
                    block_height: SYNC_HEIGHT,
                    timestamp,
                    l1_head: L1_HEAD,
                })
                .await
        }

        fn compose_calls(&self) -> Vec<ComposeCall> {
            self.composer.calls.lock().unwrap().clone()
        }

        fn commits(&self) -> usize {
            self.engine
                .calls()
                .iter()
                .filter(|call| matches!(call, EngineCall::NewPayload { .. }))
                .count()
        }

        fn head(&self) -> u64 {
            self.sequencer.committer.last_header().number()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn steady_trigger_commits_live_and_future_then_composes_steady() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        f.sync_slot(SYNC_TS).await;

        // Each sequenced commit is FCU+attrs, resolve, newPayload, head FCU.
        let calls = f.engine.calls();
        assert_eq!(calls.len(), 6 * 4);
        for commit in calls.chunks(4) {
            assert!(matches!(
                commit,
                [
                    EngineCall::Fcu {
                        with_attrs: true,
                        ..
                    },
                    EngineCall::Resolve { .. },
                    EngineCall::NewPayload { .. },
                    EngineCall::Fcu {
                        with_attrs: false,
                        ..
                    },
                ]
            ));
        }
        // 3 Live + 2 Future, then the steady compose, then the Sync commit.
        assert_eq!(
            f.compose_calls(),
            vec![ComposeCall {
                parent: 5,
                timestamp: SYNC_TS,
                target: Some(L1_HEAD + 1),
                mode: SyncSlotMode::Steady,
                engine_calls: 5 * 4,
            }]
        );
        assert_eq!(f.head(), SYNC_HEIGHT);
        assert_eq!(f.sequencer.committer.last_header().timestamp(), SYNC_TS);
    }

    #[tokio::test(start_paused = true)]
    async fn late_trigger_composes_empty_sync_block() {
        // On time at the deadline; one millisecond later the slot is deferred.
        let mut on_time = Fixture::new(
            CUTOFF_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        on_time.sync_slot(SYNC_TS).await;
        assert_eq!(on_time.compose_calls()[0].mode, SyncSlotMode::Steady);

        let mut late = Fixture::new(
            CUTOFF_MS + 1,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        late.sync_slot(SYNC_TS).await;
        assert_eq!(
            late.compose_calls(),
            vec![ComposeCall {
                parent: 5,
                timestamp: SYNC_TS,
                target: None,
                mode: SyncSlotMode::Empty,
                engine_calls: 5 * 4,
            }]
        );
        assert_eq!(late.head(), SYNC_HEIGHT);
    }

    #[tokio::test(start_paused = true)]
    async fn off_grid_head_skips_the_sync_block() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        // One second off the grid: parent + L2 lands on SYNC_TS, not SYNC_TS + 1.
        f.sync_slot(SYNC_TS + 1).await;

        assert!(f.compose_calls().is_empty());
        assert_eq!(f.sequencer.off_grid_skips, 1);
        assert_eq!(f.commits(), 5);
        assert_eq!(f.head(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn speculative_cap_holds_future_and_sync() {
        let l1_head = L1CanonicalHead::default();
        l1_head.seed(
            BatchRecord {
                post: PostId {
                    l1_block: 1,
                    l1_block_hash: B256::repeat_byte(1),
                    log_index: 0,
                },
                tx_hash: B256::repeat_byte(2),
                last_l2_block: 1,
            },
            1,
        );
        let mut f = Fixture::new(TRIGGER_MS, 3, l1_head);
        f.sync_slot(SYNC_TS).await;

        // Cursor 1, depth 3: 3 Live and 1 Future commit, then the cap holds
        // the second Future block and the Sync block.
        assert_eq!(f.commits(), 4);
        assert_eq!(f.head(), 4);
        assert!(f.compose_calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn prebuilt_release_follows_the_commit() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.composer.prebuild.lock().unwrap() = Prebuild::Child;
        f.sync_slot(SYNC_TS).await;

        let hash = f.composer.released().await.unwrap().unwrap();
        assert_eq!(hash, f.sequencer.committer.last_header().hash());
        let calls = f.engine.calls();
        assert_eq!(
            calls[5 * 4..],
            [
                EngineCall::NewPayload { hash },
                EngineCall::Fcu {
                    head: hash,
                    with_attrs: false
                },
                EngineCall::BundleReleased { hash },
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stale_parent_withholds_the_bundle() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.composer.prebuild.lock().unwrap() = Prebuild::StaleChild;
        f.sync_slot(SYNC_TS).await;

        assert!(f.composer.released().await.is_err());
        assert_eq!(f.commits(), 5);
        assert_eq!(f.head(), 5);
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_payload_withholds_the_bundle() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.composer.prebuild.lock().unwrap() = Prebuild::Child;
        // Five sequenced blocks pass; the prebuilt Sync block is rejected.
        for _ in 0..5 {
            f.engine.queue_new_payload(MockStatus::Valid);
        }
        f.engine.queue_new_payload(MockStatus::Invalid);
        let err = f.try_sync_slot(SYNC_TS).await.unwrap_err();

        assert!(matches!(err, DriverError::InvalidPayload(_)), "{err}");
        assert_eq!(f.composer.released().await, Ok(None));
        assert_eq!(f.head(), 5);
    }

    /// The Deriver moves the head while a Live block is being built. The
    /// build does not hold the lock while its payload builds, so the Deriver
    /// takes it at once, and the built block, now on a stale parent, is
    /// neither imported nor adopted.
    #[tokio::test(start_paused = true)]
    async fn head_moved_after_the_build_refuses_the_block() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        let committer = f.sequencer.committer.clone();
        let genesis = committer.last_header();
        let (derived, payload) = derived_child(&genesis);
        let (reached, release) = f.engine.hold_next_resolve();

        let deriver = async {
            // The build waits on its payload, inside the committer actor.
            reached.await.unwrap();
            // The Deriver takes the lock at once. Its command queues behind
            // the build and is served once the build ends.
            let _guard = committer.begin_reconcile().await;
            let (outcome, ()) = tokio::join!(
                biased;
                committer.commit_derived(payload, derived.clone(), false),
                async { release.send(()).unwrap() },
            );
            outcome
        };
        let tick = Box::pin(f.sequencer.advance(SlotEvent::LiveTick {
            sync_slot_block_height: SYNC_HEIGHT,
        }));
        let (ticked, derive) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(tick, deriver)
        })
        .await
        .expect("the Deriver waited for the build to finish");
        // The stale parent is a benign skip.
        ticked.unwrap();
        derive.unwrap();

        assert_eq!(committer.last_header().hash(), derived.hash());
        assert_eq!(
            f.engine.calls(),
            [
                EngineCall::Fcu {
                    head: genesis.hash(),
                    with_attrs: true
                },
                EngineCall::Resolve {
                    id: PayloadId::new(1_u64.to_be_bytes())
                },
                EngineCall::NewPayload {
                    hash: derived.hash()
                },
                EngineCall::Fcu {
                    head: derived.hash(),
                    with_attrs: false
                },
            ],
            "the built block is neither imported nor adopted"
        );
    }

    /// Records each journaled head; delivery and checkpoint are not reached.
    struct RecordingJournal {
        conductor: eez_conductor::Conductor,
        heads: Mutex<Vec<u64>>,
    }

    #[async_trait]
    impl crate::block_committer::PayloadJournal<EthEngineTypes> for RecordingJournal {
        fn conductor(&self) -> &eez_conductor::Conductor {
            &self.conductor
        }
        async fn commit(
            &self,
            _: eez_conductor::state::Session,
            _: &ExecutionData,
            header: &SealedHeader,
        ) -> DriverResult<()> {
            self.heads.lock().unwrap().push(header.number);
            Ok(())
        }
        async fn checkpoint(&self, _: eez_conductor::state::Session) -> DriverResult<()> {
            unreachable!()
        }
        async fn delivery(
            &self,
            _: eez_conductor::state::Session,
            _: String,
            _: Vec<u8>,
            _: Option<(&ExecutionData, &SealedHeader)>,
        ) -> DriverResult<()> {
            unreachable!()
        }
    }

    async fn journaled(
        f: &Fixture,
        name: &str,
    ) -> (eez_conductor::testing::LeaderCluster, Arc<RecordingJournal>) {
        let cluster = eez_conductor::testing::leader_cluster(name).await;
        let journal = Arc::new(RecordingJournal {
            conductor: cluster.leader.clone(),
            heads: Mutex::default(),
        });
        f.sequencer
            .committer
            .install_journal(journal.clone())
            .unwrap();
        (cluster, journal)
    }

    #[tokio::test]
    async fn burst_is_one_journal_write_at_the_sync_block() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        let (cluster, journal) = journaled(&f, "burst-one-write").await;
        f.sync_slot(SYNC_TS).await;

        assert_eq!(f.head(), SYNC_HEIGHT);
        assert_eq!(*journal.heads.lock().unwrap(), vec![SYNC_HEIGHT]);
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn burst_cut_short_journals_its_head() {
        let l1_head = L1CanonicalHead::default();
        l1_head.seed(
            BatchRecord {
                post: PostId {
                    l1_block: 1,
                    l1_block_hash: B256::repeat_byte(1),
                    log_index: 0,
                },
                tx_hash: B256::repeat_byte(2),
                last_l2_block: 1,
            },
            1,
        );
        let mut f = Fixture::new(TRIGGER_MS, 3, l1_head);
        let (cluster, journal) = journaled(&f, "burst-cut-short").await;
        f.sync_slot(SYNC_TS).await;

        // The cap holds the Sync block; the deferred head is journaled anyway.
        assert_eq!(f.head(), 4);
        assert_eq!(*journal.heads.lock().unwrap(), vec![4]);
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn long_catchup_journals_every_max_deferred_blocks() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        let (cluster, journal) = journaled(&f, "catchup-bounded").await;
        // Seven slots behind: one Catchup of 41 blocks, then its Sync block.
        f.sequencer
            .advance(SlotEvent::SyncSlot {
                block_height: 42,
                timestamp: GENESIS_TS + 84,
                l1_head: L1_HEAD,
            })
            .await
            .unwrap();

        assert_eq!(f.head(), 42);
        // Every MAX_DEFERRED blocks, then the Live tail (41) before the Sync
        // block: a historical chunk may settle a tail block before 42's write.
        assert_eq!(*journal.heads.lock().unwrap(), vec![17, 34, 41, 42]);
        cluster.shutdown().await;
    }
}
