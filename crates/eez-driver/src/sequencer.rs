//! Engine-API consumer that advances the chain one block per L2 block time,
//! on the wall clock.
//!
//! [`Sequencer::run`] is the long-running loop. Each iteration handles one
//! of:
//!
//! 1. A scheduler event. A Live tick builds at most one block, the head's
//!    child, once its timestamp arrives; after a reorg or a stall the head
//!    gains one block per tick until a Sync trigger catches it up. A Sync
//!    trigger builds the slot's Live, Future and Sync blocks, or a
//!    catch-up when the head is behind.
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

use tokio::{sync::mpsc, time::Instant};

use crate::block_builder::BlockBuilder;
use crate::block_committer::{BlockCommitterHandle, BuiltBlock};
use crate::error::{DriverError, DriverResult};
use crate::slot::{SyncSlotBatcherHandle, SyncSlotMode};
use eez_timing::deadline::{block_time_share, misses_l1_slot};
use eez_timing::{
    L1BlockRef, RollupTiming, SharedClock, SlotComposition, SlotEvent, SlotKind, millis,
};

/// How often the sequencer re-publishes the current forkchoice state.
///
/// Even when no new block is being proposed, sending an FCU keeps reth's
/// engine convinced the chain is alive. Mirrors the cadence reth's own dev
/// miner uses.
const FCU_REFRESH: Duration = Duration::from_secs(1);

/// Most blocks one run write carries: bounds what the leader shows before
/// agreement and what a failed write drops. A write that ends a run counts its
/// block as one more.
pub const MAX_RUN_BLOCKS: usize = 64;

/// Most encoded payload one run write carries, unless one block alone is
/// larger: half the 16 MiB Raft entry limit, which leaves room for the
/// checkpoint. A write that ends a run counts its block, and a delivery's
/// bundle, as one more block.
pub const MAX_RUN_BYTES: usize = 8 * 1024 * 1024;

/// Max speculative gap the Sequencer can run ahead of L1-confirmed
/// cursor. Pauses beyond this so reth's state-retention
/// window keeps recent ancestors alive for the Deriver's replay.
pub const DEFAULT_MAX_SPECULATIVE_DEPTH: u64 = 64;

/// Whether `err` only ends this trigger, which the next one retries from the
/// head it finds: a stale parent (the Deriver moved the head under the
/// commit; logged at DEBUG) or no block from the builder (logged at WARN; a
/// builder that falls back to its own block never returns this). `phase`
/// names the commit site.
fn ends_trigger(err: &DriverError, phase: &str) -> bool {
    match err {
        DriverError::StaleParent { .. } => {
            event!(
                name: "eez.sequencer.stale_parent",
                Level::DEBUG,
                phase,
                "deriver advanced the chain under this commit; bailing — next trigger rebuilds from fresh head",
            );
            true
        }
        DriverError::ComposerUnavailable(reason) => {
            event!(
                name: "eez.sequencer.no_block",
                Level::WARN,
                event_name = "eez.sequencer.no_block",
                phase,
                %reason,
                "no block from the builder ({{phase}}): {{reason}}; the next trigger builds from the head it finds",
            );
            true
        }
        _ => false,
    }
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
    /// Wall clock for the Live tick and the defer-on-lateness check.
    clock: SharedClock,
    rollup_id: u64,
    composer: SyncSlotBatcherHandle,
    max_speculative_depth: u64,
    l1_head: Arc<eez_l1::L1CanonicalHead>,
    /// Consecutive Sync blocks skipped for off-grid drift. A skip self-heals
    /// next trigger; a run of them is a stall and must be loud (invariant 7).
    off_grid_skips: u32,
    /// The newest block of the run: the blocks adopted before their Raft
    /// write. The next written block's write carries the run as ancestors; a
    /// run that reaches a cut, or ends before such a block, is written in
    /// [`Self::write_run`].
    deferred: Option<(alloy_rpc_types_engine::ExecutionData, SealedHeader<Header>)>,
    /// Blocks in the run.
    deferred_count: usize,
    /// Encoded payload bytes of the run's blocks.
    deferred_bytes: usize,
    /// The Sync height and L1 head of the latest trigger: ticks read the
    /// Sync grid from it.
    latest_trigger: Option<(u64, L1BlockRef)>,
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
            deferred_bytes: 0,
            latest_trigger: None,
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
        let authority = journal.authority();
        // Skip standby ticks instead of accumulating a stale schedule backlog.
        // Forget the latest trigger: a new leader's ticks wait for its first
        // trigger, which builds the blocks missed meanwhile, as a catch-up
        // when they pass one slot.
        if !authority.is_ready() {
            self.latest_trigger = None;
            event!(
                name: "eez.sequencer.standby.tick_skipped",
                Level::DEBUG,
                ?event,
                "this member is not a ready leader; slot tick skipped",
            );
            return Ok(());
        }
        let _operation = authority.operations().lock().await;
        // Local check only: every durable effect of this tick goes through a
        // term-fenced Raft write before it is published.
        let session = match authority.local_session() {
            Ok(session) => session,
            Err(error) => {
                tracing::warn!(%error, "sequencer session check failed; pausing for reconciliation");
                authority.pause();
                return Ok(());
            }
        };
        authority
            .operations()
            .scope(
                session,
                self.timing.l1_block_time() + authority.health_timeout(),
                async {
                    let result = Box::pin(self.advance(event)).await;
                    if let Err(error) = &result {
                        // Retry unchanged application state without restoring or
                        // reactivating. Uncertain coordination and partial
                        // mutations still fail closed.
                        if matches!(error, DriverError::Coordination(_))
                            || authority.published_head().1
                                != Some(self.committer.last_header().hash())
                            || authority.checkpoint_changed()
                        {
                            authority.pause();
                        }
                        return result;
                    }
                    // A produced block's Head write already carried the
                    // checkpoint; write again only if this tick changed it since.
                    if authority.checkpoint_changed()
                        && let Err(error) = journal.checkpoint(session).await
                    {
                        authority.pause();
                        return Err(error);
                    }
                    authority.progress().await;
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
            SlotEvent::LiveTick => self.advance_live_tick().await,
        }
    }

    /// Live tick handler: commit the head's child while its timestamp is not
    /// after the wall clock, so ticks build every block that came due while
    /// they were held back. A tick returns after a block when another event
    /// waits, so a trigger waits one build at most; the next tick builds on.
    /// After a Sync block, which is timestamped ahead of the
    /// clock, ticks do nothing until the clock passes it. A tick builds
    /// nothing while a posted batch that could replace a block of the chain
    /// awaits its verdict, nor before the first trigger, whose Sync height
    /// gives it the Sync grid (the scheduler sends no tick before then).
    async fn advance_live_tick(&mut self) -> DriverResult<()> {
        let rollup_id = self.rollup_id;
        let composer = Arc::clone(&self.composer);
        // Before the head read: a mid-slot verdict would otherwise wait K
        // blocks, and recovery can reorg + substitute under us.
        composer.recover_failed(rollup_id).await;
        if composer.awaits_l1_verdict(rollup_id) {
            event!(
                name: "eez.sequencer.live_tick.awaits_l1_verdict",
                Level::DEBUG,
                "live tick builds nothing: a posted batch awaits its verdict",
            );
            return Ok(());
        }
        let Some((latest_trigger_sync_height, l1_head)) = self.latest_trigger else {
            return Ok(());
        };
        while self
            .commit_due_child(latest_trigger_sync_height, l1_head)
            .await?
        {
            if !self.schedule_rx.is_empty() {
                event!(
                    name: "eez.sequencer.live_tick.yielded",
                    Level::DEBUG,
                    head = self.committer.last_header().number(),
                    "live tick yields to a waiting event; the next tick builds on",
                );
                break;
            }
        }
        Ok(())
    }

    /// Commit the head's child if its timestamp is not after the wall clock
    /// and the speculative depth allows it: a Live block, or the empty block
    /// when the child sits on a Sync height no trigger has built, since a
    /// tx-bearing block there could not end a batch chunk. False when it
    /// commits nothing: the child is not due, the depth is at its cap, the
    /// Batcher gives no empty block, or the commit only ends the trigger.
    async fn commit_due_child(
        &mut self,
        latest_trigger_sync_height: u64,
        l1_head: L1BlockRef,
    ) -> DriverResult<bool> {
        let last_header = self.committer.last_header();
        let child_ts = self.child_timestamp(&last_header);
        if child_ts.saturating_mul(1_000) > self.clock.now_unix_ms() {
            return Ok(false);
        }
        if self.speculative_limit_paused(last_header.number()) {
            return Ok(false);
        }
        let child = last_header.number() + 1;
        if !self.timing.on_sync_grid(child, latest_trigger_sync_height) {
            return match self
                .commit_one(SlotKind::Live, &last_header, None, false)
                .await
            {
                Ok(()) => Ok(true),
                Err(err) if ends_trigger(&err, "live_tick") => Ok(false),
                Err(err) => Err(err),
            };
        }
        event!(
            name: "eez.sequencer.live_tick.empty_sync_height",
            Level::INFO,
            height = child,
            timestamp = child_ts,
            latest_trigger_sync_height,
            "no trigger built the Sync height {{height}} by its timestamp; committing the empty block there",
        );
        let parent = crate::slot::ParentContext {
            header: last_header,
        };
        // No block when recovery moved the head or the build failed; the
        // next tick or trigger tries again.
        let Some(built) = self
            .composer
            .prepare_sync_slot(
                self.rollup_id,
                parent,
                child_ts,
                l1_head,
                SyncSlotMode::Empty,
            )
            .await
        else {
            return Ok(false);
        };
        match self.commit_one_prebuilt(SlotKind::Sync, built, false).await {
            Ok(()) => Ok(true),
            Err(err) if ends_trigger(&err, "live_tick.empty") => Ok(false),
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
        l1_head: L1BlockRef,
    ) -> DriverResult<()> {
        self.latest_trigger = Some((sync_slot_block_height, l1_head));
        let result = self
            .produce_sync_slot(sync_slot_block_height, sync_slot_timestamp, l1_head)
            .await;
        let flushed = self.flush_deferred().await;
        result.and(flushed)
    }

    /// Writes the run under the reconcile lock, so nothing stays adopted
    /// without a Raft write.
    async fn flush_deferred(&mut self) -> DriverResult<()> {
        if self.deferred.is_none() {
            return Ok(());
        }
        let _reconcile_guard = self.committer.begin_reconcile().await;
        self.write_run().await
    }

    /// Writes the run: one Raft write naming its newest block, which carries
    /// the others as ancestors. Journal only: the blocks are already imported
    /// and adopted, and adopting them again would feed their witnesses to the
    /// prover twice. The caller holds the reconcile lock: a Deriver retreat
    /// between the head check and the write would otherwise leave the write
    /// naming a block the Deriver just removed. A run the head moved off is
    /// not ours, and is not written.
    async fn write_run(&mut self) -> DriverResult<()> {
        let Some((payload, header)) = self.deferred.take() else {
            return Ok(());
        };
        let blocks = std::mem::take(&mut self.deferred_count);
        let bytes = std::mem::take(&mut self.deferred_bytes);
        // A run exists only with a journal, which is never uninstalled.
        let Some(journal) = self.committer.journal() else {
            return Ok(());
        };
        let head = self.committer.last_header();
        if head.hash() != header.hash() {
            event!(
                name: "eez.sequencer.run.left_chain",
                Level::INFO,
                event_name = "eez.sequencer.run.left_chain",
                blocks,
                bytes,
                run.number = header.number(),
                run.hash = %header.hash(),
                head.number = head.number(),
                head.hash = %head.hash(),
                "run of {{blocks}} blocks up to {{run.number}} left the chain before its write; the head is {{head.number}}",
            );
            return Ok(());
        }
        let session = journal
            .authority()
            .local_session()
            .map_err(|e| DriverError::Coordination(e.to_string()))?;
        journal.commit_run(session, &payload, &header).await?;
        journal.authority().progress().await;
        Ok(())
    }

    async fn produce_sync_slot(
        &mut self,
        sync_slot_block_height: u64,
        sync_slot_timestamp: u64,
        l1_head: L1BlockRef,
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

        match comp {
            SlotComposition::Idle => {}
            SlotComposition::Catchup { live } => {
                let started = Instant::now();
                let mut built = BuiltRange::default();
                // Target an absolute height, not a count. The committer is
                // shared, so a count re-derived from a moved head would land
                // the Sync block off-grid.
                let result = self
                    .produce_catchup(live, head + live + 1, l1_head, &mut built)
                    .await;
                event!(
                    name: "eez.sequencer.catchup.built",
                    Level::INFO,
                    event_name = "eez.sequencer.catchup.built",
                    live,
                    blocks = built.blocks(),
                    first = built.first,
                    last = built.last,
                    elapsed_ms = millis(started.elapsed()),
                    "built {{blocks}} blocks of a catch-up of {{live}} Live blocks and its Sync block itself, asking no composer, in {{elapsed_ms}} ms",
                );
                return result;
            }
            SlotComposition::Slot { live, future } => {
                // Each Live and Future block may wait its share of the time
                // left to the Sync block's compose deadline; past the
                // proof-start cutoff, the builder's usual time. A replicated
                // leader builds the Future blocks itself, asking no composer.
                let replicated = self.committer.journal().is_some();
                for made in 0..live {
                    let last_header = self.committer.last_header();
                    if self.speculative_limit_paused(last_header.number()) {
                        return Ok(()); // Defer Future + Sync to next trigger.
                    }
                    let within = block_time_share(
                        self.timing,
                        self.clock.now_unix_ms(),
                        sync_slot_timestamp,
                        live - made + future,
                    );
                    // With replication the last Live block opens the Future
                    // blocks' run, so one write agrees them all. An earlier one
                    // is written alone: the next Live ticket names it as its
                    // parent, and composers see only written blocks.
                    let defer = replicated && future > 0 && made + 1 == live;
                    match self
                        .commit_one(SlotKind::Live, &last_header, within, defer)
                        .await
                    {
                        Ok(()) => {}
                        Err(err) if ends_trigger(&err, "slot.live") => return Ok(()),
                        Err(err) => return Err(err),
                    }
                }
                for made in 0..future {
                    let last_header = self.committer.last_header();
                    if self.speculative_limit_paused(last_header.number()) {
                        return Ok(()); // Defer remaining Future + Sync to next trigger.
                    }
                    let committed = if replicated {
                        // A block of the run, which no composer is asked for.
                        self.commit_own(SlotKind::Future, &last_header, true).await
                    } else {
                        let within = block_time_share(
                            self.timing,
                            self.clock.now_unix_ms(),
                            sync_slot_timestamp,
                            future - made,
                        );
                        self.commit_one(SlotKind::Future, &last_header, within, false)
                            .await
                    };
                    match committed {
                        Ok(()) => {}
                        Err(err) if ends_trigger(&err, "slot.future") => return Ok(()),
                        Err(err) => return Err(err),
                    }
                }
                // The run's write, which carries the last Live block and the
                // Future blocks, commits before the Sync ticket names its
                // newest block as the parent, so composers get only written
                // blocks. A trigger that returns early leaves the run to
                // `advance_sync_slot`, which writes it.
                self.flush_deferred().await?;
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
                        l1_head = l1_head.number,
                        l1_head_hash = %l1_head.hash,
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
                            l1_head,
                            SyncSlotMode::Empty,
                        )
                        .await
                } else {
                    let parent = crate::slot::ParentContext {
                        header: last_header.clone(),
                    };
                    composer
                        // Steady: aim the child of the L1 head, pinned to
                        // expected_sync_ts (re-derivable; == the L1 slot ts on-grid).
                        .prepare_sync_slot(
                            rollup_id,
                            parent,
                            expected_sync_ts,
                            l1_head,
                            SyncSlotMode::Steady,
                        )
                        .await
                };
                if let Some(built) = prebuilt {
                    match self.commit_one_prebuilt(SlotKind::Sync, built, false).await {
                        Ok(()) => {}
                        Err(err) if ends_trigger(&err, "slot.sync.prebuilt") => {}
                        Err(err) => return Err(err),
                    }
                    self.off_grid_skips = 0;
                    return Ok(());
                }

                match self
                    .commit_one(SlotKind::Sync, &last_header, None, false)
                    .await
                {
                    Ok(()) => {}
                    Err(err) if ends_trigger(&err, "slot.sync") => return Ok(()),
                    Err(err) => return Err(err),
                }
                self.off_grid_skips = 0;
            }
        }
        Ok(())
    }

    /// A catch-up: `live` Live blocks, then the Sync block at `terminal`, all
    /// built in this process, asking no composer. `built` collects the heights
    /// committed, also when the catch-up ends early.
    async fn produce_catchup(
        &mut self,
        live: u64,
        terminal: u64,
        l1_head: L1BlockRef,
        built: &mut BuiltRange,
    ) -> DriverResult<()> {
        // `live` is grid-snapped + capped by per_trigger_composition;
        // produce that many Live blocks then the terminal Sync.
        for _ in 0..live {
            let last_header = self.committer.last_header();
            match self.commit_own(SlotKind::Live, &last_header, true).await {
                Ok(()) => built.add(last_header.number() + 1),
                Err(err) if ends_trigger(&err, "catchup.live") => return Ok(()),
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
        let last_header = self.committer.last_header();
        if terminal != last_header.number() + 1 {
            event!(
                name: "eez.sequencer.sync_slot.off_grid_skipped",
                Level::WARN,
                head_now = last_header.number(),
                terminal,
                "head moved during the burst; skipping the Sync block rather than placing it off-grid",
            );
            self.note_off_grid_skip();
            return Ok(());
        }
        let sync_ts = last_header
            .timestamp()
            .saturating_add(self.timing.l2_block_time().as_secs());

        let parent = crate::slot::ParentContext {
            header: last_header.clone(),
        };
        let prebuilt = self
            .composer
            // Name the L1 head: a cap-triggered historical chunk aims
            // at its child. The ordinary catch-up marker remains
            // unpinned so it can survive an L1 reorg.
            .prepare_sync_slot(
                self.rollup_id,
                parent,
                sync_ts,
                l1_head,
                SyncSlotMode::Catchup,
            )
            .await;
        // No block from the batcher: the sequencer builds a plain Sync block.
        let (committed, phase) = match prebuilt {
            Some(block) => (
                self.commit_one_prebuilt(SlotKind::Sync, block, false).await,
                "catchup.sync.prebuilt",
            ),
            None => (
                self.commit_own(SlotKind::Sync, &last_header, false).await,
                "catchup.sync",
            ),
        };
        match committed {
            Ok(()) => built.add(terminal),
            Err(err) if ends_trigger(&err, phase) => return Ok(()),
            Err(err) => return Err(err),
        }
        self.off_grid_skips = 0;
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
        // A block of a run is adopted before its write, which saves a quorum
        // write per block: the run is written at a cut, at its end, or by the
        // next written block, whose write carries it as ancestors.
        let outcome = if defer && self.committer.journal().is_some() {
            let bytes = encoded_len(&payload, block_hash)?;
            // A cut: a block that would take the run past a bound starts the
            // next run, after the run is written as it stands.
            if self.deferred_count >= MAX_RUN_BLOCKS
                || (self.deferred.is_some()
                    && self.deferred_bytes.saturating_add(bytes) > MAX_RUN_BYTES)
            {
                self.write_run().await?;
            }
            let deferred = (payload.clone(), header.clone());
            let outcome = Box::pin(self.committer.commit_produced_deferred(payload, header)).await;
            if outcome.is_ok() {
                self.deferred = Some(deferred);
                self.deferred_count += 1;
                self.deferred_bytes = self.deferred_bytes.saturating_add(bytes);
            }
            outcome
        } else {
            // Cleared even on failure: the write may have landed before the
            // adopt failed, and writing an ancestor would move the agreed head
            // back. The error path reconciles instead.
            self.deferred = None;
            self.deferred_count = 0;
            self.deferred_bytes = 0;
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
            event_name = "eez.sequencer.block.produced",
            slot.kind = %kind,
            block.number = block_number,
            block.hash = %block_hash,
            block.timestamp = block_timestamp,
            "produced block {block_number} hash={block_hash} ts={block_timestamp} kind={kind}",
        );
        Ok(())
    }

    /// The timestamp of `parent`'s child: one L2 block time after it.
    fn child_timestamp(&self, parent: &SealedHeader<Header>) -> u64 {
        parent
            .timestamp()
            .saturating_add(self.timing.l2_block_time().as_secs())
    }

    /// Build one block of the given kind at
    /// [`child_timestamp`](Self::child_timestamp) through the [`BlockBuilder`],
    /// with `within` as the most time the builder may wait for the block from
    /// others, and commit it through [`Self::commit_one_prebuilt`].
    async fn commit_one(
        &mut self,
        kind: SlotKind,
        parent: &SealedHeader<Header>,
        within: Option<Duration>,
        defer: bool,
    ) -> DriverResult<()> {
        let built = self
            .builder
            .build(kind, parent.clone(), self.child_timestamp(parent), within)
            .await?;
        self.commit_built(kind, built, defer).await
    }

    /// Like [`Self::commit_one`], but builds through
    /// [`BlockBuilder::build_locally`]: in this process, asking no composer.
    async fn commit_own(
        &mut self,
        kind: SlotKind,
        parent: &SealedHeader<Header>,
        defer: bool,
    ) -> DriverResult<()> {
        let built = self
            .builder
            .build_locally(kind, parent.clone(), self.child_timestamp(parent))
            .await?;
        self.commit_built(kind, built, defer).await
    }

    /// Commits a block from the [`BlockBuilder`], which has no bundle.
    async fn commit_built(
        &mut self,
        kind: SlotKind,
        BuiltBlock { header, payload }: BuiltBlock<T>,
        defer: bool,
    ) -> DriverResult<()> {
        let built = crate::slot::SyncSlotBlock {
            payload,
            header,
            release: None,
        };
        self.commit_one_prebuilt(kind, built, defer).await
    }
}

/// The bytes `payload` takes in a Raft write, which encodes it as JSON.
fn encoded_len(
    payload: &alloy_rpc_types_engine::ExecutionData,
    block: alloy_primitives::B256,
) -> DriverResult<usize> {
    let mut counted = ByteCount(0);
    serde_json::to_writer(&mut counted, payload).map_err(|error| {
        DriverError::Coordination(format!(
            "block {block} cannot be encoded for its write: {error}"
        ))
    })?;
    Ok(counted.0)
}

/// Counts the bytes written to it and keeps none.
struct ByteCount(usize);

impl std::io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The heights a catch-up committed, which are consecutive.
#[derive(Debug, Default)]
struct BuiltRange {
    first: Option<u64>,
    last: Option<u64>,
}

impl BuiltRange {
    fn add(&mut self, number: u64) {
        self.first.get_or_insert(number);
        self.last = Some(number);
    }

    fn blocks(&self) -> u64 {
        match (self.first, self.last) {
            (Some(first), Some(last)) => last - first + 1,
            _ => 0,
        }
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
    use reth_chainspec::{ChainSpec, ChainSpecBuilder};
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
    /// The L1 head the trigger was armed from.
    const L1_HEAD: L1BlockRef = L1BlockRef {
        number: 500,
        hash: B256::repeat_byte(0x50),
        timestamp: GENESIS_TS,
    };
    /// The trigger instant, `proof_window_open` after the anchor head.
    const TRIGGER_MS: u64 = (GENESIS_TS + 6) * 1_000;
    /// The last instant at which the bundle still makes the L1 slot.
    const CUTOFF_MS: u64 = SYNC_TS * 1_000 - 1_500 - 4_000;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct ComposeCall {
        parent: u64,
        timestamp: u64,
        l1_parent: L1BlockRef,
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
        /// What [`SyncSlotBatcher::awaits_l1_verdict`] answers.
        awaits_l1_verdict: Mutex<bool>,
    }

    impl RecordingComposer {
        /// A prebuilt child of `parent`, which the engine can build on, whose
        /// release is logged in engine order.
        fn prebuilt(&self, parent: &SealedHeader, timestamp: u64) -> SyncSlotBlock {
            let header = SealedHeader::seal_slow(Header {
                parent_hash: parent.hash(),
                number: parent.number + 1,
                timestamp,
                gas_limit: parent.gas_limit,
                ..Default::default()
            });
            self.engine.add_header(&header);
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
            l1_parent: L1BlockRef,
            mode: SyncSlotMode,
        ) -> Option<SyncSlotBlock> {
            self.calls.lock().unwrap().push(ComposeCall {
                parent: parent.header.number(),
                timestamp,
                l1_parent,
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

        fn awaits_l1_verdict(&self, _rollup_id: u64) -> bool {
            *self.awaits_l1_verdict.lock().unwrap()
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

    /// Builds through a [`LocalBlockBuilder`] and records the parent number
    /// and the time limit of every call that may ask a composer, and apart
    /// from them the parent number of every local build.
    #[derive(Debug)]
    struct RecordingBuilder {
        local: LocalBlockBuilder<EthEngineTypes, ChainSpec>,
        calls: Mutex<Vec<(u64, Option<Duration>)>>,
        local_calls: Mutex<Vec<u64>>,
        /// While set, every build fails as the composer being unavailable.
        unavailable: Mutex<bool>,
    }

    #[async_trait]
    impl BlockBuilder<EthEngineTypes> for RecordingBuilder {
        async fn build(
            &self,
            kind: SlotKind,
            parent: SealedHeader,
            timestamp: u64,
            within: Option<Duration>,
        ) -> DriverResult<BuiltBlock<EthEngineTypes>> {
            if *self.unavailable.lock().unwrap() {
                return Err(DriverError::ComposerUnavailable(
                    "no composer connected".to_owned(),
                ));
            }
            self.calls.lock().unwrap().push((parent.number, within));
            self.local.build(kind, parent, timestamp, within).await
        }

        async fn build_locally(
            &self,
            kind: SlotKind,
            parent: SealedHeader,
            timestamp: u64,
        ) -> DriverResult<BuiltBlock<EthEngineTypes>> {
            self.local_calls.lock().unwrap().push(parent.number);
            self.local.build_locally(kind, parent, timestamp).await
        }
    }

    struct Fixture {
        engine: MockEngine,
        composer: Arc<RecordingComposer>,
        builder: Arc<RecordingBuilder>,
        sequencer: Sequencer<EthEngineTypes>,
        /// The scheduler's end of the Sequencer's event channel.
        schedule_tx: mpsc::Sender<SlotEvent>,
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
                awaits_l1_verdict: Mutex::default(),
            });
            let chain_spec = Arc::new(ChainSpecBuilder::mainnet().build());
            let builder = Arc::new(RecordingBuilder {
                local: LocalBlockBuilder::new(
                    EthAttributesBuilder::new(chain_spec),
                    committer.clone(),
                ),
                calls: Mutex::default(),
                local_calls: Mutex::default(),
                unavailable: Mutex::default(),
            });
            let (schedule_tx, schedule_rx) = mpsc::channel(1);
            let sequencer = Sequencer::composer(
                builder.clone(),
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
                builder,
                sequencer,
                schedule_tx,
            }
        }

        async fn live_tick(&mut self) {
            self.sequencer.advance(SlotEvent::LiveTick).await.unwrap();
        }

        /// The parent number and the time limit of every build that may ask
        /// a composer, in order.
        fn build_calls(&self) -> Vec<(u64, Option<Duration>)> {
            self.builder.calls.lock().unwrap().clone()
        }

        /// The parent number of every local build, in order.
        fn local_build_calls(&self) -> Vec<u64> {
            self.builder.local_calls.lock().unwrap().clone()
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
                l1_parent: L1_HEAD,
                mode: SyncSlotMode::Steady,
                engine_calls: 5 * 4,
            }]
        );
        assert_eq!(f.head(), SYNC_HEIGHT);
        assert_eq!(f.sequencer.committer.last_header().timestamp(), SYNC_TS);
        // No time passes in the builds: each Live and Future block gets an
        // equal share of the 300 ms to the compose deadline, 200 ms before
        // the cutoff, with the blocks after it and the Sync block's two
        // shares. The plain Sync block gets no limit.
        let left = CUTOFF_MS - 200 - TRIGGER_MS;
        let mut expected: Vec<_> = (0..5)
            .map(|parent| {
                let blocks = 5 - parent;
                (parent, Some(Duration::from_millis(left / (blocks + 2))))
            })
            .collect();
        expected.push((5, None));
        assert_eq!(f.build_calls(), expected);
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
        assert!(
            late.build_calls()
                .iter()
                .all(|(_, within)| within.is_none())
        );
        assert_eq!(
            late.compose_calls(),
            vec![ComposeCall {
                parent: 5,
                timestamp: SYNC_TS,
                l1_parent: L1_HEAD,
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

    /// An L1 head whose cursor is `cursor`.
    fn l1_head_at(cursor: u64) -> L1CanonicalHead {
        let l1_head = L1CanonicalHead::default();
        l1_head.seed(
            BatchRecord {
                post: PostId {
                    l1_block: 1,
                    l1_block_hash: B256::repeat_byte(1),
                    log_index: 0,
                },
                tx_hash: B256::repeat_byte(2),
                last_l2_block: cursor,
            },
            cursor,
        );
        l1_head
    }

    #[tokio::test(start_paused = true)]
    async fn speculative_cap_holds_future_and_sync() {
        let mut f = Fixture::new(TRIGGER_MS, 3, l1_head_at(1));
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
    /// neither imported nor adopted. The tick ends there, though later
    /// blocks are due.
    #[tokio::test(start_paused = true)]
    async fn head_moved_after_the_build_refuses_the_block() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        // As after the first trigger, which ticks wait for.
        f.sequencer.latest_trigger = Some((SYNC_HEIGHT, L1_HEAD));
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
        let tick = Box::pin(f.sequencer.advance(SlotEvent::LiveTick));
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

    #[tokio::test(start_paused = true)]
    async fn no_block_from_the_composer_ends_the_trigger_and_the_next_one_retries() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.builder.unavailable.lock().unwrap() = true;
        f.sync_slot(SYNC_TS).await;
        f.live_tick().await;
        assert_eq!(f.head(), 0, "nothing is committed without a block");
        assert!(f.engine.calls().is_empty(), "and the engine sees no call");

        // The blocks up to the trigger's instant are due.
        *f.builder.unavailable.lock().unwrap() = false;
        f.live_tick().await;
        assert_eq!(f.head(), 3);
        assert_eq!(
            f.build_calls(),
            [(0, None), (1, None), (2, None)],
            "a live tick sets no limit"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn live_tick_builds_nothing_while_the_child_is_ahead_of_the_clock() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        f.sync_slot(SYNC_TS).await;
        // The Sync block's child is due at SYNC_TS + 2.
        let due_ms = (SYNC_TS + 2) * 1_000;
        tokio::time::advance(Duration::from_millis(due_ms - 1 - TRIGGER_MS)).await;
        f.live_tick().await;
        assert_eq!(f.head(), SYNC_HEIGHT, "a millisecond early");

        tokio::time::advance(Duration::from_millis(1)).await;
        f.live_tick().await;
        f.live_tick().await;
        assert_eq!(
            f.head(),
            SYNC_HEIGHT + 1,
            "one block once its timestamp arrives"
        );
        assert_eq!(f.build_calls().last(), Some(&(SYNC_HEIGHT, None)));
    }

    /// No L1 head arrives for the slot whose Sync block is at height 12.
    /// Blocks keep coming on the clock: Live blocks from the pool, and the
    /// empty block at height 12. The next slot's trigger closes the range
    /// 7..=18 with one Sync block.
    #[tokio::test(start_paused = true)]
    async fn blocks_continue_through_a_missed_l1_slot_empty_at_its_sync_height() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.composer.prebuild.lock().unwrap() = Prebuild::Child;
        f.sync_slot(SYNC_TS).await;
        assert_eq!(f.head(), SYNC_HEIGHT);

        // Ticks at GENESIS_TS + 8 ..= GENESIS_TS + 28: the Sync block at 6 is
        // ahead of the clock until GENESIS_TS + 14.
        for _ in 0..11 {
            tokio::time::advance(Duration::from_secs(2)).await;
            f.live_tick().await;
        }
        assert_eq!(f.head(), 14);

        // The L1 block at GENESIS_TS + 24 arms the trigger at GENESIS_TS + 30
        // for the Sync block at height 18.
        tokio::time::advance(Duration::from_secs(2)).await;
        let l1_head = L1BlockRef {
            number: 502,
            hash: B256::repeat_byte(0x52),
            timestamp: GENESIS_TS + 24,
        };
        f.sequencer
            .advance(SlotEvent::SyncSlot {
                block_height: 18,
                timestamp: GENESIS_TS + 36,
                l1_head,
            })
            .await
            .unwrap();
        assert_eq!(f.head(), 18);

        let composed: Vec<_> = f
            .compose_calls()
            .iter()
            .map(|call| (call.parent, call.timestamp, call.l1_parent, call.mode))
            .collect();
        assert_eq!(
            composed,
            vec![
                (5, SYNC_TS, L1_HEAD, SyncSlotMode::Steady),
                (11, GENESIS_TS + 24, L1_HEAD, SyncSlotMode::Empty),
                (17, GENESIS_TS + 36, l1_head, SyncSlotMode::Steady),
            ]
        );
        // Every other block comes from the builder, which takes pool txs.
        let built: Vec<u64> = f.build_calls().iter().map(|(parent, _)| *parent).collect();
        assert_eq!(built, [0, 1, 2, 3, 4, 6, 7, 8, 9, 10, 12, 13, 14, 15, 16]);
    }

    /// Ticks build nothing while a batch awaits its verdict. The first tick
    /// after it builds every block that came due, the empty block on the
    /// Sync height 12 among them, and none ahead of the clock.
    #[tokio::test(start_paused = true)]
    async fn live_tick_after_the_verdict_builds_every_overdue_block() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.composer.prebuild.lock().unwrap() = Prebuild::Child;
        f.sync_slot(SYNC_TS).await;
        *f.composer.awaits_l1_verdict.lock().unwrap() = true;
        // At GENESIS_TS + 25 the children 7..=12 are due, 13 is not.
        tokio::time::advance(Duration::from_secs(19)).await;
        f.live_tick().await;
        assert_eq!(f.head(), SYNC_HEIGHT);

        *f.composer.awaits_l1_verdict.lock().unwrap() = false;
        f.live_tick().await;
        assert_eq!(f.head(), 12);
        let last = *f.compose_calls().last().unwrap();
        assert_eq!(
            (last.parent, last.timestamp, last.mode),
            (11, GENESIS_TS + 24, SyncSlotMode::Empty)
        );
        let built: Vec<u64> = f.build_calls().iter().map(|(parent, _)| *parent).collect();
        assert_eq!(built, [0, 1, 2, 3, 4, 6, 7, 8, 9, 10]);
    }

    /// A tick returns after a block when another event waits. With a tick
    /// queued behind it, the tick at GENESIS_TS + 25 builds height 7 alone;
    /// with the queue empty, the next tick builds the rest of 7..=12.
    #[tokio::test(start_paused = true)]
    async fn live_tick_yields_to_a_waiting_event_and_the_next_tick_builds_on() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.composer.prebuild.lock().unwrap() = Prebuild::Child;
        f.sync_slot(SYNC_TS).await;
        tokio::time::advance(Duration::from_secs(19)).await;
        f.schedule_tx.try_send(SlotEvent::LiveTick).unwrap();
        f.live_tick().await;
        assert_eq!(
            f.head(),
            SYNC_HEIGHT + 1,
            "one block, then the waiting event"
        );

        let queued = f.sequencer.schedule_rx.recv().await.unwrap();
        f.sequencer.advance(queued).await.unwrap();
        assert_eq!(f.head(), 12);
        let built: Vec<u64> = f.build_calls().iter().map(|(parent, _)| *parent).collect();
        assert_eq!(built, [0, 1, 2, 3, 4, 6, 7, 8, 9, 10]);
    }

    /// The speculative depth stops a tick mid-way: cursor 4, depth 5, so of
    /// the overdue 7..=12 it builds up to height 9.
    #[tokio::test(start_paused = true)]
    async fn speculative_cap_stops_a_live_tick_midway() {
        let mut f = Fixture::new(TRIGGER_MS, 5, l1_head_at(4));
        *f.composer.prebuild.lock().unwrap() = Prebuild::Child;
        f.sync_slot(SYNC_TS).await;
        assert_eq!(f.head(), SYNC_HEIGHT);
        tokio::time::advance(Duration::from_secs(19)).await;
        f.live_tick().await;
        assert_eq!(f.head(), 9);
    }

    #[tokio::test(start_paused = true)]
    async fn sync_trigger_builds_while_a_batch_awaits_its_l1_verdict() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        *f.composer.awaits_l1_verdict.lock().unwrap() = true;
        f.sync_slot(SYNC_TS).await;
        assert_eq!(f.head(), SYNC_HEIGHT);
    }

    /// The Batcher gives no empty block for the Sync height 12: the tick
    /// builds nothing there, not a block from the pool.
    #[tokio::test(start_paused = true)]
    async fn live_tick_builds_nothing_on_a_sync_height_without_an_empty_block() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        f.sync_slot(SYNC_TS).await;
        // At GENESIS_TS + 24 the children 7..=12 are due.
        tokio::time::advance(Duration::from_secs(18)).await;
        f.live_tick().await;
        assert_eq!(f.head(), 11);
        let composed: Vec<_> = f
            .compose_calls()
            .iter()
            .map(|call| (call.parent, call.mode))
            .collect();
        assert_eq!(
            composed,
            [(5, SyncSlotMode::Steady), (11, SyncSlotMode::Empty)],
            "the tick stops at the Sync height"
        );
        assert!(f.build_calls().iter().all(|(parent, _)| *parent < 11));
    }
    /// A head write of a block, or the write of a run up to a block.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Written {
        Head(u64),
        Run(u64),
    }
    use Written::{Head, Run};

    /// Records each journaled head; delivery and checkpoint are not reached.
    struct RecordingJournal {
        conductor: eez_conductor::Conductor,
        writes: Mutex<Vec<Written>>,
        composer: Arc<RecordingComposer>,
        /// The compose calls made before each write.
        composed: Mutex<Vec<usize>>,
    }

    impl RecordingJournal {
        fn writes(&self) -> Vec<Written> {
            self.writes.lock().unwrap().clone()
        }

        fn record(&self, written: Written) {
            self.writes.lock().unwrap().push(written);
            let composed = self.composer.calls.lock().unwrap().len();
            self.composed.lock().unwrap().push(composed);
        }
    }

    #[async_trait]
    impl crate::block_committer::PayloadJournal<EthEngineTypes> for RecordingJournal {
        fn authority(&self) -> Arc<dyn crate::block_committer::Authority> {
            Arc::new(self.conductor.clone())
        }
        async fn commit(
            &self,
            _: eez_conductor::state::Session,
            _: &ExecutionData,
            header: &SealedHeader,
        ) -> DriverResult<()> {
            self.record(Head(header.number));
            Ok(())
        }
        async fn commit_run(
            &self,
            _: eez_conductor::state::Session,
            _: &ExecutionData,
            header: &SealedHeader,
        ) -> DriverResult<()> {
            self.record(Run(header.number));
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
            writes: Mutex::default(),
            composer: f.composer.clone(),
            composed: Mutex::default(),
        });
        f.sequencer
            .committer
            .install_journal(journal.clone())
            .unwrap();
        (cluster, journal)
    }

    /// With replication the Live blocks come from tickets and the sequencer
    /// builds the Future blocks itself. The last Live block and the Future
    /// blocks are one run, written before the Sync ticket; an earlier Live
    /// block is written alone.
    #[tokio::test]
    async fn replicated_leader_writes_its_future_blocks_before_the_sync_ticket() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        let (cluster, journal) = journaled(&f, "future-blocks-run").await;
        f.sync_slot(SYNC_TS).await;

        assert_eq!(f.head(), SYNC_HEIGHT);
        // Live block 3 has no write of its own: the run's carries it.
        assert_eq!(journal.writes(), vec![Head(1), Head(2), Run(5), Head(6)]);
        // The Sync block's compose call comes after the run's write.
        assert_eq!(*journal.composed.lock().unwrap(), vec![0, 0, 0, 1]);
        assert_eq!(f.local_build_calls(), vec![3, 4]);
        let tickets: Vec<u64> = f.build_calls().iter().map(|(parent, _)| *parent).collect();
        assert_eq!(tickets, vec![0, 1, 2, 5], "no Future ticket");
        cluster.shutdown().await;
    }

    /// With replication and no Future block in the timing, each Live block is
    /// written alone, the last one before the Sync ticket.
    #[tokio::test]
    async fn replicated_leader_without_future_blocks_writes_each_live_block_alone() {
        let mut f = Fixture::new(
            TRIGGER_MS,
            DEFAULT_MAX_SPECULATIVE_DEPTH,
            L1CanonicalHead::default(),
        );
        // Proof 1000 and slack 500: no Future block, five Live blocks.
        f.sequencer.timing = RollupTiming::new(12_000, 2_000, 1_000, 500);
        assert_eq!(f.sequencer.timing.future_count(), 0);
        let (cluster, journal) = journaled(&f, "no-future-blocks").await;
        f.sync_slot(SYNC_TS).await;

        assert_eq!(f.head(), SYNC_HEIGHT);
        assert_eq!(
            journal.writes(),
            (1..=SYNC_HEIGHT).map(Head).collect::<Vec<_>>()
        );
        // The Sync block's compose call comes after the last Live block's write.
        assert_eq!(*journal.composed.lock().unwrap(), vec![0, 0, 0, 0, 0, 1]);
        assert!(f.local_build_calls().is_empty());
        let tickets: Vec<u64> = f.build_calls().iter().map(|(parent, _)| *parent).collect();
        assert_eq!(tickets, vec![0, 1, 2, 3, 4, 5]);
        cluster.shutdown().await;
    }

    /// The speculative cap holds the last Future block and the Sync block; the
    /// run as it stands, the last Live block and the first Future block, is
    /// written anyway.
    #[tokio::test]
    async fn trigger_cut_short_writes_its_run() {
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
        let (cluster, journal) = journaled(&f, "trigger-cut-short").await;
        f.sync_slot(SYNC_TS).await;

        assert_eq!(f.head(), 4);
        assert_eq!(journal.writes(), vec![Head(1), Head(2), Run(4)]);
        cluster.shutdown().await;
    }

    /// A catch-up asks no composer. It writes its Live run before a block
    /// would take it past a bound, by count or by bytes, then at the run's
    /// end, before the Sync block's own write.
    #[tokio::test]
    async fn long_catchup_journals_at_each_run_cut() {
        // The extra data of each built block, the Sync height and the writes.
        let rows = [
            // 71 Live blocks: the 65th starts a second run, then the Live tail.
            (0, 72, vec![Run(64), Run(71), Head(72)]),
            // About 3 MB of JSON a block: a third block would take a run past
            // MAX_RUN_BYTES, so each run holds two.
            (
                1_500_000,
                12,
                vec![Run(2), Run(4), Run(6), Run(8), Run(10), Run(11), Head(12)],
            ),
            // About 9 MB of JSON a block, past MAX_RUN_BYTES: each block is a
            // run of its own.
            (4_500_000, 12, (1..=11).map(Run).chain([Head(12)]).collect()),
        ];
        for (row, (padding, height, writes)) in rows.into_iter().enumerate() {
            let mut f = Fixture::new(
                TRIGGER_MS,
                DEFAULT_MAX_SPECULATIVE_DEPTH,
                L1CanonicalHead::default(),
            );
            f.engine.pad_built_blocks(padding);
            let (cluster, journal) = journaled(&f, &format!("catchup-cuts-{row}")).await;
            f.sequencer
                .advance(SlotEvent::SyncSlot {
                    block_height: height,
                    timestamp: GENESIS_TS + 2 * height,
                    l1_head: L1_HEAD,
                })
                .await
                .unwrap();

            assert_eq!(f.head(), height, "row {row}");
            assert_eq!(journal.writes(), writes, "row {row}");
            // The sequencer builds every block itself, the Sync block included.
            assert!(
                f.build_calls().is_empty(),
                "row {row}: {:?}",
                f.build_calls()
            );
            assert_eq!(
                f.local_build_calls(),
                (0..height).collect::<Vec<_>>(),
                "row {row}"
            );
            cluster.shutdown().await;
        }
    }
}
