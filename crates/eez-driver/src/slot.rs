//! The L1-anchored spawner and the Sync-slot batcher hook.
//!
//! [`SlotEvent`] (in `eez-timing`) is the trigger event sent into the
//! Sequencer's `mpsc::Receiver<SlotEvent>`. Two variants:
//!
//! - [`SlotEvent::SyncSlot`] — L1-anchored sync-slot trigger. Produced
//!   by [`spawn_l1_anchored`], which subscribes to an
//!   [`eez_l1::L1HeadStream`]
//!   and sleeps until `L1.timestamp + proof_window_open` after each
//!   head — i.e. the wall-clock moment when the prover should start
//!   so the postBatch bundle reaches the relay before the next L1 block.
//! - [`SlotEvent::LiveTick`] — wall-clock tick on the L2 block grid,
//!   produced by [`spawn_l1_anchored`] at each grid instant no trigger is
//!   due at, from the first trigger on. The Sequencer commits every block
//!   whose timestamp is not after the wall clock: a block is built when its
//!   timestamp arrives, whether or not its slot's L1 head has. Each is a
//!   Live block, or the empty block on a Sync height no trigger made.
//!
//! The Sequencer is source-agnostic — it just consumes `SlotEvent`s.
//! Tests inject fake schedules by sending events directly into the
//! channel.

use std::sync::Arc;

use alloy_consensus::Header;
use alloy_primitives::B256;
use alloy_rpc_types_engine::ExecutionData;
use async_trait::async_trait;
use reth_primitives_traits::SealedHeader;
use tokio::sync::{mpsc, oneshot};
use tracing::{Level, event};

use eez_timing::{L1BlockRef, RollupTiming, SharedClock, SlotEvent, SlotScheduler};

/// Pre-built Sync block produced by a [`SyncSlotBatcher`] — ready to
/// commit via [`BlockCommitterHandle::commit_derived`].
///
/// [`BlockCommitterHandle::commit_derived`]: crate::block_committer::BlockCommitterHandle::commit_derived
#[derive(Debug)]
pub struct SyncSlotBlock {
    /// Engine-API payload.
    pub payload: ExecutionData,
    /// Sealed header of the new block (head-mirror update on commit).
    pub header: SealedHeader<Header>,
    /// Sends the block's bundle once the block is committed. `None` when the
    /// block has no bundle.
    pub release: Option<BundleRelease>,
}

/// Releases a Sync block's bundle once the block is committed. Dropping it
/// withholds the bundle.
#[derive(Debug)]
pub struct BundleRelease(oneshot::Sender<Option<B256>>);

impl BundleRelease {
    /// A release and the receiver the bundle's sender waits on. It receives
    /// the committed block's hash, or `None` when reth rejected the block.
    #[must_use]
    pub fn new() -> (Self, oneshot::Receiver<Option<B256>>) {
        let (tx, rx) = oneshot::channel();
        (Self(tx), rx)
    }

    /// The block `hash` is committed, so its bundle may be sent.
    pub fn committed(self, hash: B256) {
        // A sender that is gone has nothing left to send.
        let _ = self.0.send(Some(hash));
    }

    /// Reth rejected the block as invalid, so its bundle is withheld.
    pub fn rejected(self) {
        let _ = self.0.send(None);
    }
}

/// Parent context the Sequencer supplies to a [`SyncSlotBatcher`].
///
/// The full `SealedHeader<Header>` from the Sequencer's synchronous
/// `last_header` mirror — already reflects the just-committed parent,
/// and passing it whole avoids a `sealed_header_by_hash` re-lookup that
/// can race reth's provider-index propagation for the newest block.
#[derive(Debug, Clone)]
pub struct ParentContext {
    /// Sealed header of the parent block — full struct so the composer
    /// hands it to `evm_config.builder_for_next_block` directly.
    pub header: SealedHeader<Header>,
}

/// How a Sync slot is being produced. Gates cross-chain content: only a
/// caught-up [`Steady`](Self::Steady) block can settle its postBatch in the
/// same L1 slot (same timestamp), so [`Catchup`](Self::Catchup) blocks are
/// structural-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SyncSlotMode {
    /// Caught-up, aim-ahead slot — drains the cross-chain pool.
    Steady,
    /// Behind-the-wall-clock catchup — empty Sync block; cross-chain
    /// waits for the next [`Steady`](Self::Steady) slot.
    Catchup,
    /// Deterministic EMPTY block, no emission: a deferred-late slot, or a
    /// Sync height a Live tick reaches before any trigger made it. Unlike the
    /// mempool-fed `commit_one` fallback it keeps grid heights
    /// batch-boundary-eligible.
    Empty,
}

/// Gives the Sequencer the block to commit for each Sync slot.
///
/// [`prepare_sync_slot`](Self::prepare_sync_slot) returns the block with its
/// postBatch already staged behind it: the block's [`BundleRelease`] sends the
/// postBatch once the block commits. A block without a release has no
/// postBatch. `None` is no block: a Sync trigger then builds a plain Sync
/// block from the pool itself, and a Live tick builds nothing.
///
/// The production impl is `eez_composer::Batcher`. It decides what the slot
/// emits, asks its composer for a rich Sync block or builds an empty one
/// itself, and proves and stages the postBatch. The trait lives here, not in
/// `eez-composer`, to avoid a dependency cycle.
#[async_trait]
pub trait SyncSlotBatcher: Send + Sync + 'static {
    /// Prepare the block to commit for this Sync slot. `l1_parent`: the L1
    /// head the slot is anchored to.
    /// `mode` decides what aims at its child: `Steady` composes against
    /// `l1_parent` and pins the postBatch to its child at `timestamp`;
    /// `Catchup` drains nothing, its minimal postBatch takes the next
    /// available block and only a cap-triggered historical chunk aims at the
    /// child; `Empty` aims nothing at it.
    async fn prepare_sync_slot(
        &self,
        rollup_id: u64,
        parent: ParentContext,
        timestamp: u64,
        l1_parent: L1BlockRef,
        mode: SyncSlotMode,
    ) -> Option<SyncSlotBlock>;

    /// Run pending failed-bundle recovery before this tick's commit. May move
    /// the head (reorg + substitution), so callers re-read it. Default: no-op.
    async fn recover_failed(&self, rollup_id: u64) {
        let _ = rollup_id;
    }

    /// Whether a posted batch whose failure or partial settlement would
    /// replace a block of the chain still awaits its verdict. A Live tick
    /// then builds nothing, as its block would go with the one replaced.
    /// Default: `false`.
    fn awaits_l1_verdict(&self, rollup_id: u64) -> bool {
        let _ = rollup_id;
        false
    }
}

/// Cheap clone-able handle for a [`SyncSlotBatcher`].
pub type SyncSlotBatcherHandle = Arc<dyn SyncSlotBatcher>;

/// Spawn the L1-anchored scheduler. Returns the receiver side of the
/// channel.
///
/// A tokio shell over [`SlotScheduler`]. On
/// each L1 head from `source`:
///
/// 1. Compute the deterministic sync-slot block height + timestamp
///    from `(l2_genesis_timestamp, L1.timestamp, L1_block_time,
///    L2_block_time)`. Same formula across all nodes given the same
///    genesis.
/// 2. Arm a trigger for wall-clock `L1.timestamp + proof_window_open`
///    — the moment the prover should start so its result is ready
///    before the next L1 block lands.
/// 3. When the trigger instant passes, send [`SlotEvent::SyncSlot`].
///
/// Between anchor triggers it emits [`SlotEvent::LiveTick`] at each instant
/// of the L2 block grid (whole L2 block times from the L2 genesis
/// timestamp). The wait to the next grid instant is recomputed from `clock`
/// on every pass, and a late wake-up sends one tick and goes on to the next
/// grid instant after now, so ticks never drift or pile up. A grid instant
/// by which the armed trigger is due gets no tick: the trigger makes that
/// Live block. Ticks are suppressed until the first trigger has fired and
/// sent with `try_send`: a full channel means the Sequencer is busy and the
/// tick is dropped, which beats blocking the armed trigger behind queued
/// ticks. A tick builds every block that has come due, so the next tick
/// makes a dropped tick's block.
///
/// With replication, suppress the Live tick within half a block of an
/// armed trigger. Its quorum write would compete with the upcoming Sync
/// burst, which can produce that block itself.
///
/// Every wall-clock read goes through `clock`.
///
/// Exits when the source closes or the receiver is dropped.
#[must_use]
pub fn spawn_l1_anchored(
    mut source: eez_l1::L1HeadStream,
    timing: RollupTiming,
    l2_genesis_timestamp: u64,
    clock: SharedClock,
    replicated: bool,
) -> mpsc::Receiver<SlotEvent> {
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        let mut scheduler = SlotScheduler::new(timing, l2_genesis_timestamp, clock.now_unix_ms());

        loop {
            // Remaining waits for the armed trigger and the next Live tick,
            // recomputed from the clock each iteration so re-creating the
            // sleeps when another select branch wins doesn't stretch the
            // deadlines. The waits are aligned to the millisecond: a
            // whole-second sleep wakes ~0.8s late and eats the send-lead
            // before the slot. The trigger's is `None` while disarmed — the
            // branch is disabled.
            let now_ms = clock.now_unix_ms();
            let trigger_wait = scheduler.wait(now_ms);
            let tick_wait = scheduler.live_tick_wait(now_ms);

            tokio::select! {
                maybe_head = source.next_head() => {
                    let Some(head) = maybe_head else {
                        event!(
                            name: "eez.slot.l1_anchored.source_closed",
                            Level::ERROR,
                            "L1 head source closed; L1-anchored scheduler exiting",
                        );
                        return;
                    };

                    let stale = scheduler.on_l1_head(L1BlockRef {
                        number: head.block_number,
                        hash: B256::from(head.block_hash),
                        timestamp: head.timestamp,
                    });
                    if let (Some(stale), Some(armed)) = (stale, scheduler.pending()) {
                        // Only reachable when heads arrive faster than
                        // proof_window_open apart — a watcher catch-up
                        // burst. The newest anchor wins; its Sync block
                        // closes the range over the skipped slot.
                        event!(
                            name: "eez.slot.l1_anchored.trigger_superseded",
                            Level::WARN,
                            stale_block_height = stale.block_height,
                            block_height = armed.block_height,
                            l1_head = head.block_number,
                            "L1 head arrived before armed sync-slot trigger fired; superseding with newest anchor",
                        );
                    }
                }
                () = tokio::time::sleep(trigger_wait.unwrap_or_default()), if trigger_wait.is_some() => {
                    let fired = scheduler
                        .fire()
                        .expect("branch enabled only while a trigger is armed");
                    event!(
                        name: "eez.slot.l1_anchored.trigger",
                        Level::DEBUG,
                        l1_head = fired.l1_head.number,
                        l1_head_hash = %fired.l1_head.hash,
                        l1_timestamp = fired.l1_head.timestamp,
                        sync_slot_timestamp = fired.timestamp,
                        block_height = fired.block_height,
                        "sync-slot trigger firing",
                    );
                    if tx.send(fired.event()).await.is_err() {
                        return; // Sequencer dropped the receiver; exit cleanly.
                    }
                }
                () = tokio::time::sleep(tick_wait) => {
                    // No tick when none is due yet, before the first
                    // trigger, or when the due trigger makes this instant's
                    // Live block.
                    let now_ms = clock.now_unix_ms();
                    if !scheduler.take_live_tick(now_ms) {
                        continue;
                    }
                    // Use the time at wakeup. The wait computed before select
                    // may have included an entire Live interval.
                    if replicated && scheduler.wait(now_ms)
                        .is_some_and(|left| left < timing.l2_block_time()/2) {
                        continue;
                    }
                    match tx.try_send(SlotEvent::LiveTick) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            // Sequencer is mid-burst; the next tick builds
                            // the block this one would have.
                            event!(
                                name: "eez.slot.l1_anchored.live_tick_skipped",
                                Level::DEBUG,
                                "schedule channel full; skipping live tick",
                            );
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            return; // Sequencer dropped the receiver; exit cleanly.
                        }
                    }
                }
            }
        }
    });
    rx
}

#[cfg(test)]
mod tests {
    use eez_l1::{L1Event, L1HeadStream};
    use eez_timing::{Clock, TokioClock};
    use tokio::sync::broadcast;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn spawn_l1_anchored_sends_each_event_on_time() {
        // 12 s L1, 2 s L2, proof 4000, slack 1500: the trigger opens 6 s after the head.
        let timing = RollupTiming::new(12_000, 2_000, 4_000, 1_500);
        let genesis_ts = 1_700_000_000;
        let head_ts = genesis_ts + 120;
        let head_ms = head_ts * 1_000;
        let head_hash = B256::repeat_byte(0x09);
        // The Sync trigger names the L1 head it was armed from by hash.
        let sync = SlotEvent::SyncSlot {
            block_height: (head_ts + 12 - genesis_ts) / 2,
            timestamp: head_ts + 12,
            l1_head: L1BlockRef {
                number: 9,
                hash: head_hash,
                timestamp: head_ts,
            },
        };
        let tick = SlotEvent::LiveTick;
        // Started half a second after the head: no Live tick before the
        // trigger, then ticks on the 2 s grid.
        let clock = Arc::new(TokioClock::starting_at(head_ms + 500));
        let (l1_tx, l1_rx) = broadcast::channel(4);
        let mut rx = spawn_l1_anchored(
            L1HeadStream::from_receiver(l1_rx),
            timing,
            genesis_ts,
            clock.clone(),
            false,
        );
        l1_tx
            .send(L1Event::NewHead {
                block_number: 9,
                block_hash: head_hash,
                timestamp: head_ts,
            })
            .unwrap();

        let mut seen = Vec::new();
        for _ in 0..3 {
            let event = rx.recv().await.unwrap();
            seen.push((clock.now_unix_ms() - head_ms, event));
        }
        assert_eq!(seen, [(6_000, sync), (8_000, tick), (10_000, tick)]);
    }

    #[tokio::test(start_paused = true)]
    async fn only_replicated_ticks_inside_the_guard_wait_for_sync() {
        // 3 s L2 blocks and L1 heads 1 s past the L2 grid: each trigger fires
        // 6 s after its head, 1 s after a grid instant, less than half a
        // block. Ordinary nodes keep every tick.
        let timing = RollupTiming::new(12_000, 3_000, 4_000, 1_500);
        let genesis = 1_700_000_000;
        let anchor = genesis + 121;
        for (replicated, second_slot) in [
            (false, vec![14_000, 17_000, 18_000]),
            (true, vec![14_000, 18_000]),
        ] {
            let clock = Arc::new(TokioClock::starting_at(anchor * 1_000 + 500));
            let (tx, events) = broadcast::channel(4);
            let mut rx = spawn_l1_anchored(
                L1HeadStream::from_receiver(events),
                timing,
                genesis,
                clock.clone(),
                replicated,
            );
            for (number, sent_at, expected) in [
                (9, 500, vec![6_000, 8_000, 11_000]),
                (10, 12_000, second_slot),
            ] {
                let now = clock.now_unix_ms() - anchor * 1_000;
                tokio::time::sleep(std::time::Duration::from_millis(sent_at - now)).await;
                tx.send(L1Event::NewHead {
                    block_number: number,
                    block_hash: B256::ZERO,
                    timestamp: anchor + sent_at / 1_000,
                })
                .unwrap();
                for when in expected {
                    let event = rx.recv().await.unwrap();
                    assert_eq!(
                        clock.now_unix_ms() - anchor * 1_000,
                        when,
                        "replicated={replicated}"
                    );
                    assert_eq!(
                        matches!(event, SlotEvent::SyncSlot { .. }),
                        when % 12_000 == 6_000
                    );
                }
            }
        }
    }
}
