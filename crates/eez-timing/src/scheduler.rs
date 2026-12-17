//! Slot kinds, trigger events, and the sans-IO core of the L1-anchored
//! scheduler.
//!
//! [`SlotKind`] is the per-block label (Live / Future / Sync) attached
//! at production time for logging + dashboards.
//!
//! [`SlotEvent`] is the trigger event sent into the Sequencer's
//! `mpsc::Receiver<SlotEvent>`.
//!
//! [`SlotScheduler`] decides when each event is due. It does no I/O and
//! reads no clock: the caller feeds it L1 heads and the current time, and
//! owns the sleeping and sending (`eez_driver::spawn_l1_anchored`).

use std::time::Duration;

use alloy_primitives::B256;

use crate::timing::RollupTiming;

/// An L1 block, named by its hash with its number and timestamp alongside.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct L1BlockRef {
    pub number: u64,
    pub hash: B256,
    pub timestamp: u64,
}

/// Classification of the slot a single block is being produced for.
///
/// Logged on every commit so dashboards can show the Live / Future /
/// Sync mix per slot. Distinct from [`SlotEvent`] — that's a *trigger*
/// (one per sync slot or one per interval tick), whereas `SlotKind`
/// labels each individual block produced inside a trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlotKind {
    /// Normal block at current wall-clock cadence.
    Live,
    /// Proof-window padding block — timestamp is in the future
    /// relative to wall-clock at production time; reth accepts as
    /// long as timestamps strictly increase.
    Future,
    /// Sync block — last block of a sync slot, where cross-chain
    /// system txs and the matching `ExecutionEntries` land. Timestamp
    /// matches the L1 block that will carry the corresponding
    /// `postBatch`.
    Sync,
}

impl core::fmt::Display for SlotKind {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Live => f.write_str("live"),
            Self::Future => f.write_str("future"),
            Self::Sync => f.write_str("sync"),
        }
    }
}

/// Trigger event from a spawner telling the Sequencer when to act.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SlotEvent {
    /// L1-anchored: produce the rest of a sync slot. Sequencer reads
    /// current head and
    /// [`RollupTiming::per_trigger_composition`](crate::RollupTiming::per_trigger_composition)
    /// to decide the Live / Future / Sync block count for this trigger.
    SyncSlot {
        /// L2 block height the Sync block will land at.
        block_height: u64,
        /// Wall-clock unix timestamp the Sync block will advertise.
        /// = `L1.timestamp_of_anchor + L1_block_time`.
        timestamp: u64,
        /// L1 head this slot is anchored to; the postBatch targets its
        /// child in steady state.
        l1_head: L1BlockRef,
    },
    /// An instant of the L2 block grid has come: commit the head's child if
    /// its timestamp is not after the wall clock, a Live block or, on a Sync
    /// height no trigger made, the empty block.
    LiveTick,
}

/// A Sync-slot trigger armed by an L1 head, waiting for its
/// proof-window-open instant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SyncSlotTrigger {
    /// Unix millisecond at which to fire:
    /// `(L1.timestamp + proof_window_open)·1000`.
    pub trigger_at_ms: u64,
    /// L2 block height the Sync block will land at.
    pub block_height: u64,
    /// Unix timestamp the Sync block will advertise.
    pub timestamp: u64,
    /// The anchoring L1 head; carried into [`SlotEvent::SyncSlot`].
    pub l1_head: L1BlockRef,
}

impl SyncSlotTrigger {
    /// The [`SlotEvent::SyncSlot`] this trigger sends when it fires.
    #[must_use]
    pub const fn event(&self) -> SlotEvent {
        SlotEvent::SyncSlot {
            block_height: self.block_height,
            timestamp: self.timestamp,
            l1_head: self.l1_head,
        }
    }
}

/// Sans-IO core of the L1-anchored scheduler.
///
/// Each L1 head arms one Sync-slot trigger at `L1.timestamp +
/// proof_window_open`, for the Sync block at `L1.timestamp + L1_block_time`.
/// A newer head supersedes a trigger that has not fired. Live ticks fall on
/// the L2 block grid, every whole L2 block time from the L2 genesis
/// timestamp, and are withheld until the first trigger fires. A grid
/// instant by which the armed trigger is due gets no tick: the trigger makes
/// that Live block.
#[derive(Debug, Clone)]
pub struct SlotScheduler {
    timing: RollupTiming,
    l2_genesis_timestamp: u64,
    /// Whether a trigger has fired; no Live tick before the first.
    trigger_fired: bool,
    /// Armed trigger; `None` between a fire and the next head.
    pending: Option<SyncSlotTrigger>,
    /// Unix millisecond of the next Live tick, a grid instant.
    next_live_tick_ms: u64,
}

impl SlotScheduler {
    /// A scheduler with nothing armed and no trigger fired.
    #[must_use]
    pub fn new(timing: RollupTiming, l2_genesis_timestamp: u64, now_ms: u64) -> Self {
        let mut scheduler = Self {
            timing,
            l2_genesis_timestamp,
            trigger_fired: false,
            pending: None,
            next_live_tick_ms: 0,
        };
        scheduler.next_live_tick_ms = scheduler.grid_instant_after(now_ms);
        scheduler
    }

    /// Arm the trigger for the L1 head `head`.
    /// Returns the armed trigger it supersedes, if one had not fired.
    ///
    /// The Sync height is `(head.timestamp + L1_block_time − genesis) / L2_block_time`,
    /// the same on every node with the same genesis.
    pub fn on_l1_head(&mut self, head: L1BlockRef) -> Option<SyncSlotTrigger> {
        let timestamp = head.timestamp;
        let trigger_at_ms = timestamp
            .saturating_add(self.timing.proof_window_open().as_secs())
            .saturating_mul(1_000);
        let sync_slot_timestamp = timestamp.saturating_add(self.timing.l1_block_time().as_secs());
        let block_height = sync_slot_timestamp.saturating_sub(self.l2_genesis_timestamp)
            / self.timing.l2_block_time().as_secs();
        self.pending.replace(SyncSlotTrigger {
            trigger_at_ms,
            block_height,
            timestamp: sync_slot_timestamp,
            l1_head: head,
        })
    }

    /// The armed trigger, if any.
    #[must_use]
    pub const fn pending(&self) -> Option<SyncSlotTrigger> {
        self.pending
    }

    /// Time left until the armed trigger is due at unix `now_ms`; zero once
    /// it is due, `None` when nothing is armed.
    #[must_use]
    pub fn wait(&self, now_ms: u64) -> Option<Duration> {
        self.pending
            .map(|p| Duration::from_millis(p.trigger_at_ms.saturating_sub(now_ms)))
    }

    /// Disarm and return the armed trigger. The caller sends its
    /// [`SyncSlotTrigger::event`]. The trigger makes the Live block of its
    /// own instant, so the next Live tick is the first grid instant after it.
    pub fn fire(&mut self) -> Option<SyncSlotTrigger> {
        let fired = self.pending.take()?;
        self.trigger_fired = true;
        self.next_live_tick_ms = self
            .next_live_tick_ms
            .max(self.grid_instant_after(fired.trigger_at_ms));
        Some(fired)
    }

    /// Time left until the next Live tick at unix `now_ms`; zero once it is
    /// due.
    #[must_use]
    pub fn live_tick_wait(&self, now_ms: u64) -> Duration {
        Duration::from_millis(self.next_live_tick_ms.saturating_sub(now_ms))
    }

    /// Whether to send a [`SlotEvent::LiveTick`] at unix `now_ms`. A due
    /// tick is taken for the latest grid instant at or before `now_ms`, so a
    /// late call takes one tick, not one per missed instant, and the next
    /// tick is the first grid instant after `now_ms`. False when no tick is
    /// due, before the first trigger fires, or when the armed trigger is due
    /// at or before that grid instant: the trigger makes its Live block.
    pub fn take_live_tick(&mut self, now_ms: u64) -> bool {
        if now_ms < self.next_live_tick_ms {
            return false;
        }
        self.next_live_tick_ms = self.grid_instant_after(now_ms);
        let tick_ms = self.next_live_tick_ms.saturating_sub(self.l2_block_ms());
        let trigger_due = self.pending.is_some_and(|p| p.trigger_at_ms <= tick_ms);
        self.trigger_fired && !trigger_due
    }

    /// The first grid instant after unix `after_ms`: a whole number of L2
    /// block times from the L2 genesis timestamp, genesis itself when
    /// `after_ms` is before it.
    fn grid_instant_after(&self, after_ms: u64) -> u64 {
        let genesis_ms = self.l2_genesis_timestamp.saturating_mul(1_000);
        if after_ms < genesis_ms {
            return genesis_ms;
        }
        let block_ms = self.l2_block_ms();
        let blocks = (after_ms - genesis_ms) / block_ms + 1;
        genesis_ms.saturating_add(blocks.saturating_mul(block_ms))
    }

    /// The L2 block time in milliseconds, a whole number of seconds.
    fn l2_block_ms(&self) -> u64 {
        self.timing.l2_block_time().as_secs().saturating_mul(1_000)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 12 s L1, 2 s L2, proof 4000, slack 1500: the trigger opens 6 s after the head.
    fn mainnet() -> RollupTiming {
        RollupTiming::new(12_000, 2_000, 4_000, 1_500)
    }

    const GENESIS: u64 = 1_700_000_000;

    /// The L1 head `number` at `timestamp`, its hash made from the number.
    fn head(number: u64, timestamp: u64) -> L1BlockRef {
        L1BlockRef {
            number,
            hash: B256::left_padding_from(&number.to_be_bytes()),
            timestamp,
        }
    }

    #[test]
    fn scheduler_triggers_at_proof_window_open() {
        let mut s = SlotScheduler::new(mainnet(), GENESIS, 0);
        let head_ts = GENESIS + 120;
        assert_eq!(s.on_l1_head(head(42, head_ts)), None);

        let armed = s.pending().unwrap();
        assert_eq!(armed.trigger_at_ms, (head_ts + 6) * 1_000);
        assert_eq!(armed.timestamp, head_ts + 12);
        assert_eq!(armed.block_height, 66);
        assert_eq!(armed.l1_head, head(42, head_ts));

        assert_eq!(s.wait(head_ts * 1_000), Some(Duration::from_secs(6)));
        assert_eq!(
            s.wait(armed.trigger_at_ms - 1),
            Some(Duration::from_millis(1))
        );
        assert_eq!(s.wait(armed.trigger_at_ms), Some(Duration::ZERO));
        assert_eq!(s.wait(armed.trigger_at_ms + 5_000), Some(Duration::ZERO));
    }

    #[test]
    fn newer_head_supersedes_pending_trigger() {
        let mut s = SlotScheduler::new(mainnet(), GENESIS, 0);
        s.on_l1_head(head(1, GENESIS));
        let first = s.pending().unwrap();

        let stale = s.on_l1_head(head(2, GENESIS + 12));
        assert_eq!(stale, Some(first));
        let second = s.pending().unwrap();
        assert_eq!(second.l1_head, head(2, GENESIS + 12));
        assert_eq!(second.block_height, first.block_height + 6);
    }

    /// Unix ms `secs` seconds after the L1 head at `GENESIS + 120`, whose
    /// trigger is due at `at(6)`.
    fn at(secs: u64) -> u64 {
        (GENESIS + 120 + secs) * 1_000
    }

    /// A scheduler started at unix `start` that has fired the trigger of the
    /// L1 head one L1 block before `at(0)`, so Live ticks run.
    fn ticking_from(start: u64) -> SlotScheduler {
        let mut s = SlotScheduler::new(mainnet(), GENESIS, start);
        s.on_l1_head(head(8, GENESIS + 108));
        assert!(s.fire().is_some());
        s
    }

    #[test]
    fn live_ticks_wait_for_first_trigger() {
        let mut s = SlotScheduler::new(mainnet(), GENESIS, at(0) + 300);
        assert_eq!(s.wait(0), None);
        assert_eq!(s.fire(), None);
        // A grid instant before the first trigger has no tick, and it is
        // spent, also once a head has armed one.
        assert!(!s.take_live_tick(at(2)));
        assert_eq!(s.live_tick_wait(at(2)), Duration::from_secs(2));
        s.on_l1_head(head(7, GENESIS + 120));
        assert!(!s.take_live_tick(at(4)));

        assert!(s.fire().is_some());
        assert!(s.take_live_tick(at(8)));
    }

    #[test]
    fn live_ticks_fall_on_the_grid_and_skip_the_trigger_instant() {
        // Whatever the start, ticks land on grid instants. The trigger makes
        // the Live block of its own instant, whichever the caller handles
        // first at that instant.
        for (start, tick_first) in [
            (at(0), true),
            (at(0) + 1, false),
            (at(1) + 999, true),
            (at(2) - 1, false),
        ] {
            let mut s = ticking_from(start);
            s.on_l1_head(head(9, GENESIS + 120));
            assert_eq!(
                s.live_tick_wait(start),
                Duration::from_millis(at(2) - start)
            );
            assert!(!s.take_live_tick(at(2) - 1), "not due yet");
            assert!(s.take_live_tick(at(2)));
            assert!(!s.take_live_tick(at(2)), "one tick per instant");
            assert!(s.take_live_tick(at(4)));
            if tick_first {
                assert!(!s.take_live_tick(at(6)));
                assert!(s.fire().is_some());
            } else {
                assert!(s.fire().is_some());
                assert!(!s.take_live_tick(at(6)));
            }
            assert_eq!(s.live_tick_wait(at(6)), Duration::from_secs(2));
            assert!(s.take_live_tick(at(8)));
        }
    }

    #[test]
    fn a_late_call_takes_one_tick_then_the_next_grid_instant() {
        let mut s = ticking_from(at(0));
        s.on_l1_head(head(9, GENESIS + 120));
        // The instants at +2 s and +4 s passed unhandled: one tick for both.
        assert!(s.take_live_tick(at(5) + 500));
        assert!(!s.take_live_tick(at(5) + 500));
        assert_eq!(s.live_tick_wait(at(5) + 500), Duration::from_millis(500));
        // Past the armed trigger's instant, that instant is the trigger's.
        assert!(!s.take_live_tick(at(7)));
        assert_eq!(s.live_tick_wait(at(7)), Duration::from_secs(1));
    }

    #[test]
    fn fire_clears_the_pending_trigger() {
        let mut s = SlotScheduler::new(mainnet(), GENESIS, 0);
        s.on_l1_head(head(7, GENESIS));
        let fired = s.fire().unwrap();
        assert_eq!(
            fired.event(),
            SlotEvent::SyncSlot {
                block_height: 6,
                timestamp: GENESIS + 12,
                l1_head: head(7, GENESIS),
            }
        );
        assert_eq!(s.pending(), None);
        assert_eq!(s.wait(0), None);
        assert_eq!(s.fire(), None);
    }

    #[test]
    fn scheduler_matches_the_closed_form() {
        let timings = [
            mainnet(),
            RollupTiming::new(5_000, 1_000, 200, 1_700),
            RollupTiming::new(4_000, 2_000, 1_500, 100),
            RollupTiming::new(12_000, 2_000, 200, 1_500),
        ];
        // xorshift64: a fixed seed keeps the sample reproducible.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for i in 0..1_000_u64 {
            let timing = timings[(i % 4) as usize];
            let genesis = next(2_000_000_000);
            // Mostly after genesis, sometimes before it (the height saturates at 0).
            let head_ts = (genesis + next(100_000_000)).saturating_sub(next(50));

            // The closed-form expressions.
            let trigger_at = head_ts + timing.proof_window_open().as_secs();
            let sync_slot_timestamp = head_ts + timing.l1_block_time().as_secs();
            let block_height =
                sync_slot_timestamp.saturating_sub(genesis) / timing.l2_block_time().as_secs();

            let mut s = SlotScheduler::new(timing, genesis, 0);
            s.on_l1_head(head(i, head_ts));
            let armed = s.pending().unwrap();
            assert_eq!(armed.trigger_at_ms, trigger_at.saturating_mul(1_000));
            assert_eq!(armed.timestamp, sync_slot_timestamp);
            assert_eq!(armed.block_height, block_height);
        }
    }
}
