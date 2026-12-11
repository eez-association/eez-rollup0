//! Deadlines for a Sync slot, as pure functions of the time: the lateness
//! check, the proof-start cutoff, the Sync block's compose deadline and the
//! share of the time to it each block before the Sync block may wait.

use std::time::Duration;

use crate::clock::millis;
use crate::timing::RollupTiming;

/// The time kept between the deadline of a Sync block's composition and the
/// proof-start cutoff, to import the block and re-execute it before proving
/// starts.
pub const SYNC_PREPARE_MARGIN: Duration = Duration::from_millis(200);

/// How many blocks the Sync block counts for in [`block_time_share`]:
/// composing it takes longer than building a block.
const SYNC_BLOCK_SHARES: u64 = 2;

/// True if a bundle for the Sync block at `sync_ts` (unix seconds) cannot
/// reach the relay by `sync_ts·1000 − slack` when the trigger runs at
/// `now_ms`. The proof is ready at `now_ms + proof`.
#[must_use]
pub fn misses_l1_slot(timing: RollupTiming, now_ms: u64, sync_ts: u64) -> bool {
    let ready_ms = now_ms.saturating_add(millis(timing.proof_time()));
    let deadline_ms = sync_ts
        .saturating_mul(1_000)
        .saturating_sub(millis(timing.submission_slack()));
    ready_ms > deadline_ms
}

/// Latest unix millisecond at which a full proof for a bundle pinned to
/// `timestamp` (unix seconds) may start: `timestamp·1000 − slack − proof`.
#[must_use]
pub fn proof_start_cutoff_ms(timing: RollupTiming, timestamp: u64) -> u64 {
    timestamp
        .saturating_mul(1_000)
        .saturating_sub(millis(timing.submission_slack()))
        .saturating_sub(millis(timing.proof_time()))
}

/// The unix millisecond by which the Sync block at `sync_ts` (unix seconds) is
/// composed: [`SYNC_PREPARE_MARGIN`] before its proof-start cutoff.
#[must_use]
pub fn sync_compose_deadline_ms(timing: RollupTiming, sync_ts: u64) -> u64 {
    proof_start_cutoff_ms(timing, sync_ts).saturating_sub(millis(SYNC_PREPARE_MARGIN))
}

/// The time one block may wait for composers' answers at `now_ms` when
/// `blocks`, this one included, are still to make before the Sync block at
/// `sync_ts`: the time left to [`sync_compose_deadline_ms`], zero once that
/// has passed, divided by `blocks` plus the Sync block's [`SYNC_BLOCK_SHARES`],
/// in whole milliseconds, zero included. `None` once `now_ms` is past the
/// proof-start cutoff: the slot then posts nothing this block could delay.
#[must_use]
pub fn block_time_share(
    timing: RollupTiming,
    now_ms: u64,
    sync_ts: u64,
    blocks: u64,
) -> Option<Duration> {
    if now_ms > proof_start_cutoff_ms(timing, sync_ts) {
        return None;
    }
    let left_ms = sync_compose_deadline_ms(timing, sync_ts).saturating_sub(now_ms);
    let share_ms = left_ms / blocks.saturating_add(SYNC_BLOCK_SHARES);
    Some(Duration::from_millis(share_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SYNC_TS: u64 = 1_700_000_012;

    #[test]
    fn one_ms_late_misses_the_slot() {
        // proof 4000, slack 1500: the deadline is SYNC_TS·1000 − 1500.
        let t = RollupTiming::new(12_000, 2_000, 4_000, 1_500);
        let last_on_time = SYNC_TS * 1_000 - 1_500 - 4_000;
        assert!(!misses_l1_slot(t, last_on_time, SYNC_TS));
        assert!(misses_l1_slot(t, last_on_time + 1, SYNC_TS));
    }

    #[test]
    fn cutoff_is_the_last_on_time_start() {
        let t = RollupTiming::new(12_000, 2_000, 4_000, 1_500);
        let cutoff = proof_start_cutoff_ms(t, SYNC_TS);
        assert_eq!(cutoff, SYNC_TS * 1_000 - 1_500 - 4_000);
        // The cutoff is the last start the lateness check accepts.
        assert!(!misses_l1_slot(t, cutoff, SYNC_TS));
        assert!(misses_l1_slot(t, cutoff + 1, SYNC_TS));
    }

    #[test]
    fn blocks_share_the_time_left_to_the_compose_deadline() {
        let t = RollupTiming::new(12_000, 2_000, 4_000, 1_500);
        let cutoff = proof_start_cutoff_ms(t, SYNC_TS);
        let share = |now_ms| block_time_share(t, now_ms, SYNC_TS, 3);
        // 1200 ms to the cutoff, 1000 ms to the compose deadline: three
        // blocks and the Sync block's two shares.
        assert_eq!(share(cutoff - 1_200), Some(Duration::from_millis(200)));
        // From the compose deadline to the cutoff, which the lateness check
        // still calls on time, no time is left; past the cutoff, no share.
        assert_eq!(share(cutoff - 100), Some(Duration::ZERO));
        assert_eq!(share(cutoff), Some(Duration::ZERO));
        assert_eq!(share(cutoff + 1), None);
    }
}
