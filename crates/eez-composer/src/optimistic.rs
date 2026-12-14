//! Per-rollup ledger of cross-chain txs whose Sync block committed to L2
//! *before* their L1 bundle settled.
//!
//! Optimistic composition commits the rich Sync block immediately and
//! observes the L1 bundle in the background; between commit and
//! settlement the drained user txs' records live here, keyed by Sync-block
//! L2 height. Their bodies stay with the composer
//! ([`InFlightBatches`](crate::InFlightBatches)), which carries out what
//! recovery decides for each. Three resolution paths:
//!
//! - **Settled**: retained until L1 finality so a reorg can still
//!   recover the txs ([`OptimisticallyIncluded::take_rolled_out`]); at
//!   finality the composer audits the postBatch receipt before dropping
//!   ([`OptimisticallyIncluded::take_finalized`]) — a missed-reorg
//!   backstop (invariant 7).
//! - **Failed**: the observer only marks it
//!   ([`OptimisticallyIncluded::mark_failed`]); recovery (commit an empty
//!   sibling over the block, re-push unburned txs) runs at the next slot
//!   event, serialized against the Sequencer and Deriver to close the TOCTOU
//!   ([`OptimisticallyIncluded::failed_for_recovery`]).
//! - **Cursor-confirmed**: the Deriver's cursor passing the Sync height
//!   proves settlement independently of the observer
//!   ([`OptimisticallyIncluded::resolve_below_cursor`]); the
//!   one-in-flight gate ([`OptimisticallyIncluded::blocking_height`])
//!   holds emission until then.
//!
//! Keyed by L2 heights; the L1⇄L2 map is the Deriver-owned
//! `L1CanonicalHead` batch index.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Mutex;

use alloy_primitives::TxHash;
use reth_primitives_traits::SealedHeader;

use crate::disposition::BatchTx;

/// Which retry budget a failed bundle consumes during rollback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum AttemptCharge {
    /// Re-queue without charging either counter.
    #[default]
    None,
    /// Count against the exclusion limit: the relay accepted the bundle, but it
    /// missed its target.
    Excluded,
    /// Count against the settlement attempt limit, also used for prover failures.
    Settlement,
}

/// An optimistic batch awaiting rollback or partial settlement disposition.
///
/// A builder may omit a bundle because it lost selection or because a bundled
/// tx would revert. The observer sees an exclusion in either case.
#[derive(Debug)]
pub struct FailedBatch {
    /// L2 height of the optimistically-committed Sync block.
    pub sync_height: u64,
    /// Hash of the batch's postBatch L1 tx (keccak of the raw
    /// EIP-2718 envelope) — preserved across recovery retries so the finality
    /// audit can still locate the receipt.
    pub post_batch_hash: TxHash,
    /// The Sync block's parent, which its empty sibling builds on.
    pub parent: SealedHeader<alloy_consensus::Header>,
    /// The Sync block itself: recovery replaces only this block.
    pub block: alloy_primitives::B256,
    /// The user txs whose effects the block carried.
    pub txs: Vec<BatchTx>,
    /// Charge to apply if this batch is rolled back.
    pub charge: AttemptCharge,
}

/// Resolution state of one optimistically-committed Sync block's batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Resolution {
    /// Bundle submitted; outcome not yet known.
    Pending,
    /// L1 settled (observer verdict or Deriver cursor confirmation).
    /// Retained until L1 finality for reorg recovery.
    Settled,
    /// Observer verdict: L1 kept nothing of the batch. Awaiting slot-context
    /// recovery (reorg + re-push) via
    /// [`OptimisticallyIncluded::failed_for_recovery`]. The
    /// Deriver's cursor reaching this height overrides to Settled — the
    /// cursor is the stronger oracle.
    Failed,
    /// Observer verdict: L1 kept part of the batch. The height stays canonical and
    /// nothing rolls back; txs with a spent nonce are released, the rest
    /// re-queue.
    SettledPartial,
}

#[derive(Debug, Serialize, Deserialize)]
struct InFlight {
    txs: Vec<BatchTx>,
    /// Hash of the bundle's postBatch L1 tx — the finality audit
    /// checks its receipt before the entry is dropped.
    post_batch_hash: TxHash,
    /// Needed only to replace a failed Sync block, so it is dropped once the
    /// entry settles, which is final. Every checkpoint carries the whole
    /// ledger until L1 finality: a header per settled entry made up most of
    /// each conductor write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parent: Option<SealedHeader<alloy_consensus::Header>>,
    block: alloy_primitives::B256,
    resolution: Resolution,
    /// Whether the Deriver cursor has confirmed this entry. This is
    /// independent from `resolution`: the observer can mark an entry
    /// Settled first, while cursor confirmation owns the held pool's
    /// one-time in-flight cleanup.
    cursor_confirmed: bool,
    #[serde(default)]
    charge: AttemptCharge,
}

/// Ledger of in-flight and settled-but-unfinalized optimistic batches.
/// One per cross-chain rollup, alongside its `HeldPool`.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OptimisticallyIncluded {
    by_sync_height: Mutex<BTreeMap<u64, InFlight>>,
}

impl OptimisticallyIncluded {
    /// Restore the sequencer ledger while reconciliation excludes new work.
    pub fn replace(&self, restored: Self) {
        *self.by_sync_height.lock().unwrap() = restored.by_sync_height.into_inner().unwrap();
    }

    #[cfg(test)]
    pub(crate) fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&*self.by_sync_height.lock().unwrap()).map_err(|e| e.to_string())
    }
    #[cfg(test)]
    pub(crate) fn restore(&self, bytes: &[u8]) -> Result<(), String> {
        let state = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        *self.by_sync_height.lock().unwrap() = state;
        Ok(())
    }

    /// Empty ledger.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a freshly-submitted batch: the Sync block at
    /// `sync_height` carries `txs`' cross-chain effects and its bundle
    /// — whose postBatch L1 tx hashes to `post_batch_hash` — is now in
    /// flight. Replaces any entry at the same height and returns it as
    /// `(post_batch_hash, txs)`. The one-in-flight gate keeps a different
    /// batch from being there; the caller reports one that is.
    #[must_use]
    pub fn begin(
        &self,
        sync_height: u64,
        post_batch_hash: TxHash,
        parent: SealedHeader<alloy_consensus::Header>,
        block: alloy_primitives::B256,
        txs: Vec<BatchTx>,
    ) -> Option<(TxHash, Vec<BatchTx>)> {
        let mut map = self.by_sync_height.lock().unwrap();
        map.insert(
            sync_height,
            InFlight {
                txs,
                post_batch_hash,
                parent: Some(parent),
                block,
                resolution: Resolution::Pending,
                cursor_confirmed: false,
                charge: AttemptCharge::None,
            },
        )
        .map(|replaced| (replaced.post_batch_hash, replaced.txs))
    }

    /// The lowest entry height above `cursor`, if any — the previous
    /// postBatch is not yet DERIVER-confirmed and the composer must
    /// skip emission this slot. Counts Pending, Settled, AND Failed
    /// entries: an observer settle-verdict is NOT enough to re-open
    /// the gate — only the Deriver's cursor passing the height proves
    /// the next bundle would read a fresh `posted` cursor. (Failed
    /// entries are removed by `finish_failed_recovery` before this
    /// check; one still present means recovery didn't complete — stay
    /// blocked.) Call after [`Self::resolve_below_cursor`].
    #[must_use]
    pub fn blocking_height(&self, cursor: u64) -> Option<u64> {
        let map = self.by_sync_height.lock().unwrap();
        map.range(cursor + 1..).next().map(|(h, _)| *h)
    }

    /// Resolve entries the Deriver's cursor covers; the cursor outranks any
    /// observer verdict, including Failed. It confirms the height, not which txs
    /// ran, so it releases txs only for a full-settle verdict and sends every
    /// other entry to nonce disposition, which is what finds an unconsumed tail.
    ///
    /// Returns each newly released batch as `(post_batch_hash, txs)`. The
    /// entries stay until L1 finality, so a reorg can still recover the txs.
    pub fn resolve_below_cursor(&self, cursor: u64) -> Vec<(TxHash, Vec<BatchTx>)> {
        let mut map = self.by_sync_height.lock().unwrap();
        let mut newly_cursor_confirmed = Vec::new();
        for (_, entry) in map.range_mut(..=cursor) {
            if matches!(entry.resolution, Resolution::Pending | Resolution::Failed) {
                entry.resolution = Resolution::SettledPartial;
            }
            if entry.resolution == Resolution::Settled && !entry.cursor_confirmed {
                newly_cursor_confirmed.push((entry.post_batch_hash, entry.txs.clone()));
                entry.cursor_confirmed = true;
            }
        }
        newly_cursor_confirmed
    }

    /// L1 kept part of the batch. Unlike [`Self::mark_failed`] the height is not rolled
    /// back; recovery only disposes of the transactions.
    pub fn mark_settled_partial(&self, sync_height: u64, post_batch_hash: TxHash) {
        let mut map = self.by_sync_height.lock().unwrap();
        if let Some(entry) = map.get_mut(&sync_height)
            && entry.post_batch_hash == post_batch_hash
            && entry.resolution == Resolution::Pending
        {
            entry.resolution = Resolution::SettledPartial;
        }
    }

    /// The next entry at or below `cursor` awaiting tx disposition: the Deriver
    /// has then rebuilt the block, so L2 nonces show which outbound txs it kept. The caller must NOT reorg: the height is
    /// canonical.
    ///
    /// The entry stays until [`Self::claim_partial`], so a disposition that
    /// cannot read nonces yet simply retries on the next tick.
    #[must_use]
    pub fn partial_to_dispose(&self, cursor: u64) -> Option<FailedBatch> {
        let map = self.by_sync_height.lock().unwrap();
        let (&h, entry) = map
            .range(..=cursor)
            .find(|(_, e)| e.resolution == Resolution::SettledPartial)?;
        Some(FailedBatch {
            sync_height: h,
            post_batch_hash: entry.post_batch_hash,
            parent: entry.parent.clone()?,
            block: entry.block,
            // Copied, not drained: disposition awaits nonce reads, and a reorg
            // in that window must still find every tx here to recover. The full
            // set is right then, since the reorg also undoes their spent nonces.
            txs: entry.txs.clone(),
            // Charge only the culprit identified during partial disposition.
            charge: AttemptCharge::None,
        })
    }

    /// Claim a partial settlement for disposal, keeping only its spent txs: only
    /// those can be stranded by a reorg, and the rest go back to the pool.
    ///
    /// `false` when a reorg or a rebuild took the batch first. Its txs are then
    /// already handled, so the caller must leave them alone.
    #[must_use]
    pub fn claim_partial(
        &self,
        sync_height: u64,
        post_batch_hash: TxHash,
        spent: Vec<BatchTx>,
    ) -> bool {
        let mut map = self.by_sync_height.lock().unwrap();
        let Some(entry) = map
            .get_mut(&sync_height)
            .filter(|entry| entry.post_batch_hash == post_batch_hash)
        else {
            return false;
        };
        entry.txs = spent;
        entry.resolution = Resolution::Settled;
        entry.parent = None;
        entry.cursor_confirmed = true;
        true
    }

    /// Observer verdict: the bundle settled on L1. Entry is retained
    /// (Settled) until [`Self::take_finalized`].
    ///
    /// Every verdict names its bundle: a slot can rebuild at the same height
    /// while an old observer still runs, and its verdict must not land on the
    /// new batch.
    pub fn mark_settled(&self, sync_height: u64, post_batch_hash: TxHash) {
        let mut map = self.by_sync_height.lock().unwrap();
        if let Some(entry) = map.get_mut(&sync_height)
            && entry.post_batch_hash == post_batch_hash
        {
            entry.resolution = Resolution::Settled;
            entry.parent = None;
        }
    }

    /// Observer verdict: L1 kept nothing of the batch, or it was never sent.
    /// Marks the entry Failed;
    /// the actual recovery (L2 reorg + re-push) happens in slot
    /// context via [`Self::failed_for_recovery`] — the observer
    /// task never mutates chain state. No-op if the entry is already
    /// Settled (cursor confirmation wins) or gone. See
    /// [`FailedBatch::charge`] for the rollback charge.
    pub fn mark_failed(&self, sync_height: u64, post_batch_hash: TxHash, charge: AttemptCharge) {
        let mut map = self.by_sync_height.lock().unwrap();
        if let Some(entry) = map.get_mut(&sync_height)
            && entry.post_batch_hash == post_batch_hash
            && entry.resolution == Resolution::Pending
        {
            entry.resolution = Resolution::Failed;
            entry.charge = charge;
        }
    }

    /// Whether the bundle `post_batch_hash` at `sync_height` still awaits a verdict.
    #[must_use]
    pub fn is_pending(&self, sync_height: u64, post_batch_hash: TxHash) -> bool {
        let map = self.by_sync_height.lock().unwrap();
        map.get(&sync_height).is_some_and(|entry| {
            entry.post_batch_hash == post_batch_hash && entry.resolution == Resolution::Pending
        })
    }

    /// Read the Failed entry above `cursor` without removing its recovery
    /// obligation. A sibling's checkpoint must retain this entry until the
    /// transactions are disposed, so a crash can resume recovery.
    #[must_use]
    pub fn failed_for_recovery(&self, cursor: u64) -> Option<FailedBatch> {
        let map = self.by_sync_height.lock().unwrap();
        let (&h, entry) = map
            .range(cursor + 1..)
            .find(|(_, e)| e.resolution == Resolution::Failed)?;
        Some(FailedBatch {
            sync_height: h,
            post_batch_hash: entry.post_batch_hash,
            parent: entry.parent.clone()?,
            block: entry.block,
            txs: entry.txs.clone(),
            charge: entry.charge,
        })
    }

    /// Remove exactly the recovered failure, in the same protected step as
    /// transaction disposition. No checkpoint may intervene between the two.
    pub fn finish_failed_recovery(&self, height: u64, post: TxHash) -> bool {
        let mut map = self.by_sync_height.lock().unwrap();
        if !map.get(&height).is_some_and(|entry| {
            entry.post_batch_hash == post && entry.resolution == Resolution::Failed
        }) {
            return false;
        }
        map.remove(&height);
        true
    }

    /// L1 reorg rolled out every SETTLED batch above `new_l2_cursor`
    /// (the retreated Deriver cursor). Removes them and returns each as
    /// `(post_batch_hash, txs)`, in height order, for re-queueing. Pending
    /// entries stay — an L1 reorg does not invalidate an in-flight bundle
    /// targeting a future L1 block (its observer will resolve it); Failed
    /// entries stay for the slot recovery path. A partial settlement not yet
    /// swept rolls out too:
    /// left behind, it would sit above the cursor and hold the gate shut.
    #[must_use]
    pub fn take_rolled_out(&self, new_l2_cursor: u64) -> Vec<(TxHash, Vec<BatchTx>)> {
        let mut map = self.by_sync_height.lock().unwrap();
        let heights: Vec<u64> = map
            .range(new_l2_cursor + 1..)
            .filter(|(_, e)| {
                matches!(
                    e.resolution,
                    Resolution::Settled | Resolution::SettledPartial
                )
            })
            .map(|(h, _)| *h)
            .collect();
        heights
            .into_iter()
            .filter_map(|h| map.remove(&h))
            .map(|e| (e.post_batch_hash, e.txs))
            .collect()
    }

    /// Read-only candidates: retain transaction obligations while receipts
    /// are audited without holding the application mutation lock.
    #[must_use]
    pub fn finalized_batches(&self, finalized_l2: u64) -> Vec<(u64, TxHash)> {
        self.by_sync_height
            .lock()
            .unwrap()
            .range(..=finalized_l2)
            .filter(|(_, e)| e.resolution == Resolution::Settled)
            .map(|(height, e)| (*height, e.post_batch_hash))
            .collect()
    }
    /// Settled entries above `cursor`. A restored checkpoint can predate an L1
    /// reorg that already retreated the cursor, so each needs canonical evidence.
    #[must_use]
    pub fn settled_above(&self, cursor: u64) -> Vec<(u64, TxHash)> {
        self.by_sync_height
            .lock()
            .unwrap()
            .range(cursor + 1..)
            .filter(|(_, e)| {
                matches!(
                    e.resolution,
                    Resolution::Settled | Resolution::SettledPartial
                )
            })
            .map(|(height, e)| (*height, e.post_batch_hash))
            .collect()
    }
    /// Remove a settled entry L1 no longer holds, if it is still that batch.
    pub fn take_settled(&self, height: u64, post: TxHash) -> Option<Vec<BatchTx>> {
        let mut map = self.by_sync_height.lock().unwrap();
        if !map.get(&height).is_some_and(|e| {
            e.post_batch_hash == post
                && matches!(
                    e.resolution,
                    Resolution::Settled | Resolution::SettledPartial
                )
        }) {
            return None;
        }
        map.remove(&height).map(|e| e.txs)
    }
    /// Claim exactly the audited batch. A replacement or reorg during the
    /// receipt lookup must leave the new entry untouched.
    pub fn take_finalized(&self, height: u64, post: TxHash) -> Option<Vec<BatchTx>> {
        let mut map = self.by_sync_height.lock().unwrap();
        if !map
            .get(&height)
            .is_some_and(|e| e.post_batch_hash == post && e.resolution == Resolution::Settled)
        {
            return None;
        }
        map.remove(&height).map(|e| e.txs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{B256, keccak256};
    use proptest::prelude::*;

    fn tx(tag: u8) -> BatchTx {
        BatchTx {
            hash: keccak256([tag; 4]),
            sender: alloy_primitives::Address::repeat_byte(tag),
            nonce: u64::from(tag),
            direction: crate::ingress::Direction::Inbound,
        }
    }

    /// Every tx of the batches a reorg rolled out.
    fn rolled_out_txs(ledger: &OptimisticallyIncluded, new_l2_cursor: u64) -> Vec<BatchTx> {
        ledger
            .take_rolled_out(new_l2_cursor)
            .into_iter()
            .flat_map(|(_, txs)| txs)
            .collect()
    }

    fn hdr() -> SealedHeader<alloy_consensus::Header> {
        SealedHeader::new(alloy_consensus::Header::default(), B256::ZERO)
    }

    /// Dummy postBatch tx hash, distinguishable per batch.
    fn pb_hash(tag: u8) -> TxHash {
        TxHash::repeat_byte(tag)
    }

    /// The cursor confirms the height, not which txs ran. When it arrives before
    /// any verdict, the batch still goes to disposition, or an unconsumed tail
    /// never returns to the pool.
    #[test]
    fn a_cursor_that_confirms_first_hands_the_batch_to_disposition() {
        let ledger = OptimisticallyIncluded::new();
        let _ = ledger.begin(10, pb_hash(0xA1), hdr(), B256::ZERO, vec![tx(1), tx(2)]);

        // Deriver wins the race; the observer's verdict comes too late to matter.
        assert!(
            ledger.resolve_below_cursor(10).is_empty(),
            "nothing is released blind"
        );
        ledger.mark_settled_partial(10, pb_hash(0xA1));

        let partial = ledger
            .partial_to_dispose(10)
            .expect("the confirmed batch must reach disposition");
        assert_eq!(partial.sync_height, 10);
        assert_eq!(
            partial.txs.len(),
            2,
            "the tail must be available for disposal"
        );
    }

    /// A reorg undoes the spent nonces disposition trusted, so those txs stay
    /// recoverable here. The re-queued ones do not: the pool owns them now.
    #[test]
    fn a_reorg_recovers_the_burned_txs_and_leaves_the_requeued_ones_alone() {
        let ledger = OptimisticallyIncluded::new();
        let (burned, requeued) = (tx(3), tx(4));
        let _ = ledger.begin(20, pb_hash(0xB2), hdr(), B256::ZERO, vec![burned, requeued]);
        ledger.mark_settled_partial(20, pb_hash(0xB2));
        let disposed = ledger.partial_to_dispose(20).expect("partial settlement");
        assert_eq!(disposed.txs.len(), 2, "disposition sees the whole bundle");

        // Disposition found tx(3)'s nonce spent and re-queued tx(4).
        assert!(ledger.claim_partial(20, pb_hash(0xB2), vec![burned]));

        let rolled = rolled_out_txs(&ledger, 19);
        assert_eq!(
            rolled.len(),
            1,
            "only the burned tx is the ledger's to recover"
        );
        assert_eq!(rolled[0].hash, burned.hash);
    }

    /// A reorg during the nonce reads re-queues the whole batch, so the
    /// disposition that started before it must find nothing to claim.
    #[test]
    fn a_batch_rolled_out_during_disposition_cannot_be_claimed() {
        let ledger = OptimisticallyIncluded::new();
        let _ = ledger.begin(20, pb_hash(0xB3), hdr(), B256::ZERO, vec![tx(7), tx(8)]);
        ledger.mark_settled_partial(20, pb_hash(0xB3));
        let disposed = ledger.partial_to_dispose(20).expect("partial settlement");

        assert_eq!(
            rolled_out_txs(&ledger, 19).len(),
            2,
            "the reorg takes every tx"
        );
        assert!(!ledger.claim_partial(20, disposed.post_batch_hash, vec![tx(7)]));
    }

    /// A slot can rebuild at the same height; a disposition still running for
    /// the old bundle must not overwrite the new bundle's txs.
    #[test]
    fn claim_partial_ignores_a_rebuilt_height() {
        let ledger = OptimisticallyIncluded::new();
        let _ = ledger.begin(30, pb_hash(0xC1), hdr(), B256::ZERO, vec![tx(5)]);
        ledger.mark_settled_partial(30, pb_hash(0xC1));
        let old = ledger.partial_to_dispose(30).expect("partial settlement");

        // The slot rebuilds at the same height with a different bundle.
        let _ = ledger.begin(30, pb_hash(0xC2), hdr(), B256::ZERO, vec![tx(6)]);
        assert!(
            !ledger.claim_partial(30, old.post_batch_hash, vec![tx(5)]),
            "the new bundle is not the one disposed"
        );

        ledger.mark_settled(30, pb_hash(0xC2));
        let rolled = rolled_out_txs(&ledger, 29);
        assert_eq!(rolled.len(), 1);
        assert_eq!(
            rolled[0].hash,
            tx(6).hash,
            "the rebuilt bundle's tx survives"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(192))]

        /// Model arbitrary optimistic begin/observe/confirm/recover sequences.
        /// The public gate permits at most one unresolved batch, cursor
        /// confirmation releases each tx once, and rollback is always
        /// represented by an explicit failed-batch extraction.
        #[test]
        fn optimistic_ledger_state_machine_preserves_invariants(
            commands in proptest::collection::vec((0u8..7, any::<bool>()), 1..128),
        ) {
            let ledger = OptimisticallyIncluded::new();
            let mut cursor = 0u64;
            let mut next_tag = 1u8;
            let mut released = std::collections::HashSet::<TxHash>::new();
            let mut explicit_rollbacks = 0usize;

            for (command, flag) in commands {
                let blocking = ledger.blocking_height(cursor);
                match command {
                    0 if blocking.is_none() => {
                        let height = cursor.saturating_add(1 + u64::from(next_tag % 3));
                        let _ = ledger.begin(height, pb_hash(next_tag), hdr(), B256::ZERO, vec![tx(next_tag)]);
                        next_tag = next_tag.wrapping_add(1);
                    }
                    1 => {
                        if let Some(height) = blocking {
                            let batch = ledger.by_sync_height.lock().unwrap()[&height].post_batch_hash;
                            ledger.mark_settled(height, batch);
                        }
                    }
                    2 => {
                        if let Some(height) = blocking {
                            let batch = ledger.by_sync_height.lock().unwrap()[&height].post_batch_hash;
                            let charge = if flag {
                                AttemptCharge::Excluded
                            } else {
                                AttemptCharge::None
                            };
                            ledger.mark_failed(height, batch, charge);
                        }
                    }
                    3 => {
                        if let Some(height) = blocking {
                            cursor = height;
                            for tx in ledger.resolve_below_cursor(cursor).into_iter().flat_map(|(_, txs)| txs) {
                                prop_assert!(released.insert(tx.hash), "tx released twice");
                            }
                            // Disposition finds every nonce spent in this model.
                            while let Some(batch) = ledger.partial_to_dispose(cursor) {
                                for tx in &batch.txs {
                                    prop_assert!(released.insert(tx.hash), "tx released twice");
                                }
                                prop_assert!(ledger.claim_partial(batch.sync_height, batch.post_batch_hash, batch.txs));
                            }
                        }
                    }
                    4 => {
                        if let Some(failed) = ledger.failed_for_recovery(cursor)
                            && !flag {
                            assert!(ledger.finish_failed_recovery(failed.sync_height, failed.post_batch_hash));
                            explicit_rollbacks += 1;
                        }
                    }
                    5 => {
                        for (height, post) in ledger.finalized_batches(cursor) { let _ = ledger.take_finalized(height, post); }
                    }
                    _ => {
                        let rolled_back = rolled_out_txs(&ledger, cursor);
                        explicit_rollbacks += usize::from(!rolled_back.is_empty());
                    }
                }

                let map = ledger.by_sync_height.lock().unwrap();
                let unresolved = map
                    .range(cursor.saturating_add(1)..)
                    .filter(|(_, entry)| entry.resolution != Resolution::Settled)
                    .count();
                prop_assert!(unresolved <= 1, "more than one optimistic batch is unresolved");
                prop_assert!(
                    map.values().all(|e| e.parent.is_some() != (e.resolution == Resolution::Settled)),
                    "only a settled entry drops its parent"
                );
                let expected_blocking = map.range(cursor.saturating_add(1)..).next().map(|(h, _)| *h);
                drop(map);
                prop_assert_eq!(ledger.blocking_height(cursor), expected_blocking);
            }

            // Keep this assertion non-vacuous in shrunk cases without requiring
            // a rollback on every generated trace.
            prop_assert!(explicit_rollbacks <= 128);
        }
    }

    #[test]
    fn gate_blocks_until_cursor_passes_even_when_settled() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        assert_eq!(pool.blocking_height(5), Some(10));
        // Observer settle-verdict does NOT re-open the gate…
        pool.mark_settled(10, pb_hash(0xa));
        assert_eq!(pool.blocking_height(5), Some(10));
        // …only the Deriver's cursor passing the height does.
        assert_eq!(pool.blocking_height(10), None);
    }

    /// The cursor confirms the HEIGHT only; promoting a partial settlement to Settled here
    /// would release the tail's reservations and lose those transactions.
    #[test]
    fn a_partial_settlement_is_not_released_by_the_cursor() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1), tx(2)]);
        pool.mark_settled_partial(10, pb_hash(0xa));

        assert!(
            pool.resolve_below_cursor(10).is_empty(),
            "a partial settlement owes its tail a disposition; the cursor must not release it",
        );
        let swept = pool
            .partial_to_dispose(10)
            .expect("the partial settlement is still there to sweep");
        assert_eq!(swept.sync_height, 10);
        assert_eq!(swept.txs.len(), 2);
        assert!(
            swept.charge == AttemptCharge::None,
            "a partial settlement is not a drop: the entries that ran, ran",
        );
        assert!(
            pool.partial_to_dispose(10).is_some(),
            "a read that fails leaves it for the next tick"
        );
        assert!(pool.claim_partial(10, pb_hash(0xa), Vec::new()));
        assert!(pool.partial_to_dispose(10).is_none(), "swept exactly once");
    }

    /// A partial settlement keeps its height — the Deriver rebuilds the block L1
    /// named — so it must never surface on the reorg path.
    #[test]
    fn a_partial_settlement_is_never_recovered_as_a_failure() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        pool.mark_settled_partial(10, pb_hash(0xa));
        assert!(
            pool.failed_for_recovery(0).is_none(),
            "a canonical height must not be reorged out",
        );
    }

    /// An observer's full-settle verdict stands: a later partial one for the
    /// same bundle is ignored.
    #[test]
    fn a_partial_verdict_cannot_override_a_settled_entry() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        pool.mark_settled(10, pb_hash(0xa));
        pool.mark_settled_partial(10, pb_hash(0xa));
        assert!(pool.partial_to_dispose(10).is_none());
    }

    /// An L1 reorg can land before the slot sweeps a partial verdict. The entry
    /// must roll out with its block, or it holds the gate shut for good.
    #[test]
    fn an_unswept_partial_settlement_rolls_out_with_its_l1_block() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1), tx(2)]);
        pool.mark_settled_partial(10, pb_hash(0xa));

        let rolled = rolled_out_txs(&pool, 9);
        assert_eq!(
            rolled.len(),
            2,
            "the whole block rolled back, so every tx returns"
        );
        assert_eq!(
            pool.blocking_height(9),
            None,
            "nothing left to hold the gate"
        );
        assert!(pool.partial_to_dispose(10).is_none());
    }

    /// A slot can rebuild at a height while the old bundle's observer still
    /// runs. Its verdict names the old bundle, so the new batch is untouched.
    #[test]
    fn a_verdict_for_a_replaced_batch_is_ignored() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        let _ = pool.begin(10, pb_hash(0xb), hdr(), B256::ZERO, vec![tx(2)]);

        pool.mark_failed(10, pb_hash(0xa), AttemptCharge::None);
        pool.mark_settled(10, pb_hash(0xa));
        pool.mark_settled_partial(10, pb_hash(0xa));
        assert!(pool.failed_for_recovery(0).is_none());
        assert!(pool.partial_to_dispose(10).is_none());

        // Still Pending, so the new bundle's own verdict applies.
        pool.mark_failed(10, pb_hash(0xb), AttemptCharge::None);
        let failed = pool
            .failed_for_recovery(0)
            .expect("the new batch's verdict");
        assert_eq!(failed.post_batch_hash, pb_hash(0xb));
    }

    /// Disposition reads L2 nonces, which show the kept outbound txs only once
    /// the Deriver has rebuilt the block, so the sweep waits for the cursor.
    #[test]
    fn a_partial_settlement_waits_for_the_deriver() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        pool.mark_settled_partial(10, pb_hash(0xa));

        assert!(pool.partial_to_dispose(9).is_none(), "not derived yet");
        assert_eq!(
            pool.blocking_height(9),
            Some(10),
            "the gate stays shut meanwhile"
        );
        assert!(pool.partial_to_dispose(10).is_some());
    }

    #[test]
    fn failed_recovery_stays_in_checkpoints_until_disposition() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1), tx(2)]);
        pool.mark_failed(10, pb_hash(0xa), AttemptCharge::None);
        // Failed entry still blocks until recovered.
        assert_eq!(pool.blocking_height(0), Some(10));
        let batch = pool.failed_for_recovery(0).expect("failed entry");
        assert_eq!(batch.sync_height, 10);
        assert_eq!(batch.post_batch_hash, pb_hash(0xa));
        assert_eq!(batch.txs.len(), 2);
        let restored = OptimisticallyIncluded::new();
        restored.restore(&pool.checkpoint().unwrap()).unwrap();
        assert_eq!(restored.failed_for_recovery(0).unwrap().txs.len(), 2);
        assert!(!pool.finish_failed_recovery(10, pb_hash(0xb)));
        assert_eq!(pool.blocking_height(0), Some(10));
        assert!(pool.finish_failed_recovery(batch.sync_height, batch.post_batch_hash));
        assert!(pool.failed_for_recovery(0).is_none());
        assert_eq!(pool.blocking_height(0), None);
    }

    #[test]
    fn a_settled_entry_checkpoints_without_its_parent() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        let pending = pool.checkpoint().unwrap().len();
        pool.mark_settled(10, pb_hash(0xa));
        let settled = pool.checkpoint().unwrap();
        assert!(settled.len() < pending, "{} >= {pending}", settled.len());
        let restored = OptimisticallyIncluded::new();
        restored.restore(&settled).unwrap();
        assert_eq!(restored.settled_above(0), vec![(10, pb_hash(0xa))]);
        assert_eq!(
            restored
                .take_finalized(10, pb_hash(0xa))
                .map(|txs| txs.len()),
            Some(1)
        );
    }

    #[test]
    fn failed_recovery_preserves_nonce_reservations() {
        let held_pool = crate::HeldPool::new();
        let original = crate::composer::tests::held(
            alloy_primitives::Address::repeat_byte(1),
            crate::ingress::Direction::Inbound,
            1,
            1,
        );
        held_pool.push_contiguous(original.clone(), 1).unwrap();
        let reserved = held_pool.pop_n(1);

        let optimistic = OptimisticallyIncluded::new();
        let _ = optimistic.begin(
            10,
            pb_hash(0xa),
            hdr(),
            B256::ZERO,
            reserved.iter().map(BatchTx::from).collect(),
        );
        optimistic.mark_failed(10, pb_hash(0xa), AttemptCharge::Excluded);
        let failed = optimistic.failed_for_recovery(0).unwrap();
        assert_eq!(failed.charge, AttemptCharge::Excluded);

        let mut replacement = original;
        replacement.hash = TxHash::repeat_byte(0xff);
        replacement.raw_tx = alloy_primitives::Bytes::from(vec![0xff; 4]);
        assert!(held_pool.push_contiguous(replacement, 1).is_err());
        assert_eq!(optimistic.blocking_height(0), Some(10));
        assert_eq!(
            optimistic.failed_for_recovery(0).unwrap().charge,
            AttemptCharge::Excluded,
        );
    }

    /// An entry is pending until a verdict or the cursor resolves it, and only
    /// for its own bundle.
    #[test]
    fn pending_until_resolved() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        assert!(pool.is_pending(10, pb_hash(0xa)));
        assert!(!pool.is_pending(10, pb_hash(0xb)));
        pool.resolve_below_cursor(10);
        assert!(!pool.is_pending(10, pb_hash(0xa)));
    }

    #[test]
    fn failed_recovery_preserves_uncharged_verdict() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1), tx(2)]);
        // A skipped-slot drop isn't the tx's fault; the verdict must reach
        // recovery so the caller requeues without poison-eviction.
        pool.mark_failed(10, pb_hash(0xa), AttemptCharge::None);
        let batch = pool.failed_for_recovery(0).expect("failed entry");
        assert_eq!(batch.charge, AttemptCharge::None);
        assert_eq!(batch.txs.len(), 2);
    }

    #[test]
    fn cursor_resolution_overrides_false_failure() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        pool.mark_failed(10, pb_hash(0xa), AttemptCharge::Excluded);
        // Deriver confirmed the batch — the false-negative verdict is overridden,
        // and nonces, not the verdict, decide what happens to its txs.
        assert!(pool.resolve_below_cursor(10).is_empty());
        assert!(pool.failed_for_recovery(0).is_none());
        assert_eq!(
            pool.partial_to_dispose(10).unwrap().charge,
            AttemptCharge::None
        );
        assert_eq!(pool.blocking_height(10), None);
    }

    #[test]
    fn cursor_resolution_releases_observer_settled_once() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1), tx(2)]);
        pool.mark_settled(10, pb_hash(0xa));

        let released = pool.resolve_below_cursor(10);
        assert_eq!(released, vec![(pb_hash(0xa), vec![tx(1), tx(2)])]);
        assert!(pool.resolve_below_cursor(10).is_empty());
    }

    #[test]
    fn rolled_out_recovers_only_settled() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        pool.mark_settled(10, pb_hash(0xa));
        let _ = pool.begin(15, pb_hash(0xb), hdr(), B256::ZERO, vec![tx(2)]); // Pending — in-flight bundle
        let recovered = rolled_out_txs(&pool, 8);
        // Only the settled batch's txs come back; the pending bundle's
        // observer will resolve it.
        assert_eq!(recovered.len(), 1);
        assert_eq!(pool.blocking_height(8), Some(15));
    }

    #[test]
    fn finalize_extracts_settled_for_audit() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        pool.mark_settled(10, pb_hash(0xa));
        let _ = pool.begin(15, pb_hash(0xb), hdr(), B256::ZERO, vec![tx(2)]); // Pending — stays
        let finalized = pool.finalized_batches(12);
        assert_eq!(finalized, vec![(10, pb_hash(0xa))]);
        assert_eq!(
            pool.finalized_batches(12),
            finalized,
            "reading must not remove obligations"
        );
        assert!(pool.take_finalized(10, pb_hash(0xc)).is_none());
        assert_eq!(pool.take_finalized(10, pb_hash(0xa)).unwrap().len(), 1);
        assert!(pool.finalized_batches(12).is_empty());
        assert!(pool.take_rolled_out(0).is_empty());
        assert_eq!(pool.blocking_height(12), Some(15));
    }
}
