//! Per-rollup ledger of the batches whose Sync block committed to L2
//! *before* their L1 bundle settled.
//!
//! Optimistic composition commits the rich Sync block immediately and
//! observes the L1 bundle in the background; until the batch resolves, its
//! drained user txs' records live here, keyed by Sync-block L2 height. Their
//! bodies stay in the composer's [`HeldPool`](crate::HeldPool), which reads
//! each tx's state from the chains. An entry leaves the ledger when it
//! resolves:
//!
//! - **Settled**: the observer's verdict leaves the entry in place; the
//!   Deriver's cursor passing its height removes it
//!   ([`OptimisticallyIncluded::resolve_below_cursor`]). An entry the cursor
//!   covers whose Sync block is still canonical settled too, whatever the
//!   verdict ([`OptimisticallyIncluded::settle_canonical`]).
//! - **Failed**: the observer only marks it
//!   ([`OptimisticallyIncluded::mark_failed`]); recovery (commit an empty
//!   sibling over the block, charge the txs) reads it at the next slot event,
//!   serialized against the Sequencer and Deriver to close the TOCTOU
//!   ([`OptimisticallyIncluded::failed_for_recovery`]), and removes it with
//!   its charges ([`OptimisticallyIncluded::finish_failed_recovery`]).
//! - **Settled partially**, or covered by the cursor without a full verdict:
//!   recovery claims it once it has charged the tx where L1 stopped
//!   ([`OptimisticallyIncluded::claim_partial`]).
//! - **Rolled out**: an L1 reorg dropped the post of a settled entry above
//!   the retreated cursor, and the Deriver drops its block
//!   ([`OptimisticallyIncluded::drop_rolled_out`]).
//!
//! The one-in-flight gate ([`OptimisticallyIncluded::blocking_height`])
//! holds emission while an entry is above the cursor.
//!
//! Keyed by L2 heights; the L1⇄L2 map is the Deriver-owned
//! `L1CanonicalHead` batch index.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Mutex;

use alloy_eips::BlockNumHash;
use alloy_primitives::TxHash;
use reth_primitives_traits::SealedHeader;

use crate::disposition::BatchTx;

/// Which retry budget a failed bundle consumes during rollback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum AttemptCharge {
    /// Charge neither counter.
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
    /// Hash of the batch's postBatch L1 tx (keccak of the raw EIP-2718
    /// envelope), which the verdict and the charges name.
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

/// A batch removed from the ledger with nothing for recovery to charge: its
/// postBatch hash, its Sync block and how many txs it carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemovedBatch {
    /// Hash of the batch's postBatch L1 tx.
    pub batch_id: TxHash,
    /// The batch's Sync block.
    pub block: BlockNumHash,
    /// How many user txs the block carries.
    pub txs: usize,
}

/// Resolution state of one optimistically-committed Sync block's batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Resolution {
    /// Bundle submitted; outcome not yet known.
    Pending,
    /// Observer verdict: L1 settled the batch. The entry stays until the
    /// Deriver's cursor covers it.
    Settled,
    /// [`Self::Settled`], but a tx with only reads applied no entry that shows it
    /// ran. Goes to partial disposition once the cursor covers it.
    SettledWithReads,
    /// Observer verdict: L1 kept nothing of the batch. Awaiting slot-context
    /// recovery (reorg + charges) via
    /// [`OptimisticallyIncluded::failed_for_recovery`]. The
    /// Deriver's cursor reaching this height overrides it — the cursor is
    /// the stronger oracle.
    Failed,
    /// L1 kept part of the batch, or the cursor covers it without a full
    /// verdict. The height stays canonical and nothing rolls back; recovery
    /// charges the tx where L1 stopped.
    SettledPartial,
}

#[derive(Debug, Serialize, Deserialize)]
struct InFlight {
    txs: Vec<BatchTx>,
    /// Hash of the bundle's postBatch L1 tx, which every verdict names.
    post_batch_hash: TxHash,
    /// Needed only to replace a failed Sync block, so it is dropped once the
    /// entry settles, which is final: a settled entry stays in every
    /// checkpoint until the cursor covers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parent: Option<SealedHeader<alloy_consensus::Header>>,
    block: alloy_primitives::B256,
    resolution: Resolution,
    #[serde(default)]
    charge: AttemptCharge,
}

impl InFlight {
    fn removed(self, sync_height: u64) -> RemovedBatch {
        RemovedBatch {
            batch_id: self.post_batch_hash,
            block: BlockNumHash::new(sync_height, self.block),
            txs: self.txs.len(),
        }
    }
}

/// Ledger of the optimistic batches not yet resolved. One per cross-chain
/// rollup, alongside its `HeldPool`.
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
    /// flight. Replaces any entry at the same height and returns it. The
    /// one-in-flight gate keeps a different batch from being there; the
    /// caller reports one that is.
    #[must_use]
    pub fn begin(
        &self,
        sync_height: u64,
        post_batch_hash: TxHash,
        parent: SealedHeader<alloy_consensus::Header>,
        block: alloy_primitives::B256,
        txs: Vec<BatchTx>,
    ) -> Option<RemovedBatch> {
        let mut map = self.by_sync_height.lock().unwrap();
        map.insert(
            sync_height,
            InFlight {
                txs,
                post_batch_hash,
                parent: Some(parent),
                block,
                resolution: Resolution::Pending,
                charge: AttemptCharge::None,
            },
        )
        .map(|replaced| replaced.removed(sync_height))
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

    /// Settles each entry at or below `cursor`, whatever the observer's
    /// verdict, whose Sync block is the block `canonical` gives at its height:
    /// the Deriver keeps a Sync block only when L1 ended at it, so every tx it
    /// holds ran. Call before [`Self::resolve_below_cursor`].
    pub fn settle_canonical(
        &self,
        cursor: u64,
        canonical: impl Fn(u64) -> Option<alloy_primitives::B256>,
    ) {
        let mut map = self.by_sync_height.lock().unwrap();
        for (&height, entry) in map.range_mut(..=cursor) {
            if matches!(entry.resolution, Resolution::Pending | Resolution::Failed)
                && canonical(height) == Some(entry.block)
            {
                entry.resolution = Resolution::Settled;
            }
        }
    }

    /// Whether a batch above `cursor` may still replace its Sync block: one
    /// with txs that is not Settled. A failure replaces it with an empty
    /// sibling and a partial settlement with the Deriver's rebuild. A batch
    /// without txs never moves the head.
    #[must_use]
    pub fn awaits_l1_verdict(&self, cursor: u64) -> bool {
        let map = self.by_sync_height.lock().unwrap();
        map.range(cursor + 1..).any(|(_, e)| {
            !e.txs.is_empty()
                && !matches!(
                    e.resolution,
                    Resolution::Settled | Resolution::SettledWithReads
                )
        })
    }

    /// Resolve entries the Deriver's cursor covers; the cursor outranks any
    /// observer verdict, including Failed. A settled entry leaves the ledger.
    /// The cursor confirms the height, not which txs ran, so every other
    /// entry goes to partial disposition, which finds the tx where L1
    /// stopped.
    ///
    /// Returns each batch that left.
    pub fn resolve_below_cursor(&self, cursor: u64) -> Vec<RemovedBatch> {
        let mut map = self.by_sync_height.lock().unwrap();
        let mut settled = Vec::new();
        for (&height, entry) in map.range_mut(..=cursor) {
            match entry.resolution {
                Resolution::Settled => settled.push(height),
                Resolution::Pending | Resolution::Failed | Resolution::SettledWithReads => {
                    entry.resolution = Resolution::SettledPartial;
                }
                Resolution::SettledPartial => {}
            }
        }
        settled
            .into_iter()
            .filter_map(|height| map.remove(&height).map(|entry| entry.removed(height)))
            .collect()
    }

    /// L1 kept part of the batch. Unlike [`Self::mark_failed`] the height is not rolled
    /// back; recovery only charges the tx where L1 stopped.
    pub fn mark_settled_partial(&self, sync_height: u64, post_batch_hash: TxHash) {
        let mut map = self.by_sync_height.lock().unwrap();
        if let Some(entry) = map.get_mut(&sync_height)
            && entry.post_batch_hash == post_batch_hash
            && entry.resolution == Resolution::Pending
        {
            entry.resolution = Resolution::SettledPartial;
        }
    }

    /// The next entry at or below `cursor` awaiting partial disposition: the
    /// Deriver has then rebuilt the block, so L2 nonces show which outbound
    /// txs it kept. The caller must NOT reorg: the height is canonical.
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
            // in that window takes the entry, which the claim then misses.
            txs: entry.txs.clone(),
            // Charge only the culprit identified during partial disposition.
            charge: AttemptCharge::None,
        })
    }

    /// Claim a partial settlement for disposal: the entry leaves the ledger.
    ///
    /// `false` when a reorg or a rebuild took the batch first. The caller must
    /// then charge nothing.
    #[must_use]
    pub fn claim_partial(&self, sync_height: u64, post_batch_hash: TxHash) -> bool {
        let mut map = self.by_sync_height.lock().unwrap();
        if map
            .get(&sync_height)
            .is_none_or(|entry| entry.post_batch_hash != post_batch_hash)
        {
            return false;
        }
        map.remove(&sync_height);
        true
    }

    /// Observer verdict: the bundle settled on L1. The entry stays until the
    /// cursor covers it ([`Self::resolve_below_cursor`]).
    ///
    /// Every verdict names its bundle: a slot can rebuild at the same height
    /// while an old observer still runs, and its verdict must not land on the
    /// new batch.
    pub fn mark_settled(&self, sync_height: u64, post_batch_hash: TxHash) {
        self.settle(sync_height, post_batch_hash, Resolution::Settled);
    }

    /// [`Self::mark_settled`] for a batch holding a tx with only reads. The block
    /// is as settled, but the nonces still have to show whether that tx ran.
    pub fn mark_settled_with_reads(&self, sync_height: u64, post_batch_hash: TxHash) {
        self.settle(sync_height, post_batch_hash, Resolution::SettledWithReads);
    }

    fn settle(&self, sync_height: u64, post_batch_hash: TxHash, resolution: Resolution) {
        let mut map = self.by_sync_height.lock().unwrap();
        if let Some(entry) = map.get_mut(&sync_height)
            && entry.post_batch_hash == post_batch_hash
        {
            entry.resolution = resolution;
            // A settlement with reads still goes to partial disposition,
            // which names the parent.
            if resolution == Resolution::Settled {
                entry.parent = None;
            }
        }
    }

    /// Observer verdict: L1 kept nothing of the batch, or it was never sent.
    /// Marks the entry Failed;
    /// the actual recovery (L2 reorg + charges) happens in slot
    /// context via [`Self::failed_for_recovery`] — the observer
    /// task never mutates chain state. No-op unless the entry is Pending
    /// (a verdict or the cursor resolved it first) or gone. See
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

    /// Read the Failed entry above `cursor`, if any, for slot-context
    /// recovery (at most one can exist — the gate blocks new emission while
    /// any entry is unresolved). The entry stays, and with it every
    /// checkpoint's copy, until recovery removes it with its charges
    /// ([`Self::finish_failed_recovery`]), so a crash can resume recovery and
    /// a recovery error leaves it for the next slot.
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
    /// its charges. No checkpoint may intervene between the two.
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

    /// An L1 reorg dropped the posts of every settled entry above
    /// `new_l2_cursor`, the retreated Deriver cursor, and the Deriver drops
    /// their blocks: removes them and returns each, in height order. A
    /// partial settlement not yet swept goes too: left behind, it would sit
    /// above the cursor and hold the gate shut. Pending entries stay — an L1
    /// reorg does not invalidate an in-flight bundle targeting a future L1
    /// block (its observer will resolve it); Failed entries stay for the slot
    /// recovery path.
    pub fn drop_rolled_out(&self, new_l2_cursor: u64) -> Vec<RemovedBatch> {
        let mut map = self.by_sync_height.lock().unwrap();
        let heights: Vec<u64> = map
            .range(new_l2_cursor + 1..)
            .filter(|(_, e)| {
                matches!(
                    e.resolution,
                    Resolution::Settled | Resolution::SettledWithReads | Resolution::SettledPartial
                )
            })
            .map(|(h, _)| *h)
            .collect();
        heights
            .into_iter()
            .filter_map(|h| map.remove(&h).map(|entry| entry.removed(h)))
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
                    Resolution::Settled | Resolution::SettledWithReads | Resolution::SettledPartial
                )
            })
            .map(|(height, e)| (*height, e.post_batch_hash))
            .collect()
    }

    /// Remove a settled entry L1 no longer holds, if it is still that batch.
    pub fn take_settled(&self, height: u64, post: TxHash) -> Option<RemovedBatch> {
        let mut map = self.by_sync_height.lock().unwrap();
        if !map.get(&height).is_some_and(|e| {
            e.post_batch_hash == post
                && matches!(
                    e.resolution,
                    Resolution::Settled | Resolution::SettledWithReads | Resolution::SettledPartial
                )
        }) {
            return None;
        }
        map.remove(&height).map(|e| e.removed(height))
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

    /// The postBatch hash of every batch a reorg rolled out.
    fn rolled_out(ledger: &OptimisticallyIncluded, new_l2_cursor: u64) -> Vec<TxHash> {
        ledger
            .drop_rolled_out(new_l2_cursor)
            .into_iter()
            .map(|removed| removed.batch_id)
            .collect()
    }

    fn hdr() -> SealedHeader<alloy_consensus::Header> {
        SealedHeader::new(alloy_consensus::Header::default(), B256::ZERO)
    }

    /// Dummy postBatch tx hash, distinguishable per batch.
    fn pb_hash(tag: u8) -> TxHash {
        TxHash::repeat_byte(tag)
    }

    /// Only a rich batch above the cursor that is not settled can still
    /// replace its block.
    #[test]
    fn a_rich_batch_awaits_its_l1_verdict_until_settled_or_confirmed() {
        let ledger = OptimisticallyIncluded::new();
        let _ = ledger.begin(6, pb_hash(0xA0), hdr(), B256::ZERO, Vec::new());
        assert!(
            !ledger.awaits_l1_verdict(0),
            "a minimal batch moves no block"
        );

        let _ = ledger.begin(12, pb_hash(0xA1), hdr(), B256::ZERO, vec![tx(1)]);
        assert!(ledger.awaits_l1_verdict(6));
        ledger.mark_settled_partial(12, pb_hash(0xA1));
        assert!(
            ledger.awaits_l1_verdict(6),
            "the Deriver has yet to rebuild it"
        );
        assert!(!ledger.awaits_l1_verdict(12), "the cursor covers it");

        let _ = ledger.begin(18, pb_hash(0xA2), hdr(), B256::ZERO, vec![tx(2)]);
        ledger.mark_settled(18, pb_hash(0xA2));
        assert!(!ledger.awaits_l1_verdict(12));
    }

    /// The cursor confirms the height, not which txs ran. When it arrives before
    /// any verdict, the batch still goes to disposition, or the tx where L1
    /// stopped is never charged.
    #[test]
    fn a_cursor_that_confirms_first_hands_the_batch_to_disposition() {
        let ledger = OptimisticallyIncluded::new();
        let _ = ledger.begin(10, pb_hash(0xA1), hdr(), B256::ZERO, vec![tx(1), tx(2)]);

        // Deriver wins the race; the observer's verdict comes too late to matter.
        assert!(
            ledger.resolve_below_cursor(10).is_empty(),
            "nothing leaves without a settled verdict"
        );
        ledger.mark_settled_partial(10, pb_hash(0xA1));

        let partial = ledger
            .partial_to_dispose(10)
            .expect("the confirmed batch must reach disposition");
        assert_eq!(partial.sync_height, 10);
        assert_eq!(partial.txs.len(), 2, "disposition sees the whole bundle");
    }

    /// A reorg during the nonce reads takes the batch, so the disposition
    /// that started before it must find nothing to claim and charge nobody.
    #[test]
    fn a_batch_rolled_out_during_disposition_cannot_be_claimed() {
        let ledger = OptimisticallyIncluded::new();
        let _ = ledger.begin(20, pb_hash(0xB3), hdr(), B256::ZERO, vec![tx(7), tx(8)]);
        ledger.mark_settled_partial(20, pb_hash(0xB3));
        let disposed = ledger.partial_to_dispose(20).expect("partial settlement");

        assert_eq!(rolled_out(&ledger, 19), vec![pb_hash(0xB3)]);
        assert!(!ledger.claim_partial(20, disposed.post_batch_hash));
    }

    /// A slot can rebuild at the same height; a disposition still running for
    /// the old bundle must not take the new bundle's entry.
    #[test]
    fn claim_partial_ignores_a_rebuilt_height() {
        let ledger = OptimisticallyIncluded::new();
        let _ = ledger.begin(30, pb_hash(0xC1), hdr(), B256::ZERO, vec![tx(5)]);
        ledger.mark_settled_partial(30, pb_hash(0xC1));
        let old = ledger.partial_to_dispose(30).expect("partial settlement");

        // The slot rebuilds at the same height with a different bundle.
        let _ = ledger.begin(30, pb_hash(0xC2), hdr(), B256::ZERO, vec![tx(6)]);
        assert!(
            !ledger.claim_partial(30, old.post_batch_hash),
            "the new bundle is not the one disposed"
        );
        assert!(
            ledger.is_pending(30, pb_hash(0xC2)),
            "the rebuilt bundle's entry survives"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(192))]

        /// Model arbitrary optimistic begin/observe/confirm/recover sequences.
        /// The public gate permits at most one unresolved batch, and every
        /// entry the cursor covers leaves once resolved.
        #[test]
        fn optimistic_ledger_state_machine_preserves_invariants(
            commands in proptest::collection::vec((0u8..6, any::<bool>()), 1..128),
        ) {
            let ledger = OptimisticallyIncluded::new();
            let mut cursor = 0u64;
            let mut next_tag = 1u8;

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
                            let _ = ledger.resolve_below_cursor(cursor);
                            while let Some(batch) = ledger.partial_to_dispose(cursor) {
                                prop_assert!(ledger.claim_partial(batch.sync_height, batch.post_batch_hash));
                            }
                            prop_assert!(
                                ledger.by_sync_height.lock().unwrap().range(..=cursor).next().is_none(),
                                "a resolved entry stayed in the ledger"
                            );
                        }
                    }
                    4 => {
                        if let Some(failed) = ledger.failed_for_recovery(cursor)
                            && !flag
                        {
                            prop_assert!(ledger.finish_failed_recovery(failed.sync_height, failed.post_batch_hash));
                        }
                    }
                    _ => {
                        let _ = ledger.drop_rolled_out(cursor);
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

    /// The cursor confirms the HEIGHT only; a partial settlement stays for its
    /// disposition, which a failed read leaves for the next tick, and leaves
    /// once claimed.
    #[test]
    fn a_partial_settlement_stays_until_its_disposition_claims_it() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1), tx(2)]);
        pool.mark_settled_partial(10, pb_hash(0xa));

        assert!(
            pool.resolve_below_cursor(10).is_empty(),
            "a partial settlement owes a disposition; the cursor must not remove it",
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
        assert!(pool.claim_partial(10, pb_hash(0xa)));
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

        assert_eq!(rolled_out(&pool, 9), vec![pb_hash(0xa)]);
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
                .take_settled(10, pb_hash(0xa))
                .map(|removed| removed.txs),
            Some(1)
        );
    }

    #[test]
    fn a_retained_failure_preserves_charge() {
        let optimistic = OptimisticallyIncluded::new();
        let _ = optimistic.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        optimistic.mark_failed(10, pb_hash(0xa), AttemptCharge::Excluded);
        let failed = optimistic.failed_for_recovery(0).unwrap();
        assert_eq!(failed.charge, AttemptCharge::Excluded);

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
        let _ = pool.resolve_below_cursor(10);
        assert!(!pool.is_pending(10, pb_hash(0xa)));
    }

    #[test]
    fn failed_recovery_preserves_uncharged_verdict() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1), tx(2)]);
        // A skipped-slot drop isn't the tx's fault; the verdict must reach
        // recovery so the caller charges nothing.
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
        // and nonces, not the verdict, decide what is charged.
        assert!(pool.resolve_below_cursor(10).is_empty());
        assert!(pool.failed_for_recovery(0).is_none());
        assert_eq!(
            pool.partial_to_dispose(10).unwrap().charge,
            AttemptCharge::None
        );
        assert_eq!(pool.blocking_height(10), None);
    }

    /// A settled entry leaves the ledger when the cursor covers it, never at
    /// the observer's verdict, and is returned once, with its Sync block.
    #[test]
    fn a_settled_entry_leaves_when_the_cursor_covers_it() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(
            10,
            pb_hash(0xa),
            hdr(),
            B256::repeat_byte(0xbb),
            vec![tx(1), tx(2)],
        );
        pool.mark_settled(10, pb_hash(0xa));
        assert!(pool.resolve_below_cursor(9).is_empty());

        let removed = pool.resolve_below_cursor(10);
        assert_eq!(
            removed,
            vec![RemovedBatch {
                batch_id: pb_hash(0xa),
                block: BlockNumHash::new(10, B256::repeat_byte(0xbb)),
                txs: 2,
            }]
        );
        assert!(pool.resolve_below_cursor(10).is_empty());
        assert!(rolled_out(&pool, 0).is_empty(), "nothing left to roll out");
    }

    /// The cursor settles a batch whose Sync block it kept, before or after a
    /// verdict, and leaves any other batch to partial disposition.
    #[test]
    fn the_cursor_settles_a_batch_whose_sync_block_is_canonical() {
        let pool = OptimisticallyIncluded::new();
        let kept = B256::repeat_byte(0xbb);
        let _ = pool.begin(10, pb_hash(0xa), hdr(), kept, vec![tx(1)]);
        let _ = pool.begin(12, pb_hash(0xb), hdr(), kept, vec![tx(2)]);
        let _ = pool.begin(
            14,
            pb_hash(0xc),
            hdr(),
            B256::repeat_byte(0xcc),
            vec![tx(3)],
        );
        pool.mark_failed(12, pb_hash(0xb), AttemptCharge::Excluded);
        pool.settle_canonical(14, |_| Some(kept));
        let removed = pool.resolve_below_cursor(14);
        assert_eq!(
            removed.iter().map(|b| b.batch_id).collect::<Vec<_>>(),
            [pb_hash(0xa), pb_hash(0xb)]
        );
        assert_eq!(pool.partial_to_dispose(14).unwrap().sync_height, 14);
    }

    #[test]
    fn rolled_out_drops_only_settled() {
        let pool = OptimisticallyIncluded::new();
        let _ = pool.begin(10, pb_hash(0xa), hdr(), B256::ZERO, vec![tx(1)]);
        pool.mark_settled(10, pb_hash(0xa));
        let _ = pool.begin(15, pb_hash(0xb), hdr(), B256::ZERO, vec![tx(2)]); // Pending — in-flight bundle
        // Only the settled batch goes; the pending bundle's observer will
        // resolve it.
        assert_eq!(rolled_out(&pool, 8), vec![pb_hash(0xa)]);
        assert_eq!(pool.blocking_height(8), Some(15));
    }
}
