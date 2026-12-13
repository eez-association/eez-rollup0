//! Recovery: what L1's verdict on a bundle does to the chain and the held transactions.

use std::collections::HashMap;
use std::sync::Arc;

use alloy_eips::Encodable2718;
use alloy_primitives::{Address, B256, Bytes, TxHash};
use eez_l1::{
    BundleTarget, DropReason, L1Error, L1Event, RelayReply, SendOutcome, SentBundle, Submitter,
};
use reth_primitives_traits::AlloyBlockHeader;
use reth_storage_api::{BlockReader, StateProviderFactory, TransactionsProvider};
use tokio::sync::broadcast;
use tracing::{Level, event};

use super::nonces::{inbound_source_nonces_for_recovery, partition_stale, source_nonces_in_state};
use super::{Batcher, Inner};
use crate::disposition::{BatchDisposition, BatchTx, TxDisposition};
use crate::ingress::Direction;
use crate::local::build_sync_block;
use crate::optimistic::{AttemptCharge, OptimisticallyIncluded};
use crate::rollup::RollupState;

/// Whether [`Batcher::recover_failed_batch`] moved the head, so the caller knows
/// whether its slot still owes a block.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecoveryOutcome {
    /// The empty sibling landed, so the caller's slot parent is stale.
    HeadMoved,
    /// Nothing was committed (bail, stale verdict, or nothing to roll back).
    HeadUnchanged,
}

/// A recovered batch's disposition: a spent nonce (`landed`) releases the tx,
/// anything else returns it to the pool with `charge` applied. The txs are
/// refused at the Sync block they came from.
fn recovered_disposition(
    batch_id: B256,
    sync_height: u64,
    txs: &[BatchTx],
    landed: &[TxHash],
    charge: AttemptCharge,
    keep_released: bool,
) -> BatchDisposition {
    let unspent = match charge {
        AttemptCharge::None => TxDisposition::Requeue,
        AttemptCharge::Excluded => TxDisposition::Exclude,
        AttemptCharge::Settlement => TxDisposition::Charge,
    };
    BatchDisposition {
        batch_id,
        refuse_at: Some(sync_height),
        txs: txs
            .iter()
            .map(|tx| {
                let fate = if landed.contains(&tx.hash) {
                    TxDisposition::Release
                } else {
                    unspent
                };
                (tx.hash, fate)
            })
            .collect(),
        keep_released,
    }
}

/// One fate for every tx of a batch, with nothing refused.
pub(super) fn whole_batch(
    batch_id: B256,
    txs: &[BatchTx],
    fate: TxDisposition,
    keep_released: bool,
) -> BatchDisposition {
    BatchDisposition {
        batch_id,
        refuse_at: None,
        txs: txs.iter().map(|tx| (tx.hash, fate)).collect(),
        keep_released,
    }
}

/// Split a partially settled batch's txs with the drain's stale test: a tx is
/// spent once its sender's nonce has moved past it. Also names the tx where L1
/// stopped: the first unspent outbound tx, else the first inbound tx if unspent
/// (a later inbound tx may only be stuck behind one that reverted and burned).
fn partial_disposition(
    txs: &[BatchTx],
    nonces: &HashMap<(Address, Direction), u64>,
) -> (Vec<TxHash>, Option<TxHash>) {
    let (unspent, spent) = partition_stale(txs.to_vec(), nonces);
    let culprit = unspent
        .iter()
        .find(|tx| tx.direction == Direction::Outbound)
        .or_else(|| {
            txs.iter()
                .find(|tx| tx.direction == Direction::Inbound)
                .filter(|first| unspent.iter().any(|tx| tx.hash == first.hash))
        })
        .map(|tx| tx.hash);
    (spent.into_iter().map(|tx| tx.hash).collect(), culprit)
}

impl<L2> Inner<L2>
where
    L2: BlockReader<Header = alloy_consensus::Header> + Send + Sync + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    /// Diagnostic-only handler for L1 events. State (cursor + reorg
    /// retreats) lives in the shared `L1CanonicalHead` written by the
    /// Deriver; here we just log own-vs-external batch attribution +
    /// flag the `expect_external_batches=false` violation when in
    /// sequenced mode.
    pub(super) fn on_l1_event(
        &self,
        event: &Result<L1Event, broadcast::error::RecvError>,
        our_address: alloy_primitives::Address,
    ) {
        match event {
            Ok(L1Event::BatchPosted { post, .. }) => {
                let l1_block_number = post.id.l1_block;
                let tx_hash = post.tx_hash;
                let submitter = post.sender;
                let is_ours = submitter == our_address;
                if is_ours {
                    event!(
                        name: "eez.composer.batch.confirmed",
                        Level::INFO,
                        l1_block_number,
                        tx_hash = %tx_hash,
                        "our batch landed on L1",
                    );
                } else {
                    // Only posts listing our rollup arrive here, so this one is
                    // a peer's. Log level by whether any rollup expects external
                    // batches.
                    let any_expects_external = self
                        .rollups
                        .values()
                        .any(|r| r.config.expect_external_batches);
                    if any_expects_external {
                        event!(
                            name: "eez.composer.batch.external",
                            Level::INFO,
                            l1_block_number,
                            tx_hash = %tx_hash,
                            submitter = %submitter,
                            "external batch landed (based mode)",
                        );
                    } else {
                        event!(
                            name: "eez.composer.batch.external.unexpected",
                            Level::ERROR,
                            l1_block_number,
                            tx_hash = %tx_hash,
                            submitter = %submitter,
                            "external batch landed in sequenced-mode rollup — someone else is sequencing our chain",
                        );
                    }
                }
            }
            Ok(L1Event::Reorg {
                common_ancestor_number,
                ..
            }) => {
                // L1 rolled out blocks. Any optimistic batch above the
                // retreated cursor lost its L1 backing — recover its
                // txs into the held pool for re-composition. The
                // Deriver independently retreats the cursor and the L2
                // head; `highest_l2_at_or_below_l1` reads the same
                // batch index it prunes, so this is order-independent.
                for (rollup_id, rollup) in &self.rollups {
                    let new_cursor = rollup
                        .l1_head
                        .highest_l2_at_or_below_l1(*common_ancestor_number)
                        .unwrap_or(0);
                    let rolled_out = rollup.optimistic.take_rolled_out(new_cursor);
                    let tx_count: usize = rolled_out.iter().map(|(_, txs)| txs.len()).sum();
                    if tx_count == 0 {
                        continue;
                    }
                    event!(
                        name: "eez.composer.optimistic.l1_reorg_recovery",
                        Level::WARN,
                        rollup_id,
                        common_ancestor = common_ancestor_number,
                        new_cursor,
                        tx_count,
                        "L1 reorg rolled out optimistic batches; re-queueing their user_txs",
                    );
                    // One pass, so the batches re-queue in height order.
                    let requeue = rolled_out
                        .iter()
                        .map(|(batch_id, txs)| {
                            whole_batch(*batch_id, txs, TxDisposition::Requeue, false)
                        })
                        .collect();
                    self.composer.dispose(*rollup_id, requeue);
                }
            }
            Ok(L1Event::Finalized { block_number, .. }) => {
                self.audit_finalized_batches(*block_number);
            }
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                event!(
                    name: "eez.composer.l1_events.lagged",
                    Level::WARN,
                    skipped,
                    "L1 event stream lagged",
                );
            }
            Err(broadcast::error::RecvError::Closed) => {
                event!(
                    name: "eez.composer.l1_events.closed",
                    Level::ERROR,
                    "L1 event stream closed",
                );
            }
        }
    }

    /// Finality audit: check each rollup's settled batches at or below the
    /// finalized L1 block before they are discarded.
    /// An inconclusive receipt lookup keeps the entry for the next audit instead of releasing it unaudited.
    fn audit_finalized_batches(&self, block_number: u64) {
        // Settled batches at or below L1 finality can never be
        // rolled out — but "Settled" is the observer's/cursor's
        // belief. Finality audit backstop: before discarding
        // each ledger entry, verify its postBatch receipt still
        // exists on L1. A missing receipt means a reorg rolled
        // the batch out and the L1Watcher missed it. The receipt checks
        // are async while `on_l1_event` is synchronous, so the audit
        // runs in a spawned task per rollup.
        for (rollup_id, rollup) in &self.rollups {
            let Some(fin_l2) = rollup.l1_head.highest_l2_at_or_below_l1(block_number) else {
                continue;
            };
            let finalized = rollup.optimistic.finalized_batches(fin_l2);
            if finalized.is_empty() {
                continue;
            }
            let rollup_id = *rollup_id;
            let submitter = self.submitter.clone();
            let composer = self.composer.clone();
            let optimistic = rollup.optimistic.clone();
            let authority = self.committer.journal().map(|j| j.authority());
            tokio::spawn(async move {
                let session = if let Some(c) = &authority {
                    match c.session().await {
                        Ok(s) => Some(s),
                        Err(_) => return,
                    }
                } else {
                    None
                };
                let mut audited = Vec::new();
                for (sync_height, post_batch_hash) in finalized {
                    let budget = authority
                        .as_ref()
                        .map_or(std::time::Duration::from_secs(30), |a| a.timeout());
                    let err = match tokio::time::timeout(
                        budget,
                        submitter.receipt_exists(post_batch_hash),
                    )
                    .await
                    {
                        Ok(Ok(included)) => {
                            audited.push((sync_height, post_batch_hash, included));
                            continue;
                        }
                        Ok(Err(error)) => error.to_string(),
                        Err(error) => error.to_string(),
                    };
                    event!(
                        name: "eez.composer.finality_audit.check_failed",
                        Level::ERROR,
                        rollup_id,
                        sync_height,
                        post_batch_hash = %post_batch_hash,
                        error = %err,
                        "finality-audit receipt lookup failed; retaining ledger entry for the next audit",
                    );
                }
                let _operation = if let Some(c) = &authority {
                    Some(c.operations().lock().await)
                } else {
                    None
                };
                if let (Some(c), Some(session)) = (&authority, session)
                    && !c.is_current(session)
                {
                    return;
                }
                let mut changed = false;
                for (sync_height, post_batch_hash, included) in audited {
                    let Some(txs) = optimistic.take_finalized(sync_height, post_batch_hash) else {
                        continue;
                    };
                    changed = true;
                    let all = |fate| vec![whole_batch(post_batch_hash, &txs, fate, false)];
                    if included {
                        composer.dispose(rollup_id, all(TxDisposition::Release));
                        event!(
                            name: "eez.composer.finality_audit.ok",
                            Level::DEBUG,
                            rollup_id,
                            sync_height,
                            post_batch_hash = %post_batch_hash,
                            "finalized batch audited: postBatch receipt present; ledger entry dropped",
                        );
                    } else {
                        event!(
                            name: "eez.composer.finality_audit.rolled_out",
                            Level::ERROR,
                            rollup_id,
                            sync_height,
                            post_batch_hash = %post_batch_hash,
                            tx_count = txs.len(),
                            "finalized batch has NO postBatch receipt on L1 — reorg rolled it out unobserved; re-queueing its user_txs (front)",
                        );
                        composer.dispose(rollup_id, all(TxDisposition::Requeue));
                    }
                }
                if !changed {
                    return;
                }
                if let (Some(c), Some(session)) = (&authority, session)
                    && let Err(error) = c.save_checkpoint(session).await
                {
                    c.pause();
                    tracing::warn!(%error, "could not commit finality audit");
                }
            });
        }
    }
}

impl<L2> Batcher<L2>
where
    L2: BlockReader<Header = alloy_consensus::Header>
        + StateProviderFactory
        + Send
        + Sync
        + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    /// Release the in-flight transactions of batches the cursor has confirmed,
    /// then run [`Self::recover_batches`].
    pub(super) async fn reconcile_slot_batches(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        cursor: u64,
    ) -> Option<RecoveryOutcome> {
        let newly_cursor_confirmed = rollup.optimistic.resolve_below_cursor(cursor);
        if newly_cursor_confirmed
            .iter()
            .any(|(_, txs)| !txs.is_empty())
        {
            // The ledger keeps settled batches until L1 finality, so their bodies stay.
            let release = newly_cursor_confirmed
                .iter()
                .map(|(batch_id, txs)| whole_batch(*batch_id, txs, TxDisposition::Release, true))
                .collect();
            self.inner.composer.dispose(rollup_id, release);
        }
        self.recover_batches(rollup_id, rollup, cursor).await
    }

    /// Dispose of a partially settled batch, then recover a failed one.
    /// `Some` when a failed batch was recovered, with whether the head moved.
    pub(super) async fn recover_batches(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        cursor: u64,
    ) -> Option<RecoveryOutcome> {
        // ── Failure recovery (Sync slot or per-tick hook) ────────────
        // The observer task only RECORDS verdicts; the destructive
        // recovery happens here, serialized with the Sequencer's own
        // commits (the slot loop is sequential — no commit can race
        // this) and with the Deriver (reconcile lock). By now the
        // failed Sync block has either committed (head ≥ height →
        // reorg it out) or permanently didn't (stale-parent bail —
        // nothing to roll back).
        if let Some(partial) = rollup.optimistic.partial_to_dispose(cursor) {
            // No rollback: the height is canonical, so this owes the slot
            // nothing beyond the tx disposition and the slot proceeds normally.
            self.recover_partial_batch(rollup_id, rollup, partial).await;
        }
        let failed = rollup.optimistic.failed_for_recovery(cursor)?;
        Some(self.recover_failed_batch(rollup_id, rollup, failed).await)
    }

    /// How many L2 blocks L1 has yet to record. Flat is healthy; monotonic
    /// growth is what every settlement stall looks like.
    pub(super) fn log_settlement_backlog(
        &self,
        rollup_id: u64,
        cursor: u64,
        sync_height: u64,
        gate_blocked: bool,
    ) {
        let backlog = sync_height.saturating_sub(cursor);
        let max_blocks = self.inner.emission.max_blocks;
        if backlog > max_blocks.saturating_mul(2) {
            event!(
                name: "eez.composer.settlement.backlog",
                Level::WARN,
                rollup_id,
                cursor,
                sync_height,
                backlog,
                gate_blocked,
                max_blocks,
                "settlement backlog past 2x the batch cap; L1 is falling behind L2",
            );
        } else {
            event!(
                name: "eez.composer.settlement.backlog",
                Level::INFO,
                rollup_id,
                cursor,
                sync_height,
                backlog,
                gate_blocked,
                "settlement backlog",
            );
        }
    }

    /// Sweep a partially settled batch once the Deriver has rebuilt it: the
    /// height stays canonical, so only the tx disposition is owed.
    ///
    /// A tx is spent once its sender's nonce has moved past it. Spent txs are
    /// released and the rest re-queue; the tx where L1 stopped, if known, alone
    /// is charged an attempt, since the ones behind it did nothing wrong. If any
    /// nonce cannot be read the batch waits for the next tick.
    async fn recover_partial_batch(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        partial: crate::optimistic::FailedBatch,
    ) {
        let sync_height = partial.sync_height;
        let Some(l1_tip) = rollup.l1_head.last_indexed() else {
            return;
        };
        let l2_head = self.inner.committer.last_header().hash();
        // A guess would drop a tx that must return, or re-queue one whose nonce
        // is gone and lose it on a later reorg.
        let Some(nonces) = self
            .source_nonces(
                rollup_id,
                rollup,
                &partial.txs,
                l1_tip.post.l1_block_hash,
                l2_head,
            )
            .await
        else {
            return;
        };
        // Keep slow nonce RPCs outside the reconcile guard. Deriver changes
        // the index and head under it, so validate the exact snapshots before
        // claiming the ledger entry or mutating the pool. A height check alone
        // misses a retreat followed by a same-height replacement.
        let _guard = self.inner.committer.begin_reconcile().await;
        if rollup.l1_head.cursor() < sync_height
            || rollup.l1_head.last_indexed().map(|tip| tip.post) != Some(l1_tip.post)
            || self.inner.committer.last_header().hash() != l2_head
        {
            event!(
                Level::INFO,
                rollup_id,
                sync_height,
                "partial settlement snapshot recheck failed; retaining txs for retry",
            );
            return; // Retain every tx for reorg recovery or a fresh disposition.
        }
        let (spent, culprit) = partial_disposition(&partial.txs, &nonces);
        // The cursor may cover a rival's batch. Nonces still decide what was
        // consumed, but only our own canonical post can justify a retry charge.
        let own_post = rollup.l1_head.contains_l1_tx(partial.post_batch_hash);
        let culprit = culprit.filter(|_| own_post);
        // Only spent txs can be stranded by a reorg; the re-queued ones are the
        // pool's again.
        let stranded: Vec<BatchTx> = partial
            .txs
            .iter()
            .filter(|tx| spent.contains(&tx.hash))
            .copied()
            .collect();
        // A reorg during the reads may have taken the batch and re-queued its
        // txs. Claim it before touching the pool.
        if !rollup
            .optimistic
            .claim_partial(sync_height, partial.post_batch_hash, stranded)
        {
            event!(
                Level::INFO,
                rollup_id,
                sync_height,
                "partial settlement left the ledger during disposition; leaving its txs alone",
            );
            return;
        }
        event!(
            name: "eez.composer.recovery.settled_partial",
            Level::INFO,
            event_name = "eez.composer.recovery.settled_partial",
            rollup_id,
            sync_height,
            own_post,
            txs = partial.txs.len(),
            spent = spent.len(),
            culprit = ?culprit,
            "partial settlement: spent txs are released, the rest re-queue",
        );
        let (charged, rest): (Vec<_>, Vec<_>) = partial
            .txs
            .into_iter()
            .partition(|tx| culprit == Some(tx.hash));
        // The ledger keeps the spent txs until L1 finality, so their bodies stay.
        let batch_id = partial.post_batch_hash;
        let composer = &self.inner.composer;
        let rest = recovered_disposition(
            batch_id,
            sync_height,
            &rest,
            &spent,
            AttemptCharge::None,
            true,
        );
        composer.dispose(rollup_id, vec![rest]);
        let charged = recovered_disposition(
            batch_id,
            sync_height,
            &charged,
            &[],
            AttemptCharge::Settlement,
            true,
        );
        composer.dispose(rollup_id, vec![charged]);
    }

    /// Read each sender's source nonce at the supplied L1 and L2 block hashes.
    /// The caller must revalidate these snapshots under the reconcile guard
    /// before applying disposition. Returns `None` unless every sender was read.
    async fn source_nonces(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        txs: &[BatchTx],
        l1_block: B256,
        head: B256,
    ) -> Option<HashMap<(Address, Direction), u64>> {
        let mut nonces = match rollup.l2_provider.state_by_block_hash(head) {
            Ok(state) => {
                source_nonces_in_state(state.as_ref(), rollup_id, txs, Direction::Outbound)
            }
            Err(error) => {
                event!(
                    name: "eez.composer.recovery.l2_head_unreadable",
                    Level::WARN,
                    rollup_id,
                    head = %head,
                    error = %error,
                    "L2 head state unreadable; partial settlement disposition waits",
                );
                return None;
            }
        };
        nonces.extend(
            inbound_source_nonces_for_recovery(
                &self.inner.posting.l1_provider,
                rollup_id,
                txs,
                alloy_eips::BlockId::hash(l1_block),
            )
            .await,
        );
        txs.iter()
            .all(|tx| nonces.contains_key(&(tx.sender, tx.direction)))
            .then_some(nonces)
    }

    /// Reorg a landed failed batch out, substitute an empty sibling (the shape
    /// a deriver rebuilds from L1), re-push its txs minus burned nonces.
    async fn recover_failed_batch(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        failed: crate::optimistic::FailedBatch,
    ) -> RecoveryOutcome {
        let sync_height = failed.sync_height;
        // Set when the sibling commit moves the head.
        let mut outcome = RecoveryOutcome::HeadUnchanged;
        let committer = &self.inner.committer;
        let landed = match self.recovered_tx_receipts(&failed.txs).await {
            Ok(landed) => landed,
            Err((tx_hash, err)) => {
                event!(
                    name: "eez.composer.recovery.receipt_check_failed",
                    Level::WARN,
                    rollup_id,
                    sync_height,
                    tx_hash = %tx_hash,
                    error = %err,
                    "user receipt lookup failed; retaining failed batch for retry",
                );
                return RecoveryOutcome::HeadUnchanged;
            }
        };
        // Reorg only if the failed block (or descendants) actually
        // became canonical. Rich Sync blocks carry unsettled
        // cross-chain effects; empty (minimal-path) blocks are
        // L1-independent and need no rollback.
        if !failed.txs.is_empty() {
            let guard = committer.begin_reconcile().await;
            // Cursor re-check UNDER the lock: the Deriver may have
            // canonicalized this very batch from L1 between the
            // observer's verdict and this slot (a false-failure
            // verdict, or the bundle landing later than observed).
            // Rolling back an L1-confirmed block would start a
            // recovery-vs-deriver war — the deriver restores it, we
            // roll it back again, and every postBatch in between
            // anchors against the wrong root.
            if rollup.l1_head.cursor() >= sync_height {
                // The cursor proves the height settled, not that these txs ran: a
                // rival or partial batch may have settled it. Back in the ledger
                // below the cursor, the entry goes to nonce disposition.
                event!(
                    name: "eez.composer.recovery.stale_verdict",
                    Level::WARN,
                    rollup_id,
                    sync_height,
                    cursor = rollup.l1_head.cursor(),
                    "failure verdict is stale — Deriver confirmed the height from L1; its txs go to nonce disposition",
                );
                return RecoveryOutcome::HeadUnchanged;
            }
            let head = committer.last_header();
            // Replace only the block that failed: another can hold its height after
            // an L1-reorg retreat, or when its commit bailed after the batch began.
            let replaces = head.number() >= sync_height
                && match rollup.l2_provider.block_hash(sync_height) {
                    Ok(hash) => hash == Some(failed.block),
                    Err(_) => {
                        return RecoveryOutcome::HeadUnchanged;
                    }
                };
            if !replaces {
                event!(
                    name: "eez.composer.recovery.not_committed",
                    Level::INFO,
                    rollup_id,
                    sync_height,
                    head = head.number(),
                    "failed Sync block is not canonical; nothing to roll back",
                );
            }
            // Still under the reconcile guard. Committed while the failed branch is
            // canonical, the sibling is a reorg, so reth's pool takes back its pure
            // L2 txs; its cross-chain ones are refused first, so the pool keeps
            // them out until the head passes the last dropped block by the
            // window. Those are the batch's outbound txs: every user tx of the
            // failed block follows a table load and is in the ledger, and no
            // block above it holds a table load, since the gate let no rich Sync
            // block past it. Head elsewhere → nothing to substitute.
            if replaces {
                let outbound = failed
                    .txs
                    .iter()
                    .filter(|tx| tx.direction == Direction::Outbound)
                    .map(|tx| tx.hash)
                    .collect();
                self.inner
                    .composer
                    .refuse(rollup_id, outbound, head.number());
            }
            if replaces || head.hash() == failed.parent.hash() {
                outcome = self
                    .replace_failed_sync_block(rollup_id, rollup, &failed, &guard)
                    .await;
            }
            // The failed block stays canonical until a sibling replaces it, so keep
            // the entry Failed for the next slot. A rewind would lose the pure L2 txs.
            if replaces && matches!(outcome, RecoveryOutcome::HeadUnchanged) {
                return RecoveryOutcome::HeadUnchanged;
            }
        }
        if !rollup
            .optimistic
            .finish_failed_recovery(sync_height, failed.post_batch_hash)
        {
            return outcome;
        }
        let exclusion_charged = failed.charge == AttemptCharge::Excluded
            && failed.txs.iter().any(|tx| !landed.contains(&tx.hash));
        let disposition = recovered_disposition(
            failed.post_batch_hash,
            sync_height,
            &failed.txs,
            &landed,
            failed.charge,
            // The ledger has dropped the batch.
            false,
        );
        self.inner.composer.dispose(rollup_id, vec![disposition]);
        if exclusion_charged {
            event!(
                name: "eez.composer.recovery.exclusion_charged",
                Level::INFO,
                event_name = "eez.composer.recovery.exclusion_charged",
                rollup_id,
                sync_height,
                post_batch_hash = %failed.post_batch_hash,
                "charged an exclusion to the recovered batch",
            );
        }
        outcome
    }

    /// Drop the local blocks above `safe` the way the Deriver retreats from an
    /// L1 reorg: commit an empty block in their place while they are still
    /// canonical. That is a reth reorg, so the L2 pool takes back their pure L2
    /// txs; a rewind would lose them. User txs of dropped Sync blocks are
    /// cross-chain, so they are refused rather than mined again as L2 calls.
    /// Rewinds only when nothing above `safe` can be replaced.
    pub async fn retreat_to(
        &self,
        safe: reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
    ) -> Result<(), String> {
        let committer = &self.inner.committer;
        let head = committer.last_header();
        let [(&rollup_id, rollup)] = self.inner.rollups.iter().collect::<Vec<_>>()[..] else {
            return Err("a retreat drives exactly one rollup".into());
        };
        if head.number() > safe.number() {
            match self
                .replace_above(rollup_id, rollup, &safe, head.number())
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) => event!(
                    name: "eez.composer.retreat.replace_failed",
                    Level::WARN,
                    rollup_id,
                    safe = safe.number(),
                    error = %error,
                    "empty-block retreat failed; rewinding instead",
                ),
            }
        }
        if committer.last_header().hash() != safe.hash() {
            committer.reorg_to(safe).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// The Deriver's `replace_above`: an existing empty child stays, since
    /// committing it again would unwind to it silently instead of reorging.
    async fn replace_above(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        safe: &reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
        head: u64,
    ) -> Result<(), String> {
        let l2 = rollup.l2_provider.as_ref();
        let block_time = self.inner.emission.timing.l2_block_time().as_secs();
        for number in safe.number()..head {
            let parent = if number == safe.number() {
                safe.clone()
            } else {
                l2.sealed_header(number)
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("no local L2 header {number}"))?
            };
            let built = build_sync_block(
                l2,
                &self.inner.evm_config,
                &parent,
                parent.timestamp().saturating_add(block_time),
                safe.beneficiary(),
                &[],
            )
            .map_err(|e| e.to_string())?;
            if l2.block_hash(number + 1).map_err(|e| e.to_string())? == Some(built.header.hash()) {
                continue;
            }
            let mut refused = Vec::new();
            for dropped in number + 1..=head {
                let txs = l2
                    .transactions_by_block(dropped.into())
                    .map_err(|e| e.to_string())?
                    .ok_or_else(|| format!("no local L2 block {dropped}"))?;
                let encoded: Vec<_> = txs.iter().map(Encodable2718::encoded_2718).collect();
                if encoded
                    .iter()
                    .any(|tx| tx.first() == Some(&eez_primitives::SYSTEM_TX_TYPE))
                {
                    refused.extend(
                        encoded
                            .iter()
                            .filter(|tx| tx.first() != Some(&eez_primitives::SYSTEM_TX_TYPE))
                            .map(alloy_primitives::keccak256),
                    );
                }
            }
            self.inner.composer.refuse(rollup_id, refused, head);
            // feed_witness=true: a produced block, posted with the next batch.
            self.inner
                .committer
                .commit_derived(built.payload, built.header, true)
                .await
                .map_err(|e| e.to_string())?;
            return Ok(());
        }
        Ok(())
    }

    /// Commit an empty sibling in place of the failed Sync block.
    async fn replace_failed_sync_block(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        failed: &crate::optimistic::FailedBatch,
        _reconcile: &tokio::sync::OwnedMutexGuard<()>,
    ) -> RecoveryOutcome {
        let sync_height = failed.sync_height;
        let committer = &self.inner.committer;
        let timestamp = failed
            .parent
            .timestamp()
            .saturating_add(self.inner.emission.timing.l2_block_time().as_secs());
        match build_sync_block(
            rollup.l2_provider.as_ref(),
            &self.inner.evm_config,
            &failed.parent,
            timestamp,
            rollup.config.fee_recipient,
            &[],
        ) {
            // feed_witness=true: a PRODUCED block — later historical
            // chunks need its witness in the store.
            Ok(built) => match committer.commit_produced(built.payload, built.header).await {
                Ok(_) => {
                    event!(
                        name: "eez.composer.recovery.substituted",
                        Level::WARN,
                        event_name = "eez.composer.recovery.substituted",
                        rollup_id,
                        sync_height,
                        timestamp,
                        "failed Sync block substituted with its empty sibling",
                    );
                    return RecoveryOutcome::HeadMoved;
                }
                Err(err) => event!(
                    name: "eez.composer.recovery.substitute_failed",
                    Level::ERROR,
                    rollup_id,
                    sync_height,
                    error = %err,
                    "empty-sibling commit failed",
                ),
            },
            Err(err) => event!(
                name: "eez.composer.recovery.substitute_failed",
                Level::ERROR,
                rollup_id,
                sync_height,
                error = %err,
                "empty-sibling build failed",
            ),
        }
        RecoveryOutcome::HeadUnchanged
    }

    /// Hashes of the failed batch's transactions that landed on L1; the
    /// first receipt lookup error, with its transaction, stops the scan.
    async fn recovered_tx_receipts(&self, txs: &[BatchTx]) -> Result<Vec<B256>, (B256, L1Error)> {
        let mut landed = Vec::new();
        for tx in txs {
            if self
                .inner
                .submitter
                .receipt_exists(tx.hash)
                .await
                .map_err(|err| (tx.hash, err))?
            {
                landed.push(tx.hash);
            }
        }
        Ok(landed)
    }
}

/// What the observer records for one bundle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BundleVerdict {
    /// L1 reached the claimed endpoint.
    Settled,
    /// L1 kept part of the batch; the height stays canonical.
    SettledPartial,
    /// L1 ran nothing of the batch. Apply this charge on rollback.
    Failed { charge: AttemptCharge },
    /// The post landed in `l1_block` but its settlement is unread; the cursor decides.
    Unresolved { l1_block: u64 },
}

/// The verdict L1's outcome gives. The relay's answer never decides it: only a
/// bundle the relay accepted is charged, and a skipped pinned slot or
/// `waive_charge` (the target block's timestamp differs from the pin, or the
/// node sent the bundle late) waives that. L1 picks the budget: a drop costs
/// an exclusion, a landed post that applied nothing an attempt.
pub(super) fn bundle_verdict(
    sent: &SentBundle,
    expected_final_root: B256,
    waive_charge: bool,
) -> BundleVerdict {
    let charged = sent.reply == RelayReply::Accepted && !waive_charge;
    let charge_if = |charge| if charged { charge } else { AttemptCharge::None };
    match &sent.outcome {
        SendOutcome::Included { settlement, .. }
            if settlement.final_state == Some(expected_final_root) =>
        {
            BundleVerdict::Settled
        }
        // The anchor names a candidate at THIS height, so any applied entry keeps
        // the height canonical; only an empty settlement leaves it unratified.
        SendOutcome::Included { settlement, .. } if !settlement.is_empty() => {
            BundleVerdict::SettledPartial
        }
        SendOutcome::Included { .. } => BundleVerdict::Failed {
            charge: charge_if(AttemptCharge::Settlement),
        },
        SendOutcome::Dropped {
            reason: DropReason::PinnedSlotSkipped,
            ..
        } => BundleVerdict::Failed {
            charge: AttemptCharge::None,
        },
        SendOutcome::Dropped { .. } => BundleVerdict::Failed {
            charge: charge_if(AttemptCharge::Excluded),
        },
        SendOutcome::IncludedUnread { l1_block, .. } => BundleVerdict::Unresolved {
            l1_block: *l1_block,
        },
    }
}

/// Reads of the target block's timestamp before its charge is waived.
const PIN_READ_ATTEMPTS: u32 = 3;

/// Whether L1 block `block` is missing or has a timestamp other than `pin`.
/// A read that keeps failing counts as a mismatch, which waives the charge.
async fn pin_mismatch(submitter: &Submitter, block: u64, pin: u64) -> bool {
    for attempt in 1..=PIN_READ_ATTEMPTS {
        match submitter.block_timestamp(block).await {
            Ok(timestamp) => return timestamp != Some(pin),
            Err(_) if attempt < PIN_READ_ATTEMPTS => {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            Err(_) => {}
        }
    }
    true
}

/// [`bundle_verdict`], with a charge at an `Exact` target waived when
/// `pin_mismatch` finds the target block's timestamp differs from the pin. A
/// drop and a landed post that applied nothing are both checked.
async fn pin_checked_verdict<F: std::future::Future<Output = bool>>(
    sent: &SentBundle,
    expected_final_root: B256,
    sent_late: bool,
    target: BundleTarget,
    pin_mismatch: impl FnOnce(u64, u64) -> F,
) -> BundleVerdict {
    let verdict = bundle_verdict(sent, expected_final_root, sent_late);
    // Only a charge can be waived, and only an Exact target carries a pin.
    if let (
        BundleVerdict::Failed {
            charge: AttemptCharge::Excluded | AttemptCharge::Settlement,
        },
        BundleTarget::Exact { block, timestamp },
    ) = (verdict, target)
        && pin_mismatch(block, timestamp).await
    {
        return bundle_verdict(sent, expected_final_root, true);
    }
    verdict
}

/// Background bundle observer — verdict recording ONLY. Marks the ledger
/// entry Settled or Failed; never mutates chain state. The destructive
/// Recovery for failed entries runs at the next Sync slot through
/// `Batcher::recover_failed_batch`, serialized with Sequencer commits.
///
/// "Settled" requires an `L2ExecutionPerformed` in the inclusion block
/// whose `newRoot` equals `expected_final_root` (the built Sync block's
/// root) — the leading immediate advancing L1 partway doesn't count.
/// `on_dispatch` runs when the bundle goes out. A bundle `sent_late` by the
/// node charges nothing.
pub(super) async fn observe_bundle_outcome(
    rollup_id: u64,
    sync_height: u64,
    bundle: Vec<Bytes>,
    // The verdict names this bundle, so it cannot land on a batch rebuilt at
    // the same height.
    post_batch_hash: alloy_primitives::TxHash,
    expected_final_root: B256,
    optimistic: Arc<OptimisticallyIncluded>,
    submitter: Submitter,
    target: BundleTarget,
    on_dispatch: impl FnOnce(),
    sent_late: bool,
    tip_budget: std::time::Duration,
    authority: Option<DeliveryAuthority>,
) {
    let tip_deadline =
        tokio::time::Instant::now() + tip_budget.min(std::time::Duration::from_millis(100));
    if let Some(a) = &authority
        && (!a.is_current() || a.authority.confirm(a.session).await.is_err())
    {
        return;
    }
    let outcome = if authority.is_some() {
        submitter
            .send_committed_bundle(
                &bundle,
                target,
                tip_deadline.saturating_duration_since(tokio::time::Instant::now()),
                on_dispatch,
            )
            .await
    } else {
        submitter.send_bundle(&bundle, target, on_dispatch).await
    };
    if authority.is_some()
        && let Err(error) = &outcome
    {
        tracing::warn!(%error, "committed delivery unresolved; retaining for observation");
        return;
    }
    let sent = match outcome {
        Ok(sent) => sent,
        Err(err) => {
            // Nothing reached the relay, so it says nothing about the txs.
            event!(
                name: "eez.composer.bundle.not_sent",
                Level::ERROR,
                rollup_id,
                sync_height,
                error = %err,
                "bundle was not sent; re-queueing transactions without charging an attempt",
            );
            optimistic.mark_failed(sync_height, post_batch_hash, AttemptCharge::None);
            return;
        }
    };
    let verdict = pin_checked_verdict(
        &sent,
        expected_final_root,
        sent_late,
        target,
        |block, pin| pin_mismatch(&submitter, block, pin),
    )
    .await;
    log_bundle_verdict(rollup_id, sync_height, &sent, verdict);
    if let Some(l1_block) = awaits_cursor(verdict, &sent.outcome, authority.is_some()) {
        watch_unresolved(
            rollup_id,
            sync_height,
            post_batch_hash,
            l1_block,
            &optimistic,
            &submitter,
            authority.as_ref(),
        )
        .await;
    } else {
        record_verdict(
            &optimistic,
            sync_height,
            post_batch_hash,
            Some(verdict),
            authority.as_ref(),
        )
        .await;
    }
}

/// The L1 block to watch from while the cursor decides the batch, or `None`
/// when the verdict can be recorded now. A committed delivery's settlement
/// read is only a hint ([`record_verdict`]), so its observer keeps running
/// until the cursor resolves the entry. Returning instead would leave the
/// delivery for takeover replay to re-observe on every controller tick.
fn awaits_cursor(verdict: BundleVerdict, outcome: &SendOutcome, committed: bool) -> Option<u64> {
    match (verdict, outcome) {
        (BundleVerdict::Unresolved { l1_block }, _) => Some(l1_block),
        (
            BundleVerdict::Settled | BundleVerdict::SettledPartial,
            SendOutcome::Included { l1_block, .. },
        ) if committed => Some(*l1_block),
        _ => None,
    }
}

/// How often an unresolved post is checked.
const UNRESOLVED_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

/// Wait while the batch is pending. A post L1 applied nothing of before the
/// cursor covered it fails without a charge: its receipt reverted, or its
/// receipt is gone and `l1_block`, where it landed, reads without it. A
/// successful receipt waits for the cursor; anything unread is read again.
pub(super) async fn watch_unresolved(
    rollup_id: u64,
    sync_height: u64,
    post_batch_hash: alloy_primitives::TxHash,
    l1_block: u64,
    optimistic: &OptimisticallyIncluded,
    submitter: &Submitter,
    authority: Option<&DeliveryAuthority>,
) {
    while optimistic.is_pending(sync_height, post_batch_hash) {
        if authority.is_some_and(|a| !a.is_current()) {
            return;
        }
        let failed = match submitter.receipt_status(post_batch_hash).await {
            // Back from the mempool after a reorg, it can land again and revert.
            Ok(Some(false)) => Some("the postBatch reverted on L1"),
            // A lagging provider answers no receipt too, but it cannot serve the block.
            Ok(None) => matches!(
                submitter.block_has_tx(l1_block, post_batch_hash).await,
                Ok(Some(false))
            )
            .then_some("the postBatch is no longer on L1"),
            Ok(Some(true)) | Err(_) => None,
        };
        if let Some(reason) = failed {
            event!(
                name: "eez.composer.bundle.unresolved_failed",
                Level::WARN,
                rollup_id,
                sync_height,
                post_batch_hash = %post_batch_hash,
                reason,
                "unresolved postBatch applied nothing on L1; failing the batch without charging an attempt",
            );
            record_verdict(
                optimistic,
                sync_height,
                post_batch_hash,
                Some(BundleVerdict::Failed {
                    charge: AttemptCharge::None,
                }),
                authority,
            )
            .await;
            return;
        }
        tokio::time::sleep(UNRESOLVED_POLL_INTERVAL).await;
    }
    record_verdict(optimistic, sync_height, post_batch_hash, None, authority).await;
}

fn log_bundle_verdict(rollup_id: u64, sync_height: u64, sent: &SentBundle, verdict: BundleVerdict) {
    let settled = verdict == BundleVerdict::Settled;
    let (reply, outcome) = (&sent.reply, &sent.outcome);
    match (verdict, outcome) {
        // Settled partially: the height stays canonical and the Deriver rebuilds the
        // block L1 named; only the unconsumed tail is owed a disposition.
        (BundleVerdict::SettledPartial, SendOutcome::Included { settlement, .. }) => event!(
            name: "eez.composer.bundle.observed",
            Level::WARN,
            event_name = "eez.composer.bundle.observed",
            rollup_id,
            sync_height,
            settled,
            applied_any = true,
            applied = ?settlement.applied_indices(),
            outcome = ?outcome,
            relay_reply = ?reply,
            "postBatch settled partially; L1 kept part of this batch",
        ),
        (BundleVerdict::Unresolved { .. }, _) => event!(
            name: "eez.composer.bundle.unresolved",
            Level::ERROR,
            rollup_id,
            sync_height,
            outcome = ?outcome,
            relay_reply = ?reply,
            "postBatch landed but its settlement is unreadable; leaving the batch pending for the cursor",
        ),
        (BundleVerdict::Failed { .. }, SendOutcome::Included { .. }) => event!(
            name: "eez.composer.bundle.observed",
            Level::ERROR,
            event_name = "eez.composer.bundle.observed",
            rollup_id,
            sync_height,
            settled,
            outcome = ?outcome,
            relay_reply = ?reply,
            "postBatch was included without the expected state transition; possible Composer/prover/settlement-contract disagreement",
        ),
        (_, SendOutcome::Dropped { .. }) => event!(
            name: "eez.composer.bundle.observed",
            Level::WARN,
            event_name = "eez.composer.bundle.observed",
            rollup_id,
            sync_height,
            settled,
            outcome = ?outcome,
            relay_reply = ?reply,
            "bundle was dropped before settlement; re-queueing transactions for recovery",
        ),
        _ => event!(
            name: "eez.composer.bundle.observed",
            Level::INFO,
            event_name = "eez.composer.bundle.observed",
            rollup_id,
            sync_height,
            settled,
            outcome = ?outcome,
            relay_reply = ?reply,
            "bundle outcome observed",
        ),
    }
}

/// The term that authorized the exact bytes; an old task may not record a
/// verdict after reconciliation has installed another term's checkpoint.
pub(super) struct DeliveryAuthority {
    pub(super) authority: Arc<dyn eez_driver::block_committer::Authority>,
    pub(super) session: eez_driver::block_committer::Session,
    pub(super) generation: u64,
    pub(super) id: String,
}

impl DeliveryAuthority {
    fn is_current(&self) -> bool {
        self.authority.generation() == self.generation && self.authority.is_current(self.session)
    }
}

pub(super) async fn record_verdict(
    optimistic: &OptimisticallyIncluded,
    height: u64,
    post: B256,
    verdict: Option<BundleVerdict>,
    authority: Option<&DeliveryAuthority>,
) {
    let _operation = if let Some(a) = authority {
        Some(a.authority.operations().lock().await)
    } else {
        None
    };
    if let Some(a) = authority
        && (!a.is_current() || !a.authority.has_delivery(&a.id))
    {
        return;
    }
    // RPC settlement reads are hints, not canonical application state. A reorg
    // can replace their block (even re-include the same post with another result)
    // while this observer waits for the lock. Keep the delivery replayable until
    // the Deriver's cursor has resolved the ledger and nonce disposition decides
    // which transactions ran. Committed observers wait for that in
    // `watch_unresolved` ([`awaits_cursor`]) and never pass a settlement here;
    // the guard keeps any future caller from applying one early.
    let verdict = if authority.is_some()
        && matches!(
            verdict,
            Some(BundleVerdict::Settled | BundleVerdict::SettledPartial)
        ) {
        if optimistic.is_pending(height, post) {
            return;
        }
        None
    } else {
        verdict
    };
    // A watcher can finish before a restore/reorg makes the delivery Pending
    // again. An empty verdict is not authority to discard that recovery work.
    if verdict.is_none() && optimistic.is_pending(height, post) {
        return;
    }
    match verdict {
        Some(BundleVerdict::Settled) => optimistic.mark_settled(height, post),
        Some(BundleVerdict::SettledPartial) => optimistic.mark_settled_partial(height, post),
        Some(BundleVerdict::Failed { charge }) => optimistic.mark_failed(height, post, charge),
        None => {}
        Some(BundleVerdict::Unresolved { .. }) => {
            unreachable!("unresolved verdict is still being observed")
        }
    }
    if let Some(a) = authority
        && let Err(error) = a.authority.retire(a.session, a.id.clone()).await
    {
        a.authority.pause();
        tracing::warn!(%error, "could not commit delivery outcome");
    }
}

/// Contains completed proofs inside the signed transactions. Replaying this
/// record never regenerates a proof, signs a transaction, or changes its target.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Delivery {
    pub rollup_id: u64,
    pub sync_height: u64,
    pub bundle: Vec<alloy_primitives::Bytes>,
    pub post_batch_hash: B256,
    pub expected_final_root: B256,
    pub target: eez_l1::BundleTarget,
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod recovery_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer::tests::held;
    use crate::held_pool::{HeldPool, HeldTx};
    use crate::in_flight::{InFlightBatches, MAX_BUNDLE_ATTEMPTS, MAX_EXCLUSIONS, dispose};

    /// The ledger's record of a held tx.
    fn record(sender: Address, direction: Direction, nonce: u64, hash_byte: u8) -> BatchTx {
        BatchTx::from(&held(sender, direction, nonce, hash_byte))
    }

    /// Recovery's disposition of `drained`, applied to the batch that carried them.
    fn dispose_recovered(
        pool: &HeldPool,
        drained: Vec<HeldTx>,
        landed: &[TxHash],
        charge: AttemptCharge,
    ) {
        let batch_id = B256::repeat_byte(0xba);
        let records: Vec<BatchTx> = drained.iter().map(BatchTx::from).collect();
        let batches = InFlightBatches::new();
        batches.begin(batch_id, drained);
        let disposition = recovered_disposition(batch_id, 100, &records, landed, charge, false);
        dispose(1, pool, &batches, vec![disposition]);
    }

    /// Every relay answer, L1 outcome and waiver: only an accepted, unwaived
    /// bundle is charged, and L1's outcome picks which budget.
    #[test]
    fn bundle_verdict_selects_the_retry_budget() {
        use eez_l1::scan::{AppliedEntry, EntryRole, Settlement};
        let root = B256::repeat_byte(0xaa);
        let applied = |final_state| {
            Settlement::new(
                vec![AppliedEntry {
                    entry_index: 0,
                    role: EntryRole::Anchor,
                }],
                Some(final_state),
                None,
                false,
            )
        };
        let included = |settlement| SendOutcome::Included {
            tx_hash: TxHash::ZERO,
            l1_block: 7,
            settlement,
        };
        let dropped = |reason| SendOutcome::Dropped {
            tx_hash: TxHash::ZERO,
            target_block: 7,
            reason,
        };
        let outcomes = [
            ("settled", included(applied(root))),
            ("partial", included(applied(B256::repeat_byte(0xbb)))),
            ("nothing applied", included(Settlement::NONE)),
            ("slot skipped", dropped(DropReason::PinnedSlotSkipped)),
            ("slot excluded", dropped(DropReason::PinnedSlotExcluded)),
            ("target passed", dropped(DropReason::TargetPassed)),
            (
                "unread",
                SendOutcome::IncludedUnread {
                    tx_hash: TxHash::ZERO,
                    l1_block: 7,
                    error: String::new(),
                },
            ),
        ];
        let replies = [
            RelayReply::Accepted,
            RelayReply::Rejected(String::new()),
            RelayReply::Unanswered(String::new()),
            RelayReply::Unsupported,
        ];
        for reply in &replies {
            for (case, outcome) in &outcomes {
                for waive_charge in [false, true] {
                    let sent = SentBundle {
                        reply: reply.clone(),
                        outcome: outcome.clone(),
                    };
                    let got = bundle_verdict(&sent, root, waive_charge);
                    let want = match *case {
                        "settled" => BundleVerdict::Settled,
                        "partial" => BundleVerdict::SettledPartial,
                        "unread" => BundleVerdict::Unresolved { l1_block: 7 },
                        "nothing applied" if !waive_charge && *reply == RelayReply::Accepted => {
                            BundleVerdict::Failed {
                                charge: AttemptCharge::Settlement,
                            }
                        }
                        "slot excluded" | "target passed"
                            if !waive_charge && *reply == RelayReply::Accepted =>
                        {
                            BundleVerdict::Failed {
                                charge: AttemptCharge::Excluded,
                            }
                        }
                        _ => BundleVerdict::Failed {
                            charge: AttemptCharge::None,
                        },
                    };
                    assert_eq!(got, want, "{reply:?} {case} waive_charge={waive_charge}");
                }
            }
        }
    }

    /// A landed post that applied nothing is charged an attempt only if the
    /// target block's timestamp matches the pin.
    #[tokio::test]
    async fn empty_settlement_checks_the_pin_before_charging() {
        let sent = SentBundle {
            reply: RelayReply::Accepted,
            outcome: SendOutcome::Included {
                tx_hash: TxHash::ZERO,
                l1_block: 9,
                settlement: eez_l1::scan::Settlement::NONE,
            },
        };
        let target = BundleTarget::Exact {
            block: 9,
            timestamp: 1,
        };
        for (mismatch, want) in [
            (false, AttemptCharge::Settlement),
            (true, AttemptCharge::None),
        ] {
            let got = pin_checked_verdict(&sent, B256::ZERO, false, target, |block, pin| {
                assert_eq!((block, pin), (9, 1));
                std::future::ready(mismatch)
            })
            .await;
            assert_eq!(
                got,
                BundleVerdict::Failed { charge: want },
                "pin_mismatch={mismatch}"
            );
        }
    }

    /// The safety property: a spent nonce is released and never re-queued; an
    /// unspent one must come back.
    #[test]
    fn a_partial_settlement_releases_what_landed_and_requeues_only_the_tail() {
        let pool = crate::HeldPool::new();
        let sender = Address::repeat_byte(0x11);
        for (nonce, byte) in [(1u64, 0xA1u8), (2, 0xA2), (3, 0xA3)] {
            pool.push_contiguous(held(sender, Direction::Inbound, nonce, byte), 1)
                .unwrap();
        }
        let drained = pool.pop_n(3);
        assert_eq!(drained.len(), 3);

        // L1 consumed the first two entries; the third never ran.
        let landed = [TxHash::repeat_byte(0xA1), TxHash::repeat_byte(0xA2)];
        dispose_recovered(&pool, drained, &landed, AttemptCharge::None);

        let queued = pool.pop_all();
        assert_eq!(
            queued.iter().map(|t| t.hash).collect::<Vec<_>>(),
            vec![TxHash::repeat_byte(0xA3)],
            "only the unconsumed tail is re-queued; burned nonces are not",
        );
        assert_eq!(
            queued[0].attempts, 0,
            "an uncharged disposition leaves attempts alone",
        );
    }

    /// A tx is spent once its sender's nonce moves past it, in either
    /// direction; of the rest, the first outbound one is where L1 stopped.
    #[test]
    fn partial_disposition_splits_by_nonce_and_names_the_first_unspent() {
        let (a, b) = (Address::repeat_byte(0x0A), Address::repeat_byte(0x0B));
        let kept_out = record(a, Direction::Outbound, 5, 0x01);
        let cut_out = record(a, Direction::Outbound, 6, 0x02);
        let included_in = record(b, Direction::Inbound, 3, 0x03);
        let dropped_in = record(b, Direction::Inbound, 4, 0x04);
        // Pool order puts an inbound tx first; batch order still leads with outbound.
        let txs = [included_in, kept_out, cut_out, dropped_in];
        let nonces = HashMap::from([((a, Direction::Outbound), 6), ((b, Direction::Inbound), 4)]);

        let (spent, culprit) = partial_disposition(&txs, &nonces);
        assert_eq!(spent, vec![included_in.hash, kept_out.hash]);
        assert_eq!(culprit, Some(cut_out.hash));
    }

    /// With every outbound tx kept, the cut is at the first unspent inbound
    /// one — a reverting tx the builder dropped instead of including.
    #[test]
    fn partial_disposition_falls_back_to_the_first_unspent_inbound() {
        let (a, b) = (Address::repeat_byte(0x0A), Address::repeat_byte(0x0B));
        let kept_out = record(a, Direction::Outbound, 5, 0x01);
        let dropped_in = record(b, Direction::Inbound, 4, 0x04);
        let behind_in = record(b, Direction::Inbound, 5, 0x05);
        let txs = [kept_out, dropped_in, behind_in];
        let nonces = HashMap::from([((a, Direction::Outbound), 6), ((b, Direction::Inbound), 4)]);

        let (spent, culprit) = partial_disposition(&txs, &nonces);
        assert_eq!(spent.len(), 1, "only the kept outbound tx");
        assert_eq!(culprit, Some(dropped_in.hash), "not the tx behind it");
    }

    /// The first inbound tx failed but was included, so its nonce burned; the
    /// unspent one behind it only got stuck, and must not be charged for it.
    #[test]
    fn partial_disposition_spares_an_inbound_tx_stuck_behind_a_burned_one() {
        let b = Address::repeat_byte(0x0B);
        let reverted_in = record(b, Direction::Inbound, 3, 0x03);
        let stuck_in = record(b, Direction::Inbound, 4, 0x04);
        let txs = [reverted_in, stuck_in];
        let nonces = HashMap::from([((b, Direction::Inbound), 4)]);

        let (spent, culprit) = partial_disposition(&txs, &nonces);
        assert_eq!(spent, vec![reverted_in.hash]);
        assert_eq!(
            culprit, None,
            "the burned tx already paid; nobody else is charged"
        );
    }

    /// When every tx is spent, as on a builder that includes reverting txs,
    /// nothing re-queues and nobody is charged.
    #[test]
    fn partial_disposition_charges_nobody_when_every_nonce_is_spent() {
        let a = Address::repeat_byte(0x0A);
        let txs = [
            record(a, Direction::Inbound, 1, 0x01),
            record(a, Direction::Inbound, 2, 0x02),
        ];
        let nonces = HashMap::from([((a, Direction::Inbound), 3)]);

        let (spent, culprit) = partial_disposition(&txs, &nonces);
        assert_eq!(spent.len(), 2);
        assert_eq!(culprit, None);
    }

    /// A burned nonce must release its reservation, else the resubmission is
    /// blocked. Probed with a different hash, since re-pushing one is idempotent.
    #[test]
    fn a_burned_nonce_releases_its_in_flight_reservation() {
        let pool = crate::HeldPool::new();
        let sender = Address::repeat_byte(0x22);
        pool.push_contiguous(held(sender, Direction::Inbound, 1, 0xB1), 1)
            .unwrap();
        let drained = pool.pop_n(1);

        let resubmission = held(sender, Direction::Inbound, 1, 0xB2);
        assert!(
            pool.push_contiguous(resubmission.clone(), 1).is_err(),
            "an in-flight reservation must block the nonce before disposition",
        );

        dispose_recovered(
            &pool,
            drained,
            &[TxHash::repeat_byte(0xB1)],
            AttemptCharge::None,
        );
        pool.push_contiguous(resubmission, 1)
            .expect("the nonce must be free once the burned tx releases its reservation");
        assert_eq!(pool.len(), 1);
    }

    /// The eviction backstop still applies where the bundle genuinely failed and
    /// we cannot tell whose fault it was.
    #[test]
    fn a_charged_attempt_still_evicts_at_the_cap() {
        let pool = crate::HeldPool::new();
        let sender = Address::repeat_byte(0x44);
        let mut tx = held(sender, Direction::Inbound, 1, 0xD1);
        tx.attempts = MAX_BUNDLE_ATTEMPTS - 1;
        pool.push_contiguous(tx, 1).unwrap();
        let drained = pool.pop_n(1);

        dispose_recovered(&pool, drained, &[], AttemptCharge::Settlement);
        assert_eq!(pool.len(), 0, "at MAX_BUNDLE_ATTEMPTS the tx is evicted");
        assert!(
            pool.refused().refuses(&TxHash::repeat_byte(0xD1)),
            "an evicted tx stays refused, so reth cannot re-add it from the dropped block",
        );
    }

    #[test]
    fn settlement_charge_preserves_exclusions_and_none_preserves_both_counters() {
        let pool = HeldPool::new();
        let mut tx = held(Address::repeat_byte(0xa), Direction::Inbound, 0, 1);
        tx.exclusions = MAX_EXCLUSIONS - 1;
        let hash = tx.hash;
        dispose_recovered(&pool, vec![tx], &[], AttemptCharge::Settlement);
        let queued = pool.pop_all();
        assert_eq!(queued.len(), 1);
        assert_eq!(
            (queued[0].hash, queued[0].attempts, queued[0].exclusions),
            (hash, 1, MAX_EXCLUSIONS - 1)
        );
        dispose_recovered(&pool, queued, &[], AttemptCharge::None);
        let queued = pool.pop_all();
        assert_eq!(queued.len(), 1);
        assert_eq!(
            (queued[0].hash, queued[0].attempts, queued[0].exclusions),
            (hash, 1, MAX_EXCLUSIONS - 1)
        );
    }

    #[test]
    fn excluded_drops_do_not_use_the_settlement_bound() {
        let pool = HeldPool::new();
        let mut tx = held(Address::repeat_byte(0xa), Direction::Inbound, 0, 1);
        tx.attempts = MAX_BUNDLE_ATTEMPTS - 1;
        let hash = tx.hash;
        let mut queued = vec![tx];
        for exclusions in 1..=3 {
            dispose_recovered(&pool, queued, &[], AttemptCharge::Excluded);
            queued = pool.pop_all();
            assert_eq!(queued.len(), 1, "exclusion {exclusions} evicted the tx");
            assert_eq!(
                (queued[0].hash, queued[0].attempts, queued[0].exclusions),
                (hash, MAX_BUNDLE_ATTEMPTS - 1, exclusions)
            );
        }
    }
}
