//! The batcher: price the L1 post, build and prove the postBatch, sign it, send the bundle.

use std::sync::Arc;

use alloy_eips::Encodable2718;
use alloy_primitives::{Address, B256, Bytes, U256};
use alloy_sol_types::SolCall;
use eez_driver::{
    BundleRelease, L1BlockRef, MAX_BLOCKS_PER_BATCH, RollupTiming, SyncSlotBlock, SyncSlotMode,
    witness::{ExecutionWitnessMode, block_witness},
};
use eez_l1::{BundleTarget, Submitter};
use eez_prover::{ActionableProverFailure, BlockWitness, ProverError, ProvingContext};
use eez_timing::{SharedClock, millis};
use reth_primitives_traits::{AlloyBlockHeader, Block, BlockBody};
use reth_storage_api::{BlockReader, BlockSource, StateProviderFactory, TransactionsProvider};
use tracing::{Level, event};

use super::blob::{BlobCarrier, finish_blob_carrier, start_blob_sidecar, target_blob_limit};
use super::budget::{
    BatchBudget, BlobBytes, DEFAULT_MAX_POSTBATCH_GAS, blob_stream_len, calldata_floor_gas,
    min_viable_postbatch_gas,
};
use super::post_batch::{
    apply_attestations, attestation_error, batch_range, build_da_payload, build_settlement_batch,
    encode_da, pinned_reads, postbatch_gas_with_floor,
};
use super::recovery::observe_bundle_outcome;
use super::{
    Batcher, CandidateOutcome, ComposerConfigError, L1Posting, RichSyncBlock, SlotTarget,
    SyncDrain, SyncTicket,
};
use crate::attestation_quorum::assign_proof_systems;
use crate::disposition::BatchTx;
use crate::local::{SyncCandidates, build_sync_block};
use crate::optimistic::{AttemptCharge, OptimisticallyIncluded};
use crate::prover_retry::{
    CutoffMissed, ProofError, actionable_held_tx, charges_attempt, partition_retryable,
};
use crate::rollup::{CommittedRange, RollupState};

/// The L1 targets of a slot's postBatch and of a cap-triggered historical
/// chunk. Steady bundles pin both block and timestamp. Catch-up markers take
/// the next available block so an L1 reorg cannot strand them, while their
/// historical chunks name the child of `l1_parent` without a timestamp pin. An
/// empty-mode block has missed that child, so it pins nothing.
pub(super) fn bundle_targets_for_slot(
    l1_parent: L1BlockRef,
    timestamp: u64,
    mode: SyncSlotMode,
) -> (BundleTarget, BundleTarget) {
    let block = l1_parent.number + 1;
    match mode {
        SyncSlotMode::Steady => (
            BundleTarget::Exact { block, timestamp },
            BundleTarget::ExactBlock { block },
        ),
        SyncSlotMode::Catchup => (BundleTarget::NextBlock, BundleTarget::ExactBlock { block }),
        SyncSlotMode::Empty => (BundleTarget::NextBlock, BundleTarget::NextBlock),
    }
}

/// What the Sync-slot decision reads, gathered once recovery has run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SlotInputs {
    /// How the Sequencer produces the slot.
    pub(super) mode: SyncSlotMode,
    /// The ledger holds a postBatch above the cursor that is not yet resolved.
    pub(super) batch_in_flight: bool,
    /// Why no blob post can land now. `None` when one can, when posting
    /// calldata, or when the slot cannot post ([`slot_can_post`]).
    pub(super) blob_fee_error: Option<String>,
    /// The L1-confirmed cursor.
    pub(super) cursor: u64,
    /// The height of the slot's Sync block.
    pub(super) sync_height: u64,
    /// Cap on a batch's block span.
    pub(super) max_blocks: u64,
}

/// What a Sync slot emits, decided before any block is built.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SlotEmission {
    /// An empty Sync block that posts nothing.
    EmptyBlock(NoPostReason),
    /// A historical chunk that settles a bounded prefix of the backlog, then an
    /// empty Sync block that posts nothing.
    HistoricalChunk,
    /// A minimal postBatch on an empty Sync block.
    MinimalBatch,
    /// A ticket for the composer. Its answer decides between a rich Sync block
    /// and a minimal postBatch on an empty one.
    Ticket,
}

/// Why a Sync slot's empty block posts nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum NoPostReason {
    /// The previous postBatch is not yet resolved.
    BatchInFlight,
    /// No blob post can land; holds why.
    BlobFeeUnavailable(String),
    /// The block cannot carry a batch in its L1 slot ([`SyncSlotMode::Empty`]):
    /// its trigger came too late, or none came by its timestamp.
    MissesL1Slot,
}

/// What a Sync slot emits. The checks run in order; the first that holds decides.
pub(super) fn slot_emission(inputs: SlotInputs) -> SlotEmission {
    let SlotInputs {
        mode,
        batch_in_flight,
        blob_fee_error,
        cursor,
        sync_height,
        max_blocks,
    } = inputs;

    // ── One-in-flight gate ───────────────────────────────────────
    // Emit a postBatch only once the previous resolves — FAILED
    // (observer verdict) or CURSOR-CONFIRMED (Deriver advanced
    // `l1_head.cursor()` past its Sync height). Two overlapping
    // bundles share the same `from` cursor; the second hits
    // `StateRootMismatch` and burns its user_txs' nonces. Gating on
    // the DERIVER's cursor (not the observer's faster verdict) also
    // keeps the next bundle's `posted` read fresh.
    //
    // While blocked the slot still gets its (empty) Sync block — L2
    // cadence is unconditional; the next postBatch covers it.
    if batch_in_flight {
        return SlotEmission::EmptyBlock(NoPostReason::BatchInFlight);
    }
    // Over the fee cap no blob post can land, so nothing is composed until
    // the fee falls; held transactions wait uncharged.
    if let Some(error) = blob_fee_error {
        return SlotEmission::EmptyBlock(NoPostReason::BlobFeeUnavailable(error));
    }

    // ── Bounded emission ─────────────────────────────────────────
    // A stall holds `cursor` still while the head keeps cadence, growing the
    // range by K a slot until the signer's window wedges it.
    if sync_height.saturating_sub(cursor) > max_blocks {
        return SlotEmission::HistoricalChunk;
    }

    match mode {
        // Empty: the block missed its L1 slot, so suppress PINNED emission
        // only. Ordered after bounded emission on purpose — this path
        // supplies NextBlock, so its historical chunk carries no pin and
        // remains valid; checking first would starve a chronically late node
        // (slow prover, relay latency) of settlement entirely.
        SyncSlotMode::Empty => SlotEmission::EmptyBlock(NoPostReason::MissesL1Slot),
        // Catchup: structural-only — skip the drain, emit a minimal postBatch
        // (cross-chain stays pooled for the next Steady slot).
        SyncSlotMode::Catchup => SlotEmission::MinimalBatch,
        SyncSlotMode::Steady => SlotEmission::Ticket,
    }
}

/// Whether [`slot_emission`] can emit a post if the blob fee allows: not with
/// a batch in flight, nor on a [`SyncSlotMode::Empty`] slot whose range is at
/// or under the cap. Only a slot that can post reads the fee.
pub(super) fn slot_can_post(inputs: &SlotInputs) -> bool {
    !inputs.batch_in_flight
        && (inputs.mode != SyncSlotMode::Empty
            || inputs.sync_height.saturating_sub(inputs.cursor) > inputs.max_blocks)
}

/// Emission bounds, resolved once at construction. `timing` is here for its
/// `k()` — the grid the historical chunk boundary snaps to.
#[derive(Debug, Clone, Copy)]
pub(super) struct EmissionLimits {
    pub(super) timing: RollupTiming,
    /// Cap on a batch's block span, `cursor+1 ..= terminal`.
    pub(super) max_blocks: u64,
    /// Gas limit every postBatch is signed with, and the cap the drain uses.
    pub(super) max_gas: u64,
    /// Cap on held transactions attempted in one bundle.
    pub(super) max_user_txs: usize,
    /// Configured attesters: a batch may carry a proof from each.
    pub(super) attesters: u64,
}

impl EmissionLimits {
    pub(super) fn from_env(timing: RollupTiming, attesters: u64) -> Self {
        // Absent, malformed, and zero all mean "unset" — fall back to the default.
        let read_var = |var: &str| {
            std::env::var(var)
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|&n| n > 0)
        };
        let k = u64::from(timing.k());
        let requested_blocks = read_var("EEZ_MAX_BLOCKS_PER_BATCH");
        let requested_gas = read_var("EEZ_MAX_POSTBATCH_GAS");
        let max_user_txs = read_var("EEZ_MAX_USER_TXS_PER_BUNDLE")
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(50);
        let max_blocks = grid_aligned_cap(requested_blocks.unwrap_or(MAX_BLOCKS_PER_BATCH), k);
        let max_gas = clamp_max_postbatch_gas(
            requested_gas.unwrap_or(DEFAULT_MAX_POSTBATCH_GAS),
            attesters,
        );
        // The one place the effective bounds are visible, adjusted or not.
        event!(
            name: "eez.composer.emission.limits",
            Level::INFO,
            max_blocks,
            max_gas,
            max_user_txs,
            k,
            requested_blocks = ?requested_blocks,
            requested_gas = ?requested_gas,
            "emission bounds: at most {max_blocks} blocks and {max_gas} gas per postBatch",
        );
        Self {
            timing,
            max_blocks,
            max_gas,
            max_user_txs,
            attesters,
        }
    }
}

/// Largest multiple of `k` not above `requested`, never below one `k`.
const fn grid_aligned_cap(requested: u64, k: u64) -> u64 {
    if k == 0 {
        return requested; // RollupTiming::validate rejects K < 2 upstream
    }
    let aligned = requested - requested % k;
    if aligned == 0 { k } else { aligned }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum PreparePostBatchError {
    #[error("{0}")]
    Build(String),
    /// The slot's proof-start cutoff passed before the proof started: the
    /// postBatch could not be built in time, whatever its txs.
    #[error("{0}")]
    CutoffMissed(CutoffMissed),
    #[error("prover.prove: {0}")]
    Prover(#[source] ProverError),
    #[error("prover rejected {0}")]
    Actionable(ActionableProverFailure),
}

impl From<String> for PreparePostBatchError {
    fn from(error: String) -> Self {
        Self::Build(error)
    }
}

impl From<&str> for PreparePostBatchError {
    fn from(error: &str) -> Self {
        Self::Build(error.to_owned())
    }
}

/// Both ends are unusable and clamp to the default: above it no tx is valid
/// (EIP-7825), and below [`min_viable_postbatch_gas`] for `attesters` proofs
/// every emission path refuses forever.
fn clamp_max_postbatch_gas(requested: u64, attesters: u64) -> u64 {
    let min_viable = min_viable_postbatch_gas(attesters);
    if (min_viable..=DEFAULT_MAX_POSTBATCH_GAS).contains(&requested) {
        return requested;
    }
    event!(
        name: "eez.composer.emission.gas_budget_clamped",
        Level::ERROR,
        requested,
        clamped_to = DEFAULT_MAX_POSTBATCH_GAS,
        min_viable,
        "EEZ_MAX_POSTBATCH_GAS is out of range (must leave room for the drain margin plus one held tx, and stay within the EIP-7825 tx gas cap) — clamping to the default",
    );
    DEFAULT_MAX_POSTBATCH_GAS
}

pub(super) fn ensure_submission_identity(
    submitter_poster: Address,
    post_batch_signer: Address,
) -> Result<(), ComposerConfigError> {
    if submitter_poster != post_batch_signer {
        return Err(ComposerConfigError::SubmissionIdentityMismatch {
            submitter_poster,
            post_batch_signer,
        });
    }
    Ok(())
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
    /// Steady Sync slot: hand the composer a ticket naming `l1_parent`, then
    /// settle what it composes — a rich Sync block, else a minimal postBatch on
    /// an empty one.
    pub(super) async fn steady_slot(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        slot: SlotTarget<'_>,
        l1_parent: L1BlockRef,
        cursor: u64,
    ) -> Option<SyncSlotBlock> {
        let ctx = &self.inner.posting;
        let parent_number = slot.parent_header.number();
        let timestamp = slot.timestamp;
        let ticket = SyncTicket {
            rollup_id,
            parent: slot.parent_header.clone(),
            timestamp,
            l1_parent,
            target: slot.bundle_target,
            budget: self.batch_budget(rollup_id, rollup, slot).await,
            cursor,
        };
        let built = match self.inner.composer.compose_sync(ticket).await {
            Ok(SyncDrain { drained, block }) => {
                let built = match block {
                    // Boxed: proving keeps the block and its witnesses alive
                    // across awaits, past the inline-size budget.
                    Some(rich) => {
                        Box::pin(self.stage_rich_block(ctx, rollup_id, rollup, slot, rich)).await
                    }
                    None => {
                        self.dispatch_minimal_postbatch(ctx, rollup_id, rollup, slot)
                            .await
                    }
                };
                built.map(|built| (drained, built))
            }
            Err(err) => Err(err),
        };
        match built {
            Ok((drained_count, Some(built))) => {
                event!(
                    name: "eez.composer.sync_slot.built",
                    Level::INFO,
                    rollup_id,
                    tx_count = drained_count,
                    parent_number,
                    timestamp,
                    "built Sync block carrying {{tx_count}} held tx(s)",
                );
                Some(built)
            }
            Ok((_, None)) => None,
            Err(err) => {
                // No rich Sync block, its txs held, or charged, by the
                // composer that drained them; a minimal postBatch does not fail.
                event!(
                    name: "eez.composer.cc_compose.failed",
                    Level::ERROR,
                    rollup_id,
                    error = %err,
                    "cross-chain compose failed; the Sequencer commits a fallback Sync block",
                );
                None
            }
        }
    }

    /// Prove and stage a rich Sync block's postBatch, telling the composer what
    /// became of the candidate. A candidate not staged may come back replaced,
    /// by the rest recomposed without a named culprit or by another composer's
    /// answer, and is prepared again; otherwise the slot degrades to a minimal
    /// postBatch.
    async fn stage_rich_block(
        &self,
        ctx: &L1Posting,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        slot: SlotTarget<'_>,
        mut rich: RichSyncBlock,
    ) -> Result<Option<SyncSlotBlock>, String> {
        let SlotTarget {
            parent_header,
            bundle_target,
            ..
        } = slot;
        let composer = &self.inner.composer;
        let postbatch_raw = loop {
            let comp_refs: Vec<&eez_protocol::Composition> = rich
                .compositions
                .iter()
                .map(|(composition, _)| composition)
                .collect();
            // Per-slot phase: one merge over all survivor compositions, now that
            // the built block's state root and per-effect roots exist.
            let outcome = match self
                .prepare_post_batch_raw(
                    ctx,
                    rollup_id,
                    &comp_refs,
                    parent_header,
                    &rich.header,
                    Some(&rich.block),
                    &rich.candidates,
                    &rich.outbound_entries,
                    &rich.outbound_user_txs,
                    rich.outbound_target_gas,
                    bundle_target,
                    Some(rich.l1_context),
                )
                .await
                .and_then(|raw| {
                    raw.ok_or_else(|| {
                        PreparePostBatchError::Build(
                            "range exceeds the postBatch gas or blob budget; bounded chunks cover it"
                                .into(),
                        )
                    })
                }) {
                Ok(r) => break r,
                Err(PreparePostBatchError::Actionable(failure)) => {
                    let culprit = actionable_held_tx(
                        failure,
                        &rich.txs,
                        rich.outbound_entries.len(),
                        &rich.compositions,
                    )
                    .copied();
                    if let Some(poison) = culprit {
                        let (retry, _) = partition_retryable(rich.txs.clone(), &poison);
                        event!(
                            name: "eez.composer.prover.poison_ejected",
                            Level::ERROR,
                            rollup_id,
                            failure = %failure,
                            tx_hash = %poison.hash,
                            sender = %poison.sender,
                            direction = ?poison.direction,
                            nonce = poison.nonce,
                            retrying = retry.len(),
                            "prover attributed the rejection to one held transaction; evicting its nonce-chain suffix for liveness; a valid transaction here indicates a Composer/prover disagreement",
                        );
                    } else {
                        event!(
                            name: "eez.composer.prover.actionable_unresolved",
                            Level::ERROR,
                            rollup_id,
                            failure = %failure,
                            "validated proof failure has no matching HeldTx; counting one opaque settlement failure and degrading to minimal postBatch",
                        );
                    }
                    CandidateOutcome::Rejected {
                        culprit: culprit.map(|tx| tx.hash),
                        budget: self.batch_budget(rollup_id, rollup, slot).await,
                    }
                }
                Err(PreparePostBatchError::Prover(error)) if error.retryable_kind().is_some() => {
                    event!(
                        name: "eez.composer.phase2.prepare_failed",
                        Level::WARN,
                        rollup_id,
                        error = %error,
                        retryable = true,
                        failure_class = "expected_transient",
                        "transient proof episode failed; recovering candidates and degrading to minimal postBatch",
                    );
                    CandidateOutcome::ProverFailed {
                        charge_attempt: charges_attempt(&error),
                    }
                }
                Err(PreparePostBatchError::Prover(error)) => {
                    event!(
                        name: "eez.composer.phase2.prepare_failed",
                        Level::ERROR,
                        rollup_id,
                        error = %error,
                        retryable = false,
                        failure_class = "unexpected_disagreement",
                        "unexpected proof rejection; possible Composer/prover disagreement; counting one opaque settlement failure and degrading to minimal postBatch",
                    );
                    CandidateOutcome::Rejected {
                        culprit: None,
                        budget: self.batch_budget(rollup_id, rollup, slot).await,
                    }
                }
                Err(PreparePostBatchError::Build(error)) => {
                    event!(
                        name: "eez.composer.phase2.prepare_failed",
                        Level::WARN,
                        rollup_id,
                        error,
                        "postBatch construction failed; its txs stay held, uncharged, and the slot degrades to a minimal postBatch",
                    );
                    CandidateOutcome::NotPosted
                }
                // The block reached the prover too late, which says nothing of
                // its txs.
                Err(PreparePostBatchError::CutoffMissed(missed)) => {
                    event!(
                        name: "eez.composer.phase2.prepare_failed",
                        Level::WARN,
                        rollup_id,
                        error = %missed,
                        "the rich Sync block reached the prover after the proof-start cutoff; its txs stay held, uncharged, and the slot degrades to a minimal postBatch",
                    );
                    CandidateOutcome::NotPosted
                }
            };
            let recompose = matches!(
                outcome,
                CandidateOutcome::Rejected {
                    culprit: Some(_),
                    ..
                }
            );
            match composer.candidate_outcome(rollup_id, outcome).await {
                // A recomposition carries strictly fewer held txs; another
                // composer's answer is one of at most a few, taken only before
                // its ticket's deadline. Either way the loop is bounded.
                Ok(Some(recomposed)) => rich = recomposed,
                // The rest of the candidate stays held with the composer.
                Err(_) if recompose => {
                    let fallback = self
                        .dispatch_minimal_postbatch(ctx, rollup_id, rollup, slot)
                        .await
                        .unwrap_or_else(|fallback_error| {
                            event!(
                                name: "eez.composer.prover.recompose_fallback_failed",
                                Level::ERROR,
                                rollup_id,
                                error = %fallback_error,
                                "minimal postBatch failed after recomposition error; Sequencer commits its fallback Sync block",
                            );
                            None
                        });
                    return Ok(fallback);
                }
                // The composer has done its pool work, or logged a candidate it
                // does not hold.
                Ok(None) | Err(_) => {
                    return self
                        .dispatch_minimal_postbatch(ctx, rollup_id, rollup, slot)
                        .await;
                }
            }
        };
        let total_entries: usize = rich
            .compositions
            .iter()
            .map(|(composition, _)| composition.source.batch.entries.len())
            .sum();
        let has_reads = rich.compositions.iter().any(|(composition, _)| {
            let source = &composition.source;
            source.rollup_id.is_mainnet() && source.batch.entries.is_empty()
        });

        // ── Dispatch the rich L1 bundle and register the optimistic block. ──
        let sync_height = rich.header.number();
        let SignedPostBatch {
            raw: postbatch_raw,
            hash: post_batch_hash,
        } = postbatch_raw;
        // The composer keeps the bodies; the ledger keeps what recovery decides
        // on. A batch the composer did not take is neither begun nor sent.
        if let Err(error) = composer
            .candidate_outcome(
                rollup_id,
                CandidateOutcome::Staged {
                    batch_id: post_batch_hash,
                },
            )
            .await
        {
            event!(
                name: "eez.composer.candidate.stage_failed",
                Level::ERROR,
                rollup_id,
                sync_height,
                batch_id = %post_batch_hash,
                error = %error,
                "the composer did not take the staged batch; posting a minimal batch on an empty Sync block instead",
            );
            return self
                .dispatch_minimal_postbatch(ctx, rollup_id, rollup, slot)
                .await;
        }
        let mut bundle: Vec<Bytes> = Vec::with_capacity(1 + rich.inbound_l1_txs.len());
        bundle.push(postbatch_raw);
        // Only INBOUND survivors ride the L1 bundle (L1-signed, execute on L1).
        bundle.extend(rich.inbound_l1_txs);
        event!(
            name: "eez.composer.bundle.staged",
            Level::INFO,
            event_name = "eez.composer.bundle.staged",
            rollup_id,
            sync_height,
            post_batch_hash = %post_batch_hash,
            tx_count = bundle.len(),
            entry_count = total_entries,
            evicted_poison = rich.evicted_poison,
            "rich bundle staged; sent when the Sync block commits",
        );
        self.begin_batch(
            rollup_id,
            rollup,
            sync_height,
            post_batch_hash,
            parent_header.clone(),
            rich.header.hash(),
            rich.txs,
        );
        let (release, released) = BundleRelease::new();
        self.spawn_bundle_observer(
            ctx,
            rollup_id,
            sync_height,
            bundle,
            post_batch_hash,
            rich.header.hash(),
            Arc::clone(&rollup.optimistic),
            bundle_target,
            Some(Staged {
                released,
                has_reads,
                dispatched: Dispatched::Rich {
                    entry_count: total_entries,
                    evicted_poison: rich.evicted_poison,
                },
            }),
            Some((&rich.payload, &rich.header)),
        )
        .await?;
        Ok(Some(SyncSlotBlock {
            payload: rich.payload,
            header: rich.header,
            release: Some(release),
        }))
    }

    /// The cadence block for every no-emission path (gate-blocked, a late
    /// trigger, a Live tick on a Sync height no trigger built, historical
    /// chunk) — one shape, the one a deriver rebuilds from L1.
    pub(super) fn build_empty_slot_block(
        &self,
        rollup: &RollupState<L2>,
        parent_header: &reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
        timestamp: u64,
    ) -> Option<SyncSlotBlock> {
        match build_sync_block(
            rollup.l2_provider.as_ref(),
            &self.inner.evm_config,
            parent_header,
            timestamp,
            rollup.config.fee_recipient,
            &[],
        ) {
            Ok(built) => Some(SyncSlotBlock {
                payload: built.payload,
                header: built.header,
                release: None,
            }),
            Err(err) => {
                event!(
                    name: "eez.composer.sync_slot.build_failed",
                    Level::ERROR,
                    error = %err,
                    "empty Sync block build failed; Sequencer's commit_one fallback takes over",
                );
                None
            }
        }
    }

    /// Build an empty Sync block, sign a leading-immediate-only postBatch
    /// covering `posted+1..=sync_height`, dispatch it to the background
    /// observer, and return the block for immediate commit. The Sync block is
    /// the last block of the batch range.
    ///
    /// If even the minimal postBatch can't be prepared, the block is
    /// still returned (commit-without-emission) — L2 cadence is
    /// unconditional; L1 catches up via the next emitted batch.
    pub(super) async fn dispatch_minimal_postbatch(
        &self,
        ctx: &L1Posting,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        slot: SlotTarget<'_>,
    ) -> Result<Option<SyncSlotBlock>, String> {
        let SlotTarget {
            parent_header,
            timestamp,
            fee_recipient: suggested_fee_recipient,
            bundle_target,
        } = slot;
        let empty_built = match build_sync_block(
            rollup.l2_provider.as_ref(),
            &self.inner.evm_config,
            parent_header,
            timestamp,
            suggested_fee_recipient,
            &[], // no system_txs — empty Sync block
        ) {
            Ok(built) => built,
            Err(err) => {
                event!(
                    name: "eez.composer.phase1.build_failed",
                    Level::ERROR,
                    rollup_id,
                    error = %err,
                    "minimal Sync block build failed; Sequencer's commit_one fallback takes over",
                );
                return Ok(None);
            }
        };

        let minimal_postbatch_raw = match self
            .prepare_post_batch_raw(
                ctx,
                rollup_id,
                &[], // no compositions → leading immediate only
                parent_header,
                &empty_built.header,
                Some(&empty_built.block),
                &SyncCandidates {
                    anchor: empty_built.header.hash(),
                    per_effect: Vec::new(),
                },
                &[], // no outbound entries
                &[], // no outbound user txs
                0,   // no inline outbound target calls
                bundle_target,
                None,
            )
            .await
            .and_then(|raw| {
                raw.ok_or_else(|| {
                    PreparePostBatchError::Build(format!(
                        "range exceeds the {} postBatch gas budget; bounded chunks cover it",
                        self.inner.emission.max_gas
                    ))
                })
            }) {
            Ok(raw) => raw,
            Err(err) => {
                // The whole range will not fit; settle a bounded prefix of it so
                // the range shrinks and the next slot's rich batch can fit.
                let cursor = rollup.l1_head.cursor();
                let sync_height = parent_header.number() + 1;
                if let Err(chunk_err) = self
                    .emit_historical_chunk(
                        ctx,
                        rollup_id,
                        rollup,
                        cursor,
                        sync_height,
                        BundleTarget::NextBlock,
                    )
                    .await
                {
                    event!(
                        name: "eez.composer.emission.prefix_fallback_failed",
                        Level::ERROR,
                        rollup_id,
                        cursor,
                        sync_height,
                        error = %chunk_err,
                        "neither the full range nor a bounded prefix could be emitted",
                    );
                }
                event!(
                    name: "eez.composer.phase1.prepare_failed",
                    Level::ERROR,
                    rollup_id,
                    error = %err,
                    "minimal postBatch prepare failed; committing Sync block without emission — L1 catches up next slot",
                );
                return Ok(Some(SyncSlotBlock {
                    payload: empty_built.payload,
                    header: empty_built.header,
                    release: None,
                }));
            }
        };
        let sync_height = empty_built.header.number();
        let SignedPostBatch {
            raw: minimal_postbatch_raw,
            hash: post_batch_hash,
        } = minimal_postbatch_raw;
        event!(
            name: "eez.composer.phase1.bundle.staged",
            Level::INFO,
            event_name = "eez.composer.phase1.bundle.staged",
            rollup_id,
            sync_height,
            post_batch_hash = %post_batch_hash,
            "minimal postBatch staged (leading immediate only); sent when the Sync block commits",
        );
        self.begin_batch(
            rollup_id,
            rollup,
            sync_height,
            post_batch_hash,
            parent_header.clone(),
            empty_built.header.hash(),
            Vec::new(),
        );
        let (release, released) = BundleRelease::new();
        self.spawn_bundle_observer(
            ctx,
            rollup_id,
            sync_height,
            vec![minimal_postbatch_raw],
            post_batch_hash,
            empty_built.header.hash(),
            Arc::clone(&rollup.optimistic),
            bundle_target,
            Some(Staged {
                released,
                has_reads: false,
                dispatched: Dispatched::Minimal,
            }),
            Some((&empty_built.payload, &empty_built.header)),
        )
        .await?;
        Ok(Some(SyncSlotBlock {
            payload: empty_built.payload,
            header: empty_built.header,
            release: Some(release),
        }))
    }

    /// A leading-immediate-only postBatch ending at a PAST on-grid empty block.
    /// `cursor` must be the emission decision's read, not a fresh one.
    pub(super) async fn emit_historical_chunk(
        &self,
        ctx: &L1Posting,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        cursor: u64,
        sync_height: u64,
        historical_target: BundleTarget,
    ) -> Result<(), String> {
        let limits = self.inner.emission;
        let k = u64::from(limits.timing.k());
        // Under the cap the cap-bounded boundary is the sync height itself, which
        // is not a PAST block — step one K down so a range too big can still shrink.
        let snapped = limits
            .timing
            .historical_chunk_boundary(cursor, sync_height, limits.max_blocks)
            .unwrap_or_else(|| sync_height.saturating_sub(k));
        if snapped <= cursor {
            return Err(format!(
                "no on-grid boundary above cursor {cursor} below sync height {sync_height}"
            ));
        }
        // Candidates highest-first; each is priced exactly by
        // `prepare_post_batch_raw`, which returns `Ok(None)` when the range does
        // not fit the gas or blob budget — then step back a whole K and re-prepare.
        // The gate precedes witness assembly and proving, so a rejected
        // candidate costs one block walk plus one encode.
        let candidates = self.empty_chunk_boundaries(rollup, cursor, snapped)?;
        let provider = rollup.l2_provider.as_ref();
        let mut over_budget = 0usize;
        for boundary in candidates {
            let boundary_header = provider
                .sealed_header(boundary)
                .map_err(|e| format!("sealed_header({boundary}): {e}"))?
                .ok_or_else(|| format!("local L2 header at boundary {boundary} missing"))?;
            let boundary_parent = provider
                .sealed_header(boundary - 1)
                .map_err(|e| format!("sealed_header({}): {e}", boundary - 1))?
                .ok_or_else(|| format!("local L2 header at {} missing", boundary - 1))?;

            let Some(raw) = self
                .prepare_post_batch_raw(
                    ctx,
                    rollup_id,
                    &[], // no compositions → leading immediate only
                    &boundary_parent,
                    &boundary_header,
                    None, // terminal is committed → witnesses come from the store
                    &SyncCandidates {
                        anchor: boundary_header.hash(),
                        per_effect: Vec::new(),
                    },
                    &[],
                    &[],
                    0, // no inline outbound target calls
                    historical_target,
                    None,
                )
                .await
                .map_err(|error| error.to_string())?
            else {
                over_budget += 1;
                continue;
            };

            let SignedPostBatch {
                raw,
                hash: post_batch_hash,
            } = raw;
            event!(
                name: "eez.composer.emission.historical_chunk",
                Level::INFO,
                event_name = "eez.composer.emission.historical_chunk",
                rollup_id,
                cursor,
                boundary,
                sync_height,
                span = boundary - cursor,
                backlog = sync_height - cursor,
                over_budget,
                post_batch_hash = %post_batch_hash,
                "settlement backlog exceeds the batch cap; settling a bounded historical chunk",
            );

            self.begin_batch(
                rollup_id,
                rollup,
                boundary,
                post_batch_hash,
                boundary_parent,
                boundary_header.hash(),
                Vec::new(),
            );
            // A past terminal cannot carry a timestamp pin, but the bundle can
            // still target the exact L1 slot that triggered this composition.
            // Its terminal is committed, so it sends at once.
            self.spawn_bundle_observer(
                ctx,
                rollup_id,
                boundary,
                vec![raw],
                post_batch_hash,
                boundary_header.hash(),
                Arc::clone(&rollup.optimistic),
                historical_target,
                None,
                None,
            )
            .await?;
            return Ok(());
        }
        Err(format!(
            "every empty on-grid boundary in ({cursor}, {snapped}] exceeds the {} gas budget \
             ({over_budget} candidates priced); retrying next slot",
            self.inner.emission.max_gas,
        ))
    }

    /// On-grid heights in `(cursor, snapped]` whose block is EMPTY, highest
    /// first. Empty because the prover binds every settling-block tx to a
    /// claimed entry, so a tx-bearing terminal is unattestable for an
    /// anchor-only batch (§7c). Gas is NOT considered here — the caller prices
    /// each candidate on its fully encoded batch.
    fn empty_chunk_boundaries(
        &self,
        rollup: &RollupState<L2>,
        cursor: u64,
        snapped: u64,
    ) -> Result<Vec<u64>, String> {
        let k = u64::from(self.inner.emission.timing.k());
        let provider = rollup.l2_provider.as_ref();
        // Walk parent hashes rather than numbers: `block_by_number` races reth's
        // provider index for the newest block.
        let mut empty_at: Vec<bool> = Vec::new();
        let mut hash = provider
            .sealed_header(snapped)
            .map_err(|e| format!("sealed_header({snapped}): {e}"))?
            .ok_or_else(|| format!("local L2 header at {snapped} missing"))?
            .hash();
        let mut number = snapped;
        while number > cursor {
            let header = provider
                .sealed_header_by_hash(hash)
                .map_err(|e| format!("sealed_header_by_hash({hash}, n={number}): {e}"))?
                .ok_or_else(|| format!("local L2 header {hash} (n={number}) missing"))?;
            empty_at
                .push(header.transactions_root() == alloy_consensus::constants::EMPTY_ROOT_HASH);
            hash = header.parent_hash();
            number -= 1;
        }
        let step = usize::try_from(k).map_err(|e| format!("K overflows usize: {e}"))?;
        if step == 0 {
            return Err("K is zero".to_string());
        }
        let boundaries: Vec<u64> = (0..empty_at.len())
            .step_by(step)
            .filter(|&i| empty_at[i])
            .map(|i| snapped - i as u64)
            .collect();
        if boundaries.is_empty() {
            return Err(format!(
                "no empty on-grid boundary in ({cursor}, {snapped}]; retrying next slot"
            ));
        }
        Ok(boundaries)
    }

    /// Record a staged batch in the ledger. A different batch it replaces at
    /// the same height leaves the ledger uncharged.
    pub(super) fn begin_batch(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        sync_height: u64,
        batch_id: B256,
        parent: reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
        block: B256,
        txs: Vec<BatchTx>,
    ) {
        let replaced = rollup
            .optimistic
            .begin(sync_height, batch_id, parent, block, txs);
        // The same batch begun again is the same entry.
        let Some(replaced) =
            replaced.filter(|replaced| replaced.batch_id != batch_id && replaced.txs > 0)
        else {
            return;
        };
        event!(
            name: "eez.composer.optimistic.batch_replaced",
            Level::ERROR,
            event_name = "eez.composer.optimistic.batch_replaced",
            rollup_id,
            sync_height,
            replaced_batch_id = %replaced.batch_id,
            batch_id = %batch_id,
            txs = replaced.txs,
            "a batch with txs was replaced at its height, which the one-in-flight gate should prevent; recovery charges none of its txs",
        );
        self.inner.removed(rollup_id, vec![replaced]);
    }

    /// Spawn the background bundle-observer task. It owns the submission inputs
    /// and records only the verdict in the optimistic ledger; it holds neither
    /// the Batcher nor the block committer, so chain recovery stays in slot
    /// context through `recover_failed_batch`. A `staged` bundle is sent only
    /// once its Sync block commits.
    pub(super) async fn spawn_bundle_observer(
        &self,
        ctx: &L1Posting,
        rollup_id: u64,
        sync_height: u64,
        bundle: Vec<Bytes>,
        post_batch_hash: alloy_primitives::TxHash,
        expected_final_root: B256,
        optimistic: Arc<OptimisticallyIncluded>,
        target: BundleTarget,
        staged: Option<Staged>,
        block: Option<(
            &alloy_rpc_types_engine::ExecutionData,
            &reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
        )>,
    ) -> Result<(), String> {
        let journal = self.inner.committer.journal();
        let result = async {
            let target = if journal.is_some() {
                ctx.submitter
                    .pin_target(target)
                    .await
                    .map_err(|e| e.to_string())?
            } else {
                target
            };
            let delivery = crate::composer::recovery::Delivery {
                rollup_id,
                sync_height,
                bundle,
                post_batch_hash,
                expected_final_root,
                target,
            };
            let id = format!("{rollup_id}:{post_batch_hash}");
            let authority = if let Some(journal) = &journal {
                let authority = journal.authority();
                // Before the session: a pause from outside `operations` landing
                // later must fence this task even after a same-term reactivation.
                let generation = authority.generation();
                // The delivery write below is the fence; no quorum read first.
                let session = authority.local_session().map_err(|e| e.to_string())?;
                let _reconcile = self.inner.committer.begin_reconcile().await;
                if let Some((payload, header)) = block {
                    if header.parent_hash != self.inner.committer.last_header().hash() {
                        return Err("Sync parent changed before delivery authorization".into());
                    }
                    self.inner
                        .committer
                        .validate_payload(payload.clone())
                        .await
                        .map_err(|e| e.to_string())?;
                }
                let bytes = serde_json::to_vec(&delivery).map_err(|e| e.to_string())?;
                if let Err(error) = journal.delivery(session, id.clone(), bytes, block).await {
                    return Err(error.to_string());
                }
                Some(super::recovery::DeliveryAuthority {
                    authority,
                    session,
                    generation,
                    id: id.clone(),
                })
            } else {
                None
            };
            self.start_observer(id, delivery, optimistic, staged, authority);
            Ok(())
        }
        .await;
        // Every caller has staged pool/ledger mutations already. Any failure
        // before durable authorization must restore those mutations before a
        // fallback block can checkpoint an orphaned Pending batch.
        if result.is_err()
            && let Some(journal) = journal
        {
            journal.authority().pause();
        }
        result
    }

    /// The limits a Sync block's drain charges against: the emission caps, and
    /// the blob bytes left after the committed range the post must carry.
    pub(super) async fn batch_budget(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        slot: SlotTarget<'_>,
    ) -> BatchBudget {
        BatchBudget {
            max_user_txs: self.inner.emission.max_user_txs,
            max_gas: self.inner.emission.max_gas,
            attesters: self.inner.emission.attesters,
            blob: self.blob_budget(rollup_id, rollup, slot).await,
        }
    }

    /// Blob bytes for the drain, sized with the fork allowance the post
    /// resolves, after reserving the committed range and terminal metadata.
    async fn blob_budget(
        &self,
        rollup_id: u64,
        rollup: &RollupState<L2>,
        slot: SlotTarget<'_>,
    ) -> Result<Option<BlobBytes>, String> {
        let SlotTarget {
            parent_header,
            bundle_target,
            ..
        } = slot;
        let ctx = &self.inner.posting;
        Ok(match &ctx.blob_posting {
            None => None,
            Some(config) => {
                let max_blobs = target_blob_limit(
                    &ctx.l1_provider,
                    config,
                    self.inner.emission.timing.l1_block_time(),
                    bundle_target,
                )
                .await?
                .max_blobs;
                let from = rollup
                    .l1_head
                    .cursor()
                    .checked_add(1)
                    .ok_or("DA cursor overflow")?;
                let mut blocks: Vec<_> = self
                    .committed_da_blocks(rollup, parent_header, from)?
                    .into_iter()
                    .map(|(_, block)| block)
                    .collect();
                // The composer chooses the Sync block's beneficiary and extra
                // data. Values that differ from its parent's start a new run
                // of each, and the longest extra data costs the most. The
                // stream is not compressed, so any such values cost the same.
                let first_extra_byte = parent_header.extra_data().first().copied();
                blocks.push(eez_payload_codec::SpanBlock {
                    beneficiary: parent_header.beneficiary().into_array().map(|byte| !byte),
                    extra_data: vec![
                        !first_extra_byte.unwrap_or_default();
                        eez_payload_codec::MAX_EXTRA_DATA
                    ],
                    transactions: Vec::new(),
                });
                let used = blob_stream_len(rollup_id, &blocks, &[])?;
                // Catch-up ranges may span several intervals. Only the trailing
                // K blocks define the empty-interval eviction floor; preserve their
                // beneficiary/extra-data runs, but discard committed transactions.
                let k = usize::try_from(self.inner.emission.timing.k())
                    .map_err(|error| format!("DA interval overflow: {error}"))?;
                let empty_interval: Vec<_> = blocks[blocks.len().saturating_sub(k)..]
                    .iter()
                    .map(|block| eez_payload_codec::SpanBlock {
                        transactions: Vec::new(),
                        ..block.clone()
                    })
                    .collect();
                Some(BlobBytes {
                    limit: max_blobs.saturating_mul(eez_payload_codec::LOGICAL_BYTES_PER_BLOB),
                    used,
                    floor: blob_stream_len(rollup_id, &empty_interval, &[])?,
                })
            }
        })
    }

    /// Read committed DA from the parent's ancestry, including pending blocks.
    /// Drain sizing and final encoding must share the same system-tx guard.
    /// A hash fixes its block's ancestry, so a read from the same parent as the
    /// last one, starting no lower, is a suffix of it: a slot's budget and its
    /// post walk the range once. The stored range is served only while the
    /// parent is still the canonical block at its height; once a reorg unwinds
    /// it, the range is walked afresh.
    pub(super) fn committed_da_blocks(
        &self,
        rollup: &RollupState<L2>,
        parent_header: &reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
        from: u64,
    ) -> Result<Vec<(eez_prover::WitnessBlock, eez_payload_codec::SpanBlock)>, String> {
        let parent = parent_header.hash();
        let last = rollup
            .committed_da
            .last
            .lock()
            .expect("committed DA mutex poisoned")
            .as_ref()
            .filter(|last| last.parent == parent)
            .map(|last| (last.from, Arc::clone(&last.blocks)));
        if let Some((last_from, blocks)) = last
            && let Some(skip) = from
                .checked_sub(last_from)
                .and_then(|skip| usize::try_from(skip).ok())
            && let Some(blocks) = blocks.get(skip..)
            && matches!(
                rollup.l2_provider.block_hash(parent_header.number()),
                Ok(Some(canonical)) if canonical == parent
            )
        {
            return Ok(blocks.to_vec());
        }
        let mut blocks_rev = Vec::new();
        let mut cursor_hash = parent;
        let mut cursor_number = parent_header.number();
        while cursor_number >= from {
            // Read by hash, wherever reth holds the block (`BlockSource::Any`).

            #[cfg(test)]
            rollup
                .committed_da
                .reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let block = rollup
                .l2_provider
                .find_block_by_hash(cursor_hash, BlockSource::Any)
                .map_err(|e| {
                    format!("l2_provider.find_block_by_hash({cursor_hash}, n={cursor_number}): {e}")
                })?
                .ok_or_else(|| {
                    format!("local L2 block hash {cursor_hash} (n={cursor_number}) missing")
                })?;
            let identity = eez_prover::WitnessBlock {
                number: cursor_number,
                hash: cursor_hash,
                parent_hash: block.header().parent_hash,
            };
            let tx_bytes: Vec<Vec<u8>> = block
                .body()
                .transactions()
                .iter()
                .map(Encodable2718::encoded_2718)
                .collect();
            // Intermediate blocks may contain only user transactions; system
            // transactions belong to the Sync block. Reject both typed and
            // SYSTEM_ADDRESS-signed forms so an unrecovered failed Sync block
            // cannot reintroduce phantom cross-chain effects.
            for enc in &tx_bytes {
                let is_system = if enc.first() == Some(&eez_primitives::SYSTEM_TX_TYPE) {
                    true
                } else {
                    use alloy_eips::eip2718::Decodable2718 as _;
                    use reth_primitives_traits::SignerRecoverable as _;
                    let mut raw: &[u8] = enc.as_slice();
                    let tx = reth_ethereum_primitives::TransactionSigned::decode_2718(&mut raw)
                        .map_err(|e| {
                            format!(
                                "system-tx guard: decode_2718 failed for a tx in \
                                 intermediate block {cursor_number}: {e}"
                            )
                        })?;
                    let signer = tx.recover_signer().map_err(|e| {
                        format!(
                            "system-tx guard: recover_signer failed for a tx in \
                             intermediate block {cursor_number}: {e}"
                        )
                    })?;
                    signer == eez_primitives::SYSTEM_ADDRESS
                };
                if is_system {
                    return Err(format!(
                        "intermediate block {cursor_number} carries a system transaction; \
                         emission is blocked until the failed Sync block is recovered"
                    ));
                }
            }
            // Beneficiary and extraData are per-block choices, so the DA
            // carries them rather than derivation assuming a constant.
            blocks_rev.push((
                identity,
                eez_payload_codec::SpanBlock {
                    beneficiary: block.header().beneficiary().into(),
                    extra_data: block.header().extra_data().to_vec(),
                    transactions: tx_bytes,
                },
            ));
            if cursor_number == 0 {
                break;
            }
            cursor_hash = block.header().parent_hash();
            cursor_number -= 1;
        }
        blocks_rev.reverse();
        *rollup
            .committed_da
            .last
            .lock()
            .expect("committed DA mutex poisoned") = Some(CommittedRange {
            parent,
            from,
            blocks: blocks_rev.as_slice().into(),
        });
        Ok(blocks_rev)
    }

    /// Build + sign the L1 `postBatch` raw tx for a Sync slot's
    /// compositions, covering blocks `posted+1..=parent+1` (intermediate
    /// blocks + the new Sync block at `parent+1`, always the range's last
    /// block). Returns only the signed EIP-2718 `postBatch` bytes; the caller
    /// appends surviving inbound user transactions to the L1 bundle.
    ///
    /// A later `postAndVerifyBatch` for the same rollup and L1 block replaces the
    /// earlier deferred queue. The composer therefore merges one Sync slot into
    /// one batch so no earlier entries are lost. Entries are ordered as the
    /// leading anchor, outbound immediate entries in drain order, then inbound
    /// deferred entries in drain order. One proof covers the merged batch.
    ///
    /// **Chained state updates**: this function
    /// stitches the merged entries so `entries[k].currentRoot ==
    /// entries[k-1].newRoot` per rollup; EEZ.sol's `_applyRollupUpdates`
    /// enforces the chain on L1 (`StateRootMismatch` revert) regardless of
    /// proof system. Each effect entry's `newRoot` is its per-effect root from
    /// `candidates.per_effect` (verified by the proof signer's effect-prefix
    /// checks); the anchor claims `candidates.anchor`, so every entry
    /// commits to a candidate at the Sync block's height. The
    /// last is the terminal block's own hash, which is the required
    /// settlement-chain endpoint and comes from `terminal_header`.
    ///
    /// `sync_block` is the terminal, `Some` only while freshly built; `None`
    /// (historical chunk) takes its witness from the store like the rest.
    ///
    /// `outbound_target_gas`: probed cost of the target calls EEZ.sol runs
    /// inline, which calldata size cannot predict.
    /// # Errors
    ///
    /// Returns an error for missing chain data, inconsistent IDs or roots,
    /// malformed batch ranges, witness or proof failure, transaction signing,
    /// or RPC data required to build the submission.
    pub(super) async fn prepare_post_batch_raw(
        &self,
        ctx: &L1Posting,
        rollup_id: u64,
        compositions: &[&eez_protocol::Composition],
        parent_header: &reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
        terminal_header: &reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
        sync_block: Option<&reth_primitives_traits::RecoveredBlock<eez_primitives::Block>>,
        candidates: &SyncCandidates,
        outbound_entries: &[Vec<eez_protocol::abi::ExecutionEntrySol>],
        outbound_user_txs: &[Bytes],
        outbound_target_gas: u64,
        bundle_target: BundleTarget,
        l1_context: Option<eez_protocol::l1_context::LiveSettlementContext>,
    ) -> Result<Option<SignedPostBatch>, PreparePostBatchError> {
        use eez_protocol::abi::postAndVerifyBatchCall;

        let sync_block_hash = terminal_header.hash();

        // The L1-confirmed cursor block anchors the batch: its hash is the
        // leading immediate entry's `currentRoot` and `posted + 1` starts the
        // covered range.
        let rollup =
            self.inner.rollups.get(&rollup_id).ok_or_else(|| {
                format!("unknown rollup_id {rollup_id} in prepare_post_batch_raw")
            })?;
        let posted = rollup.l1_head.cursor();
        let (pre_block_hash, pre_state_root): (B256, B256) = {
            let h = rollup
                .l2_provider
                .sealed_header(posted)
                .map_err(|e| format!("sealed_header({posted}): {e}"))?
                .ok_or_else(|| format!("local L2 header at {posted} missing"))?;
            (h.hash(), h.state_root())
        };

        let mut batch = build_settlement_batch(
            rollup_id,
            compositions,
            outbound_entries,
            pre_block_hash,
            candidates,
            sync_block_hash,
            l1_context.is_some(),
        )?;
        // Every configured attester until the quorum answers; the settled
        // batch then names exactly the proof systems whose proofs it carries.
        assign_proof_systems(
            &mut batch,
            rollup_id,
            self.inner.quorum.proof_systems().collect(),
        );
        let reads = pinned_reads(&batch, compositions, candidates)?;
        // Encode the full L2 block range this batch covers, not just the
        // Sync block: the composer accumulates intermediate live blocks between
        // Sync slots and the deriver must replay all of them. Range:
        // from = cursor+1 (first unposted L2
        // block), to = parent+1 (the Sync block).
        //
        // Intermediate blocks [from..to-1] are walked via parent-hash
        // from `parent_header` — `block_by_hash` is reliable for
        // canonical blocks, unlike `block_by_number`, which races reth's
        // provider index for the newest block. The Sync-block DA carries
        // outbound user transactions; its system transactions are reconstructed
        // by the deriver from the postBatch entries.
        // Reuse the SAME cursor read that anchored the leading
        // immediate's currentRoot above — a second read could race the
        // Deriver's cursor advance and desync the callData range from
        // the state-update anchor (TOCTOU).
        let (from, sync_block_number, span) = batch_range(
            posted,
            parent_header.number(),
            self.inner.emission.max_blocks,
        )?;
        let (mut ancestry, committed): (Vec<_>, Vec<_>) = self
            .committed_da_blocks(rollup, parent_header, from)?
            .into_iter()
            .unzip();
        ancestry.push(eez_prover::WitnessBlock {
            number: sync_block_number,
            hash: sync_block_hash,
            parent_hash: terminal_header.parent_hash,
        });
        let (blocks, actions) = build_da_payload(
            rollup_id,
            committed,
            terminal_header,
            outbound_user_txs,
            compositions,
            outbound_entries,
        )?;
        let physical_blobs = encode_da(
            ctx,
            self.inner.emission.timing.l1_block_time(),
            bundle_target,
            rollup_id,
            &blocks,
            &actions,
            &mut batch,
        )
        .await?;

        // Priced on the encoded candidate before witnesses and proving; `Ok(None)`
        // is over-budget, not an error, and the caller chooses what to do.
        let ceiling = self.inner.emission.max_gas;
        let (projected_gas, calldata_bytes) = postbatch_gas_with_floor(
            &batch,
            self.inner.quorum.len(),
            outbound_target_gas,
            self.inner.emission.attesters,
        );
        let over_blobs = physical_blobs
            .as_ref()
            .is_some_and(|physical| physical.blobs.len() > physical.limit.max_blobs);
        if projected_gas > ceiling || over_blobs {
            event!(
                name: "eez.composer.emission.candidate_over_budget",
                Level::DEBUG,
                rollup_id,
                from,
                to = sync_block_number,
                projected_gas,
                ceiling,
                calldata_bytes,
                blobs = batch.blobIndices.len(),
                "candidate range exceeds the postBatch gas or blob budget",
            );
            return Ok(None);
        }

        // Prove the assembled window (proofs[] empty — not part of the
        // publicInputsHash). Mock ignores the context; a remote prover re-executes
        // `blocks`. Settlement path, off block production.
        let (writers, pending): (Vec<_>, Vec<_>) = ancestry
            .iter()
            .copied()
            .filter(|_| self.inner.witness_source.is_some())
            .map(eez_prover::PendingWitness::channel)
            .unzip();
        let preparation = self.window_witnesses(
            rollup_id,
            sync_block_number,
            sync_block,
            reads,
            writers,
            ancestry,
        );
        let attesting = async {
            let (sidecar, round) = tokio::join!(
                start_blob_sidecar(&ctx.l1_provider, physical_blobs),
                self.inner
                    .quorum
                    .round(&ctx.l1_provider, ctx.eez_registry, rollup_id),
            );
            let (blobs, pending_sidecar) = sidecar?;
            let round = round.map_err(|error| error.to_string())?;
            let proving_ctx = ProvingContext {
                rollup_id,
                from_block: from,
                to_block: sync_block_number,
                anchor: eez_prover::ProvingAnchor {
                    number: posted,
                    hash: pre_block_hash,
                    state_root: pre_state_root,
                },
                batch: batch.clone(),
                blocks: Vec::new(),
                l1_context,
                blobs,
                verification_key: None,
            };
            match round
                .attest(
                    &proving_ctx,
                    self.inner.emission.timing,
                    bundle_target,
                    self.inner.clock.as_ref(),
                    eez_prover::WindowPreparation {
                        witnesses: &pending,
                        blob_hashes: pending_sidecar.as_ref().map(|s| &s.hashes),
                    },
                )
                .await
            {
                Ok(attestations) => Ok((attestations, pending_sidecar)),
                Err(ProofError::CutoffMissed(missed)) => {
                    event!(
                        name: "eez.composer.prover.cutoff_missed",
                        Level::WARN,
                        event_name = "eez.composer.prover.cutoff_missed",
                        rollup_id,
                        from,
                        to = sync_block_number,
                        late_ms = millis(missed.late),
                        "the proof-start cutoff had passed {{late_ms}} ms before the proof of the batch of blocks {{from}} to {{to}} could start; no proof started",
                    );
                    Err(PreparePostBatchError::CutoffMissed(missed))
                }
                Err(ProofError::Prover(error)) => {
                    Err(
                        attestation_error(rollup_id, error, &batch, sync_block, pending_sidecar)
                            .await,
                    )
                }
            }
        };
        let ((), (attestations, pending_sidecar)) =
            tokio::try_join!(biased; preparation, attesting)?;
        apply_attestations(&mut batch, rollup_id, attestations);

        let calldata = postAndVerifyBatchCall {
            batch: batch.clone(),
        }
        .abi_encode();

        // Log both settlement anchors. `StateRootMismatch` means
        // `current_root` disagreed with L1's registered root at submission;
        // an over-budget `floor_gas` names the too-fat case.
        event!(
            name: "eez.composer.postbatch.anchors",
            Level::INFO,
            rollup_id,
            posted,
            from,
            sync_block_number,
            span,
            calldata_bytes = calldata.len(),
            floor_gas = calldata_floor_gas(&calldata),
            current_root = %pre_block_hash,
            claimed_final = %sync_block_hash,
            "postBatch anchors: cursor block hash, claimed final Sync block hash",
        );

        let carrier = finish_blob_carrier(pending_sidecar).await?;
        Ok(sign_post_batch_tx(
            &ctx.l1_poster_signer,
            &ctx.l1_provider,
            ctx.eez_registry,
            calldata,
            ctx.l1_chain_id,
            ctx.l1_post_batch_priority_fee,
            self.inner.emission.max_gas,
            carrier,
        )
        .await
        .map(Some)?)
    }

    /// Publish witnesses in settlement order as they become available. The
    /// Sync block's also covers `reads`, which the block itself never runs.
    async fn window_witnesses(
        &self,
        rollup_id: u64,
        to: u64,
        sync_block: Option<&reth_primitives_traits::RecoveredBlock<eez_primitives::Block>>,
        reads: Vec<(usize, eez_protocol::abi::L2ToL1CallSol)>,
        writers: Vec<tokio::sync::watch::Sender<Option<Arc<BlockWitness>>>>,
        ancestry: Vec<eez_prover::WitnessBlock>,
    ) -> Result<(), PreparePostBatchError> {
        let Some(src) = self.inner.witness_source.as_ref() else {
            return Ok(());
        };
        // Remote-prover mode. Intermediate blocks `[from..to)` are committed
        // (served by the witness store); a freshly-built endpoint isn't, so
        // capture it here from the in-memory block.
        // Witness generation is a CPU-heavy trie walk / re-exec. Run it on
        // the blocking pool so it can't stall async worker threads on the
        // settlement path. (Store hits are cheap; the rare store miss and
        // the endpoint capture are the heavy parts.)
        let src = Arc::clone(src);
        let l2_provider = Arc::clone(
            &self
                .inner
                .rollups
                .get(&rollup_id)
                .ok_or_else(|| format!("unknown rollup_id {rollup_id}"))?
                .l2_provider,
        );
        let evm_config = self.inner.evm_config.clone();
        let terminal_block = sync_block.cloned();
        // Hold the senders until the join reports the local result, even if the
        // worker panics. Attesters waiting on a witness must not see a closed channel first.
        let writers = Arc::new(writers);
        let worker_writers = Arc::clone(&writers);
        let work = tokio::task::spawn_blocking(move || {
            for (writer, expected) in worker_writers.iter().zip(ancestry) {
                let number = expected.number;
                if writer.is_closed() {
                    break;
                }
                let witness = match terminal_block.as_ref().filter(|_| number == to) {
                    Some(block) => {
                        let accesses = if reads.is_empty() {
                            evm2::evm::Cache::default()
                        } else {
                            let parent = l2_provider
                                .sealed_header_by_hash(block.header().parent_hash())
                                .map_err(|e| format!("Sync block parent: {e}"))?
                                .ok_or("Sync block parent header missing")?;
                            crate::local::sync_block_read_accesses(
                                l2_provider.clone(),
                                &evm_config,
                                &parent,
                                block,
                                &reads,
                            )
                            .map_err(|e| format!("Sync block read accesses: {e}"))?
                        };
                        block_witness(
                            l2_provider.as_ref(),
                            &evm_config,
                            block,
                            accesses,
                            ExecutionWitnessMode::Legacy,
                        )
                        .map_err(|e| format!("terminal-block witness (block {number}): {e}"))?
                    }
                    None => src
                        .block_witness(number)
                        .map_err(|e| format!("witness_source: {e}"))?,
                };
                if witness.identity() != expected {
                    return Err(format!(
                        "witness for block {number} differs from settlement ancestry"
                    ));
                }
                writer.send_replace(Some(Arc::new(witness)));
            }
            Ok::<_, String>(())
        });
        work.await
            .map_err(|error| format!("witness spawn_blocking join: {error}"))??;
        Ok(())
    }
}

/// Refuse to settle a batch carrying any `destinationRollupId` / `sourceRollupId`
/// that isn't this rollup's registry id — a wiring bug (e.g. an outbound entry
/// whose `dest` stayed at the call's MAINNET(0) target) that L1 would misattribute
/// and that folds into the `publicInputsHash`. Guards the outbound `dest=rid` rewrite.
pub(super) fn ensure_batch_registry_native(
    batch: &eez_protocol::EvmBatch,
    expected_rollup_id: u64,
) -> Result<(), String> {
    for (i, entry) in batch.entries.iter().enumerate() {
        if entry.destinationRollupId != expected_rollup_id {
            return Err(format!(
                "entry[{i}].destinationRollupId = {} is not the configured registry id {expected_rollup_id} — \
                 a non-registry id reached the settlement batch (composition must be registry-native)",
                entry.destinationRollupId,
            ));
        }
        for (j, call) in entry.l2ToL1Calls.iter().enumerate() {
            if call.sourceRollupId != expected_rollup_id {
                return Err(format!(
                    "entry[{i}].l2ToL1Calls[{j}].sourceRollupId = {} is not the configured registry id {expected_rollup_id}",
                    call.sourceRollupId,
                ));
            }
        }
    }
    for (i, read) in batch.staticEntries.iter().enumerate() {
        if read.destinationRollupId != expected_rollup_id {
            return Err(format!(
                "staticEntry[{i}].destinationRollupId = {} is not the configured registry id {expected_rollup_id}",
                read.destinationRollupId,
            ));
        }
    }
    Ok(())
}

/// A bundle waiting for its Sync block to commit.
pub(super) struct Staged {
    /// Receives the hash of the block committed at the Sync height, or `None`
    /// when reth rejected the block.
    pub(super) released: tokio::sync::oneshot::Receiver<Option<B256>>,
    /// The bundle carries a tx with only reads, whose nonce must be checked even
    /// if the final root settled.
    pub(super) has_reads: bool,
    /// The event the bundle logs when it is sent.
    pub(super) dispatched: Dispatched,
}

/// The `dispatched` event of a staged bundle, with the fields known at staging.
#[derive(Debug, Clone, Copy)]
pub(super) enum Dispatched {
    /// `eez.composer.bundle.dispatched`: a rich Sync block's bundle.
    Rich {
        entry_count: usize,
        evicted_poison: usize,
    },
    /// `eez.composer.phase1.bundle.dispatched`: a minimal postBatch.
    Minimal,
}

/// When a bundle pinned to L1 timestamp `timestamp` (seconds) is late, in unix
/// ms: after the first instant it has missed the node's `submission_slack`
/// margin, after the second its target slot has started.
fn send_deadlines_ms(timestamp: u64, submission_slack: std::time::Duration) -> (u64, u64) {
    let slot_start_ms = timestamp.saturating_mul(1_000);
    let margin_ms = slot_start_ms.saturating_sub(submission_slack.as_millis() as u64);
    (margin_ms, slot_start_ms)
}

/// Send the bundle once its Sync block commits, then observe it. A bundle
/// whose block is not committed is never sent; only a block reth rejected
/// charges its txs. On `clock`, a staged bundle past the first of its
/// `deadlines` is sent uncharged, and one past the second is not sent.
async fn send_after_commit(
    rollup_id: u64,
    sync_height: u64,
    bundle: Vec<Bytes>,
    post_batch_hash: alloy_primitives::TxHash,
    expected_final_root: B256,
    optimistic: Arc<OptimisticallyIncluded>,
    submitter: Submitter,
    target: BundleTarget,
    staged: Option<Staged>,
    staged_at: tokio::time::Instant,
    deadlines: Option<(u64, u64)>,
    clock: SharedClock,
    authority: Option<super::recovery::DeliveryAuthority>,
) {
    // Takeover also preserves the node-lateness waiver when resuming an
    // authorized delivery without a local release channel.
    let mut sent_late = deadlines.is_some_and(|(margin_ms, _)| clock.now_unix_ms() > margin_ms);
    let (dispatched, has_reads) = match staged {
        Some(Staged {
            released,
            has_reads,
            dispatched,
        }) => {
            if let Err(charge_attempt) =
                await_commit(rollup_id, sync_height, expected_final_root, released).await
            {
                super::recovery::record_verdict(
                    &optimistic,
                    sync_height,
                    post_batch_hash,
                    Some(super::recovery::BundleVerdict::Failed {
                        charge: if charge_attempt {
                            AttemptCharge::Settlement
                        } else {
                            AttemptCharge::None
                        },
                    }),
                    has_reads,
                    authority.as_ref(),
                )
                .await;
                return;
            }
            let now_ms = clock.now_unix_ms();
            // A bundle sent after its slot started cannot land in it.
            if let Some((_, slot_start_ms)) = deadlines
                && now_ms > slot_start_ms
            {
                event!(
                    name: "eez.composer.bundle.withheld",
                    Level::WARN,
                    rollup_id,
                    sync_height,
                    slot_start_ms,
                    "Sync block committed after its target L1 slot started; withholding its bundle",
                );
                super::recovery::record_verdict(
                    &optimistic,
                    sync_height,
                    post_batch_hash,
                    Some(super::recovery::BundleVerdict::Failed {
                        charge: AttemptCharge::None,
                    }),
                    has_reads,
                    authority.as_ref(),
                )
                .await;
                return;
            }
            // Past the node's own margin the bundle still goes out; the lateness is the node's.
            sent_late = deadlines.is_some_and(|(margin_ms, _)| now_ms > margin_ms);
            if sent_late {
                event!(
                    name: "eez.composer.bundle.sent_late",
                    Level::WARN,
                    rollup_id,
                    sync_height,
                    "Sync block committed after the submission slack; sending its bundle, whose failure charges nothing",
                );
            }
            (Some((dispatched, staged_at.elapsed())), has_reads)
        }
        // A historical chunk is sent at once; `emit_historical_chunk` logged its one event.
        None => (None, false),
    };
    let tx_count = bundle.len();
    let on_dispatch = move || {
        if let Some((dispatched, commit_wait)) = dispatched {
            log_dispatched(
                rollup_id,
                sync_height,
                post_batch_hash,
                tx_count,
                dispatched,
                commit_wait,
            );
        }
    };
    // Reserve most of the remaining submission margin for the relay itself.
    let tip_budget = std::time::Duration::from_millis(deadlines.map_or(100, |(margin_ms, _)| {
        margin_ms.saturating_sub(clock.now_unix_ms()) / 4
    }));
    observe_bundle_outcome(
        rollup_id,
        sync_height,
        bundle,
        post_batch_hash,
        expected_final_root,
        optimistic,
        submitter,
        target,
        on_dispatch,
        sent_late,
        has_reads,
        tip_budget,
        authority,
    )
    .await;
}

/// Log that a staged bundle goes out, `commit_wait` after it was staged.
fn log_dispatched(
    rollup_id: u64,
    sync_height: u64,
    post_batch_hash: alloy_primitives::TxHash,
    tx_count: usize,
    dispatched: Dispatched,
    commit_wait: std::time::Duration,
) {
    let commit_wait_ms = u64::try_from(commit_wait.as_millis()).unwrap_or(u64::MAX);
    match dispatched {
        Dispatched::Rich {
            entry_count,
            evicted_poison,
        } => event!(
            name: "eez.composer.bundle.dispatched",
            Level::INFO,
            event_name = "eez.composer.bundle.dispatched",
            rollup_id,
            sync_height,
            post_batch_hash = %post_batch_hash,
            tx_count,
            entry_count,
            evicted_poison,
            commit_wait_ms,
            "Sync block committed; sending its rich bundle",
        ),
        Dispatched::Minimal => event!(
            name: "eez.composer.phase1.bundle.dispatched",
            Level::INFO,
            event_name = "eez.composer.phase1.bundle.dispatched",
            rollup_id,
            sync_height,
            post_batch_hash = %post_batch_hash,
            commit_wait_ms,
            "Sync block committed; sending its minimal postBatch",
        ),
    }
}

/// Wait until the Sync block `expected` is committed. `Err(charge_attempt)`
/// withholds the bundle: the block was not committed, or another block was.
/// Only a block reth rejected as invalid charges its txs an attempt.
async fn await_commit(
    rollup_id: u64,
    sync_height: u64,
    expected: B256,
    released: tokio::sync::oneshot::Receiver<Option<B256>>,
) -> Result<(), bool> {
    match released.await {
        Ok(Some(committed)) if committed == expected => Ok(()),
        Ok(Some(committed)) => {
            event!(
                name: "eez.composer.bundle.withheld",
                Level::ERROR,
                rollup_id,
                sync_height,
                expected = %expected,
                committed = %committed,
                "a different block was committed for this bundle; withholding it",
            );
            Err(false)
        }
        Ok(None) => {
            event!(
                name: "eez.composer.bundle.withheld",
                Level::ERROR,
                rollup_id,
                sync_height,
                "reth rejected the Sync block as invalid; withholding its bundle and charging its txs",
            );
            Err(true)
        }
        Err(_) => {
            event!(
                name: "eez.composer.bundle.withheld",
                Level::WARN,
                rollup_id,
                sync_height,
                "Sync block was not committed; withholding its bundle",
            );
            Err(false)
        }
    }
}

/// A signed postBatch and the hash L1 reports for it, which excludes a blob
/// post's sidecar.
pub(super) struct SignedPostBatch {
    pub(super) raw: Bytes,
    pub(super) hash: B256,
}

/// Sign an EIP-1559 or blob L1 transaction for `postAndVerifyBatch` submission.
///
/// Sets `max_priority_fee_per_gas` from the caller (so we can order
/// the postBatch ahead of the held user_tx) and `max_fee_per_gas` to
/// `2 * base_fee + priority_fee` per the standard EIP-1559 formula.
///
/// # Errors
///
/// Returns a `String` error if the pending-nonce or latest-block RPC fails, or
/// if transaction signing fails.
async fn sign_post_batch_tx(
    signer: &alloy_signer_local::PrivateKeySigner,
    provider: &alloy_provider::RootProvider,
    eez_address: Address,
    calldata: Vec<u8>,
    chain_id: u64,
    priority_fee: u128,
    max_gas: u64,
    blob: Option<BlobCarrier>,
) -> Result<SignedPostBatch, String> {
    use alloy_consensus::{SignableTransaction as _, TxEip1559, TxEip4844, TxEip4844WithSidecar};
    use alloy_eips::BlockNumberOrTag;
    use alloy_network::TxSignerSync;
    use alloy_primitives::TxKind;
    use alloy_provider::Provider as _;
    use reth_ethereum_primitives::{Transaction, TransactionSigned};

    let from = signer.address();
    let nonce = provider.get_transaction_count(from).pending();
    let latest = provider.get_block_by_number(BlockNumberOrTag::Latest);
    let (nonce, latest) = tokio::join!(nonce, latest);
    let nonce = nonce.map_err(|e| format!("get_transaction_count({from}): {e}"))?;
    let latest = latest
        .map_err(|e| format!("get_block latest: {e}"))?
        .ok_or_else(|| "get_block latest: None".to_string())?;
    let base_fee = u128::from(latest.header.base_fee_per_gas.unwrap_or(0));
    let max_fee_per_gas = base_fee.saturating_mul(2).saturating_add(priority_fee);

    // Only gas USED is charged, so sign at the ceiling and let the drain's
    // projection bound the batch.
    let gas_limit = max_gas;
    // A calldata floor over the cap is invalid at ANY gas limit. Refusing means
    // no emission this slot; bounded chunks cover the range later.
    let floor_gas = calldata_floor_gas(&calldata);
    if floor_gas > max_gas {
        return Err(format!(
            "postBatch calldata floor {floor_gas} exceeds EEZ_MAX_POSTBATCH_GAS {max_gas} \
             ({} calldata bytes); refusing emission — bounded chunks cover the range",
            calldata.len(),
        ));
    }

    // Diagnostic only — from the outside a drained poster looks exactly like a
    // dead relay. Don't abort; the tx still lands if the base fee settles.
    let blob_reserve = blob.as_ref().map_or(U256::ZERO, |blob| {
        let blob_gas = blob.sidecar.blobs().len() as u64 * alloy_eips::eip4844::DATA_GAS_PER_BLOB;
        U256::from(blob_gas).saturating_mul(U256::from(blob.max_fee_per_blob_gas))
    });
    let required = U256::from(gas_limit)
        .saturating_mul(U256::from(max_fee_per_gas))
        .saturating_add(blob_reserve);
    let provider = provider.clone();
    tokio::spawn(async move {
        if let Ok(Ok(balance)) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            provider.get_balance(from).into_future(),
        )
        .await
            && balance < required
        {
            event!(
                name: "eez.composer.postbatch.poster_underfunded",
                Level::ERROR,
                poster = %from, balance = %balance, required = %required,
                gas_limit, max_fee_per_gas,
                "poster balance below postBatch gas reserve; fund the poster or the batch will not be included",
            );
        }
    });

    if let Some(BlobCarrier {
        hashes,
        sidecar,
        max_fee_per_blob_gas,
    }) = blob
    {
        let tx = TxEip4844 {
            chain_id,
            nonce,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas: priority_fee,
            to: eez_address,
            value: U256::ZERO,
            access_list: alloy_eips::eip2930::AccessList::default(),
            blob_versioned_hashes: hashes.to_vec(),
            max_fee_per_blob_gas,
            input: calldata.into(),
        };
        // Pooled network encoding: the relay needs the sidecar beside the tx.
        let mut pooled = TxEip4844WithSidecar { tx, sidecar };
        let sig = signer
            .sign_transaction_sync(&mut pooled)
            .map_err(|e| format!("sign blob postBatch: {e}"))?;
        let signed = pooled.into_signed(sig);
        return Ok(SignedPostBatch {
            hash: *signed.hash(),
            raw: signed.encoded_2718().into(),
        });
    }
    let mut tx = TxEip1559 {
        chain_id,
        nonce,
        gas_limit,
        max_fee_per_gas,
        max_priority_fee_per_gas: priority_fee,
        to: TxKind::Call(eez_address),
        value: U256::ZERO,
        access_list: alloy_eips::eip2930::AccessList::default(),
        input: calldata.into(),
    };
    let sig = signer
        .sign_transaction_sync(&mut tx)
        .map_err(|e| format!("sign postBatch tx: {e}"))?;
    let signed = TransactionSigned::new_unhashed(Transaction::Eip1559(tx), sig);
    let mut buf = Vec::with_capacity(512);
    signed.encode_2718(&mut buf);
    Ok(SignedPostBatch {
        hash: *signed.tx_hash(),
        raw: Bytes::from(buf),
    })
}

impl<L2> Batcher<L2>
where
    L2: BlockReader<Header = alloy_consensus::Header> + Send + Sync + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    pub(super) fn start_observer(
        &self,
        id: String,
        delivery: crate::composer::recovery::Delivery,
        optimistic: Arc<OptimisticallyIncluded>,
        staged: Option<Staged>,
        authority: Option<super::recovery::DeliveryAuthority>,
    ) {
        let tracked = authority.is_some();
        if tracked && !self.inner.observers.lock().unwrap().insert(id.clone()) {
            event!(
                name: "eez.composer.bundle.already_observed",
                Level::DEBUG,
                rollup_id = delivery.rollup_id,
                sync_height = delivery.sync_height,
                post_batch_hash = %delivery.post_batch_hash,
                delivery = %id,
                "an observer already runs for this delivery; not starting another",
            );
            return;
        }
        let observers = self.inner.observers.clone();
        let submitter = self.inner.submitter.clone();
        let deadlines = match delivery.target {
            BundleTarget::Exact { timestamp, .. } => Some(send_deadlines_ms(
                timestamp,
                self.inner.emission.timing.submission_slack(),
            )),
            _ => None,
        };
        let clock = self.inner.clock.clone();
        tokio::spawn(async move {
            send_after_commit(
                delivery.rollup_id,
                delivery.sync_height,
                delivery.bundle,
                delivery.post_batch_hash,
                delivery.expected_final_root,
                optimistic,
                submitter,
                delivery.target,
                staged,
                tokio::time::Instant::now(),
                deadlines,
                clock,
                authority,
            )
            .await;
            if tracked {
                observers.lock().unwrap().remove(&id);
            }
        });
    }
}

#[cfg(test)]
#[path = "batcher_tests.rs"]
mod batcher_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attestation_quorum::MAX_ATTESTERS;
    use crate::composer::budget::{PostBatchGasBudget, TxL1Gas};
    use crate::composer::recovery::{BundleVerdict, bundle_verdict, watch_unresolved};
    use crate::composer::tests::signed_user_tx;
    use alloy_primitives::TxHash;
    use std::collections::HashMap;

    #[tokio::test]
    async fn blob_post_is_a_pooled_tx_bound_to_its_sidecar() {
        use alloy_eips::{Decodable2718 as _, eip4844::env_settings::EnvKzgSettings};
        use alloy_provider::{ProviderBuilder, mock::Asserter};
        let signer = alloy_signer_local::PrivateKeySigner::random();
        let blobs = [vec![0_u8; eez_blob::BYTES_PER_BLOB]];
        for encoding in [
            eez_blob::BlobSidecarEncoding::Eip4844,
            eez_blob::BlobSidecarEncoding::Eip7594,
        ] {
            let asserter = Asserter::new();
            asserter.push_success(&alloy_primitives::U64::from(7));
            asserter.push_success(&alloy_rpc_types_eth::Block::<
                alloy_rpc_types_eth::Transaction,
            >::default());
            asserter.push_success(&U256::MAX);
            let SignedPostBatch { raw, hash } = sign_post_batch_tx(
                &signer,
                &ProviderBuilder::default().connect_mocked_client(asserter),
                Address::repeat_byte(0x11),
                vec![0xaa],
                1,
                1,
                DEFAULT_MAX_POSTBATCH_GAS,
                Some(BlobCarrier {
                    hashes: eez_blob::versioned_hashes(&blobs).unwrap().into(),
                    sidecar: eez_blob::prepare_blob_sidecar(&blobs, encoding).unwrap(),
                    max_fee_per_blob_gas: 1,
                }),
            )
            .await
            .unwrap();
            let pooled = alloy_consensus::Signed::<
                alloy_consensus::TxEip4844WithSidecar<
                    alloy_eips::eip7594::BlobTransactionSidecarVariant,
                >,
            >::decode_2718_exact(&raw)
            .unwrap();
            let tx = pooled.tx();
            tx.tx
                .validate_blob(&tx.sidecar, EnvKzgSettings::Default.get())
                .unwrap();
            // The composer observes `hash`; the submitter derives it from `raw`.
            assert_eq!(hash, *pooled.hash());
            assert_eq!(eez_blob::post_batch_tx_hash(&raw).unwrap(), hash);
        }
    }

    /// A bundle whose Sync block never commits is never sent, and recovery
    /// charges nothing unless reth rejected the block.
    #[tokio::test]
    async fn withheld_bundle_is_never_sent() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        // Every L1 read and the relay share this listener, which never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&connections);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                counted.fetch_add(1, Ordering::SeqCst);
                std::mem::forget(socket);
            }
        });
        let submitter = submitter_at(&url);
        let optimistic = Arc::new(OptimisticallyIncluded::new());
        let block = B256::repeat_byte(7);
        let post_batch = TxHash::repeat_byte(1);
        let parent =
            reth_primitives_traits::SealedHeader::seal_slow(alloy_consensus::Header::default());
        let _ = optimistic.begin(6, post_batch, parent, block, Vec::new());

        let (release, released) = BundleRelease::new();
        drop(release);
        let observer = send_after_commit(
            1,
            6,
            vec![signed_user_tx(21_000)],
            post_batch,
            block,
            Arc::clone(&optimistic),
            submitter,
            BundleTarget::Exact {
                block: 9,
                timestamp: 1,
            },
            Some(Staged {
                released,
                has_reads: false,
                dispatched: Dispatched::Minimal,
            }),
            tokio::time::Instant::now(),
            None,
            Arc::new(eez_timing::SystemClock),
            None,
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), observer)
            .await
            .expect("a withheld bundle must not wait on L1");

        assert_eq!(connections.load(Ordering::SeqCst), 0);
        let failed = optimistic.failed_for_recovery(0).unwrap();
        assert_eq!(failed.charge, AttemptCharge::None);

        // A block reth rejected charges its txs.
        let (release, released) = BundleRelease::new();
        release.rejected();
        assert_eq!(await_commit(1, 6, block, released).await, Err(true));
    }

    #[test]
    fn send_deadlines_are_the_slack_point_then_the_slot_start() {
        let slack = std::time::Duration::from_millis(1_300);
        assert_eq!(send_deadlines_ms(1_000, slack), (998_700, 1_000_000));
    }

    /// A bundle whose Sync block commits after its target L1 slot started is
    /// never sent, and recovery charges nothing.
    #[tokio::test]
    async fn bundle_after_its_slot_started_is_never_sent() {
        // Nothing listens here: an L1 read or a send would leave the observer waiting.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        assert_eq!(
            send_committed(&url, 1_001).await.charge,
            AttemptCharge::None
        );
    }

    /// A bundle whose Sync block commits past the node's margin but before its
    /// slot is still sent, and its drop charges nothing: the lateness is the node's.
    #[tokio::test]
    async fn late_bundle_is_sent_and_its_drop_charges_nothing() {
        let (url, _l1, sends) = l1_with_block_9().await;
        assert_eq!(send_committed(&url, 999).await.charge, AttemptCharge::None);
        assert_eq!(sends.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// Run the observer of a committed bundle pinned to L1 block 9 at timestamp
    /// 1 with a 100 ms slack, on a clock at `now_ms`, and return its failure.
    async fn send_committed(url: &str, now_ms: u64) -> crate::optimistic::FailedBatch {
        let optimistic = Arc::new(OptimisticallyIncluded::new());
        let block = B256::repeat_byte(7);
        let post_batch = TxHash::repeat_byte(1);
        let parent =
            reth_primitives_traits::SealedHeader::seal_slow(alloy_consensus::Header::default());
        let _ = optimistic.begin(6, post_batch, parent, block, Vec::new());

        let (release, released) = BundleRelease::new();
        release.committed(block);
        let observer = send_after_commit(
            1,
            6,
            vec![signed_user_tx(21_000)],
            post_batch,
            block,
            Arc::clone(&optimistic),
            submitter_at(url),
            BundleTarget::Exact {
                block: 9,
                timestamp: 1,
            },
            Some(Staged {
                released,
                has_reads: false,
                dispatched: Dispatched::Minimal,
            }),
            tokio::time::Instant::now(),
            Some(send_deadlines_ms(1, std::time::Duration::from_millis(100))),
            Arc::new(eez_timing::TokioClock::starting_at(now_ms)),
            None,
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), observer)
            .await
            .unwrap();
        optimistic.failed_for_recovery(0).unwrap()
    }

    /// A landed post whose settlement was unread and that L1 then applied
    /// nothing of fails without a charge, so it no longer holds the gate. A
    /// missing receipt alone may be a lagging provider and fails nothing.
    #[tokio::test]
    async fn unresolved_post_dropped_by_a_reorg_fails_uncharged() {
        let (url, _l1, _) = l1_with_block_9().await;
        let submitter = submitter_at(&url);
        // Post 1 has no receipt, post 2 reverted and post 3 succeeded.
        assert!(!fails_uncharged(&submitter, 1, 10).await, "block 10 unread");
        assert!(
            !fails_uncharged(&submitter, 3, 9).await,
            "the cursor decides"
        );
        assert!(fails_uncharged(&submitter, 1, 9).await, "reorged out");
        assert!(fails_uncharged(&submitter, 2, 10).await, "reverted");
        // A reverted post still has a receipt: its nonce is spent.
        assert!(
            submitter
                .receipt_exists(TxHash::repeat_byte(2))
                .await
                .unwrap()
        );
    }

    /// Watch the unresolved post `0xtag…` that landed in `l1_block` for a second:
    /// whether it fails without a charge, rather than staying pending.
    async fn fails_uncharged(submitter: &Submitter, tag: u8, l1_block: u64) -> bool {
        let optimistic = OptimisticallyIncluded::new();
        let post_batch = TxHash::repeat_byte(tag);
        let parent =
            reth_primitives_traits::SealedHeader::seal_slow(alloy_consensus::Header::default());
        let _ = optimistic.begin(6, post_batch, parent, B256::ZERO, Vec::new());
        let watch = watch_unresolved(1, 6, post_batch, l1_block, &optimistic, submitter, None);
        if tokio::time::timeout(std::time::Duration::from_secs(1), watch)
            .await
            .is_err()
        {
            return false;
        }
        optimistic
            .failed_for_recovery(0)
            .is_some_and(|failed| failed.charge == AttemptCharge::None)
    }

    /// A relay without `eth_sendBundle` gets only the postBatch, through the
    /// mempool: a user tx sent there could run before its entry and revert.
    /// No builder took the bundle, so its failure charges nothing.
    #[tokio::test]
    async fn without_send_bundle_only_the_post_batch_is_sent() {
        assert_mempool_fallback(false).await;
    }

    #[tokio::test]
    async fn mempool_rejection_keeps_the_fallback_uncharged() {
        assert_mempool_fallback(true).await;
    }

    async fn assert_mempool_fallback(reject: bool) {
        // No eth_sendBundle; L1 is past block 9 and holds no receipts.
        let sent = Arc::new(std::sync::Mutex::new(Vec::<Bytes>::new()));
        let mut module = jsonrpsee::RpcModule::new(Arc::clone(&sent));
        module
            .register_method("eth_sendRawTransaction", move |params, sent, _| {
                sent.lock().unwrap().push(params.one().unwrap());
                if reject {
                    return Err(jsonrpsee::types::ErrorObjectOwned::owned(
                        -32000,
                        "insufficient funds for gas",
                        None::<()>,
                    ));
                }
                Ok(B256::ZERO)
            })
            .unwrap();
        module
            .register_method("eth_getTransactionReceipt", |_, _, _| ())
            .unwrap();
        module
            .register_method("eth_blockNumber", |_, _, _| "0xa")
            .unwrap();
        module
            .register_method("eth_getBlockByNumber", |_, _, _| {
                let header = alloy_rpc_types_eth::Header::new(alloy_consensus::Header {
                    number: 9,
                    ..Default::default()
                });
                serde_json::to_value(
                    alloy_rpc_types_eth::Block::<alloy_rpc_types_eth::Transaction>::empty(header),
                )
                .unwrap()
            })
            .unwrap();
        let server = jsonrpsee::server::ServerBuilder::default()
            .build("127.0.0.1:0")
            .await
            .unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        let _server = server.start(module);

        let bundle = [signed_user_tx(21_000), signed_user_tx(30_000)];
        let submitter = submitter_at(&url);
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            submitter.send_bundle(&bundle, BundleTarget::ExactBlock { block: 9 }, || {}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(*sent.lock().unwrap(), bundle[..1]);
        assert_eq!(outcome.reply, eez_l1::RelayReply::Unsupported);
        assert_eq!(
            bundle_verdict(&outcome, B256::ZERO, false),
            BundleVerdict::Failed {
                charge: AttemptCharge::None
            }
        );
    }

    /// A submitter whose L1 reads and relay both go to `url`.
    fn submitter_at(url: &str) -> Submitter {
        let config = eez_l1::SubmitterConfig {
            builder_rpc_url: url.parse().unwrap(),
            reader: eez_l1::L1ReaderConfig {
                rpc_url: url.parse().unwrap(),
                trace_rpc_url: url.parse().unwrap(),
                eez: Address::ZERO,
                rollup_id: 1,
                deploy_block: 0,
                beacon_url: None,
            },
            target_rpc_url: None,
            l1_block_time: std::time::Duration::from_secs(12),
            submission_slack: std::time::Duration::from_millis(100),
            poster: alloy_signer_local::PrivateKeySigner::random(),
        };
        Submitter::new(config, Arc::new(eez_timing::SystemClock))
    }

    /// An L1 whose only block is an empty block 9 at timestamp 1, where tx
    /// `0x02…` reverted and tx `0x03…` succeeded, behind a relay that accepts
    /// every bundle. Returns its URL, server and bundle count.
    async fn l1_with_block_9() -> (
        String,
        jsonrpsee::server::ServerHandle,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let sends = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut module = jsonrpsee::RpcModule::new(Arc::clone(&sends));
        let header = alloy_rpc_types_eth::Header::new(alloy_consensus::Header {
            number: 9,
            timestamp: 1,
            ..Default::default()
        });
        let block = alloy_rpc_types_eth::Block::<alloy_rpc_types_eth::Transaction>::empty(header);
        let block = serde_json::to_value(block).unwrap();
        module
            .register_method("eth_getBlockByNumber", move |params, _, _| {
                let (number, _): (alloy_eips::BlockNumberOrTag, bool) = params.parse().unwrap();
                (number == alloy_eips::BlockNumberOrTag::Number(9)).then(|| block.clone())
            })
            .unwrap();
        let receipt = |tag: u8, status: bool| {
            let receipt = alloy_rpc_types_eth::TransactionReceipt {
                inner: alloy_consensus::ReceiptEnvelope::Eip1559(
                    alloy_consensus::ReceiptWithBloom {
                        receipt: alloy_consensus::Receipt {
                            status: status.into(),
                            cumulative_gas_used: 0,
                            logs: Vec::<alloy_rpc_types_eth::Log>::new(),
                        },
                        logs_bloom: alloy_primitives::Bloom::ZERO,
                    },
                ),
                transaction_hash: TxHash::repeat_byte(tag),
                transaction_index: Some(0),
                block_hash: Some(B256::ZERO),
                block_number: Some(9),
                gas_used: 0,
                effective_gas_price: 0,
                blob_gas_used: None,
                blob_gas_price: None,
                from: Address::ZERO,
                to: None,
                contract_address: None,
            };
            (
                TxHash::repeat_byte(tag),
                serde_json::to_value(receipt).unwrap(),
            )
        };
        let receipts = HashMap::from([receipt(2, false), receipt(3, true)]);
        module
            .register_method("eth_getTransactionReceipt", move |params, _, _| {
                receipts.get(&params.one::<TxHash>().unwrap()).cloned()
            })
            .unwrap();
        module
            .register_method("eth_sendBundle", |_, sends, _| {
                sends.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })
            .unwrap();
        let server = jsonrpsee::server::ServerBuilder::default()
            .build("127.0.0.1:0")
            .await
            .unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        (url, server.start(module), sends)
    }

    /// The postBatch and historical chunk targets of each slot mode.
    #[test]
    fn bundle_targets_follow_the_slot_mode() {
        use BundleTarget::{Exact, ExactBlock, NextBlock};
        let l1_parent = L1BlockRef {
            number: 101,
            hash: B256::repeat_byte(1),
            timestamp: 1_700_000_000,
        };
        let timestamp = 1_700_000_012;
        let child = 102;
        // (mode, postBatch target, historical chunk target)
        let rows = [
            (
                SyncSlotMode::Steady,
                Exact {
                    block: child,
                    timestamp,
                },
                ExactBlock { block: child },
            ),
            (
                SyncSlotMode::Catchup,
                NextBlock,
                ExactBlock { block: child },
            ),
            (SyncSlotMode::Empty, NextBlock, NextBlock),
        ];
        for (mode, bundle, historical) in rows {
            assert_eq!(
                bundle_targets_for_slot(l1_parent, timestamp, mode),
                (bundle, historical),
                "{mode:?}"
            );
        }
    }

    /// Every row of the Sync-slot decision; the first check that holds decides.
    #[test]
    fn slot_emission_follows_the_decision_table() {
        use NoPostReason::{BatchInFlight, BlobFeeUnavailable, MissesL1Slot};
        use SlotEmission::{EmptyBlock, HistoricalChunk, MinimalBatch, Ticket};
        use SyncSlotMode::{Catchup, Empty, Steady};
        const CURSOR: u64 = 1_000;
        const MAX_BLOCKS: u64 = 300;
        let fee = || Some("blob base fee over the cap".to_owned());
        let no_fee = || BlobFeeUnavailable("blob base fee over the cap".to_owned());
        let past_cap = CURSOR + MAX_BLOCKS + 1;
        let at_cap = CURSOR + MAX_BLOCKS;
        // (mode, batch in flight, blob fee error, Sync height, emission)
        let rows = [
            // A batch in flight decides first, whatever else holds.
            (Steady, true, fee(), past_cap, EmptyBlock(BatchInFlight)),
            (Catchup, true, None, past_cap, EmptyBlock(BatchInFlight)),
            (Empty, true, None, CURSOR + 1, EmptyBlock(BatchInFlight)),
            // Then a blob fee that cannot land, ahead of the cap and the mode.
            (Steady, false, fee(), past_cap, EmptyBlock(no_fee())),
            (Catchup, false, fee(), CURSOR + 1, EmptyBlock(no_fee())),
            (Empty, false, fee(), CURSOR + 1, EmptyBlock(no_fee())),
            (Empty, false, fee(), at_cap, EmptyBlock(no_fee())),
            (Empty, false, fee(), past_cap, EmptyBlock(no_fee())),
            // Past the cap a historical chunk, in every mode.
            (Steady, false, None, past_cap, HistoricalChunk),
            (Catchup, false, None, past_cap, HistoricalChunk),
            (Empty, false, None, past_cap, HistoricalChunk),
            // At or under the cap the mode decides.
            (Empty, false, None, at_cap, EmptyBlock(MissesL1Slot)),
            (Catchup, false, None, at_cap, MinimalBatch),
            (Steady, false, None, at_cap, Ticket),
            (Steady, false, None, CURSOR + 1, Ticket),
            // A cursor above the Sync height leaves no backlog.
            (Steady, false, None, CURSOR - 1, Ticket),
        ];
        for (mode, batch_in_flight, blob_fee_error, sync_height, emission) in rows {
            let inputs = SlotInputs {
                mode,
                batch_in_flight,
                blob_fee_error,
                cursor: CURSOR,
                sync_height,
                max_blocks: MAX_BLOCKS,
            };
            assert_eq!(slot_emission(inputs.clone()), emission, "{inputs:?}");
            // A fee error always gives an empty block, so the fee read is
            // skipped exactly where the block is empty without one.
            let no_fee_error = SlotInputs {
                blob_fee_error: None,
                ..inputs.clone()
            };
            assert_eq!(
                slot_can_post(&inputs),
                !matches!(slot_emission(no_fee_error), EmptyBlock(_)),
                "{inputs:?}"
            );
        }
    }

    #[test]
    fn submission_identity_must_match_post_batch_signer() {
        let poster = Address::repeat_byte(0xa);
        assert!(ensure_submission_identity(poster, poster).is_ok());

        let err = ensure_submission_identity(poster, Address::repeat_byte(0xb)).unwrap_err();
        assert!(matches!(
            err,
            ComposerConfigError::SubmissionIdentityMismatch {
                submitter_poster,
                post_batch_signer,
            } if submitter_poster == poster && post_batch_signer == Address::repeat_byte(0xb)
        ));
    }

    #[test]
    fn gas_budget_out_of_range_clamps_to_default() {
        // In range → honoured.
        assert_eq!(clamp_max_postbatch_gas(12_000_000, 1), 12_000_000);
        assert_eq!(
            clamp_max_postbatch_gas(min_viable_postbatch_gas(1), 1),
            min_viable_postbatch_gas(1)
        );
        assert_eq!(
            clamp_max_postbatch_gas(min_viable_postbatch_gas(1) - 1, 1),
            DEFAULT_MAX_POSTBATCH_GAS
        );
        assert_eq!(
            clamp_max_postbatch_gas(DEFAULT_MAX_POSTBATCH_GAS, 1),
            DEFAULT_MAX_POSTBATCH_GAS
        );
        assert_eq!(clamp_max_postbatch_gas(1, 1), DEFAULT_MAX_POSTBATCH_GAS);
        // Above the EIP-7825 tx gas cap no tx is valid at any block limit.
        assert_eq!(
            clamp_max_postbatch_gas(DEFAULT_MAX_POSTBATCH_GAS + 1, 1),
            DEFAULT_MAX_POSTBATCH_GAS
        );
    }

    /// Any ceiling the clamp accepts must let the drain take at least one tx.
    #[test]
    fn the_lowest_accepted_ceiling_still_admits_one_held_tx() {
        for attesters in 1..=MAX_ATTESTERS as u64 {
            let lowest = min_viable_postbatch_gas(attesters);
            assert_eq!(clamp_max_postbatch_gas(lowest, attesters), lowest);
            let mut budget = PostBatchGasBudget::new(lowest, attesters);
            assert!(
                budget.try_accept(TxL1Gas {
                    entries: 1,
                    calldata_gas: 0,
                    target_gas: 0,
                }),
                "with {attesters} attesters the lowest accepted ceiling admits no tx — every \
                 drain would evict its first held tx as poison",
            );
        }
    }

    #[test]
    fn empty_candidate_grid_is_highest_first() {
        // The pure half of boundary selection: which on-grid offsets below the
        // snapped height are empty. Regression: an earlier revision folded a
        // per-block framing allowance into the same vector that carried the
        // emptiness flag, so NO candidate ever qualified and emission died.
        let pick = |empty: &[bool], k: usize| -> Vec<usize> {
            (0..empty.len()).step_by(k).filter(|&i| empty[i]).collect()
        };
        assert_eq!(pick(&[true; 12], 5), vec![0, 5, 10]);
        // Snapped height carries txs → the next K down leads.
        let mut e = [true; 12];
        e[0] = false;
        assert_eq!(pick(&e, 5), vec![5, 10]);
        // Only off-grid blocks empty → nothing to settle at.
        let mut e = [false; 12];
        e[3] = true;
        assert!(pick(&e, 5).is_empty());
        // Range shorter than one step still offers the snapped height.
        assert_eq!(pick(&[true, true, true], 5), vec![0]);
    }

    #[test]
    fn grid_aligned_cap_rounds_down_to_k_multiples() {
        // Already aligned → untouched. The default (300) divides by every K a
        // sane deployment uses (12s/2s→6, 12s/3s→4, 5s/1s→5), so it rarely moves.
        assert_eq!(grid_aligned_cap(300, 5), 300);
        assert_eq!(grid_aligned_cap(300, 6), 300);
        assert_eq!(grid_aligned_cap(300, 4), 300);
        // Not aligned → the largest multiple below, since a boundary can only
        // land on the grid; the remainder was never spendable.
        assert_eq!(grid_aligned_cap(300, 7), 294);
        assert_eq!(grid_aligned_cap(102, 5), 100);
        // Below one K there is no reachable grid height above the cursor.
        assert_eq!(grid_aligned_cap(3, 5), 5);
        assert_eq!(grid_aligned_cap(5, 5), 5);
    }
}
