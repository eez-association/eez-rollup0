//! The steps of `Batcher::prepare_post_batch_raw`: batch assembly,
//! settlement stitching, DA payload, gas projection, blob carriage and
//! proof attachment. Free functions, so each step reads on its own.

use std::collections::HashMap;

use alloy_primitives::aliases::I192;
use alloy_primitives::{B256, Bytes, U256};
use alloy_sol_types::SolCall;
use eez_protocol::abi::{ExecutionEntrySol, L2ToL1CallSol};
use eez_prover::ProverError;
use reth_primitives_traits::AlloyBlockHeader;
use tracing::{Level, event};

use super::L1Posting;
use super::batcher::{PreparePostBatchError, ensure_batch_registry_native};
use super::blob::{PendingSidecar, PhysicalBlobs, finish_blob_carrier, target_blob_limit};
use super::budget::{
    MAX_PROOF_BYTES, attestation_gas, calldata_floor_gas, calldata_gas, deferred_storage_gas,
    extra_call_gas, projected_postbatch_gas, read_storage_gas,
};
use crate::attestation_quorum::{Attestation, assign_proof_systems};
use crate::local::SyncCandidates;
use crate::prover_retry::validate_actionable_prover_failure;

/// Assemble the ordered entries and finalize their settlement updates.
pub(super) fn build_settlement_batch(
    rollup_id: u64,
    compositions: &[&eez_protocol::Composition],
    outbound_entries: &[Vec<ExecutionEntrySol>],
    pre_block_hash: B256,
    candidates: &SyncCandidates,
    sync_block_hash: B256,
    live_l1_context: bool,
) -> Result<eez_protocol::EvmBatch, String> {
    let mut batch = assemble_batch(
        rollup_id,
        compositions,
        outbound_entries,
        pre_block_hash,
        candidates.anchor,
        live_l1_context,
    )?;
    let inbound_ether = inbound_ether_map(compositions);
    stitch_settlement(
        &mut batch,
        rollup_id,
        outbound_entries,
        &candidates.per_effect,
        &inbound_ether,
        sync_block_hash,
    )?;

    // The contract drains the leading contiguous `proxyEntryHash == 0` run
    // inline: one anchor plus the outbound immediate entries.
    // Inbound deferred entries (proxyEntryHash != 0) queue for
    // `executeCrossChainCall` consumption. N=0 for inbound-only → 1.
    batch.immediateEntryCount = U256::from(1 + outbound_entries.len() as u64);

    // Registry-id settlement gate: refuse a batch carrying any non-registry
    // destinationRollupId (e.g. an un-rewritten MAINNET(0) outbound entry).
    ensure_batch_registry_native(&batch, rollup_id)?;
    Ok(batch)
}

/// Merge the slot's compositions into ONE batch, prepend the leading
/// immediate (anchor) entry, and splice the outbound settlement entries
/// after it — entry order `[anchor | outbound | inbound]`.
fn assemble_batch(
    rollup_id: u64,
    compositions: &[&eez_protocol::Composition],
    outbound_entries: &[Vec<ExecutionEntrySol>],
    anchor_current_root: B256,
    anchor_new_root: B256,
    live_l1_context: bool,
) -> Result<eez_protocol::EvmBatch, String> {
    // Merge inbound compositions' L1 source batches, or start empty so an
    // idle Sync slot can carry only the leading immediate entry that
    // advances L1's stored root.
    let mut batch = if compositions.is_empty() {
        eez_protocol::EvmBatch::default()
    } else {
        let mut b = compositions[0].source.batch.clone();
        for c in &compositions[1..] {
            b.entries.extend(c.source.batch.entries.iter().cloned());
            b.staticEntries
                .extend(c.source.batch.staticEntries.iter().cloned());
        }
        b
    };
    batch.blockNumber = if live_l1_context { u64::MAX } else { 0 };

    // Prepend one leading immediate entry (`proxyEntryHash == 0`)
    // covering all L2 effects before the sync block — EEZ.sol drains
    // it inline during postAndVerifyBatch, applying its state update
    // against L1's recorded root.
    //
    // `currentRoot` = hash(posted), the L1-confirmed cursor block — must
    // equal L1.config.root at postBatch time so the deriver's
    // check_claimed_state agrees. `newRoot` = the Sync block sealed over no
    // transactions, so the anchor already sits at the Sync block's height
    // and later effect entries chain from it. With no effects that block IS
    // the Sync block, so it is also the required endpoint.
    let immediate_entry = ExecutionEntrySol {
        rollupUpdates: vec![eez_protocol::abi::RollupUpdateSol {
            rollupId: rollup_id,
            currentRoot: anchor_current_root,
            newRoot: anchor_new_root,
            etherDelta: I192::ZERO,
        }],
        proxyEntryHash: B256::ZERO,
        l2ToL1Calls: Vec::new(),
        expectedL1ToL2Calls: Vec::new(),
        rollingHash: B256::ZERO,
        destinationRollupId: rollup_id,
        success: true,
        returnData: Bytes::new(),
    };
    batch.entries.insert(0, immediate_entry);

    // Splice OUTBOUND settlement entries after the leading anchor; its state
    // update is attached below. The contract drains the contiguous
    // `proxyEntryHash==0` run inline, so order must be
    // `[anchor | outbound | inbound]`. `dest=rid` is the settlement's source
    // rollup (not the call's MAINNET target); `_validateStructure` checks it.
    for (k, group) in outbound_entries.iter().enumerate() {
        let entry = merge_outbound_group(rollup_id, group).map_err(|error| {
            event!(
                name: "eez.composer.post_batch.outbound_group_invalid",
                Level::ERROR,
                rollup_id,
                group = k,
                error = %error,
                "outbound group cannot settle as one entry; refusing to build the postBatch",
            );
            format!("outbound group {k}: {error}")
        })?;
        batch.entries.insert(1 + k, entry);
    }
    Ok(batch)
}

/// The one entry an outbound group settles as: the members' calls in order,
/// no result (the calls' results fold into the rolling hash at finalize),
/// destined for the settlement's source rollup. Since compose.v1 a group may
/// come from a remote composer, so every member is checked to be one plain
/// outbound call before its other fields are dropped.
pub(super) fn merge_outbound_group(
    rollup_id: u64,
    group: &[ExecutionEntrySol],
) -> Result<ExecutionEntrySol, String> {
    if group.is_empty() {
        return Err("group has no entries".into());
    }
    for (i, member) in group.iter().enumerate() {
        if member.proxyEntryHash != B256::ZERO {
            return Err(format!("member {i} has a nonzero proxyEntryHash"));
        }
        if !member.success {
            return Err(format!("member {i} is not successful"));
        }
        if !member.expectedL1ToL2Calls.is_empty() {
            return Err(format!(
                "member {i} carries {} expectedL1ToL2Calls",
                member.expectedL1ToL2Calls.len(),
            ));
        }
        if member.l2ToL1Calls.len() != 1 {
            return Err(format!(
                "member {i} carries {} calls, not one",
                member.l2ToL1Calls.len(),
            ));
        }
    }
    Ok(merged_outbound_entry(rollup_id, group))
}

/// [`merge_outbound_group`] without its checks: the entry a non-empty group
/// becomes, which the drain prices.
pub(super) fn merged_outbound_entry(
    rollup_id: u64,
    group: &[ExecutionEntrySol],
) -> ExecutionEntrySol {
    let mut entry = group.first().cloned().unwrap_or_default();
    entry.l2ToL1Calls = group
        .iter()
        .flat_map(|member| member.l2ToL1Calls.iter().cloned())
        .collect();
    entry.returnData = Bytes::new();
    entry.destinationRollupId = rollup_id;
    entry
}

/// Map `proxyEntryHash → +V` for the value-bearing inbound deferred entries
/// of the slot's compositions.
fn inbound_ether_map(compositions: &[&eez_protocol::Composition]) -> HashMap<B256, I192> {
    // Deposit value for inbound deferred entries: the lean on-chain entry binds
    // V only in its `proxyEntryHash` preimage, so read V from the DA sidecar
    // (`targets[].batch`, same `proxyEntryHash`). Value-free → absent → 0.
    compositions
        .iter()
        .flat_map(|c| c.targets.iter())
        .flat_map(|t| t.batch.entries.iter())
        .filter_map(|e| {
            let v = e.l2ToL1Calls.first()?.value;
            if v.is_zero() {
                return None;
            }
            eez_protocol::abi::u256_to_i192(v).map(|d| (e.proxyEntryHash, d))
        })
        .collect()
}

/// Attach one chained settlement state update to each cross-chain effect
/// entry, stitch the per-rollup `currentRoot` chain so it ends at the Sync
/// block, then finalize the L1 rolling hashes over the stitched updates.
fn stitch_settlement(
    batch: &mut eez_protocol::EvmBatch,
    rollup_id: u64,
    outbound_entries: &[Vec<ExecutionEntrySol>],
    per_effect: &[B256],
    inbound_ether: &HashMap<B256, I192>,
    sync_block_hash: B256,
) -> Result<(), String> {
    // Cross-chain entries arrive with EMPTY `rollupUpdates`; attach one chained
    // settlement state update to each (the anchor already has its own) — else
    // `_applyRollupUpdates` no-ops and the L2 root never settles. Direction by
    // `proxyEntryHash`: outbound (== 0) → `-V` (via `outbound_ether_out`; None =
    // overflow → reject); inbound (!= 0) → `+V` deposit.
    // Value-free → 0.
    // `newRoot` = effect `k`'s per-effect root `candidates.per_effect[k]`; entries are
    // ordered `[outbound… | inbound…]`, matching the Sync block's pair-ends.
    // The prover requires this exact per-entry value. `currentRoot` is fixed
    // by the stitch below.
    let mut effect_k = 0usize;
    for entry in &mut batch.entries {
        // Preserve the anchor's existing state update and fill only the
        // cross-chain effect entries, which arrive empty.
        if !entry.rollupUpdates.is_empty() {
            continue;
        }
        let ether_delta = if entry.proxyEntryHash == B256::ZERO {
            let v = eez_protocol::entries::outbound_ether_out(entry).ok_or_else(|| {
                format!(
                    "outbound entry: released value overflows \
                     (l2ToL1Calls={})",
                    entry.l2ToL1Calls.len(),
                )
            })?;
            if v.is_zero() {
                I192::ZERO
            } else {
                -eez_protocol::abi::u256_to_i192(v)
                    .ok_or_else(|| format!("outbound etherOut {v} overflows int192"))?
            }
        } else {
            inbound_ether
                .get(&entry.proxyEntryHash)
                .copied()
                .unwrap_or(I192::ZERO)
        };
        let new_root = *per_effect.get(effect_k).ok_or_else(|| {
            format!(
                "settlement stitch: effect entry {effect_k} has no per-effect root \
                 (only {} pair-end roots — pair-end/entry misalignment)",
                per_effect.len(),
            )
        })?;
        entry.rollupUpdates = vec![eez_protocol::abi::RollupUpdateSol {
            rollupId: rollup_id,
            currentRoot: B256::ZERO,
            newRoot: new_root,
            etherDelta: ether_delta,
        }];
        effect_k += 1;
    }
    if effect_k != per_effect.len() {
        return Err(format!(
            "settlement stitch: {effect_k} effect entries but {} per-effect roots \
             (pair-end/entry misalignment)",
            per_effect.len(),
        ));
    }

    // Stitch the per-rollup state-update chain: EEZ.sol `_applyRollupUpdates`
    // enforces `config.root == update.currentRoot` then sets it to
    // `newRoot`, so each entry's `currentRoot` must chain to the prior
    // entry's `newRoot`. This chains `posted → E → R_0 → … → R_last`, with
    // `E` the empty prefix and `R_last` the terminal, satisfying both EEZ.sol
    // and the prover's effect-prefix gate.
    let mut running_roots: HashMap<u64, B256> = HashMap::new();
    for entry in &mut batch.entries {
        for update in &mut entry.rollupUpdates {
            if let Some(prev_new) = running_roots.get(&update.rollupId).copied() {
                update.currentRoot = prev_new;
            }
            running_roots.insert(update.rollupId, update.newRoot);
        }
    }

    // The validating proof path enforces that the chain ends at the Sync
    // block's final root. Debug builds also check the local stitching
    // invariant here before the proof signer independently validates it.
    debug_assert_eq!(
        batch
            .entries
            .last()
            .and_then(|entry| entry.rollupUpdates.last())
            .map(|update| update.newRoot),
        Some(sync_block_hash),
        "settlement chain must end at the Sync-block state root",
    );

    // The L1 rolling seed commits the finalized ordered state updates, so
    // it can only be computed after the stitch above has set every
    // `currentRoot`.
    let mut call_results = vec![Vec::new(); batch.entries.len()];
    for (results, group) in call_results.iter_mut().skip(1).zip(outbound_entries) {
        *results = group.iter().map(|oe| oe.returnData.clone()).collect();
    }
    eez_protocol::entries::finalize_l1_rolling_hashes_with_results(batch, &call_results)
        .map_err(|error| format!("finalize L1 rolling hashes: {error}"))
}

/// The L2 block range `(from, to, span)` the batch covers: from the first
/// unposted block after `posted` to the Sync block at `parent_number + 1`.
pub(super) fn batch_range(
    posted: u64,
    parent_number: u64,
    max_blocks: u64,
) -> Result<(u64, u64, u64), String> {
    let from = posted + 1;
    let sync_block_number = parent_number + 1;
    if sync_block_number < from {
        return Err(format!(
            "sync block {sync_block_number} <= L1-confirmed cursor {posted}; \
             composer is behind its own posted batches"
        ));
    }
    // Invariant 7: `prepare_sync_slot` bounds every range, so reaching this
    // is a decision-layer bug, not an operating condition.
    let span = sync_block_number - from + 1;
    if span > max_blocks {
        return Err(format!(
            "batch range {from}..={sync_block_number} spans {span} blocks, over \
             MAX_BLOCKS_PER_BATCH ({max_blocks}) — emission bug",
        ));
    }
    Ok((from, sync_block_number, span))
}

/// The DA payload: the committed intermediate blocks plus the Sync block,
/// and the published actions of the outbound and inbound entries.
pub(super) fn build_da_payload(
    rollup_id: u64,
    mut blocks: Vec<eez_payload_codec::SpanBlock>,
    terminal_header: &reth_primitives_traits::SealedHeader<alloy_consensus::Header>,
    outbound_user_txs: &[Bytes],
    compositions: &[&eez_protocol::Composition],
    outbound_entries: &[Vec<ExecutionEntrySol>],
) -> Result<
    (
        Vec<eez_payload_codec::SpanBlock>,
        Vec<Vec<eez_payload_codec::Action>>,
    ),
    String,
> {
    // Outbound user txs aren't reconstructible from the entries (only the load
    // is), so they travel in the Sync-block DA here; the deriver interleaves
    // them with the rebuilt loads. Inbound-only → empty.
    blocks.push(eez_payload_codec::SpanBlock {
        // Read off the terminal header.
        beneficiary: terminal_header.beneficiary().into(),
        extra_data: terminal_header.extra_data().to_vec(),
        transactions: outbound_user_txs.iter().map(|b| b.to_vec()).collect(),
    });
    // Outbound entries describe L1 settlement and L2 loads; inbound target
    // batches carry the delivery inputs. Published as actions in that order
    // — a lean inbound entry binds its call only via `proxyEntryHash`, so
    // this is its only published copy. L1 reads follow every effect: they have
    // no delivery for an effect ordinal to name.
    let action = |entry: &ExecutionEntrySol| {
        eez_protocol::entries::manifest::action_from_entry(entry, eez_protocol::RollupId(rollup_id))
            .map_err(|e| format!("DA action for entry: {e}"))
    };
    let actions: Vec<Vec<eez_payload_codec::Action>> = outbound_entries
        .iter()
        .map(|group| group.iter().map(action).collect())
        .chain(
            compositions
                .iter()
                .flat_map(|c| c.targets.iter())
                .flat_map(|t| t.batch.entries.iter())
                .map(|entry| action(entry).map(|action| vec![action])),
        )
        .chain(
            compositions
                .iter()
                .flat_map(|c| c.targets.iter())
                .flat_map(|t| t.batch.staticEntries.iter())
                .map(|read| {
                    eez_protocol::entries::manifest::action_from_static_entry(
                        read,
                        eez_protocol::RollupId(rollup_id),
                    )
                    .map(|action| vec![action])
                    .map_err(|e| format!("DA action for read: {e}"))
                }),
        )
        .collect::<Result<_, String>>()?;
    // A failed action is never emitted: an unsuccessful call is rejected
    // as unsupported long before it becomes an entry.
    if let Some(at) = actions.iter().flatten().position(|a| !a.success) {
        return Err(format!(
            "action {at} of {} failed; we do not emit failed actions",
            actions.iter().map(Vec::len).sum::<usize>(),
        ));
    }
    Ok((blocks, actions))
}

/// The batch's L1 reads, each with how many of the Sync block's effects precede
/// it, recovered from the root it is pinned to. The call itself is only in the
/// sidecar.
pub(super) fn pinned_reads(
    batch: &eez_protocol::EvmBatch,
    compositions: &[&eez_protocol::Composition],
    candidates: &SyncCandidates,
) -> Result<Vec<(usize, L2ToL1CallSol)>, String> {
    let sidecars: Vec<_> = compositions
        .iter()
        .flat_map(|c| c.targets.iter())
        .flat_map(|t| t.batch.staticEntries.iter())
        .collect();
    if sidecars.len() != batch.staticEntries.len() {
        return Err(format!(
            "{} read sidecars for {} static entries",
            sidecars.len(),
            batch.staticEntries.len(),
        ));
    }
    // The RPC carries root pins, not positions. Reads are in execution
    // order, so advance only when the pin changes and never rewind the fork.
    let mut effects_before = 0;
    let mut root = candidates.anchor;
    batch
        .staticEntries
        .iter()
        .zip(sidecars)
        .enumerate()
        .map(|(i, (entry, sidecar))| {
            let [pin] = entry.expectedRoots.as_slice() else {
                return Err(format!("static entry {i} needs one root pin"));
            };
            while root != pin.root {
                root = *candidates.per_effect.get(effects_before).ok_or_else(|| {
                    format!("static entry {i} has an unknown or out-of-order root")
                })?;
                effects_before += 1;
            }
            let call = sidecar
                .l2ToL1Calls
                .first()
                .ok_or_else(|| format!("read sidecar {i} names no call"))?;
            Ok((effects_before, call.clone()))
        })
        .collect()
}

/// Encode the DA payload into the batch: blobs when blob posting is
/// configured (returned for the budget check and the sidecar), else calldata.
pub(super) async fn encode_da<'a>(
    ctx: &'a L1Posting,
    l1_block_time: std::time::Duration,
    bundle_target: eez_l1::BundleTarget,
    rollup_id: u64,
    blocks: &[eez_payload_codec::SpanBlock],
    actions: &[Vec<eez_payload_codec::Action>],
    batch: &mut eez_protocol::EvmBatch,
) -> Result<Option<PhysicalBlobs<'a>>, String> {
    // Blob settlement carries the stream in blobs sized for the target's fork.
    if let Some(config) = &ctx.blob_posting {
        let limit =
            target_blob_limit(&ctx.l1_provider, config, l1_block_time, bundle_target).await?;
        let blobs = eez_payload_codec::encode_blob_container(rollup_id, blocks, actions)
            .map_err(|e| format!("eez_payload_codec::encode_blob_container: {e}"))?;
        batch.callData = Bytes::new();
        batch.blobIndices = (0..blobs.len()).map(U256::from).collect();
        Ok(Some(PhysicalBlobs {
            config,
            blobs,
            limit,
        }))
    } else {
        let payload = eez_payload_codec::encode_container(rollup_id, blocks, actions)
            .map_err(|e| format!("eez_payload_codec::encode_container: {e}"))?;
        batch.callData = Bytes::from(payload);
        Ok(None)
    }
}

/// Projected `postAndVerifyBatch` gas of the batch sized with a worst-case
/// proof from each of `proof_count` attesters, and that call's byte length.
pub(super) fn postbatch_gas_with_floor(
    batch: &eez_protocol::EvmBatch,
    proof_count: usize,
    outbound_target_gas: u64,
    attesters: u64,
) -> (u64, usize) {
    // Sized for every configured attester: the grace window can collect a
    // proof from each of them.
    let mut sized = batch.clone();
    sized.proofs = vec![Bytes::from(vec![0xffu8; MAX_PROOF_BYTES]); proof_count];
    let projected = eez_protocol::abi::postAndVerifyBatchCall { batch: sized }.abi_encode();
    // EIP-7623 charges max(standard, floor). Standard now covers the bytes the
    // drain could not see; floor is what a fat, entry-light batch hits.
    let projected_gas = projected_postbatch_gas(
        (batch.entries.len() + batch.staticEntries.len()) as u64,
        calldata_gas(&projected),
        outbound_target_gas
            .saturating_add(extra_call_gas(&batch.entries))
            .saturating_add(deferred_storage_gas(&batch.entries))
            .saturating_add(read_storage_gas(&batch.staticEntries)),
    )
    .saturating_add(attestation_gas(attesters))
    .max(calldata_floor_gas(&projected));
    (projected_gas, projected.len())
}

/// Surface a failed local commitment before classifying the attester's error.
pub(super) async fn attestation_error(
    rollup_id: u64,
    error: ProverError,
    batch: &eez_protocol::EvmBatch,
    sync_block: Option<&reth_primitives_traits::RecoveredBlock<eez_primitives::Block>>,
    pending_sidecar: Option<PendingSidecar>,
) -> PreparePostBatchError {
    if let Some(mut sidecar) = pending_sidecar {
        // Hashes are published before cell proofs. Only join the sidecar worker
        // on this error path if it exited without publishing them.
        let missing_hashes = sidecar.hashes.wait_for(Option::is_some).await.is_err();
        if missing_hashes && let Err(cause) = finish_blob_carrier(Some(sidecar)).await {
            return PreparePostBatchError::Build(cause);
        }
    }
    let Some(failure) = error.actionable_failure() else {
        return PreparePostBatchError::Prover(error);
    };
    if let Err(validation_error) = validate_actionable_prover_failure(failure, batch, sync_block) {
        event!(
            name: "eez.composer.prover.actionable_invalid",
            target: "eez_composer::composer",
            Level::ERROR,
            rollup_id,
            failure = %failure,
            error = %validation_error,
            "prover supplied actionable failure details that do not match the current request; treating the rejection as opaque",
        );
        return PreparePostBatchError::Prover(error);
    }
    PreparePostBatchError::Actionable(failure)
}

/// Name exactly the proof systems that attested and carry their proofs.
pub(super) fn apply_attestations(
    batch: &mut eez_protocol::EvmBatch,
    rollup_id: u64,
    attestations: Vec<Attestation>,
) {
    assign_proof_systems(
        batch,
        rollup_id,
        attestations.iter().map(|a| a.proof_system).collect(),
    );
    batch.proofs = attestations.into_iter().map(|a| a.proof).collect();
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::Address;
    use eez_protocol::RollupId;
    use eez_protocol::abi::{ExpectedRootPerRollupSol, StaticExecutionEntrySol};

    const ROLLUP: u64 = 7;

    fn outbound(data: u8, value: u64, result: u8) -> ExecutionEntrySol {
        ExecutionEntrySol {
            l2ToL1Calls: vec![L2ToL1CallSol {
                revertNextNCalls: 0,
                isStatic: false,
                targetAddress: Address::repeat_byte(0xaa),
                value: U256::from(value),
                data: Bytes::from(vec![data]),
                sourceAddress: Address::repeat_byte(0xbb),
                sourceRollupId: ROLLUP,
                gas: 0,
            }],
            success: true,
            returnData: Bytes::from(vec![result]),
            ..Default::default()
        }
    }

    /// A read's effect prefix comes back from its pin, and one without a
    /// matching sidecar or candidate is refused.
    #[test]
    fn reads_are_located_by_the_candidate_they_are_pinned_to() {
        let read = |data: u8, root: Option<B256>, call: bool| StaticExecutionEntrySol {
            expectedRoots: root
                .map(|root| ExpectedRootPerRollupSol {
                    rollupId: ROLLUP,
                    root,
                })
                .into_iter()
                .collect(),
            l2ToL1Calls: if call {
                outbound(data, 0, 0).l2ToL1Calls
            } else {
                Vec::new()
            },
            ..Default::default()
        };
        let batch = |reads| eez_protocol::EvmBatch {
            staticEntries: reads,
            ..Default::default()
        };
        let composition = eez_protocol::Composition {
            source: eez_protocol::SourceComposition {
                rollup_id: RollupId::MAINNET,
                batch: Default::default(),
            },
            targets: vec![eez_protocol::TargetComposition {
                rollup_id: RollupId(ROLLUP),
                batch: batch(vec![read(1, None, true), read(2, None, true)]),
            }],
        };
        let candidates = SyncCandidates {
            anchor: B256::repeat_byte(0xa0),
            per_effect: vec![B256::repeat_byte(0xc1), B256::repeat_byte(0xc2)],
        };
        let located = |roots: &[Option<B256>]| {
            let pinned = roots.iter().map(|root| read(0, *root, false)).collect();
            pinned_reads(&batch(pinned), &[&composition], &candidates)
        };

        let reads = located(&[Some(candidates.anchor), Some(candidates.per_effect[1])]).unwrap();
        assert_eq!(
            reads
                .iter()
                .map(|(before, call)| (*before, call.data.to_vec()))
                .collect::<Vec<_>>(),
            [(0, vec![1]), (2, vec![2])],
        );
        let last = Some(candidates.per_effect[1]);
        assert!(
            located(&[last, last]).is_ok(),
            "reads may share a checkpoint"
        );
        assert!(
            located(&[last, Some(candidates.anchor)]).is_err(),
            "cannot rewind"
        );
        assert!(located(&[Some(candidates.anchor)]).is_err(), "unmatched");
        assert!(
            located(&[Some(candidates.anchor), None]).is_err(),
            "unpinned"
        );
        assert!(
            located(&[Some(candidates.anchor), Some(B256::repeat_byte(0xff))]).is_err(),
            "pinned to an unknown root"
        );
    }

    /// Each outbound group settles as one entry folding its calls' own results
    /// in order and releasing their summed value; the lean inbound entry after
    /// the groups folds no results.
    #[test]
    fn outbound_groups_settle_as_one_entry_each_with_their_own_results() {
        let groups = vec![
            vec![outbound(0x01, 9, 0x11), outbound(0x02, 4, 0x22)],
            vec![outbound(0x03, 0, 0x33)],
        ];
        let inbound = ExecutionEntrySol {
            proxyEntryHash: B256::repeat_byte(0xee),
            destinationRollupId: ROLLUP,
            success: true,
            ..Default::default()
        };
        let composition = eez_protocol::Composition {
            source: eez_protocol::SourceComposition {
                rollup_id: RollupId(ROLLUP),
                batch: eez_protocol::EvmBatch {
                    entries: vec![inbound],
                    ..Default::default()
                },
            },
            targets: Vec::new(),
        };
        let sync_block_hash = B256::repeat_byte(0xc3);
        let candidates = SyncCandidates {
            anchor: B256::repeat_byte(0xa0),
            per_effect: vec![
                B256::repeat_byte(0xc1),
                B256::repeat_byte(0xc2),
                sync_block_hash,
            ],
        };

        let batch = build_settlement_batch(
            ROLLUP,
            &[&composition],
            &groups,
            B256::repeat_byte(0x90),
            &candidates,
            sync_block_hash,
            false,
        )
        .unwrap();

        assert_eq!(batch.entries.len(), 4, "anchor, two groups, one inbound");
        assert_eq!(batch.immediateEntryCount, U256::from(3));
        for (entry, group) in batch.entries[1..3].iter().zip(&groups) {
            assert_eq!(entry.l2ToL1Calls.len(), group.len());
            assert!(entry.returnData.is_empty());
        }
        assert_eq!(
            batch.entries[1].rollupUpdates[0].etherDelta,
            -I192::try_from(13).unwrap(),
            "the group releases its calls' summed value",
        );
        assert_eq!(batch.entries[2].rollupUpdates[0].etherDelta, I192::ZERO);
        // Each group folds its calls' own results; the anchor and the inbound
        // entry fold none.
        let mut expected = batch.clone();
        let result = |byte: u8| Bytes::from(vec![byte]);
        eez_protocol::entries::finalize_l1_rolling_hashes_with_results(
            &mut expected,
            &[
                Vec::new(),
                vec![result(0x11), result(0x22)],
                vec![result(0x33)],
                Vec::new(),
            ],
        )
        .unwrap();
        let hashes = |batch: &eez_protocol::EvmBatch| {
            batch
                .entries
                .iter()
                .map(|e| e.rollingHash)
                .collect::<Vec<_>>()
        };
        assert_eq!(hashes(&batch), hashes(&expected));

        assert!(
            build_settlement_batch(
                ROLLUP,
                &[],
                &[Vec::new()],
                B256::repeat_byte(0x90),
                &SyncCandidates {
                    anchor: B256::repeat_byte(0xa0),
                    per_effect: vec![sync_block_hash],
                },
                sync_block_hash,
                false,
            )
            .is_err(),
            "an empty group is a composer bug, not an entry",
        );
    }

    /// A group may arrive from a remote composer, so each member must be one
    /// plain outbound call before the merge drops its other fields.
    #[test]
    fn outbound_group_members_must_each_be_one_plain_call() {
        let ok = outbound(0x01, 0, 0x11);
        let merged = merge_outbound_group(ROLLUP, &[ok.clone(), ok.clone()]).unwrap();
        assert_eq!(merged.l2ToL1Calls.len(), 2);
        assert_eq!(merged.destinationRollupId, ROLLUP);
        assert!(merged.returnData.is_empty());
        let spoilers: [fn(&mut ExecutionEntrySol); 5] = [
            |e| e.proxyEntryHash = B256::repeat_byte(0x01),
            |e| e.success = false,
            |e| {
                e.expectedL1ToL2Calls = vec![eez_protocol::abi::ExpectedL1ToL2CallSol {
                    expectedL1toL2Hash: B256::ZERO,
                    l2ToL1Calls: Vec::new(),
                    revertedOrStaticRollingHash: B256::ZERO,
                    success: true,
                    returnData: Bytes::new(),
                }]
            },
            |e| e.l2ToL1Calls.clear(),
            |e| e.l2ToL1Calls.push(e.l2ToL1Calls[0].clone()),
        ];
        for spoil in spoilers {
            let mut member = ok.clone();
            spoil(&mut member);
            assert!(merge_outbound_group(ROLLUP, &[ok.clone(), member]).is_err());
        }
        assert!(merge_outbound_group(ROLLUP, &[]).is_err());
    }

    /// Each outbound group rides one DA bracket holding its calls in order; the
    /// Sync block carries the group's user tx once.
    #[test]
    fn da_payload_carries_each_outbound_group_as_one_bracket() {
        let groups = vec![
            vec![outbound(0x01, 0, 0x11), outbound(0x02, 0, 0x22)],
            vec![outbound(0x03, 0, 0x33)],
        ];
        let users = [Bytes::from_static(&[0xaa]), Bytes::from_static(&[0xbb])];
        let header =
            reth_primitives_traits::SealedHeader::seal_slow(alloy_consensus::Header::default());
        let (blocks, brackets) =
            build_da_payload(ROLLUP, Vec::new(), &header, &users, &[], &groups).unwrap();

        assert_eq!(blocks.last().unwrap().transactions.len(), users.len());
        let calls = brackets
            .iter()
            .map(|bracket| bracket.iter().map(|a| a.data.clone()).collect::<Vec<_>>())
            .collect::<Vec<_>>();
        assert_eq!(calls, [vec![vec![0x01], vec![0x02]], vec![vec![0x03]]]);
        assert_eq!(
            brackets[0][1].return_data,
            vec![0x22],
            "each call keeps its own result"
        );
    }
}
