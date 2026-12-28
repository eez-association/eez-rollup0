//! Entry construction and ABI encoding for the pinned protocol.
//!
//! The materializer accepts successful, top-level calls with no revert span; a
//! static call must be a read between L1 and an L2. It rejects other shapes
//! before emitting entries.

use alloy_primitives::{Address, B256, Bytes, U256};
use alloy_sol_types::{SolCall, SolValue};
use tracing::{debug, trace};

pub mod manifest;

use crate::abi::{
    CrossChainCallSol, EvmBatch, ExecutionEntrySol, L2ExecutionEntrySol, L2StaticExecutionEntrySol,
    L2ToL1CallSol, StaticExecutionEntrySol, postAndVerifyBatchCall,
};
use crate::action::{CallHashInput, CallMode, common_cross_chain_call_hash, l2_outbound_call_hash};
use crate::rolling_hash::{EntryRollingHash, StaticCallRollingHash};
use crate::{ExecutedAction, ProtocolResult, RollupId};

const UNSUCCESSFUL_CALL: &str = "unsuccessful cross-chain calls are not supported";
const STATIC_CALL: &str = "static cross-chain calls are only supported between L1 and an L2";
const STATIC_VALUE: &str = "static cross-chain calls cannot carry value";
const REVERT_SPAN: &str = "cross-chain call revert spans are not supported";
const NESTED_CALL: &str = "nested cross-chain calls are not supported";
const SELF_CALL: &str = "same-chain cross-chain calls are not supported";

/// Reject calls that the entry profile cannot represent exactly.
///
/// Self-calls (source == target) are rejected here as well as at dispatch:
/// dispatch exempts the entry rollup, so an injected entry-chain self-call
/// (misconfigured self-proxy) would otherwise materialize.
pub(crate) fn ensure_materializable_calls(calls: &[ExecutedAction]) -> ProtocolResult<()> {
    for call in calls {
        if call.source_rollup_id == call.target_rollup_id {
            return Err(crate::ProtocolError::Unsupported(SELF_CALL));
        }
        supported_return_data(call)?;
    }
    Ok(())
}

/// Reject calls that did not originate on the batch's source rollup.
pub(crate) fn ensure_source_side_calls<'a>(
    calls: impl IntoIterator<Item = &'a ExecutedAction>,
    source_rollup_id: RollupId,
) -> ProtocolResult<()> {
    if calls
        .into_iter()
        .any(|call| call.source_rollup_id != source_rollup_id)
    {
        return Err(crate::ProtocolError::Unsupported(NESTED_CALL));
    }
    Ok(())
}

/// Build the source-chain table for top-level calls originating on
/// `source_rollup_id`.
///
/// L2 source entries are seed-only: the user transaction performs the outer
/// call, so the table stores its precomputed result without re-executing it.
/// L1 entries remain unfinalized until their `RollupUpdate`s are attached and
/// [`finalize_l1_rolling_hashes`] is called. An L1 read becomes a static entry,
/// unpinned until the Composer attaches its expected root.
///
/// # Errors
///
/// Returns an error for pending, unsuccessful, reverted-span, or nested calls,
/// and for static calls other than reads between L1 and an L2.
#[tracing::instrument(level = "debug", name = "build_batch", skip_all, fields(source = %source_rollup_id), err)]
pub fn build_batch(
    recorded: &[ExecutedAction],
    source_rollup_id: RollupId,
) -> ProtocolResult<EvmBatch> {
    ensure_materializable_calls(recorded)?;
    let group = recorded
        .iter()
        .filter(|call| {
            call.source_rollup_id == source_rollup_id || call.target_rollup_id == source_rollup_id
        })
        .collect::<Vec<_>>();

    ensure_source_side_calls(group.iter().copied(), source_rollup_id)?;

    let (reads, group): (Vec<_>, Vec<_>) =
        group.into_iter().partition(|call| is_inbound_read(call));
    let static_entries = reads
        .into_iter()
        .map(|call| build_inbound_static_entry(call, Vec::new()))
        .collect::<ProtocolResult<Vec<_>>>()?;

    let entries = group
        .into_iter()
        .map(|call| {
            let return_data = Bytes::copy_from_slice(supported_return_data(call)?);
            let proxy_entry_hash = source_side_call_hash(call);
            let rolling_hash = if source_rollup_id.is_mainnet() {
                // The L1 seed depends on RollupUpdates that are attached later.
                B256::ZERO
            } else {
                EntryRollingHash::seed_for_l2(proxy_entry_hash).current()
            };

            Ok(ExecutionEntrySol {
                rollupUpdates: Vec::new(),
                proxyEntryHash: proxy_entry_hash,
                l2ToL1Calls: Vec::new(),
                expectedL1ToL2Calls: Vec::new(),
                rollingHash: rolling_hash,
                destinationRollupId: call.target_rollup_id.0,
                success: true,
                returnData: return_data,
            })
        })
        .collect::<ProtocolResult<Vec<_>>>()?;

    debug!(
        target: "eez::entries",
        %source_rollup_id,
        recorded = recorded.len(),
        entries = entries.len(),
        static_entries = static_entries.len(),
        "source execution table built",
    );

    Ok(EvmBatch {
        staticEntries: static_entries,
        ..batch_with_entries(entries, 0)
    })
}

/// Build immediate L1 entries for successful L2-to-L1 calls.
///
/// The entries intentionally carry an unfinished zero `rollingHash`: their L1
/// seed cannot be computed until the Composer attaches the final ordered
/// `RollupUpdate`s and calls [`finalize_l1_rolling_hashes`].
pub(crate) fn build_l1_postbatch(
    calls: &[ExecutedAction],
    source_rollup_id: RollupId,
) -> ProtocolResult<EvmBatch> {
    let mut entries = Vec::with_capacity(calls.len());
    for call in calls {
        let return_data = supported_top_level_return_data(call, source_rollup_id)?;
        if !call.target_rollup_id.is_mainnet() {
            return Err(crate::ProtocolError::Unsupported(
                "L1 post-batch entries only support L2-to-L1 calls",
            ));
        }

        entries.push(ExecutionEntrySol {
            rollupUpdates: Vec::new(),
            proxyEntryHash: B256::ZERO,
            l2ToL1Calls: vec![l1_call_from_action(call)],
            expectedL1ToL2Calls: Vec::new(),
            // Finalized only after RollupUpdates are stitched by the Composer.
            rollingHash: B256::ZERO,
            destinationRollupId: source_rollup_id.0,
            success: true,
            returnData: Bytes::copy_from_slice(return_data),
        });
    }

    trace!(
        target: "eez::entries",
        %source_rollup_id,
        entries = entries.len(),
        "unfinalized immediate L1 entries built",
    );
    let immediate_count = entries.len();
    Ok(batch_with_entries(entries, immediate_count))
}

/// Finalize every mutable L1 entry after the Composer has attached its ordered
/// state updates.
///
/// Every entry must be successful, have at least one `RollupUpdate`, contain no
/// reentrant expected calls, and contain at most one flat call with no gas
/// limit or revert span; a static flat call carries no value. Immediate entries
/// retain their simulated call result only until it has been folded into the
/// rolling hash, so finalize an entry exactly once.
///
/// Static entries make no sub-calls, so their zero `rollingHash` is already
/// final; each must be a successful read pinned to an expected root.
///
/// # Errors
///
/// Returns an error when any entry is incomplete or outside that profile.
pub fn finalize_l1_rolling_hashes(batch: &mut EvmBatch) -> ProtocolResult<()> {
    let call_results = batch
        .entries
        .iter()
        .map(|entry| {
            entry
                .l2ToL1Calls
                .first()
                .map(|_| vec![entry.returnData.clone()])
                .unwrap_or_default()
        })
        .collect::<Vec<_>>();
    finalize_l1_rolling_hashes_with_results(batch, &call_results)
}

/// As [`finalize_l1_rolling_hashes`], with each entry's call results supplied
/// rather than read from its `returnData`: `call_results[i]` holds one result
/// per flat call of entry `i`, in call order. An outbound entry settling
/// sibling calls folds each call's begin and its own result in that order.
///
/// # Errors
///
/// Returns an error when any entry is incomplete or outside that profile, or
/// when the results do not match the entries' calls one for one.
pub fn finalize_l1_rolling_hashes_with_results(
    batch: &mut EvmBatch,
    call_results: &[Vec<Bytes>],
) -> ProtocolResult<()> {
    for (entry_index, entry) in batch.staticEntries.iter().enumerate() {
        if entry.expectedRoots.is_empty() {
            return Err(crate::ProtocolError::InvalidEncoding(format!(
                "L1 static entry {entry_index} has no expected root"
            )));
        }
        if !entry.success {
            return Err(crate::ProtocolError::Unsupported(UNSUCCESSFUL_CALL));
        }
        if !entry.l2ToL1Calls.is_empty() || entry.rollingHash != B256::ZERO {
            return Err(crate::ProtocolError::Unsupported(NESTED_CALL));
        }
    }
    if call_results.len() != batch.entries.len() {
        return Err(crate::ProtocolError::InvalidEncoding(format!(
            "{} call result lists for {} L1 entries",
            call_results.len(),
            batch.entries.len(),
        )));
    }

    for (entry_index, (entry, results)) in batch.entries.iter_mut().zip(call_results).enumerate() {
        if entry.rollupUpdates.is_empty() {
            return Err(crate::ProtocolError::InvalidEncoding(format!(
                "L1 entry {entry_index} has no RollupUpdates"
            )));
        }
        if !entry.success {
            return Err(crate::ProtocolError::Unsupported(UNSUCCESSFUL_CALL));
        }
        if !entry.expectedL1ToL2Calls.is_empty() {
            return Err(crate::ProtocolError::Unsupported(NESTED_CALL));
        }
        if results.len() != entry.l2ToL1Calls.len() {
            return Err(crate::ProtocolError::InvalidEncoding(format!(
                "{} call results for the {} flat calls of L1 entry {entry_index}",
                results.len(),
                entry.l2ToL1Calls.len(),
            )));
        }

        let mut rolling_hash = EntryRollingHash::seed_for_l1(
            entry
                .rollupUpdates
                .iter()
                .map(|update| (update.rollupId, update.currentRoot)),
            entry.proxyEntryHash,
        );

        for (call, result) in entry.l2ToL1Calls.iter().zip(results) {
            ensure_supported_flat_call(call)?;
            let call_hash = common_cross_chain_call_hash(CallHashInput {
                call_mode: CallMode::from_is_static(call.isStatic),
                source_address: call.sourceAddress,
                source_rollup_id: RollupId(call.sourceRollupId),
                target_address: call.targetAddress,
                target_rollup_id: RollupId::MAINNET,
                value: call.value,
                data: &call.data,
            });
            rolling_hash.call_begin(call_hash);
            rolling_hash.call_end(entry.success, result);
        }

        entry.rollingHash = rolling_hash.current();
        if entry.proxyEntryHash == B256::ZERO {
            entry.returnData = Bytes::new();
        }
    }

    Ok(())
}

/// Return the ETH released by the supported flat L1 entry shape.
///
/// Empty entries release zero. A successful entry releases the sum of its
/// calls' values; an unsuccessful one releases zero. Any nested expected call,
/// or a sum that overflows, returns `None` so callers cannot undercount effects.
#[must_use]
pub fn outbound_ether_out(entry: &ExecutionEntrySol) -> Option<U256> {
    if !entry.expectedL1ToL2Calls.is_empty() {
        return None;
    }
    if !entry.success {
        return Some(U256::ZERO);
    }
    entry
        .l2ToL1Calls
        .iter()
        .try_fold(U256::ZERO, |total, call| total.checked_add(call.value))
}

/// Inputs for one incoming L2 execution entry.
#[derive(Clone, Debug)]
pub struct IncomingEntry {
    /// Destination contract on the L2.
    pub target: Address,
    /// Original caller on the source chain.
    pub source: Address,
    /// Native value forwarded with the call.
    pub value: U256,
    /// Calldata forwarded to the destination.
    pub data: Bytes,
    /// Rollup containing the original caller.
    pub source_rollup_id: RollupId,
    /// Destination L2 rollup ID.
    pub l2_rollup_id: RollupId,
    /// Precomputed return data.
    pub return_data: Bytes,
    /// Precomputed execution outcome; unsuccessful outcomes are rejected.
    pub success: bool,
}

/// Canonical inbound L2 reconstruction data, distinct from L1 settlement entries.
///
/// The private representation retains the existing entry ABI: its `l2ToL1Calls`
/// slot carries one *incoming* call. Construction checks the L2 profile and
/// derives its hashes; conversion checks every entry field against that profile.
/// This establishes shape, not authority. The proof signer must still bind the
/// sidecar to executed calldata, its configured rollup, and settlement effects.
#[derive(Clone, Debug)]
pub struct InboundSidecar(ExecutionEntrySol);

impl InboundSidecar {
    /// Derive the canonical sidecar for one successful incoming L2 call.
    pub fn new(entry: IncomingEntry) -> ProtocolResult<Self> {
        if entry.l2_rollup_id.is_mainnet() || entry.source_rollup_id == entry.l2_rollup_id {
            return Err(crate::ProtocolError::Unsupported(
                "inbound sidecars require a different, non-L1 destination rollup",
            ));
        }
        let destination = entry.l2_rollup_id.0;
        let l2_entry = build_l2_incoming_entry(entry)?;
        let call = &l2_entry.incomingCalls[0];
        Ok(Self(ExecutionEntrySol {
            rollupUpdates: Vec::new(),
            proxyEntryHash: l2_entry.proxyEntryHash,
            l2ToL1Calls: vec![L2ToL1CallSol {
                revertNextNCalls: 0,
                isStatic: false,
                gas: 0,
                sourceAddress: call.sourceAddress,
                sourceRollupId: call.sourceRollupId,
                targetAddress: call.targetAddress,
                value: call.value,
                data: call.data.clone(),
            }],
            expectedL1ToL2Calls: Vec::new(),
            rollingHash: l2_entry.rollingHash,
            destinationRollupId: destination,
            success: true,
            returnData: l2_entry.returnData,
        }))
    }

    /// Borrow the entry representation for action projection and ABI comparison.
    pub fn as_abi_entry(&self) -> &ExecutionEntrySol {
        &self.0
    }

    /// Encode the canonical entry identity used in DA verification.
    pub fn encoded(&self) -> Vec<u8> {
        self.0.abi_encode()
    }

    /// Semantic inputs for the incoming L2 execution table.
    pub fn incoming_entry(&self) -> IncomingEntry {
        let call = &self.0.l2ToL1Calls[0];
        IncomingEntry {
            target: call.targetAddress,
            source: call.sourceAddress,
            value: call.value,
            data: call.data.clone(),
            source_rollup_id: RollupId(call.sourceRollupId),
            l2_rollup_id: RollupId(self.0.destinationRollupId),
            return_data: self.0.returnData.clone(),
            success: true,
        }
    }
}

impl TryFrom<&ExecutionEntrySol> for InboundSidecar {
    type Error = crate::ProtocolError;

    fn try_from(entry: &ExecutionEntrySol) -> ProtocolResult<Self> {
        let [call] = entry.l2ToL1Calls.as_slice() else {
            return Err(crate::ProtocolError::InvalidEncoding(
                "inbound sidecar must contain exactly one incoming call".into(),
            ));
        };
        let sidecar = Self::new(IncomingEntry {
            target: call.targetAddress,
            source: call.sourceAddress,
            value: call.value,
            data: call.data.clone(),
            source_rollup_id: RollupId(call.sourceRollupId),
            l2_rollup_id: RollupId(entry.destinationRollupId),
            return_data: entry.returnData.clone(),
            success: entry.success,
        })?;
        if sidecar.encoded() != entry.abi_encode() {
            return Err(crate::ProtocolError::InvalidEncoding(
                "noncanonical inbound sidecar (shape or L2 hashes differ)".into(),
            ));
        }
        Ok(sidecar)
    }
}

impl PartialEq for InboundSidecar {
    fn eq(&self, other: &Self) -> bool {
        self.encoded() == other.encoded()
    }
}

impl Eq for InboundSidecar {}

/// Build one exact L2 entry for an incoming mutable call.
///
/// # Errors
///
/// Returns an error for an unsuccessful outcome.
pub fn build_l2_incoming_entry(entry: IncomingEntry) -> ProtocolResult<L2ExecutionEntrySol> {
    let IncomingEntry {
        target,
        source,
        value,
        data,
        source_rollup_id,
        l2_rollup_id,
        return_data,
        success,
    } = entry;
    if !success {
        return Err(crate::ProtocolError::Unsupported(UNSUCCESSFUL_CALL));
    }

    let call_hash = common_cross_chain_call_hash(CallHashInput {
        call_mode: CallMode::Mutable,
        source_address: source,
        source_rollup_id,
        target_address: target,
        target_rollup_id: l2_rollup_id,
        value,
        data: &data,
    });
    let mut rolling_hash = EntryRollingHash::seed_for_l2(call_hash);
    rolling_hash.call_begin(call_hash);
    rolling_hash.call_end(true, &return_data);

    Ok(L2ExecutionEntrySol {
        proxyEntryHash: call_hash,
        incomingCalls: vec![CrossChainCallSol {
            revertNextNCalls: 0,
            isStatic: false,
            gas: 0,
            sourceAddress: source,
            sourceRollupId: source_rollup_id.0,
            targetAddress: target,
            value,
            data,
        }],
        expectedOutgoingCalls: Vec::new(),
        rollingHash: rolling_hash.current(),
        success: true,
        returnData: return_data,
    })
}

/// Inputs for one source-L2 outbound entry.
#[derive(Clone, Debug)]
pub struct OutboundEntry {
    /// Destination contract on L1.
    pub target: Address,
    /// Original caller on the L2.
    pub source: Address,
    /// Native value carried by the call.
    pub value: U256,
    /// Call data sent to L1.
    pub data: Bytes,
    /// Source L2 rollup ID.
    pub l2_rollup_id: RollupId,
    /// Precomputed L1 return data.
    pub return_data: Bytes,
    /// Precomputed execution outcome; unsuccessful outcomes are rejected.
    pub success: bool,
}

/// Build the seed-only source-L2 entry for an outbound mutable call.
///
/// The gas-aware proxy key identifies the user call. No incoming call is
/// emitted because the source L2 must not re-execute the L1 target.
///
/// # Errors
///
/// Returns an error for an unsuccessful outcome.
pub fn build_l2_outbound_entry(entry: OutboundEntry) -> ProtocolResult<L2ExecutionEntrySol> {
    let OutboundEntry {
        target,
        source,
        value,
        data,
        l2_rollup_id,
        return_data,
        success,
    } = entry;
    if !success {
        return Err(crate::ProtocolError::Unsupported(UNSUCCESSFUL_CALL));
    }

    let proxy_entry_hash = l2_outbound_call_hash(
        CallHashInput {
            call_mode: CallMode::Mutable,
            source_address: source,
            source_rollup_id: l2_rollup_id,
            target_address: target,
            target_rollup_id: RollupId::MAINNET,
            value,
            data: &data,
        },
        0,
    );

    Ok(L2ExecutionEntrySol {
        proxyEntryHash: proxy_entry_hash,
        incomingCalls: Vec::new(),
        expectedOutgoingCalls: Vec::new(),
        rollingHash: EntryRollingHash::seed_for_l2(proxy_entry_hash).current(),
        success: true,
        returnData: return_data,
    })
}

/// Build the top-level source-L2 static entry for an outbound read.
///
/// `EEZL2` serves it only while its entry cursor is at `expected_entry_index`,
/// the number of the transaction's mutable calls before the read. It carries
/// no callbacks, so its static rolling hash stays at the zero seed.
///
/// # Errors
///
/// Returns an error for an unsuccessful outcome or a nonzero value.
pub fn build_l2_static_outbound_entry(
    entry: OutboundEntry,
    expected_entry_index: usize,
) -> ProtocolResult<L2StaticExecutionEntrySol> {
    let OutboundEntry {
        target,
        source,
        value,
        data,
        l2_rollup_id,
        return_data,
        success,
    } = entry;
    if !success {
        return Err(crate::ProtocolError::Unsupported(UNSUCCESSFUL_CALL));
    }
    if !value.is_zero() {
        return Err(crate::ProtocolError::Unsupported(STATIC_VALUE));
    }

    let proxy_entry_hash = l2_outbound_call_hash(
        CallHashInput {
            call_mode: CallMode::Static,
            source_address: source,
            source_rollup_id: l2_rollup_id,
            target_address: target,
            target_rollup_id: RollupId::MAINNET,
            value,
            data: &data,
        },
        0,
    );

    Ok(L2StaticExecutionEntrySol {
        expectedEntryIndex: U256::from(expected_entry_index),
        proxyEntryHash: proxy_entry_hash,
        incomingCalls: Vec::new(),
        rollingHash: StaticCallRollingHash::new().current(),
        success: true,
        returnData: return_data,
    })
}

/// Build one deferred L1 entry representing a successful L1-to-L2 call.
///
/// Its rolling hash remains unfinished until settlement attaches at least one
/// state update and calls [`finalize_l1_rolling_hashes`].
#[must_use]
pub fn build_l1_inbound_entry(
    target: Address,
    value: U256,
    data: Bytes,
    source: Address,
    destination_rollup_id: RollupId,
    return_data: Bytes,
) -> EvmBatch {
    let proxy_entry_hash = common_cross_chain_call_hash(CallHashInput {
        call_mode: CallMode::Mutable,
        source_address: source,
        source_rollup_id: RollupId::MAINNET,
        target_address: target,
        target_rollup_id: destination_rollup_id,
        value,
        data: &data,
    });

    batch_with_entries(
        vec![ExecutionEntrySol {
            rollupUpdates: Vec::new(),
            proxyEntryHash: proxy_entry_hash,
            l2ToL1Calls: Vec::new(),
            expectedL1ToL2Calls: Vec::new(),
            rollingHash: B256::ZERO,
            destinationRollupId: destination_rollup_id.0,
            success: true,
            returnData: return_data,
        }],
        0,
    )
}

/// Build the target-L2 sidecar used to reconstruct incoming system calls.
///
/// Although represented by the shared batch type, each entry carries the L2
/// proxy hash, incoming-call descriptor, and rolling hash needed to reconstruct
/// the canonical L2 system transaction. A read has no delivery: its static entry
/// carries the call only so the DA can publish it.
pub(crate) fn build_inbound_target_entries(
    calls: &[ExecutedAction],
    target_rollup_id: RollupId,
) -> ProtocolResult<EvmBatch> {
    let mut entries = Vec::with_capacity(calls.len());
    let mut static_entries = Vec::new();
    for call in calls {
        let return_data = supported_return_data(call)?;
        if call.target_rollup_id != target_rollup_id || call.source_rollup_id == target_rollup_id {
            return Err(crate::ProtocolError::Unsupported(
                "inbound sidecars only support top-level calls from another rollup",
            ));
        }
        if is_inbound_read(call) {
            static_entries.push(build_inbound_static_entry(
                call,
                vec![l1_call_from_action(call)],
            )?);
            continue;
        }

        let sidecar = InboundSidecar::new(IncomingEntry {
            target: call.target_address,
            source: call.source_address,
            value: call.value,
            data: call.data.clone(),
            source_rollup_id: call.source_rollup_id,
            l2_rollup_id: target_rollup_id,
            return_data: Bytes::copy_from_slice(return_data),
            success: true,
        })?;
        entries.push(sidecar.as_abi_entry().clone());
    }

    Ok(EvmBatch {
        staticEntries: static_entries,
        ..batch_with_entries(entries, 0)
    })
}

/// Build one immediate, call-free L1 settlement entry.
///
/// Its rolling hash is finalized after the settlement state update is
/// attached.
#[must_use]
pub fn build_l1_settlement_only(rollup_id: RollupId) -> EvmBatch {
    batch_with_entries(
        vec![ExecutionEntrySol {
            rollupUpdates: Vec::new(),
            proxyEntryHash: B256::ZERO,
            l2ToL1Calls: Vec::new(),
            expectedL1ToL2Calls: Vec::new(),
            rollingHash: B256::ZERO,
            destinationRollupId: rollup_id.0,
            success: true,
            returnData: Bytes::new(),
        }],
        1,
    )
}

/// Encode one L2 incoming execution call.
#[must_use]
pub fn encode_execute_incoming(entry: L2ExecutionEntrySol) -> Vec<u8> {
    crate::abi::executeIncomingCrossChainCallCall {
        _entries: vec![entry],
        _staticEntries: Vec::new(),
    }
    .abi_encode()
}

/// Selector for `executeIncomingCrossChainCall`.
pub use eez_primitives::EXECUTE_INCOMING_SELECTOR;

/// Decode the supported incoming call's return data.
#[must_use]
pub fn decode_inbound_return_data(calldata: &[u8]) -> Option<Bytes> {
    decode_inbound(calldata).map(|decoded| decoded.return_data)
}

/// Incoming call and outcome observed in sealed L2 calldata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedInbound {
    /// Destination contract on the L2.
    pub target: Address,
    /// Native value forwarded with the call.
    pub value: U256,
    /// Calldata forwarded to the destination.
    pub data: Bytes,
    /// Original source-chain caller.
    pub source: Address,
    /// Precomputed return data committed by the entry.
    pub return_data: Bytes,
    /// Validated entry outcome. Decoding rejects unsuccessful entries, so this
    /// is always `true`.
    pub success: bool,
}

/// Decode and validate the supported single-call incoming entry shape.
///
/// The decoder reads `success` from the target ABI and includes it when
/// verifying the rolling hash.
#[must_use]
pub fn decode_inbound(calldata: &[u8]) -> Option<DecodedInbound> {
    let call = crate::abi::executeIncomingCrossChainCallCall::abi_decode(calldata).ok()?;
    if call._entries.len() != 1 || !call._staticEntries.is_empty() {
        return None;
    }
    let entry = call._entries.into_iter().next()?;
    if !entry.success
        || entry.proxyEntryHash == B256::ZERO
        || entry.incomingCalls.len() != 1
        || !entry.expectedOutgoingCalls.is_empty()
    {
        return None;
    }
    let incoming = entry.incomingCalls.first()?;
    if incoming.revertNextNCalls != 0 || incoming.isStatic || incoming.gas != 0 {
        return None;
    }

    let mut rolling_hash = EntryRollingHash::seed_for_l2(entry.proxyEntryHash);
    rolling_hash.call_begin(entry.proxyEntryHash);
    rolling_hash.call_end(entry.success, &entry.returnData);
    if rolling_hash.current() != entry.rollingHash {
        return None;
    }

    Some(DecodedInbound {
        target: incoming.targetAddress,
        value: incoming.value,
        data: incoming.data.clone(),
        source: incoming.sourceAddress,
        return_data: entry.returnData,
        success: entry.success,
    })
}

/// Encode a batch as `EEZ.postAndVerifyBatch` calldata.
#[must_use]
pub fn encode_postbatch(batch: &EvmBatch) -> Vec<u8> {
    postAndVerifyBatchCall {
        batch: batch.clone(),
    }
    .abi_encode()
}

/// Decode `EEZ.postAndVerifyBatch` calldata.
pub fn decode_postbatch(calldata: &[u8]) -> alloy_sol_types::Result<EvmBatch> {
    Ok(postAndVerifyBatchCall::abi_decode(calldata)?.batch)
}

/// What an applied entry contributes to the Sync block. `ordinal` ranks within
/// its own direction — the DA layout — so a skipped entry never shifts the rest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryRole {
    /// State-only: moves the commitment but signs no system tx.
    Anchor,
    /// L2→L1 settlement — its DA slot and its Sync-block user tx.
    Outbound {
        /// Rank among the rollup's outbound entries.
        ordinal: usize,
    },
    /// L1→L2 delivery.
    Inbound {
        /// Rank among the rollup's inbound entries.
        ordinal: usize,
    },
}

/// Role of each entry for `rollup_id`, `None` where it updates only other
/// rollups; ordinals count only `rollup_id`'s entries. `proxyEntryHash`
/// decides first: inbound entries carry no `l2ToL1Calls`.
#[must_use]
pub fn entry_roles(entries: &[ExecutionEntrySol], rollup_id: u64) -> Vec<Option<EntryRole>> {
    let (mut outbound, mut inbound) = (0, 0);
    entries
        .iter()
        .map(|entry| {
            if !entry.rollupUpdates.iter().any(|u| u.rollupId == rollup_id) {
                return None;
            }
            let role = if entry.proxyEntryHash != B256::ZERO {
                let ordinal = inbound;
                inbound += 1;
                EntryRole::Inbound { ordinal }
            } else if entry.l2ToL1Calls.is_empty() {
                EntryRole::Anchor
            } else {
                let ordinal = outbound;
                outbound += 1;
                EntryRole::Outbound { ordinal }
            };
            Some(role)
        })
        .collect()
}

fn supported_return_data(call: &ExecutedAction) -> ProtocolResult<&[u8]> {
    if call.outcome.is_pending() {
        return Err(crate::ProtocolError::InvalidEncoding(
            "recorded cross-chain call still has a pending outcome".to_owned(),
        ));
    }
    if call.call_mode == CallMode::Static {
        if !call.target_rollup_id.is_mainnet() && !call.source_rollup_id.is_mainnet() {
            return Err(crate::ProtocolError::Unsupported(STATIC_CALL));
        }
        if !call.value.is_zero() {
            return Err(crate::ProtocolError::Unsupported(STATIC_VALUE));
        }
    }
    if call.revert_span.is_some() {
        return Err(crate::ProtocolError::Unsupported(REVERT_SPAN));
    }
    match &call.outcome {
        crate::ExecutionOutcome::Resolved {
            return_data,
            success: true,
            ..
        } => Ok(return_data),
        crate::ExecutionOutcome::Resolved { success: false, .. } => {
            Err(crate::ProtocolError::Unsupported(UNSUCCESSFUL_CALL))
        }
        crate::ExecutionOutcome::Pending => unreachable!("pending outcome rejected above"),
    }
}

/// Whether `call` is an L1-to-L2 read, which L1 answers from a static entry.
pub(crate) fn is_inbound_read(call: &ExecutedAction) -> bool {
    call.call_mode == CallMode::Static && call.source_rollup_id.is_mainnet()
}

/// The static entry of one L1-to-L2 read. `calls` is empty on L1, which looks
/// the read up by hash, and holds the call itself in the DA sidecar.
fn build_inbound_static_entry(
    call: &ExecutedAction,
    calls: Vec<L2ToL1CallSol>,
) -> ProtocolResult<StaticExecutionEntrySol> {
    Ok(StaticExecutionEntrySol {
        expectedRoots: Vec::new(),
        proxyEntryHash: source_side_call_hash(call),
        l2ToL1Calls: calls,
        rollingHash: B256::ZERO,
        destinationRollupId: call.target_rollup_id.0,
        success: true,
        returnData: Bytes::copy_from_slice(supported_return_data(call)?),
    })
}

fn supported_top_level_return_data(
    call: &ExecutedAction,
    source_rollup_id: RollupId,
) -> ProtocolResult<&[u8]> {
    let return_data = supported_return_data(call)?;
    if call.source_rollup_id != source_rollup_id {
        return Err(crate::ProtocolError::Unsupported(NESTED_CALL));
    }
    Ok(return_data)
}

fn ensure_supported_flat_call(call: &L2ToL1CallSol) -> ProtocolResult<()> {
    if call.revertNextNCalls != 0 {
        return Err(crate::ProtocolError::Unsupported(REVERT_SPAN));
    }
    if call.isStatic && !call.value.is_zero() {
        return Err(crate::ProtocolError::Unsupported(STATIC_VALUE));
    }
    if call.gas != 0 {
        return Err(crate::ProtocolError::Unsupported(
            "explicit cross-chain call gas limits are not supported",
        ));
    }
    Ok(())
}

fn l1_call_from_action(call: &ExecutedAction) -> L2ToL1CallSol {
    L2ToL1CallSol {
        revertNextNCalls: 0,
        isStatic: call.call_mode == CallMode::Static,
        gas: 0,
        sourceAddress: call.source_address,
        sourceRollupId: call.source_rollup_id.0,
        targetAddress: call.target_address,
        value: call.value,
        data: call.data.clone(),
    }
}

fn source_side_call_hash(call: &ExecutedAction) -> B256 {
    common_cross_chain_call_hash(CallHashInput {
        call_mode: call.call_mode,
        source_address: call.source_address,
        source_rollup_id: call.source_rollup_id,
        target_address: call.target_address,
        target_rollup_id: call.target_rollup_id,
        value: call.value,
        data: &call.data,
    })
}

fn batch_with_entries(entries: Vec<ExecutionEntrySol>, immediate_count: usize) -> EvmBatch {
    EvmBatch {
        entries,
        immediateEntryCount: U256::from(immediate_count),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use alloy_primitives::address;

    use super::*;
    use crate::ExecutionOutcome;
    use crate::abi::RollupUpdateSol;

    fn record(target: RollupId, source: RollupId) -> ExecutedAction {
        ExecutedAction {
            call_mode: CallMode::Mutable,
            target_address: address!("00000000000000000000000000000000000000aa"),
            target_rollup_id: target,
            source_rollup_id: source,
            source_address: address!("00000000000000000000000000000000000000bb"),
            data: Bytes::from_static(&[0x12, 0x34]),
            value: U256::ZERO,
            outcome: ExecutionOutcome::Resolved {
                return_data: vec![0xab],
                gas_used: 21_000,
                success: true,
            },
            revert_span: None,
        }
    }

    fn state_update(rollup_id: u64, current_root: B256) -> RollupUpdateSol {
        RollupUpdateSol {
            rollupId: rollup_id,
            currentRoot: current_root,
            newRoot: B256::with_last_byte(0xff),
            etherDelta: alloy_primitives::aliases::I192::ZERO,
        }
    }

    #[test]
    fn inbound_sidecar_preserves_entry_encoding_and_rejects_other_entry_shapes() {
        let call = record(RollupId(7), RollupId::MAINNET);
        let return_data = Bytes::copy_from_slice(supported_return_data(&call).unwrap());
        let hash = source_side_call_hash(&call);
        let mut rolling = EntryRollingHash::seed_for_l2(hash);
        rolling.call_begin(hash);
        rolling.call_end(true, &return_data);
        // The original entry representation, independent of InboundSidecar's encoder.
        let wire = ExecutionEntrySol {
            rollupUpdates: Vec::new(),
            proxyEntryHash: hash,
            l2ToL1Calls: vec![l1_call_from_action(&call)],
            expectedL1ToL2Calls: Vec::new(),
            rollingHash: rolling.current(),
            destinationRollupId: 7,
            success: true,
            returnData: return_data,
        };
        let materialized = build_inbound_target_entries(&[call], RollupId(7)).unwrap();
        assert_eq!(materialized.entries[0].abi_encode(), wire.abi_encode());
        let sidecar = InboundSidecar::try_from(&wire).unwrap();
        assert_eq!(sidecar.encoded(), wire.abi_encode());
        assert_eq!(
            InboundSidecar::new(sidecar.incoming_entry()).unwrap(),
            sidecar
        );

        let mutations: [fn(&mut ExecutionEntrySol); 11] = [
            |e| e.rollupUpdates.push(state_update(7, B256::ZERO)),
            |e| e.l2ToL1Calls.clear(),
            |e| e.l2ToL1Calls.push(e.l2ToL1Calls[0].clone()),
            |e| e.l2ToL1Calls[0].isStatic = true,
            |e| e.l2ToL1Calls[0].gas = 1,
            |e| e.l2ToL1Calls[0].revertNextNCalls = 1,
            |e| e.l2ToL1Calls[0].sourceRollupId = 2,
            |e| e.destinationRollupId = 8,
            |e| e.success = false,
            |e| e.proxyEntryHash = B256::ZERO,
            |e| e.rollingHash = B256::ZERO,
        ];
        for (index, mutate) in mutations.into_iter().enumerate() {
            let mut invalid = wire.clone();
            mutate(&mut invalid);
            assert!(
                InboundSidecar::try_from(&invalid).is_err(),
                "mutation {index}"
            );
        }
        let incoming = sidecar.incoming_entry();
        let settlement = build_l1_inbound_entry(
            incoming.target,
            incoming.value,
            incoming.data,
            incoming.source,
            incoming.l2_rollup_id,
            incoming.return_data,
        );
        assert!(InboundSidecar::try_from(&settlement.entries[0]).is_err());
    }

    #[test]
    fn unsupported_recorded_shapes_fail_closed() {
        let mut pending = record(RollupId(1), RollupId::MAINNET);
        pending.outcome = ExecutionOutcome::Pending;
        assert!(ensure_materializable_calls(&[pending]).is_err());

        let mut static_call = record(RollupId(1), RollupId(2));
        static_call.call_mode = CallMode::Static;
        assert!(ensure_materializable_calls(&[static_call]).is_err());

        let mut static_read = record(RollupId::MAINNET, RollupId(1));
        static_read.call_mode = CallMode::Static;
        assert!(ensure_materializable_calls(std::slice::from_ref(&static_read)).is_ok());
        static_read.value = U256::from(1);
        assert!(ensure_materializable_calls(&[static_read]).is_err());

        let mut failed = record(RollupId(1), RollupId::MAINNET);
        let ExecutionOutcome::Resolved { success, .. } = &mut failed.outcome else {
            unreachable!()
        };
        *success = false;
        assert!(ensure_materializable_calls(&[failed]).is_err());

        let mut reverted_span = record(RollupId(1), RollupId::MAINNET);
        reverted_span.revert_span = Some(0);
        assert!(ensure_materializable_calls(&[reverted_span]).is_err());
    }

    #[test]
    fn build_batch_rejects_nested_calls() {
        let calls = [
            record(RollupId(1), RollupId::MAINNET),
            record(RollupId::MAINNET, RollupId(1)),
        ];

        assert!(build_batch(&calls, RollupId::MAINNET).is_err());
    }

    #[test]
    fn source_l2_entry_is_seed_only_and_uses_gas_aware_key() {
        let action = record(RollupId::MAINNET, RollupId(7));
        let batch = build_batch(std::slice::from_ref(&action), RollupId(7)).unwrap();
        let entry = &batch.entries[0];
        let expected_key = l2_outbound_call_hash(
            CallHashInput {
                call_mode: CallMode::Mutable,
                source_address: action.source_address,
                source_rollup_id: action.source_rollup_id,
                target_address: action.target_address,
                target_rollup_id: action.target_rollup_id,
                value: action.value,
                data: &action.data,
            },
            0,
        );

        assert_eq!(entry.proxyEntryHash, expected_key);
        assert!(entry.l2ToL1Calls.is_empty());
        assert_eq!(
            entry.rollingHash,
            EntryRollingHash::seed_for_l2(expected_key).current()
        );
        assert!(entry.success);
    }

    #[test]
    fn l1_postbatch_is_unfinished_until_state_updates_are_attached() {
        let action = record(RollupId::MAINNET, RollupId(7));
        let batch = build_l1_postbatch(&[action], RollupId(7)).unwrap();
        let entry = &batch.entries[0];

        assert_eq!(batch.immediateEntryCount, U256::from(1));
        assert!(entry.rollupUpdates.is_empty());
        assert_eq!(entry.rollingHash, B256::ZERO);
        assert_eq!(entry.destinationRollupId, 7);
        assert!(entry.success);
        let call = &entry.l2ToL1Calls[0];
        assert_eq!(call.revertNextNCalls, 0);
        assert!(!call.isStatic);
        assert_eq!(call.gas, 0);
        assert_eq!(call.sourceRollupId, 7);
    }

    #[test]
    fn l1_finalizer_folds_state_seed_and_flat_call() {
        let action = record(RollupId::MAINNET, RollupId(7));
        let return_data = Bytes::copy_from_slice(supported_return_data(&action).unwrap());
        let mut batch = build_l1_postbatch(&[action], RollupId(7)).unwrap();
        batch.entries[0]
            .rollupUpdates
            .push(state_update(7, B256::with_last_byte(0x11)));

        finalize_l1_rolling_hashes(&mut batch).unwrap();

        let entry = &batch.entries[0];
        let call = &entry.l2ToL1Calls[0];
        let call_hash = common_cross_chain_call_hash(CallHashInput {
            call_mode: CallMode::Mutable,
            source_address: call.sourceAddress,
            source_rollup_id: RollupId(call.sourceRollupId),
            target_address: call.targetAddress,
            target_rollup_id: RollupId::MAINNET,
            value: call.value,
            data: &call.data,
        });
        let mut expected =
            EntryRollingHash::seed_for_l1([(7, B256::with_last_byte(0x11))], B256::ZERO);
        expected.call_begin(call_hash);
        expected.call_end(true, &return_data);
        assert_eq!(entry.rollingHash, expected.current());
        assert!(entry.returnData.is_empty());
    }

    /// Sibling calls fold in order, each with its own result: the pinned
    /// `multi-call-twiceL2` shape, the same call twice returning 1 then 2.
    #[test]
    fn l1_finalizer_folds_sibling_calls_with_their_own_results() {
        let action = record(RollupId::MAINNET, RollupId(7));
        let mut batch = build_l1_postbatch(&[action], RollupId(7)).unwrap();
        let call = batch.entries[0].l2ToL1Calls[0].clone();
        batch.entries[0].l2ToL1Calls.push(call.clone());
        batch.entries[0].returnData = Bytes::new();
        batch.entries[0]
            .rollupUpdates
            .push(state_update(7, B256::with_last_byte(0x11)));
        let results = vec![
            Bytes::from(U256::from(1).abi_encode()),
            Bytes::from(U256::from(2).abi_encode()),
        ];
        let mut swapped = batch.clone();

        finalize_l1_rolling_hashes_with_results(&mut batch, std::slice::from_ref(&results))
            .unwrap();

        let call_hash = common_cross_chain_call_hash(CallHashInput {
            call_mode: CallMode::Mutable,
            source_address: call.sourceAddress,
            source_rollup_id: RollupId(call.sourceRollupId),
            target_address: call.targetAddress,
            target_rollup_id: RollupId::MAINNET,
            value: call.value,
            data: &call.data,
        });
        let mut expected =
            EntryRollingHash::seed_for_l1([(7, B256::with_last_byte(0x11))], B256::ZERO);
        for result in &results {
            expected.call_begin(call_hash);
            expected.call_end(true, result);
        }
        assert_eq!(batch.entries[0].rollingHash, expected.current());
        assert!(batch.entries[0].returnData.is_empty());

        let reversed = results.iter().rev().cloned().collect::<Vec<_>>();
        finalize_l1_rolling_hashes_with_results(&mut swapped, &[reversed]).unwrap();
        assert_ne!(swapped.entries[0].rollingHash, expected.current());
        assert!(
            finalize_l1_rolling_hashes_with_results(&mut batch.clone(), &[results[..1].to_vec()])
                .is_err(),
            "every sibling call needs its own result",
        );
    }

    #[test]
    fn l1_finalizer_folds_a_static_read_under_its_static_call_hash() {
        let mut action = record(RollupId::MAINNET, RollupId(7));
        action.call_mode = CallMode::Static;
        let mut batch = build_l1_postbatch(std::slice::from_ref(&action), RollupId(7)).unwrap();
        batch.entries[0]
            .rollupUpdates
            .push(state_update(7, B256::with_last_byte(0x11)));

        finalize_l1_rolling_hashes(&mut batch).unwrap();

        let entry = &batch.entries[0];
        assert!(entry.l2ToL1Calls[0].isStatic);
        let mut expected =
            EntryRollingHash::seed_for_l1([(7, B256::with_last_byte(0x11))], B256::ZERO);
        expected.call_begin(source_side_call_hash(&action));
        expected.call_end(true, &[0xab]);
        assert_eq!(entry.rollingHash, expected.current());

        let mut valued = build_l1_postbatch(&[action], RollupId(7)).unwrap();
        valued.entries[0]
            .rollupUpdates
            .push(state_update(7, B256::ZERO));
        valued.entries[0].l2ToL1Calls[0].value = U256::from(1);
        assert!(finalize_l1_rolling_hashes(&mut valued).is_err());
    }

    #[test]
    fn l1_finalizer_rejects_incomplete_or_complex_entries() {
        let action = record(RollupId::MAINNET, RollupId(7));
        let mut missing_updates =
            build_l1_postbatch(std::slice::from_ref(&action), RollupId(7)).unwrap();
        assert!(finalize_l1_rolling_hashes(&mut missing_updates).is_err());

        let mut multi_call = build_l1_postbatch(&[action], RollupId(7)).unwrap();
        multi_call.entries[0]
            .rollupUpdates
            .push(state_update(7, B256::ZERO));
        let extra_call = multi_call.entries[0].l2ToL1Calls[0].clone();
        multi_call.entries[0].l2ToL1Calls.push(extra_call);
        assert!(finalize_l1_rolling_hashes(&mut multi_call).is_err());
    }

    #[test]
    fn outbound_ether_uses_explicit_success_and_sums_sibling_calls() {
        let call = L2ToL1CallSol {
            revertNextNCalls: 0,
            isStatic: false,
            gas: 0,
            sourceAddress: Address::ZERO,
            sourceRollupId: 7,
            targetAddress: Address::ZERO,
            value: U256::from(9),
            data: Bytes::new(),
        };
        let mut entry = ExecutionEntrySol {
            l2ToL1Calls: vec![call.clone()],
            success: true,
            ..Default::default()
        };
        assert_eq!(outbound_ether_out(&entry), Some(U256::from(9)));

        entry.success = false;
        assert_eq!(outbound_ether_out(&entry), Some(U256::ZERO));

        entry.success = true;
        entry.l2ToL1Calls.push(call.clone());
        assert_eq!(outbound_ether_out(&entry), Some(U256::from(18)));

        entry.l2ToL1Calls.push(L2ToL1CallSol {
            value: U256::MAX,
            ..call
        });
        assert_eq!(outbound_ether_out(&entry), None);
    }

    #[test]
    fn l2_incoming_entry_has_exact_seed_and_flat_fold() {
        let target = address!("00000000000000000000000000000000000000aa");
        let source = address!("00000000000000000000000000000000000000bb");
        let data = Bytes::from_static(&[1, 2, 3]);
        let return_data = Bytes::from_static(&[4, 5]);
        let entry = build_l2_incoming_entry(IncomingEntry {
            target,
            source,
            value: U256::from(6),
            data: data.clone(),
            source_rollup_id: RollupId::MAINNET,
            l2_rollup_id: RollupId(7),
            return_data: return_data.clone(),
            success: true,
        })
        .unwrap();

        let mut expected = EntryRollingHash::seed_for_l2(entry.proxyEntryHash);
        expected.call_begin(entry.proxyEntryHash);
        expected.call_end(true, &return_data);
        assert_eq!(entry.rollingHash, expected.current());
        assert!(entry.success);
        assert_eq!(entry.incomingCalls.len(), 1);
        let call = &entry.incomingCalls[0];
        assert_eq!(call.revertNextNCalls, 0);
        assert!(!call.isStatic);
        assert_eq!(call.gas, 0);
        assert_eq!(call.sourceRollupId, 0);
    }

    #[test]
    fn l2_builders_reject_unsuccessful_outcomes() {
        let incoming = build_l2_incoming_entry(IncomingEntry {
            target: Address::ZERO,
            source: Address::ZERO,
            value: U256::ZERO,
            data: Bytes::new(),
            source_rollup_id: RollupId::MAINNET,
            l2_rollup_id: RollupId(1),
            return_data: Bytes::new(),
            success: false,
        });
        assert!(incoming.is_err());

        let outbound = build_l2_outbound_entry(OutboundEntry {
            target: Address::ZERO,
            source: Address::ZERO,
            value: U256::ZERO,
            data: Bytes::new(),
            l2_rollup_id: RollupId(1),
            return_data: Bytes::new(),
            success: false,
        });
        assert!(outbound.is_err());
    }

    #[test]
    fn source_l2_outbound_entry_is_seed_only() {
        let entry = build_l2_outbound_entry(OutboundEntry {
            target: address!("00000000000000000000000000000000000000aa"),
            source: address!("00000000000000000000000000000000000000bb"),
            value: U256::from(1),
            data: Bytes::from_static(&[2]),
            l2_rollup_id: RollupId(7),
            return_data: Bytes::from_static(&[3]),
            success: true,
        })
        .unwrap();

        assert!(entry.incomingCalls.is_empty());
        assert_eq!(
            entry.rollingHash,
            EntryRollingHash::seed_for_l2(entry.proxyEntryHash).current()
        );
        assert!(entry.success);
    }

    #[test]
    fn source_l2_static_outbound_entry_is_a_top_level_read() {
        let outbound = OutboundEntry {
            target: address!("00000000000000000000000000000000000000aa"),
            source: address!("00000000000000000000000000000000000000bb"),
            value: U256::ZERO,
            data: Bytes::from_static(&[2]),
            l2_rollup_id: RollupId(7),
            return_data: Bytes::from_static(&[3]),
            success: true,
        };
        let entry = build_l2_static_outbound_entry(outbound.clone(), 2).unwrap();

        assert_eq!(entry.expectedEntryIndex, U256::from(2));
        assert_eq!(
            entry.proxyEntryHash,
            l2_outbound_call_hash(
                CallHashInput {
                    call_mode: CallMode::Static,
                    source_address: outbound.source,
                    source_rollup_id: RollupId(7),
                    target_address: outbound.target,
                    target_rollup_id: RollupId::MAINNET,
                    value: U256::ZERO,
                    data: &outbound.data,
                },
                0,
            )
        );
        assert!(entry.incomingCalls.is_empty());
        assert_eq!(entry.rollingHash, B256::ZERO);
        assert_eq!(entry.returnData, outbound.return_data);

        for invalid in [
            OutboundEntry {
                success: false,
                ..outbound.clone()
            },
            OutboundEntry {
                value: U256::from(1),
                ..outbound
            },
        ] {
            assert!(build_l2_static_outbound_entry(invalid, 0).is_err());
        }
    }

    #[test]
    fn incoming_calldata_round_trips_and_uses_explicit_success() {
        let target = address!("00000000000000000000000000000000000000aa");
        let source = address!("00000000000000000000000000000000000000bb");
        let data = Bytes::from_static(&[1, 2]);
        let entry = build_l2_incoming_entry(IncomingEntry {
            target,
            source,
            value: U256::ZERO,
            data: data.clone(),
            source_rollup_id: RollupId::MAINNET,
            l2_rollup_id: RollupId(7),
            return_data: Bytes::from_static(&[3]),
            success: true,
        })
        .unwrap();
        let calldata = encode_execute_incoming(entry.clone());

        assert_eq!(
            decode_inbound(&calldata),
            Some(DecodedInbound {
                target,
                value: U256::ZERO,
                data,
                source,
                return_data: Bytes::from_static(&[3]),
                success: true,
            })
        );

        let mut failed = entry;
        failed.success = false;
        let failed_calldata = encode_execute_incoming(failed);
        assert_eq!(decode_inbound(&failed_calldata), None);
    }

    #[test]
    fn postbatch_round_trip_uses_pinned_selector() {
        let batch = EvmBatch::default();
        let encoded = encode_postbatch(&batch);
        assert_eq!(&encoded[..4], &postAndVerifyBatchCall::SELECTOR);
        assert_eq!(decode_postbatch(&encoded).unwrap().entries.len(), 0);
    }

    /// The composer's builders in Sync order (anchor, outbound immediates, inbound
    /// deferred) with rollup 8's entries interleaved: ordinals count per rollup.
    #[test]
    fn entry_roles_rank_each_rollups_own_entries_per_direction() {
        use EntryRole::{Anchor, Inbound, Outbound};
        let rollup = RollupId(7);
        let eoa = Address::repeat_byte(0xcc);
        let anchor = build_l1_settlement_only(rollup);
        let outbound = build_l1_postbatch(&[record(RollupId::MAINNET, rollup)], rollup).unwrap();
        let inbound =
            build_l1_inbound_entry(eoa, U256::ZERO, Bytes::new(), eoa, rollup, Bytes::new());
        let updating = |batch: &EvmBatch, rollups: &[u64]| ExecutionEntrySol {
            rollupUpdates: rollups
                .iter()
                .map(|&r| state_update(r, B256::ZERO))
                .collect(),
            ..batch.entries[0].clone()
        };
        let entries = [
            updating(&anchor, &[7]),
            updating(&outbound, &[7]),
            updating(&outbound, &[7]),
            updating(&inbound, &[8]),
            updating(&inbound, &[7, 8]),
            updating(&outbound, &[8]),
            updating(&inbound, &[7]),
        ];
        let anc = Some(Anchor);
        let out = |ordinal| Some(Outbound { ordinal });
        let inb = |ordinal| Some(Inbound { ordinal });
        for (id, roles) in [
            (7, [anc, out(0), out(1), None, inb(0), None, inb(1)]),
            (8, [None, None, None, inb(0), inb(1), out(0), None]),
            (9, [None; 7]),
        ] {
            assert_eq!(entry_roles(&entries, id), roles, "rollup {id}");
        }
    }
}
