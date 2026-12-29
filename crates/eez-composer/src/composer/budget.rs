//! L1 post budget arithmetic: postBatch gas pins and projections, blob bytes, block-gas fit.

use alloy_primitives::{Address, B256, Bytes};
use eez_driver::{IntervalDataLimit, RollupTiming};
use reth_chainspec::ChainSpec;

use super::batcher::{clamp_max_postbatch_gas, read_var};
use super::blob::blob_limits;
use super::post_batch::build_settlement_batch;
use crate::attestation_quorum::{MAX_ATTESTERS, assign_proof_systems};
use crate::local::SyncCandidates;

/// Stand-in for each proof when sizing before the attesters run. Sized for an
/// ECDSA proof (65 B), the only kind the prover client accepts.
pub(super) const MAX_PROOF_BYTES: usize = 128;

/// Ceiling on a postBatch's gas limit (`EEZ_MAX_POSTBATCH_GAS` overrides): the
/// EIP-7825 per-tx cap, above which no tx is valid at any block gas limit.
pub(super) const DEFAULT_MAX_POSTBATCH_GAS: u64 = 16_777_216;

/// The belt prices bytes the drain cannot see (ABI framing, proof, DA shape), so
/// the drain must stop earlier or every drain takes the same set again. Gap
/// seen: 230k.
const POSTBATCH_DRAIN_MARGIN: u64 = 600_000;

/// Most bytes of a postBatch call: L1 pools refuse a tx over 128 KiB, of which
/// 256 bytes are left for the signed envelope.
pub(super) const MAX_POSTBATCH_CALL_BYTES: usize = 128 * 1024 - 256;

/// Execution for a batch with just the leading immediate entry, calldata aside.
/// Measured 139k, 10% slack; pinned by `contracts/test/PostBatchGasPins.t.sol`.
const POSTBATCH_BASE_GAS_PIN: u64 = 160_000;

/// One more entry costs EEZ.sol hashing, a state SSTORE, and a CREATE2 proxy
/// deploy for a new sender. Same pin test; measured 334k worst case, 10% slack.
const POSTBATCH_ENTRY_GAS_PIN: u64 = 370_000;

/// Each call past an entry's first (an outbound group's siblings) costs its
/// hashing and the inline call. Same pin test; measured 15,216 worst case,
/// 10% slack.
const POSTBATCH_CALL_GAS_PIN: u64 = 17_000;

/// Each distinct source past an entry's first may be first-ever and
/// CREATE2-deploy its proxy. Same pin test; measured 287,290 worst case,
/// 10% slack.
const POSTBATCH_PROXY_GAS_PIN: u64 = 317_000;

/// One stored return-data word of a static entry: a cold SSTORE from zero, plus
/// its hashing and memory. [`POSTBATCH_ENTRY_GAS_PIN`] covers the entry's other
/// slots. Same pin test; measured 22,207 worst case, 10% slack.
const POSTBATCH_READ_WORD_GAS_PIN: u64 = 25_000;

/// What each static entry ahead of a read's own adds to the L1 tx making it:
/// EEZ.sol scans them in order, which the simulation does not charge. Same pin
/// test; measured 13,540 worst case, 10% slack.
const READ_SCAN_GAS_PIN: u64 = 15_000;

/// A read's own proxy call and lookup on L1, which the simulation does not
/// charge. Same pin test; measured 39,745 (`--isolate`), 10% slack.
const READ_LOOKUP_GAS_PIN: u64 = 44_000;

/// What each return-data word adds to that. Same pin test; measured 2,705 worst
/// case, 10% slack.
const READ_LOOKUP_WORD_GAS_PIN: u64 = 3_000;

/// L1 gas a tx's `reads` cost it in lookups and in scans of the static entries
/// ahead of each: `ahead` of other txs, then its own earlier ones.
pub(super) fn read_lookup_gas(
    reads: &[eez_protocol::abi::StaticExecutionEntrySol],
    ahead: usize,
) -> u64 {
    reads
        .iter()
        .zip(ahead..)
        .map(|(read, entries)| {
            let words = read.returnData.len().div_ceil(32) as u64;
            READ_LOOKUP_GAS_PIN
                .saturating_add(READ_LOOKUP_WORD_GAS_PIN.saturating_mul(words))
                .saturating_add(READ_SCAN_GAS_PIN.saturating_mul(entries as u64))
        })
        .fold(0, u64::saturating_add)
}

/// One tx's share of the L2 gas a slot's reads may use. A tx over it is evicted
/// and charged no more than it, so its sender cannot use up the slot's reads.
pub(super) const fn tx_read_budget(slot_budget: u64) -> u64 {
    slot_budget / 4
}

/// What storing the return data of `reads` adds past their entry pins.
pub(super) fn read_storage_gas(reads: &[eez_protocol::abi::StaticExecutionEntrySol]) -> u64 {
    reads
        .iter()
        .map(|read| {
            let words = read.returnData.len().div_ceil(32) as u64;
            POSTBATCH_READ_WORD_GAS_PIN.saturating_mul(words)
        })
        .fold(0, u64::saturating_add)
}

/// What the calls of `entries` add past each entry's first, which
/// [`POSTBATCH_ENTRY_GAS_PIN`] already covers with its source's proxy deploy.
/// A group whose calls share one source pays one proxy deploy. Only immediate
/// entries (outbound groups) run their calls in the postBatch.
pub(super) fn extra_call_gas(entries: &[eez_protocol::abi::ExecutionEntrySol]) -> u64 {
    entries
        .iter()
        .filter(|entry| entry.proxyEntryHash.is_zero())
        .map(|entry| {
            let calls = entry.l2ToL1Calls.len() as u64;
            let sources = entry
                .l2ToL1Calls
                .iter()
                .map(|call| (call.sourceAddress, call.sourceRollupId))
                .collect::<std::collections::HashSet<_>>()
                .len() as u64;
            POSTBATCH_CALL_GAS_PIN
                .saturating_mul(calls.saturating_sub(1))
                .saturating_add(POSTBATCH_PROXY_GAS_PIN.saturating_mul(sources.saturating_sub(1)))
        })
        .fold(0, u64::saturating_add)
}

/// Each `ECDSAProofSystem` past the first costs a manager vkey read and its
/// verify call. Same pin test; measured 12,264 worst case (sixteen), 10% slack.
const POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN: u64 = 14_000;

/// Execution the extra ECDSA proofs of a batch carrying `proof_systems` add,
/// calldata aside.
pub(super) const fn attestation_gas(proof_systems: u64) -> u64 {
    POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN.saturating_mul(proof_systems.saturating_sub(1))
}

/// Below this the drain of a batch carrying `proof_systems` proofs admits
/// nothing and evicts the first held tx as poison.
pub(super) const fn min_viable_postbatch_gas(proof_systems: u64) -> u64 {
    projected_postbatch_gas(2, 0, 0)
        .saturating_add(attestation_gas(proof_systems))
        .saturating_add(POSTBATCH_DRAIN_MARGIN)
}

/// EIP-7623 calldata floor — below it the tx is invalid and dies at simulation.
pub(super) fn calldata_floor_gas(calldata: &[u8]) -> u64 {
    let nonzero = calldata.iter().filter(|byte| **byte != 0).count() as u64;
    let zero = calldata.len() as u64 - nonzero;
    21_000 + 10 * (zero + 4 * nonzero)
}

/// Exact standard-rate calldata gas: 4 per zero byte, 16 per non-zero byte.
pub(super) fn calldata_gas(bytes: &[u8]) -> u64 {
    let nonzero = bytes.iter().filter(|byte| **byte != 0).count() as u64;
    let zero = bytes.len() as u64 - nonzero;
    4 * zero + 16 * nonzero
}

/// Whole-postBatch gas on EIP-7623's standard branch: tx base, calldata, pins,
/// probed target calls. The floor branch is checked in `sign_post_batch_tx`.
pub(super) const fn projected_postbatch_gas(
    entry_count: u64,
    calldata_gas: u64,
    target_gas: u64,
) -> u64 {
    21_000_u64
        .saturating_add(POSTBATCH_BASE_GAS_PIN)
        .saturating_add(POSTBATCH_ENTRY_GAS_PIN.saturating_mul(entry_count))
        .saturating_add(calldata_gas)
        .saturating_add(target_gas)
}

/// What one accepted held tx adds to the postBatch projection, per term.
#[derive(Debug, Clone, Copy)]
pub(super) struct TxL1Gas {
    /// `batch.entries` and `batch.staticEntries` rows it contributes, each
    /// costing [`POSTBATCH_ENTRY_GAS_PIN`].
    pub(super) entries: u64,
    /// Standard-rate gas for every byte it puts in the postBatch calldata.
    pub(super) calldata_gas: u64,
    /// Probed cost of the target calls EEZ.sol runs inline (outbound only),
    /// plus [`extra_call_gas`] for a group's calls past the first and
    /// [`read_storage_gas`] for reads.
    pub(super) target_gas: u64,
}

/// L1 gas one accepted tx adds. `da_entries`/`da_tx` are its DA copies; only
/// outbound pays `target_gas` inline.
fn projected_tx_l1_gas(
    batch_entries: &[eez_protocol::abi::ExecutionEntrySol],
    da_entries: &[eez_protocol::abi::ExecutionEntrySol],
    da_tx: &[u8],
    target_gas: u64,
) -> TxL1Gas {
    use alloy_sol_types::SolValue as _;
    let encoded = |entries: &[eez_protocol::abi::ExecutionEntrySol]| -> u64 {
        entries
            .iter()
            .map(|entry| calldata_gas(&entry.abi_encode()))
            .sum()
    };
    TxL1Gas {
        entries: batch_entries.len() as u64,
        calldata_gas: encoded(batch_entries)
            .saturating_add(encoded(da_entries))
            .saturating_add(calldata_gas(da_tx)),
        target_gas: target_gas.saturating_add(extra_call_gas(batch_entries)),
    }
}

/// Running gas, call-byte and blob-byte projections, so the drain stops before
/// building a batch that exceeds the L1 transaction gas cap, the L1 pools' tx
/// size or blob capacity.
#[derive(Debug, Clone, Copy)]
pub(super) struct PostBatchGasBudget {
    pub(super) cap: u64,
    /// Running total, seeded with the leading immediate entry every postBatch
    /// carries. The projection is linear, so costs just add.
    pub(super) projected: u64,
    /// `None` when the batch carries its DA in calldata.
    pub(super) blob: Option<BlobBytes>,
    pub(super) call: CallBytes,
    /// Attestation gas for the configured attesters, priced into every
    /// postBatch projection.
    pub(super) attestation: u64,
}

/// Blob stream bytes: the post's capacity, the bytes reserved so far, and
/// the bytes of an empty interval, the least any later slot reserves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobBytes {
    /// Stream bytes the post's blobs hold.
    pub limit: usize,
    /// Stream bytes reserved so far.
    pub used: usize,
    /// Stream bytes of an empty interval.
    pub floor: usize,
}

/// Bytes of the postBatch call, at most [`MAX_POSTBATCH_CALL_BYTES`]: those
/// reserved so far, and those of a minimal batch over an empty interval, the
/// least any later slot reserves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CallBytes {
    /// Call bytes reserved so far.
    pub used: usize,
    /// Call bytes of a minimal batch over an empty interval.
    pub floor: usize,
}

/// Adds `bytes` to `used` if they fit under `limit`; `floor` is the least any
/// slot has used.
fn fit_bytes(used: &mut usize, floor: usize, limit: usize, bytes: usize) -> BlockGasFit {
    let next = used.saturating_add(bytes);
    if next <= limit {
        *used = next;
        BlockGasFit::Accept
    } else if floor.saturating_add(bytes) > limit {
        // Not even a range holding one empty interval could take it.
        BlockGasFit::Unfittable
    } else {
        BlockGasFit::Defer
    }
}

/// Call bytes the entries of one held tx take in the batch, with the one
/// rollup update that settlement attaches to each of `entries`.
pub(super) fn entry_call_bytes(
    entries: &[eez_protocol::abi::ExecutionEntrySol],
    static_entries: &[eez_protocol::abi::StaticExecutionEntrySol],
) -> usize {
    use alloy_sol_types::SolValue as _;
    // Its four words.
    let update = 4 * 32;
    let entries = entries
        .iter()
        .map(|entry| entry.abi_encode().len() + update);
    let static_entries = static_entries.iter().map(|entry| entry.abi_encode().len());
    entries.chain(static_entries).sum()
}

impl PostBatchGasBudget {
    /// A budget for a batch that may carry a proof from each of
    /// `proof_systems` attesters.
    pub(super) fn new(max_gas: u64, proof_systems: u64) -> Self {
        let attestation = attestation_gas(proof_systems);
        Self {
            cap: max_gas.saturating_sub(POSTBATCH_DRAIN_MARGIN),
            projected: projected_postbatch_gas(1, 0, 0).saturating_add(attestation),
            blob: None,
            call: CallBytes::default(),
            attestation,
        }
    }

    /// The cost of `cost` as a postBatch of its own, for the cut event.
    pub(super) fn standalone_cost(&self, cost: TxL1Gas) -> u64 {
        projected_postbatch_gas(cost.entries, cost.calldata_gas, cost.target_gas)
            .saturating_add(self.attestation)
    }

    /// Whether `cost` fits a batch with no other held tx.
    pub(super) fn fits_alone(&self, cost: TxL1Gas) -> bool {
        Self {
            projected: projected_postbatch_gas(1, 0, 0).saturating_add(self.attestation),
            ..*self
        }
        .try_accept(cost)
    }

    /// L1 gas one accepted tx adds. Its DA copies cost calldata gas only when
    /// the batch carries its DA in calldata, not in blobs.
    pub(super) fn tx_cost(
        &self,
        batch_entries: &[eez_protocol::abi::ExecutionEntrySol],
        da_entries: &[eez_protocol::abi::ExecutionEntrySol],
        da_tx: &[u8],
        target_gas: u64,
    ) -> TxL1Gas {
        if self.blob.is_some() {
            projected_tx_l1_gas(batch_entries, &[], &[], target_gas)
        } else {
            projected_tx_l1_gas(batch_entries, da_entries, da_tx, target_gas)
        }
    }

    /// `cost` plus the static entries of an inbound tx's reads, and their DA
    /// sidecars when the batch carries its DA in calldata.
    pub(super) fn with_reads(
        &self,
        mut cost: TxL1Gas,
        batch_reads: &[eez_protocol::abi::StaticExecutionEntrySol],
        da_reads: &[eez_protocol::abi::StaticExecutionEntrySol],
    ) -> TxL1Gas {
        use alloy_sol_types::SolValue as _;
        let da_reads = if self.blob.is_some() { &[] } else { da_reads };
        cost.entries += batch_reads.len() as u64;
        for read in batch_reads.iter().chain(da_reads) {
            cost.calldata_gas = cost
                .calldata_gas
                .saturating_add(calldata_gas(&read.abi_encode()));
        }
        cost.target_gas = cost
            .target_gas
            .saturating_add(read_storage_gas(batch_reads));
        cost
    }

    /// Whether the call or the blobs have no byte left for any held tx.
    pub(super) fn bytes_full(&self) -> bool {
        self.call.used >= MAX_POSTBATCH_CALL_BYTES
            || self.blob.is_some_and(|blob| blob.used >= blob.limit)
    }

    /// Charge the bytes one held tx adds: `entry_bytes`, its
    /// [`entry_call_bytes`], to the call, and its DA to the blobs, or to the
    /// call when there are none. Only `Accept` charges them.
    pub(super) fn try_accept_da(
        &mut self,
        rollup_id: u64,
        entry_bytes: usize,
        entries: &[eez_protocol::abi::ExecutionEntrySol],
        reads: &[eez_protocol::abi::StaticExecutionEntrySol],
        user: Option<&Bytes>,
    ) -> Result<BlockGasFit, String> {
        // A full range cannot admit another held tx; defer it to a later slot.
        if self.blob.is_some_and(|blob| blob.used >= blob.limit) {
            return Ok(BlockGasFit::Defer);
        }
        let actions = entries
            .iter()
            .map(|entry| {
                eez_protocol::entries::manifest::action_from_entry(
                    entry,
                    eez_protocol::RollupId(rollup_id),
                )
                .map_err(|e| format!("DA action for drain: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        // An outbound tx's group shares one bracket; each inbound delivery has
        // its own.
        let mut actions: Vec<_> = if user.is_some() && !actions.is_empty() {
            vec![actions]
        } else {
            actions.into_iter().map(|action| vec![action]).collect()
        };
        for read in reads {
            actions.push(vec![
                eez_protocol::entries::manifest::action_from_static_entry(
                    read,
                    eez_protocol::RollupId(rollup_id),
                )
                .map_err(|e| format!("DA action for drain: {e}"))?,
            ]);
        }
        // Outbound users travel in blob DA; inbound users are already on L1.
        let block = eez_payload_codec::SpanBlock {
            extra_data: eez_driver::BUILDER_EXTRA_DATA.to_vec(),
            transactions: user.into_iter().map(|user| user.to_vec()).collect(),
            ..Default::default()
        };
        // One envelope per candidate conservatively covers aggregate prefix growth.
        let contribution = blob_stream_len(rollup_id, &[block], &actions)?;
        let mut next = *self;
        let (in_blobs, in_call) = match &mut next.blob {
            Some(blob) => (
                fit_bytes(&mut blob.used, blob.floor, blob.limit, contribution),
                entry_bytes,
            ),
            None => (
                BlockGasFit::Accept,
                entry_bytes.saturating_add(contribution),
            ),
        };
        let call = &mut next.call;
        let fit = in_blobs.max(fit_bytes(
            &mut call.used,
            call.floor,
            MAX_POSTBATCH_CALL_BYTES,
            in_call,
        ));
        if fit == BlockGasFit::Accept {
            *self = next;
        }
        Ok(fit)
    }

    /// Charge `cost` if it fits. `false` leaves the projection untouched, so the
    /// caller can defer this tx and stop draining.
    pub(super) fn try_accept(&mut self, cost: TxL1Gas) -> bool {
        let next = self
            .projected
            .saturating_add(POSTBATCH_ENTRY_GAS_PIN.saturating_mul(cost.entries))
            .saturating_add(cost.calldata_gas)
            .saturating_add(cost.target_gas);
        if next > self.cap {
            return false;
        }
        self.projected = next;
        true
    }
}

/// What the drain can do with a pair wanting `declared` gas on a Sync block
/// that already holds `gas_used`, or with a tx against the batch's bytes. The
/// strictest is the greatest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum BlockGasFit {
    /// Room in this block — accept.
    Accept,
    /// No room here, but an emptier block would take it: hold for a later slot.
    Defer,
    /// Over the whole block limit, so no slot can ever take it.
    Unfittable,
}

/// Whether a pair fits the L2 Sync block. Sums DECLARED limits, which is what
/// the builder refuses on; over-estimating only defers early, never overflows.
pub(super) const fn block_gas_fit(
    gas_used: u64,
    declared: u64,
    block_gas_limit: u64,
) -> BlockGasFit {
    if gas_used.saturating_add(declared) <= block_gas_limit {
        BlockGasFit::Accept
    } else if declared > block_gas_limit {
        BlockGasFit::Unfittable
    } else {
        BlockGasFit::Defer
    }
}

/// Declared gas limit of a raw tx. An undecodable tx counts as the whole block
/// so it is refused, never read as free space (`invariant 7`).
pub(super) fn declared_gas_limit(raw: &Bytes) -> u64 {
    use alloy_consensus::Transaction as _;
    use alloy_eips::eip2718::Decodable2718 as _;
    reth_ethereum_primitives::TransactionSigned::decode_2718(&mut raw.as_ref())
        .map_or(u64::MAX, |tx| tx.gas_limit())
}

/// The declared limit and active cap when an envelope can never fit.
pub(super) const fn gas_limit_violation(declared: u64, cap: Option<u64>) -> Option<(u64, u64)> {
    match cap {
        Some(cap) if declared > cap => Some((declared, cap)),
        _ => None,
    }
}

/// Bytes `blocks` and `actions` take in a blob stream, its closing
/// CloseBlobStream byte included.
pub(super) fn blob_stream_len(
    rollup_id: u64,
    blocks: &[eez_payload_codec::SpanBlock],
    actions: &[Vec<eez_payload_codec::Action>],
) -> Result<usize, String> {
    eez_payload_codec::encode_container(rollup_id, blocks, actions)
        .map(|stream| stream.len().saturating_add(1))
        .map_err(|e| format!("encode blob DA: {e}"))
}

/// The data one Sync interval's L2 txs may carry so that a minimal postBatch
/// can settle it: in blobs under the forks of `blob_spec`, or in calldata when
/// it is `None`, under `EEZ_MAX_POSTBATCH_GAS` and the L1 pools' tx size.
///
/// # Errors
///
/// `blob_spec` has no blob fork, or its blobs cannot hold an empty interval.
pub fn interval_data_limit(
    timing: RollupTiming,
    l2_genesis_timestamp: u64,
    blob_spec: Option<&ChainSpec>,
) -> Result<IntervalDataLimit, String> {
    // An interval the Sync grid moves in has up to 2K - 1 blocks.
    let stream = empty_interval_stream_len(2 * timing.k())?;
    let capacities = if let Some(spec) = blob_spec {
        blob_limits(spec)
            .into_iter()
            .map(|(from, blobs)| {
                (blobs * eez_payload_codec::LOGICAL_BYTES_PER_BLOB)
                    .checked_sub(stream)
                    .map(|bytes| (from, bytes as u64))
                    .ok_or_else(|| format!("{blobs} blobs cannot hold an empty Sync interval"))
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        // A sequencer's composers do not know its attesters, so this reserves
        // for the most, and clamps for the fewest: never over the batcher's.
        let max_gas = clamp_max_postbatch_gas(
            read_var("EEZ_MAX_POSTBATCH_GAS").unwrap_or(DEFAULT_MAX_POSTBATCH_GAS),
            1,
        );
        vec![(0, interval_calldata_bytes(max_gas, stream)?)]
    };
    if capacities.is_empty() {
        return Err("the L1 chain spec has no blob fork".to_owned());
    }
    Ok(IntervalDataLimit::new(
        timing,
        l2_genesis_timestamp,
        capacities,
    ))
}

/// The most stream bytes an interval of `k` blocks takes beside its txs. No two
/// neighbours share a beneficiary or extra data, and each block's tx count and
/// the operations length may grow from one byte to a varint's five.
fn empty_interval_stream_len(k: u32) -> Result<usize, String> {
    let blocks: Vec<_> = (0..k)
        .map(|i| eez_payload_codec::SpanBlock {
            beneficiary: [0xff - (i % 2) as u8; 20],
            extra_data: vec![0xff - (i % 2) as u8; eez_payload_codec::MAX_EXTRA_DATA],
            transactions: Vec::new(),
        })
        .collect();
    Ok(blob_stream_len(u64::MAX, &blocks, &[])? + 4 * (blocks.len() + 1))
}

/// The call of a minimal postBatch that carries `stream` bytes of DA in
/// calldata, `blobs` blobs and a proof from each of `attesters`, no byte of
/// them zero.
pub(super) fn minimal_call(
    stream: usize,
    blobs: usize,
    attesters: usize,
) -> Result<Vec<u8>, String> {
    use alloy_sol_types::SolCall as _;
    let hash = B256::repeat_byte(0xff);
    let candidates = SyncCandidates {
        anchor: hash,
        per_effect: Vec::new(),
    };
    let mut batch = build_settlement_batch(u64::MAX, &[], &[], hash, &candidates, hash, false)?;
    assign_proof_systems(
        &mut batch,
        u64::MAX,
        vec![Address::repeat_byte(0xff); attesters],
    );
    batch.proofs = vec![Bytes::from(vec![0xff; MAX_PROOF_BYTES]); attesters];
    batch.blobIndices = vec![alloy_primitives::U256::MAX; blobs];
    // Two more words cover the padding and the longer ABI offsets and length.
    batch.callData = Bytes::from(vec![0xff; stream + 64]);
    Ok(eez_protocol::abi::postAndVerifyBatchCall { batch }.abi_encode())
}

/// Bytes a minimal postBatch has left for an interval's txs beside `stream`
/// others, each at a non-zero byte's 16 gas or EIP-7623's floor of 40.
fn interval_calldata_bytes(max_gas: u64, stream: usize) -> Result<u64, String> {
    let calldata = minimal_call(stream, 0, MAX_ATTESTERS)?;
    let fixed = projected_postbatch_gas(1, calldata_gas(&calldata), 0)
        .saturating_add(attestation_gas(MAX_ATTESTERS as u64));
    Ok((max_gas.saturating_sub(fixed) / 16)
        .min(max_gas.saturating_sub(calldata_floor_gas(&calldata)) / 40)
        .min(MAX_POSTBATCH_CALL_BYTES.saturating_sub(calldata.len()) as u64))
}

/// The L1 post limits a Sync block's drain charges against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchBudget {
    /// Cap on held transactions attempted in one bundle.
    pub max_user_txs: usize,
    /// Gas limit every postBatch is signed with.
    pub max_gas: u64,
    /// Configured attesters: a batch may carry a proof from each.
    pub attesters: u64,
    /// Blob bytes the post can carry; `Ok(None)` when it carries its DA in
    /// calldata, `Err` when they or `call` could not be sized.
    pub blob: Result<Option<BlobBytes>, String>,
    /// Bytes the postBatch call carries.
    pub call: CallBytes,
}

/// Seeds the drain's running budget. A blob budget that could not be sized
/// fails the drain before it classifies anything.
impl TryFrom<BatchBudget> for PostBatchGasBudget {
    type Error = String;

    fn try_from(budget: BatchBudget) -> Result<Self, String> {
        Ok(Self {
            blob: budget.blob?,
            call: budget.call,
            ..Self::new(budget.max_gas, budget.attesters)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer::tests::{BLOCK_GAS_LIMIT, signed_user_tx};
    use alloy_primitives::U256;

    #[test]
    fn eip7623_floor_matches_hand_computed_vector() {
        // 21000 + 10 * (zeros + 4*nonzeros).
        assert_eq!(calldata_floor_gas(&[]), 21_000);
        // 3 zeros (3 tokens) + 2 non-zeros (8 tokens) = 11 tokens = 110 gas.
        assert_eq!(calldata_floor_gas(&[0, 0xab, 0, 0xcd, 0]), 21_110);
        // A realistic batch's floor alone outgrows a multi-million fixed limit.
        assert!(calldata_floor_gas(&vec![0xff; 200 * 1024]) > 4_000_000);
    }

    /// K = 6 with a terminal metadata change to exercise both run encodings.
    fn drain_budget_range(with_traffic: bool) -> Vec<eez_payload_codec::SpanBlock> {
        let mut blocks = vec![
            eez_payload_codec::SpanBlock {
                beneficiary: [0x11; 20],
                extra_data: vec![0x22; 4],
                transactions: if with_traffic {
                    vec![vec![0x42; 200]]
                } else {
                    Vec::new()
                },
            };
            5
        ];
        blocks.push(eez_payload_codec::SpanBlock {
            beneficiary: [0x33; 20],
            extra_data: eez_driver::BUILDER_EXTRA_DATA.to_vec(),
            transactions: Vec::new(),
        });
        blocks
    }

    const ONE_EMPTY_BLOB: BlobBytes = BlobBytes {
        limit: eez_payload_codec::LOGICAL_BYTES_PER_BLOB,
        used: 0,
        floor: 0,
    };

    fn blob_budget(blob: BlobBytes) -> PostBatchGasBudget {
        PostBatchGasBudget {
            blob: Some(blob),
            ..PostBatchGasBudget::new(DEFAULT_MAX_POSTBATCH_GAS, 1)
        }
    }

    #[test]
    fn blob_budget_defers_behind_interval_traffic_and_evicts_only_the_oversized() {
        let floor = blob_stream_len(1, &drain_budget_range(false), &[]).unwrap();
        let base = blob_stream_len(1, &drain_budget_range(true), &[]).unwrap();
        let limit = 4096;
        let fit = |used, size| {
            blob_budget(BlobBytes { limit, used, floor })
                .try_accept_da(1, 0, &[], &[], Some(&Bytes::from(vec![0x42; size])))
                .unwrap()
        };
        assert_eq!(fit(floor, 3500), BlockGasFit::Accept);
        assert_eq!(fit(base, 3500), BlockGasFit::Defer);
        assert_eq!(fit(floor, limit), BlockGasFit::Unfittable);
    }

    /// An outbound tx's sibling calls are charged as the one bracket they are
    /// posted in, not a bracket each.
    #[test]
    fn blob_budget_charges_an_outbound_group_as_one_bracket() {
        let action = eez_payload_codec::Action {
            source_rollup_id: 1,
            success: true,
            data: vec![0x42; 100],
            ..Default::default()
        };
        let entry =
            eez_protocol::entries::manifest::entry_from_action(&action, eez_protocol::RollupId(1))
                .unwrap();
        let user = Bytes::from(vec![0x42; 100]);
        let block = eez_payload_codec::SpanBlock {
            extra_data: eez_driver::BUILDER_EXTRA_DATA.to_vec(),
            transactions: vec![user.to_vec()],
            ..Default::default()
        };
        let mut budget = blob_budget(ONE_EMPTY_BLOB);
        assert_eq!(
            budget
                .try_accept_da(1, 0, &[entry.clone(), entry], &[], Some(&user))
                .unwrap(),
            BlockGasFit::Accept
        );
        assert_eq!(
            budget.blob.unwrap().used,
            blob_stream_len(1, &[block], &[vec![action.clone(), action]]).unwrap(),
        );
    }

    /// In either mode a tx that does not fit beside the committed range waits,
    /// and one no range could take is evicted.
    #[test]
    fn call_budget_defers_behind_interval_traffic_and_evicts_only_the_oversized() {
        let floor = 2_000;
        for blob in [None, Some(ONE_EMPTY_BLOB)] {
            let fit = |used, bytes| {
                let mut budget = PostBatchGasBudget {
                    blob,
                    call: CallBytes { used, floor },
                    ..PostBatchGasBudget::new(DEFAULT_MAX_POSTBATCH_GAS, 1)
                };
                let fit = budget.try_accept_da(1, bytes, &[], &[], None).unwrap();
                let charged = budget.call.used > used;
                assert_eq!(charged, fit == BlockGasFit::Accept);
                fit
            };
            assert_eq!(fit(floor, 100_000), BlockGasFit::Accept);
            assert_eq!(fit(60_000, 100_000), BlockGasFit::Defer);
            assert_eq!(
                fit(floor, MAX_POSTBATCH_CALL_BYTES),
                BlockGasFit::Unfittable
            );
        }
    }

    /// What the drain counts is never under the call the final check measures.
    #[test]
    fn call_budget_projection_covers_the_real_call() {
        const TXS: usize = 3;
        let hash = B256::repeat_byte(0xff);
        for size in [0, 68, 20_000] {
            let mut entry = outbound_entry();
            entry.l2ToL1Calls[0].data = vec![0x55; size].into();
            let user = Bytes::from(vec![0x77; size + 180]);
            let blocks = drain_budget_range(true);
            let stream = blob_stream_len(1, &blocks, &[]).unwrap();
            let used = minimal_call(stream, 0, 2).unwrap().len();
            let mut budget = PostBatchGasBudget::new(DEFAULT_MAX_POSTBATCH_GAS, 2);
            budget.call = CallBytes { used, floor: used };
            let entry_bytes = entry_call_bytes(std::slice::from_ref(&entry), &[]);
            for _ in 0..TXS {
                let entries = std::slice::from_ref(&entry);
                budget
                    .try_accept_da(1, entry_bytes, entries, &[], Some(&user))
                    .unwrap();
            }

            let groups = vec![vec![entry.clone()]; TXS];
            let candidates = SyncCandidates {
                anchor: hash,
                per_effect: vec![hash; TXS],
            };
            let mut batch =
                build_settlement_batch(1, &[], &groups, hash, &candidates, hash, false).unwrap();
            assign_proof_systems(&mut batch, 1, vec![Address::repeat_byte(1); 2]);
            let action = eez_protocol::entries::manifest::action_from_entry(
                &entry,
                eez_protocol::RollupId(1),
            )
            .unwrap();
            let mut blocks = blocks;
            blocks.last_mut().unwrap().transactions = vec![user.to_vec(); TXS];
            let stream =
                eez_payload_codec::encode_container(1, &blocks, &vec![vec![action]; TXS]).unwrap();
            batch.callData = stream.into();
            let (_, bytes) = crate::composer::post_batch::postbatch_gas_with_floor(&batch, 2, 0, 2);
            let counted = budget.call.used;
            assert!(counted > used, "{size} bytes of data are charged");
            if bytes <= MAX_POSTBATCH_CALL_BYTES {
                assert!(counted >= bytes, "{counted} < {bytes}");
            } else {
                assert!(counted < bytes, "the drain stops before {bytes}");
            }
        }
    }

    #[test]
    fn blob_budget_matches_single_transaction_capacity() {
        let capacity = eez_payload_codec::LOGICAL_BYTES_PER_BLOB;
        for length in [capacity - 100, capacity - 40, capacity, capacity + 1] {
            let user = Bytes::from(vec![0x42; length]);
            let blocks = [eez_payload_codec::SpanBlock {
                transactions: vec![user.to_vec()],
                extra_data: eez_driver::BUILDER_EXTRA_DATA.to_vec(),
                ..Default::default()
            }];
            let fits = eez_payload_codec::encode_blob_container(1, &blocks, &[])
                .unwrap()
                .len()
                <= 1;
            let mut budget = blob_budget(ONE_EMPTY_BLOB);
            assert_eq!(
                budget.try_accept_da(1, 0, &[], &[], Some(&user)).unwrap(),
                if fits {
                    BlockGasFit::Accept
                } else {
                    BlockGasFit::Unfittable
                },
                "{length} bytes"
            );
        }
    }

    #[test]
    fn blob_budget_projection_covers_the_real_stream() {
        for outbound in [false, true] {
            let action = eez_payload_codec::Action {
                source_rollup_id: u64::from(outbound),
                target_rollup_id: u64::from(!outbound),
                success: true,
                data: vec![0x42; 100],
                return_data: vec![0x24; 100],
                ..Default::default()
            };
            let entry = eez_protocol::entries::manifest::entry_from_action(
                &action,
                eez_protocol::RollupId(1),
            )
            .unwrap();
            let user = Bytes::from(vec![0x42; 100]);
            // Seeded with committed traffic, so an unseeded base under-counts.
            let mut blocks = drain_budget_range(true);
            let mut budget = blob_budget(BlobBytes {
                used: blob_stream_len(1, &blocks, &[]).unwrap(),
                ..ONE_EMPTY_BLOB
            });
            let mut actions = Vec::new();
            while budget
                .try_accept_da(
                    1,
                    0,
                    std::slice::from_ref(&entry),
                    &[],
                    outbound.then_some(&user),
                )
                .unwrap()
                == BlockGasFit::Accept
            {
                actions.push(vec![
                    eez_protocol::entries::manifest::action_from_entry(
                        &entry,
                        eez_protocol::RollupId(1),
                    )
                    .unwrap(),
                ]);
                if outbound {
                    blocks.last_mut().unwrap().transactions.push(user.to_vec());
                }
                let bytes = blob_stream_len(1, &blocks, &actions).unwrap();
                assert!(bytes <= budget.blob.unwrap().used);
            }
            assert!(
                actions.len() > 128,
                "exercise multibyte count and operations-length prefixes"
            );
            assert_eq!(
                eez_payload_codec::encode_blob_container(1, &blocks, &actions)
                    .unwrap()
                    .len(),
                1
            );
        }
    }

    #[test]
    fn an_interval_at_its_calldata_limit_settles() {
        const K: usize = 6;
        let hash = B256::repeat_byte(0xff);
        let candidates = SyncCandidates {
            anchor: hash,
            per_effect: Vec::new(),
        };
        let stream = empty_interval_stream_len(K as u32).unwrap();
        for max_gas in [min_viable_postbatch_gas(1), DEFAULT_MAX_POSTBATCH_GAS] {
            let capacity = interval_calldata_bytes(max_gas, stream).unwrap();
            for size in [110, 30_000] {
                let tx = vec![0xff; size];
                let txs = (capacity / IntervalDataLimit::tx_cost(size)) as usize;
                assert!(txs > 0, "{size} bytes in {max_gas} gas");
                let mut blocks = drain_budget_range(false);
                for i in 0..txs {
                    blocks[i % (K - 1)].transactions.push(tx.clone());
                }
                let mut batch =
                    build_settlement_batch(1, &[], &[], hash, &candidates, hash, false).unwrap();
                assign_proof_systems(&mut batch, 1, vec![Address::repeat_byte(1); MAX_ATTESTERS]);
                let payload = eez_payload_codec::encode_container(1, &blocks, &[]).unwrap();
                batch.callData = payload.into();
                let (gas, bytes) = crate::composer::post_batch::postbatch_gas_with_floor(
                    &batch,
                    MAX_ATTESTERS,
                    0,
                    MAX_ATTESTERS as u64,
                );
                assert!(gas <= max_gas, "{gas} over {max_gas}: {txs} txs of {size}");
                assert!(bytes <= MAX_POSTBATCH_CALL_BYTES, "{bytes} bytes");
            }
        }
    }

    #[test]
    fn an_interval_at_its_blob_limit_settles() {
        let spec = reth_chainspec::MAINNET.clone();
        let timing = RollupTiming::new(12_000, 2_000, 4_000, 1_500);
        let limit = interval_data_limit(timing, 0, Some(&spec)).unwrap();
        let capacity = limit.capacity(u64::MAX);
        let blobs = blob_limits(&spec).into_iter().max().unwrap().1;
        let bytes = (blobs * eez_payload_codec::LOGICAL_BYTES_PER_BLOB) as u64;
        assert!(capacity > bytes - bytes / 100, "{capacity} of {bytes}");
        for size in [110, 100_000] {
            let tx = vec![0xff; size];
            let mut blocks = drain_budget_range(false);
            for i in 0..(capacity / IntervalDataLimit::tx_cost(size)) as usize {
                blocks[i % 5].transactions.push(tx.clone());
            }
            let packed = eez_payload_codec::encode_blob_container(1, &blocks, &[]).unwrap();
            assert!(packed.len() <= blobs, "{} blobs of {size}", packed.len());
        }
    }

    /// The forge pin test re-declares the constants as literals, so a change
    /// here would leave it measuring the old value in silence. Bind them.
    #[test]
    fn solidity_pin_test_mirrors_the_rust_gas_pins() {
        let sol = include_str!("../../../../contracts/test/PostBatchGasPins.t.sol");
        for (name, rust) in [
            ("POSTBATCH_BASE_GAS_PIN", POSTBATCH_BASE_GAS_PIN),
            ("POSTBATCH_ENTRY_GAS_PIN", POSTBATCH_ENTRY_GAS_PIN),
            ("POSTBATCH_CALL_GAS_PIN", POSTBATCH_CALL_GAS_PIN),
            ("POSTBATCH_PROXY_GAS_PIN", POSTBATCH_PROXY_GAS_PIN),
            ("POSTBATCH_READ_WORD_GAS_PIN", POSTBATCH_READ_WORD_GAS_PIN),
            (
                "POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN",
                POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN,
            ),
        ] {
            let decl = format!("uint256 private constant {name} = ");
            let rest = sol
                .split(&decl)
                .nth(1)
                .unwrap_or_else(|| panic!("{name} is not declared in PostBatchGasPins.t.sol"));
            let literal: String = rest
                .chars()
                .take_while(|c| c.is_ascii_digit() || *c == '_')
                .collect();
            let sol_value: u64 = literal
                .replace('_', "")
                .parse()
                .unwrap_or_else(|e| panic!("{name} literal {literal:?}: {e}"));
            assert_eq!(
                sol_value, rust,
                "{name} drifted: Solidity pins {sol_value}, Rust projects {rust}",
            );
        }
    }

    /// One attester adds no attestation gas to the floor.
    #[test]
    fn a_single_attester_keeps_the_single_proof_floor() {
        assert_eq!(
            min_viable_postbatch_gas(1),
            projected_postbatch_gas(2, 0, 0) + POSTBATCH_DRAIN_MARGIN
        );
        assert!(min_viable_postbatch_gas(7) > min_viable_postbatch_gas(1));
    }

    /// The pre-prove gate sizes the batch with a `MAX_PROOF_BYTES` stand-in for
    /// the proof it does not have yet. That is only safe if the stand-in is a
    /// worst case: longer than any real proof, and priced at the dearer
    /// non-zero-byte rate. Both halves are pinned here — if a proof system ever
    /// returns something bigger, this fails before the gate turns optimistic and
    /// the signing-side ceiling has to catch it instead.
    #[test]
    fn proof_placeholder_is_a_worst_case() {
        /// r‖s‖v — the attestation `ECDSAProofSystem` verifies.
        const ECDSA_PROOF_BYTES: usize = 65;
        const { assert!(MAX_PROOF_BYTES >= ECDSA_PROOF_BYTES) };
        // Non-zero bytes are 4 EIP-7623 tokens, zeros are 1, so an all-0xff
        // stand-in prices above any real proof of the same length.
        let placeholder = [0xffu8; MAX_PROOF_BYTES];
        assert!(
            calldata_floor_gas(&placeholder) >= calldata_floor_gas(&[0x11u8; ECDSA_PROOF_BYTES])
        );
        assert!(calldata_floor_gas(&placeholder) >= calldata_floor_gas(&[0u8; MAX_PROOF_BYTES]));
        // Monotonic in length, so a shorter real proof can never cost more.
        assert!(calldata_floor_gas(&[0xffu8; 96]) <= calldata_floor_gas(&placeholder));
    }

    /// Gas one outbound target call used on L1, measured on a kurtosis devnet
    /// (the same run measured ~336k marginal per outbound entry in total).
    const MEASURED_TARGET_GAS: u64 = 47_763;

    /// An outbound settlement entry of realistic size: one L1 call with a
    /// 4-byte selector plus two words of arguments.
    fn outbound_entry() -> eez_protocol::abi::ExecutionEntrySol {
        eez_protocol::abi::ExecutionEntrySol {
            l2ToL1Calls: vec![eez_protocol::abi::L2ToL1CallSol {
                revertNextNCalls: 0,
                isStatic: false,
                gas: 0,
                sourceAddress: Address::repeat_byte(0x11),
                sourceRollupId: 1,
                targetAddress: Address::repeat_byte(0x22),
                value: U256::ZERO,
                data: Bytes::from(vec![0x55u8; 68]),
            }],
            destinationRollupId: 1,
            success: true,
            ..Default::default()
        }
    }

    /// A group pays per call past its first and per distinct source past its
    /// first, so one from a single wrapper contract pays one proxy deploy.
    #[test]
    fn extra_call_gas_charges_calls_and_distinct_sources_past_the_first() {
        let mut group = outbound_entry();
        assert_eq!(extra_call_gas(std::slice::from_ref(&group)), 0);
        group.l2ToL1Calls = vec![group.l2ToL1Calls[0].clone(); 4];
        assert_eq!(
            extra_call_gas(std::slice::from_ref(&group)),
            3 * POSTBATCH_CALL_GAS_PIN
        );
        group.l2ToL1Calls[3].sourceAddress = Address::repeat_byte(0x33);
        assert_eq!(
            extra_call_gas(std::slice::from_ref(&group)),
            3 * POSTBATCH_CALL_GAS_PIN + POSTBATCH_PROXY_GAS_PIN
        );
        // A deferred (inbound) entry's calls run at consumption, not here.
        group.proxyEntryHash = alloy_primitives::B256::repeat_byte(0x01);
        assert_eq!(extra_call_gas(std::slice::from_ref(&group)), 0);
    }

    #[test]
    fn projection_charges_the_pins_the_calldata_and_the_probed_target() {
        // The cheapest postBatch: tx base + base pin + one leading entry.
        assert_eq!(
            projected_postbatch_gas(1, 0, 0),
            21_000 + POSTBATCH_BASE_GAS_PIN + POSTBATCH_ENTRY_GAS_PIN
        );
        // Entries are linear in the pin; calldata and probed target gas add raw.
        assert_eq!(
            projected_postbatch_gas(4, 500, 100),
            21_000 + POSTBATCH_BASE_GAS_PIN + 4 * POSTBATCH_ENTRY_GAS_PIN + 600
        );
        // Standard EIP-7623 rates, well under the 10-per-token floor the
        // signing path refuses on.
        assert_eq!(calldata_gas(&[]), 0);
        assert_eq!(calldata_gas(&[0, 0xab, 0, 0xcd, 0]), 3 * 4 + 2 * 16);
        // The bug this replaces: at a 50-tx bundle cap the real cost passes the
        // EIP-7825 per-tx cap, so no gas limit makes the batch postable.
        assert!(
            projected_postbatch_gas(51, 0, 50 * MEASURED_TARGET_GAS) > DEFAULT_MAX_POSTBATCH_GAS,
            "50 outbound entries must be recognised as unpostable",
        );
    }

    /// Every proof past the first is a verify call the batch pays for, so the
    /// drain starts that much further into its budget.
    #[test]
    fn drain_budget_charges_every_attester_past_the_first() {
        let single = PostBatchGasBudget::new(DEFAULT_MAX_POSTBATCH_GAS, 1);
        let seven = PostBatchGasBudget::new(DEFAULT_MAX_POSTBATCH_GAS, 7);
        assert_eq!(
            seven.projected - single.projected,
            6 * POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN
        );
        assert_eq!(attestation_gas(0), 0);
        assert_eq!(attestation_gas(1), 0);
    }

    #[test]
    fn blob_budget_charges_no_calldata_for_da_copies() {
        let entries = [outbound_entry()];
        let raw_tx = vec![0x77u8; 180];
        let calldata = PostBatchGasBudget::new(DEFAULT_MAX_POSTBATCH_GAS, 1);
        let blob = blob_budget(ONE_EMPTY_BLOB);
        let in_calldata = calldata.tx_cost(&entries, &entries, &raw_tx, MEASURED_TARGET_GAS);
        let in_blobs = blob.tx_cost(&entries, &entries, &raw_tx, MEASURED_TARGET_GAS);
        let batch_only = projected_tx_l1_gas(&entries, &[], &[], MEASURED_TARGET_GAS);
        assert_eq!(in_blobs.calldata_gas, batch_only.calldata_gas);
        assert!(in_calldata.calldata_gas > batch_only.calldata_gas + calldata_gas(&raw_tx));
    }

    #[test]
    fn drain_budget_cuts_the_accepted_prefix_below_the_cap() {
        let entries = [outbound_entry()];
        let raw_tx = vec![0x77u8; 180];
        let cost = projected_tx_l1_gas(&entries, &entries, &raw_tx, MEASURED_TARGET_GAS);
        // Every term is charged: one entry, the inline call, and the calldata for
        // the entry in `batch.entries` plus its DA copy and the raw tx.
        assert_eq!(cost.entries, 1);
        assert_eq!(cost.target_gas, MEASURED_TARGET_GAS);
        let encoded = {
            use alloy_sol_types::SolValue as _;
            calldata_gas(&entries[0].abi_encode())
        };
        assert_eq!(cost.calldata_gas, 2 * encoded + calldata_gas(&raw_tx));

        let mut budget = PostBatchGasBudget::new(DEFAULT_MAX_POSTBATCH_GAS, 1);
        // The drain leaves the belt's margin below the cap, or the belt refuses
        // what the drain accepted and every drain takes the same set again.
        assert_eq!(
            budget.cap,
            DEFAULT_MAX_POSTBATCH_GAS - POSTBATCH_DRAIN_MARGIN
        );
        let per_tx = POSTBATCH_ENTRY_GAS_PIN + cost.calldata_gas + cost.target_gas;
        let expected = (budget.cap - budget.projected) / per_tx;
        let mut accepted = 0u64;
        // The drain never offers more than the per-bundle cap.
        while accepted < 50 && budget.try_accept(cost) {
            accepted += 1;
        }
        assert_eq!(accepted, expected);
        // The cut is what makes the batch postable at all.
        assert!(accepted < 50);
        assert!(budget.projected <= DEFAULT_MAX_POSTBATCH_GAS);
        // A rejected tx leaves the projection untouched, so the accepted prefix
        // is exactly what the batch will carry.
        let projected = budget.projected;
        assert!(!budget.try_accept(cost));
        assert_eq!(budget.projected, projected);
        // The drain and the prepare-time belt agree on the same entries: the
        // leading immediate plus one per accepted tx.
        assert_eq!(
            projected,
            projected_postbatch_gas(
                accepted + 1,
                accepted * cost.calldata_gas,
                accepted * MEASURED_TARGET_GAS,
            )
        );
    }

    /// Two outbound pairs near the EIP-7825 cap overflow a 30M block, so the
    /// second must be refused before `build_sync_block` hard-errors on it.
    #[test]
    fn block_gas_fit_refuses_the_second_fat_outbound_pair() {
        // The early gate checks the signed user's declared gas. The actual
        // load is metered before the user is admitted by append_and_execute.
        const USER_DECLARED: u64 = 16_700_000;
        const USER_BURNED: u64 = 13_300_000;
        const LOAD_BURNED: u64 = 100_000;
        let pair = USER_DECLARED;

        // Pair 1 fits an empty block.
        assert_eq!(block_gas_fit(0, pair, BLOCK_GAS_LIMIT), BlockGasFit::Accept);
        // Pair 2 sees the burn of pair 1 and does not.
        let after_one = LOAD_BURNED + USER_BURNED;
        assert_eq!(
            block_gas_fit(after_one, pair, BLOCK_GAS_LIMIT),
            BlockGasFit::Defer,
            "the second fat pair must be deferred, not built",
        );
        // Ground truth for the deferral: the builder itself would refuse pair 2's
        // user tx, since its declared limit exceeds what the block has left.
        assert!(USER_DECLARED > BLOCK_GAS_LIMIT - after_one - LOAD_BURNED);

        // Exact boundary: equal fits, one over defers.
        assert_eq!(
            block_gas_fit(BLOCK_GAS_LIMIT - pair, pair, BLOCK_GAS_LIMIT),
            BlockGasFit::Accept,
        );
        assert_eq!(
            block_gas_fit(BLOCK_GAS_LIMIT - pair + 1, pair, BLOCK_GAS_LIMIT),
            BlockGasFit::Defer,
        );

        // Head of line: a pair over the whole block is unfittable at any prefix,
        // so it is evicted rather than deferred forever.
        assert_eq!(
            block_gas_fit(0, BLOCK_GAS_LIMIT + 1, BLOCK_GAS_LIMIT),
            BlockGasFit::Unfittable,
        );
        assert_eq!(
            block_gas_fit(after_one, BLOCK_GAS_LIMIT + 1, BLOCK_GAS_LIMIT),
            BlockGasFit::Unfittable,
        );
        // An undecodable tx counts as the whole block, so it can never be
        // mistaken for free space.
        assert_eq!(
            declared_gas_limit(&Bytes::from_static(b"not a tx")),
            u64::MAX
        );
        assert_eq!(
            block_gas_fit(0, u64::MAX, BLOCK_GAS_LIMIT),
            BlockGasFit::Unfittable,
        );
    }

    #[test]
    fn eip_7825_user_cap_is_independent_of_sync_block_fit() {
        // An invalid user limit can still fit in the aggregate Sync-block budget.
        const EIP_7825_TX_GAS_LIMIT: u64 = alloy_eips::eip7825::MAX_TX_GAS_LIMIT_OSAKA;
        let invalid_user_limit = EIP_7825_TX_GAS_LIMIT + 1;
        let pair_limit = invalid_user_limit;

        assert_eq!(
            block_gas_fit(0, pair_limit, BLOCK_GAS_LIMIT),
            BlockGasFit::Accept,
            "block capacity alone must not be treated as user-transaction validity",
        );
        assert!(invalid_user_limit > EIP_7825_TX_GAS_LIMIT);
        assert!(pair_limit < BLOCK_GAS_LIMIT);
    }

    #[test]
    fn gas_limit_violation_uses_the_decoded_eip_7825_boundary_only_when_active() {
        const EIP_7825_TX_GAS_LIMIT: u64 = alloy_eips::eip7825::MAX_TX_GAS_LIMIT_OSAKA;
        let at_cap = declared_gas_limit(&signed_user_tx(EIP_7825_TX_GAS_LIMIT));
        let over_cap = declared_gas_limit(&signed_user_tx(EIP_7825_TX_GAS_LIMIT + 1));

        assert_eq!(
            gas_limit_violation(at_cap, Some(EIP_7825_TX_GAS_LIMIT)),
            None
        );
        assert_eq!(
            gas_limit_violation(over_cap, Some(EIP_7825_TX_GAS_LIMIT)),
            Some((EIP_7825_TX_GAS_LIMIT + 1, EIP_7825_TX_GAS_LIMIT)),
        );
        assert_eq!(gas_limit_violation(over_cap, None), None);
    }
}
