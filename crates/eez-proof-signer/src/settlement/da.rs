//! Decoding and exact verification of the batch data-availability payload.

use alloy_primitives::{Address, B256, Bytes};
use alloy_sol_types::SolValue as _;
use eez_payload_codec::{Action, DecodedSpan};
use eez_protocol::RollupId;
use eez_protocol::abi::{ExecutionEntrySol, StaticExecutionEntrySol};
use eez_protocol::entries::manifest::{entry_from_action, static_entry_from_action};
use reth_primitives_traits::BlockBody as _;
use thiserror::Error;

use super::{
    AuthorizedInboundEffects, AuthorizedOutboundEffects, CanonicalPostBatch, EthereumBlock,
    SystemTransactionReconstructor,
};
use super::{inbound::AuthorizedInboundEffect, outbound::AuthorizedOutboundEffect};
use crate::EEZL2_ADDRESS;
use crate::validate::{InboundRead, StateCheckpoint, ValidatedWindow};

#[derive(Debug, Error, PartialEq, Eq)]
pub(crate) enum DaPayloadError {
    #[error("batch callData does not decode: {reason}")]
    Decode { reason: String },
    #[error("batch callData has {trailing} trailing bytes")]
    TrailingBytes { trailing: usize },
    #[error("batch callData covers {actual} blocks; validated window has {expected}")]
    BlockCount { expected: usize, actual: usize },
    #[error("batch callData contains unexpected {field} items after the expected {expected}")]
    UnexpectedItems {
        field: &'static str,
        expected: usize,
    },
    #[cfg(test)]
    #[error("validated block {block_number} RLP does not decode exactly: {reason}")]
    InvalidBlockRlp { block_number: u64, reason: String },
    #[error(
        "batch callData claims {submitted} retained transactions for block {block_number}; expected projection has {expected}"
    )]
    ProjectedTransactionCount {
        block_number: u64,
        submitted: usize,
        expected: usize,
    },
    #[error(
        "batch callData transaction {transaction_index} for block {block_number} does not match the validated transaction bytes"
    )]
    TransactionMismatch {
        block_number: u64,
        transaction_index: usize,
    },
    #[error(
        "batch callData is missing action {entry_index} for effect transaction {transaction_index}"
    )]
    MissingAction {
        entry_index: usize,
        transaction_index: usize,
    },
    #[error(
        "batch callData action {entry_index} does not rebuild the entry for effect transaction {transaction_index}"
    )]
    ActionMismatch {
        entry_index: usize,
        transaction_index: usize,
    },
    #[error(
        "batch callData action {entry_index} return data does not complete the L1 rolling hash for effect transaction {transaction_index}; recomputed {recomputed}"
    )]
    RollingHashMismatch {
        entry_index: usize,
        transaction_index: usize,
        recomputed: B256,
    },
    #[error("batch callData action {entry_index} does not describe rollup {rollup_id}: {reason}")]
    UnrebuildableAction {
        entry_index: usize,
        rollup_id: u64,
        reason: String,
    },
    #[error(
        "static entry {entry_index} is not a read its batch callData action describes: {reason}"
    )]
    ReadMismatch { entry_index: usize, reason: String },
    #[error(
        "batch callData claims {field} for block {block_number} that the validated header does not carry"
    )]
    HeaderInputMismatch {
        field: &'static str,
        block_number: u64,
    },
    #[error("canonical Sync-block reconstruction failed: {reason}")]
    SystemTransactionReconstruction { reason: String },
    #[error(
        "canonical Sync-block transaction {transaction_index} does not match the validated transaction bytes"
    )]
    SyncBlockTransactionMismatch { transaction_index: usize },
    #[error(
        "canonical Sync block has {actual} transactions; reconstructed effect sequence has {expected}"
    )]
    SyncBlockTransactionCount { expected: usize, actual: usize },
    #[error("validated effect positions are inconsistent with the settling block transactions")]
    InvalidEffectTransactionLayout,
    #[error("KZG commitment derivation failed: {0}")]
    Kzg(String),
}

/// DA that matched validated execution, with the versioned hashes of its
/// blobs (none for calldata settlement). Only [`verify_da_payload`] builds it.
#[derive(Debug)]
pub(crate) struct VerifiedDa {
    versioned_hashes: Vec<B256>,
    reads: Vec<InboundRead>,
}

impl VerifiedDa {
    pub(crate) fn versioned_hashes(&self) -> &[B256] {
        &self.versioned_hashes
    }

    /// The L1-to-L2 reads still to be replayed, in `staticEntries` order.
    pub(crate) fn into_reads(self) -> Vec<InboundRead> {
        self.reads
    }

    /// Calldata DA for tests that hash a batch without running the DA gate.
    #[cfg(test)]
    pub(crate) const fn calldata_for_test() -> Self {
        Self {
            versioned_hashes: Vec::new(),
            reads: Vec::new(),
        }
    }
}

/// The decoded payload plus a cursor into its flat transaction column.
///
/// Parsing is `eez-payload-codec`, the same decoder the composer encodes with
/// and the deriver reads with. A second implementation here is what let the
/// wire format drift from the gate that is supposed to police it; the
/// independence that matters is the VERIFICATION below, which binds the
/// payload to the validated blocks and never trusts what it decoded.
struct DaPayload {
    span: DecodedSpan,
    actions: Vec<Vec<Action>>,
    next_transaction: usize,
}

impl DaPayload {
    /// Decode the payload from the blobs when any were submitted, else from `callData`.
    fn decode(
        call_data: &[u8],
        blobs: &[Vec<u8>],
        expected_rollup_id: u64,
    ) -> Result<Self, DaPayloadError> {
        let container = if blobs.is_empty() {
            eez_payload_codec::decode_container(call_data)
        } else {
            eez_payload_codec::decode_blob_container(blobs)
        }
        .map_err(|error| match error {
            eez_payload_codec::CodecError::TrailingBytes(trailing) => {
                DaPayloadError::TrailingBytes { trailing }
            }
            other => invalid_da_payload(other.to_string()),
        })?;
        // Fatal here, unlike the deriver: we are asked to attest THIS batch,
        // and a payload for another rollup is not it.
        if container.rollup_id != expected_rollup_id {
            return Err(invalid_da_payload(format!(
                "DA payload carries rollup {} operations, expected {expected_rollup_id}",
                container.rollup_id,
            )));
        }
        Ok(Self {
            span: container.span,
            actions: container.actions,
            next_transaction: 0,
        })
    }

    /// The submitted transaction count for the `index`-th block of the span.
    fn block_count(&self, expected_blocks: usize, index: usize) -> Result<usize, DaPayloadError> {
        let actual = self.span.block_count();
        if actual != expected_blocks {
            return Err(DaPayloadError::BlockCount {
                expected: expected_blocks,
                actual,
            });
        }
        // Bounds-checked rather than indexed: the count equality above already
        // implies `index` is in range, but this gate runs on composer-supplied
        // input and must fail closed rather than panic if that ever changes.
        self.span
            .block_tx_counts
            .get(index)
            .map(|count| *count as usize)
            .ok_or(DaPayloadError::BlockCount {
                expected: expected_blocks,
                actual,
            })
    }

    /// The next transaction in block-major order, or a mismatch if exhausted.
    fn expect_transaction(
        &mut self,
        block_number: u64,
        transaction_index: usize,
        expected: &[u8],
    ) -> Result<(), DaPayloadError> {
        let submitted = self.span.transactions.get(self.next_transaction);
        self.next_transaction += 1;
        if submitted.is_none_or(|tx| tx.as_slice() != expected) {
            return Err(DaPayloadError::TransactionMismatch {
                block_number,
                transaction_index,
            });
        }
        Ok(())
    }

    /// Every transaction the span carries must have been claimed by a block.
    fn transactions_exhausted(&self, retained: usize) -> Result<(), DaPayloadError> {
        if self.next_transaction == self.span.transactions.len() {
            return Ok(());
        }
        Err(DaPayloadError::UnexpectedItems {
            field: "transactions",
            expected: retained,
        })
    }
}

fn invalid_da_payload(reason: impl Into<String>) -> DaPayloadError {
    DaPayloadError::Decode {
        reason: reason.into(),
    }
}

/// Bind the submitted DA payload, from the blobs or else the batch `callData`,
/// to the validated window and authorized effects.
///
/// The preceding blocks carry every transaction verbatim. In the terminal
/// settling block, system loads and inbound deliveries are omitted while
/// outbound user transactions remain. Each effect has one exact, ordered
/// derivation sidecar, and the resulting mixed Sync sequence is reconstructed
/// byte for byte. The effect sidecars are followed by one per L1-to-L2 read.
pub(crate) fn verify_da_payload(
    batch: &CanonicalPostBatch,
    blobs: &[Vec<u8>],
    validated_window: &ValidatedWindow,
    outbound_effects: &AuthorizedOutboundEffects,
    inbound_effects: &AuthorizedInboundEffects<'_>,
    system_transaction_reconstructor: &SystemTransactionReconstructor,
    expected_rollup_id: u64,
    context: Option<eez_protocol::l1_context::LiveSettlementContext>,
) -> Result<VerifiedDa, DaPayloadError> {
    let settling = validated_window.settling_block();
    let reads = verify_decoded_da_payload(
        DaPayload::decode(&batch.as_batch().callData, blobs, expected_rollup_id)?,
        validated_window
            .preceding_blocks()
            .iter()
            .map(|block| (block.number(), block.decoded())),
        (settling.number(), settling.decoded()),
        outbound_effects,
        inbound_effects,
        system_transaction_reconstructor,
        expected_rollup_id,
        context,
        &settling.settlement_evidence().cumulative_gas_used,
        &batch.as_batch().staticEntries,
        settling.transaction_state_checkpoints(),
    )?;

    // Derive the signed hashes only after the payload matches validated execution.
    let versioned_hashes = eez_blob::versioned_hashes(blobs)
        .map_err(|error| DaPayloadError::Kzg(error.to_string()))?;
    Ok(VerifiedDa {
        versioned_hashes,
        reads,
    })
}

/// Raw-input adapter for focused DA unit tests.
#[cfg(test)]
pub(crate) fn verify_da_payload_for_test<'a, I>(
    encoded_payload: &[u8],
    intermediate_blocks: I,
    settling_block: (u64, &'a [u8]),
    outbound_effects: &AuthorizedOutboundEffects,
    inbound_effects: &AuthorizedInboundEffects<'_>,
    system_transaction_reconstructor: &SystemTransactionReconstructor,
    expected_rollup_id: u64,
) -> Result<(), DaPayloadError>
where
    I: ExactSizeIterator<Item = (u64, &'a [u8])>,
{
    let intermediate_blocks = intermediate_blocks
        .map(|(number, rlp)| decode_validated_block(number, rlp).map(|block| (number, block)))
        .collect::<Result<Vec<_>, _>>()?;
    let settling = decode_validated_block(settling_block.0, settling_block.1)?;
    verify_decoded_da_payload(
        DaPayload::decode(encoded_payload, &[], expected_rollup_id)?,
        intermediate_blocks
            .iter()
            .map(|(number, block)| (*number, block)),
        (settling_block.0, &settling),
        outbound_effects,
        inbound_effects,
        system_transaction_reconstructor,
        expected_rollup_id,
        Some(eez_protocol::l1_context::LiveSettlementContext {
            parent_hash: B256::repeat_byte(0x99),
            timestamp: 1,
        }),
        &vec![0; settling.body.transactions.len()],
        &[],
        &[],
    )
    .map(drop)
}

fn verify_decoded_da_payload<'a, I>(
    mut payload_cursor: DaPayload,
    intermediate_blocks: I,
    settling_block: (u64, &'a EthereumBlock),
    outbound_effects: &AuthorizedOutboundEffects,
    inbound_effects: &AuthorizedInboundEffects<'_>,
    system_transaction_reconstructor: &SystemTransactionReconstructor,
    expected_rollup_id: u64,
    context: Option<eez_protocol::l1_context::LiveSettlementContext>,
    cumulative_gas_used: &[u64],
    static_entries: &[StaticExecutionEntrySol],
    checkpoints: &[StateCheckpoint],
) -> Result<Vec<InboundRead>, DaPayloadError>
where
    I: ExactSizeIterator<Item = (u64, &'a EthereumBlock)>,
{
    let expected_blocks = intermediate_blocks.len() + 1;
    let omitted_terminal_count = outbound_effects
        .len()
        .checked_add(inbound_effects.len())
        .ok_or(DaPayloadError::InvalidEffectTransactionLayout)?;
    let preceding_transaction_count = verify_preceding_block_transactions(
        &mut payload_cursor,
        intermediate_blocks,
        expected_blocks,
    )?;
    let settling = verify_settling_block_transactions(
        &mut payload_cursor,
        settling_block,
        expected_blocks,
        outbound_effects,
        inbound_effects,
        omitted_terminal_count,
    )?;
    // Cannot overflow: every counted transaction occupies at least one byte of
    // memory-resident block RLP; the sum only feeds an error diagnostic.
    let retained_transactions =
        preceding_transaction_count.saturating_add(settling.retained_transaction_count);

    payload_cursor.transactions_exhausted(retained_transactions)?;

    let outbound_da_entries = verify_effect_sidecars(
        &payload_cursor,
        outbound_effects,
        inbound_effects,
        omitted_terminal_count + static_entries.len(),
        expected_rollup_id,
    )?;
    let reads = verify_read_sidecars(
        &payload_cursor.actions[omitted_terminal_count..],
        static_entries,
        checkpoints,
        expected_rollup_id,
    )?;
    if settling.requires_sync_reconstruction {
        verify_reconstructed_sync_block(
            settling.block,
            &settling.encoded_transactions,
            outbound_effects,
            &outbound_da_entries,
            inbound_effects,
            system_transaction_reconstructor,
            context.ok_or_else(|| DaPayloadError::SystemTransactionReconstruction {
                reason: "missing live source context".into(),
            })?,
            cumulative_gas_used,
        )?;
    }
    Ok(reads)
}

/// Verify that every preceding block is reproduced transaction-for-transaction.
fn verify_preceding_block_transactions<'a, I>(
    payload_cursor: &mut DaPayload,
    preceding_blocks: I,
    expected_blocks: usize,
) -> Result<usize, DaPayloadError>
where
    I: Iterator<Item = (u64, &'a EthereumBlock)>,
{
    let mut retained_transaction_count = 0usize;
    for (block_index, (block_number, block)) in preceding_blocks.enumerate() {
        let submitted_count = payload_cursor.block_count(expected_blocks, block_index)?;
        verify_header_inputs(payload_cursor, block_index, block_number, block)?;
        let validated_count = block.body.transactions.len();
        if submitted_count != validated_count {
            return Err(DaPayloadError::ProjectedTransactionCount {
                block_number,
                submitted: submitted_count,
                expected: validated_count,
            });
        }
        retained_transaction_count = retained_transaction_count.saturating_add(validated_count);
        for (transaction_index, transaction) in
            block.body.encoded_2718_transactions_iter().enumerate()
        {
            payload_cursor.expect_transaction(block_number, transaction_index, &transaction)?;
        }
    }
    Ok(retained_transaction_count)
}

struct SettlingBlockDaVerification<'a> {
    block: &'a EthereumBlock,
    encoded_transactions: Vec<Bytes>,
    retained_transaction_count: usize,
    requires_sync_reconstruction: bool,
}

/// Verify the settling-block transaction projection and retain exact bytes only
/// when the canonical Sync sequence must be reconstructed.
fn verify_settling_block_transactions<'a>(
    payload_cursor: &mut DaPayload,
    (block_number, block): (u64, &'a EthereumBlock),
    expected_blocks: usize,
    outbound_effects: &AuthorizedOutboundEffects,
    inbound_effects: &AuthorizedInboundEffects<'_>,
    omitted_transaction_count: usize,
) -> Result<SettlingBlockDaVerification<'a>, DaPayloadError> {
    let submitted_count = payload_cursor.block_count(expected_blocks, expected_blocks - 1)?;
    verify_header_inputs(payload_cursor, expected_blocks - 1, block_number, block)?;
    let validated_count = block.body.transactions.len();
    let retained_transaction_count = validated_count
        .checked_sub(omitted_transaction_count)
        .ok_or(DaPayloadError::InvalidEffectTransactionLayout)?;
    if submitted_count != retained_transaction_count {
        return Err(DaPayloadError::ProjectedTransactionCount {
            block_number,
            submitted: submitted_count,
            expected: retained_transaction_count,
        });
    }

    // With no authorized effects the settling block is ordinary: nothing was
    // omitted and there is no canonical Sync layout to reconstruct.
    let requires_sync_reconstruction = omitted_transaction_count != 0;
    let mut encoded_transactions = if requires_sync_reconstruction {
        Vec::with_capacity(validated_count)
    } else {
        Vec::new()
    };
    // Outbound-before-inbound ordering was established by authorization, so
    // chaining the two position lists preserves block order.
    let mut omitted_positions = outbound_effects
        .iter()
        .map(AuthorizedOutboundEffect::load_transaction_index)
        .chain(
            inbound_effects
                .iter()
                .map(AuthorizedInboundEffect::transaction_index),
        )
        .peekable();
    for (transaction_index, transaction) in block
        .body
        .encoded_2718_transactions_iter()
        .map(Bytes::from)
        .enumerate()
    {
        if requires_sync_reconstruction {
            encoded_transactions.push(transaction.clone());
        }
        if omitted_positions
            .peek()
            .is_some_and(|&position| position == transaction_index)
        {
            omitted_positions.next();
            continue;
        }
        payload_cursor.expect_transaction(block_number, transaction_index, transaction.as_ref())?;
    }
    if omitted_positions.next().is_some() {
        return Err(DaPayloadError::InvalidEffectTransactionLayout);
    }

    Ok(SettlingBlockDaVerification {
        block,
        encoded_transactions,
        retained_transaction_count,
        requires_sync_reconstruction,
    })
}

/// Verify one ordered canonical sidecar for every authorized effect.
///
/// The DA publishes ACTIONS, not entries, so each one is rebuilt through the
/// same projection derivation uses and the result must equal the entry the
/// authorized effect derives. That binds the action's own fields — target,
/// value, calldata, outcome — because the rebuilt entry's `proxyEntryHash` and
/// `rollingHash` are computed from them, not carried. An outbound bracket's
/// return data, one per call in call order, must also complete the claimed L1
/// rolling hash; the completed outbound groups are returned for Sync-block
/// reconstruction.
fn verify_effect_sidecars(
    payload: &DaPayload,
    outbound_effects: &AuthorizedOutboundEffects,
    inbound_effects: &AuthorizedInboundEffects<'_>,
    expected_sidecar_count: usize,
    expected_rollup_id: u64,
) -> Result<Vec<Vec<ExecutionEntrySol>>, DaPayloadError> {
    let rebuild = |entry_index: usize,
                   transaction_index: usize|
     -> Result<Vec<ExecutionEntrySol>, DaPayloadError> {
        let bracket = payload
            .actions
            .get(entry_index)
            .ok_or(DaPayloadError::MissingAction {
                entry_index,
                transaction_index,
            })?;
        bracket
            .iter()
            .map(|action| {
                entry_from_action(action, RollupId(expected_rollup_id)).map_err(|error| {
                    DaPayloadError::UnrebuildableAction {
                        entry_index,
                        rollup_id: expected_rollup_id,
                        reason: error.to_string(),
                    }
                })
            })
            .collect()
    };

    let mut outbound_da_entries = Vec::with_capacity(outbound_effects.len());
    for (entry_index, outbound) in outbound_effects.iter().enumerate() {
        let transaction_index = outbound.transaction_index();
        let rebuilt = rebuild(entry_index, transaction_index)?;
        let mismatch = || DaPayloadError::ActionMismatch {
            entry_index,
            transaction_index,
        };
        if rebuilt.len() != outbound.call_count() {
            return Err(mismatch());
        }
        let mut expected = Vec::with_capacity(rebuilt.len());
        for (call_index, rebuilt) in rebuilt.iter().enumerate() {
            let derived = outbound
                .derived_da_entry(call_index, &rebuilt.returnData)
                .ok_or_else(mismatch)?;
            if rebuilt.abi_encode() != derived.abi_encode() {
                return Err(mismatch());
            }
            expected.push(derived);
        }
        let return_data = rebuilt
            .iter()
            .map(|entry| entry.returnData.clone())
            .collect::<Vec<_>>();
        outbound
            .bind_return_data(&return_data)
            .map_err(|recomputed| DaPayloadError::RollingHashMismatch {
                entry_index,
                transaction_index,
                recomputed,
            })?;
        outbound_da_entries.push(expected);
    }
    for (offset, inbound) in inbound_effects.iter().enumerate() {
        let entry_index = outbound_da_entries.len() + offset;
        let transaction_index = inbound.transaction_index();
        let rebuilt = rebuild(entry_index, transaction_index)?;
        let [rebuilt] = rebuilt.as_slice() else {
            return Err(DaPayloadError::ActionMismatch {
                entry_index,
                transaction_index,
            });
        };
        if rebuilt.abi_encode() != inbound.observation().derived_da_entry.encoded() {
            return Err(DaPayloadError::ActionMismatch {
                entry_index,
                transaction_index,
            });
        }
    }
    if payload.actions.len() != expected_sidecar_count {
        return Err(DaPayloadError::UnexpectedItems {
            field: "actions",
            expected: expected_sidecar_count,
        });
    }
    Ok(outbound_da_entries)
}

/// Bind each L1 static entry to the read its sidecar describes and to the
/// locally computed candidate it is pinned to.
///
/// The entry names its call only by `proxyEntryHash`, so it is rebuilt from the
/// action and must match in full. Its return data is still a claim: the replay
/// of the returned reads settles it.
fn verify_read_sidecars(
    brackets: &[Vec<Action>],
    static_entries: &[StaticExecutionEntrySol],
    checkpoints: &[StateCheckpoint],
    expected_rollup_id: u64,
) -> Result<Vec<InboundRead>, DaPayloadError> {
    brackets
        .iter()
        .zip(static_entries)
        .enumerate()
        .map(|(entry_index, (bracket, entry))| {
            let mismatch = |reason: &str| DaPayloadError::ReadMismatch {
                entry_index,
                reason: reason.to_owned(),
            };
            let ([action], [pin]) = (bracket.as_slice(), entry.expectedRoots.as_slice()) else {
                return Err(mismatch("expected one action and one expected root"));
            };
            let mut rebuilt = static_entry_from_action(action, RollupId(expected_rollup_id))
                .map_err(|error| mismatch(&error.to_string()))?;
            rebuilt.expectedRoots.clone_from(&entry.expectedRoots);
            if !entry.success || rebuilt.abi_encode() != entry.abi_encode() {
                return Err(mismatch("the entry is not the successful read"));
            }
            let target_address = Address::from(action.target_address);
            // L2 refuses a proxy call into its own manager.
            if target_address == EEZL2_ADDRESS {
                return Err(mismatch("the target is the L2 manager"));
            }
            let checkpoint = checkpoints
                .iter()
                .find(|checkpoint| {
                    pin.rollupId == expected_rollup_id && checkpoint.block_hash == pin.root
                })
                .ok_or_else(|| mismatch("the expected root is no settling candidate"))?;
            Ok(InboundRead {
                at: checkpoint.at,
                source_address: action.source_address.into(),
                source_rollup_id: action.source_rollup_id,
                target_address,
                data: action.data.clone().into(),
                return_data: entry.returnData.clone(),
            })
        })
        .collect()
}

/// Bind the span's claimed per-block header inputs to the validated header.
///
/// The composer selects beneficiary and extraData per block and derivation
/// rebuilds headers from these values, so an unchecked claim here would let a
/// composer publish inputs that disagree with the blocks it actually built and
/// send followers to a different chain.
fn verify_header_inputs(
    payload: &DaPayload,
    block_index: usize,
    block_number: u64,
    block: &EthereumBlock,
) -> Result<(), DaPayloadError> {
    let submitted_beneficiary =
        payload
            .span
            .beneficiaries
            .get(block_index)
            .ok_or(DaPayloadError::HeaderInputMismatch {
                field: "beneficiary",
                block_number,
            })?;
    if submitted_beneficiary != &block.header.beneficiary.0.0 {
        return Err(DaPayloadError::HeaderInputMismatch {
            field: "beneficiary",
            block_number,
        });
    }
    let submitted_extra_data =
        payload
            .span
            .extra_data
            .get(block_index)
            .ok_or(DaPayloadError::HeaderInputMismatch {
                field: "extraData",
                block_number,
            })?;
    if submitted_extra_data.as_slice() != block.header.extra_data.as_ref() {
        return Err(DaPayloadError::HeaderInputMismatch {
            field: "extraData",
            block_number,
        });
    }
    Ok(())
}

#[cfg(test)]
fn decode_validated_block(
    block_number: u64,
    block_rlp: &[u8],
) -> Result<EthereumBlock, DaPayloadError> {
    alloy_rlp::decode_exact(block_rlp).map_err(|error| DaPayloadError::InvalidBlockRlp {
        block_number,
        reason: error.to_string(),
    })
}

fn verify_reconstructed_sync_block(
    block: &EthereumBlock,
    validated_transactions: &[Bytes],
    outbound_effects: &AuthorizedOutboundEffects,
    outbound_da_entries: &[Vec<ExecutionEntrySol>],
    inbound_effects: &AuthorizedInboundEffects<'_>,
    reconstructor: &SystemTransactionReconstructor,
    context: eez_protocol::l1_context::LiveSettlementContext,
    cumulative_gas_used: &[u64],
) -> Result<(), DaPayloadError> {
    let outbound_reconstruction_inputs = outbound_effects
        .iter()
        .zip(outbound_da_entries)
        .map(|(binding, da_entry)| {
            let user_transaction = validated_transactions
                .get(binding.transaction_index())
                .ok_or(DaPayloadError::InvalidEffectTransactionLayout)?;
            Ok((da_entry.clone(), user_transaction.clone()))
        })
        .collect::<Result<Vec<_>, DaPayloadError>>()?;
    let inbound_reconstruction_entries = inbound_effects
        .iter()
        .map(|binding| {
            binding
                .observation()
                .derived_da_entry
                .as_abi_entry()
                .clone()
        })
        .collect::<Vec<_>>();
    let pairs = reconstructor
        .reconstruct_sync_pairs(
            &outbound_reconstruction_inputs,
            &inbound_reconstruction_entries,
            reconstructor
                .source(context.parent_hash)
                .map_err(|reason| DaPayloadError::SystemTransactionReconstruction { reason })?,
        )
        .map_err(|reason| DaPayloadError::SystemTransactionReconstruction { reason })?;
    let plans = eez_protocol::system_tx::interleave_sync_block_txs(&pairs);
    // Reject the layout before indexing positional gas evidence.
    if plans.len() != validated_transactions.len() {
        return Err(DaPayloadError::SyncBlockTransactionCount {
            expected: plans.len(),
            actual: validated_transactions.len(),
        });
    }
    let reconstructed = plans
        .iter()
        .enumerate()
        .map(|(i, plan)| {
            let prior_gas = if i == 0 {
                0
            } else {
                *cumulative_gas_used
                    .get(i - 1)
                    .ok_or(DaPayloadError::InvalidEffectTransactionLayout)?
            };
            plan.at_position(block.header.gas_limit, prior_gas)
                .map_err(|reason| DaPayloadError::SystemTransactionReconstruction { reason })
        })
        .collect::<Result<Vec<_>, _>>()?;

    for (transaction_index, (validated_transaction, reconstructed_transaction)) in
        validated_transactions.iter().zip(reconstructed).enumerate()
    {
        if validated_transaction.as_ref() != reconstructed_transaction.as_ref() {
            return Err(DaPayloadError::SyncBlockTransactionMismatch { transaction_index });
        }
    }
    Ok(())
}

/// Encode a DA payload for focused tests, through the shared codec so a test
/// fixture can never encode a shape the composer cannot produce.
///
/// `entries` are projected to actions exactly as the composer projects them,
/// at the rollup id every settlement test uses.
#[cfg(test)]
pub(crate) fn encode_da_payload(
    blocks: &[Vec<Vec<u8>>],
    entries: &[eez_protocol::abi::ExecutionEntrySol],
) -> Vec<u8> {
    encode_da_payload_for(1, blocks, entries)
}

/// As [`encode_da_payload`], with each bracket's entries carried as sibling
/// calls of one bracket.
#[cfg(test)]
pub(crate) fn encode_da_brackets(
    blocks: &[Vec<Vec<u8>>],
    brackets: &[Vec<eez_protocol::abi::ExecutionEntrySol>],
) -> Vec<u8> {
    let (span, _) = test_span_and_actions(1, blocks, &[]);
    let actions = brackets
        .iter()
        .map(|bracket| test_span_and_actions(1, &[], bracket).1.concat())
        .collect::<Vec<_>>();
    eez_payload_codec::encode_container(1, &span, &actions).expect("test payload encodes")
}

/// As [`encode_da_payload`], for a fixture attesting a non-default rollup.
#[cfg(test)]
pub(crate) fn encode_da_payload_for(
    rollup_id: u64,
    blocks: &[Vec<Vec<u8>>],
    entries: &[eez_protocol::abi::ExecutionEntrySol],
) -> Vec<u8> {
    let (span, actions) = test_span_and_actions(rollup_id, blocks, entries);
    eez_payload_codec::encode_container(rollup_id, &span, &actions).expect("test payload encodes")
}

/// As [`encode_da_payload`], packed into physical blobs.
#[cfg(test)]
pub(crate) fn encode_blob_da_payload(
    blocks: &[Vec<Vec<u8>>],
    entries: &[eez_protocol::abi::ExecutionEntrySol],
) -> Vec<Vec<u8>> {
    let (span, actions) = test_span_and_actions(1, blocks, entries);
    eez_payload_codec::encode_blob_container(1, &span, &actions).expect("test blobs encode")
}

#[cfg(test)]
fn test_span_and_actions(
    rollup_id: u64,
    blocks: &[Vec<Vec<u8>>],
    entries: &[eez_protocol::abi::ExecutionEntrySol],
) -> (Vec<eez_payload_codec::SpanBlock>, Vec<Vec<Action>>) {
    let span = blocks
        .iter()
        .map(|transactions| eez_payload_codec::SpanBlock {
            transactions: transactions.clone(),
            ..Default::default()
        })
        .collect();
    let actions: Vec<Vec<Action>> = entries
        .iter()
        .map(|entry| {
            vec![
                eez_protocol::entries::manifest::action_from_entry(entry, RollupId(rollup_id))
                    .expect("test entry projects to an action"),
            ]
        })
        .collect();
    (span, actions)
}
