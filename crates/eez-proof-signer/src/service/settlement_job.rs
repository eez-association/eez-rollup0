//! Settlement authorization of a fully validated session range.

use std::num::NonZeroU64;

use alloy_primitives::{Address, B256};
use alloy_rpc_types_debug::ExecutionWitness;
use eez_control_rpc::v1::{
    InboundFailure, InboundReadFailure, OutboundFailure, ProveFailure, prove_failure,
};
use tonic::Status;
use tracing::warn;

use crate::cancel::CancellationToken;
use crate::{settlement, validate};

/// A locally recomputed digest authorized by every settlement gate.
///
/// Its private field makes the complete settlement job, read replay included,
/// the only constructor. The attester cannot accept a profile-only digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AttestablePublicInputsHash(settlement::RecomputedPublicInputsHash);

impl AttestablePublicInputsHash {
    /// Return the digest bytes after the full request pipeline authorized them.
    pub(crate) const fn into_inner(self) -> B256 {
        self.0.into_inner()
    }
}

/// A digest every gate of [`run_settlement`] passed, with the L1-to-L2 reads
/// whose return data is still the Composer's claim.
#[derive(Debug)]
pub(super) struct UnreplayedSettlement {
    hash: settlement::RecomputedPublicInputsHash,
    /// One per static entry of the batch, in order.
    reads: Vec<validate::InboundRead>,
    /// Hash of each static entry, to name the one whose read fails.
    static_entry_hashes: Vec<B256>,
}

impl UnreplayedSettlement {
    /// Replay the reads on the window's settling block, the last gate before
    /// the digest is attestable. `anchor` is the window's starting anchor. The
    /// status of a failed read names its static entry.
    pub(super) async fn replay_reads(
        self,
        backend: &dyn validate::ValidationBackend,
        anchor: validate::BlockAnchor,
        window: &validate::ValidatedWindow,
        witness: Option<std::sync::Arc<ExecutionWitness>>,
    ) -> Result<AttestablePublicInputsHash, Status> {
        self.check_reads(backend, anchor, window, witness)
            .await
            .map_err(|error| {
                warn!(gate = "inbound_reads", %error, "session settlement rejected");
                let status = error.status();
                match self.actionable_read_failure(&error) {
                    Some(failure) => Status::with_details(
                        status.code(),
                        status.message(),
                        eez_control_rpc::encode_prove_failure(&failure).into(),
                    ),
                    None => status,
                }
            })?;
        Ok(AttestablePublicInputsHash(self.hash))
    }

    async fn check_reads(
        &self,
        backend: &dyn validate::ValidationBackend,
        anchor: validate::BlockAnchor,
        window: &validate::ValidatedWindow,
        witness: Option<std::sync::Arc<ExecutionWitness>>,
    ) -> Result<(), validate::ValidationError> {
        if !self.reads.is_empty() {
            let witness = witness.ok_or_else(|| {
                validate::ValidationError::Rejected("missing Sync block read witness".to_owned())
            })?;
            let parent = window
                .preceding_blocks()
                .last()
                .map_or(anchor, |block| block.as_anchor());
            let results = backend
                .execute_reads(
                    parent,
                    window.settling_block(),
                    std::sync::Arc::unwrap_or_clone(witness),
                    &self.reads,
                )
                .await?;
            if results.len() != self.reads.len() {
                return Err(validate::ValidationError::InvalidBackendOutput(format!(
                    "{} results for {} L1-to-L2 reads",
                    results.len(),
                    self.reads.len()
                )));
            }
            if let Some(index) = results
                .iter()
                .zip(&self.reads)
                .position(|(result, read)| *result != read.return_data)
            {
                return Err(validate::ValidationError::ReadRejected {
                    index,
                    reason: "does not return its claimed data".to_owned(),
                });
            }
        }
        Ok(())
    }

    fn actionable_read_failure(&self, error: &validate::ValidationError) -> Option<ProveFailure> {
        let validate::ValidationError::ReadRejected { index, .. } = error else {
            return None;
        };
        Some(ProveFailure {
            actionable_failure: Some(prove_failure::ActionableFailure::InboundRead(
                InboundReadFailure {
                    static_entry_index: (*index).try_into().ok()?,
                    static_entry_hash: self.static_entry_hashes.get(*index)?.to_vec(),
                },
            )),
        })
    }

    /// The digest of a batch without reads.
    #[cfg(test)]
    pub(super) fn into_inner(self) -> B256 {
        assert!(self.reads.is_empty(), "reads must be replayed first");
        self.hash.into_inner()
    }
}

/// Inputs for the synchronous settlement job.
///
/// The job consumes the submitted calldata at its decode boundary. Other large
/// values remain borrowed from the validated window owned by the worker.
pub(super) struct SettlementInput<'a> {
    pub(super) submitted_post_batch_calldata: Vec<u8>,
    pub(super) l1_parent_hash: Option<B256>,
    pub(super) validated_window: &'a validate::ValidatedWindow,
    pub(super) expected_rollup_id: NonZeroU64,
    pub(super) expected_l2_system_address: Address,
    pub(super) proof_system_vkey: crate::attest::NonZeroProofSystemVkey,
    pub(super) expected_proof_system: Address,
    pub(super) system_transaction_reconstructor: &'a settlement::SystemTransactionReconstructor,
    pub(super) cancellation: &'a CancellationToken,
    pub(super) blobs: &'a [Vec<u8>],
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SettlementPipelineError {
    #[error("{source}")]
    Actionable {
        source: Box<SettlementPipelineError>,
        failure: ProveFailure,
    },
    #[error(transparent)]
    PostBatchCalldata(#[from] settlement::PostBatchDecodeError),
    #[error(transparent)]
    PublicInputs(#[from] settlement::PublicInputError),
    #[error(transparent)]
    BlockInspection(#[from] settlement::BlockInspectionError),
    #[error(transparent)]
    RollupUpdateChain(#[from] settlement::RollupUpdateChainError),
    #[error(transparent)]
    EffectPrefix(#[from] settlement::EffectPrefixError),
    #[error(transparent)]
    InboundEffects(#[from] settlement::InboundEffectError),
    #[error(transparent)]
    OutboundEffects(#[from] settlement::OutboundEffectError),
    #[error(transparent)]
    DaPayload(#[from] settlement::DaPayloadError),
    #[error("request cancelled")]
    Cancelled,
}

impl SettlementPipelineError {
    pub(super) const fn gate(&self) -> &'static str {
        match self {
            Self::Actionable { source, .. } => source.gate(),
            Self::PostBatchCalldata(_) => "post_batch_calldata",
            Self::PublicInputs(_) => "public_inputs",
            Self::BlockInspection(_) => "block_inspection",
            Self::RollupUpdateChain(_) => "state_update_chain",
            Self::EffectPrefix(_) => "effect_prefix",
            Self::InboundEffects(_) => "inbound_effects",
            Self::OutboundEffects(_) => "outbound_effects",
            Self::DaPayload(_) => "da_payload",
            Self::Cancelled => "cancellation",
        }
    }

    /// Map every pipeline error to its public gRPC code and message.
    pub(super) fn status(&self) -> Status {
        if let Self::Actionable { source, failure } = self {
            let status = source.status();
            debug_assert_eq!(status.code(), tonic::Code::FailedPrecondition);
            return Status::with_details(
                status.code(),
                status.message(),
                eez_control_rpc::encode_prove_failure(failure).into(),
            );
        }

        let (code, message) = match self {
            Self::Actionable { .. } => unreachable!("handled above"),
            Self::PostBatchCalldata(_) => {
                (tonic::Code::InvalidArgument, "invalid PostBatch calldata")
            }
            Self::PublicInputs(
                settlement::PublicInputError::Computation(_)
                | settlement::PublicInputError::HashCount { .. },
            ) => (
                tonic::Code::Internal,
                "public-input hash computation violated its contract",
            ),
            Self::BlockInspection(error) => match error {
                #[cfg(test)]
                settlement::BlockInspectionError::InvalidRlp { .. }
                | settlement::BlockInspectionError::StatusCount { .. } => (
                    tonic::Code::Internal,
                    "validation backend returned invalid output",
                ),
                settlement::BlockInspectionError::IntermediateSystemTransaction { .. }
                | settlement::BlockInspectionError::IntermediateOutboundEvent { .. }
                | settlement::BlockInspectionError::RevertedSystemTransaction { .. }
                | settlement::BlockInspectionError::ReservedSystemSender { .. }
                | settlement::BlockInspectionError::InvalidExecutionGroup(_) => (
                    tonic::Code::FailedPrecondition,
                    "settlement validation rejected",
                ),
            },
            Self::EffectPrefix(error) => match error {
                settlement::EffectPrefixError::TransactionStateCheckpointCountMismatch {
                    ..
                }
                | settlement::EffectPrefixError::TransactionStateCheckpointIndexMismatch {
                    ..
                }
                | settlement::EffectPrefixError::AnchorCheckpointPositionMismatch { .. } => (
                    tonic::Code::Internal,
                    "validation backend returned invalid output",
                ),
                settlement::EffectPrefixError::LeadingEntryNotAnchor { .. }
                | settlement::EffectPrefixError::LaterAnchor { .. }
                | settlement::EffectPrefixError::InvalidEntry { .. }
                | settlement::EffectPrefixError::EffectCountMismatch { .. }
                | settlement::EffectPrefixError::AnchorRootMismatch { .. }
                | settlement::EffectPrefixError::EffectKindMismatch { .. }
                | settlement::EffectPrefixError::EffectCandidateMismatch { .. }
                | settlement::EffectPrefixError::NonZeroAnchorEtherDelta { .. } => (
                    tonic::Code::FailedPrecondition,
                    "settlement validation rejected",
                ),
            },
            Self::PublicInputs(settlement::PublicInputError::InvalidStructure(_))
            | Self::RollupUpdateChain(_)
            | Self::InboundEffects(_)
            | Self::OutboundEffects(_) => (
                tonic::Code::FailedPrecondition,
                "settlement validation rejected",
            ),
            Self::DaPayload(error) => match error {
                settlement::DaPayloadError::Decode { .. }
                | settlement::DaPayloadError::TrailingBytes { .. } => {
                    (tonic::Code::InvalidArgument, "invalid batch callData")
                }
                #[cfg(test)]
                settlement::DaPayloadError::InvalidBlockRlp { .. } => (
                    tonic::Code::Internal, "validation backend returned invalid output",
                ),
                settlement::DaPayloadError::SystemTransactionReconstruction { .. }
                | settlement::DaPayloadError::InvalidEffectTransactionLayout => (
                    tonic::Code::Internal,
                    "validation backend returned invalid output",
                ),
                settlement::DaPayloadError::Kzg { .. } => (
                    tonic::Code::Internal,
                    "blob commitment derivation failed",
                ),
                settlement::DaPayloadError::BlockCount { .. }
                | settlement::DaPayloadError::UnexpectedItems { .. }
                | settlement::DaPayloadError::ProjectedTransactionCount { .. }
                | settlement::DaPayloadError::TransactionMismatch { .. }
                | settlement::DaPayloadError::MissingAction { .. }
                | settlement::DaPayloadError::ActionMismatch { .. }
                | settlement::DaPayloadError::RollingHashMismatch { .. }
                | settlement::DaPayloadError::ReadMismatch { .. }
                // The composer published a payload that contradicts the blocks
                // it built: an action for another rollup, or header inputs the
                // validated header does not carry. Both are the composer's
                // claim losing to reality.
                | settlement::DaPayloadError::UnrebuildableAction { .. }
                | settlement::DaPayloadError::HeaderInputMismatch { .. }
                | settlement::DaPayloadError::SyncBlockTransactionCount { .. }
                | settlement::DaPayloadError::SyncBlockTransactionMismatch { .. } => (
                    tonic::Code::FailedPrecondition,
                    "settlement validation rejected",
                ),
            },
            Self::Cancelled => (tonic::Code::Cancelled, "Prove request cancelled"),
        };
        Status::new(code, message)
    }

    /// Attach a machine-readable eviction hint without changing the public
    /// status code, message, or settlement gate.
    fn with_actionable(self, failure: Option<ProveFailure>) -> Self {
        match failure {
            Some(failure) => Self::Actionable {
                source: Box::new(self),
                failure,
            },
            None => self,
        }
    }
}

/// Run the synchronous settlement gates, stopping at the first failure.
///
/// Cancellation is checked before decoding and before `verify_da_payload`;
/// each settlement gate is synchronous and non-interruptible.
pub(super) fn run_settlement(
    input: SettlementInput<'_>,
) -> Result<UnreplayedSettlement, SettlementPipelineError> {
    let SettlementInput {
        submitted_post_batch_calldata,
        l1_parent_hash,
        validated_window,
        expected_rollup_id,
        expected_l2_system_address,
        proof_system_vkey,
        expected_proof_system,
        system_transaction_reconstructor,
        cancellation,
        blobs,
    } = input;
    ensure_settlement_active(cancellation)?;
    let settling_block = validated_window.settling_block();
    let canonical_batch = settlement::decode_canonical_post_batch(submitted_post_batch_calldata)?;
    let l1_context =
        l1_parent_hash.map(
            |parent_hash| eez_protocol::l1_context::LiveSettlementContext {
                parent_hash,
                timestamp: settling_block.decoded().header.timestamp,
            },
        );
    if settling_block
        .decoded()
        .body
        .transactions
        .iter()
        .any(|tx| matches!(tx, eez_primitives::EezTxEnvelope::System(_)))
        && l1_context.is_none()
    {
        return Err(settlement::PublicInputError::InvalidStructure(
            "native execution requires live L1 context".into(),
        )
        .into());
    }
    let checked_public_input_profile = settlement::CheckedPublicInputProfile::new(
        &canonical_batch,
        expected_rollup_id,
        expected_proof_system,
        blobs.len(),
        l1_context,
    )?;

    let verified_state_chain = settlement::verify_state_update_chain(
        &canonical_batch,
        expected_rollup_id,
        validated_window.window_pre_block_hash(),
        validated_window.window_post_block_hash(),
    )?;

    // If an outbound load reverted, report its paired user transaction.
    // Reverted inbound deliveries are handled by the inbound gate below.
    let settling_observations =
        settlement::inspect_validated_settling_block(settling_block, expected_rollup_id).map_err(
            |error| {
                let failure = actionable_block_inspection_failure(&error, settling_block);
                SettlementPipelineError::BlockInspection(error).with_actionable(failure)
            },
        )?;
    settlement::verify_validated_intermediate_blocks(
        validated_window
            .preceding_blocks()
            .iter()
            .map(AsRef::as_ref),
    )?;

    let bound_effects = settlement::bind_effects_to_execution(
        &verified_state_chain,
        settling_block.transaction_state_checkpoints(),
        &settling_observations,
    )?;

    // Direction-specific gates turn the ordered bindings into the only effect
    // capabilities accepted by exact DA reconstruction.
    let authorized_inbound_effects =
        settlement::authorize_inbound_effects(&bound_effects, expected_rollup_id).map_err(
            |error| {
                let failure = actionable_inbound_failure(&error, &canonical_batch);
                SettlementPipelineError::InboundEffects(error).with_actionable(failure)
            },
        )?;
    let authorized_outbound_effects = settlement::authorize_outbound_effects(
        &bound_effects,
        expected_rollup_id,
        expected_l2_system_address,
    )
    .map_err(|error| {
        let failure = actionable_outbound_failure(&error, settling_block);
        SettlementPipelineError::OutboundEffects(error).with_actionable(failure)
    })?;

    ensure_settlement_active(cancellation)?;

    // Bind posted transactions and effect sidecars to the validated block bytes,
    // including the reconstructed Sync-block transaction sequence.
    let verified_da = settlement::verify_da_payload(
        &canonical_batch,
        blobs,
        validated_window,
        &authorized_outbound_effects,
        &authorized_inbound_effects,
        system_transaction_reconstructor,
        expected_rollup_id.get(),
        l1_context,
    )?;
    let hash = checked_public_input_profile
        .recompute_public_inputs_hash(proof_system_vkey, &verified_da)?;
    Ok(UnreplayedSettlement {
        hash,
        reads: verified_da.into_reads(),
        static_entry_hashes: canonical_batch.static_entry_hashes(),
    })
}

fn actionable_block_inspection_failure(
    error: &settlement::BlockInspectionError,
    block: &validate::ValidatedBlock,
) -> Option<ProveFailure> {
    let settlement::BlockInspectionError::RevertedSystemTransaction { index } = error else {
        return None;
    };
    let (transaction_index, transaction_hash) =
        settlement::paired_outbound_transaction(block, *index)?;
    outbound_failure(transaction_index, transaction_hash)
}

fn actionable_outbound_failure(
    error: &settlement::OutboundEffectError,
    block: &validate::ValidatedBlock,
) -> Option<ProveFailure> {
    let transaction_index = error.poisoned_transaction_index()?;
    let transaction_hash = settlement::transaction_hash_at(block, transaction_index)?;
    outbound_failure(transaction_index, transaction_hash)
}

fn outbound_failure(transaction_index: usize, transaction_hash: B256) -> Option<ProveFailure> {
    Some(ProveFailure {
        actionable_failure: Some(prove_failure::ActionableFailure::Outbound(
            OutboundFailure {
                transaction_index: transaction_index.try_into().ok()?,
                transaction_hash: transaction_hash.as_slice().to_vec(),
            },
        )),
    })
}

fn actionable_inbound_failure(
    error: &settlement::InboundEffectError,
    batch: &settlement::CanonicalPostBatch,
) -> Option<ProveFailure> {
    let entry_index = error.poisoned_entry_index()?;
    let entry_hash = batch.entry_hash_at(entry_index)?;
    Some(ProveFailure {
        actionable_failure: Some(prove_failure::ActionableFailure::Inbound(InboundFailure {
            entry_index: entry_index.try_into().ok()?,
            entry_hash: entry_hash.as_slice().to_vec(),
        })),
    })
}

/// Stop settlement work after its request has been cancelled.
fn ensure_settlement_active(
    cancellation: &CancellationToken,
) -> Result<(), SettlementPipelineError> {
    if cancellation.is_cancelled() {
        Err(SettlementPipelineError::Cancelled)
    } else {
        Ok(())
    }
}
