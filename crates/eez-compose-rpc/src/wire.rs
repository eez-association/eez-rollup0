//! The composition side's messages as `compose.v1` carries them: the Sync
//! ticket's slot, the rich Sync block, the outcome and dispose frames.

use alloy_eips::BlockNumHash;
use alloy_primitives::{Bytes, TxHash};
use alloy_sol_types::SolValue;
use eez_composer::local::SyncCandidates;
use eez_composer::{
    BatchBudget, BatchDisposition, BatchTx, BlobBytes, CallBytes, CandidateOutcome, Direction,
    RichSyncBlock, TxDisposition,
};
use eez_control_rpc::compose::v1::{
    self as wire, batch_budget, bundle_target, outcome::Kind as OutcomeKind,
};
use eez_control_rpc::presence::{WireError, address, hash, required};
use eez_driver::L1BlockRef;
use eez_engine::EezEngineTypes;
use eez_l1::BundleTarget;
use eez_protocol::abi::ExecutionEntrySol;
use eez_protocol::l1_context::LiveSettlementContext;
use eez_protocol::{Composition, EvmBatch, RollupId, SourceComposition, TargetComposition};
use reth_payload_primitives::PayloadTypes;
use reth_primitives_traits::RecoveredBlock;

/// A message `compose.v1` carries.
pub(crate) trait Wire: Sized {
    /// Its `compose.v1` message.
    type Message;

    fn to_wire(&self) -> Self::Message;

    /// # Errors
    ///
    /// A field is absent or malformed.
    fn from_wire(message: &Self::Message) -> Result<Self, WireError>;
}

/// What a Sync block with cross-chain effects is composed against, beyond the
/// common ticket fields: `compose.v1`'s `SyncTicket`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RichSyncTerms {
    /// The L1 block the bundle is built on.
    pub l1_parent: L1BlockRef,
    /// The L1 block the bundle targets.
    pub target: BundleTarget,
    /// The limits the drain charges against.
    pub budget: BatchBudget,
    /// The L1-confirmed L2 height the slot read.
    pub cursor: u64,
}

/// What became of a Sync ticket's answer, as an outcome frame names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TicketOutcome {
    pub ticket_id: u64,
    /// The block the answer carried.
    pub block: BlockNumHash,
    pub charge: OutcomeCharge,
}

/// The [`CandidateOutcome`]s an outcome frame carries: those of a rich Sync
/// block the sequencer took and did not stage, each a charge on the txs built
/// into it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutcomeCharge {
    /// [`CandidateOutcome::BlockRefused`].
    BlockRefused,
    /// [`CandidateOutcome::ProverFailed`].
    ProverFailed { charge_attempt: bool },
    /// [`CandidateOutcome::Rejected`], without the budget, which stays with
    /// the sequencer.
    Rejected { culprit: Option<TxHash> },
}

impl OutcomeCharge {
    /// The charge `outcome` makes; `None` for `Staged` and `NotPosted`, which
    /// no frame carries.
    pub(crate) fn of(outcome: &CandidateOutcome) -> Option<Self> {
        match outcome {
            CandidateOutcome::Staged { .. } | CandidateOutcome::NotPosted => None,
            CandidateOutcome::BlockRefused => Some(Self::BlockRefused),
            CandidateOutcome::ProverFailed { charge_attempt } => Some(Self::ProverFailed {
                charge_attempt: *charge_attempt,
            }),
            CandidateOutcome::Rejected { culprit, .. } => {
                Some(Self::Rejected { culprit: *culprit })
            }
        }
    }

    /// The outcome the composition carries out; a rejection with
    /// [`NO_BUDGET`], since a composer process never recomposes.
    pub(crate) const fn into_outcome(self) -> CandidateOutcome {
        match self {
            Self::BlockRefused => CandidateOutcome::BlockRefused,
            Self::ProverFailed { charge_attempt } => {
                CandidateOutcome::ProverFailed { charge_attempt }
            }
            Self::Rejected { culprit } => CandidateOutcome::Rejected {
                culprit,
                budget: NO_BUDGET,
            },
        }
    }
}

/// The budget of a rejection read from an outcome frame, which carries none.
pub(crate) const NO_BUDGET: BatchBudget = BatchBudget {
    max_user_txs: 0,
    max_gas: 0,
    attesters: 0,
    blob: Ok(None),
    call: CallBytes { used: 0, floor: 0 },
};

/// The outcome's kind, for the logs.
pub(crate) const fn outcome_name(outcome: &CandidateOutcome) -> &'static str {
    match outcome {
        CandidateOutcome::Staged { .. } => "staged",
        CandidateOutcome::NotPosted => "not_posted",
        CandidateOutcome::BlockRefused => "block_refused",
        CandidateOutcome::ProverFailed { .. } => "prover_failed",
        CandidateOutcome::Rejected { culprit: None, .. } => "rejected",
        CandidateOutcome::Rejected {
            culprit: Some(_), ..
        } => "rejected_with_culprit",
    }
}

/// A required sub-message.
fn present<'a, T>(value: Option<&'a T>, field: &'static str) -> Result<&'a T, WireError> {
    value.ok_or(WireError::Missing(field))
}

/// A required count.
fn count(value: Option<u64>, field: &'static str) -> Result<usize, WireError> {
    usize::try_from(required(value, field)?).map_err(|e| invalid(field, e))
}

fn invalid(field: &'static str, reason: impl ToString) -> WireError {
    WireError::Invalid {
        field,
        reason: reason.to_string(),
    }
}

/// A required ABI-encoded value.
fn abi<T: SolValue + From<<T::SolType as alloy_sol_types::SolType>::RustType>>(
    bytes: &[u8],
    field: &'static str,
) -> Result<T, WireError> {
    if bytes.is_empty() {
        return Err(WireError::Missing(field));
    }
    T::abi_decode(bytes).map_err(|e| invalid(field, e))
}

fn u64_of(value: usize) -> u64 {
    value as u64
}

impl Wire for L1BlockRef {
    type Message = wire::L1BlockRef;

    fn to_wire(&self) -> wire::L1BlockRef {
        wire::L1BlockRef {
            number: Some(self.number),
            hash: self.hash.to_vec(),
            timestamp: Some(self.timestamp),
        }
    }

    fn from_wire(message: &wire::L1BlockRef) -> Result<Self, WireError> {
        Ok(Self {
            number: required(message.number, "l1_parent.number")?,
            hash: hash(&message.hash, "l1_parent.hash")?,
            timestamp: required(message.timestamp, "l1_parent.timestamp")?,
        })
    }
}

impl Wire for BundleTarget {
    type Message = wire::BundleTarget;

    fn to_wire(&self) -> wire::BundleTarget {
        let kind = match *self {
            Self::NextBlock => bundle_target::Kind::NextBlock(wire::Unit {}),
            Self::ExactBlock { block } => bundle_target::Kind::ExactBlock(block),
            Self::Exact { block, timestamp } => bundle_target::Kind::Exact(wire::ExactTarget {
                block: Some(block),
                timestamp: Some(timestamp),
            }),
        };
        wire::BundleTarget { kind: Some(kind) }
    }

    fn from_wire(message: &wire::BundleTarget) -> Result<Self, WireError> {
        Ok(
            match message.kind.as_ref().ok_or(WireError::Missing("target"))? {
                bundle_target::Kind::NextBlock(_) => Self::NextBlock,
                bundle_target::Kind::ExactBlock(block) => Self::ExactBlock { block: *block },
                bundle_target::Kind::Exact(exact) => Self::Exact {
                    block: required(exact.block, "target.block")?,
                    timestamp: required(exact.timestamp, "target.timestamp")?,
                },
            },
        )
    }
}

impl Wire for BatchBudget {
    type Message = wire::BatchBudget;

    fn to_wire(&self) -> wire::BatchBudget {
        let blob = match &self.blob {
            Ok(None) => batch_budget::Blob::Calldata(wire::Unit {}),
            Ok(Some(bytes)) => batch_budget::Blob::BlobBytes(wire::BlobBytes {
                limit: Some(u64_of(bytes.limit)),
                used: Some(u64_of(bytes.used)),
                floor: Some(u64_of(bytes.floor)),
            }),
            Err(error) => batch_budget::Blob::BlobUnsized(error.clone()),
        };
        wire::BatchBudget {
            max_user_txs: Some(u64_of(self.max_user_txs)),
            max_gas: Some(self.max_gas),
            attesters: Some(self.attesters),
            blob: Some(blob),
            call: Some(wire::CallBytes {
                used: Some(u64_of(self.call.used)),
                floor: Some(u64_of(self.call.floor)),
            }),
        }
    }

    fn from_wire(message: &wire::BatchBudget) -> Result<Self, WireError> {
        let blob = match message
            .blob
            .as_ref()
            .ok_or(WireError::Missing("budget.blob"))?
        {
            batch_budget::Blob::Calldata(_) => Ok(None),
            batch_budget::Blob::BlobBytes(bytes) => Ok(Some(BlobBytes {
                limit: count(bytes.limit, "budget.blob.limit")?,
                used: count(bytes.used, "budget.blob.used")?,
                floor: count(bytes.floor, "budget.blob.floor")?,
            })),
            batch_budget::Blob::BlobUnsized(error) => Err(error.clone()),
        };
        let call = present(message.call.as_ref(), "budget.call")?;
        Ok(Self {
            max_user_txs: count(message.max_user_txs, "budget.max_user_txs")?,
            max_gas: required(message.max_gas, "budget.max_gas")?,
            attesters: required(message.attesters, "budget.attesters")?,
            blob,
            call: CallBytes {
                used: count(call.used, "budget.call.used")?,
                floor: count(call.floor, "budget.call.floor")?,
            },
        })
    }
}

impl Wire for RichSyncTerms {
    type Message = wire::SyncTicket;

    fn to_wire(&self) -> wire::SyncTicket {
        wire::SyncTicket {
            l1_parent: Some(self.l1_parent.to_wire()),
            target: Some(self.target.to_wire()),
            budget: Some(self.budget.to_wire()),
            cursor: Some(self.cursor),
        }
    }

    fn from_wire(message: &wire::SyncTicket) -> Result<Self, WireError> {
        Ok(Self {
            l1_parent: L1BlockRef::from_wire(present(message.l1_parent.as_ref(), "l1_parent")?)?,
            target: BundleTarget::from_wire(present(message.target.as_ref(), "target")?)?,
            budget: BatchBudget::from_wire(present(message.budget.as_ref(), "budget")?)?,
            cursor: required(message.cursor, "cursor")?,
        })
    }
}

impl Wire for Direction {
    type Message = i32;

    fn to_wire(&self) -> i32 {
        match self {
            Self::Inbound => wire::Direction::Inbound,
            Self::Outbound => wire::Direction::Outbound,
        }
        .into()
    }

    fn from_wire(message: &i32) -> Result<Self, WireError> {
        match wire::Direction::try_from(*message) {
            Ok(wire::Direction::Inbound) => Ok(Self::Inbound),
            Ok(wire::Direction::Outbound) => Ok(Self::Outbound),
            Ok(wire::Direction::Unspecified) => Err(WireError::Missing("direction")),
            Err(e) => Err(invalid("direction", e)),
        }
    }
}

impl Wire for BatchTx {
    type Message = wire::BatchTx;

    fn to_wire(&self) -> wire::BatchTx {
        wire::BatchTx {
            hash: self.hash.to_vec(),
            sender: self.sender.to_vec(),
            direction: self.direction.to_wire(),
            nonce: Some(self.nonce),
        }
    }

    fn from_wire(message: &wire::BatchTx) -> Result<Self, WireError> {
        Ok(Self {
            hash: hash(&message.hash, "tx.hash")?,
            sender: address(&message.sender, "tx.sender")?,
            direction: Direction::from_wire(&message.direction)?,
            nonce: required(message.nonce, "tx.nonce")?,
        })
    }
}

/// An inbound tx's composition with its held tx's hash.
impl Wire for (Composition, TxHash) {
    type Message = wire::Composition;

    fn to_wire(&self) -> wire::Composition {
        let (composition, held_tx) = self;
        wire::Composition {
            source_rollup: Some(composition.source.rollup_id.0),
            source_batch: composition.source.batch.abi_encode(),
            targets: composition
                .targets
                .iter()
                .map(|target| wire::TargetBatch {
                    rollup_id: Some(target.rollup_id.0),
                    batch: target.batch.abi_encode(),
                })
                .collect(),
            held_tx: held_tx.to_vec(),
        }
    }

    fn from_wire(message: &wire::Composition) -> Result<Self, WireError> {
        let targets = message
            .targets
            .iter()
            .map(|target| {
                Ok(TargetComposition {
                    rollup_id: RollupId(required(target.rollup_id, "target.rollup_id")?),
                    batch: abi::<EvmBatch>(&target.batch, "target.batch")?,
                })
            })
            .collect::<Result<_, WireError>>()?;
        let composition = Composition {
            source: SourceComposition {
                rollup_id: RollupId(required(message.source_rollup, "source_rollup")?),
                batch: abi::<EvmBatch>(&message.source_batch, "source_batch")?,
            },
            targets,
        };
        Ok((composition, hash(&message.held_tx, "held_tx")?))
    }
}

impl Wire for LiveSettlementContext {
    type Message = wire::SettlementContext;

    fn to_wire(&self) -> wire::SettlementContext {
        wire::SettlementContext {
            parent_hash: self.parent_hash.to_vec(),
            timestamp: Some(self.timestamp),
        }
    }

    fn from_wire(message: &wire::SettlementContext) -> Result<Self, WireError> {
        Ok(Self {
            parent_hash: hash(&message.parent_hash, "l1_context.parent_hash")?,
            timestamp: required(message.timestamp, "l1_context.timestamp")?,
        })
    }
}

/// A rich Sync block, as the composer answers a Sync ticket with it. The
/// drain's counts stay with the composer: one read from the wire has none.
impl Wire for RichSyncBlock {
    type Message = wire::RichSyncBlock;

    fn to_wire(&self) -> wire::RichSyncBlock {
        let rich = self;
        wire::RichSyncBlock {
            block: alloy_rlp::encode(rich.block.clone_sealed_block().into_block()),
            anchor: rich.candidates.anchor.to_vec(),
            per_effect: rich
                .candidates
                .per_effect
                .iter()
                .map(|hash| hash.to_vec())
                .collect(),
            compositions: rich.compositions.iter().map(Wire::to_wire).collect(),
            outbound_entries: rich
                .outbound_entries
                .iter()
                .map(SolValue::abi_encode)
                .collect(),
            outbound_user_txs: rich
                .outbound_user_txs
                .iter()
                .map(|tx| tx.to_vec())
                .collect(),
            outbound_target_gas: Some(rich.outbound_target_gas),
            inbound_l1_txs: rich.inbound_l1_txs.iter().map(|tx| tx.to_vec()).collect(),
            l1_context: Some(rich.l1_context.to_wire()),
            txs: rich.txs.iter().map(Wire::to_wire).collect(),
        }
    }

    /// Decodes the block strictly and recovers its senders here; nothing else
    /// about it is checked.
    fn from_wire(message: &wire::RichSyncBlock) -> Result<Self, WireError> {
        let sealed = eez_seq_sig::decode_block(&message.block).map_err(|e| invalid("block", e))?;
        let block = RecoveredBlock::try_recover_sealed(sealed).map_err(|e| invalid("block", e))?;
        let payload = EezEngineTypes::block_to_payload(block.clone_sealed_block(), None);
        let per_effect = message
            .per_effect
            .iter()
            .map(|bytes| hash(bytes, "per_effect"))
            .collect::<Result<_, _>>()?;
        let rich = RichSyncBlock {
            payload,
            header: block.clone_sealed_header(),
            block,
            candidates: SyncCandidates {
                anchor: hash(&message.anchor, "anchor")?,
                per_effect,
            },
            compositions: message
                .compositions
                .iter()
                .map(Wire::from_wire)
                .collect::<Result<_, _>>()?,
            outbound_entries: message
                .outbound_entries
                .iter()
                .map(|bytes| abi::<Vec<ExecutionEntrySol>>(bytes, "outbound_entries"))
                .collect::<Result<_, _>>()?,
            outbound_user_txs: message
                .outbound_user_txs
                .iter()
                .map(|tx| Bytes::copy_from_slice(tx))
                .collect(),
            outbound_target_gas: required(message.outbound_target_gas, "outbound_target_gas")?,
            inbound_l1_txs: message
                .inbound_l1_txs
                .iter()
                .map(|tx| Bytes::copy_from_slice(tx))
                .collect(),
            l1_context: LiveSettlementContext::from_wire(present(
                message.l1_context.as_ref(),
                "l1_context",
            )?)?,
            txs: message
                .txs
                .iter()
                .map(Wire::from_wire)
                .collect::<Result<_, _>>()?,
            evicted_poison: 0,
        };
        Ok(rich)
    }
}

impl Wire for TicketOutcome {
    type Message = wire::Outcome;

    fn to_wire(&self) -> wire::Outcome {
        let kind = match &self.charge {
            OutcomeCharge::BlockRefused => OutcomeKind::BlockRefused(wire::Unit {}),
            OutcomeCharge::ProverFailed { charge_attempt } => {
                OutcomeKind::ProverFailed(wire::ProverFailed {
                    charge_attempt: Some(*charge_attempt),
                })
            }
            OutcomeCharge::Rejected { culprit } => OutcomeKind::Rejected(wire::Rejected {
                culprit: culprit.map(|hash| hash.to_vec()).unwrap_or_default(),
            }),
        };
        wire::Outcome {
            ticket_id: Some(self.ticket_id),
            block: Some(self.block.to_wire()),
            kind: Some(kind),
        }
    }

    fn from_wire(message: &wire::Outcome) -> Result<Self, WireError> {
        let charge = match message.kind.as_ref().ok_or(WireError::Missing("kind"))? {
            OutcomeKind::BlockRefused(_) => OutcomeCharge::BlockRefused,
            OutcomeKind::ProverFailed(failed) => OutcomeCharge::ProverFailed {
                charge_attempt: required(failed.charge_attempt, "charge_attempt")?,
            },
            OutcomeKind::Rejected(rejected) => OutcomeCharge::Rejected {
                culprit: (!rejected.culprit.is_empty())
                    .then(|| hash(&rejected.culprit, "culprit"))
                    .transpose()?,
            },
        };
        let block = BlockNumHash::from_wire(present(message.block.as_ref(), "block")?)?;
        Ok(Self {
            ticket_id: required(message.ticket_id, "ticket_id")?,
            block,
            charge,
        })
    }
}

impl Wire for TxDisposition {
    type Message = i32;

    fn to_wire(&self) -> i32 {
        match self {
            Self::Charge => wire::TxDisposition::Charge,
            Self::Exclude => wire::TxDisposition::Exclude,
        }
        .into()
    }

    fn from_wire(message: &i32) -> Result<Self, WireError> {
        match wire::TxDisposition::try_from(*message) {
            Ok(wire::TxDisposition::Charge) => Ok(Self::Charge),
            Ok(wire::TxDisposition::Exclude) => Ok(Self::Exclude),
            Ok(wire::TxDisposition::Unspecified) => Err(WireError::Missing("disposition")),
            Err(e) => Err(invalid("disposition", e)),
        }
    }
}

impl Wire for BlockNumHash {
    type Message = wire::BlockRef;

    fn to_wire(&self) -> wire::BlockRef {
        wire::BlockRef {
            number: Some(self.number),
            hash: self.hash.to_vec(),
        }
    }

    fn from_wire(message: &wire::BlockRef) -> Result<Self, WireError> {
        Ok(Self::new(
            required(message.number, "block.number")?,
            hash(&message.hash, "block.hash")?,
        ))
    }
}

impl Wire for BatchDisposition {
    type Message = wire::BatchDisposition;

    fn to_wire(&self) -> wire::BatchDisposition {
        wire::BatchDisposition {
            batch_id: self.batch_id.to_vec(),
            block: Some(self.block.to_wire()),
            txs: self
                .txs
                .iter()
                .map(|(hash, disposition)| wire::DisposedTx {
                    hash: hash.to_vec(),
                    disposition: disposition.to_wire(),
                })
                .collect(),
        }
    }

    fn from_wire(message: &wire::BatchDisposition) -> Result<Self, WireError> {
        Ok(Self {
            batch_id: hash(&message.batch_id, "batch_id")?,
            block: BlockNumHash::from_wire(present(message.block.as_ref(), "block")?)?,
            txs: message
                .txs
                .iter()
                .map(|tx| {
                    Ok((
                        hash(&tx.hash, "tx.hash")?,
                        TxDisposition::from_wire(&tx.disposition)?,
                    ))
                })
                .collect::<Result<_, WireError>>()?,
        })
    }
}

/// Recovery's charges on one rollup's held txs, in one frame.
impl Wire for Vec<BatchDisposition> {
    type Message = wire::Dispose;

    fn to_wire(&self) -> wire::Dispose {
        wire::Dispose {
            dispositions: self.iter().map(Wire::to_wire).collect(),
        }
    }

    fn from_wire(message: &wire::Dispose) -> Result<Self, WireError> {
        message.dispositions.iter().map(Wire::from_wire).collect()
    }
}
