//! Prover abstraction shared by all composers.
//!
//! A [`Prover`] turns proving context into the `proof` bytes that the
//! matching on-chain `IProofSystem.verify` accepts. The production proof signer
//! takes the calldata + chain context, runs the STF itself, derives the
//! per-rollup hashes, and produces an attestation that commits to them.
//!
//! The EEZ `sol!` ABI binding (structs, `postAndVerifyBatch`, and the
//! `BatchPosted` / `L2ExecutionPerformed` events) lives in `eez-protocol` —
//! the single ABI source the whole workspace shares. This crate is
//! just the prover abstraction.

#![cfg_attr(not(test), warn(unused_crate_dependencies))]

use alloy_primitives::{B256, Bytes};
use alloy_rpc_types_debug::ExecutionWitness;
use async_trait::async_trait;
use eez_protocol::EvmBatch;
use thiserror::Error;

/// Result alias.
pub type ProverResult<T> = Result<T, ProverError>;

/// A transient proving failure for which the complete operation may be retried.
///
/// These variants are the transport-independent form of the Composer profile's
/// retryable gRPC status allowlist. Prover implementations in any process or
/// language map their wire status into this enum before returning through the
/// [`Prover`] trait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RetryableProverError {
    /// The prover or its transport is temporarily unavailable.
    #[error("UNAVAILABLE")]
    Unavailable,
    /// The proving attempt exceeded its deadline.
    #[error("DEADLINE_EXCEEDED")]
    DeadlineExceeded,
    /// The attempt was aborted because its state or snapshot changed.
    #[error("ABORTED")]
    Aborted,
}

/// A proof rejection that identifies one held cross-chain candidate.
///
/// The Composer may remove the identified candidate and rebuild. Other proof
/// failures deliberately remain ordinary backend errors and must not trigger
/// eviction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ActionableProverFailure {
    /// The terminal Sync block contains the poisoned outbound user transaction.
    #[error("outbound transaction {transaction_index} ({transaction_hash})")]
    Outbound {
        /// Zero-based position of the original user transaction in the Sync block.
        transaction_index: usize,
        /// Canonical signed transaction hash, equal to `HeldTx.hash`.
        transaction_hash: B256,
    },
    /// The posted batch contains the poisoned inbound effect entry.
    #[error("inbound entry {entry_index} ({entry_hash})")]
    Inbound {
        /// Zero-based position in `PostBatch.entries`.
        entry_index: usize,
        /// Keccak256 of the canonical `ExecutionEntrySol` ABI encoding.
        entry_hash: B256,
    },
    /// The posted batch contains an L1-to-L2 read that does not replay.
    #[error("inbound read {static_entry_index} ({static_entry_hash})")]
    InboundRead {
        /// Zero-based position in `PostBatch.staticEntries`.
        static_entry_index: usize,
        /// Keccak256 of the canonical `StaticExecutionEntrySol` ABI encoding.
        static_entry_hash: B256,
    },
}

/// Error returned by [`Prover::prove`].
#[derive(Debug, Error)]
pub enum ProverError {
    /// The proving backend (remote daemon, witness source, …) failed.
    #[error("prover backend: {0}")]
    Backend(String),
    /// The prover rejected one attributable cross-chain candidate.
    #[error("actionable prover rejection ({failure}): {message}")]
    Actionable {
        /// Candidate identity the Composer may safely resolve and remove.
        failure: ActionableProverFailure,
        /// Diagnostic detail; callers MUST NOT parse it for classification.
        message: String,
    },
    /// A transient failure that permits retrying the complete proving operation.
    #[error("retryable prover error ({kind}): {message}")]
    Retryable {
        /// Canonical retry classification.
        kind: RetryableProverError,
        /// Diagnostic detail; callers MUST NOT parse it for classification.
        message: String,
    },
}

impl ProverError {
    /// Return the canonical retry classification, if this error is retryable.
    #[must_use]
    pub const fn retryable_kind(&self) -> Option<RetryableProverError> {
        match self {
            Self::Retryable { kind, .. } => Some(*kind),
            Self::Backend(_) | Self::Actionable { .. } => None,
        }
    }

    /// Return an attributable candidate rejection, if present.
    #[must_use]
    pub const fn actionable_failure(&self) -> Option<ActionableProverFailure> {
        match self {
            Self::Actionable { failure, .. } => Some(*failure),
            Self::Backend(_) | Self::Retryable { .. } => None,
        }
    }
}

/// One settling-window block the prover re-executes: its consensus RLP plus
/// the exact (augmented) execution witness that re-execution needs.
#[derive(Debug, Clone)]
pub struct BlockWitness {
    /// L2 block number.
    pub number: u64,
    /// The block hash the composer sealed — the prover cross-checks its own
    /// re-derived hash against this.
    pub hash: B256,
    /// Parent hash — lets the prover chain contiguity across the window.
    pub parent_hash: B256,
    /// Consensus RLP (header + body).
    pub rlp: Bytes,
    /// Minimal execution witness (`state`/`codes`/`keys`/`headers`), augmented
    /// with the removal-closure nodes intermediate per-tx roots need.
    pub witness: ExecutionWitness,
}

/// Immutable identity of a block in the selected settlement ancestry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WitnessBlock {
    /// L2 height.
    pub number: u64,
    /// Sealed block hash.
    pub hash: B256,
    /// Sealed execution predecessor.
    pub parent_hash: B256,
}

impl BlockWitness {
    /// Identity of the block this witness executes.
    pub fn identity(&self) -> WitnessBlock {
        WitnessBlock {
            number: self.number,
            hash: self.hash,
            parent_hash: self.parent_hash,
        }
    }
}

/// One witness shared by all attesters and retries of this candidate.
#[derive(Debug, Clone)]
pub struct PendingWitness {
    /// Identity known before witness generation starts.
    pub block: WitnessBlock,
    ready: tokio::sync::watch::Receiver<Option<std::sync::Arc<BlockWitness>>>,
}

impl PendingWitness {
    /// Create a single producer slot for this exact block.
    pub fn channel(
        block: WitnessBlock,
    ) -> (
        tokio::sync::watch::Sender<Option<std::sync::Arc<BlockWitness>>>,
        Self,
    ) {
        let (sender, ready) = tokio::sync::watch::channel(None);
        (sender, Self { block, ready })
    }

    /// Wait for the selected block, including when another attester already consumed it.
    pub async fn witness(&self) -> ProverResult<std::sync::Arc<BlockWitness>> {
        let mut ready = self.ready.clone();
        let value = ready
            .wait_for(Option::is_some)
            .await
            .map_err(|_| ProverError::Backend("witness preparation stopped".into()))?;
        let witness = value.as_ref().expect("witness is ready");
        if witness.identity() != self.block {
            return Err(ProverError::Backend(
                "prepared witness belongs to a different block".into(),
            ));
        }
        Ok(std::sync::Arc::clone(witness))
    }
}

/// Versioned hashes derived from the local posting sidecar's commitments.
pub type PendingBlobHashes = tokio::sync::watch::Receiver<Option<std::sync::Arc<[B256]>>>;

/// Inputs prepared once for a settlement candidate, shared across quorum members and retries.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowPreparation<'a> {
    /// Ordered blocks currently being prepared. Empty when the context already has its blocks.
    pub witnesses: &'a [PendingWitness],
    /// Available once the Composer has committed the physical blobs to KZG.
    pub blob_hashes: Option<&'a PendingBlobHashes>,
}

/// Exact L1-posted L2 block from which a proving session starts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProvingAnchor {
    pub number: u64,
    pub hash: B256,
    pub state_root: B256,
}

/// Inputs the prover needs to finalize one posted settlement window.
///
/// The complete block list allows session recovery and backfill. The remote
/// prover uses the server's current cursor to skip a
/// matching prefix; otherwise it rewinds and resubmits cached blocks before
/// `Finalize`, without maintaining a second validated history.
#[derive(Debug, Clone, Default)]
pub struct ProvingContext {
    /// The L2 this window settles.
    pub rollup_id: u64,
    /// First block of the window: `posted + 1` (the OD-5 anchor block + 1).
    pub from_block: u64,
    /// Last (settling) block of the window: the Sync height.
    pub to_block: u64,
    /// Execution predecessor of `from_block`, including its execution state root.
    pub anchor: ProvingAnchor,
    /// Registry verification key captured for this request by the Composer.
    /// `None` preserves the prover's single-attester default. This is local
    /// verification metadata, not a field supplied by the remote prover.
    pub verification_key: Option<B256>,
    /// The authoritative postBatch payload (proof carriers filled, `proofs[]`
    /// empty). The prover recomputes the `publicInputsHash` from this.
    pub batch: EvmBatch,
    /// Every window block's RLP + augmented witness, in block order.
    pub blocks: Vec<BlockWitness>,
    /// Intended L1 parent/time for live cross-chain settlement; `None` for a
    /// timeless (0) batch.
    pub l1_context: Option<eez_protocol::l1_context::LiveSettlementContext>,
    /// Physical DA blobs in transaction order.
    pub blobs: Vec<Bytes>,
}

/// Produces the [`BlockWitness`] for a committed L2 block — the seam by which
/// the composer fills [`ProvingContext::blocks`] without owning the reth
/// provider itself. `eez-composer` backs this with the node's provider +
/// `eez_driver::witness`; the composer only calls it.
pub trait ProvingWitnessSource: Send + Sync + std::fmt::Debug {
    /// Build the RLP + augmented witness for block `number`.
    ///
    /// # Errors
    ///
    /// Returns a message if the block is missing or witness generation fails.
    fn block_witness(&self, number: u64) -> Result<BlockWitness, String>;
}

/// Turns proving context into `proof` bytes the matching on-chain
/// `IProofSystem.verify` accepts.
#[async_trait]
pub trait Prover: Send + Sync + std::fmt::Debug {
    /// Validate one newly committed block ahead of a settlement request.
    ///
    /// Implementations without a streaming session transport may leave this as the
    /// default no-op; `prove` remains the final trust boundary.
    async fn prevalidate(
        &self,
        _rollup_id: u64,
        _anchor: ProvingAnchor,
        _block: BlockWitness,
    ) -> ProverResult<()> {
        Ok(())
    }

    /// Prove the candidate using the entire ordered window in `pending`.
    /// Backends without a streaming transport receive a fully populated context.
    async fn prove_preparing(
        &self,
        mut ctx: ProvingContext,
        preparation: WindowPreparation<'_>,
    ) -> ProverResult<Bytes> {
        let pending = preparation.witnesses;
        if pending.is_empty() {
            return self.prove(ctx).await;
        }
        ctx.blocks.clear();
        ctx.blocks.reserve(pending.len());
        for block in pending {
            ctx.blocks.push((*block.witness().await?).clone());
        }
        self.prove(ctx).await
    }

    /// Produce a proof.
    ///
    /// # Errors
    ///
    /// Implementation-defined. A prover may surface transport, execution, or
    /// proof-generation errors.
    async fn prove(&self, ctx: ProvingContext) -> ProverResult<Bytes>;

    /// Registry-membership key for this prover. The per-rollup
    /// `IRollupContract` records this in its vkey map; EEZ reads it
    /// when checking proof-system membership.
    fn vkey(&self) -> B256;
}
