//! Composer umbrella. Owns the per-rollup block-production + batch-
//! submission stack: `HashMap<RollupId, RollupState>` (timing,
//! L2 provider, L1-confirmed cursor per rollup) plus the shared
//! Aggregator + Submitter + Prover + `L1Watcher`.
//!
//! The composer is the "produce + post" half of an eez node. The
//! "follow" half — reth + Deriver — lives outside the umbrella and
//! runs in follower-mode nodes that have no umbrella at all.
//!
//! # Where it fits
//!
//! ```text
//! eez-driver    Sequencer / Scheduler / BlockCommitter primitives.
//!                ↑
//! eez-l1        L1Watcher / L1CanonicalHead / Submitter primitives.
//!                ↑
//! eez-prover    Prover trait + impls.
//!                ↑
//! eez-composer  THIS crate. Composer umbrella + RollupState +
//!               L1-anchored Scheduler. Drives Sequencer per-rollup,
//!               builds + posts batches, hosts the cross-chain
//!               composition logic (S4.7+).
//!                ↑
//! eez-composer  Binary. Wires the complete composer stack at startup.
//! ```
//!
//! # Stage 4 status
//!
//! - S4.2 (this commit): umbrella + L1-anchored Scheduler in place;
//!   `eez-l1::Composer` retires; logic moves here.
//! - S4.7: per-rollup `HeldPool`; cross-chain handlers; `eez-protocol`
//!   inspector integration.
//!
//! See `docs/plans/IMPLEMENTATION.md` §5.4.8 (umbrella architecture) +
//! §5.4.11 (work order).

#![cfg_attr(not(test), warn(unused_crate_dependencies))]

pub mod attestation_quorum;
mod charges;
pub mod composer;
mod disposition;
mod finality_sweep;
pub mod held_pool;
pub mod ingress;
pub mod inspector;
pub mod local;
pub mod optimistic;
pub mod overlay;
mod prover_retry;
pub mod rollup;

#[doc(inline)]
pub use attestation_quorum::{
    AttestationQuorum, DEFAULT_ATTESTATION_GRACE, Prevalidation, QuorumConfigError, QuorumMember,
};
#[doc(inline)]
pub use composer::{
    BatchBudget, Batcher, BlobBytes, BlobPostingConfig, CallBytes, CandidateOutcome, ComposeError,
    Composer, ComposerConfigError, CrossChainExecCtx, L1Posting, LocalComposer, RichSyncBlock,
    SyncDrain, SyncTicket, interval_data_limit,
};
#[doc(inline)]
pub use disposition::{BatchDisposition, BatchTx, TxDisposition};
#[doc(inline)]
pub use finality_sweep::{FinalitySweep, FinalizedMoves, finalized_moves};
#[doc(inline)]
pub use held_pool::{AdmissionError, HeldPool, HeldTx};
#[doc(inline)]
pub use ingress::Direction;
#[doc(inline)]
pub use inspector::{SessionInspector, SessionInspectorFactory};

#[doc(inline)]
pub use local::{
    BuildError, BuiltSyncBlock, FallbackBuilder, GnosisL1Adapter, LocalChainClient,
    LocalComposeClients, build_sync_block,
};
pub use optimistic::OptimisticallyIncluded;
#[doc(inline)]
pub use overlay::{
    OverlayChannel, OverlayChannelHandle, OverlayError, apply_overlay_writes, new_overlay_channel,
};
#[doc(inline)]
pub use rollup::{RollupConfig, RollupPool, RollupState};
