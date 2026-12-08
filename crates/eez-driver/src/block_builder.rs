//! The blocks the Sequencer commits without composing them itself.
//!
//! The Sequencer asks a [`BlockBuilder`] for every Live, Future and plain Sync
//! block, then commits the result itself: parent check under the reconcile
//! lock, import, adopt. [`LocalBlockBuilder`] builds through the shared
//! committer's `Build` command, on the attributes [`EthAttributesBuilder`]
//! sets.

use core::fmt;
use std::sync::Arc;

use alloy_consensus::Header;
use alloy_primitives::{Address, B256};
use async_trait::async_trait;
use reth_chainspec::{EthChainSpec, EthereumHardforks};
use reth_ethereum_engine_primitives::EthPayloadAttributes;
use reth_payload_primitives::{BuiltPayload, PayloadTypes};
use reth_primitives_traits::{AlloyBlockHeader, NodePrimitives, SealedHeader};

use crate::block_committer::{BlockCommitterHandle, BuiltBlock};
use crate::error::DriverResult;

/// Builds the Live, Future and plain Sync blocks the Sequencer commits.
#[async_trait]
pub trait BlockBuilder<T: PayloadTypes>: Send + Sync + 'static {
    /// Builds a child of `parent` at `timestamp`. Imports and adopts nothing.
    ///
    /// # Errors
    ///
    /// [`DriverError::StaleParent`](crate::DriverError::StaleParent) when
    /// `parent` is no longer the head the builder builds on; otherwise any
    /// build failure.
    async fn build(
        &self,
        parent: SealedHeader<Header>,
        timestamp: u64,
    ) -> DriverResult<BuiltBlock<T>>;
}

/// Builds [`EthPayloadAttributes`] for the next block.
///
/// Stage 1 produces minimal valid attributes: a strictly-increasing timestamp
/// honoring the caller's target, a placeholder `prev_randao`, a
/// caller-configured `suggested_fee_recipient`, and the post-Shanghai /
/// post-Cancun fields filled in based on the chainspec.
///
/// Stage 3 will replace the placeholder `prev_randao` with an L1-derived
/// value per the protocol spec (§13.14). Stage 4 will add a hook for
/// composer-supplied system transactions.
#[derive(Debug, Clone)]
pub struct EthAttributesBuilder<ChainSpec> {
    chain_spec: Arc<ChainSpec>,
    suggested_fee_recipient: Address,
}

impl<ChainSpec> EthAttributesBuilder<ChainSpec> {
    /// Creates a builder using the given chainspec and a zero fee recipient.
    #[must_use]
    pub const fn new(chain_spec: Arc<ChainSpec>) -> Self {
        Self {
            chain_spec,
            suggested_fee_recipient: Address::ZERO,
        }
    }

    /// Configures the `suggested_fee_recipient` field on built attributes.
    #[must_use]
    pub const fn with_fee_recipient(mut self, recipient: Address) -> Self {
        self.suggested_fee_recipient = recipient;
        self
    }
}

impl<ChainSpec> EthAttributesBuilder<ChainSpec>
where
    ChainSpec: EthChainSpec + EthereumHardforks + Send + Sync + 'static,
{
    /// Builds attributes for the block following `parent` with timestamp
    /// `target_timestamp` (clamped upward to preserve strict monotonicity).
    #[must_use]
    pub fn build(
        &self,
        parent: &SealedHeader<ChainSpec::Header>,
        target_timestamp: u64,
    ) -> EthPayloadAttributes {
        let timestamp = core::cmp::max(parent.timestamp().saturating_add(1), target_timestamp);
        EthPayloadAttributes {
            timestamp,
            // TODO(stage 3): derive from L1 per spec §13.14. Zeroed for
            // stage 1 — no security depends on prev_randao yet.
            prev_randao: B256::ZERO,
            suggested_fee_recipient: self.suggested_fee_recipient,
            withdrawals: self
                .chain_spec
                .is_shanghai_active_at_timestamp(timestamp)
                .then(Default::default),
            parent_beacon_block_root: self
                .chain_spec
                .is_cancun_active_at_timestamp(timestamp)
                .then_some(B256::ZERO),
            // Amsterdam-fork additions; not active for stage-1 dev chains.
            slot_number: None,
            target_gas_limit: None,
        }
    }
}

/// [`BlockBuilder`] on the shared committer: reth's payload service builds
/// each block on the committer's head.
pub struct LocalBlockBuilder<T: PayloadTypes, ChainSpec> {
    attributes: EthAttributesBuilder<ChainSpec>,
    committer: BlockCommitterHandle<T>,
}

impl<T: PayloadTypes, ChainSpec> LocalBlockBuilder<T, ChainSpec> {
    /// Builds with `attributes` through `committer`.
    #[must_use]
    pub const fn new(
        attributes: EthAttributesBuilder<ChainSpec>,
        committer: BlockCommitterHandle<T>,
    ) -> Self {
        Self {
            attributes,
            committer,
        }
    }
}

impl<T: PayloadTypes, ChainSpec> fmt::Debug for LocalBlockBuilder<T, ChainSpec> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalBlockBuilder")
            .field("committer", &self.committer)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<T, ChainSpec> BlockBuilder<T> for LocalBlockBuilder<T, ChainSpec>
where
    T: PayloadTypes<PayloadAttributes = EthPayloadAttributes> + Send + Sync + 'static,
    <T::BuiltPayload as BuiltPayload>::Primitives:
        NodePrimitives<BlockHeader = Header> + Send + Sync + 'static,
    ChainSpec: EthChainSpec<Header = Header> + EthereumHardforks + Send + Sync + 'static,
{
    async fn build(
        &self,
        parent: SealedHeader<Header>,
        timestamp: u64,
    ) -> DriverResult<BuiltBlock<T>> {
        let attrs = self.attributes.build(&parent, timestamp);
        self.committer.build(parent.hash(), attrs).await
    }
}
