//! The blocks the Sequencer commits without composing them itself.
//!
//! The Sequencer asks a [`BlockBuilder`] for every Live, Future and plain Sync
//! block, through [`BlockBuilder::build_locally`] for the blocks of a
//! catch-up, then commits the result itself: parent check under the reconcile
//! lock, import, adopt. [`LocalBlockBuilder`] builds through the shared
//! committer's `Build` command, on the attributes [`EthAttributesBuilder`]
//! sets.

use core::fmt;
use std::{sync::Arc, time::Duration};

use alloy_consensus::Header;
use alloy_eips::eip4895::Withdrawals;
use alloy_primitives::Address;
use async_trait::async_trait;
use reth_chainspec::{EthChainSpec, EthereumHardforks};
use reth_ethereum_engine_primitives::EthPayloadAttributes;
use reth_payload_primitives::{BuiltPayload, PayloadTypes};
use reth_primitives_traits::{AlloyBlockHeader, NodePrimitives, SealedHeader};

use crate::block_committer::{BlockCommitterHandle, BuiltBlock};
use crate::error::DriverResult;
use crate::header_rule::next_block_attributes;
use eez_timing::SlotKind;

/// A builder that asks other processes for a block does not ask with less
/// than this: too short to be worth a ticket, as a composer that has yet to
/// adopt the parent could only answer that it is not ready.
pub const MIN_TICKET_TIME: Duration = Duration::from_millis(100);

/// Builds the Live, Future and plain Sync blocks the Sequencer commits.
#[async_trait]
pub trait BlockBuilder<T: PayloadTypes>: Send + Sync + 'static {
    /// Builds the `kind` block that is a child of `parent` at `timestamp`.
    /// The head does not move; an implementation may import the block it
    /// returns. `within`, when set, is the most time the builder may wait for
    /// the block from others, which may be less than it would otherwise wait;
    /// a block it builds itself, the import of a block it takes and the
    /// commit come on top.
    ///
    /// # Errors
    ///
    /// - [`DriverError::StaleParent`](crate::DriverError::StaleParent) when
    ///   `parent` is no longer the head the builder builds on.
    /// - [`DriverError::ComposerUnavailable`](crate::DriverError::ComposerUnavailable)
    ///   when the composer that builds it gave no usable block.
    /// - Any other build failure.
    async fn build(
        &self,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
        within: Option<Duration>,
    ) -> DriverResult<BuiltBlock<T>>;

    /// Builds the block in this process, asking no other process: the `kind`
    /// child of `parent` at `timestamp`. The default is [`Self::build`] with
    /// no time limit, which is that for a builder that asks no other process.
    ///
    /// # Errors
    ///
    /// As [`Self::build`].
    async fn build_locally(
        &self,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
    ) -> DriverResult<BuiltBlock<T>> {
        self.build(kind, parent, timestamp, None).await
    }
}

/// Builds [`EthPayloadAttributes`] for the next block from
/// [`next_block_attributes`], at the caller's timestamp clamped to above the
/// parent's.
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
        let rule = next_block_attributes(
            self.chain_spec.as_ref(),
            timestamp,
            self.suggested_fee_recipient,
        );
        EthPayloadAttributes {
            timestamp: rule.timestamp,
            prev_randao: rule.prev_randao,
            suggested_fee_recipient: rule.suggested_fee_recipient,
            withdrawals: rule.withdrawals.map(Withdrawals::into_inner),
            parent_beacon_block_root: rule.parent_beacon_block_root,
            slot_number: rule.slot_number,
            target_gas_limit: None,
        }
    }
}

/// [`BlockBuilder`] on the shared committer: reth's payload service builds
/// each block on the committer's head, whatever its kind.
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
    /// Ignores `within`: a local build takes milliseconds.
    async fn build(
        &self,
        _kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
        _within: Option<Duration>,
    ) -> DriverResult<BuiltBlock<T>> {
        let attrs = self.attributes.build(&parent, timestamp);
        self.committer.build(parent.hash(), attrs).await
    }
}
