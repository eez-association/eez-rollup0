//! [`EezPayloadBuilder`] — drop-in replacement for
//! [`reth_node_ethereum::EthereumPayloadBuilder`] whose blocks take their
//! attributes, beyond the timestamp and the fee recipient the payload
//! attributes give, from [`eez_driver::next_block_attributes`], as every other
//! builder and the Deriver do, never from reth's `--builder.gaslimit` /
//! `--builder.extradata` CLI flags.
//!
//! Adapted from reth's `EthereumPayloadBuilder` at the pinned revision:
//! <https://github.com/paradigmxyz/reth/blob/v2.11.0/crates/ethereum/node/src/payload.rs>.

use eez_driver::IntervalDataLimit;
use eez_engine::EezBuiltPayload;
use eez_primitives::EezPrimitives;
use reth_ethereum_engine_primitives::EthPayloadAttributes;
use reth_evm::{ConfigureEvm, NextBlockEnvAttributes};
use reth_node_api::{FullNodeTypes, NodeTypes, PrimitivesTy, TxTy};
use reth_node_builder::{BuilderContext, PayloadTypes, components::PayloadBuilderBuilder};
use reth_transaction_pool::{PoolTransaction, TransactionPool};

/// Marker type — mirrors `EthereumPayloadBuilder` with the header rule.
#[derive(Clone, Default, Debug)]
#[non_exhaustive]
pub struct EezPayloadBuilder {
    /// The data its blocks may add to their Sync interval, if limited.
    pub data_limit: Option<IntervalDataLimit>,
}

impl<Types, Node, Pool, Evm> PayloadBuilderBuilder<Node, Pool, Evm> for EezPayloadBuilder
where
    Types: NodeTypes<ChainSpec: reth_chainspec::EthereumHardforks, Primitives = EezPrimitives>,
    Node: FullNodeTypes<Types = Types>,
    Pool: TransactionPool<Transaction: PoolTransaction<Consensus = TxTy<Node::Types>>>
        + Unpin
        + 'static,
    Evm: ConfigureEvm<Primitives = PrimitivesTy<Types>, NextBlockEnvCtx = NextBlockEnvAttributes>
        + 'static,
    Types::Payload:
        PayloadTypes<BuiltPayload = EezBuiltPayload, PayloadAttributes = EthPayloadAttributes>,
{
    type PayloadBuilder = crate::payload_builder::NativePayloadBuilder<Pool, Node::Provider, Evm>;

    fn build_payload_builder(
        self,
        ctx: &BuilderContext<Node>,
        pool: Pool,
        evm_config: Evm,
    ) -> impl Future<Output = eyre::Result<Self::PayloadBuilder>> {
        std::future::ready(Ok(crate::payload_builder::NativePayloadBuilder::new(
            ctx.provider().clone(),
            pool,
            evm_config,
            self.data_limit,
        )))
    }
}
