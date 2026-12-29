//! Shared L2 node configuration. L1 nodes retain their upstream Ethereum/Gnosis types.
//!
//! Component wiring adapted from reth's Ethereum node at the pinned revision:
//! <https://github.com/paradigmxyz/reth/blob/v2.7.0/crates/ethereum/node/src/node.rs>.
//! Engine validation delegates to:
//! <https://github.com/paradigmxyz/reth/blob/v2.7.0/crates/ethereum/node/src/engine.rs>.

use crate::{EezNetworkBuilder, EezPayloadBuilder, EezPoolBuilder, PoolRefusals};
use alloy_rpc_types_engine::{ExecutionData, PayloadAttributes};
use eez_driver::IntervalDataLimit;
use eez_engine::EezEngineTypes;
use eez_evm::EezEvmConfig;
use eez_primitives::{Block, EezPrimitives, EezTxEnvelope};
use reth_chainspec::ChainSpec;
use reth_engine_primitives::{EngineApiValidator, PayloadValidator};
use reth_ethereum_consensus::EthBeaconConsensus;
use reth_ethereum_payload_builder::EthereumExecutionPayloadValidator;
use reth_node_api::{
    AddOnsContext, FullNodeComponents, FullNodeTypes, NodeTypes, PayloadAttributesBuilder,
};
use reth_node_builder::{
    BuilderContext, DebugNode,
    components::{
        BasicPayloadServiceBuilder, ComponentsBuilder, ConsensusBuilder, ExecutorBuilder,
    },
    rpc::PayloadValidatorBuilder,
};
use reth_node_ethereum::EthereumEngineValidator;
use reth_payload_primitives::{
    EngineApiMessageVersion, EngineObjectValidationError, NewPayloadError, PayloadOrAttributes,
};
use reth_primitives_traits::SealedBlock;
use reth_provider::EthStorage;
use std::{future::ready, sync::Arc};

/// The L2 node. Its pool also turns away the cross-chain txs its
/// [`PoolRefusals`] name.
#[derive(Debug, Clone)]
pub struct EezNode {
    refusals: PoolRefusals,
    data_limit: Option<IntervalDataLimit>,
}

impl EezNode {
    /// The node whose pool turns away what `refusals` name.
    #[must_use]
    pub const fn new(refusals: PoolRefusals) -> Self {
        Self {
            refusals,
            data_limit: None,
        }
    }

    /// Keeps the blocks this node builds within `limit`, and turns away the
    /// txs no Sync interval could carry.
    #[must_use]
    pub fn with_data_limit(mut self, limit: IntervalDataLimit) -> Self {
        self.data_limit = Some(limit);
        self
    }
}

impl NodeTypes for EezNode {
    type Primitives = EezPrimitives;
    type ChainSpec = ChainSpec;
    type Storage = EthStorage<EezTxEnvelope>;
    type Payload = EezEngineTypes;
}

impl EezNode {
    pub fn components<N: FullNodeTypes<Types = Self>>(
        &self,
    ) -> ComponentsBuilder<
        N,
        EezPoolBuilder,
        BasicPayloadServiceBuilder<EezPayloadBuilder>,
        EezNetworkBuilder,
        EezExecutorBuilder,
        EezConsensusBuilder,
    > {
        ComponentsBuilder::default()
            .node_types::<N>()
            .pool(EezPoolBuilder::new(
                eez_primitives::SYSTEM_ADDRESS,
                self.refusals.clone(),
                self.data_limit.clone(),
            ))
            .executor(EezExecutorBuilder)
            .payload(BasicPayloadServiceBuilder::new(EezPayloadBuilder {
                data_limit: self.data_limit.clone(),
            }))
            .network(EezNetworkBuilder)
            .consensus(EezConsensusBuilder)
    }
}

impl<N: FullNodeComponents<Types = Self>> DebugNode<N> for EezNode {
    type RpcBlock = alloy_rpc_types_eth::Block<alloy_rpc_types_eth::Transaction<EezTxEnvelope>>;

    fn rpc_to_primitive_block(block: Self::RpcBlock) -> Block {
        block
            .into_consensus()
            .map_transactions(|tx| tx.inner.into_inner())
    }

    fn local_payload_attributes_builder(
        chain_spec: &ChainSpec,
    ) -> impl PayloadAttributesBuilder<PayloadAttributes> {
        reth_engine_local::LocalPayloadAttributesBuilder::new(Arc::new(chain_spec.clone()))
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct EezExecutorBuilder;

impl<N: FullNodeTypes<Types = EezNode>> ExecutorBuilder<N> for EezExecutorBuilder {
    type EVM = EezEvmConfig;

    fn build_evm(self, ctx: &BuilderContext<N>) -> impl Future<Output = eyre::Result<Self::EVM>> {
        // EezEvmFactory has no JIT backend; refuse `--jit` rather than ignore it.
        if ctx.config().jit.enabled {
            return ready(Err(eyre::eyre!(
                "--jit is not supported: the L2 EVM (EezEvmFactory) has no JIT backend"
            )));
        }
        ready(EezEvmConfig::new_l2(ctx.chain_spec()).map_err(Into::into))
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct EezConsensusBuilder;

impl<N: FullNodeTypes<Types = EezNode>> ConsensusBuilder<N> for EezConsensusBuilder {
    type Consensus = Arc<EthBeaconConsensus<ChainSpec>>;

    fn build_consensus(
        self,
        ctx: &BuilderContext<N>,
    ) -> impl Future<Output = eyre::Result<Self::Consensus>> {
        ready(Ok(Arc::new(EthBeaconConsensus::new(ctx.chain_spec()))))
    }
}

#[derive(Debug, Clone)]
pub struct EezEngineValidator {
    payload: EthereumExecutionPayloadValidator<ChainSpec>,
    api: EthereumEngineValidator<ChainSpec>,
}

impl EezEngineValidator {
    pub fn new(chain_spec: Arc<ChainSpec>) -> Self {
        Self {
            payload: EthereumExecutionPayloadValidator::new(chain_spec.clone()),
            api: EthereumEngineValidator::new(chain_spec),
        }
    }
}

impl PayloadValidator<EezEngineTypes> for EezEngineValidator {
    type Block = Block;

    fn convert_payload_to_block(
        &self,
        payload: ExecutionData,
    ) -> Result<SealedBlock<Block>, NewPayloadError> {
        self.payload
            .ensure_well_formed_payload(payload)
            .map_err(Into::into)
    }
}

impl EngineApiValidator<EezEngineTypes> for EezEngineValidator {
    fn validate_version_specific_fields(
        &self,
        version: EngineApiMessageVersion,
        payload: PayloadOrAttributes<'_, ExecutionData, PayloadAttributes>,
    ) -> Result<(), EngineObjectValidationError> {
        <EthereumEngineValidator as EngineApiValidator<EezEngineTypes>>::validate_version_specific_fields(&self.api, version, payload)
    }

    fn ensure_well_formed_attributes(
        &self,
        version: EngineApiMessageVersion,
        attrs: &PayloadAttributes,
    ) -> Result<(), EngineObjectValidationError> {
        <EthereumEngineValidator as EngineApiValidator<EezEngineTypes>>::ensure_well_formed_attributes(&self.api, version, attrs)
    }
}

#[derive(Debug, Default, Clone)]
pub struct EezEngineValidatorBuilder;

impl<N: FullNodeComponents<Types = EezNode>> PayloadValidatorBuilder<N>
    for EezEngineValidatorBuilder
{
    type Validator = EezEngineValidator;

    fn build(
        self,
        ctx: &AddOnsContext<'_, N>,
    ) -> impl Future<Output = eyre::Result<Self::Validator>> {
        ready(Ok(EezEngineValidator::new(ctx.config.chain.clone())))
    }
}

impl<N: FullNodeTypes<Types = Self>> reth_node_builder::Node<N> for EezNode {
    type ComponentsBuilder = ComponentsBuilder<
        N,
        EezPoolBuilder,
        BasicPayloadServiceBuilder<EezPayloadBuilder>,
        EezNetworkBuilder,
        EezExecutorBuilder,
        EezConsensusBuilder,
    >;
    type AddOns = reth_node_builder::rpc::RpcAddOns<
        reth_node_builder::NodeAdapter<N>,
        crate::rpc::EezEthApiBuilder,
        EezEngineValidatorBuilder,
    >;

    fn components_builder(&self) -> Self::ComponentsBuilder {
        self.components()
    }

    fn add_ons(&self) -> Self::AddOns {
        crate::rpc::eez_add_ons()
    }
}
