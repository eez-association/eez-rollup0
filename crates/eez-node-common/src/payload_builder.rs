//! Payload construction adapted from reth-ethereum-payload-builder at v2.11.0
//! (MIT/Apache-2.0). The pinned upstream builder fixes Ethereum primitives; this
//! adapter uses EEZ types and excludes blob transactions from L2 payloads.
//!
//! Upstream source at the pinned revision:
//! <https://github.com/paradigmxyz/reth/blob/v2.11.0/crates/ethereum/payload/src/lib.rs>.

use alloy_consensus::{Transaction, transaction::TxHashRef};
use alloy_primitives::U256;
use alloy_rlp::Encodable;
use alloy_rpc_types_engine::PayloadAttributes as EthPayloadAttributes;
use eez_driver::{GnosisFork, Parent, next_block_attributes};
use eez_engine::EezBuiltPayload;
use eez_evm::EezEvmConfig;
use eez_primitives::{EezPrimitives, EezTxEnvelope};
use reth_basic_payload_builder::{
    BuildArguments, BuildOutcome, MissingPayloadBehaviour, PayloadBuilder, PayloadConfig,
    is_better_payload,
};
use reth_chainspec::{ChainSpecProvider, EthChainSpec, EthereumHardforks};
use reth_consensus_common::validation::MAX_RLP_BLOCK_SIZE;
use reth_errors::ConsensusError;
use reth_evm::{
    ConfigureEvm, EvmEnv as _, NextBlockEnvAttributes, OnStateHook as _,
    database::StateProviderDatabase,
    execute::{
        BlockBuilder, BlockBuilderOutcome, BlockExecutionError, BlockExecutor as _,
        BlockValidationError,
    },
};
use reth_execution_cache::{CachedStateMetrics, CachedStateMetricsSource, CachedStateProvider};
use reth_payload_builder_primitives::PayloadBuilderError;
use reth_payload_primitives::PayloadAttributes;
use reth_primitives_traits::transaction::error::InvalidTransactionError;
use reth_storage_api::{EvmStateProvider, StateProvider, StateProviderFactory};
use reth_transaction_pool::{
    BestTransactions, BestTransactionsAttributes, PoolTransaction, TransactionPool,
    ValidPoolTransaction, error::InvalidPoolTransactionError,
};
use std::sync::Arc;
use tracing::{debug, trace, warn};

type BestTransactionsIter<Tx> = Box<dyn BestTransactions<Item = Arc<ValidPoolTransaction<Tx>>>>;

/// Live L2 payload builder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativePayloadBuilder<Pool, Client, EvmConfig = EezEvmConfig> {
    client: Client,
    pool: Pool,
    evm_config: EvmConfig,
}

impl<Pool, Client, EvmConfig> NativePayloadBuilder<Pool, Client, EvmConfig> {
    pub const fn new(client: Client, pool: Pool, evm_config: EvmConfig) -> Self {
        Self {
            client,
            pool,
            evm_config,
        }
    }
}

impl<Pool, Client, EvmConfig> PayloadBuilder for NativePayloadBuilder<Pool, Client, EvmConfig>
where
    EvmConfig: ConfigureEvm<Primitives = EezPrimitives, NextBlockEnvCtx = NextBlockEnvAttributes>,
    Client: StateProviderFactory + ChainSpecProvider<ChainSpec: EthereumHardforks> + Clone,
    Pool: TransactionPool<Transaction: PoolTransaction<Consensus = EezTxEnvelope>>,
{
    type Attributes = EthPayloadAttributes;
    type BuiltPayload = EezBuiltPayload;

    fn try_build(
        &self,
        args: BuildArguments<EthPayloadAttributes, EezBuiltPayload>,
    ) -> Result<BuildOutcome<EezBuiltPayload>, PayloadBuilderError> {
        build_payload(
            self.evm_config.clone(),
            self.client.clone(),
            args,
            |attributes| self.pool.best_transactions_with_attributes(attributes),
        )
    }

    /// A payload resolved before its first build waits for that build.
    fn on_missing_payload(
        &self,
        _args: BuildArguments<Self::Attributes, Self::BuiltPayload>,
    ) -> MissingPayloadBehaviour<Self::BuiltPayload> {
        MissingPayloadBehaviour::AwaitInProgress
    }

    fn build_empty_payload(
        &self,
        config: PayloadConfig<Self::Attributes>,
    ) -> Result<EezBuiltPayload, PayloadBuilderError> {
        let args = BuildArguments::new(
            Default::default(),
            Default::default(),
            None,
            config,
            Default::default(),
            None,
        );

        build_payload(
            self.evm_config.clone(),
            self.client.clone(),
            args,
            |_| -> BestTransactionsIter<Pool::Transaction> { Box::new(std::iter::empty()) },
        )?
        .into_payload()
        .ok_or_else(|| PayloadBuilderError::MissingPayload)
    }
}

/// Builds a Live L2 payload from the best non-blob transactions in the pool.
/// Copied from upstream `reth-ethereum-payload-builder` at `v2.11.0`, with
/// EEZ types substituted, the header fields taken from
/// [`next_block_attributes`], no builder config, and the blob-transaction,
/// JIT and skip-state-root paths removed: every L2 block carries its own
/// computed state root.
#[inline]
pub fn build_payload<EvmConfig, Client, Tx, F>(
    evm_config: EvmConfig,
    client: Client,
    args: BuildArguments<EthPayloadAttributes, EezBuiltPayload>,
    best_txs: F,
) -> Result<BuildOutcome<EezBuiltPayload>, PayloadBuilderError>
where
    EvmConfig: ConfigureEvm<Primitives = EezPrimitives, NextBlockEnvCtx = NextBlockEnvAttributes>,
    Client: StateProviderFactory + ChainSpecProvider<ChainSpec: EthereumHardforks>,
    Tx: PoolTransaction<Consensus = EezTxEnvelope>,
    F: FnOnce(BestTransactionsAttributes) -> BestTransactionsIter<Tx>,
{
    let BuildArguments {
        mut cached_reads,
        execution_cache,
        mut state_root_handle,
        config,
        cancel,
        best_payload,
    } = args;
    let PayloadConfig {
        parent_header,
        attributes,
        payload_id,
        ..
    } = config;

    let state_provider = client.state_by_block_hash(parent_header.hash())?;
    let evm_state_provider = (&state_provider).into_evm_state_provider();
    let cached_state_provider = execution_cache.map(|execution_cache| {
        CachedStateProvider::new(
            &evm_state_provider,
            execution_cache.cache().clone(),
            // It's ok to recreate the cache every time, because it's cheap to do so for a vanilla
            // Ethereum builder every 12s.
            Some(CachedStateMetrics::zeroed(
                CachedStateMetricsSource::Builder,
            )),
        )
    });
    let state = StateProviderDatabase::new(
        cached_state_provider
            .as_ref()
            .map(|provider| provider as &dyn EvmStateProvider)
            .unwrap_or(&evm_state_provider),
    );
    let chain_spec = client.chain_spec();
    let is_amsterdam = chain_spec.is_amsterdam_active_at_timestamp(attributes.timestamp());
    // The attributes choose the timestamp and the fee recipient; the header
    // rule fixes every other field, and the attributes set them to its values.
    let gnosis_fork =
        GnosisFork::from_genesis(chain_spec.genesis()).map_err(PayloadBuilderError::other)?;
    let next_block_env_attributes = next_block_attributes(
        chain_spec.as_ref(),
        gnosis_fork.as_ref(),
        &Parent::of(&parent_header),
        attributes.timestamp(),
        attributes.suggested_fee_recipient,
    );
    let rule = &next_block_env_attributes;
    debug_assert_eq!(
        (
            attributes.prev_randao,
            attributes.withdrawals.as_deref(),
            attributes.parent_beacon_block_root,
            attributes.slot_number,
        ),
        (
            rule.prev_randao,
            rule.withdrawals.as_deref().map(Vec::as_slice),
            rule.parent_beacon_block_root,
            rule.slot_number,
        ),
        "payload attributes off the header rule",
    );
    debug_assert!(
        attributes
            .target_gas_limit
            .is_none_or(|target| target == rule.gas_limit),
        "payload attributes target another gas limit than the header rule's",
    );
    let gas_limit = next_block_env_attributes.gas_limit;
    let withdrawals_rlp_length = next_block_env_attributes
        .withdrawals
        .as_ref()
        .map(Encodable::length)
        .unwrap_or(0);

    debug!(
        target: "payload_builder",
        id = %payload_id,
        parent_header = ?parent_header.hash(),
        parent_number = parent_header.number,
        "building payload"
    );

    let cached_db = cached_reads.as_db_mut(state);
    let mut builder = evm_config
        .builder_for_next_block(cached_db, &parent_header, next_block_env_attributes)
        .map_err(PayloadBuilderError::other)?;
    if is_amsterdam {
        builder.executor_mut().enable_block_access_list_builder();
    }
    let base_fee = builder.evm_env().block_base_fee();
    let separate_block_gas = builder.evm_env().uses_separate_block_gas();
    let regular_gas_limit_cap = builder.evm_env().regular_gas_limit_cap();

    // If we have a state-root task, wire a state hook that streams per-tx state
    // diffs. The executor reports whether it forwards them; without that the task
    // would wait for updates that never come.
    let use_state_root_task = if let Some(task) = state_root_handle.as_mut() {
        let mut hook = task.take_state_hook();
        builder.set_state_hook(move |state| hook.on_state(state))
    } else {
        false
    };

    builder.apply_pre_execution_changes().map_err(|err| {
        warn!(target: "payload_builder", %err, "failed to apply pre-execution changes");
        PayloadBuilderError::Internal(err.into())
    })?;

    let mut best_txs = best_txs(BestTransactionsAttributes::new(base_fee, None));
    best_txs.skip_blobs();
    let mut total_fees = U256::ZERO;
    let mut cumulative_tx_gas_used = 0u64;
    let mut block_regular_gas_used = 0u64;
    let mut block_state_gas_used = 0u64;
    let mut block_transactions_rlp_length = 0;
    let is_osaka = chain_spec.is_osaka_active_at_timestamp(attributes.timestamp());

    while let Some(pool_tx) = best_txs.next() {
        // check if the job was cancelled, if so we can exit early
        if cancel.is_cancelled() {
            return Ok(BuildOutcome::Cancelled);
        }

        // ensure we still have capacity for this transaction
        let exceeds_gas_limit = if separate_block_gas {
            let regular_available = gas_limit.saturating_sub(block_regular_gas_used);
            let state_available = gas_limit.saturating_sub(block_state_gas_used);
            let regular_limit = pool_tx.gas_limit().min(regular_gas_limit_cap);
            if regular_limit > regular_available {
                Some((regular_limit, regular_available))
            } else if pool_tx.gas_limit() > state_available {
                Some((pool_tx.gas_limit(), state_available))
            } else {
                None
            }
        } else {
            let available = gas_limit.saturating_sub(cumulative_tx_gas_used);
            (pool_tx.gas_limit() > available).then_some((pool_tx.gas_limit(), available))
        };
        if let Some((transaction_gas_limit, block_available_gas)) = exceeds_gas_limit {
            // we can't fit this transaction into the block, so we need to mark it as invalid
            // which also removes all dependent transaction from the iterator before we can
            // continue
            best_txs.mark_invalid(
                &pool_tx,
                InvalidPoolTransactionError::ExceedsGasLimit(
                    transaction_gas_limit,
                    block_available_gas,
                ),
            );
            continue;
        }

        // convert tx to a signed transaction
        let tx = pool_tx.to_consensus();
        let tx_rlp_len = tx.inner().length();
        let estimated_block_size_with_tx =
            block_transactions_rlp_length + tx_rlp_len + withdrawals_rlp_length + 1024; // 1Kb of overhead for the block header

        if is_osaka && estimated_block_size_with_tx > MAX_RLP_BLOCK_SIZE {
            best_txs.mark_invalid(
                &pool_tx,
                InvalidPoolTransactionError::OversizedData {
                    size: estimated_block_size_with_tx,
                    limit: MAX_RLP_BLOCK_SIZE,
                },
            );
            continue;
        }

        let miner_fee = tx.effective_tip_per_gas(base_fee);
        let tx_hash = *tx.tx_hash();
        let gas_output = match builder.execute_transaction(tx) {
            Ok(gas_output) => gas_output,
            Err(BlockExecutionError::Validation(BlockValidationError::InvalidTx {
                error, ..
            })) => {
                if error.is_nonce_too_low() {
                    // if the nonce is too low, we can skip this transaction
                    trace!(target: "payload_builder", %error, ?tx_hash, "skipping nonce too low transaction");
                } else {
                    // if the transaction is invalid, we can skip it and all of its
                    // descendants
                    trace!(target: "payload_builder", %error, ?tx_hash, "skipping invalid transaction and its descendants");
                    best_txs.mark_invalid(
                        &pool_tx,
                        InvalidPoolTransactionError::Consensus(
                            InvalidTransactionError::TxTypeNotSupported,
                        ),
                    );
                }
                continue;
            }
            // The executor is the source of truth for block gas availability. Keep this
            // non-fatal in case local builder accounting diverges from executor rules.
            Err(BlockExecutionError::Validation(
                BlockValidationError::TransactionGasLimitMoreThanAvailableBlockGas {
                    transaction_gas_limit,
                    block_available_gas,
                },
            )) => {
                trace!(target: "payload_builder", %transaction_gas_limit, %block_available_gas, ?tx_hash, "skipping transaction exceeding block gas limit");
                best_txs.mark_invalid(
                    &pool_tx,
                    InvalidPoolTransactionError::ExceedsGasLimit(
                        transaction_gas_limit,
                        block_available_gas,
                    ),
                );
                continue;
            }
            // this is an error that we should treat as fatal for this attempt
            Err(err) => return Err(PayloadBuilderError::evm(err)),
        };

        block_transactions_rlp_length += tx_rlp_len;

        // update and add to total fees
        let gas_used = gas_output.tx_gas_used();
        let miner_fee = miner_fee.expect("fee is always valid; execution succeeded");
        total_fees += U256::from(miner_fee) * U256::from(gas_used);
        cumulative_tx_gas_used += gas_used;
        block_regular_gas_used += gas_output.regular_gas_used();
        block_state_gas_used += gas_output.state_gas_used();
    }

    // check if we have a better block
    if !is_better_payload(best_payload.as_ref(), total_fees) {
        // Release db
        drop(builder);
        // can skip building the block
        return Ok(BuildOutcome::Aborted {
            fees: total_fees,
            cached_reads,
        });
    }

    let BlockBuilderOutcome {
        execution_result,
        block,
        block_access_list,
        ..
    } = if use_state_root_task {
        let mut task = state_root_handle.expect("state-root task exists if hook was installed");
        // The state-root task has been computing incrementally alongside tx execution.
        // This waits for the final root hash; most work is already done. Fall back
        // to a sync state root if the trie pipeline fails.
        builder.finish_with_state_root(state_provider.as_ref(), |_| match task.state_root() {
            Ok(outcome) => {
                debug!(
                    target: "payload_builder",
                    id = %payload_id,
                    state_root = ?outcome.state_root,
                    job = task.name(),
                    "received state root from state-root job"
                );
                Ok(Some((
                    outcome.state_root,
                    Arc::unwrap_or_clone(outcome.trie_updates),
                )))
            }
            Err(err) => {
                warn!(target: "payload_builder", id = %payload_id, %err, "state-root job failed, falling back to sync state root");
                Ok(None)
            }
        })?
    } else {
        builder.finish(state_provider.as_ref(), None)?
    };

    let requests = chain_spec
        .is_prague_active_at_timestamp(attributes.timestamp())
        .then_some(execution_result.requests);

    debug!(
        target: "payload_builder",
        id = %payload_id,
        sealed_block_header = ?block.sealed_header(),
        "sealed built block"
    );

    if is_osaka && block.rlp_length() > MAX_RLP_BLOCK_SIZE {
        return Err(PayloadBuilderError::other(ConsensusError::BlockTooLarge {
            rlp_length: block.rlp_length(),
            max_rlp_length: MAX_RLP_BLOCK_SIZE,
        }));
    }

    let block_access_list = block_access_list.map(|bal| bal.split().1);
    let payload = EezBuiltPayload::new(Arc::new(block), total_fees, requests, block_access_list);

    Ok(BuildOutcome::Better {
        payload,
        cached_reads,
    })
}
