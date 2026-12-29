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
use eez_driver::{IntervalDataLimit, next_block_attributes};
use eez_engine::EezBuiltPayload;
use eez_evm::EezEvmConfig;
use eez_primitives::{EezPrimitives, EezTxEnvelope};
use reth_basic_payload_builder::{
    BuildArguments, BuildOutcome, MissingPayloadBehaviour, PayloadBuilder, PayloadConfig,
    is_better_payload,
};
use reth_chainspec::{ChainSpecProvider, EthereumHardforks};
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
use reth_storage_api::{BlockReader, EvmStateProvider, StateProvider, StateProviderFactory};
use reth_transaction_pool::{
    BestTransactions, BestTransactionsAttributes, PoolTransaction, TransactionPool,
    ValidPoolTransaction, error::InvalidPoolTransactionError,
};
use std::sync::Arc;
use tracing::{debug, trace, warn};

type BestTransactionsIter<Tx> = Box<dyn BestTransactions<Item = Arc<ValidPoolTransaction<Tx>>>>;

/// Live L2 payload builder.
#[derive(Debug, Clone)]
pub struct NativePayloadBuilder<Pool, Client, EvmConfig = EezEvmConfig> {
    client: Client,
    pool: Pool,
    evm_config: EvmConfig,
    data_limit: Option<IntervalDataLimit>,
}

impl<Pool, Client, EvmConfig> NativePayloadBuilder<Pool, Client, EvmConfig> {
    pub const fn new(
        client: Client,
        pool: Pool,
        evm_config: EvmConfig,
        data_limit: Option<IntervalDataLimit>,
    ) -> Self {
        Self {
            client,
            pool,
            evm_config,
            data_limit,
        }
    }
}

impl<Pool, Client, EvmConfig> PayloadBuilder for NativePayloadBuilder<Pool, Client, EvmConfig>
where
    EvmConfig: ConfigureEvm<Primitives = EezPrimitives, NextBlockEnvCtx = NextBlockEnvAttributes>,
    Client: BlockReader
        + StateProviderFactory
        + ChainSpecProvider<ChainSpec: EthereumHardforks>
        + Clone,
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
            self.data_limit.as_ref(),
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
            None,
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
/// computed state root. A tx over what `data_limit` leaves the block stays in
/// the pool for a later Sync interval.
#[inline]
pub fn build_payload<EvmConfig, Client, Tx, F>(
    evm_config: EvmConfig,
    client: Client,
    args: BuildArguments<EthPayloadAttributes, EezBuiltPayload>,
    data_limit: Option<&IntervalDataLimit>,
    best_txs: F,
) -> Result<BuildOutcome<EezBuiltPayload>, PayloadBuilderError>
where
    EvmConfig: ConfigureEvm<Primitives = EezPrimitives, NextBlockEnvCtx = NextBlockEnvAttributes>,
    Client: BlockReader + StateProviderFactory + ChainSpecProvider<ChainSpec: EthereumHardforks>,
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

    let mut remaining_data = data_limit
        .map(|limit| limit.remaining(&client, parent_header.num_hash(), attributes.timestamp()))
        .transpose()
        .map_err(PayloadBuilderError::other)?
        .unwrap_or(u64::MAX);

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
    let next_block_env_attributes = next_block_attributes(
        chain_spec.as_ref(),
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

        let tx_data =
            data_limit.map_or(0, |_| IntervalDataLimit::tx_cost(pool_tx.encoded_length()));
        if tx_data > remaining_data {
            best_txs.mark_invalid(
                &pool_tx,
                InvalidPoolTransactionError::OversizedData {
                    size: tx_data as usize,
                    limit: remaining_data as usize,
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
        remaining_data -= tx_data;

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

#[cfg(test)]
mod tests {
    use alloy_consensus::{Header, TxLegacy, transaction::Recovered};
    use alloy_primitives::{Address, B256, Bytes, Signature, TxKind};
    use eez_driver::{EthAttributesBuilder, RollupTiming};
    use reth_chainspec::{ChainSpecBuilder, MAINNET};
    use reth_ethereum_primitives::TransactionSigned;
    use reth_primitives_traits::SealedHeader;
    use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};
    use reth_transaction_pool::{
        TransactionOrigin,
        identifier::{SenderId, TransactionId},
    };

    use super::*;
    use crate::pool_transaction::EezPooledTransaction;

    type PoolTx = Arc<ValidPoolTransaction<EezPooledTransaction>>;

    /// Yields its txs in order, less those of the senders marked invalid.
    struct Best(std::collections::VecDeque<PoolTx>);

    impl Iterator for Best {
        type Item = PoolTx;

        fn next(&mut self) -> Option<PoolTx> {
            self.0.pop_front()
        }
    }

    impl BestTransactions for Best {
        fn mark_invalid(&mut self, tx: &PoolTx, _: InvalidPoolTransactionError) {
            self.0.retain(|other| other.sender() != tx.sender());
        }

        fn no_updates(&mut self) {}

        fn set_skip_blobs(&mut self, _: bool) {}
    }

    fn pool_tx(sender: u8, nonce: u64, bytes: usize) -> PoolTx {
        let tx = TxLegacy {
            chain_id: Some(1),
            nonce,
            gas_price: 1,
            gas_limit: 1_000_000,
            to: TxKind::Call(Address::repeat_byte(0xee)),
            input: Bytes::from(vec![1; bytes]),
            ..Default::default()
        };
        let tx = TransactionSigned::new_unhashed(tx.into(), Signature::test_signature());
        let tx =
            Recovered::new_unchecked(EezTxEnvelope::Ethereum(tx), Address::repeat_byte(sender));
        Arc::new(ValidPoolTransaction {
            transaction: EezPooledTransaction::try_from_consensus(tx).unwrap(),
            transaction_id: TransactionId::new(SenderId::from(u64::from(sender)), nonce),
            propagate: false,
            timestamp: std::time::Instant::now(),
            origin: TransactionOrigin::Local,
            authority_ids: None,
        })
    }

    /// A tx over what the interval has left is passed over with its sender's
    /// later txs, and smaller ones still fill the block; the next interval's
    /// first block takes it, and the Sync height's block takes none.
    #[test]
    fn a_block_stays_within_the_data_its_interval_has_left() {
        let chain_spec = Arc::new(
            ChainSpecBuilder::mainnet()
                .genesis(MAINNET.genesis().clone().with_gas_limit(45_000_000))
                .cancun_activated()
                .build(),
        );
        let provider =
            MockEthProvider::<EezPrimitives>::new().with_chain_spec(chain_spec.as_ref().clone());
        for sender in 1..=3 {
            provider.add_account(
                Address::repeat_byte(sender),
                ExtendedAccount::new(0, U256::from(u64::MAX)),
            );
        }
        let limit = IntervalDataLimit::new(
            RollupTiming::new(12_000, 2_000, 4_000, 1_500),
            0,
            vec![(0, 3_000)],
        );
        limit.set_sync_grid(0);
        let build = |parent: &SealedHeader<Header>, limit: Option<&IntervalDataLimit>| {
            let attributes = EthAttributesBuilder::new(Arc::clone(&chain_spec))
                .build(parent, parent.timestamp + 2);
            let config =
                PayloadConfig::new(Arc::new(parent.clone()), attributes, Default::default());
            let args = BuildArguments::new(
                Default::default(),
                None,
                None,
                config,
                Default::default(),
                None,
            );
            let best = Best(
                [
                    pool_tx(1, 0, 1_000),
                    pool_tx(2, 0, 2_500),
                    pool_tx(2, 1, 10),
                    pool_tx(3, 0, 1_000),
                ]
                .into(),
            );
            let evm_config = EezEvmConfig::new(Arc::clone(&chain_spec)).unwrap();
            build_payload(evm_config, provider.clone(), args, limit, |_| {
                Box::new(best)
            })
            .unwrap()
            .into_payload()
            .unwrap()
            .block()
            .clone()
        };
        let parent = |number, parent_hash| {
            SealedHeader::seal_slow(Header {
                number,
                parent_hash,
                timestamp: 2 * number,
                gas_limit: 45_000_000,
                base_fee_per_gas: Some(0),
                excess_blob_gas: Some(0),
                blob_gas_used: Some(0),
                ..Default::default()
            })
        };
        let sizes = |block: &reth_primitives_traits::SealedBlock<eez_primitives::Block>| {
            let txs = &block.body().transactions;
            txs.iter().map(|tx| tx.input().len()).collect::<Vec<_>>()
        };

        // 6 and 12 are Sync heights.
        let sync = parent(6, B256::ZERO);
        let sync_block = eez_primitives::Block {
            header: sync.header().clone(),
            body: Default::default(),
        };
        provider.add_block(sync.hash(), sync_block);
        assert_eq!(sizes(&build(&sync, None)), [1_000, 2_500, 10, 1_000]);
        let first = build(&sync, Some(&limit));
        assert_eq!(sizes(&first), [1_000, 1_000]);
        provider.add_block(first.hash(), first.clone().into_block());
        let second = build(&first.clone_sealed_header(), Some(&limit));
        assert_eq!(sizes(&second), [0_usize; 0]);
        let before_sync = parent(11, B256::ZERO);
        assert_eq!(sizes(&build(&before_sync, Some(&limit))), [0_usize; 0]);
    }
}
