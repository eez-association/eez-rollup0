//! L2 block processing around Ethereum transaction execution.
//!
//! The executor is reth's `EthBlockExecutor` with its block-level hooks pinned
//! to the Merge: L2 has no beacon chain, so no withdrawals, beacon roots or
//! consensus-layer requests. EIP-2935 block-hash history runs by hand.
//!
//! A chain with a Gnosis fork also winds its beacon chain down here: each
//! EEZ-era block starts by writing the beacon state root the wind-down has
//! reached to the EIP-4788 contract, and ends by paying its exits.

use alloy_consensus::Transaction;
use alloy_eip7928::{BlockAccessIndex, BlockAccessList};
use alloy_primitives::{Address, Bytes};
use eez_gnosis_fork::Transition;
use eez_primitives::ExecutionGroupState;
use evm2::block::BlockTransactionResult;
use evm2::{
    SpecId,
    evm::{BEACON_ROOTS_ADDRESS, Bal, HISTORY_STORAGE_ADDRESS, SystemTx},
};
use reth_evm::{
    BlockExecutionError, BlockExecutionOutput, BlockExecutor, BlockExecutorFactory,
    BlockValidationError, BundleState, ExecutorTx, GasOutput, RecoveredTx, StateUpdate,
};
use reth_evm_ethereum::{
    EthBlockExecutionCtx, EthBlockExecutor, EthBlockExecutorFactory, EthEvmEnv,
};
use reth_execution_types::BlockState;
use std::sync::Arc;

use crate::{EezEvmFactory, EezEvmTypes, EezReceiptBuilder};
use eez_primitives::{EezTxEnvelope, Receipt};

#[derive(Debug, Clone)]
pub struct EezBlockExecutorFactory<C> {
    pub(crate) ethereum: EthBlockExecutorFactory<EezReceiptBuilder, C, EezEvmFactory>,
    /// The Gnosis fork's wind-down, on a chain that has one.
    pub(crate) gnosis: Option<Arc<Transition>>,
}

impl<C> BlockExecutorFactory for EezBlockExecutorFactory<C>
where
    C: reth_chainspec::EthChainSpec<Header = alloy_consensus::Header>
        + reth_chainspec::EthereumHardforks,
{
    type EvmFactory = EezEvmFactory;
    type EvmTypes = EezEvmTypes;
    type Transaction = EezTxEnvelope;
    type Receipt = Receipt;
    type Evm<'a> = evm2::Evm<'a, EezEvmTypes>;
    type EvmEnv = EthEvmEnv<EezEvmTypes>;
    type ExecutionCtx<'a>
        = EthBlockExecutionCtx<'a>
    where
        Self: 'a;
    type Executor<'a>
        = EezBlockExecutor<'a>
    where
        Self: 'a;

    fn create_executor<'a>(
        &'a self,
        evm: Self::Evm<'a>,
        ctx: Self::ExecutionCtx<'a>,
    ) -> Self::Executor<'a>
    where
        Self: 'a,
    {
        let mut ethereum = self.ethereum.create_executor(evm, ctx);
        // Block-level hooks only; transactions still follow the block's own fork.
        ethereum.set_spec_id(SpecId::MERGE);
        EezBlockExecutor {
            ethereum,
            group_state: ExecutionGroupState::default(),
            gnosis: self.gnosis.as_deref(),
        }
    }

    fn evm_factory(&self) -> &Self::EvmFactory {
        self.ethereum.evm_factory()
    }

    fn evm_with_env<'a, DB>(&self, db: DB, evm_env: Self::EvmEnv) -> Self::Evm<'a>
    where
        DB: reth_evm::DynDatabase + 'a,
    {
        self.ethereum.evm_with_env(db, evm_env)
    }
}

pub struct EezBlockExecutor<'a> {
    ethereum: EthBlockExecutor<'a, EezEvmTypes, &'a EezReceiptBuilder>,
    group_state: ExecutionGroupState,
    gnosis: Option<&'a Transition>,
}

/// Detached execution and its group cursor are committed together.
#[derive(Debug)]
pub struct EezTxResult {
    inner: reth_evm_ethereum::EthTransactionResultWithState<EezEvmTypes, eez_primitives::EezTxType>,
    group_state: ExecutionGroupState,
}

impl BlockTransactionResult<EezEvmTypes> for EezTxResult {
    fn result(&self) -> &evm2::TxResultWithState<EezEvmTypes> {
        self.inner.result()
    }
    fn into_result(self) -> evm2::TxResultWithState<EezEvmTypes> {
        self.inner.into_result()
    }
}

impl std::fmt::Debug for EezBlockExecutor<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EezBlockExecutor").finish_non_exhaustive()
    }
}

impl EezBlockExecutor<'_> {
    /// The block's state changes so far. Clone it to finalize a mid-block snapshot.
    pub const fn block_state(&self) -> &BlockState {
        self.ethereum.block_state()
    }

    /// Runs a system call to `contract` and keeps its writes. Returns whether
    /// the call succeeded.
    fn system_call(&mut self, contract: Address, data: Bytes) -> Result<bool, BlockExecutionError> {
        let outcome = self
            .ethereum
            .evm_mut()
            .system_call(SystemTx::new(contract, data))
            .map_err(BlockExecutionError::other)?
            .detach();
        self.ethereum.commit_pending_state(&outcome.pending_state);
        Ok(outcome.result.status)
    }

    /// The fork's wind-down and this block's number, on a chain with a Gnosis
    /// fork.
    fn gnosis(&self) -> Option<(&Transition, u64)> {
        let number = self.ethereum.evm().block().number.saturating_to();
        self.gnosis.map(|transition| (transition, number))
    }

    /// Pays the validators the wind-down exits in this block: the deposit
    /// contract credits every payee, and the claim contract records the
    /// validators it was credited for.
    fn pay_exits(&mut self) -> Result<(), BlockExecutionError> {
        let Some((transition, number)) = self.gnosis() else {
            return Ok(());
        };
        let Some(payout) = transition.payout(number) else {
            return Ok(());
        };
        let config = *transition.fork().config();
        let calls = [
            (config.deposit_contract, Some(payout.deposit_contract)),
            (config.bls_claim_contract, payout.claim_contract),
        ];
        for (contract, data) in calls {
            let Some(data) = data else { continue };
            if !self.system_call(contract, data)? {
                return Err(BlockValidationError::msg(format!(
                    "the wind-down call to {contract} in block {number} failed"
                ))
                .into());
            }
        }
        Ok(())
    }
}

impl<'a> BlockExecutor for EezBlockExecutor<'a> {
    type Transaction = EezTxEnvelope;
    type Receipt = Receipt;
    type Evm = evm2::Evm<'a, EezEvmTypes>;
    type TransactionResultWithState = EezTxResult;
    type BlockAccessList = Bal;

    fn evm(&self) -> &Self::Evm {
        self.ethereum.evm()
    }

    fn evm_mut(&mut self) -> &mut Self::Evm {
        self.ethereum.evm_mut()
    }

    fn set_state_hook(&mut self, hook: impl FnMut(StateUpdate) + Send + 'static) -> bool {
        self.ethereum.set_state_hook(hook)
    }

    fn convert_block_access_list(
        block_access_list: &BlockAccessList,
    ) -> Result<Self::BlockAccessList, BlockExecutionError> {
        <EthBlockExecutor<'a, EezEvmTypes, &'a EezReceiptBuilder> as BlockExecutor>::convert_block_access_list(
            block_access_list,
        )
    }

    fn set_block_access_list(&mut self, block_access_list: Arc<Self::BlockAccessList>) {
        self.ethereum.set_block_access_list(block_access_list);
    }

    fn set_block_access_index(&mut self, index: BlockAccessIndex) {
        self.ethereum.set_block_access_index(index);
    }

    fn enable_block_access_list_builder(&mut self) {
        self.ethereum.enable_block_access_list_builder();
    }

    fn take_block_access_list(&mut self) -> Option<BlockAccessList> {
        self.ethereum.take_block_access_list()
    }

    fn apply_pre_execution_changes(&mut self) -> Result<(), BlockExecutionError> {
        let ctx = self.ethereum.context();
        if ctx
            .parent_beacon_block_root
            .is_some_and(|root| !root.is_zero())
        {
            return Err(
                BlockValidationError::msg("L2 parent beacon block root must be zero").into(),
            );
        }
        let parent_hash = ctx.parent_hash;
        // Pinned to the Merge, this runs no system calls.
        self.ethereum.apply_pre_execution_changes()?;
        // EIP-2935, gated as Ethereum gates it.
        let evm = self.ethereum.evm_mut();
        if evm.spec_id().enables(SpecId::PRAGUE) && !evm.block().number.is_zero() {
            let outcome = evm
                .system_call(SystemTx::new(HISTORY_STORAGE_ADDRESS, parent_hash.0.into()))
                .map_err(BlockExecutionError::other)?
                .detach();
            self.ethereum.commit_pending_state(&outcome.pending_state);
        }
        // The header carries no beacon root on L2: the wind-down's state root
        // takes its place in the EIP-4788 contract. As under EIP-4788, a
        // contract that is missing or fails does not fail the block.
        if let Some(root) = self
            .gnosis()
            .and_then(|(transition, number)| transition.beacon_state_root(number))
        {
            self.system_call(BEACON_ROOTS_ADDRESS, root.0.into())?;
        }
        Ok(())
    }

    fn into_state(self) -> BundleState {
        self.ethereum.into_state()
    }

    fn validate_transaction_gas_limit(
        &mut self,
        gas_limit: u64,
    ) -> Result<(), BlockExecutionError> {
        self.ethereum.validate_transaction_gas_limit(gas_limit)
    }

    fn execute_transaction_without_commit(
        &mut self,
        transaction: impl ExecutorTx<Self>,
    ) -> Result<Self::TransactionResultWithState, BlockExecutionError> {
        let (tx_env, recovered) = transaction.into_parts();
        let (group_state, _) = self
            .group_state
            .after(recovered.tx())
            .map_err(BlockValidationError::msg)?;
        if let EezTxEnvelope::System(native) = recovered.tx() {
            let expected = eez_primitives::system_tx_gas_limit(
                self.ethereum.evm().block().gas_limit.to(),
                self.ethereum.inner.cumulative_gas_used,
            );
            if native.gas_limit != expected || tx_env.gas_limit() != expected {
                return Err(BlockValidationError::msg(
                    "native gas does not match execution position",
                )
                .into());
            }
        }
        let inner = self
            .ethereum
            .execute_transaction_without_commit((tx_env, recovered))?;
        Ok(EezTxResult { inner, group_state })
    }

    fn commit_transaction(
        &mut self,
        output: Self::TransactionResultWithState,
    ) -> Result<GasOutput, BlockExecutionError> {
        let gas = self.ethereum.commit_transaction(output.inner)?;
        self.group_state = output.group_state;
        Ok(gas)
    }

    fn receipts(&self) -> &[Receipt] {
        self.ethereum.receipts()
    }

    fn finish_with_block_access_list(
        mut self,
    ) -> Result<(BlockExecutionOutput<Receipt>, Option<BlockAccessList>), BlockExecutionError> {
        self.group_state
            .ensure_complete()
            .map_err(BlockValidationError::msg)?;
        self.pay_exits()?;
        self.ethereum.finish_with_block_access_list()
    }

    fn finish_with_prepared_block_access_list(
        mut self,
    ) -> Result<(BlockExecutionOutput<Receipt>, Option<Bal>), BlockExecutionError> {
        self.group_state
            .ensure_complete()
            .map_err(BlockValidationError::msg)?;
        self.pay_exits()?;
        self.ethereum.finish_with_prepared_block_access_list()
    }
}
