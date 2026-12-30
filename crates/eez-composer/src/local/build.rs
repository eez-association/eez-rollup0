//! Build a Sync block from cross-chain system transactions.
//!
//! Manual block-construction path — bypasses reth's payload builder
//! because Sync blocks carry only cross-chain system txs (Rollup-1 §5),
//! never pool txs. Uses the same reth-evm `BlockBuilder` machinery the
//! Deriver uses to replay L1-derived blocks
//! (`eez_deriver::Deriver::execute_block`).
//!
//! [`SyncBlockState`] exposes the same construction as a LIVE, incrementally
//! extended state: the Sync block under construction is itself the composition
//! session, so a claim read off it is the value the committed block produces.

use alloy_consensus::Header;
use alloy_consensus::Transaction as _;
use alloy_eips::Decodable2718;
use alloy_primitives::{Address, B256, Bytes};
use alloy_rpc_types_engine::ExecutionData;
use eez_driver::{Parent, next_block_attributes};
use eez_engine::EezEngineTypes;
use eez_evm::{EezEvmConfig, EezEvmTx, EezEvmTypes, ensure_supported_transaction};
use eez_primitives::{Block, EezTxEnvelope as TransactionSigned};
use eez_protocol::system_tx::ExecutionGroupState;
use evm2::{Inspector, TxResult, evm::Cache, registry::HandlerError};
use reth_evm::{
    ConfigureEvm, Evm as _, EvmEnvFor, database::StateProviderDatabase, execute::BlockBuilder,
};
use reth_payload_primitives::PayloadTypes;
use reth_primitives_traits::{Recovered, RecoveredBlock, SealedHeader, SignedTransaction};
use reth_storage_api::{StateProvider, StateProviderFactory};
use std::sync::Arc;
use thiserror::Error;

use super::provider::StateSnapshotProvider;
use super::sim::SimState;

/// Errors raised by [`build_sync_block`].
#[derive(Debug, Error)]
pub enum BuildError {
    /// The current prefix leaves too little gas; retry the group in a fresh block.
    #[error("insufficient remaining block gas")]
    Capacity,
    /// Provider lookup (state, header) failed.
    #[error("provider: {0}")]
    Provider(String),
    /// EIP-2718 decode failed for the held tx at `idx`.
    #[error("decode tx #{idx}: {msg}")]
    DecodeTx { idx: usize, msg: String },
    /// Signer recovery failed for the held tx at `idx`.
    #[error("recover signer for tx #{idx}")]
    RecoverSigner { idx: usize },
    /// The EVM rejected the tx at execution time (gas, balance, …).
    #[error("execute tx #{idx}: {msg}")]
    ExecuteTx { idx: usize, msg: String },
    /// `reth-evm` block-builder primitive surfaced an error during
    /// setup, pre-execution changes, or `finish`.
    #[error("block builder: {0}")]
    Builder(String),
}

/// Built Sync-block artifact ready for [`commit_derived`].
///
/// [`commit_derived`]: eez_driver::BlockCommitterHandle::commit_derived
#[derive(Debug)]
pub struct BuiltSyncBlock {
    /// Engine-API payload — pass to `commit_derived`.
    pub payload: ExecutionData,
    /// Sealed header of the new block (cursor mirror in the committer).
    pub header: SealedHeader<Header>,
    /// The recovered Sync block. Remote-prover mode captures the endpoint witness
    /// from here, since the block isn't committed yet (no store can serve it).
    pub block: RecoveredBlock<Block>,
    /// Receipt-level success per tx, in block order. The composer gates a
    /// dispatch on every system tx and outbound user tx having succeeded — a
    /// reverted delivery means the block's claims contradict its execution.
    pub tx_successes: Vec<bool>,
}

/// Decode a raw EIP-2718 tx and recover its signer. `idx` is the tx's position
/// in the block, for error reporting. Reject L2 blobs before either the block
/// builder or incremental simulation executes them.
fn recover_tx(raw: &Bytes, idx: usize) -> Result<Recovered<TransactionSigned>, BuildError> {
    let tx =
        TransactionSigned::decode_2718(&mut raw.as_ref()).map_err(|e| BuildError::DecodeTx {
            idx,
            msg: e.to_string(),
        })?;
    ensure_supported_transaction(&tx).map_err(|e| BuildError::ExecuteTx {
        idx,
        msg: e.to_string(),
    })?;
    SignedTransaction::try_into_recovered(tx).map_err(|_| BuildError::RecoverSigner { idx })
}

/// Open the state of a block built on `parent_hash` with `cache` accepted
/// over it.
fn open_draft_state(
    provider: &dyn StateSnapshotProvider,
    parent_hash: B256,
    cache: Cache,
) -> Result<SimState, BuildError> {
    let state_provider = provider
        .state_by_block_hash(parent_hash)
        .map_err(|e| BuildError::Provider(format!("state_by_block_hash({parent_hash}): {e}")))?;
    Ok(SimState::new(state_provider, cache))
}

/// Build a Sync block on top of `parent`, executing `sync_txs` in order. The
/// list is mixed: outbound pairs interleave a system load with its user tx.
///
/// The returned [`BuiltSyncBlock`] is committed via
/// [`BlockCommitterHandle::commit_derived`] — same engine-API tail
/// the Deriver uses for L1-derived blocks (single source of truth for
/// `newPayload` + head-FCU).
///
/// This is the build-on-parent primitive: it builds on any parent whose
/// state reth serves, a canonical or persisted block. Its engine
/// counterpart, [`BlockCommitterHandle::build`], builds only on the head.
///
/// # Errors
///
/// See [`BuildError`].
///
/// [`BlockCommitterHandle::commit_derived`]: eez_driver::BlockCommitterHandle::commit_derived
/// [`BlockCommitterHandle::build`]: eez_driver::BlockCommitterHandle::build
pub fn build_sync_block<P>(
    l2_provider: &P,
    evm_config: &EezEvmConfig,
    parent: &SealedHeader<Header>,
    timestamp: u64,
    suggested_fee_recipient: Address,
    sync_txs: &[Bytes],
) -> Result<BuiltSyncBlock, BuildError>
where
    P: StateProviderFactory,
{
    let parent_hash = parent.hash();
    let state_provider = l2_provider
        .state_by_block_hash(parent_hash)
        .map_err(|e| BuildError::Provider(format!("state_by_block_hash({parent_hash}): {e}")))?;
    let db = StateProviderDatabase::new(state_provider.as_ref().into_evm_state_provider());

    let attributes = next_block_attributes(
        evm_config.chain_spec().as_ref(),
        evm_config.gnosis_fork(),
        &Parent::of(parent),
        timestamp,
        suggested_fee_recipient,
    );

    let mut builder = evm_config
        .builder_for_next_block(db, parent, attributes)
        .map_err(|e| BuildError::Builder(format!("builder_for_next_block: {e}")))?;

    builder
        .apply_pre_execution_changes()
        .map_err(|e| BuildError::Builder(format!("apply_pre_execution_changes: {e}")))?;

    for (idx, tx_bytes) in sync_txs.iter().enumerate() {
        builder
            .execute_transaction(recover_tx(tx_bytes, idx)?)
            .map_err(|e| BuildError::ExecuteTx {
                idx,
                msg: e.to_string(),
            })?;
    }

    let outcome = builder
        .finish(state_provider.as_ref(), None)
        .map_err(|e| BuildError::Builder(format!("finish: {e}")))?;
    let tx_successes = outcome
        .execution_result
        .receipts
        .iter()
        .map(|receipt| receipt.success)
        .collect();
    let block = outcome.block;
    let sealed_block = block.sealed_block().clone();
    let header = sealed_block.sealed_header().clone();
    let payload = <EezEngineTypes as PayloadTypes>::block_to_payload(sealed_block, None);
    Ok(BuiltSyncBlock {
        payload,
        header,
        block,
        tx_successes,
    })
}

/// Outcome of one transaction executed on a live prefix state.
///
/// A reverted tx normally returns `success == false`. A clamped native tx whose
/// full-gas reference fails is rejected with [`BuildError::ExecuteTx`] before
/// committing either execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxOutcome {
    /// Receipt-level status: false for a revert or a halt.
    pub success: bool,
    /// Gas charged to the tx (after refunds), as the receipt reports it.
    pub gas_used: u64,
    /// Return data if `success`, revert data otherwise; empty if the tx halted
    /// without output.
    pub output: Bytes,
    /// Logs the tx emitted. The composer checks the outbound calls it actually
    /// made against the entries it composed.
    pub logs: Vec<alloy_primitives::Log>,
}

fn exec_outcome(result: TxResult<EezEvmTypes>) -> TxOutcome {
    TxOutcome {
        success: result.is_success(),
        gas_used: result.tx_gas_used(),
        output: result.output,
        logs: result.logs,
    }
}

/// Hex of the first 32 bytes of a revert/return payload, for diagnostics.
pub(crate) fn truncated_hex(data: &Bytes) -> String {
    const MAX: usize = 32;
    if data.len() <= MAX {
        return alloy_primitives::hex::encode_prefixed(data);
    }
    format!(
        "{}… ({} bytes)",
        alloy_primitives::hex::encode_prefixed(&data[..MAX]),
        data.len()
    )
}

/// Execute one raw tx against `state` under `evm_env` and commit it — the
/// per-tx half of `BlockBuilder::execute_transaction` (the block executor
/// transacts and commits the same way; the rest of its work is receipts and
/// block-gas accounting, which carry no state).
///
/// The caller tracks cumulative block gas off [`TxOutcome::gas_used`] — the
/// same per-tx figure the block executor adds to its own total.
fn execute_and_commit(
    evm_config: &EezEvmConfig,
    state: &mut SimState,
    evm_env: &EvmEnvFor<EezEvmConfig>,
    raw: &Bytes,
    idx: usize,
    gas_used: u64,
    group: &mut ExecutionGroupState,
) -> Result<TxOutcome, BuildError> {
    let recovered = recover_tx(raw, idx)?;
    let (next_group, _) = group
        .after(recovered.inner())
        .map_err(|msg| BuildError::ExecuteTx {
            idx,
            msg: msg.into(),
        })?;
    let remaining = evm_env.block.gas_limit.to::<u64>().saturating_sub(gas_used);
    let is_native = matches!(recovered.inner(), TransactionSigned::System(_));
    if is_native
        && recovered.gas_limit()
            != eez_primitives::system_tx_gas_limit(evm_env.block.gas_limit.to(), gas_used)
    {
        return Err(BuildError::ExecuteTx {
            idx,
            msg: "native gas does not match execution position".into(),
        });
    }
    if recovered.gas_limit() > remaining {
        return Err(BuildError::Capacity);
    }
    // A reduced native budget must preserve execution at the most gas the
    // block can give a native tx. A successful outer call can still catch an
    // inner out-of-gas failure or branch on GAS, so status alone cannot
    // establish that the group fits.
    let tx = recovered.convert::<EezEvmTx>();
    let full_gas = eez_primitives::system_tx_gas_limit(evm_env.block.gas_limit.to(), 0);
    let reference = if is_native && tx.gas_limit() < full_gas {
        let EezEvmTx::System(mut native) = tx.inner().clone() else {
            unreachable!("native envelope converted to an ordinary transaction")
        };
        native.gas_limit = full_gas;
        let reference = Recovered::new_unchecked(EezEvmTx::System(native), tx.signer());
        let reference = state
            .transact(evm_config, evm_env, &reference, None)
            .map_err(|error| match error {
                HandlerError::Database(error) => BuildError::Provider(error.to_string()),
                other => BuildError::ExecuteTx {
                    idx,
                    msg: other.to_string(),
                },
            })?;
        // A fresh block cannot offer more than this. A failing reference
        // must reach rejection even if the reduced run would fail differently
        // or succeed; neither execution may commit speculative effects.
        if !reference.result.is_success() {
            return Err(BuildError::ExecuteTx {
                idx,
                msg: format!(
                    "native transaction failed at full gas: {}",
                    truncated_hex(&reference.result.output)
                ),
            });
        }
        Some(reference)
    } else {
        None
    };
    let executed = match state.transact(evm_config, evm_env, &tx, None) {
        Err(HandlerError::Database(error)) => return Err(BuildError::Provider(error.to_string())),
        Err(_) if reference.is_some() => return Err(BuildError::Capacity),
        Err(error) => {
            return Err(BuildError::ExecuteTx {
                idx,
                msg: error.to_string(),
            });
        }
        Ok(executed) => executed,
    };
    if reference.is_some_and(|reference| {
        reference.result != executed.result || reference.pending_state != executed.pending_state
    }) {
        return Err(BuildError::Capacity);
    }
    state.commit(&executed.pending_state);
    *group = next_group;
    Ok(exec_outcome(executed.result))
}

/// Live, incrementally extended execution state of the Sync block under
/// construction: the parent state, the block's env, and every tx appended so
/// far.
///
/// Same parent, same [`next_block_attributes`], same pre-execution changes and
/// same per-tx execution as [`build_sync_block`], so "L2 state at tx k" here is
/// the state the committed block has at tx k. Post-execution changes
/// (withdrawals, balance increments) are NOT applied — those belong to block
/// close, not to mid-block state.
pub struct SyncBlockState {
    provider: Arc<dyn StateSnapshotProvider>,
    evm_config: EezEvmConfig,
    parent_hash: B256,
    evm_env: EvmEnvFor<EezEvmConfig>,
    state: SimState,
    /// Number of txs applied — the next tx's block position.
    applied: usize,
    /// Cumulative gas of the applied txs, matching the block executor's own
    /// total: the drain needs it to stop before the block overflows.
    cumulative_gas_used: Vec<u64>,
    group: ExecutionGroupState,
}

impl std::fmt::Debug for SyncBlockState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncBlockState")
            .field("parent_hash", &self.parent_hash)
            .field("applied", &self.applied)
            .field("gas_used", &self.gas_used())
            .finish_non_exhaustive()
    }
}

impl SyncBlockState {
    /// Declared transaction-gas cap from this draft's next-block environment.
    #[must_use]
    pub(crate) fn declared_tx_gas_limit_cap(&self) -> Option<u64> {
        eez_evm::declared_tx_gas_limit_cap(&self.evm_env.version)
    }

    /// Open the state of a Sync block on `parent` whose first `prefix_txs` have
    /// executed.
    ///
    /// # Errors
    ///
    /// See [`BuildError`].
    pub fn open(
        provider: Arc<dyn StateSnapshotProvider>,
        evm_config: &EezEvmConfig,
        parent: &SealedHeader<Header>,
        timestamp: u64,
        suggested_fee_recipient: Address,
        prefix_txs: &[Bytes],
    ) -> Result<Self, BuildError> {
        let parent_hash = parent.hash();
        let mut state = open_draft_state(provider.as_ref(), parent_hash, Cache::default())?;
        let attributes = next_block_attributes(
            evm_config.chain_spec().as_ref(),
            evm_config.gnosis_fork(),
            &Parent::of(parent),
            timestamp,
            suggested_fee_recipient,
        );
        let evm_env = evm_config
            .next_evm_env(parent, &attributes)
            .map_err(|e| BuildError::Builder(format!("next_evm_env: {e}")))?;

        // Drive the prefix through the real block builder, then take its state
        // WITHOUT `finish`: that applies the pre-execution changes exactly once
        // and leaves `state` at the mid-block point appended txs continue from.
        let mut cumulative_gas_used: Vec<u64> = Vec::with_capacity(prefix_txs.len());
        let mut group = ExecutionGroupState::default();
        let cache = {
            let mut builder = evm_config
                .builder_for_next_block(state.database_mut(), parent, attributes)
                .map_err(|e| BuildError::Builder(format!("builder_for_next_block: {e}")))?;
            builder
                .apply_pre_execution_changes()
                .map_err(|e| BuildError::Builder(format!("apply_pre_execution_changes: {e}")))?;
            for (idx, raw) in prefix_txs.iter().enumerate() {
                // The builder's own per-tx figure, so a reopened prefix reports
                // the gas the block it rebuilds actually holds.
                let recovered = recover_tx(raw, idx)?;
                let next_group = group
                    .after(recovered.inner())
                    .map_err(|msg| BuildError::ExecuteTx {
                        idx,
                        msg: msg.into(),
                    })?
                    .0;
                let gas =
                    builder
                        .execute_transaction(recovered)
                        .map_err(|e| BuildError::ExecuteTx {
                            idx,
                            msg: e.to_string(),
                        })?;
                cumulative_gas_used.push(
                    cumulative_gas_used
                        .last()
                        .copied()
                        .unwrap_or(0)
                        .saturating_add(gas.tx_gas_used()),
                );
                group = next_group;
            }
            builder.evm_mut().take_state_cache()
        };
        state.merge(cache);

        Ok(Self {
            provider,
            evm_config: evm_config.clone(),
            parent_hash,
            evm_env,
            state,
            applied: prefix_txs.len(),
            cumulative_gas_used,
            group,
        })
    }

    /// Gas the applied txs have used, the same total the block builder holds.
    /// The block's remaining room is measured against it.
    #[must_use]
    pub fn gas_used(&self) -> u64 {
        self.cumulative_gas_used.last().copied().unwrap_or(0)
    }

    /// The block's gas limit, the header rule's.
    #[must_use]
    pub fn gas_limit(&self) -> u64 {
        self.evm_env.block.gas_limit.to()
    }

    /// Materialize a local plan using this draft's execution environment.
    pub fn materialize(
        &self,
        plan: &eez_protocol::system_tx::PlannedTransaction,
    ) -> Result<Bytes, String> {
        plan.at_position(self.evm_env.block.gas_limit.to(), self.gas_used())
    }

    /// Independently reconstruct accepted transaction bytes from actual prefix gas.
    /// A refused group may have partially extended the draft; only the accepted
    /// plans are reconstructed, using the gas preceding their original positions.
    pub fn materialize_prefix(
        &self,
        plans: &[eez_protocol::system_tx::PlannedTransaction],
    ) -> Result<Vec<Bytes>, String> {
        if plans.len() > self.applied {
            return Err("canonical plans exceed the executed prefix".into());
        }
        plans
            .iter()
            .enumerate()
            .map(|(index, plan)| {
                let prior = if index == 0 {
                    0
                } else {
                    *self
                        .cumulative_gas_used
                        .get(index - 1)
                        .ok_or("canonical plans exceed the executed prefix")?
                };
                plan.at_position(self.evm_env.block.gas_limit.to(), prior)
            })
            .collect()
    }

    /// Execute one raw EIP-2718 tx with full real-STF semantics and commit it,
    /// extending the prefix by one.
    ///
    /// # Errors
    ///
    /// See [`BuildError`].
    pub fn execute_tx(&mut self, raw: &Bytes) -> Result<TxOutcome, BuildError> {
        let gas_used = self.gas_used();
        let outcome = execute_and_commit(
            &self.evm_config,
            &mut self.state,
            &self.evm_env,
            raw,
            self.applied,
            gas_used,
            &mut self.group,
        )?;
        self.applied += 1;
        self.cumulative_gas_used
            .push(gas_used.saturating_add(outcome.gas_used));
        Ok(outcome)
    }

    /// Open a throwaway fork of this state: a fresh state over the same parent
    /// state provider, preloaded with a clone of this state's cache and
    /// running the same env. Nothing executed on the fork touches the block.
    ///
    /// # Errors
    ///
    /// See [`BuildError`].
    pub fn fork(&mut self) -> Result<SyncBlockFork, BuildError> {
        let state = open_draft_state(
            self.provider.as_ref(),
            self.parent_hash,
            self.state.cache().clone(),
        )?;
        Ok(SyncBlockFork {
            evm_config: self.evm_config.clone(),
            evm_env: self.evm_env.clone(),
            state,
            applied: self.applied,
            gas_used: self.gas_used(),
            group: self.group,
        })
    }
}

/// Restore point of a [`SyncBlockFork`]. The cache holds every state effect a
/// rollback undoes; `applied` and `gas_used` ride along so both rewind too.
#[derive(Debug)]
pub struct ForkSnapshot {
    cache: Cache,
    applied: usize,
    gas_used: u64,
    group: ExecutionGroupState,
}

/// A throwaway copy of a [`SyncBlockState`] for simulation: probes and source
/// sims run here, and only their accepted effects are appended to the real
/// block.
pub struct SyncBlockFork {
    evm_config: EezEvmConfig,
    evm_env: EvmEnvFor<EezEvmConfig>,
    state: SimState,
    applied: usize,
    gas_used: u64,
    group: ExecutionGroupState,
}

impl std::fmt::Debug for SyncBlockFork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncBlockFork")
            .field("applied", &self.applied)
            .field("gas_used", &self.gas_used)
            .finish_non_exhaustive()
    }
}

impl SyncBlockFork {
    /// Materialize a native delivery using this fork's execution environment.
    pub fn materialize(
        &self,
        plan: &eez_protocol::system_tx::NativeTransactionPlan,
    ) -> Result<Bytes, String> {
        plan.at_position(self.evm_env.block.gas_limit.to(), self.gas_used)
    }

    /// Execute one raw EIP-2718 tx on the fork and commit it there.
    ///
    /// # Errors
    ///
    /// See [`BuildError`].
    pub fn execute_tx(&mut self, raw: &Bytes) -> Result<TxOutcome, BuildError> {
        let outcome = execute_and_commit(
            &self.evm_config,
            &mut self.state,
            &self.evm_env,
            raw,
            self.applied,
            self.gas_used,
            &mut self.group,
        )?;
        self.applied += 1;
        self.gas_used = self.gas_used.saturating_add(outcome.gas_used);
        Ok(outcome)
    }

    /// Discover a native delivery's claim at the most gas the block can give a
    /// native tx, without committing state, gas, or group progress. Placeholder
    /// claims can intentionally revert after the inspected inner frame
    /// succeeds. The finalized delivery must still pass [`Self::execute_tx`]'s
    /// full-gas and remaining-gas checks.
    ///
    /// # Errors
    ///
    /// See [`BuildError`].
    pub(crate) fn probe_native_tx(
        &mut self,
        raw: &Bytes,
        inspector: &mut dyn Inspector<EezEvmTypes>,
    ) -> Result<TxOutcome, BuildError> {
        let recovered = recover_tx(raw, self.applied)?.convert::<EezEvmTx>();
        let EezEvmTx::System(mut native) = recovered.inner().clone() else {
            return Err(BuildError::ExecuteTx {
                idx: self.applied,
                msg: "inbound probe requires a native transaction".into(),
            });
        };
        native.gas_limit =
            eez_primitives::system_tx_gas_limit(self.evm_env.block.gas_limit.to(), 0);
        let tx = Recovered::new_unchecked(EezEvmTx::System(native), recovered.signer());
        self.state
            .transact(&self.evm_config, &self.evm_env, &tx, Some(inspector))
            .map(|executed| exec_outcome(executed.result))
            .map_err(|error| match error {
                HandlerError::Database(error) => BuildError::Provider(error.to_string()),
                other => BuildError::ExecuteTx {
                    idx: self.applied,
                    msg: other.to_string(),
                },
            })
    }

    /// Restore point for composition rollback.
    pub fn snapshot(&self) -> ForkSnapshot {
        ForkSnapshot {
            cache: self.state.cache().clone(),
            applied: self.applied,
            gas_used: self.gas_used,
            group: self.group,
        }
    }

    /// Roll back to a [`Self::snapshot`].
    pub fn restore(&mut self, snapshot: ForkSnapshot) {
        self.state.set_cache(snapshot.cache);
        self.applied = snapshot.applied;
        self.gas_used = snapshot.gas_used;
        self.group = snapshot.group;
    }

    /// Raw state + env, for callers that drive their own EVM (a source
    /// simulation threading its inspector through this fork).
    pub fn state_and_env(&mut self) -> (&mut SimState, &EvmEnvFor<EezEvmConfig>) {
        (&mut self.state, &self.evm_env)
    }

    /// The EVM rules the fork runs under.
    pub(super) const fn evm_config(&self) -> &EezEvmConfig {
        &self.evm_config
    }

    /// Takes everything the fork read or wrote.
    pub(super) fn into_cache(self) -> Cache {
        self.state.into_cache()
    }
}

/// The Sync block's candidate commitments: the empty prefix the anchor claims,
/// then one per pair end. Candidate `i` is the Sync block cut short right after
/// effect `i`'s tx group, so a settlement that stops there names the exact block
/// L2 must hold.
///
/// Siblings at one height, not a chain: same parent, number and timestamp, with
/// execution-derived commitments differing per prefix. One becomes canonical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncCandidates {
    /// The candidate the anchor entry claims: the block
    /// holding no transactions, sealed after the pre-block system calls
    /// (EIP-2935 / EIP-4788). An empty Sync block still mutates state, so it is
    /// not the parent's hash.
    pub anchor: B256,
    /// One commitment per pair end, in effect order.
    pub per_effect: Vec<B256>,
}

/// Build the Sync block's candidates by rebuilding it on the empty prefix and on
/// each pair-end prefix of `sync_txs`.
///
/// # Errors
///
/// See [`BuildError`]. Invalid envelopes and incomplete native groups are rejected.
pub fn sync_block_candidates<P>(
    l2_provider: &P,
    evm_config: &EezEvmConfig,
    parent: &SealedHeader<Header>,
    timestamp: u64,
    suggested_fee_recipient: Address,
    sync_txs: &[Bytes],
) -> Result<SyncCandidates, BuildError>
where
    P: StateProviderFactory,
{
    let candidate = |txs: &[Bytes]| {
        build_sync_block(
            l2_provider,
            evm_config,
            parent,
            timestamp,
            suggested_fee_recipient,
            txs,
        )
        .map(|prefix| prefix.header.hash())
    };
    let anchor = candidate(&[])?;
    let transactions = sync_txs
        .iter()
        .enumerate()
        .map(|(idx, raw)| {
            TransactionSigned::decode_2718_exact(raw).map_err(|error| BuildError::DecodeTx {
                idx,
                msg: error.to_string(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let per_effect = eez_protocol::settlement::pair_end_positions(&transactions)
        .map_err(|error| BuildError::Builder(error.into()))?
        .into_iter()
        .map(|p| candidate(&sync_txs[..=p]))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(SyncCandidates { anchor, per_effect })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{SignableTransaction, TxEip4844, TxLegacy};
    use alloy_eips::eip2718::Encodable2718;
    use alloy_network::TxSignerSync;
    use alloy_primitives::{TxKind, U256, address, bytes};
    use alloy_signer_local::PrivateKeySigner;
    use reth_chainspec::{ChainSpecBuilder, MAINNET};
    use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};

    const TIMESTAMP: u64 = 1_012;
    const GAS_LIMIT: u64 = 45_000_000;
    const FEE_RECIPIENT: Address = address!("0000000000000000000000000000000000000f00");
    const BOB: Address = address!("000000000000000000000000000000000000b0b0");
    const STORE: Address = address!("00000000000000000000000000000000005107e0");
    const REVERTER: Address = address!("000000000000000000000000000000000000bad0");

    /// Everything the two execution paths need: one provider, one env, one
    /// tx list.
    struct Fixture {
        provider: MockEthProvider,
        evm_config: EezEvmConfig,
        parent: SealedHeader<Header>,
        txs: Vec<Bytes>,
    }

    fn test_signer() -> PrivateKeySigner {
        PrivateKeySigner::from_bytes(&B256::with_last_byte(7)).expect("test key")
    }

    fn sign_tx(nonce: u64, to: Address, value: U256, gas_limit: u64) -> Bytes {
        let mut tx = TxLegacy {
            chain_id: Some(1),
            nonce,
            gas_price: 1,
            gas_limit,
            to: TxKind::Call(to),
            value,
            input: Bytes::new(),
        };
        let sig = test_signer()
            .sign_transaction_sync(&mut tx)
            .expect("sign test tx");
        let signed = reth_ethereum_primitives::TransactionSigned::new_unhashed(
            reth_ethereum_primitives::Transaction::Legacy(tx),
            sig,
        );
        let mut buf = Vec::new();
        signed.encode_2718(&mut buf);
        Bytes::from(buf)
    }

    /// The fixture on a genesis whose gas limit is `gas_limit`.
    fn fixture(gas_limit: u64) -> Fixture {
        let evm_config = EezEvmConfig::new(Arc::new(
            ChainSpecBuilder::mainnet()
                .genesis(MAINNET.genesis().clone().with_gas_limit(gas_limit))
                .cancun_activated()
                .build(),
        ))
        .unwrap();

        let provider: MockEthProvider = MockEthProvider::new();
        provider.add_account(
            test_signer().address(),
            ExtendedAccount::new(0, U256::from(1_000_000_000_000_000_000_u128)),
        );
        // `SSTORE 1 -> slot 0`, then return the 32-byte word 42: the write makes
        // a repeat call cheap, so gas alone shows whether the prefix chained.
        provider.add_account(
            STORE,
            ExtendedAccount::new(0, U256::ZERO)
                .with_bytecode(bytes!("6001600055602a60005260206000f3")),
        );
        // Revert with `0xdeadbeef`.
        provider.add_account(
            REVERTER,
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(bytes!("63deadbeef6000526004601cfd")),
        );

        let parent = SealedHeader::seal_slow(Header {
            number: 1,
            timestamp: 1_000,
            gas_limit,
            base_fee_per_gas: Some(0),
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..Default::default()
        });

        let txs = vec![
            sign_tx(0, BOB, U256::from(1), 21_000),
            sign_tx(1, STORE, U256::ZERO, 100_000),
            sign_tx(2, REVERTER, U256::ZERO, 100_000),
            sign_tx(3, STORE, U256::ZERO, 100_000),
            sign_tx(4, BOB, U256::from(1), 21_000),
        ];

        Fixture {
            provider,
            evm_config,
            parent,
            txs,
        }
    }

    impl Fixture {
        fn build(&self, txs: &[Bytes]) -> BuiltSyncBlock {
            build_sync_block(
                &self.provider,
                &self.evm_config,
                &self.parent,
                TIMESTAMP,
                FEE_RECIPIENT,
                txs,
            )
            .expect("build sync block")
        }

        fn open(&self, prefix: &[Bytes]) -> SyncBlockState {
            SyncBlockState::open(
                Arc::new(self.provider.clone()),
                &self.evm_config,
                &self.parent,
                TIMESTAMP,
                FEE_RECIPIENT,
                prefix,
            )
            .expect("open prefix state")
        }

        /// Gas charged to each tx INSIDE `build_sync_block`, read off the header
        /// of every tx prefix — the arbiter the block itself agrees with.
        fn builder_gas(&self) -> Vec<u64> {
            let cumulative: Vec<u64> = (0..=self.txs.len())
                .map(|k| self.build(&self.txs[..k]).header.gas_used)
                .collect();
            cumulative.windows(2).map(|w| w[1] - w[0]).collect()
        }
    }

    /// On a block whose gas limit is below the native gas cap, an inbound
    /// delivery on reduced gas is probed, accepted and built: its reference
    /// run gets the most gas the block can give, not the cap.
    #[test]
    fn an_inbound_delivery_fits_a_block_below_the_native_gas_cap() {
        const SMALL_GAS_LIMIT: u64 = 10_000_000;
        let f = fixture(SMALL_GAS_LIMIT);
        let transfer = f.txs[0].clone();
        let mut draft = f.open(std::slice::from_ref(&transfer));
        let delivery = Bytes::from(
            eez_primitives::EezTxEnvelope::from(eez_primitives::SystemTransaction {
                chain_id: 1,
                source_hash: B256::repeat_byte(1),
                gas_limit: eez_primitives::system_tx_gas_limit(SMALL_GAS_LIMIT, draft.gas_used()),
                to: eez_primitives::EEZL2_ADDRESS,
                value: U256::ZERO,
                input: Bytes::from(eez_primitives::EXECUTE_INCOMING_SELECTOR.to_vec()),
            })
            .encoded_2718(),
        );
        let mut inspector = crate::local::slot::ProbeInspector::new(eez_primitives::EEZL2_ADDRESS);
        let probe = draft
            .fork()
            .unwrap()
            .probe_native_tx(&delivery, &mut inspector)
            .unwrap();
        assert!(probe.success);
        assert!(draft.execute_tx(&delivery).unwrap().success);
        assert_eq!(f.build(&[transfer, delivery]).tx_successes, [true, true]);
    }

    #[test]
    fn sync_build_and_incremental_execution_reject_blobs_before_spending_nonce() {
        let f = fixture(GAS_LIMIT);
        let mut tx = TxEip4844 {
            chain_id: 1,
            gas_limit: 21_000,
            max_fee_per_gas: 1,
            max_fee_per_blob_gas: 1,
            blob_versioned_hashes: vec![B256::repeat_byte(1)],
            to: BOB,
            ..Default::default()
        };
        let signature = test_signer().sign_transaction_sync(&mut tx).unwrap();
        let tx: reth_ethereum_primitives::TransactionSigned = tx.into_signed(signature).into();
        let raw = Bytes::from(tx.encoded_2718());
        let mut prefix = f.open(&[]);
        let mut fork = prefix.fork().unwrap();
        for result in [
            build_sync_block(
                &f.provider,
                &f.evm_config,
                &f.parent,
                TIMESTAMP,
                FEE_RECIPIENT,
                std::slice::from_ref(&raw),
            )
            .map(|_| ()),
            SyncBlockState::open(
                Arc::new(f.provider.clone()),
                &f.evm_config,
                &f.parent,
                TIMESTAMP,
                FEE_RECIPIENT,
                std::slice::from_ref(&raw),
            )
            .map(|_| ()),
            prefix.execute_tx(&raw).map(|_| ()),
            fork.execute_tx(&raw).map(|_| ()),
        ] {
            assert!(
                matches!(&result, Err(BuildError::ExecuteTx { idx: 0, msg }) if msg == "EIP-4844 transactions are disabled"),
                "expected L2 blob rejection, got {result:?}"
            );
        }
        assert!(prefix.execute_tx(&f.txs[0]).unwrap().success);
        assert!(fork.execute_tx(&f.txs[0]).unwrap().success);
    }

    /// THE equivalence guard: appending txs to a live [`SyncBlockState`]
    /// executes them exactly as `build_sync_block`'s block builder does. Gas is
    /// the witness — it is state-dependent (the second `SSTORE` is ~20k cheaper
    /// only if the first one's write is visible), so equal per-tx gas plus
    /// equal receipt status means both paths ran the same STF over the same
    /// intermediate states.
    #[test]
    fn prefix_state_execution_matches_build_sync_block() {
        let f = fixture(GAS_LIMIT);
        let full = f.build(&f.txs);
        assert_eq!(
            full.tx_successes,
            vec![true, true, false, true, true],
            "receipt statuses, including the reverting tx",
        );
        let builder_gas = f.builder_gas();
        // Ground truth, so the comparisons below can't pass on empty numbers.
        assert_eq!(builder_gas[0], 21_000, "plain transfer");

        let mut prefix = f.open(&[]);
        let outcomes: Vec<TxOutcome> = f
            .txs
            .iter()
            .map(|raw| prefix.execute_tx(raw).expect("execute on prefix"))
            .collect();

        for (idx, outcome) in outcomes.iter().enumerate() {
            assert_eq!(
                outcome.success, full.tx_successes[idx],
                "tx #{idx} status disagrees with the built block",
            );
            assert_eq!(
                outcome.gas_used, builder_gas[idx],
                "tx #{idx} gas disagrees with the built block",
            );
        }

        // A revert is an outcome, not an error, and carries its data.
        assert_eq!(outcomes[2].output, bytes!("deadbeef"));
        assert_eq!(U256::from_be_slice(&outcomes[1].output), U256::from(42));
        // Non-vacuous: the repeat SSTORE is cheap ONLY because the first one is
        // visible, so this comparison fails if `open` restarts from the parent.
        assert!(
            outcomes[1].gas_used > outcomes[3].gas_used + 15_000,
            "prefix must chain: {} vs {}",
            outcomes[1].gas_used,
            outcomes[3].gas_used,
        );
    }

    /// On a chain with a Gnosis fork, the Sync block built on the fork block
    /// is the first EEZ-era block: its `prevRandao` is hashed from the fork
    /// block's, and it pays the first exits when it closes, so no block is
    /// built while the deposit contract refuses them.
    #[test]
    fn the_sync_block_on_the_fork_block_follows_the_gnosis_fork_rules() {
        use eez_gnosis_fork::{
            GnosisFork, GnosisForkConfig, Transition,
            testing::{TestValidator, encode_state},
        };

        const FORK_TIMESTAMP: u64 = 1_800_000_155;
        const DEPOSIT: Address = address!("0b98057ea310f4d31f2a452b414647007d1645d9");
        const CLAIM: Address = address!("00000000000000000000000000000000000c1a13");

        let config = GnosisForkConfig {
            fork_timestamp: FORK_TIMESTAMP,
            exits_per_block: 16,
            bls_claim_contract: CLAIM,
            deposit_contract: DEPOSIT,
            randao_domain: B256::repeat_byte(0xd0),
        };
        let fork = GnosisFork::new(config, 0, FORK_TIMESTAMP - 5).unwrap();
        // One validator, paid to Bob.
        let mut to_bob = [0u8; 32];
        to_bob[0] = 1;
        to_bob[12..].copy_from_slice(BOB.as_slice());
        let frozen_state = encode_state(16 * 1000 + 3, &[TestValidator::new(1, to_bob, 5)]);
        let chain_spec = Arc::clone(fixture(GAS_LIMIT).evm_config.chain_spec());
        let forked = EezEvmConfig::with_gnosis_transition(
            Arc::clone(&chain_spec),
            Some(Arc::new(Transition::new(fork, &frozen_state).unwrap())),
        )
        .unwrap();
        let plain = EezEvmConfig::with_gnosis_transition(chain_spec, None).unwrap();

        // The fork block, on the Gnosis grid.
        let fork_block = SealedHeader::seal_slow(Header {
            number: 0,
            timestamp: FORK_TIMESTAMP - 5,
            mix_hash: B256::repeat_byte(0x22),
            gas_limit: GAS_LIMIT,
            base_fee_per_gas: Some(0),
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..Default::default()
        });
        let build = |evm_config: &EezEvmConfig, deposit_code: Bytes| {
            let provider: MockEthProvider = MockEthProvider::new();
            provider.add_account(
                DEPOSIT,
                ExtendedAccount::new(0, U256::ZERO).with_bytecode(deposit_code),
            );
            build_sync_block(
                &provider,
                evm_config,
                &fork_block,
                FORK_TIMESTAMP,
                FEE_RECIPIENT,
                &[],
            )
        };
        // A deposit contract that accepts every call, and one that reverts.
        let accepting = bytes!("00");
        let refusing = bytes!("63deadbeef6000526004601cfd");

        let first = build(&forked, accepting).expect("the exits are paid");
        assert_eq!(first.header.number, 1);
        assert_eq!(first.header.timestamp, FORK_TIMESTAMP);
        assert_eq!(
            first.header.mix_hash,
            fork.prev_randao(B256::ZERO, B256::repeat_byte(0x22))
        );

        let error = build(&forked, refusing.clone()).expect_err("the exits are not paid");
        assert!(error.to_string().contains(&DEPOSIT.to_string()), "{error}");

        // A chain without the fork calls no deposit contract and chains no
        // `prevRandao`.
        let unforked = build(&plain, refusing).expect("no exits to pay");
        assert_eq!(unforked.header.mix_hash, B256::ZERO);
    }

    /// The anchor's candidate is the Sync block sealed over NO transactions —
    /// not the parent, which an empty block still differs from because the
    /// pre-block system calls write state.
    #[test]
    fn the_anchor_candidate_is_the_empty_prefix_not_the_parent() {
        let f = fixture(GAS_LIMIT);
        let candidates = sync_block_candidates(
            &f.provider,
            &f.evm_config,
            &f.parent,
            TIMESTAMP,
            FEE_RECIPIENT,
            &f.txs,
        )
        .expect("candidates");

        assert_eq!(
            candidates.anchor,
            f.build(&[]).header.hash(),
            "the anchor claims the block holding no transactions",
        );
        assert_ne!(
            candidates.anchor,
            f.parent.hash(),
            "an empty Sync block is still a new block, not its parent",
        );
        // Every candidate is a DIFFERENT block at the same height, so the anchor
        // is not merely a duplicate of the first pair end.
        assert!(
            !candidates.per_effect.contains(&candidates.anchor),
            "the empty prefix is distinct from every transaction prefix",
        );
        assert!(
            candidates.per_effect.is_empty(),
            "ordinary transactions without native loads create no effect checkpoints",
        );
    }

    /// `open(prefix)` lands on the state the block builder holds at that tx:
    /// executing tx k over prefix `[0..k]` reproduces tx k's in-block outcome
    /// for every k — builder-executed prefix, `transact`-executed tail.
    #[test]
    fn prefix_open_matches_the_same_position_in_the_block() {
        let f = fixture(GAS_LIMIT);
        let full = f.build(&f.txs);
        let builder_gas = f.builder_gas();

        for (k, raw) in f.txs.iter().enumerate() {
            let outcome = f.open(&f.txs[..k]).execute_tx(raw).expect("execute tx k");
            assert_eq!(outcome.success, full.tx_successes[k], "tx #{k} status");
            assert_eq!(outcome.gas_used, builder_gas[k], "tx #{k} gas");
        }
    }

    /// A fork sees the prefix but never writes back to it, and `restore` is a
    /// real restore point — for the cache and for the tx position.
    #[test]
    fn fork_is_isolated_and_snapshot_restore_rewinds() {
        let f = fixture(GAS_LIMIT);
        let builder_gas = f.builder_gas();
        let mut prefix = f.open(&f.txs[..1]);

        let mut fork = prefix.fork().expect("fork");
        let on_fork = fork.execute_tx(&f.txs[1]).expect("execute on fork");
        assert_eq!(on_fork.gas_used, builder_gas[1]);

        // The fork's write never reached the block: the same tx still applies
        // to the prefix, with the same result.
        let on_block = prefix.execute_tx(&f.txs[1]).expect("execute on prefix");
        assert_eq!(on_block, on_fork, "fork must not advance the block");

        let snapshot = fork.snapshot();
        let applied_before = fork.applied;
        let first = fork.execute_tx(&f.txs[2]).expect("probe run");
        fork.restore(snapshot);
        assert_eq!(
            fork.applied, applied_before,
            "restore must rewind the tx position with the cache",
        );
        let second = fork.execute_tx(&f.txs[2]).expect("replay after restore");
        assert_eq!(first, second, "restore must rewind the probe's effects");
        assert!(!first.success);

        // Non-vacuous: without the rewind the nonce is spent and the EVM rejects
        // the replay outright.
        assert!(
            fork.execute_tx(&f.txs[2]).is_err(),
            "a spent nonce must be rejected — the restore above is what makes \
             the replay legal",
        );
    }

    /// Block gas is the drain's accept budget, so a fork must start from the
    /// block's total and a rollback must give it back.
    #[test]
    fn fork_inherits_and_restores_gas_used() {
        let f = fixture(GAS_LIMIT);
        let builder_gas = f.builder_gas();

        let mut prefix = f.open(&f.txs[..2]);
        let inherited = builder_gas[0] + builder_gas[1];
        assert_eq!(
            prefix.gas_used(),
            inherited,
            "a reopened prefix reports the gas the block builder charged",
        );

        let mut fork = prefix.fork().expect("fork");
        assert_eq!(
            fork.gas_used, inherited,
            "a fork starts at the block's total"
        );

        let snapshot = fork.snapshot();
        fork.execute_tx(&f.txs[2]).expect("probe run");
        assert_eq!(fork.gas_used, inherited + builder_gas[2]);
        fork.restore(snapshot);
        assert_eq!(
            fork.gas_used, inherited,
            "restore must rewind the gas with the cache",
        );

        // The fork's spend never reached the block.
        assert_eq!(prefix.gas_used(), inherited);
        prefix.execute_tx(&f.txs[2]).expect("execute on prefix");
        assert_eq!(prefix.gas_used(), inherited + builder_gas[2]);
    }

    /// A reverted tx still burns its gas in the block, so the drain must count
    /// it — `txs[2]` reverts and is charged all the same.
    #[test]
    fn reverted_txs_are_charged_to_the_block() {
        let f = fixture(GAS_LIMIT);
        let mut prefix = f.open(&[]);
        for raw in &f.txs {
            prefix.execute_tx(raw).expect("execute on prefix");
        }
        assert_eq!(
            prefix.gas_used(),
            f.build(&f.txs).header.gas_used,
            "the live prefix and the built block must agree on block gas",
        );
    }
}
