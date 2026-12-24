//! Slot-scoped target-execution contexts for chained-interstate composition.
//!
//! Both implement [`TargetExecutionSession`], but neither approximates the
//! protocol: each runs the real contract path the chain will run.
//!
//! - [`L1TargetSession`] replays `EEZ._processL2ToL1Calls`' frames
//!   (`EEZ.sol:1143-1222`) over an [`L1SlotState`] pinned at drain start,
//!   committing every surviving effect so later simulations in the same slot
//!   observe it.
//! - [`InboundL2TargetSession`] executes the canonical delivery system tx on
//!   a fork of the Sync block under construction and reads the claim off the
//!   real `EEZL2 → proxy` frame (`EEZL2.sol:615-618`) captured by
//!   [`ProbeInspector`]. A read has no delivery: [`execute_read`] runs it on
//!   the same fork.
//!
//! Both reject a call that targets their own manager before running it, as
//! `EEZBase._validateCallDestination` (`EEZBase.sol:404-406`) does on chain.

use std::sync::Arc;

use alloy_consensus::Header;
use alloy_eips::{BlockNumHash, eip2718::Encodable2718 as _};
use alloy_primitives::{Address, Bytes, U256};
use alloy_sol_types::SolCall;
use eez_evm::{EezEvmConfig, EezEvmTypes};
use eez_l1::BundleTarget;
use eez_timing::L1BlockRef;
use evm2::{
    EvmFeatures, Inspector, InspectorConfig, TxResultWithState,
    evm::Cache,
    interpreter::{Interpreter, Message, MessageKind, MessageResult},
    registry::HandlerError,
};
use reth_evm::{ConfigureEvm, EvmEnvFor, NextBlockEnvAttributes};
use reth_primitives_traits::{RecoveredBlock, SealedHeader};

use eez_protocol::abi::{
    L2ToL1CallSol, authorizedProxiesCall, computeCrossChainProxyAddressCall,
    createCrossChainProxyCall, executeOnBehalfCall,
};
use eez_protocol::entries::{InboundSidecar, IncomingEntry};
use eez_protocol::system_tx::{SystemTxContext, build_inbound_system_txs};
use eez_protocol::{
    CallMode, CompositionBuilder, ExecutionOutcome, ExecutionRequest, ExecutorError,
    ExecutorResult, RollupId, SessionSnapshot, TargetExecutionSession,
};

use super::build::{BuildError, ForkSnapshot, SyncBlockFork, SyncBlockState};
use super::client::LocalChainClient;
use super::provider::StateSnapshotProvider;
use super::session::{DIRECT_CALL_GAS_LIMIT, evm_err, provider_err};
use super::sim::{
    SimState, disable_checks, disable_tx_gas_caps, reset_frame_caller_nonce, synthetic_call,
};

/// The concrete local clients slot-scoped composition needs, alongside the
/// type-erased `ChainClient` views on the wiring. `l1_entry` is the same
/// instance the wiring's rollups map holds (they must share one overlay
/// channel); `l2_entry` is the dedicated L2 ENTRY client (the map holds the
/// L2 follower). The erased trait hides the simulation surfaces
/// ([`L1SlotState`], [`LocalChainClient::simulate_source_tx_on`]) the drain
/// drives.
///
/// L2's two instances have SEPARATE overlay channels, so during an outbound
/// composition a nested call from the L1 target back into L2 re-enters through
/// the rollups-map FOLLOWER client and opens its session unseeded — it cannot
/// peek the snapshot `l2_entry`'s source sim pushed. Harmless today because
/// nested compositions are shape-gated to eviction; supporting them requires
/// unifying the two L2 clients' channels first.
#[derive(Debug, Clone)]
pub struct LocalComposeClients {
    /// L1 entry client — the state the outbound manager frames run on.
    pub l1_entry: Arc<LocalChainClient>,
    /// L2 entry client — the chain whose Sync block is under construction.
    pub l2_entry: Arc<LocalChainClient>,
}

/// Gas cap for the manager's `computeCrossChainProxyAddress` /
/// `authorizedProxies` view frames.
const VIEW_CALL_GAS_LIMIT: u64 = 1_000_000;

/// `CrossChainProxy.executeOnBehalf`'s `callGas` argument. Zero forwards all
/// remaining gas — the only shape the protocol emits (`USE_GAS_LEFT` off).
const ZERO_CALL_GAS: u64 = 0;

fn encoding_err(msg: impl Into<String>) -> ExecutorError {
    ExecutorError::Encoding(msg.into())
}

/// `EEZBase._validateCallDestination`: a forwarded call must not target its own
/// manager, which would re-enter it with the proxy's authorized identity.
fn reject_manager_destination(target: Address, manager: Address) -> ExecutorResult<()> {
    if target == manager {
        // `Encoding` so `sim_error_is_poison` evicts the tx: the chain rejects
        // this call on every attempt.
        return Err(encoding_err(format!(
            "cross-chain call targets its own manager {manager}; the protocol rejects it with EEZDestinationForbidden"
        )));
    }
    Ok(())
}

/// Classify a `transact` failure. A database read failure is transient, and an
/// insufficient target balance is state-dependent; other validation failures
/// are properties of the transaction (`Evm` ⇒ poison).
pub(super) fn transact_err(e: HandlerError) -> ExecutorError {
    match e {
        HandlerError::Database(db) => provider_err(db),
        HandlerError::InsufficientFunds { fee, balance } => ExecutorError::InsufficientFunds {
            available: balance,
            required: fee,
        },
        other => evm_err(other),
    }
}

/// The same split for the block-fork path: `BuildError::Provider` is the store,
/// everything else is the tx.
fn fork_err(e: BuildError) -> ExecutorError {
    match e {
        provider @ BuildError::Provider(_) => provider_err(provider),
        BuildError::Capacity => ExecutorError::Capacity,
        other => evm_err(other),
    }
}

// ── L1 state ─────────────────────────────────────────────────────

/// Slot-scoped simulated L1: an anchor header pinned at drain start plus the
/// accumulated cache of every effect committed this slot (manager frames and
/// inbound source sims).
///
/// The anchor never moves during a drain: a live bundle must land in its
/// immediate child at the bound timestamp. A moving base would make claims
/// depend on wall-clock arrival order (design §5, "L1 base drift").
#[derive(Debug)]
pub struct L1SlotState {
    /// The L1 parent the slot's bundle is built on; every fork opens its state here.
    pub anchor: SealedHeader<Header>,
    /// Effects committed by surviving transactions, seeded into each fork.
    pub cache: Cache,
}

/// Why [`L1SlotState::open`] does not pin an L1 parent.
#[derive(Debug, thiserror::Error)]
pub enum L1ParentError {
    /// This L1 node's chain could not be read.
    #[error("reading this L1 node failed: {0}")]
    Read(ExecutorError),
    /// The parent is not this L1 node's best block.
    #[error("this L1 node's best block is #{} {}", .best.number, .best.hash)]
    NotBest { best: BlockNumHash },
}

impl L1SlotState {
    /// Pin `parent` with an empty effect cache, if it is the client's best
    /// block.
    ///
    /// # Errors
    ///
    /// [`L1ParentError::NotBest`] names this L1 node's best block when it is
    /// another.
    pub fn open(client: &LocalChainClient, parent: L1BlockRef) -> Result<Self, L1ParentError> {
        let headers = &client.chain_provider().headers;
        let read =
            |e: Box<dyn std::error::Error + Send + Sync>| L1ParentError::Read(provider_err(e));
        let best_number = headers.best_block_number().map_err(read)?;
        let best = headers
            .header_by_number(best_number)
            .map_err(read)?
            .map(SealedHeader::seal_slow)
            .ok_or_else(|| read(format!("no header at its best block #{best_number}").into()))?;
        if best.num_hash() != BlockNumHash::new(parent.number, parent.hash) {
            return Err(L1ParentError::NotBest {
                best: best.num_hash(),
            });
        }
        tracing::debug!(
            block = parent.number,
            hash = %parent.hash,
            "L1 state anchored for this slot"
        );
        Ok(Self {
            anchor: best,
            cache: Cache::default(),
        })
    }

    /// Anchor post-state preloaded with `seed`, plus the plain EVM env of the
    /// block `target` pins, so a call reads the block number and timestamp it
    /// settles with. The state then also holds the writes that block starts
    /// with. Every fork of this state opens through here.
    fn open_state(
        &self,
        client: &LocalChainClient,
        target: BundleTarget,
        seed: Cache,
    ) -> ExecutorResult<(SimState, EvmEnvFor<EezEvmConfig>)> {
        let provider = client.chain_provider();
        let state_prov = provider
            .provider
            .state_by_block_hash(self.anchor.hash())
            .map_err(provider_err)?;
        let evm_config = &provider.evm_config;
        let evm_env = match target {
            BundleTarget::Exact { timestamp, .. } => evm_config.next_evm_env(
                self.anchor.header(),
                &NextBlockEnvAttributes {
                    timestamp,
                    suggested_fee_recipient: self.anchor.beneficiary,
                    prev_randao: self.anchor.mix_hash,
                    gas_limit: self.anchor.gas_limit,
                    slot_number: None,
                    parent_beacon_block_root: None,
                    withdrawals: None,
                    extra_data: Bytes::new(),
                },
            ),
            // A target without a timestamp inherits the anchor's env.
            BundleTarget::NextBlock | BundleTarget::ExactBlock { .. } => {
                evm_config.evm_env(self.anchor.header())
            }
        }
        .map_err(evm_err)?;
        let mut state = SimState::new(state_prov, seed);
        if matches!(target, BundleTarget::Exact { .. }) {
            state
                .start_block(evm_config, &evm_env, self.anchor.hash())
                .map_err(transact_err)?;
        }
        Ok((state, evm_env))
    }

    /// Open a fork of this state for an inbound SOURCE simulation: anchor
    /// post-state preloaded with the accumulated effect cache, plus the plain
    /// EVM env of `target`'s block (`simulate_source_tx_on` applies its own
    /// source-sim cfg tweaks; the manager-frame tweaks stay out of it).
    ///
    /// # Errors
    ///
    /// Returns [`ExecutorError::Provider`] when the anchor state cannot be
    /// opened, [`ExecutorError::Evm`] when env construction fails.
    pub fn fork_state(
        &self,
        client: &LocalChainClient,
        target: BundleTarget,
    ) -> ExecutorResult<(SimState, EvmEnvFor<EezEvmConfig>)> {
        self.open_state(client, target, self.cache.clone())
    }
}

// ── L1 manager execution ─────────────────────────────────────────

/// Target-chain session that replays `EEZ._processL2ToL1Calls`' frames on a fork of
/// the [`L1SlotState`].
///
/// ## Checkpoint payload contract
///
/// [`checkpoint`](TargetExecutionSession::checkpoint) returns a boxed
/// [`Cache`] and nothing else. The drain relies on that: it reclaims the
/// session through `CompositionBuilder::take_sessions`, calls `checkpoint()`,
/// downcasts to `Cache`, and commits it into `L1SlotState::cache` on
/// survivor-accept. Changing the payload type breaks that hand-off.
pub struct L1TargetSession {
    client: Arc<LocalChainClient>,
    evm_config: EezEvmConfig,
    state: SimState,
    evm_env: EvmEnvFor<EezEvmConfig>,
    manager: Address,
    chain_id: u64,
}

impl std::fmt::Debug for L1TargetSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("L1TargetSession")
            .field("manager", &self.manager)
            .field("chain_id", &self.chain_id)
            .finish_non_exhaustive()
    }
}

impl L1TargetSession {
    /// Fork the L1 state: open the anchor's post-state seeded with the state's
    /// accumulated cache, under the manager-frame EVM env of `target`'s block.
    ///
    /// The balance check stays ON — escrowed value must really be payable from
    /// the manager's balance, exactly as on-chain.
    ///
    /// # Errors
    ///
    /// Returns [`ExecutorError::Provider`] when the anchor state cannot be
    /// opened, [`ExecutorError::Evm`] when env construction fails.
    pub fn new(
        state: &L1SlotState,
        client: Arc<LocalChainClient>,
        target: BundleTarget,
    ) -> ExecutorResult<Self> {
        let (state, mut evm_env) = state.open_state(&client, target, state.cache.clone())?;
        let chain_id = evm_env.version.chain_id;
        // Synthetic frames carry no fee market and no EOA sender; the balance
        // check is deliberately left on so escrow value is real.
        evm_env
            .version
            .features
            .remove(EvmFeatures::BASE_FEE_CHECK | EvmFeatures::EIP3607 | EvmFeatures::NONCE_CHECK);
        disable_tx_gas_caps(&mut evm_env);

        let evm_config = client.chain_provider().evm_config.clone();
        let manager = client.manager_address();
        Ok(Self {
            client,
            evm_config,
            state,
            evm_env,
            manager,
            chain_id,
        })
    }

    /// Clamp a frame's gas to the anchor block's gas limit — the EVM rejects a
    /// caller gas limit above it, and real L1 execution has no more either
    /// (chiado's block limit is well below `DIRECT_CALL_GAS_LIMIT`).
    fn frame_gas(&self, requested: u64) -> u64 {
        requested.min(self.evm_env.block.gas_limit.saturating_to())
    }

    /// Run one synthetic frame against the manager. `commit` keeps its writes
    /// on the fork; a view frame drops them.
    fn manager_frame(
        &mut self,
        data: Vec<u8>,
        gas_limit: u64,
        commit: bool,
    ) -> ExecutorResult<Bytes> {
        let call = synthetic_call(
            self.chain_id,
            Address::ZERO,
            self.manager,
            data.into(),
            U256::ZERO,
            self.frame_gas(gas_limit),
        );
        let TxResultWithState {
            result,
            mut pending_state,
            ..
        } = self
            .state
            .transact(&self.evm_config, &self.evm_env, &call, None)
            .map_err(transact_err)?;
        if !result.is_success() {
            return Err(encoding_err(format!(
                "manager frame reverted on {}: {}",
                self.manager, result.output
            )));
        }
        if commit {
            reset_frame_caller_nonce(&mut pending_state, Address::ZERO);
            self.state.commit(&pending_state);
        }
        Ok(result.output)
    }

    /// Run a read-only manager frame and drop its state.
    fn view_call(&mut self, data: Vec<u8>) -> ExecutorResult<Bytes> {
        self.manager_frame(data, VIEW_CALL_GAS_LIMIT, false)
    }

    /// `EEZBase.sol:250` — `computeCrossChainProxyAddress(source, sourceRollup)`.
    fn proxy_address(
        &mut self,
        source: Address,
        source_rollup: RollupId,
    ) -> ExecutorResult<Address> {
        let out = self.view_call(
            computeCrossChainProxyAddressCall {
                originalAddress: source,
                originalRollupId: source_rollup.0,
            }
            .abi_encode(),
        )?;
        computeCrossChainProxyAddressCall::abi_decode_returns(&out)
            .map_err(|e| encoding_err(format!("decode computeCrossChainProxyAddress: {e}")))
    }

    /// `EEZBase.sol:222` — `authorizedProxies[proxy].isProxy`.
    fn is_authorized_proxy(&mut self, proxy: Address) -> ExecutorResult<bool> {
        let out = self.view_call(authorizedProxiesCall { proxy }.abi_encode())?;
        authorizedProxiesCall::abi_decode_returns(&out)
            .map(|info| info.isProxy)
            .map_err(|e| encoding_err(format!("decode authorizedProxies: {e}")))
    }

    /// `EEZBase.sol:231` — the permissionless CREATE2 deployment + registration
    /// the manager performs itself when the proxy is missing.
    fn create_proxy(&mut self, source: Address, source_rollup: RollupId) -> ExecutorResult<()> {
        let calldata = createCrossChainProxyCall {
            originalAddress: source,
            originalRollupId: source_rollup.0,
        }
        .abi_encode();
        self.manager_frame(calldata, DIRECT_CALL_GAS_LIMIT, true)
            .map_err(|e| {
                encoding_err(format!(
                    "createCrossChainProxy({source}, {source_rollup}): {e}"
                ))
            })?;
        tracing::debug!(%source, %source_rollup, "L1 state: proxy created");
        Ok(())
    }
}

impl TargetExecutionSession for L1TargetSession {
    fn execute(
        &mut self,
        req: ExecutionRequest,
        dispatcher: &mut CompositionBuilder,
    ) -> ExecutorResult<ExecutionOutcome> {
        reject_manager_destination(req.target_address, self.manager)?;
        let is_static = req.call_mode == CallMode::Static;

        let proxy = self.proxy_address(req.source_address, req.source_rollup_id)?;
        if !self.is_authorized_proxy(proxy)? {
            self.create_proxy(req.source_address, req.source_rollup_id)?;
        }

        // The manager frame: the proxy sees `msg.sender == manager` and
        // forwards value + data to the target (`CrossChainProxy.sol:50-64`).
        let calldata = executeOnBehalfCall {
            destination: req.target_address,
            callGas: ZERO_CALL_GAS,
            data: req.data.clone(),
        }
        .abi_encode();
        let call = synthetic_call(
            self.chain_id,
            self.manager,
            proxy,
            calldata.into(),
            req.value,
            self.frame_gas(DIRECT_CALL_GAS_LIMIT),
        );

        // Inspected so a nested proxy call inside the target is recorded; the
        // accept-time shape gate turns it into a precise eviction. The
        // outermost frame is skipped: it targets an authorized proxy itself,
        // and intercepting it would re-dispatch the very frame that IS the
        // dispatch.
        let mut inspector =
            SkipTopFrame::new(self.client.inspector_factory().build(dispatcher), is_static);
        let outcome =
            self.state
                .transact(&self.evm_config, &self.evm_env, &call, Some(&mut inspector));
        let inspector_error = inspector.inner.take_error();
        let TxResultWithState {
            result,
            mut pending_state,
            ..
        } = outcome.map_err(transact_err)?;
        if let Some(err) = inspector_error {
            return Err(err);
        }
        let (gas_used, success) = (result.tx_gas_used(), result.is_success());
        let return_data = result.output;

        // A reverted frame's only state is the caller's nonce bump; keeping it
        // would tie the slot-shared state to what the EVM reports for a revert.
        // A read's frame likewise leaves only that bump.
        if success && !is_static {
            reset_frame_caller_nonce(&mut pending_state, self.manager);
            self.state.commit(&pending_state);
        }

        tracing::debug!(
            target = %req.target_address,
            %proxy,
            value = %req.value,
            success,
            gas_used,
            "L1 manager frame executed"
        );

        // The frame's raw output IS what `_processL2ToL1Calls` folds into CALL_END
        // (`EEZ.sol:1197`) — revert data included on failure.
        Ok(ExecutionOutcome::Resolved {
            return_data: return_data.to_vec(),
            gas_used,
            success,
        })
    }

    fn checkpoint(&mut self) -> ExecutorResult<SessionSnapshot> {
        Ok(Box::new(self.state.cache().clone()))
    }

    fn rollback(&mut self, snapshot: SessionSnapshot) -> ExecutorResult<()> {
        let cache = snapshot
            .downcast::<Cache>()
            .map_err(|_e| encoding_err("L1TargetSession::rollback: snapshot type mismatch"))?;
        self.state.set_cache(*cache);
        Ok(())
    }
}

/// Delegating inspector that hides the OUTERMOST call frame from `inner`.
///
/// The manager frame's own target is an authorized proxy, so the session
/// inspector would intercept the top-level frame and re-dispatch the very
/// call this session is executing. Nested frames still forward, so proxy
/// calls made *inside* the target are recorded as usual. Consequence: a
/// revert of the top frame itself is not span-annotated — compositions with
/// nested dispatches are shape-gated to eviction regardless.
struct SkipTopFrame<I> {
    inner: I,
    /// Open CALL frames; the top frame is the one entered at depth 0.
    depth: usize,
    /// The top frame is still to be initialized in static context.
    static_top: bool,
}

impl<I> SkipTopFrame<I> {
    fn new(inner: I, static_top: bool) -> Self {
        Self {
            inner,
            depth: 0,
            static_top,
        }
    }
}

impl<I: Inspector<EezEvmTypes>> Inspector<EezEvmTypes> for SkipTopFrame<I> {
    fn initialize_interp(&mut self, interp: &mut Interpreter<'_, '_, EezEvmTypes>) {
        if std::mem::take(&mut self.static_top) {
            interp.set_static(true);
        }
        self.inner.initialize_interp(interp);
    }

    fn inspector_config(&self) -> InspectorConfig {
        self.inner.inspector_config()
    }

    fn call(
        &mut self,
        interp: &mut Interpreter<'_, '_, EezEvmTypes>,
        message: &mut Message<EezEvmTypes>,
    ) -> Option<MessageResult<EezEvmTypes>> {
        let top = self.depth == 0;
        self.depth += 1;
        if top {
            return None;
        }
        self.inner.call(interp, message)
    }

    fn call_end(
        &mut self,
        interp: &mut Interpreter<'_, '_, EezEvmTypes>,
        message: &Message<EezEvmTypes>,
        result: &mut MessageResult<EezEvmTypes>,
    ) {
        self.depth = self.depth.saturating_sub(1);
        if self.depth > 0 {
            self.inner.call_end(interp, message, result);
        }
    }
}

// ── L2 block probe execution ─────────────────────────────────────

/// Snapshot payload for [`InboundL2TargetSession`]: the fork's restore point
/// plus the delivery source cursor, which advances per accepted delivery and
/// must rewind with it.
struct ProbeSnapshot {
    fork: ForkSnapshot,
    delivery_source: eez_protocol::native_source::SourceEntry,
}

/// Target-chain session that resolves an inbound call by running the canonical
/// delivery system tx on a fork of the Sync block under construction.
///
/// Two runs per call: a PROBE with a placeholder rolling hash, whose only
/// purpose is to capture the real `EEZL2 → proxy` frame outcome, and the REAL
/// run with that outcome folded in, which must succeed — the same on-chain
/// compare (`EEZL2.sol:526`) the proof signer enforces; running it here turns a
/// claim mismatch into a one-tx eviction instead of a rejected window.
pub struct InboundL2TargetSession {
    fork: SyncBlockFork,
    cfg: SystemTxContext,
    /// Original full-candidate source of the next delivery.
    delivery_source: eez_protocol::native_source::SourceEntry,
    this_rollup_id: u64,
}

impl std::fmt::Debug for InboundL2TargetSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InboundL2TargetSession")
            .field("delivery_source", &self.delivery_source)
            .field("this_rollup_id", &self.this_rollup_id)
            .finish_non_exhaustive()
    }
}

impl InboundL2TargetSession {
    /// Open over `fork` (a fork of the block prefix) with the phase-2 source
    /// cursor for the first delivery this composition would append.
    #[must_use]
    pub fn new(
        fork: SyncBlockFork,
        cfg: SystemTxContext,
        delivery_source: eez_protocol::native_source::SourceEntry,
    ) -> Self {
        let this_rollup_id = cfg.this_rollup_id;
        Self {
            fork,
            cfg,
            delivery_source,
            this_rollup_id,
        }
    }

    /// Build the typed sidecar for one inbound call. `return_data` is the
    /// placeholder on the probe pass and the captured output on the real pass;
    /// the lean L2 entry (the canonical builder) supplies both hashes.
    fn inbound_sidecar_for_call(
        &self,
        req: &ExecutionRequest,
        return_data: Bytes,
    ) -> ExecutorResult<InboundSidecar> {
        InboundSidecar::new(IncomingEntry {
            target: req.target_address,
            source: req.source_address,
            value: req.value,
            data: req.data.clone(),
            source_rollup_id: req.source_rollup_id,
            l2_rollup_id: RollupId(self.this_rollup_id),
            return_data,
            success: true,
        })
        .map_err(|e| encoding_err(format!("inbound sidecar: {e}")))
    }

    /// Lower one entry to its single delivery system tx at the current cursor.
    fn delivery_tx(&self, entry: &InboundSidecar) -> ExecutorResult<Bytes> {
        let txs =
            build_inbound_system_txs(std::slice::from_ref(entry), &self.cfg, self.delivery_source)
                .map_err(|e| encoding_err(format!("build_inbound_system_txs: {e}")))?;
        let [tx] = <[eez_protocol::system_tx::NativeTransactionPlan; 1]>::try_from(txs).map_err(
            |txs| {
                encoding_err(format!(
                    "one inbound entry must lower to exactly one delivery tx; got {}",
                    txs.len()
                ))
            },
        )?;
        self.fork.materialize(&tx).map_err(encoding_err)
    }
}

/// Keeps a whole transaction in static context.
struct StaticFrames;

impl Inspector<EezEvmTypes> for StaticFrames {
    fn initialize_interp(&mut self, interp: &mut Interpreter<'_, '_, EezEvmTypes>) {
        interp.set_static(true);
    }

    fn inspector_config(&self) -> InspectorConfig {
        InspectorConfig::without_steps()
    }
}

/// Intrinsic gas, the least a read that runs costs.
const MIN_READ_GAS: u64 = 21_000;

/// Run one L1-to-L2 read on `fork`, keeping none of its writes.
///
/// The target is called in static context by the L2 proxy of the L1 source,
/// deployed or not, with [`DIRECT_CALL_GAS_LIMIT`] gas under the Sync block's
/// env. The proof signer replays the same call at this checkpoint.
fn execute_read(
    fork: &mut SyncBlockFork,
    manager: Address,
    source: Address,
    source_rollup: RollupId,
    target: Address,
    data: Bytes,
) -> ExecutorResult<ExecutionOutcome> {
    // No entry can be posted for the manager. Let the L1 proxy's
    // lookup fail so the caller can catch it like any failed read.
    if target == manager {
        return Ok(ExecutionOutcome::Resolved {
            return_data: Vec::new(),
            gas_used: MIN_READ_GAS,
            success: false,
        });
    }
    let evm_config = fork.evm_config().clone();
    let (state, env) = fork.state_and_env();
    let mut env = env.clone();
    disable_checks(&mut env);
    let chain_id = env.version.chain_id;

    let proxy_call = synthetic_call(
        chain_id,
        Address::ZERO,
        manager,
        computeCrossChainProxyAddressCall {
            originalAddress: source,
            originalRollupId: source_rollup.0,
        }
        .abi_encode()
        .into(),
        U256::ZERO,
        VIEW_CALL_GAS_LIMIT,
    );
    let proxy = state
        .transact(&evm_config, &env, &proxy_call, None)
        .map_err(transact_err)?
        .result;
    let proxy = computeCrossChainProxyAddressCall::abi_decode_returns(&proxy.output)
        .map_err(|e| encoding_err(format!("decode computeCrossChainProxyAddress: {e}")))?;

    let read = synthetic_call(
        chain_id,
        proxy,
        target,
        data,
        U256::ZERO,
        DIRECT_CALL_GAS_LIMIT,
    );
    let result = state
        .transact(&evm_config, &env, &read, Some(&mut StaticFrames))
        .map_err(transact_err)?
        .result;
    Ok(ExecutionOutcome::Resolved {
        return_data: result.output.to_vec(),
        gas_used: result.tx_gas_used(),
        success: result.is_success(),
    })
}

/// Everything the Sync block `block` and its L1-to-L2 `reads` touch, for the
/// witness the proof signer replays the reads from. Each read names how many of
/// the block's effects precede it, in ascending order.
///
/// # Errors
///
/// Returns an error when the block or a read does not execute on `parent`.
pub(crate) fn sync_block_read_accesses(
    provider: Arc<dyn StateSnapshotProvider>,
    evm_config: &EezEvmConfig,
    parent: &SealedHeader<Header>,
    block: &RecoveredBlock<eez_primitives::Block>,
    reads: &[(usize, L2ToL1CallSol)],
) -> ExecutorResult<Cache> {
    let mut fork = SyncBlockState::open(
        provider,
        evm_config,
        parent,
        block.header().timestamp,
        block.header().beneficiary,
        &[],
    )
    .and_then(|mut prefix| prefix.fork())
    .map_err(fork_err)?;
    let transactions = &block.body().transactions;
    let effect_ends =
        eez_protocol::settlement::pair_end_positions(transactions).map_err(encoding_err)?;
    let mut applied = 0;
    // Remote compositions have not passed this node's read budget check.
    let mut remaining = block.header().gas_limit;
    for (effects_before, call) in reads {
        if remaining == 0 {
            return Err(ExecutorError::ReadCapacity);
        }
        let prefix = match effects_before.checked_sub(1) {
            None => 0,
            Some(last) => effect_ends
                .get(last)
                .map(|end| end + 1)
                .ok_or_else(|| encoding_err(format!("read after missing effect {last}")))?,
        };
        while applied < prefix {
            let raw = transactions[applied].encoded_2718().into();
            fork.execute_tx(&raw).map_err(fork_err)?;
            applied += 1;
        }
        let outcome = execute_read(
            &mut fork,
            eez_primitives::EEZL2_ADDRESS,
            call.sourceAddress,
            RollupId(call.sourceRollupId),
            call.targetAddress,
            call.data.clone(),
        )?;
        let ExecutionOutcome::Resolved {
            success: true,
            gas_used,
            ..
        } = outcome
        else {
            return Err(encoding_err("Sync block read failed"));
        };
        remaining = remaining
            .checked_sub(gas_used)
            .ok_or(ExecutorError::ReadCapacity)?;
    }
    Ok(fork.into_cache())
}

impl TargetExecutionSession for InboundL2TargetSession {
    fn execute(
        &mut self,
        req: ExecutionRequest,
        _dispatcher: &mut CompositionBuilder,
    ) -> ExecutorResult<ExecutionOutcome> {
        if req.call_mode == CallMode::Static {
            return execute_read(
                &mut self.fork,
                self.cfg.eezl2_address,
                req.source_address,
                req.source_rollup_id,
                req.target_address,
                req.data,
            );
        }

        reject_manager_destination(req.target_address, self.cfg.eezl2_address)?;

        // ── PROBE ────────────────────────────────────────────────
        // Placeholder return data: the entry hash is exact (it is computable a
        // priori) so the delivery reaches the proxy call; only the rolling-hash
        // compare afterwards can fail, and by then the frame has run.
        let probe_entry = self.inbound_sidecar_for_call(&req, Bytes::new())?;
        let probe_tx = self.delivery_tx(&probe_entry)?;

        let mut inspector = ProbeInspector::new(self.cfg.eezl2_address);
        let probe = self
            .fork
            .probe_native_tx(&probe_tx, &mut inspector)
            .map_err(fork_err)?;

        let captured = match inspector.captures.as_slice() {
            [one] => one.clone(),
            [] => {
                return Err(encoding_err(format!(
                    "inbound probe never reached the EEZL2→proxy frame for {} \
                     (entry hash or table mismatch); probe success={} output={}",
                    req.target_address, probe.success, probe.output
                )));
            }
            many => {
                return Err(encoding_err(format!(
                    "inbound probe captured {} EEZL2→proxy frames for {}; \
                     nested / multi-call delivery shapes are unsupported",
                    many.len(),
                    req.target_address
                )));
            }
        };

        if !captured.success {
            return Err(encoding_err(format!(
                "inbound target {} reverted during delivery; reverting targets \
                 are poison. revert data: {}",
                req.target_address, captured.output
            )));
        }

        // ── REAL RUN ─────────────────────────────────────────────
        // Same state, same path, now with the observed outcome folded into the
        // rolling hash — the on-chain claim verifier. A failure here is claim
        // or state drift and the transaction must be evicted.
        let final_entry = self.inbound_sidecar_for_call(&req, captured.output.clone())?;
        let final_tx = self.delivery_tx(&final_entry)?;
        let real = self.fork.execute_tx(&final_tx).map_err(fork_err)?;

        if !real.success {
            return Err(encoding_err(format!(
                "canonical delivery for {} reverted on the block prefix at \
                 source group {}: {}",
                req.target_address,
                self.delivery_source.index(),
                real.output
            )));
        }

        self.delivery_source = self.delivery_source.offset(1).map_err(encoding_err)?;

        tracing::debug!(
            target = %req.target_address,
            value = %req.value,
            return_len = captured.output.len(),
            "inbound delivery appended to the block fork"
        );

        Ok(ExecutionOutcome::Resolved {
            return_data: captured.output.to_vec(),
            gas_used: real.gas_used,
            success: true,
        })
    }

    fn checkpoint(&mut self) -> ExecutorResult<SessionSnapshot> {
        Ok(Box::new(ProbeSnapshot {
            fork: self.fork.snapshot(),
            delivery_source: self.delivery_source,
        }))
    }

    fn rollback(&mut self, snapshot: SessionSnapshot) -> ExecutorResult<()> {
        let snap = snapshot.downcast::<ProbeSnapshot>().map_err(|_e| {
            encoding_err("InboundL2TargetSession::rollback: snapshot type mismatch")
        })?;
        self.fork.restore(snap.fork);
        self.delivery_source = snap.delivery_source;
        Ok(())
    }
}

// ── Probe inspector ──────────────────────────────────────────────

/// One captured `EEZL2 → proxy` `executeOnBehalf` frame.
#[derive(Clone, Debug)]
pub struct ProbeCapture {
    /// Frame outcome as `_processIncomingCalls` sees it (`EEZL2.sol:615`).
    pub success: bool,
    /// Raw frame output — return data on success, revert data on failure.
    pub output: Bytes,
}

/// Captures, in order, every non-static `executeOnBehalf` CALL the L2 manager
/// makes — the exact `(success, retData)` pair `_processIncomingCalls` folds into
/// CALL_END (`EEZL2.sol:618`).
///
/// Pass it to the EVM by `&mut` and read `captures` after the run.
pub struct ProbeInspector {
    eezl2_address: Address,
    /// Frames captured so far, in call order.
    pub captures: Vec<ProbeCapture>,
    /// One entry per open CALL frame: whether it matched.
    frames: Vec<bool>,
}

impl std::fmt::Debug for ProbeInspector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbeInspector")
            .field("eezl2_address", &self.eezl2_address)
            .field("depth", &self.frames.len())
            .finish_non_exhaustive()
    }
}

impl ProbeInspector {
    /// Watch calls made by `eezl2_address`.
    #[must_use]
    pub fn new(eezl2_address: Address) -> Self {
        Self {
            eezl2_address,
            captures: Vec::new(),
            frames: Vec::new(),
        }
    }
}

impl Inspector<EezEvmTypes> for ProbeInspector {
    fn inspector_config(&self) -> InspectorConfig {
        InspectorConfig::without_steps()
    }

    fn call(
        &mut self,
        interp: &mut Interpreter<'_, '_, EezEvmTypes>,
        message: &mut Message<EezEvmTypes>,
    ) -> Option<MessageResult<EezEvmTypes>> {
        let matched = !message.is_static()
            && message.kind == MessageKind::Call
            && message.caller == self.eezl2_address
            && message
                .input
                .as_bytes(interp.memory())
                .starts_with(&executeOnBehalfCall::SELECTOR);
        self.frames.push(matched);
        None
    }

    fn call_end(
        &mut self,
        _interp: &mut Interpreter<'_, '_, EezEvmTypes>,
        _message: &Message<EezEvmTypes>,
        result: &mut MessageResult<EezEvmTypes>,
    ) {
        if self.frames.pop() != Some(true) {
            return;
        }
        self.captures.push(ProbeCapture {
            success: result.is_success(),
            output: result.output.clone(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::B256;

    #[test]
    fn a_pinned_target_sets_the_simulated_block() {
        use alloy_eips::{eip2935, eip4788};
        use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};

        let spec = crate::composer::tests::chain_spec();
        let provider = MockEthProvider::<eez_primitives::EezPrimitives>::new();
        for (contract, code) in [
            (
                eip4788::BEACON_ROOTS_ADDRESS,
                eip4788::BEACON_ROOTS_CODE.clone(),
            ),
            (
                eip2935::HISTORY_STORAGE_ADDRESS,
                eip2935::HISTORY_STORAGE_CODE.clone(),
            ),
        ] {
            provider.add_account(
                contract,
                ExtendedAccount::new(1, U256::ZERO).with_bytecode(code),
            );
        }
        let client = LocalChainClient::new_entry(
            provider,
            EezEvmConfig::new(Arc::new(spec)).unwrap(),
            RollupId::MAINNET,
            Address::repeat_byte(0x11),
            eez_protocol::ChainDialect::EvmL1Style,
        );
        // A full parent, so the next block's base fee is one eighth higher.
        let state = L1SlotState {
            anchor: SealedHeader::seal_slow(Header {
                number: 7,
                timestamp: 1000,
                gas_limit: 20_000_000,
                gas_used: 20_000_000,
                base_fee_per_gas: Some(800),
                excess_blob_gas: Some(0),
                blob_gas_used: Some(0),
                ..Default::default()
            }),
            cache: Cache::default(),
        };
        let exact = BundleTarget::Exact {
            block: 8,
            timestamp: 1005,
        };
        for (target, expected) in [
            (exact, [8, 1005, 900, 20_000_000]),
            (BundleTarget::NextBlock, [7, 1000, 800, 20_000_000]),
        ] {
            let (_, env) = state.fork_state(&client, target).unwrap();
            let block = &env.block;
            assert_eq!(
                [
                    block.number,
                    block.timestamp,
                    block.basefee,
                    block.gas_limit
                ],
                expected.map(U256::from),
                "{target:?}"
            );
        }

        // The beacon root is a placeholder; the parent's hash is exact.
        let (mut fork, mut env) = state.fork_state(&client, exact).unwrap();
        crate::local::sim::disable_checks(&mut env);
        let evm_config = &client.chain_provider().evm_config;
        for (contract, key, expected) in [
            (eip4788::BEACON_ROOTS_ADDRESS, 1005, B256::ZERO),
            (eip2935::HISTORY_STORAGE_ADDRESS, 7, state.anchor.hash()),
        ] {
            let input = U256::from(key).to_be_bytes::<32>().into();
            let call = synthetic_call(1, Address::ZERO, contract, input, U256::ZERO, 100_000);
            let result = fork.transact(evm_config, &env, &call, None).unwrap().result;
            assert!(result.is_success(), "{contract} has no entry for {key}");
            assert_eq!(result.output[..], expected[..], "{contract}");
        }
    }

    #[test]
    fn a_call_targeting_its_manager_is_poison() {
        let manager = Address::repeat_byte(0x11);
        let error = reject_manager_destination(manager, manager).unwrap_err();
        assert!(
            matches!(&error, ExecutorError::Encoding(message) if message.contains("EEZDestinationForbidden")),
            "{error}"
        );
        assert!(reject_manager_destination(Address::repeat_byte(0x22), manager).is_ok());
    }

    #[test]
    fn lack_of_funds_is_classified_as_state_dependent() {
        let error = transact_err(HandlerError::InsufficientFunds {
            fee: U256::from(10),
            balance: U256::from(3),
        });

        assert!(matches!(
            error,
            ExecutorError::InsufficientFunds {
                available,
                required,
            } if available == U256::from(3) && required == U256::from(10)
        ));
    }
}
