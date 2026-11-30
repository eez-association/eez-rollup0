//! Launcher for the production eez Composer node.
//!
//! Wraps reth with our composer stack: reth provides the EVM, storage,
//! networking, RPC, and engine; we provide block production
//! (Sequencer + Scheduler), L1 anchoring (`L1Watcher` + Deriver), and
//! batch submission (Composer umbrella).
//!
mod bundle_rpc;
mod composer;
mod composer_rpc;
mod head_signer;
mod ingress;
mod l1_embedded;
mod sequencer;
mod witness_source;

use std::{collections::HashMap, env, str::FromStr, sync::Arc, time::Duration};

use alloy_primitives::{Address, B256};
use alloy_provider::Provider as _;
use alloy_signer_local::PrivateKeySigner;
use eez_composer::composer::CrossChainWiring;
use eez_composer::{
    Batcher, Composer, HeldPool, LocalComposer, RollupConfig, RollupPool, RollupState,
};
use eez_deriver::Deriver;
use eez_driver::{
    BlockBuilder, BlockCommitterHandle, DEFAULT_MAX_SPECULATIVE_DEPTH, EthAttributesBuilder,
    LocalBlockBuilder, RollupTiming, Sequencer, SharedClock, SyncSlotBatcherHandle, SystemClock,
    spawn_l1_anchored,
};
use eez_engine::EezEngineTypes;
use eez_l1::{
    L1CanonicalHead, L1HeadStream, L1Watcher, L1WatcherConfig, Submitter, SubmitterConfig,
};
use eez_node_common::{EezNode, HeldTxs};
use eez_node_common::{
    L2NodeBuilder, NoRoleArgs, boot, node_cli, sync_mode_from_env, wait_for_idle_engine,
    wait_for_l1_ready, warn_on_deprecated_env,
};
use reth_ethereum_cli::chainspec::EthereumChainSpecParser;
use reth_network::{NetworkInfo as _, PeersInfo as _};
use reth_node_ethereum::EthereumNode;
use tracing::{Level, event};

use crate::composer::{
    optional_address_from_env, read_l1_rollup_id, read_xchain_front_config, xchain_front_specs,
};
use crate::sequencer::{
    ComposerProving, WitnessCapture, blob_posting_from_env, composer_proving_from_env,
    drop_unsettled_tail, sequencer_key_from_env,
};

const L1_CHAIN_ID_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Embedded L1 reth handle — owned by `main` for the node lifetime so
/// the L1 stays alive (drop tears it down). Generic over both variants'
/// `NodeHandle` params because the AddOns type differs between
/// EthereumNode (Devnet/Testing) and GnosisNode (Chiado).
///
/// Downstream matches `.as_ref()` for the chain_spec / provider /
/// evm_config to build the cross-chain composer; the Chiado provider
/// goes through `eez_composer::GnosisL1Adapter` to translate
/// `GnosisHeader → alloy_consensus::Header` on each read.
enum EmbeddedL1<Ethereum, Chiado> {
    Ethereum(Ethereum),
    Chiado(Chiado),
}

/// Launch a production composer node.
pub fn run_composer() -> eyre::Result<()> {
    node_cli::<NoRoleArgs>()?.run(launch_composer)
}

#[allow(clippy::too_many_lines)]
async fn launch_composer(builder: L2NodeBuilder, _ext: NoRoleArgs) -> eyre::Result<()> {
    event!(
        name: "eez.node.launching",
        Level::INFO,
        mode = "composer",
        "launching eez composer",
    );

    warn_on_deprecated_env();
    let sync_mode = sync_mode_from_env()?;
    let sequencer_key = sequencer_key_from_env()?;
    if sequencer_key.is_none() {
        event!(
            name: "eez.node.head_signer.disabled",
            Level::WARN,
            "EEZ_SEQUENCER_KEY not set; this composer does not sign heads",
        );
    }
    // Fail before launching either reth if no usable prover is configured.
    let ComposerProving {
        quorum,
        witness_capture,
    } = composer_proving_from_env()?;
    let eez_registry: Address =
        Address::from_str(&env::var("EEZ_REGISTRY_ADDRESS").map_err(|_| {
            eyre::eyre!(
                "EEZ_REGISTRY_ADDRESS required for the cross-chain composer (set by deploy.sh)"
            )
        })?)?;
    let eezl2_address: Address = Address::from_str(&env::var("EEZL2_ADDRESS").map_err(|_| {
        eyre::eyre!("EEZL2_ADDRESS required for the cross-chain composer (set by deploy.sh)")
    })?)?;
    // Launch the embedded L1 reth first in composer mode — its
    // `StateProviderFactory` backs `LocalChainClient::new_entry` for
    // L1 source-tx simulation. Inline (not in `l1_embedded.rs`)
    // because the `NodeHandle` AddOns type resists a typed return.
    // Shared L1-reth tokio runtime — built once, used by whichever
    // L1 path runs.
    let build_l1_runtime = || {
        reth_tasks::RuntimeBuilder::new(reth_tasks::RuntimeConfig::default().with_tokio(
            reth_tasks::TokioConfig::existing_handle(tokio::runtime::Handle::current()),
        ))
        .build()
        .map_err(|e| eyre::eyre!("L1 embedded RuntimeBuilder: {e}"))
    };
    // Testing = vanilla EthereumNode (5s auto-mine); Devnet = vanilla
    // EthereumNode + external CL; Chiado = reth_gnosis::GnosisNode +
    // external CL, its provider wrapped by `GnosisL1Adapter` for the
    // alloy-Header bound. Returns an `EmbeddedL1` owning the NodeHandle so
    // the L1 outlives the node.
    let embedded_l1: EmbeddedL1<_, _> = {
        let l1_cfg = build_embedded_l1_config()?;
        match l1_cfg.kind {
            l1_embedded::L1ChainKind::Devnet => {
                let node_cfg = l1_embedded::build_devnet_node_config(&l1_cfg)?;
                let db = reth_db::init_db(
                    node_cfg.datadir().db(),
                    reth_db::mdbx::DatabaseArguments::default(),
                )
                .map_err(|e| eyre::eyre!("L1 embedded init_db: {e}"))?;
                event!(
                    name: "eez.node.l1_embedded.launching",
                    Level::INFO,
                    kind = "devnet",
                    http_port = l1_cfg.http_port,
                    auth_port = l1_cfg.auth_port,
                    "launching embedded L1 reth (devnet); external consensus client must connect to authrpc",
                );
                let l1_handle = reth_node_builder::NodeBuilder::new(node_cfg)
                    .with_database(db)
                    .with_launch_context(build_l1_runtime()?)
                    .node(EthereumNode::default())
                    .launch_with_debug_capabilities()
                    .await?;
                event!(
                    name: "eez.node.l1_embedded.ready",
                    Level::INFO,
                    kind = "devnet",
                    l1_chain_id = %l1_handle.node.chain_spec().chain(),
                    "embedded L1 reth (devnet) ready",
                );
                EmbeddedL1::Ethereum(l1_handle)
            }
            l1_embedded::L1ChainKind::Testing => {
                let node_cfg = l1_embedded::build_testing_node_config(&l1_cfg)?;
                let db = reth_db::init_db(
                    node_cfg.datadir().db(),
                    reth_db::mdbx::DatabaseArguments::default(),
                )
                .map_err(|e| eyre::eyre!("L1 embedded init_db: {e}"))?;
                event!(
                    name: "eez.node.l1_embedded.launching",
                    Level::INFO,
                    kind = "testing",
                    http_port = l1_cfg.http_port,
                    "launching embedded L1 reth (testing)",
                );
                // Block timestamps on a 5 s grid, so a stall near a second
                // boundary does not move a pinned postBatch's block.
                let attributes = l1_embedded::TestingL1Attributes::new(node_cfg.chain.clone());
                let l1_handle = reth_node_builder::NodeBuilder::new(node_cfg)
                    .with_database(db)
                    .with_launch_context(build_l1_runtime()?)
                    .node(EthereumNode::default())
                    .extend_rpc_modules(bundle_rpc::install_dev_bundle_rpc)
                    .launch_with_debug_capabilities()
                    .with_payload_attributes_builder(attributes)
                    .await?;
                event!(
                    name: "eez.node.l1_embedded.ready",
                    Level::INFO,
                    kind = "testing",
                    l1_chain_id = %l1_handle.node.chain_spec().chain(),
                    "embedded L1 reth (testing) ready",
                );
                EmbeddedL1::Ethereum(l1_handle)
            }
            l1_embedded::L1ChainKind::Chiado => {
                let node_cfg = l1_embedded::build_chiado_node_config(&l1_cfg)?;
                let db = reth_db::init_db(
                    node_cfg.datadir().db(),
                    reth_db::mdbx::DatabaseArguments::default(),
                )
                .map_err(|e| eyre::eyre!("L1 chiado init_db: {e}"))?;
                event!(
                    name: "eez.node.l1_embedded.launching",
                    Level::INFO,
                    kind = "chiado",
                    http_port = l1_cfg.http_port,
                    auth_port = l1_cfg.auth_port,
                    datadir = ?l1_cfg.datadir,
                    "launching embedded L1 reth (chiado via reth_gnosis::GnosisNode); \
                     external lighthouse CL must connect to authrpc",
                );
                let chiado_handle = reth_node_builder::NodeBuilder::new(node_cfg)
                    .with_database(db)
                    .with_launch_context(build_l1_runtime()?)
                    .node(reth_gnosis::GnosisNode::default())
                    .launch_with_debug_capabilities()
                    .await?;
                event!(
                    name: "eez.node.l1_embedded.ready",
                    Level::INFO,
                    kind = "chiado",
                    l1_chain_id = %chiado_handle.node.chain_spec().inner.chain(),
                    "embedded L1 reth (chiado) ready — cross-chain composer \
                     wraps the provider via eez_composer::GnosisL1Adapter",
                );
                EmbeddedL1::Chiado(chiado_handle)
            }
        }
    };

    // L2 reth. `EezPayloadBuilder` writes `gas_limit`/`extra_data` from
    // shared `eez-driver` constants so deriver replay and sequencer builds
    // yield identical headers.
    let l1_source_chain_id = match &embedded_l1 {
        EmbeddedL1::Ethereum(l1_handle) => l1_handle.node.chain_spec().chain().id(),
        EmbeddedL1::Chiado(chiado_handle) => chiado_handle.node.chain_spec().inner.chain().id(),
    };
    let l2_chain_id = builder.config().chain.chain().id();
    let blob_da = eez_l1::config::blob_da_enabled()?;
    let composer_info = composer_rpc::ComposerInfo::new(
        composer_rpc::ComposerContracts {
            registry: eez_registry,
            rollup_manager: optional_address_from_env("EEZ_ROLLUP_MANAGER_ADDRESS")?,
            l1_bridge_sender: optional_address_from_env("EEZ_L1_BRIDGE_SENDER")?,
            l2_predeploy: eezl2_address,
            l2_bridge_receiver: optional_address_from_env("EEZ_L2_BRIDGE_RECEIVER")?,
        },
        composer_rpc::SupportedNetworks {
            eez_l1: l1_source_chain_id,
            eez_l2: l2_chain_id,
        },
    );
    let front_composer_info = Arc::new(serde_json::to_value(&composer_info)?);
    let rollup_config = RollupConfig::from_env(
        eez_evm::fee_collector(&builder.config().chain.genesis.config)?.unwrap_or_default(),
    )?;
    // Read before launch so a misconfiguration fails fast.
    let p2p_config = eez_p2p::P2pConfig::from_env(l2_chain_id, rollup_config.rollup_id)?;
    if p2p_config.is_some() && sequencer_key.is_none() {
        eyre::bail!("EEZ_P2P_LISTEN requires EEZ_SEQUENCER_KEY on a composer");
    }
    // Before launch: the L2 pool refuses the cross-chain txs this pool holds.
    let held_pool = Arc::new(HeldPool::new());
    let held = Arc::clone(&held_pool);
    let handle = builder
        .node(EezNode {
            held: Some(HeldTxs(Arc::new(move |hash| held.holds(hash)))),
        })
        .extend_rpc_modules(move |ctx| {
            composer_rpc::install_composer_rpc(ctx, composer_info.clone())
        })
        .launch_with_debug_capabilities()
        .await?;

    let chain_spec: Arc<_> = handle.node.chain_spec();
    let l2_genesis_timestamp = chain_spec.genesis().timestamp;
    let provider = handle.node.provider.clone();
    let payload_builder_handle = handle.node.payload_builder_handle.clone();
    let beacon_engine_handle = handle.node.add_ons_handle.beacon_engine_handle.clone();
    let task_executor = handle.node.task_executor.clone();
    let network = handle.node.network.clone();

    // Shared L1-confirmed L2 head. Created unconditionally so the
    // Sequencer's speculative-depth limit can be wired even when
    // the L1 stack isn't activated. Deriver is the sole writer
    // (only in follower/composer modes).
    let l1_head = Arc::new(L1CanonicalHead::default());

    let timing = RollupTiming::from_env()?;
    // The one wall clock behind every slot-time read.
    let clock: SharedClock = Arc::new(SystemClock);

    // Env reads come first so a bad L1 env fails at startup, not after a backfill.
    let submitter_config = SubmitterConfig::from_env()?;
    let l1_watcher_config = L1WatcherConfig::from_env()?;

    // EVM config feeds the manual Sync-block construction path
    // (build_sync_block → reth-evm BlockBuilder). Same chain spec
    // the engine uses, so blocks produced here pass validation
    // when reth ingests them via newPayload.
    let evm_config = eez_evm::EezEvmConfig::new_l2(chain_spec.clone())?;

    use eez_composer::{GnosisL1Adapter, LocalChainClient};
    use eez_protocol::rollup_id::RollupId;

    let l1_rollup_id_u64 = read_l1_rollup_id()?;
    let l1_rollup_id = RollupId(l1_rollup_id_u64);
    let l2_rollup_id_typed = RollupId(rollup_config.rollup_id);

    // Source simulation uses EezEvmConfig's transaction EVM, not its L2 block executor.
    // L1 consensus still uses the upstream Ethereum/Gnosis node executor;
    // the EEZ envelope is used here only by the local composition client.
    let l1_entry_client: Arc<LocalChainClient> = match &embedded_l1 {
        EmbeddedL1::Ethereum(l1_handle) => {
            let l1_provider = l1_handle.node.provider.clone();
            let l1_evm_config = eez_evm::EezEvmConfig::new(l1_handle.node.chain_spec())?;
            LocalChainClient::new_entry(
                l1_provider,
                l1_evm_config,
                l1_rollup_id,
                eez_registry,
                eez_protocol::ChainDialect::EvmL1Style,
            )
        }
        EmbeddedL1::Chiado(chiado_handle) => {
            // `GnosisChainSpec.inner` is the standard
            // reth `ChainSpec` (via `#[deref]`); wrap it
            // fresh as `Arc<ChainSpec>` for the
            // standard `EthEvmConfig` simulation envs.
            let gnosis_chain_spec = chiado_handle.node.chain_spec();
            let l1_chain_spec: Arc<reth_chainspec::ChainSpec> =
                Arc::new(gnosis_chain_spec.inner.clone());
            let l1_provider = GnosisL1Adapter::new(chiado_handle.node.provider.clone());
            let l1_evm_config = eez_evm::EezEvmConfig::new(Arc::clone(&l1_chain_spec))?;
            LocalChainClient::new_entry(
                l1_provider,
                l1_evm_config,
                l1_rollup_id,
                eez_registry,
                eez_protocol::ChainDialect::EvmL1Style,
            )
        }
    };

    // L2 ENTRY client (follower's provider/dialect, but
    // Role::Entry) — the follower client errors `Unavailable` for
    // the outbound source-sim `simulate_and_resolve_recorded_for`.
    let l2_entry_client = LocalChainClient::new_entry(
        provider.clone(),
        evm_config.clone(),
        l2_rollup_id_typed,
        eezl2_address,
        eez_protocol::ChainDialect::EvmL2Style,
    );

    // Bind before the sync and L1 waits, so a restarted node answers "starting
    // up" instead of resetting the connection. Submissions are refused until
    // catch-up completes and the watcher owns subsequent blocks. The upstream
    // chain-id checks run after the L1 readiness gate.
    let l2_source_chain_id = chain_spec.chain().id();
    let xchain_ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut xchain_checks = Vec::new();
    for spec in xchain_front_specs(l1_source_chain_id, l2_source_chain_id) {
        let (port, url, parsed) = read_xchain_front_config(spec.port_env, spec.url_env)?;
        let validation_provider = alloy_provider::RootProvider::new_http(parsed);
        xchain_checks.push((spec.expected_source_chain_id, validation_provider.clone()));
        let pool = Arc::clone(&held_pool);
        let ready = Arc::clone(&xchain_ready);
        let cap_source = match spec.direction {
            eez_composer::Direction::Inbound => Arc::clone(&l1_entry_client),
            eez_composer::Direction::Outbound => Arc::clone(&l2_entry_client),
        };
        let tx_gas_limit_cap: ingress::TxGasLimitCapResolver =
            Arc::new(move || cap_source.current_declared_tx_gas_limit_cap());
        let front_info = Arc::clone(&front_composer_info);
        task_executor.spawn_critical_task(spec.task, async move {
            ingress::run_cross_chain_front(
                port,
                url,
                spec.direction,
                pool,
                validation_provider,
                spec.expected_source_chain_id,
                tx_gas_limit_cap,
                ready,
                front_info,
            )
            .await
            .unwrap_or_else(|e| panic!("configured cross-chain front exited: {e:#}"));
        });
    }

    // The committer reads reth's head, which a resumed backfill is still moving.
    wait_for_idle_engine(|| network.is_syncing()).await;
    let block_committer = BlockCommitterHandle::spawn_from_provider(
        &provider,
        beacon_engine_handle,
        payload_builder_handle,
        Some(witness_capture.sender()),
    )?;
    let depth = env::var("EEZ_MAX_SPECULATIVE_DEPTH")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(DEFAULT_MAX_SPECULATIVE_DEPTH);

    let deploy_block = submitter_config.reader.deploy_block;
    let attributes = EthAttributesBuilder::new(chain_spec.clone())
        .with_fee_recipient(rollup_config.fee_recipient);

    let submitter = Submitter::new(submitter_config);
    // Handle only — polling starts after boot catch-up fixes the
    // seed and every consumer has subscribed.
    let l1_watcher = L1Watcher::new(l1_watcher_config);

    // Build the Batcher and Sequencer around the same binary-owned
    // BlockCommitter handle. The Deriver receives another clone below, so all
    // engine traffic shares one actor, reconcile lock, and head mirror.
    let (sequencer, batcher, composer, system_tx_cfg) = {
        let rollup_id = rollup_config.rollup_id;
        let l1_variant = &embedded_l1;
        let l2_provider = Arc::new(provider.clone());
        let rollup_state = RollupState {
            config: rollup_config.clone(),
            l2_provider: Arc::clone(&l2_provider),
            l1_head: Arc::clone(&l1_head),
            optimistic: Arc::new(eez_composer::OptimisticallyIncluded::new()),
            committed_da: Default::default(),
        };
        let mut rollups = HashMap::with_capacity(1);
        rollups.insert(rollup_id, rollup_state);
        let rollup_pool = RollupPool {
            config: rollup_config.clone(),
            l2_provider,
            held_pool: Arc::clone(&held_pool),
            in_flight: Arc::new(eez_composer::InFlightBatches::new()),
        };
        let mut pools = HashMap::with_capacity(1);
        pools.insert(rollup_id, rollup_pool);

        // Build the cross-chain composer over the mandatory embedded L1.
        // Inlined because the `FullNode` AddOns type resists a typed helper
        // return.
        use eez_protocol::{ProxyLookupConfig, TargetConfig};

        let posting_chain_spec: Arc<reth_chainspec::ChainSpec> = match l1_variant {
            EmbeddedL1::Ethereum(handle) => handle.node.chain_spec(),
            EmbeddedL1::Chiado(handle) => Arc::new(handle.node.chain_spec().inner.clone()),
        };
        let entry_client_view: Arc<dyn eez_protocol::executor::ChainClient + Send + Sync> =
            l1_entry_client.clone();

        // L2 follower — EvmL2Style. Its dispatch contract is the
        // `EEZL2` predeploy, whose inherited `authorizedProxies`
        // mapping occupies slot 0.
        let l2_follower = LocalChainClient::new_follower(
            provider.clone(),
            evm_config.clone(),
            l2_rollup_id_typed,
            eezl2_address,
            eez_protocol::ChainDialect::EvmL2Style,
        );
        let l2_follower_view: std::sync::Arc<
            dyn eez_protocol::executor::ChainClient + Send + Sync,
        > = l2_follower;

        let entry_cfg = TargetConfig {
            proxy_lookup: ProxyLookupConfig {
                contract_address: eez_registry,
                authorized_proxies_slot: eez_protocol::ChainDialect::EvmL1Style.proxy_lookup_slot(),
            },
            dialect: eez_protocol::ChainDialect::EvmL1Style,
        };
        let l2_follower_cfg = TargetConfig {
            proxy_lookup: ProxyLookupConfig {
                contract_address: eezl2_address,
                authorized_proxies_slot: eez_protocol::ChainDialect::EvmL2Style.proxy_lookup_slot(),
            },
            dialect: eez_protocol::ChainDialect::EvmL2Style,
        };

        let mut wired_rollups = std::collections::HashMap::new();
        wired_rollups.insert(l1_rollup_id, (entry_client_view, entry_cfg));
        // A colliding id would silently overwrite the L1 entry
        // registration (EEZ_L1_ROLLUP_ID defaults to 0).
        if wired_rollups
            .insert(l2_rollup_id_typed, (l2_follower_view, l2_follower_cfg))
            .is_some()
        {
            return Err(eyre::eyre!(
                "duplicate rollup id {l2_rollup_id_typed}: EEZ_ROLLUP_ID collides \
                     with EEZ_L1_ROLLUP_ID; the L2 follower registration would \
                     overwrite the L1 entry"
            ));
        }
        // CrossChainExecCtx: the L2 addresses needed to wrap
        // EvmComposer's `(load_table, execute)` calldata pairs
        // into unsigned native L2 system txs at Sync-slot time;
        // L1Posting: the signer and submission path of postBatch.
        // Constructed only when EvmComposer is constructed —
        // both are tied to embedded L1 mode.
        // Submission RPC for postBatch and inbound source-chain reads.
        // This can differ from the embedded L1 used for local source
        // simulation (the E2E harness deliberately uses Anvil here), so
        // derive the signing chain ID from this provider rather than the
        // embedded chain spec.
        let l1_rpc_url: reqwest::Url = env::var("EEZ_L1_RPC_URL")
            .map_err(|_| eyre::eyre!("EEZ_L1_RPC_URL required for L1 forwarding"))?
            .parse()
            .map_err(|e| eyre::eyre!("EEZ_L1_RPC_URL malformed: {e}"))?;
        let l1_provider = alloy_provider::RootProvider::new_http(l1_rpc_url.clone());
        let l1_submission_chain_id =
            tokio::time::timeout(L1_CHAIN_ID_READ_TIMEOUT, l1_provider.get_chain_id())
                .await
                .map_err(|_| eyre::eyre!("timed out reading chain id from EEZ_L1_RPC_URL"))?
                .map_err(|e| eyre::eyre!("read chain id from EEZ_L1_RPC_URL: {e}"))?;
        // Use the fork schedule of the chain receiving the blob transaction.
        if blob_da {
            eyre::ensure!(
                l1_source_chain_id == l1_submission_chain_id,
                "blob profile binds L1 chain {} but EEZ_L1_RPC_URL serves chain {l1_submission_chain_id}",
                l1_source_chain_id,
            );
        }
        let l1_poster_key = env::var("EEZ_L1_POSTER_KEY")
            .map_err(|_| eyre::eyre!("EEZ_L1_POSTER_KEY required for L1 postBatch signing"))?;
        let l1_poster_signer =
            PrivateKeySigner::from_bytes(&B256::from_str(l1_poster_key.trim_start_matches("0x"))?)?;
        // 10 gwei comfortably exceeds the smoke user_tx's
        // 2-gwei priority fee, so dev-reth's payload builder
        // orders postBatch ahead of the user_tx within the
        // L1 block.
        let l1_post_batch_priority_fee: u128 = env::var("EEZ_L1_POSTBATCH_PRIORITY_FEE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10_000_000_000);
        // One submission path everywhere: the composer always
        // routes `[postBatch, user_tx_1, …]` through the shared
        // Submitter. The Submitter owns the transport decision —
        // `eth_sendBundle` on relays that support it (rbuilder),
        // the postBatch alone through the mempool on plain execution RPCs
        // (dev reth, anvil) detected via JSON-RPC -32601.
        let posting = eez_composer::L1Posting {
            l1_provider: l1_provider.clone(),
            submitter: submitter.clone(),
            l1_poster_signer,
            l1_chain_id: l1_submission_chain_id,
            l1_post_batch_priority_fee,
            eez_registry,
            blob_posting: blob_da
                .then(|| blob_posting_from_env(posting_chain_spec))
                .transpose()?,
        };
        let exec_ctx = Arc::new(eez_composer::CrossChainExecCtx {
            eezl2_address,
            l2_chain_id: chain_spec.chain().id(),
            l1_provider,
            eez_registry,
        });
        event!(
            name: "eez.node.evm_composer.ready",
            Level::INFO,
            l1_rollup_id = l1_rollup_id_u64,
            l2_rollup_id = rollup_id,
            eez_registry = %eez_registry,
            %eezl2_address,
            "cross-chain composer constructed (L1 entry + L2 follower)",
        );
        let cross_chain = CrossChainWiring {
            entry_rollup_id: l1_rollup_id,
            rollups: wired_rollups,
            exec_ctx,
            local: eez_composer::LocalComposeClients {
                l1_entry: Arc::clone(&l1_entry_client),
                l2_entry: Arc::clone(&l2_entry_client),
            },
        };

        // Project the Arc<CrossChainExecCtx> into a SystemTxContext
        // BEFORE moving it into the LocalComposer. The Deriver picks
        // this up further down to STF-reconstruct the same L2
        // system txs the composer produced.
        let deriver_system_tx_cfg = {
            let ctx = &cross_chain.exec_ctx;
            eez_protocol::system_tx::SystemTxContext {
                eezl2_address: ctx.eezl2_address,
                l2_chain_id: ctx.l2_chain_id,
                this_rollup_id: rollup_id,
            }
        };
        // Remote-prover mode: spawn the commit-time witness capture and back the
        // composer's witness source with its store. Capturing at commit (parent
        // state still fresh) is why this works on a non-archival node. Spawned
        // before `evm_config` is moved into `Batcher::new` below.
        let witness_source = match witness_capture {
            WitnessCapture::Remote {
                receiver: rx,
                store,
                ..
            } => {
                let cap_provider = provider.clone();
                let cap_evm = evm_config.clone();
                let ws_provider = provider.clone();
                let ws_evm = evm_config.clone();
                let cap_store = Arc::clone(&store);
                // Purge floor = L1-FINALIZED height (a reorg could un-settle a posted batch).
                let cap_l1_head = Arc::clone(&l1_head);
                let cap_finalized_head = Arc::clone(&l1_head);
                let cap_prevalidation = eez_composer::Prevalidation::new(&quorum);
                task_executor.spawn_critical_task("eez-witness-capture", async move {
                    witness_source::run_capture(
                        rx,
                        cap_store,
                        cap_provider,
                        cap_evm,
                        cap_prevalidation,
                        rollup_id,
                        move || cap_l1_head.cursor(),
                        move || cap_finalized_head.finalized_l2(),
                    )
                    .await;
                });
                // Hybrid: read the store, else re-exec on demand the newest block
                // the async capture hasn't drained yet (state still retained; fast
                // for near-empty blocks).
                Some(Arc::new(witness_source::NodeWitnessSource::new(
                    store,
                    ws_provider,
                    ws_evm,
                ))
                    as Arc<dyn eez_prover::ProvingWitnessSource>)
            }
        };
        let composer: Arc<dyn Composer> =
            Arc::new(LocalComposer::new(pools, evm_config.clone(), cross_chain));
        let batcher = Batcher::new(
            rollups,
            quorum,
            evm_config,
            posting,
            Arc::clone(&composer),
            block_committer.clone(),
            witness_source,
            timing,
            Arc::clone(&clock),
        )?;
        let sync_slot_handle: SyncSlotBatcherHandle = Arc::new(batcher.clone());
        let block_builder: Arc<dyn BlockBuilder<EezEngineTypes>> =
            Arc::new(LocalBlockBuilder::new(attributes, block_committer.clone()));

        let schedule_rx = spawn_l1_anchored(
            L1HeadStream::from_watcher(&l1_watcher),
            timing,
            l2_genesis_timestamp,
            Arc::clone(&clock),
        );
        let sequencer = Sequencer::composer(
            block_builder,
            block_committer.clone(),
            schedule_rx,
            timing,
            clock,
            rollup_id,
            sync_slot_handle,
            depth,
            Arc::clone(&l1_head),
        );
        (sequencer, batcher, composer, deriver_system_tx_cfg)
    };

    if let Some(cap) = l2_entry_client
        .current_declared_tx_gas_limit_cap()
        .map_err(|error| eyre::eyre!("resolve active L2 declared gas cap: {error}"))?
        && eez_primitives::SYSTEM_TX_GAS_CAP > cap
    {
        return Err(eyre::eyre!(
            "L2 system transaction gas limit {} exceeds the active transaction gas limit cap {cap}",
            eez_primitives::SYSTEM_TX_GAS_CAP,
        ));
    }

    // Deriver: drives BlockCommitter from L1Events (follower +
    // composer). A wired `SystemTxContext` makes it reconstruct the
    // same L2 system txs the composer produced (single-source STF).
    let l2_block_time_secs = timing.l2_block_time().as_secs();
    let deriver = Deriver::new(
        block_committer.clone(),
        Arc::new(provider.clone()),
        submitter.reader(),
        chain_spec,
        l2_block_time_secs,
        deploy_block,
        Arc::clone(&l1_head),
        Some(system_tx_cfg),
        sync_mode.deriver_boot(),
        Some(Arc::new({
            let rollup_id = rollup_config.rollup_id;
            move |hashes, height| composer.refuse(rollup_id, hashes, height)
        })),
    );

    let l1_reader = submitter.reader();
    let probe = sync_mode.readiness_probe(deploy_block);
    wait_for_l1_ready(&l1_reader, probe, l1_source_chain_id).await?;
    for (expected_chain_id, provider) in &xchain_checks {
        ingress::validate_cross_chain_front(provider, *expected_chain_id).await?;
    }

    let (l1_seed_number, l1_seed_hash) = boot(
        sync_mode,
        &provider,
        &block_committer,
        &deriver,
        &l1_reader,
        || network.num_connected_peers(),
        "composer",
    )
    .await?;
    drop_unsettled_tail(&provider, &block_committer, l1_head.cursor()).await?;

    event!(
        name: "eez.node.deriver.spawned",
        Level::INFO,
        mode = "composer",
        initial_posted_through = deriver.cursor(),
        "spawning eez deriver",
    );
    let deriver_run = deriver.clone();
    let deriver_events = l1_watcher.subscribe();
    task_executor.spawn_critical_task("eez-deriver", async move {
        deriver_run.run(deriver_events).await;
    });

    // Signing only after boot: a syncing composer would sign stale heads under
    // the newest version, which followers prefer.
    if let Some(key) = sequencer_key {
        let domain = eez_seq_sig::HeadDomain {
            l2_chain_id,
            registry: eez_registry,
            rollup_id: rollup_config.rollup_id,
        };
        let head_store = head_signer::SignedHeadStore::default();
        if let Some(cfg) = p2p_config {
            let overlay = eez_p2p::Overlay::new(
                cfg,
                eez_p2p::keypair(&network.secret_key().to_secret_bytes())?,
                eez_p2p::Validator::new(domain, key.address()),
                eez_node_common::discover(network),
            )?;
            task_executor
                .spawn_critical_task("eez-p2p", overlay.run(Some(head_store.subscribe()), None));
        }
        let now_ms = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        task_executor.spawn_critical_task(
            "eez-head-signer",
            head_signer::run_head_signer(
                block_committer.subscribe_head(),
                provider.clone(),
                eez_seq_sig::HeadSigner::new(key, domain, now_ms),
                head_store,
            ),
        );
    }

    event!(name: "eez.node.sequencer.spawned", Level::INFO, mode = "composer", "spawning eez sequencer (L1-anchored)");
    task_executor.spawn_critical_task("eez-sequencer", async move {
        sequencer.run().await;
    });

    event!(name: "eez.node.composer.spawned", Level::INFO, "spawning eez composer umbrella");
    let composer_events = l1_watcher.subscribe();
    task_executor.spawn_critical_task("eez-composer", async move {
        batcher.run(composer_events).await;
    });

    // Start polling last: every consumer is subscribed and catch-up
    // covered every block up to its seed, so the watcher owns all blocks
    // strictly after its seed — no startup scan gap.
    task_executor.spawn_critical_task(
        "eez-l1-watcher",
        l1_watcher.polling(l1_seed_number, l1_seed_hash),
    );
    xchain_ready.store(true, std::sync::atomic::Ordering::Relaxed);

    handle.wait_for_node_exit().await
}

/// Build the `EmbeddedL1Config` from env; all vars optional, with testing
/// defaults so the smoke harness only overrides what it needs.
///
///   - `EEZ_L1_HTTP_PORT` — default `18545` (WS = http_port + 1)
///   - `EEZ_L1_AUTH_PORT` — default `http_port + 6`
///   - `EEZ_L1_P2P_PORT`  — default `30444` (P2P + discv4)
///   - `EEZ_L1_DISCV5_PORT` — default `p2p_port + 10` (discv5 UDP)
///   - `EEZ_L1_DATADIR`   — default `$TMPDIR/eez-l1-embedded` (ephemeral)
///   - `EEZ_L1_CHAIN_PATH` — L1 genesis JSON; unset → reth's `dev`
///     chainspec (all forks at genesis, no funded accounts)
fn build_embedded_l1_config() -> eyre::Result<l1_embedded::EmbeddedL1Config> {
    use reth_cli::chainspec::ChainSpecParser;

    let http_port = env::var("EEZ_L1_HTTP_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(18545);
    // Auth RPC port — kept clear of the WS port (which
    // build_network_rpc_args derives as http_port + 1) and configurable
    // so it can dodge a default-port collision with other nodes on the
    // host. Defaults to http_port + 6.
    let auth_port = env::var("EEZ_L1_AUTH_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(http_port.wrapping_add(6));
    let p2p_port = env::var("EEZ_L1_P2P_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(30444);
    // discv5 UDP port — kept separate from p2p_port (discv4) and
    // configurable so it can dodge a default-port collision with other
    // nodes on the host. Defaults to p2p_port + 10.
    let discv5_port = env::var("EEZ_L1_DISCV5_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(p2p_port.wrapping_add(10));
    let datadir = env::var("EEZ_L1_DATADIR").map_or_else(
        |_| std::env::temp_dir().join("eez-l1-embedded"),
        std::path::PathBuf::from,
    );

    // Chain spec: explicit path wins. Otherwise default to reth's
    // built-in `dev` chainspec — same shape `reth --chain dev` uses,
    // which has all forks (including Cancun/Prague where supported)
    // active at genesis with a couple of pre-funded dev EOAs.
    let chain_arg = env::var("EEZ_L1_CHAIN_PATH").unwrap_or_else(|_| "dev".to_string());
    let dev_chain_spec = EthereumChainSpecParser::parse(&chain_arg)
        .map_err(|e| eyre::eyre!("EEZ_L1_CHAIN_PATH={chain_arg}: {e}"))?;

    // L1 chain selector: `testing` (vanilla EthereumNode, auto-mine 5s),
    // `devnet` (EthereumNode + external CL), or `chiado`
    // (reth_gnosis::GnosisNode, real chiado state). The
    // `dev_chain_spec` is consumed by testing/devnet paths.
    let kind = l1_embedded::L1ChainKind::from_env();

    // JWT secret path — required for chiado/devnet (lighthouse engine API
    // auth); optional for testing mode (no external CL).
    let jwtsecret = env::var("EEZ_L1_JWT_SECRET")
        .ok()
        .map(std::path::PathBuf::from);

    let trusted_peers = env::var("EEZ_L1_TRUSTED_PEERS")
        .ok()
        .map(|peers| {
            peers
                .split([',', ' '])
                .map(str::trim)
                .filter(|peer| !peer.is_empty())
                .map(str::parse)
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?
        .unwrap_or_default();

    Ok(l1_embedded::EmbeddedL1Config {
        dev_chain_spec,
        kind,
        datadir,
        http_port,
        auth_port,
        p2p_port,
        discv5_port,
        jwtsecret,
        trusted_peers,
    })
}
