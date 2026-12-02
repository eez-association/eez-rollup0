//! Launcher for the production eez Composer node.
//!
//! Wraps reth with our composer stack: reth provides the EVM, storage,
//! networking, RPC, and engine; we provide block production
//! (Sequencer + Scheduler), L1 anchoring (`L1Watcher` + Deriver), and
//! batch submission (Composer umbrella).
//!
//! The stack is cut in two sides that talk only through the `Composer` and
//! `BlockBuilder` traits: `composer` (held pool, fronts, composition, block
//! building) and `sequencer` (commit, L1, batching, proving, posting,
//! recovery). `launch_composer` starts both in order and hands each the
//! `Shared` handles of the one L2 reth and L1 this process runs.
//!
mod bundle_rpc;
mod composer;
mod composer_rpc;
mod conductor;
mod head_signer;
mod ingress;
mod l1_embedded;
mod sequencer;
mod witness_source;

use std::{env, str::FromStr, sync::Arc};

use alloy_primitives::Address;
use eez_composer::{HeldPool, RollupConfig};
use eez_driver::{BlockCommitterHandle, RollupTiming};
use eez_l1::{L1WatcherConfig, SubmitterConfig};
use eez_node_common::EezNode;
use eez_node_common::{
    L2NodeBuilder, NoRoleArgs, boot, node_cli, sync_mode_from_env, wait_for_idle_engine,
    wait_for_l1_ready, warn_on_deprecated_env,
};
use reth_ethereum_cli::chainspec::EthereumChainSpecParser;
use reth_network::{NetworkInfo as _, PeersInfo as _};
use reth_node_ethereum::EthereumNode;
use tracing::{Level, event};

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

/// What both sides hold for the one L2 reth and the L1 this process runs
/// against: shared configuration and handles, never one side's own state.
struct Shared<P> {
    /// This rollup's id, fee recipient and external-batch mode.
    rollup_config: RollupConfig,
    /// The EEZ registry on L1.
    eez_registry: Address,
    /// The `EEZL2` predeploy on L2.
    eezl2_address: Address,
    /// The embedded L1's chain id.
    l1_source_chain_id: u64,
    /// The L2 chain spec.
    chain_spec: Arc<reth_chainspec::ChainSpec>,
    /// The L2 reth's provider.
    provider: P,
    /// The L2 EVM config, the one the engine validates with.
    evm_config: eez_evm::EezEvmConfig,
    /// The L1 RPC: postBatch submission and inbound source-chain reads.
    l1_provider: alloy_provider::RootProvider,
    /// The L2 node's task executor.
    task_executor: reth_tasks::TaskExecutor,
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
    let sequencer_key = sequencer::sequencer_key_from_env()?;
    if sequencer_key.is_none() {
        event!(
            name: "eez.node.head_signer.disabled",
            Level::WARN,
            "EEZ_SEQUENCER_KEY not set; this composer does not sign heads",
        );
    }
    // Fail before launching either reth if no usable prover is configured.
    let proving = sequencer::proving_from_env()?;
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
        if env::var_os("EEZ_CONDUCTOR_CONFIG").is_some()
            && matches!(l1_cfg.kind, l1_embedded::L1ChainKind::Testing)
        {
            eyre::bail!(
                "HA requires a shared L1 and a target-enforcing bundle relay; the embedded testing chain's mempool bundle shim is unsupported"
            );
        }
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
    let composer_info =
        composer::composer_info(eez_registry, eezl2_address, l1_source_chain_id, l2_chain_id)?;
    let front_composer_info = Arc::new(serde_json::to_value(&composer_info)?);
    let rollup_config = RollupConfig::from_env(
        eez_evm::fee_collector(&builder.config().chain.genesis.config)?.unwrap_or_default(),
    )?;
    // Read before launch so a misconfiguration fails fast.
    let p2p_config = sequencer::p2p_config_from_env(
        l2_chain_id,
        rollup_config.rollup_id,
        sequencer_key.is_some(),
    )?;
    let conductor_config = match env::var("EEZ_CONDUCTOR_CONFIG") {
        Ok(path) => {
            let mut config: eez_conductor::Config = serde_json::from_slice(&std::fs::read(path)?)?;
            // Peers from another chain/domain must never exchange votes or state.
            config.cluster = format!(
                "{}:{l2_chain_id}:{eez_registry}:{}:{}",
                config.cluster,
                rollup_config.rollup_id,
                builder.config().chain.genesis_hash()
            );
            config.validate()?;
            Some(config)
        }
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let conductor_slot = conductor_config
        .as_ref()
        .map(|_| Arc::new(std::sync::OnceLock::new()));
    // Before launch: the L2 pool refuses the cross-chain txs this pool holds.
    let held_pool = Arc::new(HeldPool::new());
    let handle = builder
        .node(EezNode {
            held: Some(composer::l2_pool_filter(&held_pool)),
        })
        .extend_rpc_modules(move |ctx| {
            composer_rpc::install_composer_rpc(ctx, composer_info.clone())
        })
        .launch_with_debug_capabilities()
        .await?;

    let chain_spec: Arc<_> = handle.node.chain_spec();
    let provider = handle.node.provider.clone();
    let payload_builder_handle = handle.node.payload_builder_handle.clone();
    let beacon_engine_handle = handle.node.add_ons_handle.beacon_engine_handle.clone();
    let task_executor = handle.node.task_executor.clone();
    let network = handle.node.network.clone();

    // Env reads come first so a bad L1 env fails at startup, not after a backfill.
    let settings = sequencer::Settings {
        sequencer_key,
        proving,
        blob_da,
        p2p_config,
        timing: RollupTiming::from_env()?,
        submitter_config: SubmitterConfig::from_env()?,
        l1_watcher_config: L1WatcherConfig::from_env()?,
    };

    // EVM config feeds the manual Sync-block construction path
    // (build_sync_block → reth-evm BlockBuilder). Same chain spec
    // the engine uses, so blocks produced here pass validation
    // when reth ingests them via newPayload.
    let evm_config = eez_evm::EezEvmConfig::new_l2(chain_spec.clone())?;

    use eez_composer::{GnosisL1Adapter, LocalChainClient};
    use eez_protocol::rollup_id::RollupId;
    let l1_rollup_id = RollupId(composer::read_l1_rollup_id()?);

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

    // Submission RPC for postBatch and inbound source-chain reads. This can
    // differ from the embedded L1 used for local source simulation (the E2E
    // harness deliberately uses Anvil here).
    let l1_rpc_url: reqwest::Url = env::var("EEZ_L1_RPC_URL")
        .map_err(|_| eyre::eyre!("EEZ_L1_RPC_URL required for L1 forwarding"))?
        .parse()
        .map_err(|e| eyre::eyre!("EEZ_L1_RPC_URL malformed: {e}"))?;
    let shared = Shared {
        rollup_config,
        eez_registry,
        eezl2_address,
        l1_source_chain_id,
        chain_spec,
        provider,
        evm_config,
        l1_provider: alloy_provider::RootProvider::new_http(l1_rpc_url),
        task_executor,
    };
    let composer_side = composer::ComposerSide::bind(
        &shared,
        held_pool,
        l1_rollup_id,
        l1_entry_client,
        front_composer_info,
        conductor_slot.clone(),
    )?;

    // The committer reads reth's head, which a resumed backfill is still moving.
    wait_for_idle_engine(|| network.is_syncing()).await;
    let block_committer = BlockCommitterHandle::spawn_from_provider(
        &shared.provider,
        beacon_engine_handle,
        payload_builder_handle,
        Some(settings.witness_sender()),
    )?;

    let handles = composer_side.build(&shared, &block_committer)?;
    // Blob posting uses the fork schedule of the embedded L1.
    let l1_chain_spec: Arc<reth_chainspec::ChainSpec> = match &embedded_l1 {
        EmbeddedL1::Ethereum(handle) => handle.node.chain_spec(),
        EmbeddedL1::Chiado(handle) => Arc::new(handle.node.chain_spec().inner.clone()),
    };
    let sequencer_side = sequencer::SequencerSide::build(
        &shared,
        &block_committer,
        handles,
        settings,
        l1_chain_spec,
        sync_mode,
    )
    .await?;

    let l1_reader = sequencer_side.submitter.reader();
    let probe = sync_mode.readiness_probe(sequencer_side.deploy_block);
    wait_for_l1_ready(&l1_reader, probe, shared.l1_source_chain_id).await?;
    composer_side.validate_fronts().await?;

    let l1_seed = boot(
        sync_mode,
        &shared.provider,
        &block_committer,
        &sequencer_side.deriver,
        &l1_reader,
        || network.num_connected_peers(),
        "composer",
    )
    .await?;
    sequencer::drop_unsettled_tail(
        &shared.provider,
        &block_committer,
        sequencer_side.l1_head.cursor(),
    )
    .await?;

    // A process still booting/catching up must not become Raft leader and hold
    // up already-healthy replicas. Join only once the engine and L1 are ready.
    let conductor = if let Some(config) = conductor_config {
        let conductor = eez_conductor::Conductor::start(config).await?;
        let recovery = sequencer_side.recovery.clone();
        conductor.install_checkpoint(Arc::new(move || recovery.checkpoint()))?;
        block_committer.install_journal(Arc::new(conductor::Journal(
            conductor.clone(),
            sequencer_side.l1_head.clone(),
            shared.provider.clone(),
        )))?;
        conductor_slot
            .as_ref()
            .expect("HA slot configured")
            .set(conductor.clone())
            .map_err(|_| eyre::eyre!("conductor initialized twice"))?;
        Some(conductor)
    } else {
        None
    };

    if let Some(c) = &conductor {
        shared.task_executor.spawn_critical_task(
            "eez-conductor",
            conductor::run(
                c.clone(),
                block_committer.clone(),
                shared.provider.clone(),
                sequencer_side.batcher.clone(),
                sequencer_side.recovery.clone(),
                sequencer_side.l1_head.clone(),
                l1_reader.clone(),
            ),
        );
    }
    sequencer_side.spawn(&shared, &block_committer, network, l1_seed)?;
    composer_side.open_fronts();

    let result = handle.wait_for_node_exit().await;
    if let Some(conductor) = conductor {
        conductor.shutdown().await?;
    }
    result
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
