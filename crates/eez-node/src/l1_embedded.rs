//! Embedded L1 reth — the config of the second `NodeBuilder` that composer
//! mode launches alongside the L2 reth, and its launch. Runtime modes:
//!   - **Devnet** (vanilla EthereumNode, CL-driven) — private PoS L1.
//!     `EEZ_L1_CHAIN=devnet`.
//!   - **Chiado** (reth_gnosis::GnosisNode) — real chiado state from the
//!     mounted datadir, driven via engine-API by an external lighthouse
//!     CL. `EEZ_L1_CHAIN=chiado`.
//!   - **Testing** (vanilla EthereumNode, 5s auto-mine) — dev mode with the
//!     non-atomic mock bundle RPC; the default. `EEZ_L1_CHAIN=testing`.
//!
//! [`launch`] starts the node; [`chain_spec_from_env`] reads the same chain
//! spec without a node, for the sequencer, which reads L1 over RPC.

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use alloy_consensus::Header;
use alloy_eips::BlockNumHash;
use alloy_primitives::{Address, B256};
use alloy_rpc_types_engine::PayloadAttributes;
use eez_composer::{FinalizedMoves, GnosisL1Adapter, LocalChainClient, finalized_moves};
use eez_protocol::rollup_id::RollupId;
use eyre::Result;
use reth_chain_state::ForkChoiceSubscriptions;
use reth_chainspec::{ChainSpec, EthChainSpec as _, EthereumHardforks};
use reth_ethereum_cli::chainspec::EthereumChainSpecParser;
use reth_gnosis::spec::{chains::CHIADO_GENESIS, gnosis_spec::GnosisChainSpec};
use reth_network_peers::TrustedPeer;
use reth_node_api::PayloadAttributesBuilder;
use reth_node_core::{
    args::{DatadirArgs, NetworkArgs, RpcServerArgs},
    node_config::NodeConfig,
};
use reth_node_ethereum::EthereumNode;
use reth_primitives_traits::{BlockHeader, SealedHeader};
use reth_rpc_server_types::{RethRpcModule, RpcModuleSelection};
use reth_storage_api::{BlockIdReader, BlockNumReader, HeaderProvider, StateProviderFactory};
use reth_tasks::{Runtime, TaskExecutor};
use tracing::{Level, event};

/// Block time for the testing embedded L1. 5s gives the composer a wide
/// window to land `postBatch + user_tx` in the same L1 block (invariant
/// 4's atomicity requirement); a 1s window lets dev-reth's auto-mine
/// split the two `send_raw_transaction` roundtrips across blocks.
pub const TESTING_L1_BLOCK_TIME: std::time::Duration = std::time::Duration::from_secs(5);

/// Timestamp of the testing L1's next block, at wall-clock second `now`.
///
/// A block lands one [`TESTING_L1_BLOCK_TIME`] slot after its parent, however
/// late it is mined, so a postBatch pinned to `parent + slot` lands in its
/// block even when the node stalls. The dev miner replays the ticks it missed
/// during a pause back to back; each block they mine is one slot closer to
/// the wall clock.
///
/// On `restart`, or when the next slot would be ahead of the wall clock, the
/// block takes the wall-clock second instead, or the second after its parent
/// if that is later. That starts a new grid.
pub(crate) fn next_l1_timestamp(parent: u64, now: u64, restart: bool) -> u64 {
    let on_grid = parent.saturating_add(TESTING_L1_BLOCK_TIME.as_secs());
    if restart || on_grid > now {
        return now.max(parent.saturating_add(1));
    }
    on_grid
}

/// Payload attributes for the testing L1's dev miner: reth's defaults, with
/// the timestamp from [`next_l1_timestamp`].
#[derive(Debug)]
pub struct TestingL1Attributes {
    chain_spec: Arc<ChainSpec>,
    /// The timestamp given last. A parent with another timestamp restarts the
    /// grid: the first block after launch, or a block that was not mined.
    last: AtomicU64,
}

impl TestingL1Attributes {
    pub fn new(chain_spec: Arc<ChainSpec>) -> Self {
        Self {
            chain_spec,
            last: AtomicU64::new(u64::MAX),
        }
    }
}

impl PayloadAttributesBuilder<PayloadAttributes, Header> for TestingL1Attributes {
    fn build(&self, parent: &SealedHeader<Header>) -> PayloadAttributes {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock after 1970")
            .as_secs();
        let parent = parent.header().timestamp;
        let restart = self.last.load(Ordering::Relaxed) != parent;
        let timestamp = next_l1_timestamp(parent, now, restart);
        self.last.store(timestamp, Ordering::Relaxed);
        // The fields below follow reth's `LocalPayloadAttributesBuilder`.
        PayloadAttributes {
            timestamp,
            prev_randao: B256::random(),
            suggested_fee_recipient: Address::random(),
            withdrawals: self
                .chain_spec
                .is_shanghai_active_at_timestamp(timestamp)
                .then(Default::default),
            parent_beacon_block_root: self
                .chain_spec
                .is_cancun_active_at_timestamp(timestamp)
                .then(B256::random),
            slot_number: self
                .chain_spec
                .is_amsterdam_active_at_timestamp(timestamp)
                .then_some(0),
            ..Default::default()
        }
    }
}

/// How long the embedded L1's graceful tasks get to finish when it stops,
/// reth's own default for a node's runtime.
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// HTTP modules of every embedded L1. `debug` serves the block traces the
/// batch scan reads for batches a contract posted.
const L1_HTTP_MODULES: [RethRpcModule; 4] = [
    RethRpcModule::Eth,
    RethRpcModule::Net,
    RethRpcModule::Web3,
    RethRpcModule::Debug,
];

/// Which L1 chain the embedded L1 NodeBuilder should serve. Selected
/// by `EEZ_L1_CHAIN` env at startup; defaults to `Testing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum L1ChainKind {
    /// `reth_gnosis::GnosisNode` loading the chiado preset; no
    /// auto-mine — engine API driven by an external lighthouse CL.
    Chiado,
    /// Private PoS Ethereum node driven by an external consensus client.
    Devnet,
    /// Vanilla `EthereumNode` in dev mode (5s auto-mine, --chain dev) with the non-atomic mock bundle RPC.
    Testing,
}

impl L1ChainKind {
    pub fn from_env() -> Self {
        match std::env::var("EEZ_L1_CHAIN").as_deref() {
            Ok("chiado") => Self::Chiado,
            Ok("devnet") => Self::Devnet,
            _ => Self::Testing,
        }
    }
}

/// Config knobs for the embedded L1 launch, read from env by
/// [`EmbeddedL1Config::from_env`]; defaults match a no-config-needed testing
/// workflow.
#[derive(Debug, Clone)]
pub struct EmbeddedL1Config {
    /// L1 dev chain spec (genesis + hardforks). Used by Testing and Devnet;
    /// ignored by Chiado (which loads its own GnosisChainSpec).
    pub dev_chain_spec: Arc<ChainSpec>,
    /// Which L1 chain the embedded node serves.
    pub kind: L1ChainKind,
    /// Where reth stores L1 chain data + static files. For chiado
    /// this should be the pre-synced chiado-db (symlink or rsync
    /// from the operator's snapshot).
    pub datadir: PathBuf,
    /// HTTP RPC port (so smoke harnesses + `cast` can POST txs to L1).
    pub http_port: u16,
    /// Auth RPC port (engine API). Chiado/Devnet mode: external lighthouse
    /// dials in here.
    pub auth_port: u16,
    /// P2P + discv4 discovery port. Testing mode: disabled. Chiado/Devnet mode:
    /// needed for libp2p peering.
    pub p2p_port: u16,
    /// discv5 UDP port. Separate from `p2p_port` so the embedded L1's
    /// discv5 doesn't bind reth's default port and collide with another
    /// node on the host.
    pub discv5_port: u16,
    /// Path to JWT secret file. Required in chiado/devnet mode (shared with
    /// lighthouse via volume mount).
    pub jwtsecret: Option<PathBuf>,
    /// Static execution peers for private networks.
    pub trusted_peers: Vec<TrustedPeer>,
}

/// Build a reth `NodeConfig<ChainSpec>` for the embedded L1 testing node
/// (vanilla EthereumNode in dev mode).
pub fn build_testing_node_config(cfg: &EmbeddedL1Config) -> Result<NodeConfig<ChainSpec>> {
    let (network_args, rpc_args) = build_network_rpc_args(cfg)?;
    let mut node_cfg = NodeConfig::new(cfg.dev_chain_spec.clone())
        .with_datadir_args(DatadirArgs {
            datadir: cfg.datadir.clone().into(),
            ..DatadirArgs::default()
        })
        .with_network(network_args)
        .with_rpc(rpc_args)
        .dev();
    node_cfg.dev.block_time = Some(TESTING_L1_BLOCK_TIME);
    // Synchronous state-root path for dev determinism.
    node_cfg.engine.state_root_fallback = true;
    // This miner is the only copy of its chain: persist every block promptly
    // so a killed node restarts at its tip instead of dozens of blocks back.
    node_cfg.engine.persistence_threshold = 2;
    node_cfg.engine.num_state_masking_blocks = 0;
    node_cfg.engine.memory_block_buffer_target = Some(0);
    // Its pool holds the bundles the mock bundle RPC forwards, which a
    // builder drops once their block has passed: none outlive a restart.
    node_cfg.txpool.disable_transactions_backup = true;
    Ok(node_cfg)
}

/// Build a reth `NodeConfig<GnosisChainSpec>` for chiado. NOT dev
/// mode — block production happens via engine-API from an external
/// lighthouse CL (which we expect the operator to launch separately
/// via `scripts/launch-chiado-lighthouse.sh` / docker-compose).
pub fn build_chiado_node_config(cfg: &EmbeddedL1Config) -> Result<NodeConfig<GnosisChainSpec>> {
    let (network_args, mut rpc_args) = build_network_rpc_args(cfg)?;
    // Keep discovery ENABLED. `newPayload` only lets the EL *execute*
    // blocks whose parent it already holds — it is not a sync path. A
    // snapshot behind the chain tip must backfill the gap over P2P, so
    // the EL needs peers (chiado bootnodes come from the GnosisChainSpec;
    // discovery runs on `cfg.p2p_port`, set in build_network_rpc_args, so
    // it won't collide with another reth on the host).
    // Bind auth RPC to all interfaces so docker-compose lighthouse
    // (host-network mode) can reach it. JWT secret guards access.
    rpc_args.auth_addr = "0.0.0.0".parse().expect("static addr");
    rpc_args.auth_jwtsecret = cfg.jwtsecret.clone();
    let chain_spec: Arc<GnosisChainSpec> = Arc::new(GnosisChainSpec::from(CHIADO_GENESIS.clone()));
    let mut node_cfg = NodeConfig::new(chain_spec)
        .with_datadir_args(DatadirArgs {
            datadir: cfg.datadir.clone().into(),
            ..DatadirArgs::default()
        })
        .with_network(network_args)
        .with_rpc(rpc_args);
    // Reth's async StateRootTask has computed wrong roots for gnosis chains
    // (→ "incorrect state root" / SIGABRT on chiado newPayload); force the
    // synchronous state-root path (as the Testing L1 does).
    node_cfg.engine.state_root_fallback = true;
    Ok(node_cfg)
}

/// Build a private L1 driven by an external consensus client.
pub fn build_devnet_node_config(cfg: &EmbeddedL1Config) -> Result<NodeConfig<ChainSpec>> {
    let (mut network_args, mut rpc_args) = build_network_rpc_args(cfg)?;
    // A private chain uses its configured peers, not public DNS discovery.
    // Avoid initializing a system DNS resolver for this unused service.
    network_args.discovery.disable_dns_discovery = true;
    rpc_args.auth_addr = "0.0.0.0".parse().expect("static addr");
    rpc_args.auth_jwtsecret = cfg.jwtsecret.clone();
    let mut node_cfg = NodeConfig::new(cfg.dev_chain_spec.clone())
        .with_datadir_args(DatadirArgs {
            datadir: cfg.datadir.clone().into(),
            ..DatadirArgs::default()
        })
        .with_network(network_args)
        .with_rpc(rpc_args);
    node_cfg.engine.state_root_fallback = true;
    Ok(node_cfg)
}

/// The L1 chain spec `EEZ_L1_CHAIN` and `EEZ_L1_CHAIN_PATH` name, read
/// without launching a node: chiado's preset, else the chain at
/// `EEZ_L1_CHAIN_PATH` (reth's `dev` chain when unset).
///
/// # Errors
///
/// `EEZ_L1_CHAIN_PATH` names no chain reth can parse.
pub(crate) fn chain_spec_from_env() -> Result<Arc<ChainSpec>> {
    Ok(match L1ChainKind::from_env() {
        L1ChainKind::Chiado => Arc::new(GnosisChainSpec::from(CHIADO_GENESIS.clone()).inner),
        L1ChainKind::Devnet | L1ChainKind::Testing => dev_chain_spec_from_env()?,
    })
}

/// The chain at `EEZ_L1_CHAIN_PATH`; reth's `dev` chain when unset.
fn dev_chain_spec_from_env() -> Result<Arc<ChainSpec>> {
    use reth_cli::chainspec::ChainSpecParser;

    let chain_arg = std::env::var("EEZ_L1_CHAIN_PATH").unwrap_or_else(|_| "dev".to_string());
    EthereumChainSpecParser::parse(&chain_arg)
        .map_err(|e| eyre::eyre!("EEZ_L1_CHAIN_PATH={chain_arg}: {e}"))
}

impl EmbeddedL1Config {
    /// The embedded L1's config from env; every variable is optional, with
    /// testing defaults so the smoke harness only overrides what it needs.
    ///
    ///   - `EEZ_L1_HTTP_PORT` — default `18545` (WS = http_port + 1)
    ///   - `EEZ_L1_AUTH_PORT` — default `http_port + 6`
    ///   - `EEZ_L1_P2P_PORT`  — default `30444` (P2P + discv4)
    ///   - `EEZ_L1_DISCV5_PORT` — default `p2p_port + 10` (discv5 UDP)
    ///   - `EEZ_L1_DATADIR`   — default `$TMPDIR/eez-l1-embedded` (ephemeral)
    ///   - `EEZ_L1_CHAIN_PATH` — L1 genesis JSON; unset → reth's `dev`
    ///     chainspec (all forks at genesis, the usual funded dev accounts)
    ///   - `EEZ_L1_CHAIN` — `testing` (default), `devnet` or `chiado`
    ///   - `EEZ_L1_JWT_SECRET`, `EEZ_L1_TRUSTED_PEERS` — for an external
    ///     consensus client
    ///
    /// # Errors
    ///
    /// The chain path or a trusted peer does not parse.
    pub fn from_env() -> Result<Self> {
        let port = |name: &str, default: u16| {
            std::env::var(name)
                .ok()
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(default)
        };
        let http_port = port("EEZ_L1_HTTP_PORT", 18545);
        // Kept clear of the WS port (http_port + 1).
        let auth_port = port("EEZ_L1_AUTH_PORT", http_port.wrapping_add(6));
        let p2p_port = port("EEZ_L1_P2P_PORT", 30444);
        let discv5_port = port("EEZ_L1_DISCV5_PORT", p2p_port.wrapping_add(10));
        let datadir = std::env::var("EEZ_L1_DATADIR").map_or_else(
            |_| std::env::temp_dir().join("eez-l1-embedded"),
            PathBuf::from,
        );
        let jwtsecret = std::env::var("EEZ_L1_JWT_SECRET").ok().map(PathBuf::from);
        let trusted_peers = std::env::var("EEZ_L1_TRUSTED_PEERS")
            .ok()
            .map(|peers| {
                peers
                    .split([',', ' '])
                    .map(str::trim)
                    .filter(|peer| !peer.is_empty())
                    .map(str::parse)
                    .collect::<std::result::Result<Vec<_>, _>>()
            })
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            dev_chain_spec: dev_chain_spec_from_env()?,
            kind: L1ChainKind::from_env(),
            datadir,
            http_port,
            auth_port,
            p2p_port,
            discv5_port,
            jwtsecret,
            trusted_peers,
        })
    }
}

/// The running embedded L1 node.
pub(crate) struct L1Node {
    /// Keeps the node running.
    handle: Box<dyn std::any::Any + Send>,
    /// The runtime its tasks run on, apart from the L2 node's.
    runtime: Runtime,
    /// Reads its canonical head.
    head: Box<dyn Fn() -> Option<BlockNumHash> + Send>,
}

impl L1Node {
    fn new<H, P>(runtime: Runtime, provider: P, handle: H) -> Self
    where
        H: Send + 'static,
        P: BlockNumReader + Send + 'static,
    {
        Self {
            handle: Box::new(handle),
            runtime,
            head: Box::new(move || {
                let info = provider.chain_info().ok()?;
                Some(BlockNumHash::new(info.best_number, info.best_hash))
            }),
        }
    }

    /// Its canonical head, if it can be read.
    pub(crate) fn head(&self) -> Option<BlockNumHash> {
        (self.head)()
    }

    /// Keeps the node running until `executor` shuts down gracefully, as on
    /// SIGTERM, and then shuts its runtime down gracefully the way the L2
    /// node's is, waiting up to [`GRACEFUL_SHUTDOWN_TIMEOUT`] for its graceful
    /// tasks, its engine saving the blocks it holds in memory among them. The
    /// wait runs as one of `executor`'s graceful tasks, so `executor`'s own
    /// graceful wait bounds it too; when `executor` stops any other way, the
    /// L1 node gets no graceful shutdown.
    pub(crate) fn stop_with(self, executor: &TaskExecutor) {
        executor.spawn_with_graceful_shutdown_signal(|shutdown| async move {
            let guard = shutdown.await;
            let runtime = self.runtime.clone();
            // Waits, blocking, for the L1 node's graceful tasks to finish.
            let stopped = tokio::task::spawn_blocking(move || {
                runtime.graceful_shutdown_with_timeout(GRACEFUL_SHUTDOWN_TIMEOUT)
            })
            .await;
            let head = self.head();
            event!(
                name: "eez.node.l1_embedded.stopped",
                Level::INFO,
                event_name = "eez.node.l1_embedded.stopped",
                stopped = matches!(stopped, Ok(true)),
                head.number = head.map(|head| head.number),
                head.hash = head.map(|head| head.hash.to_string()),
                "embedded L1 stopped at #{{head.number}}",
            );
            drop(self.handle);
            drop(guard);
        });
    }
}

/// Subscribes to the moves of a chain's finalized block.
pub(crate) type SubscribeFinalized = Arc<dyn Fn() -> FinalizedMoves + Send + Sync>;

/// The embedded L1 reth.
pub(crate) struct EmbeddedL1 {
    /// The running node.
    pub(crate) node: L1Node,
    /// The L1 chain spec.
    pub(crate) chain_spec: Arc<ChainSpec>,
    /// The L1 entry client that simulates source txs on this node's state.
    pub(crate) entry_client: Arc<LocalChainClient>,
    /// Subscribes to the moves of this node's finalized block.
    pub(crate) finalized_moves: SubscribeFinalized,
}

impl EmbeddedL1 {
    /// The launched `node` of `kind`, its entry client on `provider`
    /// simulating source txs as rollup `l1_rollup_id` against `eez_registry`,
    /// and the moves of its finalized block. Source simulation uses
    /// `EezEvmConfig`'s transaction EVM, not its L2 block executor; L1
    /// consensus stays with the upstream node.
    fn new<P>(
        kind: &'static str,
        runtime: Runtime,
        handle: impl Send + 'static,
        provider: P,
        chain_spec: Arc<ChainSpec>,
        l1_rollup_id: RollupId,
        eez_registry: Address,
    ) -> Result<Self>
    where
        P: StateProviderFactory
            + HeaderProvider<Header = Header>
            + BlockIdReader
            + ForkChoiceSubscriptions<Header: BlockHeader>
            + Clone
            + Send
            + Sync
            + 'static,
    {
        let node = L1Node::new(runtime, provider.clone(), handle);
        let chain = provider.clone();
        let finalized_moves: SubscribeFinalized = Arc::new(move || finalized_moves(&chain));
        let head = node.head();
        event!(
            name: "eez.node.l1_embedded.ready",
            Level::INFO,
            kind,
            l1_chain_id = %chain_spec.chain(),
            head.number = head.map(|head| head.number),
            head.hash = head.map(|head| head.hash.to_string()),
            "embedded L1 reth ({kind}) ready",
        );
        let entry_client = LocalChainClient::new_entry(
            provider,
            eez_evm::EezEvmConfig::new(Arc::clone(&chain_spec))?,
            l1_rollup_id,
            eez_registry,
            eez_protocol::ChainDialect::EvmL1Style,
        );
        Ok(Self {
            node,
            chain_spec,
            entry_client,
            finalized_moves,
        })
    }
}

/// Launches the embedded L1 the env describes ([`EmbeddedL1Config::from_env`]):
/// testing (dev mode, 5 s blocks, the mock bundle RPC), devnet (an external
/// consensus client) or chiado (`reth_gnosis::GnosisNode` and an external
/// lighthouse). Its entry client simulates source txs as rollup
/// `l1_rollup_id` against `eez_registry`.
///
/// # Errors
///
/// The config does not parse, or the node or its database fails to start.
pub(crate) async fn launch(l1_rollup_id: RollupId, eez_registry: Address) -> Result<EmbeddedL1> {
    let l1_cfg = EmbeddedL1Config::from_env()?;
    let runtime = reth_tasks::RuntimeBuilder::new(reth_tasks::RuntimeConfig::default().with_tokio(
        reth_tasks::TokioConfig::existing_handle(tokio::runtime::Handle::current()),
    ))
    .build()
    .map_err(|e| eyre::eyre!("L1 embedded RuntimeBuilder: {e}"))?;
    let open_db = |path: PathBuf, context: &str| {
        reth_db::init_db(path, reth_db::mdbx::DatabaseArguments::default())
            .map_err(|e| eyre::eyre!("{context}: {e}"))
    };
    match l1_cfg.kind {
        L1ChainKind::Devnet => {
            let node_cfg = build_devnet_node_config(&l1_cfg)?;
            let db = open_db(node_cfg.datadir().db(), "L1 embedded init_db")?;
            event!(
                name: "eez.node.l1_embedded.launching",
                Level::INFO,
                kind = "devnet",
                http_port = l1_cfg.http_port,
                auth_port = l1_cfg.auth_port,
                "launching embedded L1 reth (devnet); external consensus client must connect to authrpc",
            );
            let handle = reth_node_builder::NodeBuilder::new(node_cfg)
                .with_database(db)
                .with_launch_context(runtime.clone())
                .node(EthereumNode::default())
                .launch_with_debug_capabilities()
                .await?;
            let (provider, chain_spec) = (handle.node.provider.clone(), handle.node.chain_spec());
            EmbeddedL1::new(
                "devnet",
                runtime,
                handle,
                provider,
                chain_spec,
                l1_rollup_id,
                eez_registry,
            )
        }
        L1ChainKind::Testing => {
            let node_cfg = build_testing_node_config(&l1_cfg)?;
            let db = open_db(node_cfg.datadir().db(), "L1 embedded init_db")?;
            event!(
                name: "eez.node.l1_embedded.launching",
                Level::INFO,
                kind = "testing",
                http_port = l1_cfg.http_port,
                "launching embedded L1 reth (testing)",
            );
            // Block timestamps on a 5 s grid, so a stall near a second
            // boundary does not move a pinned postBatch's block.
            let attributes = TestingL1Attributes::new(node_cfg.chain.clone());
            let handle = reth_node_builder::NodeBuilder::new(node_cfg)
                .with_database(db)
                .with_launch_context(runtime.clone())
                .node(EthereumNode::default())
                .extend_rpc_modules(crate::bundle_rpc::install_dev_bundle_rpc)
                .launch_with_debug_capabilities()
                .with_payload_attributes_builder(attributes)
                .await?;
            let (provider, chain_spec) = (handle.node.provider.clone(), handle.node.chain_spec());
            EmbeddedL1::new(
                "testing",
                runtime,
                handle,
                provider,
                chain_spec,
                l1_rollup_id,
                eez_registry,
            )
        }
        L1ChainKind::Chiado => {
            let node_cfg = build_chiado_node_config(&l1_cfg)?;
            let db = open_db(node_cfg.datadir().db(), "L1 chiado init_db")?;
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
            let handle = reth_node_builder::NodeBuilder::new(node_cfg)
                .with_database(db)
                .with_launch_context(runtime.clone())
                .node(reth_gnosis::GnosisNode::default())
                .launch_with_debug_capabilities()
                .await?;
            // The standard reth chain spec inside the Gnosis one, for the
            // standard EVM's simulation envs; the provider reads Gnosis
            // headers as alloy headers.
            let chain_spec: Arc<ChainSpec> = Arc::new(handle.node.chain_spec().inner.clone());
            let provider = GnosisL1Adapter::new(handle.node.provider.clone());
            EmbeddedL1::new(
                "chiado",
                runtime,
                handle,
                provider,
                chain_spec,
                l1_rollup_id,
                eez_registry,
            )
        }
    }
}

fn build_network_rpc_args(cfg: &EmbeddedL1Config) -> Result<(NetworkArgs, RpcServerArgs)> {
    let ws_port = cfg.http_port.checked_add(1).ok_or_else(|| {
        eyre::eyre!(
            "L1 http_port {} too high for WS = http_port + 1",
            cfg.http_port
        )
    })?;
    let mut network_args = NetworkArgs {
        port: cfg.p2p_port,
        ..NetworkArgs::default()
    };
    network_args.discovery.port = cfg.p2p_port;
    network_args.discovery.discv5_port = Some(cfg.discv5_port);
    network_args.trusted_peers = cfg.trusted_peers.clone();
    let rpc_args = RpcServerArgs {
        http: true,
        ws: true,
        http_port: cfg.http_port,
        ws_port,
        auth_port: cfg.auth_port,
        ipcdisable: true,
        ..RpcServerArgs::default()
    }
    .with_http_api(RpcModuleSelection::from(L1_HTTP_MODULES));
    Ok((network_args, rpc_args))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A block lands one slot after its parent however late it is mined. When
    /// that would be ahead of the wall clock, or on a restart, it takes the
    /// wall-clock second, or the second after its parent if that is later.
    #[test]
    fn testing_l1_timestamps_sit_on_a_five_second_grid() {
        let parent = 1_000;
        for (now, restart, expected) in [
            (1_005, false, 1_005), // on time
            (1_006, false, 1_005), // 1 s late
            (1_023, false, 1_005), // 18 s late
            (1_004, false, 1_004), // the grid is ahead of the wall clock
            (990, false, 1_001),   // the parent is ahead of the wall clock
            (1_002, true, 1_002),
            (1_023, true, 1_023),
            (1_000, true, 1_001),
        ] {
            assert_eq!(
                next_l1_timestamp(parent, now, restart),
                expected,
                "now {now}"
            );
        }
    }

    /// After a pause the dev miner replays its missed ticks back to back, and
    /// the chain returns to the wall clock without leaving the grid. A grid
    /// started by a late first block moves back to the wall clock once.
    #[test]
    fn testing_l1_timestamps_return_to_the_wall_clock() {
        // (timestamp of the block before, [(wall-clock second of a tick, timestamp)]).
        for (first, ticks) in [
            // 12 s pause: the ticks due at 1005 and 1010 both fire at 1012.
            (
                1_000,
                [
                    (1_012, 1_005),
                    (1_012, 1_010),
                    (1_015, 1_015),
                    (1_020, 1_020),
                ],
            ),
            // The first block was mined a second late.
            (
                1_001,
                [
                    (1_005, 1_005),
                    (1_010, 1_010),
                    (1_016, 1_015),
                    (1_020, 1_020),
                ],
            ),
        ] {
            let mut parent = first;
            for (now, expected) in ticks {
                parent = next_l1_timestamp(parent, now, false);
                assert_eq!(parent, expected, "tick at {now} after {first}");
            }
        }
    }

    /// The batch scan traces contract-posted batches over HTTP, so every
    /// embedded L1 serves `debug` beside the standard modules.
    #[test]
    fn every_embedded_l1_serves_debug_beside_the_standard_http_modules() {
        let cfg = EmbeddedL1Config {
            dev_chain_spec: reth_chainspec::DEV.clone(),
            kind: L1ChainKind::Testing,
            datadir: PathBuf::from("unused"),
            http_port: 18545,
            auth_port: 18551,
            p2p_port: 30444,
            discv5_port: 30445,
            jwtsecret: None,
            trusted_peers: Vec::new(),
        };
        let served = [
            build_testing_node_config(&cfg).expect("testing config").rpc,
            build_devnet_node_config(&cfg).expect("devnet config").rpc,
            build_chiado_node_config(&cfg).expect("chiado config").rpc,
        ];
        for rpc in served {
            let api = rpc.http_api.expect("explicit HTTP module selection");
            for module in [
                RethRpcModule::Eth,
                RethRpcModule::Net,
                RethRpcModule::Web3,
                RethRpcModule::Debug,
            ] {
                assert!(api.contains(&module), "HTTP lacks {module:?}: {api:?}");
            }
        }
    }
}
