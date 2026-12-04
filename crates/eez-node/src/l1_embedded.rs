//! Embedded L1 reth — config builder for the second `NodeBuilder` that
//! composer mode launches alongside the L2 reth. Runtime modes:
//!   - **Devnet** (vanilla EthereumNode, CL-driven) — private PoS L1.
//!     `EEZ_L1_CHAIN=devnet`.
//!   - **Chiado** (reth_gnosis::GnosisNode) — real chiado state from the
//!     mounted datadir, driven via engine-API by an external lighthouse
//!     CL. `EEZ_L1_CHAIN=chiado`.
//!   - **Testing** (vanilla EthereumNode, 5s auto-mine) — dev mode with the
//!     non-atomic mock bundle RPC; the default. `EEZ_L1_CHAIN=testing`.
//!
//! The `NodeBuilder` launch is inline in [`crate::run_composer`] — the
//! nested-generic `NodeHandle` AddOns types resist a typed helper.

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use alloy_consensus::Header;
use alloy_primitives::{Address, B256};
use alloy_rpc_types_engine::PayloadAttributes;
use eyre::Result;
use reth_chainspec::{ChainSpec, EthereumHardforks};
use reth_gnosis::spec::{chains::CHIADO_GENESIS, gnosis_spec::GnosisChainSpec};
use reth_network_peers::TrustedPeer;
use reth_node_api::PayloadAttributesBuilder;
use reth_node_core::{
    args::{DatadirArgs, NetworkArgs, RpcServerArgs},
    node_config::NodeConfig,
};
use reth_primitives_traits::SealedHeader;
use reth_rpc_server_types::{RethRpcModule, RpcModuleSelection};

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

/// Config knobs for the embedded L1 launch. All read from env in
/// `eez-node::main`; defaults match a no-config-needed testing workflow.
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
