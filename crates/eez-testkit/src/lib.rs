//! Reusable Anvil-driven EEZ integration framework.
//!
//! The crate intentionally lives as a dev-dependency of protocol components:
//! it owns process lifecycle, deterministic chain fixtures, transaction helpers,
//! structured node signals, and the declarative scenario runner.

#![allow(missing_debug_implementations)]

mod artifacts;
pub mod certificates;
pub mod group;
mod ports;
pub mod signals;

pub mod native;

use std::{
    collections::HashSet,
    fmt::Write as _,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use alloy_consensus::Transaction as _;
use alloy_consensus::transaction::SignerRecoverable as _;
use alloy_eips::eip2718::Decodable2718 as _;
use alloy_primitives::{Address, B256, Bytes, Signature, U256, address, hex};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_rpc_types_engine::JwtSecret;
use alloy_rpc_types_eth::{BlockNumHash, BlockNumberOrTag, TransactionReceipt, TransactionRequest};
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::{SolCall, SolError, SolEvent, SolValue, sol};
use anyhow::{Context, Result, anyhow, bail, ensure};
use eez_control_rpc::{
    MAX_MESSAGE_BYTES, encode_prove_failure,
    v1::{
        ClientFrame, InboundFailure, ProveFailure, Rejected, ServerFrame, client_frame,
        prove_failure,
        prover_client::ProverClient,
        prover_server::{Prover, ProverServer},
        server_frame,
    },
};
use eez_protocol::EEZL2_ADDRESS;
use eez_protocol::abi::postAndVerifyBatchCall;
use reth_network_peers::NodeRecord;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, Streaming};

pub use crate::group::MAX_SEQUENCERS;
pub use crate::signals::NodeSignal;
use crate::{artifacts::FailureDatadir, ports::PortLease};

/// Anvil's first default account (mnemonic `test test test test test test test test test test test junk`).
pub const ANVIL_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
pub const ANVIL_ADDR: Address = address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266");
pub const ANVIL_KEY_1: &str = "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d";
pub const ANVIL_KEY_2: &str = "0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a";
pub const ANVIL_KEY_3: &str = "0x7c852118294e51e653712a81e05800f419141751be58f605c371e15141b007a6";
pub const ANVIL_KEY_4: &str = "0x47e179ec197488593b187f80a00eb0da91f1b9d0b13f8733639f19c30a34926a";
/// Second cross-chain sender. Eviction cascades along one sender's nonce chain,
/// so a poison tx needs its own sender to leave co-bundled survivors alone.
pub const ANVIL_KEY_6: &str = "0x92db14e403b83dfe3df233f83dfa3a0d7096f21ca9b0d6d6b8d88b2b4ec1564e";
/// Unfunded proof-signer identity, separate from every transaction sender.
pub const ANVIL_ATTESTER_KEY: &str =
    "0x8b3a350cf5c34c9194ca85829a2df0ec3153be0318b5e2d3348e872092edffba";
pub const ANVIL_ADDR_3: Address = address!("0x90F79bf6EB2c4f870365E785982E1f101E93b906");
/// Anvil account #7 signs composer heads. No other role uses it; signing needs no funds.
pub const SEQUENCER_KEY: &str =
    "0x4bbbf85ce3377467afe5d46f804f221813b2bb87f24d81f60f1fcdbf7cbf4356";
pub const SEQUENCER_ADDR: Address = address!("0x14dC79964da2C08b23698B3D3cc7Ca32193d9955");
/// Unfunded ordinary sender used to stage divergent speculative history.
pub const STAGING_USER_KEY: &str =
    "0x6f7d72ecb79c8bf1bd8e7c49a1c4a22741ab708f06bb19e5b5d44a6f0934a7c1";
/// The fee recipient of a pair's first composer process. The sequencer
/// process keeps the default, the L2 genesis fee collector [`ANVIL_ADDR`].
pub const PAIR_COMPOSER_FEE_RECIPIENT: Address = Address::repeat_byte(0xc0);

/// The most composer processes one pair runs: as many as its sequencer serves
/// at once.
pub const MAX_PAIR_COMPOSERS: usize = 8;

/// The fee recipient of composer `index` of a pair, from 0:
/// [`PAIR_COMPOSER_FEE_RECIPIENT`], then `0xc1…c1`, `0xc2…c2` and so on.
pub fn pair_composer_fee_recipient(index: usize) -> Address {
    assert!(
        index < MAX_PAIR_COMPOSERS,
        "a pair runs at most {MAX_PAIR_COMPOSERS} composers"
    );
    Address::repeat_byte(0xc0 + index as u8)
}

// K = L1/L2 = 2 leaves one L2 slot for proving.
const L1_BLOCK_TIME_SECS: u64 = 4;

// Consumed by the launcher as `--chain`; never forwarded to `eez-node`.
const TEST_L2_GENESIS_ENV: &str = "EEZ_TEST_L2_GENESIS_PATH";

// Every node env names its mode. In the default peers mode, a node booting
// after L1 finalized a settlement waits for peers to serve the history.
const SYNC_L1_ONLY_ENV: &str = "EEZ_SYNC_L1_ONLY";

const TX_SPAM_INTERVAL: Duration = Duration::from_secs(1);

static LOG_COUNTER: AtomicUsize = AtomicUsize::new(0);
static WORKSPACE_BUILD_LOCK: Mutex<()> = Mutex::new(());

pub const FATAL_SIGNALS: &[&str] = signals::FATAL;

/// Selects how a composer node runs: `single` (the default) or `pair`.
const TOPOLOGY_ENV: &str = "EEZ_TEST_TOPOLOGY";

/// How long a paired composer may take to hold its sequencer's head.
pub const PAIR_CONVERGENCE_TIMEOUT: Duration = Duration::from_mins(1);

/// How long a started pair may take to produce its first block through the
/// composer.
pub const PAIR_READY_TIMEOUT: Duration = Duration::from_mins(3);

/// How the harness runs a composer node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Topology {
    /// One `eez-composer` process runs the whole stack.
    Single,
    /// `eez-sequencer` runs the whole stack, and `eez-composer` in the composer
    /// role follows its chain over `compose.v1`.
    Pair,
}

impl Topology {
    /// The topology this run's composer nodes run in: `EEZ_TEST_TOPOLOGY`.
    pub fn current() -> Self {
        match std::env::var(TOPOLOGY_ENV).as_deref() {
            Err(_) | Ok("single") => Self::Single,
            Ok("pair") => Self::Pair,
            Ok(other) => panic!("{TOPOLOGY_ENV}={other:?}: expected single or pair"),
        }
    }
}

/// Fails the test unless this run's composer nodes run in `topology`. A test
/// of one topology only is named `pair_*` or `single_*`, and the nextest
/// profiles of the other topology filter it out (`.config/nextest.toml`), so
/// it never passes without running.
pub fn require_topology(topology: Topology) {
    assert_eq!(
        Topology::current(),
        topology,
        "this test runs in {topology:?} topology only; run it with that topology's nextest profile"
    );
}

pub fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

/// Resolve the node executable without tying this crate to one Cargo test
/// target. `EEZ_TEST_NODE_BIN` is the explicit cross-crate escape hatch; the
/// Cargo integration-test variable and the normal debug output are fallbacks.
pub fn eez_node_bin() -> Result<PathBuf> {
    if let Some(path) =
        std::env::var_os("EEZ_TEST_NODE_BIN").or_else(|| std::env::var_os("CARGO_BIN_EXE_eez-node"))
    {
        return Ok(path.into());
    }
    let path = repo_root().join("target/debug/eez-node");
    if path.is_file() {
        return Ok(path);
    }
    bail!(
        "eez-node binary not found; set EEZ_TEST_NODE_BIN or build it with `cargo build -p eez-node`"
    )
}

pub fn anvil_bin() -> String {
    if let Ok(path) = std::env::var("EEZ_TEST_ANVIL_BIN") {
        return path;
    }
    for path in [
        "/root/.foundry/bin/anvil",
        &format!(
            "{}/.foundry/bin/anvil",
            std::env::var("HOME").unwrap_or_default()
        ),
    ] {
        if std::path::Path::new(path).exists() {
            return path.to_string();
        }
    }
    "anvil".to_string()
}

pub struct Anvil {
    child: Child,
    pub rpc_url: String,
    log_path: PathBuf,
    _log_dir: Option<tempfile::TempDir>,
}

struct AnvilConfig {
    gas_limit: u64,
    genesis_timestamp: u64,
    /// Anvil finalizes two epochs behind its head; `None` keeps its 32 slots.
    slots_in_an_epoch: Option<u64>,
}

impl AnvilConfig {
    fn standard(genesis_timestamp: u64) -> Self {
        Self {
            gas_limit: 30_000_000,
            genesis_timestamp,
            slots_in_an_epoch: None,
        }
    }
}

impl Anvil {
    async fn spawn_with(port_lease: PortLease, cfg: AnvilConfig) -> Result<Self> {
        let port = port_lease.port();
        let (log_path, log_dir) = test_log_destination("anvil")?;
        let log = std::fs::File::create(&log_path).context("create anvil log")?;
        let err_log = log.try_clone().context("clone anvil log")?;
        let mut cmd = Command::new(anvil_bin());
        cmd.args([
            "--port",
            &port.to_string(),
            "--chain-id",
            &DEV_CHAIN_ID.to_string(),
            // The builder stub mines every block on the L1 slot cadence; FIFO
            // keeps each bundle's transactions in submission order.
            "--no-mining",
            "--order",
            "fifo",
            "--silent",
        ]);
        cmd.args(["--gas-limit", &cfg.gas_limit.to_string()]);
        cmd.args(["--timestamp", &cfg.genesis_timestamp.to_string()]);
        if let Some(slots) = cfg.slots_in_an_epoch {
            cmd.args(["--slots-in-an-epoch", &slots.to_string()]);
        }
        cmd.stdout(Stdio::from(log)).stderr(Stdio::from(err_log));
        drop(port_lease);
        let mut child = cmd.spawn().context("spawn anvil")?;
        let rpc_url = format!("http://127.0.0.1:{port}");
        let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
        let startup_timeout = Duration::from_secs(10);
        let start = Instant::now();
        while start.elapsed() < startup_timeout {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let probe = tokio::time::timeout(Duration::from_secs(1), provider.get_block_number());
            if matches!(probe.await, Ok(Ok(_))) {
                return Ok(Self {
                    child,
                    rpc_url,
                    log_path,
                    _log_dir: log_dir,
                });
            }
            if let Some(status) = child.try_wait().context("poll anvil process")? {
                bail!(
                    "anvil exited before RPC became ready with {status}; log:\n{}",
                    std::fs::read_to_string(&log_path).unwrap_or_default(),
                );
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        bail!(
            "anvil did not start within {startup_timeout:?} on port {port}; log:\n{}",
            std::fs::read_to_string(&log_path).unwrap_or_default(),
        );
    }

    pub async fn set_balance(&self, addr: Address, wei: U256) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(self.rpc_url.parse()?);
        let _: serde_json::Value = provider
            .client()
            .request("anvil_setBalance", (addr, wei))
            .await
            .context("anvil_setBalance")?;
        Ok(())
    }

    pub async fn reorg(&self, depth: u64) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(self.rpc_url.parse()?);
        // Anvil rebuilds the suffix immediately. Without an explicit timestamp
        // interval, all replacement blocks inherit the ancestor's timestamp,
        // violating the L1 slot cadence used for deterministic L2 derivation.
        let _: serde_json::Value = provider
            .client()
            .request("anvil_setBlockTimestampInterval", (L1_BLOCK_TIME_SECS,))
            .await
            .context("anvil_setBlockTimestampInterval")?;
        let _: serde_json::Value = provider
            .client()
            .request("anvil_reorg", (depth, Vec::<serde_json::Value>::new()))
            .await
            .context("anvil_reorg")?;
        Ok(())
    }
}

impl Drop for Anvil {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "\n== anvil log tail ==\n{}",
                last_lines(&self.log_path, 40, None)
            );
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Mines Anvil's blocks and applies `eth_sendBundle` payloads atomically.
struct BundleStub {
    child: Child,
    url: String,
    log_path: PathBuf,
    _log_dir: Option<tempfile::TempDir>,
}

/// Fault modes exposed by the local relay stub for process-level tests.
#[derive(Clone, Copy, Debug)]
pub enum BuilderStubMode {
    Forward,
    Drop,
    /// Queue the bundle like `Forward`, then close without answering.
    AckLost,
}

impl BuilderStubMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Forward => "forward",
            Self::Drop => "drop",
            Self::AckLost => "ack-lost",
        }
    }
}

impl BundleStub {
    async fn spawn(port_lease: PortLease, upstream: &str, passthrough: bool) -> Result<Self> {
        let port = port_lease.port();
        let script = repo_root().join("scripts/builder-stub.py");
        let listen = format!("127.0.0.1:{port}");
        let (log_path, log_dir) = test_log_destination("builder-stub")?;
        let log = std::fs::File::create(&log_path).context("create builder stub log")?;
        let err_log = log.try_clone().context("clone builder stub log")?;
        let mut command = Command::new("python3");
        command
            .arg(script)
            .args(["--listen", &listen, "--upstream", upstream])
            .arg("--block-time")
            .arg(L1_BLOCK_TIME_SECS.to_string());
        if passthrough {
            // The L1 is a reth node, not Anvil: relay bundles instead of mining them.
            command.arg("--passthrough");
        }
        command
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err_log));
        drop(port_lease);
        let mut child = command.spawn().context("spawn builder-stub.py")?;
        let url = format!("http://{listen}");
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if std::net::TcpStream::connect(&listen).is_ok() {
                return Ok(Self {
                    child,
                    url,
                    log_path,
                    _log_dir: log_dir,
                });
            }
            if let Some(status) = child.try_wait().context("poll builder stub process")? {
                bail!(
                    "builder stub exited before binding {listen} with {status}; log:\n{}",
                    std::fs::read_to_string(&log_path).unwrap_or_default(),
                );
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        bail!(
            "builder-stub did not bind within 3s on {listen}; log:\n{}",
            std::fs::read_to_string(&log_path).unwrap_or_default(),
        );
    }

    async fn set_mode(&self, mode: BuilderStubMode) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(self.url.parse()?);
        let result: String = provider
            .client()
            .request("eez_setBuilderMode", (mode.as_str(),))
            .await
            .context("set builder stub mode")?;
        if result != mode.as_str() {
            bail!("builder stub returned unexpected mode {result}");
        }
        Ok(())
    }

    async fn set_ack_delay(&self, delay: Duration) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(self.url.parse()?);
        let _: f64 = provider
            .client()
            .request("eez_setBundleAckDelay", (delay.as_secs_f64(),))
            .await
            .context("set builder stub ack delay")?;
        Ok(())
    }
}

impl Drop for BundleStub {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "\n== builder stub log tail ==\n{}",
                last_lines(&self.log_path, 40, None),
            );
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Persists logs under `EEZ_TEST_LOG_DIR`, or owns them in a temporary directory.
fn test_log_destination(name: &str) -> Result<(PathBuf, Option<tempfile::TempDir>)> {
    if let Ok(dir) = std::env::var("EEZ_TEST_LOG_DIR") {
        std::fs::create_dir_all(&dir).with_context(|| format!("create EEZ_TEST_LOG_DIR {dir}"))?;
        let suffix = LOG_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(dir).join(format!("{name}-{}-{suffix}.log", std::process::id()));
        return Ok((path, None));
    }
    let dir = tempfile::tempdir().context("log tempdir")?;
    let path = dir.path().join(format!("{name}.log"));
    Ok((path, Some(dir)))
}

fn prover_binary(package: &str, binary: &str, override_env: &str) -> Result<PathBuf> {
    if let Some(path) = std::env::var_os(override_env) {
        return Ok(path.into());
    }
    let current = std::env::current_exe().context("current test executable")?;
    let target_profile = current
        .parent()
        .and_then(std::path::Path::parent)
        .ok_or_else(|| anyhow!("test executable has no target profile directory"))?;
    let path = target_profile.join(format!("{binary}{}", std::env::consts::EXE_SUFFIX));
    if path.is_file() {
        return Ok(path);
    }

    // Keeps concurrent test fns in this binary from each spawning their own
    // build.
    let _build_guard = WORKSPACE_BUILD_LOCK
        .lock()
        .map_err(|_| anyhow!("workspace build lock poisoned"))?;
    if !path.is_file() {
        let profile = target_profile
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| anyhow!("target profile directory is not valid UTF-8"))?;
        // The signer builds from the provers/ submodule against this
        // checkout's crates, into the workspace target directory. Cargo
        // nests a configured target triple below it, so the binary lands
        // next to this test executable.
        let target_dir = cargo_target_directory()?;
        let mut command = Command::new("bash");
        command
            .current_dir(repo_root())
            .arg("scripts/provers-cargo.sh");
        if package == "eez-prover-stateful" {
            command.arg("--stateful");
        }
        command
            .args(["build", "-p", package, "--bin", binary])
            .arg("--target-dir")
            .arg(target_dir)
            .env("CARGO_INCREMENTAL", "0");
        if profile != "debug" {
            command.args(["--profile", profile]);
        }
        let status = command
            .status()
            .with_context(|| format!("build {binary}"))?;
        if !status.success() {
            bail!("building {binary} failed with {status}");
        }
    }
    path.is_file()
        .then_some(path)
        .ok_or_else(|| anyhow!("{binary} build completed without producing the binary"))
}

/// The workspace target directory as Cargo resolves it (`CARGO_TARGET_DIR`,
/// `build.target-dir`), without any target triple.
fn cargo_target_directory() -> Result<PathBuf> {
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .current_dir(repo_root())
        .args(["metadata", "--format-version", "1", "--no-deps"])
        .output()
        .context("run cargo metadata")?;
    if !output.status.success() {
        bail!("cargo metadata failed with {}", output.status);
    }
    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).context("parse cargo metadata")?;
    metadata["target_directory"]
        .as_str()
        .map(PathBuf::from)
        .ok_or_else(|| anyhow!("cargo metadata has no target_directory"))
}

/// Configuration for one real `eez-proof-signer` process.
#[derive(Debug)]
struct ProofSignerConfig<'a> {
    chain_config: &'a std::path::Path,
    rollup_id: u64,
    signer_key: &'a str,
    /// Vkey used to hash the proof's public inputs.
    vkey: B256,
    proof_system: Address,
}

/// Owns a proof-signer process and its diagnostic log.
#[derive(Debug)]
pub struct ProofSignerHandle {
    child: std::sync::Mutex<Child>,
    endpoint: String,
    log_path: PathBuf,
    _log_dir: Option<tempfile::TempDir>,
    _working_dir: tempfile::TempDir,
}

impl ProofSignerHandle {
    async fn spawn(cfg: &ProofSignerConfig<'_>) -> Result<Self> {
        let port_lease = PortLease::tcp();
        let listen = format!("127.0.0.1:{}", port_lease.port());
        let attester = signer_address(cfg.signer_key)?;
        let l2_system_address = eez_primitives::SYSTEM_ADDRESS;
        let (log_path, log_dir) = test_log_destination("eez-proof-signer")?;
        let working_dir = tempfile::tempdir().context("proof signer working directory")?;
        let log = std::fs::File::create(&log_path).context("create proof signer log")?;
        let err_log = log.try_clone().context("clone proof signer log")?;
        let mut command = Command::new(prover_binary(
            "eez-prover-stateless",
            "eez-proof-signer",
            "EEZ_TEST_PROOF_SIGNER_BIN",
        )?);
        command
            // The signer also loads dotenv at startup. Keep its explicitly
            // constructed test environment isolated from repository config.
            .current_dir(working_dir.path())
            .args([
                "--listen-addr",
                &listen,
                "--chain-config",
                cfg.chain_config
                    .to_str()
                    .context("non-UTF-8 L2 genesis path")?,
                "--rollup-id",
                &cfg.rollup_id.to_string(),
                "--vkey",
                &format!("{:#x}", cfg.vkey),
                "--attester-address",
                &format!("{attester:#x}"),
                "--proof-system",
                &format!("{:#x}", cfg.proof_system),
                "--l2-system-address",
                &format!("{l2_system_address:#x}"),
            ])
            .env_clear()
            .env("EEZ_PROOF_SIGNER_KEY", cfg.signer_key)
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err_log));
        drop(port_lease);
        let mut child = command.spawn().context("spawn eez-proof-signer")?;

        for _ in 0..100 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if tokio::net::TcpStream::connect(&listen).await.is_ok() {
                return Ok(Self {
                    child: std::sync::Mutex::new(child),
                    endpoint: format!("http://{listen}"),
                    log_path,
                    _log_dir: log_dir,
                    _working_dir: working_dir,
                });
            }
            if let Some(status) = child.try_wait().context("poll proof signer process")? {
                bail!(
                    "eez-proof-signer exited before binding with {status}; log:\n{}",
                    std::fs::read_to_string(&log_path).unwrap_or_default()
                );
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        bail!(
            "eez-proof-signer did not bind within 10s; log:\n{}",
            std::fs::read_to_string(&log_path).unwrap_or_default()
        )
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn log_tail(&self, max: usize) -> String {
        last_lines(&self.log_path, max, None)
    }

    fn successful_attestations(&self) -> Result<usize> {
        let contents = std::fs::read_to_string(&self.log_path)
            .with_context(|| format!("read signer log {}", self.log_path.display()))?;
        Ok(contents
            .lines()
            .filter_map(signals::parse)
            .filter(|signal| signal.name == "eez.proof_signer.window_signed")
            .count())
    }

    pub fn exit_status(&self) -> Option<std::process::ExitStatus> {
        self.child
            .lock()
            .expect("proof signer child mutex poisoned")
            .try_wait()
            .ok()
            .flatten()
    }

    pub fn assert_alive(&self) {
        if let Ok(Some(status)) = self
            .child
            .lock()
            .expect("proof signer child mutex poisoned")
            .try_wait()
        {
            panic!(
                "eez-proof-signer exited with {status}; log:\n{}",
                std::fs::read_to_string(&self.log_path).unwrap_or_default()
            );
        }
    }

    #[cfg(unix)]
    fn send_signal(&self, signal: &str) -> Result<()> {
        send_signal(&self.child, signal, "proof signer")
    }

    /// Suspend the real signer without closing its listening socket. This
    /// exercises an in-flight prover outage rather than an immediate
    /// connection-refused error.
    #[cfg(unix)]
    pub fn pause(&self) -> Result<()> {
        self.send_signal("-STOP")
    }

    /// Resume a signer previously suspended by [`Self::pause`].
    #[cfg(unix)]
    pub fn resume(&self) -> Result<()> {
        self.send_signal("-CONT")
    }
}

/// Sends `signal`, such as `-STOP` or `-CONT`, to the process `what`.
#[cfg(unix)]
fn send_signal(child: &Mutex<Child>, signal: &str, what: &str) -> Result<()> {
    let pid = child
        .lock()
        .map_err(|_| anyhow!("{what} child mutex poisoned"))?
        .id()
        .to_string();
    let status = Command::new("kill")
        .args([signal, &pid])
        .status()
        .with_context(|| format!("send {signal} to {what} pid {pid}"))?;
    if !status.success() {
        bail!("sending {signal} to {what} pid {pid} failed with {status}");
    }
    Ok(())
}

impl Drop for ProofSignerHandle {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "\n== proof signer log tail ==\n{}",
                last_lines(&self.log_path, 60, None),
            );
        }
        let child = self
            .child
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = child.kill();
        let _ = child.wait();
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ProverMutation {
    None,
    PostBatch,
    Witness,
    /// Deterministic opaque rejection used to exercise Composer recovery. The
    /// real signer can return this for remaining resource quotas such as
    /// aggregate request bytes or witness items.
    ResourceExhausted,
    /// A typed rejection whose candidate identity cannot belong to the current
    /// request. The Composer must treat it as opaque rather than acting on it.
    MismatchedActionable,
}

impl ProverMutation {
    fn apply(self, frame: &mut ClientFrame) -> Result<(), Status> {
        match (self, frame.kind.as_mut()) {
            (Self::PostBatch, Some(client_frame::Kind::Finalize(finalize))) => {
                let calldata = &mut finalize
                    .settlement
                    .as_mut()
                    .ok_or_else(|| Status::internal("missing settlement input"))?
                    .abi_calldata;
                let byte = calldata
                    .last_mut()
                    .ok_or_else(|| Status::internal("empty PostBatch calldata"))?;
                *byte ^= 1;
            }
            (Self::Witness, Some(client_frame::Kind::Block(block))) => {
                let witness = block
                    .data
                    .as_mut()
                    .and_then(|block| block.witness.as_mut())
                    .ok_or_else(|| Status::internal("missing block witness"))?;
                if let Some(byte) = witness.state.iter_mut().find_map(|node| node.first_mut()) {
                    *byte ^= 1;
                } else {
                    witness.state.push(vec![0xff]);
                }
            }
            (
                Self::ResourceExhausted | Self::MismatchedActionable,
                Some(client_frame::Kind::Finalize(finalize)),
            ) => {
                let calldata = &finalize
                    .settlement
                    .as_ref()
                    .ok_or_else(|| Status::internal("missing settlement input"))?
                    .abi_calldata;
                let batch = eez_protocol::entries::decode_postbatch(calldata)
                    .map_err(|error| Status::internal(format!("decode PostBatch: {error}")))?;
                // Reject only effect-bearing batches so anchor-only recovery remains healthy.
                if batch.entries.len() > 1 {
                    if matches!(self, Self::ResourceExhausted) {
                        return Err(Status::resource_exhausted(
                            "window validation resource quota exceeded",
                        ));
                    }
                    let failure = ProveFailure {
                        actionable_failure: Some(prove_failure::ActionableFailure::Inbound(
                            InboundFailure {
                                entry_index: u32::MAX,
                                entry_hash: vec![0xff; 32],
                            },
                        )),
                    };
                    return Err(Status::with_details(
                        tonic::Code::FailedPrecondition,
                        "candidate identity does not match the request",
                        encode_prove_failure(&failure).into(),
                    ));
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct ProxyCounters {
    attempts: AtomicUsize,
    successes: AtomicUsize,
    rejections: AtomicUsize,
}

#[derive(Clone, Debug)]
struct ProverProxyService {
    upstream: String,
    mutation: ProverMutation,
    counters: Arc<ProxyCounters>,
}

#[tonic::async_trait]
impl Prover for ProverProxyService {
    type ProveStreamStream = tokio_stream::wrappers::ReceiverStream<Result<ServerFrame, Status>>;

    async fn prove_stream(
        &self,
        request: Request<Streaming<ClientFrame>>,
    ) -> Result<Response<Self::ProveStreamStream>, Status> {
        self.counters.attempts.fetch_add(1, Ordering::Relaxed);
        let mut client = ProverClient::connect(self.upstream.clone())
            .await
            .map_err(|error| Status::unavailable(format!("connect upstream signer: {error}")))?
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
            .max_decoding_message_size(MAX_MESSAGE_BYTES);
        let (requests, receiver) = tokio::sync::mpsc::channel(8);
        let mut upstream = client
            .prove_stream(tokio_stream::wrappers::ReceiverStream::new(receiver))
            .await?
            .into_inner();
        let (output, responses) = tokio::sync::mpsc::channel(8);
        let mutation = self.mutation;
        let counters = Arc::clone(&self.counters);
        tokio::spawn(async move {
            let forward = async {
                let mut input = request.into_inner();
                let mut cursor = (0, Vec::new());
                // Forward one exchange at a time so injected rejections follow
                // every earlier acknowledgement, even when the client pipelines.
                while let Some(mut frame) = input.message().await? {
                    let response = if let Err(status) = mutation.apply(&mut frame) {
                        ServerFrame {
                            session_id: frame.session_id,
                            request_id: frame.request_id,
                            epoch: frame.epoch,
                            kind: Some(server_frame::Kind::Rejected(Rejected {
                                code: i32::from(status.code()),
                                message: status.message().to_owned(),
                                details: status.details().to_vec(),
                                validated_through: cursor.0,
                                validated_hash: cursor.1.clone(),
                            })),
                        }
                    } else {
                        requests
                            .send(frame)
                            .await
                            .map_err(|_| Status::unavailable("upstream request stream closed"))?;
                        let Some(response) = upstream.message().await? else {
                            break;
                        };
                        response
                    };
                    let terminal = match &response.kind {
                        Some(server_frame::Kind::Ready(ready)) => {
                            cursor = (ready.validated_through, ready.validated_hash.clone());
                            false
                        }
                        Some(server_frame::Kind::Validated(validated)) => {
                            cursor = (validated.number, validated.hash.clone());
                            false
                        }
                        Some(server_frame::Kind::Proof(_)) => {
                            counters.successes.fetch_add(1, Ordering::Relaxed);
                            true
                        }
                        Some(server_frame::Kind::Rejected(rejection)) => {
                            if matches!(
                                tonic::Code::from_i32(rejection.code),
                                tonic::Code::InvalidArgument
                                    | tonic::Code::FailedPrecondition
                                    | tonic::Code::ResourceExhausted
                            ) {
                                counters.rejections.fetch_add(1, Ordering::Relaxed);
                            }
                            false
                        }
                        Some(server_frame::Kind::Cancelled(_)) => true,
                        None => false,
                    };
                    if output.send(Ok(response)).await.is_err() || terminal {
                        break;
                    }
                }
                Ok::<_, Status>(())
            };
            tokio::select! {
                () = output.closed() => {}
                result = forward => {
                    if let Err(status) = result {
                        // A transport outage is not evidence of input rejection.
                        if matches!(status.code(), tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition | tonic::Code::ResourceExhausted) {
                            counters.rejections.fetch_add(1, Ordering::Relaxed);
                        }
                        let _ = output.send(Err(status)).await;
                    }
                }
            }
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            responses,
        )))
    }
}

/// Optional mutation proxy in front of a real proof signer.
#[derive(Debug)]
pub struct ProverProxyHandle {
    endpoint: String,
    counters: Arc<ProxyCounters>,
    task: JoinHandle<()>,
}

impl ProverProxyHandle {
    async fn spawn(upstream: String, mutation: ProverMutation) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let counters = Arc::new(ProxyCounters::default());
        let service = ProverProxyService {
            upstream,
            mutation,
            counters: Arc::clone(&counters),
        };
        let task = tokio::spawn(async move {
            let server = ProverServer::new(service)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            let _ = tonic::transport::Server::builder()
                .add_service(server)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        Ok(Self {
            endpoint: format!("http://{addr}"),
            counters,
            task,
        })
    }

    fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn attempts(&self) -> usize {
        self.counters.attempts.load(Ordering::Relaxed)
    }

    pub fn successes(&self) -> usize {
        self.counters.successes.load(Ordering::Relaxed)
    }

    pub fn rejections(&self) -> usize {
        self.counters.rejections.load(Ordering::Relaxed)
    }
}

impl Drop for ProverProxyHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Owns the L1, builder stub, deployment, genesis, and proof signers for a test.
pub struct Harness {
    pub anvil: Anvil,
    stub: BundleStub,
    pub dep: Deployment,
    // The owning tempdir must outlive every node and signer using this genesis.
    l2_genesis: (PathBuf, tempfile::TempDir),
    // Keep the dedicated signers alive with the harness.
    provers: std::sync::Mutex<Vec<ProofSignerHandle>>,
    /// Where in `provers` the signers of [`Self::env_with_attesters`] start.
    quorum_start: std::sync::OnceLock<usize>,
    // Each composer's witness store, alive as long as the harness.
    witness_dirs: std::sync::Mutex<Vec<tempfile::TempDir>>,
    /// Every registered attester, in deployment order. The first is the
    /// deployment's `proof_system_address`.
    attesters: Vec<RegisteredAttester>,
}

/// One attester registered on the harness rollup's manager.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegisteredAttester {
    /// The `ECDSAProofSystem` that verifies its proofs.
    pub proof_system: Address,
    /// The signer that proof system accepts.
    pub attester: Address,
    /// The key the attester signs with.
    pub key: &'static str,
}

/// How the signer [`Harness::env_with_attesters`] starts for one registered
/// attester signs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuorumSigner {
    /// The registered key, over the vkey the manager registers.
    Honest,
    /// The registered key, over a vkey the manager does not register: its proof
    /// recovers to the registered attester, but over a digest L1 does not check.
    StaleVkey,
}

impl Harness {
    /// Starts a fixture with L1 and L2 genesis timestamps aligned to wall time.
    pub async fn fresh() -> Result<Self> {
        Self::with_attesters(&[ANVIL_ATTESTER_KEY], 1).await
    }

    /// Registers one `ECDSAProofSystem` per attester key on a manager that
    /// requires `threshold` of them.
    pub async fn with_attesters(attester_keys: &[&'static str], threshold: u64) -> Result<Self> {
        let ts = now_unix_secs();
        let l2_genesis = write_l2_genesis_at(ts)?;
        let cfg = AnvilConfig::standard(ts);
        Self::with_anvil_config(
            cfg,
            l2_genesis_block_hash_at(ts)?,
            l2_genesis,
            attester_keys,
            threshold,
        )
        .await
    }

    /// [`Self::fresh`] with L1 finalized two blocks behind its head, not 64.
    pub async fn fresh_with_fast_finality() -> Result<Self> {
        Self::fresh_with_slots_in_an_epoch(1).await
    }

    /// [`Self::fresh`] with L1 finalized `2 * slots` blocks behind its head, not 64.
    pub async fn fresh_with_slots_in_an_epoch(slots: u64) -> Result<Self> {
        let ts = now_unix_secs();
        let l2_genesis = write_l2_genesis_at(ts)?;
        let cfg = AnvilConfig {
            slots_in_an_epoch: Some(slots),
            ..AnvilConfig::standard(ts)
        };
        Self::with_anvil_config(
            cfg,
            l2_genesis_block_hash_at(ts)?,
            l2_genesis,
            &[ANVIL_ATTESTER_KEY],
            1,
        )
        .await
    }

    async fn with_anvil_config(
        cfg: AnvilConfig,
        initial_state: B256,
        l2_genesis: (PathBuf, tempfile::TempDir),
        attester_keys: &[&'static str],
        threshold: u64,
    ) -> Result<Self> {
        let mut anvil = Anvil::spawn_with(PortLease::tcp(), cfg).await?;
        let stub = BundleStub::spawn(PortLease::tcp(), &anvil.rpc_url, false).await?;
        // Route every harness client through the builder so its snapshot-based
        // block assembly cannot race direct mutations of the backing Anvil.
        anvil.rpc_url.clone_from(&stub.url);
        let attesters = attester_keys
            .iter()
            .map(|key| signer_address(key))
            .collect::<Result<Vec<_>>>()?;
        let (dep, registered) = deploy_contracts_with_initial(
            &anvil.rpc_url,
            ANVIL_KEY,
            initial_state,
            &attesters,
            threshold,
        )
        .await?;
        let attesters = registered
            .into_iter()
            .zip(attester_keys)
            .map(|((proof_system, attester), &key)| RegisteredAttester {
                proof_system,
                attester,
                key,
            })
            .collect();
        Ok(Self {
            anvil,
            stub,
            dep,
            l2_genesis,
            provers: std::sync::Mutex::new(Vec::new()),
            quorum_start: std::sync::OnceLock::new(),
            witness_dirs: std::sync::Mutex::new(Vec::new()),
            attesters,
        })
    }

    pub fn chain(&self) -> Chain<'_> {
        Chain::new(&self.anvil, &self.dep)
    }

    /// Select deterministic relay behavior for the next submissions.
    pub async fn set_builder_mode(&self, mode: BuilderStubMode) -> Result<()> {
        self.stub.set_mode(mode).await
    }

    /// Counts signer successes so negative tests cannot pass because proving stalled.
    pub fn successful_attestations(&self) -> Result<usize> {
        self.provers
            .lock()
            .map_err(|_| anyhow!("prover registry poisoned"))?
            .iter()
            .try_fold(0usize, |total, signer| {
                Ok(total + signer.successful_attestations()?)
            })
    }

    pub fn l2_genesis_path(&self) -> &std::path::Path {
        &self.l2_genesis.0
    }

    pub async fn env(&self) -> Result<Vec<(&'static str, String)>> {
        self.env_for(ANVIL_KEY, false).await
    }

    pub async fn env_for(
        &self,
        poster_key: &str,
        expect_external_batches: bool,
    ) -> Result<Vec<(&'static str, String)>> {
        self.env_for_options(NodeEnvOptions {
            poster_key: Some(poster_key),
            proving: Proving::Single(ANVIL_ATTESTER_KEY),
            rollup_id: self.dep.rollup_id,
            expect_external_batches,
        })
        .await
    }

    pub async fn follower_env(&self) -> Result<Vec<(&'static str, String)>> {
        self.env_for_options(NodeEnvOptions {
            poster_key: None,
            proving: Proving::None,
            rollup_id: self.dep.rollup_id,
            expect_external_batches: true,
        })
        .await
    }

    /// Connect another Composer to an existing prover, retaining its own witness DB.
    /// The caller owns the prover and witness directory for the lifetime of the node.
    pub async fn env_for_prover(
        &self,
        poster_key: &str,
        endpoint: &str,
        witness_dir: &std::path::Path,
    ) -> Result<Vec<(&'static str, String)>> {
        let mut env = self
            .env_for_options(NodeEnvOptions {
                poster_key: Some(poster_key),
                proving: Proving::None,
                rollup_id: self.dep.rollup_id,
                expect_external_batches: true,
            })
            .await?;
        env.extend([
            ("EEZ_PROVER_URL", endpoint.to_owned()),
            (
                "EEZ_ATTESTER_ADDRESS",
                format!("{:#x}", signer_address(ANVIL_ATTESTER_KEY)?),
            ),
            (
                "EEZ_WITNESS_DB_PATH",
                witness_dir.to_string_lossy().into_owned(),
            ),
        ]);
        Ok(env)
    }

    pub async fn env_with_rollup_id(&self, rollup_id: u64) -> Result<Vec<(&'static str, String)>> {
        self.env_for_options(NodeEnvOptions {
            poster_key: Some(ANVIL_KEY),
            proving: Proving::Single(ANVIL_ATTESTER_KEY),
            rollup_id,
            expect_external_batches: false,
        })
        .await
    }

    pub async fn env_with_proof_signer(
        &self,
        proof_signer_key: &str,
    ) -> Result<Vec<(&'static str, String)>> {
        self.env_for_options(NodeEnvOptions {
            poster_key: Some(ANVIL_KEY),
            proving: Proving::Single(proof_signer_key),
            rollup_id: self.dep.rollup_id,
            expect_external_batches: false,
        })
        .await
    }

    /// A composer that collects proofs from one signer per registered
    /// attester through `EEZ_PROVERS`, signing as `signers[i]` says. One per
    /// harness.
    pub async fn env_with_attesters(
        &self,
        signers: &[QuorumSigner],
    ) -> Result<Vec<(&'static str, String)>> {
        self.env_for_options(NodeEnvOptions {
            poster_key: Some(ANVIL_KEY),
            proving: Proving::Quorum(signers),
            rollup_id: self.dep.rollup_id,
            expect_external_batches: false,
        })
        .await
    }

    /// Successful attestations of the signer [`Self::env_with_attesters`]
    /// started for registered attester `index`.
    pub fn attestations_of(&self, index: usize) -> Result<usize> {
        self.with_attester(index, ProofSignerHandle::successful_attestations)
    }

    /// Suspend a registered signer before the Composer connects to it.
    #[cfg(unix)]
    pub fn pause_attester(&self, index: usize) -> Result<()> {
        self.with_attester(index, ProofSignerHandle::pause)
    }

    /// RPC endpoint of a registered signer started by this harness.
    pub fn attester_endpoint(&self, index: usize) -> Result<String> {
        self.with_attester(index, |signer| Ok(signer.endpoint().to_owned()))
    }

    fn with_attester<T>(
        &self,
        index: usize,
        action: impl FnOnce(&ProofSignerHandle) -> Result<T>,
    ) -> Result<T> {
        let start = self
            .quorum_start
            .get()
            .ok_or_else(|| anyhow!("no attester quorum was started"))?;
        let provers = self
            .provers
            .lock()
            .map_err(|_| anyhow!("prover registry poisoned"))?;
        action(
            provers
                .get(start + index)
                .ok_or_else(|| anyhow!("no signer for attester {index}"))?,
        )
    }

    /// Every registered attester, in deployment order.
    pub fn attesters(&self) -> &[RegisteredAttester] {
        &self.attesters
    }

    async fn spawn_signer(
        &self,
        rollup_id: u64,
        signer_key: &str,
        vkey: B256,
        proof_system: Address,
    ) -> Result<ProofSignerHandle> {
        ProofSignerHandle::spawn(&ProofSignerConfig {
            chain_config: self.l2_genesis_path(),
            rollup_id,
            signer_key,
            vkey,
            proof_system,
        })
        .await
    }

    async fn env_for_options(
        &self,
        opts: NodeEnvOptions<'_>,
    ) -> Result<Vec<(&'static str, String)>> {
        let mut env = vec![
            ("EEZ_L1_CHAIN_PATH", "dev".to_string()),
            ("EEZ_L1_RPC_URL", self.anvil.rpc_url.clone()),
            ("EEZ_L1_CHAIN_ID", DEV_CHAIN_ID.to_string()),
            ("EEZ_L1_CHAIN", "testing".to_string()),
            ("EEZL2_ADDRESS", format!("{EEZL2_ADDRESS:#x}")),
            (
                "EEZ_L1_BLOCK_TIME_MS",
                (L1_BLOCK_TIME_SECS * 1000).to_string(),
            ),
            ("EEZ_L2_BLOCK_TIME_MS", "2000".to_string()),
            ("EEZ_PROOF_TIME_MS", "1000".to_string()),
            ("EEZ_SUBMISSION_SLACK_MS", "100".to_string()),
            (
                "EEZ_REGISTRY_ADDRESS",
                format!("{:#x}", self.dep.eez_address),
            ),
            (
                "EEZ_REGISTRY_DEPLOY_BLOCK",
                self.dep.deploy_block.to_string(),
            ),
            (
                "EEZ_ECDSA_PROOF_SYSTEM_ADDRESS",
                format!("{:#x}", self.dep.proof_system_address),
            ),
            (
                "EEZ_ROLLUP_MANAGER_ADDRESS",
                format!("{:#x}", self.dep.rollup_manager_address),
            ),
            ("EEZ_ROLLUP_ID", opts.rollup_id.to_string()),
            (
                "EEZ_COMPOSER_EXPECT_EXTERNAL_BATCHES",
                opts.expect_external_batches.to_string(),
            ),
            (
                "EEZ_L2_DATADIR",
                "/tmp/unused-overridden-by-flag".to_string(),
            ),
            (
                "RUST_LOG",
                std::env::var("EEZ_TEST_LOG").unwrap_or_else(|_| "warn".to_string()),
            ),
            (
                TEST_L2_GENESIS_ENV,
                self.l2_genesis.0.to_string_lossy().into_owned(),
            ),
            (SYNC_L1_ONLY_ENV, "1".to_string()),
        ];

        if let Some(poster_key) = opts.poster_key {
            env.extend([
                ("EEZ_L1_TARGET_RPC_URL", self.anvil.rpc_url.clone()),
                ("EEZ_L1_BUILDER_RPC_URL", self.stub.url.clone()),
                ("EEZ_L1_POSTER_KEY", poster_key.to_string()),
                ("EEZ_SEQUENCER_KEY", SEQUENCER_KEY.to_string()),
            ]);
        }

        // Composer tests use the real remote-prover path. Followers omit it.
        match opts.proving {
            Proving::None => {}
            Proving::Single(signer_key) => {
                let registered = self.attesters[0];
                let attester = signer_address(signer_key)?;
                let signer = self
                    .spawn_signer(
                        opts.rollup_id,
                        signer_key,
                        attester.into_word(),
                        registered.proof_system,
                    )
                    .await?;
                env.extend([
                    ("EEZ_PROVER_URL", signer.endpoint().to_owned()),
                    ("EEZ_ATTESTER_ADDRESS", format!("{attester:#x}")),
                ]);
                self.provers
                    .lock()
                    .map_err(|_| anyhow!("prover registry poisoned"))?
                    .push(signer);
            }
            Proving::Quorum(signers) => {
                if signers.len() != self.attesters.len() {
                    bail!(
                        "{} signers for {} registered attesters",
                        signers.len(),
                        self.attesters.len()
                    );
                }
                let mut handles = Vec::with_capacity(signers.len());
                let mut entries = Vec::with_capacity(signers.len());
                for (registered, signer) in self.attesters.iter().zip(signers) {
                    let vkey = match signer {
                        QuorumSigner::Honest => registered.attester.into_word(),
                        QuorumSigner::StaleVkey => B256::repeat_byte(0x5e),
                    };
                    let handle = self
                        .spawn_signer(
                            opts.rollup_id,
                            registered.key,
                            vkey,
                            registered.proof_system,
                        )
                        .await?;
                    entries.push(format!(
                        "{}={:#x}={:#x}",
                        handle.endpoint(),
                        registered.attester,
                        registered.proof_system
                    ));
                    handles.push(handle);
                }
                let mut provers = self
                    .provers
                    .lock()
                    .map_err(|_| anyhow!("prover registry poisoned"))?;
                self.quorum_start
                    .set(provers.len())
                    .map_err(|_| anyhow!("an attester quorum was already started"))?;
                provers.extend(handles);
                env.push(("EEZ_PROVERS", entries.join(",")));
            }
        }
        if !matches!(opts.proving, Proving::None) {
            let witness_dir = tempfile::tempdir().context("witness DB tempdir")?;
            env.push((
                "EEZ_WITNESS_DB_PATH",
                witness_dir.path().to_string_lossy().into_owned(),
            ));
            self.witness_dirs
                .lock()
                .map_err(|_| anyhow!("witness registry poisoned"))?
                .push(witness_dir);
        }
        Ok(env)
    }
}

struct NodeEnvOptions<'a> {
    poster_key: Option<&'a str>,
    proving: Proving<'a>,
    rollup_id: u64,
    expect_external_batches: bool,
}

/// The proof signers a composer env starts.
#[derive(Clone, Copy)]
enum Proving<'a> {
    /// None: a follower.
    None,
    /// One signer with this key for the deployment's proof system.
    Single(&'a str),
    /// One signer per registered attester.
    Quorum(&'a [QuorumSigner]),
}

pub struct Deployment {
    pub eez_address: Address,
    pub deploy_block: u64,
    pub proof_system_address: Address,
    pub rollup_manager_address: Address,
    pub rollup_id: u64,
    /// The commitment `registerRollup` seeded: the L2 genesis BLOCK HASH.
    /// Recorded so tests compare against what was registered rather than
    /// recomputing a genesis value of the wrong kind.
    pub initial_commitment: B256,
}

sol! {
    #[sol(rpc)]
    interface IEEZ {
        error InvalidProof();
        error InvalidProofSystemConfig();
        event BatchPosted(bytes32 sharedPublicInput, uint64[] rollupIds);
        event L2ExecutionPerformed(uint64 indexed rollupId, bytes32 newRoot, uint256 etherBalance);
        event L2TxSkipped(uint256 indexed entryIndex, bytes revertData);
        function rollups(uint64 rollupId) external view returns (address rollupContract, bytes32 root, uint256 etherBalance);
        function rollupCounter() external view returns (uint256);
        function registerRollup(address rollupContract, bytes32 initialState) external returns (uint64 rollupId);
    }

    interface IRollupManager {
        function initialize(
            address initialOwner,
            uint256 initialThreshold,
            address[] proofSystems,
            bytes32[] vkeys
        ) external;
    }
}

pub const INVALID_PROOF_SELECTOR: [u8; 4] = IEEZ::InvalidProof::SELECTOR;
pub const INVALID_PROOF_SYSTEM_CONFIG_SELECTOR: [u8; 4] = IEEZ::InvalidProofSystemConfig::SELECTOR;

/// Wall-clock seconds for stamping test genesis + anvil, so the sequencer's
/// defer-on-lateness gate doesn't read every trigger as late.
fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_secs()
}

/// The shared L2 genesis fixture used by every harness mode.
pub fn l2_genesis_fixture_path() -> PathBuf {
    repo_root().join("crates/eez-node-e2e/tests/fixtures/genesis.json")
}

fn fixture_genesis() -> Result<alloy_genesis::Genesis> {
    let raw = std::fs::read_to_string(l2_genesis_fixture_path()).context("read genesis.json")?;
    serde_json::from_str(&raw).context("parse genesis.json")
}

/// Block hash L1 registers for an L2 genesis written at `ts`.
///
/// Commitments are candidate block hashes, so this is what `registerRollup`
/// seeds. Unlike a state root it commits the timestamp, so it must be computed
/// from the same genesis the node loads — the caller's `ts` — and not from the
/// canned fixture.
///
/// # Errors
/// If the genesis fixture cannot be read or parsed.
pub fn l2_genesis_block_hash_at(ts: u64) -> Result<B256> {
    let mut genesis = fixture_genesis()?;
    genesis.timestamp = ts;
    let spec: reth_chainspec::ChainSpec = genesis.into();
    Ok(spec.genesis_hash())
}

/// State root of the shared L2 genesis fixture. Timestamp-independent, so it
/// takes no `ts`; it is no longer what L1 registers.
pub fn l2_genesis_state_root() -> B256 {
    static ROOT: LazyLock<B256> = LazyLock::new(|| {
        let spec: reth_chainspec::ChainSpec =
            fixture_genesis().expect("read L2 genesis fixture").into();
        spec.genesis_header().state_root
    });
    *ROOT
}

/// Sign and submit one EIP-1559 L2 value transfer using the pool nonce.
pub async fn send_l2_value_transfer(
    rpc_url: &str,
    signing_key: &str,
    to: Address,
    value: U256,
) -> Result<alloy_primitives::TxHash> {
    let signer: PrivateKeySigner = signing_key
        .strip_prefix("0x")
        .unwrap_or(signing_key)
        .parse()
        .context("parse signing key")?;
    let from = signer.address();

    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let chain_id = provider.get_chain_id().await?;
    let nonce = provider.get_transaction_count(from).pending().await?;
    let fees = provider.estimate_eip1559_fees().await?;
    let mut tx = TxEip1559 {
        chain_id,
        nonce,
        gas_limit: 21_000,
        max_fee_per_gas: fees.max_fee_per_gas,
        max_priority_fee_per_gas: fees.max_priority_fee_per_gas,
        to: alloy_primitives::TxKind::Call(to),
        value,
        access_list: alloy_rpc_types_eth::AccessList::default(),
        input: alloy_primitives::Bytes::default(),
    };
    let sig = signer.sign_transaction_sync(&mut tx)?;
    let envelope = TxEnvelope::from(tx.into_signed(sig));
    let raw = envelope.encoded_2718();

    let hash = provider
        .send_raw_transaction(&raw)
        .await?
        .tx_hash()
        .to_owned();
    Ok(hash)
}

/// Send one L2 value transfer and wait for its receipt. Use this when a test
/// needs to prove a later L1 attestation includes a fresh L2 state transition.
pub async fn send_l2_value_transfer_confirmed(
    rpc_url: &str,
    signing_key: &str,
    to: Address,
    value: U256,
    timeout: Duration,
) -> Result<alloy_primitives::TxHash> {
    let hash = send_l2_value_transfer(rpc_url, signing_key, to, value).await?;
    wait_for_l2_success(rpc_url, hash, timeout).await?;
    Ok(hash)
}

/// Waits until the L2 transaction `hash` is in a block on `rpc_url` and
/// succeeded.
///
/// # Errors
///
/// It reverted, or no receipt came within `timeout`.
pub async fn wait_for_l2_success(
    rpc_url: &str,
    hash: alloy_primitives::TxHash,
    timeout: Duration,
) -> Result<()> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    wait_for(timeout, || async {
        let Some(receipt) = provider.get_transaction_receipt(hash).await? else {
            return Ok(None);
        };
        if !receipt.status() {
            bail!("L2 transaction reverted: {hash}");
        }
        Ok(Some(()))
    })
    .await
}

/// Return the latest safe block's state root, or `None` before one exists.
/// Hash of the L2 safe block — what L1 commits to, so what reconciliation
/// compares against. Its state root is not a commitment.
pub async fn safe_block_hash(rpc_url: &str) -> Result<Option<B256>> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let block = provider
        .get_block_by_number(alloy_rpc_types_eth::BlockNumberOrTag::Safe)
        .await?;
    Ok(block.map(|b| b.header.hash))
}

/// Block number and hash at a named tag (`latest`, `safe`, `finalized`, …).
/// `None` when no block exists at that tag yet.
pub async fn block_number_and_hash_at(
    rpc_url: &str,
    tag: alloy_rpc_types_eth::BlockNumberOrTag,
) -> Result<Option<(u64, B256)>> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let block = provider.get_block_by_number(tag).await?;
    Ok(block.map(|b| (b.header.number, b.header.hash)))
}

/// Deploy and register the protocol with an explicit initial L2 state.
async fn deploy_contracts_with_initial(
    rpc_url: &str,
    key: &str,
    initial_state: B256,
    attesters: &[Address],
    threshold: u64,
) -> Result<(Deployment, Vec<(Address, Address)>)> {
    // Anvil signs transactions from its default accounts.
    let signer: PrivateKeySigner = key
        .strip_prefix("0x")
        .unwrap_or(key)
        .parse()
        .context("parse signer key")?;
    let signer_addr = signer.address();
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);

    let out = repo_root().join("contracts/out");

    let eez_address = deploy(
        &provider,
        signer_addr,
        &out.join("EEZ.sol/EEZ.json"),
        signer_addr.abi_encode(),
    )
    .await?;
    let deploy_block = provider.get_block_number().await?;

    // Keep the authorized attesters separate from the poster/deployer key.
    let mut registered = Vec::with_capacity(attesters.len());
    for &attester in attesters {
        let proof_system = deploy(
            &provider,
            signer_addr,
            &out.join("ECDSAProofSystem.sol/ECDSAProofSystem.json"),
            attester.abi_encode(),
        )
        .await?;
        registered.push((proof_system, attester));
    }
    let proof_system_address = registered
        .first()
        .ok_or_else(|| anyhow!("at least one attester is required"))?
        .0;

    // Rollup(address eez) behind a proxy; initialize(address owner, uint256 threshold,
    //        address[] proofSystems, bytes32[] vkeys)
    let proof_systems: Vec<Address> = registered.iter().map(|(ps, _)| *ps).collect();
    // vkey embeds the authorized signer address; the registry treats vkey as
    // opaque but checks non-zero + membership (see DeployRollup.s.sol:60).
    let vkeys: Vec<B256> = registered.iter().map(|(_, a)| a.into_word()).collect();
    let rollup_implementation = deploy(
        &provider,
        signer_addr,
        &out.join("Rollup.sol/Rollup.json"),
        eez_address.abi_encode(),
    )
    .await?;
    let initialize = IRollupManager::initializeCall {
        initialOwner: signer_addr,
        initialThreshold: U256::from(threshold),
        proofSystems: proof_systems,
        vkeys,
    }
    .abi_encode();
    let rollup_manager_address = deploy(
        &provider,
        signer_addr,
        &out.join("TransparentUpgradeableProxy.sol/TransparentUpgradeableProxy.json"),
        (rollup_implementation, signer_addr, Bytes::from(initialize)).abi_encode_params(),
    )
    .await?;

    // registerRollup via a plain eth_sendTransaction (anvil signs for default
    // accounts); avoids the alloy wallet-filler requirement on `to`.
    let calldata = IEEZ::registerRollupCall {
        rollupContract: rollup_manager_address,
        initialState: initial_state,
    }
    .abi_encode();
    let receipt = provider
        .send_transaction(
            TransactionRequest::default()
                .from(signer_addr)
                .to(eez_address)
                .input(calldata.into()),
        )
        .await?
        .get_receipt()
        .await?;
    if !receipt.status() {
        bail!("registerRollup tx reverted");
    }
    let registry = IEEZ::new(eez_address, &provider);
    let rollup_id = registry.rollupCounter().call().await?.try_into()?;

    Ok((
        Deployment {
            eez_address,
            deploy_block,
            proof_system_address,
            rollup_manager_address,
            rollup_id,
            initial_commitment: initial_state,
        },
        registered,
    ))
}

async fn deploy<P: Provider>(
    provider: &P,
    from: Address,
    artifact_path: &std::path::Path,
    constructor_args: Vec<u8>,
) -> Result<Address> {
    let artifact: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(artifact_path)
            .with_context(|| format!("read {}", artifact_path.display()))?,
    )?;
    let bytecode_hex = artifact["bytecode"]["object"]
        .as_str()
        .ok_or_else(|| anyhow!("bytecode.object not found in {}", artifact_path.display()))?
        .strip_prefix("0x")
        .unwrap_or_default();
    let mut deploy_data = hex::decode(bytecode_hex).context("decode bytecode hex")?;
    deploy_data.extend_from_slice(&constructor_args);
    let receipt = provider
        .send_transaction(
            TransactionRequest::default()
                .from(from)
                .input(deploy_data.into()),
        )
        .await?
        .get_receipt()
        .await?;
    if !receipt.status() {
        bail!("deploy of {} reverted", artifact_path.display());
    }
    receipt.contract_address.ok_or_else(|| {
        anyhow!(
            "no contract_address in receipt for {}",
            artifact_path.display()
        )
    })
}

/// A node the harness started. In pair topology a composer node is two
/// processes: this handle is the sequencer, and [`Self::composer`] is the
/// composer process that follows its chain, hosts the embedded L1, the
/// cross-chain fronts and the held pool, and builds its blocks. The composer
/// reaches the sequencer through a loopback relay the tests can cut. Which
/// processes can be stopped and started again alone: [`Self::stop`].
/// [`Self::l2_rpc_url`] is the composer's RPC, where plain L2 transactions go;
/// [`Self::sequencer_rpc_url`] is the sequencer's. The log readers read the
/// events of the Deriver, the L1 watcher and boot from the sequencer alone and
/// every other event from every process ([`signals::read_from_sequencer_only`]).
pub struct NodeHandle {
    child: Mutex<Child>,
    background_tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Human label for assertion messages ("c1", "c2", or the default "node").
    pub name: String,
    /// Where the node's merged stdout+stderr is written. Goes to
    /// `EEZ_TEST_LOG_DIR/eez-node-<pid>.log` if that env var is set,
    /// otherwise inside a tempdir held by this handle.
    pub log_path: PathBuf,
    /// Tempdirs whose lifetime is tied to this handle (currently the log dir).
    _keep_alive: Vec<tempfile::TempDir>,
    /// Owned node database. CI retains it only if this test unwinds in failure.
    owned_datadir: Option<FailureDatadir>,
    pub http_port: u16,
    /// WebSocket RPC port; served only with `--ws`.
    pub ws_port: u16,
    /// devp2p RLPx TCP port.
    pub p2p_port: u16,
    /// discv5 UDP port; bound only with [`NodeConfig::discovery`].
    pub discv5_port: u16,
    /// The devp2p secret key, hex, that names this process in its enode.
    p2p_key: String,
    /// The port of the L1 cross-chain front a composer process serves.
    l1_xchain_port: u16,
    /// For a group of sequencers, the sequencer processes of members 2 and
    /// on; this process is member 1.
    members: Vec<NodeHandle>,
    /// For a group of sequencers, its conductor reads and controls.
    group: Option<group::Group>,
    /// In pair topology, the composer processes that follow this node's
    /// sequencer: the one started with it, then those
    /// [`Self::start_another_composer`] added, in that order.
    composers: Vec<NodeHandle>,
    /// What this process was started with, to start it again.
    relaunch: Relaunch,
    /// Stopped by [`Self::stop`] and not started again yet; its exit is no
    /// death.
    stopped: AtomicBool,
    /// When this process is a composer of a pair, what it has beside itself.
    pair_composer: Option<PairComposer>,
    /// In pair topology, what its composer processes are started from.
    pair_launch: Option<PairLaunch>,
}

/// What a pair's composer process has beside the process itself.
struct PairComposer {
    /// Its link to the sequencer.
    link: ComposeLink,
    /// Its name in the sequencer's logs (`EEZ_COMPOSER_NAME`).
    name: String,
    /// The beneficiary of the blocks it builds.
    fee_recipient: Address,
    /// Why the feed that copies the node's L1 into its embedded L1 stopped,
    /// for a composer that has one.
    l1_feed_failure: Option<Arc<Mutex<Option<String>>>>,
}

/// What a pair's composer processes are started from.
struct PairLaunch {
    /// The node's name.
    node: String,
    /// The node's datadir; each process of the pair has its own under it.
    datadir: PathBuf,
    /// The node's env, as [`NodeHandle::start`] got it.
    env: Vec<(&'static str, String)>,
    /// Where each sequencer serves `compose.v1`: one, or each member's of a
    /// group in member order.
    compose_ports: Vec<u16>,
    genesis_path: Option<PathBuf>,
    /// The `--engine.*` flags of the node's command line ([`engine_args`]).
    engine_args: Vec<String>,
    /// The node's L1 RPC when that L1 is the first composer's embedded L1
    /// ([`l1_in_first_composer`]); every other composer's embedded L1 copies
    /// its blocks.
    l1_source: Option<String>,
    /// The devp2p identity of each composer the pair may start, taken when it
    /// starts.
    composer_p2p: Mutex<Vec<Option<P2pIdentity>>>,
    /// The enodes of the sequencers and of every composer the pair may start:
    /// each process names all the others as trusted peers, so any two of them
    /// connect as soon as the second is up, whatever the start order.
    enodes: Vec<String>,
}

/// The variables of the node's env that name the first composer's own
/// ports, datadir and L2 upstream; every other composer leases its own.
const FIRST_COMPOSER_ENV: &[&str] = &[
    "EEZ_L1_HTTP_PORT",
    "EEZ_L1_AUTH_PORT",
    "EEZ_L1_P2P_PORT",
    "EEZ_L1_DISCV5_PORT",
    "EEZ_L1_DATADIR",
    "EEZ_L1_XCHAIN_PORT",
    "EEZ_L2_XCHAIN_PORT",
    "EEZ_L2_RPC_URL",
];

/// The L1 RPC of a node started with `env` when that RPC is the embedded L1 of
/// its first composer, as in the cross-chain fixture: `EEZ_L1_RPC_URL` points
/// at the loopback port `EEZ_L1_HTTP_PORT` names. `None` for an L1 of its own,
/// such as Anvil.
fn l1_in_first_composer(env: &[(&'static str, String)]) -> Option<String> {
    let value = |var: &str| env.iter().find(|(name, _)| *name == var).map(|(_, v)| v);
    let port: u16 = value("EEZ_L1_HTTP_PORT")?.parse().ok()?;
    let rpc = value("EEZ_L1_RPC_URL")?;
    let url = reqwest::Url::parse(rpc).ok()?;
    (url.port() == Some(port) && matches!(url.host_str(), Some("127.0.0.1" | "localhost")))
        .then(|| rpc.clone())
}

impl PairLaunch {
    /// Starts composer `index` of the pair, from 0: through a link of its own
    /// to the sequencer, under its own datadir, with its own ports, embedded
    /// L1, fee recipient ([`pair_composer_fee_recipient`]), name and devp2p
    /// identity, a peer of every other process of the pair. Composer
    /// 0 takes `port_leases` and the ports the node's env names. Every other
    /// one leases its own; when the node's L1 is composer 0's embedded L1, its
    /// embedded L1 is a devnet L1 that a feed fills with that L1's blocks
    /// ([`native::mirror_l1`]), so every composer composes against the same
    /// chain.
    async fn spawn_composer(
        &self,
        index: usize,
        mut port_leases: Vec<PortLease>,
    ) -> Result<NodeHandle> {
        let p2p = self
            .composer_p2p
            .lock()
            .map_err(|_| anyhow!("composer p2p mutex poisoned"))?
            .get_mut(index)
            .and_then(Option::take)
            .with_context(|| format!("composer {index} has no devp2p identity left"))?;
        let own = p2p.enode();
        let peers: Vec<String> = self.enodes.iter().filter(|e| **e != own).cloned().collect();
        let mut routes = Vec::new();
        let mut urls = Vec::new();
        for compose_port in &self.compose_ports {
            let link_port = unused_tcp_port();
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, link_port))
                .await
                .with_context(|| format!("bind the compose link on {link_port}"))?;
            routes.push((
                listener,
                SocketAddr::from((Ipv4Addr::LOCALHOST, *compose_port)),
            ));
            urls.push(format!("http://127.0.0.1:{link_port}"));
        }
        let (link, relays) = ComposeLink::start(routes);
        let (dir, process) = match index {
            0 => ("composer".to_owned(), format!("{}-composer", self.node)),
            _ => (
                format!("composer-{}", index + 1),
                format!("{}-composer-{}", self.node, index + 1),
            ),
        };
        let dir = self.datadir.join(dir);
        std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
        let name = format!("composer-{}", index + 1);
        let fee_recipient = pair_composer_fee_recipient(index);
        let mut env = paired_composer_env(&self.env, &urls.join(","), fee_recipient, &name)?;
        let mut feed = None;
        if index > 0 {
            env.retain(|(var, _)| !FIRST_COMPOSER_ENV.contains(var));
            if let Some(source) = &self.l1_source {
                let (http, auth) = (PortLease::http_pair(), PortLease::tcp());
                let rpc = format!("http://127.0.0.1:{}", http.port());
                let engine = format!("http://127.0.0.1:{}", auth.port());
                // Test-only engine authentication between the feed and this L1.
                let jwt = "11".repeat(32);
                let jwt_path = dir.join("l1-jwt.hex");
                std::fs::write(&jwt_path, &jwt)
                    .with_context(|| format!("write {}", jwt_path.display()))?;
                for (var, value) in [
                    ("EEZ_L1_CHAIN", "devnet".to_owned()),
                    ("EEZ_L1_HTTP_PORT", http.port().to_string()),
                    ("EEZ_L1_AUTH_PORT", auth.port().to_string()),
                    ("EEZ_L1_JWT_SECRET", jwt_path.to_string_lossy().into_owned()),
                    ("EEZ_L1_RPC_URL", rpc),
                ] {
                    env.retain(|(name, _)| *name != var);
                    env.push((var, value));
                }
                port_leases.extend([http, auth]);
                feed = Some((source.clone(), engine, JwtSecret::from_hex(&jwt)?));
            }
        }
        let env = own_datadir(env, &self.datadir, &dir);
        let mut extra_args = self.engine_args.clone();
        extra_args.extend(trusted_peers(&peers));
        let cfg = NodeConfig {
            binary: NodeBinary::Composer,
            genesis_path: self.genesis_path.as_deref(),
            extra_args,
            ..Default::default()
        };
        let mut composer = NodeHandle::spawn_process(&process, &dir, &cfg, &env, port_leases, p2p)?;
        let tasks = composer
            .background_tasks
            .get_mut()
            .expect("node background task mutex poisoned");
        tasks.extend(relays);
        let l1_feed_failure = feed.map(|(source, engine, jwt)| {
            let failure = Arc::new(Mutex::new(None));
            let slot = Arc::clone(&failure);
            tasks.push(tokio::spawn(async move {
                if let Err(err) = native::mirror_l1(&source, &engine, jwt).await {
                    *slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) =
                        Some(format!("{err:#}"));
                }
            }));
            failure
        });
        composer.pair_composer = Some(PairComposer {
            link,
            name,
            fee_recipient,
            l1_feed_failure,
        });
        Ok(composer)
    }
}

/// How [`NodeHandle::stop`] stops a process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// SIGKILL, as a crash: what reth holds only in memory is lost.
    Kill,
    /// SIGTERM, as an operator's stop: the process shuts down on its own.
    Term,
}

/// How long a stopped process may take to exit.
const STOP_TIMEOUT: Duration = Duration::from_mins(1);

/// A process's program, arguments, environment and working directory, as it
/// was first started.
struct Relaunch {
    program: std::ffi::OsString,
    args: Vec<std::ffi::OsString>,
    env: Vec<(std::ffi::OsString, std::ffi::OsString)>,
    dir: Option<PathBuf>,
}

impl Relaunch {
    /// What `cmd`, whose environment was cleared, starts.
    fn of(cmd: &Command) -> Self {
        Self {
            program: cmd.get_program().to_owned(),
            args: cmd.get_args().map(ToOwned::to_owned).collect(),
            env: cmd
                .get_envs()
                .filter_map(|(name, value)| Some((name.to_owned(), value?.to_owned())))
                .collect(),
            dir: cmd.get_current_dir().map(Path::to_path_buf),
        }
    }

    /// Starts the process again, its output appended to `log`.
    fn spawn(&self, log: &Path) -> Result<Child> {
        let out = std::fs::OpenOptions::new()
            .append(true)
            .open(log)
            .with_context(|| format!("open {} to append", log.display()))?;
        let err = out.try_clone().context("clone log file")?;
        let mut cmd = Command::new(&self.program);
        cmd.args(&self.args)
            .env_clear()
            .envs(self.env.iter().map(|(name, value)| (name, value)))
            .stdout(Stdio::from(out))
            .stderr(Stdio::from(err));
        if let Some(dir) = &self.dir {
            cmd.current_dir(dir);
        }
        cmd.spawn().context("start the node role again")
    }
}

/// A composer's link to its sequencer in a pair, or to each member of a group
/// of sequencers: a loopback relay per sequencer that the tests can cut, as a
/// network partition would, and restore, or slow down, all at once.
struct ComposeLink {
    /// Whether the relays pass connections; cutting closes those they hold.
    open: tokio::sync::watch::Sender<bool>,
    /// How long what the composer sends waits in a relay before it goes on.
    delay: tokio::sync::watch::Sender<Duration>,
}

impl ComposeLink {
    /// Relays connections to each listener of `routes` to its target while
    /// the link is open.
    fn start(routes: Vec<(tokio::net::TcpListener, SocketAddr)>) -> (Self, Vec<JoinHandle<()>>) {
        let (open, watch) = tokio::sync::watch::channel(true);
        let (delay, delays) = tokio::sync::watch::channel(Duration::ZERO);
        let tasks = routes
            .into_iter()
            .map(|(listener, target)| {
                let (watch, delays) = (watch.clone(), delays.clone());
                tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    loop {
                        let Ok((inbound, _)) = listener.accept().await else {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        };
                        if !*watch.borrow() {
                            continue;
                        }
                        let mut cut = watch.clone();
                        let delays = delays.clone();
                        connections.spawn(async move {
                            let Ok(outbound) = tokio::net::TcpStream::connect(target).await else {
                                return;
                            };
                            tokio::select! {
                                () = relay(inbound, outbound, delays) => {}
                                _ = cut.wait_for(|open| !*open) => {}
                            }
                        });
                        while connections.try_join_next().is_some() {}
                    }
                })
            })
            .collect();
        (Self { open, delay }, tasks)
    }
}

/// Relays one connection of a composer, `composer`, to its sequencer,
/// `sequencer`, until either side closes it. What the composer sends goes on
/// once the delay `delays` holds when it arrives has passed, in order.
async fn relay(
    composer: tokio::net::TcpStream,
    sequencer: tokio::net::TcpStream,
    delays: tokio::sync::watch::Receiver<Duration>,
) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let _ = composer.set_nodelay(true);
    let _ = sequencer.set_nodelay(true);
    let (mut from_composer, mut to_composer) = composer.into_split();
    let (mut from_sequencer, mut to_sequencer) = sequencer.into_split();
    let (chunks, mut held) = tokio::sync::mpsc::unbounded_channel();
    let read = async move {
        let mut buf = vec![0; 64 * 1024];
        while let Ok(n @ 1..) = from_composer.read(&mut buf).await {
            let due = tokio::time::Instant::now() + *delays.borrow();
            if chunks.send((due, buf[..n].to_vec())).is_err() {
                break;
            }
        }
    };
    let write = async move {
        while let Some((due, chunk)) = held.recv().await {
            tokio::time::sleep_until(due).await;
            if to_sequencer.write_all(&chunk).await.is_err() {
                break;
            }
        }
    };
    tokio::select! {
        _ = async { tokio::join!(read, write) } => {}
        _ = tokio::io::copy(&mut from_sequencer, &mut to_composer) => {}
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub enum NodeBinary {
    /// A composer node: in pair topology, an `eez-sequencer` and an
    /// `eez-composer` following it.
    #[default]
    Composer,
    Follower,
    StatefulProver,
    /// The `eez-sequencer` process of a pair.
    Sequencer,
}

impl NodeBinary {
    const fn name(self) -> &'static str {
        match self {
            Self::Composer => "eez-composer",
            Self::Follower => "eez-follower",
            Self::StatefulProver => "eez-prover-stateful",
            Self::Sequencer => "eez-sequencer",
        }
    }

    fn path(self) -> Result<PathBuf> {
        if matches!(self, Self::StatefulProver) {
            return prover_binary(
                "eez-prover-stateful",
                "eez-prover-stateful",
                "EEZ_TEST_STATEFUL_PROVER_BIN",
            );
        }
        let name = self.name();
        if let Some(path) = std::env::var_os(format!("CARGO_BIN_EXE_{name}")) {
            return Ok(path.into());
        }

        // `eez-testkit` is compiled as a library, where Cargo does not expose
        // `CARGO_BIN_EXE_*` to `env!`. At test runtime the executable sits in
        // `<target>/<profile>/deps`, alongside the role binaries' parent dir.
        let current = std::env::current_exe().context("current test executable")?;
        let target_profile = current
            .parent()
            .and_then(std::path::Path::parent)
            .ok_or_else(|| anyhow!("test executable has no target profile directory"))?;
        let path = target_profile.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
        if path.is_file() {
            return Ok(path);
        }

        bail!(
            "{name} binary not found next to the test profile at {}; build the node-role binaries before running the harness",
            target_profile.display(),
        )
    }
}

#[derive(Clone, Default)]
pub struct NodeConfig<'a> {
    /// Explicit node-role executable to launch.
    pub binary: NodeBinary,
    pub genesis_path: Option<&'a std::path::Path>,
    /// Runs discv5 on loopback instead of `--disable-discovery`; `extra_args`
    /// must then name `--bootnodes`.
    pub discovery: bool,
    /// Appended to the node command line.
    pub extra_args: Vec<String>,
    /// For a composer node, from 3 to [`MAX_SEQUENCERS`]: its sequencer side
    /// runs as that many `eez-sequencer` members of one Raft group
    /// (`docs/conductor.md`), with its composer processes, whatever the
    /// topology. Any other value runs the node as the topology says.
    pub sequencers: usize,
    /// Of a group of sequencers, how many members, the last ones, start
    /// stopped: each is a voter the group runs without until
    /// [`NodeHandle::start_again`] starts its process.
    pub held_back: usize,
}

/// `--trusted-peers` naming `enodes`; nothing for none. reth dials a trusted
/// peer again whenever its connection drops, but waits 30 s after a refused
/// dial, so the processes that peer name each other both ways.
fn trusted_peers(enodes: &[String]) -> Vec<String> {
    if enodes.is_empty() {
        return Vec::new();
    }
    vec!["--trusted-peers".into(), enodes.join(",")]
}

/// A process's devp2p identity, chosen before it starts so that the
/// processes it peers with can name it: its key and its leased RLPx port.
struct P2pIdentity {
    key: String,
    /// The flags that set `key`; none when the process's own args name it.
    key_args: Vec<String>,
    port: PortLease,
}

impl P2pIdentity {
    /// The key `args` name with `--p2p-secret-key-hex`, else a fresh one, and a
    /// fresh port.
    fn for_args(args: &[String]) -> Self {
        let named = args
            .iter()
            .position(|arg| arg == "--p2p-secret-key-hex")
            .and_then(|at| args.get(at + 1));
        let (key, key_args) = match named {
            Some(key) => (key.clone(), Vec::new()),
            None => {
                let key = alloy_primitives::hex::encode(PrivateKeySigner::random().to_bytes());
                (key.clone(), vec!["--p2p-secret-key-hex".into(), key])
            }
        };
        Self {
            key,
            key_args,
            port: PortLease::tcp(),
        }
    }

    fn enode(&self) -> String {
        enode(&self.key, self.port.port(), self.port.port())
    }
}

/// Enode of a loopback node started with `--p2p-secret-key-hex <secret_hex>`.
pub fn enode(secret_hex: &str, tcp: u16, udp: u16) -> String {
    let key: secp256k1::SecretKey = secret_hex
        .trim_start_matches("0x")
        .parse()
        .expect("secret_hex is a 32-byte hex secp256k1 key");
    // Display adds `?discport=<udp>`; without it discv5 bootstraps against the TCP port.
    NodeRecord::from_secret_key(SocketAddr::from((Ipv4Addr::LOCALHOST, tcp)), &key)
        .with_udp_port(udp)
        .to_string()
}

/// A free loopback TCP port for a listener set through env, such as `EEZ_P2P_LISTEN`.
/// No other testkit lease reuses it.
pub fn unused_tcp_port() -> u16 {
    PortLease::tcp().port()
}

/// devp2p key of the overlay seed, so its enode is known before it starts.
pub const SEED_KEY: &str = "1111111111111111111111111111111111111111111111111111111111111111";

/// Makes a composer the overlay seed under [`SEED_KEY`]: it publishes its
/// signed heads and serves blocks to the followers that find it.
pub fn overlay_seed(cfg: &mut NodeConfig<'_>, env: &mut Vec<(&'static str, String)>) {
    cfg.discovery = true;
    // The bootnodes guard needs an entry; the seed's own is a no-op.
    cfg.extra_args.extend([
        "--p2p-secret-key-hex".into(),
        SEED_KEY.into(),
        "--bootnodes".into(),
        enode(SEED_KEY, 0, 0),
    ]);
    env.push(overlay_listen());
}

/// Makes a follower find `seed` through its bootnode and follow its signed heads.
pub fn overlay_follower(
    seed: &NodeHandle,
    cfg: &mut NodeConfig<'_>,
    env: &mut Vec<(&'static str, String)>,
) {
    cfg.discovery = true;
    cfg.extra_args.extend([
        "--bootnodes".into(),
        enode(SEED_KEY, seed.p2p_port, seed.discv5_port),
    ]);
    env.push(overlay_listen());
    env.push(("EEZ_SEQUENCER_ADDRESS", format!("{SEQUENCER_ADDR:#x}")));
}

fn overlay_listen() -> (&'static str, String) {
    let port = unused_tcp_port();
    ("EEZ_P2P_LISTEN", format!("/ip4/127.0.0.1/tcp/{port}"))
}

/// Variables only the composer process of a pair reads: its embedded L1, its
/// cross-chain fronts and their upstream, and what `eez_composerInfo` serves.
const COMPOSER_PROCESS_ENV: &[&str] = &[
    "EEZ_L1_HTTP_PORT",
    "EEZ_L1_AUTH_PORT",
    "EEZ_L1_P2P_PORT",
    "EEZ_L1_DISCV5_PORT",
    "EEZ_L1_DATADIR",
    "EEZ_L1_JWT_SECRET",
    "EEZ_L1_TRUSTED_PEERS",
    "EEZ_L1_XCHAIN_PORT",
    "EEZ_L2_XCHAIN_PORT",
    "EEZ_L2_RPC_URL",
    "EEZ_L1_ROLLUP_ID",
    "EEZ_ROLLUP_MANAGER_ADDRESS",
    "EEZ_L1_BRIDGE_SENDER",
    "EEZ_L2_BRIDGE_RECEIVER",
];

/// The env of the sequencer process of a pair whose node was started with
/// `env`: everything but the composer process's variables, and the address it
/// serves `compose.v1` on.
fn paired_sequencer_env(
    env: &[(&'static str, String)],
    compose_port: u16,
) -> Vec<(&'static str, String)> {
    let mut env: Vec<_> = env
        .iter()
        .filter(|(name, _)| !COMPOSER_PROCESS_ENV.contains(name))
        .cloned()
        .collect();
    env.push(("EEZ_COMPOSE_LISTEN", format!("127.0.0.1:{compose_port}")));
    env
}

/// The env of a member of a group of sequencers whose node was started with
/// `env`: a paired sequencer's env (`paired_sequencer_env`) on its own
/// datadir `own`, with its conductor config `config`, the `devnet` L1 kind
/// high availability requires, and a witness store of its own.
fn group_member_env(
    env: &[(&'static str, String)],
    compose_port: u16,
    datadir: &std::path::Path,
    own: &std::path::Path,
    config: &std::path::Path,
) -> Vec<(&'static str, String)> {
    let mut env = own_datadir(paired_sequencer_env(env, compose_port), datadir, own);
    for (var, value) in [
        (
            "EEZ_CONDUCTOR_CONFIG",
            config.to_string_lossy().into_owned(),
        ),
        ("EEZ_L1_CHAIN", "devnet".to_owned()),
        (
            "EEZ_WITNESS_DB_PATH",
            own.join("witnesses").to_string_lossy().into_owned(),
        ),
    ] {
        env.retain(|(name, _)| *name != var);
        env.push((var, value));
    }
    env
}

/// `args` without `flag` and its value.
fn without_flag(args: &[String], flag: &str) -> Vec<String> {
    let mut kept = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == flag {
            args.next();
        } else {
            kept.push(arg.clone());
        }
    }
    kept
}

/// The env of a composer process paired with a sequencer started with `env`:
/// that env with L1-only sync, none of the sequencer's keys and no p2p
/// overlay, that pays `fee_recipient`, is named `name` in the sequencer's logs
/// and follows the sequencer, or each member of a group, at `sequencer_url`.
fn paired_composer_env(
    env: &[(&'static str, String)],
    sequencer_url: &str,
    fee_recipient: Address,
    name: &str,
) -> Result<Vec<(&'static str, String)>> {
    // The child process takes the last value of a variable the list repeats.
    let key = env
        .iter()
        .rev()
        .find(|(name, _)| *name == "EEZ_SEQUENCER_KEY")
        .map(|(_, key)| key.as_str())
        .context("a pair's sequencer signs its heads, so its env needs EEZ_SEQUENCER_KEY")?;
    let sequencer = signer_address(key)?;
    let log = env
        .iter()
        .rev()
        .find(|(name, _)| *name == "RUST_LOG")
        .map_or("warn", |(_, log)| log.as_str());
    let log = format!("{log},eez_follower=info,eez_compose_rpc=info");
    let mut env = env.to_vec();
    env.retain(|(name, _)| {
        !matches!(
            *name,
            "EEZ_SEQUENCER_KEY"
                | "EEZ_L1_POSTER_KEY"
                | "EEZ_P2P_LISTEN"
                | "EEZ_P2P_PEERS"
                | "EEZ_L2_FEE_RECIPIENT"
                | "EEZ_COMPOSER_NAME"
                | "RUST_LOG"
                | SYNC_L1_ONLY_ENV
        )
    });
    env.extend([
        (SYNC_L1_ONLY_ENV, "1".to_string()),
        ("EEZ_L2_FEE_RECIPIENT", format!("{fee_recipient:#x}")),
        ("EEZ_COMPOSER_NAME", name.to_owned()),
        ("RUST_LOG", log),
        ("EEZ_SEQUENCER_URL", sequencer_url.to_owned()),
        ("EEZ_SEQUENCER_ADDRESS", format!("{sequencer:#x}")),
    ]);
    Ok(env)
}

/// The `--engine.*` flags of `args`, each with its value. A pair's composer
/// process takes these from its test too, so both reths run the same engine
/// settings; the other flags are the sequencer's alone.
fn engine_args(args: &[String]) -> Vec<String> {
    let mut kept = Vec::new();
    let mut args = args.iter().peekable();
    while let Some(arg) = args.next() {
        if !arg.starts_with("--engine.") {
            continue;
        }
        kept.push(arg.clone());
        if let Some(value) = args.next_if(|next| !next.starts_with("--")) {
            kept.push(value.clone());
        }
    }
    kept
}

/// `env` with an `EEZ_L2_DATADIR` that names the node's `datadir` pointed at
/// `own`, the datadir of one process of a pair.
fn own_datadir(
    mut env: Vec<(&'static str, String)>,
    datadir: &std::path::Path,
    own: &std::path::Path,
) -> Vec<(&'static str, String)> {
    for (name, value) in &mut env {
        if *name == "EEZ_L2_DATADIR" && std::path::Path::new(value.as_str()) == datadir {
            *value = own.to_string_lossy().into_owned();
        }
    }
    env
}

impl NodeHandle {
    async fn spawn_with(
        name: &str,
        datadir: &std::path::Path,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
    ) -> Result<Self> {
        Self::spawn_with_reservations(name, datadir, cfg, env, Vec::new()).await
    }

    /// Spawns the node; in pair topology, or as a group of sequencers
    /// ([`NodeConfig::sequencers`]), a composer node is spawned as its first
    /// composer process ([`PairLaunch::spawn_composer`]), which takes
    /// `port_leases`, and, once the L1 RPC the sequencers read answers, an
    /// `eez-sequencer` under `datadir/sequencer`, and each other member of a
    /// group under `datadir/sequencer-<member ID>`; they all name each other
    /// as devp2p peers.
    async fn spawn_with_reservations(
        name: &str,
        datadir: &std::path::Path,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
        port_leases: Vec<PortLease>,
    ) -> Result<Self> {
        let grouped = cfg.sequencers >= 3;
        if !matches!(cfg.binary, NodeBinary::Composer)
            || (Topology::current() == Topology::Single && !grouped)
        {
            let p2p = P2pIdentity::for_args(&cfg.extra_args);
            return Self::spawn_process(name, datadir, cfg, env, port_leases, p2p);
        }
        let sequencers = if grouped { cfg.sequencers } else { 1 };
        if grouped && (cfg.discovery || env.iter().any(|(name, _)| *name == "EEZ_P2P_LISTEN")) {
            bail!("a group of sequencers runs no p2p overlay");
        }
        let dirs: Vec<PathBuf> = (1..=sequencers)
            .map(|id| match id {
                1 => datadir.join("sequencer"),
                _ => datadir.join(format!("sequencer-{id}")),
            })
            .collect();
        for dir in &dirs {
            std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        }
        // The L2 processes of a pair are devp2p peers both ways, so pure L2 txs
        // reach every pool.
        let sequencer_p2p: Vec<P2pIdentity> = (0..sequencers)
            .map(|index| P2pIdentity::for_args(if index == 0 { &cfg.extra_args } else { &[] }))
            .collect();
        let composer_p2p: Vec<P2pIdentity> = (0..MAX_PAIR_COMPOSERS)
            .map(|_| P2pIdentity::for_args(&[]))
            .collect();
        let enodes = sequencer_p2p
            .iter()
            .chain(&composer_p2p)
            .map(P2pIdentity::enode)
            .collect();
        let launch = PairLaunch {
            node: name.to_owned(),
            datadir: datadir.to_path_buf(),
            env: env.to_vec(),
            compose_ports: (0..sequencers).map(|_| unused_tcp_port()).collect(),
            genesis_path: cfg.genesis_path.map(std::path::Path::to_path_buf),
            engine_args: engine_args(&cfg.extra_args),
            l1_source: l1_in_first_composer(env),
            composer_p2p: Mutex::new(composer_p2p.into_iter().map(Some).collect()),
            enodes,
        };
        let planned = if grouped {
            Some(group::Group::plan(&dirs, env).await?)
        } else {
            None
        };
        let composer = launch.spawn_composer(0, port_leases).await?;
        let l1_rpc = env
            .iter()
            .find(|(name, _)| *name == "EEZ_L1_RPC_URL")
            .map(|(_, url)| url.clone())
            .context("a pair's sequencer reads L1 over RPC, so its env needs EEZ_L1_RPC_URL")?;
        composer
            .wait_for_rpc(&l1_rpc, Duration::from_mins(3), "L1 RPC")
            .await?;
        let mut processes = Vec::new();
        for (index, (dir, p2p)) in dirs.iter().zip(sequencer_p2p).enumerate() {
            let compose_port = launch.compose_ports[index];
            let sequencer_env = match &planned {
                Some(planned) => {
                    group_member_env(env, compose_port, datadir, dir, &planned.configs[index])
                }
                None => own_datadir(paired_sequencer_env(env, compose_port), datadir, dir),
            };
            let mut sequencer_cfg = NodeConfig {
                binary: NodeBinary::Sequencer,
                ..cfg.clone()
            };
            if index > 0 {
                sequencer_cfg.extra_args =
                    without_flag(&sequencer_cfg.extra_args, "--p2p-secret-key-hex");
            }
            let own = p2p.enode();
            let peers: Vec<String> = launch
                .enodes
                .iter()
                .filter(|e| **e != own)
                .cloned()
                .collect();
            sequencer_cfg.extra_args.extend(trusted_peers(&peers));
            let process = match index {
                0 => name.to_owned(),
                _ => format!("{name}-sequencer-{}", index + 1),
            };
            let held_back = grouped && index + cfg.held_back >= sequencers;
            ensure!(!held_back || index > 0, "a group starts with its member 1");
            processes.push(Self::spawn_or_hold(
                &process,
                dir,
                &sequencer_cfg,
                &sequencer_env,
                Vec::new(),
                p2p,
                held_back,
            )?);
        }
        let mut node = processes.remove(0);
        node.members = processes;
        node.composers.push(composer);
        if let Some(planned) = planned {
            node.group = Some(planned.group);
            node.background_tasks
                .get_mut()
                .expect("node background task mutex poisoned")
                .extend(planned.relays);
        }
        node.pair_launch = Some(launch);
        Ok(node)
    }

    /// Spawns one process.
    fn spawn_process(
        name: &str,
        datadir: &std::path::Path,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
        port_leases: Vec<PortLease>,
        p2p: P2pIdentity,
    ) -> Result<Self> {
        Self::spawn_or_hold(name, datadir, cfg, env, port_leases, p2p, false)
    }

    /// Spawns one process, or, `held_back`, prepares it stopped, to start at
    /// [`Self::start_again`].
    fn spawn_or_hold(
        name: &str,
        datadir: &std::path::Path,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
        mut port_leases: Vec<PortLease>,
        p2p: P2pIdentity,
        held_back: bool,
    ) -> Result<Self> {
        let (log_path, log_tempdir) = test_log_destination(&format!("eez-node-{name}"))?;
        let f = std::fs::File::create(&log_path).context("create log file")?;
        let f2 = f.try_clone().context("clone log file")?;
        let (stdout, stderr) = (Stdio::from(f), Stdio::from(f2));
        let authrpc_lease = PortLease::tcp();
        let http_lease = PortLease::tcp();
        let ws_lease = PortLease::tcp();
        let P2pIdentity {
            key: p2p_key,
            key_args,
            port: p2p_lease,
        } = p2p;
        let discv5_lease = PortLease::udp();
        let l1_http_lease = PortLease::http_pair();
        let l1_auth_lease = PortLease::tcp();
        // Embedded L1 uses this numeric port for RLPx TCP and discovery UDP.
        let l1_p2p_lease = PortLease::tcp_udp();
        let l1_discv5_lease = PortLease::udp();
        let l1_xchain_lease = PortLease::tcp();
        let l2_xchain_lease = PortLease::tcp();
        let authrpc_port = authrpc_lease.port();
        let http_port = http_lease.port();
        let ws_port = ws_lease.port();
        let p2p_port = p2p_lease.port();
        let discv5_port = discv5_lease.port();
        let l1_http_port = l1_http_lease.port();
        let l1_auth_port = l1_auth_lease.port();
        let l1_p2p_port = l1_p2p_lease.port();
        let l1_discv5_port = l1_discv5_lease.port();
        let l1_xchain_port = l1_xchain_lease.port();
        let l2_xchain_port = l2_xchain_lease.port();
        port_leases.extend([
            authrpc_lease,
            http_lease,
            ws_lease,
            p2p_lease,
            discv5_lease,
            l1_http_lease,
            l1_auth_lease,
            l1_p2p_lease,
            l1_discv5_lease,
            l1_xchain_lease,
            l2_xchain_lease,
        ]);
        let l1_datadir = datadir.join("embedded-l1");
        let env_genesis = env
            .iter()
            .find(|(k, _)| *k == TEST_L2_GENESIS_ENV)
            .map(|(_, v)| v.as_str())
            .filter(|v| !v.is_empty())
            .map(std::ffi::OsString::from);
        let chain_arg: std::ffi::OsString = cfg
            .genesis_path
            .map(|p| p.as_os_str().to_owned())
            .or(env_genesis)
            .unwrap_or_else(|| std::ffi::OsString::from("dev"));
        let mut cmd = Command::new(cfg.binary.path()?);
        let signal_filter = std::env::var("EEZ_TEST_LOG").unwrap_or_else(|_| {
            "warn,eez_node=info,eez_l1=info,eez_composer=info,eez_deriver=info,eez_driver=info,eez_prover_client=info,eez_compose_rpc=info,eez_sequencer=info,eez_conductor=info".to_string()
        });
        // Each role binary loads dotenv files from its working directory. Running from
        // the datadir prevents repository settings from changing the explicit
        // test configuration or redirecting L1 traffic to a developer endpoint.
        cmd.current_dir(datadir)
            .args(["node", "--chain"])
            .arg(&chain_arg)
            .arg("--datadir")
            .arg(datadir)
            .stdout(stdout)
            .args([
                "--log.stdout.format",
                "json",
                "--log.stdout.filter",
                &signal_filter,
                "--log.file.max-files",
                "0",
                "--http",
                "--http.addr",
                "127.0.0.1",
                "--http.port",
                &http_port.to_string(),
                "--ws.port",
                &ws_port.to_string(),
                "--authrpc.port",
                &authrpc_port.to_string(),
                "--port",
                &p2p_port.to_string(),
                "--ipcdisable",
            ])
            .stderr(stderr)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("HOME", std::env::var("HOME").unwrap_or_default())
            .env("NO_COLOR", "1")
            .env(
                "RUSTUP_HOME",
                std::env::var("RUSTUP_HOME").unwrap_or_default(),
            )
            .env(
                "CARGO_HOME",
                std::env::var("CARGO_HOME").unwrap_or_default(),
            );
        if cfg.discovery {
            // discv4 would bind its default UDP port on every node, so only discv5 runs, on
            // a leased port. `--addr` and `--disable-nat` keep 127.0.0.1 in the ENR for
            // peers to dial, and 1 s bootstrap lookups find them within seconds.
            cmd.args([
                "--addr",
                "127.0.0.1",
                "--disable-discv4-discovery",
                "--disable-dns-discovery",
                "--disable-nat",
                "--discovery.v5.port",
                &discv5_port.to_string(),
                "--discovery.v5.bootstrap.lookup-interval",
                "1",
            ]);
        } else {
            cmd.arg("--disable-discovery");
        }
        cmd.args(key_args).args(&cfg.extra_args);
        // A sequencer of a pair hosts no embedded L1 and no fronts.
        if !matches!(cfg.binary, NodeBinary::Sequencer) {
            cmd.env("EEZ_L1_HTTP_PORT", l1_http_port.to_string())
                .env("EEZ_L1_AUTH_PORT", l1_auth_port.to_string())
                .env("EEZ_L1_P2P_PORT", l1_p2p_port.to_string())
                .env("EEZ_L1_DISCV5_PORT", l1_discv5_port.to_string())
                .env("EEZ_L1_XCHAIN_PORT", l1_xchain_port.to_string())
                .env("EEZ_L2_XCHAIN_PORT", l2_xchain_port.to_string())
                .env("EEZ_L1_DATADIR", &l1_datadir)
                // May be overridden below when a test uses another L2 upstream.
                .env("EEZ_L2_RPC_URL", format!("http://127.0.0.1:{http_port}"));
        }
        for (k, v) in env {
            if *k == TEST_L2_GENESIS_ENV {
                continue; // test-only marker (consumed as --chain above)
            }
            cmd.env(*k, v);
        }
        // The env may name the front's port itself.
        let l1_xchain_port = env
            .iter()
            .find(|(name, _)| *name == "EEZ_L1_XCHAIN_PORT")
            .and_then(|(_, port)| port.parse().ok())
            .unwrap_or(l1_xchain_port);
        // Keep every selected port bound until the child command is complete.
        // The subprocess bind itself cannot be atomic, but this leaves only the
        // unavoidable drop/spawn boundary exposed to another process.
        drop(port_leases);
        let relaunch = Relaunch::of(&cmd);
        // A held-back process's stand-in exits at once; `start_again` starts
        // the process itself.
        let mut child = if held_back {
            Command::new("true").spawn()
        } else {
            cmd.spawn()
        }
        .context("spawn eez node role")?;
        if held_back {
            child
                .wait()
                .context("wait for a held-back process's stand-in")?;
        }
        Ok(Self {
            child: Mutex::new(child),
            background_tasks: Mutex::new(Vec::new()),
            name: name.to_string(),
            log_path,
            _keep_alive: log_tempdir.into_iter().collect(),
            owned_datadir: None,
            http_port,
            ws_port,
            p2p_port,
            discv5_port,
            p2p_key,
            l1_xchain_port,
            members: Vec::new(),
            group: None,
            composers: Vec::new(),
            relaunch,
            stopped: AtomicBool::new(held_back),
            pair_composer: None,
            pair_launch: None,
        })
    }

    pub async fn start(
        name: &str,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
    ) -> Result<Self> {
        Self::start_owned(name, cfg, env, signals::SEQUENCER_TICKET_ANSWERED).await
    }

    /// [`Self::start`] while L1 mines no blocks. The sequencer builds the
    /// blocks that catch it up at boot itself and asks its composer for a block
    /// only once L1 mines again: the pair is ready once its composer has joined.
    pub async fn start_while_l1_stopped(
        name: &str,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
    ) -> Result<Self> {
        Self::start_owned(name, cfg, env, signals::SEQUENCER_COMPOSER_JOINED).await
    }

    /// Starts the node on a datadir of its own, kept if the test fails, and
    /// waits for `ready` as [`Self::start_ready_on`] does.
    async fn start_owned(
        name: &str,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
        ready: &str,
    ) -> Result<Self> {
        let mut datadir = FailureDatadir::new(&format!("eez-node-{name}"))?;
        let mut handle = Self::start_ready_on(name, datadir.path(), cfg, env, ready).await?;
        datadir.fixture_ready();
        handle.owned_datadir = Some(datadir);
        Ok(handle)
    }

    pub async fn start_with_datadir(
        name: &str,
        datadir: &std::path::Path,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
    ) -> Result<Self> {
        Self::start_ready_on(name, datadir, cfg, env, signals::SEQUENCER_TICKET_ANSWERED).await
    }

    /// [`Self::start_with_datadir`] for a restart while L1 mines no blocks.
    /// The restarted sequencer builds the blocks that catch it up itself and
    /// gives tickets only for the L1 heads already mined, so its composer may
    /// be asked for no block: the pair is ready once its composer has joined.
    pub async fn restart_while_l1_stopped(
        name: &str,
        datadir: &std::path::Path,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
    ) -> Result<Self> {
        Self::start_ready_on(name, datadir, cfg, env, signals::SEQUENCER_COMPOSER_JOINED).await
    }

    /// Starts the node on `datadir` and waits until each process serves its
    /// RPC and, in pair topology, the sequencer has logged `ready`.
    async fn start_ready_on(
        name: &str,
        datadir: &std::path::Path,
        cfg: &NodeConfig<'_>,
        env: &[(&'static str, String)],
        ready: &str,
    ) -> Result<Self> {
        let handle = Self::spawn_with(name, datadir, cfg, env).await?;
        for process in handle.processes().filter(|process| !process.is_stopped()) {
            process
                .wait_for_rpc(&process.own_rpc_url(), Duration::from_mins(3), "L2 RPC")
                .await?;
        }
        handle
            .wait_for_pair_signal(ready, PAIR_READY_TIMEOUT)
            .await?;
        Ok(handle)
    }

    /// This handle's processes: itself, the other members of its group of
    /// sequencers, then its composer processes in pair topology.
    fn processes(&self) -> impl Iterator<Item = &Self> {
        self.sequencers().chain(&self.composers)
    }

    /// This handle's processes, each with its place in a [`SignalCursor`]:
    /// the sequencers from 0, the composers from [`MAX_SEQUENCERS`].
    fn slotted(&self) -> impl Iterator<Item = (usize, &Self)> {
        self.sequencers().enumerate().chain(
            self.composers
                .iter()
                .enumerate()
                .map(|(index, composer)| (MAX_SEQUENCERS + index, composer)),
        )
    }

    /// The sequencer processes of this node: itself, then, for a group of
    /// sequencers, the other members in member order. Member `i` from 0 has
    /// the member ID `i + 1`.
    pub fn sequencers(&self) -> impl Iterator<Item = &Self> {
        std::iter::once(self).chain(&self.members)
    }

    /// The first of this handle's processes that exited, or whose L1 feed
    /// stopped, as a failure report.
    fn death(&self) -> Option<String> {
        self.processes().find_map(|process| {
            if let Some(failure) = process.l1_feed_failure() {
                return Some(format!(
                    "{}: the feed of its embedded L1 stopped: {failure}",
                    process.name
                ));
            }
            if process.stopped.load(Ordering::Relaxed) {
                return None;
            }
            let status = process.own_exit_status()?;
            Some(format!(
                "{} exited unexpectedly with {status}; log:\n{}",
                process.name,
                process.log_tail(80),
            ))
        })
    }

    /// Why the feed of this composer process's embedded L1 stopped, if it
    /// has one and it stopped.
    fn l1_feed_failure(&self) -> Option<String> {
        let failure = self.pair_composer.as_ref()?.l1_feed_failure.as_ref()?;
        failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// In pair topology, waits until the sequencer serves its composers: its
    /// log holds an answer it took to a ticket.
    /// It counts the whole log, so it is used right after a fresh start. Ok
    /// at once for a single process.
    ///
    /// # Errors
    ///
    /// A process exits, or no answer is taken within `timeout`.
    pub async fn wait_for_pair_ready(&self, timeout: Duration) -> Result<()> {
        self.wait_for_pair_signal(signals::SEQUENCER_TICKET_ANSWERED, timeout)
            .await
    }

    /// In pair topology, waits until the sequencer's log holds `signal`, or
    /// the log of any member of a group of sequencers, counting the whole log,
    /// as right after a fresh start. Ok at once for a single process.
    async fn wait_for_pair_signal(&self, signal: &str, timeout: Duration) -> Result<()> {
        if self.composers.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        while start.elapsed() < timeout {
            if let Some(status) = self.death() {
                bail!("{status}");
            }
            for sequencer in self.sequencers() {
                if sequencer.own_count_signals(&[signal])? > 0 {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        bail!(
            "{}: within {timeout:?} the sequencer logged no {signal}; sequencer log:\n{}",
            self.name,
            self.log_tail(40),
        )
    }

    /// In pair topology, waits until each composer process that is not
    /// stopped converges on the sequencer
    /// ([`Self::wait_for_composer_convergence`]). Ok at once for a single
    /// process.
    async fn wait_for_pair_convergence(&self, timeout: Duration) -> Result<()> {
        let start = Instant::now();
        for composer in &self.composers {
            if composer.stopped.load(Ordering::Relaxed) {
                continue;
            }
            let left = timeout.saturating_sub(start.elapsed());
            self.wait_for_composer_convergence(composer, left).await?;
        }
        Ok(())
    }

    /// Waits until `composer`'s chain holds the sequencer's head while that
    /// block is still above the composer's own safe block: only the
    /// sequencer's stream delivers such a block, L1 derivation never does.
    /// Takes the sequencer's new head whenever its chain moves off the one
    /// awaited or the composer's safe block reaches it. In a group of
    /// sequencers, the sequencer is the first member that is not stopped.
    async fn wait_for_composer_convergence(
        &self,
        composer: &Self,
        timeout: Duration,
    ) -> Result<()> {
        let sequencer_rpc = self
            .sequencers()
            .find(|sequencer| !sequencer.stopped.load(Ordering::Relaxed))
            .unwrap_or(self)
            .own_rpc_url();
        let composer_rpc = composer.own_rpc_url();
        let start = Instant::now();
        let mut head: Option<BlockNumHash> = None;
        let mut composer_at_head = None;
        while start.elapsed() < timeout {
            if let Some(status) = self.death() {
                bail!("{status}");
            }
            // The sequencer's chain moved off `head` (a reorg or a rewind): take its new head.
            if let Some(awaited) = head
                && l2_block_by_number(&sequencer_rpc, awaited.number)
                    .await
                    .ok()
                    .flatten()
                    != Some(awaited)
            {
                head = None;
            }
            if head.is_none() {
                head = l2_block_by_tag(&sequencer_rpc, BlockNumberOrTag::Latest)
                    .await
                    .ok()
                    .flatten();
            }
            if let Some(awaited) = head {
                composer_at_head = l2_block_by_number(&composer_rpc, awaited.number)
                    .await
                    .ok()
                    .flatten();
                if composer_at_head == Some(awaited) {
                    // Read after the match. Safe falls only when an L1 reorg
                    // retreats it, so a safe block still below the head was
                    // below it at the match too, unless such a retreat came in
                    // between.
                    let safe = l2_block_by_tag(&composer_rpc, BlockNumberOrTag::Safe)
                        .await?
                        .map_or(0, |block| block.number);
                    if safe < awaited.number {
                        return Ok(());
                    }
                    head = None;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        bail!(
            "{}: within {timeout:?} the composer never held the sequencer's head above its own safe block; last awaited {head:?}, at that height it has {composer_at_head:?}",
            composer.name,
        )
    }

    /// In pair topology, asserts that the composers converge on the
    /// sequencer's head within [`PAIR_CONVERGENCE_TIMEOUT`]. Called at the end
    /// of every test that starts a composer node; a no-op for one process.
    pub async fn assert_pair_converged(&self) {
        if let Err(err) = self
            .wait_for_pair_convergence(PAIR_CONVERGENCE_TIMEOUT)
            .await
        {
            panic!("pair did not converge: {err:#}");
        }
    }

    /// The L2 RPC that takes this node's plain L2 transactions: in pair
    /// topology the first composer's, whose pool the blocks are built from,
    /// and whose reads lag the sequencer by the time it takes to adopt a head.
    pub fn l2_rpc_url(&self) -> String {
        self.first_process().own_rpc_url()
    }

    /// The sequencer's L2 RPC. The same as [`Self::l2_rpc_url`] for one
    /// process.
    pub fn sequencer_rpc_url(&self) -> String {
        self.own_rpc_url()
    }

    /// The URL of this node's L1 cross-chain front: its first composer's in
    /// pair topology.
    pub fn l1_xchain_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.first_process().l1_xchain_port)
    }

    /// The process that composes this node's blocks: its first composer in
    /// pair topology, itself otherwise.
    fn first_process(&self) -> &Self {
        self.composers.first().unwrap_or(self)
    }

    /// In pair topology, this node's composer processes, in the order they
    /// started: the first one, then those [`Self::start_another_composer`]
    /// added. Each is a handle of its own process, so its RPC, fronts, logs
    /// and lifecycle are its own.
    pub fn composers(&self) -> &[Self] {
        &self.composers
    }

    /// Composer `index` of this pair, from 0.
    ///
    /// # Errors
    ///
    /// The node has no such composer.
    pub fn composer(&self, index: usize) -> Result<&Self> {
        self.composers
            .get(index)
            .with_context(|| format!("{} has no composer {index}", self.name))
    }

    /// This process's enode on loopback.
    pub fn enode(&self) -> String {
        enode(&self.p2p_key, self.p2p_port, self.discv5_port)
    }

    /// The flags that make another process a devp2p peer of every process of
    /// this node, as a follower of it is, so pure L2 txs reach its pool and
    /// its own reach theirs.
    pub fn peer_args(&self) -> Vec<String> {
        trusted_peers(&self.processes().map(Self::enode).collect::<Vec<_>>())
    }

    /// A composer process's name in its sequencer's logs; `None` for any
    /// other process.
    pub fn compose_name(&self) -> Option<&str> {
        self.pair_composer.as_ref().map(|pair| pair.name.as_str())
    }

    /// The beneficiary of the blocks a composer process builds; `None` for any
    /// other process.
    pub fn fee_recipient(&self) -> Option<Address> {
        self.pair_composer.as_ref().map(|pair| pair.fee_recipient)
    }

    /// Which of this pair's composers built block `number` of the
    /// sequencer's chain, told by its beneficiary; `None` when it is no
    /// composer's fee recipient, as for the blocks the sequencer builds
    /// itself.
    ///
    /// # Errors
    ///
    /// The sequencer has no such block, or the read fails.
    pub async fn composer_that_built(&self, number: u64) -> Result<Option<usize>> {
        let block = ProviderBuilder::new()
            .connect_http(self.own_rpc_url().parse()?)
            .get_block_by_number(number.into())
            .await?
            .with_context(|| format!("{} has no block {number}", self.name))?;
        Ok(self
            .composers
            .iter()
            .position(|composer| composer.fee_recipient() == Some(block.header.beneficiary)))
    }

    /// In pair topology, starts another composer process that follows this
    /// node's sequencer the way the first one does
    /// ([`PairLaunch::spawn_composer`]): through a link of its own, from its
    /// own datadir under the node's, with its own ports, embedded L1, fee
    /// recipient ([`pair_composer_fee_recipient`]) and name. When the node's
    /// L1 is the first composer's embedded L1, the new composer's embedded L1
    /// copies its blocks. Returns its index among [`Self::composers`] once its
    /// L2 RPC answers.
    ///
    /// # Errors
    ///
    /// There is no pair, it has [`MAX_PAIR_COMPOSERS`] composers already, or
    /// the process cannot be started or its RPC does not answer.
    pub async fn start_another_composer(&mut self) -> Result<usize> {
        let launch = self
            .pair_launch
            .as_ref()
            .with_context(|| format!("{} is not a pair", self.name))?;
        let index = self.composers.len();
        if index >= MAX_PAIR_COMPOSERS {
            bail!("{} runs {index} composers already", self.name);
        }
        let composer = launch.spawn_composer(index, Vec::new()).await?;
        composer
            .wait_for_rpc(&composer.own_rpc_url(), Duration::from_mins(3), "L2 RPC")
            .await?;
        self.composers.push(composer);
        Ok(index)
    }

    /// Waits until composer `index` built a block for one of the sequencer's
    /// tickets after `cursor`, a cursor of this node: the sequencer serves it.
    /// Returns its record of that block.
    ///
    /// # Errors
    ///
    /// The node has no such composer, a process exits, or no such block is
    /// built within `timeout`.
    pub async fn wait_for_composer_served(
        &self,
        index: usize,
        cursor: SignalCursor,
        timeout: Duration,
    ) -> Result<NodeSignal> {
        let composer = self.composer(index)?;
        wait_for(timeout, || async {
            if let Some(death) = self.death() {
                bail!("{death}");
            }
            Ok(self
                .composer_signals_since(index, cursor)?
                .into_iter()
                .find(|signal| signal.name == signals::COMPOSER_BLOCK_BUILT))
        })
        .await
        .with_context(|| format!("{} built no block for a ticket", composer.name))
    }

    /// The structured records member `index` of this node's group of
    /// sequencers emitted after `cursor`, a cursor of this node, in order.
    ///
    /// # Errors
    ///
    /// The node has no such member, or its log cannot be read.
    pub fn member_signals_since(
        &self,
        index: usize,
        cursor: SignalCursor,
    ) -> Result<Vec<NodeSignal>> {
        let member = self.member(index)?;
        let contents = std::fs::read_to_string(&member.log_path)
            .with_context(|| format!("read signal stream {}", member.log_path.display()))?;
        Ok(contents
            .lines()
            .skip(cursor.lines[index])
            .filter_map(signals::parse)
            .collect())
    }

    /// The structured records composer `index` emitted after `cursor`, a
    /// cursor of this node, in order.
    ///
    /// # Errors
    ///
    /// The node has no such composer, or its log cannot be read.
    pub fn composer_signals_since(
        &self,
        index: usize,
        cursor: SignalCursor,
    ) -> Result<Vec<NodeSignal>> {
        let composer = self.composer(index)?;
        let contents = std::fs::read_to_string(&composer.log_path)
            .with_context(|| format!("read signal stream {}", composer.log_path.display()))?;
        Ok(contents
            .lines()
            .skip(cursor.lines[MAX_SEQUENCERS + index])
            .filter_map(signals::parse)
            .collect())
    }

    /// Waits until this process's reth has saved block `number`, or a later
    /// one, to disk. reth saves canonical blocks in the background, so a block
    /// its RPC already serves can still be lost to a kill. Only a save made
    /// after the call is seen, so the node must still be producing blocks. The
    /// node must run with `--ws --ws.api reth`.
    ///
    /// # Errors
    ///
    /// The subscription fails, or no such block is saved within `timeout`.
    pub async fn wait_for_persisted(&self, number: u64, timeout: Duration) -> Result<()> {
        use jsonrpsee::core::client::SubscriptionClientT as _;

        let url = format!("ws://127.0.0.1:{}", self.ws_port);
        let client = jsonrpsee::ws_client::WsClientBuilder::default()
            .build(&url)
            .await
            .with_context(|| format!("{}: connect {url}", self.name))?;
        let mut saved = client
            .subscribe::<alloy_eips::BlockNumHash, _>(
                "reth_subscribePersistedBlock",
                jsonrpsee::rpc_params![],
                "reth_unsubscribePersistedBlock",
            )
            .await
            .with_context(|| format!("{}: reth_subscribePersistedBlock", self.name))?;
        let reached = async {
            while let Some(block) = saved.next().await {
                if block.context("persisted block notification")?.number >= number {
                    return Ok(());
                }
            }
            bail!("{}: the persisted-block subscription ended", self.name)
        };
        tokio::time::timeout(timeout, reached).await.map_err(|_| {
            anyhow!(
                "{}: block {number} was not saved to disk within {timeout:?}",
                self.name
            )
        })?
    }

    fn own_rpc_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.http_port)
    }

    /// Waits for RPC readiness while surfacing early process exits and logs.
    pub async fn wait_for_rpc(&self, rpc_url: &str, timeout: Duration, label: &str) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
        let start = Instant::now();
        while start.elapsed() < timeout {
            let probe = tokio::time::timeout(Duration::from_secs(1), provider.get_block_number());
            if matches!(probe.await, Ok(Ok(_))) {
                return Ok(());
            }
            if let Some(death) = self.death() {
                bail!("{death} (before {label} at {rpc_url} became ready)");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        bail!(
            "{} {label} at {rpc_url} did not become ready within {timeout:?}; log:\n{}",
            self.name,
            self.log_tail(80),
        )
    }

    /// Suspends this process without closing its sockets, as a hung process
    /// would be. A composer whose embedded L1 a feed fills ([`Self::stop`])
    /// can be paused for at most about 10 s: the feed's call to it times out
    /// after 10 s, and the feed ends.
    ///
    /// # Errors
    ///
    /// The signal fails.
    #[cfg(unix)]
    pub fn pause(&self) -> Result<()> {
        send_signal(&self.child, "-STOP", &self.name)
    }

    /// Resumes this process after [`Self::pause`].
    ///
    /// # Errors
    ///
    /// The signal fails.
    #[cfg(unix)]
    pub fn resume(&self) -> Result<()> {
        send_signal(&self.child, "-CONT", &self.name)
    }

    /// Stops this process as `how` says and waits for it to exit; its exit
    /// is no death.
    ///
    /// The sequencer can be stopped and started again alone. So can a
    /// composer, unless the node's L1 is its first composer's embedded L1
    /// and a second composer runs: then a feed fills each other composer's
    /// embedded L1 from the first one's, and a feed ends at its first failed
    /// call, is never started again, and is reported as a death of its
    /// composer even while that composer is stopped. Stopping the first
    /// composer there ends every feed, and stops the node's L1; stopping
    /// another one ends its own feed.
    ///
    /// # Errors
    ///
    /// The signal fails, or the process does not exit within a minute.
    #[cfg(unix)]
    pub async fn stop(&self, how: Stop) -> Result<()> {
        self.stopped.store(true, Ordering::Relaxed);
        match how {
            Stop::Kill => self
                .child
                .lock()
                .map_err(|_| anyhow!("{} child mutex poisoned", self.name))?
                .kill()
                .with_context(|| format!("kill {}", self.name))?,
            Stop::Term => send_signal(&self.child, "-TERM", &self.name)?,
        }
        let start = Instant::now();
        while self.own_exit_status().is_none() {
            if start.elapsed() > STOP_TIMEOUT {
                bail!(
                    "{} did not exit within {STOP_TIMEOUT:?} of {how:?}",
                    self.name
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    /// Starts this process again, stopped by [`Self::stop`], or for the first
    /// time when it was held back ([`NodeConfig::held_back`]), on its
    /// datadir, ports and environment. Its output continues in the same log, so signal
    /// cursors stay valid: wait for what the new process logs from a cursor
    /// taken before the call, since a wait that counts the whole log, as
    /// [`Self::wait_for_pair_ready`] does, also counts the earlier launch's.
    /// The feed of a composer's embedded L1 ([`Self::stop`]) is not started
    /// again.
    ///
    /// # Errors
    ///
    /// The process still runs, or it cannot be started.
    pub fn start_again(&self) -> Result<()> {
        let mut child = self
            .child
            .lock()
            .map_err(|_| anyhow!("{} child mutex poisoned", self.name))?;
        if child.try_wait()?.is_none() {
            bail!("{} still runs", self.name);
        }
        *child = self.relaunch.spawn(&self.log_path)?;
        self.stopped.store(false, Ordering::Relaxed);
        Ok(())
    }

    /// Whether this process was stopped by [`Self::stop`] and not started
    /// again.
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }

    /// Member `index` of this node's group of sequencers, from 0, whose
    /// member ID is `index + 1`: this process for 0.
    ///
    /// # Errors
    ///
    /// The node has no such member.
    pub fn member(&self, index: usize) -> Result<&Self> {
        self.sequencers()
            .nth(index)
            .with_context(|| format!("{} has no member {}", self.name, index + 1))
    }

    fn group(&self) -> Result<&group::Group> {
        self.group
            .as_ref()
            .with_context(|| format!("{} runs no group of sequencers", self.name))
    }

    /// An authenticated request to member `index`'s conductor listener.
    async fn conductor(
        &self,
        index: usize,
        method: reqwest::Method,
        path: &str,
    ) -> Result<reqwest::Response> {
        let rpc = self
            .sequencers()
            .find(|member| !member.is_stopped())
            .unwrap_or(self)
            .own_rpc_url();
        self.group()?.request(index, method, path, &rpc).await
    }

    /// Member `index`'s `/status`: its Raft `metrics`, whether it is `ready`
    /// and `quarantined`, and the committed `state` it applied.
    ///
    /// # Errors
    ///
    /// The node runs no group, or the member does not answer.
    pub async fn member_status(&self, index: usize) -> Result<serde_json::Value> {
        let response = self
            .conductor(index, reqwest::Method::GET, "/status")
            .await?;
        let status = response.status();
        ensure!(
            status.is_success(),
            "/status of member {}: {status}",
            index + 1
        );
        Ok(response.json().await?)
    }

    /// The member that answers `/ready` now, the activated leader that
    /// confirms quorum, if any.
    async fn ready_member(&self) -> Option<usize> {
        for (index, member) in self.sequencers().enumerate() {
            if member.is_stopped() {
                continue;
            }
            let ready = self
                .conductor(index, reqwest::Method::GET, "/ready")
                .await
                .is_ok_and(|response| response.status().is_success());
            if ready {
                return Some(index);
            }
        }
        None
    }

    /// Waits until a member of this node's group of sequencers leads, ready
    /// and with quorum (`/ready`), and returns its index.
    ///
    /// # Errors
    ///
    /// A process exits, or no member leads within `timeout`.
    pub async fn wait_for_leader(&self, timeout: Duration) -> Result<usize> {
        wait_for(timeout, || async {
            if let Some(death) = self.death() {
                bail!("{death}");
            }
            Ok(self.ready_member().await)
        })
        .await
        .with_context(|| format!("{}: no member of the group leads", self.name))
    }

    /// Asks member `from` to hand its leadership to member `to`
    /// (`/admin/transfer`).
    ///
    /// # Errors
    ///
    /// The member refuses, or does not answer.
    pub async fn transfer_leadership(&self, from: usize, to: usize) -> Result<()> {
        let path = format!("/admin/transfer/{}", to + 1);
        let response = self.conductor(from, reqwest::Method::POST, &path).await?;
        let status = response.status();
        ensure!(
            status == reqwest::StatusCode::ACCEPTED,
            "member {} refused to hand its leadership to member {}: {status} {}",
            from + 1,
            to + 1,
            response.text().await.unwrap_or_default()
        );
        Ok(())
    }

    /// Cuts member `index`'s Raft traffic to and from its peers, both ways,
    /// as a partition of the conductor network would, or restores it. Its L1,
    /// L2 and compose connections stay up. The cut names the member's current
    /// process.
    ///
    /// # Errors
    ///
    /// The node runs no group, or has no such member.
    pub fn set_raft_cut(&self, index: usize, cut: bool) -> Result<()> {
        let pid = self
            .member(index)?
            .child
            .lock()
            .map_err(|_| anyhow!("member {} child mutex poisoned", index + 1))?
            .id();
        self.group()?.set_cut(index, cut.then_some(pid));
        Ok(())
    }

    /// Delays every Raft message a member receives by `delay`, from the next
    /// byte the relays read, and none of its replies; zero relays at once. A
    /// cut drops what the relays still hold.
    ///
    /// # Errors
    ///
    /// The node runs no group.
    pub fn set_raft_delay(&self, delay: Duration) -> Result<()> {
        self.group()?.set_delay(delay);
        Ok(())
    }

    /// Waits until every member of this node's group of sequencers that is
    /// not stopped, each composer process that is not stopped and every one
    /// of `followers` return the same block at every height up to the
    /// committed head that the leader's `/status` names, no member but the
    /// leader holds a block above that head, and each follower has reached
    /// the leader's safe block. Returns the height of that committed head.
    ///
    /// # Errors
    ///
    /// A process exits, or they do not agree within `timeout`; the error
    /// names the last difference seen.
    pub async fn wait_for_agreement(&self, followers: &[&Self], timeout: Duration) -> Result<u64> {
        let deadline = Instant::now() + timeout;
        let mut last_error = None;
        loop {
            if let Some(death) = self
                .death()
                .or_else(|| followers.iter().find_map(|follower| follower.death()))
            {
                bail!("{death}");
            }
            // A check a process does not answer ends at the deadline.
            let remaining = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining, self.agree_once(followers)).await {
                Ok(Ok(number)) => return Ok(number),
                Ok(Err(error)) => last_error = Some(error),
                Err(_) => {}
            }
            if Instant::now() >= deadline {
                let error = last_error.unwrap_or_else(|| anyhow!("a process did not answer"));
                return Err(error.context(format!(
                    "{}: the group, its composers and followers did not agree within {timeout:?}",
                    self.name
                )));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// One check of [`Self::wait_for_agreement`].
    async fn agree_once(&self, followers: &[&Self]) -> Result<u64> {
        let leader = self.ready_member().await.context("no member leads")?;
        // Read before the committed head, so a standby's head that a later
        // write passed is not taken for one above it.
        let mut standbys = Vec::new();
        for (index, member) in self.sequencers().enumerate() {
            if index != leader && !member.is_stopped() {
                let latest = l2_block_by_tag(&member.own_rpc_url(), BlockNumberOrTag::Latest)
                    .await?
                    .context("a member serves no latest block")?;
                standbys.push((member, latest));
            }
        }
        let status = self.member_status(leader).await?;
        let head = &status["state"]["head"];
        let number = head["number"]
            .as_u64()
            .context("the log names no committed head")?;
        let hash: B256 = head["hash"]
            .as_str()
            .context("the committed head has no hash")?
            .parse()?;
        for (member, latest) in standbys {
            ensure!(
                latest.number <= number,
                "{} holds block {} ({}) above the committed head {number} ({hash})",
                member.name,
                latest.number,
                latest.hash
            );
        }
        let leader_rpc = self.member(leader)?.own_rpc_url();
        let safe = l2_block_by_tag(&leader_rpc, BlockNumberOrTag::Safe)
            .await?
            .map_or(0, |block| block.number);
        let mut chains = Vec::new();
        for process in self.processes().filter(|process| !process.is_stopped()) {
            let blocks = group::canonical_blocks(&process.own_rpc_url(), number).await?;
            let at_head = blocks.get(number as usize).map(|block| block.hash);
            ensure!(
                at_head == Some(hash),
                "{} has {at_head:?} at the committed height {number}, where the log names {hash}",
                process.name
            );
            chains.push((process.name.as_str(), blocks));
        }
        for follower in followers {
            let rpc = follower.own_rpc_url();
            let latest = l2_block_by_tag(&rpc, BlockNumberOrTag::Latest)
                .await?
                .map_or(0, |block| block.number);
            ensure!(
                latest >= safe,
                "{} is at block {latest}, below the leader's safe block {safe}",
                follower.name
            );
            let blocks = group::canonical_blocks(&rpc, latest.min(number)).await?;
            chains.push((follower.name.as_str(), blocks));
        }
        let (first, rest) = chains.split_first().context("no process runs")?;
        for chain in rest {
            if let Some(difference) =
                group::first_difference((first.0, &first.1), (chain.0, &chain.1))
            {
                bail!("{difference}");
            }
        }
        Ok(number)
    }

    /// Opens or cuts this composer process's link to its sequencer. Cutting
    /// closes the connections it carries and refuses new ones, as a network
    /// partition would; both processes run on.
    ///
    /// # Errors
    ///
    /// This is not a composer process of a pair.
    pub fn set_link_open(&self, open: bool) -> Result<()> {
        self.link()?.open.send_replace(open);
        Ok(())
    }

    /// Holds back what this composer process sends to its sequencer by
    /// `delay` on its link, from now on; zero passes it at once again. Its
    /// answers then arrive late while its connection stays up, as from a
    /// composer far away. Keep `delay` below the link's keepalive timeout (2 s),
    /// or the sequencer ends the connection.
    ///
    /// # Errors
    ///
    /// This is not a composer process of a pair.
    pub fn set_link_delay(&self, delay: Duration) -> Result<()> {
        self.link()?.delay.send_replace(delay);
        Ok(())
    }

    /// How long this composer process's link holds back what it sends
    /// ([`Self::set_link_delay`]).
    ///
    /// # Errors
    ///
    /// This is not a composer process of a pair.
    pub fn link_delay(&self) -> Result<Duration> {
        Ok(*self.link()?.delay.borrow())
    }

    /// This composer process's link to its sequencer.
    fn link(&self) -> Result<&ComposeLink> {
        self.pair_composer
            .as_ref()
            .map(|pair| &pair.link)
            .with_context(|| format!("{} is no composer of a pair", self.name))
    }

    /// Starts managed background traffic; the task is aborted with the node.
    pub fn run_tx_spammer(&self, from_key: &'static str) {
        let url = self.l2_rpc_url();
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(TX_SPAM_INTERVAL).await;
                let _ =
                    send_l2_value_transfer(&url, from_key, ANVIL_ADDR_3, U256::from(1u64)).await;
            }
        });
        self.background_tasks
            .lock()
            .expect("node background task mutex poisoned")
            .push(task);
    }

    // Convergence alone can pass without exercising the reorg path.
    pub async fn wait_for_reorg_seen(&self, timeout: Duration) -> Result<()> {
        wait_for(timeout, || async {
            Ok((self.count_signals(&[
                signals::L1_REORG_DETECTED,
                signals::DERIVER_REORG_RETREATED,
                signals::DERIVER_REORG_NOOP,
            ])? > 0)
                .then_some(()))
        })
        .await
        .with_context(|| format!("{} deriver missed the reorg", self.name))
    }

    /// Asserts that every process of this node is alive and logged no fatal
    /// signal or fatal-class failure.
    pub fn assert_no_process_death(&self) {
        if let Some(death) = self.death() {
            panic!("{death}");
        }
        for process in self.processes() {
            assert_eq!(
                process.own_count_signals(FATAL_SIGNALS).unwrap(),
                0,
                "{} emitted a panic, divergence, or fatal-lifecycle signal",
                process.name,
            );
            assert_eq!(
                process
                    .own_log_count_matching(&["Fatal", "UnexpectedStaticFile"])
                    .unwrap(),
                0,
                "{} logged a fatal-class failure",
                process.name,
            );
        }
    }

    pub fn assert_no_divergence_failure_logs(&self) {
        self.assert_no_process_death();
        for process in self.processes() {
            assert_eq!(
                process
                    .own_log_count_matching(&[
                        "engine rejected safe/finalized FCU",
                        "payload builder returned no payload",
                    ])
                    .unwrap(),
                0,
                "{} logged a fatal-class failure",
                process.name,
            );
        }
    }

    /// Report a terminal node failure that makes further test progress
    /// impossible. Long-running waits use this to surface the actual failure
    /// instead of eventually reporting an unrelated timeout.
    pub fn progress_failure(&self) -> Result<Option<String>> {
        if let Some(death) = self.death() {
            return Ok(Some(death));
        }

        let fatal_log_markers = [
            "engine rejected safe/finalized FCU",
            "payload builder returned no payload",
            "Fatal",
            "UnexpectedStaticFile",
        ];
        for process in self.processes() {
            if process.own_count_signals(FATAL_SIGNALS)? > 0 {
                return Ok(Some(format!(
                    "{} emitted a panic, divergence, or fatal-lifecycle signal:\n{}",
                    process.name,
                    last_lines(&process.log_path, 20, Some(FATAL_SIGNALS)),
                )));
            }
            if process.own_log_count_matching(&fatal_log_markers)? > 0 {
                return Ok(Some(format!(
                    "{} logged a fatal-class failure:\n{}",
                    process.name,
                    last_lines(&process.log_path, 20, Some(&fatal_log_markers)),
                )));
            }
        }

        Ok(None)
    }

    /// Lines of this node's logs, of every process in pair topology, that
    /// carry any of `patterns`.
    pub fn log_count_matching(&self, patterns: &[&str]) -> Result<usize> {
        self.processes()
            .map(|process| process.own_log_count_matching(patterns))
            .sum()
    }

    fn own_log_count_matching(&self, patterns: &[&str]) -> Result<usize> {
        let contents = std::fs::read_to_string(&self.log_path)
            .with_context(|| format!("read node log {}", self.log_path.display()))?;
        Ok(contents
            .lines()
            .filter(|line| json_line_matches(line, patterns))
            .count())
    }

    /// Decode the node's JSON tracing stream and count a stable signal field.
    /// Human messages may change without invalidating assertions.
    pub fn count_signal(&self, signal: &str) -> Result<usize> {
        self.count_signals(&[signal])
    }

    /// The `signals` this node emitted, each read in pair topology from the
    /// processes [`signals::read_from_sequencer_only`] names; in a group of
    /// sequencers, every member's count.
    pub fn count_signals(&self, signals: &[&str]) -> Result<usize> {
        let mut count = 0;
        for sequencer in self.sequencers() {
            count += sequencer.own_count_signals(signals)?;
        }
        let on_composers: Vec<&str> = signals
            .iter()
            .copied()
            .filter(|signal| !signals::read_from_sequencer_only(signal))
            .collect();
        for composer in &self.composers {
            count += composer.own_count_signals(&on_composers)?;
        }
        Ok(count)
    }

    fn own_count_signals(&self, signals: &[&str]) -> Result<usize> {
        let contents = std::fs::read_to_string(&self.log_path)
            .with_context(|| format!("read signal stream {}", self.log_path.display()))?;
        Ok(contents
            .lines()
            .filter_map(signals::parse)
            .filter(|signal| signals.contains(&signal.name.as_str()))
            .count())
    }

    /// The last `max` lines of each of this node's process logs that carry
    /// any of `patterns`.
    pub fn log_lines_matching(&self, patterns: &[&str], max: usize) -> String {
        self.processes()
            .map(|process| last_lines(&process.log_path, max, Some(patterns)))
            .collect::<Vec<_>>()
            .join("\n")
    }

    pub fn log_tail(&self, max: usize) -> String {
        last_lines(&self.log_path, max, None)
    }

    /// The exit status of the first of this node's processes that exited.
    pub fn exit_status(&self) -> Option<std::process::ExitStatus> {
        self.processes().find_map(Self::own_exit_status)
    }

    fn own_exit_status(&self) -> Option<std::process::ExitStatus> {
        self.child
            .lock()
            .expect("node child mutex poisoned")
            .try_wait()
            .ok()
            .flatten()
    }

    /// Cursor for a subsequent [`Self::signals_since`] query.
    pub fn signal_cursor(&self) -> Result<SignalCursor> {
        let mut cursor = SignalCursor::START;
        for (slot, process) in self.slotted() {
            let contents = std::fs::read_to_string(&process.log_path)
                .with_context(|| format!("read signal stream {}", process.log_path.display()))?;
            // Do not advance past a record whose write is still in progress.
            cursor.lines[slot] = contents.bytes().filter(|byte| *byte == b'\n').count();
        }
        Ok(cursor)
    }

    /// Structured records emitted after `cursor`, in time order, each read
    /// in pair topology from the processes
    /// [`signals::read_from_sequencer_only`] names. Signal values are exact
    /// tracing event names, while human-readable messages remain irrelevant.
    pub fn signals_since(&self, cursor: SignalCursor) -> Result<Vec<NodeSignal>> {
        let mut records = Vec::new();
        for (slot, process) in self.slotted() {
            let on_composer = slot >= MAX_SEQUENCERS;
            let contents = std::fs::read_to_string(&process.log_path)
                .with_context(|| format!("read signal stream {}", process.log_path.display()))?;
            records.extend(
                contents
                    .lines()
                    .skip(cursor.lines[slot])
                    .filter_map(signals::parse_timed)
                    .filter(|(_, signal)| {
                        !on_composer || !signals::read_from_sequencer_only(&signal.name)
                    }),
            );
        }
        // Stable: records of one process with one timestamp keep their order.
        records.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(records.into_iter().map(|(_, signal)| signal).collect())
    }
}

/// Where a node's logs stood: the line count of its process, of each other
/// member of its group of sequencers, and of each of its composer processes
/// in pair topology. A composer started after the cursor was taken counts
/// from the start of its log.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SignalCursor {
    lines: [usize; MAX_SEQUENCERS + MAX_PAIR_COMPOSERS],
}

impl SignalCursor {
    /// The start of every log.
    pub const START: Self = Self {
        lines: [0; MAX_SEQUENCERS + MAX_PAIR_COMPOSERS],
    };
}

fn last_lines(path: &std::path::Path, max: usize, patterns: Option<&[&str]>) -> String {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return format!("<unreadable log {}>", path.display());
    };
    let selected: Vec<&str> = contents
        .lines()
        .filter(|line| patterns.is_none_or(|patterns| json_line_matches(line, patterns)))
        .collect();
    let skip = selected.len().saturating_sub(max);
    selected[skip..].join("\n")
}

fn json_line_matches(line: &str, patterns: &[&str]) -> bool {
    serde_json::from_str::<serde_json::Value>(line).is_ok()
        && patterns.iter().any(|pattern| line.contains(pattern))
}

// These diagnostic filters inspect message fields inside JSON records. Test
// assertions use stable event names wherever the producer exposes one.
const SETTLEMENT_LOG_MARKERS: &[&str] = &[
    "remote prover attested the window",
    "dispatching bundle to builder",
    "eth_sendBundle response received",
    "bundle dropped",
    "compose",
    "postBatch",
    "postAndVerifyBatch",
    "InvalidProof",
    "prover",
    "attest",
    "revert",
    "ERROR",
    "WARN",
];

impl Drop for NodeHandle {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "\n== {} node log tail ==\n{}",
                self.name,
                self.log_tail(100)
            );
        }
        let tasks = self
            .background_tasks
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for task in tasks.drain(..) {
            task.abort();
        }
        let child = self
            .child
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = child.kill();
        let _ = child.wait();
    }
}

async fn l2_block_by_tag(rpc_url: &str, tag: BlockNumberOrTag) -> Result<Option<BlockNumHash>> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let block = provider.get_block_by_number(tag).await?;
    Ok(block.map(|b| BlockNumHash::new(b.header.number, b.header.hash)))
}

async fn l2_block_by_number(rpc_url: &str, number: u64) -> Result<Option<BlockNumHash>> {
    l2_block_by_tag(rpc_url, BlockNumberOrTag::Number(number)).await
}

async fn latest_block_snapshot(node: &NodeHandle) -> Result<Option<BlockNumHash>> {
    l2_block_by_tag(&node.l2_rpc_url(), BlockNumberOrTag::Latest).await
}

pub async fn wait_for_latest_height(
    node: &NodeHandle,
    min_height: u64,
    timeout: Duration,
) -> Result<BlockNumHash> {
    wait_for(timeout, || async {
        let latest = latest_block_snapshot(node).await?;
        Ok(latest.filter(|b| b.number >= min_height))
    })
    .await
}

/// Waits for nodes to agree at a safe height at or above `min_height`.
/// The lower bound prevents stale agreement from satisfying convergence.
pub async fn wait_for_safe_prefix_convergence(
    nodes: &[&NodeHandle],
    min_height: u64,
    timeout: Duration,
) -> Result<BlockNumHash> {
    wait_for_tag_prefix_convergence(nodes, BlockNumberOrTag::Safe, min_height, timeout).await
}

async fn wait_for_tag_prefix_convergence(
    nodes: &[&NodeHandle],
    tag: BlockNumberOrTag,
    min_height: u64,
    timeout: Duration,
) -> Result<BlockNumHash> {
    let result = wait_for(timeout, || async {
        let mut tag_blocks = Vec::with_capacity(nodes.len());
        for node in nodes {
            let Some(block) = l2_block_by_tag(&node.l2_rpc_url(), tag).await? else {
                return Ok(None);
            };
            tag_blocks.push(block);
        }

        let target = tag_blocks
            .iter()
            .map(|b| b.number)
            .min()
            .unwrap_or_default();
        if target < min_height {
            return Ok(None);
        }

        let mut blocks = Vec::with_capacity(nodes.len());
        for node in nodes {
            let Some(block) = l2_block_by_number(&node.l2_rpc_url(), target).await? else {
                return Ok(None);
            };
            blocks.push(block);
        }
        let first = blocks[0];
        Ok(blocks.iter().all(|b| b.hash == first.hash).then_some(first))
    })
    .await;
    let err = match result {
        Ok(block) => return Ok(block),
        Err(err) => err,
    };

    let mut diagnostics = String::new();
    let mut diagnostic_height = None;
    for node in nodes {
        if let Ok(Some(block)) = l2_block_by_tag(&node.l2_rpc_url(), tag).await {
            diagnostic_height = Some(
                diagnostic_height.map_or(block.number, |height: u64| height.min(block.number)),
            );
        }
    }
    for node in nodes {
        let latest = l2_block_by_tag(&node.l2_rpc_url(), BlockNumberOrTag::Latest)
            .await
            .ok()
            .flatten();
        let tagged = l2_block_by_tag(&node.l2_rpc_url(), tag)
            .await
            .ok()
            .flatten();
        let header = if let Some(height) = diagnostic_height {
            let provider = ProviderBuilder::new().connect_http(node.l2_rpc_url().parse()?);
            provider
                .get_block_by_number(BlockNumberOrTag::Number(height))
                .await
                .ok()
                .flatten()
                .map(|block| block.header)
        } else {
            None
        };
        let _ = write!(
            diagnostics,
            "\n== {} convergence state ==\nexit={:?} latest={latest:?} target_tag={tagged:?} common_header={header:#?}\n{}\n",
            node.name,
            node.exit_status(),
            node.log_lines_matching(
                &[
                    "advanced L2 safe head",
                    "reconcile",
                    "diverged",
                    "reorg",
                    "ERROR",
                    "WARN",
                ],
                40,
            ),
        );
    }
    Err(err.context(format!("nodes did not converge:{diagnostics}")))
}

pub async fn wait_for<F, Fut, T>(timeout: Duration, mut f: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<T>>>,
{
    let deadline = Instant::now() + timeout;
    let mut last_error: Option<anyhow::Error> = None;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, f()).await {
            Ok(Ok(Some(value))) => return Ok(value),
            Ok(Ok(None)) => {}
            Ok(Err(error)) => last_error = Some(error),
            Err(_) => break,
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        tokio::time::sleep(remaining.min(Duration::from_millis(500))).await;
    }
    match last_error {
        Some(error) => Err(error.context(format!("timed out after {timeout:?}; last poll failed"))),
        None => bail!("timed out after {timeout:?}"),
    }
}

/// Registry counters and roots read from one L1 block.
#[derive(Clone, Copy, Debug)]
pub struct ChainSnapshot {
    pub batches_posted: usize,
    pub executions_performed: usize,
    pub entries_skipped: usize,
    /// What L1 stores for the rollup: a candidate block hash.
    pub rollup_commitment: B256,
    pub latest_execution_root: Option<B256>,
}

pub struct Chain<'a> {
    rpc_url: &'a str,
    eez_address: Address,
    deploy_block: u64,
    rollup_id: u64,
    initial_commitment: B256,
}

impl<'a> Chain<'a> {
    fn new(anvil: &'a Anvil, dep: &Deployment) -> Self {
        Self {
            initial_commitment: dep.initial_commitment,
            rpc_url: &anvil.rpc_url,
            eez_address: dep.eez_address,
            deploy_block: dep.deploy_block,
            rollup_id: dep.rollup_id,
        }
    }

    /// Deployment coordinates, for tests that build their own L1 calls.
    pub fn rpc_url(&self) -> &str {
        self.rpc_url
    }
    pub fn eez_address(&self) -> Address {
        self.eez_address
    }
    /// The commitment `registerRollup` seeded — the L2 genesis block hash.
    pub const fn initial_commitment(&self) -> B256 {
        self.initial_commitment
    }

    pub fn deploy_block(&self) -> u64 {
        self.deploy_block
    }
    pub fn rollup_id(&self) -> u64 {
        self.rollup_id
    }

    /// The builder stub produces L1 blocks, so it is paused there rather than
    /// in Anvil. Interval 0 pauses block production; any other value resumes
    /// it on the `L1_BLOCK_TIME_SECS` cadence.
    pub async fn set_interval_mining(&self, secs: u64) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(self.rpc_url.parse()?);
        let _: serde_json::Value = provider
            .client()
            .request("eez_setMining", (secs != 0,))
            .await
            .context("eez_setMining")?;
        Ok(())
    }

    /// Mines the next slot's block, stamped on the slot grid, once that slot
    /// has begun: a sequencer skips the slot of an L1 block off the grid. For
    /// an L1 whose mining is paused.
    pub async fn mine_slot(&self) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(self.rpc_url.parse()?);
        let _: serde_json::Value = provider
            .client()
            .request("eez_mineSlot", ())
            .await
            .context("eez_mineSlot")?;
        Ok(())
    }

    pub const fn block_time_secs() -> u64 {
        L1_BLOCK_TIME_SECS
    }

    pub async fn batches_posted(&self) -> Result<usize> {
        count_events(
            self.rpc_url,
            self.eez_address,
            IEEZ::BatchPosted::SIGNATURE_HASH,
            self.deploy_block,
        )
        .await
    }

    pub async fn executions_performed(&self) -> Result<usize> {
        count_events(
            self.rpc_url,
            self.eez_address,
            IEEZ::L2ExecutionPerformed::SIGNATURE_HASH,
            self.deploy_block,
        )
        .await
    }

    pub async fn entries_skipped(&self) -> Result<usize> {
        count_events(
            self.rpc_url,
            self.eez_address,
            IEEZ::L2TxSkipped::SIGNATURE_HASH,
            self.deploy_block,
        )
        .await
    }

    /// The commitment L1 stores for this rollup — a candidate block hash.
    pub async fn commitment(&self) -> Result<B256> {
        rollup_commitment(self.rpc_url, self.eez_address, self.rollup_id).await
    }

    /// L1's finalized block and the [`Self::commitment`] its state stores.
    pub async fn finalized_commitment(&self) -> Result<(u64, B256)> {
        let (block, _) = block_number_and_hash_at(self.rpc_url, BlockNumberOrTag::Finalized)
            .await?
            .context("L1 has no finalized block")?;
        let root =
            rollup_root_at(self.rpc_url, self.eez_address, self.rollup_id, Some(block)).await?;
        Ok((block, root))
    }

    /// Pin related reads to one L1 block so a batch landing between RPC calls
    /// cannot manufacture a lockstep failure.
    pub async fn snapshot(&self) -> Result<ChainSnapshot> {
        let block = self.block_number().await?;
        Ok(ChainSnapshot {
            batches_posted: count_events_at(
                self.rpc_url,
                self.eez_address,
                IEEZ::BatchPosted::SIGNATURE_HASH,
                self.deploy_block,
                Some(block),
            )
            .await?,
            executions_performed: count_events_at(
                self.rpc_url,
                self.eez_address,
                IEEZ::L2ExecutionPerformed::SIGNATURE_HASH,
                self.deploy_block,
                Some(block),
            )
            .await?,
            entries_skipped: count_events_at(
                self.rpc_url,
                self.eez_address,
                IEEZ::L2TxSkipped::SIGNATURE_HASH,
                self.deploy_block,
                Some(block),
            )
            .await?,
            rollup_commitment: rollup_root_at(
                self.rpc_url,
                self.eez_address,
                self.rollup_id,
                Some(block),
            )
            .await?,
            latest_execution_root: latest_l2_execution_root_at(
                self.rpc_url,
                self.eez_address,
                self.rollup_id,
                self.deploy_block,
                Some(block),
            )
            .await?,
        })
    }

    pub async fn executed_states(&self) -> Result<Vec<B256>> {
        all_l2_execution_states(
            self.rpc_url,
            self.eez_address,
            self.rollup_id,
            self.deploy_block,
        )
        .await
    }

    /// The last L1 tx whose `L2ExecutionPerformed` stored `root`.
    pub async fn settling_tx(&self, root: B256) -> Result<Option<B256>> {
        let events = all_l2_execution_events(
            self.rpc_url,
            self.eez_address,
            self.rollup_id,
            self.deploy_block,
        )
        .await?;
        Ok(events
            .into_iter()
            .rev()
            .find(|event| event.root == root)
            .map(|event| event.transaction_hash))
    }

    pub async fn block_number(&self) -> Result<u64> {
        let provider = ProviderBuilder::new().connect_http(self.rpc_url.parse()?);
        Ok(provider.get_block_number().await?)
    }

    /// Wait for L1 to advance `n` more blocks from now.
    pub async fn wait_for_l1_blocks(&self, n: u64, timeout: Duration) -> Result<u64> {
        let from = self.block_number().await?;
        wait_for_l1_blocks(self.rpc_url, from + n, timeout).await
    }

    /// Wait until ≥ `n` `BatchPosted` events visible.
    pub async fn wait_for_batches(&self, n: usize, timeout: Duration) -> Result<usize> {
        wait_for(timeout, || async {
            let count = self.batches_posted().await?;
            Ok((count >= n).then_some(count))
        })
        .await
    }

    /// Wait for L1 batch progress, failing immediately if any watched node
    /// reports a terminal condition that makes the target unreachable.
    pub async fn wait_for_batches_or_node_failure(
        &self,
        n: usize,
        nodes: &[&NodeHandle],
        timeout: Duration,
    ) -> Result<usize> {
        wait_for(timeout, || async {
            for node in nodes {
                if let Some(failure) = node.progress_failure()? {
                    bail!(failure);
                }
            }
            let count = self.batches_posted().await?;
            Ok((count >= n).then_some(count))
        })
        .await
    }

    /// Assert that a submitted `postAndVerifyBatch` for `expected_rollup_id`
    /// was rejected atomically and reproduces `expected_revert_selector` via
    /// `eth_call` against the resulting chain state.
    pub async fn assert_failed_post_and_verify_batch(
        &self,
        expected_rollup_id: u64,
        expected_revert_selector: [u8; 4],
    ) -> Result<()> {
        let provider = ProviderBuilder::new().connect_http(self.rpc_url.parse()?);
        let rejected: Vec<Bytes> = provider
            .client()
            .request("eez_getRejectedTransactions", ())
            .await
            .context("eez_getRejectedTransactions")?;

        for raw in rejected {
            let transaction = TxEnvelope::decode_2718(&mut raw.as_ref())?;
            if transaction.to() != Some(self.eez_address)
                || !transaction
                    .input()
                    .starts_with(&eez_protocol::abi::postAndVerifyBatchCall::SELECTOR)
            {
                continue;
            }
            let call = eez_protocol::abi::postAndVerifyBatchCall::abi_decode(transaction.input())?;
            if !call
                .batch
                .rollupIdsWithProofSystems
                .iter()
                .any(|rollup| rollup.rollupId == expected_rollup_id)
            {
                continue;
            }

            let replay = TransactionRequest::default()
                .from(transaction.recover_signer()?)
                .to(self.eez_address)
                .input(transaction.input().clone().into());
            let err = provider
                .call(replay)
                .await
                .expect_err("failed postAndVerifyBatch replay unexpectedly succeeded");
            let expected = format!("0x{}", hex::encode(expected_revert_selector));
            let error_response = err.as_error_resp().ok_or_else(|| {
                anyhow!("postAndVerifyBatch replay returned non-RPC error: {err}")
            })?;
            let observed = error_response.data.as_ref().map_or_else(
                || error_response.message.to_string(),
                |data| format!("{} {}", error_response.message, data.get()),
            );
            if !observed.contains(&expected) {
                bail!(
                    "postAndVerifyBatch replay returned {observed}, expected selector {expected}"
                );
            }
            return Ok(());
        }

        bail!("no rejected postAndVerifyBatch transaction found for rollup {expected_rollup_id}")
    }
}

/// Wait until L1's `block_number >= target`. Lets tests assert "the
/// composer had at least N opportunities to act" without arbitrary
/// sleeps — target = current + N is tied to L1 progress instead of wall-clock
/// assumptions.
pub async fn wait_for_l1_blocks(rpc_url: &str, target: u64, timeout: Duration) -> Result<u64> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    wait_for(timeout, || async {
        let n = provider.get_block_number().await?;
        Ok((n >= target).then_some(n))
    })
    .await
}

/// The commitment L1 stores for `rollup_id`. A candidate block hash, not an
/// EVM state root.
pub async fn rollup_commitment(rpc_url: &str, eez: Address, rollup_id: u64) -> Result<B256> {
    rollup_root_at(rpc_url, eez, rollup_id, None).await
}

/// [`rollup_commitment`] as of L1 block `block`, or latest for `None`.
pub async fn rollup_root_at(
    rpc_url: &str,
    eez: Address,
    rollup_id: u64,
    block: Option<u64>,
) -> Result<B256> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let registry = IEEZ::new(eez, &provider);
    let mut call = registry.rollups(rollup_id);
    if let Some(block) = block {
        call = call.block(BlockNumberOrTag::Number(block).into());
    }
    Ok(call.call().await?.root)
}

pub async fn rollup_ether_balance(rpc_url: &str, eez: Address, rollup_id: u64) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let registry = IEEZ::new(eez, &provider);
    Ok(registry.rollups(rollup_id).call().await?.etherBalance)
}

async fn account_balance(rpc_url: &str, address: Address) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    Ok(provider.get_balance(address).await?)
}

/// Derive the address seen as `msg.sender` on the destination chain.
pub async fn cross_chain_source_proxy(
    rpc_url: &str,
    manager: Address,
    original: Address,
    original_rollup_id: u64,
) -> Result<Address> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    Ok(IProxyDerivation::new(manager, &provider)
        .computeCrossChainProxyAddress(original, original_rollup_id)
        .call()
        .await?)
}

/// Return the revert data from an `eth_call` that is expected to fail.
pub async fn call_revert_data(
    rpc_url: &str,
    from: Address,
    to: Address,
    data: Vec<u8>,
) -> Result<Bytes> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let request = TransactionRequest::default()
        .from(from)
        .to(to)
        .input(Bytes::from(data).into());
    match provider.call(request).await {
        Ok(returned) => bail!("eth_call unexpectedly succeeded, returning {returned}"),
        Err(err) => {
            let payload = err
                .as_error_resp()
                .ok_or_else(|| anyhow!("eth_call failed without an RPC error payload: {err}"))?;
            payload
                .as_revert_data()
                .ok_or_else(|| anyhow!("eth_call failed without revert data: {err}"))
        }
    }
}

/// Return matching logs in chain order.
pub async fn events_since(
    rpc_url: &str,
    contract: Address,
    event_sig_hash: B256,
    from_block: u64,
) -> Result<Vec<alloy_rpc_types_eth::Log>> {
    use alloy_rpc_types_eth::Filter;
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let filter = Filter::new()
        .address(contract)
        .event_signature(event_sig_hash)
        .from_block(from_block);
    Ok(provider.get_logs(&filter).await?)
}

/// Count matching events emitted at or after `from_block`.
pub async fn count_events(
    rpc_url: &str,
    contract: Address,
    event_sig_hash: B256,
    from_block: u64,
) -> Result<usize> {
    count_events_at(rpc_url, contract, event_sig_hash, from_block, None).await
}

async fn count_events_at(
    rpc_url: &str,
    contract: Address,
    event_sig_hash: B256,
    from_block: u64,
    to_block: Option<u64>,
) -> Result<usize> {
    use alloy_rpc_types_eth::Filter;
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let mut filter = Filter::new()
        .address(contract)
        .event_signature(event_sig_hash)
        .from_block(from_block);
    if let Some(to_block) = to_block {
        filter = filter.to_block(to_block);
    }
    let logs = provider.get_logs(&filter).await?;
    Ok(logs.len())
}

/// Count `BatchPosted` events on the EEZ contract since `from_block`.
pub async fn batches_posted(l1_rpc: &str, eez: Address, from_block: u64) -> Result<usize> {
    count_events(l1_rpc, eez, IEEZ::BatchPosted::SIGNATURE_HASH, from_block).await
}

/// One mined `postAndVerifyBatch` for a rollup.
#[derive(Clone, Debug)]
pub struct PostedBatch {
    pub tx_hash: B256,
    pub sender: Address,
    pub calldata: Bytes,
    pub succeeded: bool,
    pub batch: eez_protocol::EvmBatch,
}

/// Every mined `postAndVerifyBatch` to `eez` naming `rollup_id` since
/// `from_block`, in L1 order.
pub async fn posted_batches(
    l1_rpc: &str,
    eez: Address,
    from_block: u64,
    rollup_id: u64,
) -> Result<Vec<PostedBatch>> {
    let provider = ProviderBuilder::new().connect_http(l1_rpc.parse()?);
    let latest = provider.get_block_number().await?;
    let mut posted = Vec::new();
    for block_number in from_block..=latest {
        let Some(block) = provider
            .get_block_by_number(BlockNumberOrTag::Number(block_number))
            .full()
            .await?
        else {
            continue;
        };
        for transaction in block.transactions.txns() {
            if transaction.inner.to() != Some(eez)
                || !transaction
                    .inner
                    .input()
                    .starts_with(&eez_protocol::abi::postAndVerifyBatchCall::SELECTOR)
            {
                continue;
            }
            let call =
                eez_protocol::abi::postAndVerifyBatchCall::abi_decode(transaction.inner.input())?;
            if !call
                .batch
                .rollupIdsWithProofSystems
                .iter()
                .any(|rollup| rollup.rollupId == rollup_id)
            {
                continue;
            }
            let tx_hash = *transaction.inner.tx_hash();
            let receipt = provider
                .get_transaction_receipt(tx_hash)
                .await?
                .ok_or_else(|| anyhow!("postAndVerifyBatch receipt {tx_hash} is missing"))?;
            posted.push(PostedBatch {
                tx_hash,
                sender: transaction.inner.signer(),
                calldata: transaction.inner.input().clone(),
                succeeded: receipt.status(),
                batch: call.batch,
            });
        }
    }
    Ok(posted)
}

/// Checks that `batch` carries one proof per proof system, each recovering to
/// the attester `attesters` names for its proof system over that proof
/// system's public-input hash.
pub fn verify_batch_proofs(
    batch: &eez_protocol::EvmBatch,
    attesters: &[(Address, Address)],
    context: Option<eez_protocol::l1_context::LiveSettlementContext>,
) -> Result<()> {
    if batch.proofs.len() != batch.proofSystems.len() {
        bail!(
            "batch carries {} proofs for {} proof systems",
            batch.proofs.len(),
            batch.proofSystems.len()
        );
    }
    for (index, (proof_system, proof)) in batch.proofSystems.iter().zip(&batch.proofs).enumerate() {
        let attester = attesters
            .iter()
            .find(|(registered, _)| registered == proof_system)
            .map(|&(_, attester)| attester)
            .ok_or_else(|| anyhow!("proof system {proof_system} has no expected attester"))?;
        let public_inputs_hash = eez_protocol::public_inputs::public_inputs_hashes_with_context(
            batch,
            attester.into_word(),
            context,
        )?
        .get(index)
        .copied()
        .ok_or_else(|| anyhow!("no public-input hash for proof system {proof_system}"))?;
        let recovered = Signature::try_from(proof.as_ref())
            .context("decode posted signature")?
            .recover_address_from_prehash(&public_inputs_hash)
            .context("recover posted signature")?;
        if recovered != attester {
            bail!("proof for {proof_system} recovered {recovered}, expected {attester}");
        }
    }
    Ok(())
}

/// Recomputes the latest batch's public-input hashes and verifies every proof
/// against `expected_attester`, the deployment's only attester.
pub async fn assert_latest_batch_signature(
    l1_rpc: &str,
    dep: &Deployment,
    expected_attester: Address,
) -> Result<()> {
    use alloy_rpc_types_eth::Filter;

    let provider = ProviderBuilder::new().connect_http(l1_rpc.parse()?);
    let filter = Filter::new()
        .address(dep.eez_address)
        .event_signature(IEEZ::BatchPosted::SIGNATURE_HASH)
        .from_block(dep.deploy_block);
    let log = provider
        .get_logs(&filter)
        .await?
        .pop()
        .ok_or_else(|| anyhow!("no BatchPosted event"))?;
    let tx_hash = log
        .transaction_hash
        .ok_or_else(|| anyhow!("BatchPosted log has no transaction hash"))?;
    let receipt = provider
        .get_transaction_receipt(tx_hash)
        .await?
        .ok_or_else(|| anyhow!("postAndVerifyBatch receipt is missing"))?;
    if !receipt.status() {
        bail!("postAndVerifyBatch transaction reverted");
    }
    let transaction = provider
        .get_transaction_by_hash(tx_hash)
        .await?
        .ok_or_else(|| anyhow!("postAndVerifyBatch transaction is missing"))?;
    let call = eez_protocol::abi::postAndVerifyBatchCall::abi_decode(transaction.inner.input())?;
    if call.batch.proofs.is_empty() {
        bail!("posted batch has no proof");
    }
    let context = if call.batch.blockNumber == u64::MAX {
        let header = provider
            .get_block_by_hash(
                log.block_hash
                    .ok_or_else(|| anyhow!("BatchPosted log has no block hash"))?,
            )
            .await?
            .ok_or_else(|| anyhow!("batch inclusion block is missing"))?
            .header;
        Some(eez_protocol::l1_context::LiveSettlementContext {
            parent_hash: header.parent_hash,
            timestamp: header.timestamp,
        })
    } else {
        None
    };
    verify_batch_proofs(
        &call.batch,
        &[(dep.proof_system_address, expected_attester)],
        context,
    )
}

async fn latest_l2_execution_root_at(
    rpc_url: &str,
    contract: Address,
    rollup_id: u64,
    from_block: u64,
    to_block: Option<u64>,
) -> Result<Option<B256>> {
    use alloy_rpc_types_eth::Filter;
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let mut filter = Filter::new()
        .address(contract)
        .event_signature(IEEZ::L2ExecutionPerformed::SIGNATURE_HASH)
        .topic1(B256::from(U256::from(rollup_id)))
        .from_block(from_block);
    if let Some(to_block) = to_block {
        filter = filter.to_block(to_block);
    }
    let mut logs = provider.get_logs(&filter).await?;
    let Some(last) = logs.pop() else {
        return Ok(None);
    };
    let decoded = IEEZ::L2ExecutionPerformed::decode_log(&last.inner)?;
    Ok(Some(decoded.newRoot))
}

pub async fn all_l2_execution_states(
    rpc_url: &str,
    contract: Address,
    rollup_id: u64,
    from_block: u64,
) -> Result<Vec<B256>> {
    Ok(
        all_l2_execution_events(rpc_url, contract, rollup_id, from_block)
            .await?
            .into_iter()
            .map(|event| event.root)
            .collect(),
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct L2ExecutionEvent {
    root: B256,
    block_number: u64,
    transaction_hash: B256,
    log_index: u64,
}

async fn all_l2_execution_events(
    rpc_url: &str,
    contract: Address,
    rollup_id: u64,
    from_block: u64,
) -> Result<Vec<L2ExecutionEvent>> {
    use alloy_rpc_types_eth::Filter;
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let filter = Filter::new()
        .address(contract)
        .event_signature(IEEZ::L2ExecutionPerformed::SIGNATURE_HASH)
        .topic1(B256::from(U256::from(rollup_id)))
        .from_block(from_block);
    let logs = provider.get_logs(&filter).await?;
    logs.into_iter()
        .map(|log| {
            let block_number = log
                .block_number
                .ok_or_else(|| anyhow!("L2ExecutionPerformed log is missing block_number"))?;
            let transaction_hash = log
                .transaction_hash
                .ok_or_else(|| anyhow!("L2ExecutionPerformed log is missing transaction_hash"))?;
            let log_index = log
                .log_index
                .ok_or_else(|| anyhow!("L2ExecutionPerformed log is missing log_index"))?;
            let decoded = IEEZ::L2ExecutionPerformed::decode_log(&log.inner)?;
            Ok(L2ExecutionEvent {
                root: decoded.newRoot,
                block_number,
                transaction_hash,
                log_index,
            })
        })
        .collect()
}

/// Waits for a non-genesis safe state that appears anywhere in L1 execution history.
/// Using the full history avoids racing an advancing on-chain head.
/// Waits until the node's safe block is one L1 attested, and is past genesis.
///
/// Compares BLOCK HASHES: `executed_states` are the `newRoot` values L1
/// emitted, which are candidate block hashes, so a state root could never
/// appear in that set.
pub async fn wait_for_safe_state(
    node: &NodeHandle,
    chain: &Chain<'_>,
    genesis_commitment: B256,
    timeout: Duration,
) -> Result<()> {
    wait_for(timeout, || async {
        let node_hash = async {
            let provider = ProviderBuilder::new().connect_http(node.l2_rpc_url().parse()?);
            let block = provider
                .get_block_by_number(alloy_rpc_types_eth::BlockNumberOrTag::Safe)
                .await?;
            Ok::<Option<B256>, anyhow::Error>(block.map(|b| b.header.hash))
        }
        .await
        .ok()
        .flatten();
        let attested = chain.executed_states().await.unwrap_or_default();
        Ok(match node_hash {
            Some(n) if n != B256::ZERO && n != genesis_commitment && attested.contains(&n) => {
                Some(())
            }
            _ => None,
        })
    })
    .await
}

/// Waits for a safe block L1 attested after `previous_states`.
///
/// `previous_states` and `executed_states` are both `L2ExecutionPerformed`
/// `newRoot` values — candidate block hashes — so the safe block is matched by
/// its hash. Its state root is not a commitment and would never appear there.
pub async fn wait_for_new_attested_safe_block(
    node: &NodeHandle,
    chain: &Chain<'_>,
    previous_states: &[B256],
    timeout: Duration,
) -> Result<(u64, B256)> {
    wait_for(timeout, || {
        let rpc = node.l2_rpc_url();
        async move {
            let provider = ProviderBuilder::new().connect_http(rpc.parse()?);
            let Some(block) = provider
                .get_block_by_number(alloy_rpc_types_eth::BlockNumberOrTag::Safe)
                .await?
            else {
                return Ok(None);
            };
            let number = block.header.number;
            let hash = block.header.hash;
            if number == 0 || hash == B256::ZERO || previous_states.contains(&hash) {
                return Ok(None);
            }
            let attested = chain.executed_states().await?;
            Ok(attested.contains(&hash).then_some((number, hash)))
        }
    })
    .await
}

/// Waits until the safe chain contains the exact block hash at `number`.
pub async fn wait_for_safe_chain_contains(
    node: &NodeHandle,
    number: u64,
    hash: B256,
    timeout: Duration,
) -> Result<()> {
    wait_for(timeout, || {
        let rpc = node.l2_rpc_url();
        async move {
            let Some((safe_number, _)) =
                block_number_and_hash_at(&rpc, alloy_rpc_types_eth::BlockNumberOrTag::Safe).await?
            else {
                return Ok(None);
            };
            if safe_number < number {
                return Ok(None);
            }
            let Some((_, actual_hash)) = block_number_and_hash_at(
                &rpc,
                alloy_rpc_types_eth::BlockNumberOrTag::Number(number),
            )
            .await?
            else {
                return Ok(None);
            };
            Ok((actual_hash == hash).then_some(()))
        }
    })
    .await
}

/// Switches a node env from the testkit's L1-only default to peers mode.
pub fn peers_mode(env: &mut Vec<(&'static str, String)>) {
    env.retain(|(key, _)| *key != SYNC_L1_ONLY_ENV);
    env.push((SYNC_L1_ONLY_ENV, "0".to_string()));
}

/// Return `env` with `key`'s value replaced by `value`. No-op if `key`
/// isn't present.
pub fn override_env(
    mut env: Vec<(&'static str, String)>,
    key: &str,
    value: &str,
) -> Vec<(&'static str, String)> {
    for (k, v) in &mut env {
        if *k == key {
            *v = value.to_string();
        }
    }
    env
}

// Cross-chain test fixture.

use alloy_consensus::{SignableTransaction, TxEip1559, TxEnvelope};
use alloy_network::TxSignerSync;
use alloy_network::eip2718::Encodable2718;

/// Chain ID used by the embedded dev L1.
pub const DEV_CHAIN_ID: u64 = 1337;

pub const FIRST_ROLLUP_ID: u64 = 1;

sol! {
    #[sol(rpc)]
    interface IEEZProxy {
        event CrossChainProxyCreated(address indexed proxy, address indexed originalAddress, uint64 indexed originalRollupId);
        function createCrossChainProxy(address originalAddress, uint64 originalRollupId) external returns (address proxy);
    }
    #[sol(rpc)]
    interface IEEZL2Proxy {
        function createCrossChainProxy(address originalAddress, uint64 originalRollupId) external returns (address proxy);
        function computeCrossChainProxyAddress(address originalAddress, uint64 originalRollupId) external view returns (address proxy);
        function authorizedProxies(address proxy) external view returns (bool isProxy, address originalAddress, uint64 originalRollupId);
    }
    #[sol(rpc)]
    interface IValue {
        event ValueSet(address indexed by, uint256 newValue);
        function value() external view returns (uint256);
        function setValue(uint256 v) external returns (bool changed, uint256 newValue);
    }
    #[sol(rpc)]
    interface IValueNoRet {
        function value() external view returns (uint256);
        function setValue(uint256 v) external;
    }
    #[sol(rpc)]
    interface IEmptyCall {
        function calls() external view returns (uint256);
        function received() external view returns (uint256);
        function lastValue() external view returns (uint256);
        function setValue(uint256 next) external payable returns (uint256);
    }
    #[sol(rpc)]
    interface ISetterWrapper {
        event Wrapped(uint256 input, bool ok, bool changed, uint256 newValue);
        function proxy() external view returns (address);
        function setViaProxy(uint256 v) external;
        function setSameValueTwice(uint256 v) external;
        function readSetRead(uint256 expectedBefore, uint256 v) external;
        function completedProxyCalls() external view returns (uint256);
        function lastChanged() external view returns (bool);
        function lastNewValue() external view returns (uint256);
    }
    #[sol(rpc)]
    interface IRevertingTarget {
        error Rejected(uint256 seen);
        function calls() external view returns (uint256);
        function lastValue() external view returns (uint256);
        function revertCustom(uint256 v) external payable;
        function revertString(uint256 v) external payable;
        function writeThenRevert(uint256 v) external payable;
        function succeed(uint256 v) external payable returns (uint256);
    }
    #[sol(rpc)]
    interface IRevertBubbleWrapper {
        function callAndRecord(bytes calldata data) external;
        function failures() external view returns (uint256);
        function successes() external view returns (uint256);
    }
    #[sol(rpc)]
    interface IReturnData {
        function echo(bytes calldata value) external returns (bytes memory);
        function emptyBytes() external returns (bytes memory);
        function currentBlock() external returns (uint256, uint256, uint256);
    }
    #[sol(rpc)]
    interface IReturnDataWrapper {
        function callAndRecord(bytes calldata data) external;
        function staticCallAndRecord(bytes calldata data) external;
        function lastReturnDataLength() external view returns (uint256);
        function lastReturnDataHash() external view returns (bytes32);
    }
    #[sol(rpc)]
    interface INestedSetterInner {
        function completedProxyCalls() external view returns (uint256);
    }
    #[sol(rpc)]
    interface INestedSetterOuter {
        function setViaInner(uint256 v) external;
    }
    /// Derives the source proxy used on the destination chain.
    #[sol(rpc)]
    interface IProxyDerivation {
        function computeCrossChainProxyAddress(address originalAddress, uint64 originalRollupId) external view returns (address);
    }
    #[sol(rpc)]
    interface IEEZL2Direct {
        error UnauthorizedProxy();
        function executeCrossChainCall(address sourceAddress, bytes calldata callData) external payable returns (bytes memory);
    }
    /// Order-dependent target: each call returns state left by the previous one.
    #[sol(rpc)]
    interface ICounter {
        function count() external view returns (uint256);
        function increment() external returns (uint256 newCount);
        function add(uint256 x) external returns (uint256 newCount);
    }
}

/// Write the L2 fixture genesis with a current timestamp.
fn write_l2_genesis_at(ts: u64) -> Result<(PathBuf, tempfile::TempDir)> {
    write_fixture_genesis(ts, None, "l2-genesis.json")
}

/// Write the L1 fixture genesis with the dev chain ID.
fn write_l1_dev_genesis_at(ts: u64) -> Result<(PathBuf, tempfile::TempDir)> {
    write_fixture_genesis(ts, Some(DEV_CHAIN_ID), "l1-genesis.json")
}

fn write_fixture_genesis(
    ts: u64,
    chain_id: Option<u64>,
    filename: &str,
) -> Result<(PathBuf, tempfile::TempDir)> {
    let mut genesis = fixture_genesis()?;
    genesis.timestamp = ts;
    if let Some(id) = chain_id {
        genesis.config.chain_id = id;
        // The shared fixture is L2; the Ethereum dev L1 burns its own base fees.
        genesis.config.extra_fields.remove("feeCollector");
    }
    let dir = tempfile::tempdir().context("genesis tempdir")?;
    let path = dir.path().join(filename);
    std::fs::write(&path, serde_json::to_vec(&genesis)?).context("write genesis")?;
    Ok((path, dir))
}

fn signer_of(key: &str) -> Result<PrivateKeySigner> {
    key.strip_prefix("0x")
        .unwrap_or(key)
        .parse()
        .context("parse signer key")
}

pub fn signer_address(key: &str) -> Result<Address> {
    Ok(signer_of(key)?.address())
}

/// Sign and submit an EIP-1559 transaction. `to == None` is a CREATE.
#[allow(clippy::too_many_arguments)]
pub async fn sign_and_send(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    nonce: u64,
    to: Option<Address>,
    value: U256,
    input: Vec<u8>,
    gas_limit: u64,
) -> Result<alloy_primitives::TxHash> {
    let signer = signer_of(key)?;
    let mut tx = TxEip1559 {
        chain_id,
        nonce,
        gas_limit,
        // Keep transactions includable while postBatch retains priority.
        max_fee_per_gas: 100_000_000_000,
        max_priority_fee_per_gas: 1_000_000_000,
        to: to.map_or(
            alloy_primitives::TxKind::Create,
            alloy_primitives::TxKind::Call,
        ),
        value,
        access_list: alloy_rpc_types_eth::AccessList::default(),
        input: input.into(),
    };
    let sig = signer.sign_transaction_sync(&mut tx)?;
    let env = TxEnvelope::from(tx.into_signed(sig));
    let hash = *env.tx_hash();
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    // Cross-chain fronts temporarily refuse submissions while starting.
    let deadline = std::time::Instant::now() + Duration::from_mins(2);
    loop {
        match provider.send_raw_transaction(&env.encoded_2718()).await {
            Ok(_) => return Ok(hash),
            Err(err)
                if err.to_string().contains("starting up")
                    && std::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

/// Return the confirmed nonce. Cross-chain ingress validates against the
/// confirmed nonce plus held transactions, so using the pool's pending nonce
/// here would count held transactions twice.
pub async fn onchain_nonce(rpc_url: &str, key: &str) -> Result<u64> {
    let addr = signer_of(key)?.address();
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    Ok(provider.get_transaction_count(addr).await?)
}

async fn wait_for_successful_receipt(
    rpc_url: &str,
    hash: alloy_primitives::TxHash,
    action: &str,
) -> Result<TransactionReceipt> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let receipt = wait_for(Duration::from_mins(1), || {
        let provider = provider.clone();
        async move { Ok(provider.get_transaction_receipt(hash).await?) }
    })
    .await?;
    if !receipt.status() {
        bail!("{action} reverted");
    }
    Ok(receipt)
}

async fn deploy_raw(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    artifact_path: &std::path::Path,
    constructor_args: Vec<u8>,
) -> Result<Address> {
    let artifact: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(artifact_path)
            .with_context(|| format!("read {}", artifact_path.display()))?,
    )?;
    let bytecode_hex = artifact["bytecode"]["object"]
        .as_str()
        .ok_or_else(|| anyhow!("bytecode.object missing in {}", artifact_path.display()))?
        .strip_prefix("0x")
        .unwrap_or_default();
    let mut data = hex::decode(bytecode_hex).context("decode bytecode")?;
    data.extend_from_slice(&constructor_args);

    let nonce = onchain_nonce(rpc_url, key).await?;
    let hash = sign_and_send(
        rpc_url,
        key,
        chain_id,
        nonce,
        None,
        U256::ZERO,
        data,
        6_000_000,
    )
    .await?;
    let action = format!("deploy of {}", artifact_path.display());
    let receipt = wait_for_successful_receipt(rpc_url, hash, &action).await?;
    receipt
        .contract_address
        .ok_or_else(|| anyhow!("no contract_address for {}", artifact_path.display()))
}

/// Reject a stale Foundry artifact before a fixture deploys bytecode that does
/// not match the Rust ABI used to construct its transactions.
fn require_artifact_method(
    artifact_path: &Path,
    signature: &str,
    expected_selector: [u8; 4],
) -> Result<()> {
    let artifact: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(artifact_path)
            .with_context(|| format!("read {}", artifact_path.display()))?,
    )?;
    let expected = hex::encode(expected_selector);
    let actual = artifact["methodIdentifiers"]
        .get(signature)
        .and_then(serde_json::Value::as_str);
    if actual != Some(expected.as_str()) {
        bail!(
            "stale Solidity artifact {}: expected {signature} selector {expected}, found {}; rebuild with `cd contracts && forge build`",
            artifact_path.display(),
            actual.unwrap_or("missing"),
        );
    }

    let deployed_bytecode = artifact["deployedBytecode"]["object"]
        .as_str()
        .ok_or_else(|| {
            anyhow!(
                "deployedBytecode.object missing in {}",
                artifact_path.display()
            )
        })?;
    if !deployed_bytecode.contains(&format!("63{expected}")) {
        bail!(
            "stale Solidity artifact {}: deployed bytecode does not dispatch {signature} ({expected}); rebuild with `cd contracts && forge build`",
            artifact_path.display(),
        );
    }
    Ok(())
}

/// Deploy EEZ + ECDSAProofSystem + Rollup on the embedded dev L1 and
/// register the rollup. Contract addresses are deterministic.
pub async fn deploy_protocol_dev(
    l1_rpc: &str,
    deployer_key: &str,
    attester_key: &str,
    initial_state: B256,
) -> Result<Deployment> {
    let signer = signer_of(deployer_key)?;
    let signer_addr = signer.address();
    let attester = signer_address(attester_key)?;
    let out = repo_root().join("contracts/out");

    let eez_address = deploy_raw(
        l1_rpc,
        deployer_key,
        DEV_CHAIN_ID,
        &out.join("EEZ.sol/EEZ.json"),
        signer_addr.abi_encode(),
    )
    .await?;
    let provider = ProviderBuilder::new().connect_http(l1_rpc.parse()?);
    let deploy_block = provider.get_block_number().await?;

    let proof_system_address = deploy_raw(
        l1_rpc,
        deployer_key,
        DEV_CHAIN_ID,
        &out.join("ECDSAProofSystem.sol/ECDSAProofSystem.json"),
        attester.abi_encode(),
    )
    .await?;

    let vkeys: Vec<B256> = vec![B256::from_slice(&{
        let mut padded = [0u8; 32];
        padded[12..].copy_from_slice(attester.as_slice());
        padded
    })];
    let rollup_implementation = deploy_raw(
        l1_rpc,
        deployer_key,
        DEV_CHAIN_ID,
        &out.join("Rollup.sol/Rollup.json"),
        eez_address.abi_encode(),
    )
    .await?;
    let initialize = IRollupManager::initializeCall {
        initialOwner: signer_addr,
        initialThreshold: U256::from(1u64),
        proofSystems: vec![proof_system_address],
        vkeys,
    }
    .abi_encode();
    let rollup_manager_address = deploy_raw(
        l1_rpc,
        deployer_key,
        DEV_CHAIN_ID,
        &out.join("TransparentUpgradeableProxy.sol/TransparentUpgradeableProxy.json"),
        (rollup_implementation, signer_addr, Bytes::from(initialize)).abi_encode_params(),
    )
    .await?;

    let calldata = IEEZ::registerRollupCall {
        rollupContract: rollup_manager_address,
        initialState: initial_state,
    }
    .abi_encode();
    let nonce = onchain_nonce(l1_rpc, deployer_key).await?;
    let hash = sign_and_send(
        l1_rpc,
        deployer_key,
        DEV_CHAIN_ID,
        nonce,
        Some(eez_address),
        U256::ZERO,
        calldata,
        1_000_000,
    )
    .await?;
    wait_for_successful_receipt(l1_rpc, hash, "registerRollup").await?;
    let registry = IEEZ::new(eez_address, &provider);
    let rollup_id: u64 = registry.rollupCounter().call().await?.try_into()?;

    Ok(Deployment {
        eez_address,
        deploy_block,
        proof_system_address,
        rollup_manager_address,
        rollup_id,
        initial_commitment: initial_state,
    })
}

async fn deploy_value(rpc_url: &str, key: &str, chain_id: u64, initial: U256) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("Value.sol/Value.json"),
        initial.abi_encode(),
    )
    .await
}

/// Deploy an `InclusionGate` forwarding to `target`.
///
/// # Errors
///
/// Propagates deployment and receipt failures.
pub async fn deploy_inclusion_gate(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    target: Address,
    eez: Address,
    rollup_id: u64,
) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("InclusionGate.sol/InclusionGate.json"),
        (target, eez, rollup_id).abi_encode_params(),
    )
    .await
}

async fn deploy_empty_call(rpc_url: &str, key: &str, chain_id: u64) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("EmptyCall.sol/EmptyCall.json"),
        Vec::new(),
    )
    .await
}

pub async fn deploy_value_no_ret(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    initial: U256,
) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("ValueNoRet.sol/ValueNoRet.json"),
        initial.abi_encode(),
    )
    .await
}

async fn deploy_reverting_target(rpc_url: &str, key: &str, chain_id: u64) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("RevertingTarget.sol/RevertingTarget.json"),
        Vec::new(),
    )
    .await
}

async fn deploy_revert_bubble_wrapper(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    proxy: Address,
) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("RevertBubbleWrapper.sol/RevertBubbleWrapper.json"),
        proxy.abi_encode(),
    )
    .await
}

async fn deploy_return_data(rpc_url: &str, key: &str, chain_id: u64) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("ReturnData.sol/ReturnData.json"),
        Vec::new(),
    )
    .await
}

async fn deploy_return_data_wrapper(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    proxy: Address,
) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("ReturnDataWrapper.sol/ReturnDataWrapper.json"),
        proxy.abi_encode(),
    )
    .await
}

pub async fn deploy_nested_setter_inner(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    proxy: Address,
) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("NestedSetterWrapper.sol/NestedSetterInner.json"),
        proxy.abi_encode(),
    )
    .await
}

pub async fn deploy_nested_setter_outer(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    inner: Address,
) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("NestedSetterWrapper.sol/NestedSetterOuter.json"),
        inner.abi_encode(),
    )
    .await
}

pub async fn deploy_setter_wrapper(
    rpc_url: &str,
    key: &str,
    chain_id: u64,
    proxy: Address,
) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    let artifact = out.join("SetterWrapper.sol/SetterWrapper.json");
    require_artifact_method(
        &artifact,
        "setSameValueTwice(uint256)",
        ISetterWrapper::setSameValueTwiceCall::SELECTOR,
    )?;
    deploy_raw(rpc_url, key, chain_id, &artifact, proxy.abi_encode()).await
}

/// Deploy the protocol's `EEZPostBatcher` for `eez` on the dev L1. Forge emits
/// its artifact because `contracts/test/DeploymentSmoke.t.sol` imports it.
pub async fn deploy_eez_post_batcher(rpc_url: &str, key: &str, eez: Address) -> Result<Address> {
    let artifact = repo_root().join("contracts/out/EEZPostBatcher.sol/EEZPostBatcher.json");
    require_artifact_method(
        &artifact,
        postAndVerifyBatchCall::SIGNATURE,
        postAndVerifyBatchCall::SELECTOR,
    )?;
    deploy_raw(rpc_url, key, DEV_CHAIN_ID, &artifact, eez.abi_encode()).await
}

/// Wait until the outbound fixture is readable and Composer observes an L2
/// parent after that state is deployed. Deployment receipts alone are not a
/// sufficient hand-off boundary: ingress reads latest state, while composition
/// executes against the parent selected for its Sync block. Observe invocation
/// rather than drain because catch-up and in-flight slots return before draining.
async fn wait_for_outbound_fixture_parent(
    node: &NodeHandle,
    l2_rpc: &str,
    wrapper: Address,
    proxy: Address,
) -> Result<()> {
    let provider = ProviderBuilder::new().connect_http(l2_rpc.parse()?);

    let wrapper_code = provider.get_code_at(wrapper).await?;
    if wrapper_code.is_empty() {
        bail!("outbound fixture wrapper {wrapper} has no code");
    }
    let configured_proxy = ISetterWrapper::new(wrapper, &provider)
        .proxy()
        .call()
        .await?;
    if configured_proxy != proxy {
        bail!("outbound fixture wrapper {wrapper} points to {configured_proxy}, expected {proxy}");
    }
    let proxy_code = provider.get_code_at(proxy).await?;
    if proxy_code.is_empty() {
        bail!("outbound fixture proxy {proxy} has no code");
    }
    let proxy_info = IEEZL2Proxy::new(EEZL2_ADDRESS, &provider)
        .authorizedProxies(proxy)
        .call()
        .await?;
    if !proxy_info.isProxy {
        bail!("outbound fixture proxy {proxy} is not authorized by EEZL2");
    }

    let fixture_height = provider.get_block_number().await?;
    let cursor = node.signal_cursor()?;
    wait_for(SETUP_TIMEOUT, || async {
        let covered = node
            .signals_since(cursor)?
            .into_iter()
            .any(|signal| signal.name == signals::COMPOSER_SYNC_SLOT_INVOKED);
        Ok(covered.then_some(()))
    })
    .await
    .with_context(|| {
        format!("Composer did not start a Sync slot after outbound fixture height {fixture_height}")
    })
}

/// Deploy `Counter` (no constructor args) on either chain.
pub async fn deploy_counter(rpc_url: &str, key: &str, chain_id: u64) -> Result<Address> {
    let out = repo_root().join("contracts/out");
    deploy_raw(
        rpc_url,
        key,
        chain_id,
        &out.join("Counter.sol/Counter.json"),
        Vec::new(),
    )
    .await
}

pub async fn counter_count(rpc_url: &str, counter: Address) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    Ok(ICounter::new(counter, &provider).count().call().await?)
}

pub async fn value_no_ret(rpc_url: &str, value_addr: Address) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    Ok(IValueNoRet::new(value_addr, &provider)
        .value()
        .call()
        .await?)
}

pub async fn completed_proxy_calls(rpc_url: &str, wrapper: Address) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    Ok(ISetterWrapper::new(wrapper, &provider)
        .completedProxyCalls()
        .call()
        .await?)
}

pub async fn last_proxy_result(rpc_url: &str, wrapper: Address) -> Result<(bool, U256)> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let wrapper = ISetterWrapper::new(wrapper, &provider);
    Ok((
        wrapper.lastChanged().call().await?,
        wrapper.lastNewValue().call().await?,
    ))
}

/// Create an outbound proxy through the `EEZL2` predeploy.
pub async fn create_l2_cross_chain_proxy(
    l2_rpc: &str,
    key: &str,
    target: Address,
    original_rollup_id: u64,
) -> Result<Address> {
    let provider = ProviderBuilder::new().connect_http(l2_rpc.parse()?);
    let eezl2 = IEEZL2Proxy::new(EEZL2_ADDRESS, &provider);
    let proxy = eezl2
        .computeCrossChainProxyAddress(target, original_rollup_id)
        .call()
        .await?;
    let chain_id = provider.get_chain_id().await?;
    let nonce = onchain_nonce(l2_rpc, key).await?;
    let hash = sign_and_send(
        l2_rpc,
        key,
        chain_id,
        nonce,
        Some(EEZL2_ADDRESS),
        U256::ZERO,
        IEEZL2Proxy::createCrossChainProxyCall {
            originalAddress: target,
            originalRollupId: original_rollup_id,
        }
        .abi_encode(),
        1_500_000,
    )
    .await?;
    wait_for_successful_receipt(l2_rpc, hash, "create L2 cross-chain proxy").await?;
    Ok(proxy)
}

/// Create an inbound proxy and read its address from the emitted event.
pub async fn create_cross_chain_proxy(
    l1_rpc: &str,
    key: &str,
    eez: Address,
    target: Address,
    rollup_id: u64,
) -> Result<Address> {
    let calldata = IEEZProxy::createCrossChainProxyCall {
        originalAddress: target,
        originalRollupId: rollup_id,
    }
    .abi_encode();
    let nonce = onchain_nonce(l1_rpc, key).await?;
    let hash = sign_and_send(
        l1_rpc,
        key,
        DEV_CHAIN_ID,
        nonce,
        Some(eez),
        U256::ZERO,
        calldata,
        2_000_000,
    )
    .await?;
    let receipt = wait_for_successful_receipt(l1_rpc, hash, "createCrossChainProxy").await?;
    receipt
        .inner
        .logs()
        .iter()
        .find_map(|log| {
            IEEZProxy::CrossChainProxyCreated::decode_log(&log.inner)
                .ok()
                .map(|e| e.proxy)
        })
        .ok_or_else(|| anyhow!("CrossChainProxyCreated event not found in receipt"))
}

pub async fn l2_value(l2_rpc: &str, value_addr: Address) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(l2_rpc.parse()?);
    Ok(IValue::new(value_addr, &provider).value().call().await?)
}

pub async fn l2_balance(l2_rpc: &str, addr: Address) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(l2_rpc.parse()?);
    Ok(provider.get_balance(addr).await?)
}

pub async fn account_code(rpc_url: &str, addr: Address) -> Result<Bytes> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    Ok(provider.get_code_at(addr).await?)
}

pub async fn receipt_ok(rpc_url: &str, hash: alloy_primitives::TxHash) -> Result<Option<bool>> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    // Native system receipts carry type 0x45, outside Ethereum's closed enum.
    let receipt: Option<
        TransactionReceipt<alloy_consensus_any::AnyReceiptEnvelope<alloy_rpc_types_eth::Log>>,
    > = provider
        .client()
        .request("eth_getTransactionReceipt", (hash,))
        .await?;
    Ok(receipt.map(|r| alloy_network::ReceiptResponse::status(&r)))
}

/// Ports, addresses, keys, and genesis files for the cross-chain fixture.
pub struct CrossChainConfig {
    pub l1_http_port: u16,
    pub l1_auth_port: u16,
    pub l1_p2p_port: u16,
    pub l1_xchain_port: u16,
    pub l2_xchain_port: u16,
    pub eez_address: Address,
    pub proof_system_address: Address,
    pub rollup_manager_address: Address,
    pub rollup_id: u64,
    pub initial_state: B256,
    /// Kept separate from the poster key for deterministic CREATE addresses.
    pub deployer_key: &'static str,
    /// Unfunded identity used only by the standalone proof signer.
    pub attester_key: &'static str,
    pub poster_key: &'static str,
    pub l1_genesis: (PathBuf, tempfile::TempDir),
    pub l2_genesis: (PathBuf, tempfile::TempDir),
    port_leases: Vec<PortLease>,
}

impl CrossChainConfig {
    fn new() -> Result<Self> {
        let deployer_key = ANVIL_KEY_1;
        let attester_key = ANVIL_ATTESTER_KEY;
        let poster_key = ANVIL_KEY;
        let deployer = signer_of(deployer_key)?.address();
        // These CREATE nonces must match `deploy_protocol_dev`.
        let eez_address = deployer.create(0);
        let proof_system_address = deployer.create(1);
        let rollup_manager_address = deployer.create(3);
        let ts = now_unix_secs();
        let initial_state = l2_genesis_block_hash_at(ts)?;
        let l1_http_lease = PortLease::http_pair();
        let l1_auth_lease = PortLease::tcp();
        let l1_p2p_lease = PortLease::tcp_udp();
        let l1_xchain_lease = PortLease::tcp();
        let l2_xchain_lease = PortLease::tcp();
        let l1_http_port = l1_http_lease.port();
        let l1_auth_port = l1_auth_lease.port();
        let l1_p2p_port = l1_p2p_lease.port();
        let l1_xchain_port = l1_xchain_lease.port();
        let l2_xchain_port = l2_xchain_lease.port();
        Ok(Self {
            l1_http_port,
            l1_auth_port,
            l1_p2p_port,
            l1_xchain_port,
            l2_xchain_port,
            eez_address,
            proof_system_address,
            rollup_manager_address,
            rollup_id: FIRST_ROLLUP_ID,
            initial_state,
            deployer_key,
            attester_key,
            poster_key,
            l1_genesis: write_l1_dev_genesis_at(ts)?,
            l2_genesis: write_l2_genesis_at(ts)?,
            port_leases: vec![
                l1_http_lease,
                l1_auth_lease,
                l1_p2p_lease,
                l1_xchain_lease,
                l2_xchain_lease,
            ],
        })
    }

    fn take_port_leases(&mut self) -> Vec<PortLease> {
        std::mem::take(&mut self.port_leases)
    }

    fn l1_rpc_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.l1_http_port)
    }

    fn l1_xchain_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.l1_xchain_port)
    }

    fn l2_xchain_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.l2_xchain_port)
    }

    fn env(&self) -> Vec<(&'static str, String)> {
        vec![
            ("EEZ_L1_CHAIN", "testing".to_string()),
            ("EEZ_L1_CHAIN_ID", DEV_CHAIN_ID.to_string()),
            ("EEZ_L1_RPC_URL", self.l1_rpc_url()),
            ("EEZ_L1_BUILDER_RPC_URL", self.l1_rpc_url()),
            ("EEZ_L1_TARGET_RPC_URL", self.l1_rpc_url()),
            ("EEZ_L1_XCHAIN_PORT", self.l1_xchain_port.to_string()),
            ("EEZ_L2_XCHAIN_PORT", self.l2_xchain_port.to_string()),
            ("EEZ_L1_HTTP_PORT", self.l1_http_port.to_string()),
            ("EEZ_L1_AUTH_PORT", self.l1_auth_port.to_string()),
            ("EEZ_L1_P2P_PORT", self.l1_p2p_port.to_string()),
            (
                "EEZ_L1_CHAIN_PATH",
                self.l1_genesis.0.to_string_lossy().into_owned(),
            ),
            ("EEZ_L1_POSTER_KEY", self.poster_key.to_string()),
            ("EEZ_SEQUENCER_KEY", SEQUENCER_KEY.to_string()),
            ("EEZL2_ADDRESS", format!("{EEZL2_ADDRESS:#x}")),
            (
                "EEZ_L1_BLOCK_TIME_MS",
                CROSS_CHAIN_L1_BLOCK_TIME_MS.to_string(),
            ),
            (
                "EEZ_L2_BLOCK_TIME_MS",
                CROSS_CHAIN_L2_BLOCK_TIME_MS.to_string(),
            ),
            ("EEZ_PROOF_TIME_MS", "1000".to_string()),
            ("EEZ_SUBMISSION_SLACK_MS", "100".to_string()),
            ("EEZ_REGISTRY_ADDRESS", format!("{:#x}", self.eez_address)),
            ("EEZ_REGISTRY_DEPLOY_BLOCK", "0".to_string()),
            (
                "EEZ_ECDSA_PROOF_SYSTEM_ADDRESS",
                format!("{:#x}", self.proof_system_address),
            ),
            (
                "EEZ_ROLLUP_MANAGER_ADDRESS",
                format!("{:#x}", self.rollup_manager_address),
            ),
            ("EEZ_ROLLUP_ID", self.rollup_id.to_string()),
            ("EEZ_COMPOSER_EXPECT_EXTERNAL_BATCHES", "false".to_string()),
            (
                "EEZ_L2_DATADIR",
                "/tmp/unused-overridden-by-flag".to_string(),
            ),
            (
                "RUST_LOG",
                std::env::var("EEZ_TEST_LOG").unwrap_or_else(|_| {
                    "warn,eez_node=info,eez_l1=info,eez_composer=info,eez_prover_client=info"
                        .to_string()
                }),
            ),
            (
                TEST_L2_GENESIS_ENV,
                self.l2_genesis.0.to_string_lossy().into_owned(),
            ),
            (SYNC_L1_ONLY_ENV, "1".to_string()),
        ]
    }
}

pub const SETUP_TIMEOUT: Duration = Duration::from_secs(90);
pub const SETTLE_TIMEOUT: Duration = Duration::from_secs(90);
const CROSS_CHAIN_L1_BLOCK_TIME_MS: u64 = 5_000;
const CROSS_CHAIN_L2_BLOCK_TIME_MS: u64 = 1_000;
const CROSS_CHAIN_SYNC_INTERVAL: u64 = CROSS_CHAIN_L1_BLOCK_TIME_MS / CROSS_CHAIN_L2_BLOCK_TIME_MS;

/// L1's rollup ID in cross-chain identities.
pub const L1_ROLLUP_ID: u64 = 0;

/// Separate deployer keeps CREATE addresses deterministic.
pub const TARGET_DEPLOYER: &str = ANVIL_KEY_3;
pub const INBOUND_USER: &str = ANVIL_KEY_2;
pub const OUTBOUND_USER: &str = ANVIL_KEY_4;

/// Shared cross-chain integration fixture and its spawned processes.
pub struct CrossChainWorld {
    pub node: NodeHandle,
    pub cfg: CrossChainConfig,
    pub dep: Deployment,
    pub l2_chain_id: u64,
    pub value_l2: Address,
    pub inbound_no_ret: Address,
    pub outbound_value: Address,
    pub outbound_no_ret: Address,
    pub recipient: Address,
    pub withdrawal_recipient: Address,
    pub setter_proxy: Address,
    pub deposit_proxy: Address,
    pub inbound_no_ret_proxy: Address,
    pub inbound_wrapper: Address,
    pub outbound_proxy: Address,
    pub outbound_no_ret_proxy: Address,
    pub withdrawal_proxy: Address,
    pub outbound_wrapper: Address,
    /// Present only in signer-mutation tests.
    pub prover_proxy: Option<ProverProxyHandle>,
    pub proof_signer: ProofSignerHandle,
    /// Present only in worlds from [`setup_cross_chain_with_builder_stub`].
    builder: Option<BundleStub>,
    _witness_dir: tempfile::TempDir,
    _datadir: FailureDatadir,
}

pub struct CrossChainEmptyCallWorld {
    pub world: CrossChainWorld,
    pub empty_call_l2: Address,
    pub empty_call_proxy: Address,
}

impl std::ops::Deref for CrossChainEmptyCallWorld {
    type Target = CrossChainWorld;

    fn deref(&self) -> &Self::Target {
        &self.world
    }
}

pub struct CrossChainReturnDataWorld {
    pub world: CrossChainWorld,
    pub return_data_wrapper: Address,
}

impl std::ops::Deref for CrossChainReturnDataWorld {
    type Target = CrossChainWorld;

    fn deref(&self) -> &Self::Target {
        &self.world
    }
}

pub struct CrossChainNestedSetterWorld {
    pub world: CrossChainWorld,
    pub nested_setter_inner: Address,
    pub nested_setter_outer: Address,
}

impl std::ops::Deref for CrossChainNestedSetterWorld {
    type Target = CrossChainWorld;

    fn deref(&self) -> &Self::Target {
        &self.world
    }
}

pub struct CrossChainOutboundReturnDataWorld {
    pub world: CrossChainWorld,
    pub return_data_wrapper: Address,
}

impl std::ops::Deref for CrossChainOutboundReturnDataWorld {
    type Target = CrossChainWorld;

    fn deref(&self) -> &Self::Target {
        &self.world
    }
}

/// A destination that reverts, reached through a source-side wrapper. Both
/// directions are wired so one fixture covers inbound and outbound.
pub struct CrossChainRevertWorld {
    pub world: CrossChainWorld,
    /// Reverting target on L2, called by `inbound_wrapper` on L1.
    pub reverting_target_l2: Address,
    pub inbound_wrapper: Address,
    /// Reverting target on L1, called by `outbound_wrapper` on L2.
    pub reverting_target_l1: Address,
    pub outbound_wrapper: Address,
}

impl std::ops::Deref for CrossChainRevertWorld {
    type Target = CrossChainWorld;

    fn deref(&self) -> &Self::Target {
        &self.world
    }
}

pub struct CrossChainCodelessWorld {
    pub world: CrossChainWorld,
    pub inbound_wrapper: Address,
    pub outbound_wrapper: Address,
}

impl std::ops::Deref for CrossChainCodelessWorld {
    type Target = CrossChainWorld;

    fn deref(&self) -> &Self::Target {
        &self.world
    }
}

impl CrossChainWorld {
    /// Collects node and signer state for settlement timeout failures.
    pub fn settlement_diagnostics(&self) -> String {
        let node_exit = self.node.exit_status();
        let signer_exit = self.proof_signer.exit_status();
        let proxy = self.prover_proxy.as_ref().map_or_else(
            || "none (composer dials the signer directly)".to_owned(),
            |proxy| {
                format!(
                    "{} attempts, {} attested, {} rejected",
                    proxy.attempts(),
                    proxy.successes(),
                    proxy.rejections(),
                )
            },
        );
        format!(
            "\n== settlement diagnostics ==\n\
             node exit: {node_exit:?} (None = still running)\n\
             signer exit: {signer_exit:?} (None = still running)\n\
             prover proxy: {proxy}\n\
             \n== node log, settlement lines ==\n{}\n\
             \n== node log, tail ==\n{}\n\
             \n== proof-signer log, tail ==\n{}\n",
            self.node.log_lines_matching(SETTLEMENT_LOG_MARKERS, 60),
            self.node.log_tail(40),
            self.proof_signer.log_tail(60),
        )
    }

    pub fn l1_rpc(&self) -> String {
        self.cfg.l1_rpc_url()
    }
    pub fn l1_xchain(&self) -> String {
        self.cfg.l1_xchain_url()
    }
    pub fn l2_xchain(&self) -> String {
        self.cfg.l2_xchain_url()
    }
    /// The L2 RPC for plain L2 transactions and reads: the composer's in pair
    /// topology.
    pub fn l2_rpc(&self) -> String {
        self.node.l2_rpc_url()
    }

    /// The sequencer's L2 RPC, for reads that go with its logs.
    pub fn sequencer_rpc(&self) -> String {
        self.node.sequencer_rpc_url()
    }

    /// Environment for an L1-derived follower of this world's composer.
    ///
    /// The follower talks to the composer's embedded L1 over RPC and must not
    /// reuse that process's bound HTTP, P2P, or cross-chain ports.
    pub fn follower_env(&self) -> Vec<(&'static str, String)> {
        self.cfg
            .env()
            .into_iter()
            .filter(|(key, _)| {
                !matches!(
                    *key,
                    "EEZ_L1_HTTP_PORT"
                        | "EEZ_L1_AUTH_PORT"
                        | "EEZ_L1_P2P_PORT"
                        | "EEZ_L1_XCHAIN_PORT"
                        | "EEZ_L2_XCHAIN_PORT"
                        | "EEZ_SEQUENCER_KEY"
                )
            })
            .map(|(key, mut value)| {
                if key == "EEZ_COMPOSER_EXPECT_EXTERNAL_BATCHES" {
                    value = "true".to_string();
                }
                (key, value)
            })
            .collect()
    }

    /// Select how the relay stub treats the composer's next bundles.
    pub async fn set_builder_mode(&self, mode: BuilderStubMode) -> Result<()> {
        self.builder
            .as_ref()
            .context(
                "world has no builder stub; start it with setup_cross_chain_with_builder_stub",
            )?
            .set_mode(mode)
            .await
    }

    /// Delay the relay stub's answer to each bundle, so the composer's verdict
    /// on it lags the L1 block it targets.
    pub async fn set_builder_ack_delay(&self, delay: Duration) -> Result<()> {
        self.builder
            .as_ref()
            .context(
                "world has no builder stub; start it with setup_cross_chain_with_builder_stub",
            )?
            .set_ack_delay(delay)
            .await
    }

    /// Starts an `eez-follower` named `name` that derives this world's chain
    /// from L1 alone, and waits for its RPC.
    ///
    /// # Errors
    ///
    /// The follower does not start.
    pub async fn start_l1_follower(&self, name: &str) -> Result<NodeHandle> {
        let cfg = NodeConfig {
            binary: NodeBinary::Follower,
            genesis_path: Some(self.cfg.l2_genesis.0.as_path()),
            ..Default::default()
        };
        let follower = NodeHandle::start(name, &cfg, &self.follower_env()).await?;
        follower
            .wait_for_rpc(&follower.l2_rpc_url(), SETUP_TIMEOUT, "L2 RPC")
            .await?;
        Ok(follower)
    }

    /// Starts recording [`Traffic`] through this world from the balances its
    /// deposits and withdrawals pay into now.
    ///
    /// # Errors
    ///
    /// A balance read fails.
    pub async fn traffic(&self) -> Result<Traffic> {
        Ok(Traffic {
            pure_l2: Vec::new(),
            outbound: Vec::new(),
            inbound: Vec::new(),
            deposited: U256::ZERO,
            withdrawn: U256::ZERO,
            recipient_before: l2_balance(&self.l2_rpc(), self.recipient).await?,
            withdrawal_before: l2_balance(&self.l1_rpc(), self.withdrawal_recipient).await?,
            inbound_nonce: onchain_nonce(&self.l1_rpc(), INBOUND_USER).await?,
            outbound_nonce: onchain_nonce(&self.l2_rpc(), OUTBOUND_USER).await?,
        })
    }
}

/// Pure L2 transfers, deposits and withdrawals a test sends through a
/// [`CrossChainWorld`], and the checks that each landed once: every L2 and
/// L1 tx in one canonical block, and each deposit and withdrawal paying its
/// recipient its value once. Every deposit and withdrawal has a value of its
/// own, a power of two, so a recipient's balance tells which landed; the
/// withdrawals' are far below the deposits', which fund them on L1.
pub struct Traffic {
    pure_l2: Vec<alloy_primitives::TxHash>,
    outbound: Vec<alloy_primitives::TxHash>,
    inbound: Vec<alloy_primitives::TxHash>,
    deposited: U256,
    withdrawn: U256,
    recipient_before: U256,
    withdrawal_before: U256,
    inbound_nonce: u64,
    outbound_nonce: u64,
}

impl Traffic {
    /// The first deposit; each later one doubles it.
    const DEPOSIT: u64 = 1_000_000_000_000_000;
    /// The first withdrawal; each later one doubles it.
    const WITHDRAWAL: u64 = Self::DEPOSIT >> 8;

    /// Sends a pure L2 transfer of 1 wei from `key` to the L2 RPC `rpc`.
    ///
    /// # Errors
    ///
    /// The RPC refuses it.
    pub async fn send_l2(&mut self, rpc: &str, key: &str) -> Result<alloy_primitives::TxHash> {
        let hash = send_l2_value_transfer(rpc, key, ANVIL_ADDR_3, U256::from(1u64))
            .await
            .with_context(|| format!("send a pure L2 tx to {rpc}"))?;
        self.pure_l2.push(hash);
        Ok(hash)
    }

    /// Sends a deposit from [`INBOUND_USER`] to the world's deposit proxy
    /// through the L1 front at `front`.
    ///
    /// # Errors
    ///
    /// The front refuses it.
    pub async fn send_deposit(
        &mut self,
        w: &CrossChainWorld,
        front: &str,
    ) -> Result<alloy_primitives::TxHash> {
        let value = U256::from(Self::DEPOSIT) << self.inbound.len();
        let hash = sign_and_send(
            front,
            INBOUND_USER,
            DEV_CHAIN_ID,
            self.inbound_nonce,
            Some(w.deposit_proxy),
            value,
            Vec::new(),
            600_000,
        )
        .await
        .with_context(|| format!("send a deposit to {front}"))?;
        self.inbound_nonce += 1;
        self.deposited += value;
        self.inbound.push(hash);
        Ok(hash)
    }

    /// Sends a withdrawal from [`OUTBOUND_USER`] to the world's withdrawal
    /// proxy through the L2 front at `front`, once the rollup's ether on L1
    /// covers it: until a deposit settles there, a withdrawal is underfunded.
    ///
    /// # Errors
    ///
    /// No deposit funds it in time, or the front refuses it.
    pub async fn send_withdrawal(
        &mut self,
        w: &CrossChainWorld,
        front: &str,
    ) -> Result<alloy_primitives::TxHash> {
        let value = U256::from(Self::WITHDRAWAL) << self.outbound.len();
        let l1_rpc = w.l1_rpc();
        wait_for(SETTLE_TIMEOUT, || async {
            let funds = rollup_ether_balance(&l1_rpc, w.cfg.eez_address, w.cfg.rollup_id).await?;
            Ok((funds >= value).then_some(()))
        })
        .await
        .context("no deposit funded the rollup's ether on L1 for a withdrawal")?;
        let hash = sign_and_send(
            front,
            OUTBOUND_USER,
            w.l2_chain_id,
            self.outbound_nonce,
            Some(w.withdrawal_proxy),
            value,
            Vec::new(),
            900_000,
        )
        .await
        .with_context(|| format!("send a withdrawal to {front}"))?;
        self.outbound_nonce += 1;
        self.withdrawn += value;
        self.outbound.push(hash);
        Ok(hash)
    }

    /// Waits until every tx sent succeeded, read at the L2 RPC `l2_rpc`, and
    /// the deposits' and withdrawals' recipients hold exactly what they
    /// paid, and L1's commitment is `l2_rpc`'s safe block.
    ///
    /// # Errors
    ///
    /// A tx reverted, or not all of it settled within `timeout`.
    pub async fn wait_settled(
        &self,
        w: &CrossChainWorld,
        l2_rpc: &str,
        timeout: Duration,
    ) -> Result<()> {
        let l1_rpc = w.l1_rpc();
        wait_for(timeout, || async {
            for (rpc, hashes) in [
                (l1_rpc.as_str(), &self.inbound),
                (l2_rpc, &self.outbound),
                (l2_rpc, &self.pure_l2),
            ] {
                for hash in hashes {
                    match receipt_ok(rpc, *hash).await? {
                        None => return Ok(None),
                        Some(true) => {}
                        Some(false) => bail!("tx {hash} reverted at {rpc}"),
                    }
                }
            }
            let credited = l2_balance(l2_rpc, w.recipient)
                .await?
                .saturating_sub(self.recipient_before);
            let paid = l2_balance(&l1_rpc, w.withdrawal_recipient)
                .await?
                .saturating_sub(self.withdrawal_before);
            ensure!(
                credited <= self.deposited && paid <= self.withdrawn,
                "paid out more than sent: {credited} of {} deposited, {paid} of {} withdrawn",
                self.deposited,
                self.withdrawn
            );
            let commitment = rollup_commitment(&l1_rpc, w.cfg.eez_address, w.cfg.rollup_id).await?;
            Ok((credited == self.deposited
                && paid == self.withdrawn
                && safe_block_hash(l2_rpc).await? == Some(commitment))
            .then_some(()))
        })
        .await
        .with_context(|| {
            format!(
                "the traffic did not settle: {} deposits of {} wei, {} withdrawals of {} wei",
                self.inbound.len(),
                self.deposited,
                self.outbound.len(),
                self.withdrawn
            )
        })
    }

    /// Fails unless each L2 tx sent is in exactly one canonical block of the
    /// L2 RPC `l2_rpc`, and each deposit in exactly one of `w`'s L1.
    ///
    /// # Errors
    ///
    /// A tx is in no block or in several, or a read fails.
    pub async fn assert_landed_once(&self, w: &CrossChainWorld, l2_rpc: &str) -> Result<()> {
        let l2: Vec<B256> = self.pure_l2.iter().chain(&self.outbound).copied().collect();
        group::assert_landed_once(l2_rpc, &l2).await?;
        group::assert_landed_once(&w.l1_rpc(), &self.inbound).await
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ScenarioDirection {
    Inbound,
    Outbound,
}

#[derive(Clone, Debug)]
pub struct ScenarioCall {
    pub to: Address,
    pub value: U256,
    pub data: Vec<u8>,
    pub gas_limit: u64,
}

impl ScenarioCall {
    pub fn new(to: Address, data: Vec<u8>) -> Self {
        Self {
            to,
            value: U256::ZERO,
            data,
            gas_limit: 900_000,
        }
    }

    /// Set the value bridged by this call.
    #[must_use]
    pub fn with_value(mut self, value: impl IntoTestU256) -> Self {
        self.value = value.into_test_u256();
        self
    }

    #[must_use]
    pub const fn with_gas_limit(mut self, gas_limit: u64) -> Self {
        self.gas_limit = gas_limit;
        self
    }
}

pub trait IntoTestU256 {
    fn into_test_u256(self) -> U256;
}

impl IntoTestU256 for U256 {
    fn into_test_u256(self) -> U256 {
        self
    }
}

impl IntoTestU256 for u64 {
    fn into_test_u256(self) -> U256 {
        U256::from(self)
    }
}

// Represent a `bytes32` getter result as a single word.
impl IntoTestU256 for B256 {
    fn into_test_u256(self) -> U256 {
        U256::from_be_bytes(self.0)
    }
}

pub fn setter_call(proxy: Address, value: impl IntoTestU256) -> ScenarioCall {
    ScenarioCall::new(
        proxy,
        IValue::setValueCall {
            v: value.into_test_u256(),
        }
        .abi_encode(),
    )
}

/// A labeled single-word state read.
#[derive(Clone, Debug)]
pub struct StateRead {
    target: Address,
    calldata: Vec<u8>,
    label: String,
}

/// Read `Value.value()`.
pub fn value_read(contract: Address) -> StateRead {
    call_read(contract, "value()", IValue::valueCall {}.abi_encode())
}

/// Define a state read for a getter that returns one word.
pub fn call_read(target: Address, label: impl Into<String>, calldata: Vec<u8>) -> StateRead {
    StateRead {
        target,
        calldata,
        label: label.into(),
    }
}

#[derive(Clone, Copy, Debug)]
enum StateSide {
    L1,
    L2,
}

#[derive(Clone, Debug)]
struct StateExpectation {
    side: StateSide,
    read: StateRead,
    expected: U256,
}

// Execute a state read and decode its first 32-byte word.
pub async fn read_state_word(rpc_url: &str, read: &StateRead) -> Result<U256> {
    let provider = ProviderBuilder::new().connect_http(rpc_url.parse()?);
    let returned = provider
        .call(
            TransactionRequest::default()
                .to(read.target)
                .input(Bytes::from(read.calldata.clone()).into()),
        )
        .await
        .with_context(|| format!("eth_call {} on {}", read.label, read.target))?;
    let word: [u8; 32] = returned
        .get(..32)
        .and_then(|w| w.try_into().ok())
        .ok_or_else(|| {
            anyhow!(
                "{} on {} returned {} bytes; expected at least one word",
                read.label,
                read.target,
                returned.len()
            )
        })?;
    Ok(U256::from_be_bytes(word))
}

#[derive(Clone, Debug)]
struct ExecutedScenarioAction {
    direction: ScenarioDirection,
    value: U256,
    nonce: u64,
    hash: alloy_primitives::TxHash,
}

#[derive(Debug)]
struct StandardOracleSnapshot {
    signal_cursor: SignalCursor,
    execution_events: Vec<L2ExecutionEvent>,
    safe: Option<(u64, B256)>,
    finalized: Option<(u64, B256)>,
    rollup_ether_balance: U256,
    eez_contract_balance: U256,
    inbound_nonce: u64,
    outbound_nonce: u64,
    grid_residue: Option<u64>,
}

impl StandardOracleSnapshot {
    async fn capture(world: &CrossChainWorld) -> Result<Self> {
        let l1_rpc = world.l1_rpc();
        // The sequencer's: the chain the oracle checks.
        let l2_rpc = world.sequencer_rpc();
        let prior_signals = world.node.signals_since(SignalCursor::START)?;
        let grid_residue = prior_signals.iter().rev().find_map(|signal| {
            signal
                .fields
                .get("sync_height")
                .and_then(serde_json::Value::as_u64)
                .map(|height| height % CROSS_CHAIN_SYNC_INTERVAL)
        });
        // Bracket the log cursor with identical L1 histories. If a settlement
        // lands across the cursor read, the history changes and we retry.
        let mut aligned_boundary = None;
        for _ in 0..10 {
            let before = all_l2_execution_events(
                &l1_rpc,
                world.cfg.eez_address,
                world.cfg.rollup_id,
                world.dep.deploy_block,
            )
            .await?;
            let cursor = world.node.signal_cursor()?;
            let after = all_l2_execution_events(
                &l1_rpc,
                world.cfg.eez_address,
                world.cfg.rollup_id,
                world.dep.deploy_block,
            )
            .await?;
            if before == after {
                aligned_boundary = Some((after, cursor));
                break;
            }
        }
        let (execution_events, signal_cursor) = aligned_boundary.ok_or_else(|| {
            anyhow!("could not align L1 execution history with the node signal stream")
        })?;
        Ok(Self {
            execution_events,
            signal_cursor,
            safe: block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Safe).await?,
            finalized: block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Finalized).await?,
            rollup_ether_balance: rollup_ether_balance(
                &l1_rpc,
                world.cfg.eez_address,
                world.cfg.rollup_id,
            )
            .await?,
            eez_contract_balance: account_balance(&l1_rpc, world.cfg.eez_address).await?,
            inbound_nonce: onchain_nonce(&l1_rpc, INBOUND_USER).await?,
            outbound_nonce: onchain_nonce(&l2_rpc, OUTBOUND_USER).await?,
            grid_residue,
        })
    }

    async fn assert_after(
        &self,
        world: &CrossChainWorld,
        actions: &[ExecutedScenarioAction],
        expect_settled: bool,
        scenario_name: &str,
    ) -> Result<()> {
        world.node.assert_no_divergence_failure_logs();

        let l1_rpc = world.l1_rpc();
        let l2_rpc = world.sequencer_rpc();
        let records = world.node.signals_since(self.signal_cursor)?;
        let has_reorg = records.iter().any(|record| {
            matches!(
                record.name.as_str(),
                signals::L1_REORG_DETECTED
                    | signals::DERIVER_REORG_RETREATED
                    | signals::DERIVER_REORG_NOOP
            )
        });
        if records
            .iter()
            .any(|record| FATAL_SIGNALS.contains(&record.name.as_str()))
        {
            bail!("{scenario_name}: node emitted a divergence, fatal, or panic signal");
        }
        // The scenario runner only submits valid calls, so any eviction is a bug.
        if records.iter().any(|record| {
            matches!(
                record.name.as_str(),
                signals::TX_POISON_EVICTED | signals::TX_NONCE_CHAIN_EVICTED
            )
        }) {
            bail!("{scenario_name}: a valid scenario transaction was evicted");
        }

        let safe = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Safe).await?;
        let finalized = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Finalized).await?;
        if let (Some(before), Some(after)) = (self.safe, safe)
            && after.0 < before.0
            && !has_reorg
        {
            bail!(
                "{scenario_name}: safe head retreated {} -> {} without an L1 reorg signal",
                before.0,
                after.0
            );
        }
        if let (Some(before), Some(after)) = (self.safe, safe)
            && after.0 >= before.0
        {
            let canonical_before =
                block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(before.0)).await?;
            if canonical_before.map(|(_, hash)| hash) != Some(before.1) && !has_reorg {
                bail!(
                    "{scenario_name}: captured safe block {} at height {} left the canonical ancestry without an L1 reorg signal; canonical block is {:?}",
                    before.1,
                    before.0,
                    canonical_before,
                );
            }
        }
        if let (Some(before), Some(after)) = (self.finalized, finalized)
            && after.0 < before.0
        {
            bail!(
                "{scenario_name}: finalized head retreated {} -> {}",
                before.0,
                after.0
            );
        }
        if let (Some(before), Some(after)) = (self.finalized, finalized)
            && after.0 >= before.0
        {
            let canonical_before =
                block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(before.0)).await?;
            if canonical_before.map(|(_, hash)| hash) != Some(before.1) {
                bail!(
                    "{scenario_name}: captured finalized block {} at height {} left the canonical ancestry; canonical block is {:?}",
                    before.1,
                    before.0,
                    canonical_before,
                );
            }
        }

        let mut observed_safe = self.safe.map(|head| head.0).unwrap_or(0);
        let mut reorg_authorized = false;
        let mut observed_finalized = self.finalized.map(|head| head.0).unwrap_or(0);
        let mut settlement_points = Vec::new();
        let mut grid_residue = self.grid_residue;
        for record in &records {
            match record.name.as_str() {
                signals::L1_REORG_DETECTED
                | signals::DERIVER_REORG_RETREATED
                | signals::DERIVER_REORG_NOOP => reorg_authorized = true,
                signals::DERIVER_SAFE_ADVANCED => {
                    let next = record.u64("to_block")?;
                    if next < observed_safe && !reorg_authorized {
                        bail!(
                            "{scenario_name}: safe signal retreated {observed_safe} -> {next} without an L1 reorg signal"
                        );
                    }
                    observed_safe = next;
                    reorg_authorized = false;
                    settlement_points.push((
                        record.u64("applied_entries")? as usize,
                        record.b256("l1_settled_commitment")?,
                        record.b256("new_safe_hash")?,
                        record.u64("l1_block_number")?,
                        record.b256("tx_hash")?,
                    ));
                }
                signals::DERIVER_FINALIZED_ADVANCED => {
                    let next = record.u64("l2_finalized")?;
                    if next < observed_finalized {
                        bail!(
                            "{scenario_name}: finalized signal retreated {observed_finalized} -> {next}"
                        );
                    }
                    observed_finalized = next;
                }
                signals::COMPOSER_BUNDLE_DISPATCHED
                | signals::COMPOSER_PHASE1_BUNDLE_DISPATCHED
                | signals::DERIVER_SYNC_BLOCK_BUILT => {
                    assert_sync_grid(record, &mut grid_residue, scenario_name)?;
                }
                _ => {}
            }
        }

        let execution_events = all_l2_execution_events(
            &l1_rpc,
            world.cfg.eez_address,
            world.cfg.rollup_id,
            world.dep.deploy_block,
        )
        .await?;
        if execution_events.len() < self.execution_events.len() {
            bail!("{scenario_name}: L2ExecutionPerformed history retreated");
        }
        for (applied, l1_settled, l2_safe_hash, l1_block_number, batch_tx_hash) in settlement_points
        {
            if l1_settled != l2_safe_hash {
                bail!(
                    "{scenario_name}: L1 settled commitment {l1_settled} != L2 safe block hash {l2_safe_hash}"
                );
            }
            // A signal can be written after the snapshot cursor even though its
            // L1 event was already captured. Bind the signal to its immutable L1
            // block instead of assuming the independently sampled streams share
            // an index boundary. The event may be in a different transaction
            // from `batch_tx_hash`: deferred inbound execution emits it from the
            // bundled user transaction rather than postBatch.
            let endpoint = execution_events
                .iter()
                .rfind(|event| {
                    event.block_number == l1_block_number && event.root == l1_settled
                })
                .ok_or_else(|| {
                    anyhow!(
                        "{scenario_name}: batch {batch_tx_hash} reported L1 settled commitment {l1_settled}, but L1 block {l1_block_number} has no matching L2ExecutionPerformed event"
                    )
                })?;

            // A delayed signal for an event already present at capture belongs
            // to the pre-scenario boundary and must not be charged to this run.
            if self.execution_events.contains(endpoint) {
                continue;
            }

            let events_through_endpoint = execution_events
                .iter()
                .filter(|event| {
                    event.block_number == l1_block_number && event.log_index <= endpoint.log_index
                })
                .count();
            if events_through_endpoint < applied {
                bail!(
                    "{scenario_name}: batch {batch_tx_hash} reported {applied} applied entries, but its endpoint is only event {events_through_endpoint} in L1 block {l1_block_number} (emitted by {})",
                    endpoint.transaction_hash,
                );
            }
        }
        if safe.is_some() && expect_settled {
            let committed =
                rollup_commitment(&l1_rpc, world.cfg.eez_address, world.cfg.rollup_id).await?;
            let safe_root = safe_block_hash(&l2_rpc)
                .await?
                .ok_or_else(|| anyhow!("{scenario_name}: safe L2 block is absent"))?;
            if committed != safe_root {
                bail!("{scenario_name}: L1 commitment != L2 safe block hash");
            }
        }

        assert_action_and_nonce_invariants(self, world, actions, scenario_name).await?;
        if expect_settled {
            assert_value_conservation(self, world, actions, scenario_name).await?;
        }
        Ok(())
    }
}

fn assert_sync_grid(
    record: &NodeSignal,
    residue: &mut Option<u64>,
    scenario_name: &str,
) -> Result<()> {
    let height = record.u64("sync_height")?;
    let actual = height % CROSS_CHAIN_SYNC_INTERVAL;
    match *residue {
        Some(expected) if expected != actual => bail!(
            "{scenario_name}: sync block {height} is off the deterministic K={CROSS_CHAIN_SYNC_INTERVAL} grid (residue {actual}, expected {expected})"
        ),
        None => *residue = Some(actual),
        _ => {}
    }
    Ok(())
}

async fn assert_action_and_nonce_invariants(
    before: &StandardOracleSnapshot,
    world: &CrossChainWorld,
    actions: &[ExecutedScenarioAction],
    scenario_name: &str,
) -> Result<()> {
    let mut hashes = HashSet::with_capacity(actions.len());
    let mut inbound = before.inbound_nonce;
    let mut outbound = before.outbound_nonce;
    for action in actions {
        if !hashes.insert(action.hash) {
            bail!("{scenario_name}: action hash {} was reused", action.hash);
        }
        let expected = match action.direction {
            ScenarioDirection::Inbound => &mut inbound,
            ScenarioDirection::Outbound => &mut outbound,
        };
        if action.nonce != *expected {
            bail!(
                "{scenario_name}: {:?} sender nonce {} was reused or skipped; expected {}",
                action.direction,
                action.nonce,
                *expected
            );
        }
        *expected += 1;
    }
    // Exact, not `>=`: these actors are scenario-private, so any nonce the
    // scenario did not submit is unaccounted-for activity.
    let actual_inbound = onchain_nonce(&world.l1_rpc(), INBOUND_USER).await?;
    let actual_outbound = onchain_nonce(&world.sequencer_rpc(), OUTBOUND_USER).await?;
    if actual_inbound != inbound || actual_outbound != outbound {
        bail!(
            "{scenario_name}: sender nonces are {actual_inbound}/{actual_outbound}, expected {inbound}/{outbound}"
        );
    }
    Ok(())
}

async fn assert_value_conservation(
    before: &StandardOracleSnapshot,
    world: &CrossChainWorld,
    actions: &[ExecutedScenarioAction],
    scenario_name: &str,
) -> Result<()> {
    let mut inbound = U256::ZERO;
    let mut outbound = U256::ZERO;
    for action in actions {
        match action.direction {
            ScenarioDirection::Inbound => inbound += action.value,
            ScenarioDirection::Outbound => outbound += action.value,
        }
    }
    let after =
        rollup_ether_balance(&world.l1_rpc(), world.cfg.eez_address, world.cfg.rollup_id).await?;
    if before.rollup_ether_balance + inbound != after + outbound {
        bail!(
            "{scenario_name}: bridged value was not conserved (before={}, inbound={}, after={}, outbound={})",
            before.rollup_ether_balance,
            inbound,
            after,
            outbound
        );
    }
    let contract_balance = account_balance(&world.l1_rpc(), world.cfg.eez_address).await?;
    if contract_balance < after
        || contract_balance + outbound < before.eez_contract_balance + inbound
    {
        bail!("{scenario_name}: L1 EEZ balance no longer backs bridged rollup funds");
    }
    Ok(())
}

/// Declarative cross-chain case. Calls and state oracles are data, so a matrix
/// can be expressed as a `Vec<Scenario>` and run by [`run_scenarios`].
#[derive(Debug)]
pub struct Scenario {
    name: String,
    calls: Vec<(ScenarioDirection, ScenarioCall)>,
    states: Vec<StateExpectation>,
    expect_settled: bool,
}

impl Scenario {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            calls: Vec::new(),
            states: Vec::new(),
            expect_settled: false,
        }
    }

    #[must_use]
    pub fn inbound(mut self, call: ScenarioCall) -> Self {
        self.calls.push((ScenarioDirection::Inbound, call));
        self
    }

    #[must_use]
    pub fn outbound(mut self, call: ScenarioCall) -> Self {
        self.calls.push((ScenarioDirection::Outbound, call));
        self
    }

    #[must_use]
    pub fn expect_l2_state(mut self, read: StateRead, expected: impl IntoTestU256) -> Self {
        self.states.push(StateExpectation {
            side: StateSide::L2,
            read,
            expected: expected.into_test_u256(),
        });
        self
    }

    #[must_use]
    pub fn expect_l1_state(mut self, read: StateRead, expected: impl IntoTestU256) -> Self {
        self.states.push(StateExpectation {
            side: StateSide::L1,
            read,
            expected: expected.into_test_u256(),
        });
        self
    }

    #[must_use]
    pub const fn expect_settled_fully(mut self) -> Self {
        self.expect_settled = true;
        self
    }

    pub async fn run(self, world: &CrossChainWorld) -> Result<()> {
        let l1_rpc = world.l1_rpc();
        // Cross-chain calls enter through the composer's fronts; every L2
        // read here is the sequencer's, the chain the oracle checks.
        let l2_rpc = world.sequencer_rpc();
        let oracle = StandardOracleSnapshot::capture(world).await?;
        let mut actions = Vec::with_capacity(self.calls.len());
        for (direction, call) in self.calls {
            let (ingress, receipt_rpc, key, chain_id) = match direction {
                ScenarioDirection::Inbound => (
                    world.l1_xchain(),
                    l1_rpc.as_str(),
                    INBOUND_USER,
                    DEV_CHAIN_ID,
                ),
                ScenarioDirection::Outbound => (
                    world.l2_xchain(),
                    l2_rpc.as_str(),
                    OUTBOUND_USER,
                    world.l2_chain_id,
                ),
            };
            let nonce = onchain_nonce(receipt_rpc, key).await?;
            let hash = sign_and_send(
                &ingress,
                key,
                chain_id,
                nonce,
                Some(call.to),
                call.value,
                call.data,
                call.gas_limit,
            )
            .await
            .with_context(|| format!("{}: submit {direction:?} call", self.name))?;
            let succeeded = wait_for(SETTLE_TIMEOUT, || async {
                receipt_ok(receipt_rpc, hash).await
            })
            .await
            .with_context(|| format!("{}: {direction:?} call was not mined", self.name))?;
            if !succeeded {
                bail!("{}: {direction:?} call reverted", self.name);
            }
            actions.push(ExecutedScenarioAction {
                direction,
                value: call.value,
                nonce,
                hash,
            });
        }

        for expectation in &self.states {
            let rpc = match expectation.side {
                StateSide::L1 => l1_rpc.as_str(),
                StateSide::L2 => l2_rpc.as_str(),
            };
            let converged = wait_for(SETTLE_TIMEOUT, || async {
                Ok(
                    (read_state_word(rpc, &expectation.read).await? == expectation.expected)
                        .then_some(()),
                )
            })
            .await;
            // Include the last observed value when a state expectation times out.
            if converged.is_err() {
                let actual = read_state_word(rpc, &expectation.read).await;
                bail!(
                    "{}: {:?} {} on {} is {:?}, expected {}",
                    self.name,
                    expectation.side,
                    expectation.read.label,
                    expectation.read.target,
                    actual,
                    expectation.expected,
                );
            }
        }

        if self.expect_settled {
            wait_for(SETTLE_TIMEOUT, || async {
                let committed =
                    rollup_commitment(&l1_rpc, world.cfg.eez_address, world.cfg.rollup_id).await?;
                let safe = safe_block_hash(&l2_rpc).await?;
                Ok(safe.filter(|root| *root == committed).map(|_| ()))
            })
            .await
            .with_context(|| {
                format!("{}: committed and safe roots did not reconcile", self.name)
            })?;
        }

        oracle
            .assert_after(world, &actions, self.expect_settled, &self.name)
            .await?;
        world
            .node
            .wait_for_pair_convergence(PAIR_CONVERGENCE_TIMEOUT)
            .await
            .with_context(|| format!("{}: the pair did not converge", self.name))
    }
}

pub async fn run_scenarios(
    world: &CrossChainWorld,
    scenarios: impl IntoIterator<Item = Scenario>,
) -> Result<()> {
    for scenario in scenarios {
        scenario.run(world).await?;
    }
    Ok(())
}

/// Start the shared cross-chain fixture.
pub async fn setup_cross_chain() -> Result<CrossChainWorld> {
    setup_cross_chain_inner(None, None, &[], false, (0, 0)).await
}

/// Start the fixture with the composer's bundles routed through the relay stub,
/// and the composer as the overlay seed (see [`overlay_seed`]).
/// The stub forwards only single-transaction bundles, so inbound calls cannot settle here.
pub async fn setup_cross_chain_with_builder_stub() -> Result<CrossChainWorld> {
    setup_cross_chain_inner(None, None, &[], true, (0, 0)).await
}

/// Start the fixture with additional node environment variables.
pub async fn setup_cross_chain_with_env(
    extra_env: &[(&'static str, String)],
) -> Result<CrossChainWorld> {
    setup_cross_chain_inner(None, None, extra_env, false, (0, 0)).await
}

/// Starts the fixture with its composer node run as a group of `sequencers`
/// sequencers, the last `held_back` of them not started
/// ([`NodeConfig::held_back`]), and one composer process
/// ([`NodeConfig::sequencers`]), each member started with `extra_env` too.
pub async fn setup_cross_chain_group(
    sequencers: usize,
    held_back: usize,
    extra_env: &[(&'static str, String)],
) -> Result<CrossChainWorld> {
    setup_cross_chain_inner(None, None, extra_env, false, (sequencers, held_back)).await
}

/// Starts the fixture with a mutation proxy and expected attester override.
pub async fn setup_cross_chain_proxied(
    mutation: ProverMutation,
    attester: Address,
) -> Result<CrossChainWorld> {
    setup_cross_chain_inner(Some(mutation), Some(attester), &[], false, (0, 0)).await
}

pub async fn setup_cross_chain_empty_call() -> Result<CrossChainEmptyCallWorld> {
    let world = setup_cross_chain().await?;
    let l1_rpc = world.l1_rpc();
    let l2_rpc = world.l2_rpc();
    let empty_call_l2 = deploy_empty_call(&l2_rpc, TARGET_DEPLOYER, world.l2_chain_id).await?;
    let empty_call_proxy = create_cross_chain_proxy(
        &l1_rpc,
        world.cfg.deployer_key,
        world.cfg.eez_address,
        empty_call_l2,
        world.cfg.rollup_id,
    )
    .await?;

    Ok(CrossChainEmptyCallWorld {
        world,
        empty_call_l2,
        empty_call_proxy,
    })
}

pub async fn setup_cross_chain_return_data() -> Result<CrossChainReturnDataWorld> {
    let world = setup_cross_chain().await?;
    let l1_rpc = world.l1_rpc();
    let l2_rpc = world.l2_rpc();
    let return_data_l2 = deploy_return_data(&l2_rpc, TARGET_DEPLOYER, world.l2_chain_id).await?;
    let return_data_proxy = create_cross_chain_proxy(
        &l1_rpc,
        world.cfg.deployer_key,
        world.cfg.eez_address,
        return_data_l2,
        world.cfg.rollup_id,
    )
    .await?;
    let return_data_wrapper =
        deploy_return_data_wrapper(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, return_data_proxy)
            .await?;

    Ok(CrossChainReturnDataWorld {
        world,
        return_data_wrapper,
    })
}

pub async fn setup_cross_chain_nested_setter() -> Result<CrossChainNestedSetterWorld> {
    let world = setup_cross_chain().await?;
    let l1_rpc = world.l1_rpc();
    let nested_setter_inner =
        deploy_nested_setter_inner(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, world.setter_proxy)
            .await?;
    let nested_setter_outer =
        deploy_nested_setter_outer(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, nested_setter_inner)
            .await?;

    Ok(CrossChainNestedSetterWorld {
        world,
        nested_setter_inner,
        nested_setter_outer,
    })
}

pub async fn setup_cross_chain_outbound_return_data() -> Result<CrossChainOutboundReturnDataWorld> {
    let world = setup_cross_chain().await?;
    let l1_rpc = world.l1_rpc();
    let l2_rpc = world.l2_rpc();
    let return_data_l1 = deploy_return_data(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID).await?;
    let return_data_proxy =
        create_l2_cross_chain_proxy(&l2_rpc, TARGET_DEPLOYER, return_data_l1, 0).await?;
    let return_data_wrapper = deploy_return_data_wrapper(
        &l2_rpc,
        TARGET_DEPLOYER,
        world.l2_chain_id,
        return_data_proxy,
    )
    .await?;

    Ok(CrossChainOutboundReturnDataWorld {
        world,
        return_data_wrapper,
    })
}

pub async fn setup_cross_chain_reverting() -> Result<CrossChainRevertWorld> {
    let world = setup_cross_chain().await?;
    let l1_rpc = world.l1_rpc();
    let l2_rpc = world.l2_rpc();

    let reverting_target_l2 =
        deploy_reverting_target(&l2_rpc, TARGET_DEPLOYER, world.l2_chain_id).await?;
    let inbound_proxy = create_cross_chain_proxy(
        &l1_rpc,
        world.cfg.deployer_key,
        world.cfg.eez_address,
        reverting_target_l2,
        world.cfg.rollup_id,
    )
    .await?;
    let inbound_wrapper =
        deploy_revert_bubble_wrapper(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, inbound_proxy).await?;

    let reverting_target_l1 =
        deploy_reverting_target(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID).await?;
    let outbound_proxy =
        create_l2_cross_chain_proxy(&l2_rpc, TARGET_DEPLOYER, reverting_target_l1, L1_ROLLUP_ID)
            .await?;
    let outbound_wrapper =
        deploy_revert_bubble_wrapper(&l2_rpc, TARGET_DEPLOYER, world.l2_chain_id, outbound_proxy)
            .await?;

    Ok(CrossChainRevertWorld {
        world,
        reverting_target_l2,
        inbound_wrapper,
        reverting_target_l1,
        outbound_wrapper,
    })
}

pub async fn setup_cross_chain_codeless() -> Result<CrossChainCodelessWorld> {
    let world = setup_cross_chain().await?;
    let l1_rpc = world.l1_rpc();
    let l2_rpc = world.l2_rpc();
    let inbound_wrapper =
        deploy_return_data_wrapper(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, world.deposit_proxy)
            .await?;
    let outbound_wrapper = deploy_return_data_wrapper(
        &l2_rpc,
        TARGET_DEPLOYER,
        world.l2_chain_id,
        world.withdrawal_proxy,
    )
    .await?;

    Ok(CrossChainCodelessWorld {
        world,
        inbound_wrapper,
        outbound_wrapper,
    })
}

async fn setup_cross_chain_inner(
    mutation: Option<ProverMutation>,
    attester_override: Option<Address>,
    extra_env: &[(&'static str, String)],
    builder_stub: bool,
    (sequencers, held_back): (usize, usize),
) -> Result<CrossChainWorld> {
    let mut cfg = CrossChainConfig::new()?;
    let signer_attester = signer_address(cfg.attester_key)?;
    let proof_signer = ProofSignerHandle::spawn(&ProofSignerConfig {
        chain_config: &cfg.l2_genesis.0,
        rollup_id: cfg.rollup_id,
        signer_key: cfg.attester_key,
        vkey: signer_address(cfg.attester_key)?.into_word(),
        proof_system: cfg.proof_system_address,
    })
    .await?;
    let prover_proxy = match mutation {
        Some(mutation) => {
            Some(ProverProxyHandle::spawn(proof_signer.endpoint().to_owned(), mutation).await?)
        }
        None => None,
    };
    let prover_url = prover_proxy
        .as_ref()
        .map_or(proof_signer.endpoint(), ProverProxyHandle::endpoint);
    let attester = attester_override.unwrap_or(signer_attester);
    let witness_dir = tempfile::tempdir().context("witness DB tempdir")?;
    let mut datadir = FailureDatadir::new("eez-cross-chain")?;
    let builder = if builder_stub {
        Some(BundleStub::spawn(PortLease::tcp(), &cfg.l1_rpc_url(), true).await?)
    } else {
        None
    };
    let mut env = cfg.env();
    env.extend([
        ("EEZ_PROVER_URL", prover_url.to_string()),
        ("EEZ_ATTESTER_ADDRESS", format!("{attester:#x}")),
        (
            "EEZ_WITNESS_DB_PATH",
            witness_dir.path().to_string_lossy().into_owned(),
        ),
    ]);
    if let Some(builder) = &builder {
        env.push(("EEZ_L1_BUILDER_RPC_URL", builder.url.clone()));
    }
    // Before the assertion below, so caller-supplied vars are checked too.
    env.extend_from_slice(extra_env);
    assert!(
        !env.iter().any(|(name, _)| *name == "EEZ_PROOF_SIGNER_KEY"),
        "remote composer environment must not contain the proof-signer key",
    );
    let mut node_cfg = NodeConfig {
        sequencers,
        held_back,
        ..Default::default()
    };
    if builder_stub {
        overlay_seed(&mut node_cfg, &mut env);
    }
    let node = NodeHandle::spawn_with_reservations(
        "node",
        datadir.path(),
        &node_cfg,
        &env,
        cfg.take_port_leases(),
    )
    .await?;
    let l1_rpc = cfg.l1_rpc_url();
    let l2_rpc = node.l2_rpc_url();

    let recipient: Address = address!("0x2222222222222222222222222222222222222222");
    let withdrawal_recipient: Address = address!("0x3333333333333333333333333333333333333333");

    node.wait_for_rpc(&l1_rpc, SETUP_TIMEOUT, "embedded L1 RPC")
        .await?;
    let dep = deploy_protocol_dev(
        &l1_rpc,
        cfg.deployer_key,
        cfg.attester_key,
        cfg.initial_state,
    )
    .await?;
    if dep.eez_address != cfg.eez_address {
        bail!("EEZ address not deterministic");
    }
    if dep.rollup_id != cfg.rollup_id {
        bail!(
            "unexpected rollup id: deployed {}, expected {}",
            dep.rollup_id,
            cfg.rollup_id
        );
    }

    node.wait_for_rpc(&l2_rpc, SETUP_TIMEOUT, "L2 RPC").await?;
    node.wait_for_pair_ready(PAIR_READY_TIMEOUT).await?;
    let l2_chain_id = ProviderBuilder::new()
        .connect_http(l2_rpc.parse()?)
        .get_chain_id()
        .await?;

    let value_l2 = deploy_value(&l2_rpc, TARGET_DEPLOYER, l2_chain_id, U256::from(5u64)).await?;
    let expected_value = signer_address(TARGET_DEPLOYER)?.create(0);
    if value_l2 != expected_value {
        bail!("Value address not deterministic");
    }
    let inbound_no_ret =
        deploy_value_no_ret(&l2_rpc, TARGET_DEPLOYER, l2_chain_id, U256::from(5u64)).await?;
    let outbound_value =
        deploy_value(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, U256::from(5u64)).await?;
    let outbound_no_ret =
        deploy_value_no_ret(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, U256::from(5u64)).await?;

    let setter_proxy = create_cross_chain_proxy(
        &l1_rpc,
        cfg.deployer_key,
        cfg.eez_address,
        value_l2,
        cfg.rollup_id,
    )
    .await?;
    let deposit_proxy = create_cross_chain_proxy(
        &l1_rpc,
        cfg.deployer_key,
        cfg.eez_address,
        recipient,
        cfg.rollup_id,
    )
    .await?;
    let inbound_no_ret_proxy = create_cross_chain_proxy(
        &l1_rpc,
        cfg.deployer_key,
        cfg.eez_address,
        inbound_no_ret,
        cfg.rollup_id,
    )
    .await?;
    let inbound_wrapper =
        deploy_setter_wrapper(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, setter_proxy).await?;

    let outbound_proxy =
        create_l2_cross_chain_proxy(&l2_rpc, TARGET_DEPLOYER, outbound_value, 0).await?;
    let outbound_no_ret_proxy =
        create_l2_cross_chain_proxy(&l2_rpc, TARGET_DEPLOYER, outbound_no_ret, 0).await?;
    let withdrawal_proxy =
        create_l2_cross_chain_proxy(&l2_rpc, TARGET_DEPLOYER, withdrawal_recipient, 0).await?;
    let outbound_wrapper =
        deploy_setter_wrapper(&l2_rpc, TARGET_DEPLOYER, l2_chain_id, outbound_proxy).await?;

    wait_for_outbound_fixture_parent(&node, &l2_rpc, outbound_wrapper, outbound_proxy).await?;

    datadir.fixture_ready();
    Ok(CrossChainWorld {
        node,
        cfg,
        dep,
        l2_chain_id,
        value_l2,
        inbound_no_ret,
        outbound_value,
        outbound_no_ret,
        recipient,
        withdrawal_recipient,
        setter_proxy,
        deposit_proxy,
        inbound_no_ret_proxy,
        inbound_wrapper,
        outbound_proxy,
        outbound_no_ret_proxy,
        withdrawal_proxy,
        outbound_wrapper,
        prover_proxy,
        proof_signer,
        builder,
        _witness_dir: witness_dir,
        _datadir: datadir,
    })
}

#[cfg(test)]
mod framework_tests {
    use super::*;

    #[test]
    fn l2_genesis_fixture_is_resolvable_after_testkit_extraction() {
        assert!(l2_genesis_fixture_path().is_file());
        let _ = l2_genesis_state_root();
    }
}
