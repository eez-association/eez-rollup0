//! Trusted operational consensus. L1 remains the settlement authority.
//!
//! A node must restore the committed application state before marking a Raft
//! term ready. Every proposal carries the term captured before work began.
mod network;
pub mod state;
mod storage;
#[cfg(feature = "test-utils")]
pub mod testing;

use eyre::{Result, bail, eyre};
use openraft::async_runtime::WatchReceiver;
use openraft::impls::BasicNode;
use serde::{Deserialize, Serialize};
use state::{Change, Command, Head, Session, State};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, watch};

openraft::declare_raft_types!(pub TypeConfig: D = Command, R = Result<(), String>);
type Raft = openraft::Raft<TypeConfig, storage::Store>;

pub use eez_coordination::Authority;
use eez_coordination::Operations;

/// The largest log entry a proposal may encode to.
pub const MAX_ENTRY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub id: u64,
    pub cluster: String,
    pub listen: SocketAddr,
    pub peers: BTreeMap<u64, String>,
    pub storage: PathBuf,
    pub token: String,
    #[serde(default)]
    pub bootstrap: bool,
    #[serde(default = "default_rpc_timeout")]
    pub rpc_timeout_ms: u64,
    #[serde(default = "default_health_timeout")]
    pub health_timeout_ms: u64,
    #[serde(default = "default_heartbeat")]
    pub heartbeat_ms: u64,
    #[serde(default = "default_election_min")]
    pub election_min_ms: u64,
    #[serde(default = "default_election_max")]
    pub election_max_ms: u64,
}
// Sized for members on different continents (100-300 ms RTT), as op-conductor
// does: a LAN-sized timeout would let jitter depose a healthy leader.
fn default_heartbeat() -> u64 {
    300
}
fn default_election_min() -> u64 {
    1500
}
fn default_election_max() -> u64 {
    3000
}
fn default_rpc_timeout() -> u64 {
    2000
}
fn default_health_timeout() -> u64 {
    10000
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("id", &self.id)
            .field("cluster", &self.cluster)
            .field("listen", &self.listen)
            .finish_non_exhaustive()
    }
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        if self.id == 0
            || self.cluster.is_empty()
            || !self.peers.contains_key(&self.id)
            || self.peers.contains_key(&0)
        {
            bail!("conductor requires a nonzero member ID, cluster identity and own peer entry");
        }
        if self.peers.len() < 3 {
            bail!("conductor requires at least three voters");
        }
        if self.token.len() < 32 {
            bail!("conductor token must contain at least 32 bytes");
        }
        if self.rpc_timeout_ms == 0 || self.health_timeout_ms <= self.rpc_timeout_ms {
            bail!("conductor health timeout must exceed the positive RPC timeout");
        }
        for address in self.peers.values() {
            let url = reqwest::Url::parse(address)?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || url.query().is_some()
                || url.fragment().is_some()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                bail!("invalid conductor peer URL");
            }
        }
        Ok(())
    }
}

/// A sequencer replica. A consistent application snapshot is taken under the operations lock.
#[derive(Clone)]
pub struct Conductor {
    raft: Raft,
    store: storage::Store,
    config: Arc<Config>,
    ready: Arc<watch::Sender<Option<Session>>>,
    generation: Arc<AtomicU64>,
    #[cfg(feature = "test-utils")]
    read_index_requests: Arc<AtomicU64>,
    /// Since when this member is quarantined; a change wakes [`Leadership`].
    quarantined: Arc<watch::Sender<Option<tokio::time::Instant>>>,
    operations: Arc<Operations>,
    progress: Arc<Mutex<tokio::time::Instant>>,
    shutdown: watch::Sender<bool>,
    checkpoint: Arc<OnceLock<Arc<dyn Fn() -> Result<Vec<u8>, String> + Send + Sync>>>,
    pieces: Arc<network::Pieces>,
}

/// This member's leadership, from [`Conductor::subscribe_leadership`].
pub struct Leadership {
    metrics: openraft::type_config::alias::WatchReceiverOf<
        TypeConfig,
        openraft::RaftMetrics<TypeConfig>,
    >,
    ready: watch::Receiver<Option<Session>>,
    quarantined: watch::Receiver<Option<tokio::time::Instant>>,
    seen: (u64, openraft::ServerState, Option<u64>),
}

impl std::fmt::Debug for Leadership {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Leadership")
            .field("seen", &self.seen)
            .finish_non_exhaustive()
    }
}

/// The part of Raft's metrics a change of leadership shows in.
fn raft_leadership(
    metrics: &openraft::RaftMetrics<TypeConfig>,
) -> (u64, openraft::ServerState, Option<u64>) {
    (metrics.current_term, metrics.state, metrics.current_leader)
}

impl Leadership {
    /// Waits for the next change. Fails once Raft has shut down.
    pub async fn changed(&mut self) -> Result<()> {
        loop {
            tokio::select! {
                changed = self.metrics.changed() => {
                    changed.map_err(|_| eyre!("Raft has shut down"))?;
                }
                changed = self.ready.changed() => return Ok(changed?),
                changed = self.quarantined.changed() => return Ok(changed?),
            }
            let now = raft_leadership(&self.metrics.borrow_watched());
            if now != self.seen {
                self.seen = now;
                return Ok(());
            }
        }
    }

    /// Marks the current leadership seen.
    pub fn mark_seen(&mut self) {
        self.seen = raft_leadership(&self.metrics.borrow_and_update());
        self.ready.mark_unchanged();
        self.quarantined.mark_unchanged();
    }
}

/// A write that was not acknowledged but may still commit. Every other write
/// error is definite: the proposal was refused, or applied as a rejection.
#[derive(Debug)]
pub struct UncertainWrite(String);

impl std::fmt::Display for UncertainWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "outcome unknown: {}", self.0)
    }
}

impl std::error::Error for UncertainWrite {}

impl std::fmt::Debug for Conductor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Conductor")
            .field("id", &self.config.id)
            .field("cluster", &self.config.cluster)
            .finish_non_exhaustive()
    }
}

impl Conductor {
    pub async fn start(config: Config) -> Result<Self> {
        config.validate()?;
        let listener = tokio::net::TcpListener::bind(config.listen).await?;
        Self::serve_on(config, listener).await
    }

    /// Starts on a socket the caller already bound to `config.listen`, so a
    /// test's port stays taken from its choice to the server's start.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn start_on(config: Config, socket: tokio::net::TcpSocket) -> Result<Self> {
        config.validate()?;
        Self::serve_on(config, socket.listen(1024)?).await
    }

    /// A loopback socket bound to a free port and not listening. It holds the
    /// port for `start_on`, or beside a member process whose own listener
    /// binds the port too (both set SO_REUSEADDR).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn loopback_socket() -> std::io::Result<tokio::net::TcpSocket> {
        let socket = tokio::net::TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket.bind(SocketAddr::from(([127, 0, 0, 1], 0)))?;
        Ok(socket)
    }

    async fn serve_on(config: Config, listener: tokio::net::TcpListener) -> Result<Self> {
        let store = storage::Store::open(
            config.storage.clone(),
            format!("v5:{}:{}", config.cluster, config.id),
        )
        .await?;
        let raft_config = Arc::new(
            openraft::Config {
                cluster_name: config.cluster.clone(),
                enable_pre_vote: Some(true),
                heartbeat_interval: config.heartbeat_ms,
                election_timeout_min: config.election_min_ms,
                election_timeout_max: config.election_max_ms,
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(128),
                max_in_snapshot_log_to_keep: 128,
                // A command may contain a full recovery checkpoint. OpenRaft's
                // default batch of 300 entries can exceed the HTTP body limit
                // during restart catch-up even though each command fits.
                max_payload_entries: 1,
                ..Default::default()
            }
            .validate()?,
        );
        let network = network::Network::new(&config)?;
        // A transfer whose sender sends no piece for three piece deadlines is
        // abandoned.
        let pieces = network::Pieces::new(
            store.receiving_path(),
            Duration::from_millis(config.rpc_timeout_ms) * 3,
        );
        let raft = Raft::new(
            config.id,
            raft_config,
            network,
            store.clone(),
            store.clone(),
        )
        .await?;
        let conductor = Self {
            raft,
            store,
            config: Arc::new(config),
            ready: Arc::new(watch::channel(None).0),
            generation: Arc::new(AtomicU64::new(0)),
            #[cfg(feature = "test-utils")]
            read_index_requests: Arc::default(),
            quarantined: Arc::new(watch::Sender::new(None)),
            operations: Arc::default(),
            progress: Arc::new(Mutex::new(tokio::time::Instant::now())),
            shutdown: watch::channel(false).0,
            checkpoint: Arc::new(OnceLock::new()),
            pieces: Arc::new(pieces),
        };
        network::serve(listener, conductor.clone());
        if conductor.config.bootstrap && !conductor.raft.is_initialized().await? {
            let peers = conductor
                .config
                .peers
                .iter()
                .map(|(id, addr)| (*id, BasicNode::new(addr)))
                .collect::<BTreeMap<_, _>>();
            conductor.raft.initialize(peers).await?;
        }
        Ok(conductor)
    }

    pub fn install_checkpoint(
        &self,
        checkpoint: Arc<dyn Fn() -> Result<Vec<u8>, String> + Send + Sync>,
    ) -> Result<()> {
        self.checkpoint
            .set(checkpoint)
            .map_err(|_| eyre!("checkpoint already installed"))
    }
    pub fn checkpoint_data(&self) -> Result<Vec<u8>> {
        self.checkpoint
            .get()
            .ok_or_else(|| eyre!("checkpoint not installed"))?()
        .map_err(eyre::Report::msg)
    }
    pub fn state(&self) -> State {
        self.store.state.borrow().clone()
    }
    pub fn subscribe(&self) -> watch::Receiver<State> {
        self.store.state.subscribe()
    }
    /// Wakes when this member's leadership changes: Raft's term, role or
    /// known leader, this member's activation, which a pause or a quarantine
    /// ends, or its quarantine, which [`Self::candidate`] reads.
    pub fn subscribe_leadership(&self) -> Leadership {
        let metrics = self.raft.metrics();
        let seen = raft_leadership(&metrics.borrow_watched());
        Leadership {
            metrics,
            ready: self.ready.subscribe(),
            quarantined: self.quarantined.subscribe(),
            seen,
        }
    }
    /// The stored block with this hash: the committed head or a block the log
    /// still holds. Read from storage, since the state in memory holds none.
    pub async fn block(&self, hash: &str) -> Result<Option<Head>> {
        Ok(self.store.block(hash.to_owned()).await?)
    }
    /// The parent of the block the log holds at `number` with this hash,
    /// without reading its payload.
    pub async fn parent(&self, number: u64, hash: &str) -> Result<Option<String>> {
        Ok(self.store.parent(number, hash.to_owned()).await?)
    }
    /// Whether the log still holds a block with this hash.
    pub async fn has_block(&self, hash: &str) -> Result<bool> {
        Ok(self.store.has_block(hash.to_owned()).await?)
    }
    /// Refuse a head write of `branch` that breaks the descent rule, as the
    /// state machine would, so the leader names the refusal before proposing.
    pub async fn check_head_write(&self, branch: &state::Branch) -> Result<()> {
        let blocks = branch.blocks.iter().map(state::Link::from).collect();
        self.store
            .check_head_write(self.state(), branch.base.clone(), blocks)
            .await?
            .map_err(|reason| eyre!(reason))
    }
    /// How many blocks the log holds: the head and every block above the base.
    pub async fn stored_blocks(&self) -> Result<u64> {
        Ok(self.store.stored_blocks().await?)
    }
    pub fn candidate(&self) -> Option<Session> {
        if self.is_quarantined() {
            return None;
        }
        let metrics = self.raft.metrics().borrow_watched().clone();
        (metrics.current_leader == Some(self.config.id)
            && metrics.state == openraft::ServerState::Leader)
            .then_some(Session {
                term: metrics.current_term,
                node: self.config.id,
            })
    }
    /// Keep voting and replicating, but relinquish production until recovery.
    /// Suppressing heartbeats lets the remaining voters elect a successor;
    /// disabling campaigns prevents this unhealthy process winning again.
    pub fn quarantine(&self) {
        self.quarantined.send_if_modified(|since| {
            let newly = since.is_none();
            since.get_or_insert_with(tokio::time::Instant::now);
            newly
        });
        self.pause();
        self.raft.runtime_config().elect(false);
        self.raft.runtime_config().heartbeat(false);
    }

    pub fn is_quarantined(&self) -> bool {
        self.quarantined.borrow().is_some()
    }

    /// Called under the operations lock after successful application/L1
    /// reconciliation. A cooldown gives other members a chance to lead. This
    /// restores election eligibility only; promotion still requires activation.
    pub async fn resume_campaigning(&self, restored_revision: u64) -> bool {
        if self.state().revision != restored_revision {
            return false;
        }
        self.progress().await;
        let health_timeout = self.health_timeout();
        let released = self.quarantined.send_if_modified(|since| {
            let due = since.is_some_and(|since| since.elapsed() >= health_timeout);
            if due {
                *since = None;
            }
            due
        });
        if !released {
            return false;
        }
        self.raft.runtime_config().heartbeat(true);
        self.raft.runtime_config().elect(true);
        true
    }
    /// Activate `session` with this member's wall clock `clock_ms`, which
    /// sets the epoch only at the cluster's first activation.
    pub async fn activate(
        &self,
        session: Session,
        clock_ms: u64,
        expected_revision: u64,
    ) -> Result<()> {
        self.confirm(session).await?;
        self.propose(Command {
            session,
            change: Change::Activate {
                clock_ms,
                expected_revision,
            },
        })
        .await?;
        self.confirm(session).await?;
        self.ready.send_replace(Some(session));
        self.progress().await;
        Ok(())
    }

    pub async fn write(&self, session: Session, change: Change) -> Result<()> {
        if *self.ready.borrow() != Some(session) {
            bail!("sequencer is not ready in proposal term");
        }
        self.propose(Command { session, change }).await
    }

    async fn propose(&self, command: Command) -> Result<()> {
        if serde_json::to_vec(&command)?.len() > MAX_ENTRY_BYTES {
            bail!("conductor proposal exceeds 16 MiB");
        }
        if self.candidate() != Some(command.session) {
            bail!("stale proposal term");
        }
        // Past this point the entry may be in the log: a timeout or a Raft
        // error (e.g. a leader change) does not prove it will not commit.
        let response =
            match tokio::time::timeout(self.timeout(), self.raft.client_write(command)).await {
                Ok(Ok(response)) => response,
                Ok(Err(error)) => return Err(UncertainWrite(error.to_string()).into()),
                Err(_) => return Err(UncertainWrite("conductor write timed out".into()).into()),
            };
        // Applied as a rejection: committed, but it changed nothing.
        response.data.map_err(|message| eyre!(message))
    }

    pub async fn stalled(&self) -> bool {
        let elapsed = self.progress.lock().await.elapsed();
        let budget = self.operations.budget().max(self.health_timeout());
        elapsed > budget
    }

    pub async fn transfer(&self, target: u64) -> Result<()> {
        if !self.config.peers.contains_key(&target) || target == self.config.id {
            bail!("invalid transfer target");
        }
        if self.is_quarantined() {
            // A quarantined leader already stops heartbeats so another member is elected.
            bail!("member is quarantined; transfer refused");
        }
        if self.candidate().is_none() {
            bail!("only the current Raft leader can transfer leadership");
        }
        self.pause();
        self.raft.trigger().transfer_leader(target).await?;
        Ok(())
    }
    pub fn peers(&self) -> &BTreeMap<u64, String> {
        &self.config.peers
    }
    pub async fn shutdown(&self) -> Result<()> {
        self.pause();
        self.shutdown.send_replace(true);
        self.raft.shutdown().await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Authority for Conductor {
    fn operations(&self) -> &Operations {
        &self.operations
    }

    fn published_head(&self) -> (u64, Option<alloy_primitives::B256>) {
        let state = self.store.state.borrow();
        (
            state.epoch,
            state.head.as_ref().and_then(|head| head.hash.parse().ok()),
        )
    }

    fn committed_changed(&self) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        // Subscribed now, so a change before the first poll still wakes it.
        let mut state = self.subscribe();
        Box::pin(async move {
            if state.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        })
    }

    fn checkpoint_changed(&self) -> bool {
        let current = self.checkpoint_data();
        current.as_ref().ok() != Some(&self.store.state.borrow().checkpoint)
    }

    fn deliveries(&self) -> BTreeMap<String, Vec<u8>> {
        self.store.state.borrow().deliveries.clone()
    }

    fn has_delivery(&self, id: &str) -> bool {
        self.store.state.borrow().deliveries.contains_key(id)
    }

    async fn retire(&self, session: Session, id: String) -> Result<()> {
        self.write(
            session,
            Change::RetireDelivery {
                id,
                checkpoint: self.checkpoint_data()?,
            },
        )
        .await
    }
    async fn save_checkpoint(&self, session: Session) -> Result<()> {
        self.write(
            session,
            Change::Checkpoint {
                data: self.checkpoint_data()?,
            },
        )
        .await
    }

    fn pause(&self) {
        self.ready.send_if_modified(|ready| ready.take().is_some());
        // A same-term restoration must not revive pre-pause background work.
        self.generation.fetch_add(1, Ordering::AcqRel);
    }

    /// Local application generation, captured while holding `operations`.
    /// Unlike the Raft term, this changes on a same-leader pause/restoration.
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn is_ready(&self) -> bool {
        self.candidate()
            .is_some_and(|s| *self.ready.borrow() == Some(s))
    }
    /// Local fence for a session already checked against quorum. Durable
    /// mutations must still commit through Raft before being acknowledged.
    fn is_current(&self, session: Session) -> bool {
        self.candidate() == Some(session) && *self.ready.borrow() == Some(session)
    }
    fn timeout(&self) -> Duration {
        Duration::from_millis(self.config.rpc_timeout_ms)
    }

    async fn confirm(&self, session: Session) -> Result<()> {
        if self.candidate() != Some(session) {
            bail!("not the current Raft leader");
        }
        #[cfg(feature = "test-utils")]
        self.read_index_requests.fetch_add(1, Ordering::Relaxed);
        tokio::time::timeout(
            self.timeout(),
            self.raft
                .ensure_linearizable(openraft::ReadPolicy::ReadIndex),
        )
        .await??;
        if self.candidate() != Some(session) {
            bail!("leadership changed during quorum check");
        }
        Ok(())
    }

    /// The ready session, checked locally. Enough before work that ends in a
    /// Raft write: the write itself is the fence, since the state machine
    /// applies it only if no newer leader has activated.
    fn local_session(&self) -> Result<Session> {
        let session = Operations::session()
            .or(*self.ready.borrow())
            .ok_or_else(|| eyre!("sequencer is on standby"))?;
        if *self.ready.borrow() != Some(session) {
            bail!("sequencer is not ready in this term");
        }
        Ok(session)
    }

    /// Confirm the ready session against quorum for readiness checks and
    /// external effects without a preceding Raft write.
    async fn session(&self) -> Result<Session> {
        let session = self.local_session()?;
        self.confirm(session).await?;
        Ok(session)
    }

    async fn progress(&self) {
        *self.progress.lock().await = tokio::time::Instant::now();
    }
    fn health_timeout(&self) -> Duration {
        Duration::from_millis(self.config.health_timeout_ms)
    }
}

#[cfg(test)]
mod tests;
