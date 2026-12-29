//! A group of `eez-sequencer` members that agree their chain through Raft
//! (`docs/conductor.md`): each member's conductor config, the relays its Raft
//! traffic goes through, and the conductor reads and controls a test needs.
//! [`crate::NodeHandle`] starts the members, from the pair code paths.

use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use alloy_primitives::{Address, B256};
use anyhow::{Context, Result, anyhow, bail, ensure};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
    sync::watch,
    task::JoinHandle,
};

use crate::{ports::PortLease, unused_tcp_port};

/// The most members a group runs.
pub const MAX_SEQUENCERS: usize = 5;

/// Each member's Raft RPC timeout, which also bounds each write.
pub const RPC_TIMEOUT: Duration = Duration::from_millis(1_000);

/// Each member's health timeout: its watchdog quarantines a producer stalled
/// this long.
pub const HEALTH_TIMEOUT: Duration = Duration::from_millis(5_000);

/// The `cluster` of every member's config; the node appends the chain ID,
/// registry, rollup ID and genesis hash.
const CLUSTER: &str = "eez-e2e";

/// Test-only bearer token of every group.
const TOKEN: &str = "eez-e2e-sequencer-group-token-0123456789abcdef";

/// What a group was started with, and its Raft relays' switch.
pub(crate) struct Group {
    /// Each member's conductor listener, by member index from 0; the member's
    /// ID is its index plus 1.
    listen: Vec<u16>,
    /// The members whose Raft traffic is cut, each with the pid it had then.
    cut: watch::Sender<BTreeMap<usize, u32>>,
    /// How long the relays hold each chunk they read.
    delay: watch::Sender<Duration>,
    /// The registry and rollup the effective cluster identity names.
    registry: Address,
    rollup_id: u64,
    identity: tokio::sync::OnceCell<String>,
    client: reqwest::Client,
}

/// A planned group: the group, each member's config file and the relay tasks.
pub(crate) struct Planned {
    pub group: Group,
    pub configs: Vec<PathBuf>,
    pub relays: Vec<JoinHandle<()>>,
}

impl Group {
    /// Plans a group of one member per datadir in `dirs`, for a node started
    /// with `env`: writes each member's conductor config into its datadir
    /// (member 1 bootstraps), leases its Raft listener, and puts a relay in
    /// front of each listener. The peer map names the relays, so
    /// [`Self::set_cut`] can cut one member's Raft traffic while every other
    /// connection of it stays up.
    pub(crate) async fn plan(dirs: &[PathBuf], env: &[(&'static str, String)]) -> Result<Planned> {
        ensure!(
            (3..=MAX_SEQUENCERS).contains(&dirs.len()),
            "a group runs 3 to {MAX_SEQUENCERS} members, not {}",
            dirs.len()
        );
        let value = |var: &str| {
            env.iter()
                .rev()
                .find(|(name, _)| *name == var)
                .map(|(_, value)| value.as_str())
                .with_context(|| format!("a sequencer group's env needs {var}"))
        };
        let registry: Address = value("EEZ_REGISTRY_ADDRESS")?.parse()?;
        let rollup_id: u64 = value("EEZ_ROLLUP_ID")?.parse()?;
        let listen: Vec<u16> = dirs.iter().map(|_| PortLease::tcp().port()).collect();
        let (cut, _) = watch::channel(BTreeMap::new());
        let (delay, _) = watch::channel(Duration::ZERO);
        let mut relays = Vec::new();
        let mut peers = BTreeMap::new();
        for (index, port) in listen.iter().enumerate() {
            let relay_port = unused_tcp_port();
            let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, relay_port))
                .await
                .with_context(|| format!("bind the Raft relay of member {}", index + 1))?;
            peers.insert(
                (index + 1).to_string(),
                format!("http://127.0.0.1:{relay_port}"),
            );
            relays.push(tokio::spawn(relay_raft(
                listener,
                index,
                SocketAddr::from((Ipv4Addr::LOCALHOST, *port)),
                cut.subscribe(),
                delay.subscribe(),
            )));
        }
        let mut configs = Vec::new();
        for (index, dir) in dirs.iter().enumerate() {
            let config = serde_json::json!({
                "id": index + 1,
                "cluster": CLUSTER,
                "listen": format!("127.0.0.1:{}", listen[index]),
                "peers": peers,
                "storage": dir.join("conductor.redb"),
                "token": TOKEN,
                "bootstrap": index == 0,
                "heartbeat_ms": 200,
                "election_min_ms": 1_000,
                "election_max_ms": 2_000,
                "rpc_timeout_ms": RPC_TIMEOUT.as_millis() as u64,
                "health_timeout_ms": HEALTH_TIMEOUT.as_millis() as u64,
            });
            let path = dir.join("conductor.json");
            std::fs::write(&path, serde_json::to_vec_pretty(&config)?)
                .with_context(|| format!("write {}", path.display()))?;
            configs.push(path);
        }
        Ok(Planned {
            group: Self {
                listen,
                cut,
                delay,
                registry,
                rollup_id,
                identity: tokio::sync::OnceCell::new(),
                client: reqwest::Client::builder()
                    .no_proxy()
                    .timeout(Duration::from_secs(5))
                    .build()?,
            },
            configs,
            relays,
        })
    }

    /// Cuts member `index`'s Raft traffic, both ways, while `pid` is its
    /// process, or restores it for `None`. Every relayed Raft connection
    /// closes; the others connect again at once.
    pub(crate) fn set_cut(&self, index: usize, pid: Option<u32>) {
        self.cut.send_modify(|cut| match pid {
            Some(pid) => {
                cut.insert(index, pid);
            }
            None => {
                cut.remove(&index);
            }
        });
    }

    /// Makes the relays hold each chunk they read from now on for `delay`.
    pub(crate) fn set_delay(&self, delay: Duration) {
        self.delay.send_replace(delay);
    }

    /// An authenticated request to member `index`'s conductor listener. The
    /// cluster identity is read from `l2_rpc`, an L2 RPC of the group's chain.
    pub(crate) async fn request(
        &self,
        index: usize,
        method: reqwest::Method,
        path: &str,
        l2_rpc: &str,
    ) -> Result<reqwest::Response> {
        let port = self
            .listen
            .get(index)
            .with_context(|| format!("the group has no member {}", index + 1))?;
        let identity = self
            .identity
            .get_or_try_init(|| self.cluster_identity(l2_rpc))
            .await?;
        self.client
            .request(method, format!("http://127.0.0.1:{port}{path}"))
            .bearer_auth(TOKEN)
            .header("x-eez-cluster", identity)
            .send()
            .await
            .with_context(|| format!("{path} of member {}", index + 1))
    }

    /// `<cluster>:<chain ID>:<registry>:<rollup ID>:<genesis hash>`, as the
    /// node binds it (`eez-sequencer`'s `Replicated::start`).
    async fn cluster_identity(&self, l2_rpc: &str) -> Result<String> {
        let chain_id = rpc(&self.client, l2_rpc, "eth_chainId", serde_json::json!([])).await?;
        let chain_id = u64::from_str_radix(
            chain_id
                .as_str()
                .and_then(|id| id.strip_prefix("0x"))
                .context("eth_chainId is no quantity")?,
            16,
        )?;
        let genesis = rpc(
            &self.client,
            l2_rpc,
            "eth_getBlockByNumber",
            serde_json::json!(["0x0", false]),
        )
        .await?;
        let genesis: B256 = genesis["hash"]
            .as_str()
            .context("the L2 genesis block has no hash")?
            .parse()?;
        Ok(format!(
            "{CLUSTER}:{chain_id}:{}:{}:{genesis}",
            self.registry, self.rollup_id
        ))
    }
}

/// Relays connections to `listener` to member `to`'s conductor listener
/// `target`, unless `cut` names member `to`, or names the process that opened
/// the connection, holding each chunk sent to the member for `delay`; replies
/// go at once. A change of `cut` closes every connection it carries and drops
/// what it holds.
async fn relay_raft(
    listener: tokio::net::TcpListener,
    to: usize,
    target: SocketAddr,
    cut: watch::Receiver<BTreeMap<usize, u32>>,
    delay: watch::Receiver<Duration>,
) {
    let relay_port = listener.local_addr().map_or(0, |addr| addr.port());
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let Ok((inbound, peer)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        };
        while connections.try_join_next().is_some() {}
        // Marked before the read, so a cut after it still closes this one.
        let mut changed = cut.clone();
        changed.mark_unchanged();
        let isolated = changed.borrow().clone();
        if isolated.contains_key(&to) {
            continue;
        }
        let pids: Vec<u32> = isolated.into_values().collect();
        if !pids.is_empty() {
            let opener =
                tokio::task::spawn_blocking(move || socket_owner(peer.port(), relay_port, &pids))
                    .await
                    .ok()
                    .flatten();
            if opener.is_some() {
                continue;
            }
        }
        let delay = delay.clone();
        connections.spawn(async move {
            let Ok(outbound) = tokio::net::TcpStream::connect(target).await else {
                return;
            };
            let (from_peer, to_peer) = inbound.into_split();
            let (from_member, to_member) = outbound.into_split();
            let at_once = watch::channel(Duration::ZERO).1;
            tokio::select! {
                _ = async {
                    tokio::join!(
                        forward(from_peer, to_member, delay),
                        forward(from_member, to_peer, at_once),
                    )
                } => {}
                _ = changed.changed() => {}
            }
        });
    }
}

/// Copies `from` to `to`, writing each chunk once the `delay` read when it
/// arrived has passed, and closes `to` after the last.
async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    delay: watch::Receiver<Duration>,
) {
    let (held, mut due) = tokio::sync::mpsc::unbounded_channel();
    let read = async move {
        let mut buf = vec![0; 64 * 1024];
        while let Ok(read @ 1..) = from.read(&mut buf).await {
            let at = tokio::time::Instant::now() + *delay.borrow();
            if held.send((at, buf[..read].to_vec())).is_err() {
                break;
            }
        }
    };
    let write = async move {
        while let Some((at, chunk)) = due.recv().await {
            if at > tokio::time::Instant::now() {
                tokio::time::sleep_until(at).await;
            }
            if to.write_all(&chunk).await.is_err() {
                return;
            }
        }
        let _ = to.shutdown().await;
    };
    tokio::join!(read, write);
}

/// Which of `pids` owns the loopback TCP socket with local port `client` that
/// is connected to port `server`, from `/proc`.
fn socket_owner(client: u16, server: u16, pids: &[u32]) -> Option<u32> {
    let port = |address: &str| u16::from_str_radix(address.rsplit(':').next()?, 16).ok();
    let table = std::fs::read_to_string("/proc/net/tcp").ok()?;
    let inode = table.lines().skip(1).find_map(|line| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let (local, remote, inode) = (fields.get(1)?, fields.get(2)?, fields.get(9)?);
        (port(local)? == client && port(remote)? == server).then(|| format!("socket:[{inode}]"))
    })?;
    pids.iter().copied().find(|pid| {
        std::fs::read_dir(format!("/proc/{pid}/fd")).is_ok_and(|fds| {
            fds.flatten().any(|fd| {
                std::fs::read_link(fd.path()).is_ok_and(|link| link.as_os_str() == inode.as_str())
            })
        })
    })
}

/// One JSON-RPC call's result.
async fn rpc(
    client: &reqwest::Client,
    url: &str,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value> {
    let mut reply: serde_json::Value = client
        .post(url)
        .json(&serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
        .send()
        .await
        .with_context(|| format!("{method} at {url}"))?
        .json()
        .await
        .with_context(|| format!("{method} at {url}: reply"))?;
    if let Some(error) = reply.get("error") {
        bail!("{method} at {url}: {error}");
    }
    Ok(reply["result"].take())
}

/// One canonical block: its hash and its transactions' hashes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalBlock {
    pub hash: B256,
    pub txs: Vec<B256>,
}

/// The canonical blocks of the node at `url` from 0 up to `last`, read in
/// batches. A height the node has no block for ends the list.
pub async fn canonical_blocks(url: &str, last: u64) -> Result<Vec<CanonicalBlock>> {
    const BATCH: u64 = 100;
    let client = reqwest::Client::builder().no_proxy().build()?;
    let mut blocks = Vec::new();
    let mut from = 0;
    while from <= last {
        let to = last.min(from + BATCH - 1);
        let calls: Vec<serde_json::Value> = (from..=to)
            .map(|number| {
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": number,
                    "method": "eth_getBlockByNumber",
                    "params": [format!("{number:#x}"), false],
                })
            })
            .collect();
        let replies: Vec<serde_json::Value> = client
            .post(url)
            .json(&calls)
            .send()
            .await
            .with_context(|| format!("blocks {from}..={to} at {url}"))?
            .json()
            .await
            .with_context(|| format!("blocks {from}..={to} at {url}: reply"))?;
        let mut by_number = BTreeMap::new();
        for reply in replies {
            let number = reply["id"]
                .as_u64()
                .ok_or_else(|| anyhow!("a batch reply from {url} without its id: {reply}"))?;
            by_number.insert(number, reply);
        }
        for number in from..=to {
            let block = by_number
                .get(&number)
                .with_context(|| format!("{url} did not answer for block {number}"))?;
            if let Some(error) = block.get("error") {
                bail!("block {number} at {url}: {error}");
            }
            let block = &block["result"];
            if block.is_null() {
                return Ok(blocks);
            }
            let hash = block["hash"]
                .as_str()
                .with_context(|| format!("block {number} at {url} has no hash"))?
                .parse()?;
            let txs = block["transactions"]
                .as_array()
                .with_context(|| format!("block {number} at {url} lists no transactions"))?
                .iter()
                .map(|tx| {
                    tx.as_str()
                        .context("a transaction hash is no string")?
                        .parse()
                        .context("a transaction hash does not parse")
                })
                .collect::<Result<_>>()?;
            blocks.push(CanonicalBlock { hash, txs });
        }
        from = to + 1;
    }
    Ok(blocks)
}

/// Fails unless each of `txs` is in exactly one canonical block of the node
/// at `url`, from genesis to its latest block.
pub async fn assert_landed_once(url: &str, txs: &[B256]) -> Result<()> {
    let client = reqwest::Client::builder().no_proxy().build()?;
    let latest = rpc(&client, url, "eth_blockNumber", serde_json::json!([])).await?;
    let latest = u64::from_str_radix(
        latest
            .as_str()
            .and_then(|n| n.strip_prefix("0x"))
            .context("eth_blockNumber is no quantity")?,
        16,
    )?;
    let blocks = canonical_blocks(url, latest).await?;
    for tx in txs {
        let heights: Vec<usize> = blocks
            .iter()
            .enumerate()
            .filter(|(_, block)| block.txs.contains(tx))
            .map(|(height, _)| height)
            .collect();
        ensure!(
            heights.len() == 1,
            "tx {tx} is in {} canonical blocks of {url} (at heights {heights:?}), not one",
            heights.len()
        );
    }
    Ok(())
}

/// The first height at which the chains `a` and `b`, named, differ, as a
/// report; `None` when they agree on every height both hold.
pub(crate) fn first_difference(
    (a_name, a): (&str, &[CanonicalBlock]),
    (b_name, b): (&str, &[CanonicalBlock]),
) -> Option<String> {
    a.iter()
        .zip(b)
        .position(|(x, y)| x.hash != y.hash)
        .map(|height| {
            format!(
                "at height {height} {a_name} has {} and {b_name} has {}",
                a[height].hash, b[height].hash
            )
        })
}
