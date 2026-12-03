use super::*;
use state::{Branch, Head};
use std::{
    fs,
    path::Path,
    process::{Child, Command as Process, Stdio},
    time::Instant,
};

struct Builder;

#[tokio::test(start_paused = true)]
async fn work_budget_bounds_slow_proofs_and_does_not_renew_failed_work() {
    let dir = tempfile::tempdir().unwrap();
    let config: Config = serde_json::from_value(serde_json::json!({
        "id": 1, "cluster": "work-budget", "listen": "127.0.0.1:0",
        "peers": {"1": "http://127.0.0.1:1", "2": "http://127.0.0.1:2", "3": "http://127.0.0.1:3"},
        "storage": dir.path().join("raft.db"), "token": "trusted-test-cluster-secret-token"
    }))
    .unwrap();
    let conductor = Conductor::start(config).await.unwrap();
    let session = Session { term: 1, node: 1 };
    let budget = Duration::from_secs(22);
    conductor
        .scope(session, budget, async {
            tokio::time::advance(Duration::from_secs(11)).await;
            assert!(
                !conductor.stalled().await,
                "a proof within its slot budget is healthy"
            );
            conductor.progress().await; // A catch-up block really completed.
            tokio::time::advance(Duration::from_secs(11)).await;
            assert!(
                !conductor.stalled().await,
                "later proof work gets the same allowance after real progress"
            );
            tokio::time::advance(Duration::from_secs(12)).await;
            assert!(conductor.stalled().await, "stuck work must still expire");
        })
        .await;
    conductor
        .scope(session, budget, async {
            assert!(
                conductor.stalled().await,
                "retrying without progress cannot renew health"
            );
            conductor.progress().await;
            assert!(!conductor.stalled().await);
        })
        .await;
    // Cancelling a future removes its exemption too.
    let work = conductor.scope(session, budget, std::future::pending::<()>());
    assert!(
        tokio::time::timeout(Duration::from_secs(11), work)
            .await
            .is_err()
    );
    assert!(conductor.stalled().await);
    conductor.shutdown().await.unwrap();
}
impl
    openraft::testing::log::StoreBuilder<
        TypeConfig,
        storage::Store,
        storage::Store,
        tempfile::TempDir,
    > for Builder
{
    async fn build(
        &self,
    ) -> Result<
        (tempfile::TempDir, storage::Store, storage::Store),
        openraft::StorageError<TypeConfig>,
    > {
        let dir = tempfile::tempdir().unwrap();
        let store = storage::Store::open(dir.path().join("raft.db"), "test".into())
            .await
            .unwrap();
        Ok((dir, store.clone(), store))
    }
}

#[tokio::test]
async fn openraft_storage_suite() {
    openraft::testing::log::Suite::test_all(Builder)
        .await
        .unwrap();
}

#[test]
fn state_fences_terms_and_preserves_replacements() {
    let mut state = State::default();
    let session = Session { term: 2, node: 1 };
    let mut apply = |change| state.apply(Command { session, change }, 2, 1);
    apply(Change::Activate {
        epoch_ms: 9,
        expected_revision: 0,
    })
    .unwrap();
    let original = head("a", "parent", 5);
    apply(Change::Head {
        expected: None,
        branch: branch(original.clone()),
        checkpoint: vec![1],
    })
    .unwrap();
    apply(Change::Delivery {
        id: "bundle".into(),
        data: vec![2],
        checkpoint: vec![3],
        branch: Some(branch(head("b", "parent", 5))),
        expected: Some("a".into()),
    })
    .unwrap();
    assert_eq!(state.blocks["a"], original);
    assert_eq!(state.head.as_ref().unwrap().hash, "b");
    assert_eq!(state.checkpoint, vec![3]);
    let before = serde_json::to_value(&state).unwrap();
    for (command, term, node) in [
        (
            Command {
                session,
                change: Change::Activate {
                    epoch_ms: 99,
                    expected_revision: 0,
                },
            },
            2,
            1,
        ),
        (
            Command {
                session,
                change: Change::Checkpoint { data: vec![9] },
            },
            3,
            2,
        ),
        (
            Command {
                session: Session { term: 3, node: 2 },
                change: Change::Checkpoint { data: vec![9] },
            },
            3,
            2,
        ),
        (
            Command {
                session,
                change: Change::Head {
                    expected: Some("a".into()),
                    branch: branch(head("c", "b", 6)),
                    checkpoint: vec![],
                },
            },
            2,
            1,
        ),
        (
            Command {
                session,
                change: Change::Delivery {
                    id: "bundle".into(),
                    data: vec![99],
                    checkpoint: vec![],
                    branch: None,
                    expected: Some("b".into()),
                },
            },
            2,
            1,
        ),
    ] {
        assert!(state.apply(command, term, node).is_err());
        assert_eq!(serde_json::to_value(&state).unwrap(), before);
    }
    let successor = Session { term: 3, node: 2 };
    state
        .apply(
            Command {
                session: successor,
                change: Change::Activate {
                    epoch_ms: 1,
                    expected_revision: state.revision,
                },
            },
            3,
            2,
        )
        .unwrap();
    assert_eq!(state.epoch_ms, 10);
}

#[test]
fn full_state_can_activate_and_prune_without_admitting_more_payload() {
    let mut state = State::default();
    let old = Session { term: 9, node: 1 };
    state
        .apply(
            Command {
                session: old,
                change: Change::Activate {
                    epoch_ms: 9,
                    expected_revision: 0,
                },
            },
            9,
            1,
        )
        .unwrap();
    let limit = 16 * 1024 * 1024;
    let mut projected = state.clone();
    projected.revision += 1;
    projected.checkpoint = vec![0];
    let overhead = serde_json::to_vec(&projected).unwrap().len() - 1;
    projected.checkpoint = vec![0; (limit - overhead).div_ceil(2)];
    if serde_json::to_vec(&projected).unwrap().len() < limit {
        projected.checkpoint[0] = 10;
    }
    assert_eq!(serde_json::to_vec(&projected).unwrap().len(), limit);
    state
        .apply(
            Command {
                session: old,
                change: Change::Checkpoint {
                    data: projected.checkpoint,
                },
            },
            9,
            1,
        )
        .unwrap();
    for (term, node, epoch_ms, finalized) in
        [(10, 2, 10, 10), (u64::MAX, u64::MAX, u64::MAX, u64::MAX)]
    {
        let session = Session { term, node };
        state
            .apply(
                Command {
                    session,
                    change: Change::Activate {
                        epoch_ms,
                        expected_revision: state.revision,
                    },
                },
                term,
                node,
            )
            .unwrap();
        state
            .apply(
                Command {
                    session,
                    change: Change::Prune { finalized },
                },
                term,
                node,
            )
            .unwrap();
        assert!(serde_json::to_vec(&state).unwrap().len() <= limit + 128);
        let before = state.clone();
        assert!(
            state
                .apply(
                    Command {
                        session,
                        change: Change::Checkpoint {
                            data: state.checkpoint.clone(),
                        }
                    },
                    term,
                    node
                )
                .is_err()
        );
        assert_eq!(
            serde_json::to_vec(&state).unwrap(),
            serde_json::to_vec(&before).unwrap(),
            "a payload proposal must still respect the cap"
        );
    }
}

fn branch(head: Head) -> Branch {
    Branch {
        settled: (head.number - 1, head.parent.clone()),
        blocks: vec![head],
    }
}

#[test]
fn reorg_child_requires_replacement_parent_in_the_same_atomic_write() {
    let session = Session { term: 1, node: 1 };
    let mut state = State::default();
    state
        .apply(
            Command {
                session,
                change: Change::Activate {
                    epoch_ms: 1,
                    expected_revision: 0,
                },
            },
            1,
            1,
        )
        .unwrap();
    state
        .apply(
            Command {
                session,
                change: Change::Head {
                    expected: None,
                    branch: branch(head("old", "safe", 5)),
                    checkpoint: vec![1],
                },
            },
            1,
            1,
        )
        .unwrap();
    let before = serde_json::to_value(&state).unwrap();
    for delivery in [false, true] {
        for complete in [false, true] {
            let mut proposed = state.clone();
            let mut blocks = vec![head("child", "replacement", 6)];
            if complete {
                blocks.insert(0, head("replacement", "safe", 5));
            }
            let branch = Branch {
                settled: (4, "safe".into()),
                blocks,
            };
            let change = if delivery {
                Change::Delivery {
                    expected: Some("old".into()),
                    branch: Some(branch),
                    checkpoint: vec![2],
                    id: "bundle".into(),
                    data: vec![3],
                }
            } else {
                Change::Head {
                    expected: Some("old".into()),
                    branch,
                    checkpoint: vec![2],
                }
            };
            let result = proposed.apply(Command { session, change }, 1, 1);
            if complete {
                result.unwrap();
                assert_eq!(proposed.head.as_ref().unwrap().hash, "child");
                assert_eq!(
                    proposed.blocks["child"].parent,
                    proposed.blocks["replacement"].hash
                );
                assert_eq!(proposed.checkpoint, vec![2]);
            } else {
                assert!(result.unwrap_err().contains("ancestry unavailable"));
                assert_eq!(serde_json::to_value(proposed).unwrap(), before);
            }
        }
    }
}

fn head(hash: &str, parent: &str, number: u64) -> Head {
    Head {
        hash: hash.into(),
        parent: parent.into(),
        number,
        anchor: None,
        payload: vec![1, 2, 3],
        header: vec![4, 5],
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Request {
    session: Option<Session>,
    change: Option<Change>,
    snapshot: bool,
    quarantine: bool,
    resume_campaigning: Option<u64>,
}

/// Child process used by the integration test; no test-only HTTP commands are
/// exposed by the production server. Commands arrive through a private file.
#[tokio::test]
#[ignore = "spawned by process_failover"]
async fn worker() {
    let path = PathBuf::from(std::env::var("EEZ_CONDUCTOR_TEST_CONFIG").unwrap());
    let config: Config = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let conductor = Conductor::start(config).await.unwrap();
    loop {
        if !conductor.is_ready()
            && let Some(session) = conductor.candidate()
        {
            let _ = conductor
                .activate(session, 1, conductor.state().revision)
                .await;
        }
        let input = path.with_extension("request");
        if input.exists() {
            let request: Request = serde_json::from_slice(&fs::read(&input).unwrap()).unwrap();
            fs::remove_file(input).unwrap();
            let result: Result<()> = async {
                if request.quarantine {
                    conductor.quarantine();
                }
                if let Some(revision) = request.resume_campaigning
                    && !conductor.resume_campaigning(revision).await
                {
                    bail!("recovery cooldown or revision check failed");
                }
                if request.snapshot {
                    let last = conductor
                        .raft
                        .metrics()
                        .borrow_watched()
                        .last_applied
                        .unwrap();
                    conductor.raft.trigger().snapshot().await?;
                    tokio::time::timeout(Duration::from_secs(10), async {
                        loop {
                            let metrics = conductor.raft.metrics().borrow_watched().clone();
                            if metrics.snapshot.is_some_and(|s| s.index >= last.index) {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await?;
                    conductor.raft.trigger().purge_log(last.index).await?;
                    tokio::time::timeout(Duration::from_secs(10), async {
                        loop {
                            if conductor
                                .raft
                                .metrics()
                                .borrow_watched()
                                .purged
                                .is_some_and(|p| p.index >= last.index)
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await?;
                }
                if let Some(change) = request.change {
                    let session = match request.session {
                        Some(s) => s,
                        None => conductor.session().await?,
                    };
                    conductor.write(session, change).await?;
                }
                Ok(())
            }
            .await;
            fs::write(
                path.with_extension("response"),
                serde_json::to_vec(&result.map_err(|e| e.to_string())).unwrap(),
            )
            .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Cluster {
    dir: tempfile::TempDir,
    configs: Vec<Config>,
    children: Vec<Option<Child>>,
}
impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.children.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
impl Cluster {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sockets: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers: BTreeMap<_, _> = sockets
            .iter()
            .enumerate()
            .map(|(i, s)| (i as u64 + 1, format!("http://{}", s.local_addr().unwrap())))
            .collect();
        let configs: Vec<_> = sockets
            .iter()
            .enumerate()
            .map(|(i, socket)| Config {
                id: i as u64 + 1,
                cluster: "process-test".into(),
                listen: socket.local_addr().unwrap(),
                peers: peers.clone(),
                storage: dir.path().join(format!("{i}.db")),
                token: "trusted-test-cluster-secret-token".into(),
                bootstrap: i == 0,
                rpc_timeout_ms: 1000,
                health_timeout_ms: 5000,
                heartbeat_ms: 100,
                election_min_ms: 500,
                election_max_ms: 1000,
            })
            .collect();
        drop(sockets);
        let mut cluster = Self {
            dir,
            configs,
            children: vec![None, None, None],
        };
        for i in 0..3 {
            cluster.start(i);
        }
        cluster
    }
    fn path(&self, i: usize) -> PathBuf {
        self.dir.path().join(format!("{i}.json"))
    }
    fn start(&mut self, i: usize) {
        let path = self.path(i);
        fs::write(&path, serde_json::to_vec(&self.configs[i]).unwrap()).unwrap();
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path.with_extension("log"))
            .unwrap();
        self.children[i] = Some(
            Process::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "tests::worker", "--nocapture"])
                .env("EEZ_CONDUCTOR_TEST_CONFIG", path)
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .unwrap(),
        );
    }
    fn stop(&mut self, i: usize) {
        let mut child = self.children[i].take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }
    async fn status(&self, i: usize) -> Option<serde_json::Value> {
        reqwest::Client::new()
            .get(format!("{}/status", self.configs[i].peers[&(i as u64 + 1)]))
            .bearer_auth(&self.configs[i].token)
            .header("x-eez-cluster", &self.configs[i].cluster)
            .timeout(Duration::from_millis(300))
            .send()
            .await
            .ok()?
            .json()
            .await
            .ok()
    }
    async fn leader(&self, excluding: Option<usize>) -> usize {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            for i in 0..3 {
                if Some(i) != excluding
                    && self.children[i].is_some()
                    && self.status(i).await.is_some_and(|s| s["ready"] == true)
                {
                    return i;
                }
            }
            assert!(
                Instant::now() < deadline,
                "no leader; logs: {}",
                self.logs()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    fn logs(&self) -> String {
        (0..3)
            .map(|i| fs::read_to_string(self.path(i).with_extension("log")).unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n")
    }
    async fn request(&self, i: usize, request: Request) -> Result<(), String> {
        let input = self.path(i).with_extension("request");
        let output = self.path(i).with_extension("response");
        let temp = self.path(i).with_extension("temp");
        let _ = fs::remove_file(&output);
        fs::write(&temp, serde_json::to_vec(&request).unwrap()).unwrap();
        fs::rename(temp, input).unwrap();
        read_response(&output).await
    }
    async fn write(&self, i: usize, change: Change) -> Result<(), String> {
        self.request(
            i,
            Request {
                session: None,
                change: Some(change),
                snapshot: false,
                ..Request::default()
            },
        )
        .await
    }
}

#[tokio::test]
async fn quarantined_leader_yields_with_next_member_down() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader(None).await;
    let stopped = (leader + 1) % 3;
    let survivor = (leader + 2) % 3;
    cluster.stop(stopped);
    cluster
        .request(
            leader,
            Request {
                quarantine: true,
                ..Request::default()
            },
        )
        .await
        .unwrap();
    let started = Instant::now();
    assert_eq!(cluster.leader(Some(leader)).await, survivor);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(cluster.status(leader).await.unwrap()["quarantined"], true);

    // Only these two processes remain. Committing proves that the quarantined
    // member still votes and replicates rather than being removed from quorum.
    cluster
        .write(survivor, Change::Checkpoint { data: vec![42] })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = cluster.status(leader).await.unwrap();
            assert_eq!(status["ready"], false);
            if status["state"]["checkpoint"] == serde_json::json!([42]) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    // Leadership-transfer elections bypass OpenRaft's election timer switch.
    // Even an explicit operator transfer must not activate the quarantined node.
    let response = reqwest::Client::new()
        .post(format!(
            "{}/admin/transfer/{}",
            cluster.configs[survivor].peers[&(survivor as u64 + 1)],
            leader + 1
        ))
        .bearer_auth(&cluster.configs[survivor].token)
        .header("x-eez-cluster", &cluster.configs[survivor].cluster)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
    for _ in 0..100 {
        let status = cluster.status(leader).await.unwrap();
        assert_eq!(status["ready"], false);
        assert_eq!(status["metrics"]["state"], "Follower");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(cluster.leader(Some(leader)).await, survivor);
    cluster
        .write(survivor, Change::Checkpoint { data: vec![43] })
        .await
        .unwrap();
}

#[tokio::test]
async fn all_quarantined_members_recover_without_restart() {
    let cluster = Cluster::new();
    let leader = cluster.leader(None).await;
    cluster
        .write(leader, Change::Checkpoint { data: vec![7] })
        .await
        .unwrap();
    for i in 0..3 {
        cluster
            .request(
                i,
                Request {
                    quarantine: true,
                    ..Request::default()
                },
            )
            .await
            .unwrap();
    }
    let revision = cluster.status(leader).await.unwrap()["state"]["revision"]
        .as_u64()
        .unwrap();
    assert!(
        cluster
            .request(
                leader,
                Request {
                    resume_campaigning: Some(revision),
                    ..Request::default()
                }
            )
            .await
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(5100)).await;
    for i in 0..3 {
        let status = cluster.status(i).await.unwrap();
        assert_eq!(status["quarantined"], true);
        assert_eq!(status["ready"], false);
    }
    // Elapsed time alone and a stale reconciliation snapshot cannot restore
    // eligibility. The application must explicitly report successful recovery.
    assert!(
        cluster
            .request(
                leader,
                Request {
                    resume_campaigning: Some(u64::MAX),
                    ..Request::default()
                }
            )
            .await
            .is_err()
    );
    cluster
        .request(
            leader,
            Request {
                resume_campaigning: Some(revision),
                ..Request::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(cluster.leader(None).await, leader);
    cluster
        .write(leader, Change::Checkpoint { data: vec![8] })
        .await
        .unwrap();
}

async fn read_response(path: &Path) -> Result<(), String> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(bytes) = fs::read(path)
                && let Ok(result) = serde_json::from_slice(&bytes)
            {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker command timed out")
}

#[tokio::test]
async fn process_restart_replays_large_checkpoints() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader(None).await;
    let lagger = (leader + 1) % 3;
    cluster.stop(lagger);
    // Each command fits the 16 MiB proposal limit, but batching these six
    // JSON byte arrays exceeds the 64 MiB HTTP limit. Stay below the snapshot
    // threshold so the restarted process must replay the actual log entries.
    for value in 200..206 {
        cluster
            .write(
                leader,
                Change::Checkpoint {
                    data: vec![value; 3 * 1024 * 1024],
                },
            )
            .await
            .unwrap();
    }
    cluster
        .write(leader, Change::Checkpoint { data: vec![42] })
        .await
        .unwrap();
    let expected = cluster.status(leader).await.unwrap()["metrics"]["last_applied"].clone();
    cluster.start(lagger);
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if cluster.status(lagger).await.is_some_and(|s| {
                s["metrics"]["last_applied"] == expected
                    && s["state"]["checkpoint"] == serde_json::json!([42])
                    && s["metrics"]["snapshot"].is_null()
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|e| panic!("large checkpoint catch-up failed: {e}; {}", cluster.logs()));
}

#[tokio::test]
async fn process_failover() {
    let mut cluster = Cluster::new();
    let first = cluster.leader(None).await;
    let old_session: Session =
        serde_json::from_value(cluster.status(first).await.unwrap()["state"]["session"].clone())
            .unwrap();
    let lagger = (first + 1) % 3;
    assert_eq!(
        reqwest::Client::new()
            .post(format!(
                "{}/admin/transfer/{}",
                cluster.configs[lagger].peers[&(lagger as u64 + 1)],
                first + 1
            ))
            .bearer_auth(&cluster.configs[lagger].token)
            .header("x-eez-cluster", &cluster.configs[lagger].cluster)
            .send()
            .await
            .unwrap()
            .status(),
        400,
        "a standby must not acknowledge a transfer it cannot perform"
    );
    cluster.stop(lagger);
    cluster
        .write(
            first,
            Change::Delivery {
                id: "signed-bundle".into(),
                data: vec![10, 20],
                checkpoint: vec![30, 40],
                branch: Some(branch(head("h5", "h4", 5))),
                expected: None,
            },
        )
        .await
        .unwrap();
    cluster
        .request(
            first,
            Request {
                session: None,
                change: None,
                snapshot: true,
                ..Request::default()
            },
        )
        .await
        .unwrap();
    cluster.start(lagger);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if cluster.status(lagger).await.is_some_and(|s| {
                s["state"]["head"]["hash"] == "h5" && !s["metrics"]["snapshot"].is_null()
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|e| {
        panic!(
            "lagging process did not receive snapshot: {e}; logs: {}",
            cluster.logs()
        )
    });
    let failed_at = Instant::now();
    cluster.stop(first);
    let next = cluster.leader(Some(first)).await;
    let takeover = failed_at.elapsed();
    let state = &cluster.status(next).await.unwrap()["state"];
    assert_eq!(state["head"]["hash"], "h5");
    assert_eq!(state["checkpoint"], serde_json::json!([30, 40]));
    assert_eq!(
        state["deliveries"]["signed-bundle"],
        serde_json::json!([10, 20])
    );
    assert!(
        cluster
            .request(
                next,
                Request {
                    session: Some(old_session),
                    change: Some(Change::Checkpoint { data: vec![99] }),
                    snapshot: false,
                    ..Request::default()
                }
            )
            .await
            .is_err()
    );
    cluster
        .write(
            next,
            Change::Head {
                expected: Some("h5".into()),
                branch: Branch {
                    settled: (3, "h3".into()),
                    blocks: vec![
                        head("replacement", "h3", 4),
                        head("child", "replacement", 5),
                    ],
                },
                checkpoint: vec![50],
            },
        )
        .await
        .unwrap();
    cluster.start(first);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if cluster
                .status(first)
                .await
                .is_some_and(|s| s["state"]["head"]["hash"] == "child")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    // The controller never published the replacement separately. Crash the
    // producer immediately after its child and verify both survive takeover.
    cluster.stop(next);
    let next = cluster.leader(Some(next)).await;
    let recovered = cluster.status(next).await.unwrap();
    assert_eq!(recovered["state"]["head"]["hash"], "child");
    assert_eq!(
        recovered["state"]["blocks"]["child"]["parent"],
        "replacement"
    );
    assert_eq!(recovered["state"]["blocks"]["replacement"]["parent"], "h3");
    for i in 0..3 {
        if i != next && cluster.children[i].is_some() {
            cluster.stop(i);
        }
    }
    assert!(
        cluster
            .write(next, Change::Checkpoint { data: vec![99] })
            .await
            .is_err()
    );
    assert_eq!(
        cluster.status(next).await.unwrap()["state"]["checkpoint"],
        serde_json::json!([50])
    );
    // No authentication, no access to operational state.
    assert_eq!(
        reqwest::get(format!(
            "{}/status",
            cluster.configs[next].peers[&(next as u64 + 1)]
        ))
        .await
        .unwrap()
        .status(),
        401
    );
    // Authentication must run before JSON extraction: malformed bodies are
    // still unauthorized, rather than reaching the parser and returning 400.
    assert_eq!(
        reqwest::Client::new()
            .post(format!(
                "{}/rpc/vote",
                cluster.configs[next].peers[&(next as u64 + 1)]
            ))
            .header("content-type", "application/json")
            .body("{")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    // A same-length wrong token is refused even with the right cluster header.
    let config = &cluster.configs[next];
    let wrong_token: String = config
        .token
        .chars()
        .map(|c| if c == 'x' { 'y' } else { 'x' })
        .collect();
    assert_eq!(
        reqwest::Client::new()
            .get(format!("{}/status", config.peers[&(next as u64 + 1)]))
            .bearer_auth(wrong_token)
            .header("x-eez-cluster", &config.cluster)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    eprintln!(
        "three-process takeover: {takeover:?}; snapshot catch-up, restart, rewind, stale-term and quorum-loss checks passed"
    );
}

#[tokio::test]
async fn paused_old_leader_cannot_publish_after_takeover() {
    let cluster = Cluster::new();
    let first = cluster.leader(None).await;
    let old_session: Session =
        serde_json::from_value(cluster.status(first).await.unwrap()["state"]["session"].clone())
            .unwrap();
    let pid = cluster.children[first].as_ref().unwrap().id().to_string();
    assert!(
        Process::new("kill")
            .args(["-STOP", &pid])
            .status()
            .unwrap()
            .success()
    );
    let next = cluster.leader(Some(first)).await;
    cluster
        .write(next, Change::Checkpoint { data: vec![42] })
        .await
        .unwrap();
    assert!(
        Process::new("kill")
            .args(["-CONT", &pid])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        cluster
            .request(
                first,
                Request {
                    session: Some(old_session),
                    change: Some(Change::Checkpoint { data: vec![99] }),
                    snapshot: false,
                    ..Request::default()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(
        cluster.status(next).await.unwrap()["state"]["checkpoint"],
        serde_json::json!([42])
    );
}
