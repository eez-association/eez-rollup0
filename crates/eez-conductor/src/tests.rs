use super::*;
use state::{Base, Branch};
use std::{
    fs,
    path::Path,
    process::{Child, Command as Process, Stdio},
    time::Instant,
};

#[tokio::test]
async fn legacy_checkpoint_storage_is_rejected_before_joining() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("raft.db");
    drop(
        storage::Store::open(path.clone(), "v4:previous:1".into())
            .await
            .unwrap(),
    );
    let config = serde_json::from_value(serde_json::json!({
        "id":1, "cluster":"previous", "listen":"127.0.0.1:0",
        "peers":{"1":"http://127.0.0.1:1","2":"http://127.0.0.1:2","3":"http://127.0.0.1:3"},
        "storage":path, "token":"trusted-test-cluster-secret-token"
    }))
    .unwrap();
    let error = Conductor::start(config).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("format v4; this build requires v5"),
        "{error}"
    );
}

/// Quarantining a member that is not ready, and releasing it, each change
/// what `candidate` returns, so each wakes the member's leadership watch.
#[tokio::test]
async fn quarantine_and_release_wake_the_leadership_watch() {
    let dir = tempfile::tempdir().unwrap();
    let config: Config = serde_json::from_value(serde_json::json!({
        "id": 1, "cluster": "quarantine-wakes", "listen": "127.0.0.1:0",
        "peers": {"1": "http://127.0.0.1:1", "2": "http://127.0.0.1:2", "3": "http://127.0.0.1:3"},
        "storage": dir.path().join("raft.db"), "token": "trusted-test-cluster-secret-token",
        "rpc_timeout_ms": 50, "health_timeout_ms": 100,
        "election_min_ms": 60000, "election_max_ms": 120000
    }))
    .unwrap();
    let conductor = Conductor::start(config).await.unwrap();
    let mut leadership = conductor.subscribe_leadership();
    leadership.mark_seen();
    conductor.quarantine();
    tokio::time::timeout(Duration::from_millis(500), leadership.changed())
        .await
        .expect("a quarantine wakes the watch")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    leadership.mark_seen();
    assert!(
        conductor
            .resume_campaigning(conductor.state().revision)
            .await
    );
    tokio::time::timeout(Duration::from_millis(500), leadership.changed())
        .await
        .expect("a release wakes the watch")
        .unwrap();
    conductor.shutdown().await.unwrap();
}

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
        .operations()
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
        .operations()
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
    let work = conductor
        .operations()
        .scope(session, budget, std::future::pending::<()>());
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

/// The state machine in memory: the small record and the stored rows.
#[derive(Debug, Default, Clone)]
struct Machine {
    state: State,
    rows: BTreeMap<String, state::Row>,
}

impl state::Rows for BTreeMap<String, state::Row> {
    fn get(&self, hash: &str) -> std::io::Result<Option<Vec<u8>>> {
        Ok(BTreeMap::get(self, hash).map(|row| row.bytes.clone()))
    }
    fn parent(&self, number: u64, hash: &str) -> std::io::Result<Option<String>> {
        let row = BTreeMap::get(self, hash).filter(|row| row.number == number);
        Ok(row.map(|row| row.parent.clone()))
    }
    fn below(&self, number: u64) -> std::io::Result<Vec<(u64, String)>> {
        Ok(self
            .iter()
            .filter(|(_, row)| row.number < number)
            .map(|(hash, row)| (row.number, hash.clone()))
            .collect())
    }
}

impl Machine {
    /// Apply a command and write its rows, as the store does in one transaction.
    fn apply(
        &mut self,
        session: Session,
        change: Change,
        term: u64,
        node: u64,
    ) -> Result<(), String> {
        let command = Command { session, change };
        let changes = self.state.apply(command, term, node, &self.rows).unwrap()?;
        self.rows.extend(changes.put);
        for (_, hash) in changes.delete {
            self.rows.remove(&hash);
        }
        Ok(())
    }
    fn block(&self, hash: &str) -> Head {
        serde_json::from_slice(&self.rows[hash].bytes).unwrap()
    }
    /// Everything a refused command must leave unchanged.
    fn image(&self) -> (serde_json::Value, BTreeMap<String, state::Row>) {
        (
            serde_json::to_value(&self.state).unwrap(),
            self.rows.clone(),
        )
    }
}

fn at(
    machine: &mut Machine,
    session: Session,
    change: Change,
    term: u64,
    node: u64,
) -> Result<(), String> {
    machine.apply(session, change, term, node)
}

/// Apply a command in a log entry from the proposing session's own term.
fn run(machine: &mut Machine, session: Session, change: Change) -> Result<(), String> {
    at(machine, session, change, session.term, session.node)
}

fn activation(clock_ms: u64, expected_revision: u64) -> Change {
    Change::Activate {
        clock_ms,
        expected_revision,
    }
}

fn activate(machine: &mut Machine, session: Session, clock_ms: u64) -> Result<(), String> {
    let revision = machine.state.revision;
    run(machine, session, activation(clock_ms, revision))
}

#[test]
fn state_fences_terms_and_preserves_replacements() {
    let mut machine = Machine::default();
    let session = Session { term: 2, node: 1 };
    activate(&mut machine, session, 9).unwrap();
    let original = head("a", "parent", 5);
    let change = Change::Head {
        expected: None,
        branch: branch(original.clone()),
        checkpoint: vec![1],
    };
    run(&mut machine, session, change).unwrap();
    let change = Change::Delivery {
        id: "bundle".into(),
        data: vec![2],
        checkpoint: vec![3],
        branch: Some(branch(head("b", "parent", 5))),
        expected: Some("a".into()),
    };
    run(&mut machine, session, change).unwrap();
    assert_eq!(machine.block("a"), original);
    assert_eq!(machine.state.head.as_ref().unwrap().hash, "b");
    assert_eq!(machine.state.checkpoint, vec![3]);
    let before = machine.image();
    let successor = Session { term: 3, node: 2 };
    for (session, change, term, node) in [
        (session, activation(99, 0), 2, 1),
        (session, Change::Checkpoint { data: vec![9] }, 3, 2),
        (successor, Change::Checkpoint { data: vec![9] }, 3, 2),
        (
            session,
            Change::Head {
                expected: Some("a".into()),
                branch: branch(head("c", "b", 6)),
                checkpoint: vec![],
            },
            2,
            1,
        ),
        (
            session,
            Change::Delivery {
                id: "bundle".into(),
                data: vec![99],
                checkpoint: vec![],
                branch: None,
                expected: Some("b".into()),
            },
            2,
            1,
        ),
    ] {
        assert!(at(&mut machine, session, change, term, node).is_err());
        assert_eq!(machine.image(), before);
    }
    // A successor whose clock runs an hour ahead still takes the previous
    // epoch plus 1.
    activate(&mut machine, successor, 9 + 3_600_000).unwrap();
    assert_eq!(machine.state.epoch, 10);
}

/// A base at `l2_number`, confirmed by the post in L1 block `l1`.
fn base(l2_number: u64, l2_hash: &str, l1: u64) -> Base {
    Base {
        l2_number,
        l2_hash: l2_hash.into(),
        l1_number: l1,
        l1_hash: format!("l1-{l1}"),
        l1_log_index: 0,
    }
}

/// `head` alone on its parent as the base.
fn branch(head: Head) -> Branch {
    Branch {
        base: base(head.number - 1, &head.parent, head.number - 1),
        blocks: vec![head],
    }
}

/// A head write of `blocks` on `base`.
fn write(expected: Option<&str>, base: Base, blocks: Vec<Head>) -> Change {
    Change::Head {
        expected: expected.map(Into::into),
        branch: Branch { base, blocks },
        checkpoint: vec![],
    }
}

#[test]
fn head_write_moves_the_base_and_deletes_the_rows_at_or_below_it() {
    let session = Session { term: 1, node: 1 };
    let mut machine = Machine::default();
    activate(&mut machine, session, 1).unwrap();
    let blocks = vec![head("a", "g", 1), head("b", "a", 2), head("c", "b", 3)];
    run(&mut machine, session, write(None, base(0, "g", 9), blocks)).unwrap();
    assert_eq!(machine.rows.len(), 3);
    // L1 confirms b: a and b go, c stays.
    run(
        &mut machine,
        session,
        write(Some("c"), base(2, "b", 10), vec![head("d", "c", 4)]),
    )
    .unwrap();
    assert_eq!(machine.rows.keys().collect::<Vec<_>>(), ["c", "d"]);
    assert_eq!(machine.state.base, Some(base(2, "b", 10)));
    // A head at its own base keeps its row.
    run(
        &mut machine,
        session,
        write(Some("d"), base(4, "d", 11), vec![head("d", "c", 4)]),
    )
    .unwrap();
    assert_eq!(machine.rows.keys().collect::<Vec<_>>(), ["d"]);
    assert_eq!(machine.state.head.as_ref().unwrap().hash, "d");
    // A delivery without blocks and a checkpoint keep the base.
    let delivery = Change::Delivery {
        id: "bundle".into(),
        data: vec![1],
        checkpoint: vec![2],
        branch: None,
        expected: Some("d".into()),
    };
    run(&mut machine, session, delivery).unwrap();
    run(&mut machine, session, Change::Checkpoint { data: vec![3] }).unwrap();
    assert_eq!(machine.state.base, Some(base(4, "d", 11)));
}

#[test]
fn reorg_child_requires_replacement_parent_in_the_same_atomic_write() {
    let session = Session { term: 1, node: 1 };
    let mut machine = Machine::default();
    activate(&mut machine, session, 1).unwrap();
    let change = Change::Head {
        expected: None,
        branch: branch(head("old", "safe", 5)),
        checkpoint: vec![1],
    };
    run(&mut machine, session, change).unwrap();
    let before = machine.image();
    for delivery in [false, true] {
        for complete in [false, true] {
            let mut proposed = machine.clone();
            let mut blocks = vec![head("child", "replacement", 6)];
            if complete {
                blocks.insert(0, head("replacement", "safe", 5));
            }
            let branch = Branch {
                base: base(4, "safe", 4),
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
            let result = run(&mut proposed, session, change);
            if complete {
                result.unwrap();
                assert_eq!(proposed.state.head.as_ref().unwrap().hash, "child");
                assert_eq!(
                    proposed.block("child").parent,
                    proposed.block("replacement").hash
                );
                assert_eq!(proposed.state.checkpoint, vec![2]);
            } else {
                assert_eq!(result.unwrap_err(), state::DESCENT_REFUSED);
                assert_eq!(proposed.image(), before);
            }
        }
    }
}

/// The descent rule: a head write descends from the committed head or from
/// its base, a base moves back only on another L1 block, and to another block
/// at its height on the same L1 block only by a later post.
#[test]
fn head_write_descends_from_the_committed_head_or_its_base() {
    let session = Session { term: 1, node: 1 };
    let mut machine = Machine::default();
    activate(&mut machine, session, 1).unwrap();
    let chain = vec![head("a", "g", 1), head("b", "a", 2), head("c", "b", 3)];
    run(&mut machine, session, write(None, base(0, "g", 9), chain)).unwrap();
    // Committed head d at 4; L1 block 10 confirms b at 2; rows c and d.
    run(
        &mut machine,
        session,
        write(Some("c"), base(2, "b", 10), vec![head("d", "c", 4)]),
    )
    .unwrap();
    for (case, base, blocks, accepted) in [
        ("extension", base(2, "b", 10), vec![head("e", "d", 5)], true),
        (
            "fork above the base",
            base(2, "b", 10),
            vec![head("f", "c", 4)],
            true,
        ),
        (
            "a later post in the same L1 block",
            base(3, "c", 10),
            vec![head("e", "d", 5)],
            true,
        ),
        (
            "base moved back on the same L1 block",
            base(1, "a", 10),
            vec![head("x", "a", 2)],
            false,
        ),
        (
            "base moved back on another L1 block",
            base(1, "a", 11),
            vec![head("x", "a", 2)],
            true,
        ),
        (
            "two L2 blocks at one height by one post",
            base(2, "b2", 10),
            vec![head("y", "b2", 3)],
            false,
        ),
        (
            "a later post in the same L1 block resumed the batch at the base's height",
            Base {
                l1_log_index: 1,
                ..base(2, "b2", 10)
            },
            vec![head("y", "b2", 3)],
            true,
        ),
        (
            "no path to the committed head or the base",
            base(2, "b", 10),
            vec![head("z", "lost", 6)],
            false,
        ),
    ] {
        let mut proposed = machine.clone();
        let result = run(&mut proposed, session, write(Some("d"), base, blocks));
        if accepted {
            result.unwrap_or_else(|e| panic!("{case}: {e}"));
        } else {
            assert_eq!(result.unwrap_err(), state::DESCENT_REFUSED, "{case}");
        }
    }
}

fn head(hash: &str, parent: &str, number: u64) -> Head {
    Head {
        hash: hash.into(),
        parent: parent.into(),
        number,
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
    /// Blocks the member must hold, byte for byte.
    expect_blocks: Vec<Head>,
}

/// Test children send snapshots in pieces this small.
const TEST_PIECE_BYTES: usize = 16 * 1024;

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
                    let last = conductor.raft.metrics().borrow_watched().last_applied;
                    let index = last.unwrap().index;
                    let wait = || conductor.raft.wait(Some(Duration::from_secs(10)));
                    conductor.raft.trigger().snapshot().await?;
                    let built = |m: &openraft::RaftMetrics<TypeConfig>| {
                        m.snapshot.is_some_and(|s| s.index >= index)
                    };
                    wait().metrics(built, "snapshot").await?;
                    conductor.raft.trigger().purge_log(index).await?;
                    let purged = |m: &openraft::RaftMetrics<TypeConfig>| {
                        m.purged.is_some_and(|p| p.index >= index)
                    };
                    wait().metrics(purged, "purge").await?;
                }
                for expected in &request.expect_blocks {
                    if conductor.block(&expected.hash).await?.as_ref() != Some(expected) {
                        bail!("block {} is missing or differs", expected.hash);
                    }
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
    /// Holds each member's port while its process is down or starting.
    _ports: Vec<tokio::net::TcpSocket>,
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
        Self::with_heartbeat(100)
    }
    fn with_heartbeat(heartbeat_ms: u64) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let sockets: Vec<_> = (0..3)
            .map(|_| Conductor::loopback_socket().unwrap())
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
                heartbeat_ms,
                election_min_ms: 500,
                election_max_ms: 1000,
            })
            .collect();
        let mut cluster = Self {
            dir,
            configs,
            children: vec![None, None, None],
            _ports: sockets,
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
                .env(
                    "EEZ_CONDUCTOR_TEST_PIECE_BYTES",
                    TEST_PIECE_BYTES.to_string(),
                )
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
    fn signal(&self, i: usize, signal: &str) {
        let pid = self.children[i].as_ref().unwrap().id().to_string();
        let status = Process::new("kill").args([signal, &pid]).status();
        assert!(status.unwrap().success());
    }
    fn url(&self, i: usize) -> &str {
        &self.configs[i].peers[&(i as u64 + 1)]
    }
    /// An authenticated request to member `i`'s HTTP API.
    fn api(&self, i: usize, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        reqwest::Client::new()
            .request(method, format!("{}{path}", self.url(i)))
            .bearer_auth(&self.configs[i].token)
            .header("x-eez-cluster", &self.configs[i].cluster)
    }
    async fn status(&self, i: usize) -> Option<serde_json::Value> {
        let request = self.api(i, reqwest::Method::GET, "/status");
        let response = request.timeout(Duration::from_millis(300)).send().await;
        response.ok()?.json().await.ok()
    }
    async fn session(&self, i: usize) -> Session {
        serde_json::from_value(self.status(i).await.unwrap()["state"]["session"].clone()).unwrap()
    }
    /// Ask member `from` to transfer leadership to member `to`: the reply's
    /// status and text.
    async fn transfer(&self, from: usize, to: usize) -> (reqwest::StatusCode, String) {
        let path = format!("/admin/transfer/{}", to + 1);
        let request = self.api(from, reqwest::Method::POST, &path);
        let response = request.send().await.unwrap();
        (response.status(), response.text().await.unwrap())
    }
    /// Poll member `i` until its status satisfies `done`.
    async fn until(&self, i: usize, secs: u64, done: impl Fn(&serde_json::Value) -> bool) {
        tokio::time::timeout(Duration::from_secs(secs), async {
            while !self.status(i).await.is_some_and(|s| done(&s)) {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|e| panic!("member {i} did not converge: {e}; logs: {}", self.logs()));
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
        let change = Some(change);
        self.request(
            i,
            Request {
                change,
                ..Request::default()
            },
        )
        .await
    }
    /// Write `change` on member `i` under an explicit (possibly stale) session.
    async fn write_as(&self, i: usize, session: Session, change: Change) -> Result<(), String> {
        let (session, change) = (Some(session), Some(change));
        let request = Request {
            session,
            change,
            ..Request::default()
        };
        self.request(i, request).await
    }
    async fn quarantine(&self, i: usize) -> Result<(), String> {
        let request = Request {
            quarantine: true,
            ..Request::default()
        };
        self.request(i, request).await
    }
    async fn resume(&self, i: usize, revision: u64) -> Result<(), String> {
        let resume_campaigning = Some(revision);
        let request = Request {
            resume_campaigning,
            ..Request::default()
        };
        self.request(i, request).await
    }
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
async fn quarantined_leader_yields_with_next_member_down() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader(None).await;
    let stopped = (leader + 1) % 3;
    let survivor = (leader + 2) % 3;
    cluster.stop(stopped);
    cluster.quarantine(leader).await.unwrap();
    let started = Instant::now();
    assert_eq!(cluster.leader(Some(leader)).await, survivor);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(cluster.status(leader).await.unwrap()["quarantined"], true);

    // Only these two processes remain. Committing proves that the quarantined
    // member still votes and replicates rather than being removed from quorum.
    let change = Change::Checkpoint { data: vec![42] };
    cluster.write(survivor, change).await.unwrap();
    cluster
        .until(leader, 5, |status| {
            assert_eq!(status["ready"], false);
            status["state"]["checkpoint"] == serde_json::json!("Kg==")
        })
        .await;

    // Leadership-transfer elections bypass OpenRaft's election timer switch.
    // Even an explicit operator transfer must not activate the quarantined node.
    let (accepted, _) = cluster.transfer(survivor, leader).await;
    assert_eq!(accepted, reqwest::StatusCode::ACCEPTED);
    for _ in 0..100 {
        let status = cluster.status(leader).await.unwrap();
        assert_eq!(status["ready"], false);
        assert_eq!(status["metrics"]["state"], "Follower");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(cluster.leader(Some(leader)).await, survivor);
    let change = Change::Checkpoint { data: vec![43] };
    cluster.write(survivor, change).await.unwrap();
}

#[tokio::test]
async fn all_quarantined_members_recover_without_restart() {
    let cluster = Cluster::new();
    let leader = cluster.leader(None).await;
    let change = Change::Checkpoint { data: vec![7] };
    cluster.write(leader, change).await.unwrap();
    for i in 0..3 {
        cluster.quarantine(i).await.unwrap();
    }
    let status = cluster.status(leader).await.unwrap();
    let revision = status["state"]["revision"].as_u64().unwrap();
    assert!(cluster.resume(leader, revision).await.is_err());
    tokio::time::sleep(Duration::from_millis(5100)).await;
    for i in 0..3 {
        let status = cluster.status(i).await.unwrap();
        assert_eq!(status["quarantined"], true);
        assert_eq!(status["ready"], false);
    }
    // Elapsed time alone and a stale reconciliation snapshot cannot restore
    // eligibility. The application must explicitly report successful recovery.
    assert!(cluster.resume(leader, u64::MAX).await.is_err());
    cluster.resume(leader, revision).await.unwrap();
    assert_eq!(cluster.leader(None).await, leader);
    let change = Change::Checkpoint { data: vec![8] };
    cluster.write(leader, change).await.unwrap();
}

#[tokio::test]
async fn process_restart_replays_large_checkpoints() {
    // A 15 ms heartbeat on loopback stands in for 100 ms over a real link: an
    // entry must replicate within the write timeout, not one heartbeat.
    let mut cluster = Cluster::with_heartbeat(15);
    let leader = cluster.leader(None).await;
    let lagger = (leader + 1) % 3;
    cluster.stop(lagger);
    // Each command fits the 16 MiB proposal limit (11 MiB is ~14.7 MiB as
    // base64), but batching these five exceeds the 64 MiB HTTP limit. Stay below
    // the snapshot threshold so the restarted process must replay the log entries.
    for value in 200..205 {
        let data = vec![value; 11 * 1024 * 1024];
        cluster
            .write(leader, Change::Checkpoint { data })
            .await
            .unwrap();
    }
    let change = Change::Checkpoint { data: vec![42] };
    cluster.write(leader, change).await.unwrap();
    let expected = cluster.status(leader).await.unwrap()["metrics"]["last_applied"].clone();
    cluster.start(lagger);
    cluster
        .until(lagger, 60, |s| {
            s["metrics"]["last_applied"] == expected
                && s["state"]["checkpoint"] == serde_json::json!("Kg==")
                && s["metrics"]["snapshot"].is_null()
        })
        .await;
}

/// Member `i`'s snapshot files beside its database.
fn snapshot_files(dir: &Path, i: usize) -> Vec<String> {
    let prefix = format!("{i}.db.");
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with(&prefix))
        .collect()
}

#[tokio::test]
async fn member_installs_a_snapshot_in_pieces_and_keeps_its_rows() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader(None).await;
    let lagger = (leader + 1) % 3;
    cluster.stop(lagger);
    // Six blocks of 20 KiB: the snapshot spans several pieces.
    let mut blocks: Vec<Head> = Vec::new();
    for number in 1..=6u64 {
        let parent = blocks.last().map_or("h0".into(), |b| b.hash.clone());
        let fill = "x".repeat(20 * 1024);
        let block = Head {
            payload: format!(r#"{{"block":{number},"fill":"{fill}"}}"#).into_bytes(),
            ..head(&format!("h{number}"), &parent, number)
        };
        // No L1 post: the base stays at genesis, and every block stays.
        let expected = blocks.last().map(|b| b.hash.as_str());
        let change = write(expected, base(0, "h0", 0), vec![block.clone()]);
        cluster.write(leader, change).await.unwrap();
        blocks.push(block);
    }
    let snapshot = Request {
        snapshot: true,
        ..Request::default()
    };
    cluster.request(leader, snapshot).await.unwrap();
    cluster.start(lagger);
    cluster
        .until(lagger, 20, |s| {
            s["state"]["head"]["hash"] == "h6" && !s["metrics"]["snapshot"].is_null()
        })
        .await;
    let holds_blocks = || Request {
        expect_blocks: blocks.clone(),
        ..Request::default()
    };
    cluster.request(lagger, holds_blocks()).await.unwrap();
    // Only its own copy of the snapshot remains, and it took several pieces.
    let files = snapshot_files(cluster.dir.path(), lagger);
    assert_eq!(files.len(), 1, "{files:?}");
    let size = fs::metadata(cluster.dir.path().join(&files[0]))
        .unwrap()
        .len();
    assert!(size > 3 * TEST_PIECE_BYTES as u64, "{size}");
    // Its rows survive a restart.
    cluster.stop(lagger);
    cluster.start(lagger);
    cluster
        .until(lagger, 10, |s| s["state"]["head"]["hash"] == "h6")
        .await;
    cluster.request(lagger, holds_blocks()).await.unwrap();
}

async fn unauthorized(request: reqwest::RequestBuilder) {
    assert_eq!(request.send().await.unwrap().status(), 401);
}

#[tokio::test]
async fn process_failover() {
    let mut cluster = Cluster::new();
    let first = cluster.leader(None).await;
    let lagger = (first + 1) % 3;
    let (refused, reason) = cluster.transfer(lagger, first).await;
    assert_eq!(
        refused, 400,
        "a standby must not acknowledge a transfer it cannot perform"
    );
    assert_eq!(
        reason,
        "only the current Raft leader can transfer leadership"
    );
    cluster.stop(lagger);
    let delivery = Change::Delivery {
        id: "signed-bundle".into(),
        data: vec![10, 20],
        checkpoint: vec![30, 40],
        branch: Some(branch(head("h5", "h4", 5))),
        expected: None,
    };
    cluster.write(first, delivery).await.unwrap();
    let snapshot = Request {
        snapshot: true,
        ..Request::default()
    };
    cluster.request(first, snapshot).await.unwrap();
    cluster.start(lagger);
    cluster
        .until(lagger, 10, |s| {
            s["state"]["head"]["hash"] == "h5" && !s["metrics"]["snapshot"].is_null()
        })
        .await;
    cluster.stop(first);
    let next = cluster.leader(Some(first)).await;
    let state = &cluster.status(next).await.unwrap()["state"];
    assert_eq!(state["head"]["hash"], "h5");
    assert_eq!(state["checkpoint"], serde_json::json!("Hig="));
    let bundle = &state["deliveries"]["signed-bundle"];
    assert_eq!(bundle, &serde_json::json!("ChQ="));
    // The restarted old leader catches up on what it missed.
    let change = Change::Checkpoint { data: vec![50] };
    cluster.write(next, change).await.unwrap();
    cluster.start(first);
    cluster
        .until(first, 10, |s| {
            s["state"]["checkpoint"] == serde_json::json!("Mg==")
                && s["state"]["head"]["hash"] == "h5"
        })
        .await;
    // Without a quorum the leader cannot commit.
    assert_eq!(cluster.leader(None).await, next);
    for i in (0..3).filter(|&i| i != next) {
        cluster.stop(i);
    }
    let change = Change::Checkpoint { data: vec![99] };
    assert!(cluster.write(next, change).await.is_err());
    let state = &cluster.status(next).await.unwrap()["state"];
    assert_eq!(state["checkpoint"], serde_json::json!("Mg=="));

    let client = reqwest::Client::new();
    let url = cluster.url(next);
    // No authentication, no access to operational state.
    unauthorized(client.get(format!("{url}/status"))).await;
    // Authentication must run before JSON extraction: malformed bodies are
    // still unauthorized, rather than reaching the parser and returning 400.
    let vote = client.post(format!("{url}/rpc/vote"));
    unauthorized(vote.header("content-type", "application/json").body("{")).await;
    // A same-length wrong token is refused even with the right cluster header.
    let config = &cluster.configs[next];
    let wrong: String = config
        .token
        .chars()
        .map(|c| if c == 'x' { 'y' } else { 'x' })
        .collect();
    let status = client.get(format!("{url}/status")).bearer_auth(wrong);
    unauthorized(status.header("x-eez-cluster", &config.cluster)).await;
}

#[tokio::test]
async fn paused_old_leader_cannot_publish_after_takeover() {
    let cluster = Cluster::new();
    let first = cluster.leader(None).await;
    let old_session = cluster.session(first).await;
    cluster.signal(first, "-STOP");
    let next = cluster.leader(Some(first)).await;
    let change = Change::Checkpoint { data: vec![42] };
    cluster.write(next, change).await.unwrap();
    cluster.signal(first, "-CONT");
    let stale = Change::Checkpoint { data: vec![99] };
    assert!(cluster.write_as(first, old_session, stale).await.is_err());
    let state = &cluster.status(next).await.unwrap()["state"];
    assert_eq!(state["checkpoint"], serde_json::json!("Kg=="));
}

#[tokio::test]
async fn json_checkpoints_replicate_byte_for_byte_through_log_and_snapshot() {
    let storage = tempfile::tempdir().unwrap();
    let mut sockets: Vec<_> = (0..3)
        .map(|_| Some(Conductor::loopback_socket().unwrap()))
        .collect();
    let addresses: Vec<_> = sockets
        .iter()
        .map(|s| s.as_ref().unwrap().local_addr().unwrap())
        .collect();
    let peers: std::collections::BTreeMap<_, _> = addresses
        .iter()
        .enumerate()
        .map(|(i, a)| ((i + 1) as u64, format!("http://{a}")))
        .collect();
    let mut start = |i: usize| {
        let config = serde_json::json!({
            "id": i + 1, "cluster": "verbatim", "listen": addresses[i], "peers": peers,
            "storage": storage.path().join(format!("{i}.db")),
            "token": "trusted-test-cluster-secret-token", "bootstrap": i == 0
        });
        let socket = sockets[i].take().unwrap();
        Conductor::start_on(serde_json::from_value(config).unwrap(), socket)
    };
    // The third member joins only after the log is compacted into a snapshot.
    let members = vec![start(0).await.unwrap(), start(1).await.unwrap()];
    let (leader, session) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            for c in &members {
                if let Some(session) = c.candidate()
                    && c.activate(session, 1, c.state().revision).await.is_ok()
                {
                    return (c.clone(), session);
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no leader activated");
    let checkpoint = |n: u32| {
        format!(
            r#"{{"1":[{{"n":{n},"fee":340282366920938463463374607431768211455}}, "{}"]}}"#,
            "x".repeat(2048)
        )
        .into_bytes()
    };
    // A stored block's JSON payload travels as its own row.
    let block = Head {
        payload: checkpoint(7),
        ..head("h5", "h4", 5)
    };
    let change = Change::Head {
        expected: None,
        branch: branch(block.clone()),
        checkpoint: vec![],
    };
    leader.write(session, change).await.unwrap();
    for n in 0..300 {
        leader
            .write(
                session,
                Change::Checkpoint {
                    data: checkpoint(n),
                },
            )
            .await
            .unwrap();
    }
    // Snapshot and purge through the last write: the late member can then get
    // its state only from the snapshot, not by replaying log entries.
    let last = leader
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .unwrap()
        .index;
    leader.raft.trigger().snapshot().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while leader
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|s| s.index)
            != Some(last)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the leader snapshots its last write");
    leader.raft.trigger().purge_log(last).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while leader
            .raft
            .metrics()
            .borrow_watched()
            .purged
            .map(|p| p.index)
            != Some(last)
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the leader purges its log");
    let late = start(2).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while [&members[0], &members[1], &late]
            .iter()
            .any(|c| c.state().checkpoint != checkpoint(299))
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("every member holds the exact checkpoint bytes");
    assert_eq!(late.block("h5").await.unwrap(), Some(block));
    assert!(!late.has_block("h4").await.unwrap());
    for member in members.into_iter().chain([late]) {
        member.shutdown().await.unwrap();
    }
}
