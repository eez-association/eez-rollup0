//! In-process fixtures for crates that integrate the conductor. Behind the
//! `test-utils` feature; never compiled into production builds.

use std::time::Duration;

use crate::{Conductor, state::Session};

const TOKEN: &str = "trusted-test-cluster-secret-token";

impl Conductor {
    /// Application ReadIndex requests, excluding Raft's own heartbeats.
    pub fn read_index_requests(&self) -> u64 {
        self.read_index_requests
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// A three-member in-process cluster whose elected leader has activated.
#[derive(Debug)]
pub struct LeaderCluster {
    pub members: Vec<Conductor>,
    pub leader: Conductor,
    pub session: Session,
    _storage: tempfile::TempDir,
}

impl LeaderCluster {
    pub async fn shutdown(self) {
        for member in self.members {
            member.shutdown().await.unwrap();
        }
    }
}

/// Start three members on loopback ports and wait for one to lead and activate.
pub async fn leader_cluster(name: &str) -> LeaderCluster {
    let storage = tempfile::tempdir().unwrap();
    let sockets: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addresses: Vec<_> = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
    let peers: std::collections::BTreeMap<_, _> = addresses
        .iter()
        .enumerate()
        .map(|(i, a)| ((i + 1) as u64, format!("http://{a}")))
        .collect();
    drop(sockets);
    let mut members = Vec::new();
    for (i, address) in addresses.iter().enumerate() {
        let config = serde_json::json!({
            "id": i + 1, "cluster": name, "listen": address, "peers": peers,
            "storage": storage.path().join(format!("{i}.db")), "token": TOKEN, "bootstrap": i == 0
        });
        members.push(
            Conductor::start(serde_json::from_value(config).unwrap())
                .await
                .unwrap(),
        );
    }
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
    LeaderCluster {
        members,
        leader,
        session,
        _storage: storage,
    }
}

/// One member of an unreachable three-member cluster: it never leads, so every
/// production session is refused. The directory must outlive the conductor.
pub async fn standby(name: &str, storage: &std::path::Path) -> Conductor {
    let config = serde_json::json!({
        "id": 1, "cluster": name, "listen": "127.0.0.1:0",
        "peers": {"1": "http://127.0.0.1:1", "2": "http://127.0.0.1:2", "3": "http://127.0.0.1:3"},
        "storage": storage.join("raft.db"), "token": TOKEN
    });
    Conductor::start(serde_json::from_value(config).unwrap())
        .await
        .unwrap()
}
