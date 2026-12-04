use std::{fmt::Debug, io, ops::RangeBounds, sync::Arc};

use futures_util::{Stream, StreamExt};
use openraft::impls::EntryPayload;
use openraft::storage::{EntryResponder, IOFlushed, LogState, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{OptionalSend, RaftLogReader, RaftSnapshotBuilder};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::watch;

use crate::{TypeConfig, state::State};

const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Applied {
    last: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
    state: State,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SavedSnapshot {
    meta: SnapshotMetaOf<TypeConfig>,
    #[serde(with = "crate::state::base64_bytes")]
    data: Vec<u8>,
}

/// redb transactions are durable before acknowledging Raft IO. Blocking disk
/// work runs outside Tokio workers, including reads and snapshot installation.
#[derive(Clone, Debug)]
pub(crate) struct Store {
    db: Arc<Database>,
    pub state: watch::Sender<State>,
}

fn io_error(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}
fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(io_error)
}
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice(bytes).map_err(io_error)
}

/// The identity is `<format>:<cluster>:<member>`. Name a format change apart
/// from a wrong cluster or member, which an operator fixes differently.
fn identity_mismatch(previous: &[u8], identity: &str) -> String {
    let previous = String::from_utf8_lossy(previous);
    match (previous.split_once(':'), identity.split_once(':')) {
        (Some((old, rest)), Some((new, current))) if old != new && rest == current => format!(
            "conductor storage uses format {old}; this build requires {new}. \
             Start this member from an empty database"
        ),
        _ => "conductor storage belongs to another cluster/member".into(),
    }
}

impl Store {
    pub async fn open(path: std::path::PathBuf, identity: String) -> io::Result<Self> {
        let db = tokio::task::spawn_blocking(move || -> io::Result<_> {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)?;
            }
            let db = Database::create(path).map_err(io_error)?;
            let tx = db.begin_write().map_err(io_error)?;
            {
                let mut meta = tx.open_table(META).map_err(io_error)?;
                let previous = meta
                    .get("identity")
                    .map_err(io_error)?
                    .map(|v| v.value().to_vec());
                if let Some(previous) = previous {
                    if previous != identity.as_bytes() {
                        return Err(io_error(identity_mismatch(&previous, &identity)));
                    }
                } else {
                    meta.insert("identity", identity.as_bytes())
                        .map_err(io_error)?;
                }
                tx.open_table(LOG).map_err(io_error)?;
            }
            tx.commit().map_err(io_error)?;
            Ok(Arc::new(db))
        })
        .await
        .map_err(io_error)??;
        let store = Self {
            db,
            state: watch::channel(State::default()).0,
        };
        let applied: Applied = store.get("applied").await?.unwrap_or_default();
        store.state.send_replace(applied.state);
        Ok(store)
    }

    async fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Database) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || f(&db))
            .await
            .map_err(io_error)?
    }

    async fn get<T: DeserializeOwned + Send + 'static>(
        &self,
        key: &'static str,
    ) -> io::Result<Option<T>> {
        self.blocking(move |db| {
            let tx = db.begin_read().map_err(io_error)?;
            let table = tx.open_table(META).map_err(io_error)?;
            table
                .get(key)
                .map_err(io_error)?
                .map(|v| decode(v.value()))
                .transpose()
        })
        .await
    }

    async fn put<T: Serialize>(&self, key: &'static str, value: &T) -> io::Result<()> {
        let bytes = encode(value)?;
        self.blocking(move |db| {
            let tx = db.begin_write().map_err(io_error)?;
            tx.open_table(META)
                .map_err(io_error)?
                .insert(key, bytes.as_slice())
                .map_err(io_error)?;
            tx.commit().map_err(io_error)
        })
        .await
    }
}

impl RaftLogReader<TypeConfig> for Store {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<EntryOf<TypeConfig>>> {
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        self.blocking(move |db| {
            let tx = db.begin_read().map_err(io_error)?;
            let table = tx.open_table(LOG).map_err(io_error)?;
            table
                .range(bounds)
                .map_err(io_error)?
                .map(|item| {
                    let (_, value) = item.map_err(io_error)?;
                    decode(value.value())
                })
                .collect()
        })
        .await
    }
    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<TypeConfig>>> {
        self.get("vote").await
    }
}

impl RaftLogStorage<TypeConfig> for Store {
    type LogReader = Self;
    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let purged = self.get("purged").await?;
        let last = self
            .blocking(|db| {
                let tx = db.begin_read().map_err(io_error)?;
                let table = tx.open_table(LOG).map_err(io_error)?;
                table
                    .last()
                    .map_err(io_error)?
                    .map(|(_, v)| {
                        decode::<EntryOf<TypeConfig>>(v.value()).map(|entry| entry.log_id)
                    })
                    .transpose()
            })
            .await?;
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id: last.or(purged),
        })
    }
    fn get_log_reader(&mut self) -> impl Future<Output = Self> {
        std::future::ready(self.clone())
    }
    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> io::Result<()> {
        self.put("vote", vote).await
    }
    async fn save_committed(&mut self, committed: Option<LogIdOf<TypeConfig>>) -> io::Result<()> {
        self.put("committed", &committed).await
    }
    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<TypeConfig>>> {
        Ok(self.get("committed").await?.flatten())
    }
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries
            .into_iter()
            .map(|entry| encode(&entry).map(|bytes| (entry.log_id.index, bytes)))
            .collect::<io::Result<_>>()?;
        self.blocking(move |db| {
            let tx = db.begin_write().map_err(io_error)?;
            {
                let mut table = tx.open_table(LOG).map_err(io_error)?;
                for (index, bytes) in entries {
                    table.insert(index, bytes.as_slice()).map_err(io_error)?;
                }
            }
            tx.commit().map_err(io_error)
        })
        .await?;
        callback.io_completed(Ok(()));
        Ok(())
    }
    async fn truncate_after(&mut self, last: Option<LogIdOf<TypeConfig>>) -> io::Result<()> {
        self.blocking(move |db| {
            let tx = db.begin_write().map_err(io_error)?;
            tx.open_table(LOG)
                .map_err(io_error)?
                .retain(|index, _| last.is_some_and(|id| index <= id.index))
                .map_err(io_error)?;
            tx.commit().map_err(io_error)
        })
        .await
    }
    async fn purge(&mut self, id: LogIdOf<TypeConfig>) -> io::Result<()> {
        let bytes = encode(&id)?;
        self.blocking(move |db| {
            let tx = db.begin_write().map_err(io_error)?;
            tx.open_table(LOG)
                .map_err(io_error)?
                .retain(|index, _| index > id.index)
                .map_err(io_error)?;
            tx.open_table(META)
                .map_err(io_error)?
                .insert("purged", bytes.as_slice())
                .map_err(io_error)?;
            tx.commit().map_err(io_error)
        })
        .await
    }
}

impl RaftStateMachine<TypeConfig> for Store {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;
    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>)> {
        let applied: Applied = self.get("applied").await?.unwrap_or_default();
        Ok((applied.last, applied.membership))
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        let mut applied: Applied = self.get("applied").await?.unwrap_or_default();
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            applied.last = Some(entry.log_id);
            let result = match entry.payload {
                EntryPayload::Blank => Ok(()),
                EntryPayload::Membership(membership) => {
                    applied.membership =
                        StoredMembershipOf::<TypeConfig>::new(Some(entry.log_id), membership);
                    Ok(())
                }
                EntryPayload::Normal(command) => applied.state.apply(
                    command,
                    entry.log_id.leader_id.term,
                    entry.log_id.leader_id.node_id,
                ),
            };
            self.put("applied", &applied).await?;
            self.state.send_replace(applied.state.clone());
            if let Some(responder) = responder {
                responder.send(result);
            }
        }
        Ok(())
    }
    fn get_snapshot_builder(&mut self) -> impl Future<Output = Self> {
        std::future::ready(self.clone())
    }
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Vec<u8>,
    ) -> io::Result<()> {
        let applied: Applied = decode(&snapshot)?;
        if applied.last != meta.last_log_id || applied.membership != meta.last_membership {
            return Err(io_error("snapshot metadata does not match its contents"));
        }
        let saved = encode(&SavedSnapshot {
            meta: meta.clone(),
            data: snapshot.clone(),
        })?;
        self.blocking(move |db| {
            let tx = db.begin_write().map_err(io_error)?;
            {
                let mut table = tx.open_table(META).map_err(io_error)?;
                table
                    .insert("snapshot", saved.as_slice())
                    .map_err(io_error)?;
                table
                    .insert("applied", snapshot.as_slice())
                    .map_err(io_error)?;
            }
            tx.commit().map_err(io_error)
        })
        .await?;
        self.state.send_replace(applied.state);
        Ok(())
    }
    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<TypeConfig, Vec<u8>>>> {
        Ok(self.get::<SavedSnapshot>("snapshot").await?.map(
            |s| SnapshotOf::<TypeConfig, Vec<u8>> {
                meta: s.meta,
                snapshot: s.data,
            },
        ))
    }
}

impl RaftSnapshotBuilder<TypeConfig> for Store {
    type SnapshotData = Vec<u8>;
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<TypeConfig, Vec<u8>>> {
        let applied: Applied = self.get("applied").await?.unwrap_or_default();
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: applied.last,
            last_membership: applied.membership.clone(),
        };
        let data = encode(&applied)?;
        self.save_built_snapshot(SavedSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        })
        .await?;
        Ok(SnapshotOf::<TypeConfig, Vec<u8>> {
            meta,
            snapshot: data,
        })
    }
}

impl Store {
    async fn save_built_snapshot(&self, snapshot: SavedSnapshot) -> io::Result<()> {
        self.blocking(move |db| {
            let tx = db.begin_write().map_err(io_error)?;
            {
                let mut table = tx.open_table(META).map_err(io_error)?;
                let current: Option<SavedSnapshot> = table
                    .get("snapshot")
                    .map_err(io_error)?
                    .map(|value| decode(value.value()))
                    .transpose()?;
                // A concurrent install may have advanced both the snapshot and
                // purged log prefix after this builder read its applied state.
                if current
                    .is_some_and(|current| current.meta.last_log_id > snapshot.meta.last_log_id)
                {
                    return Ok(());
                }
                table
                    .insert("snapshot", encode(&snapshot)?.as_slice())
                    .map_err(io_error)?;
            }
            tx.commit().map_err(io_error)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::vote::RaftLeaderId;

    fn log_id(index: u64) -> LogIdOf<TypeConfig> {
        let leader = openraft::type_config::alias::CommittedLeaderIdOf::<TypeConfig>::new(1, 1);
        openraft::LogId::new(leader, index)
    }

    async fn snapshot_last(store: &mut Store) -> Option<LogIdOf<TypeConfig>> {
        store
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap()
            .meta
            .last_log_id
    }

    #[tokio::test]
    async fn stale_build_cannot_replace_an_installed_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path().join("raft.db"), "snapshot-race".into())
            .await
            .unwrap();
        // Force the ordering: builder reads old state, a new snapshot installs,
        // then the old builder finishes its write.
        let old = SavedSnapshot {
            meta: SnapshotMetaOf::<TypeConfig>::default(),
            data: encode(&Applied::default()).unwrap(),
        };
        let applied = Applied {
            last: Some(log_id(400)),
            ..Default::default()
        };
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: applied.last,
            last_membership: applied.membership.clone(),
        };
        store
            .install_snapshot(&meta, encode(&applied).unwrap())
            .await
            .unwrap();
        store.save_built_snapshot(old).await.unwrap();
        assert_eq!(snapshot_last(&mut store).await, applied.last);
        assert_eq!(
            store.get::<Applied>("applied").await.unwrap().unwrap().last,
            applied.last
        );
        // An ordinary later build still replaces the stored snapshot.
        let later = Applied {
            last: Some(log_id(401)),
            ..applied
        };
        store.put("applied", &later).await.unwrap();
        store.build_snapshot().await.unwrap();
        assert_eq!(snapshot_last(&mut store).await, later.last);
    }
}
