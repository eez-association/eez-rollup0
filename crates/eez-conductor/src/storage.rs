use std::{
    fmt::Debug,
    fs::File,
    io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    ops::RangeBounds,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use futures_util::{Stream, StreamExt};
use openraft::impls::EntryPayload;
use openraft::storage::{EntryResponder, IOFlushed, LogState, RaftLogStorage, RaftStateMachine};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf,
};
use openraft::{OptionalSend, RaftLogReader, RaftSnapshotBuilder};
use redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, Table, TableDefinition,
    WriteTransaction,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::watch;
use tracing::{Level, event};

use crate::{
    TypeConfig,
    network::MAX_SNAPSHOT_BYTES,
    state::{Base, Head, Link, RowChanges, Rows, State},
};

const LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("log");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
/// Each stored block's encoded [`Head`], by block hash.
const BLOCKS: TableDefinition<&str, &[u8]> = TableDefinition::new("blocks");
/// The stored blocks by height: number and hash to the parent hash. Walks
/// and deletions by height read it instead of the block payloads.
const HEIGHTS: TableDefinition<(u64, &str), &str> = TableDefinition::new("heights");

/// The small record in META: everything applied except the blocks.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Applied {
    last: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
    state: State,
}

/// The current snapshot: its metadata and the number of its file.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SavedSnapshot {
    meta: SnapshotMetaOf<TypeConfig>,
    file: u64,
}

/// redb transactions are durable before acknowledging Raft IO. Blocking disk
/// work runs outside Tokio workers, including reads and snapshot installation.
#[derive(Clone, Debug)]
pub(crate) struct Store {
    db: Arc<Database>,
    pub state: watch::Sender<State>,
    files: Arc<SnapshotFiles>,
}

/// The snapshot files beside the database: `<db>.snapshot-<n>` for a
/// complete one, `<db>.snapshot-<n>.partial` while it is written, and
/// `<db>.receiving` for pieces arriving from a peer. META names the current
/// snapshot's number; any other file is left from a crash or a replaced
/// snapshot and is deleted at startup.
#[derive(Debug)]
struct SnapshotFiles {
    dir: PathBuf,
    name: String,
    /// Held while META's snapshot record changes or is read with its file
    /// opened, and taken before any write transaction, so a reader never
    /// opens a file a replacement just deleted.
    selection: Mutex<()>,
    next: AtomicU64,
}

impl SnapshotFiles {
    fn new(path: &Path) -> io::Result<Self> {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io_error("conductor storage path names no file"))?
            .to_owned();
        // Another store's startup deletes its snapshot files, so a database
        // named like one of them would be deleted with them.
        if name
            .match_indices('.')
            .any(|(dot, _)| snapshot_file(&name[dot + 1..]).is_some())
        {
            return Err(io_error(format!(
                "conductor storage file name {name} has the form of another store's snapshot \
                 file (<name>.receiving, <name>.snapshot-<n>, <name>.snapshot-<n>.partial)"
            )));
        }
        let dir = match path.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir.to_path_buf(),
            _ => PathBuf::from("."),
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos() as u64);
        Ok(Self {
            dir,
            name,
            selection: Mutex::new(()),
            next: AtomicU64::new(now),
        })
    }
    fn snapshot(&self, number: u64) -> PathBuf {
        self.dir.join(format!("{}.snapshot-{number}", self.name))
    }
    fn partial(&self, number: u64) -> PathBuf {
        self.dir
            .join(format!("{}.snapshot-{number}.partial", self.name))
    }
    fn receiving(&self) -> PathBuf {
        self.dir.join(format!("{}.receiving", self.name))
    }
    /// A number no snapshot file of this store has used.
    fn allocate(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }
    /// Make renames in the directory durable.
    fn sync_dir(&self) -> io::Result<()> {
        File::open(&self.dir)?.sync_all()
    }
    /// Delete a snapshot file no reader can select any more; open handles
    /// keep reading it.
    fn retire(&self, path: &Path) {
        if let Err(error) = std::fs::remove_file(path)
            && error.kind() != io::ErrorKind::NotFound
        {
            event!(
                name: "eez.conductor.snapshot.remove_failed",
                Level::WARN,
                path = %path.display(),
                %error,
                "could not delete a snapshot file; startup deletes it",
            );
        }
    }
    /// Delete every snapshot file but the selected one: partial builds and
    /// copies, a partial transfer, and snapshots a crash left unselected.
    fn remove_leftovers(&self, selected: Option<u64>) -> io::Result<()> {
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            let file_name = entry.file_name();
            let Some(rest) = file_name
                .to_str()
                .and_then(|n| n.strip_prefix(self.name.as_str()))
                .and_then(|n| n.strip_prefix('.'))
            else {
                continue;
            };
            let leftover = match snapshot_file(rest) {
                Some(SnapshotFile::Complete(number)) => Some(number) != selected,
                Some(SnapshotFile::Partial) => true,
                None => false,
            };
            if leftover {
                std::fs::remove_file(entry.path())?;
                event!(
                    name: "eez.conductor.snapshot.leftover_removed",
                    Level::INFO,
                    path = %entry.path().display(),
                    "deleted a snapshot file left by an earlier run",
                );
            }
        }
        Ok(())
    }
}

/// A snapshot file of a store, named `<db>.` and then its kind's form.
enum SnapshotFile {
    /// `snapshot-<n>`: snapshot `n`.
    Complete(u64),
    /// `snapshot-<n>.partial` or `receiving`: a partial build or transfer.
    Partial,
}

/// The snapshot file a name is, by its part after `<db>.`.
fn snapshot_file(rest: &str) -> Option<SnapshotFile> {
    if rest == "receiving" {
        return Some(SnapshotFile::Partial);
    }
    let number = rest.strip_prefix("snapshot-")?;
    match number.strip_suffix(".partial") {
        Some(number) => number.parse::<u64>().ok().map(|_| SnapshotFile::Partial),
        None => number.parse::<u64>().ok().map(SnapshotFile::Complete),
    }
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

/// The stored blocks inside one transaction.
struct TableRows<'a, B, H> {
    blocks: &'a B,
    heights: &'a H,
}

impl<B, H> Rows for TableRows<'_, B, H>
where
    B: ReadableTable<&'static str, &'static [u8]>,
    H: ReadableTable<(u64, &'static str), &'static str>,
{
    fn get(&self, hash: &str) -> io::Result<Option<Vec<u8>>> {
        Ok(self
            .blocks
            .get(hash)
            .map_err(io_error)?
            .map(|row| row.value().to_vec()))
    }

    fn parent(&self, number: u64, hash: &str) -> io::Result<Option<String>> {
        Ok(self
            .heights
            .get((number, hash))
            .map_err(io_error)?
            .map(|parent| parent.value().to_owned()))
    }

    fn below(&self, number: u64) -> io::Result<Vec<(u64, String)>> {
        let range = self
            .heights
            .range((0, "")..(number, ""))
            .map_err(io_error)?;
        range
            .map(|item| {
                let (key, _) = item.map_err(io_error)?;
                let (stored_number, hash) = key.value();
                Ok((stored_number, hash.to_owned()))
            })
            .collect()
    }
}

fn write_rows(
    blocks: &mut Table<&str, &[u8]>,
    heights: &mut Table<(u64, &str), &str>,
    changes: &RowChanges,
) -> io::Result<()> {
    for (hash, row) in &changes.put {
        blocks
            .insert(hash.as_str(), row.bytes.as_slice())
            .map_err(io_error)?;
        heights
            .insert((row.number, hash.as_str()), row.parent.as_str())
            .map_err(io_error)?;
    }
    for (number, hash) in &changes.delete {
        blocks.remove(hash.as_str()).map_err(io_error)?;
        heights.remove((*number, hash.as_str())).map_err(io_error)?;
    }
    Ok(())
}

fn read_saved(
    meta: &impl ReadableTable<&'static str, &'static [u8]>,
) -> io::Result<Option<SavedSnapshot>> {
    let saved = meta.get("snapshot").map_err(io_error)?;
    saved.map(|v| decode(v.value())).transpose()
}

fn read_applied(tx: &WriteTransaction) -> io::Result<Applied> {
    let meta = tx.open_table(META).map_err(io_error)?;
    let applied = meta.get("applied").map_err(io_error)?;
    applied.map_or_else(|| Ok(Applied::default()), |v| decode(v.value()))
}

/// Apply one log entry in one write transaction: its rows, its deleted rows
/// and the small record commit together.
fn apply_entry(
    db: &Database,
    entry: EntryOf<TypeConfig>,
) -> io::Result<(State, Result<(), String>)> {
    let tx = db.begin_write().map_err(io_error)?;
    let mut applied = read_applied(&tx)?;
    applied.last = Some(entry.log_id);
    let result = match entry.payload {
        EntryPayload::Blank => Ok(()),
        EntryPayload::Membership(membership) => {
            applied.membership =
                StoredMembershipOf::<TypeConfig>::new(Some(entry.log_id), membership);
            Ok(())
        }
        EntryPayload::Normal(command) => {
            let mut blocks = tx.open_table(BLOCKS).map_err(io_error)?;
            let mut heights = tx.open_table(HEIGHTS).map_err(io_error)?;
            let rows = TableRows {
                blocks: &blocks,
                heights: &heights,
            };
            let outcome = applied.state.apply(
                command,
                entry.log_id.leader_id.term,
                entry.log_id.leader_id.node_id,
                &rows,
            )?;
            match outcome {
                Ok(changes) => write_rows(&mut blocks, &mut heights, &changes).map(Ok)?,
                Err(reason) => Err(reason),
            }
        }
    };
    tx.open_table(META)
        .map_err(io_error)?
        .insert("applied", encode(&applied)?.as_slice())
        .map_err(io_error)?;
    tx.commit().map_err(io_error)?;
    Ok((applied.state, result))
}

/// A snapshot is a series of frames, each a u32 little-endian length and its
/// bytes: the small record, then each stored row in hash order, then an empty
/// frame. A record or a row is never empty, so the empty frame ends it.
fn write_frame(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len()).map_err(|_| io_error("snapshot frame exceeds 4 GiB"))?;
    out.write_all(&len.to_le_bytes())?;
    out.write_all(bytes)
}

/// The longest row frame a snapshot holds: a row is a block, which arrived in
/// one log entry.
const MAX_ROW_FRAME: u64 = crate::MAX_ENTRY_BYTES as u64;

/// Reads the frames of a snapshot of `remaining` bytes. A frame longer than
/// what is left, or than the longest legal frame, is refused before anything
/// is allocated for it.
struct Frames<R> {
    input: R,
    remaining: u64,
}

impl<R: Read> Frames<R> {
    /// The next frame, refused when longer than `max` bytes.
    fn next(&mut self, max: u64) -> io::Result<Vec<u8>> {
        let mut len = [0; 4];
        self.take(&mut len)?;
        let len = u64::from(u32::from_le_bytes(len));
        if len > max {
            return Err(io_error(format!(
                "snapshot frame of {len} bytes is longer than the longest legal frame, {max} bytes"
            )));
        }
        if len > self.remaining {
            return Err(io_error("snapshot frame runs past the end of the snapshot"));
        }
        let mut bytes = vec![0; len as usize];
        self.take(&mut bytes)?;
        Ok(bytes)
    }

    fn take(&mut self, buf: &mut [u8]) -> io::Result<()> {
        if buf.len() as u64 > self.remaining {
            return Err(io_error("snapshot ends inside a frame"));
        }
        self.input.read_exact(buf)?;
        self.remaining -= buf.len() as u64;
        Ok(())
    }
}

/// Write a snapshot of what `tx` sees, a point-in-time view that entries
/// applied meanwhile do not change. Returns its metadata.
fn write_snapshot(
    tx: &redb::ReadTransaction,
    out: &mut impl Write,
) -> io::Result<SnapshotMetaOf<TypeConfig>> {
    let record = tx
        .open_table(META)
        .map_err(io_error)?
        .get("applied")
        .map_err(io_error)?
        .map_or_else(|| encode(&Applied::default()), |v| Ok(v.value().to_vec()))?;
    let applied: Applied = decode(&record)?;
    write_frame(out, &record)?;
    let blocks = tx.open_table(BLOCKS).map_err(io_error)?;
    for row in blocks.iter().map_err(io_error)? {
        let (_, row) = row.map_err(io_error)?;
        write_frame(out, row.value())?;
    }
    write_frame(out, &[])?;
    Ok(SnapshotMetaOf::<TypeConfig> {
        last_log_id: applied.last,
        last_membership: applied.membership,
    })
}

/// The fields of a row that place it in the height index.
#[derive(Deserialize)]
struct Placement {
    hash: String,
    parent: String,
    number: u64,
}

/// Replace the applied state and every row with the snapshot's, inside `tx`.
/// The snapshot must name `meta` and hold the committed head's row.
fn install_rows(
    tx: &WriteTransaction,
    meta: &SnapshotMetaOf<TypeConfig>,
    frames: &mut Frames<impl Read>,
) -> io::Result<Applied> {
    // The record holds the state, whose deliveries no limit counts: only the
    // snapshot's length bounds it.
    let record = frames.next(u64::MAX)?;
    let applied: Applied = decode(&record)?;
    if applied.last != meta.last_log_id || applied.membership != meta.last_membership {
        return Err(io_error("snapshot metadata does not match its contents"));
    }
    tx.delete_table(BLOCKS).map_err(io_error)?;
    tx.delete_table(HEIGHTS).map_err(io_error)?;
    let mut blocks = tx.open_table(BLOCKS).map_err(io_error)?;
    let mut heights = tx.open_table(HEIGHTS).map_err(io_error)?;
    loop {
        let row = frames.next(MAX_ROW_FRAME)?;
        if row.is_empty() {
            break;
        }
        let place: Placement = decode(&row)?;
        blocks
            .insert(place.hash.as_str(), row.as_slice())
            .map_err(io_error)?;
        heights
            .insert((place.number, place.hash.as_str()), place.parent.as_str())
            .map_err(io_error)?;
    }
    if frames.remaining != 0 {
        return Err(io_error("snapshot has bytes after its last frame"));
    }
    if let Some(head) = &applied.state.head
        && blocks.get(head.hash.as_str()).map_err(io_error)?.is_none()
    {
        return Err(io_error("snapshot lacks its committed head's row"));
    }
    tx.open_table(META)
        .map_err(io_error)?
        .insert("applied", record.as_slice())
        .map_err(io_error)?;
    Ok(applied)
}

impl Store {
    pub async fn open(path: PathBuf, identity: String) -> io::Result<Self> {
        let files = Arc::new(SnapshotFiles::new(&path)?);
        let leftovers = files.clone();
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
                tx.open_table(BLOCKS).map_err(io_error)?;
                tx.open_table(HEIGHTS).map_err(io_error)?;
            }
            tx.commit().map_err(io_error)?;
            let tx = db.begin_read().map_err(io_error)?;
            let meta = tx.open_table(META).map_err(io_error)?;
            let selected = read_saved(&meta)?.map(|saved| saved.file);
            leftovers.remove_leftovers(selected)?;
            if let Some(selected) = selected {
                leftovers.next.fetch_max(selected + 1, Ordering::Relaxed);
            }
            Ok(Arc::new(db))
        })
        .await
        .map_err(io_error)??;
        let store = Self {
            db,
            state: watch::channel(State::default()).0,
            files,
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

    /// The stored block with this hash.
    pub async fn block(&self, hash: String) -> io::Result<Option<Head>> {
        self.blocking(move |db| {
            let tx = db.begin_read().map_err(io_error)?;
            let table = tx.open_table(BLOCKS).map_err(io_error)?;
            let row = table.get(hash.as_str()).map_err(io_error)?;
            row.map(|row| decode(row.value())).transpose()
        })
        .await
    }

    /// Whether a head write of `blocks` on `base` keeps the descent rule on
    /// `state`, read against the stored rows. `Ok(Err)` is the refusal.
    pub async fn check_head_write(
        &self,
        state: State,
        base: Base,
        blocks: Vec<Link>,
    ) -> io::Result<Result<(), String>> {
        self.blocking(move |db| {
            let tx = db.begin_read().map_err(io_error)?;
            let rows = TableRows {
                blocks: &tx.open_table(BLOCKS).map_err(io_error)?,
                heights: &tx.open_table(HEIGHTS).map_err(io_error)?,
            };
            state.check_head_write(&base, &blocks, &rows)
        })
        .await
    }

    /// How many blocks are stored.
    pub async fn stored_blocks(&self) -> io::Result<u64> {
        self.blocking(|db| {
            let tx = db.begin_read().map_err(io_error)?;
            let heights = tx.open_table(HEIGHTS).map_err(io_error)?;
            heights.len().map_err(io_error)
        })
        .await
    }

    /// The parent of the stored block at `number` with this hash, from the
    /// height index, without reading the block.
    pub async fn parent(&self, number: u64, hash: String) -> io::Result<Option<String>> {
        self.blocking(move |db| {
            let tx = db.begin_read().map_err(io_error)?;
            let heights = tx.open_table(HEIGHTS).map_err(io_error)?;
            Ok(heights
                .get((number, hash.as_str()))
                .map_err(io_error)?
                .map(|parent| parent.value().to_owned()))
        })
        .await
    }

    /// Whether a block with this hash is stored.
    pub async fn has_block(&self, hash: String) -> io::Result<bool> {
        self.blocking(move |db| {
            let tx = db.begin_read().map_err(io_error)?;
            let table = tx.open_table(BLOCKS).map_err(io_error)?;
            Ok(table.get(hash.as_str()).map_err(io_error)?.is_some())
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
    type SnapshotData = File;
    type SnapshotBuilder = SnapshotBuilder;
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
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let (state, result) = self.blocking(move |db| apply_entry(db, entry)).await?;
            self.state.send_replace(state);
            if let Some(responder) = responder {
                responder.send(result);
            }
        }
        Ok(())
    }
    fn get_snapshot_builder(&mut self) -> impl Future<Output = SnapshotBuilder> {
        std::future::ready(SnapshotBuilder {
            store: self.clone(),
            view: None,
        })
    }
    /// A policy build is skipped while its snapshot would be larger than a
    /// peer receives, so the log is never compacted behind it.
    async fn try_create_snapshot_builder(&mut self, force: bool) -> Option<SnapshotBuilder> {
        if force {
            return Some(self.get_snapshot_builder().await);
        }
        self.checked_builder(MAX_SNAPSHOT_BYTES).await
    }
    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: File,
    ) -> io::Result<()> {
        let meta = meta.clone();
        let files = self.files.clone();
        let applied = self
            .blocking(move |db| install_snapshot_file(db, &files, &meta, snapshot))
            .await?;
        self.state.send_replace(applied.state);
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<TypeConfig, File>>> {
        let files = self.files.clone();
        self.blocking(move |db| {
            let _selection = files.selection.lock().map_err(io_error)?;
            let tx = db.begin_read().map_err(io_error)?;
            let Some(saved) = read_saved(&tx.open_table(META).map_err(io_error)?)? else {
                return Ok(None);
            };
            Ok(Some(SnapshotOf::<TypeConfig, File> {
                meta: saved.meta,
                snapshot: File::open(files.snapshot(saved.file))?,
            }))
        })
        .await
    }
}

/// Keep a copy of `snapshot` as this member's own snapshot file, then replace
/// the applied state and every row with its contents in one transaction that
/// also selects the copy. A crash before the commit leaves the old state and
/// an unselected copy, which startup deletes.
fn install_snapshot_file(
    db: &Database,
    files: &SnapshotFiles,
    meta: &SnapshotMetaOf<TypeConfig>,
    mut snapshot: File,
) -> io::Result<Applied> {
    let number = files.allocate();
    let partial = files.partial(number);
    let path = files.snapshot(number);
    let copied = (|| {
        snapshot.seek(SeekFrom::Start(0))?;
        let mut copy = File::create(&partial)?;
        io::copy(&mut snapshot, &mut copy)?;
        copy.sync_all()?;
        std::fs::rename(&partial, &path)?;
        files.sync_dir()
    })();
    if let Err(error) = copied {
        files.retire(&partial);
        return Err(error);
    }
    let own = File::open(&path)?;
    let remaining = own.metadata()?.len();
    let mut frames = Frames {
        input: BufReader::new(own),
        remaining,
    };
    let _selection = files.selection.lock().map_err(io_error)?;
    let tx = db.begin_write().map_err(io_error)?;
    let previous = read_saved(&tx.open_table(META).map_err(io_error)?)?;
    let applied = match install_rows(&tx, meta, &mut frames) {
        Ok(applied) => applied,
        Err(error) => {
            drop(tx);
            files.retire(&path);
            return Err(error);
        }
    };
    let saved = SavedSnapshot {
        meta: meta.clone(),
        file: number,
    };
    tx.open_table(META)
        .map_err(io_error)?
        .insert("snapshot", encode(&saved)?.as_slice())
        .map_err(io_error)?;
    tx.commit().map_err(io_error)?;
    if let Some(previous) = previous {
        files.retire(&files.snapshot(previous.file));
    }
    Ok(applied)
}

/// Builds a snapshot of one read transaction: the one whose snapshot length
/// was checked, or one it begins.
pub(crate) struct SnapshotBuilder {
    store: Store,
    view: Option<redb::ReadTransaction>,
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilder {
    type SnapshotData = File;
    /// Stream what one read transaction sees into a new file, so entries keep
    /// applying while it is written, then select it.
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<TypeConfig, File>> {
        let files = self.store.files.clone();
        let view = self.view.take();
        let (meta, number) = self
            .store
            .blocking(move |db| {
                let tx = match view {
                    Some(view) => view,
                    None => db.begin_read().map_err(io_error)?,
                };
                write_snapshot_file(&tx, &files)
            })
            .await?;
        self.store.select_built(meta, number).await
    }
}

/// Counts what is written to it.
#[derive(Default)]
struct Length(u64);

impl Write for Length {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Write a snapshot of what `tx` sees to a new file. Returns its metadata
/// and file number.
fn write_snapshot_file(
    tx: &redb::ReadTransaction,
    files: &SnapshotFiles,
) -> io::Result<(SnapshotMetaOf<TypeConfig>, u64)> {
    let number = files.allocate();
    let partial = files.partial(number);
    let written = (|| {
        let mut out = BufWriter::new(File::create(&partial)?);
        let meta = write_snapshot(tx, &mut out)?;
        out.into_inner()
            .map_err(io::IntoInnerError::into_error)?
            .sync_all()?;
        std::fs::rename(&partial, files.snapshot(number))?;
        files.sync_dir()?;
        Ok(meta)
    })();
    match written {
        Ok(meta) => Ok((meta, number)),
        Err(error) => {
            files.retire(&partial);
            Err(error)
        }
    }
}

impl Store {
    /// A builder of what one read transaction sees, or none while its snapshot
    /// would be longer than `limit` bytes.
    async fn checked_builder(&self, limit: u64) -> Option<SnapshotBuilder> {
        let checked = self
            .blocking(|db| {
                let view = db.begin_read().map_err(io_error)?;
                let mut length = Length::default();
                write_snapshot(&view, &mut length)?;
                Ok((view, length.0))
            })
            .await;
        let view = match checked {
            Ok((_, length)) if length > limit => {
                event!(
                    name: "eez.conductor.snapshot.deferred",
                    Level::WARN,
                    length,
                    limit,
                    "skipped a snapshot longer than a peer receives; the log is compacted no \
                     further than the last snapshot until an L1 post moves the base",
                );
                return None;
            }
            Ok((view, _)) => Some(view),
            // The build begins its own read and reports the error.
            Err(_) => None,
        };
        Some(SnapshotBuilder {
            store: self.clone(),
            view,
        })
    }

    /// Select a built snapshot file as the current snapshot, unless a newer
    /// one was installed while it was built. Returns the file to read.
    async fn select_built(
        &self,
        meta: SnapshotMetaOf<TypeConfig>,
        number: u64,
    ) -> io::Result<SnapshotOf<TypeConfig, File>> {
        let files = self.files.clone();
        self.blocking(move |db| {
            let _selection = files.selection.lock().map_err(io_error)?;
            let path = files.snapshot(number);
            let snapshot = File::open(&path)?;
            let tx = db.begin_write().map_err(io_error)?;
            let mut table = tx.open_table(META).map_err(io_error)?;
            let previous = read_saved(&table)?;
            // A concurrent install may have advanced both the snapshot and
            // purged log prefix after this builder read its applied state.
            if let Some(previous) = &previous
                && previous.meta.last_log_id > meta.last_log_id
            {
                event!(
                    name: "eez.conductor.snapshot.build_superseded",
                    Level::INFO,
                    built = ?meta.last_log_id,
                    current = ?previous.meta.last_log_id,
                    "a newer snapshot was installed while this one was built; keeping the newer",
                );
                files.retire(&path);
                return Ok(SnapshotOf::<TypeConfig, File> { meta, snapshot });
            }
            let saved = SavedSnapshot {
                meta: meta.clone(),
                file: number,
            };
            table
                .insert("snapshot", encode(&saved)?.as_slice())
                .map_err(io_error)?;
            drop(table);
            tx.commit().map_err(io_error)?;
            if let Some(previous) = previous {
                files.retire(&files.snapshot(previous.file));
            }
            Ok(SnapshotOf::<TypeConfig, File> { meta, snapshot })
        })
        .await
    }

    /// Where pieces of a snapshot from a peer are written.
    pub fn receiving_path(&self) -> PathBuf {
        self.files.receiving()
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

    /// A snapshot file holding only `applied`, with no rows.
    fn snapshot_of(applied: &Applied, dir: &Path) -> File {
        let mut file = tempfile::tempfile_in(dir).unwrap();
        write_frame(&mut file, &encode(applied).unwrap()).unwrap();
        write_frame(&mut file, &[]).unwrap();
        file
    }

    /// A row frame longer than one log entry is refused by its length, before
    /// anything is allocated or read for it.
    #[test]
    fn a_row_frame_longer_than_an_entry_is_refused() {
        let len = u32::try_from(MAX_ROW_FRAME + 1).unwrap();
        let mut frames = Frames {
            input: std::io::Cursor::new(len.to_le_bytes()),
            remaining: u64::MAX,
        };
        let error = frames.next(MAX_ROW_FRAME).unwrap_err().to_string();
        assert!(error.contains(&len.to_string()), "{error}");
    }

    /// The snapshot files beside the database.
    fn snapshot_files(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.starts_with("raft.db."))
            .collect();
        names.sort();
        names
    }

    /// Head writes store each block as a row with a height entry; a head
    /// write deletes both by height at or below its base.
    #[tokio::test]
    async fn blocks_are_rows_deleted_at_or_below_the_base() {
        use crate::state::{Base, Branch, Change, Command, Session};
        use openraft::entry::RaftEntry;
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("raft.db"), "rows".into())
            .await
            .unwrap();
        let session = Session { term: 1, node: 1 };
        let head = |hash: &str, parent: &str, number| Head {
            hash: hash.into(),
            parent: parent.into(),
            number,
            payload: b"{\"block\":1}".to_vec(),
            header: vec![7],
        };
        let base = |l2_number, l2_hash: &str| Base {
            l2_number,
            l2_hash: l2_hash.into(),
            l1_number: 100 + l2_number,
            l1_hash: format!("l1-{l2_number}"),
            l1_log_index: 0,
        };
        let write = |expected: Option<&str>, block: Head, base: Base| Change::Head {
            expected: expected.map(Into::into),
            branch: Branch {
                base,
                blocks: vec![block],
            },
            checkpoint: vec![],
        };
        let changes = [
            Change::Activate {
                clock_ms: 1,
                expected_revision: 0,
            },
            write(None, head("a", "p", 5), base(4, "p")),
            write(Some("a"), head("b", "a", 6), base(4, "p")),
            write(Some("b"), head("c", "b", 7), base(5, "a")),
        ];
        let mut state = State::default();
        for (index, change) in changes.into_iter().enumerate() {
            let entry = EntryOf::<TypeConfig>::new_normal(
                log_id(index as u64),
                Command { session, change },
            );
            let result;
            (state, result) = store
                .blocking(move |db| apply_entry(db, entry))
                .await
                .unwrap();
            result.unwrap();
        }
        let (blocks, heights) = store
            .blocking(|db| {
                let tx = db.begin_read().map_err(io_error)?;
                let blocks = tx.open_table(BLOCKS).map_err(io_error)?;
                let heights = tx.open_table(HEIGHTS).map_err(io_error)?;
                let blocks: Vec<(String, usize)> = blocks
                    .iter()
                    .map_err(io_error)?
                    .map(|row| row.map(|(k, v)| (k.value().to_owned(), v.value().len())))
                    .collect::<Result<_, _>>()
                    .map_err(io_error)?;
                let heights: Vec<(u64, String, String)> = heights
                    .iter()
                    .map_err(io_error)?
                    .map(|row| {
                        row.map(|(k, v)| {
                            let (number, hash) = k.value();
                            (number, hash.to_owned(), v.value().to_owned())
                        })
                    })
                    .collect::<Result<_, _>>()
                    .map_err(io_error)?;
                Ok((blocks, heights))
            })
            .await
            .unwrap();
        assert_eq!(
            heights,
            [
                (6, "b".to_owned(), "a".to_owned()),
                (7, "c".to_owned(), "b".to_owned())
            ]
        );
        assert_eq!(blocks.len(), 2);
        assert_eq!(store.stored_blocks().await.unwrap(), 2);
        assert_eq!(state.head.unwrap().hash, "c");
        assert_eq!(state.base, Some(base(5, "a")));
        assert_eq!(
            store.block("b".into()).await.unwrap(),
            Some(head("b", "a", 6))
        );
        assert!(!store.has_block("a".into()).await.unwrap());
        // A snapshot without its committed head's row is refused and leaves
        // the state and the rows as they were.
        let mut store = store;
        let applied: Applied = store.get("applied").await.unwrap().unwrap();
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: applied.last,
            last_membership: applied.membership.clone(),
        };
        let refused = store
            .install_snapshot(&meta, snapshot_of(&applied, dir.path()))
            .await
            .unwrap_err();
        assert!(
            refused.to_string().contains("committed head's row"),
            "{refused}"
        );
        assert_eq!(store.stored_blocks().await.unwrap(), 2);
        assert!(store.has_block("b".into()).await.unwrap());
        let kept: Applied = store.get("applied").await.unwrap().unwrap();
        assert_eq!(kept.state.head.unwrap().hash, "c");
    }

    #[tokio::test]
    async fn stale_build_cannot_replace_an_installed_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = Store::open(dir.path().join("raft.db"), "snapshot-race".into())
            .await
            .unwrap();
        // Force the ordering: builder reads old state, a new snapshot installs,
        // then the old builder finishes its write.
        let files = store.files.clone();
        let (old_meta, old_file) = store
            .blocking(move |db| write_snapshot_file(&db.begin_read().map_err(io_error)?, &files))
            .await
            .unwrap();
        let applied = Applied {
            last: Some(log_id(400)),
            ..Default::default()
        };
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: applied.last,
            last_membership: applied.membership.clone(),
        };
        store
            .install_snapshot(&meta, snapshot_of(&applied, dir.path()))
            .await
            .unwrap();
        store.select_built(old_meta, old_file).await.unwrap();
        assert_eq!(snapshot_last(&mut store).await, applied.last);
        assert_eq!(
            store.get::<Applied>("applied").await.unwrap().unwrap().last,
            applied.last
        );
        // An ordinary later build still replaces the stored snapshot, and
        // only the current snapshot's file remains.
        let later = Applied {
            last: Some(log_id(401)),
            ..applied
        };
        store.put("applied", &later).await.unwrap();
        store
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        assert_eq!(snapshot_last(&mut store).await, later.last);
        assert_eq!(snapshot_files(dir.path()).len(), 1);
        // A partial file and an unselected snapshot are gone after a restart.
        drop(store);
        for leftover in [
            "raft.db.receiving",
            "raft.db.snapshot-1.partial",
            "raft.db.snapshot-2",
        ] {
            std::fs::write(dir.path().join(leftover), b"x").unwrap();
        }
        let mut store = Store::open(dir.path().join("raft.db"), "snapshot-race".into())
            .await
            .unwrap();
        assert_eq!(snapshot_files(dir.path()).len(), 1);
        assert_eq!(snapshot_last(&mut store).await, later.last);
    }

    /// The startup of a store named `raft.db` deletes these names, so no
    /// database is created under one.
    #[tokio::test]
    async fn a_database_named_like_a_snapshot_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "raft.db.receiving",
            "raft.db.snapshot-7",
            "raft.db.snapshot-7.partial",
        ] {
            let path = dir.path().join(name);
            let refused = Store::open(path.clone(), "named".into()).await.unwrap_err();
            assert!(refused.to_string().contains("snapshot file"), "{refused}");
            assert!(!path.exists());
        }
    }

    /// No builder is made while the snapshot would be longer than the limit,
    /// and the length checked is the length of the file a build writes.
    #[tokio::test]
    async fn a_snapshot_longer_than_the_limit_is_not_built() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("raft.db"), "limit".into())
            .await
            .unwrap();
        store
            .blocking(|db| {
                let tx = db.begin_write().map_err(io_error)?;
                tx.open_table(BLOCKS)
                    .map_err(io_error)?
                    .insert("row", [7u8; 100].as_slice())
                    .map_err(io_error)?;
                tx.commit().map_err(io_error)
            })
            .await
            .unwrap();
        let built = store
            .checked_builder(u64::MAX)
            .await
            .unwrap()
            .build_snapshot()
            .await
            .unwrap();
        let length = built.snapshot.metadata().unwrap().len();
        assert!(store.checked_builder(length).await.is_some());
        assert!(store.checked_builder(length - 1).await.is_none());
    }
}
