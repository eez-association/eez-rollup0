use crate::{Authority, Conductor, Config, TypeConfig};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{
        HeaderMap, StatusCode,
        header::{CONTENT_ENCODING, CONTENT_TYPE},
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use openraft::async_runtime::WatchReceiver;
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendError, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::{
    OptionalSend,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use tracing::{Level, event};

/// Shared with the server's body limit: a compressed body may not inflate past it.
const MAX_BODY: usize = 64 * 1024 * 1024;
/// Every entry carries a full recovery checkpoint (100+ KiB of JSON). Uncompressed,
/// it outgrows TCP's restart window after an idle gap between writes and costs
/// several round trips; compressed, it usually fits in one.
const COMPRESS_ABOVE: usize = 1024;
/// The size of each piece a snapshot is sent in. Each piece is one request
/// with its own `rpc_timeout_ms`, so no deadline covers a whole snapshot.
pub(crate) const SNAPSHOT_PIECE_BYTES: usize = 4 * 1024 * 1024;
/// The largest snapshot a member accepts, and so the largest it builds: far
/// above what the rows hold even after a day without an L1 post, low enough
/// that a broken sender cannot fill the disk.
pub(crate) const MAX_SNAPSHOT_BYTES: u64 = 4 * 1024 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct Network {
    client: reqwest::Client,
    token: String,
    cluster: String,
    /// Deadline for RPCs that carry log entries or a snapshot piece.
    write_timeout: Duration,
    member: u64,
    piece_bytes: usize,
}
impl Network {
    pub fn new(config: &Config) -> eyre::Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                // Peer credentials and replicated state stay on the configured peer route.
                .no_proxy()
                .connect_timeout(Duration::from_millis(config.rpc_timeout_ms))
                .build()?,
            token: config.token.clone(),
            cluster: config.cluster.clone(),
            write_timeout: Duration::from_millis(config.rpc_timeout_ms),
            member: config.id,
            piece_bytes: piece_bytes(),
        })
    }
}

/// [`SNAPSHOT_PIECE_BYTES`]; the process tests send smaller pieces.
fn piece_bytes() -> usize {
    #[cfg(test)]
    if let Some(bytes) = std::env::var("EEZ_CONDUCTOR_TEST_PIECE_BYTES")
        .ok()
        .and_then(|bytes| bytes.parse().ok())
    {
        return bytes;
    }
    SNAPSHOT_PIECE_BYTES
}
pub(crate) struct Connection {
    target: u64,
    network: Network,
    address: String,
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Connection;
    fn new_client(
        &mut self,
        target: u64,
        node: &openraft::impls::BasicNode,
    ) -> impl Future<Output = Connection> {
        std::future::ready(Connection {
            target,
            network: self.clone(),
            address: node.addr.trim_end_matches('/').to_owned(),
        })
    }
}
impl Connection {
    async fn call<Q: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &str,
        request: &Q,
        timeout: Duration,
    ) -> Result<R, RPCError<TypeConfig>> {
        let body = serde_json::to_vec(request).map_err(unreachable)?;
        self.post(method, body, "application/json", timeout).await
    }

    /// POST `body` to the peer's RPC `method` within `timeout`, compressing a
    /// large body, and decode its answer.
    async fn post<R: DeserializeOwned>(
        &self,
        method: &str,
        mut body: Vec<u8>,
        content_type: &'static str,
        timeout: Duration,
    ) -> Result<R, RPCError<TypeConfig>> {
        let result = async {
            let mut post = self
                .network
                .client
                .post(format!("{}/rpc/{method}", self.address))
                .bearer_auth(&self.network.token)
                .header("x-eez-cluster", &self.network.cluster)
                .header(CONTENT_TYPE, content_type)
                .timeout(timeout);
            if body.len() > COMPRESS_ABOVE {
                body = zstd::bulk::compress(&body, 3)?;
                post = post.header(CONTENT_ENCODING, "zstd");
            }
            let response = post.body(body).send().await?.error_for_status()?;
            if response
                .headers()
                .get("x-eez-node-id")
                .and_then(|h| h.to_str().ok())
                .and_then(|id| id.parse::<u64>().ok())
                != Some(self.target)
            {
                eyre::bail!("peer URL answered as a different Raft member");
            }
            let response: Result<R, String> = response.json().await?;
            response.map_err(eyre::Report::msg)
        }
        .await;
        result.map_err(|e| unreachable(format!("{e:#}")))
    }

    /// Send `snapshot` in pieces, each within `timeout`, and return the
    /// peer's answer to the last one, which installs it.
    async fn send_snapshot(
        &self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, File>,
        timeout: Duration,
    ) -> Result<SnapshotResponse<TypeConfig>, RPCError<TypeConfig>> {
        let mut header = PieceHeader {
            vote,
            meta: snapshot.meta,
            snapshot: format!("{}-{}", self.network.member, unique_number()),
            offset: 0,
            last: false,
        };
        let mut file = Some(snapshot.snapshot);
        let piece_bytes = self.network.piece_bytes;
        loop {
            let Some(mut current) = file.take() else {
                unreachable!("the file returns with each piece");
            };
            let offset = header.offset;
            let (current, piece, total) = tokio::task::spawn_blocking(move || {
                let total = current.metadata()?.len();
                let len = piece_bytes
                    .min(usize::try_from(total.saturating_sub(offset)).unwrap_or(piece_bytes));
                let mut piece = vec![0; len];
                current.read_exact(&mut piece)?;
                Ok::<_, std::io::Error>((current, piece, total))
            })
            .await
            .map_err(unreachable)?
            .map_err(unreachable)?;
            file = Some(current);
            header.last = offset + piece.len() as u64 >= total;
            let body = piece_body(&header, &piece).map_err(unreachable)?;
            let answer: Option<SnapshotResponse<TypeConfig>> = self
                .post("snapshot-piece", body, "application/octet-stream", timeout)
                .await?;
            match (header.last, answer) {
                (true, Some(answer)) => return Ok(answer),
                (false, None) => header.offset += piece.len() as u64,
                // The peer refused the piece for its higher vote, which ends
                // this member's leadership.
                (false, Some(answer)) if answer.vote > header.vote => return Ok(answer),
                _ => {
                    return Err(unreachable(
                        "peer answered a snapshot piece out of step with the transfer",
                    ));
                }
            }
        }
    }
}

fn unreachable(error: impl std::fmt::Display) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(&std::io::Error::other(error.to_string())))
}

/// Nanoseconds since the Unix epoch: distinct for each transfer a member starts.
fn unique_number() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos())
}

/// What each `snapshot-piece` request says about its piece. The body is this
/// header's JSON after its u32 little-endian length, then the piece's bytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PieceHeader {
    vote: VoteOf<TypeConfig>,
    meta: SnapshotMetaOf<TypeConfig>,
    /// The sender's name for this transfer: pieces of two transfers never mix.
    snapshot: String,
    offset: u64,
    last: bool,
}

fn piece_body(header: &PieceHeader, piece: &[u8]) -> eyre::Result<Vec<u8>> {
    let header = serde_json::to_vec(header)?;
    let mut body = Vec::with_capacity(4 + header.len() + piece.len());
    body.extend_from_slice(&u32::try_from(header.len())?.to_le_bytes());
    body.extend_from_slice(&header);
    body.extend_from_slice(piece);
    Ok(body)
}

fn split_piece(body: &Bytes) -> eyre::Result<(PieceHeader, Bytes)> {
    let len = body
        .get(..4)
        .ok_or_else(|| eyre::eyre!("snapshot piece without a header"))?;
    let len = u32::from_le_bytes(len.try_into()?) as usize;
    let end = 4usize
        .checked_add(len)
        .filter(|end| *end <= body.len())
        .ok_or_else(|| eyre::eyre!("snapshot piece header runs past the body"))?;
    Ok((serde_json::from_slice(&body[4..end])?, body.slice(end..)))
}

/// A snapshot arriving in pieces, appended to a file in the storage directory.
#[derive(Debug)]
struct Receiving {
    snapshot: String,
    /// The sender's vote.
    vote: VoteOf<TypeConfig>,
    meta: SnapshotMetaOf<TypeConfig>,
    file: File,
    received: u64,
    updated: Instant,
}

/// The one snapshot transfer a member receives at a time. A transfer that
/// stops sending pieces is deleted after `expiry`; a restart deletes it too.
#[derive(Debug)]
pub(crate) struct Pieces {
    path: PathBuf,
    expiry: Duration,
    receiving: Arc<Mutex<Option<Receiving>>>,
}

impl Pieces {
    pub fn new(path: PathBuf, expiry: Duration) -> Self {
        Self {
            path,
            expiry,
            receiving: Arc::default(),
        }
    }

    /// Take one piece for a member whose vote is `vote`.
    async fn receive(
        &self,
        header: PieceHeader,
        piece: Bytes,
        vote: VoteOf<TypeConfig>,
    ) -> Result<Taken, String> {
        let mut receiving = self.receiving.clone().lock_owned().await;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            take_piece(
                &mut receiving,
                &path,
                &header,
                &piece,
                MAX_SNAPSHOT_BYTES,
                &vote,
            )
        })
        .await
        .map_err(|e| e.to_string())?
    }

    /// Delete a transfer whose sender stopped.
    async fn expire(&self) {
        let mut receiving = self.receiving.lock().await;
        expire_stale(&mut receiving, &self.path, Instant::now(), self.expiry);
    }
}

/// What taking one snapshot piece came to.
#[derive(Debug)]
enum Taken {
    /// The transfer goes on.
    More,
    /// The last piece: the whole snapshot, to install.
    Complete(File),
    /// The piece's vote is below this member's vote, which answers it.
    Outvoted(VoteOf<TypeConfig>),
}

/// Append `piece` to the transfer in `receiving`, or start a transfer at
/// offset 0, for a member whose vote is `vote`. A piece whose vote is below
/// `vote` is answered with `vote`. Refuses a piece out of order, from another
/// transfer, or past `limit`, and a transfer that would replace one at a
/// higher vote. At the last piece, returns the file positioned at its start
/// and already removed from the directory, so nothing is left whatever the
/// install does.
fn take_piece(
    receiving: &mut Option<Receiving>,
    path: &std::path::Path,
    header: &PieceHeader,
    piece: &[u8],
    limit: u64,
    vote: &VoteOf<TypeConfig>,
) -> Result<Taken, String> {
    if header.vote < *vote {
        return Ok(Taken::Outvoted(*vote));
    }
    if header.offset == 0 {
        if let Some(previous) = receiving.as_ref() {
            if header.vote < previous.vote {
                return Err(format!(
                    "snapshot {} at vote {} cannot replace snapshot {} at the higher vote {}",
                    header.snapshot, header.vote, previous.snapshot, previous.vote
                ));
            }
            event!(
                name: "eez.conductor.snapshot.transfer_replaced",
                Level::INFO,
                previous = %previous.snapshot,
                received = previous.received,
                next = %header.snapshot,
                "a new snapshot transfer replaces an unfinished one",
            );
            discard(receiving, path);
        }
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .map_err(|e| format!("cannot create the snapshot file: {e}"))?;
        *receiving = Some(Receiving {
            snapshot: header.snapshot.clone(),
            vote: header.vote,
            meta: header.meta.clone(),
            file,
            received: 0,
            updated: Instant::now(),
        });
    }
    let Some(current) = receiving.as_mut() else {
        return Err(format!(
            "piece at offset {} of snapshot {} but no transfer is in progress",
            header.offset, header.snapshot
        ));
    };
    if current.snapshot != header.snapshot || current.meta != header.meta {
        return Err(format!(
            "piece of snapshot {} while receiving snapshot {}",
            header.snapshot, current.snapshot
        ));
    }
    if header.offset != current.received {
        return Err(format!(
            "piece at offset {} out of order: expected offset {}",
            header.offset, current.received
        ));
    }
    let received = current.received + piece.len() as u64;
    if received > limit {
        discard(receiving, path);
        return Err(format!("snapshot exceeds {limit} bytes"));
    }
    if let Err(error) = current.file.write_all(piece) {
        discard(receiving, path);
        return Err(format!("cannot write the snapshot file: {error}"));
    }
    current.received = received;
    current.updated = Instant::now();
    if !header.last {
        return Ok(Taken::More);
    }
    let Some(mut complete) = receiving.take() else {
        unreachable!("checked above");
    };
    let ready = complete
        .file
        .sync_all()
        .and_then(|()| complete.file.seek(SeekFrom::Start(0)).map(drop))
        .and_then(|()| std::fs::remove_file(path));
    match ready {
        Ok(()) => Ok(Taken::Complete(complete.file)),
        Err(error) => {
            discard(receiving, path);
            Err(format!("cannot finish the snapshot file: {error}"))
        }
    }
}

/// Drop the transfer and delete its file.
fn discard(receiving: &mut Option<Receiving>, path: &std::path::Path) {
    *receiving = None;
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        event!(
            name: "eez.conductor.snapshot.remove_failed",
            Level::WARN,
            path = %path.display(),
            %error,
            "could not delete an unfinished snapshot file; startup deletes it",
        );
    }
}

/// Delete the transfer if no piece arrived for `expiry`.
fn expire_stale(
    receiving: &mut Option<Receiving>,
    path: &std::path::Path,
    now: Instant,
    expiry: Duration,
) -> bool {
    let Some(current) = receiving.as_ref() else {
        return false;
    };
    if now.duration_since(current.updated) < expiry {
        return false;
    }
    event!(
        name: "eez.conductor.snapshot.transfer_expired",
        Level::WARN,
        snapshot = %current.snapshot,
        received = current.received,
        idle_ms = now.duration_since(current.updated).as_millis() as u64,
        "the sender stopped sending snapshot pieces; deleting the unfinished file",
    );
    discard(receiving, path);
    true
}

impl RaftNetworkV2<TypeConfig> for Connection {
    type SnapshotData = File;
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // OpenRaft sets the hard TTL to the heartbeat interval. That suits an
        // empty heartbeat, but an entry can hold a multi-MiB checkpoint, which
        // cannot cross a real link, be parsed and fsynced in 100 ms: it would
        // time out and resend forever. Entries get the write timeout instead.
        let timeout = if rpc.entries.is_empty() {
            option.hard_ttl()
        } else {
            option.hard_ttl().max(self.network.write_timeout)
        };
        let result: Result<Option<LogIdOf<TypeConfig>>, StreamAppendError<TypeConfig>> =
            self.call("append", &rpc, timeout).await?;
        Ok(result.map_err(Into::into))
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call("vote", &rpc, option.hard_ttl()).await
    }
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call("pre-vote", &rpc, option.hard_ttl()).await
    }
    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call("transfer", &rpc, option.hard_ttl()).await
    }
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, File>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let timeout = option.hard_ttl().max(self.network.write_timeout);
        tokio::select! {
            result = self.send_snapshot(vote, snapshot, timeout) => result.map_err(Into::into),
            closed = cancel => Err(StreamingError::Closed(closed)),
        }
    }
}

fn authenticated(conductor: &Conductor, headers: &HeaderMap) -> bool {
    use subtle::ConstantTimeEq;
    let expected = format!("Bearer {}", conductor.config.token);
    // Constant time over the token bytes, so response timing does not reveal
    // how much of a guessed token matched.
    let token_ok = headers
        .get("authorization")
        .is_some_and(|h| bool::from(h.as_bytes().ct_eq(expected.as_bytes())));
    token_ok
        && headers.get("x-eez-cluster").and_then(|h| h.to_str().ok())
            == Some(conductor.config.cluster.as_str())
}

async fn authenticate(
    State(conductor): State<Conductor>,
    request: Request,
    next: Next,
) -> Response {
    if !authenticated(&conductor, request.headers()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

/// The request body, inflating a zstd-encoded one up to [`MAX_BODY`].
fn request_body(headers: &HeaderMap, body: Bytes) -> eyre::Result<Bytes> {
    match headers
        .get(CONTENT_ENCODING)
        .map(axum::http::HeaderValue::as_bytes)
    {
        None => Ok(body),
        Some(b"zstd") => {
            // Sized from the frame header, which our sender always writes: the
            // limit itself would reserve 64 MiB per request.
            let size = zstd::zstd_safe::get_frame_content_size(&body)
                .ok()
                .flatten()
                .ok_or_else(|| eyre::eyre!("zstd frame without a content size"))?;
            if size > MAX_BODY as u64 {
                eyre::bail!("inflated body exceeds {MAX_BODY} bytes");
            }
            Ok(zstd::bulk::decompress(&body, size as usize)?.into())
        }
        Some(_) => eyre::bail!("unsupported content encoding"),
    }
}

async fn rpc(
    State(conductor): State<Conductor>,
    Path(method): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<(HeaderMap, Json<Result<Value, String>>), (StatusCode, String)> {
    let body = request_body(&headers, body).map_err(|error| {
        let reason = format!("{error:#}");
        event!(
            name: "eez.conductor.rpc.body_refused",
            Level::WARN,
            %method,
            %reason,
            "refused a peer request whose body cannot be read",
        );
        (StatusCode::BAD_REQUEST, reason)
    })?;
    let result: eyre::Result<Value> = async {
        Ok(match method.as_str() {
            "append" => serde_json::to_value(
                conductor
                    .raft
                    .append_entries(serde_json::from_slice(&body)?)
                    .await?
                    .map_err(StreamAppendError::from),
            )?,
            "vote" => {
                serde_json::to_value(conductor.raft.vote(serde_json::from_slice(&body)?).await?)?
            }
            "pre-vote" => serde_json::to_value(
                conductor
                    .raft
                    .pre_vote(serde_json::from_slice(&body)?)
                    .await?,
            )?,
            "transfer" => {
                let request: TransferLeaderRequest<TypeConfig> = serde_json::from_slice(&body)?;
                // Explicit transfer campaigns bypass OpenRaft's automatic
                // election switch. A quarantined voter must refuse those too.
                if conductor.is_quarantined() && *request.to_node_id() == conductor.config.id {
                    eyre::bail!("quarantined member cannot accept leadership");
                }
                serde_json::to_value(conductor.raft.handle_transfer_leader(request).await?)?
            }
            "snapshot-piece" => {
                let (header, piece) = split_piece(&body)?;
                let (vote, meta) = (header.vote, header.meta.clone());
                let (snapshot, offset) = (header.snapshot.clone(), header.offset);
                let current = conductor.raft.metrics().borrow_watched().vote;
                match conductor.pieces.receive(header, piece, current).await {
                    Ok(Taken::More) => Value::Null,
                    Ok(Taken::Outvoted(current)) => {
                        event!(
                            name: "eez.conductor.snapshot.piece_outvoted",
                            Level::INFO,
                            %snapshot,
                            offset,
                            sender_vote = %vote,
                            %current,
                            "refused a snapshot piece below this member's vote; answering with it",
                        );
                        serde_json::to_value(Some(SnapshotResponse::<TypeConfig>::new(current)))?
                    }
                    Ok(Taken::Complete(file)) => {
                        let snapshot = SnapshotOf::<TypeConfig, File> {
                            meta,
                            snapshot: file,
                        };
                        let response = conductor.raft.install_full_snapshot(vote, snapshot).await?;
                        serde_json::to_value(Some(response))?
                    }
                    Err(reason) => {
                        event!(
                            name: "eez.conductor.snapshot.piece_refused",
                            Level::WARN,
                            %snapshot,
                            offset,
                            %reason,
                            "refused a snapshot piece",
                        );
                        eyre::bail!(reason)
                    }
                }
            }
            _ => eyre::bail!("unknown conductor RPC"),
        })
    }
    .await;
    let mut response_headers = HeaderMap::new();
    response_headers.insert(
        "x-eez-node-id",
        conductor
            .config
            .id
            .to_string()
            .parse()
            .expect("numeric node ID is a valid header"),
    );
    Ok((response_headers, Json(result.map_err(|e| e.to_string()))))
}

async fn status(State(conductor): State<Conductor>) -> Result<Json<Value>, StatusCode> {
    Ok(Json(
        serde_json::json!({"metrics": *conductor.raft.metrics().borrow_watched(), "ready": conductor.is_ready(), "quarantined": conductor.is_quarantined(), "state": conductor.state()}),
    ))
}

async fn ready(State(conductor): State<Conductor>) -> StatusCode {
    match conductor.session().await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

async fn transfer(State(conductor): State<Conductor>, Path(target): Path<u64>) -> Response {
    match conductor.transfer(target).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(error) => {
            let reason = format!("{error:#}");
            event!(
                name: "eez.conductor.admin.transfer_refused",
                Level::WARN,
                target,
                %reason,
                "refused a leadership transfer",
            );
            (StatusCode::BAD_REQUEST, reason).into_response()
        }
    }
}

pub(crate) fn serve(listener: tokio::net::TcpListener, conductor: Conductor) {
    let pieces = conductor.pieces.clone();
    let mut stopped = conductor.shutdown.subscribe();
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval(pieces.expiry);
        loop {
            tokio::select! {
                _ = ticks.tick() => pieces.expire().await,
                _ = stopped.changed() => return,
            }
        }
    });
    let mut shutdown = conductor.shutdown.subscribe();
    let app = Router::new()
        .route("/rpc/{method}", post(rpc))
        .route("/status", get(status))
        .route("/ready", get(ready))
        .route("/admin/transfer/{target}", post(transfer))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(
            conductor.clone(),
            authenticate,
        ))
        .with_state(conductor.clone());
    tokio::spawn(async move {
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown.changed().await;
            })
            .await;
        conductor.pause();
        if let Err(error) = result {
            tracing::error!(%error, "conductor RPC server stopped");
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(encoding: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_ENCODING, encoding.parse().unwrap());
        headers
    }

    #[test]
    fn request_body_inflates_zstd_and_bounds_it() {
        let plain =
            Bytes::from(serde_json::to_vec(&serde_json::json!({"c": "a".repeat(4096)})).unwrap());
        let body = Bytes::from(zstd::bulk::compress(&plain, 3).unwrap());
        assert_eq!(request_body(&encoded("zstd"), body).unwrap(), plain);
        assert_eq!(
            request_body(&HeaderMap::new(), plain.clone()).unwrap(),
            plain
        );
        assert!(request_body(&encoded("gzip"), plain.clone()).is_err());
        let bomb = Bytes::from(zstd::bulk::compress(&vec![b' '; MAX_BODY + 1], 3).unwrap());
        assert!(request_body(&encoded("zstd"), bomb).is_err());
        let mut unsized_frame = Vec::new();
        let mut encoder = zstd::stream::write::Encoder::new(&mut unsized_frame, 3).unwrap();
        std::io::Write::write_all(&mut encoder, &plain).unwrap();
        encoder.finish().unwrap();
        assert!(request_body(&encoded("zstd"), unsized_frame.into()).is_err());
    }

    /// Pieces join one transfer only in order; a piece of another transfer,
    /// one past the size limit and a stopped transfer leave no file behind.
    /// A piece below the member's vote is answered with it, and a transfer
    /// replaces only one at a vote not above its own.
    #[test]
    fn pieces_join_a_transfer_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft.db.receiving");
        let piece_at = |term, snapshot: &str, offset, last| PieceHeader {
            vote: VoteOf::<TypeConfig>::new(term, 1),
            meta: SnapshotMetaOf::<TypeConfig>::default(),
            snapshot: snapshot.into(),
            offset,
            last,
        };
        let piece = |snapshot: &str, offset, last| piece_at(2, snapshot, offset, last);
        let mut receiving = None;
        let mut member_vote = VoteOf::<TypeConfig>::new(1, 1);
        let mut take = |header: PieceHeader, bytes: &[u8], vote: &VoteOf<TypeConfig>| {
            take_piece(&mut receiving, &path, &header, bytes, 10, vote)
        };
        let more = |taken: Result<Taken, String>| matches!(taken, Ok(Taken::More));
        assert!(
            take(piece("a", 4, false), b"late", &member_vote).is_err(),
            "no transfer yet"
        );
        assert!(more(take(piece("a", 0, false), b"abcd", &member_vote)));
        for refused in [
            piece("a", 8, false),
            piece("a", 2, false),
            piece("b", 4, false),
        ] {
            assert!(take(refused, b"efgh", &member_vote).is_err());
        }
        // A transfer at a lower vote does not replace this one.
        assert!(take(piece_at(1, "z", 0, false), b"ab", &member_vote).is_err());
        assert!(more(take(piece("a", 4, false), b"efgh", &member_vote)));
        assert!(
            take(piece("a", 8, true), b"ijk", &member_vote).is_err(),
            "past the limit"
        );
        assert!(!path.exists());
        // A new transfer replaces an unfinished one and ends in a file that
        // is already gone from the directory.
        assert!(more(take(piece("b", 0, false), b"abcd", &member_vote)));
        assert!(more(take(piece("c", 0, false), b"xy", &member_vote)));
        let Ok(Taken::Complete(mut file)) = take(piece("c", 2, true), b"z", &member_vote) else {
            panic!("the last piece completes the transfer");
        };
        let mut contents = String::new();
        file.read_to_string(&mut contents).unwrap();
        assert_eq!(contents, "xyz");
        assert!(!path.exists());
        // A piece below the member's vote is answered with that vote.
        member_vote = VoteOf::<TypeConfig>::new(3, 1);
        assert!(matches!(
            take(piece("e", 0, false), b"a", &member_vote),
            Ok(Taken::Outvoted(vote)) if vote == member_vote
        ));
        assert!(!path.exists());
        // A transfer with no piece for its expiry is deleted.
        assert!(more(take(piece_at(3, "d", 0, false), b"a", &member_vote)));
        let expiry = Duration::from_secs(6);
        let now = Instant::now();
        assert!(!expire_stale(&mut receiving, &path, now, expiry));
        assert!(path.exists());
        assert!(expire_stale(&mut receiving, &path, now + expiry, expiry));
        assert!(!path.exists());
    }
}
