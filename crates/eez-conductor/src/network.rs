use crate::{Authority, Conductor, Config, TypeConfig};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{HeaderMap, StatusCode},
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
use std::time::Duration;

#[derive(Clone)]
pub(crate) struct Network {
    client: reqwest::Client,
    token: String,
    cluster: String,
    /// Deadline for RPCs that carry log entries or a snapshot.
    write_timeout: Duration,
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
        })
    }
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
        let result = async {
            let response = self
                .network
                .client
                .post(format!("{}/rpc/{method}", self.address))
                .bearer_auth(&self.network.token)
                .header("x-eez-cluster", &self.network.cluster)
                .timeout(timeout)
                .json(request)
                .send()
                .await?
                .error_for_status()?;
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
        result.map_err(|e: eyre::Report| {
            RPCError::Unreachable(Unreachable::new(&std::io::Error::other(format!("{e:#}"))))
        })
    }
}

#[derive(Serialize, Deserialize)]
struct SnapshotRequest {
    vote: VoteOf<TypeConfig>,
    meta: SnapshotMetaOf<TypeConfig>,
    data: Value,
}

impl RaftNetworkV2<TypeConfig> for Connection {
    type SnapshotData = Vec<u8>;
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
        snapshot: SnapshotOf<TypeConfig, Vec<u8>>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let request = SnapshotRequest {
            vote,
            meta: snapshot.meta,
            data: serde_json::from_slice(&snapshot.snapshot)
                .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?,
        };
        tokio::select! {
            result = self.call("snapshot", &request, option.hard_ttl().max(self.network.write_timeout)) => result.map_err(Into::into),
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

async fn rpc(
    State(conductor): State<Conductor>,
    Path(method): Path<String>,
    Json(body): Json<Value>,
) -> Result<(HeaderMap, Json<Result<Value, String>>), StatusCode> {
    let result: eyre::Result<Value> = async {
        Ok(match method.as_str() {
            "append" => serde_json::to_value(
                conductor
                    .raft
                    .append_entries(serde_json::from_value(body)?)
                    .await?
                    .map_err(StreamAppendError::from),
            )?,
            "vote" => {
                serde_json::to_value(conductor.raft.vote(serde_json::from_value(body)?).await?)?
            }
            "pre-vote" => serde_json::to_value(
                conductor
                    .raft
                    .pre_vote(serde_json::from_value(body)?)
                    .await?,
            )?,
            "transfer" => {
                let request: TransferLeaderRequest<TypeConfig> = serde_json::from_value(body)?;
                // Explicit transfer campaigns bypass OpenRaft's automatic
                // election switch. A quarantined voter must refuse those too.
                if conductor.is_quarantined() && *request.to_node_id() == conductor.config.id {
                    eyre::bail!("quarantined member cannot accept leadership");
                }
                serde_json::to_value(conductor.raft.handle_transfer_leader(request).await?)?
            }
            "snapshot" => {
                let request: SnapshotRequest = serde_json::from_value(body)?;
                serde_json::to_value(
                    conductor
                        .raft
                        .install_full_snapshot(
                            request.vote,
                            SnapshotOf::<TypeConfig, Vec<u8>> {
                                meta: request.meta,
                                snapshot: serde_json::to_vec(&request.data)?,
                            },
                        )
                        .await?,
                )?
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

async fn transfer(State(conductor): State<Conductor>, Path(target): Path<u64>) -> StatusCode {
    match conductor.transfer(target).await {
        Ok(()) => StatusCode::ACCEPTED,
        Err(_) => StatusCode::BAD_REQUEST,
    }
}

pub(crate) fn serve(listener: tokio::net::TcpListener, conductor: Conductor) {
    let mut shutdown = conductor.shutdown.subscribe();
    let app = Router::new()
        .route("/rpc/{method}", post(rpc))
        .route("/status", get(status))
        .route("/ready", get(ready))
        .route("/admin/transfer/{target}", post(transfer))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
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
