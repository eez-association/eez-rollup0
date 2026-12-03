//! Transparent cross-chain RPC fronts — one per SOURCE chain.
//!
//! A cross-chain tx is signed and tracked against its source chain, so wallets
//! need a real RPC for that chain. Each front is a transparent proxy: it
//! forwards every `eth_*` to the source chain's node and intercepts only
//! `eth_sendRawTransaction`, holding the tx in the per-rollup
//! [`HeldPool`] with the front's fixed [`Direction`]
//! (L1 front → `Inbound`, L2 front → `Outbound`) and returning its hash at once.
//! The receipt resolves when the held tx lands — an outbound in the L2 Sync
//! block, an inbound in the L1 postBatch bundle.
//!
//! No classification: the endpoint fixes the direction. Pure txs use the node's
//! normal mempool RPC; one misdirected here is held then poison-evicted at
//! compose time (the composer's chained simulation finds no cross-chain
//! effect). One front
//! per source chain (invariant 8).
//!
//! Answered at the door, not held then evicted: a creation has no target, so it
//! is forwarded to the source chain; a codeless target is rejected with why.
//!
//! `eez_composerInfo` is answered at the door too: the protocol's network
//! harness discovers the deployment through the L1 front.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use alloy_consensus::transaction::SignerRecoverable as _;
use alloy_consensus::{Transaction as _, TxEnvelope};
use alloy_eips::eip2718::Decodable2718 as _;
use alloy_primitives::{B256, Bytes, U256, keccak256};
use alloy_provider::{Provider as _, RootProvider};
use eez_composer::{AdmissionError, Direction, HeldPool, HeldTx};
use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes as HyperBytes;
use hyper::header::CONTENT_LENGTH;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::net::TcpListener;
use tracing::{Level, event};

const MAX_BODY: usize = 10 * 1024 * 1024;

/// Resolves the source chain's current declared transaction-gas cap.
pub type TxGasLimitCapResolver =
    Arc<dyn Fn() -> Result<Option<u64>, String> + Send + Sync + 'static>;

/// Outcome of the admission gate.
#[derive(Debug)]
pub enum Admission {
    /// Accepted into the HeldPool; carries the canonical tx hash.
    Held(B256),
    /// Rejected at the door (loud — invariant 7); carries the reason.
    Rejected(String),
    /// Held locally, but quorum acknowledgment failed after its write may have
    /// committed: the restored checkpoint can still include the tx. Clients must
    /// not treat this as a rejection and resubmit a different tx at its nonce.
    Unknown { hash: B256, reason: String },
}

/// JSON-RPC error code for [`Admission::Unknown`], distinct from rejections and
/// from EIP-1474's `-32001` ("resource not found"), which invites a resubmit.
const OUTCOME_UNKNOWN_CODE: i64 = -32050;

/// Checks the target's code, the nonce and the balance on the SOURCE chain
/// (`validation_provider`), then holds the tx under `direction`.
///
/// A new nonce must be the first unreserved nonce at or above the source-chain
/// nonce for this direction. An existing queued nonce may be replaced in
/// place. A gapped held tx would poison the all-or-nothing bundle and break
/// bundle-mates' chains.
#[allow(clippy::too_many_arguments)]
async fn gate_and_hold(
    envelope: &TxEnvelope,
    raw_tx: &Bytes,
    direction: Direction,
    held_pool: &HeldPool,
    expected_source_chain_id: u64,
    tx_gas_limit_cap: Option<u64>,
    validation_provider: &RootProvider,
    conductor: Option<&eez_conductor::Conductor>,
) -> Admission {
    let authority = if let Some(c) = conductor {
        match c.session().await {
            Ok(session) => Some(session),
            Err(_) => {
                return Admission::Rejected(
                    "sequencer standby or quorum unavailable; retry the active endpoint".into(),
                );
            }
        }
    } else {
        None
    };
    if let Err(msg) = validate_front_envelope(
        envelope,
        direction,
        expected_source_chain_id,
        tx_gas_limit_cap,
    ) {
        return Admission::Rejected(msg);
    }
    let cost = match upfront_cost(envelope) {
        Ok(cost) => cost,
        Err(msg) => return Admission::Rejected(msg),
    };
    let Ok(sender) = envelope.recover_signer() else {
        return Admission::Rejected("signature recovery failed".into());
    };
    // HTTP forwards creations before admission; keep direct callers safe.
    let Some(to) = envelope.to() else {
        return Admission::Rejected(
            "creations are not cross-chain: a contract creation has no target; submit deploys to the chain's own RPC".into(),
        );
    };
    // No code at `to` means no manager frame can ever run, so holding this tx
    // would only end in an evict.
    match validation_provider.get_code_at(to).await {
        Ok(code) if code.is_empty() => {
            return Admission::Rejected(format!(
                "target {to} has no code on the source chain — a cross-chain call must target a deployed contract or proxy; create the proxy first (createCrossChainProxy on the manager) or use the bridge, then resubmit"
            ));
        }
        Ok(_) => {}
        Err(e) => {
            return Admission::Rejected(format!(
                "source-chain code lookup failed for target {to}: {e}"
            ));
        }
    }
    let nonce = envelope.nonce();
    // This checks one transaction; simulation enforces cumulative affordability.
    let balance = match validation_provider.get_balance(sender).await {
        Ok(b) => b,
        Err(e) => {
            return Admission::Rejected(format!("source-chain balance lookup failed: {e}"));
        }
    };
    if balance < cost {
        return Admission::Rejected(format!(
            "insufficient balance for {sender}: have {balance}, need {cost} (value + gas_limit * max_fee)"
        ));
    }
    // keccak256 of the EIP-2718 envelope — the canonical tx hash for legacy and typed txs alike.
    let hash: B256 = keccak256(raw_tx.as_ref());
    let tx = HeldTx {
        raw_tx: raw_tx.clone(),
        hash,
        attempts: 0,
        max_fee_per_gas: envelope.max_fee_per_gas(),
        // Legacy/2930 have no tip field; gas_price is both cap and tip.
        priority_fee_per_gas: envelope
            .max_priority_fee_per_gas()
            .unwrap_or_else(|| envelope.max_fee_per_gas()),
        sender,
        nonce,
        direction,
    };
    // Pending state prevents collisions with source-chain mempool transactions.
    let on_chain = match validation_provider
        .get_transaction_count(sender)
        .pending()
        .await
    {
        Ok(n) => n,
        Err(e) => return Admission::Rejected(format!("source-chain nonce lookup failed: {e}")),
    };
    // Source-chain reads and quorum checks happen before the mutation lock.
    // Fence leadership changes. Unrelated Raft writes do not invalidate source
    // reads; push_contiguous checks current nonce reservations atomically.
    let _operation = if let Some(c) = conductor {
        Some(c.operations.lock().await)
    } else {
        None
    };
    if let (Some(c), Some(session)) = (conductor, authority)
        && !c.is_current(session)
    {
        return Admission::Rejected("sequencer state changed during admission; retry".into());
    }
    if let Err(err) = held_pool.push_contiguous(tx, on_chain) {
        return Admission::Rejected(match err {
            AdmissionError::Nonce { expected, on_chain } => format!(
                "invalid nonce {nonce} for {sender}: expected next unreserved nonce {expected} (source-chain nonce {on_chain})"
            ),
            AdmissionError::UnderpricedReplacement {
                offered_max_fee,
                required_max_fee,
                offered_priority_fee,
                required_priority_fee,
            } => format!(
                "replacement underpriced for {sender} nonce {nonce}: max_fee_per_gas {offered_max_fee} (need {required_max_fee}), priority fee {offered_priority_fee} (need {required_priority_fee})"
            ),
        });
    }
    if let (Some(c), Some(session)) = (conductor, authority)
        && let Err(error) = c.save_checkpoint(session).await
    {
        c.pause();
        return Admission::Unknown {
            hash,
            reason: format!(
                "admission outcome unknown; transaction {hash} may still be included: {error}"
            ),
        };
    }
    event!(
        name: "eez.ingress.cross_chain.push",
        Level::INFO,
        tx_hash = %hash,
        sender = %sender,
        nonce,
        direction = ?direction,
        "cross-chain tx held for next Sync slot",
    );
    Admission::Held(hash)
}

/// Admission policy: reject envelopes cross-chain fronts won't hold.
fn validate_front_envelope(
    envelope: &TxEnvelope,
    direction: Direction,
    expected_source_chain_id: u64,
    tx_gas_limit_cap: Option<u64>,
) -> Result<(), String> {
    // Allowlist: only types the pipeline is known to handle. Notably out:
    // EIP-4844 (blobs) and EIP-7702 (authorizations bump OTHER accounts'
    // nonces, breaking the pool's contiguity model).
    match envelope {
        TxEnvelope::Legacy(_) | TxEnvelope::Eip2930(_) | TxEnvelope::Eip1559(_) => {}
        other => {
            return Err(format!(
                "unsupported transaction type {:?}: cross-chain fronts accept legacy (EIP-155), EIP-2930, and EIP-1559 only",
                other.tx_type()
            ));
        }
    }
    let Some(chain_id) = envelope.chain_id() else {
        return Err(
            "missing source-chain id; replay-unprotected legacy transactions are not accepted by cross-chain fronts"
                .into(),
        );
    };
    if chain_id != expected_source_chain_id {
        return Err(format!(
            "wrong source-chain id {chain_id} for {direction:?} front: expected {expected_source_chain_id}"
        ));
    }
    if let Some(cap) = tx_gas_limit_cap
        && envelope.gas_limit() > cap
    {
        return Err(format!(
            "declared gas limit {} exceeds the active transaction gas limit cap {cap}",
            envelope.gas_limit(),
        ));
    }
    Ok(())
}

/// Upfront cost the sender must cover: value + gas_limit * max_fee_per_gas.
fn upfront_cost(envelope: &TxEnvelope) -> Result<U256, String> {
    let gas_cost = U256::from(envelope.gas_limit())
        .checked_mul(U256::from(envelope.max_fee_per_gas()))
        .ok_or_else(|| "upfront cost overflow: gas_limit * max_fee_per_gas".to_string())?;
    envelope
        .value()
        .checked_add(gas_cost)
        .ok_or_else(|| "upfront cost overflow: value + gas_limit * max_fee_per_gas".to_string())
}

/// Refusal sent while the node is still reconciling with L1.
/// WIRE CONTRACT: the e2e helper and the shell harnesses grep "starting up".
pub const STARTING_UP_MSG: &str =
    "eez node is starting up; cross-chain submissions are not accepted yet";

/// Shared, cheaply-clonable per-connection context.
#[derive(Clone)]
struct Ctx {
    conductor: Option<Arc<std::sync::OnceLock<eez_conductor::Conductor>>>,
    /// False until the deriver has reconciled with L1. Submissions are refused
    /// until then rather than queued into a pool nothing is draining yet.
    ready: Arc<std::sync::atomic::AtomicBool>,
    client: reqwest::Client,
    upstream_rpc_url: String,
    direction: Direction,
    held_pool: Arc<HeldPool>,
    validation_provider: RootProvider,
    expected_source_chain_id: u64,
    tx_gas_limit_cap: TxGasLimitCapResolver,
    /// `eez_composerInfo` result, the same document the L2 RPC serves.
    composer_info: Arc<Value>,
}

/// Verify that a configured cross-chain front points at its expected source chain.
///
/// # Errors
///
/// Returns an error when the upstream chain ID cannot be read or does not match.
pub async fn validate_cross_chain_front(
    validation_provider: &RootProvider,
    expected_source_chain_id: u64,
) -> eyre::Result<()> {
    let upstream = validation_provider.get_chain_id().await.map_err(|e| {
        eyre::eyre!("cross-chain front: upstream chain id lookup failed at startup: {e}")
    })?;
    if upstream != expected_source_chain_id {
        return Err(eyre::eyre!(
            "cross-chain front misconfigured: upstream RPC reports chain id {upstream}, expected {expected_source_chain_id}"
        ));
    }
    Ok(())
}

/// Run a transparent cross-chain front on `port`, forwarding every `eth_*` to
/// `upstream_rpc_url` (the source chain's node), holding intercepted
/// `eth_sendRawTransaction`s with `direction`, and answering `eez_composerInfo`
/// with `composer_info`. Never returns under normal op.
///
/// # Errors
/// Fails if the listener can't bind or the reqwest client can't be built.
pub async fn run_cross_chain_front(
    port: u16,
    upstream_rpc_url: String,
    direction: Direction,
    held_pool: Arc<HeldPool>,
    validation_provider: RootProvider,
    expected_source_chain_id: u64,
    tx_gas_limit_cap: TxGasLimitCapResolver,
    ready: Arc<std::sync::atomic::AtomicBool>,
    composer_info: Arc<Value>,
    conductor: Option<Arc<std::sync::OnceLock<eez_conductor::Conductor>>>,
) -> eyre::Result<()> {
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr).await?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    event!(
        name: "eez.xchain_front.listening",
        Level::INFO,
        %port,
        %upstream_rpc_url,
        direction = ?direction,
        expected_source_chain_id,
        "cross-chain front listening (forward eth_* to source chain; intercept sendRawTransaction)",
    );
    let ctx = Ctx {
        conductor,
        ready,
        client,
        upstream_rpc_url,
        direction,
        held_pool,
        validation_provider,
        expected_source_chain_id,
        tx_gas_limit_cap,
        composer_info,
    };
    loop {
        let (stream, _peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                event!(name: "eez.xchain_front.accept_failed", Level::WARN, error = %e, "accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let service = service_fn(move |req| handle(req, ctx.clone()));
            let io = TokioIo::new(stream);
            if let Err(e) = http1::Builder::new()
                .keep_alive(true)
                .serve_connection(io, service)
                .await
                && !e.is_incomplete_message()
            {
                event!(name: "eez.xchain_front.conn_error", Level::DEBUG, error = %e, "connection error");
            }
        });
    }
}

fn json_response(body: String) -> Response<Full<HyperBytes>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "application/json")
        .header("Access-Control-Allow-Origin", "*")
        .body(Full::new(HyperBytes::from(body)))
        .expect("valid response")
}

fn rpc_error(id: Value, code: i64, message: &str) -> Response<Full<HyperBytes>> {
    json_response(
        serde_json::json!({
            "jsonrpc": "2.0",
            "error": { "code": code, "message": message },
            "id": id,
        })
        .to_string(),
    )
}

fn body_too_large() -> Response<Full<HyperBytes>> {
    Response::builder()
        .status(StatusCode::PAYLOAD_TOO_LARGE)
        .body(Full::new(HyperBytes::from("request body too large")))
        .expect("valid response")
}

async fn collect_body_limited(
    mut body: hyper::body::Incoming,
    max: usize,
) -> Result<Result<HyperBytes, ()>, hyper::Error> {
    let mut out = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame?;
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if data.len() > max.saturating_sub(out.len()) {
            return Ok(Err(()));
        }
        out.extend_from_slice(&data);
    }
    Ok(Ok(HyperBytes::from(out)))
}

fn content_length_exceeds(req: &Request<hyper::body::Incoming>, max: usize) -> bool {
    req.headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok())
        .is_some_and(|len| len > max)
}

/// Prefix, not equality: `eth_sendRawTransactionConditional` must not slip
/// past the readiness gate or the intercept just by having a longer name.
fn is_submission_method(method: &str) -> bool {
    method.starts_with("eth_sendRawTransaction")
}

/// The one submission method this front knows how to route cross-chain.
const SEND_RAW: &str = "eth_sendRawTransaction";

fn batch_has_send_raw(json: &Value) -> bool {
    matches!(json, Value::Array(items) if items.iter().any(|it| {
        it.get("method").and_then(Value::as_str).is_some_and(is_submission_method)
    }))
}

fn all_forwarded_methods_are_eth(json: &Value) -> bool {
    let method_allowed = |value: &Value| {
        value
            .get("method")
            .and_then(Value::as_str)
            .is_some_and(|method| method.starts_with("eth_"))
    };
    match json {
        Value::Object(_) => method_allowed(json),
        Value::Array(items) if !items.is_empty() => items.iter().all(|item| {
            method_allowed(item)
                && !item
                    .get("method")
                    .and_then(Value::as_str)
                    .is_some_and(is_submission_method)
        }),
        _ => false,
    }
}

async fn handle(
    req: Request<hyper::body::Incoming>,
    ctx: Ctx,
) -> Result<Response<Full<HyperBytes>>, hyper::Error> {
    if req.method() == Method::OPTIONS {
        return Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header("Access-Control-Allow-Origin", "*")
            .header("Access-Control-Allow-Methods", "POST, OPTIONS")
            .header("Access-Control-Allow-Headers", "Content-Type")
            .body(Full::new(HyperBytes::new()))
            .expect("valid response"));
    }
    if req.method() != Method::POST {
        return Ok(Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .body(Full::new(HyperBytes::from("method not allowed")))
            .expect("valid response"));
    }

    if content_length_exceeds(&req, MAX_BODY) {
        return Ok(body_too_large());
    }

    let body_bytes = match collect_body_limited(req.into_body(), MAX_BODY).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(())) => return Ok(body_too_large()),
        Err(e) => {
            event!(name: "eez.xchain_front.body_read_failed", Level::DEBUG, error = %e, "read body failed");
            return Ok(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Full::new(HyperBytes::from("read body failed")))
                .expect("valid response"));
        }
    };

    let Ok(json) = serde_json::from_slice::<Value>(&body_bytes) else {
        return Ok(rpc_error(Value::Null, -32700, "parse error"));
    };

    // A JSON-RPC batch array would bypass the single-tx intercept and forward a
    // bundled cross-chain tx straight to the mempool; reject any batch carrying
    // `eth_sendRawTransaction`.
    if batch_has_send_raw(&json) {
        return Ok(rpc_error(
            Value::Null,
            -32600,
            "send cross-chain eth_sendRawTransaction singly, not in a JSON-RPC batch",
        ));
    }

    let method = json.get("method").and_then(Value::as_str).unwrap_or("");
    // Discovery needs neither the upstream nor a reconciled node.
    if method == crate::composer_rpc::METHOD {
        return Ok(json_response(
            crate::composer_rpc::front_response(&json, &ctx.composer_info).to_string(),
        ));
    }

    // Accepting these before the node is live would strand them in a pool
    // nothing drains. Reads still pass through.
    if is_submission_method(method) && !ctx.ready.load(std::sync::atomic::Ordering::Relaxed) {
        return Ok(rpc_error(
            json.get("id").cloned().unwrap_or(Value::Null),
            -32000,
            STARTING_UP_MSG,
        ));
    }

    // An unrouted variant would be forwarded to the source chain, skipping the
    // held pool entirely.
    if is_submission_method(method) && method != SEND_RAW {
        return Ok(rpc_error(
            json.get("id").cloned().unwrap_or(Value::Null),
            -32601,
            "only eth_sendRawTransaction is routed by the cross-chain front",
        ));
    }

    // Intercept a single `eth_sendRawTransaction`. Undecodable tx bytes fall
    // through so the upstream RPC produces the standard JSON-RPC error.
    if method == SEND_RAW
        && let Some(raw_hex) = json
            .get("params")
            .and_then(|p| p.get(0))
            .and_then(Value::as_str)
        && let Some(resp) = intercept_send_raw(&ctx, raw_hex, &json).await
    {
        return Ok(resp);
    }

    if !all_forwarded_methods_are_eth(&json) {
        let id = json.get("id").cloned().unwrap_or(Value::Null);
        return Ok(rpc_error(
            id,
            -32601,
            "cross-chain front forwards only eth_* JSON-RPC methods",
        ));
    }
    Ok(forward(&ctx, body_bytes.to_vec()).await)
}

/// `Some(response)` when held here; `None` to forward (undecodable tx → let the
/// node produce the standard JSON-RPC error).
async fn intercept_send_raw(
    ctx: &Ctx,
    raw_hex: &str,
    json: &Value,
) -> Option<Response<Full<HyperBytes>>> {
    let raw: Bytes = raw_hex.parse().ok()?;
    // Exact: held bytes are replayed verbatim and decoded exactly downstream, so
    // trailing bytes fall through to the node's own decode error.
    let envelope = TxEnvelope::decode_2718_exact(raw.as_ref()).ok()?;
    // A creation has no target, so it can never compose. Forwarding deploys it
    // on the source chain, which is what the sender wanted.
    if envelope.is_create() {
        event!(
            name: "eez.xchain_front.create_forwarded",
            Level::INFO,
            direction = ?ctx.direction,
            "contract creation forwarded to the source chain's RPC",
        );
        return None;
    }
    let id = json.get("id").cloned().unwrap_or(Value::Null);
    let conductor = ctx.conductor.as_ref().and_then(|slot| slot.get());
    if ctx.conductor.is_some() && conductor.is_none() {
        return Some(rpc_error(
            id,
            -32000,
            "sequencer coordinator is initializing",
        ));
    }
    let tx_gas_limit_cap = match (ctx.tx_gas_limit_cap)() {
        Ok(cap) => cap,
        Err(error) => {
            event!(
                name: "eez.xchain_front.gas_cap_lookup_failed",
                Level::WARN,
                direction = ?ctx.direction,
                %error,
                "source-chain EVM rules unavailable; rejecting cross-chain transaction",
            );
            return Some(rpc_error(
                id,
                -32000,
                &format!("source-chain transaction gas limit lookup failed: {error}"),
            ));
        }
    };
    let resp_body = match gate_and_hold(
        &envelope,
        &raw,
        ctx.direction,
        &ctx.held_pool,
        ctx.expected_source_chain_id,
        tx_gas_limit_cap,
        &ctx.validation_provider,
        conductor,
    )
    .await
    {
        Admission::Held(hash) => {
            serde_json::json!({ "jsonrpc": "2.0", "result": hash, "id": id })
        }
        Admission::Rejected(msg) => {
            event!(
                name: "eez.xchain_front.rejected",
                Level::WARN,
                reason = %msg,
                direction = ?ctx.direction,
                "cross-chain tx rejected at front",
            );
            serde_json::json!({ "jsonrpc": "2.0", "error": { "code": -32000, "message": msg }, "id": id })
        }
        Admission::Unknown { hash, reason } => {
            event!(
                name: "eez.xchain_front.outcome_unknown",
                Level::ERROR,
                tx_hash = %hash,
                reason = %reason,
                direction = ?ctx.direction,
                "cross-chain tx held but its quorum acknowledgment is unknown",
            );
            serde_json::json!({
                "jsonrpc": "2.0",
                "error": { "code": OUTCOME_UNKNOWN_CODE, "message": reason, "data": { "txHash": hash } },
                "id": id,
            })
        }
    };
    Some(json_response(resp_body.to_string()))
}

/// Forward the request body verbatim to the source chain's RPC and relay back.
async fn forward(ctx: &Ctx, body: Vec<u8>) -> Response<Full<HyperBytes>> {
    match ctx
        .client
        .post(&ctx.upstream_rpc_url)
        .header("Content-Type", "application/json")
        .body(body)
        .send()
        .await
    {
        Ok(r) => {
            let status = r.status();
            let bytes = r.bytes().await.unwrap_or_default();
            Response::builder()
                .status(status.as_u16())
                .header("Content-Type", "application/json")
                .header("Access-Control-Allow-Origin", "*")
                .body(Full::new(HyperBytes::from(bytes.to_vec())))
                .expect("valid response")
        }
        Err(e) => {
            event!(name: "eez.xchain_front.upstream_error", Level::WARN, error = %e, "upstream error");
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Full::new(HyperBytes::from(format!("upstream error: {e}"))))
                .expect("valid response")
        }
    }
}

#[cfg(test)]
mod tests {
    use alloy_consensus::{SignableTransaction, TxEip1559, TxEip4844, TxLegacy};
    use alloy_network::{TxSignerSync, eip2718::Encodable2718};
    use alloy_primitives::{Address, TxKind};
    use alloy_provider::ProviderBuilder;
    use alloy_provider::mock::Asserter;
    use alloy_rpc_types_eth::AccessList;
    use alloy_signer_local::PrivateKeySigner;
    use serde_json::json;

    use super::*;

    // Osaka is active from genesis on the Rollup0 L2 test chain.
    const EIP_7825_TX_GAS_LIMIT: u64 = alloy_eips::eip7825::MAX_TX_GAS_LIMIT_OSAKA;

    async fn gate_with_test_cap(
        envelope: &TxEnvelope,
        raw_tx: &Bytes,
        direction: Direction,
        held_pool: &HeldPool,
        expected_source_chain_id: u64,
        validation_provider: &RootProvider,
    ) -> Admission {
        super::gate_and_hold(
            envelope,
            raw_tx,
            direction,
            held_pool,
            expected_source_chain_id,
            Some(EIP_7825_TX_GAS_LIMIT),
            validation_provider,
            None,
        )
        .await
    }

    async fn run_test_front(
        port: u16,
        upstream_rpc_url: String,
        direction: Direction,
        held_pool: Arc<HeldPool>,
        validation_provider: RootProvider,
        expected_source_chain_id: u64,
        ready: Arc<std::sync::atomic::AtomicBool>,
    ) -> eyre::Result<()> {
        let cap: TxGasLimitCapResolver = Arc::new(|| Ok(Some(EIP_7825_TX_GAS_LIMIT)));
        super::run_cross_chain_front(
            port,
            upstream_rpc_url,
            direction,
            held_pool,
            validation_provider,
            expected_source_chain_id,
            cap,
            ready,
            Arc::new(test_composer_info()),
            None,
        )
        .await
    }

    fn test_composer_info() -> Value {
        serde_json::json!({"version": "front-test"})
    }

    #[tokio::test]
    async fn slow_admission_allows_unrelated_writes_but_rejects_demotion() {
        for demote in [false, true] {
            let dir = tempfile::tempdir().unwrap();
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
                members.push(eez_conductor::Conductor::start(serde_json::from_value(serde_json::json!({
                "id": i + 1, "cluster": "admission-lock", "listen": address, "peers": peers,
                "storage": dir.path().join(format!("{i}.db")), "token": "trusted-test-cluster-secret-token", "bootstrap": i == 0
            })).unwrap()).await.unwrap());
            }
            let (conductor, session) = tokio::time::timeout(Duration::from_secs(10), async {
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
            .unwrap();
            let entered = Arc::new(tokio::sync::Notify::new());
            let release = Arc::new(tokio::sync::Notify::new());
            let mut rpc = jsonrpsee::RpcModule::new((entered.clone(), release.clone()));
            rpc.register_async_method("eth_getCode", |_, ctx, _| async move {
                ctx.0.notify_one();
                ctx.1.notified().await;
                "0x00"
            })
            .unwrap();
            rpc.register_method("eth_getBalance", |_, _, _| "0xffff")
                .unwrap();
            rpc.register_method("eth_getTransactionCount", |_, _, _| "0x0")
                .unwrap();
            let server = jsonrpsee::server::ServerBuilder::default()
                .build("127.0.0.1:0")
                .await
                .unwrap();
            let url = format!("http://{}", server.local_addr().unwrap());
            let server = server.start(rpc);
            let pool = Arc::new(HeldPool::new());
            let recovery =
                eez_composer::recovery::RecoveryState::new(std::collections::BTreeMap::from([(
                    1,
                    (
                        pool.clone(),
                        Arc::new(eez_composer::OptimisticallyIncluded::new()),
                        Arc::new(eez_composer::InFlightBatches::new()),
                    ),
                )]));
            conductor
                .install_checkpoint(Arc::new(move || recovery.checkpoint()))
                .unwrap();
            let slot = Arc::new(std::sync::OnceLock::new());
            slot.set(conductor.clone()).unwrap();
            let context = Ctx {
                conductor: Some(slot),
                ready: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                client: reqwest::Client::new(),
                upstream_rpc_url: url.clone(),
                direction: Direction::Inbound,
                held_pool: pool.clone(),
                validation_provider: RootProvider::new_http(url.parse().unwrap()),
                expected_source_chain_id: 1,
                tx_gas_limit_cap: Arc::new(|| Ok(None)),
                composer_info: Arc::new(test_composer_info()),
            };
            let (_, _, raw) = signed_eip1559(1, U256::ZERO, 21000, 1);
            let raw = raw.to_string();
            let request = serde_json::json!({"id": 1});
            let work = intercept_send_raw(&context, &raw, &request);
            tokio::pin!(work);
            tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! { _ = entered.notified() => {}, _ = &mut work => panic!("admission should wait for the RPC") }
        }).await.unwrap();
            {
                let _guard =
                    tokio::time::timeout(Duration::from_millis(250), conductor.operations.lock())
                        .await
                        .expect("slow RPC held the sequencing lock");
                conductor
                    .write(
                        session,
                        eez_conductor::state::Change::Checkpoint { data: vec![1] },
                    )
                    .await
                    .unwrap();
            }
            if demote {
                conductor.pause();
            }
            release.notify_one();
            let response = tokio::time::timeout(Duration::from_secs(3), work)
                .await
                .unwrap()
                .unwrap();
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            if demote {
                assert!(
                    body["error"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("state changed during admission")
                );
                assert!(pool.is_empty());
            } else {
                assert!(body.get("error").is_none(), "{body}");
                assert_eq!(pool.len(), 1);
                assert_eq!(
                    conductor.state().checkpoint,
                    conductor.checkpoint_data().unwrap()
                );
            }
            server.stop().unwrap();
            server.stopped().await;
            for c in members {
                c.shutdown().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn ha_front_rejects_until_conductor_is_installed() {
        let pool = Arc::new(HeldPool::new());
        let context = Ctx {
            conductor: Some(Arc::new(std::sync::OnceLock::new())),
            ready: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            client: reqwest::Client::new(),
            upstream_rpc_url: "http://127.0.0.1:1".into(),
            direction: Direction::Inbound,
            held_pool: pool.clone(),
            validation_provider: RootProvider::new_http("http://127.0.0.1:1".parse().unwrap()),
            expected_source_chain_id: 1,
            tx_gas_limit_cap: Arc::new(|| Ok(None)),
            composer_info: Arc::new(test_composer_info()),
        };
        let (_, _, raw) = signed_eip1559(1, U256::ZERO, 21000, 1);
        let response =
            intercept_send_raw(&context, &raw.to_string(), &serde_json::json!({"id": 1}))
                .await
                .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let response: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            response["error"]["message"],
            "sequencer coordinator is initializing"
        );
        assert!(pool.is_empty());
    }

    fn test_signer() -> PrivateKeySigner {
        PrivateKeySigner::from_bytes(&B256::with_last_byte(1)).expect("valid signer")
    }

    fn signed_eip1559(
        chain_id: u64,
        value: U256,
        gas_limit: u64,
        max_fee_per_gas: u128,
    ) -> (PrivateKeySigner, TxEnvelope, Bytes) {
        let signer = test_signer();
        let mut tx = TxEip1559 {
            chain_id,
            nonce: 0,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas: 1,
            to: TxKind::Call(Address::ZERO),
            value,
            access_list: alloy_eips::eip2930::AccessList::default(),
            input: Bytes::default(),
        };
        let sig = signer.sign_transaction_sync(&mut tx).expect("tx signs");
        let envelope = TxEnvelope::from(tx.into_signed(sig));
        let raw = Bytes::from(envelope.encoded_2718());
        (signer, envelope, raw)
    }

    fn signed_legacy(
        chain_id: Option<u64>,
        gas_price: u128,
    ) -> (PrivateKeySigner, TxEnvelope, Bytes) {
        let signer = test_signer();
        let mut tx = TxLegacy {
            chain_id,
            nonce: 0,
            gas_price,
            gas_limit: 21_000,
            to: TxKind::Call(Address::ZERO),
            value: U256::ZERO,
            input: Bytes::default(),
        };
        let sig = signer.sign_transaction_sync(&mut tx).expect("tx signs");
        let envelope = TxEnvelope::from(tx.into_signed(sig));
        let raw = Bytes::from(envelope.encoded_2718());
        (signer, envelope, raw)
    }

    fn signed_blob(chain_id: u64) -> (PrivateKeySigner, TxEnvelope, Bytes) {
        let signer = test_signer();
        let mut tx = TxEip4844 {
            chain_id,
            nonce: 0,
            gas_limit: 21_000,
            max_fee_per_gas: 1,
            max_priority_fee_per_gas: 1,
            to: Address::ZERO,
            value: U256::ZERO,
            access_list: alloy_eips::eip2930::AccessList::default(),
            blob_versioned_hashes: vec![B256::with_last_byte(2)],
            max_fee_per_blob_gas: 1,
            input: Bytes::default(),
        };
        let sig = signer.sign_transaction_sync(&mut tx).expect("tx signs");
        let envelope = TxEnvelope::from(tx.into_signed(sig));
        let raw = Bytes::from(envelope.encoded_2718());
        (signer, envelope, raw)
    }

    fn rejection(admission: Admission) -> String {
        match admission {
            Admission::Rejected(msg) => msg,
            Admission::Held(hash) => panic!("expected rejection, got held tx {hash}"),
            Admission::Unknown { reason, .. } => panic!("expected rejection, got {reason}"),
        }
    }

    /// One admitted tx makes three lookups: code, balance, nonce. The mock
    /// answers in push order, not by method, so the order matters.
    fn push_admission_lookups(asserter: &Asserter, balance: u64, nonce: u64) {
        asserter.push_success(&Bytes::from_static(&[0x60, 0x00]));
        asserter.push_success(&U256::from(balance));
        asserter.push_success(&nonce);
    }

    #[tokio::test]
    async fn matching_source_chain_id_is_accepted() {
        let (_, envelope, raw) = signed_eip1559(31337, U256::ZERO, 21_000, 1);
        let pool = HeldPool::new();
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());
        push_admission_lookups(&asserter, 1_000_000, 0);

        let admission =
            gate_with_test_cap(&envelope, &raw, Direction::Inbound, &pool, 31337, &provider).await;

        assert!(matches!(admission, Admission::Held(_)));
        assert_eq!(pool.len(), 1);
    }

    #[tokio::test]
    async fn outbound_eip_7825_exact_cap_is_accepted() {
        // The EIP-7825 ceiling is inclusive.
        let (_, envelope, raw) = signed_eip1559(31337, U256::ZERO, EIP_7825_TX_GAS_LIMIT, 1);
        let pool = HeldPool::new();
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());
        push_admission_lookups(&asserter, EIP_7825_TX_GAS_LIMIT, 0);

        let admission = gate_with_test_cap(
            &envelope,
            &raw,
            Direction::Outbound,
            &pool,
            31337,
            &provider,
        )
        .await;

        assert!(matches!(admission, Admission::Held(_)));
        assert_eq!(pool.len(), 1);
    }

    #[tokio::test]
    async fn both_fronts_reject_eip_7825_one_over_cap_at_envelope_gate() {
        // No RPC responses: both directions must reject before source lookups.
        let (_, envelope, raw) = signed_eip1559(31337, U256::ZERO, EIP_7825_TX_GAS_LIMIT + 1, 1);
        for direction in [Direction::Inbound, Direction::Outbound] {
            let pool = HeldPool::new();
            let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

            let msg = rejection(
                gate_with_test_cap(&envelope, &raw, direction, &pool, 31337, &provider).await,
            );

            assert!(
                msg.contains("16777217") && msg.contains("16777216"),
                "{direction:?} rejection must name the declared gas limit and EIP-7825 cap: {msg}"
            );
            assert_eq!(
                pool.len(),
                0,
                "{direction:?} invalid transaction mutated HeldPool"
            );
        }
    }

    /// Retrying the exact same signed submission is idempotent at the ingress
    /// boundary. The caller receives the same canonical hash and the HeldPool
    /// contains one logical transaction.
    #[tokio::test]
    async fn submitting_the_same_raw_transaction_twice_holds_one_entry() {
        let (_, envelope, raw) = signed_eip1559(31337, U256::ZERO, 21_000, 1);
        let pool = HeldPool::new();
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());
        for _ in 0..2 {
            push_admission_lookups(&asserter, 1_000_000, 0);
        }

        let first =
            gate_with_test_cap(&envelope, &raw, Direction::Inbound, &pool, 31337, &provider).await;
        let duplicate =
            gate_with_test_cap(&envelope, &raw, Direction::Inbound, &pool, 31337, &provider).await;

        let (Admission::Held(first_hash), Admission::Held(duplicate_hash)) = (first, duplicate)
        else {
            panic!("both submissions must be acknowledged as held");
        };
        assert_eq!(first_hash, duplicate_hash);
        assert_eq!(
            pool.len(),
            1,
            "duplicate submission must not duplicate work"
        );
        assert_eq!(pool.pop_all()[0].hash, first_hash);
    }

    #[tokio::test]
    async fn wrong_source_chain_id_is_rejected_without_pool_mutation() {
        let (signer, envelope, raw) = signed_eip1559(1, U256::ZERO, 21_000, 1);
        let pool = HeldPool::new();
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let msg = rejection(
            gate_with_test_cap(&envelope, &raw, Direction::Outbound, &pool, 2, &provider).await,
        );

        assert!(msg.contains("wrong source-chain id 1"));
        assert_eq!(pool.len(), 0, "rejected tx from {signer:?} mutated pool");
    }

    #[tokio::test]
    async fn missing_source_chain_id_is_rejected() {
        let (signer, envelope, raw) = signed_legacy(None, 1);
        let pool = HeldPool::new();
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let msg = rejection(
            gate_with_test_cap(&envelope, &raw, Direction::Inbound, &pool, 31337, &provider).await,
        );

        assert!(msg.contains("missing source-chain id"));
        assert_eq!(pool.len(), 0, "rejected tx from {signer:?} mutated pool");
    }

    #[tokio::test]
    async fn blob_envelope_is_rejected() {
        let (signer, envelope, raw) = signed_blob(31337);
        let pool = HeldPool::new();
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let msg = rejection(
            gate_with_test_cap(&envelope, &raw, Direction::Inbound, &pool, 31337, &provider).await,
        );

        assert!(msg.contains("unsupported transaction type"));
        assert_eq!(pool.len(), 0, "rejected tx from {signer:?} mutated pool");
    }

    #[tokio::test]
    async fn legacy_gas_price_is_both_cap_and_tip_for_replacement() {
        let (_, original, original_raw) = signed_legacy(Some(31337), 100);
        let (_, underpriced, underpriced_raw) = signed_legacy(Some(31337), 105);
        let (_, replacement, replacement_raw) = signed_legacy(Some(31337), 110);
        let pool = HeldPool::new();
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());
        for _ in 0..3 {
            push_admission_lookups(&asserter, 10_000_000, 0);
        }

        assert!(matches!(
            gate_with_test_cap(
                &original,
                &original_raw,
                Direction::Inbound,
                &pool,
                31337,
                &provider
            )
            .await,
            Admission::Held(_)
        ));
        // 5% gas_price bump < 10% → rejected on both fee dimensions.
        let msg = rejection(
            gate_with_test_cap(
                &underpriced,
                &underpriced_raw,
                Direction::Inbound,
                &pool,
                31337,
                &provider,
            )
            .await,
        );
        assert!(msg.contains("replacement underpriced"), "{msg}");
        // 10% bump → replaces.
        assert!(matches!(
            gate_with_test_cap(
                &replacement,
                &replacement_raw,
                Direction::Inbound,
                &pool,
                31337,
                &provider,
            )
            .await,
            Admission::Held(_)
        ));
        assert_eq!(pool.len(), 1);
    }

    #[tokio::test]
    async fn eip7702_envelope_is_rejected() {
        let signer = test_signer();
        let mut tx = alloy_consensus::TxEip7702 {
            chain_id: 31337,
            nonce: 0,
            gas_limit: 21_000,
            max_fee_per_gas: 1,
            max_priority_fee_per_gas: 1,
            to: Address::ZERO,
            value: U256::ZERO,
            access_list: alloy_eips::eip2930::AccessList::default(),
            authorization_list: vec![],
            input: Bytes::default(),
        };
        let sig = signer.sign_transaction_sync(&mut tx).expect("tx signs");
        let envelope = TxEnvelope::from(tx.into_signed(sig));
        let raw = Bytes::from(envelope.encoded_2718());
        let pool = HeldPool::new();
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let msg = rejection(
            gate_with_test_cap(&envelope, &raw, Direction::Inbound, &pool, 31337, &provider).await,
        );

        assert!(msg.contains("unsupported transaction type"), "{msg}");
        assert_eq!(pool.len(), 0);
    }

    #[tokio::test]
    async fn upfront_cost_overflow_is_rejected() {
        let (signer, envelope, raw) = signed_eip1559(31337, U256::MAX, 1, 1);
        let pool = HeldPool::new();
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let msg = rejection(
            gate_with_test_cap(&envelope, &raw, Direction::Inbound, &pool, 31337, &provider).await,
        );

        assert!(msg.contains("upfront cost overflow"));
        assert_eq!(pool.len(), 0, "rejected tx from {signer:?} mutated pool");
    }

    #[test]
    fn batch_send_raw_is_not_forwardable() {
        let body = json!([
            {"jsonrpc": "2.0", "method": "eth_chainId", "params": [], "id": 1},
            {"jsonrpc": "2.0", "method": "eth_sendRawTransaction", "params": ["0xdead"], "id": 2}
        ]);
        assert!(batch_has_send_raw(&body));
        assert!(
            !all_forwarded_methods_are_eth(&body),
            "sendRaw batches must be rejected before forwarding"
        );
    }

    /// A longer submission method must not slip past the gate.
    #[test]
    fn submission_variants_are_recognised_not_just_the_exact_method() {
        assert!(is_submission_method("eth_sendRawTransaction"));
        assert!(is_submission_method("eth_sendRawTransactionConditional"));
        assert!(!is_submission_method("eth_getBalance"));
        assert!(!is_submission_method("eth_call"));
        // Batches carrying any variant are refused, not forwarded.
        assert!(batch_has_send_raw(&json!([
            {"jsonrpc": "2.0", "method": "eth_sendRawTransactionConditional", "params": [], "id": 1}
        ])));
    }

    #[test]
    fn only_eth_methods_are_forwardable() {
        assert!(all_forwarded_methods_are_eth(&json!({
            "jsonrpc": "2.0",
            "method": "eth_chainId",
            "params": [],
            "id": 1
        })));
        assert!(all_forwarded_methods_are_eth(&json!([
            {"jsonrpc": "2.0", "method": "eth_chainId", "params": [], "id": 1},
            {"jsonrpc": "2.0", "method": "eth_getBalance", "params": ["0x0000000000000000000000000000000000000000", "latest"], "id": 2}
        ])));
        assert!(!all_forwarded_methods_are_eth(&json!({
            "jsonrpc": "2.0",
            "method": "web3_clientVersion",
            "params": [],
            "id": 1
        })));
        assert!(!all_forwarded_methods_are_eth(&json!([
            {"jsonrpc": "2.0", "method": "eth_chainId", "params": [], "id": 1},
            {"jsonrpc": "2.0", "method": "admin_peers", "params": [], "id": 2}
        ])));
    }

    fn free_port() -> u16 {
        std::net::TcpListener::bind(("127.0.0.1", 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    async fn wait_for_front(port: u16) {
        for _ in 0..50 {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("cross-chain front did not bind to port {port}");
    }

    async fn send_raw(port: u16, raw: &Bytes, id: u64) -> Value {
        reqwest::Client::new()
            .post(format!("http://127.0.0.1:{port}"))
            .json(&serde_json::json!({
                "jsonrpc": "2.0",
                "method": "eth_sendRawTransaction",
                "params": [format!("{raw:#x}")],
                "id": id,
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    fn signed_transfer(
        signer: &PrivateKeySigner,
        nonce: u64,
        value: u64,
        max_fee_per_gas: u128,
    ) -> (TxEnvelope, Bytes) {
        let mut tx = TxEip1559 {
            chain_id: 1,
            nonce,
            gas_limit: 21_000,
            max_fee_per_gas,
            max_priority_fee_per_gas: max_fee_per_gas,
            to: TxKind::Call(Address::repeat_byte(0x42)),
            value: U256::from(value),
            access_list: AccessList::default(),
            input: Bytes::new(),
        };
        let sig = signer.sign_transaction_sync(&mut tx).unwrap();
        let envelope = TxEnvelope::from(tx.into_signed(sig));
        let raw = Bytes::from(envelope.encoded_2718());
        (envelope, raw)
    }

    #[tokio::test]
    async fn gate_handles_landed_but_not_derived_reservation() {
        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(1)).unwrap();
        let (first, first_raw) = signed_transfer(&signer, 0, 1, 1);
        let (same_nonce, same_nonce_raw) = signed_transfer(&signer, 0, 2, 2);
        let (next, next_raw) = signed_transfer(&signer, 1, 3, 1);
        let (gapped, gapped_raw) = signed_transfer(&signer, 2, 4, 1);
        let pool = HeldPool::new();
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());

        for _ in 0..2 {
            push_admission_lookups(&asserter, 1_000_000, 0);
        }
        push_admission_lookups(&asserter, 1_000_000, 1);
        push_admission_lookups(&asserter, 1_000_000, 1);

        assert!(matches!(
            gate_with_test_cap(&first, &first_raw, Direction::Inbound, &pool, 1, &provider,).await,
            Admission::Held(_)
        ));

        let drained = pool.pop_n(1);
        assert_eq!(drained.len(), 1);
        assert_eq!(pool.len(), 0);

        let rejected = gate_with_test_cap(
            &same_nonce,
            &same_nonce_raw,
            Direction::Inbound,
            &pool,
            1,
            &provider,
        )
        .await;
        let Admission::Rejected(message) = rejected else {
            panic!("same nonce should be rejected while first tx is in flight");
        };
        assert!(message.contains("invalid nonce 0"), "{message}");
        assert!(message.contains("next unreserved nonce 1"), "{message}");

        let rejected = gate_with_test_cap(
            &gapped,
            &gapped_raw,
            Direction::Inbound,
            &pool,
            1,
            &provider,
        )
        .await;
        let Admission::Rejected(message) = rejected else {
            panic!("nonce 2 must not be admitted while nonce 1 is unreserved");
        };
        assert!(message.contains("nonce 1"), "{message}");

        assert!(matches!(
            gate_with_test_cap(&next, &next_raw, Direction::Inbound, &pool, 1, &provider,).await,
            Admission::Held(_)
        ));
    }

    #[tokio::test]
    async fn gate_replaces_queued_nonce_and_preserves_higher_suffix() {
        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(1)).unwrap();
        let (original, original_raw) = signed_transfer(&signer, 0, 1, 100);
        let (suffix, suffix_raw) = signed_transfer(&signer, 1, 2, 100);
        let (replacement, replacement_raw) = signed_transfer(&signer, 0, 3, 110);
        let (underpriced, underpriced_raw) = signed_transfer(&signer, 0, 4, 109);
        let pool = HeldPool::new();
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());

        for _ in 0..4 {
            push_admission_lookups(&asserter, 10_000_000, 0);
        }

        let Admission::Held(original_hash) = gate_with_test_cap(
            &original,
            &original_raw,
            Direction::Inbound,
            &pool,
            1,
            &provider,
        )
        .await
        else {
            panic!("original transaction should be held");
        };
        // A 9% bump is below the required 10% replacement threshold.
        let Admission::Rejected(msg) = gate_with_test_cap(
            &underpriced,
            &underpriced_raw,
            Direction::Inbound,
            &pool,
            1,
            &provider,
        )
        .await
        else {
            panic!("underpriced replacement must be rejected");
        };
        assert!(msg.contains("replacement underpriced"), "{msg}");
        let Admission::Held(suffix_hash) = gate_with_test_cap(
            &suffix,
            &suffix_raw,
            Direction::Inbound,
            &pool,
            1,
            &provider,
        )
        .await
        else {
            panic!("suffix transaction should be held");
        };
        let Admission::Held(replacement_hash) = gate_with_test_cap(
            &replacement,
            &replacement_raw,
            Direction::Inbound,
            &pool,
            1,
            &provider,
        )
        .await
        else {
            panic!("replacement transaction should be held");
        };

        assert_ne!(original_hash, replacement_hash);
        let queued = pool.pop_all();
        assert_eq!(queued.len(), 2);
        assert_eq!(queued[0].hash, replacement_hash);
        assert_eq!(queued[0].nonce, 0);
        assert_eq!(queued[1].hash, suffix_hash);
        assert_eq!(queued[1].nonce, 1);
    }

    #[tokio::test]
    async fn mismatched_upstream_chain_id_aborts_front_startup() {
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());
        asserter.push_success(&2_u64);

        let err = validate_cross_chain_front(&provider, 1)
            .await
            .expect_err("front must refuse to start on a chain-id mismatch");

        let msg = err.to_string();
        assert!(msg.contains("chain id 2"), "{msg}");
        assert!(msg.contains("expected 1"), "{msg}");
    }

    #[tokio::test]
    async fn failed_upstream_chain_id_lookup_aborts_front_startup() {
        // Empty asserter queue → the startup lookup errors.
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let err = validate_cross_chain_front(&provider, 1)
            .await
            .expect_err("front must refuse to start when the chain id lookup fails");

        assert!(err.to_string().contains("chain id lookup failed"), "{err}");
    }

    #[tokio::test]
    async fn real_http_fronts_route_directions_and_preserve_replacement_suffix() {
        let inbound_signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(1)).unwrap();
        let outbound_signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(2)).unwrap();
        let (_, inbound_original) = signed_transfer(&inbound_signer, 0, 1, 1);
        let (_, inbound_suffix) = signed_transfer(&inbound_signer, 1, 2, 1);
        let (_, inbound_replacement) = signed_transfer(&inbound_signer, 0, 3, 2);
        let (_, outbound) = signed_transfer(&outbound_signer, 0, 4, 1);

        let pool = Arc::new(HeldPool::new());
        let inbound_port = free_port();
        let outbound_port = free_port();

        let inbound_asserter = Asserter::new();
        let inbound_provider =
            ProviderBuilder::default().connect_mocked_client(inbound_asserter.clone());
        for _ in 0..3 {
            push_admission_lookups(&inbound_asserter, 1_000_000, 0);
        }
        let outbound_asserter = Asserter::new();
        let outbound_provider =
            ProviderBuilder::default().connect_mocked_client(outbound_asserter.clone());
        push_admission_lookups(&outbound_asserter, 1_000_000, 0);

        let inbound_task = tokio::spawn(run_test_front(
            inbound_port,
            "http://127.0.0.1:1".into(),
            Direction::Inbound,
            Arc::clone(&pool),
            inbound_provider,
            1,
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ));
        let outbound_task = tokio::spawn(run_test_front(
            outbound_port,
            "http://127.0.0.1:1".into(),
            Direction::Outbound,
            Arc::clone(&pool),
            outbound_provider,
            1,
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ));
        wait_for_front(inbound_port).await;
        wait_for_front(outbound_port).await;

        let original = send_raw(inbound_port, &inbound_original, 1).await;
        let suffix = send_raw(inbound_port, &inbound_suffix, 2).await;
        let replacement = send_raw(inbound_port, &inbound_replacement, 3).await;
        let outbound_response = send_raw(outbound_port, &outbound, 4).await;
        for response in [&original, &suffix, &replacement, &outbound_response] {
            assert!(response.get("error").is_none(), "{response}");
            assert!(response.get("result").is_some(), "{response}");
        }

        let queued = pool.pop_all();
        assert_eq!(queued.len(), 3);
        assert_eq!(queued[0].hash.to_string(), replacement["result"]);
        assert_eq!(queued[0].direction, Direction::Inbound);
        assert_eq!(queued[0].nonce, 0);
        assert_eq!(queued[1].hash.to_string(), suffix["result"]);
        assert_eq!(queued[1].direction, Direction::Inbound);
        assert_eq!(queued[1].nonce, 1);
        assert_eq!(queued[2].hash.to_string(), outbound_response["result"]);
        assert_eq!(queued[2].direction, Direction::Outbound);
        assert_eq!(queued[2].nonce, 0);

        inbound_task.abort();
        outbound_task.abort();
    }

    /// The refusal is a wire contract: harnesses retry on that text.
    #[tokio::test]
    async fn front_refuses_submissions_until_ready_without_touching_the_pool() {
        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(3)).unwrap();
        let (_, tx) = signed_transfer(&signer, 0, 1, 1);

        let pool = Arc::new(HeldPool::new());
        let port = free_port();
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());
        push_admission_lookups(&asserter, 1_000_000, 0);

        let task = tokio::spawn(run_test_front(
            port,
            "http://127.0.0.1:1".into(),
            Direction::Inbound,
            Arc::clone(&pool),
            provider,
            1,
            Arc::clone(&ready),
        ));
        wait_for_front(port).await;

        let refused = send_raw(port, &tx, 1).await;
        assert_eq!(refused["error"]["code"], -32000, "{refused}");
        assert!(
            refused["error"]["message"].as_str().unwrap() == STARTING_UP_MSG,
            "harnesses match this text: {refused}"
        );
        assert_eq!(
            refused["id"], 1,
            "the caller's id must come back: {refused}"
        );
        assert!(pool.pop_all().is_empty(), "a refused tx must not be held");

        ready.store(true, std::sync::atomic::Ordering::Relaxed);
        let accepted = send_raw(port, &tx, 2).await;
        assert!(accepted.get("error").is_none(), "{accepted}");
        assert_eq!(pool.pop_all().len(), 1);

        task.abort();
    }

    /// Upstream RPC stub: records every request body, answers with `result`.
    async fn stub_upstream(result: &'static str) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorder = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let recorder = Arc::clone(&recorder);
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let recorder = Arc::clone(&recorder);
                        async move {
                            let body = req.into_body().collect().await.unwrap().to_bytes();
                            recorder
                                .lock()
                                .unwrap()
                                .push(String::from_utf8_lossy(&body).into_owned());
                            Ok::<_, hyper::Error>(json_response(
                                json!({"jsonrpc": "2.0", "result": result, "id": 1}).to_string(),
                            ))
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (format!("http://127.0.0.1:{port}"), seen)
    }

    fn signed_creation(signer: &PrivateKeySigner) -> Bytes {
        let mut tx = TxEip1559 {
            chain_id: 1,
            nonce: 0,
            gas_limit: 100_000,
            max_fee_per_gas: 1,
            max_priority_fee_per_gas: 1,
            to: TxKind::Create,
            value: U256::ZERO,
            access_list: AccessList::default(),
            input: Bytes::from_static(&[0x60, 0x00]),
        };
        let sig = signer.sign_transaction_sync(&mut tx).unwrap();
        Bytes::from(TxEnvelope::from(tx.into_signed(sig)).encoded_2718())
    }

    /// A deploy sent to a front must reach the source chain, not the held pool.
    #[tokio::test]
    async fn creation_is_forwarded_upstream_and_never_held() {
        const UPSTREAM_HASH: &str =
            "0x1111111111111111111111111111111111111111111111111111111111111111";

        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(7)).unwrap();
        let raw = signed_creation(&signer);
        let (upstream, seen) = stub_upstream(UPSTREAM_HASH).await;
        let pool = Arc::new(HeldPool::new());
        let port = free_port();
        // Empty asserter: the gate must not run a single lookup for a creation.
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let task = tokio::spawn(run_test_front(
            port,
            upstream,
            Direction::Outbound,
            Arc::clone(&pool),
            provider,
            1,
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ));
        wait_for_front(port).await;

        let response = send_raw(port, &raw, 9).await;
        assert_eq!(response["result"], UPSTREAM_HASH, "{response}");
        let bodies = seen.lock().unwrap().clone();
        assert_eq!(
            bodies.len(),
            1,
            "upstream must receive the creation exactly once: {bodies:?}"
        );
        assert!(
            bodies[0].contains("eth_sendRawTransaction"),
            "the raw creation must be relayed verbatim: {}",
            bodies[0]
        );
        assert!(pool.pop_all().is_empty(), "a creation must not be held");

        task.abort();
    }

    /// Bytes after a signed tx must reach the source chain's decoder, not the held pool.
    #[tokio::test]
    async fn trailing_bytes_are_forwarded_upstream_and_never_held() {
        const UPSTREAM_REPLY: &str = "upstream-decides";

        let (_, _, raw) = signed_eip1559(1, U256::ZERO, 21_000, 1);
        let mut padded = raw.to_vec();
        padded.push(0x00);
        let padded = Bytes::from(padded);
        let (upstream, seen) = stub_upstream(UPSTREAM_REPLY).await;
        let pool = Arc::new(HeldPool::new());
        let port = free_port();
        // Empty asserter: the gate must not run a single lookup for padded bytes.
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let task = tokio::spawn(run_test_front(
            port,
            upstream,
            Direction::Outbound,
            Arc::clone(&pool),
            provider,
            1,
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ));
        wait_for_front(port).await;

        let response = send_raw(port, &padded, 10).await;
        assert_eq!(response["result"], UPSTREAM_REPLY, "{response}");
        let bodies = seen.lock().unwrap().clone();
        assert_eq!(
            bodies.len(),
            1,
            "padded tx must be forwarded once: {bodies:?}"
        );
        assert!(
            bodies[0].contains(&alloy_primitives::hex::encode(&padded)),
            "the padded bytes must be relayed verbatim: {}",
            bodies[0]
        );
        assert!(pool.pop_all().is_empty(), "a padded tx must not be held");

        task.abort();
    }

    /// A target with no code has no proxy to route through, so it is rejected at
    /// the door with the remedy instead of a quiet compose-time evict.
    #[tokio::test]
    async fn codeless_target_is_rejected_with_the_remedy_and_pool_untouched() {
        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(8)).unwrap();
        let (_, raw) = signed_transfer(&signer, 0, 1, 1);
        let pool = Arc::new(HeldPool::new());
        let port = free_port();
        let asserter = Asserter::new();
        let provider = ProviderBuilder::default().connect_mocked_client(asserter.clone());
        // Empty code, then a good balance and nonce, so only the code check can
        // be what rejects this tx.
        asserter.push_success(&Bytes::new());
        asserter.push_success(&U256::from(1_000_000u64));
        asserter.push_success(&0_u64);

        let task = tokio::spawn(run_test_front(
            port,
            "http://127.0.0.1:1".into(),
            Direction::Inbound,
            Arc::clone(&pool),
            provider,
            1,
            Arc::new(std::sync::atomic::AtomicBool::new(true)),
        ));
        wait_for_front(port).await;

        let rejected = send_raw(port, &raw, 1).await;
        assert_eq!(rejected["error"]["code"], -32000, "{rejected}");
        let msg = rejected["error"]["message"].as_str().unwrap();
        assert!(msg.contains("has no code on the source chain"), "{msg}");
        assert!(msg.contains("createCrossChainProxy"), "{msg}");
        assert!(msg.contains("resubmit"), "{msg}");
        assert!(pool.pop_all().is_empty(), "a rejected tx must not be held");

        task.abort();
    }

    /// The protocol's network harness discovers the deployment through the L1
    /// front, so discovery is answered here, before the node is ready and
    /// without the upstream.
    #[tokio::test]
    async fn composer_info_is_answered_locally_before_ready() {
        let port = free_port();
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());
        let task = tokio::spawn(run_test_front(
            port,
            "http://127.0.0.1:1".into(),
            Direction::Inbound,
            Arc::new(HeldPool::new()),
            provider,
            1,
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        ));
        wait_for_front(port).await;

        let response: Value = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{port}"))
            .json(&serde_json::json!({
                "jsonrpc": "2.0",
                "method": "eez_composerInfo",
                "params": [],
                "id": 4,
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["id"], 4, "{response}");
        assert_eq!(response["result"], test_composer_info(), "{response}");

        task.abort();
    }

    /// `gate_and_hold` is public; a creation reaching it directly must not panic.
    #[tokio::test]
    async fn gate_refuses_a_creation_defensively() {
        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(7)).unwrap();
        let raw = signed_creation(&signer);
        let envelope = TxEnvelope::decode_2718(&mut raw.as_ref()).unwrap();
        let pool = HeldPool::new();
        let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

        let msg = rejection(
            gate_with_test_cap(&envelope, &raw, Direction::Outbound, &pool, 1, &provider).await,
        );

        assert!(msg.contains("creations are not cross-chain"), "{msg}");
        assert_eq!(pool.len(), 0);
    }
}
