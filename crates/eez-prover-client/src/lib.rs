//! `RemoteProver` — the composer-side streaming prover client.
//!
//! Committed blocks are prevalidated through resumable `prove.v1` sessions.
//! Finalization backfills any missing suffix, binds the exact settlement
//! calldata, verifies the returned attestation, and returns its 65-byte
//! signature.

#![cfg_attr(not(test), warn(unused_crate_dependencies))]

use std::sync::Arc;
use std::time::Duration;

use alloy_primitives::{Address, B256, Bytes, Signature};
use alloy_sol_types::SolCall;
use async_trait::async_trait;
use eez_control_rpc::v1::{
    Begin as StreamBegin, Block as StreamBlock, ClientFrame, Finalize as StreamFinalize,
    Ready as WireCursor, Resume as StreamResume, Rewind as StreamRewind, ServerFrame,
    SettlementInput as StreamSettlement, client_frame,
    prover_client::ProverClient as StreamingProverClient, resume, server_frame,
};
use eez_control_rpc::v1::{
    BlockWitness as WireBlockWitness, ExecutionWitness as WireWitness, prove_failure,
};
use eez_prover::{
    ActionableProverFailure, BlockWitness, Prover, ProverError, ProverResult, ProvingAnchor,
    ProvingContext, RetryableProverError,
};
use tokio::sync::{Mutex, watch};
use tonic::{Code, Status};
use tracing::{Level, event};

// Leave room for rejection diagnostics without allocating witness-sized replies.
const MAX_STREAMING_RESPONSE_BYTES: usize = 64 * 1024;

/// A [`Prover`] backed by the streaming service.
/// Cheap to clone (`Arc<Inner>`).
#[derive(Debug, Clone)]
pub struct RemoteProver {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    /// The `eez-proof-signer` endpoint, e.g. `http://127.0.0.1:50061`.
    url: String,
    /// The proof system's registered attester. The returned signature MUST
    /// recover to this over the returned `publicInputsHash`, or the proof is
    /// rejected (a wrong/malicious prover cannot forge an attestation).
    attester: Address,
    streaming: Mutex<StreamingState>,
    early_window: bool,
    // Counts queued/active proofs so best-effort prevalidation yields to all of them.
    proving: watch::Sender<usize>,
    exchange_timeout: Duration,
}

struct ProofPriority<'a>(&'a watch::Sender<usize>);

impl Drop for ProofPriority<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|count| *count -= 1);
    }
}

#[derive(Debug, Default)]
struct StreamingState {
    session: Option<StreamingSession>,
    // Retain the transport and its last acknowledged cursor until Finalize.
    // Taking it before an exchange makes cancellation drop the entire transport.
    connection: Option<(
        tokio::sync::mpsc::Sender<ClientFrame>,
        tonic::Streaming<ServerFrame>,
        ServerFrame,
    )>,
    next_request_id: u64,
    // Checkpoints from the last proof and subsequent acknowledged captures.
    proven: Vec<(u64, B256)>,
    // The signer may have accepted this block before capture lost its ACK.
    pending_capture: Option<(u64, B256)>,
}

#[derive(Debug)]
struct StreamingSession {
    // Transport binding only; the server owns the anchor and validated history.
    rollup_id: u64,
    id: Vec<u8>,
    epoch: u64,
}

impl RemoteProver {
    /// Build a remote prover pointing at `url`, verifying attestations against
    /// the registered `attester`.
    #[must_use]
    pub fn new(url: impl Into<String>, attester: Address) -> Self {
        Self::with_early_window(url, attester, true)
    }

    /// Choose whether this client offers work before Ready on known checkpoints.
    #[must_use]
    pub fn with_early_window(url: impl Into<String>, attester: Address, enabled: bool) -> Self {
        Self {
            inner: Arc::new(Inner {
                url: url.into(),
                attester,
                streaming: Mutex::default(),
                early_window: enabled,
                proving: watch::channel(0).0,
                // Bound a stalled transport even outside Composer's shorter proof budget.
                exchange_timeout: Duration::from_secs(5),
            }),
        }
    }

    /// The registered attester this prover verifies against.
    #[must_use]
    pub fn attester(&self) -> Address {
        self.inner.attester
    }
}

fn wire_block(block: &BlockWitness) -> WireBlockWitness {
    WireBlockWitness {
        number: block.number,
        hash: block.hash.to_vec(),
        parent_hash: block.parent_hash.to_vec(),
        rlp: block.rlp.to_vec(),
        witness: Some(WireWitness {
            state: block
                .witness
                .state
                .iter()
                .map(|bytes| bytes.to_vec())
                .collect(),
            codes: block
                .witness
                .codes
                .iter()
                .map(|bytes| bytes.to_vec())
                .collect(),
            keys: block
                .witness
                .keys
                .iter()
                .map(|bytes| bytes.to_vec())
                .collect(),
            headers: block
                .witness
                .headers
                .iter()
                .map(|bytes| bytes.to_vec())
                .collect(),
        }),
    }
}

#[derive(Clone, Copy)]
enum Upload<'a> {
    Ready(&'a [BlockWitness]),
    Preparing(&'a [eez_prover::PendingWitness]),
}

impl Upload<'_> {
    fn len(self) -> usize {
        match self {
            Self::Ready(b) => b.len(),
            Self::Preparing(b) => b.len(),
        }
    }

    fn suffix(self, skip: usize) -> Self {
        match self {
            Self::Ready(b) => Self::Ready(&b[skip..]),
            Self::Preparing(b) => Self::Preparing(&b[skip..]),
        }
    }

    fn get(self, index: usize) -> Option<eez_prover::WitnessBlock> {
        match self {
            Self::Ready(b) => b.get(index).map(BlockWitness::identity),
            Self::Preparing(b) => b.get(index).map(|p| p.block),
        }
    }

    fn iter(self) -> impl DoubleEndedIterator<Item = eez_prover::WitnessBlock> + ExactSizeIterator {
        (0..self.len()).map(move |i| self.get(i).expect("index is in range"))
    }

    async fn next_frame<'a>(
        self,
        requests: &'a tokio::sync::mpsc::Sender<ClientFrame>,
        index: usize,
        finalize: Option<&StreamFinalize>,
    ) -> ProverResult<
        Option<(
            tokio::sync::mpsc::Permit<'a, ClientFrame>,
            client_frame::Kind,
        )>,
    > {
        let Ok(permit) = requests.reserve().await else {
            return Ok(None);
        };
        let kind = if index == self.len() {
            client_frame::Kind::Finalize(finalize.expect("last frame is Finalize").clone())
        } else {
            let data = match self {
                Self::Ready(blocks) => wire_block(&blocks[index]),
                Self::Preparing(blocks) => wire_block(blocks[index].witness().await?.as_ref()),
            };
            client_frame::Kind::Block(StreamBlock { data: Some(data) })
        };
        Ok(Some((permit, kind)))
    }
}

impl StreamingState {
    // All hints are verified by the signer. Only a proof may replace a suffix.
    fn known_checkpoint(
        &self,
        anchor: ProvingAnchor,
        blocks: Upload<'_>,
        proving: bool,
    ) -> Option<(usize, u64, B256)> {
        if !proving {
            let &(height, hash) = self.proven.last()?;
            let block = blocks.get(0)?;
            return (height.checked_add(1) == Some(block.number) && hash == block.parent_hash)
                .then_some((0, height, hash));
        }
        blocks
            .iter()
            .enumerate()
            .rev()
            .map(|(i, b)| (i + 1, b.number, b.hash))
            .chain(std::iter::once((0, anchor.number, anchor.hash)))
            .find(|&(_, n, h)| {
                self.pending_capture == Some((n, h))
                    || self
                        .proven
                        .binary_search_by_key(&n, |&(height, _)| height)
                        .is_ok_and(|i| self.proven[i].1 == h)
            })
    }

    // An interrupted capture becomes a checkpoint hint only once its frame is sent.
    fn record_capture(
        &mut self,
        blocks: Upload<'_>,
        index: usize,
        finalize: Option<&StreamFinalize>,
    ) {
        if finalize.is_none()
            && let Some(block) = blocks.get(index)
        {
            self.pending_capture = Some((block.number, block.hash));
        }
    }

    async fn response(
        &mut self,
        responses: &mut tonic::Streaming<ServerFrame>,
        request_id: u64,
        range: (u64, u64),
    ) -> Result<ServerFrame, ProverError> {
        let session = self.session.as_ref().expect("ready session exists");
        let response = next_stream_response(
            responses,
            request_id,
            Some(&session.id),
            Some(session.epoch),
            range.0,
            range.1,
        )
        .await?;
        Ok(response)
    }
    fn next_id(&mut self) -> u64 {
        self.next_request_id = next_request_id(self.next_request_id);
        self.next_request_id
    }
}

fn next_request_id(id: u64) -> u64 {
    id.wrapping_add(1).max(1)
}

async fn next_stream_response(
    responses: &mut tonic::Streaming<ServerFrame>,
    request_id: u64,
    expected_session_id: Option<&[u8]>,
    expected_epoch: Option<u64>,
    from_block: u64,
    to_block: u64,
) -> Result<ServerFrame, ProverError> {
    let response = responses
        .message()
        .await
        .map_err(|status| map_rpc_status(from_block, to_block, status))?
        .ok_or_else(|| ProverError::Retryable {
            kind: RetryableProverError::Unavailable,
            message: "ProveStream ended before its response".into(),
        })?;
    if response.request_id != request_id {
        return Err(ProverError::Backend(format!(
            "ProveStream response {} crossed request {}",
            response.request_id, request_id,
        )));
    }
    // An unknown or stale session has no authorized binding to echo.
    let unbound_rejection = matches!(response.kind, Some(server_frame::Kind::Rejected(_)))
        && response.session_id.is_empty()
        && response.epoch == 0;
    if !unbound_rejection
        && expected_session_id.is_some_and(|expected| response.session_id != expected)
    {
        return Err(ProverError::Backend(
            "ProveStream response crossed Composer sessions".into(),
        ));
    }
    if !unbound_rejection && expected_epoch.is_some_and(|expected| response.epoch != expected) {
        return Err(ProverError::Backend(format!(
            "ProveStream response epoch {} crossed epoch {}",
            response.epoch,
            expected_epoch.expect("checked above"),
        )));
    }
    Ok(response)
}

fn rejection_error(response: &ServerFrame, from_block: u64, to_block: u64) -> Option<ProverError> {
    let server_frame::Kind::Rejected(rejected) = response.kind.as_ref()? else {
        return None;
    };
    let status = Status::with_details(
        Code::from_i32(rejected.code),
        rejected.message.clone(),
        rejected.details.clone().into(),
    );
    if status.code() == Code::NotFound {
        Some(ProverError::Retryable {
            kind: RetryableProverError::Aborted,
            message: format!(
                "ProveStream session {from_block}-{to_block} is no longer retained: {status}"
            ),
        })
    } else {
        Some(map_rpc_status(from_block, to_block, status))
    }
}

impl RemoteProver {
    fn verify_proof(
        &self,
        ctx: &ProvingContext,
        public_inputs_hash: Vec<u8>,
        signature: Vec<u8>,
        hashes: &[B256],
    ) -> ProverResult<Bytes> {
        let hash = verify_attestation(&signature, &public_inputs_hash, self.inner.attester)?;
        let expected = eez_protocol::public_inputs::public_inputs_hashes_with_blobs_and_context(
            &ctx.batch,
            ctx.verification_key.unwrap_or_else(|| self.vkey()),
            hashes,
            ctx.l1_context,
        )
        .map_err(|error| {
            ProverError::Backend(format!("cannot verify requested public inputs: {error}"))
        })?;
        if expected.len() != 1 || hash != expected[0] {
            return Err(ProverError::Backend(
                "prover proof does not bind the requested batch".into(),
            ));
        }
        event!(
            name: "eez.prover_client.attested",
            Level::INFO,
            event_name = "eez.prover_client.attested",
            from = ctx.from_block,
            to = ctx.to_block,
            %hash,
            "remote prover attested the window",
        );
        Ok(Bytes::from(signature))
    }

    /// Upload at transport speed while the peer resolves the opener. Encode one frame per permit.
    async fn open_stream(
        &self,
        state: &mut StreamingState,
        initial: client_frame::Kind,
        early: (Upload<'_>, Option<&StreamFinalize>),
        range: (u64, u64),
    ) -> Result<
        (
            tokio::sync::mpsc::Sender<ClientFrame>,
            tonic::Streaming<ServerFrame>,
            ServerFrame,
            usize,
        ),
        ProverError,
    > {
        use tokio_stream::StreamExt;
        let mut client = StreamingProverClient::connect(self.inner.url.clone())
            .await
            .map_err(|error| ProverError::Retryable {
                kind: RetryableProverError::Unavailable,
                message: format!("connect {}: {error}", self.inner.url),
            })?
            .max_encoding_message_size(eez_control_rpc::MAX_MESSAGE_BYTES)
            .max_decoding_message_size(MAX_STREAMING_RESPONSE_BYTES);
        let request_id = state.next_id();
        let expected_session = state.session.as_ref().map(|session| session.id.clone());
        let initial = ClientFrame {
            session_id: expected_session.clone().unwrap_or_default(),
            request_id,
            epoch: 0,
            kind: Some(initial),
        };
        let (requests, request_stream) = tokio::sync::mpsc::channel(1);
        let opening = async {
            let input = tokio_stream::once(initial)
                .chain(tokio_stream::wrappers::ReceiverStream::new(request_stream));
            let mut responses = client
                .prove_stream(input)
                .await
                .map_err(|status| map_rpc_status(range.0, range.1, status))?
                .into_inner();
            let ready = next_stream_response(
                &mut responses,
                request_id,
                expected_session.as_deref(),
                None,
                range.0,
                range.1,
            )
            .await?;
            Ok::<_, ProverError>((responses, ready))
        };
        let ((responses, ready), sent) =
            Self::send_before_ready(state, &requests, early, opening).await?;
        Ok((requests, responses, ready, sent))
    }

    async fn send_before_ready<T>(
        state: &mut StreamingState,
        requests: &tokio::sync::mpsc::Sender<ClientFrame>,
        early: (Upload<'_>, Option<&StreamFinalize>),
        opening: impl std::future::Future<Output = Result<T, ProverError>>,
    ) -> Result<(T, usize), ProverError> {
        tokio::pin!(opening);
        let (blocks, finalize) = early;
        let total = blocks.len() + usize::from(finalize.is_some());
        let mut sent = 0;
        let ready = loop {
            tokio::select! {
                biased;
                result = &mut opening => break result?,
                frame = blocks.next_frame(requests, sent, finalize), if sent < total => {
                    // A server can stop reading after rejecting the control. Preserve its response.
                    let Some((permit, kind)) = frame? else { break opening.await? };
                    state.record_capture(blocks, sent, finalize);
                    permit.send(ClientFrame {
                        request_id: state.next_id(),
                        kind: Some(kind),
                        ..Default::default()
                    });
                    sent += 1;
                }
            }
        };
        Ok((ready, sent))
    }

    async fn prove_window(
        &self,
        ctx: &ProvingContext,
        blocks: Upload<'_>,
        shared: Option<&eez_prover::PendingBlobHashes>,
    ) -> ProverResult<Bytes> {
        self.inner.proving.send_modify(|count| *count += 1);
        let _priority = ProofPriority(&self.inner.proving);
        let abi_calldata = eez_protocol::abi::postAndVerifyBatchCall {
            batch: ctx.batch.clone(),
        }
        .abi_encode();
        let settlement = StreamSettlement {
            abi_calldata,
            blobs: ctx.blobs.iter().map(|bytes| bytes.to_vec()).collect(),
            posting_context: ctx
                .l1_context
                .map(|context| eez_control_rpc::v1::L1PostingContext {
                    parent_hash: context.parent_hash.to_vec(),
                    target_timestamp: context.timestamp,
                    chain_id: 0,
                    parent_number: 0,
                }),
        };
        // Computing KZG commitments only needs the locally supplied blobs.
        let hashes = (shared.is_none() && !ctx.blobs.is_empty()).then(|| {
            let blobs = ctx.blobs.clone();
            tokio::task::spawn_blocking(move || eez_blob::versioned_hashes(&blobs))
        });
        match self
            .stream_exchange(
                ctx.rollup_id,
                ctx.anchor,
                blocks,
                Some((
                    ctx.from_block,
                    ctx.to_block,
                    settlement,
                    !ctx.batch.staticEntries.is_empty(),
                )),
            )
            .await
        {
            Ok(Some((hash, proof))) => {
                if let Some(mut ready) = shared.cloned() {
                    let hashes = ready.wait_for(Option::is_some).await.map_err(|_| {
                        ProverError::Backend("local blob commitment task stopped".into())
                    })?;
                    return self.verify_proof(
                        ctx,
                        hash,
                        proof,
                        hashes.as_deref().expect("commitments ready"),
                    );
                }
                let hashes = match hashes {
                    Some(task) => task
                        .await
                        .map_err(|e| ProverError::Backend(format!("blob hash worker: {e}")))?
                        .map_err(|e| ProverError::Backend(format!("request blobs: {e}")))?,
                    None => Vec::new(),
                };
                self.verify_proof(ctx, hash, proof, &hashes)
            }
            Ok(None) => Err(ProverError::Backend(
                "ProveStream Finalize returned no proof".into(),
            )),
            Err(error) => Err(error),
        }
    }

    async fn stream_exchange(
        &self,
        rollup_id: u64,
        anchor: ProvingAnchor,
        blocks: Upload<'_>,
        finalize: Option<(u64, u64, StreamSettlement, bool)>,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>, ProverError> {
        // One deadline covers lock acquisition, connect, both stream directions and EOF.
        // Dropping the exchange releases its lock; a later Resume recovers accepted work.
        tokio::time::timeout(self.inner.exchange_timeout, async {
        let mut state = self.inner.streaming.lock().await;
        if state
            .session
            .as_ref()
            .is_some_and(|session| session.rollup_id != rollup_id)
        {
            state.session = None;
            state.connection = None;
            state.proven.clear();
        }
        let range = finalize.as_ref().map_or_else(
            || {
                (
                    blocks.get(0).map_or(anchor.number, |block| block.number),
                    blocks.iter().next_back().map_or(anchor.number, |block| block.number),
                )
            },
            |(from, to, ..)| (*from, *to),
        );
        // A block hash identifies its transactions, not the reads in this settlement.
        let mut max_skip = blocks.len();
        let finalize = finalize
            .map(|(from_block, to_block, settlement, reads)| {
                let (index, terminal) = blocks
                    .iter()
                    .enumerate()
                    .find(|(_, block)| block.number == to_block)
                    .ok_or_else(|| {
                        ProverError::Backend("Finalize terminal block was not supplied".into())
                    })?;
                if reads {
                    max_skip = index;
                }
                Ok::<_, ProverError>(StreamFinalize {
                    from_block,
                    to_block,
                    terminal_hash: terminal.hash.to_vec(),
                    settlement: Some(settlement),
                })
            })
            .transpose()?;

        // An abandoned unproved prefix can fill the quota, or a rollback can need
        // pruned history; baseline servers can also reject subrange selection.
        // Rebuild once at the exact predecessor, preserving inputs and deadline.
        let mut retry_at_anchor = state.session.is_some()
            && finalize.as_ref().is_some_and(|f| anchor.number.checked_add(1) == Some(f.from_block));
        'attempt: loop {
        // Ready always confirms the authoritative prefix, including after a lost ACK.
        let (requests, mut responses, remaining, mut cursor, mut sent, mut last_reply) = loop {
            let creating = state.session.is_none();
            let mut expected_cursor = creating.then_some((anchor.number, anchor.hash));
            let mut early_skip = None;
            let checkpoint = if !self.inner.early_window || state.connection.is_some() {
                None
            } else if creating {
                Some((0, anchor.number, anchor.hash))
            } else {
                state.known_checkpoint(anchor, blocks, finalize.is_some())
            };
            // A new session or an authoritative proof can replace the entire prefix.
            if creating || finalize.is_some() {
                state.proven.clear();
                state.pending_capture = None;
            }
            let (requests, mut responses, response, mut sent) = if let Some((requests, responses, cursor)) = state.connection.take() {
                (requests, responses, cursor, 0)
            } else {
                let mut target = None;
                let mut early = (Upload::Ready(&[]), None);
                if let Some((skip, n, h)) = checkpoint.filter(|&(skip, n, h)| {
                    skip <= max_skip + 1
                        && blocks.get(skip).is_none_or(|b| n.checked_add(1) == Some(b.number) && b.parent_hash == h)
                }) {
                    if !creating {
                        let cursor = WireCursor { validated_through: n, validated_hash: h.to_vec() };
                        target = Some(if finalize.is_some() { resume::Target::Checkpoint(cursor) }
                            else { resume::Target::ExpectedTip(cursor) });
                        expected_cursor = Some((n, h));
                    }
                    early_skip = Some(skip);
                    early = (blocks.suffix(skip.min(max_skip)), finalize.as_ref());
                }
                let initial = if creating {
                    retry_at_anchor = false;
                    client_frame::Kind::Begin(StreamBegin {
                        rollup_id,
                        anchor_number: anchor.number,
                        anchor_hash: anchor.hash.to_vec(),
                        anchor_state_root: anchor.state_root.to_vec(),
                    })
                } else {
                    client_frame::Kind::Resume(StreamResume { target })
                };
                self.open_stream(&mut state, initial, early, range).await?
            };
            // Rediscover what survived pruning before deciding to backfill.
            if !creating && expected_cursor.is_some() && matches!(&response.kind, Some(server_frame::Kind::Rejected(r))
                if Code::from_i32(r.code) == Code::FailedPrecondition) {
                state.proven.clear();
                state.pending_capture = None;
                continue;
            }
            if !creating
                && matches!(&response.kind,
                    Some(server_frame::Kind::Rejected(rejected)) if matches!(Code::from_i32(rejected.code), Code::NotFound | Code::Unimplemented)
                )
            {
                state.session = None;
                state.proven.clear();
                state.pending_capture = None;
                continue; // The server evicted the session or restarted; begin at the supplied anchor.
            }
            if let Some(error) = rejection_error(&response, range.0, range.1) {
                return Err(error);
            }
            let mut cursor = response.clone();
            let Some(server_frame::Kind::Ready(ready)) = response.kind else {
                return Err(ProverError::Backend("ProveStream expected Ready".into()));
            };
            if response.session_id.len() != 32
                || response.epoch == 0
                || ready.validated_hash.len() != 32
            {
                return Err(ProverError::Backend(
                    "ProveStream returned an invalid Ready binding".into(),
                ));
            }
            if let Some((n, h)) = expected_cursor
                && (ready.validated_through != n || ready.validated_hash != h.as_slice()) {
                return Err(ProverError::Backend("Ready acknowledged another cursor".into()));
            }
            state.session = Some(StreamingSession {
                rollup_id,
                id: response.session_id,
                epoch: response.epoch,
            });

            let skip = early_skip.unwrap_or_else(|| blocks
                .iter()
                .position(|block| {
                    block.number == ready.validated_through
                        && block.hash.as_slice() == ready.validated_hash
                })
                .map_or(0, |index| index + 1));
            let remaining = blocks.suffix(skip.min(max_skip));
            // Refreshing the acknowledged terminal block is an idempotent
            // Block submission. Only a different fork needs a Rewind.
            if let Some(first) = remaining.get(0)
                && !(first.number == ready.validated_through && first.hash.as_slice() == ready.validated_hash)
                && (ready.validated_through.checked_add(1) != Some(first.number)
                    || ready.validated_hash != first.parent_hash.as_slice())
            {
                if finalize.is_none() && first.number <= ready.validated_through {
                    // Late captures must not rewind newer progress. Only prove()
                    // reconciles a replacement fork at an already checked height.
                    state.connection = Some((requests, responses, cursor));
                    return Ok(None);
                }
                if finalize.is_none()
                    && first.number > ready.validated_through.saturating_add(1)
                {
                    // Best-effort prevalidation can skip blocks while capture is busy.
                    // Keep the checked prefix; a complete prove() will backfill the gap.
                    event!(
                        name: "eez.prover_client.prevalidation_gap",
                        Level::DEBUG,
                        number = first.number,
                        validated_through = ready.validated_through,
                        "prevalidation skipped a gap; proof submission will backfill it",
                    );
                    state.connection = Some((requests, responses, cursor));
                    return Ok(None);
                }
                // Without a matching cursor, let the server resolve the requested
                // parent. Any resent blocks reuse the backend's validation cache.
                let request_id = state.next_id();
                let session = state.session.as_ref().expect("ready session exists");
                requests.send(ClientFrame {
                    request_id,
                    session_id: session.id.clone(),
                    epoch: session.epoch,
                    kind: Some(client_frame::Kind::Rewind(StreamRewind {
                        ancestor_hash: first.parent_hash.to_vec(),
                    })),
                }).await.map_err(|_| ProverError::Retryable {
                    kind: RetryableProverError::Unavailable,
                    message: "ProveStream closed while sending Rewind".into(),
                })?;
                let session_id = session.id.clone();
                let ready = next_stream_response(&mut responses, request_id, Some(&session_id), None, range.0, range.1);
                let early = if self.inner.early_window && finalize.is_some() {
                    (remaining, finalize.as_ref())
                } else { (Upload::Ready(&[]), None) };
                let (response, uploaded) = Self::send_before_ready(&mut state, &requests, early, ready).await?;
                sent = uploaded;
                if !creating
                    && matches!(&response.kind,
                        Some(server_frame::Kind::Rejected(rejected)) if matches!(Code::from_i32(rejected.code), Code::FailedPrecondition | Code::Unimplemented)
                    )
                {
                    state.session = None;
                    continue; // The requested parent is no longer retained; backfill a new session.
                }
                if let Some(error) = rejection_error(&response, range.0, range.1) {
                    return Err(error);
                }
                cursor = response.clone();
                let Some(server_frame::Kind::Ready(ready)) = response.kind else {
                    return Err(ProverError::Backend(
                        "ProveStream expected Ready after Rewind".into(),
                    ));
                };
                if response.epoch == 0
                    || ready.validated_through.checked_add(1) != Some(first.number)
                    || ready.validated_hash != first.parent_hash.as_slice()
                {
                    state.session = None;
                    return Err(ProverError::Backend(
                        "ProveStream Rewind acknowledged another parent".into(),
                    ));
                }
                state.session.as_mut().expect("ready session exists").epoch = response.epoch;
            }
            // Work IDs are consecutive on this stream. With early work, the opener is
            // their predecessor. Otherwise any cursor discovery/rewind has already completed.
            let last_reply = if sent == 0 { state.next_request_id } else { cursor.request_id };
            break (requests, responses, remaining, cursor, sent, last_reply);
        };

        // A permit bounds encoding to transport capacity. ACKs correlate in order,
        // so only the next reply ID and two counters are needed, regardless of batch length.
        let total = remaining.len() + usize::from(finalize.is_some());
        let mut received = 0;
        let mut proof = None;
        let mut write_closed = false;
        while received < total {
            tokio::select! {
                biased;
                response = state.response(&mut responses, next_request_id(last_reply), range), if received < sent => {
                    let response = response?;
                    last_reply = response.request_id;
                    let index = received;
                    received += 1;
                    if retry_at_anchor && !response.session_id.is_empty()
                        && matches!(&response.kind, Some(server_frame::Kind::Rejected(rejected))
                            if Code::from_i32(rejected.code) == Code::ResourceExhausted
                                || (index == remaining.len() && matches!(Code::from_i32(rejected.code),
                                    Code::OutOfRange | Code::Unimplemented))) {
                        state.session = None;
                        continue 'attempt;
                    }
                    if let Some(error) = rejection_error(&response, range.0, range.1) {
                        if response.session_id.is_empty()
                            || error.retryable_kind() == Some(RetryableProverError::Aborted) {
                            state.session = None;
                        }
                        return Err(error);
                    }
                    if let Some(block) = remaining.get(index) {
                        if !matches!(&response.kind, Some(server_frame::Kind::Validated(validated))
                            if validated.number == block.number && validated.hash == block.hash.as_slice()
                                && validated.post_state_root.len() == 32) {
                            return Err(ProverError::Backend("ProveStream Validated response identity mismatch".into()));
                        }
                        if finalize.is_none() {
                            state.pending_capture = None;
                            if self.inner.early_window {
                                // A fresh or rediscovered session may have a different prefix.
                                if state.proven.last().is_some_and(|&(n, h)|
                                    n.checked_add(1) != Some(block.number) || h != block.parent_hash) {
                                    state.proven.clear();
                                }
                                state.proven.push((block.number, block.hash));
                            }
                        }
                        cursor = ServerFrame { kind: Some(server_frame::Kind::Ready(eez_control_rpc::v1::Ready {
                            validated_through: block.number, validated_hash: block.hash.to_vec(),
                        })), ..response };
                    } else {
                        let Some(server_frame::Kind::Proof(result)) = response.kind else {
                            return Err(ProverError::Backend("ProveStream did not answer Finalize with Proof".into()));
                        };
                        proof = Some((result.public_inputs_hash, result.proof));
                    }
                }
                frame = remaining.next_frame(&requests, sent, finalize.as_ref()), if sent < total && !write_closed => {
                    if let Some((permit, kind)) = frame? {
                        state.record_capture(remaining, sent, finalize.as_ref());
                        let id = state.next_id();
                        let session = state.session.as_ref().expect("Ready established a session");
                        permit.send(ClientFrame { session_id: session.id.clone(), epoch: session.epoch, request_id: id, kind: Some(kind) });
                        sent += 1;
                    } else {
                        // Drain outstanding replies, including an actionable rejection.
                        write_closed = true;
                    }
                }
                else => return Err(ProverError::Retryable {
                    kind: RetryableProverError::Unavailable,
                    message: "ProveStream request stream closed".into(),
                }),
            }
        }
        if proof.is_none() {
            state.connection = Some((requests, responses, cursor));
            return Ok(None);
        }
        drop(requests);
        return match responses.message().await {
            Ok(None) => {
                if self.inner.early_window {
                    state.proven = std::iter::once((anchor.number, anchor.hash))
                        .chain(blocks.iter().map(|b| (b.number, b.hash))).collect();
                }
                Ok(proof)
            },
            Ok(Some(_)) => Err(ProverError::Backend(
                "ProveStream returned an unsolicited response".into(),
            )),
            Err(status) => Err(map_rpc_status(range.0, range.1, status)),
        };
        }
        }).await.map_err(|_| ProverError::Retryable {
            kind: RetryableProverError::DeadlineExceeded,
            message: "ProveStream exchange deadline exceeded".into(),
        })?
    }
}

#[async_trait]
impl Prover for RemoteProver {
    async fn prevalidate(
        &self,
        rollup_id: u64,
        anchor: ProvingAnchor,
        block: BlockWitness,
    ) -> ProverResult<()> {
        let mut proving = self.inner.proving.subscribe();
        let blocks = [block];
        // Yield the shared stream to proofs. Backend work may still finish;
        // prove() resumes accepted progress or backfills missing blocks.
        let result = tokio::select! {
            // Prefer proof priority when both branches are ready.
            biased;
            _ = proving.wait_for(|count| *count != 0) => {
                event!(
                    name: "eez.prover_client.prevalidation_yielded",
                    Level::DEBUG,
                    number = blocks[0].number,
                    "prevalidation yielded to a proof request; proof submission will recover or backfill progress",
                );
                // Skipping this optimization is success, not a validation acknowledgement.
                return Ok(());
            }
            result = self.stream_exchange(rollup_id, anchor, Upload::Ready(&blocks), None) => result,
        };
        match result {
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(ProverError::Backend(
                "ProveStream returned a proof without Finalize".into(),
            )),
            Err(error) => Err(error),
        }
    }

    async fn prove(&self, ctx: ProvingContext) -> ProverResult<Bytes> {
        self.prove_window(&ctx, Upload::Ready(&ctx.blocks), None)
            .await
    }

    async fn prove_preparing(
        &self,
        ctx: ProvingContext,
        preparation: eez_prover::WindowPreparation<'_>,
    ) -> ProverResult<Bytes> {
        let blocks = if preparation.witnesses.is_empty() {
            Upload::Ready(&ctx.blocks)
        } else {
            Upload::Preparing(preparation.witnesses)
        };
        self.prove_window(&ctx, blocks, preparation.blob_hashes)
            .await
    }

    fn vkey(&self) -> B256 {
        // Left-zero-pad the 20-byte attester into a B256 (the registry vkey).
        self.inner.attester.into_word()
    }
}

/// Preserve the Composer profile's closed retryable-status allowlist across
/// the transport-neutral [`Prover`] boundary. A status this side's transport
/// made up, which the prover did not send (a lost connection, an HTTP/2 reset
/// or GOAWAY with an error code, a cancelled request), carries the
/// transport's error as its source and is the prover unavailable whatever its
/// code. Every other non-OK status is a non-retryable backend rejection for
/// the unchanged request.
fn map_rpc_status(from_block: u64, to_block: u64, status: Status) -> ProverError {
    let kind = match status.code() {
        Code::Unavailable => Some(RetryableProverError::Unavailable),
        Code::DeadlineExceeded => Some(RetryableProverError::DeadlineExceeded),
        Code::Aborted => Some(RetryableProverError::Aborted),
        _ => None,
    };
    let message = format!("Prove {from_block}-{to_block}: {status}");
    match kind {
        Some(kind) => ProverError::Retryable { kind, message },
        None if std::error::Error::source(&status).is_some() => ProverError::Retryable {
            kind: RetryableProverError::Unavailable,
            message: format!(
                "Prove {from_block}-{to_block}: no answer from the prover: the transport failed: {status}"
            ),
        },
        None if status.code() == Code::FailedPrecondition => {
            match decode_actionable_failure(status.details()) {
                Some(failure) => ProverError::Actionable { failure, message },
                None => ProverError::Backend(message),
            }
        }
        None => ProverError::Backend(message),
    }
}

/// Decode only the exact candidate identities the Composer can act on.
/// Empty, malformed, or wrong-length details remain non-actionable.
fn decode_actionable_failure(details: &[u8]) -> Option<ActionableProverFailure> {
    if details.is_empty() {
        return None;
    }
    let failure = eez_control_rpc::decode_prove_failure(details)
        .ok()?
        .actionable_failure?;
    match failure {
        prove_failure::ActionableFailure::Outbound(outbound) => {
            Some(ActionableProverFailure::Outbound {
                transaction_index: outbound.transaction_index.try_into().ok()?,
                transaction_hash: exact_hash(&outbound.transaction_hash)?,
            })
        }
        prove_failure::ActionableFailure::Inbound(inbound) => {
            Some(ActionableProverFailure::Inbound {
                entry_index: inbound.entry_index.try_into().ok()?,
                entry_hash: exact_hash(&inbound.entry_hash)?,
            })
        }
        prove_failure::ActionableFailure::InboundRead(read) => {
            Some(ActionableProverFailure::InboundRead {
                static_entry_index: read.static_entry_index.try_into().ok()?,
                static_entry_hash: exact_hash(&read.static_entry_hash)?,
            })
        }
    }
}

fn exact_hash(bytes: &[u8]) -> Option<B256> {
    (bytes.len() == B256::len_bytes()).then(|| B256::from_slice(bytes))
}

/// Verify a prover attestation: the 65-byte signature must recover to `attester`
/// over the 32-byte `public_inputs_hash`. Returns the bound hash on success.
///
/// # Errors
///
/// [`ProverError::Backend`] on a wrong-length signature or hash, a malformed
/// signature, or a signer that isn't the registered attester.
fn verify_attestation(
    signature: &[u8],
    public_inputs_hash: &[u8],
    attester: Address,
) -> ProverResult<B256> {
    if signature.len() != 65 {
        return Err(ProverError::Backend(format!(
            "attestation is {} bytes, expected 65 (r||s||v)",
            signature.len()
        )));
    }
    if public_inputs_hash.len() != 32 {
        return Err(ProverError::Backend(format!(
            "publicInputsHash is {} bytes, expected 32",
            public_inputs_hash.len()
        )));
    }
    let hash = B256::from_slice(public_inputs_hash);
    if !matches!(signature[64], 27 | 28) {
        return Err(ProverError::Backend(
            "attestation v must be 27 or 28".into(),
        ));
    }
    let sig = Signature::try_from(signature)
        .map_err(|e| ProverError::Backend(format!("malformed attestation signature: {e}")))?;
    if sig.normalize_s().is_some() {
        return Err(ProverError::Backend(
            "attestation s must be canonical".into(),
        ));
    }
    let recovered = sig
        .recover_address_from_prehash(&hash)
        .map_err(|e| ProverError::Backend(format!("attestation recover failed: {e}")))?;
    if recovered != attester {
        return Err(ProverError::Backend(format!(
            "attestation signer {recovered} != registered attester {attester}"
        )));
    }
    Ok(hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::address;
    use alloy_signer::SignerSync;
    use alloy_signer_local::PrivateKeySigner;
    use eez_control_rpc::v1::{InboundFailure, InboundReadFailure, OutboundFailure, ProveFailure};
    use eez_control_rpc::v1::{
        Proof as StreamProof, Ready, Validated as StreamValidated,
        prover_server::{Prover as StreamingProverService, ProverServer as StreamingProverServer},
    };
    use std::pin::Pin;
    use std::str::FromStr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_stream::Stream;
    use tonic::{Request, Response, Streaming, transport::Server};

    /// Answers every stream with a status of its code.
    #[derive(Debug, Clone, Copy)]
    struct StatusProver(Code);

    #[derive(Clone)]
    struct RejectedStream {
        message_bytes: usize,
        details_bytes: usize,
    }

    #[tonic::async_trait]
    impl StreamingProverService for RejectedStream {
        type ProveStreamStream = Pin<Box<dyn Stream<Item = Result<ServerFrame, Status>> + Send>>;

        async fn prove_stream(
            &self,
            request: Request<Streaming<ClientFrame>>,
        ) -> Result<Response<Self::ProveStreamStream>, Status> {
            let frame = request
                .into_inner()
                .message()
                .await?
                .ok_or_else(|| Status::invalid_argument("missing Begin"))?;
            let response = ServerFrame {
                request_id: frame.request_id,
                kind: Some(server_frame::Kind::Rejected(
                    eez_control_rpc::v1::Rejected {
                        code: Code::InvalidArgument as i32,
                        message: "m".repeat(self.message_bytes),
                        details: vec![0x5a; self.details_bytes],
                        ..Default::default()
                    },
                )),
                ..Default::default()
            };
            Ok(Response::new(Box::pin(tokio_stream::iter([Ok(response)]))))
        }
    }

    async fn receive_rejection(
        message_bytes: usize,
        details_bytes: usize,
    ) -> Result<ServerFrame, ProverError> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(StreamingProverServer::new(RejectedStream {
                    message_bytes,
                    details_bytes,
                }))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let prover = RemoteProver::new(format!("http://{addr}"), Address::ZERO);
        let anchor = test_anchor();
        let result = prover
            .open_stream(
                &mut StreamingState::default(),
                client_frame::Kind::Begin(StreamBegin {
                    rollup_id: 1,
                    anchor_number: anchor.number,
                    anchor_hash: anchor.hash.to_vec(),
                    anchor_state_root: anchor.state_root.to_vec(),
                }),
                (Upload::Ready(&[]), None),
                (11, 11),
            )
            .await
            .map(|(_, _, response, _)| response);
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
        result
    }

    #[tokio::test]
    async fn streaming_reply_limit_allows_large_rejection_diagnostics() {
        let size = 32 * 1024 - 64;
        let response = receive_rejection(size, size).await.unwrap();
        let Some(server_frame::Kind::Rejected(rejected)) = response.kind else {
            panic!("expected the original rejection");
        };
        assert_eq!(rejected.message, "m".repeat(size));
        assert_eq!(rejected.details, vec![0x5a; size]);
    }

    #[tokio::test]
    async fn streaming_reply_limit_rejects_oversized_messages_and_details() {
        for (message_bytes, details_bytes) in [(64 * 1024, 0), (0, 64 * 1024)] {
            let error = receive_rejection(message_bytes, details_bytes)
                .await
                .unwrap_err();
            assert!(matches!(error, ProverError::Backend(_)), "{error:?}");
            assert!(
                error.to_string().contains("message length too large"),
                "the transport must reject the frame before decoding: {error}",
            );
        }
    }

    #[derive(Clone)]
    struct StalledStream {
        phase: usize,
        reached: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl StreamingProverService for StalledStream {
        type ProveStreamStream = Pin<Box<dyn Stream<Item = Result<ServerFrame, Status>> + Send>>;

        async fn prove_stream(
            &self,
            request: Request<Streaming<ClientFrame>>,
        ) -> Result<Response<Self::ProveStreamStream>, Status> {
            let phase = self.phase;
            let reached = Arc::clone(&self.reached);
            let mut input = request.into_inner();
            let (sender, receiver) = tokio::sync::mpsc::channel(4);
            tokio::spawn(async move {
                while let Ok(Some(frame)) = input.message().await {
                    let kind = match frame.kind {
                        Some(client_frame::Kind::Begin(begin)) if phase != 1 => {
                            server_frame::Kind::Ready(Ready {
                                validated_through: begin.anchor_number,
                                validated_hash: begin.anchor_hash,
                            })
                        }
                        Some(client_frame::Kind::Block(block)) if phase != 2 => {
                            let block = block.data.unwrap();
                            server_frame::Kind::Validated(StreamValidated {
                                number: block.number,
                                hash: block.hash,
                                post_state_root: vec![0; 32],
                                reused: false,
                            })
                        }
                        Some(client_frame::Kind::Finalize(_)) if phase == 3 => {
                            server_frame::Kind::Proof(StreamProof::default())
                        }
                        _ => {
                            reached.store(phase, Ordering::SeqCst);
                            sender.closed().await;
                            return;
                        }
                    };
                    if sender
                        .send(Ok(ServerFrame {
                            session_id: vec![0x77; 32],
                            epoch: 1,
                            request_id: frame.request_id,
                            kind: Some(kind),
                        }))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                // Also exercise a peer that acknowledges everything but never sends EOF.
                reached.store(3, Ordering::SeqCst);
                sender.closed().await;
            });
            Ok(Response::new(Box::pin(
                tokio_stream::wrappers::ReceiverStream::new(receiver),
            )))
        }
    }

    #[tokio::test]
    async fn exchange_deadline_covers_ready_block_eof_and_lock_waits() {
        for phase in 1..=3 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let reached = Arc::new(AtomicUsize::new(0));
            let service = StalledStream {
                phase,
                reached: Arc::clone(&reached),
            };
            let server = tokio::spawn(async move {
                Server::builder()
                    .add_service(StreamingProverServer::new(service))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            let mut prover = RemoteProver::new(format!("http://{addr}"), Address::ZERO);
            Arc::get_mut(&mut prover.inner).unwrap().exchange_timeout = Duration::from_millis(150);
            let input = test_block(11, test_anchor().hash, 0x22);
            let error = prover
                .stream_exchange(
                    1,
                    test_anchor(),
                    Upload::Ready(std::slice::from_ref(&input)),
                    Some((11, 11, StreamSettlement::default(), false)),
                )
                .await
                .unwrap_err();
            assert_eq!(
                error.retryable_kind(),
                Some(RetryableProverError::DeadlineExceeded),
                "phase {phase}"
            );
            assert_eq!(
                reached.load(Ordering::SeqCst),
                phase,
                "peer reached the intended stall"
            );
            let guard = prover
                .inner
                .streaming
                .try_lock()
                .expect("timeout releases the session lock");
            let error = prover
                .prevalidate(1, test_anchor(), input)
                .await
                .unwrap_err();
            assert_eq!(
                error.retryable_kind(),
                Some(RetryableProverError::DeadlineExceeded)
            );
            drop(guard);
            server.abort();
            let _ = server.await;
        }
    }

    #[derive(Clone)]
    struct StreamingStub {
        signer: PrivateKeySigner,
        hash: B256,
        blocks: Arc<AtomicUsize>,
        cursor: Arc<Mutex<(u64, B256)>>,
        cross_wire_block_response: bool,
        baseline_only: bool,
        begins: Arc<AtomicUsize>,
        stall_first_block: Option<(Arc<tokio::sync::Notify>, bool)>,
    }

    #[tonic::async_trait]
    impl StreamingProverService for StreamingStub {
        type ProveStreamStream =
            Pin<Box<dyn Stream<Item = Result<ServerFrame, Status>> + Send + 'static>>;

        async fn prove_stream(
            &self,
            request: Request<Streaming<ClientFrame>>,
        ) -> Result<Response<Self::ProveStreamStream>, Status> {
            let mut input = request.into_inner();
            let (sender, receiver) = tokio::sync::mpsc::channel(4);
            let this = self.clone();
            tokio::spawn(async move {
                let mut anchor_number = None;
                let mut attached = false;
                let mut early_work = false;
                while let Ok(Some(frame)) = input.message().await {
                    let request_id = frame.request_id;
                    let kind = match frame.kind {
                        Some(client_frame::Kind::Begin(begin)) => {
                            anchor_number = Some(begin.anchor_number);
                            this.begins.fetch_add(1, Ordering::SeqCst);
                            *this.cursor.lock().await =
                                (begin.anchor_number, B256::from_slice(&begin.anchor_hash));
                            let cursor = *this.cursor.lock().await;
                            server_frame::Kind::Ready(Ready {
                                validated_through: cursor.0,
                                validated_hash: cursor.1.to_vec(),
                            })
                        }
                        Some(client_frame::Kind::Resume(_)) if !this.baseline_only => {
                            if this.begins.load(Ordering::SeqCst) == 0 {
                                server_frame::Kind::Rejected(eez_control_rpc::v1::Rejected {
                                    code: Code::NotFound as i32,
                                    ..Default::default()
                                })
                            } else {
                                let cursor = *this.cursor.lock().await;
                                server_frame::Kind::Ready(Ready {
                                    validated_through: cursor.0,
                                    validated_hash: cursor.1.to_vec(),
                                })
                            }
                        }
                        Some(client_frame::Kind::Block(block))
                            if attached
                                && block.data.as_ref().is_some_and(|b| b.rlp.is_empty()) =>
                        {
                            this.blocks.fetch_add(1, Ordering::SeqCst);
                            server_frame::Kind::Rejected(eez_control_rpc::v1::Rejected {
                                code: i32::from(Code::InvalidArgument),
                                message: "missing block RLP".into(),
                                ..Default::default()
                            })
                        }
                        Some(client_frame::Kind::Block(block))
                            if attached && (!frame.session_id.is_empty() || early_work) =>
                        {
                            let block = block.data.unwrap();
                            let first = this.blocks.fetch_add(1, Ordering::SeqCst) == 0;
                            let hash = B256::from_slice(&block.hash);
                            *this.cursor.lock().await = (block.number, hash);
                            if first && let Some((reached, _)) = &this.stall_first_block {
                                reached.notify_one();
                                sender.closed().await; // Accepted, but its ACK never reaches the client.
                                return;
                            }
                            server_frame::Kind::Validated(StreamValidated {
                                number: block.number,
                                hash: block.hash,
                                post_state_root: vec![0x99; 32],
                                reused: false,
                            })
                        }
                        Some(client_frame::Kind::Finalize(finalize))
                            if attached
                                && (!frame.session_id.is_empty() || early_work)
                                && (!this.baseline_only
                                    || anchor_number.and_then(|n| n.checked_add(1))
                                        == Some(finalize.from_block)) =>
                        {
                            server_frame::Kind::Proof(StreamProof {
                                public_inputs_hash: this.hash.to_vec(),
                                proof: sign_65(&this.signer, this.hash),
                            })
                        }
                        _ => server_frame::Kind::Rejected(eez_control_rpc::v1::Rejected {
                            code: i32::from(Code::Unimplemented),
                            message: "baseline only".into(),
                            ..Default::default()
                        }),
                    };
                    if matches!(kind, server_frame::Kind::Rejected(_))
                        || !frame.session_id.is_empty()
                    {
                        early_work = false;
                    }
                    if matches!(kind, server_frame::Kind::Ready(_)) {
                        attached = true;
                        early_work = true;
                        if matches!(this.stall_first_block, Some((_, true)))
                            && this.blocks.load(Ordering::SeqCst) == 0
                        {
                            continue; // The server accepted Begin but the client never sees its binding.
                        }
                    }
                    if sender
                        .send(Ok(ServerFrame {
                            session_id: if this.cross_wire_block_response
                                && matches!(&kind, server_frame::Kind::Validated(_))
                            {
                                vec![0x88; 32]
                            } else if attached {
                                vec![0x77; 32]
                            } else {
                                Vec::new()
                            },
                            request_id,
                            epoch: u64::from(attached),
                            kind: Some(kind),
                        }))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
            Ok(Response::new(Box::pin(
                tokio_stream::wrappers::ReceiverStream::new(receiver),
            )))
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PipelineCase {
        WaitForReady,
        ReplacedCapture,
        AcceptedCapture,
        MissingCapture,
    }

    #[derive(Clone)]
    struct PipeliningStub {
        case: PipelineCase,
        reject_block: Option<u64>,
        capture_received: Arc<tokio::sync::Notify>,
        signer: PrivateKeySigner,
        hash: B256,
    }

    #[tonic::async_trait]
    impl StreamingProverService for PipeliningStub {
        type ProveStreamStream =
            Pin<Box<dyn Stream<Item = Result<ServerFrame, Status>> + Send + 'static>>;

        async fn prove_stream(
            &self,
            request: Request<Streaming<ClientFrame>>,
        ) -> Result<Response<Self::ProveStreamStream>, Status> {
            let mut input = request.into_inner();
            let (sender, receiver) = tokio::sync::mpsc::channel(4);
            let this = self.clone();
            tokio::spawn(async move {
                let Some(begin) = input.message().await.ok().flatten() else {
                    return;
                };
                use PipelineCase::*;
                let session_id = vec![0x71; 32];
                let reply = |id, epoch, kind| {
                    Ok(ServerFrame {
                        session_id: session_id.clone(),
                        epoch,
                        request_id: id,
                        kind: Some(kind),
                    })
                };
                let validated = |number, hash| {
                    server_frame::Kind::Validated(StreamValidated {
                        number,
                        hash,
                        post_state_root: vec![0x99; 32],
                        reused: false,
                    })
                };
                let (tip, epoch, early) = match begin.kind {
                    Some(client_frame::Kind::Begin(b)) => (
                        Ready {
                            validated_through: b.anchor_number,
                            validated_hash: b.anchor_hash,
                        },
                        1,
                        this.case != WaitForReady,
                    ),
                    Some(client_frame::Kind::Resume(StreamResume {
                        target: Some(resume::Target::ExpectedTip(tip)),
                    })) => {
                        assert_eq!(tip.validated_through, 34);
                        sender
                            .send(reply(begin.request_id, 2, server_frame::Kind::Ready(tip)))
                            .await
                            .unwrap();
                        for number in 35..=37 {
                            let frame = input.message().await.unwrap().unwrap();
                            let Some(client_frame::Kind::Block(block)) = frame.kind else {
                                panic!("expected capture");
                            };
                            let block = block.data.unwrap();
                            assert_eq!(block.number, number);
                            if number == 37 {
                                this.capture_received.notify_one();
                                sender.closed().await;
                                break;
                            }
                            sender
                                .send(reply(frame.request_id, 2, validated(number, block.hash)))
                                .await
                                .unwrap();
                        }
                        return;
                    }
                    Some(client_frame::Kind::Resume(StreamResume {
                        target: Some(resume::Target::Checkpoint(tip)),
                    })) => {
                        let expected = if this.case == ReplacedCapture { 36 } else { 37 };
                        assert_eq!(tip.validated_through, expected, "reuse matching captures");
                        assert_eq!(tip.validated_hash, vec![expected as u8; 32]);
                        if this.case == MissingCapture {
                            sender
                                .send(Ok(ServerFrame {
                                    request_id: begin.request_id,
                                    kind: Some(server_frame::Kind::Rejected(
                                        eez_control_rpc::v1::Rejected {
                                            code: Code::FailedPrecondition as i32,
                                            ..Default::default()
                                        },
                                    )),
                                    ..Default::default()
                                }))
                                .await
                                .unwrap();
                            return;
                        }
                        (tip, 3, true)
                    }
                    Some(client_frame::Kind::Resume(StreamResume { target: None })) => {
                        assert!(this.case == MissingCapture);
                        (
                            Ready {
                                validated_through: 36,
                                validated_hash: vec![36; 32],
                            },
                            3,
                            false,
                        )
                    }
                    _ => panic!("unexpected opener"),
                };
                let number = tip.validated_through;
                let ready = ServerFrame {
                    session_id: session_id.clone(),
                    request_id: begin.request_id,
                    epoch,
                    kind: Some(server_frame::Kind::Ready(tip)),
                };
                if !early && sender.send(Ok(ready.clone())).await.is_err() {
                    return;
                }
                // Withhold every validation response until the entire upload arrives.
                let mut blocks = Vec::new();
                let finalize = loop {
                    let Ok(Ok(Some(frame))) =
                        tokio::time::timeout(Duration::from_secs(1), input.message()).await
                    else {
                        let _ = sender
                            .send(Err(Status::deadline_exceeded(
                                "upload waited for a response",
                            )))
                            .await;
                        return;
                    };
                    if early {
                        assert!(frame.session_id.is_empty() && frame.epoch == 0);
                    } else {
                        assert_eq!((&frame.session_id, frame.epoch), (&session_id, epoch));
                    }
                    match frame.kind {
                        Some(client_frame::Kind::Block(b)) => {
                            blocks.push((frame.request_id, b.data.unwrap()))
                        }
                        Some(client_frame::Kind::Finalize(_)) => break frame.request_id,
                        other => panic!("unexpected upload frame {other:?}"),
                    }
                };
                if early && sender.send(Ok(ready)).await.is_err() {
                    return;
                }
                let terminal = if number == 10 { 34 } else { 58 };
                assert_eq!(blocks.len() as u64, terminal - number);
                for (index, (request_id, block)) in blocks.into_iter().enumerate() {
                    assert_eq!(block.number, number + 1 + index as u64);
                    let kind = if Some(block.number) == this.reject_block {
                        server_frame::Kind::Rejected(eez_control_rpc::v1::Rejected {
                            code: Code::InvalidArgument as i32,
                            message: format!("invalid witness for block {}", block.number),
                            ..Default::default()
                        })
                    } else {
                        validated(block.number, block.hash)
                    };
                    if sender
                        .send(Ok(ServerFrame {
                            session_id: session_id.clone(),
                            request_id,
                            epoch,
                            kind: Some(kind),
                        }))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                let _ = sender
                    .send(Ok(ServerFrame {
                        session_id,
                        request_id: finalize,
                        epoch,
                        kind: Some(server_frame::Kind::Proof(StreamProof {
                            public_inputs_hash: this.hash.to_vec(),
                            proof: sign_65(&this.signer, this.hash),
                        })),
                    }))
                    .await;
            });
            Ok(Response::new(Box::pin(
                tokio_stream::wrappers::ReceiverStream::new(receiver),
            )))
        }
    }

    #[tonic::async_trait]
    impl StreamingProverService for StatusProver {
        type ProveStreamStream = Pin<Box<dyn Stream<Item = Result<ServerFrame, Status>> + Send>>;
        async fn prove_stream(
            &self,
            _request: Request<Streaming<ClientFrame>>,
        ) -> Result<Response<Self::ProveStreamStream>, Status> {
            Err(Status::new(self.0, "test prover failed"))
        }
    }

    fn serve_stub(
        listener: tokio::net::TcpListener,
        signer: PrivateKeySigner,
        hash: B256,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            Server::builder()
                .add_service(StreamingProverServer::new(StreamingStub {
                    signer,
                    hash,
                    blocks: Arc::new(AtomicUsize::new(0)),
                    cursor: Arc::new(Mutex::new((0, B256::ZERO))),
                    cross_wire_block_response: false,
                    baseline_only: false,
                    begins: Arc::new(AtomicUsize::new(0)),
                    stall_first_block: None,
                }))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        })
    }

    async fn spawn_stub(signer: PrivateKeySigner, hash: B256) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        serve_stub(listener, signer, hash);
        format!("http://{addr}")
    }

    async fn spawn_status_stub(code: Code) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            Server::builder()
                .add_service(StreamingProverServer::new(StatusProver(code)))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        format!("http://{addr}")
    }

    async fn spawn_streaming_stub(stub: StreamingStub) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            Server::builder()
                .add_service(StreamingProverServer::new(stub))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        format!("http://{addr}")
    }

    fn test_anchor() -> ProvingAnchor {
        ProvingAnchor {
            number: 10,
            hash: B256::repeat_byte(0x11),
            state_root: B256::repeat_byte(0x55),
        }
    }

    fn test_block(number: u64, parent_hash: B256, hash: u8) -> BlockWitness {
        BlockWitness {
            number,
            parent_hash,
            hash: B256::repeat_byte(hash),
            rlp: Bytes::from_static(&[0xc0]),
            witness: Default::default(),
        }
    }

    fn test_key() -> PrivateKeySigner {
        PrivateKeySigner::from_str(
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
        )
        .unwrap()
    }

    fn test_batch() -> eez_protocol::EvmBatch {
        eez_protocol::EvmBatch {
            proofSystems: vec![Address::repeat_byte(0xaa)],
            rollupIdsWithProofSystems: vec![eez_protocol::abi::RollupIdWithProofSystemsSol {
                rollupId: 1,
                proofSystemIndexes: vec![0],
            }],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn proof_binds_the_attestation_to_the_requested_batch() {
        for wrong_batch in [false, true] {
            let key = test_key();
            let attester = key.address();
            let ctx = test_context();
            let hash = if wrong_batch {
                B256::repeat_byte(0x7c)
            } else {
                eez_protocol::public_inputs::public_inputs_hashes(&ctx.batch, attester.into_word())
                    .unwrap()[0]
            };
            let prover = RemoteProver::new(spawn_stub(key, hash).await, attester);
            let result = prover.prove(ctx).await;
            if wrong_batch {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("does not bind the requested batch")
                );
            } else {
                assert_eq!(result.unwrap().len(), 65);
            }
        }
    }

    #[tokio::test]
    async fn registered_opaque_keys_bind_proofs_to_the_requested_batch() {
        for live in [false, true] {
            for wrong_key in [false, true] {
                let key = test_key();
                let attester = key.address();
                let registered = B256::repeat_byte(0x44);
                let mut ctx = ProvingContext {
                    rollup_id: 1,
                    from_block: 11,
                    to_block: 11,
                    anchor: test_anchor(),
                    verification_key: Some(registered),
                    batch: test_batch(),
                    blocks: vec![test_block(11, test_anchor().hash, 0x22)],
                    ..Default::default()
                };
                if live {
                    ctx.batch.blockNumber = u64::MAX;
                    ctx.l1_context = Some(eez_protocol::l1_context::LiveSettlementContext {
                        parent_hash: B256::repeat_byte(0x99),
                        timestamp: 42,
                    });
                }
                let response_key = if wrong_key {
                    attester.into_word()
                } else {
                    registered
                };
                let hash = eez_protocol::public_inputs::public_inputs_hashes_with_context(
                    &ctx.batch,
                    response_key,
                    ctx.l1_context,
                )
                .unwrap()[0];
                let url = spawn_streaming_stub(StreamingStub {
                    signer: key,
                    hash,
                    blocks: Arc::default(),
                    cursor: Arc::new(Mutex::new((0, B256::ZERO))),
                    cross_wire_block_response: false,
                    baseline_only: false,
                    begins: Arc::default(),
                    stall_first_block: None,
                })
                .await;
                let prover = RemoteProver::new(url, attester);
                let result = prover.prove(ctx).await;
                if wrong_key {
                    assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains("does not bind the requested batch")
                    );
                } else {
                    assert_eq!(result.unwrap().len(), 65);
                }
            }
        }
    }

    fn test_context() -> ProvingContext {
        ProvingContext {
            rollup_id: 1,
            from_block: 11,
            to_block: 11,
            anchor: test_anchor(),
            blocks: vec![test_block(11, test_anchor().hash, 0x22)],
            batch: test_batch(),
            l1_context: None,
            blobs: Vec::new(),
            verification_key: None,
        }
    }

    /// An attestation signed by a DIFFERENT key does not recover to the registered
    /// attester → fail-closed (a wrong/malicious prover cannot forge one).
    #[tokio::test]
    async fn attestation_from_wrong_signer_fails_closed() {
        let key = test_key();
        let hash = B256::repeat_byte(0x7c);
        let url = spawn_stub(key, hash).await;

        let wrong_attester = address!("0x00000000000000000000000000000000000000ff");
        let prover = RemoteProver::new(url, wrong_attester);
        let err = prover
            .prove(test_context())
            .await
            .expect_err("attestation not recovering to the registered attester must be refused");
        assert!(
            matches!(err, ProverError::Backend(_)),
            "wrong-signer attestation must fail closed, got {err:?}"
        );
    }

    #[tokio::test]
    async fn connection_failure_is_retryable_unavailable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let prover = RemoteProver::new(format!("http://{addr}"), Address::ZERO);

        let error = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            prover.prove(test_context()),
        )
        .await
        .expect("connection failure should be prompt")
        .unwrap_err();

        assert_eq!(
            error.retryable_kind(),
            Some(RetryableProverError::Unavailable)
        );
    }

    /// A status the prover sends keeps its code's meaning: UNAVAILABLE is
    /// retryable, UNKNOWN a rejection.
    #[tokio::test]
    async fn a_status_the_prover_sends_maps_by_its_code() {
        for (code, retryable) in [
            (Code::Unavailable, Some(RetryableProverError::Unavailable)),
            (Code::Unknown, None),
        ] {
            let prover = RemoteProver::new(spawn_status_stub(code).await, Address::ZERO);

            let error = prover.prove(test_context()).await.unwrap_err();

            assert_eq!(error.retryable_kind(), retryable, "{error}");
            assert_eq!(
                matches!(error, ProverError::Backend(_)),
                retryable.is_none(),
                "{error}"
            );
        }
    }

    /// The prover's connection is lost while it proves, as when its process
    /// is killed: the status this side's transport makes for it, whatever its
    /// code, is the prover unavailable.
    #[tokio::test]
    async fn a_connection_lost_during_a_proof_is_the_prover_unavailable() {
        use tokio_stream::StreamExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Phase 4: Ready and Validated, then Finalize is never answered.
        let reached = Arc::new(AtomicUsize::new(0));
        let service = StalledStream {
            phase: 4,
            reached: Arc::clone(&reached),
        };
        let sockets = Arc::new(std::sync::Mutex::new(Vec::new()));
        let accepted = Arc::clone(&sockets);
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener).map(
            move |stream| -> std::io::Result<tokio::net::TcpStream> {
                let stream = stream?.into_std()?;
                accepted.lock().unwrap().push(stream.try_clone()?);
                tokio::net::TcpStream::from_std(stream)
            },
        );
        let server = tokio::spawn(
            Server::builder()
                .add_service(StreamingProverServer::new(service))
                .serve_with_incoming(incoming),
        );
        let prover = RemoteProver::new(format!("http://{addr}"), Address::ZERO);
        let proof = tokio::spawn(async move { prover.prove(test_context()).await });
        while reached.load(Ordering::SeqCst) != 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        for socket in sockets.lock().unwrap().iter() {
            socket.shutdown(std::net::Shutdown::Both).unwrap();
        }

        let error = proof.await.unwrap().unwrap_err();
        assert_eq!(
            error.retryable_kind(),
            Some(RetryableProverError::Unavailable),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("no answer from the prover: the transport failed"),
            "{error}"
        );
        server.abort();
    }

    /// `RemoteProver` must not retain a dead transport. Each proof call
    /// reconnects to the configured endpoint, so the same client recovers when
    /// the signer process is replaced on the same address.
    #[tokio::test]
    async fn remote_prover_reconnects_after_server_restart() {
        let key = test_key();
        let attester = key.address();
        let ctx = ProvingContext {
            batch: test_batch(),
            ..test_context()
        };
        let hash =
            eez_protocol::public_inputs::public_inputs_hashes(&ctx.batch, attester.into_word())
                .unwrap()[0];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let first_server = serve_stub(listener, key.clone(), hash);
        let prover = RemoteProver::new(format!("http://{addr}"), attester);

        prover
            .prove(ctx.clone())
            .await
            .expect("first signer instance must attest");

        first_server.abort();
        let _ = first_server.await;
        let replacement_listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let replacement_server = serve_stub(replacement_listener, key, hash);

        prover
            .prove(ctx)
            .await
            .expect("client must reconnect to the replacement signer");
        replacement_server.abort();
    }

    #[tokio::test]
    async fn read_proofs_refresh_the_prevalidated_terminal_witness() {
        for early in [false, true] {
            let key = test_key();
            let attester = key.address();
            let mut ctx = test_context();
            ctx.batch.staticEntries.push(Default::default());
            let blocks = Arc::new(AtomicUsize::new(0));
            let url = spawn_streaming_stub(StreamingStub {
                signer: key,
                hash: eez_protocol::public_inputs::public_inputs_hashes(
                    &ctx.batch,
                    attester.into_word(),
                )
                .unwrap()[0],
                blocks: Arc::clone(&blocks),
                cursor: Arc::new(Mutex::new((0, B256::ZERO))),
                cross_wire_block_response: false,
                baseline_only: false,
                begins: Arc::default(),
                stall_first_block: None,
            })
            .await;
            let prover = RemoteProver::with_early_window(url, attester, early);
            prover
                .prevalidate(1, ctx.anchor, ctx.blocks[0].clone())
                .await
                .unwrap();
            ctx.blocks[0].witness.codes.push(vec![1].into());
            prover.prove(ctx.clone()).await.unwrap();
            assert_eq!(blocks.load(Ordering::SeqCst), 2);
            // Resume after Finalize, including the early checkpoint upload.
            ctx.blocks[0].witness.codes.push(vec![2].into());
            prover.prove(ctx).await.unwrap();
            assert_eq!(blocks.load(Ordering::SeqCst), 3);
        }
    }

    #[tokio::test]
    async fn finalized_session_is_resumed_and_validated_blocks_are_not_resent() {
        let key = test_key();
        let attester = key.address();
        let signed_hash =
            eez_protocol::public_inputs::public_inputs_hashes(&test_batch(), attester.into_word())
                .unwrap()[0];
        let block_count = Arc::new(AtomicUsize::new(0));
        let anchor = test_anchor();
        let block_11 = test_block(11, anchor.hash, 0x22);
        let block_12 = test_block(12, block_11.hash, 0x23);
        let url = spawn_streaming_stub(StreamingStub {
            signer: key,
            hash: signed_hash,
            blocks: Arc::clone(&block_count),
            cursor: Arc::new(Mutex::new((0, B256::ZERO))),
            cross_wire_block_response: false,
            baseline_only: false,
            begins: Arc::default(),
            stall_first_block: None,
        })
        .await;
        let prover = RemoteProver::new(url, attester);

        prover
            .prevalidate(1, anchor, block_11.clone())
            .await
            .unwrap();
        let proof = prover
            .prove(ProvingContext {
                rollup_id: 1,
                from_block: 11,
                to_block: 11,
                anchor,
                batch: test_batch(),
                blocks: vec![block_11.clone()],
                l1_context: None,
                blobs: Vec::new(),
                verification_key: None,
            })
            .await
            .unwrap();

        assert_eq!(proof.len(), 65);
        assert_eq!(block_count.load(Ordering::SeqCst), 1);

        // Witness capture can race Finalize. Re-observing the exact block that
        // Finalize already backfilled is idempotent rather than a false gap.
        prover
            .prevalidate(1, anchor, block_11.clone())
            .await
            .unwrap();
        prover
            .prevalidate(1, anchor, block_12.clone())
            .await
            .unwrap();
        let proof = prover
            .prove(ProvingContext {
                rollup_id: 1,
                from_block: 11,
                to_block: 12,
                anchor,
                batch: test_batch(),
                blocks: vec![block_11, block_12],
                l1_context: None,
                blobs: Vec::new(),
                verification_key: None,
            })
            .await
            .unwrap();

        assert_eq!(proof.len(), 65);
        assert_eq!(block_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn proof_interrupts_stalled_prevalidation_and_recovers_accepted_progress() {
        for (baseline_only, lose_ready) in [(false, false), (true, false), (false, true)] {
            let key = test_key();
            let attester = key.address();
            let hash = eez_protocol::public_inputs::public_inputs_hashes(
                &test_batch(),
                attester.into_word(),
            )
            .unwrap()[0];
            let reached = Arc::new(tokio::sync::Notify::new());
            let begins = Arc::new(AtomicUsize::new(0));
            let blocks = Arc::new(AtomicUsize::new(0));
            let endpoint = spawn_streaming_stub(StreamingStub {
                signer: key,
                hash,
                blocks: Arc::clone(&blocks),
                cursor: Arc::new(Mutex::new((0, B256::ZERO))),
                cross_wire_block_response: false,
                baseline_only,
                begins: Arc::clone(&begins),
                stall_first_block: Some((Arc::clone(&reached), lose_ready)),
            })
            .await;
            let prover = RemoteProver::with_early_window(endpoint, attester, lose_ready);
            let anchor = test_anchor();
            let block = test_block(11, anchor.hash, 0x22);
            let prevalidation = tokio::spawn({
                let prover = prover.clone();
                let block = block.clone();
                async move { prover.prevalidate(1, anchor, block).await }
            });
            tokio::time::timeout(Duration::from_secs(1), reached.notified())
                .await
                .unwrap();
            let proof = tokio::time::timeout(
                Duration::from_secs(1),
                prover.prove(ProvingContext {
                    rollup_id: 1,
                    from_block: 11,
                    to_block: 11,
                    anchor,
                    blocks: vec![block],
                    batch: test_batch(),
                    l1_context: None,
                    blobs: Vec::new(),
                    verification_key: None,
                }),
            )
            .await
            .expect("proof must not wait for the stalled prevalidation's five-second timeout")
            .unwrap();
            assert_eq!(proof.len(), 65);
            prevalidation.await.unwrap().unwrap();
            assert_eq!(*prover.inner.proving.borrow(), 0);
            // Only a client that received Ready can resume the accepted block.
            let attempts = if baseline_only || lose_ready { 2 } else { 1 };
            assert_eq!(begins.load(Ordering::SeqCst), attempts);
            assert_eq!(blocks.load(Ordering::SeqCst), attempts);
        }
    }

    #[tokio::test]
    async fn queued_proof_suppresses_prevalidation_and_cancellation_releases_priority() {
        let prover = RemoteProver::new("http://127.0.0.1:1", Address::ZERO);
        let mut priority = prover.inner.proving.subscribe();
        let lock = prover.inner.streaming.lock().await;
        let request = tokio::spawn({
            let prover = prover.clone();
            async move {
                prover
                    .prove(ProvingContext {
                        anchor: test_anchor(),
                        ..Default::default()
                    })
                    .await
            }
        });
        tokio::time::timeout(
            Duration::from_secs(1),
            priority.wait_for(|count| *count == 1),
        )
        .await
        .unwrap()
        .unwrap();
        tokio::time::timeout(
            Duration::from_secs(1),
            prover.prevalidate(1, test_anchor(), test_block(11, test_anchor().hash, 0x22)),
        )
        .await
        .unwrap()
        .unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        drop(lock);
        // Once the proof is cancelled, prevalidation must try the endpoint again,
        // not silently return success because priority was left permanently set.
        let error = prover
            .prevalidate(1, test_anchor(), test_block(11, test_anchor().hash, 0x22))
            .await
            .unwrap_err();
        assert_eq!(
            error.retryable_kind(),
            Some(RetryableProverError::Unavailable)
        );
    }

    #[tokio::test]
    async fn skipped_prevalidation_preserves_progress_for_proof_backfill() {
        let key = test_key();
        let attester = key.address();
        let hash =
            eez_protocol::public_inputs::public_inputs_hashes(&test_batch(), attester.into_word())
                .unwrap()[0];
        let begins = Arc::new(AtomicUsize::new(0));
        let blocks = Arc::new(AtomicUsize::new(0));
        let cursor = Arc::new(Mutex::new((0, B256::ZERO)));
        let endpoint = spawn_streaming_stub(StreamingStub {
            signer: key,
            hash,
            blocks: Arc::clone(&blocks),
            cursor: Arc::clone(&cursor),
            begins: Arc::clone(&begins),
            stall_first_block: None,
            baseline_only: false,
            cross_wire_block_response: false,
        })
        .await;
        let prover = RemoteProver::new(endpoint, attester);
        let anchor = test_anchor();
        let first = test_block(11, anchor.hash, 0x22);
        let second = test_block(12, first.hash, 0x23);
        let third = test_block(13, second.hash, 0x24);
        prover.prevalidate(1, anchor, first.clone()).await.unwrap();

        // Busy witness capture skipped block 12; block 13 must not discard 11.
        prover.prevalidate(1, anchor, third.clone()).await.unwrap();
        assert_eq!(begins.load(Ordering::SeqCst), 1);
        assert_eq!(blocks.load(Ordering::SeqCst), 1);
        assert_eq!(*cursor.lock().await, (11, first.hash));

        let proof = prover
            .prove(ProvingContext {
                rollup_id: 1,
                from_block: 11,
                to_block: 13,
                anchor,
                blocks: vec![first.clone(), second, third.clone()],
                batch: test_batch(),
                l1_context: None,
                blobs: Vec::new(),
                verification_key: None,
            })
            .await
            .unwrap();
        assert_eq!(proof.len(), 65);
        assert_eq!(begins.load(Ordering::SeqCst), 1);
        assert_eq!(
            blocks.load(Ordering::SeqCst),
            3,
            "only 12 and 13 need backfill"
        );
        assert_eq!(*cursor.lock().await, (13, third.hash));
        // Capture can finish an older block after prove() has advanced the session.
        prover.prevalidate(1, anchor, first).await.unwrap();
        assert_eq!(*cursor.lock().await, (13, third.hash));
    }

    #[tokio::test]
    async fn baseline_keeps_one_stream_and_rejects_a_valid_signature_for_another_batch() {
        for wrong_batch in [false, true] {
            let key = test_key();
            let attester = key.address();
            let hash = if wrong_batch {
                B256::repeat_byte(0x7c)
            } else {
                eez_protocol::public_inputs::public_inputs_hashes(
                    &test_batch(),
                    attester.into_word(),
                )
                .unwrap()[0]
            };
            let begins = Arc::new(AtomicUsize::new(0));
            let blocks = Arc::new(AtomicUsize::new(0));
            let endpoint = spawn_streaming_stub(StreamingStub {
                signer: key,
                hash,
                cursor: Arc::new(Mutex::new((0, B256::ZERO))),
                blocks: Arc::clone(&blocks),
                begins: Arc::clone(&begins),
                baseline_only: true,
                cross_wire_block_response: false,
                stall_first_block: None,
            })
            .await;
            let prover = RemoteProver::new(endpoint, attester);
            let anchor = test_anchor();
            let first = test_block(11, anchor.hash, 0x22);
            let second = test_block(12, first.hash, 0x23);
            prover.prevalidate(1, anchor, first.clone()).await.unwrap();
            prover.prevalidate(1, anchor, second.clone()).await.unwrap();
            let proof = prover
                .prove(ProvingContext {
                    rollup_id: 1,
                    from_block: 11,
                    to_block: 12,
                    anchor,
                    blocks: vec![first, second],
                    batch: test_batch(),
                    l1_context: None,
                    blobs: Vec::new(),
                    verification_key: None,
                })
                .await;
            assert_eq!(begins.load(Ordering::SeqCst), 1);
            assert_eq!(blocks.load(Ordering::SeqCst), 2);
            if wrong_batch {
                assert!(
                    proof
                        .unwrap_err()
                        .to_string()
                        .contains("does not bind the requested batch")
                );
            } else {
                assert_eq!(proof.unwrap().len(), 65);
            }
        }
    }

    #[tokio::test]
    async fn optional_operations_fall_back_to_the_same_baseline_work() {
        for operation in ["resume", "rewind", "subrange"] {
            let key = test_key();
            let attester = key.address();
            let hash = eez_protocol::public_inputs::public_inputs_hashes(
                &test_batch(),
                attester.into_word(),
            )
            .unwrap()[0];
            let begins = Arc::new(AtomicUsize::new(0));
            let count = Arc::new(AtomicUsize::new(0));
            let endpoint = spawn_streaming_stub(StreamingStub {
                signer: key,
                hash,
                cursor: Arc::new(Mutex::new((0, B256::ZERO))),
                blocks: Arc::clone(&count),
                begins: Arc::clone(&begins),
                baseline_only: true,
                cross_wire_block_response: false,
                stall_first_block: None,
            })
            .await;
            let prover = RemoteProver::new(endpoint, attester);
            let anchor = test_anchor();
            let first = test_block(11, anchor.hash, 0x22);
            let second = test_block(12, first.hash, 0x23);
            prover.prevalidate(1, anchor, first.clone()).await.unwrap();
            prover.prevalidate(1, anchor, second.clone()).await.unwrap();
            match operation {
                "rewind" => {
                    prover
                        .prove(ProvingContext {
                            rollup_id: 1,
                            from_block: 11,
                            to_block: 11,
                            anchor,
                            blocks: vec![test_block(11, anchor.hash, 0x99)],
                            batch: test_batch(),
                            l1_context: None,
                            blobs: Vec::new(),
                            verification_key: None,
                        })
                        .await
                        .unwrap();
                }
                _ => {
                    let subrange = operation == "subrange";
                    if !subrange {
                        prover.inner.streaming.lock().await.connection = None;
                    }
                    let proof = prover
                        .prove(ProvingContext {
                            rollup_id: 1,
                            from_block: if subrange { 12 } else { 11 },
                            to_block: 12,
                            anchor: if subrange {
                                ProvingAnchor {
                                    number: 11,
                                    hash: first.hash,
                                    state_root: B256::repeat_byte(0x99),
                                }
                            } else {
                                anchor
                            },
                            blocks: if subrange {
                                vec![second]
                            } else {
                                vec![first, second]
                            },
                            batch: test_batch(),
                            l1_context: None,
                            blobs: Vec::new(),
                            verification_key: None,
                        })
                        .await
                        .unwrap();
                    assert_eq!(proof.len(), 65, "{operation}");
                }
            }
            assert_eq!(begins.load(Ordering::SeqCst), 2, "{operation}");
            assert_eq!(
                count.load(Ordering::SeqCst),
                if operation == "resume" { 4 } else { 3 },
                "{operation}"
            );
        }
    }

    #[tokio::test]
    async fn pending_witnesses_stream_and_do_not_mask_an_earlier_rejection() {
        for reject in [false, true] {
            let key = test_key();
            let attester = key.address();
            let mut ctx = test_context();
            let mut first = ctx.blocks.pop().unwrap();
            if reject {
                first.rlp = Bytes::new();
            }
            let second = test_block(12, first.hash, 0x23);
            ctx.to_block = second.number;
            let count = Arc::new(AtomicUsize::new(0));
            let endpoint = spawn_streaming_stub(StreamingStub {
                signer: key,
                hash: eez_protocol::public_inputs::public_inputs_hashes(
                    &ctx.batch,
                    attester.into_word(),
                )
                .unwrap()[0],
                cursor: Arc::new(Mutex::new((0, B256::ZERO))),
                blocks: Arc::clone(&count),
                begins: Arc::new(AtomicUsize::new(0)),
                baseline_only: false,
                cross_wire_block_response: false,
                stall_first_block: None,
            })
            .await;
            let prover = RemoteProver::new(endpoint, attester);
            let (one, first_slot) = eez_prover::PendingWitness::channel(first.identity());
            let (two, second_slot) = eez_prover::PendingWitness::channel(second.identity());
            one.send_replace(Some(Arc::new(first)));
            let pending = [first_slot, second_slot];
            let proof = async {
                prover
                    .prove_preparing(
                        ctx,
                        eez_prover::WindowPreparation {
                            witnesses: &pending,
                            ..Default::default()
                        },
                    )
                    .await
            };
            let result = tokio::time::timeout(Duration::from_secs(1), async {
                if reject {
                    return proof.await;
                }
                let publish = async {
                    while count.load(Ordering::SeqCst) == 0 {
                        tokio::task::yield_now().await;
                    }
                    two.send_replace(Some(Arc::new(second)));
                };
                tokio::join!(proof, publish).0
            })
            .await
            .unwrap();
            if reject {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("missing block RLP")
                );
                assert_eq!(count.load(Ordering::SeqCst), 1);
            } else {
                assert_eq!(result.unwrap().len(), 65);
                assert_eq!(count.load(Ordering::SeqCst), 2);
            }
        }
    }

    #[tokio::test]
    async fn contiguous_blocks_and_finalize_are_pipelined_before_the_first_ack() {
        use PipelineCase::*;
        for (case, reject_block) in [
            (WaitForReady, None),
            (ReplacedCapture, None),
            (AcceptedCapture, None),
            (MissingCapture, None),
            (ReplacedCapture, Some(19)),
            (WaitForReady, Some(19)),
        ] {
            let early = case != WaitForReady;
            let key = test_key();
            let attester = key.address();
            let signed_hash = eez_protocol::public_inputs::public_inputs_hashes(
                &test_batch(),
                attester.into_word(),
            )
            .unwrap()[0];
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let capture_received = Arc::new(tokio::sync::Notify::new());
            let signal = Arc::clone(&capture_received);
            tokio::spawn(async move {
                Server::builder()
                    .add_service(StreamingProverServer::new(PipeliningStub {
                        case,
                        reject_block,
                        capture_received: signal,
                        signer: key,
                        hash: signed_hash,
                    }))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            let anchor = test_anchor();
            let mut parent = anchor.hash;
            let blocks = (11..=34)
                .map(|n| {
                    let block = test_block(n, parent, n as u8);
                    parent = block.hash;
                    block
                })
                .collect();
            let prover = RemoteProver::with_early_window(format!("http://{addr}"), attester, early);

            let mut ctx = ProvingContext {
                rollup_id: 1,
                from_block: 11,
                to_block: 34,
                anchor,
                batch: test_batch(),
                blocks,
                ..Default::default()
            };
            if let Some(number) = reject_block {
                let err = prover.prove(ctx).await.unwrap_err();
                assert!(
                    err.to_string()
                        .contains(&format!("invalid witness for block {number}")),
                    "{err}"
                );
                continue;
            }
            assert_eq!(prover.prove(ctx.clone()).await.unwrap().len(), 65);
            if early {
                // A proof interrupts capture after the first two blocks were acknowledged.
                ctx.anchor = ProvingAnchor {
                    number: 34,
                    hash: parent,
                    state_root: B256::repeat_byte(0x99),
                };
                ctx.from_block = 35;
                ctx.to_block = 58;
                ctx.blocks = (35..=58)
                    .map(|n| {
                        let block = test_block(n, parent, n as u8);
                        parent = block.hash;
                        block
                    })
                    .collect();
                for block in &ctx.blocks[..2] {
                    prover
                        .prevalidate(1, ctx.anchor, block.clone())
                        .await
                        .unwrap();
                }
                let mut interrupted = ctx.blocks[2].clone();
                if case == ReplacedCapture {
                    interrupted.hash = B256::repeat_byte(0xff);
                }
                let capture = tokio::spawn({
                    let p = prover.clone();
                    let anchor = ctx.anchor;
                    async move { p.prevalidate(1, anchor, interrupted).await }
                });
                tokio::time::timeout(Duration::from_secs(1), capture_received.notified())
                    .await
                    .unwrap();
                assert_eq!(prover.prove(ctx).await.unwrap().len(), 65);
                capture.await.unwrap().unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_block_response_from_another_session_is_rejected() {
        let key = test_key();
        let anchor = test_anchor();
        let block = test_block(11, anchor.hash, 0x22);
        let url = spawn_streaming_stub(StreamingStub {
            signer: key.clone(),
            hash: B256::repeat_byte(0x7c),
            blocks: Arc::new(AtomicUsize::new(0)),
            cursor: Arc::new(Mutex::new((0, B256::ZERO))),
            cross_wire_block_response: true,
            baseline_only: false,
            begins: Arc::default(),
            stall_first_block: None,
        })
        .await;
        let prover = RemoteProver::new(url, key.address());

        let error = prover.prevalidate(1, anchor, block).await.unwrap_err();

        assert!(
            matches!(error, ProverError::Backend(message) if message.contains("crossed Composer sessions"))
        );
    }

    /// Pack a signature the way the prover does (r||s||v, v+27).
    fn sign_65(signer: &PrivateKeySigner, hash: B256) -> Vec<u8> {
        let sig = signer.sign_hash_sync(&hash).unwrap();
        let mut out = [0u8; 65];
        out[..32].copy_from_slice(&sig.r().to_be_bytes::<32>());
        out[32..64].copy_from_slice(&sig.s().to_be_bytes::<32>());
        out[64] = u8::from(sig.v()) + 27;
        out.to_vec()
    }

    #[test]
    fn verify_attestation_accepts_valid() {
        let key = test_key();
        let hash = B256::repeat_byte(0x7c);
        let sig = sign_65(&key, hash);
        assert_eq!(
            verify_attestation(&sig, hash.as_slice(), key.address()).unwrap(),
            hash
        );
    }

    #[test]
    fn verify_attestation_rejects_wrong_signer() {
        let key = test_key();
        let hash = B256::repeat_byte(0x7c);
        let sig = sign_65(&key, hash);
        let wrong = address!("0x00000000000000000000000000000000000000ff");
        assert!(verify_attestation(&sig, hash.as_slice(), wrong).is_err());
    }

    /// An otherwise valid signature is bound to one public-input hash;
    /// replaying it for a different window hash must fail closed.
    #[test]
    fn signature_replayed_for_a_different_window_hash_is_rejected() {
        let key = test_key();
        let first_window_hash = B256::repeat_byte(0x7c);
        let different_window_hash = B256::repeat_byte(0x7d);
        let signature = sign_65(&key, first_window_hash);

        let error = verify_attestation(&signature, different_window_hash.as_slice(), key.address())
            .expect_err("a signature must not authenticate a different window");
        assert!(matches!(error, ProverError::Backend(_)), "{error:?}");
    }

    /// `ECDSA.recover` rejects both forms, so either would revert the batch.
    #[test]
    fn verify_attestation_rejects_raw_recovery_byte_and_high_s() {
        const SECP256K1N: alloy_primitives::U256 = alloy_primitives::uint!(
            0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141_U256
        );
        let key = test_key();
        let hash = B256::repeat_byte(0x7c);
        let valid = sign_65(&key, hash);
        let mut raw_recovery = valid.clone();
        raw_recovery[64] -= 27;
        let low = Signature::try_from(valid.as_slice()).unwrap();
        let high_s = Signature::new(low.r(), SECP256K1N - low.s(), !low.v()).as_bytes();
        for proof in [raw_recovery, high_s.to_vec()] {
            assert!(verify_attestation(&proof, hash.as_slice(), key.address()).is_err());
        }
    }

    #[test]
    fn verify_attestation_rejects_bad_signature_length() {
        let hash = B256::repeat_byte(0x7c);
        assert!(verify_attestation(&[0u8; 64], hash.as_slice(), test_key().address()).is_err());
    }

    #[test]
    fn verify_attestation_rejects_bad_hash_length() {
        let key = test_key();
        let hash = B256::repeat_byte(0x7c);
        let sig = sign_65(&key, hash);
        assert!(verify_attestation(&sig, &[0u8; 31], key.address()).is_err());
    }

    #[test]
    fn verify_attestation_rejects_malformed_signature() {
        let hash = B256::repeat_byte(0x7c);
        // 65 bytes but not a valid signature over `hash` → recover fails or the
        // recovered address won't be the attester.
        assert!(verify_attestation(&[0u8; 65], hash.as_slice(), test_key().address()).is_err());
    }

    #[test]
    fn rpc_status_retryability_is_a_closed_allowlist() {
        let retryable = [
            (Code::Unavailable, RetryableProverError::Unavailable),
            (
                Code::DeadlineExceeded,
                RetryableProverError::DeadlineExceeded,
            ),
            (Code::Aborted, RetryableProverError::Aborted),
        ];
        for (code, expected) in retryable {
            let error = map_rpc_status(5, 9, Status::new(code, "test"));
            assert_eq!(error.retryable_kind(), Some(expected), "{code:?}");
        }

        for code in [
            Code::Cancelled,
            Code::Unknown,
            Code::InvalidArgument,
            Code::NotFound,
            Code::AlreadyExists,
            Code::PermissionDenied,
            Code::ResourceExhausted,
            Code::FailedPrecondition,
            Code::OutOfRange,
            Code::Unimplemented,
            Code::Internal,
            Code::DataLoss,
            Code::Unauthenticated,
        ] {
            let error = map_rpc_status(5, 9, Status::new(code, "test"));
            assert_eq!(error.retryable_kind(), None, "{code:?}");
            assert!(matches!(error, ProverError::Backend(_)), "{code:?}");
        }
    }

    #[test]
    fn failed_precondition_decodes_exact_actionable_candidate_identities() {
        let outbound = ProveFailure {
            actionable_failure: Some(prove_failure::ActionableFailure::Outbound(
                OutboundFailure {
                    transaction_index: 3,
                    transaction_hash: vec![0x44; 32],
                },
            )),
        };
        let error = map_rpc_status(
            5,
            9,
            Status::with_details(
                Code::FailedPrecondition,
                "rejected",
                eez_control_rpc::encode_prove_failure(&outbound).into(),
            ),
        );
        assert_eq!(
            error.actionable_failure(),
            Some(ActionableProverFailure::Outbound {
                transaction_index: 3,
                transaction_hash: B256::repeat_byte(0x44),
            })
        );

        let inbound = ProveFailure {
            actionable_failure: Some(prove_failure::ActionableFailure::Inbound(InboundFailure {
                entry_index: 4,
                entry_hash: vec![0x55; 32],
            })),
        };
        let error = map_rpc_status(
            5,
            9,
            Status::with_details(
                Code::FailedPrecondition,
                "rejected",
                eez_control_rpc::encode_prove_failure(&inbound).into(),
            ),
        );
        assert_eq!(
            error.actionable_failure(),
            Some(ActionableProverFailure::Inbound {
                entry_index: 4,
                entry_hash: B256::repeat_byte(0x55),
            })
        );

        let read = ProveFailure {
            actionable_failure: Some(prove_failure::ActionableFailure::InboundRead(
                InboundReadFailure {
                    static_entry_index: 5,
                    static_entry_hash: vec![0x66; 32],
                },
            )),
        };
        let error = map_rpc_status(
            5,
            9,
            Status::with_details(
                Code::FailedPrecondition,
                "rejected",
                eez_control_rpc::encode_prove_failure(&read).into(),
            ),
        );
        assert_eq!(
            error.actionable_failure(),
            Some(ActionableProverFailure::InboundRead {
                static_entry_index: 5,
                static_entry_hash: B256::repeat_byte(0x66),
            })
        );
    }

    #[test]
    fn malformed_or_misclassified_details_never_become_actionable() {
        let wrong_hash_length = ProveFailure {
            actionable_failure: Some(prove_failure::ActionableFailure::Outbound(
                OutboundFailure {
                    transaction_index: 3,
                    transaction_hash: vec![0x44; 31],
                },
            )),
        };
        let statuses = [
            Status::with_details(
                Code::FailedPrecondition,
                "rejected",
                eez_control_rpc::encode_prove_failure(&wrong_hash_length).into(),
            ),
            Status::with_details(Code::FailedPrecondition, "rejected", vec![0xff].into()),
            Status::with_details(
                Code::Internal,
                "internal",
                eez_control_rpc::encode_prove_failure(&ProveFailure {
                    actionable_failure: Some(prove_failure::ActionableFailure::Inbound(
                        InboundFailure {
                            entry_index: 4,
                            entry_hash: vec![0x55; 32],
                        },
                    )),
                })
                .into(),
            ),
        ];

        for status in statuses {
            let error = map_rpc_status(5, 9, status);
            assert!(matches!(error, ProverError::Backend(_)));
            assert_eq!(error.actionable_failure(), None);
        }
    }
}
