//! Resumable `prove.v1` session runtime.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use alloy_primitives::B256;
use alloy_rpc_types_debug::ExecutionWitness;
use eez_control_rpc::v1::prover_server::Prover;
use eez_control_rpc::v1::{
    Cancelled, ClientFrame, Proof, Ready, Rejected, ServerFrame, Validated, client_frame,
    server_frame,
};
use prost::Message as _;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::time::timeout;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{Level, error, event, warn};

use super::settlement_job::{SettlementInput, run_settlement};
use super::{ProveSvc, ServiceLimits, ServiceState};
use crate::cancel::CancellationToken;
use crate::validate::{
    AdmittedBlock, BlockAnchor, ValidatedBlock, ValidatedWindow, ValidationError,
    into_execution_witness, wire_witness_item_count,
};

const MAX_RETAINED_SESSIONS: usize = 64;
// Leave room to Resume all retained sessions while old attachments wind down.
const MAX_ACTIVE_STREAMS: usize = 2 * MAX_RETAINED_SESSIONS;

type SessionId = B256;
type ResponseStream = Pin<Box<dyn Stream<Item = Result<ServerFrame, Status>> + Send>>;
type FrameResult = Result<(ServerFrame, bool), FrameError>;

#[derive(Debug)]
struct Session {
    anchor: BlockAnchor,
    blocks: Vec<SessionBlock>,
    // Proved history has its own window budget; it must not crowd out new blocks.
    // This is a proof watermark, not an L1 settlement cursor.
    proved_through: u64,
    epoch: u64,
    connected: bool,
    cancellation: CancellationToken,
}

#[derive(Debug)]
struct SessionBlock {
    validated: Arc<ValidatedBlock>,
    // Charge each session for its own submission, even on a shared cache hit.
    payload_bytes: usize,
    witness_items: usize,
    // Finalize replays a batch's L1 reads from it; empty unless the block is a
    // Sync candidate.
    witness: Option<Arc<ExecutionWitness>>,
}

impl Session {
    fn tip(&self) -> BlockAnchor {
        self.blocks
            .last()
            .map_or(self.anchor, |block| block.validated.as_anchor())
    }

    /// Select a nonempty window from the prefix whose continuity append maintains.
    fn select_window(
        &self,
        finalize: &eez_control_rpc::v1::Finalize,
        terminal_hash: B256,
        limits: ServiceLimits,
    ) -> Result<(BlockAnchor, ValidatedWindow, usize), Status> {
        let first_validated = self.anchor.number.checked_add(1).ok_or_else(|| {
            Status::invalid_argument("session anchor block number cannot be incremented")
        })?;
        if finalize.from_block == 0 || finalize.to_block < finalize.from_block {
            return Err(Status::invalid_argument(
                "Finalize range must be nonempty and start after genesis",
            ));
        }
        if finalize.from_block < first_validated {
            return Err(Status::out_of_range(
                "Finalize range starts before the retained session prefix",
            ));
        }
        let start_index = usize::try_from(finalize.from_block - first_validated)
            .map_err(|_| Status::resource_exhausted("Finalize range is too large"))?;
        let end_index = usize::try_from(finalize.to_block - first_validated)
            .map_err(|_| Status::resource_exhausted("Finalize range is too large"))?;
        if start_index > end_index || end_index >= self.blocks.len() {
            return Err(Status::failed_precondition(
                "Finalize terminal block has not been fully validated",
            ));
        }
        check_window_quota(
            limits,
            self.blocks[start_index..=end_index]
                .iter()
                .map(|block| (block.payload_bytes, block.witness_items)),
        )?;
        let artifacts = self.blocks[start_index..=end_index]
            .iter()
            .map(|block| Arc::clone(&block.validated))
            .collect::<Vec<_>>();
        let terminal = artifacts.last().expect("non-empty checked range");
        if terminal.number() != finalize.to_block || terminal.hash() != terminal_hash {
            return Err(Status::failed_precondition(
                "Finalize terminal identity does not match the validated prefix",
            ));
        }
        let anchor = if start_index == 0 {
            self.anchor
        } else {
            self.blocks[start_index - 1].validated.as_anchor()
        };
        let mut preceding = artifacts;
        let terminal = preceding.pop().expect("range was checked nonempty");
        let window = ValidatedWindow::from_validated_prefix(anchor.hash, preceding, terminal);
        Ok((anchor, window, start_index))
    }
}

#[derive(Debug, Default)]
struct Registry {
    // When both locks are needed, acquire the registry before a session.
    sessions: HashMap<SessionId, Arc<Mutex<Session>>>,
    insertion_order: VecDeque<SessionId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BoundSession {
    id: SessionId,
    epoch: u64,
}

/// Plain resume discovers the current tip. Background capture may only append
/// there, while an authoritative proof can explicitly select a retained ancestor.
enum Attachment {
    Current,
    ExpectedTip(u64, B256),
    Ancestor { number: Option<u64>, hash: B256 },
}

type FrameError = (Option<BoundSession>, Status);

/// Shared by every service clone. Session state is private; only immutable,
/// completely checked block artifacts cross session bounds.
#[derive(Debug)]
pub(super) struct SessionRuntime {
    state: Arc<ServiceState>,
    pub(super) limits: ServiceLimits,
    registry: Mutex<Registry>,
    active_streams: AtomicUsize,
    idle: Notify,
}

impl SessionRuntime {
    pub(super) fn new(state: Arc<ServiceState>, limits: ServiceLimits) -> Arc<Self> {
        Arc::new(Self {
            state,
            limits,
            registry: Mutex::new(Registry::default()),
            active_streams: AtomicUsize::new(0),
            idle: Notify::new(),
        })
    }

    pub(super) async fn wait_until_idle(&self) {
        loop {
            let notified = self.idle.notified();
            if self.active_streams.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Serve one RPC stream, sequencing block work while accepting control frames.
    async fn serve_stream(
        self: Arc<Self>,
        mut input: Streaming<ClientFrame>,
        output: mpsc::Sender<Result<ServerFrame, Status>>,
    ) {
        enum Event {
            Input(Result<Option<ClientFrame>, Status>),
            Completed(Result<(u64, FrameResult), tokio::task::JoinError>),
        }

        let mut bound_session = None;
        let mut allow_early_work = false;
        let mut pending: VecDeque<(ClientFrame, usize, usize)> = VecDeque::new();
        let mut pending_bytes = 0usize;
        let mut pending_items = 0usize;
        let mut operation: Option<tokio::task::JoinHandle<(u64, FrameResult)>> = None;
        let mut input_closed = false;
        loop {
            // Start one queued operation at a time to preserve block and Finalize ordering.
            if operation.is_none()
                && let Some((frame, bytes, items)) = pending.pop_front()
            {
                pending_bytes -= bytes;
                pending_items -= items;
                let runtime = Arc::clone(&self);
                let request_id = frame.request_id;
                let mut local_bound = bound_session;
                operation = Some(tokio::spawn(async move {
                    let result = runtime.handle_frame(&mut local_bound, frame).await;
                    (request_id, result)
                }));
                continue;
            }
            // Once input ends, exit only after all accepted work has drained.
            if operation.is_none() && input_closed {
                break;
            }

            let event = tokio::select! {
                _ = output.closed() => break,
                event = async { if let Some(active) = operation.as_mut() {
                // Keep reading control frames while active work uses its own request deadline.
                Ok(if input_closed {
                    Event::Completed(active.await)
                } else {
                    tokio::select! {
                        incoming = input.message() => Event::Input(incoming),
                        completed = active => Event::Completed(completed),
                    }
                })
            } else {
                // Apply the idle timeout only while waiting for input without active work.
                timeout(self.limits.stream_idle_timeout(), async {
                    Event::Input(input.message().await)
                })
                .await
            }} => event,
            };
            // Close a stream that stays idle beyond the configured timeout.
            let Ok(event) = event else {
                self.send_response(
                    &output,
                    Err(Status::deadline_exceeded("ProveStream idle timeout")),
                )
                .await;
                break;
            };

            match event {
                // Queue dependent work so it cannot overtake earlier blocks or Finalize.
                Event::Input(Ok(Some(mut message)))
                    if matches!(
                        message.kind,
                        Some(client_frame::Kind::Block(_) | client_frame::Kind::Finalize(_))
                    ) =>
                {
                    // Resolve early frames at ingress, freezing the actual attachment
                    // before queueing. Workers still check its epoch before publishing.
                    if allow_early_work && message.session_id.is_empty() && message.epoch == 0 {
                        let bound: BoundSession = bound_session.expect("accepted window opener");
                        message.session_id = bound.id.to_vec();
                        message.epoch = bound.epoch;
                    } else {
                        allow_early_work = false;
                    }
                    // Bound decoded requests before they reach per-session admission.
                    // Allow one window plus its Finalize calldata; keep reading controls
                    // while work runs, but close an overflowing stream explicitly.
                    let bytes = message.encoded_len();
                    let items = match &message.kind {
                        Some(client_frame::Kind::Block(block)) => block
                            .data
                            .as_ref()
                            .and_then(|data| data.witness.as_ref())
                            .map_or(0, wire_witness_item_count),
                        _ => 0,
                    };
                    if pending.len() >= self.limits.max_blocks.saturating_add(1)
                        || items > self.limits.max_witness_items.saturating_sub(pending_items)
                        || bytes
                            > self
                                .limits
                                .max_payload_bytes
                                .saturating_mul(2)
                                .saturating_sub(pending_bytes)
                    {
                        self.send_response(
                            &output,
                            Err(Status::resource_exhausted(
                                "ProveStream pending request quota exceeded",
                            )),
                        )
                        .await;
                        break;
                    }
                    pending_bytes += bytes;
                    pending_items += items;
                    pending.push_back((message, bytes, items));
                }
                // Handle control frames directly so Rewind and Cancel can fence active work.
                Event::Input(Ok(Some(message))) => {
                    let request_id = message.request_id;
                    let opens_window = matches!(message.kind, Some(client_frame::Kind::Begin(_)))
                        || matches!(&message.kind, Some(client_frame::Kind::Resume(r)) if r.target.is_some());
                    let is_rewind = matches!(message.kind, Some(client_frame::Kind::Rewind(_)));
                    let response = self.handle_frame(&mut bound_session, message).await;
                    let rewound = is_rewind && response.is_ok();
                    allow_early_work = (opens_window || is_rewind) && response.is_ok();
                    let should_close = matches!(response, Ok((_, true)));
                    let frame = match response {
                        Ok((frame, _)) => frame,
                        Err((authorized, status)) => {
                            self.rejected_frame(authorized, request_id, status).await
                        }
                    };
                    if !self.send_response(&output, Ok(frame)).await {
                        break;
                    }
                    // Discard queued requests targeting the pre-rewind prefix.
                    if rewound {
                        pending.clear();
                        pending_bytes = 0;
                        pending_items = 0;
                    }
                    if should_close {
                        break;
                    }
                }
                // Stop reading after client half-close, but still finish accepted requests.
                Event::Input(Ok(None)) => {
                    input_closed = true;
                }
                // Input decoding or transport failures terminate the RPC, not just one request.
                Event::Input(Err(error)) => {
                    let status = if error.code() == tonic::Code::OutOfRange {
                        Status::resource_exhausted("ProveStream message exceeds decoding limit")
                    } else {
                        error
                    };
                    self.send_response(&output, Err(status)).await;
                    break;
                }
                // Release the work slot and deliver the operation's success or rejection.
                Event::Completed(Ok((request_id, response))) => {
                    operation = None;
                    let should_close = matches!(response, Ok((_, true)));
                    // Suppress replies that do not belong to this stream's current binding.
                    let frame = match response {
                        Ok((frame, _))
                            if bound_session.is_some_and(|bound| {
                                frame.session_id == bound.id.as_slice()
                                    && frame.epoch == bound.epoch
                            }) =>
                        {
                            Some(frame)
                        }
                        Err((Some(authorized), status)) if bound_session == Some(authorized) => {
                            Some(
                                self.rejected_frame(Some(authorized), request_id, status)
                                    .await,
                            )
                        }
                        Err((None, status)) => {
                            Some(self.rejected_frame(None, request_id, status).await)
                        }
                        Ok(_) | Err(_) => None,
                    };
                    let should_close = should_close && frame.is_some();
                    if let Some(frame) = frame
                        && !self.send_response(&output, Ok(frame)).await
                    {
                        break;
                    }
                    if should_close {
                        break;
                    }
                }
                // A task panic or unexpected cancellation makes the stream unusable.
                Event::Completed(Err(error)) => {
                    operation = None;
                    warn!(?error, "prover session operation task failed");
                    self.send_response(
                        &output,
                        Err(Status::internal("prover session operation failed")),
                    )
                    .await;
                    break;
                }
            }
        }
        // End the response stream before waiting for any outstanding work to finish.
        drop(output);
        if let Some(operation) = operation {
            let _ = operation.await;
        }
        // An old stream must not mark a newer resumed attachment disconnected.
        if let Some(bound) = bound_session
            && let Ok(session) = self.session(bound.id).await
        {
            let mut session = session.lock().await;
            if session.epoch == bound.epoch {
                session.connected = false;
            }
        }
        // Wake shutdown waiters when the last stream has finished cleaning up.
        if self.active_streams.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.idle.notify_waiters();
        }
    }

    /// Bound response backpressure so a non-reading client cannot retain a stream forever.
    async fn send_response(
        &self,
        output: &mpsc::Sender<Result<ServerFrame, Status>>,
        frame: Result<ServerFrame, Status>,
    ) -> bool {
        let Ok(Ok(permit)) = timeout(self.limits.stream_idle_timeout(), output.reserve()).await
        else {
            return false;
        };
        if let Ok(response) = &frame
            && matches!(
                response.kind,
                Some(server_frame::Kind::Validated(_) | server_frame::Kind::Proof(_))
            )
        {
            let Ok(id) = parse_session_id(&response.session_id) else {
                return false;
            };
            let Ok(session) = self.session(id).await else {
                return false;
            };
            let session = session.lock().await;
            // Linearize publication with Resume/Rewind, after waiting for output space.
            if session.epoch != response.epoch {
                return false;
            }
            permit.send(frame);
        } else {
            permit.send(frame);
        }
        true
    }

    /// Handle one request, updating its stream binding and returning a response plus a close flag.
    async fn handle_frame(
        &self,
        bound_session: &mut Option<BoundSession>,
        frame: ClientFrame,
    ) -> Result<(ServerFrame, bool), FrameError> {
        let ClientFrame {
            session_id,
            request_id,
            epoch,
            kind,
        } = frame;
        let Some(kind) = kind else {
            return Err((
                authorized_bound(bound_session.as_ref(), &session_id, epoch),
                Status::unimplemented("frame carries no supported operation"),
            ));
        };

        match kind {
            // Create and bind a new session at the supplied anchor, then report its ready cursor.
            client_frame::Kind::Begin(begin) => {
                if bound_session.is_some() || !session_id.is_empty() || epoch != 0 {
                    return Err((
                        None,
                        Status::invalid_argument(
                            "Begin must be the first frame with no session ID and epoch zero",
                        ),
                    ));
                }
                let (bound, ready) = self.begin(begin).await.map_err(|status| (None, status))?;
                *bound_session = Some(bound);
                Ok((
                    server_frame(bound, request_id, server_frame::Kind::Ready(ready)),
                    false,
                ))
            }
            // Reattach to retained progress with a new epoch that fences the previous attachment.
            client_frame::Kind::Resume(resume) => {
                if bound_session.is_some() || epoch != 0 {
                    return Err((
                        None,
                        Status::invalid_argument("Resume must be the first frame with epoch zero"),
                    ));
                }
                let id = parse_session_id(&session_id).map_err(|status| (None, status))?;
                let (bound, ready) = self
                    .resume(id, resume.target)
                    .await
                    .map_err(|status| (None, status))?;
                *bound_session = Some(bound);
                Ok((
                    server_frame(bound, request_id, server_frame::Kind::Ready(ready)),
                    false,
                ))
            }
            // Truncate to a retained ancestor and advance the epoch to fence old-prefix work.
            client_frame::Kind::Rewind(rewind) => {
                let bound = require_bound(bound_session.as_ref(), &session_id, epoch)?;
                let ancestor = parse_b256("rewind ancestor hash", &rewind.ancestor_hash)
                    .map_err(|status| (Some(bound), status))?;
                let (rewound, ready) = self
                    .rewind(bound, ancestor)
                    .await
                    .map_err(|status| (Some(bound), status))?;
                *bound_session = Some(rewound);
                Ok((
                    server_frame(rewound, request_id, server_frame::Kind::Ready(ready)),
                    false,
                ))
            }
            // Validate or reuse a block and acknowledge checked progress without issuing a proof.
            client_frame::Kind::Block(block) => {
                let bound = require_bound(bound_session.as_ref(), &session_id, epoch)?;
                let started = Instant::now();
                let validated = self
                    .validate_block(bound, block)
                    .await
                    .map_err(|status| (Some(bound), status))?;
                event!(
                    name: "eez.proof_signer.block_validated",
                    Level::INFO,
                    event_name = "eez.proof_signer.block_validated",
                    session_id = %bound.id,
                    number = validated.number,
                    reused = validated.reused,
                    elapsed_us = started.elapsed().as_micros(),
                    "streamed block validated",
                );
                Ok((
                    server_frame(bound, request_id, server_frame::Kind::Validated(validated)),
                    false,
                ))
            }
            // Check and sign the requested validated range, then close the stream with its proof.
            client_frame::Kind::Finalize(finalize) => {
                let bound = require_bound(bound_session.as_ref(), &session_id, epoch)?;
                let proof = self
                    .finalize(bound, finalize)
                    .await
                    .map_err(|status| (Some(bound), status))?;
                Ok((
                    server_frame(bound, request_id, server_frame::Kind::Proof(proof)),
                    true,
                ))
            }
            // Retire this session so it cannot resume, then acknowledge cancellation and close.
            client_frame::Kind::Cancel(_) => {
                let bound = require_bound(bound_session.as_ref(), &session_id, epoch)?;
                let mut registry = self.registry.lock().await;
                let session =
                    registry.sessions.get(&bound.id).cloned().ok_or_else(|| {
                        (None, Status::not_found("prover session is not retained"))
                    })?;
                let session = session.lock().await;
                if session.epoch != bound.epoch {
                    return Err((None, Status::aborted("prover session epoch is stale")));
                }
                session.cancellation.cancel();
                drop(session);
                registry.sessions.remove(&bound.id);
                registry
                    .insertion_order
                    .retain(|retained| *retained != bound.id);
                *bound_session = None;
                Ok((
                    server_frame(
                        bound,
                        request_id,
                        server_frame::Kind::Cancelled(Cancelled {}),
                    ),
                    true,
                ))
            }
        }
    }

    /// Create a retained session at the supplied anchor and return its initial binding and cursor.
    async fn begin(
        &self,
        begin: eez_control_rpc::v1::Begin,
    ) -> Result<(BoundSession, Ready), Status> {
        if begin.rollup_id != self.state.expected_rollup_id.get() {
            return Err(Status::unimplemented("session rollup identity rejected"));
        }
        begin
            .anchor_number
            .checked_add(1)
            .ok_or_else(|| Status::invalid_argument("anchor block number cannot be incremented"))?;
        let anchor = BlockAnchor {
            number: begin.anchor_number,
            hash: parse_b256("anchor hash", &begin.anchor_hash)?,
            state_root: parse_b256("anchor state root", &begin.anchor_state_root)?,
        };
        self.state
            .backend
            .validate_anchor(anchor)
            .map_err(validation_status)?;

        let mut registry = self.registry.lock().await;
        // Make room by evicting the oldest-created disconnected sessions, keeping active ones.
        while registry.sessions.len() >= MAX_RETAINED_SESSIONS {
            let mut eviction = None;
            for id in &registry.insertion_order {
                if let Some(session) = registry.sessions.get(id)
                    && !session.lock().await.connected
                {
                    eviction = Some(*id);
                    break;
                }
            }
            let Some(eviction) = eviction else {
                break;
            };
            registry.sessions.remove(&eviction);
            registry
                .insertion_order
                .retain(|retained| *retained != eviction);
        }
        if registry.sessions.len() >= MAX_RETAINED_SESSIONS {
            return Err(Status::resource_exhausted(
                "too many retained prover sessions",
            ));
        }
        let id = loop {
            let mut bytes = [0_u8; 32];
            getrandom::fill(&mut bytes)
                .map_err(|_| Status::internal("unable to allocate a prover session ID"))?;
            let id = B256::from(bytes);
            if id != B256::ZERO && !registry.sessions.contains_key(&id) {
                break id;
            }
        };
        registry.sessions.insert(
            id,
            Arc::new(Mutex::new(Session {
                anchor,
                blocks: Vec::new(),
                proved_through: anchor.number,
                epoch: 1,
                connected: true,
                cancellation: CancellationToken::default(),
            })),
        );
        registry.insertion_order.push_back(id);
        Ok((
            BoundSession { id, epoch: 1 },
            Ready {
                validated_through: anchor.number,
                validated_hash: anchor.hash.to_vec(),
            },
        ))
    }

    /// Reattach to retained progress with a new epoch, cancelling work from the previous attachment.
    async fn resume(
        &self,
        id: SessionId,
        target: Option<eez_control_rpc::v1::resume::Target>,
    ) -> Result<(BoundSession, Ready), Status> {
        use eez_control_rpc::v1::resume::Target;
        let at = match target {
            None => Attachment::Current,
            Some(Target::Checkpoint(c)) => Attachment::Ancestor {
                number: Some(c.validated_through),
                hash: parse_b256("checkpoint hash", &c.validated_hash)?,
            },
            Some(Target::ExpectedTip(c)) => Attachment::ExpectedTip(
                c.validated_through,
                parse_b256("expected tip hash", &c.validated_hash)?,
            ),
        };
        self.attach(id, None, at).await
    }

    async fn rewind(
        &self,
        bound: BoundSession,
        ancestor_hash: B256,
    ) -> Result<(BoundSession, Ready), Status> {
        self.attach(
            bound.id,
            Some(bound.epoch),
            Attachment::Ancestor {
                number: None,
                hash: ancestor_hash,
            },
        )
        .await
    }

    /// Validate the requested cursor before changing the prefix or fencing its owner.
    async fn attach(
        &self,
        id: SessionId,
        current_epoch: Option<u64>,
        at: Attachment,
    ) -> Result<(BoundSession, Ready), Status> {
        let registry = self.registry.lock().await;
        let session = registry
            .sessions
            .get(&id)
            .ok_or_else(|| Status::not_found("prover session is not retained"))?;
        let mut session = session.lock().await;
        if let Some(epoch) = current_epoch {
            require_epoch(&session, epoch)?;
        }
        let tip = session.tip();
        match at {
            Attachment::Current => {}
            Attachment::ExpectedTip(number, hash) => {
                if (tip.number, tip.hash) != (number, hash) {
                    return Err(Status::failed_precondition("the retained tip has advanced"));
                }
            }
            Attachment::Ancestor { number, hash } => {
                let matches = |n, h| hash == h && number.is_none_or(|expected| expected == n);
                if !matches(tip.number, tip.hash) {
                    let retained = if matches(session.anchor.number, session.anchor.hash) {
                        0
                    } else {
                        session
                            .blocks
                            .iter()
                            .position(|block| {
                                matches(block.validated.number(), block.validated.hash())
                            })
                            .map(|i| i + 1)
                            .ok_or_else(|| {
                                Status::failed_precondition(
                                    "checkpoint is not in the session's validated active prefix",
                                )
                            })?
                    };
                    session.blocks.truncate(retained);
                    session.proved_through = session.proved_through.min(session.tip().number);
                }
            }
        }
        session.cancellation.cancel();
        session.epoch = next_epoch(session.epoch);
        session.connected = true;
        session.cancellation = CancellationToken::default();
        Ok((
            BoundSession {
                id,
                epoch: session.epoch,
            },
            Ready {
                validated_through: session.tip().number,
                validated_hash: session.tip().hash.to_vec(),
            },
        ))
    }

    async fn session(&self, id: SessionId) -> Result<Arc<Mutex<Session>>, Status> {
        self.registry
            .lock()
            .await
            .sessions
            .get(&id)
            .cloned()
            .ok_or_else(|| Status::not_found("prover session is not retained"))
    }

    /// Validate or reuse a block and retain its checked artifact in the session.
    async fn validate_block(
        &self,
        bound: BoundSession,
        block: eez_control_rpc::v1::Block,
    ) -> Result<Validated, Status> {
        let submitted = block
            .data
            .ok_or_else(|| Status::invalid_argument("Block carries no block data"))?;
        // Measure the complete wire submission before taking its witness.
        let payload_bytes = submitted.encoded_len();
        let wire_witness = submitted
            .witness
            .ok_or_else(|| Status::invalid_argument("Block carries no execution witness"))?;
        let witness_items = wire_witness_item_count(&wire_witness);
        let session = self.session(bound.id).await?;
        let mut session_guard = session.lock().await;
        require_epoch(&session_guard, bound.epoch)?;

        let duplicate = session_guard.blocks.iter().position(|block| {
            block.validated.number() == submitted.number
                && block.validated.hash().as_slice() == submitted.hash
        });
        if let Some(index) = duplicate {
            let existing = &session_guard.blocks[index];
            if existing.validated.parent_hash().as_slice() != submitted.parent_hash
                || existing.validated.rlp() != submitted.rlp
            {
                return Err(Status::invalid_argument(
                    "duplicate block number does not match its validated artifact",
                ));
            }
            if existing.witness.is_none() {
                return Ok(validated_response(&existing.validated, false));
            }
        }

        let claimed_hash = parse_b256("block hash", &submitted.hash)?;
        let claimed_parent_hash = parse_b256("block parent hash", &submitted.parent_hash)?;

        // A duplicate Sync block may carry different read accesses. Charge its
        // replacement once, in the same retained or unproved window as before.
        // Check quotas before allocating the backend witness collections.
        let proved = duplicate.is_some() && submitted.number <= session_guard.proved_through;
        check_window_quota(
            self.limits,
            session_guard
                .blocks
                .iter()
                .filter(|block| {
                    (block.validated.number() <= session_guard.proved_through) == proved
                        && block.validated.number() != submitted.number
                })
                .map(|block| (block.payload_bytes, block.witness_items))
                .chain(std::iter::once((payload_bytes, witness_items))),
        )?;
        if let Some(index) = duplicate {
            let block = &mut session_guard.blocks[index];
            block.witness = Some(Arc::new(into_execution_witness(wire_witness)));
            block.payload_bytes = payload_bytes;
            block.witness_items = witness_items;
            return Ok(validated_response(&block.validated, false));
        }

        // The shared validator checks the block's parent and number.
        let parent = session_guard.tip();
        drop(session_guard);
        let mut admitted = AdmittedBlock {
            declared_number: submitted.number,
            claimed_hash,
            claimed_parent_hash,
            rlp: submitted.rlp,
            witness: into_execution_witness(wire_witness),
        };
        let witness = admitted.take_witness();
        // Backends return checked evidence directly, including on cache hits.
        let (cached, reused) = self
            .state
            .backend
            .validate_next(
                parent,
                &admitted,
                witness.clone(),
                self.limits.request_timeout(),
            )
            .await
            .map_err(validation_status)?;

        let mut session_guard = session.lock().await;
        require_epoch(&session_guard, bound.epoch)?;
        // The backend proved an extension of this snapshot. Only its continued
        // ownership needs checking after the await, not the immutable block again.
        if session_guard.tip() != parent {
            return Err(Status::aborted(
                "session cursor changed while block validation was in flight",
            ));
        }
        session_guard.blocks.push(SessionBlock {
            validated: Arc::clone(&cached),
            payload_bytes,
            witness_items,
            witness: (!cached.transaction_state_checkpoints().is_empty())
                .then(|| Arc::new(witness)),
        });
        Ok(validated_response(&cached, reused))
    }

    /// Check the submitted batch against the selected validated range and sign its public-inputs hash.
    async fn finalize(
        &self,
        bound: BoundSession,
        mut finalize: eez_control_rpc::v1::Finalize,
    ) -> Result<Proof, Status> {
        let started = Instant::now();
        let terminal_hash = parse_b256("terminal hash", &finalize.terminal_hash)?;
        let settlement = finalize
            .settlement
            .take()
            .ok_or_else(|| Status::invalid_argument("Finalize carries no settlement input"))?;
        let l1_parent_hash = settlement
            .posting_context
            .as_ref()
            .map(|context| {
                if context.chain_id != 0 || context.parent_number != 0 {
                    return Err(Status::invalid_argument(
                        "Rollup0 posting context must use parent/time-only fields",
                    ));
                }
                let context = eez_protocol::l1_context::LiveSettlementContext {
                    parent_hash: parse_b256("L1 parent hash", &context.parent_hash)?,
                    timestamp: context.target_timestamp,
                }
                .validate()
                .map_err(Status::invalid_argument)?;
                Ok(context.parent_hash)
            })
            .transpose()?;
        let session = self.session(bound.id).await?;
        // Check the requested range and terminal identity, then snapshot its artifacts and anchor.
        let (anchor, validated_window, start_index, witness, cancellation) = {
            let mut session = session.lock().await;
            require_epoch(&session, bound.epoch)?;
            let (anchor, window, start_index) =
                session.select_window(&finalize, terminal_hash, self.limits)?;
            if let Some(context) = &settlement.posting_context
                && context.target_timestamp != window.settling_block().decoded().header.timestamp
            {
                return Err(Status::invalid_argument(
                    "Rollup0 posting context must match terminal time",
                ));
            }
            // A deadline cancels this attempt, not every later Finalize in the epoch.
            // Controls still cancel the currently installed token under this same lock.
            session.cancellation.cancel();
            session.cancellation = CancellationToken::default();
            let terminal_index = start_index + window.preceding_blocks().len();
            let witness = session.blocks[terminal_index].witness.clone();
            let cancellation = session.cancellation.clone();
            (anchor, Arc::new(window), start_index, witness, cancellation)
        };
        let state = Arc::clone(&self.state);
        match timeout(
            self.limits.request_timeout(),
            state.backend.prepare_attestation(&validated_window),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(validation_status(error)),
            Err(_) => {
                cancellation.cancel();
                return Err(Status::deadline_exceeded(
                    "ProveStream Finalize attestation preparation deadline exceeded",
                ));
            }
        }
        let remaining = self
            .limits
            .request_timeout()
            .saturating_sub(started.elapsed());
        if remaining.is_zero() {
            cancellation.cancel();
            return Err(Status::deadline_exceeded(
                "ProveStream Finalize deadline exceeded",
            ));
        }
        let worker_cancellation = cancellation.clone();
        let worker_window = Arc::clone(&validated_window);
        let worker = tokio::task::spawn_blocking(move || {
            run_settlement(SettlementInput {
                submitted_post_batch_calldata: settlement.abi_calldata,
                l1_parent_hash,
                validated_window: &worker_window,
                expected_rollup_id: state.expected_rollup_id,
                expected_l2_system_address: state.expected_l2_system_address,
                proof_system_vkey: state.attester.proof_system_vkey(),
                expected_proof_system: state.attester.expected_proof_system(),
                system_transaction_reconstructor: &state.system_transaction_reconstructor,
                cancellation: &worker_cancellation,
                blobs: &settlement.blobs,
            })
        });

        let unreplayed = match timeout(remaining, worker).await {
            Ok(Ok(Ok(unreplayed))) => unreplayed,
            Ok(Ok(Err(error))) => {
                warn!(gate = error.gate(), %error, "session settlement rejected");
                return Err(error.status());
            }
            Ok(Err(error)) => {
                warn!(?error, "session finalization worker failed");
                return Err(Status::internal("session finalization worker failed"));
            }
            Err(_) => {
                cancellation.cancel();
                return Err(Status::deadline_exceeded(
                    "ProveStream Finalize deadline exceeded",
                ));
            }
        };
        let remaining = self
            .limits
            .request_timeout()
            .saturating_sub(started.elapsed());
        let replay = unreplayed.replay_reads(
            self.state.backend.as_ref(),
            anchor,
            &validated_window,
            witness,
        );
        let hash = match timeout(remaining, replay).await {
            Ok(Ok(hash)) => hash,
            Ok(Err(error)) => {
                warn!(gate = "inbound_reads", %error, "session settlement rejected");
                return Err(validation_status(error));
            }
            Err(_) => {
                cancellation.cancel();
                return Err(Status::deadline_exceeded(
                    "ProveStream Finalize deadline exceeded",
                ));
            }
        };
        let signature = {
            let mut session = session.lock().await;
            require_epoch(&session, bound.epoch)?;
            if cancellation.is_cancelled() {
                return Err(Status::cancelled("ProveStream Finalize was cancelled"));
            }
            let signature = self.state.attester.sign(hash).map_err(|signing_error| {
                error!(
                    phase = "attestation",
                    grpc_code = ?tonic::Code::Internal,
                    session_id = %bound.id,
                    validated_from_block = finalize.from_block,
                    validated_to_block = finalize.to_block,
                    attester = %self.state.attester.address(),
                    error = %signing_error,
                    "public-input hash signing failed",
                );
                Status::internal("attestation signing failed")
            })?;
            session.anchor = anchor;
            session.blocks.drain(..start_index);
            session.proved_through = session.proved_through.max(finalize.to_block);
            signature
        };
        event!(
            name: "eez.proof_signer.window_signed",
            Level::INFO,
            event_name = "eez.proof_signer.window_signed",
            session_id = %bound.id,
            validated_from_block = finalize.from_block,
            validated_to_block = finalize.to_block,
            recomputed_public_inputs_hash = %hash.into_inner(),
            elapsed_us = started.elapsed().as_micros(),
            "session window signed",
        );
        Ok(Proof {
            public_inputs_hash: hash.into_inner().to_vec(),
            proof: signature.to_vec(),
        })
    }
}

#[tonic::async_trait]
impl Prover for ProveSvc {
    type ProveStreamStream = ResponseStream;

    /// Start the streaming RPC handler and return its server-frame response stream.
    async fn prove_stream(
        &self,
        request: Request<Streaming<ClientFrame>>,
    ) -> Result<Response<Self::ProveStreamStream>, Status> {
        let (sender, receiver) = mpsc::channel(8);
        self.sessions
            .active_streams
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |active| {
                (active < MAX_ACTIVE_STREAMS).then_some(active + 1)
            })
            .map_err(|_| Status::resource_exhausted("too many active prover streams"))?;
        let runtime = Arc::clone(&self.sessions);
        tokio::spawn(runtime.serve_stream(request.into_inner(), sender));
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

/// Both the unproved suffix and each selected proof range fit one window.
/// Successful proofs retain at most another window for retries and rewinds.
fn check_window_quota(
    limits: ServiceLimits,
    charges: impl Iterator<Item = (usize, usize)>,
) -> Result<(), Status> {
    let (mut bytes, mut items) = (0_usize, 0_usize);
    for (index, (payload_bytes, witness_items)) in charges.enumerate() {
        if index >= limits.max_blocks {
            return Err(Status::resource_exhausted("window block quota exceeded"));
        }
        bytes = bytes
            .checked_add(payload_bytes)
            .ok_or_else(|| Status::resource_exhausted("window payload quota overflow"))?;
        items = items
            .checked_add(witness_items)
            .ok_or_else(|| Status::resource_exhausted("window witness quota overflow"))?;
        if bytes > limits.max_payload_bytes {
            return Err(Status::resource_exhausted("window payload quota exceeded"));
        }
        if items > limits.max_witness_items {
            return Err(Status::resource_exhausted("window witness quota exceeded"));
        }
    }
    Ok(())
}

fn require_bound(
    bound: Option<&BoundSession>,
    submitted: &[u8],
    epoch: u64,
) -> Result<BoundSession, FrameError> {
    let id = parse_session_id(submitted).map_err(|status| (None, status))?;
    let Some(bound) = bound.copied() else {
        return Err((
            None,
            Status::permission_denied("stream is not bound to a session"),
        ));
    };
    if bound.id != id || bound.epoch != epoch {
        return Err((
            None,
            Status::permission_denied("frame does not belong to this stream's session"),
        ));
    }
    Ok(bound)
}

fn authorized_bound(
    bound: Option<&BoundSession>,
    submitted: &[u8],
    epoch: u64,
) -> Option<BoundSession> {
    let bound = bound.copied()?;
    (bound.epoch == epoch && submitted == bound.id.as_slice()).then_some(bound)
}

fn require_epoch(session: &Session, epoch: u64) -> Result<(), Status> {
    if session.epoch == epoch {
        Ok(())
    } else {
        Err(Status::aborted("prover session epoch is stale"))
    }
}

fn next_epoch(epoch: u64) -> u64 {
    epoch.wrapping_add(1).max(1)
}

fn parse_session_id(bytes: &[u8]) -> Result<SessionId, Status> {
    B256::try_from(bytes)
        .map_err(|_| Status::invalid_argument("session ID must contain exactly 32 bytes"))
}

fn parse_b256(name: &'static str, bytes: &[u8]) -> Result<B256, Status> {
    B256::try_from(bytes)
        .map_err(|_| Status::invalid_argument(format!("{name} must contain exactly 32 bytes")))
}

fn validated_response(artifact: &ValidatedBlock, reused: bool) -> Validated {
    Validated {
        number: artifact.number(),
        hash: artifact.hash().to_vec(),
        post_state_root: artifact.post_state_root().to_vec(),
        reused,
    }
}

fn validation_status(error: ValidationError) -> Status {
    warn!(%error, "stream validation failed");
    error.status()
}

fn server_frame(bound: BoundSession, request_id: u64, kind: server_frame::Kind) -> ServerFrame {
    ServerFrame {
        session_id: bound.id.to_vec(),
        request_id,
        epoch: bound.epoch,
        kind: Some(kind),
    }
}

impl SessionRuntime {
    async fn rejected_frame(
        &self,
        authorized: Option<BoundSession>,
        request_id: u64,
        status: Status,
    ) -> ServerFrame {
        let (session_id, epoch, validated_through, validated_hash) = if let Some(bound) = authorized
        {
            match self.session(bound.id).await {
                Ok(session) => {
                    let session = session.lock().await;
                    if session.epoch == bound.epoch {
                        (
                            bound.id.to_vec(),
                            bound.epoch,
                            session.tip().number,
                            session.tip().hash.to_vec(),
                        )
                    } else {
                        (Vec::new(), 0, 0, Vec::new())
                    }
                }
                Err(_) => (Vec::new(), 0, 0, Vec::new()),
            }
        } else {
            (Vec::new(), 0, 0, Vec::new())
        };
        ServerFrame {
            session_id,
            request_id,
            epoch,
            kind: Some(server_frame::Kind::Rejected(Rejected {
                code: i32::from(status.code()),
                message: status.message().to_owned(),
                details: status.details().to_vec(),
                validated_through,
                validated_hash,
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::time::Duration;

    use alloy_primitives::{Address, Bytes, U256, b256};
    use alloy_sol_types::SolCall as _;
    use eez_control_rpc::v1::prover_client::ProverClient as StreamingClient;
    use eez_control_rpc::v1::{BlockWitness, ExecutionWitness as WireWitness};
    use eez_protocol::abi::{ExecutionEntrySol, RollupIdWithProofSystemsSol, RollupUpdateSol};
    use eez_prover::{Prover as _, ProvingAnchor, ProvingContext};
    use eez_prover_client::RemoteProver;

    use super::*;
    use crate::attest::Attester;
    use crate::service::tests::TestServer;
    use crate::testkit::TEST_SYSTEM_ADDRESS;
    use crate::validate::{BackendBlockOutput, SettlementBlockEvidence, ValidationBackend};
    use tokio_stream::wrappers::ReceiverStream as TokioReceiverStream;

    #[derive(Debug, Clone)]
    struct CountingBackend {
        validations: Arc<AtomicUsize>,
        delay: Duration,
        blocks: Arc<Mutex<HashMap<B256, Arc<ValidatedBlock>>>>,
        prepare_delay_ms: Arc<std::sync::atomic::AtomicU64>,
    }

    #[async_trait::async_trait]
    impl ValidationBackend for CountingBackend {
        fn label(&self) -> &'static str {
            "counting"
        }

        fn chain_id(&self) -> u64 {
            1
        }

        fn expected_l2_system_address(&self) -> Address {
            TEST_SYSTEM_ADDRESS
        }

        fn validate_anchor(&self, _anchor: BlockAnchor) -> Result<(), ValidationError> {
            Ok(())
        }

        async fn prepare_attestation(
            &self,
            _window: &ValidatedWindow,
        ) -> Result<(), ValidationError> {
            let delay = self.prepare_delay_ms.swap(0, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(delay)).await;
            Ok(())
        }

        async fn validate_next(
            &self,
            parent: BlockAnchor,
            block: &AdmittedBlock,
            _witness: ExecutionWitness,
            request_timeout: Duration,
        ) -> Result<(Arc<ValidatedBlock>, bool), ValidationError> {
            if let Some(cached) = self.blocks.lock().await.get(&block.claimed_hash()).cloned() {
                cached.matches_submission(block, parent)?;
                return Ok((cached, true));
            }
            block.check_parent(parent)?;
            self.validations.fetch_add(1, Ordering::SeqCst);
            timeout(request_timeout, tokio::time::sleep(self.delay))
                .await
                .map_err(|_| ValidationError::DeadlineExceeded)?;
            let decoded = alloy_rlp::decode_exact::<eez_primitives::Block>(block.rlp()).unwrap();
            let post_root = decoded.header.state_root;
            let output = BackendBlockOutput {
                computed_hash: block.claimed_hash(),
                receipt_successes: Vec::new(),
                transaction_state_checkpoints: vec![crate::validate::StateCheckpoint {
                    at: crate::validate::CheckpointAt::PreExecution,
                    state_root: post_root,
                    block_hash: block.claimed_hash(),
                }],
                post_state_root: post_root,
                settlement_evidence: SettlementBlockEvidence {
                    cumulative_gas_used: Vec::new(),
                    system_sender_flags: Vec::new(),
                    observed_outbound_events: Vec::new(),
                },
            };
            let output =
                crate::validate::testing::check_test_output(block, output, parent.state_root)?;
            let mut blocks = self.blocks.lock().await;
            let cached = blocks.entry(block.claimed_hash()).or_insert(output);
            Ok((Arc::clone(cached), false))
        }
    }

    fn begin() -> eez_control_rpc::v1::Begin {
        eez_control_rpc::v1::Begin {
            rollup_id: 1,
            anchor_number: 10,
            anchor_hash: vec![0x11; 32],
            anchor_state_root: vec![0x55; 32],
        }
    }

    async fn open_stream(
        client: &mut StreamingClient<tonic::transport::Channel>,
        initial: ClientFrame,
    ) -> (mpsc::Sender<ClientFrame>, Streaming<ServerFrame>) {
        let (requests, stream) = mpsc::channel(8);
        requests.send(initial).await.unwrap();
        let responses = client
            .prove_stream(TokioReceiverStream::new(stream))
            .await
            .unwrap()
            .into_inner();
        (requests, responses)
    }

    fn limits() -> ServiceLimits {
        limits_with_timeouts(Duration::from_secs(1), Duration::from_secs(1))
    }

    fn limits_with_timeouts(
        stream_idle_timeout: Duration,
        request_timeout: Duration,
    ) -> ServiceLimits {
        ServiceLimits::new(super::super::ServiceLimitsParams {
            max_window_blocks: NonZeroUsize::new(8).unwrap(),
            max_window_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
            max_window_witness_items: NonZeroUsize::new(64).unwrap(),
            stream_idle_timeout,
            request_timeout,
        })
        .unwrap()
    }

    fn state(validations: Arc<AtomicUsize>) -> Arc<ServiceState> {
        state_with_delay(validations, Duration::from_millis(25))
    }

    fn state_with_delay(validations: Arc<AtomicUsize>, delay: Duration) -> Arc<ServiceState> {
        state_with_delays(validations, delay, 0)
    }

    fn state_with_delays(
        validations: Arc<AtomicUsize>,
        delay: Duration,
        prepare_delay_ms: u64,
    ) -> Arc<ServiceState> {
        let attester = Attester::new(
            b256!("59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d"),
            crate::attest::NonZeroProofSystemVkey::new(
                alloy_primitives::address!("70997970c51812dc3a010c7d01b50e0d17dc79c8").into_word(),
            )
            .unwrap(),
            Address::repeat_byte(0xaa),
            TEST_SYSTEM_ADDRESS,
        )
        .unwrap();
        Arc::new(
            ServiceState::new(
                CountingBackend {
                    validations,
                    delay,
                    blocks: Arc::default(),
                    prepare_delay_ms: Arc::new(std::sync::atomic::AtomicU64::new(prepare_delay_ms)),
                },
                NonZeroU64::new(1).unwrap(),
                attester,
            )
            .unwrap(),
        )
    }

    fn block() -> eez_control_rpc::v1::Block {
        let block = eez_primitives::Block::new(
            alloy_consensus::Header {
                state_root: B256::repeat_byte(0x33),
                ..Default::default()
            },
            eez_primitives::BlockBody::default(),
        );
        eez_control_rpc::v1::Block {
            data: Some(BlockWitness {
                number: 11,
                hash: vec![0x22; 32],
                parent_hash: vec![0x11; 32],
                rlp: alloy_rlp::encode(block),
                witness: Some(WireWitness {
                    state: vec![vec![0x44]],
                    ..WireWitness::default()
                }),
            }),
        }
    }

    fn block_after(number: u64, parent_hash: B256, marker: u8) -> eez_control_rpc::v1::Block {
        let header = alloy_consensus::Header {
            number,
            parent_hash,
            state_root: B256::repeat_byte(marker),
            timestamp: u64::from(marker),
            ..Default::default()
        };
        let hash = header.hash_slow();
        let block = eez_primitives::Block::new(header, eez_primitives::BlockBody::default());
        eez_control_rpc::v1::Block {
            data: Some(BlockWitness {
                number,
                hash: hash.to_vec(),
                parent_hash: parent_hash.to_vec(),
                rlp: alloy_rlp::encode(block),
                witness: Some(WireWitness {
                    state: vec![vec![0x44]],
                    ..WireWitness::default()
                }),
            }),
        }
    }

    fn post_batch(
        anchor: B256,
        terminal: B256,
        block_count: usize,
    ) -> eez_control_rpc::v1::SettlementInput {
        let mut batch = eez_protocol::EvmBatch::default();
        batch.entries.push(ExecutionEntrySol {
            rollupUpdates: vec![RollupUpdateSol {
                rollupId: 1,
                currentRoot: anchor,
                newRoot: terminal,
                etherDelta: Default::default(),
            }],
            proxyEntryHash: B256::ZERO,
            l2ToL1Calls: Vec::new(),
            expectedL1ToL2Calls: Vec::new(),
            rollingHash: B256::ZERO,
            destinationRollupId: 1,
            success: true,
            returnData: Bytes::new(),
        });
        batch.immediateEntryCount = U256::from(1);
        batch.proofSystems = vec![Address::repeat_byte(0xaa)];
        batch.rollupIdsWithProofSystems = vec![RollupIdWithProofSystemsSol {
            rollupId: 1,
            proofSystemIndexes: vec![0],
        }];
        batch.callData =
            crate::settlement::encode_da_payload_for(1, &vec![Vec::new(); block_count], &[]).into();
        eez_protocol::entries::finalize_l1_rolling_hashes(&mut batch).unwrap();
        eez_control_rpc::v1::SettlementInput {
            abi_calldata: eez_protocol::entries::encode_postbatch(&batch),
            ..Default::default()
        }
    }

    fn remote_block(number: u64, parent: B256, marker: u8) -> eez_prover::BlockWitness {
        let block = block_after(number, parent, marker).data.unwrap();
        eez_prover::BlockWitness {
            number,
            hash: B256::from_slice(&block.hash),
            parent_hash: parent,
            rlp: block.rlp.into(),
            witness: into_execution_witness(block.witness.unwrap()),
        }
    }

    fn remote_context(
        anchor: ProvingAnchor,
        blocks: Vec<eez_prover::BlockWitness>,
    ) -> ProvingContext {
        let terminal = blocks.last().unwrap();
        let calldata = post_batch(anchor.hash, terminal.hash, blocks.len()).abi_calldata;
        ProvingContext {
            rollup_id: 1,
            from_block: blocks[0].number,
            to_block: terminal.number,
            anchor,
            batch: eez_protocol::abi::postAndVerifyBatchCall::abi_decode(&calldata)
                .unwrap()
                .batch,
            blocks,
            l1_context: None,
            blobs: Vec::new(),
            verification_key: None,
        }
    }

    #[tokio::test]
    async fn remote_client_recovers_from_server_progress_rewind_and_session_loss() {
        let validations = Arc::new(AtomicUsize::new(0));
        let state = state(Arc::clone(&validations));
        let attester = state.attester.address();
        let service = ProveSvc::new(state, limits());
        let runtime = Arc::clone(&service.sessions);
        let server = TestServer::with_service(service).await;
        let prover = RemoteProver::new(&server.endpoint, attester);
        let anchor = ProvingAnchor {
            number: 10,
            hash: B256::repeat_byte(0x11),
            state_root: B256::repeat_byte(0x55),
        };
        let first = remote_block(11, anchor.hash, 0x11);
        let second = remote_block(12, first.hash, 0x12);
        let third = remote_block(13, second.hash, 0x13);
        prover.prevalidate(1, anchor, first.clone()).await.unwrap();
        let id = *runtime
            .registry
            .lock()
            .await
            .sessions
            .keys()
            .next()
            .unwrap();
        let session = runtime.session(id).await.unwrap();
        let bound = BoundSession {
            id,
            epoch: session.lock().await.epoch,
        };

        // Simulate a completed Block whose response RemoteProver never observed.
        runtime
            .validate_block(bound, block_after(12, first.hash, 0x12))
            .await
            .unwrap();
        prover.prevalidate(1, anchor, second.clone()).await.unwrap();
        assert_eq!(session.lock().await.tip().hash, second.hash);
        assert_eq!(validations.load(Ordering::SeqCst), 2);

        // A competing attachment fences the live transport. Its stale request
        // must fail; retrying starts afresh and backfills the selected branch.
        let bound = BoundSession {
            id,
            epoch: session.lock().await.epoch,
        };
        runtime.rewind(bound, first.hash).await.unwrap();
        let context = remote_context(anchor, vec![first, second, third.clone()]);
        assert_eq!(
            prover
                .prove(context.clone())
                .await
                .unwrap_err()
                .retryable_kind(),
            Some(eez_prover::RetryableProverError::Aborted),
        );
        assert_eq!(prover.prove(context.clone()).await.unwrap().len(), 65);
        assert!(
            runtime
                .registry
                .lock()
                .await
                .sessions
                .values()
                .any(|session| session
                    .try_lock()
                    .is_ok_and(|session| session.tip().hash == third.hash))
        );
        assert_eq!(validations.load(Ordering::SeqCst), 3);

        // Lost retained session state produces NotFound without a session binding.
        *runtime.registry.lock().await = Registry::default();
        assert_eq!(prover.prove(context).await.unwrap().len(), 65);
        let registry = runtime.registry.lock().await;
        assert_eq!(registry.sessions.len(), 1);
        assert!(!registry.sessions.contains_key(&id));
        assert_eq!(
            validations.load(Ordering::SeqCst),
            3,
            "backfill must reuse the backend cache"
        );
    }

    #[tokio::test]
    async fn consecutive_full_windows_keep_the_session_and_enforce_each_quota() {
        let anchor = ProvingAnchor {
            number: 10,
            hash: B256::repeat_byte(0x11),
            state_root: B256::repeat_byte(0x55),
        };
        let mut blocks = Vec::new();
        let mut parent = anchor.hash;
        for number in 11..=16 {
            let mut block = remote_block(number, parent, number as u8);
            // Keep the payload quota above the Finalize frame's decoding limit.
            block.witness.state[0] = vec![0x44; 2048].into();
            parent = block.hash;
            blocks.push(block);
        }
        for quota in ["blocks", "payload", "witness"] {
            let mut limits = limits();
            match quota {
                "blocks" => limits.max_blocks = 2,
                "payload" => {
                    limits.max_payload_bytes = blocks
                        .chunks(2)
                        .map(|pair| {
                            pair.iter()
                                .map(|block| {
                                    let mut wire = block_after(
                                        block.number,
                                        block.parent_hash,
                                        block.number as u8,
                                    )
                                    .data
                                    .unwrap();
                                    wire.witness.as_mut().unwrap().state[0] =
                                        block.witness.state[0].to_vec();
                                    wire.encoded_len()
                                })
                                .sum()
                        })
                        .max()
                        .unwrap();
                }
                "witness" => limits.max_witness_items = 2,
                _ => unreachable!(),
            }
            let state = state(Arc::new(AtomicUsize::new(0)));
            let attester = state.attester.address();
            let service = ProveSvc::new(state, limits);
            let runtime = Arc::clone(&service.sessions);
            let server = TestServer::with_service(service).await;
            let prover = RemoteProver::new(&server.endpoint, attester);
            let mut predecessor = anchor;
            for (batch_index, pair) in blocks.chunks(2).enumerate() {
                for block in pair {
                    prover
                        .prevalidate(1, predecessor, block.clone())
                        .await
                        .unwrap();
                }
                if batch_index == 1 {
                    // Retention is not permission to prove two windows at once.
                    let id = *runtime
                        .registry
                        .lock()
                        .await
                        .sessions
                        .keys()
                        .next()
                        .unwrap();
                    let epoch = runtime.session(id).await.unwrap().lock().await.epoch;
                    let error = runtime
                        .finalize(
                            BoundSession { id, epoch },
                            eez_control_rpc::v1::Finalize {
                                from_block: 11,
                                to_block: 14,
                                terminal_hash: pair[1].hash.to_vec(),
                                settlement: Some(post_batch(anchor.hash, pair[1].hash, 4)),
                            },
                        )
                        .await
                        .unwrap_err();
                    assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{quota}");
                    // Malformed settlement is not a request to reset the session.
                    let mut malformed = remote_context(predecessor, pair.to_vec());
                    malformed.batch.callData = Bytes::new();
                    let error = prover.prove(malformed).await.unwrap_err();
                    assert!(
                        error.to_string().contains("invalid batch callData"),
                        "{error}"
                    );
                    assert_eq!(runtime.registry.lock().await.sessions.len(), 1, "{quota}");
                }
                assert_eq!(
                    prover
                        .prove(remote_context(predecessor, pair.to_vec()))
                        .await
                        .unwrap()
                        .len(),
                    65,
                );
                assert_eq!(runtime.registry.lock().await.sessions.len(), 1, "{quota}");
                predecessor = ProvingAnchor {
                    number: pair[1].number,
                    hash: pair[1].hash,
                    state_root: B256::repeat_byte(pair[1].number as u8),
                };
            }
        }
    }

    #[tokio::test]
    async fn retained_quota_survives_retries_and_rewind_without_becoming_unbounded() {
        let mut limits = limits();
        limits.max_blocks = 2;
        let runtime = SessionRuntime::new(state(Arc::new(AtomicUsize::new(0))), limits);
        let (mut bound, _) = runtime.begin(begin()).await.unwrap();
        let first = block_after(11, B256::repeat_byte(0x11), 0x11);
        let first_hash = B256::from_slice(&first.data.as_ref().unwrap().hash);
        let second = block_after(12, first_hash, 0x12);
        let second_hash = B256::from_slice(&second.data.as_ref().unwrap().hash);
        let third = block_after(13, second_hash, 0x13);
        let third_hash = B256::from_slice(&third.data.as_ref().unwrap().hash);
        let fourth = block_after(14, third_hash, 0x14);
        let fourth_hash = B256::from_slice(&fourth.data.as_ref().unwrap().hash);
        runtime.validate_block(bound, first.clone()).await.unwrap();
        runtime.validate_block(bound, second.clone()).await.unwrap();
        let finalize = eez_control_rpc::v1::Finalize {
            from_block: 11,
            to_block: 12,
            terminal_hash: second_hash.to_vec(),
            settlement: Some(post_batch(B256::repeat_byte(0x11), second_hash, 2)),
        };
        runtime.finalize(bound, finalize.clone()).await.unwrap();
        runtime.validate_block(bound, third).await.unwrap();
        runtime.validate_block(bound, fourth.clone()).await.unwrap();
        // Re-proving an old window does not grant a third window of storage.
        runtime.finalize(bound, finalize).await.unwrap();
        assert_eq!(
            runtime
                .validate_block(bound, block_after(15, fourth_hash, 0x15))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted
        );

        // Rewinding into proved history charges the replacement suffix afresh.
        bound = runtime.rewind(bound, first_hash).await.unwrap().0;
        let replacement = block_after(12, first_hash, 0x99);
        let replacement_hash = B256::from_slice(&replacement.data.as_ref().unwrap().hash);
        runtime.validate_block(bound, replacement).await.unwrap();
        let next = block_after(13, replacement_hash, 0x98);
        let next_hash = B256::from_slice(&next.data.as_ref().unwrap().hash);
        runtime.validate_block(bound, next).await.unwrap();
        assert_eq!(
            runtime
                .validate_block(bound, block_after(14, next_hash, 0x97))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted
        );
        // Rewind to the original anchor also removes the retained allowance.
        bound = runtime
            .rewind(bound, B256::repeat_byte(0x11))
            .await
            .unwrap()
            .0;
        runtime.validate_block(bound, first).await.unwrap();
        runtime.validate_block(bound, second).await.unwrap();
        assert_eq!(
            runtime
                .validate_block(bound, block_after(13, second_hash, 0x13))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted
        );

        let session = runtime.session(bound.id).await.unwrap();
        let session = session.lock().await;
        for (from, to, code) in [
            (0, 12, tonic::Code::InvalidArgument),
            (12, 11, tonic::Code::InvalidArgument),
            (10, 9, tonic::Code::InvalidArgument),
            (10, 12, tonic::Code::OutOfRange),
            (11, 13, tonic::Code::FailedPrecondition),
        ] {
            assert_eq!(
                session
                    .select_window(
                        &eez_control_rpc::v1::Finalize {
                            from_block: from,
                            to_block: to,
                            ..Default::default()
                        },
                        second_hash,
                        limits
                    )
                    .unwrap_err()
                    .code(),
                code,
                "{from}..={to}"
            );
        }
    }

    #[tokio::test]
    async fn remote_client_leaves_rewind_and_anchor_promotion_to_the_server() {
        let validations = Arc::new(AtomicUsize::new(0));
        let state = state(Arc::clone(&validations));
        let attester = state.attester.address();
        let service = ProveSvc::new(state, limits());
        let runtime = Arc::clone(&service.sessions);
        let server = TestServer::with_service(service).await;
        let prover = RemoteProver::new(&server.endpoint, attester);
        let anchor = ProvingAnchor {
            number: 10,
            hash: B256::repeat_byte(0x11),
            state_root: B256::repeat_byte(0x55),
        };
        let first = remote_block(11, anchor.hash, 0x11);
        let second = remote_block(12, first.hash, 0x12);
        let third = remote_block(13, second.hash, 0x13);
        for block in [&first, &second, &third] {
            prover.prevalidate(1, anchor, block.clone()).await.unwrap();
        }
        let id = *runtime
            .registry
            .lock()
            .await
            .sessions
            .keys()
            .next()
            .unwrap();
        let session = runtime.session(id).await.unwrap();
        let promoted = ProvingAnchor {
            number: 11,
            hash: first.hash,
            state_root: B256::repeat_byte(0x11),
        };
        prover
            .prove(remote_context(
                promoted,
                vec![second.clone(), third.clone()],
            ))
            .await
            .unwrap();
        assert_eq!(session.lock().await.anchor.hash, promoted.hash);

        // A delayed prevalidation must leave newer acknowledged progress intact.
        prover
            .prevalidate(1, promoted, second.clone())
            .await
            .unwrap();
        assert_eq!(session.lock().await.tip().hash, third.hash);
        {
            let session = session.lock().await;
            // The promoted anchor retains its root, not Begin's.
            assert_eq!(session.anchor.state_root, promoted.state_root);
            assert_eq!(
                session.blocks[0].validated.pre_state_root(),
                promoted.state_root
            );
        }
        prover
            .prevalidate(1, promoted, third.clone())
            .await
            .unwrap();
        assert_eq!(validations.load(Ordering::SeqCst), 3);

        // Replace a suffix whose hash disagrees with the server's current tip.
        let replacement = remote_block(13, second.hash, 0x99);
        prover
            .prevalidate(1, promoted, replacement.clone())
            .await
            .unwrap();
        assert_eq!(session.lock().await.tip().hash, third.hash);
        prover
            .prove(remote_context(promoted, vec![second, replacement.clone()]))
            .await
            .unwrap();
        assert_eq!(session.lock().await.tip().hash, replacement.hash);
        assert_eq!(session.lock().await.blocks.len(), 2);
        assert_eq!(validations.load(Ordering::SeqCst), 4);

        // The old anchor was pruned by Finalize. A request needing it starts anew.
        prover
            .prove(remote_context(anchor, vec![first]))
            .await
            .unwrap();
        assert_eq!(runtime.registry.lock().await.sessions.len(), 2);
        assert_eq!(validations.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn invalid_blocks_leave_the_session_unchanged_without_backend_execution() {
        for defect in [
            "missing data",
            "short hash",
            "long hash",
            "short parent hash",
            "long parent hash",
            "missing witness",
            "wrong number",
            "wrong parent",
        ] {
            let validations = Arc::new(AtomicUsize::new(0));
            let runtime = SessionRuntime::new(state(Arc::clone(&validations)), limits());
            let (bound, _) = runtime.begin(begin()).await.unwrap();
            let mut submitted = block();
            let data = submitted.data.as_mut().unwrap();
            match defect {
                "missing data" => submitted.data = None,
                "short hash" => data.hash.truncate(31),
                "long hash" => data.hash.push(0),
                "short parent hash" => data.parent_hash.truncate(31),
                "long parent hash" => data.parent_hash.push(0),
                "missing witness" => data.witness = None,
                "wrong number" => data.number += 1,
                "wrong parent" => data.parent_hash = vec![0xff; 32],
                _ => unreachable!(),
            }
            let error = runtime.validate_block(bound, submitted).await.unwrap_err();
            let expected_code = match defect {
                "wrong number" | "wrong parent" => tonic::Code::FailedPrecondition,
                _ => tonic::Code::InvalidArgument,
            };
            assert_eq!(error.code(), expected_code, "{defect}");
            assert_eq!(validations.load(Ordering::SeqCst), 0, "{defect}");
            {
                let session = runtime.session(bound.id).await.unwrap();
                let session = session.lock().await;
                assert!(session.blocks.is_empty(), "{defect}");
                assert_eq!(session.tip(), session.anchor, "{defect}");
            }

            // A rejected request must not consume quota or poison the next valid submission.
            let validated = runtime.validate_block(bound, block()).await.unwrap();
            assert_eq!(validated.number, 11, "{defect}");
            assert_eq!(validations.load(Ordering::SeqCst), 1, "{defect}");
        }
    }

    #[tokio::test]
    async fn cached_blocks_must_extend_the_receiving_sessions_exact_parent() {
        let validations = Arc::new(AtomicUsize::new(0));
        let runtime = SessionRuntime::new(state(Arc::clone(&validations)), limits());
        let begin = begin();
        let (source, _) = runtime.begin(begin.clone()).await.unwrap();
        runtime.validate_block(source, block()).await.unwrap();

        for defect in ["number", "hash", "state root"] {
            let mut other_begin = begin.clone();
            match defect {
                "number" => other_begin.anchor_number -= 1,
                "hash" => other_begin.anchor_hash = vec![0xff; 32],
                "state root" => other_begin.anchor_state_root = vec![0xff; 32],
                _ => unreachable!(),
            }
            let (receiver, _) = runtime.begin(other_begin).await.unwrap();
            let error = runtime.validate_block(receiver, block()).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{defect}");
            let session = runtime.session(receiver.id).await.unwrap();
            let session = session.lock().await;
            assert!(session.blocks.is_empty(), "{defect}");
            assert_eq!(session.tip(), session.anchor, "{defect}");
        }
        assert_eq!(validations.load(Ordering::SeqCst), 1);

        let (receiver, _) = runtime.begin(begin).await.unwrap();
        assert!(
            runtime
                .validate_block(receiver, block())
                .await
                .unwrap()
                .reused
        );
        assert_eq!(validations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn rewind_during_execution_prevents_the_old_append() {
        let validations = Arc::new(AtomicUsize::new(0));
        let runtime = SessionRuntime::new(
            state_with_delay(Arc::clone(&validations), Duration::from_millis(100)),
            limits(),
        );
        let (bound, _) = runtime.begin(begin()).await.unwrap();
        let work = {
            let runtime = Arc::clone(&runtime);
            tokio::spawn(async move { runtime.validate_block(bound, block()).await })
        };
        timeout(Duration::from_secs(1), async {
            while validations.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let (rewound, _) = runtime
            .rewind(bound, B256::repeat_byte(0x11))
            .await
            .unwrap();
        assert_eq!(
            work.await.unwrap().unwrap_err().code(),
            tonic::Code::Aborted
        );
        assert!(
            runtime
                .session(bound.id)
                .await
                .unwrap()
                .lock()
                .await
                .blocks
                .is_empty()
        );
        assert!(
            runtime
                .validate_block(rewound, block())
                .await
                .unwrap()
                .reused
        );
        assert_eq!(validations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn duplicate_sync_block_refreshes_witness_and_replaces_its_charge() {
        let validations = Arc::new(AtomicUsize::new(0));
        let mut limits = limits();
        limits.max_witness_items = 2;
        let runtime = SessionRuntime::new(state(validations.clone()), limits);
        let (bound, _) = runtime.begin(begin()).await.unwrap();
        runtime.validate_block(bound, block()).await.unwrap();
        let replacement = |codes| {
            let mut block = block();
            block.data.as_mut().unwrap().witness.as_mut().unwrap().codes = codes;
            block
        };
        runtime
            .validate_block(bound, replacement(vec![vec![42]]))
            .await
            .unwrap();
        assert_eq!(
            runtime
                .validate_block(bound, replacement(vec![vec![42], vec![43]]))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted
        );
        let session = runtime.session(bound.id).await.unwrap();
        let guard = session.lock().await;
        assert_eq!(guard.blocks.len(), 1);
        assert_eq!(guard.blocks[0].witness_items, 2);
        assert_eq!(
            guard.blocks[0].witness.as_ref().unwrap().codes[0].as_ref(),
            &[42]
        );
        assert_eq!(validations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn backend_cache_hits_keep_each_sessions_own_submission_charges() {
        let small = block();
        let next = block_after(12, B256::repeat_byte(0x22), 0x12);
        let mut large = small.clone();
        large
            .data
            .as_mut()
            .unwrap()
            .witness
            .as_mut()
            .unwrap()
            .codes
            .push(vec![0x77; 100]);
        for quota in ["payload", "witness"] {
            let mut limits = limits();
            limits.max_blocks = 2;
            match quota {
                "payload" => {
                    limits.max_payload_bytes = small.data.as_ref().unwrap().encoded_len()
                        + next.data.as_ref().unwrap().encoded_len();
                }
                "witness" => limits.max_witness_items = 2,
                _ => unreachable!(),
            }
            let runtime = SessionRuntime::new(state(Arc::new(AtomicUsize::new(0))), limits);
            let (a, _) = runtime.begin(begin()).await.unwrap();
            let (b, _) = runtime.begin(begin()).await.unwrap();
            runtime.validate_block(a, small.clone()).await.unwrap();
            assert!(
                runtime
                    .validate_block(b, large.clone())
                    .await
                    .unwrap()
                    .reused
            );
            runtime.validate_block(a, small.clone()).await.unwrap();

            // The duplicate costs nothing; the cache hit still charges B's larger witness.
            runtime.validate_block(a, next.clone()).await.unwrap();
            assert_eq!(
                runtime
                    .validate_block(b, next.clone())
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::ResourceExhausted,
                "{quota}"
            );
        }
    }

    #[tokio::test]
    async fn eviction_skips_connected_sessions_and_preserves_creation_order() {
        let runtime = SessionRuntime::new(state(Arc::new(AtomicUsize::new(0))), limits());
        let begin = begin();
        let mut sessions = Vec::new();
        for _ in 0..MAX_RETAINED_SESSIONS {
            sessions.push(runtime.begin(begin.clone()).await.unwrap().0);
        }
        assert_eq!(
            runtime.begin(begin.clone()).await.unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );

        // Set up two disconnected candidates in reverse creation order.
        for index in [8, 5] {
            runtime
                .session(sessions[index].id)
                .await
                .unwrap()
                .lock()
                .await
                .connected = false;
        }
        let (replacement, _) = runtime.begin(begin.clone()).await.unwrap();
        assert!(runtime.session(sessions[5].id).await.is_err());
        assert!(runtime.session(sessions[8].id).await.is_ok());
        assert!(runtime.session(sessions[0].id).await.is_ok());
        assert!(
            runtime
                .session(replacement.id)
                .await
                .unwrap()
                .lock()
                .await
                .connected
        );
        assert_eq!(
            runtime.registry.lock().await.sessions.len(),
            MAX_RETAINED_SESSIONS
        );

        // Resuming the remaining candidate must protect it from eviction.
        let (resumed, _) = runtime.resume(sessions[8].id, None).await.unwrap();
        assert_ne!(resumed.epoch, sessions[8].epoch);
        assert!(
            runtime
                .session(resumed.id)
                .await
                .unwrap()
                .lock()
                .await
                .connected
        );
        assert_eq!(
            runtime.begin(begin).await.unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
    }

    #[tokio::test]
    async fn stream_teardown_disconnects_only_the_current_session_epoch() {
        let service = ProveSvc::new(
            state(Arc::new(AtomicUsize::new(0))),
            limits_with_timeouts(Duration::from_secs(5), Duration::from_secs(1)),
        );
        let runtime = Arc::clone(&service.sessions);
        let server = TestServer::with_service(service).await;
        let mut client = server.client().await;
        let (old_requests, mut old_responses) = open_stream(
            &mut client,
            ClientFrame {
                session_id: Vec::new(),
                request_id: 1,
                epoch: 0,
                kind: Some(client_frame::Kind::Begin(begin())),
            },
        )
        .await;
        let original = old_responses.message().await.unwrap().unwrap();
        assert!(matches!(original.kind, Some(server_frame::Kind::Ready(_))));
        let session = runtime
            .session(B256::from_slice(&original.session_id))
            .await
            .unwrap();
        assert!(session.lock().await.connected);

        let (requests, mut responses) = open_stream(
            &mut client,
            ClientFrame {
                session_id: original.session_id.clone(),
                request_id: 2,
                epoch: 0,
                kind: Some(client_frame::Kind::Resume(Default::default())),
            },
        )
        .await;
        let resumed = responses.message().await.unwrap().unwrap();
        assert!(matches!(resumed.kind, Some(server_frame::Kind::Ready(_))));
        assert_ne!(resumed.epoch, original.epoch);
        assert_eq!(runtime.active_streams.load(Ordering::Acquire), 2);

        // End the old stream only after the new attachment has succeeded.
        drop(old_requests);
        assert!(old_responses.message().await.unwrap().is_none());
        timeout(Duration::from_secs(1), async {
            while runtime.active_streams.load(Ordering::Acquire) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        {
            let session = session.lock().await;
            assert_eq!(session.epoch, resumed.epoch);
            assert!(
                session.connected,
                "stale teardown must not detach the resumed stream"
            );
        }

        requests
            .send(ClientFrame {
                session_id: resumed.session_id,
                request_id: 3,
                epoch: resumed.epoch,
                kind: Some(client_frame::Kind::Rewind(eez_control_rpc::v1::Rewind {
                    ancestor_hash: vec![0x11; 32],
                })),
            })
            .await
            .unwrap();
        let rewound = responses.message().await.unwrap().unwrap();
        assert!(matches!(rewound.kind, Some(server_frame::Kind::Ready(_))));
        assert_ne!(rewound.epoch, resumed.epoch);
        assert!(session.lock().await.connected);

        drop(requests);
        assert!(responses.message().await.unwrap().is_none());
        timeout(Duration::from_secs(1), runtime.wait_until_idle())
            .await
            .unwrap();
        {
            let session = session.lock().await;
            assert_eq!(session.epoch, rewound.epoch);
            assert!(
                !session.connected,
                "current teardown must detach the session"
            );
        }
        drop(server);
    }

    #[tokio::test]
    async fn cancelling_one_session_does_not_prevent_backend_cache_reuse() {
        let validations = Arc::new(AtomicUsize::new(0));
        let runtime = SessionRuntime::new(state(Arc::clone(&validations)), limits());
        let begin = begin();
        let (a, _) = runtime.begin(begin.clone()).await.unwrap();
        let (b, _) = runtime.begin(begin).await.unwrap();
        let first = {
            let runtime = Arc::clone(&runtime);
            tokio::spawn(async move { runtime.validate_block(a, block()).await })
        };
        // Cancel after execution starts so the test exercises cache publication after cancellation.
        timeout(Duration::from_secs(1), async {
            while validations.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut bound = Some(a);
        let (_, closed) = runtime
            .handle_frame(
                &mut bound,
                ClientFrame {
                    session_id: a.id.to_vec(),
                    request_id: 3,
                    epoch: a.epoch,
                    kind: Some(client_frame::Kind::Cancel(eez_control_rpc::v1::Cancel {})),
                },
            )
            .await
            .unwrap();
        assert!(closed);
        let _ = first.await.unwrap(); // A cancelled session must not stop backend cache publication.
        let survivor = runtime.validate_block(b, block()).await.unwrap();
        assert!(survivor.reused);
        assert_eq!(validations.load(Ordering::SeqCst), 1);
        assert!(runtime.session(a.id).await.is_err());
        assert_eq!(
            runtime.session(b.id).await.unwrap().lock().await.tip().hash,
            B256::repeat_byte(0x22)
        );
    }

    #[tokio::test]
    async fn invalid_posting_context_preserves_session_before_a_valid_retry() {
        let runtime = SessionRuntime::new(
            state_with_delay(Arc::new(AtomicUsize::new(0)), Duration::ZERO),
            limits(),
        );
        let (bound, _) = runtime.begin(begin()).await.unwrap();
        let input = block_after(11, B256::repeat_byte(0x11), 0x33);
        let hash = B256::from_slice(&input.data.as_ref().unwrap().hash);
        runtime.validate_block(bound, input).await.unwrap();
        let mut settlement = post_batch(B256::repeat_byte(0x11), hash, 1);
        let mut batch =
            eez_protocol::abi::postAndVerifyBatchCall::abi_decode(&settlement.abi_calldata)
                .unwrap()
                .batch;
        batch.blockNumber = u64::MAX;
        settlement.abi_calldata = eez_protocol::entries::encode_postbatch(&batch);
        settlement.posting_context = Some(eez_control_rpc::v1::L1PostingContext {
            parent_hash: vec![0x99; 32],
            target_timestamp: 0x33,
            ..Default::default()
        });
        let finalize = eez_control_rpc::v1::Finalize {
            from_block: 11,
            to_block: 11,
            terminal_hash: hash.to_vec(),
            settlement: Some(settlement),
        };
        let session = runtime.session(bound.id).await.unwrap();
        let cancellation = session.lock().await.cancellation.clone();
        for case in [
            "chain id",
            "parent number",
            "zero parent",
            "short parent",
            "long parent",
            "zero timestamp",
            "mismatched timestamp",
        ] {
            let mut invalid = finalize.clone();
            let context = invalid
                .settlement
                .as_mut()
                .unwrap()
                .posting_context
                .as_mut()
                .unwrap();
            match case {
                "chain id" => context.chain_id = 1,
                "parent number" => context.parent_number = 1,
                "zero parent" => context.parent_hash.fill(0),
                "short parent" => context.parent_hash.truncate(31),
                "long parent" => context.parent_hash.push(0),
                "zero timestamp" => context.target_timestamp = 0,
                "mismatched timestamp" => context.target_timestamp += 1,
                _ => unreachable!(),
            }
            assert_eq!(
                runtime.finalize(bound, invalid).await.unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "{case}",
            );
            assert!(
                !cancellation.is_cancelled(),
                "{case}: replaced cancellation token"
            );
            let session = session.lock().await;
            assert_eq!(session.anchor.number, 10, "{case}");
            assert_eq!(session.tip().hash, hash, "{case}");
            assert_eq!(session.blocks.len(), 1, "{case}");
            assert_eq!(session.proved_through, 10, "{case}");
            assert_eq!(session.epoch, bound.epoch, "{case}");
        }
        // A valid live retry still signs without Resume/Rewind or revalidation.
        assert_eq!(
            runtime.finalize(bound, finalize).await.unwrap().proof.len(),
            65
        );
        assert!(cancellation.is_cancelled());
        assert_eq!(session.lock().await.proved_through, 11);
    }

    #[tokio::test]
    async fn finalize_deadline_allows_retry_in_the_same_epoch() {
        let runtime = SessionRuntime::new(
            state_with_delays(Arc::new(AtomicUsize::new(0)), Duration::ZERO, 100),
            limits_with_timeouts(Duration::from_secs(1), Duration::from_millis(30)),
        );
        let (bound, _) = runtime.begin(begin()).await.unwrap();
        let input = block_after(11, B256::repeat_byte(0x11), 0x33);
        let hash = B256::from_slice(&input.data.as_ref().unwrap().hash);
        runtime.validate_block(bound, input).await.unwrap();
        let finalize = eez_control_rpc::v1::Finalize {
            from_block: 11,
            to_block: 11,
            terminal_hash: hash.to_vec(),
            settlement: Some(post_batch(B256::repeat_byte(0x11), hash, 1)),
        };
        assert_eq!(
            runtime
                .finalize(bound, finalize.clone())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::DeadlineExceeded
        );
        // No Resume/Rewind: the rejected attempt must not poison this binding.
        assert_eq!(
            runtime.finalize(bound, finalize).await.unwrap().proof.len(),
            65
        );
    }

    #[tokio::test]
    async fn pending_requests_are_bounded_before_validation() {
        for quota in ["count", "bytes", "witness items"] {
            let validations = Arc::new(AtomicUsize::new(0));
            let mut limits = limits_with_timeouts(Duration::from_secs(5), Duration::from_secs(5));
            limits.max_blocks = if quota == "count" { 1 } else { 100 };
            limits.max_payload_bytes = 4096;
            if quota == "witness items" {
                limits.max_witness_items = 2;
            }
            let server = TestServer::with_service(ProveSvc::new(
                state_with_delay(Arc::clone(&validations), Duration::from_secs(4)),
                limits,
            ))
            .await;
            let mut client = server.client().await;
            let (requests, mut responses) = open_stream(
                &mut client,
                ClientFrame {
                    request_id: 1,
                    kind: Some(client_frame::Kind::Begin(begin())),
                    ..Default::default()
                },
            )
            .await;
            let ready = responses.message().await.unwrap().unwrap();
            let mut frame = ClientFrame {
                session_id: ready.session_id,
                epoch: ready.epoch,
                request_id: 2,
                kind: Some(client_frame::Kind::Block(block())),
            };
            requests.send(frame.clone()).await.unwrap();
            timeout(Duration::from_secs(1), async {
                while validations.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            if quota == "bytes" {
                let Some(client_frame::Kind::Block(block)) = frame.kind.as_mut() else {
                    unreachable!()
                };
                block
                    .data
                    .as_mut()
                    .unwrap()
                    .witness
                    .as_mut()
                    .unwrap()
                    .codes
                    .push(vec![0; 3000]);
            }
            for id in 3..=5 {
                frame.request_id = id;
                requests.send(frame.clone()).await.unwrap();
            }
            let error = timeout(Duration::from_secs(1), responses.message())
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{quota}");
            assert_eq!(
                validations.load(Ordering::SeqCst),
                1,
                "queued frames never execute"
            );
        }
    }

    #[tokio::test]
    async fn pipelined_backfill_rejects_a_gap_and_signs_the_corrected_suffix() {
        let mut limits = limits();
        limits.max_blocks = 12;
        let validations = Arc::new(AtomicUsize::new(0));
        let server =
            TestServer::with_service(ProveSvc::new(state(validations.clone()), limits)).await;
        let mut client = server.client().await;
        let (requests, mut responses) = open_stream(
            &mut client,
            ClientFrame {
                request_id: 1,
                kind: Some(client_frame::Kind::Begin(begin())),
                ..Default::default()
            },
        )
        .await;
        let anchor = B256::repeat_byte(0x11);
        let mut parent = anchor;
        let mut blocks = Vec::new();
        for number in 11..=22 {
            let block = block_after(number, parent, number as u8);
            parent = B256::from_slice(&block.data.as_ref().unwrap().hash);
            blocks.push(block);
        }
        let finalize = client_frame::Kind::Finalize(eez_control_rpc::v1::Finalize {
            from_block: 11,
            to_block: 22,
            terminal_hash: parent.to_vec(),
            settlement: Some(post_batch(anchor, parent, blocks.len())),
        });
        let mut submitted = blocks.clone();
        submitted[8] = block_after(19, B256::repeat_byte(0xee), 19);
        for (i, kind) in submitted
            .into_iter()
            .map(client_frame::Kind::Block)
            .chain([finalize.clone()])
            .enumerate()
        {
            requests
                .send(ClientFrame {
                    request_id: 2 + i as u64,
                    kind: Some(kind),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let ready = responses.message().await.unwrap().unwrap();
        assert!(matches!(ready.kind, Some(server_frame::Kind::Ready(_))));
        let last_valid = blocks[7].data.as_ref().unwrap();
        for i in 0..=blocks.len() {
            let response = responses.message().await.unwrap().unwrap();
            assert_eq!(response.request_id, 2 + i as u64);
            assert_eq!(
                (&response.session_id, response.epoch),
                (&ready.session_id, ready.epoch)
            );
            if i < 8 {
                assert!(
                    matches!(response.kind, Some(server_frame::Kind::Validated(v)) if v.number == 11 + i as u64)
                );
            } else {
                assert!(
                    matches!(response.kind, Some(server_frame::Kind::Rejected(r))
                    if r.validated_through == last_valid.number && r.validated_hash == last_valid.hash)
                );
            }
        }
        assert_eq!(validations.load(Ordering::SeqCst), 8);
        // Retry the four dependent blocks and Finalize on the same checked prefix.
        for (i, kind) in blocks
            .into_iter()
            .skip(8)
            .map(client_frame::Kind::Block)
            .chain([finalize])
            .enumerate()
        {
            requests
                .send(ClientFrame {
                    request_id: 15 + i as u64,
                    epoch: ready.epoch,
                    session_id: ready.session_id.clone(),
                    kind: Some(kind),
                })
                .await
                .unwrap();
        }
        drop(requests);
        for id in 15..=19 {
            let response = responses.message().await.unwrap().unwrap();
            assert_eq!(response.request_id, id);
            if id == 19 {
                assert!(
                    matches!(response.kind, Some(server_frame::Kind::Proof(p)) if p.proof.len() == 65)
                );
            } else {
                assert!(
                    matches!(response.kind, Some(server_frame::Kind::Validated(v)) if v.number == id + 4)
                );
            }
        }
        assert!(responses.message().await.unwrap().is_none());
        assert_eq!(validations.load(Ordering::SeqCst), 12);
    }

    #[tokio::test]
    async fn rejected_control_does_not_discard_queued_blocks() {
        let service = ProveSvc::new(
            state_with_delay(Arc::new(AtomicUsize::new(0)), Duration::from_millis(100)),
            limits(),
        );
        let server = TestServer::with_service(service).await;
        let mut client = server.client().await;
        let (requests, mut responses) = open_stream(
            &mut client,
            ClientFrame {
                request_id: 1,
                kind: Some(client_frame::Kind::Block(block())),
                ..Default::default()
            },
        )
        .await;
        let rejected = timeout(Duration::from_secs(1), responses.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(rejected.request_id, 1);
        assert!(rejected.session_id.is_empty());
        assert!(matches!(
            rejected.kind,
            Some(server_frame::Kind::Rejected(_))
        ));
        requests
            .send(ClientFrame {
                request_id: 2,
                kind: Some(client_frame::Kind::Begin(begin())),
                ..Default::default()
            })
            .await
            .unwrap();
        let ready = responses.message().await.unwrap().unwrap();
        let first = block_after(11, B256::repeat_byte(0x11), 0x11);
        let hash = B256::from_slice(&first.data.as_ref().unwrap().hash);
        for (request_id, kind) in [
            (3, client_frame::Kind::Block(first)),
            (4, client_frame::Kind::Block(block_after(12, hash, 0x12))),
            (
                5,
                client_frame::Kind::Rewind(eez_control_rpc::v1::Rewind {
                    ancestor_hash: vec![0xff; 32],
                }),
            ),
        ] {
            requests
                .send(ClientFrame {
                    request_id,
                    session_id: ready.session_id.clone(),
                    epoch: ready.epoch,
                    kind: Some(kind),
                })
                .await
                .unwrap();
        }
        requests
            .send(ClientFrame {
                request_id: 6,
                kind: Some(client_frame::Kind::Block(block())),
                ..Default::default()
            })
            .await
            .unwrap();
        drop(requests);
        let mut validated = Vec::new();
        let mut rejections = Vec::new();
        while let Some(response) = timeout(Duration::from_secs(1), responses.message())
            .await
            .unwrap()
            .unwrap()
        {
            match response.kind {
                Some(server_frame::Kind::Validated(_)) => validated.push(response.request_id),
                Some(server_frame::Kind::Rejected(rejected)) => {
                    rejections.push((response.request_id, tonic::Code::from_i32(rejected.code)));
                }
                other => panic!("unexpected response: {other:?}"),
            }
        }
        assert_eq!(
            rejections,
            [
                (5, tonic::Code::FailedPrecondition),
                (6, tonic::Code::InvalidArgument)
            ]
        );
        assert_eq!(validated, [3, 4]);
    }

    #[tokio::test]
    async fn cancel_overtakes_in_flight_validation_and_no_old_response_follows() {
        let service = ProveSvc::new(
            state_with_delay(Arc::new(AtomicUsize::new(0)), Duration::from_millis(250)),
            limits(),
        );
        let server = TestServer::with_service(service).await;
        let mut client = server.client().await;
        let (requests, mut responses) = open_stream(
            &mut client,
            ClientFrame {
                session_id: Vec::new(),
                request_id: 1,
                epoch: 0,
                kind: Some(client_frame::Kind::Begin(begin())),
            },
        )
        .await;
        let ready = responses.message().await.unwrap().unwrap();
        assert!(matches!(ready.kind, Some(server_frame::Kind::Ready(_))));
        requests
            .send(ClientFrame {
                session_id: ready.session_id.clone(),
                request_id: 2,
                epoch: ready.epoch,
                kind: Some(client_frame::Kind::Block(block())),
            })
            .await
            .unwrap();
        requests
            .send(ClientFrame {
                session_id: ready.session_id,
                request_id: 3,
                epoch: ready.epoch,
                kind: Some(client_frame::Kind::Cancel(eez_control_rpc::v1::Cancel {})),
            })
            .await
            .unwrap();

        let cancelled = tokio::time::timeout(Duration::from_millis(100), responses.message())
            .await
            .expect("Cancel must not wait for block execution")
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.request_id, 3);
        assert!(matches!(
            cancelled.kind,
            Some(server_frame::Kind::Cancelled(_))
        ));
        assert!(responses.message().await.unwrap().is_none());
        drop(server);
    }

    #[tokio::test]
    async fn active_block_work_uses_the_request_deadline_not_the_stream_idle_timeout() {
        let service = ProveSvc::new(
            state_with_delay(Arc::new(AtomicUsize::new(0)), Duration::from_millis(100)),
            limits_with_timeouts(Duration::from_millis(20), Duration::from_secs(1)),
        );
        let server = TestServer::with_service(service).await;
        let mut client = server.client().await;
        let (requests, mut responses) = open_stream(
            &mut client,
            ClientFrame {
                session_id: Vec::new(),
                request_id: 1,
                epoch: 0,
                kind: Some(client_frame::Kind::Begin(begin())),
            },
        )
        .await;
        let ready = responses.message().await.unwrap().unwrap();
        requests
            .send(ClientFrame {
                session_id: ready.session_id,
                request_id: 2,
                epoch: ready.epoch,
                kind: Some(client_frame::Kind::Block(block())),
            })
            .await
            .unwrap();

        let validated = tokio::time::timeout(Duration::from_millis(500), responses.message())
            .await
            .expect("block must use the longer request deadline")
            .unwrap()
            .unwrap();
        assert_eq!(validated.request_id, 2);
        assert!(matches!(
            validated.kind,
            Some(server_frame::Kind::Validated(_))
        ));
        drop(requests);
        drop(server);
    }

    #[test]
    fn a_frame_cannot_name_another_streams_session() {
        let a = BoundSession {
            id: B256::repeat_byte(0x01),
            epoch: 4,
        };
        let b = B256::repeat_byte(0x02);
        let error = require_bound(Some(&a), b.as_slice(), a.epoch)
            .unwrap_err()
            .1;
        assert_eq!(error.code(), tonic::Code::PermissionDenied);
    }
}
