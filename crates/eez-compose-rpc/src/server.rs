//! The sequencer's side of `compose.v1`.

use std::{
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use alloy_primitives::{Address, B256};
use eez_control_rpc::compose::v1::{
    Acknowledgement, Answer, BlocksReply, BlocksRequest, Frame, SubmitReply, SubscribeRequest,
    Unit, Welcome,
    compose_server::{Compose, ComposeServer as ComposeService},
    frame,
};
use eez_control_rpc::presence::{self, WireError, hash, required};
use eez_seq_sig::Envelope;
use reth_storage_api::BlockReader;
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc, oneshot, watch},
};
use tokio_stream::{Stream, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, transport::server::TcpIncoming};
use tracing::{Level, event};

use crate::config::describe;
use crate::secret::Secret;
use crate::selection::TicketOut;
use crate::sessions::MAX_COMPOSERS;
use crate::{
    COMPOSE_VERSION, ComposeConfig, KEEPALIVE_INTERVAL, KEEPALIVE_TIMEOUT, LinkSecurity,
    MAX_BLOCKS_PER_REPLY, MAX_MESSAGE_BYTES, RemoteComposers, ServerTls,
};

/// Frames queued for one subscriber.
pub(crate) const SUBSCRIBER_QUEUE: usize = 64;

/// How long a writer waits for room in its subscriber's queue before it ends
/// the subscription.
const SEND_WAIT: Duration = Duration::from_secs(5);

/// Room for a block's field tag and length prefix in a `BlocksReply`.
const BLOCK_FIELD_OVERHEAD: usize = 16;

/// `Blocks` reads served at once: one for each composer a sequencer serves.
const MAX_BLOCKS_READS: usize = MAX_COMPOSERS;

type Frames = mpsc::Sender<Result<Frame, Status>>;

/// Serves `compose.v1`. A subscriber whose config matches gets a welcome, the
/// current signed head and then the newest head each time its writer finds
/// a newer one, and its session's tickets and frames, each subscription from
/// its own writer task and queue. `heads` keeps only the newest head, which
/// the writer reads once its queue has room: a head replaced before then is
/// skipped, and a subscriber that misses one fetches the blocks under the
/// next with `Blocks`, which reads `chain`.
#[derive(Debug, Clone)]
pub struct ComposeServer<P> {
    config: ComposeConfig,
    sequencer: Address,
    heads: watch::Receiver<Option<Envelope>>,
    chain: Arc<P>,
    composers: RemoteComposers,
    /// One permit for each `Blocks` read that may run.
    reads: Arc<Semaphore>,
}

impl<P> ComposeServer<P>
where
    P: BlockReader<Block = eez_primitives::Block> + Send + Sync + 'static,
{
    /// A server for the heads `sequencer` signs into `heads`.
    pub fn new(
        config: ComposeConfig,
        sequencer: Address,
        heads: watch::Receiver<Option<Envelope>>,
        chain: P,
        composers: RemoteComposers,
    ) -> Self {
        Self {
            config,
            sequencer,
            heads,
            chain: Arc::new(chain),
            composers,
            reads: Arc::new(Semaphore::new(MAX_BLOCKS_READS)),
        }
    }

    /// Serves on `listener`, with mutual TLS when `tls` is set, until the
    /// listener fails.
    ///
    /// # Errors
    ///
    /// The transport fails to accept connections.
    pub async fn serve(
        self,
        listener: TcpListener,
        tls: Option<ServerTls>,
    ) -> Result<(), tonic::transport::Error> {
        let service = ComposeService::new(self)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        let router = tonic::transport::Server::builder()
            .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
            .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
            .add_service(service);
        let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
        match tls {
            None => router.serve_with_incoming(incoming).await,
            Some(tls) => router.serve_with_incoming(tls.handshakes(incoming)).await,
        }
    }

    fn welcome(&self, numbering: u64) -> Frame {
        Frame {
            rollup_id: Some(self.config.rollup_id),
            kind: Some(frame::Kind::Welcome(Welcome {
                version: Some(COMPOSE_VERSION),
                sequencer: self.sequencer.to_vec(),
                instance: self.composers.instance().to_vec(),
                numbering: Some(numbering),
            })),
            seq: None,
        }
    }
}

/// Up to `count` blocks of `chain` from `from` down by hash, newest first, as
/// consensus RLP; fewer where the walk leaves the canonical chain, the only
/// one `chain` reads blocks from, or the message cap ends it.
fn blocks_back<P: BlockReader<Block = eez_primitives::Block>>(
    chain: &P,
    from: B256,
    count: u64,
) -> Result<Vec<Vec<u8>>, Status> {
    let mut blocks = Vec::new();
    let mut size = 0;
    let mut hash = from;
    while (blocks.len() as u64) < count {
        let Some(block) = chain
            .block_by_hash(hash)
            .map_err(|e| Status::internal(format!("reading block {hash}: {e}")))?
        else {
            break;
        };
        let rlp = alloy_rlp::encode(&block);
        size += rlp.len() + BLOCK_FIELD_OVERHEAD;
        if size > MAX_MESSAGE_BYTES {
            if blocks.is_empty() {
                return Err(Status::resource_exhausted(format!(
                    "block {hash} alone is {} bytes, above the {MAX_MESSAGE_BYTES}-byte message cap",
                    rlp.len()
                )));
            }
            break;
        }
        hash = block.header.parent_hash;
        blocks.push(rlp);
    }
    Ok(blocks)
}

#[tonic::async_trait]
impl<P> Compose for ComposeServer<P>
where
    P: BlockReader<Block = eez_primitives::Block> + Send + Sync + 'static,
{
    type SubscribeStream = FrameStream;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let remote = request.remote_addr();
        let link = if request.peer_certs().is_some() {
            LinkSecurity::MutualTls
        } else {
            LinkSecurity::Plaintext
        };
        let refuse = |status: Status| {
            event!(
                name: "eez.sequencer.composer.refused",
                Level::WARN,
                event_name = "eez.sequencer.composer.refused",
                remote = ?remote,
                code = ?status.code(),
                reason = status.message(),
                "refused a composer's subscription: {{reason}}",
            );
            status
        };
        let (version, composer) = ComposeConfig::from_request(request.get_ref())
            .map_err(|e| refuse(Status::invalid_argument(e.to_string())))?;
        let instance = Secret::from_wire(&request.get_ref().secret, "secret")
            .map_err(|e| refuse(Status::invalid_argument(e.to_string())))?
            .instance();
        let mismatches = self.config.mismatches(version, &composer);
        if !mismatches.is_empty() {
            return Err(refuse(Status::failed_precondition(describe(&mismatches))));
        }
        let subscribed = self
            .composers
            .subscribe(instance, &request.get_ref().name)
            .map_err(refuse)?;
        let name = subscribed.name.clone();
        let (frames, queue) = mpsc::channel(SUBSCRIBER_QUEUE);
        event!(
            name: "eez.sequencer.composer.connected",
            Level::INFO,
            event_name = "eez.sequencer.composer.connected",
            remote = ?remote,
            %instance,
            name,
            numbering = subscribed.numbering,
            %link,
            "composer {{name}} subscribed to the signed heads over {{link}}",
        );
        let subscription = subscribed.id;
        let writer = Writer {
            frames,
            heads: self.heads.clone(),
            tickets: subscribed.tickets,
            pushed: self.composers.pushed(),
            composers: self.composers.clone(),
            subscription,
            rollup_id: self.config.rollup_id,
            remote,
            last_head: None,
            waiting: None,
            sent_through: 0,
        };
        let composers = self.composers.clone();
        let welcome = self.welcome(subscribed.numbering);
        tokio::spawn(async move {
            writer.run(welcome).await;
            composers.unsubscribe(subscription);
        });
        Ok(Response::new(FrameStream {
            frames: ReceiverStream::new(queue),
            ended: Some(subscribed.ended),
            done: false,
        }))
    }

    async fn submit(&self, request: Request<Answer>) -> Result<Response<SubmitReply>, Status> {
        let reply = self.composers.answer(request.into_inner()).await?;
        Ok(Response::new(reply))
    }

    async fn acknowledge(
        &self,
        request: Request<Acknowledgement>,
    ) -> Result<Response<Unit>, Status> {
        let request = request.into_inner();
        let invalid = |e: WireError| Status::invalid_argument(e.to_string());
        let secret = Secret::from_wire(&request.secret, "secret").map_err(invalid)?;
        let sequencer = presence::instance(&request.sequencer_instance, "sequencer_instance")
            .map_err(invalid)?;
        let numbering = required(request.numbering, "numbering").map_err(invalid)?;
        let through = required(request.through, "through").map_err(invalid)?;
        self.composers
            .acknowledge(secret, sequencer, numbering, through)
            .map_err(Status::failed_precondition)?;
        Ok(Response::new(Unit {}))
    }

    async fn blocks(
        &self,
        request: Request<BlocksRequest>,
    ) -> Result<Response<BlocksReply>, Status> {
        let request = request.into_inner();
        let invalid = |e: WireError| Status::invalid_argument(e.to_string());
        let from = hash(&request.from_hash, "from_hash").map_err(invalid)?;
        let count = required(request.count, "count").map_err(invalid)?;
        if count == 0 {
            return Err(Status::invalid_argument("count is 0"));
        }
        let Ok(permit) = Arc::clone(&self.reads).try_acquire_owned() else {
            return Err(Status::resource_exhausted(format!(
                "{MAX_BLOCKS_READS} Blocks reads are running; ask again"
            )));
        };
        let (chain, count) = (Arc::clone(&self.chain), count.min(MAX_BLOCKS_PER_REPLY));
        // Up to 64 reads from the database: on a blocking task, which holds
        // the permit until they end.
        let blocks = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            blocks_back(chain.as_ref(), from, count)
        })
        .await
        .map_err(|error| Status::internal(format!("reading the blocks: {error}")))??;
        event!(
            name: "eez.sequencer.composer.blocks_served",
            Level::DEBUG,
            %from,
            count,
            served = blocks.len(),
            "served blocks to a composer",
        );
        Ok(Response::new(BlocksReply { blocks }))
    }
}

/// A subscription's frames. Once the subscription is ended it sends only the
/// reason, as ABORTED, and ends, dropping what is queued.
pub struct FrameStream {
    frames: ReceiverStream<Result<Frame, Status>>,
    /// Fires with the reason when the subscription is ended; `None` once it
    /// can no longer fire.
    ended: Option<oneshot::Receiver<String>>,
    /// The end was sent.
    done: bool,
}

impl std::fmt::Debug for FrameStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrameStream")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

impl Stream for FrameStream {
    type Item = Result<Frame, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if let Some(ended) = this.ended.as_mut() {
            match Pin::new(ended).poll(cx) {
                Poll::Ready(Ok(reason)) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(Status::aborted(reason))));
                }
                // Unsubscribed without being ended: what is queued still goes out.
                Poll::Ready(Err(_)) => this.ended = None,
                Poll::Pending => {}
            }
        }
        Pin::new(&mut this.frames).poll_next(cx)
    }
}

/// One subscription's writer: the welcome, then the newest signed head each
/// time it changes, the outcome and dispose frames, and each ticket after the
/// head of its parent and the frames pushed before it. It reads the head, or
/// the time a ticket has left, once the queue has room for the frame: a head
/// replaced before then is skipped, and a ticket that then waits unread in
/// the queue still states the time left when it was queued. A ticket whose
/// parent's head has not gone out, or that finds no room in the queue, by its
/// deadline is dropped, logged. A queue full for [`SEND_WAIT`] ends it.
struct Writer {
    frames: Frames,
    heads: watch::Receiver<Option<Envelope>>,
    tickets: mpsc::Receiver<TicketOut>,
    /// See [`RemoteComposers::pushed`].
    pushed: watch::Receiver<()>,
    composers: RemoteComposers,
    subscription: u64,
    rollup_id: u64,
    remote: Option<SocketAddr>,
    /// The block of the last head sent.
    last_head: Option<B256>,
    /// A ticket whose parent's head has not been sent yet.
    waiting: Option<TicketOut>,
    /// The last outcome or dispose frame sent.
    sent_through: u64,
}

impl Writer {
    async fn run(mut self, welcome: Frame) {
        if !self.send(welcome).await {
            return;
        }
        let mut head_changed = true;
        loop {
            if head_changed && !self.send_head().await {
                return;
            }
            if !self.send_frames().await {
                return;
            }
            if let Some(out) = self
                .waiting
                .take_if(|out| Some(out.ticket.parent.hash) == self.last_head)
                && !self.send_ticket(out).await
            {
                return;
            }
            head_changed = false;
            let withhold_at = self.waiting.as_ref().map(|out| out.deadline);
            tokio::select! {
                changed = self.heads.changed() => {
                    if changed.is_err() {
                        event!(
                            name: "eez.sequencer.composer.heads_closed",
                            Level::WARN,
                            event_name = "eez.sequencer.composer.heads_closed",
                            remote = ?self.remote,
                            "head store dropped; ending the subscription",
                        );
                        return;
                    }
                    head_changed = true;
                },
                Some(out) = self.tickets.recv() => {
                    if let Some(older) = self.waiting.replace(out) {
                        self.withheld(&older);
                    }
                }
                () = tokio::time::sleep_until(withhold_at.unwrap_or_else(tokio::time::Instant::now)),
                    if withhold_at.is_some() =>
                {
                    if let Some(out) = self.waiting.take() {
                        self.withheld(&out);
                    }
                }
                Ok(()) = self.pushed.changed() => {},
                () = self.frames.closed() => {
                    self.disconnected();
                    return;
                }
            }
        }
    }

    /// Sends the newest head, read once the queue has room for it; false once
    /// the subscription is over.
    async fn send_head(&mut self) -> bool {
        let Some(slot) = self.reserve().await else {
            return false;
        };
        let Some(envelope) = self.heads.borrow_and_update().clone() else {
            return true;
        };
        match eez_p2p::encode(&envelope) {
            Ok(bytes) => {
                slot.send(Ok(Frame {
                    rollup_id: Some(self.rollup_id),
                    kind: Some(frame::Kind::Head(bytes)),
                    seq: None,
                }));
                self.last_head = Some(envelope.head.block_hash);
            }
            Err(error) => event!(
                name: "eez.sequencer.composer.head_skipped",
                Level::WARN,
                event_name = "eez.sequencer.composer.head_skipped",
                remote = ?self.remote,
                number = envelope.head.number,
                %error,
                "signed head {{number}} not sent: {{error}}",
            ),
        }
        true
    }

    /// Sends the outcome and dispose frames not sent yet; false once the
    /// subscription is over or replaced.
    async fn send_frames(&mut self) -> bool {
        self.pushed.borrow_and_update();
        let Some(frames) = self
            .composers
            .frames_after(self.subscription, self.sent_through)
        else {
            // Ended by a newer subscription or a refusal, which logged it.
            return false;
        };
        for frame in frames {
            let seq = frame.seq;
            if !self.send(frame).await {
                return false;
            }
            self.sent_through = seq.unwrap_or(self.sent_through);
        }
        true
    }

    /// Sends `out`'s ticket once the queue has room for it, with the time
    /// left to its deadline then, or withholds it if its deadline has passed
    /// by then; false once the subscription is over.
    async fn send_ticket(&self, out: TicketOut) -> bool {
        let Some(slot) = self.reserve().await else {
            return false;
        };
        let time_left = out
            .deadline
            .saturating_duration_since(tokio::time::Instant::now());
        if time_left.is_zero() {
            self.withheld(&out);
            return true;
        }
        slot.send(Ok(Frame {
            rollup_id: Some(self.rollup_id),
            kind: Some(frame::Kind::Ticket(out.ticket.to_wire(time_left))),
            seq: None,
        }));
        true
    }

    /// Logs `out`'s ticket, which this writer drops unsent: the head of its
    /// parent had not gone out, or the queue had no room for it, by its
    /// deadline, or a newer ticket came first. Its composer may be put behind
    /// for it all the same. A ticket replaced before its deadline after it
    /// closed puts no composer behind and is not logged; one that reaches its
    /// deadline here is logged either way.
    fn withheld(&self, out: &TicketOut) {
        let ticket = &out.ticket;
        if tokio::time::Instant::now() < out.deadline && !self.composers.is_open(ticket.id) {
            return;
        }
        event!(
            name: "eez.sequencer.composer.ticket_withheld",
            Level::WARN,
            event_name = "eez.sequencer.composer.ticket_withheld",
            remote = ?self.remote,
            ticket = ticket.id,
            kind = %ticket.kind,
            parent.number = ticket.parent.number,
            parent.hash = %ticket.parent.hash,
            last_head = ?self.last_head,
            "did not send ticket {{ticket}}: the head of its parent {{parent.number}} had not gone out, or the queue had no room for it, by its deadline, or before the next ticket; the last head sent is {{last_head}}",
        );
    }

    /// Queues `frame` for the subscriber once there is room, waiting at most
    /// [`SEND_WAIT`]; false once the subscription is over.
    async fn send(&self, frame: Frame) -> bool {
        let Some(slot) = self.reserve().await else {
            return false;
        };
        slot.send(Ok(frame));
        true
    }

    /// A slot in the subscriber's queue, once there is one, waiting at most
    /// [`SEND_WAIT`]; `None` once the subscription is over.
    async fn reserve(&self) -> Option<mpsc::OwnedPermit<Result<Frame, Status>>> {
        let slot = self.frames.clone().reserve_owned();
        match tokio::time::timeout(SEND_WAIT, slot).await {
            Ok(Ok(slot)) => Some(slot),
            Ok(Err(_)) => {
                self.disconnected();
                None
            }
            Err(_) => {
                event!(
                    name: "eez.sequencer.composer.dropped_slow",
                    Level::WARN,
                    event_name = "eez.sequencer.composer.dropped_slow",
                    remote = ?self.remote,
                    queue = SUBSCRIBER_QUEUE,
                    wait_ms = SEND_WAIT.as_millis() as u64,
                    "composer's queue stayed full for {{wait_ms}} ms; ending its subscription",
                );
                self.composers.end_subscription(
                    self.subscription,
                    format!(
                        "this subscription's queue of {SUBSCRIBER_QUEUE} frames stayed full for {} ms; subscribe again",
                        SEND_WAIT.as_millis()
                    ),
                );
                None
            }
        }
    }

    /// Logs a subscription the subscriber closed.
    fn disconnected(&self) {
        if self.composers.is_current(self.subscription) {
            event!(
                name: "eez.sequencer.composer.disconnected",
                Level::WARN,
                event_name = "eez.sequencer.composer.disconnected",
                remote = ?self.remote,
                "composer closed its subscription",
            );
        }
    }
}
