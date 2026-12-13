//! The composer process's block producer: against a real sequencer server,
//! when a Sync ticket is composed and which outcomes settle the block it
//! holds; against a sequencer that holds its replies, which tickets it
//! serves, and the release of a block whose answer is refused.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use alloy_consensus::{Header, transaction::TxHashRef as _};
use alloy_eips::BlockNumHash;
use alloy_primitives::{Address, B128, B256, TxHash};
use async_trait::async_trait;
use eez_composer::{CandidateOutcome, Composer as _, RichSyncBlock, SyncDrain, SyncTicket};
use eez_control_rpc::compose::v1::{
    Acknowledgement, Answer, BlocksReply, BlocksRequest, Frame, SubmitRefusal, SubmitReply,
    SubscribeRequest, Unit, answer,
    compose_server::{self, Compose},
    frame,
};
use eez_driver::{BlockBuilder, BuiltBlock, DriverResult, SlotKind, SystemClock};
use eez_engine::EezEngineTypes;
use eez_primitives::Block;
use reth_primitives_traits::{SealedBlock, SealedHeader};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot, watch},
    time::Instant,
};
use tonic::{Status, transport::server::TcpIncoming};

use crate::remote_composers::{accepted, refused};
use crate::support::{
    ChildBuilder, Composer, FEE_RECIPIENT, ScriptedComposition, Sequencer, WAIT, chain, child,
    config, ended, eventually, l1_parent, plaintext, rich_block, sync_ticket, sync_ticket_due_soon,
    unavailable,
};
use crate::wire::{RichSyncTerms, TicketOutcome, Wire};
use crate::{
    BlockProducer, FrameNumber, NewestTicket, Request, SequencerClient, Ticket, TicketKind,
};

/// A sequencer whose head is `chain[1]`, and a composer process holding it.
async fn pair() -> (Sequencer, Composer, SealedBlock<Block>) {
    let blocks = chain(2);
    let mut sequencer = Sequencer::start(WAIT).await;
    sequencer.publish(&blocks[1]);
    let composer = Composer::start(&sequencer, &blocks[1]).await;
    (sequencer, composer, blocks[1].clone())
}

/// A rich Sync block that passes the sequencer's checks for `slot`.
fn rich_for(slot: &SyncTicket) -> RichSyncBlock {
    rich_block(
        slot.parent.num_hash(),
        slot.timestamp,
        FEE_RECIPIENT,
        l1_parent().hash,
    )
}

/// A Sync ticket is composed only once this composer's L1 node holds the
/// ticket's L1 parent, with what the ticket names.
#[tokio::test]
async fn a_sync_ticket_is_composed_only_once_the_l1_node_holds_its_l1_parent() {
    let (sequencer, composer, parent) = pair().await;
    let composed = || composer.composition.composed.lock().unwrap().clone();
    composer
        .composition
        .l1_behind
        .store(true, Ordering::Relaxed);
    let never = ended(sequencer.compose(sync_ticket_due_soon(&parent, &SystemClock))).await;
    assert!(never.unwrap().block.is_none());
    assert!(composed().is_empty(), "composed without the L1 parent");

    let slot = sync_ticket(&parent);
    let rich = rich_for(&slot);
    composer.will_compose(rich_for(&slot));
    let task = sequencer.compose(slot.clone());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(composed().is_empty(), "composed without the L1 parent");
    composer
        .composition
        .l1_behind
        .store(false, Ordering::Relaxed);
    let taken = ended(task).await.unwrap().block.unwrap();
    assert_eq!(taken.header.hash(), rich.header.hash());
    let composed = composed();
    assert_eq!(composed.len(), 1);
    assert_eq!(
        (
            composed[0].parent.hash(),
            composed[0].timestamp,
            composed[0].l1_parent,
            &composed[0].budget,
            composed[0].cursor
        ),
        (
            parent.hash(),
            slot.timestamp,
            l1_parent(),
            &slot.budget,
            slot.cursor
        )
    );
}

/// An outcome naming another block, or from another sequencer process,
/// settles nothing and is acknowledged; the held block still takes its own.
#[tokio::test]
async fn an_outcome_settles_only_the_block_it_names() {
    for from_another_process in [false, true] {
        let (sequencer, composer, parent) = pair().await;
        let slot = sync_ticket(&parent);
        composer.will_compose(rich_for(&slot));
        let drain = ended(sequencer.compose(slot)).await.unwrap();
        let held = drain.block.unwrap().header.num_hash();
        let ticket_id = sequencer.composer.held_ticket().unwrap();
        let stray = |block| TicketOutcome {
            ticket_id,
            block,
            outcome: CandidateOutcome::BlockRefused,
        };
        if from_another_process {
            let frame = FrameNumber {
                sequencer_instance: B128::repeat_byte(0x77),
                numbering: 1,
                seq: 1,
            };
            let outcome = stray(held);
            let request = Request::Outcome { frame, outcome };
            composer.requests.send(request).await.unwrap();
        } else {
            let other = BlockNumHash::new(held.number, B256::repeat_byte(0xee));
            let outcome = frame::Kind::Outcome(stray(other).to_wire());
            let process = sequencer.composer.connected()[0];
            let numbering = sequencer
                .composer
                .lock()
                .sessions
                .get(process)
                .unwrap()
                .outbox
                .numbering();
            sequencer
                .composer
                .push_frame(process, numbering, outcome)
                .unwrap();
        }
        sequencer
            .composer
            .candidate_outcome(1, CandidateOutcome::NotPosted)
            .await
            .unwrap();
        eventually("every frame is acknowledged", || {
            sequencer.composer.unacknowledged() == 0
        })
        .await;
        let outcomes = || composer.composition.outcomes.lock().unwrap().clone();
        eventually("the held block's outcome is applied", || {
            !outcomes().is_empty()
        })
        .await;
        assert_eq!(
            outcomes(),
            [CandidateOutcome::NotPosted],
            "from another process: {from_another_process}"
        );
    }
}

/// The sequencer process the held-reply tests' tickets come from.
const SEQUENCER: B128 = B128::repeat_byte(0x5e);

/// A sequencer as one block producer sees it: each answer reaches the test
/// with the means to reply when it chooses, and each acknowledgement is
/// recorded.
struct HeldReplies {
    answers: mpsc::UnboundedSender<(Answer, oneshot::Sender<SubmitReply>)>,
    acknowledged: Arc<Mutex<Vec<u64>>>,
}

#[tonic::async_trait]
impl Compose for HeldReplies {
    type SubscribeStream = tokio_stream::Empty<Result<Frame, Status>>;

    async fn subscribe(
        &self,
        _: tonic::Request<SubscribeRequest>,
    ) -> Result<tonic::Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented("the producer does not subscribe"))
    }

    async fn submit(
        &self,
        request: tonic::Request<Answer>,
    ) -> Result<tonic::Response<SubmitReply>, Status> {
        let (reply, replied) = oneshot::channel();
        let _ = self.answers.send((request.into_inner(), reply));
        let reply = replied
            .await
            .map_err(|_| Status::cancelled("the test gave no reply"))?;
        Ok(tonic::Response::new(reply))
    }

    async fn acknowledge(
        &self,
        request: tonic::Request<Acknowledgement>,
    ) -> Result<tonic::Response<Unit>, Status> {
        let through = request.into_inner().through.expect("a frame is named");
        self.acknowledged.lock().unwrap().push(through);
        Ok(tonic::Response::new(Unit {}))
    }

    async fn blocks(
        &self,
        _: tonic::Request<BlocksRequest>,
    ) -> Result<tonic::Response<BlocksReply>, Status> {
        Err(Status::unimplemented("the producer reads no blocks"))
    }
}

/// Builds as [`ChildBuilder`] does, each build waiting while the test holds
/// builds.
struct HeldBuilds {
    child: ChildBuilder,
    held: watch::Receiver<bool>,
}

#[async_trait]
impl BlockBuilder<EezEngineTypes> for HeldBuilds {
    async fn build(
        &self,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
        within: Option<Duration>,
    ) -> DriverResult<BuiltBlock<EezEngineTypes>> {
        let _ = self.held.clone().wait_for(|held| !*held).await;
        self.child.build(kind, parent, timestamp, within).await
    }
}

/// Counts the `eez.composer.ticket.refused` lines logged on this thread while
/// it lives; a test runs all its tasks on its one thread. An answer's task
/// logs that line and hands the refusal to its producer with nothing to await
/// between, so once a line is counted its refusal waits for the producer or
/// is applied.
struct RefusedLines {
    count: Arc<AtomicUsize>,
    _guard: tracing::subscriber::DefaultGuard,
}

impl RefusedLines {
    fn capture() -> Self {
        use tracing_subscriber::layer::SubscriberExt as _;

        let count = Arc::default();
        let layer = RefusedLayer(Arc::clone(&count));
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        Self {
            count,
            _guard: guard,
        }
    }

    fn count(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }
}

struct RefusedLayer(Arc<AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RefusedLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().name() == "eez.composer.ticket.refused" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// A block producer whose head starts at `blocks[1]` and whose sequencer
/// holds every reply until the test gives it.
struct HeldReplyProducer {
    blocks: Vec<SealedBlock<Block>>,
    /// The client it answers through.
    client: SequencerClient,
    requests: mpsc::Sender<Request>,
    newest: Arc<NewestTicket>,
    composition: Arc<ScriptedComposition>,
    answers: mpsc::UnboundedReceiver<(Answer, oneshot::Sender<SubmitReply>)>,
    /// The frame each acknowledgement names, in order.
    acknowledged: Arc<Mutex<Vec<u64>>>,
    head: watch::Sender<SealedHeader<Header>>,
    /// While true, each build waits until it is false again.
    hold_builds: watch::Sender<bool>,
    /// Each set of txs the producer refused, with its head then.
    refused: Arc<Mutex<Vec<(Vec<TxHash>, u64)>>>,
}

impl HeldReplyProducer {
    async fn start() -> Self {
        let blocks = chain(4);
        let (answers_to_test, answers) = mpsc::unbounded_channel();
        let acknowledged = Arc::default();
        let service = compose_server::ComposeServer::new(HeldReplies {
            answers: answers_to_test,
            acknowledged: Arc::clone(&acknowledged),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpIncoming::from(listener)),
        );
        let client = SequencerClient::new(&plaintext(&url), Address::ZERO, config());
        let (head, head_rx) = watch::channel(blocks[1].clone_sealed_header());
        let composition = Arc::new(ScriptedComposition::default());
        let (requests, request_rx) = mpsc::channel(64);
        let newest = Arc::new(NewestTicket::default());
        let (hold_builds, held) = watch::channel(false);
        let refused: Arc<Mutex<Vec<(Vec<TxHash>, u64)>>> = Arc::default();
        let builder = HeldBuilds {
            child: ChildBuilder::default(),
            held,
        };
        let producer = BlockProducer::new(
            request_rx,
            Arc::clone(&newest),
            head_rx,
            Arc::new(builder),
            composition.clone(),
            client.clone(),
            config().rollup_id,
            {
                let refused = Arc::clone(&refused);
                Arc::new(move |txs, head| refused.lock().unwrap().push((txs, head)))
            },
        );
        tokio::spawn(producer.run());
        Self {
            blocks,
            client,
            requests,
            newest,
            composition,
            answers,
            acknowledged,
            head,
            hold_builds,
            refused,
        }
    }

    async fn send(&self, request: Request) {
        self.requests.send(request).await.unwrap();
    }

    /// Puts `ticket`, due by its deadline, in place of the one waiting.
    fn put(&self, (ticket, deadline): (Ticket, Instant)) {
        self.newest.put(ticket, deadline);
    }

    /// Returns once the producer has taken every frame and the ticket sent.
    /// With nothing to await between taking a ticket and starting its wait,
    /// it is then waiting, or serving what it took.
    async fn taken(&self) {
        while self.requests.capacity() < self.requests.max_capacity() || !self.newest.is_empty() {
            tokio::task::yield_now().await;
        }
    }

    /// Moves its head to `block`.
    fn adopt(&self, block: &SealedBlock<Block>) {
        self.head.send_replace(block.clone_sealed_header());
    }

    /// Its composition answers the next Sync ticket with `rich`.
    fn will_compose(&self, rich: RichSyncBlock) {
        let drain = SyncDrain {
            drained: 2,
            block: Some(rich),
        };
        self.composition.drains.lock().unwrap().push_back(drain);
    }

    /// The next answer: its ticket, what it says, and the means to reply.
    async fn next_answer(&mut self) -> (u64, String, oneshot::Sender<SubmitReply>) {
        let (answer, reply) = tokio::time::timeout(WAIT, self.answers.recv())
            .await
            .expect("no answer within the wait")
            .unwrap();
        let said = match answer.kind.unwrap() {
            answer::Kind::Block(_) => "block".to_owned(),
            answer::Kind::Rich(_) => "rich".to_owned(),
            answer::Kind::Nothing(_) => "nothing".to_owned(),
            answer::Kind::NotReady(reason) => format!("not ready: {reason}"),
            answer::Kind::Failed(error) => format!("failed: {error}"),
        };
        (answer.ticket_id.unwrap(), said, reply)
    }

    /// No answer comes for a while.
    async fn no_answer(&mut self) {
        let answer = tokio::time::timeout(Duration::from_millis(300), self.answers.recv()).await;
        if let Ok(Some((answer, _))) = answer {
            panic!("an answer to ticket {:?}", answer.ticket_id);
        }
    }

    fn outcomes(&self) -> Vec<CandidateOutcome> {
        self.composition.outcomes.lock().unwrap().clone()
    }
}

/// Ticket `id` of [`SEQUENCER`] for the `kind` child of `parent`, and its
/// deadline, `within` from now.
fn ticket(
    id: u64,
    kind: TicketKind,
    parent: &SealedBlock<Block>,
    within: Duration,
) -> (Ticket, Instant) {
    let ticket = Ticket {
        sequencer_instance: SEQUENCER,
        id,
        kind,
        parent: parent.num_hash(),
        timestamp: parent.timestamp + 2,
    };
    (ticket, Instant::now() + within)
}

const LIVE: TicketKind = TicketKind::Block(SlotKind::Live);

/// A rich Sync ticket's kind, with `slot`'s terms.
fn rich(slot: &SyncTicket) -> TicketKind {
    TicketKind::RichSync(Box::new(RichSyncTerms {
        l1_parent: slot.l1_parent,
        target: slot.target,
        budget: slot.budget.clone(),
        cursor: slot.cursor,
    }))
}

fn frame_number(seq: u64) -> FrameNumber {
    FrameNumber {
        sequencer_instance: SEQUENCER,
        numbering: 1,
        seq,
    }
}

/// Outcome frame `seq`: `outcome` for `block`, the answer to ticket `id`.
fn outcome_frame(seq: u64, id: u64, block: BlockNumHash, outcome: CandidateOutcome) -> Request {
    let outcome = TicketOutcome {
        ticket_id: id,
        block,
        outcome,
    };
    let frame = frame_number(seq);
    Request::Outcome { frame, outcome }
}

/// Dispose frame `seq`, with no dispositions.
fn dispose_frame(seq: u64) -> Request {
    Request::Dispose {
        frame: frame_number(seq),
        dispositions: Vec::new(),
    }
}

fn late() -> SubmitReply {
    refused(SubmitRefusal::Late, "the ticket closed")
}

/// A rich Sync ticket that arrives while the answer to the ticket before is
/// on its round trip is composed and answered without waiting for that
/// reply.
#[tokio::test]
async fn a_rich_ticket_is_answered_while_the_answer_before_awaits_its_reply() {
    let mut producer = HeldReplyProducer::start().await;
    let parent = producer.blocks[1].clone();
    producer.put(ticket(1, LIVE, &parent, WAIT));
    let (id, said, _held) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (1, "block"));
    let slot = sync_ticket(&parent);
    producer.will_compose(rich_for(&slot));
    // Due before the client gives up on the held reply.
    producer.put(ticket(2, rich(&slot), &parent, Duration::from_secs(1)));
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (2, "rich"));
}

/// Tickets do not queue behind frames: the client hands over two tickets
/// while the request queue is full of frames the producer, busy building, has
/// not taken, and the newer takes the older's place. Once free, the producer
/// applies the frames, then takes the newer ticket and answers it; the older
/// one gets no answer.
#[tokio::test]
async fn the_newest_ticket_is_served_after_a_full_queue_of_frames() {
    let mut producer = HeldReplyProducer::start().await;
    let (head, parent) = (producer.blocks[1].clone(), producer.blocks[2].clone());
    let slot = sync_ticket(&head);
    let held = rich_for(&slot);
    let block = held.header.num_hash();
    producer.will_compose(held);
    producer.put(ticket(1, rich(&slot), &head, WAIT));
    let (_, _, reply) = producer.next_answer().await;
    reply.send(accepted()).unwrap();
    // Ticket 2's build is held while the frames fill the queue.
    producer.hold_builds.send_replace(true);
    producer.put(ticket(2, LIVE, &head, WAIT));
    producer.taken().await;
    let frames = producer.requests.max_capacity() as u64;
    let outcome = outcome_frame(1, 1, block, CandidateOutcome::BlockRefused);
    producer.requests.try_send(outcome).unwrap();
    for seq in 2..=frames {
        producer.requests.try_send(dispose_frame(seq)).unwrap();
    }
    assert_eq!(producer.requests.capacity(), 0, "the request queue is full");
    for id in [3, 4] {
        let (asked, _) = ticket(id, LIVE, &parent, WAIT);
        let handed = producer.client.hand_over(
            SEQUENCER,
            &asked.to_wire(WAIT),
            Instant::now(),
            &producer.requests,
            &producer.newest,
        );
        assert!(handed, "the producer is gone");
    }
    producer.hold_builds.send_replace(false);
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (2, "block"));
    // Ticket 4 is taken, and waits for its parent, once every frame is applied.
    producer.taken().await;
    assert_eq!(producer.outcomes(), [CandidateOutcome::BlockRefused]);
    eventually("every frame is acknowledged", || {
        producer.acknowledged.lock().unwrap().last() == Some(&frames)
    })
    .await;
    producer.adopt(&parent);
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (4, "block"));
    producer.no_answer().await;
}

/// Outcome and dispose frames that arrive after a ticket, before the producer
/// takes it, are applied first, in order: the ticket then waits for its
/// parent with the frames applied, and is answered once the parent is
/// adopted.
#[tokio::test]
async fn frames_that_arrive_behind_a_ticket_are_applied_before_it_is_served() {
    let mut producer = HeldReplyProducer::start().await;
    let (head, parent) = (producer.blocks[1].clone(), producer.blocks[2].clone());
    let slot = sync_ticket(&head);
    let held = rich_for(&slot);
    let block = held.header.num_hash();
    producer.will_compose(held);
    producer.put(ticket(1, rich(&slot), &head, WAIT));
    let (_, _, reply) = producer.next_answer().await;
    reply.send(accepted()).unwrap();
    // All of them arrive before the producer looks again.
    producer.put(ticket(2, LIVE, &parent, WAIT));
    for request in [
        outcome_frame(1, 1, block, CandidateOutcome::BlockRefused),
        dispose_frame(2),
    ] {
        producer.requests.try_send(request).unwrap();
    }
    producer.taken().await;
    assert_eq!(
        producer.outcomes(),
        [CandidateOutcome::BlockRefused],
        "the ticket was taken ahead of a frame"
    );
    eventually("the frames are acknowledged in order", || {
        producer.acknowledged.lock().unwrap().last() == Some(&2)
    })
    .await;
    producer.adopt(&parent);
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (2, "block"));
}

/// A later ticket ends the wait for an earlier ticket's parent, or for a
/// rich Sync ticket's L1 parent: the earlier one gets no answer, and the
/// later one is served.
#[tokio::test]
async fn a_later_ticket_ends_the_wait_for_an_earlier_tickets_parent() {
    for l1_parent_missing in [false, true] {
        let mut producer = HeldReplyProducer::start().await;
        let blocks = producer.blocks.clone();
        // The head stays on block 1 while ticket 1 waits.
        let first = if l1_parent_missing {
            producer
                .composition
                .l1_behind
                .store(true, Ordering::Relaxed);
            ticket(1, rich(&sync_ticket(&blocks[1])), &blocks[1], 2 * WAIT)
        } else {
            ticket(1, LIVE, &blocks[2], 2 * WAIT)
        };
        producer.put(first);
        // The producer takes it and waits.
        producer.taken().await;
        // Ticket 2 asks for the child of ticket 1's block.
        let next_parent = &blocks[if l1_parent_missing { 2 } else { 3 }];
        producer.put(ticket(2, LIVE, next_parent, WAIT));
        producer.adopt(next_parent);
        let (id, said, _) = producer.next_answer().await;
        assert_eq!(
            (id, said.as_str()),
            (2, "block"),
            "L1 parent missing: {l1_parent_missing}"
        );
        producer.no_answer().await;
        assert!(producer.composition.composed.lock().unwrap().is_empty());
    }
}

/// A refused rich Sync answer gets no outcome: the producer returns its
/// block, uncharged, also when the refusal comes back after it took the
/// next request. A refusal that comes back only after the next rich Sync
/// block is composed and held releases nothing: that block stays held for
/// its own outcome.
#[tokio::test]
async fn a_refused_rich_answer_returns_its_block_once() {
    let refusals = RefusedLines::capture();
    let mut producer = HeldReplyProducer::start().await;
    let parent = producer.blocks[1].clone();
    let slot = sync_ticket(&parent);
    producer.will_compose(rich_for(&slot));
    producer.put(ticket(1, rich(&slot), &parent, WAIT));
    let (_, _, refuse_later) = producer.next_answer().await;
    producer.put(ticket(2, LIVE, &parent, WAIT));
    let (id, _, reply) = producer.next_answer().await;
    assert_eq!(id, 2);
    reply.send(accepted()).unwrap();
    refuse_later.send(late()).unwrap();
    eventually("the refused block is returned", || {
        producer.outcomes() == [CandidateOutcome::NotPosted]
    })
    .await;

    producer.will_compose(rich_for(&slot));
    producer.put(ticket(3, rich(&slot), &parent, WAIT));
    let (_, _, refuse_later) = producer.next_answer().await;
    // The next Sync slot, on a later parent.
    let next_parent = producer.blocks[2].clone();
    producer.adopt(&next_parent);
    let next_slot = sync_ticket(&next_parent);
    let held = rich_for(&next_slot);
    let block = held.header.num_hash();
    producer.will_compose(held);
    producer.put(ticket(4, rich(&next_slot), &next_parent, WAIT));
    let (id, said, reply) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (4, "rich"));
    reply.send(accepted()).unwrap();
    refuse_later.send(late()).unwrap();
    // The refusal reaches the producer first.
    eventually("the refusal reaches the producer", || refusals.count() == 2).await;
    producer
        .send(outcome_frame(1, 4, block, CandidateOutcome::BlockRefused))
        .await;
    eventually("a second block is settled", || {
        producer.outcomes().len() == 2
    })
    .await;
    assert_eq!(
        producer.outcomes(),
        [CandidateOutcome::NotPosted, CandidateOutcome::BlockRefused]
    );
}

/// A refusal that comes back while the producer waits for a later ticket's
/// parent returns the refused block once, and the wait goes on: the later
/// ticket is answered once its parent is adopted.
#[tokio::test]
async fn a_refusal_during_a_wait_returns_its_block_and_the_wait_goes_on() {
    let mut producer = HeldReplyProducer::start().await;
    let (head, parent) = (producer.blocks[1].clone(), producer.blocks[2].clone());
    let slot = sync_ticket(&head);
    producer.will_compose(rich_for(&slot));
    producer.put(ticket(1, rich(&slot), &head, WAIT));
    let (_, _, refuse) = producer.next_answer().await;
    producer.put(ticket(2, LIVE, &parent, WAIT));
    producer.taken().await;
    refuse.send(late()).unwrap();
    eventually("the refused block is returned", || {
        producer.outcomes() == [CandidateOutcome::NotPosted]
    })
    .await;
    producer.adopt(&parent);
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (2, "block"));
    assert_eq!(producer.outcomes(), [CandidateOutcome::NotPosted]);
}

/// A refusal that comes back while the producer builds a block is applied
/// before the requests queued during that build: the refused block is
/// returned before a restart drops it.
#[tokio::test]
async fn a_refusal_is_applied_before_the_requests_queued_with_it() {
    let refusals = RefusedLines::capture();
    let mut producer = HeldReplyProducer::start().await;
    let parent = producer.blocks[1].clone();
    let slot = sync_ticket(&parent);
    producer.will_compose(rich_for(&slot));
    producer.put(ticket(1, rich(&slot), &parent, WAIT));
    let (_, _, refuse) = producer.next_answer().await;
    // Ticket 2's build is held, and the restart arrives during it.
    producer.hold_builds.send_replace(true);
    producer.put(ticket(2, LIVE, &parent, WAIT));
    producer.taken().await;
    let restarted = Request::Restarted {
        reason: "another sequencer process took over".to_owned(),
    };
    producer.requests.try_send(restarted).unwrap();
    refuse.send(late()).unwrap();
    eventually("the refusal reaches the producer", || refusals.count() == 1).await;
    producer.hold_builds.send_replace(false);
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (2, "block"));
    assert_eq!(producer.outcomes(), [CandidateOutcome::NotPosted]);
}

/// Outcome and dispose frames that arrive while the producer waits for a
/// ticket's parent are kept, and the wait goes on: once the parent is
/// adopted the ticket is built and answered, and then the frames are applied
/// and acknowledged in order.
#[tokio::test]
async fn frames_that_arrive_during_a_wait_are_kept_and_the_wait_goes_on() {
    let mut producer = HeldReplyProducer::start().await;
    let (head, parent) = (producer.blocks[1].clone(), producer.blocks[2].clone());
    let slot = sync_ticket(&head);
    let held = rich_for(&slot);
    let block = held.header.num_hash();
    producer.will_compose(held);
    producer.put(ticket(1, rich(&slot), &head, WAIT));
    let (_, _, reply) = producer.next_answer().await;
    reply.send(accepted()).unwrap();
    producer.put(ticket(2, LIVE, &parent, WAIT));
    producer.taken().await;
    producer
        .send(outcome_frame(1, 1, block, CandidateOutcome::BlockRefused))
        .await;
    producer.send(dispose_frame(2)).await;
    producer.taken().await;
    producer.adopt(&parent);
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (2, "block"));
    eventually("the frames are applied and acknowledged in order", || {
        producer.outcomes() == [CandidateOutcome::BlockRefused]
            && producer.acknowledged.lock().unwrap().last() == Some(&2)
    })
    .await;
}

/// A later ticket that is there when the awaited parent is adopted, both
/// ready in the same poll, supersedes the ticket waited for: that one is
/// neither composed nor answered.
#[tokio::test]
async fn a_later_ticket_wins_over_a_parent_adopted_in_the_same_poll() {
    let mut producer = HeldReplyProducer::start().await;
    let parent = producer.blocks[2].clone();
    producer.put(ticket(1, rich(&sync_ticket(&parent)), &parent, WAIT));
    producer.taken().await;
    producer.adopt(&parent);
    // A plain Sync ticket follows a rich one on the same parent.
    let plain = TicketKind::Block(SlotKind::Sync);
    producer.put(ticket(2, plain, &parent, WAIT));
    let (id, said, _) = producer.next_answer().await;
    assert_eq!((id, said.as_str()), (2, "block"));
    producer.no_answer().await;
    assert!(producer.composition.composed.lock().unwrap().is_empty());
}

/// The sequencer refuses this composer's block for a tx it refuses, a
/// cross-chain tx of a Sync block it dropped: the reply names the tx, and
/// the composer refuses it too, at its head, so that its next block is not
/// built from it. A refusal that also names a tx the block does not carry
/// has the composer refuse only the block's.
#[tokio::test]
async fn a_block_refused_for_a_refused_tx_has_the_composer_refuse_that_tx() {
    let (sequencer, composer, parent) = pair().await;
    // The tx the composer's builder puts in every block.
    let refused_tx = *child(&parent).body().transactions[0].tx_hash();
    sequencer
        .composer
        .inner
        .refused
        .refuse([refused_tx], parent.number);
    let reason = unavailable(ended(sequencer.build(SlotKind::Live, &parent)).await);
    assert!(reason.contains("REFUSED_TXS"), "{reason}");
    eventually("the composer refuses the tx", || {
        !composer.refused.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        *composer.refused.lock().unwrap(),
        [(vec![refused_tx], parent.number)]
    );

    let mut producer = HeldReplyProducer::start().await;
    let parent = producer.blocks[1].clone();
    producer.put(ticket(1, LIVE, &parent, WAIT));
    let (_, _, reply) = producer.next_answer().await;
    let not_carried = TxHash::repeat_byte(0x77);
    let mut refusal = refused(SubmitRefusal::RefusedTxs, "refused txs");
    refusal.refused_txs = vec![refused_tx.to_vec(), not_carried.to_vec()];
    reply.send(refusal).unwrap();
    eventually("the producer refuses the block's tx", || {
        !producer.refused.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(
        *producer.refused.lock().unwrap(),
        [(vec![refused_tx], parent.number)]
    );
}
