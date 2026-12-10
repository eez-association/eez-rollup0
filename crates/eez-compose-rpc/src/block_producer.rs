//! The composer's loop that builds the blocks its sequencer asks for and
//! carries out what the sequencer tells it about them.

use std::{
    collections::{HashSet, VecDeque},
    sync::Arc,
    time::Duration,
};

use alloy_consensus::{Header, transaction::TxHashRef as _};
use alloy_eips::{BlockNumHash, Encodable2718};
use alloy_primitives::{B128, TxHash};
use eez_composer::{
    CandidateOutcome, Composer, InFlightRequeued, LocalComposer, SyncDrain, SyncTicket,
};
use eez_control_rpc::compose::v1::{
    Answer, SubmitRefusal, SubmitReply, Unit, answer::Kind, submit_reply,
};
use eez_control_rpc::presence::{self, WireError};
use eez_driver::{BlockBuilder, BuiltBlock, L1BlockRef, REFUSED_BLOCKS, RefuseTxs, SlotKind};
use eez_engine::EezEngineTypes;
use eez_primitives::EezTxEnvelope;
use eez_timing::millis;
use reth_primitives_traits::{SealedBlock, SealedHeader};
use reth_storage_api::{BlockReader, StateProviderFactory, TransactionsProvider};
use tokio::{
    sync::{mpsc, mpsc::error::TryRecvError, watch},
    time::Instant,
};
use tracing::{Level, event};

use crate::client::{FrameNumber, Request};
use crate::newest_ticket::{NewestTicket, superseded};
use crate::ticket::TicketKind;
use crate::wire::{RichSyncTerms, TicketOutcome, Wire, outcome_name};
use crate::{SequencerClient, Ticket};

/// "Not ready" goes out this long before the ticket's deadline as this
/// process counts it, from the ticket's arrival: about one one-way delay
/// after the sequencer's deadline, or more. So it reaches the sequencer in
/// time only when the round trip is under this margin.
const NOT_READY_MARGIN: Duration = Duration::from_millis(50);

/// How often the producer looks again for a Sync ticket's L1 parent.
const L1_PARENT_POLL: Duration = Duration::from_millis(25);

/// The composition side of a composer process as its block producer drives
/// it: the batcher's [`Composer`], and the held pool and L1 node behind it.
pub trait HeldPoolComposer: Composer {
    /// Whether a composition for `rollup_id` against `l1_parent` should wait:
    /// the rollup holds txs to drain and this composer's L1 node has not
    /// reached the parent yet.
    fn awaits_l1_parent(&self, rollup_id: u64, l1_parent: L1BlockRef) -> bool;

    /// Returns every tx `rollup_id` holds in flight to its pool, uncharged.
    fn requeue_in_flight(&self, rollup_id: u64) -> InFlightRequeued;

    /// Carries out what became of `rollup_id`'s rich Sync block and composes
    /// nothing: after a rejection naming a culprit, the rest of its txs wait
    /// for the next Sync slot, uncharged.
    fn settle_candidate(&self, rollup_id: u64, outcome: CandidateOutcome);
}

impl<L2> HeldPoolComposer for LocalComposer<L2>
where
    L2: BlockReader<Header = Header> + StateProviderFactory + Send + Sync + 'static,
    <L2 as TransactionsProvider>::Transaction: Encodable2718,
{
    fn awaits_l1_parent(&self, rollup_id: u64, l1_parent: L1BlockRef) -> bool {
        Self::awaits_l1_parent(self, rollup_id, l1_parent)
    }

    fn requeue_in_flight(&self, rollup_id: u64) -> InFlightRequeued {
        Self::requeue_in_flight(self, rollup_id)
    }

    fn settle_candidate(&self, rollup_id: u64, outcome: CandidateOutcome) {
        Self::settle_candidate(self, rollup_id, outcome);
    }
}

/// Serves the sequencer's requests one at a time: its outcome and dispose
/// frames in the order they arrive, and of its tickets only the newest.
///
/// The sequencer closes a ticket when it issues the next, so a ticket is
/// superseded once a later one has arrived. Tickets do not queue: the client
/// puts each in a [`NewestTicket`] in place of the one not taken yet, and a
/// later ticket ends the wait for a ticket's parent or L1 parent. A
/// superseded ticket gets no answer. The ticket waiting is taken only when no
/// frame waits, so every frame the client passed on before it is applied
/// first.
///
/// For the ticket it takes it waits until this composer's head is the
/// ticket's parent, then builds a Live, Future or plain Sync block, or
/// composes a rich Sync block once its L1 node holds the ticket's L1 parent,
/// and submits it.
/// It never adopts the block itself: the sequencer's signed head says which
/// block was taken. A parent or L1 parent not reached [`NOT_READY_MARGIN`]
/// before the deadline is answered "not ready", a build error "failed"; the
/// deadline is counted on this process's monotonic clock from the ticket's
/// arrival. Each answer goes out on a task of its own, which logs the reply,
/// so its round trip does not hold up the next request; the refusal of a rich
/// Sync answer comes back to this loop, which applies it as soon as it sees
/// it: ahead of the frames and the ticket waiting, or during a wait, which
/// goes on. A block refused for txs the sequencer refuses has those it
/// carries refused here too, on the answer's task, so that a block built
/// after is not built from them.
///
/// It applies each outcome and dispose frame to `composer` and acknowledges
/// it; it skips none. An outcome for a block it does not hold is logged and
/// left alone. On [`Request::Restarted`] it drops the rich Sync block
/// awaiting an outcome and re-queues every tx in flight, uncharged.
pub struct BlockProducer {
    inbox: Inbox,
    /// Where an answer's task sends the rich Sync block whose answer the
    /// sequencer refused.
    refusals: mpsc::UnboundedSender<Answered>,
    head: watch::Receiver<SealedHeader<Header>>,
    builder: Arc<dyn BlockBuilder<EezEngineTypes>>,
    composer: Arc<dyn HeldPoolComposer>,
    sequencer: SequencerClient,
    rollup_id: u64,
    /// The rich Sync block answered last and awaiting its outcome; its
    /// outcome, the refusal of its answer or the next Sync ticket this
    /// composer composes for releases it.
    candidate: Option<Answered>,
    /// Refuses the txs the sequencer refused a block of this composer for,
    /// with this composer's head, and drops them from its L2 pool.
    refuse_txs: RefuseTxs,
    /// The newest frame applied, for the acknowledging task.
    applied: watch::Sender<Option<FrameNumber>>,
}

/// What the producer serves next.
enum Step {
    Request(Request),
    /// Build or compose a ticket's block, answering by `deadline`: the time
    /// left the ticket named, counted on this process's clock from when it
    /// arrived.
    Ticket {
        ticket: Ticket,
        deadline: Instant,
    },
    /// The sequencer refused the answer that carried this rich Sync block.
    Refused(Answered),
}

/// What interrupts a wait for a ticket's parent or L1 parent.
enum Arrival {
    /// A later ticket, by id: it supersedes the ticket waited for, and waits
    /// to be taken.
    Ticket(u64),
    /// The sequencer refused the answer that carried this rich Sync block;
    /// the wait goes on once it is applied.
    Refused(Answered),
}

/// What the producer has not served yet: the outcome and dispose frames that
/// arrived, the newest ticket not taken yet, and the refusals of rich Sync
/// answers, which it serves as soon as it sees them.
struct Inbox {
    requests: mpsc::Receiver<Request>,
    newest: Arc<NewestTicket>,
    refusals: mpsc::UnboundedReceiver<Answered>,
    /// Frames only, oldest first.
    waiting: VecDeque<Request>,
}

impl Inbox {
    /// The next step: a refusal that came back, else the oldest frame, with
    /// every frame that arrived meanwhile queued behind it, else, once no
    /// frame waits, the ticket waiting. `None` once the request feed is
    /// closed, every frame is taken and no refusal is waiting; a ticket left
    /// waiting is then dropped.
    ///
    /// It notes which ticket waits before it empties the request queue and
    /// takes only that ticket, since the client passes a frame on before it
    /// puts the ticket that follows it: every frame sent before the noted
    /// ticket is then in the queue. A ticket put after the note waits for the
    /// next round.
    async fn next(&mut self) -> Option<Step> {
        loop {
            if let Ok(refused) = self.refusals.try_recv() {
                return Some(Step::Refused(refused));
            }
            let noted = self.newest.waiting_identity();
            let closed = loop {
                match self.requests.try_recv() {
                    Ok(request) => self.waiting.push_back(request),
                    Err(TryRecvError::Empty) => break false,
                    Err(TryRecvError::Disconnected) => break true,
                }
            };
            if let Some(request) = self.waiting.pop_front() {
                return Some(Step::Request(request));
            }
            if closed {
                return None;
            }
            if let Some((ticket, deadline)) = noted.and_then(|noted| self.newest.take(noted)) {
                return Some(Step::Ticket { ticket, deadline });
            }
            tokio::select! {
                biased;
                Some(refused) = self.refusals.recv() => return Some(Step::Refused(refused)),
                request = self.requests.recv() => self.waiting.push_back(request?),
                _ = self.newest.waiting() => {}
            }
        }
    }

    /// Returns a refusal as soon as it comes back, and the id of a ticket as
    /// soon as one waits, which stays for [`Self::next`]; meanwhile moves each
    /// frame that arrives to the waiting frames, unapplied. Completes only
    /// when a refusal or a ticket arrives. Taking the frames keeps the
    /// client's request queue from filling, so the client goes on reading the
    /// stream that carries the signed heads the wait depends on.
    async fn arrival(&mut self) -> Arrival {
        loop {
            tokio::select! {
                biased;
                Some(refused) = self.refusals.recv() => return Arrival::Refused(refused),
                id = self.newest.waiting() => return Arrival::Ticket(id),
                Some(request) = self.requests.recv() => self.waiting.push_back(request),
            }
        }
    }
}

/// The sequencer's reply to an answer.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Reply {
    Accepted,
    /// Refused, with the txs of the answer the sequencer refuses.
    Refused(Vec<TxHash>),
    /// The call failed: the sequencer may have taken the answer.
    Lost,
}

/// A rich Sync block this composer answered a ticket with.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Answered {
    /// The sequencer process that issued the ticket.
    sequencer_instance: B128,
    ticket: u64,
    block: BlockNumHash,
}

impl std::fmt::Debug for BlockProducer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockProducer")
            .field("sequencer", &self.sequencer)
            .field("rollup_id", &self.rollup_id)
            .finish_non_exhaustive()
    }
}

impl BlockProducer {
    /// A producer of `rollup_id`'s blocks for the tickets `sequencer` puts in
    /// `newest` and the frames it passes on in `requests`, on the chain whose
    /// head `head` holds. When the sequencer refuses one of its blocks for
    /// txs it refuses, `refuse_txs` takes those the block carries with the
    /// head's height, to refuse them here too and drop them from the L2 pool.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        requests: mpsc::Receiver<Request>,
        newest: Arc<NewestTicket>,
        head: watch::Receiver<SealedHeader<Header>>,
        builder: Arc<dyn BlockBuilder<EezEngineTypes>>,
        composer: Arc<dyn HeldPoolComposer>,
        sequencer: SequencerClient,
        rollup_id: u64,
        refuse_txs: RefuseTxs,
    ) -> Self {
        let (refusals, refused) = mpsc::unbounded_channel();
        Self {
            inbox: Inbox {
                requests,
                newest,
                refusals: refused,
                waiting: VecDeque::new(),
            },
            refusals,
            head,
            builder,
            composer,
            sequencer,
            rollup_id,
            candidate: None,
            refuse_txs,
            applied: watch::Sender::new(None),
        }
    }

    /// Serves every request until the request feed closes.
    pub async fn run(mut self) {
        let (sequencer, mut applied) = (self.sequencer.clone(), self.applied.subscribe());
        tokio::spawn(async move {
            while applied.changed().await.is_ok() {
                let frame = *applied.borrow_and_update();
                if let Some(frame) = frame {
                    sequencer.acknowledge(frame).await;
                }
            }
        });
        while let Some(step) = self.inbox.next().await {
            let request = match step {
                Step::Request(request) => request,
                Step::Ticket { ticket, deadline } => {
                    self.produce(ticket, deadline).await;
                    continue;
                }
                Step::Refused(refused) => {
                    self.release_refused(&refused);
                    continue;
                }
            };
            match request {
                Request::Outcome { frame, outcome } => {
                    self.apply_outcome(frame.sequencer_instance, outcome);
                    self.acknowledge(frame);
                }
                Request::Dispose {
                    frame,
                    dispositions,
                } => {
                    self.composer.dispose(self.rollup_id, dispositions);
                    self.acknowledge(frame);
                }
                Request::Resent { frame } => self.acknowledge(frame),
                Request::Restarted { reason } => self.restarted(&reason),
            }
        }
    }

    /// Releases `refused`, uncharged, while it is the rich Sync block
    /// awaiting an outcome: a refused answer gets none.
    fn release_refused(&mut self, refused: &Answered) {
        // Otherwise a restart or the next composition already released it.
        if self.candidate.take_if(|held| held == refused).is_some() {
            self.composer
                .settle_candidate(self.rollup_id, CandidateOutcome::NotPosted);
        }
    }

    /// Drops the rich Sync block awaiting an outcome and returns every tx held
    /// in flight to the pool, uncharged: the sequencer that sends from now on
    /// says nothing of them.
    fn restarted(&mut self, reason: &str) {
        let candidate = self.candidate.take();
        let InFlightRequeued {
            candidate_txs,
            batches,
            batch_txs,
            spent,
        } = self.composer.requeue_in_flight(self.rollup_id);
        event!(
            name: "eez.composer.sequencer.restarted",
            Level::WARN,
            event_name = "eez.composer.sequencer.restarted",
            %reason,
            candidate.ticket = candidate.as_ref().map(|held| held.ticket),
            candidate.number = candidate.as_ref().map(|held| held.block.number),
            candidate.hash = candidate.as_ref().map(|held| held.block.hash.to_string()),
            candidate_txs,
            batches,
            batch_txs,
            spent,
            "{{reason}}; dropped the rich Sync block awaiting an outcome and re-queued {{candidate_txs}} of its txs and {{batch_txs}} of {{batches}} batches in flight, uncharged",
        );
    }

    /// Acknowledges every frame through `frame`, without holding up the
    /// next request. An acknowledgement covers every frame before it, so of
    /// the frames applied while one is in flight only the newest is sent.
    fn acknowledge(&self, frame: FrameNumber) {
        self.applied.send_replace(Some(frame));
    }

    /// Builds or composes `ticket`'s block, due by `deadline`, unless a later
    /// ticket arrives while it waits for the parent.
    async fn produce(&mut self, ticket: Ticket, deadline: Instant) {
        let received = Instant::now();
        if deadline <= received {
            self.not_ready(&ticket, "no time was left when the producer took it");
            return;
        }
        let ready_by = deadline
            .checked_sub(NOT_READY_MARGIN)
            .map_or(received, |ready_by| ready_by.max(received));
        let wanted = ticket.parent.hash;
        let adopted = loop {
            let head = &mut self.head;
            // A later ticket wins over a parent adopted in the same poll.
            let arrival = tokio::select! {
                biased;
                arrival = self.inbox.arrival() => arrival,
                adopted = tokio::time::timeout_at(ready_by, async {
                    head.wait_for(|head| head.hash() == wanted)
                        .await
                        .map(|head| head.clone())
                }) => break adopted,
            };
            match arrival {
                Arrival::Ticket(later) => {
                    superseded(&ticket, later);
                    return;
                }
                Arrival::Refused(refused) => self.release_refused(&refused),
            }
        };
        let parent = match adopted {
            Ok(Ok(parent)) => parent,
            Ok(Err(_)) => {
                self.failed(&ticket, "the block committer is gone".to_owned());
                return;
            }
            Err(_) => {
                let head = self.head.borrow().num_hash();
                let reason = format!(
                    "the parent was not adopted in time; this composer's head is #{} {}",
                    head.number, head.hash
                );
                self.not_ready(&ticket, &reason);
                return;
            }
        };
        let wait_ms = millis(received.elapsed());
        match &ticket.kind {
            TicketKind::RichSync(terms) => {
                let terms = (**terms).clone();
                self.compose(&ticket, parent, terms, ready_by, wait_ms)
                    .await;
            }
            TicketKind::Block(kind) => self.build(&ticket, *kind, parent, wait_ms).await,
        }
    }

    async fn build(
        &self,
        ticket: &Ticket,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        wait_ms: u64,
    ) {
        let building = Instant::now();
        let built = match self
            .builder
            .build(kind, parent, ticket.timestamp, None)
            .await
        {
            Ok(built) => built,
            Err(error) => {
                self.failed(ticket, error.to_string());
                return;
            }
        };
        let build_ms = millis(building.elapsed());
        let block = match sealed_block(&built) {
            Ok(block) => block,
            Err(error) => {
                self.failed(ticket, error);
                return;
            }
        };
        let (id, ticket_kind, num_hash) = (ticket.id, ticket.kind.clone(), block.num_hash());
        let tx_count = block.body().transactions.len();
        let carried: HashSet<TxHash> = block
            .body()
            .transactions
            .iter()
            .map(|tx| *tx.tx_hash())
            .collect();
        let rlp = alloy_rlp::encode(block.into_block());
        let (refuse_txs, head) = (Arc::clone(&self.refuse_txs), self.head.clone());
        self.answer(ticket, Kind::Block(rlp), move |reply| match reply {
            Reply::Accepted => {
                built_block(id, &ticket_kind, num_hash, tx_count, wait_ms, build_ms);
            }
            // Only a tx of this block: a refusal is no reason to drop any other.
            Reply::Refused(txs) if !txs.is_empty() => {
                let (txs, others): (Vec<TxHash>, Vec<TxHash>) =
                    txs.into_iter().partition(|hash| carried.contains(hash));
                if !others.is_empty() {
                    not_in_the_block(id, others.len());
                }
                if !txs.is_empty() {
                    let head = head.borrow().number;
                    refused_txs(id, &txs, head);
                    refuse_txs(txs, head);
                }
            }
            Reply::Refused(_) | Reply::Lost => {}
        });
    }

    /// Composes the rich Sync block of `ticket` once this composer's L1 node
    /// holds its L1 parent, or no later than `ready_by`, unless a later
    /// ticket arrives first.
    async fn compose(
        &mut self,
        ticket: &Ticket,
        parent: SealedHeader<Header>,
        terms: RichSyncTerms,
        ready_by: Instant,
        wait_ms: u64,
    ) {
        let RichSyncTerms {
            l1_parent,
            target,
            budget,
            cursor,
        } = terms;
        while self.composer.awaits_l1_parent(self.rollup_id, l1_parent) {
            if Instant::now() >= ready_by {
                let reason = format!(
                    "this composer's L1 node has not reached the L1 parent #{} {}",
                    l1_parent.number, l1_parent.hash
                );
                self.not_ready(ticket, &reason);
                return;
            }
            let arrival = tokio::select! {
                biased;
                arrival = self.inbox.arrival() => arrival,
                () = tokio::time::sleep(L1_PARENT_POLL) => continue,
            };
            match arrival {
                Arrival::Ticket(later) => {
                    superseded(ticket, later);
                    return;
                }
                Arrival::Refused(refused) => self.release_refused(&refused),
            }
        }
        // The composition side releases the block it holds, if any.
        self.candidate = None;
        let composing = Instant::now();
        let composed = self
            .composer
            .compose_sync(SyncTicket {
                rollup_id: self.rollup_id,
                parent,
                timestamp: ticket.timestamp,
                l1_parent,
                target,
                budget,
                cursor,
            })
            .await;
        let compose_ms = millis(composing.elapsed());
        match composed {
            Ok(SyncDrain {
                block: Some(rich), ..
            }) => {
                let block = rich.header.num_hash();
                let txs = rich.txs.len();
                let answered = Answered {
                    sequencer_instance: ticket.sequencer_instance,
                    ticket: ticket.id,
                    block,
                };
                // Held before the answer goes out: the sequencer may take it
                // even when the reply is lost.
                self.candidate = Some(answered.clone());
                let refusals = self.refusals.clone();
                self.answer(ticket, Kind::Rich(rich.to_wire()), move |reply| {
                    match reply {
                        Reply::Accepted => {
                            composed_rich(answered.ticket, block, txs, wait_ms, compose_ms);
                        }
                        // A refused answer gets no outcome: the loop releases
                        // the block.
                        Reply::Refused(_) => {
                            let _ = refusals.send(answered);
                        }
                        Reply::Lost => {}
                    }
                });
            }
            Ok(SyncDrain { block: None, .. }) => {
                self.answer(ticket, Kind::Nothing(Unit {}), |_| {});
            }
            Err(error) => self.failed(ticket, error),
        }
    }

    /// Carries out what became of a rich Sync block this composer answered
    /// sequencer process `sequencer`. Nothing is composed for the ticket
    /// again: after a rejection naming a culprit, the rest of the block's txs
    /// wait for the next Sync slot.
    fn apply_outcome(&mut self, sequencer: B128, outcome: TicketOutcome) {
        let TicketOutcome {
            ticket_id,
            block,
            outcome,
        } = outcome;
        let held = self.candidate.take_if(|held| {
            held.sequencer_instance == sequencer && held.ticket == ticket_id && held.block == block
        });
        let Some(held) = held else {
            event!(
                name: "eez.composer.outcome.refused",
                Level::ERROR,
                event_name = "eez.composer.outcome.refused",
                %sequencer,
                ticket = ticket_id,
                block.number = block.number,
                block.hash = %block.hash,
                held.sequencer = self.candidate.as_ref().map(|held| held.sequencer_instance.to_string()),
                held.ticket = self.candidate.as_ref().map(|held| held.ticket),
                held.hash = self.candidate.as_ref().map(|held| held.block.hash.to_string()),
                outcome = ?outcome,
                "an outcome for a rich Sync block this composer does not hold; not applied",
            );
            return;
        };
        event!(
            name: "eez.composer.outcome.applied",
            Level::INFO,
            event_name = "eez.composer.outcome.applied",
            ticket = ticket_id,
            block.number = held.block.number,
            block.hash = %held.block.hash,
            outcome = outcome_name(&outcome),
            "the sequencer's outcome for the rich Sync block {{block.number}}: {{outcome}}",
        );
        self.composer.settle_candidate(self.rollup_id, outcome);
    }

    fn not_ready(&self, ticket: &Ticket, reason: &str) {
        event!(
            name: "eez.composer.ticket.not_ready",
            Level::WARN,
            event_name = "eez.composer.ticket.not_ready",
            ticket = ticket.id,
            kind = %ticket.kind,
            parent.number = ticket.parent.number,
            parent.hash = %ticket.parent.hash,
            %reason,
            "not ready for ticket {{ticket}}: {{reason}}",
        );
        self.answer(ticket, Kind::NotReady(reason.to_owned()), |_| {});
    }

    fn failed(&self, ticket: &Ticket, error: String) {
        event!(
            name: "eez.composer.ticket.failed",
            Level::WARN,
            event_name = "eez.composer.ticket.failed",
            ticket = ticket.id,
            kind = %ticket.kind,
            parent.number = ticket.parent.number,
            parent.hash = %ticket.parent.hash,
            %error,
            "could not build the block of ticket {{ticket}}: {{error}}",
        );
        self.answer(ticket, Kind::Failed(error), |_| {});
    }

    /// Answers `ticket` with `kind` on a task of its own, so the round trip
    /// does not hold up the next request; `on_reply` takes the reply there.
    fn answer(&self, ticket: &Ticket, kind: Kind, on_reply: impl FnOnce(Reply) + Send + 'static) {
        let sequencer = self.sequencer.clone();
        let (instance, id) = (ticket.sequencer_instance, ticket.id);
        tokio::spawn(async move { on_reply(submit(&sequencer, instance, id, kind).await) });
    }
}

/// Answers ticket `ticket` of sequencer process `sequencer` with `kind`
/// through `client`. Every refusal and failed call is logged.
async fn submit(client: &SequencerClient, sequencer: B128, ticket: u64, kind: Kind) -> Reply {
    let answer = Answer {
        ticket_id: Some(ticket),
        kind: Some(kind),
        sequencer_instance: sequencer.to_vec(),
        // The client sets its process's secret.
        secret: Vec::new(),
    };
    let reply = match client.submit(answer).await {
        Ok(reply) => reply,
        Err(status) => {
            event!(
                name: "eez.composer.ticket.submit_failed",
                Level::WARN,
                event_name = "eez.composer.ticket.submit_failed",
                ticket,
                error = %status,
                "could not answer ticket {{ticket}}: {{error}}",
            );
            return Reply::Lost;
        }
    };
    match reply.outcome {
        Some(submit_reply::Outcome::Accepted(_)) => Reply::Accepted,
        outcome => {
            let refusal = match outcome {
                Some(submit_reply::Outcome::Refused(refusal)) => {
                    SubmitRefusal::try_from(refusal).map_or("unknown", |r| r.as_str_name())
                }
                _ => "no outcome",
            };
            event!(
                name: "eez.composer.ticket.refused",
                Level::WARN,
                event_name = "eez.composer.ticket.refused",
                ticket,
                refusal,
                detail = %reply.detail,
                "the sequencer refused the answer to ticket {{ticket}}: {{refusal}}: {{detail}}",
            );
            match refused_txs_of(&reply) {
                Ok(txs) => Reply::Refused(txs),
                Err(error) => {
                    event!(
                        name: "eez.composer.ticket.reply_malformed",
                        Level::WARN,
                        event_name = "eez.composer.ticket.reply_malformed",
                        ticket,
                        %error,
                        "the refusal of the answer to ticket {{ticket}} names the txs the sequencer refuses malformed; refusing none of them: {{error}}",
                    );
                    Reply::Refused(Vec::new())
                }
            }
        }
    }
}

/// The txs of an answer the sequencer refuses, as its refusal names them.
fn refused_txs_of(reply: &SubmitReply) -> Result<Vec<TxHash>, WireError> {
    reply
        .refused_txs
        .iter()
        .map(|hash| presence::hash(hash, "refused_txs"))
        .collect()
}

/// Logs that the sequencer's refusal of the block answering `ticket` names
/// `count` txs the block does not carry, which this composer does not refuse.
fn not_in_the_block(ticket: u64, count: usize) {
    event!(
        name: "eez.composer.txs.refused_not_carried",
        Level::WARN,
        event_name = "eez.composer.txs.refused_not_carried",
        ticket,
        count,
        "the sequencer refused the block answering ticket {{ticket}} for {{count}} txs the block does not carry; this composer does not refuse them",
    );
}

/// Logs the txs the sequencer refused the block answering `ticket` for,
/// which this composer refuses until its head passes `head` by
/// [`REFUSED_BLOCKS`] and drops from its L2 pool.
fn refused_txs(ticket: u64, txs: &[TxHash], head: u64) {
    event!(
        name: "eez.composer.txs.refused",
        Level::WARN,
        event_name = "eez.composer.txs.refused",
        ticket,
        count = txs.len(),
        txs = ?txs,
        until = head + REFUSED_BLOCKS,
        "the sequencer refused the block answering ticket {{ticket}} for {{count}} txs it refuses, cross-chain txs of a Sync block it dropped; this composer refuses them until its head passes {{until}} and drops them from its L2 pool",
    );
}

/// Logs a Live, Future or plain Sync block the sequencer accepted.
fn built_block(
    ticket: u64,
    kind: &TicketKind,
    block: BlockNumHash,
    tx_count: usize,
    wait_ms: u64,
    build_ms: u64,
) {
    event!(
        name: "eez.composer.block.built",
        Level::INFO,
        event_name = "eez.composer.block.built",
        ticket,
        %kind,
        block.number = block.number,
        block.hash = %block.hash,
        tx_count,
        wait_ms,
        build_ms,
        "built the {{kind}} block {{block.number}} the sequencer asked for",
    );
}

/// Logs a rich Sync block the sequencer accepted.
fn composed_rich(ticket: u64, block: BlockNumHash, tx_count: usize, wait_ms: u64, build_ms: u64) {
    event!(
        name: "eez.composer.block.built",
        Level::INFO,
        event_name = "eez.composer.block.built",
        ticket,
        kind = "sync",
        block.number = block.number,
        block.hash = %block.hash,
        tx_count,
        wait_ms,
        build_ms,
        "composed the rich Sync block {{block.number}} the sequencer asked for",
    );
}

/// The built block, read back from its engine payload.
fn sealed_block(
    built: &BuiltBlock<EezEngineTypes>,
) -> Result<SealedBlock<eez_primitives::Block>, String> {
    let block = built
        .payload
        .payload
        .clone()
        .try_into_block_with_sidecar::<EezTxEnvelope>(&built.payload.sidecar)
        .map_err(|e| format!("the built payload does not convert to a block: {e}"))?;
    let block = SealedBlock::seal_slow(block);
    if block.hash() != built.header.hash() {
        return Err(format!(
            "the built payload is block {}, its header {}",
            block.hash(),
            built.header.hash()
        ));
    }
    Ok(block)
}
