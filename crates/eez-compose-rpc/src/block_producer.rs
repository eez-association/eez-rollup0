//! The composer's loop that builds the blocks its sequencer asks for and
//! carries out what the sequencer tells it about them.

use std::{sync::Arc, time::Duration};

use alloy_consensus::Header;
use alloy_eips::{BlockNumHash, Encodable2718};
use alloy_primitives::B128;
use eez_composer::{
    CandidateOutcome, Composer, InFlightRequeued, LocalComposer, SyncDrain, SyncTicket,
};
use eez_control_rpc::compose::v1::{Answer, SubmitRefusal, Unit, answer::Kind, submit_reply};
use eez_driver::{BlockBuilder, BuiltBlock, L1BlockRef, SlotKind};
use eez_engine::EezEngineTypes;
use eez_primitives::EezTxEnvelope;
use eez_timing::millis;
use reth_primitives_traits::{SealedBlock, SealedHeader};
use reth_storage_api::{BlockReader, StateProviderFactory, TransactionsProvider};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tracing::{Level, event};

use crate::client::{FrameNumber, Request};
use crate::ticket::TicketKind;
use crate::wire::{RichSyncTerms, TicketOutcome, Wire, outcome_name};
use crate::{SequencerClient, Ticket};

/// "Not ready" goes out this long before the ticket's deadline, as this
/// process counts it, so it reaches the sequencer while the ticket is still
/// open.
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

/// Serves the sequencer's requests in order, one at a time.
///
/// For a ticket it waits until this composer's head is the ticket's parent,
/// then builds a Live, Future or plain Sync block, or composes a rich Sync
/// block once its L1 node holds the ticket's L1 parent, and submits it. It
/// never adopts the block itself: the sequencer's signed head says which block
/// was taken. A parent or L1 parent not reached [`NOT_READY_MARGIN`] before the
/// deadline is answered "not ready", a build error "failed"; the deadline is
/// counted on this process's monotonic clock from the ticket's arrival.
///
/// It applies each outcome and dispose frame to `composer` and acknowledges
/// it. An outcome for a block it does not hold is logged and left alone. On
/// [`Request::Restarted`] it drops the rich Sync block awaiting an outcome and
/// re-queues every tx in flight, uncharged.
pub struct BlockProducer {
    requests: mpsc::Receiver<Request>,
    head: watch::Receiver<SealedHeader<Header>>,
    builder: Arc<dyn BlockBuilder<EezEngineTypes>>,
    composer: Arc<dyn HeldPoolComposer>,
    sequencer: SequencerClient,
    rollup_id: u64,
    /// The rich Sync block answered last and awaiting its outcome; the next
    /// Sync ticket this composer composes for releases it.
    candidate: Option<Answered>,
    /// The newest frame applied, for the acknowledging task.
    applied: watch::Sender<Option<FrameNumber>>,
}

/// The sequencer's reply to an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Accepted,
    Refused,
    /// The call failed: the sequencer may have taken the answer.
    Lost,
}

/// A rich Sync block this composer answered a ticket with.
#[derive(Clone, Debug)]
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
    /// A producer of `rollup_id`'s blocks for the `requests` of `sequencer`,
    /// on the chain whose head `head` holds.
    pub fn new(
        requests: mpsc::Receiver<Request>,
        head: watch::Receiver<SealedHeader<Header>>,
        builder: Arc<dyn BlockBuilder<EezEngineTypes>>,
        composer: Arc<dyn HeldPoolComposer>,
        sequencer: SequencerClient,
        rollup_id: u64,
    ) -> Self {
        Self {
            requests,
            head,
            builder,
            composer,
            sequencer,
            rollup_id,
            candidate: None,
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
        while let Some(request) = self.requests.recv().await {
            match request {
                Request::Ticket { ticket, deadline } => self.produce(ticket, deadline).await,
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

    /// Builds or composes `ticket`'s block, due by `deadline`.
    async fn produce(&mut self, ticket: Ticket, deadline: Instant) {
        let received = Instant::now();
        if deadline <= received {
            self.not_ready(&ticket, "no time was left when the producer took it")
                .await;
            return;
        }
        let ready_by = deadline
            .checked_sub(NOT_READY_MARGIN)
            .map_or(received, |ready_by| ready_by.max(received));
        let wanted = ticket.parent.hash;
        let adopted = tokio::time::timeout_at(ready_by, async {
            self.head
                .wait_for(|head| head.hash() == wanted)
                .await
                .map(|head| head.clone())
        })
        .await;
        let parent = match adopted {
            Ok(Ok(parent)) => parent,
            Ok(Err(_)) => {
                self.failed(&ticket, "the block committer is gone".to_owned())
                    .await;
                return;
            }
            Err(_) => {
                let head = self.head.borrow().num_hash();
                let reason = format!(
                    "the parent was not adopted in time; this composer's head is #{} {}",
                    head.number, head.hash
                );
                self.not_ready(&ticket, &reason).await;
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
                self.failed(ticket, error.to_string()).await;
                return;
            }
        };
        let build_ms = millis(building.elapsed());
        let block = match sealed_block(&built) {
            Ok(block) => block,
            Err(error) => {
                self.failed(ticket, error).await;
                return;
            }
        };
        let rlp = alloy_rlp::encode(block.clone().into_block());
        if self
            .submit(ticket.sequencer_instance, ticket.id, Kind::Block(rlp))
            .await
            == Reply::Accepted
        {
            event!(
                name: "eez.composer.block.built",
                Level::INFO,
                event_name = "eez.composer.block.built",
                ticket = ticket.id,
                kind = %ticket.kind,
                block.number = block.number,
                block.hash = %block.hash(),
                tx_count = block.body().transactions.len(),
                wait_ms,
                build_ms,
                "built the {{kind}} block {{block.number}} the sequencer asked for",
            );
        }
    }

    /// Composes the rich Sync block of `ticket` once this composer's L1 node
    /// holds its L1 parent, or no later than `ready_by`.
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
                self.not_ready(ticket, &reason).await;
                return;
            }
            tokio::time::sleep(L1_PARENT_POLL).await;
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
                // Held before the answer goes out: the sequencer may take it
                // even when the reply is lost.
                self.candidate = Some(Answered {
                    sequencer_instance: ticket.sequencer_instance,
                    ticket: ticket.id,
                    block,
                });
                let rich = rich.to_wire();
                match self
                    .submit(ticket.sequencer_instance, ticket.id, Kind::Rich(rich))
                    .await
                {
                    Reply::Accepted => composed_rich(ticket.id, block, txs, wait_ms, compose_ms),
                    // A refused answer gets no outcome: the block goes back now.
                    Reply::Refused => {
                        self.candidate = None;
                        self.composer
                            .settle_candidate(self.rollup_id, CandidateOutcome::NotPosted);
                    }
                    Reply::Lost => {}
                }
            }
            Ok(SyncDrain { block: None, .. }) => {
                self.submit(ticket.sequencer_instance, ticket.id, Kind::Nothing(Unit {}))
                    .await;
            }
            Err(error) => self.failed(ticket, error).await,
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

    async fn not_ready(&self, ticket: &Ticket, reason: &str) {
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
        self.submit(
            ticket.sequencer_instance,
            ticket.id,
            Kind::NotReady(reason.to_owned()),
        )
        .await;
    }

    async fn failed(&self, ticket: &Ticket, error: String) {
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
        self.submit(ticket.sequencer_instance, ticket.id, Kind::Failed(error))
            .await;
    }

    /// Answers ticket `ticket` of sequencer process `sequencer` with `kind`.
    /// Every refusal and failed call is logged.
    async fn submit(&self, sequencer: B128, ticket: u64, kind: Kind) -> Reply {
        let answer = Answer {
            ticket_id: Some(ticket),
            kind: Some(kind),
            sequencer_instance: sequencer.to_vec(),
            // The client sets its process's secret.
            secret: Vec::new(),
        };
        let reply = match self.sequencer.submit(answer).await {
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
                Reply::Refused
            }
        }
    }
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
