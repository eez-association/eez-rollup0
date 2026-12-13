//! The sequencer's composers: the composer processes subscribed to it, asked
//! for each block with a ticket, and told what became of their rich Sync
//! blocks.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use alloy_consensus::{Header, transaction::TxHashRef as _};
use alloy_eips::{BlockNumHash, Typed2718};
use alloy_primitives::{B128, B256, TxHash, keccak256};
use async_trait::async_trait;
use eez_composer::RichSyncBlock;
use eez_control_rpc::compose::v1::{
    self as wire, Frame, SubmitRefusal, answer::Kind as AnswerKind, frame, submit_reply,
};
use eez_driver::{
    BlockBuilder, BlockCommitterHandle, BuiltBlock, DriverError, DriverResult, RefusedTxs,
    RollupTiming, SharedClock, SlotKind, check_next_header,
};
use eez_engine::EezEngineTypes;
use eez_primitives::{Block, SYSTEM_TX_TYPE};
use eez_timing::millis;
use prost::Message as _;
use reth_chainspec::ChainSpec;
use reth_payload_primitives::PayloadTypes;
use reth_primitives_traits::{SealedBlock, SealedHeader};
use tokio::{sync::watch, time::Instant};
use tonic::Status;
use tracing::{Level, event};

use crate::outbox::MAX_UNACKNOWLEDGED;
use crate::remote_sync::{SyncAnswers, check_rich};
use crate::secret::Secret;
use crate::selection::{Closed, Open, describe};
use crate::sessions::{Joined, MAX_REASON_CHARS, NEWLY_JOINED_TICKETS, Sessions, log_text};
use crate::ticket::{Ticket, TicketKind};
use crate::wire::Wire;

/// What `Submit` hands the ticket's collector: the answer, checked.
#[derive(Debug)]
pub(crate) enum CheckedAnswer {
    /// A Live, Future or plain Sync block, and its encoded size.
    Block(Box<BuiltBlock<EezEngineTypes>>, usize),
    /// A rich Sync block, its encoded size, and the digest of its wire
    /// message, which covers every part of the answer.
    Rich(Box<RichSyncBlock>, usize, B256),
    /// No rich Sync block: nothing to compose.
    Nothing,
    /// The composer was not ready, and why.
    NotReady(String),
    /// The composer could not build the block, and why.
    Failed(String),
    /// The answer was refused, and why.
    Refused(String),
}

/// Why `Submit` refuses a Live, Future or plain Sync block: the refusal, its
/// detail, and the txs of the block this sequencer refuses.
pub(crate) struct BlockRefusal {
    refusal: SubmitRefusal,
    detail: String,
    txs: Vec<TxHash>,
}

/// A block's engine payload.
pub(crate) type Payload = <EezEngineTypes as PayloadTypes>::ExecutionData;

impl CheckedAnswer {
    /// The header, engine payload and encoded size of the block it carries.
    pub(crate) fn block(&self) -> Option<(&SealedHeader<Header>, &Payload, usize)> {
        match self {
            Self::Block(built, bytes) => Some((&built.header, &built.payload, *bytes)),
            Self::Rich(rich, bytes, _) => Some((&rich.header, &rich.payload, *bytes)),
            Self::Nothing | Self::NotReady(_) | Self::Failed(_) | Self::Refused(_) => None,
        }
    }

    /// The digest of a rich Sync answer.
    pub(crate) const fn digest(&self) -> Option<B256> {
        match self {
            Self::Rich(_, _, digest) => Some(*digest),
            _ => None,
        }
    }

    /// A block that passed the checks, or "nothing to compose".
    pub(crate) const fn is_usable(&self) -> bool {
        matches!(self, Self::Block(..) | Self::Rich(..) | Self::Nothing)
    }

    fn into_built(self) -> Option<BuiltBlock<EezEngineTypes>> {
        match self {
            Self::Block(built, _) => Some(*built),
            _ => None,
        }
    }

    /// The rich Sync block it carries, and the answer's digest.
    pub(crate) fn into_rich(self) -> Option<(RichSyncBlock, B256)> {
        match self {
            Self::Rich(rich, _, digest) => Some((*rich, digest)),
            _ => None,
        }
    }
}

/// The sequencer's composers, up to [`crate::sessions::MAX_COMPOSERS`]
/// processes, each in a session of its own. As the Sequencer's
/// [`BlockBuilder`] it returns the best Live, Future or plain Sync block this
/// sequencer's reth accepts, or [`DriverError::ComposerUnavailable`], unlogged:
/// the [`eez_composer::FallbackBuilder`] around it then builds the block and
/// logs why. As the Batcher's [`eez_composer::Composer`] it holds the best
/// rich Sync block reth accepts and falls to the next when the prover turns
/// it down; it sends each outcome to the composer that answered, and each
/// disposition to the composer that built the batch. [`crate::ComposeServer`]
/// hands it every subscription, `Submit` and `Acknowledge`.
#[derive(Clone)]
pub struct RemoteComposers {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    /// Chosen at random when this process starts; answers and
    /// acknowledgements naming another are refused.
    instance: B128,
    pub(crate) rollup_id: u64,
    pub(crate) chain_spec: Arc<ChainSpec>,
    /// The chain id of the L1, which inbound L1 txs must name, if any.
    pub(crate) l1_chain_id: u64,
    pub(crate) committer: BlockCommitterHandle<EezEngineTypes>,
    /// How long a Live, Future or plain Sync ticket waits for its answers,
    /// or less when the Sync trigger gives its block less time.
    timeout: Duration,
    pub(crate) timing: RollupTiming,
    pub(crate) clock: SharedClock,
    /// This node's L2 pool filter.
    pub(crate) refused: RefusedTxs,
    state: Mutex<State>,
    /// See [`RemoteComposers::pushed`].
    outbox_pushed: watch::Sender<()>,
}

#[derive(Default)]
pub(crate) struct State {
    standby: bool,
    pub(crate) sessions: Sessions,
    /// The id of the last ticket issued; the first is 1.
    pub(crate) last_ticket: u64,
    pub(crate) open: Option<Open>,
    /// Oldest first.
    pub(crate) closed: VecDeque<Closed>,
    /// The rich Sync answers of the slot the batcher is deciding.
    pub(crate) sync_answers: Option<SyncAnswers>,
    /// The composer process that built each staged batch, until the batch's
    /// last disposition.
    pub(crate) batch_builder: HashMap<TxHash, BatchBuilder>,
}

/// The composer process that built a staged batch.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BatchBuilder {
    pub(crate) composer: B128,
    /// The numbering of its session when it answered.
    pub(crate) numbering: u64,
    /// Its rich Sync block.
    pub(crate) block: BlockNumHash,
    /// A disposition of the batch struck it.
    pub(crate) struck: bool,
}

impl std::fmt::Debug for RemoteComposers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteComposers")
            .field("rollup_id", &self.inner.rollup_id)
            .field("timeout", &self.inner.timeout)
            .finish_non_exhaustive()
    }
}

impl RemoteComposers {
    /// End current subscriptions and discard answers from this leadership.
    pub fn stand_by(&self) {
        let mut state = self.lock();
        state.standby = true;
        state.sessions.stand_by();
        state.open = None;
        state.closed.clear();
        state.sync_answers = None;
        state.batch_builder.clear();
        drop(state);
        self.inner.outbox_pushed.send_replace(());
    }

    /// Reopen subscriptions only after promotion and recovery.
    pub fn resume(&self) {
        self.lock().standby = false;
    }

    /// Asks for `rollup_id`'s blocks under the header rule of `chain_spec`:
    /// each Live, Future and plain Sync block within `timeout`, or less when
    /// the Sync trigger says so, each rich Sync block by the Sync block's
    /// compose deadline, 200 ms before the slot's proof-start cutoff, under
    /// `timing` and `clock`. A rich Sync block's inbound L1 txs name no chain
    /// or `l1_chain_id`. Each block is imported through `committer` before it
    /// is taken; refused txs go to `refused`, this node's pool filter.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rollup_id: u64,
        chain_spec: Arc<ChainSpec>,
        l1_chain_id: u64,
        committer: BlockCommitterHandle<EezEngineTypes>,
        timeout: Duration,
        timing: RollupTiming,
        clock: SharedClock,
        refused: RefusedTxs,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                instance: B128::random(),
                rollup_id,
                chain_spec,
                l1_chain_id,
                committer,
                timeout,
                timing,
                clock,
                refused,
                state: Mutex::default(),
                outbox_pushed: watch::Sender::new(()),
            }),
        }
    }

    /// This sequencer process, as its welcome names it.
    pub(crate) fn instance(&self) -> B128 {
        self.inner.instance
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .expect("remote composer state poisoned")
    }

    /// Serves composer process `instance`, named `name`, on a new subscription
    /// in its own session, ending its older one.
    ///
    /// # Errors
    ///
    /// `instance` left too many frames unacknowledged, or the table of
    /// sessions is full.
    pub(crate) fn subscribe(&self, instance: B128, name: &str) -> Result<Joined, Status> {
        let mut state = self.lock();
        if state.standby {
            return Err(Status::unavailable("sequencer on standby"));
        }
        let next_ticket = state.last_ticket + 1;
        let mut joined = state.sessions.subscribe(instance, name, next_ticket)?;
        let (replaced, evicted) = (joined.replaced.take(), joined.evicted.take());
        let name = joined.name.as_str();
        let sessions = state.sessions.connected().count();
        drop(state);
        if let Some(previous) = replaced {
            event!(
                name: "eez.sequencer.composer.replaced",
                Level::WARN,
                event_name = "eez.sequencer.composer.replaced",
                %instance,
                name,
                "composer process {{instance}} subscribed again; ended its older subscription",
            );
            previous.end(format!(
                "composer process {instance} subscribed again on another connection"
            ));
            self.inner.outbox_pushed.send_replace(());
        }
        if let Some(evicted) = evicted {
            event!(
                name: "eez.sequencer.composer.left",
                Level::WARN,
                event_name = "eez.sequencer.composer.left",
                instance = %evicted.instance,
                name = evicted.name,
                frames = evicted.outbox.len(),
                "dropped the session of the disconnected composer {{name}} to make room for another, with the {{frames}} outcome and dispose frames it did not acknowledge",
            );
        }
        if joined.new {
            event!(
                name: "eez.sequencer.composer.joined",
                Level::INFO,
                event_name = "eez.sequencer.composer.joined",
                %instance,
                name,
                numbering = joined.numbering,
                first_ticket = joined.first_ticket,
                established_from = joined.first_ticket + NEWLY_JOINED_TICKETS,
                sessions,
                "composer {{name}} joined at its first ticket, {{first_ticket}}; its blocks rank behind those of established composers until it is established, from ticket {{established_from}}; {{sessions}} composers are connected",
            );
        }
        Ok(joined)
    }

    /// Changes when an outcome or dispose frame is pushed to any session, or
    /// a subscription is ended: each writer looks at its own session then.
    pub(crate) fn pushed(&self) -> watch::Receiver<()> {
        self.inner.outbox_pushed.subscribe()
    }

    /// Queues a frame of `kind` for composer process `composer` in its
    /// session of `numbering`; returns its sequence number. `None` when that
    /// session is gone, also when the process came back in a new session,
    /// whose numbering says nothing of the old one's blocks and batches; or
    /// when the process left too many frames unacknowledged: then its session
    /// goes and it is refused until it restarts.
    pub(crate) fn push_frame(
        &self,
        composer: B128,
        numbering: u64,
        kind: frame::Kind,
    ) -> Option<u64> {
        let mut state = self.lock();
        let session = state
            .sessions
            .get_mut(composer)
            .filter(|session| session.outbox.numbering() == numbering);
        let Some(session) = session else {
            drop(state);
            let frame = match &kind {
                frame::Kind::Outcome(outcome) => {
                    format!("the outcome of ticket {:?}", outcome.ticket_id)
                }
                _ => "the dispositions".to_owned(),
            };
            event!(
                name: "eez.sequencer.composer.frame_dropped",
                Level::WARN,
                event_name = "eez.sequencer.composer.frame_dropped",
                %composer,
                numbering,
                frame,
                "dropped {{frame}} for composer process {{composer}}: its session of numbering {{numbering}} is gone",
            );
            return None;
        };
        let pushed = session.outbox.push(self.inner.rollup_id, kind);
        let seq = match pushed {
            Ok(seq) => Some(seq),
            Err(overflow) => {
                let refused = state.sessions.refuse(composer);
                drop(state);
                event!(
                    name: "eez.sequencer.composer.frames_overflowed",
                    Level::ERROR,
                    event_name = "eez.sequencer.composer.frames_overflowed",
                    instance = %composer,
                    frames = overflow.frames,
                    max = MAX_UNACKNOWLEDGED,
                    "the composer process left {{max}} outcome and dispose frames unacknowledged; dropped the {{frames}} it has not applied, ended its subscription and refuse it until it restarts",
                );
                if let Some(mut session) = refused {
                    session.end(format!(
                        "this composer process left {MAX_UNACKNOWLEDGED} outcome and dispose frames unacknowledged and missed the ones after; restart it"
                    ));
                }
                None
            }
        };
        self.inner.outbox_pushed.send_replace(());
        seq
    }

    /// The composer processes connected now, oldest first.
    #[cfg(test)]
    pub(crate) fn connected(&self) -> Vec<B128> {
        let state = self.lock();
        state.sessions.connected().map(|s| s.instance).collect()
    }

    /// Whether subscription `id` is its session's latest and open.
    pub(crate) fn is_current(&self, id: u64) -> bool {
        self.lock().sessions.current(id).is_some()
    }

    /// The outcome and dispose frames after `after` for subscription `id`;
    /// `None` once it is no longer its session's latest.
    pub(crate) fn frames_after(&self, id: u64, after: u64) -> Option<Vec<Frame>> {
        self.lock()
            .sessions
            .current(id)
            .map(|session| session.outbox.after(after))
    }

    /// Drops the frames through `through` that the composer process with
    /// `secret` applied, of those sequencer process `sequencer` sent in
    /// `numbering`. Any mismatch is logged and refused.
    pub(crate) fn acknowledge(
        &self,
        secret: Secret,
        sequencer: B128,
        numbering: u64,
        through: u64,
    ) -> Result<(), String> {
        let refused = |composer: Option<B128>, reason: String| {
            event!(
                name: "eez.sequencer.composer.acknowledgement_refused",
                Level::WARN,
                event_name = "eez.sequencer.composer.acknowledgement_refused",
                composer = ?composer,
                %sequencer,
                numbering,
                through,
                %reason,
                "refused an acknowledgement: {{reason}}",
            );
            Err(reason)
        };
        if sequencer != self.inner.instance {
            return refused(
                None,
                format!(
                    "it acknowledges frames of sequencer process {sequencer}; this is {}",
                    self.inner.instance
                ),
            );
        }
        let mut state = self.lock();
        let Some(session) = state.sessions.get_mut(secret.instance()) else {
            drop(state);
            return refused(
                None,
                "no session of this sequencer process belongs to the secret".to_owned(),
            );
        };
        if !session.outbox.acknowledge(numbering, through) {
            let (composer, current) = (session.instance, session.outbox.numbering());
            drop(state);
            return refused(
                Some(composer),
                format!("the frames are in numbering {current}, not {numbering}"),
            );
        }
        Ok(())
    }

    /// How many frames await their acknowledgement, in every session.
    #[cfg(test)]
    pub(crate) fn unacknowledged(&self) -> usize {
        let state = self.lock();
        state.sessions.iter().map(|s| s.outbox.len()).sum()
    }

    /// Ends subscription `id`'s stream with `reason`, while it is its
    /// session's latest; the session stays, disconnected.
    pub(crate) fn end_subscription(&self, id: u64, reason: String) {
        if let Some(session) = self.lock().sessions.current(id) {
            session.end(reason);
        }
    }

    /// Subscription `id` ended; its session stays, disconnected.
    pub(crate) fn unsubscribe(&self, id: u64) {
        self.lock().sessions.unsubscribe(id);
    }

    /// [`Self::take_answer`], logging every refusal.
    pub(crate) async fn answer(&self, answer: wire::Answer) -> Result<wire::SubmitReply, Status> {
        let (reply, ticket) = self.take_answer(answer).await?;
        if let Some(submit_reply::Outcome::Refused(refusal)) = reply.outcome {
            let refusal = SubmitRefusal::try_from(refusal).unwrap_or_default();
            event!(
                name: "eez.sequencer.ticket.refused",
                Level::WARN,
                event_name = "eez.sequencer.ticket.refused",
                ticket = ?ticket,
                refusal = refusal.as_str_name(),
                detail = %reply.detail,
                "refused a composer's answer: {{refusal}}: {{detail}}",
            );
        }
        Ok(reply)
    }

    /// The reply to an answer of `kind` to `ticket`, and what its collector
    /// takes.
    pub(crate) fn check(
        &self,
        kind: AnswerKind,
        ticket: &Ticket,
    ) -> (wire::SubmitReply, CheckedAnswer) {
        let refuse = |refusal: SubmitRefusal, detail: String| {
            let reason = format!(
                "the composer's answer was refused, {}: {detail}",
                refusal.as_str_name()
            );
            (refused(refusal, detail), CheckedAnswer::Refused(reason))
        };
        let refuse_block = |refusal: BlockRefusal| {
            let (mut reply, checked) = refuse(refusal.refusal, refusal.detail);
            reply.refused_txs = refusal.txs.iter().map(|hash| hash.to_vec()).collect();
            (reply, checked)
        };
        let slot = match &ticket.kind {
            TicketKind::RichSync(slot) => Some(slot),
            TicketKind::Block(_) => None,
        };
        let text = |text: String| log_text(&text, MAX_REASON_CHARS);
        match (kind, slot) {
            (AnswerKind::NotReady(reason), _) => {
                (accepted(), CheckedAnswer::NotReady(text(reason)))
            }
            (AnswerKind::Failed(error), _) => (accepted(), CheckedAnswer::Failed(text(error))),
            (AnswerKind::Block(rlp), None) => match self.check_block(&rlp, ticket) {
                Ok(block) => (
                    accepted(),
                    CheckedAnswer::Block(Box::new(built(block)), rlp.len()),
                ),
                Err(refusal) => refuse_block(refusal),
            },
            (AnswerKind::Nothing(_), Some(_)) => (accepted(), CheckedAnswer::Nothing),
            (AnswerKind::Rich(message), Some(slot)) => {
                let bytes = message.block.len();
                match RichSyncBlock::from_wire(&message) {
                    Err(error) => refuse(SubmitRefusal::Malformed, error.to_string()),
                    Ok(rich) => match check_rich(
                        &rich,
                        ticket,
                        slot,
                        &self.inner.chain_spec,
                        self.inner.l1_chain_id,
                    ) {
                        Ok(()) => {
                            let digest = keccak256(message.encode_to_vec());
                            let rich = CheckedAnswer::Rich(Box::new(rich), bytes, digest);
                            (accepted(), rich)
                        }
                        Err(detail) => refuse(SubmitRefusal::Invalid, detail),
                    },
                }
            }
            (AnswerKind::Block(_), Some(_))
            | (AnswerKind::Rich(_) | AnswerKind::Nothing(_), None) => refuse(
                SubmitRefusal::Invalid,
                format!("the answer does not fit a {} ticket", ticket.kind),
            ),
        }
    }

    /// Checks `rlp`, a block answering `ticket`, a Live, Future or plain Sync
    /// ticket, before the block is ranked; returns it sealed, or the refusal
    /// and its detail. The block must:
    ///
    /// - decode from its canonical consensus RLP, with a body that matches its
    ///   header's roots (`MALFORMED` otherwise);
    /// - follow [`check_next_header`] for the ticket's parent and timestamp:
    ///   parent hash, number, timestamp, `mix_hash`, gas limit, parent beacon
    ///   block root, withdrawals root and slot number (`INVALID` otherwise);
    /// - carry no system tx (`INVALID` otherwise);
    /// - carry no tx this sequencer refuses, a cross-chain user tx of a Sync
    ///   block it dropped (`REFUSED_TXS` otherwise, the reply naming each).
    ///   A block with no system tx runs every tx as a plain L2 call, which
    ///   would spend the nonce the tx's cross-chain retry needs; that retry,
    ///   in a rich Sync block, is not refused.
    ///
    /// The beneficiary and the extra data are the builder's choice. What
    /// execution yields, the state root and the gas used among them, is
    /// checked only by the import.
    fn check_block(&self, rlp: &[u8], ticket: &Ticket) -> Result<SealedBlock<Block>, BlockRefusal> {
        let invalid = |detail| BlockRefusal {
            refusal: SubmitRefusal::Invalid,
            detail,
            txs: Vec::new(),
        };
        let block = eez_seq_sig::decode_block(rlp).map_err(|e| BlockRefusal {
            refusal: SubmitRefusal::Malformed,
            detail: format!("the block: {e}"),
            txs: Vec::new(),
        })?;
        // The beneficiary and the extra data are the builder's choice; extra
        // data over 32 bytes fails the import.
        check_next_header(
            self.inner.chain_spec.as_ref(),
            ticket.parent,
            ticket.timestamp,
            block.header(),
        )
        .map_err(|mismatch| invalid(mismatch.to_string()))?;
        let txs = &block.body().transactions;
        if let Some(index) = txs.iter().position(|tx| tx.ty() == SYSTEM_TX_TYPE) {
            return Err(invalid(format!(
                "transaction {index} is a system transaction"
            )));
        }
        let refused: Vec<TxHash> = txs
            .iter()
            .map(|tx| *tx.tx_hash())
            .filter(|hash| self.inner.refused.refuses(hash))
            .collect();
        if !refused.is_empty() {
            return Err(BlockRefusal {
                refusal: SubmitRefusal::RefusedTxs,
                detail: format!(
                    "the block carries {} txs this sequencer refuses, cross-chain user txs of Sync blocks it dropped: {refused:?}",
                    refused.len()
                ),
                txs: refused,
            });
        }
        Ok(block)
    }

    /// Logs an answer the sequencer took, `elapsed` after it asked, with
    /// whether the ticket ran to its deadline.
    pub(crate) fn answered(
        &self,
        ticket: &Ticket,
        composer: &str,
        answer: &'static str,
        block: Option<BlockNumHash>,
        (elapsed, ran_to_deadline): (Duration, bool),
        bytes: usize,
    ) {
        event!(
            name: "eez.sequencer.ticket.answered",
            Level::INFO,
            event_name = "eez.sequencer.ticket.answered",
            ticket = ticket.id,
            kind = %ticket.kind,
            composer,
            answer,
            block.number = block.map(|block| block.number),
            block.hash = block.map(|block| block.hash.to_string()),
            elapsed_ms = millis(elapsed),
            ran_to_deadline,
            bytes,
            "composer {{composer}} answered the {{kind}} ticket {{ticket}} with {{answer}}, which the sequencer took",
        );
    }

    /// Logs a rich Sync ticket that got no block, for `reason`, unless the
    /// ticket [went stale](Self::moved_off).
    pub(crate) fn no_block(&self, ticket: &Ticket, reason: &str) {
        if self.moved_off(ticket, reason).is_none() {
            unavailable(ticket.parent, ticket.timestamp, reason);
        }
    }

    /// The head this sequencer moved to off the parent of `ticket`, which then
    /// got no block for `reason` whatever its composers did; logged at DEBUG.
    fn moved_off(&self, ticket: &Ticket, reason: &str) -> Option<alloy_primitives::B256> {
        let head = self.inner.committer.last_header().hash();
        if head == ticket.parent.hash {
            return None;
        }
        event!(
            name: "eez.sequencer.ticket.stale_parent",
            Level::DEBUG,
            event_name = "eez.sequencer.ticket.stale_parent",
            ticket = ticket.id,
            kind = %ticket.kind,
            parent.number = ticket.parent.number,
            parent.hash = %ticket.parent.hash,
            %head,
            %reason,
            "the head moved off the parent of the {{kind}} ticket {{ticket}}; skipping it: {{reason}}",
        );
        Some(head)
    }
}

/// Logs a rich Sync slot that got no block from a composer, for `reason`.
pub(crate) fn unavailable(parent: BlockNumHash, timestamp: u64, reason: &str) {
    event!(
        name: "eez.sequencer.composer.unavailable",
        Level::WARN,
        event_name = "eez.sequencer.composer.unavailable",
        parent.number = parent.number,
        parent.hash = %parent.hash,
        timestamp,
        %reason,
        "no rich Sync block from a composer: {{reason}}",
    );
}

#[async_trait]
impl BlockBuilder<EezEngineTypes> for RemoteComposers {
    /// The ticket waits `timeout`, or `within` when that is shorter.
    async fn build(
        &self,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
        within: Option<Duration>,
    ) -> DriverResult<BuiltBlock<EezEngineTypes>> {
        let allowed = within.map_or(self.inner.timeout, |within| within.min(self.inner.timeout));
        let started = Instant::now();
        let parent = parent.num_hash();
        let kind = TicketKind::Block(kind);
        let (ticket, collected) = self
            .collect(kind, parent, timestamp, started, allowed)
            .await;
        let stale = |head| DriverError::StaleParent {
            expected: parent.hash,
            actual: head,
        };
        let reason = match collected {
            Ok(collected) => {
                let mut sorted = self.sort(&ticket, collected);
                let blocks = sorted.blocks;
                let deadline = started + allowed;
                let taken = self
                    .take_best(
                        &ticket,
                        blocks,
                        &mut HashMap::new(),
                        deadline,
                        true,
                        sorted.ran_to_deadline,
                        started,
                    )
                    .await;
                match taken {
                    Ok(Ok((taken, _))) => {
                        return Ok(taken
                            .answer
                            .into_built()
                            .expect("check takes only blocks on a block ticket"));
                    }
                    Ok(Err(refusals)) => {
                        sorted.reasons.extend(refusals);
                        if sorted.reasons.is_empty() {
                            "no composer answered".to_owned()
                        } else {
                            describe(sorted.reasons)
                        }
                    }
                    // On a parent this node no longer holds, the import fails too.
                    Err(error) => {
                        return Err(self
                            .moved_off(&ticket, &error.to_string())
                            .map_or(error, stale));
                    }
                }
            }
            Err(reason) => reason,
        };
        if let Some(head) = self.moved_off(&ticket, &reason) {
            return Err(stale(head));
        }
        Err(DriverError::ComposerUnavailable(reason))
    }
}

fn built(block: SealedBlock<Block>) -> BuiltBlock<EezEngineTypes> {
    BuiltBlock {
        header: block.clone_sealed_header(),
        payload: EezEngineTypes::block_to_payload(block, None),
    }
}

pub(crate) fn accepted() -> wire::SubmitReply {
    wire::SubmitReply {
        outcome: Some(submit_reply::Outcome::Accepted(wire::Unit {})),
        detail: String::new(),
        refused_txs: Vec::new(),
    }
}

pub(crate) fn refused(refusal: SubmitRefusal, detail: impl Into<String>) -> wire::SubmitReply {
    wire::SubmitReply {
        outcome: Some(submit_reply::Outcome::Refused(refusal.into())),
        detail: detail.into(),
        refused_txs: Vec::new(),
    }
}
