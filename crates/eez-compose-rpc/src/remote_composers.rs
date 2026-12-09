//! The sequencer's composers: the composer processes subscribed to it, asked
//! for each block with a ticket.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use alloy_consensus::Header;
use alloy_eips::{BlockNumHash, Typed2718};
use alloy_primitives::B128;
use async_trait::async_trait;
use eez_control_rpc::compose::v1::{
    self as wire, SubmitRefusal, answer::Kind as AnswerKind, submit_reply,
};
use eez_driver::{
    BlockBuilder, BlockCommitterHandle, BuiltBlock, DriverError, DriverResult, SlotKind,
    check_next_header,
};
use eez_engine::EezEngineTypes;
use eez_primitives::{Block, SYSTEM_TX_TYPE};
use eez_timing::millis;
use reth_chainspec::ChainSpec;
use reth_payload_primitives::PayloadTypes;
use reth_primitives_traits::{SealedBlock, SealedHeader};
use tokio::time::Instant;
use tonic::Status;
use tracing::{Level, event};

use crate::selection::{Closed, Open, describe};
use crate::sessions::{Joined, MAX_REASON_CHARS, NEWLY_JOINED_TICKETS, Sessions, log_text};
use crate::ticket::{Ticket, TicketKind};

/// What `Submit` hands the ticket's collector: the answer, checked.
#[derive(Debug)]
pub(crate) enum CheckedAnswer {
    /// A Live, Future or plain Sync block, and its encoded size.
    Block(Box<BuiltBlock<EezEngineTypes>>, usize),
    /// The composer was not ready, and why.
    NotReady(String),
    /// The composer could not build the block, and why.
    Failed(String),
    /// The answer was refused, and why.
    Refused(String),
}

/// A block's engine payload.
pub(crate) type Payload = <EezEngineTypes as PayloadTypes>::ExecutionData;

impl CheckedAnswer {
    /// The header, engine payload and encoded size of the block it carries.
    pub(crate) fn block(&self) -> Option<(&SealedHeader<Header>, &Payload, usize)> {
        match self {
            Self::Block(built, bytes) => Some((&built.header, &built.payload, *bytes)),
            Self::NotReady(_) | Self::Failed(_) | Self::Refused(_) => None,
        }
    }

    /// A block that passed the checks.
    pub(crate) const fn is_usable(&self) -> bool {
        matches!(self, Self::Block(..))
    }

    fn into_built(self) -> Option<BuiltBlock<EezEngineTypes>> {
        match self {
            Self::Block(built, _) => Some(*built),
            _ => None,
        }
    }
}

/// The sequencer's composers, up to [`crate::sessions::MAX_COMPOSERS`]
/// processes, each in a session of its own. As the Sequencer's
/// [`BlockBuilder`] it returns the best Live, Future or plain Sync block this
/// sequencer's reth accepts, or [`DriverError::ComposerUnavailable`], unlogged:
/// the `eez_composer::FallbackBuilder` around it then builds the block and
/// logs why. [`crate::ComposeServer`] hands it every subscription and
/// `Submit`.
#[derive(Clone)]
pub struct RemoteComposers {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    /// Chosen at random when this process starts; answers naming another
    /// are refused.
    instance: B128,
    pub(crate) rollup_id: u64,
    pub(crate) chain_spec: Arc<ChainSpec>,
    pub(crate) committer: BlockCommitterHandle<EezEngineTypes>,
    /// How long a Live, Future or plain Sync ticket waits for its answers,
    /// or less when the Sync trigger gives its block less time.
    timeout: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
pub(crate) struct State {
    pub(crate) sessions: Sessions,
    /// The id of the last ticket issued; the first is 1.
    pub(crate) last_ticket: u64,
    pub(crate) open: Option<Open>,
    /// Oldest first.
    pub(crate) closed: VecDeque<Closed>,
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
    /// Asks for `rollup_id`'s blocks under the header rule of `chain_spec`:
    /// each Live, Future and plain Sync block within `timeout`, or less when
    /// the Sync trigger says so. Each block is imported through `committer`
    /// before it is taken.
    pub fn new(
        rollup_id: u64,
        chain_spec: Arc<ChainSpec>,
        committer: BlockCommitterHandle<EezEngineTypes>,
        timeout: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                instance: B128::random(),
                rollup_id,
                chain_spec,
                committer,
                timeout,
                state: Mutex::default(),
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
    /// The table of sessions is full.
    pub(crate) fn subscribe(&self, instance: B128, name: &str) -> Result<Joined, Status> {
        let mut state = self.lock();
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
        }
        if let Some(evicted) = evicted {
            event!(
                name: "eez.sequencer.composer.left",
                Level::WARN,
                event_name = "eez.sequencer.composer.left",
                instance = %evicted.instance,
                name = evicted.name,
                "dropped the session of the disconnected composer {{name}} to make room for another",
            );
        }
        if joined.new {
            event!(
                name: "eez.sequencer.composer.joined",
                Level::INFO,
                event_name = "eez.sequencer.composer.joined",
                %instance,
                name,
                first_ticket = joined.first_ticket,
                established_from = joined.first_ticket + NEWLY_JOINED_TICKETS,
                sessions,
                "composer {{name}} joined at its first ticket, {{first_ticket}}; its blocks rank behind those of established composers until it is established, from ticket {{established_from}}; {{sessions}} composers are connected",
            );
        }
        Ok(joined)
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
        let text = |text: String| log_text(&text, MAX_REASON_CHARS);
        match kind {
            AnswerKind::NotReady(reason) => (accepted(), CheckedAnswer::NotReady(text(reason))),
            AnswerKind::Failed(error) => (accepted(), CheckedAnswer::Failed(text(error))),
            AnswerKind::Block(rlp) => match self.check_block(&rlp, ticket) {
                Ok(block) => (
                    accepted(),
                    CheckedAnswer::Block(Box::new(built(block)), rlp.len()),
                ),
                Err((refusal, detail)) => refuse(refusal, detail),
            },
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
    /// - carry no system tx (`INVALID` otherwise).
    ///
    /// The beneficiary and the extra data are the builder's choice. What
    /// execution yields, the state root and the gas used among them, is
    /// checked only by the import.
    fn check_block(
        &self,
        rlp: &[u8],
        ticket: &Ticket,
    ) -> Result<SealedBlock<Block>, (SubmitRefusal, String)> {
        let block = eez_seq_sig::decode_block(rlp)
            .map_err(|e| (SubmitRefusal::Malformed, format!("the block: {e}")))?;
        // The beneficiary and the extra data are the builder's choice; extra
        // data over 32 bytes fails the import.
        check_next_header(
            self.inner.chain_spec.as_ref(),
            ticket.parent,
            ticket.timestamp,
            block.header(),
        )
        .map_err(|mismatch| (SubmitRefusal::Invalid, mismatch.to_string()))?;
        if let Some(index) = block
            .body()
            .transactions
            .iter()
            .position(|tx| tx.ty() == SYSTEM_TX_TYPE)
        {
            return Err((
                SubmitRefusal::Invalid,
                format!("transaction {index} is a system transaction"),
            ));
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
                    .take_best(&ticket, blocks, deadline, sorted.ran_to_deadline, started)
                    .await;
                match taken {
                    Ok(Ok(taken)) => {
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
    }
}

pub(crate) fn refused(refusal: SubmitRefusal, detail: impl Into<String>) -> wire::SubmitReply {
    wire::SubmitReply {
        outcome: Some(submit_reply::Outcome::Refused(refusal.into())),
        detail: detail.into(),
    }
}
