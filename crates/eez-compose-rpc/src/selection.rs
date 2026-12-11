//! Tickets out to the composer sessions, their answers back, and the choice
//! of the block the sequencer takes among them.
//!
//! # How the sequencer chooses a ticket's block
//!
//! `Submit` checks each answer ([`RemoteComposers::check`]): a block must
//! decode, follow the header rule for the ticket's parent and timestamp and
//! carry no system tx, or it is refused and never ranked. [`rank`] orders the
//! blocks that pass: those of composers with a strike last; before them, those
//! of sessions within their first [`crate::sessions::NEWLY_JOINED_TICKETS`]
//! tickets; then the most gas used, as the composer claims it; then the
//! earlier answer. [`RemoteComposers::take_best`] imports them into this
//! sequencer's reth in that order, with no forkchoice update, and takes the
//! first reth accepts: the first answer is tried always, each other one only
//! before the ticket's deadline, and those left are refused for time, with no
//! strike. The same block from several composers is imported once. A block
//! reth refuses strikes the composer of each answer tried that carries it: its
//! blocks rank last for the [`STRIKE_TICKETS`] tickets after, but a strike
//! never excludes them. With no block taken, the build fails with
//! [`DriverError::ComposerUnavailable`] and `eez_composer::FallbackBuilder`
//! builds the block.

use std::{
    cmp::Reverse,
    collections::{HashMap, VecDeque},
    iter,
    sync::Arc,
    time::Duration,
};

use alloy_eips::BlockNumHash;
use alloy_primitives::{B128, B256};
use eez_control_rpc::compose::v1::{
    self as wire, SubmitRefusal, answer::Kind as AnswerKind, submit_reply,
};
use eez_control_rpc::presence;
use eez_driver::{DriverError, DriverResult};
use eez_timing::millis;
use tokio::{sync::Notify, time::Instant};
use tonic::Status;
use tracing::{Level, event};

use crate::remote_composers::{CheckedAnswer, RemoteComposers, State, refused};
use crate::secret::Secret;
use crate::sessions::{STRIKE_TICKETS, Standing};
use crate::ticket::{Ticket, TicketKind};

/// Closed tickets remembered at most, each until its deadline: an answer in
/// time still says whether its composer keeps up.
const CLOSED_MAX: usize = 1024;

/// A ticket on its way to one session's writer, which sends it right after
/// the head of its parent, unless `deadline` has passed by then.
#[derive(Debug)]
pub(crate) struct TicketOut {
    pub(crate) ticket: Ticket,
    pub(crate) deadline: Instant,
}

/// One composer's answer to a ticket, checked.
#[derive(Debug)]
pub(crate) struct Received {
    pub(crate) composer: B128,
    pub(crate) name: String,
    /// Its place among the ticket's answers, from 0.
    pub(crate) arrival: u32,
    /// The gas its block used; 0 without a block.
    pub(crate) gas_used: u64,
    pub(crate) answer: CheckedAnswer,
}

/// What came of a ticket by the time it closed.
#[derive(Debug, Default)]
pub(crate) struct Collected {
    /// In the order they arrived.
    pub(crate) answers: Vec<Received>,
    /// The name of each composer that gave no answer, and why.
    pub(crate) silent: Vec<(String, String)>,
    /// It closed at its deadline, not early on its answers.
    pub(crate) ran_to_deadline: bool,
}

/// The ticket open for answers, at most one: where each composer it went to
/// stands, and the answers taken.
pub(crate) struct Open {
    pub(crate) ticket: Ticket,
    deadline: Instant,
    /// The time from its issue to its deadline.
    allowed: Duration,
    targets: Vec<Target>,
    answers: Vec<Received>,
    /// How many answers arrived, checked or not.
    arrived: u32,
    /// Wakes the collector when a target moves on.
    notify: Arc<Notify>,
}

impl Open {
    /// Whether the ticket stays open: an answer is being checked, or a
    /// composer it reached may still answer and either it waits for that one
    /// or no usable answer has come yet.
    fn awaits(&self) -> bool {
        let may_answer =
            |target: &Target| target.answering == Answering::Awaited && target.unqueued.is_none();
        let checking = self
            .targets
            .iter()
            .any(|target| target.answering == Answering::Checking);
        let waited = self
            .targets
            .iter()
            .any(|target| target.waited && may_answer(target));
        let usable = self
            .answers
            .iter()
            .any(|received| received.answer.is_usable());
        checking || (self.targets.iter().any(may_answer) && (waited || !usable))
    }

    /// The ticket, closed with `deadline`.
    fn closed(&self, deadline: Instant) -> Closed {
        let composers = |answered: bool| {
            self.targets
                .iter()
                .filter(move |target| !answered || target.answering != Answering::Awaited)
                .map(|target| target.composer)
                .collect()
        };
        Closed {
            ticket: self.ticket.clone(),
            deadline,
            targets: composers(false),
            answered: composers(true),
        }
    }
}

/// A closed ticket, the composers it went to and those that answered it.
pub(crate) struct Closed {
    ticket: Ticket,
    deadline: Instant,
    targets: Vec<B128>,
    answered: Vec<B128>,
}

/// One composer a ticket went to.
struct Target {
    composer: B128,
    name: String,
    /// It was not behind at the issue: the ticket waits for its answer.
    waited: bool,
    /// Why the ticket was not queued for its writer.
    unqueued: Option<String>,
    answering: Answering,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answering {
    Awaited,
    /// Its answer arrived in time and is being checked.
    Checking,
    Recorded,
}

/// An answer whose arrival [`RemoteComposers::arrive`] took, to be checked.
pub(crate) struct Arrived {
    pub(crate) ticket: Ticket,
    composer: B128,
    name: String,
    arrival: u32,
    /// Why it is late: its ticket closed early, so it only says whether its
    /// composer keeps up.
    closed: Option<&'static str>,
}

/// A ticket open for answers, until [`RemoteComposers::gather`] closes it.
pub(crate) struct Pending {
    id: u64,
    deadline: Instant,
    notify: Arc<Notify>,
}

/// The fault of a block a composer sent, and why: its composer is struck.
#[derive(Clone, Debug)]
pub(crate) struct Verdict {
    pub(crate) reason: String,
}

/// A ticket's answers sorted for the choice of its block.
pub(crate) struct Sorted {
    /// The answers that carry a block, best first.
    pub(crate) blocks: VecDeque<Received>,
    /// Why each other composer gave no block.
    pub(crate) reasons: Vec<(String, String)>,
    /// The ticket closed at its deadline, not early on its answers.
    pub(crate) ran_to_deadline: bool,
}

/// Orders `answers` best first by the [`Standing`] of their composers: those
/// with a strike last; before them, those that joined within the last
/// [`crate::sessions::NEWLY_JOINED_TICKETS`] tickets. Then the most gas used,
/// then the earlier answer.
pub(crate) fn rank(answers: &mut [Received], standing: impl Fn(B128) -> Standing) {
    answers.sort_by_cached_key(|answer| {
        (
            standing(answer.composer),
            Reverse(answer.gas_used),
            answer.arrival,
        )
    });
}

/// One line of the composers' reasons.
pub(crate) fn describe(mut reasons: Vec<(String, String)>) -> String {
    if reasons.len() == 1 {
        return reasons.remove(0).1;
    }
    let list: Vec<String> = reasons
        .into_iter()
        .map(|(name, reason)| format!("{name}: {reason}"))
        .collect();
    list.join("; ")
}

impl RemoteComposers {
    /// Asks every connected composer for the `kind` child of `parent` at
    /// `timestamp` and collects the answers until `allowed` after `asked`,
    /// the ticket's deadline, or until [`Open::awaits`] no more. Returns the
    /// ticket with what came of it, or why it went to no one.
    pub(crate) async fn collect(
        &self,
        kind: TicketKind,
        parent: BlockNumHash,
        timestamp: u64,
        asked: Instant,
        allowed: Duration,
    ) -> (Ticket, Result<Collected, String>) {
        let mut ticket = Ticket {
            sequencer_instance: self.instance(),
            id: 0,
            kind,
            parent,
            timestamp,
        };
        match self.issue(&mut ticket, asked, allowed) {
            Ok(pending) => {
                let collected = self.gather(pending).await;
                (ticket, Ok(collected))
            }
            Err(reason) => (ticket, Err(reason)),
        }
    }

    /// Whether ticket `id` is open for answers.
    pub(crate) fn is_open(&self, id: u64) -> bool {
        let state = self.lock();
        state.open.as_ref().is_some_and(|open| open.ticket.id == id)
    }

    /// Queues `ticket` for every connected composer and opens it under the
    /// next id, until `allowed` after `asked`.
    fn issue(
        &self,
        ticket: &mut Ticket,
        asked: Instant,
        allowed: Duration,
    ) -> Result<Pending, String> {
        let deadline = asked + allowed;
        let mut state = self.lock();
        let mut issued = ticket.clone();
        issued.id = state.last_ticket + 1;
        let notify = Arc::new(Notify::new());
        let targets: Vec<Target> = state
            .sessions
            .connected()
            .map(|session| {
                let out = TicketOut {
                    ticket: issued.clone(),
                    deadline,
                };
                Target {
                    composer: session.instance,
                    name: session.name.clone(),
                    waited: !session.behind,
                    unqueued: session.queue(out).err(),
                    answering: Answering::Awaited,
                }
            })
            .collect();
        if targets.iter().all(|target| target.unqueued.is_some()) {
            let reasons: Vec<(String, String)> = targets
                .into_iter()
                .filter_map(|target| Some((target.name, target.unqueued?)))
                .collect();
            return Err(if reasons.is_empty() {
                "no composer is connected".to_owned()
            } else {
                describe(reasons)
            });
        }
        *ticket = issued;
        state.last_ticket = ticket.id;
        // The Sequencer asks for one block at a time; a ticket still open
        // lost its collector, dropped before it closed the ticket.
        if let Some(open) = state.open.take() {
            event!(
                name: "eez.sequencer.ticket.abandoned",
                Level::WARN,
                event_name = "eez.sequencer.ticket.abandoned",
                ticket = open.ticket.id,
                kind = %open.ticket.kind,
                next = ticket.id,
                "ticket {{ticket}} was still open when ticket {{next}} was issued: its caller stopped waiting for it; closed it",
            );
            state.close(open.closed(Instant::now()));
        }
        state.open = Some(Open {
            ticket: ticket.clone(),
            deadline,
            allowed,
            targets,
            answers: Vec::new(),
            arrived: 0,
            notify: Arc::clone(&notify),
        });
        drop(state);
        Ok(Pending {
            id: ticket.id,
            deadline,
            notify,
        })
    }

    /// Waits until `pending`'s deadline or [`Open::awaits`] no more, then
    /// closes it.
    async fn gather(&self, pending: Pending) -> Collected {
        let Pending {
            id,
            deadline,
            notify,
        } = pending;
        loop {
            let awaits = self
                .lock()
                .open
                .as_ref()
                .is_some_and(|open| open.ticket.id == id && open.awaits());
            if !awaits {
                break;
            }
            tokio::select! {
                () = notify.notified() => {}
                () = tokio::time::sleep_until(deadline) => break,
            }
        }
        self.close_ticket(id)
    }

    /// Closes ticket `id`; returns the answers recorded and why each other
    /// composer gave none. A composer it was not queued for, or that gave no
    /// answer by the deadline, falls behind; one whose answer is still being
    /// checked is judged by its check.
    fn close_ticket(&self, id: u64) -> Collected {
        let mut state = self.lock();
        let Some(open) = state.open.take_if(|open| open.ticket.id == id) else {
            return Collected::default();
        };
        let expired = Instant::now() >= open.deadline;
        let allowed_ms = millis(open.allowed);
        state.close(open.closed(open.deadline));
        let mut collected = Collected {
            answers: open.answers,
            silent: Vec::new(),
            ran_to_deadline: expired,
        };
        let mut behind = Vec::new();
        for target in open.targets {
            let reason = match target.answering {
                Answering::Recorded => continue,
                Answering::Checking => {
                    "its answer was still being checked at the deadline".to_owned()
                }
                Answering::Awaited => {
                    let unqueued = target.unqueued.is_some();
                    let reason = match target.unqueued {
                        Some(reason) => reason,
                        None if !expired => {
                            "the ticket closed on the other composers' answers".to_owned()
                        }
                        None => format!("no answer within {allowed_ms} ms"),
                    };
                    if expired || unqueued {
                        behind.push((target.composer, reason.clone()));
                    }
                    reason
                }
            };
            collected.silent.push((target.name, reason));
        }
        let fell: Vec<_> = behind
            .into_iter()
            .filter_map(|(composer, reason)| {
                let name = state.sessions.fell_behind(composer, id)?;
                Some((composer, name, reason))
            })
            .collect();
        drop(state);
        for (composer, name, reason) in fell {
            fell_behind(id, composer, &name, &reason);
        }
        collected
    }

    /// Takes a composer's answer: the reply for `Submit`, and the answer for
    /// the ticket's collector. The checks run after the cheap refusals,
    /// outside the state lock and on a blocking task, since they decode the
    /// block and hash every tx; the ticket stays open for them until its
    /// deadline. Once the answer arrived, its checks and its record run on a
    /// task of their own, to the end even when `Submit` is dropped; checks
    /// that panic refuse it.
    ///
    /// # Errors
    ///
    /// Recording the answer panicked.
    pub(crate) async fn take_answer(
        &self,
        answer: wire::Answer,
    ) -> Result<(wire::SubmitReply, Option<u64>), Status> {
        let (arrived, kind) = match self.arrive(answer) {
            Ok(arrived) => arrived,
            Err(refused) => return Ok(refused),
        };
        let composers = self.clone();
        tokio::spawn(async move {
            let (checker, ticket) = (composers.clone(), arrived.ticket.clone());
            let checked = tokio::task::spawn_blocking(move || checker.check(kind, &ticket)).await;
            let (reply, checked) = checked.unwrap_or_else(|error| {
                let detail = format!("its checks panicked: {error}");
                let reason = format!("the composer's answer was refused: {detail}");
                (
                    refused(SubmitRefusal::Invalid, detail),
                    CheckedAnswer::Refused(reason),
                )
            });
            composers.record(arrived, reply, checked)
        })
        .await
        .map_err(|error| Status::internal(format!("recording the answer: {error}")))
    }

    /// Takes the arrival of `answer` to a ticket that went to its composer
    /// and is open, or closed early before its deadline. Returns it with the
    /// answer's kind to check, or the reply refusing it.
    pub(crate) fn arrive(
        &self,
        answer: wire::Answer,
    ) -> Result<(Arrived, AnswerKind), (wire::SubmitReply, Option<u64>)> {
        let Some(id) = answer.ticket_id else {
            return Err((
                refused(SubmitRefusal::Malformed, "ticket_id is missing"),
                None,
            ));
        };
        let refuse =
            |refusal: SubmitRefusal, detail: String| Err((refused(refusal, detail), Some(id)));
        let Some(kind) = answer.kind else {
            return refuse(
                SubmitRefusal::Malformed,
                "the answer has no kind".to_owned(),
            );
        };
        match presence::instance(&answer.sequencer_instance, "sequencer_instance") {
            Err(error) => return refuse(SubmitRefusal::Malformed, error.to_string()),
            Ok(sequencer) if sequencer != self.instance() => {
                let detail = format!(
                    "a ticket of sequencer process {sequencer}; this is {}",
                    self.instance()
                );
                return refuse(SubmitRefusal::WrongSequencer, detail);
            }
            Ok(_) => {}
        }
        let composer = match Secret::from_wire(&answer.secret, "secret") {
            Ok(secret) => secret.instance(),
            Err(error) => return refuse(SubmitRefusal::Malformed, error.to_string()),
        };
        let mut guard = self.lock();
        let state = &mut *guard;
        let Some(name) = state.sessions.get(composer).map(|s| s.name.clone()) else {
            let detail = "no session of this sequencer process belongs to the secret";
            return refuse(SubmitRefusal::UnknownSession, detail.to_owned());
        };
        let now = Instant::now();
        let not_a_target = "the ticket did not go to this composer";
        let Some(open) = state.open.as_mut().filter(|open| open.ticket.id == id) else {
            if id == 0 || id > state.last_ticket {
                return refuse(
                    SubmitRefusal::UnknownTicket,
                    "no such ticket was issued".to_owned(),
                );
            }
            let Some(closed) = state
                .closed
                .iter_mut()
                .find(|closed| closed.ticket.id == id)
            else {
                return refuse(SubmitRefusal::Late, "the ticket closed".to_owned());
            };
            if !closed.targets.contains(&composer) {
                return refuse(SubmitRefusal::UnknownTicket, not_a_target.to_owned());
            }
            if closed.answered.contains(&composer) {
                let detail = "this composer already answered the ticket".to_owned();
                return refuse(SubmitRefusal::Duplicate, detail);
            }
            if now > closed.deadline {
                return refuse(SubmitRefusal::Late, "after the deadline".to_owned());
            }
            closed.answered.push(composer);
            let arrived = Arrived {
                ticket: closed.ticket.clone(),
                composer,
                name,
                arrival: 0,
                closed: Some("the ticket closed early, on the other composers' answers"),
            };
            return Ok((arrived, kind));
        };
        let Some(target) = open.targets.iter_mut().find(|t| t.composer == composer) else {
            return refuse(SubmitRefusal::UnknownTicket, not_a_target.to_owned());
        };
        if target.answering != Answering::Awaited {
            let detail = "this composer already answered the ticket".to_owned();
            return refuse(SubmitRefusal::Duplicate, detail);
        }
        if now > open.deadline {
            return refuse(SubmitRefusal::Late, "after the deadline".to_owned());
        }
        target.answering = Answering::Checking;
        let arrival = open.arrived;
        open.arrived += 1;
        let arrived = Arrived {
            ticket: open.ticket.clone(),
            composer,
            name,
            arrival,
            closed: None,
        };
        Ok((arrived, kind))
    }

    /// Records the answer that `arrived`, checked into `reply` and `checked`,
    /// and what it says of its composer's pace; returns the reply for
    /// `Submit`. An answer whose ticket closed before it or during its checks
    /// is not taken: refused `LATE` if it passed them.
    pub(crate) fn record(
        &self,
        arrived: Arrived,
        reply: wire::SubmitReply,
        checked: CheckedAnswer,
    ) -> (wire::SubmitReply, Option<u64>) {
        let Arrived {
            ticket,
            composer,
            name,
            arrival,
            closed,
        } = arrived;
        let id = ticket.id;
        let gas_used = checked.block().map_or(0, |(header, ..)| header.gas_used);
        let mut guard = self.lock();
        let state = &mut *guard;
        // A usable answer in time catches its composer up; any other puts it
        // behind. Neither counts once a newer ticket set its pace.
        let fell = if checked.is_usable() {
            state.sessions.kept_up(composer, id);
            None
        } else {
            state.sessions.fell_behind(composer, id)
        };
        let open = state
            .open
            .as_mut()
            .filter(|open| closed.is_none() && open.ticket.id == id);
        let reply = match open {
            Some(open) => {
                if let Some(target) = open.targets.iter_mut().find(|t| t.composer == composer) {
                    target.answering = Answering::Recorded;
                }
                open.answers.push(Received {
                    composer,
                    name,
                    arrival,
                    gas_used,
                    answer: checked,
                });
                open.notify.notify_one();
                reply
            }
            None if matches!(reply.outcome, Some(submit_reply::Outcome::Accepted(_))) => {
                let detail = closed.unwrap_or("the deadline passed during the checks");
                refused(SubmitRefusal::Late, detail)
            }
            None => reply,
        };
        drop(guard);
        if let Some(name) = fell {
            fell_behind(id, composer, &name, "it gave no usable answer");
        }
        (reply, Some(id))
    }

    /// Sorts `collected`, the answers to `ticket`: those that carry a block,
    /// ranked, and why each other composer gave none.
    pub(crate) fn sort(&self, ticket: &Ticket, collected: Collected) -> Sorted {
        let mut blocks = Vec::new();
        let mut reasons = Vec::new();
        for received in collected.answers {
            let reason = match received.answer {
                CheckedAnswer::Block(..) => {
                    blocks.push(received);
                    continue;
                }
                CheckedAnswer::NotReady(reason) => format!("the composer was not ready: {reason}"),
                CheckedAnswer::Failed(error) => {
                    format!("the composer could not build the block: {error}")
                }
                CheckedAnswer::Refused(reason) => reason,
            };
            reasons.push((received.name, reason));
        }
        reasons.extend(collected.silent);
        let standings: HashMap<B128, Standing> = {
            let state = self.lock();
            blocks
                .iter()
                .map(|received| {
                    let composer = received.composer;
                    (composer, state.sessions.standing(composer, ticket.id))
                })
                .collect()
        };
        rank(&mut blocks, |composer| standings[&composer]);
        Sorted {
            blocks: blocks.into(),
            reasons,
            ran_to_deadline: collected.ran_to_deadline,
        }
    }

    /// Imports the blocks of `answers` to `ticket`, asked at `asked`, best
    /// first, until this sequencer's reth accepts one; returns it, or why
    /// each was refused. A block reth refused gets that [`Verdict`] again,
    /// without an import, for every other answer that carries it. The first
    /// answer is tried always, each other one only before `until`, the
    /// ticket's deadline; the answers left then get no strike, each refused
    /// for time. The line logging the block taken says whether the ticket
    /// `ran_to_deadline`.
    ///
    /// # Errors
    ///
    /// This node could not import a block for another reason than reth
    /// refusing it.
    pub(crate) async fn take_best(
        &self,
        ticket: &Ticket,
        mut answers: VecDeque<Received>,
        until: Instant,
        ran_to_deadline: bool,
        asked: Instant,
    ) -> DriverResult<Result<Received, Vec<(String, String)>>> {
        let mut judged: HashMap<B256, Verdict> = HashMap::new();
        let mut refusals = Vec::new();
        let mut first = true;
        while let Some(answer) = answers.pop_front() {
            if !std::mem::take(&mut first) && Instant::now() >= until {
                let reason = "the ticket's deadline passed before it was imported";
                refusals.extend(
                    iter::once(&answer)
                        .chain(&answers)
                        .map(|left| (left.name.clone(), reason.to_owned())),
                );
                event!(
                    name: "eez.sequencer.ticket.out_of_time",
                    Level::INFO,
                    event_name = "eez.sequencer.ticket.out_of_time",
                    ticket = ticket.id,
                    kind = %ticket.kind,
                    left = answers.len() + 1,
                    "the {{kind}} ticket {{ticket}} is past its deadline; none of the {{left}} blocks left is imported",
                );
                return Ok(Err(refusals));
            }
            let Some((header, payload, bytes)) = answer.answer.block() else {
                continue;
            };
            let (block, payload) = (header.num_hash(), payload.clone());
            let verdict = match judged.get(&block.hash) {
                Some(verdict) => verdict.clone(),
                None => match self.inner.committer.import(payload).await {
                    Ok(()) => {
                        let waited = (asked.elapsed(), ran_to_deadline);
                        self.answered(ticket, &answer.name, "block", Some(block), waited, bytes);
                        return Ok(Ok(answer));
                    }
                    Err(DriverError::InvalidPayload(error)) => {
                        let verdict = Verdict {
                            reason: format!(
                                "this sequencer's reth refused block {}: {error}",
                                block.hash
                            ),
                        };
                        judged.insert(block.hash, verdict.clone());
                        verdict
                    }
                    Err(error) => return Err(error),
                },
            };
            self.judge(ticket, answer.composer, &answer.name, block, &verdict);
            refusals.push((answer.name, verdict.reason));
        }
        Ok(Err(refusals))
    }

    /// Strikes `composer`, named `name`, for `block`, its answer to `ticket`.
    pub(crate) fn judge(
        &self,
        ticket: &Ticket,
        composer: B128,
        name: &str,
        block: BlockNumHash,
        verdict: &Verdict,
    ) {
        self.lock().sessions.strike(composer, ticket.id);
        let reason = &verdict.reason;
        event!(
            name: "eez.sequencer.composer.strike",
            Level::WARN,
            event_name = "eez.sequencer.composer.strike",
            %composer,
            name,
            ticket = ticket.id,
            block.number = block.number,
            block.hash = %block.hash,
            strike_tickets = STRIKE_TICKETS,
            %reason,
            "composer {{name}} sent block {{block.number}}, which is at fault; its blocks rank last for {{strike_tickets}} tickets: {{reason}}",
        );
    }
}

fn fell_behind(ticket: u64, composer: B128, name: &str, reason: &str) {
    event!(
        name: "eez.sequencer.composer.slow",
        Level::WARN,
        event_name = "eez.sequencer.composer.slow",
        %composer,
        name,
        ticket,
        %reason,
        "composer {{name}} fell behind on ticket {{ticket}}: {{reason}}; until it answers one in time with a block, a ticket waits for it only while no usable answer has arrived",
    );
}

impl State {
    /// Remembers `closed` until its deadline, the newest [`CLOSED_MAX`] at
    /// most.
    fn close(&mut self, closed: Closed) {
        let now = Instant::now();
        self.closed.retain(|closed| now <= closed.deadline);
        if self.closed.len() >= CLOSED_MAX {
            self.closed.pop_front();
        }
        self.closed.push_back(closed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn received(composer: u8, arrival: u32, gas_used: u64) -> Received {
        Received {
            composer: B128::repeat_byte(composer),
            name: composer.to_string(),
            arrival,
            gas_used,
            answer: CheckedAnswer::NotReady(String::new()),
        }
    }

    /// Established composers' blocks rank first, then newly joined ones',
    /// then struck ones', whatever their gas. Within a standing the most gas
    /// ranks first, then the earlier answer, though their checks recorded
    /// them in another order.
    #[test]
    fn answers_rank_by_standing_then_gas_then_arrival() {
        let mut answers = vec![
            received(5, 0, 900),
            received(4, 1, 600),
            received(3, 4, 300),
            received(2, 3, 300),
            received(1, 2, 400),
        ];
        rank(&mut answers, |composer| match composer[0] {
            5 => Standing::Struck,
            4 => Standing::NewlyJoined,
            _ => Standing::Established,
        });
        let order: Vec<u8> = answers.iter().map(|answer| answer.composer[0]).collect();
        assert_eq!(order, [1, 2, 3, 4, 5]);
    }
}
