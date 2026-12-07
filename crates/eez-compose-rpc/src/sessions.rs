//! The composer processes the sequencer serves, one session each: its latest
//! subscription, its outcome and dispose frames, and its standing in the
//! choice of blocks.

use std::collections::VecDeque;

use alloy_primitives::{B128, hex};
use tokio::sync::{mpsc, mpsc::error::TrySendError, oneshot};
use tonic::Status;

use crate::outbox::{MAX_UNACKNOWLEDGED, Outbox};
use crate::selection::TicketOut;
use crate::ticket::{Ticket, TicketKind};

/// Composer processes served at once at most.
pub(crate) const MAX_COMPOSERS: usize = 8;

/// Tickets after a strike for which its composer's blocks rank last.
pub(crate) const STRIKE_TICKETS: u64 = 32;

/// Tickets queued for one subscriber's writer.
const TICKET_QUEUE: usize = 4;

/// Refused composer processes remembered.
const REFUSED_REMEMBERED: usize = 64;

/// The longest name the logs show, in characters.
const MAX_NAME_CHARS: usize = 64;

/// The longest reason of a "not ready" or "failed" answer the logs show, in
/// characters.
pub(crate) const MAX_REASON_CHARS: usize = 512;

/// One composer process the sequencer serves, known by the instance of its
/// secret.
pub(crate) struct Session {
    pub(crate) instance: B128,
    /// For the logs.
    pub(crate) name: String,
    /// The latest subscription, while it is open.
    subscription: Option<Subscription>,
    pub(crate) outbox: Outbox,
    /// The last ticket for which a strike ranks its blocks last.
    strike_until: u64,
    /// Its pace on Live, Future and plain Sync tickets.
    pub(crate) block_pace: Pace,
    /// Its pace on rich Sync tickets.
    rich_pace: Pace,
}

/// A composer's pace on one kind of ticket: block tickets, or rich Sync ones.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Pace {
    /// It gave no usable answer in time to ticket `set_by`. A ticket of this
    /// kind waits for it only while no block has arrived.
    pub(crate) behind: bool,
    /// The newest ticket of this kind whose answer, or lack of one, set
    /// `behind`; the result of an older one does not change it.
    set_by: u64,
}

/// An open subscription of a session.
pub(crate) struct Subscription {
    pub(crate) id: u64,
    tickets: mpsc::Sender<TicketOut>,
    end: oneshot::Sender<String>,
}

/// The sessions, oldest first, at most [`MAX_COMPOSERS`].
#[derive(Default)]
pub(crate) struct Sessions {
    table: Vec<Session>,
    /// Composer processes that left [`MAX_UNACKNOWLEDGED`] frames
    /// unacknowledged, the latest [`REFUSED_REMEMBERED`].
    refused: VecDeque<B128>,
    next_subscription: u64,
    /// The numbering of the last session's frames.
    last_numbering: u64,
}

/// A subscription [`Sessions::subscribe`] took.
pub(crate) struct Joined {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) numbering: u64,
    pub(crate) tickets: mpsc::Receiver<TicketOut>,
    pub(crate) ended: oneshot::Receiver<String>,
    /// The process got a new session.
    pub(crate) new: bool,
    /// Its older subscription, which this one ends.
    pub(crate) replaced: Option<Subscription>,
    /// The disconnected session dropped to make room.
    pub(crate) evicted: Option<Session>,
}

impl Subscription {
    /// Ends the subscription's stream with `reason`.
    pub(crate) fn end(self, reason: String) {
        let _ = self.end.send(reason);
    }
}

impl Session {
    pub(crate) const fn connected(&self) -> bool {
        self.subscription.is_some()
    }

    /// Queues `out` for the session's writer.
    pub(crate) fn queue(&self, out: TicketOut) -> Result<(), String> {
        let subscription = self
            .subscription
            .as_ref()
            .ok_or_else(|| "the composer's subscription ended".to_owned())?;
        subscription
            .tickets
            .try_send(out)
            .map_err(|error| match error {
                TrySendError::Full(_) => "the composer's ticket queue is full".to_owned(),
                TrySendError::Closed(_) => "the composer's subscription ended".to_owned(),
            })
    }

    /// Ends its subscription, if one is open, with `reason`.
    pub(crate) fn end(&mut self, reason: String) {
        if let Some(subscription) = self.subscription.take() {
            subscription.end(reason);
        }
    }

    /// Its pace on tickets of `kind`'s kind.
    pub(crate) const fn pace(&self, kind: &TicketKind) -> &Pace {
        if kind.is_rich() {
            &self.rich_pace
        } else {
            &self.block_pace
        }
    }
}

impl Sessions {
    /// Serves composer process `instance`, named `name`, on a new
    /// subscription in its own session, which keeps its frames and numbering,
    /// or in a new one, which takes the place of the oldest disconnected one
    /// when the table is full.
    ///
    /// # Errors
    ///
    /// `instance` left too many frames unacknowledged (`FAILED_PRECONDITION`),
    /// or every one of [`MAX_COMPOSERS`] sessions is connected
    /// (`RESOURCE_EXHAUSTED`).
    pub(crate) fn subscribe(&mut self, instance: B128, name: &str) -> Result<Joined, Status> {
        if self.refused.contains(&instance) {
            return Err(Status::failed_precondition(format!(
                "composer process {instance} left {MAX_UNACKNOWLEDGED} outcome and dispose frames unacknowledged and missed the ones after; restart it"
            )));
        }
        let existing = self.table.iter().position(|s| s.instance == instance);
        let evicted = match existing {
            None if self.table.len() >= MAX_COMPOSERS => {
                let Some(index) = self.table.iter().position(|s| !s.connected()) else {
                    return Err(Status::resource_exhausted(format!(
                        "the table of composers is full: {MAX_COMPOSERS} are connected"
                    )));
                };
                Some(self.table.remove(index))
            }
            _ => None,
        };
        let (tickets, ticket_queue) = mpsc::channel(TICKET_QUEUE);
        let (end, ended) = oneshot::channel();
        let id = self.next_subscription;
        self.next_subscription += 1;
        let subscription = Subscription { id, tickets, end };
        let name = log_name(name, instance);
        let (session, replaced) = if let Some(index) = existing {
            let session = &mut self.table[index];
            session.name = name;
            let replaced = session.subscription.replace(subscription);
            (&*session, replaced)
        } else {
            self.last_numbering += 1;
            self.table.push(Session {
                instance,
                name,
                subscription: Some(subscription),
                outbox: Outbox::new(self.last_numbering),
                strike_until: 0,
                block_pace: Pace::default(),
                rich_pace: Pace::default(),
            });
            (&self.table[self.table.len() - 1], None)
        };
        Ok(Joined {
            id,
            name: session.name.clone(),
            numbering: session.outbox.numbering(),
            tickets: ticket_queue,
            ended,
            new: existing.is_none(),
            replaced,
            evicted,
        })
    }

    pub(crate) fn get(&self, instance: B128) -> Option<&Session> {
        self.table.iter().find(|s| s.instance == instance)
    }

    pub(crate) fn get_mut(&mut self, instance: B128) -> Option<&mut Session> {
        self.table.iter_mut().find(|s| s.instance == instance)
    }

    /// The session whose open subscription is `id`.
    pub(crate) fn current(&mut self, id: u64) -> Option<&mut Session> {
        self.table
            .iter_mut()
            .find(|s| s.subscription.as_ref().is_some_and(|open| open.id == id))
    }

    /// Subscription `id` ended; its session stays, disconnected.
    pub(crate) fn unsubscribe(&mut self, id: u64) {
        if let Some(session) = self.current(id) {
            session.subscription = None;
        }
    }

    /// Drops the session of `instance`, with its frames.
    pub(crate) fn remove(&mut self, instance: B128) -> Option<Session> {
        let index = self.table.iter().position(|s| s.instance == instance)?;
        Some(self.table.remove(index))
    }

    /// Drops the session of `instance` and refuses that process from now on.
    pub(crate) fn refuse(&mut self, instance: B128) -> Option<Session> {
        if self.refused.len() >= REFUSED_REMEMBERED {
            self.refused.pop_front();
        }
        self.refused.push_back(instance);
        self.remove(instance)
    }

    /// The connected sessions, oldest first.
    pub(crate) fn connected(&self) -> impl Iterator<Item = &Session> {
        self.table.iter().filter(|s| s.connected())
    }

    /// `instance` gave a usable answer in time to `ticket`: it is not behind
    /// on tickets of its kind, unless a newer one set that pace.
    pub(crate) fn kept_up(&mut self, instance: B128, ticket: &Ticket) {
        if let Some((pace, _)) = self.paced(instance, ticket) {
            pace.behind = false;
        }
    }

    /// `instance` gave no usable answer in time to `ticket`: it is behind on
    /// tickets of its kind, unless a newer one set that pace. Returns its
    /// name when it was not behind on them until now.
    pub(crate) fn fell_behind(&mut self, instance: B128, ticket: &Ticket) -> Option<String> {
        let (pace, name) = self.paced(instance, ticket)?;
        (!std::mem::replace(&mut pace.behind, true)).then(|| name.clone())
    }

    /// The pace of `instance` on tickets of `ticket`'s kind, which `ticket`
    /// sets unless a newer one of that kind set it, with its name.
    fn paced(&mut self, instance: B128, ticket: &Ticket) -> Option<(&mut Pace, &String)> {
        let session = self.get_mut(instance)?;
        let pace = if ticket.kind.is_rich() {
            &mut session.rich_pace
        } else {
            &mut session.block_pace
        };
        if ticket.id < pace.set_by {
            return None;
        }
        pace.set_by = ticket.id;
        Some((pace, &session.name))
    }

    /// Ranks the blocks of `instance` last for the [`STRIKE_TICKETS`] tickets
    /// after `ticket`.
    pub(crate) fn strike(&mut self, instance: B128, ticket: u64) {
        if let Some(session) = self.get_mut(instance) {
            session.strike_until = ticket + STRIKE_TICKETS;
        }
    }

    /// Whether a strike ranks the blocks of `instance` last for `ticket`.
    pub(crate) fn has_strike(&self, instance: B128, ticket: u64) -> bool {
        self.get(instance)
            .is_some_and(|session| ticket <= session.strike_until)
    }

    /// Every session, oldest first.
    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Session> {
        self.table.iter()
    }
}

/// The name the logs show for composer process `instance`: `name`, capped and
/// cleaned, or its instance's first four bytes.
fn log_name(name: &str, instance: B128) -> String {
    if name.trim().is_empty() {
        return hex::encode(&instance[..4]);
    }
    log_text(name, MAX_NAME_CHARS)
}

/// Text a composer sent, as the logs show it: its first `max_chars`
/// characters, with control characters replaced.
pub(crate) fn log_text(text: &str, max_chars: usize) -> String {
    text.chars()
        .take(max_chars)
        .map(|c| {
            if c.is_control() {
                char::REPLACEMENT_CHARACTER
            } else {
                c
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use alloy_eips::BlockNumHash;
    use eez_driver::SlotKind;

    use super::*;

    #[test]
    fn a_strike_ranks_last_for_the_next_tickets_and_no_longer() {
        let mut sessions = Sessions::default();
        let instance = B128::repeat_byte(1);
        sessions.subscribe(instance, "").unwrap();
        sessions.strike(instance, 10);
        assert!(sessions.has_strike(instance, 11));
        assert!(sessions.has_strike(instance, 10 + STRIKE_TICKETS));
        assert!(!sessions.has_strike(instance, 11 + STRIKE_TICKETS));
    }

    /// The result of an older ticket, landing after a newer ticket's, leaves
    /// the pace the newer one set.
    #[test]
    fn an_older_tickets_result_does_not_change_the_pace() {
        let mut sessions = Sessions::default();
        let instance = B128::repeat_byte(1);
        sessions.subscribe(instance, "").unwrap();
        let live = |id| Ticket {
            sequencer_instance: B128::ZERO,
            id,
            kind: TicketKind::Block(SlotKind::Live),
            parent: BlockNumHash::default(),
            timestamp: 0,
        };
        let behind = |sessions: &Sessions| sessions.get(instance).unwrap().block_pace.behind;
        sessions.kept_up(instance, &live(2));
        assert_eq!(sessions.fell_behind(instance, &live(1)), None);
        assert!(!behind(&sessions));
        assert!(sessions.fell_behind(instance, &live(3)).is_some());
        sessions.kept_up(instance, &live(2));
        assert!(behind(&sessions));
    }
}
