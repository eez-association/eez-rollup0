//! The newest ticket a composer's block producer has not taken: a later ticket
//! takes its place, since the sequencer closes a ticket when it issues the
//! next.

use std::sync::{Mutex, MutexGuard};

use alloy_primitives::B128;
use tokio::{sync::Notify, time::Instant};
use tracing::{Level, event};

use crate::Ticket;

/// A ticket's sequencer process and id: a new sequencer process numbers its
/// tickets from the start again.
pub(crate) type TicketIdentity = (B128, u64);

/// A place for one ticket and its deadline, shared by the client, which puts
/// each ticket the sequencer sends, and the block producer, which takes it.
#[derive(Debug, Default)]
pub struct NewestTicket {
    waiting: Mutex<Option<(Ticket, Instant)>>,
    put: Notify,
}

impl NewestTicket {
    /// Puts `ticket`, due by `deadline`, in place of the ticket waiting, and
    /// returns that one, superseded.
    pub(crate) fn put(&self, ticket: Ticket, deadline: Instant) -> Option<Ticket> {
        let superseded = self.lock().replace((ticket, deadline));
        self.put.notify_one();
        superseded.map(|(ticket, _)| ticket)
    }

    /// The identity of the ticket waiting, if one waits.
    pub(crate) fn waiting_identity(&self) -> Option<TicketIdentity> {
        self.lock()
            .as_ref()
            .map(|(ticket, _)| (ticket.sequencer_instance, ticket.id))
    }

    /// Takes the ticket waiting, with its deadline, if it is the one
    /// `identity` names; leaves any other.
    pub(crate) fn take(&self, identity: TicketIdentity) -> Option<(Ticket, Instant)> {
        self.lock()
            .take_if(|(ticket, _)| (ticket.sequencer_instance, ticket.id) == identity)
    }

    /// The id of the ticket waiting, once one waits; the ticket stays. A
    /// ticket put while this is pending is found when it is called again, so
    /// dropping it loses none.
    pub(crate) async fn waiting(&self) -> u64 {
        loop {
            let id = self.lock().as_ref().map(|(ticket, _)| ticket.id);
            if let Some(id) = id {
                return id;
            }
            self.put.notified().await;
        }
    }

    /// Whether no ticket waits.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.lock().is_none()
    }

    fn lock(&self) -> MutexGuard<'_, Option<(Ticket, Instant)>> {
        self.waiting.lock().expect("newest ticket poisoned")
    }
}

/// Logs `ticket`, which gets no answer: ticket `later` arrived after it, so
/// the sequencer has closed it.
pub(crate) fn superseded(ticket: &Ticket, later: u64) {
    event!(
        name: "eez.composer.ticket.superseded",
        Level::INFO,
        event_name = "eez.composer.ticket.superseded",
        ticket = ticket.id,
        kind = %ticket.kind,
        superseded_by = later,
        "ticket {{ticket}} is superseded by ticket {{superseded_by}}, which arrived after it; not answered",
    );
}
