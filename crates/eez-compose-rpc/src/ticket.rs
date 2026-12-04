//! A ticket, the sequencer's request for one block, as both sides read it.

use std::{fmt, time::Duration};

use alloy_eips::BlockNumHash;
use alloy_primitives::B128;
use eez_control_rpc::compose::v1::{self as wire, ticket::Kind};
use eez_control_rpc::presence::{WireError, hash, required};
use eez_driver::SlotKind;
use eez_timing::millis;

use crate::wire::{RichSyncTerms, Wire};

/// The request for the `kind` block that is the child of `parent` at
/// `timestamp`. On the wire it carries the time left to answer; each side
/// holds the deadline on its own clock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ticket {
    /// The sequencer process that issued it, as its welcome's instance names
    /// it.
    pub sequencer_instance: B128,
    /// Unique within one sequencer process.
    pub id: u64,
    pub kind: TicketKind,
    pub parent: BlockNumHash,
    pub timestamp: u64,
}

/// The block a ticket asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TicketKind {
    /// A Live, Future or plain Sync block: a Sync block without cross-chain
    /// effects.
    Block(SlotKind),
    /// A Sync block with the held cross-chain txs the composer can settle.
    RichSync(Box<RichSyncTerms>),
}

impl TicketKind {
    /// Whether it asks for a Sync block with cross-chain effects.
    pub(crate) const fn is_rich(&self) -> bool {
        matches!(self, Self::RichSync(_))
    }
}

impl fmt::Display for TicketKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Block(SlotKind::Live) => "live",
            Self::Block(SlotKind::Future) => "future",
            Self::Block(SlotKind::Sync) => "sync_plain",
            Self::RichSync(_) => "sync",
        })
    }
}

impl Ticket {
    /// The number of the block it asks for.
    pub const fn number(&self) -> u64 {
        self.parent.number.saturating_add(1)
    }

    /// The ticket as sent with `time_left` to answer it.
    pub(crate) fn to_wire(&self, time_left: Duration) -> wire::Ticket {
        let unit = wire::Unit {};
        wire::Ticket {
            id: Some(self.id),
            parent: Some(wire::BlockRef {
                number: Some(self.parent.number),
                hash: self.parent.hash.to_vec(),
            }),
            timestamp: Some(self.timestamp),
            time_left_ms: Some(millis(time_left)),
            kind: Some(match &self.kind {
                TicketKind::Block(SlotKind::Live) => Kind::Live(unit),
                TicketKind::Block(SlotKind::Future) => Kind::Future(unit),
                TicketKind::Block(SlotKind::Sync) => Kind::SyncPlain(unit),
                TicketKind::RichSync(terms) => Kind::Sync(terms.to_wire()),
            }),
        }
    }

    /// The ticket sequencer process `sequencer_instance` sent, and the time
    /// left to answer it.
    pub(crate) fn from_wire(
        sequencer_instance: B128,
        ticket: &wire::Ticket,
    ) -> Result<(Self, Duration), WireError> {
        let parent = ticket.parent.as_ref().ok_or(WireError::Missing("parent"))?;
        let kind = match ticket.kind.as_ref().ok_or(WireError::Missing("kind"))? {
            Kind::Live(_) => TicketKind::Block(SlotKind::Live),
            Kind::Future(_) => TicketKind::Block(SlotKind::Future),
            Kind::SyncPlain(_) => TicketKind::Block(SlotKind::Sync),
            Kind::Sync(slot) => TicketKind::RichSync(Box::new(RichSyncTerms::from_wire(slot)?)),
        };
        let time_left = Duration::from_millis(required(ticket.time_left_ms, "time_left_ms")?);
        let parent_number = required(parent.number, "parent.number")?;
        if parent_number == u64::MAX {
            return Err(WireError::Invalid {
                field: "parent.number",
                reason: "the last block number has no child".to_owned(),
            });
        }
        let ticket = Self {
            sequencer_instance,
            id: required(ticket.id, "id")?,
            kind,
            parent: BlockNumHash::new(parent_number, hash(&parent.hash, "parent.hash")?),
            timestamp: required(ticket.timestamp, "timestamp")?,
        };
        Ok((ticket, time_left))
    }
}
