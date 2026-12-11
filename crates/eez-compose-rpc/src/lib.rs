//! `compose.v1` over gRPC: a composer follows the chain of the sequencer it
//! dials and builds the blocks that sequencer asks for.
//!
//! The sequencer's [`ComposeServer`] streams its signed heads and the
//! [`Ticket`]s of its [`RemoteComposers`], which takes the best answer its
//! reth accepts. The composer's [`SequencerClient`] feeds the heads to the
//! unsafe-head follower, and its [`BlockProducer`] answers the tickets once
//! the follower has adopted their parents; it skips a ticket when a later one
//! arrives before it starts on that ticket's block. The link runs in plaintext
//! or with mutual TLS ([`ServerTls`], [`ClientTls`]).

mod block_producer;
mod client;
mod config;
#[cfg(test)]
mod frame_tests;
#[cfg(test)]
mod link_tests;
mod newest_ticket;
mod outbox;
#[cfg(test)]
mod producer_tests;
mod remote_composers;
mod remote_sync;
mod secret;
mod selection;
#[cfg(test)]
mod selection_tests;
mod server;
mod sessions;
#[cfg(test)]
mod support;
#[cfg(test)]
mod sync_tests;
mod ticket;
#[cfg(test)]
mod ticket_tests;
mod tls;
#[cfg(test)]
mod tls_tests;
mod wire;
#[cfg(test)]
mod wire_tests;

use std::time::Duration;

pub use block_producer::{BlockProducer, HeldPoolComposer};
pub use client::{
    EndpointError, FrameNumber, Refused, Request, SequencerClient, SequencerEndpoint,
};
pub use config::{ComposeConfig, Mismatch, chain_spec_digest};
pub use newest_ticket::NewestTicket;
pub use remote_composers::RemoteComposers;
pub use remote_sync::{check_sync_compose_time, sync_compose_time};
pub use server::ComposeServer;
pub use ticket::{Ticket, TicketKind};
pub use tls::{ClientTls, LinkSecurity, ServerTls, TlsError, TlsFiles};
pub use wire::RichSyncTerms;

/// The `compose.v1` protocol version both sides must speak.
pub const COMPOSE_VERSION: u32 = 1;

/// Cap on one message, on encode and on decode.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Most blocks one `Blocks` reply holds: the follower's fetch batch.
pub(crate) const MAX_BLOCKS_PER_REPLY: u64 = 64;

/// HTTP/2 keepalive on both sides: a dead peer is noticed in about 3 s.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(2);
