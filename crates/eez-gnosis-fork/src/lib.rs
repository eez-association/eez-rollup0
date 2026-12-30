//! The Gnosis Chain EEZ fork: the rules by which Gnosis Chain stops being
//! driven by the Gnosis Beacon Chain and continues as an EEZ rollup.
//!
//! - [`fork`]: the fork's parameters, the first EEZ-era block and its
//!   timestamp, and the `prevRandao` hash chain.
//! - [`wind_down`]: the beacon chain wind-down, which exits every validator
//!   of the frozen beacon state a few per block, and the beacon state root
//!   after each block.
//! - [`payout`]: the system calls that pay a block's exits.
//!
//! Nothing here executes a block or reads a chain: the block executor and the
//! header rule call in.

#![cfg_attr(not(test), warn(unused_crate_dependencies))]

mod beacon_state;
pub mod fork;
pub mod payout;
mod ssz;
pub mod transition;
pub mod wind_down;

#[doc(inline)]
pub use beacon_state::BeaconStateError;
#[cfg(any(test, feature = "test-utils"))]
pub use beacon_state::testing;
#[doc(inline)]
pub use fork::{CONFIG_KEY, ConfigError, GnosisFork, GnosisForkConfig, child_timestamp};
#[doc(inline)]
pub use payout::{Payout, gno_base_units};
#[doc(inline)]
pub use ssz::SszError;
#[doc(inline)]
pub use transition::Transition;
#[doc(inline)]
pub use wind_down::{Exit, Payee, WindDown, WindDownError};
