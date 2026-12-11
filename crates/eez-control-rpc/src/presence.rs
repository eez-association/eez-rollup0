//! Presence checks for wire fields, per the rules in `proto/compose.proto`:
//! an absent required scalar is an error, never zero; a hash is exactly 32
//! bytes, an address exactly 20, and empty means absent.

use alloy_primitives::{Address, B128, B256};

/// A wire field that is absent or malformed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    #[error("{0} is missing")]
    Missing(&'static str),
    #[error("{field} has {len} bytes, expected {expected}")]
    Length {
        field: &'static str,
        len: usize,
        expected: usize,
    },
    #[error("{field} is invalid: {reason}")]
    Invalid { field: &'static str, reason: String },
}

/// A required scalar; absent is an error, never zero.
pub fn required<T: Copy>(value: Option<T>, field: &'static str) -> Result<T, WireError> {
    value.ok_or(WireError::Missing(field))
}

fn fixed<const N: usize>(bytes: &[u8], field: &'static str) -> Result<[u8; N], WireError> {
    if bytes.is_empty() {
        return Err(WireError::Missing(field));
    }
    bytes.try_into().map_err(|_| WireError::Length {
        field,
        len: bytes.len(),
        expected: N,
    })
}

/// A required hash of exactly 32 bytes.
pub fn hash(bytes: &[u8], field: &'static str) -> Result<B256, WireError> {
    fixed::<32>(bytes, field).map(B256::from)
}

/// A required address of exactly 20 bytes.
pub fn address(bytes: &[u8], field: &'static str) -> Result<Address, WireError> {
    fixed::<20>(bytes, field).map(Address::from)
}

/// A required process instance id of exactly 16 bytes.
pub fn instance(bytes: &[u8], field: &'static str) -> Result<B128, WireError> {
    fixed::<16>(bytes, field).map(B128::from)
}
