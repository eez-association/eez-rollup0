//! The secret a composer process proves its session with.

use std::fmt;

use alloy_primitives::{B128, B256, keccak256};
use eez_control_rpc::presence::{WireError, hash};

/// 32 random bytes a composer process chooses when it starts. The sequencer
/// knows the process by its instance, the first 16 bytes of their keccak256,
/// so only the holder can act in its session. Neither side logs it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Secret(B256);

impl Secret {
    pub(crate) fn random() -> Self {
        Self(B256::random())
    }

    /// The composer process the secret stands for.
    pub(crate) fn instance(&self) -> B128 {
        B128::from_slice(&keccak256(self.0)[..16])
    }

    pub(crate) fn to_vec(self) -> Vec<u8> {
        self.0.to_vec()
    }

    /// The secret in `field`, which must be 32 bytes.
    pub(crate) fn from_wire(bytes: &[u8], field: &'static str) -> Result<Self, WireError> {
        hash(bytes, field).map(Self)
    }
}

#[cfg(test)]
impl From<B256> for Secret {
    fn from(bytes: B256) -> Self {
        Self(bytes)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}
