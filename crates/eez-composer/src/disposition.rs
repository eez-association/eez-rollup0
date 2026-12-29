//! Recovery's charges on a batch's transactions once L1 decides.
//!
//! The optimistic ledger keeps a [`BatchTx`] per transaction, never its body.
//! When a batch leaves the ledger, recovery hands the composer a
//! [`BatchDisposition`] naming the batch's Sync block and the txs it charges,
//! possibly none; the composer holds the bodies and counts the charges.

use alloy_eips::BlockNumHash;
use alloy_primitives::{Address, B256, TxHash};

use crate::ingress::Direction;

/// A batch's transaction as the ledger keeps it: everything recovery decides
/// on, without the body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BatchTx {
    /// Hash of the signed envelope.
    pub hash: TxHash,
    /// Recovered sender.
    pub sender: Address,
    /// Cross-chain axis; with `sender` it names the tx's nonce chain.
    pub direction: Direction,
    /// The tx's nonce in that chain.
    pub nonce: u64,
}

/// What recovery charges one transaction of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxDisposition {
    /// One failed attempt; at
    /// [`MAX_BUNDLE_ATTEMPTS`](crate::composer::MAX_BUNDLE_ATTEMPTS) it and
    /// its nonce suffix are evicted.
    Charge,
    /// One exclusion: its bundle was accepted and missed its target; at
    /// [`MAX_EXCLUSIONS`](crate::composer::MAX_EXCLUSIONS) it and its nonce
    /// suffix are evicted.
    Exclude,
}

/// Recovery's charges on the transactions of one batch, given once, when the
/// batch leaves the ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchDisposition {
    /// Hash of the batch's postBatch L1 tx.
    pub batch_id: B256,
    /// The batch's Sync block, which the charges are about.
    pub block: BlockNumHash,
    /// Each charged tx, in batch order; empty when recovery charges none.
    pub txs: Vec<(TxHash, TxDisposition)>,
}

impl BatchDisposition {
    /// A batch of `block` that leaves the ledger with nothing charged.
    #[must_use]
    pub const fn uncharged(batch_id: B256, block: BlockNumHash) -> Self {
        Self {
            batch_id,
            block,
            txs: Vec::new(),
        }
    }
}
