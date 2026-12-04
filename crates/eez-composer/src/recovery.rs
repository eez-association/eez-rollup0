//! Durable application state paired with a quorum-committed unsafe head.
use std::{collections::BTreeMap, sync::Arc};

use alloy_primitives::{B256, Bytes};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::{HeldPool, InFlightBatches, OptimisticallyIncluded};

type RollupRecovery = (
    Arc<HeldPool>,
    Arc<OptimisticallyIncluded>,
    Arc<InFlightBatches>,
);

#[derive(Debug, Clone)]
pub struct RecoveryState {
    rollups: BTreeMap<u64, RollupRecovery>,
}

impl RecoveryState {
    pub fn new(rollups: BTreeMap<u64, RollupRecovery>) -> Self {
        Self { rollups }
    }

    /// Rollup 1 alone, as most tests configure it.
    #[cfg(test)]
    pub(crate) fn single(
        pool: Arc<HeldPool>,
        ledger: Arc<OptimisticallyIncluded>,
        in_flight: Arc<InFlightBatches>,
    ) -> Self {
        Self::new(BTreeMap::from([(1, (pool, ledger, in_flight))]))
    }

    /// The caller serializes mutations with the conductor's operations lock.
    ///
    /// Each store's JSON is embedded verbatim, not as bytes: serde_json writes
    /// bytes as a number array, which multiplied the checkpoint's size. Raw,
    /// not `Value`, which would turn `u128` fees above `u64::MAX` into floats.
    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        let json = |bytes: Vec<u8>| {
            let text = String::from_utf8(bytes).map_err(|e| e.to_string())?;
            RawValue::from_string(text).map_err(|e| e.to_string())
        };
        let data = self
            .rollups
            .iter()
            .map(|(id, (pool, ledger, in_flight))| {
                Ok((
                    *id,
                    (
                        json(pool.checkpoint()?)?,
                        json(ledger.checkpoint()?)?,
                        json(in_flight.checkpoint()?)?,
                    ),
                ))
            })
            .collect::<Result<BTreeMap<_, _>, String>>()?;
        serde_json::to_vec(&data).map_err(|e| e.to_string())
    }

    pub fn restore(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty() {
            return Ok(());
        }
        type Stores = (Box<RawValue>, Box<RawValue>, Box<RawValue>);
        let data: BTreeMap<u64, Stores> =
            serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if !data.keys().eq(self.rollups.keys()) {
            return Err("checkpoint rollups do not match this node".into());
        }
        for (id, (pool_json, ledger_json, flight_json)) in data {
            let (pool, ledger, in_flight) = &self.rollups[&id];
            pool.restore(pool_json.get().as_bytes())?;
            ledger.restore(ledger_json.get().as_bytes())?;
            in_flight.restore(flight_json.get().as_bytes())?;
        }
        Ok(())
    }
}

/// Contains completed proofs inside the signed transactions. Replaying this
/// record never regenerates a proof, signs a transaction, or changes its target.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Delivery {
    pub rollup_id: u64,
    pub sync_height: u64,
    pub bundle: Vec<Bytes>,
    pub post_batch_hash: B256,
    pub expected_final_root: B256,
    pub target: eez_l1::BundleTarget,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Direction, HeldTx};
    use alloy_consensus::Header;
    use alloy_primitives::Address;
    use reth_primitives_traits::SealedHeader;

    #[test]
    fn checkpoint_restores_queued_and_in_flight_transactions_and_verdicts() {
        let pool = Arc::new(HeldPool::new());
        let ledger = Arc::new(OptimisticallyIncluded::new());
        let bodies = Arc::new(InFlightBatches::new());
        let recovery = RecoveryState::single(pool.clone(), ledger.clone(), bodies.clone());
        let tx = HeldTx {
            raw_tx: Bytes::from_static(&[1, 2, 3]),
            hash: B256::repeat_byte(1),
            attempts: 2,
            sender: Address::repeat_byte(2),
            nonce: 7,
            direction: Direction::Inbound,
            // Above u64::MAX: lossy JSON handling would turn these into floats.
            max_fee_per_gas: u128::MAX,
            priority_fee_per_gas: u128::from(u64::MAX) + 1,
        };
        let fees = |tx: &HeldTx| (tx.max_fee_per_gas, tx.priority_fee_per_gas);
        pool.push_contiguous(tx.clone(), 7).unwrap();
        let queued = recovery.checkpoint().unwrap();
        let drained = pool.pop_all();
        assert_eq!(drained.len(), 1);
        bodies.begin(B256::repeat_byte(3), drained.clone());
        let _ = ledger.begin(
            10,
            B256::repeat_byte(3),
            SealedHeader::seal_slow(Header::default()),
            B256::repeat_byte(4),
            drained
                .iter()
                .map(crate::disposition::BatchTx::from)
                .collect(),
        );
        ledger.mark_failed(10, B256::repeat_byte(3), true);
        let in_flight = recovery.checkpoint().unwrap();
        recovery.restore(&queued).unwrap();
        assert_eq!(pool.len(), 1);
        assert!(ledger.blocking_height(0).is_none());
        assert_eq!(fees(&pool.pop_all()[0]), fees(&tx));
        recovery.restore(&in_flight).unwrap();
        assert!(pool.is_empty());
        assert!(pool.holds(&tx.hash));
        let failed = ledger.failed_for_recovery(0).unwrap();
        assert!(ledger.finish_failed_recovery(failed.sync_height, failed.post_batch_hash));
        crate::in_flight::dispose(
            1,
            &pool,
            &bodies,
            vec![crate::BatchDisposition {
                batch_id: failed.post_batch_hash,
                refuse_at: None,
                keep_released: false,
                txs: vec![(tx.hash, crate::TxDisposition::Requeue)],
            }],
        );
        let restored = pool.pop_all();
        assert_eq!(restored[0].raw_tx, tx.raw_tx);
        assert_eq!(restored[0].attempts, 2);
        assert_eq!(fees(&restored[0]), fees(&tx));
        assert!(failed.slot_skipped);
        assert!(
            RecoveryState::new(BTreeMap::new())
                .restore(&queued)
                .is_err()
        );
    }
}
