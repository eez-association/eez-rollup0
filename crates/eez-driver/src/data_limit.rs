//! The settlement data the blocks of one Sync interval may carry.
//!
//! A batch covers at least one interval, the K blocks up to a Sync height, so
//! an interval with more data than one postBatch carries could never settle.

use std::sync::{Arc, Mutex};

use alloy_eips::{BlockNumHash, Encodable2718, Typed2718};
use alloy_primitives::Bytes;
use eez_primitives::SYSTEM_TX_TYPE;
use reth_primitives_traits::{AlloyBlockHeader, Block as _, BlockBody as _};
use reth_storage_api::{BlockReader, BlockSource};

use crate::error::{DriverError, DriverResult};
use eez_timing::RollupTiming;

/// Limits the L2 txs of each Sync interval to the bytes one postBatch carries.
/// Clones share the Sync grid.
#[derive(Debug, Clone)]
pub struct IntervalDataLimit {
    timing: RollupTiming,
    l2_genesis_timestamp: u64,
    /// What an interval's txs may cost from each timestamp on, ascending: the
    /// least from then on, since it may settle after a later fork.
    capacities: Arc<[(u64, u64)]>,
    /// A height on the latest Sync grid.
    sync_height: Arc<Mutex<Option<u64>>>,
}

impl IntervalDataLimit {
    /// `capacities` are what an interval's txs may cost from each L1 fork's
    /// timestamp on, at least one, in any order. No block fits until
    /// [`Self::set_sync_height`] is called.
    #[must_use]
    pub fn new(
        timing: RollupTiming,
        l2_genesis_timestamp: u64,
        mut capacities: Vec<(u64, u64)>,
    ) -> Self {
        capacities.sort_unstable();
        let mut least = u64::MAX;
        for (_, capacity) in capacities.iter_mut().rev() {
            least = least.min(*capacity);
            *capacity = least;
        }
        Self {
            timing,
            l2_genesis_timestamp,
            capacities: capacities.into(),
            sync_height: Arc::default(),
        }
    }

    /// Moves the Sync grid to the one `sync_height` lies on.
    pub fn set_sync_height(&self, sync_height: u64) {
        *self.sync_height.lock().expect("Sync grid poisoned") = Some(sync_height);
    }

    /// Moves the Sync grid to the one of the L1 block at `l1_timestamp`, as
    /// the scheduler places Sync heights.
    pub fn set_sync_grid(&self, l1_timestamp: u64) {
        let sync_height = l1_timestamp
            .saturating_add(self.timing.l1_block_time().as_secs())
            .saturating_sub(self.l2_genesis_timestamp)
            / self.timing.l2_block_time().as_secs();
        self.set_sync_height(sync_height);
    }

    /// What a tx of `len` bytes, EIP-2718 encoded, costs: those bytes and
    /// their length prefix.
    #[must_use]
    pub const fn tx_cost(len: usize) -> u64 {
        len as u64 + (len | 1).ilog2() as u64 / 7 + 1
    }

    /// What the txs of a whole interval may cost at `timestamp`.
    #[must_use]
    pub fn capacity(&self, timestamp: u64) -> u64 {
        self.capacities
            .iter()
            .rev()
            .find(|(from, _)| *from <= timestamp)
            .or_else(|| self.capacities.first())
            .map_or(0, |(_, capacity)| *capacity)
    }

    /// What the txs of `parent`'s child at `timestamp` may cost: the capacity
    /// less the txs of the interval's blocks up to `parent`. Zero at a Sync
    /// height, whose block must be empty to end a batch chunk. The interval
    /// starts after the last Sync height whose block can end a batch: when the
    /// grid moved, up to 2K - 1 blocks back.
    ///
    /// # Errors
    ///
    /// The Sync grid is not set, or `provider` lacks a block of the interval.
    pub fn remaining<P: BlockReader>(
        &self,
        provider: &P,
        parent: BlockNumHash,
        timestamp: u64,
    ) -> DriverResult<u64> {
        let sync_height = *self.sync_height.lock().expect("Sync grid poisoned");
        let sync_height = sync_height.ok_or_else(|| {
            DriverError::Provider("the Sync grid is unknown until L1 is read".to_owned())
        })?;
        let BlockNumHash {
            mut number,
            mut hash,
        } = parent;
        if self.timing.on_sync_grid(number + 1, sync_height) {
            return Ok(0);
        }
        let mut remaining = self.capacity(timestamp);
        for _ in 1..2 * self.timing.k() {
            if number == 0 {
                break;
            }
            let block = provider
                .find_block_by_hash(hash, BlockSource::Any)
                .map_err(|e| DriverError::Provider(e.to_string()))?
                .ok_or(DriverError::MissingHeader {
                    block_number: number,
                })?;
            let txs = block.body().transactions();
            // A rich Sync block, the only one with system txs, ends its own batch.
            if self.timing.on_sync_grid(number, sync_height)
                && (txs.is_empty() || txs.iter().any(|tx| tx.ty() == SYSTEM_TX_TYPE))
            {
                break;
            }
            for tx in txs {
                remaining = remaining.saturating_sub(Self::tx_cost(tx.encode_2718_len()));
            }
            hash = block.header().parent_hash();
            number -= 1;
        }
        Ok(remaining)
    }

    /// Why `txs`, EIP-2718 encoded, are over what `parent`'s child at
    /// `timestamp` may carry; `None` when they are not.
    ///
    /// # Errors
    ///
    /// As [`Self::remaining`].
    pub fn excess<P: BlockReader>(
        &self,
        provider: &P,
        parent: BlockNumHash,
        timestamp: u64,
        txs: &[Bytes],
    ) -> DriverResult<Option<String>> {
        let cost: u64 = txs.iter().map(|tx| Self::tx_cost(tx.len())).sum();
        let remaining = self.remaining(provider, parent, timestamp)?;
        Ok((cost > remaining).then(|| {
            format!(
                "it carries {cost} bytes of settlement data, over the {remaining} left in its Sync interval; its composer's EEZ_SETTLEMENT_PROFILE and EEZ_MAX_POSTBATCH_GAS must be the sequencer's"
            )
        }))
    }
}

#[cfg(test)]
mod tests {
    use alloy_consensus::{Header, TxLegacy};
    use alloy_primitives::{B256, Signature};
    use reth_ethereum_primitives::{Block, BlockBody, TransactionSigned};
    use reth_provider::test_utils::MockEthProvider;

    use super::*;

    const TIMING: RollupTiming = RollupTiming::new(12_000, 2_000, 4_000, 1_500);
    const GENESIS_TS: u64 = 1_700_000_000;

    fn limit(capacities: Vec<(u64, u64)>) -> IntervalDataLimit {
        IntervalDataLimit::new(TIMING, GENESIS_TS, capacities)
    }

    /// A fork that lowers the capacity counts from the start, one that raises
    /// it only once active.
    #[test]
    fn the_capacity_is_the_least_from_now_on() {
        let limit = limit(vec![(30, 9), (0, 6), (20, 2), (10, 4)]);
        for (timestamp, capacity) in [(0, 2), (10, 2), (29, 2), (30, 9), (u64::MAX, 9)] {
            assert_eq!(limit.capacity(timestamp), capacity, "at {timestamp}");
        }
    }

    #[test]
    fn a_tx_costs_its_bytes_and_its_length_prefix() {
        for (len, cost) in [(0, 1), (127, 128), (128, 130)] {
            assert_eq!(IntervalDataLimit::tx_cost(len), cost);
        }
    }

    /// A chain of `len` blocks after genesis, each with a tx but those at the
    /// heights `empty` names; the blocks' ids, genesis first.
    fn chain(len: u64, empty: impl Fn(u64) -> bool) -> (MockEthProvider, Vec<BlockNumHash>) {
        let provider = MockEthProvider::default();
        let mut blocks = vec![BlockNumHash::new(0, B256::ZERO)];
        for number in 1..=len {
            let tx = TxLegacy {
                input: Bytes::from(vec![1; 50]),
                ..Default::default()
            };
            let tx = TransactionSigned::new_unhashed(tx.into(), Signature::test_signature());
            let block = Block {
                header: Header {
                    number,
                    parent_hash: blocks[number as usize - 1].hash,
                    ..Default::default()
                },
                body: BlockBody {
                    transactions: if empty(number) { vec![] } else { vec![tx] },
                    ..Default::default()
                },
            };
            let hash = block.header.hash_slow();
            blocks.push(BlockNumHash::new(number, hash));
            provider.add_block(hash, block);
        }
        (provider, blocks)
    }

    /// What `parent`'s child may cost under `limit`, in txs of [`chain`]
    /// taken off a capacity of 2,000.
    fn txs_before(
        limit: &IntervalDataLimit,
        provider: &MockEthProvider,
        parent: BlockNumHash,
    ) -> u64 {
        let tx = provider.blocks.lock()[&parent.hash].body.transactions[0].encode_2718_len();
        let used = 2_000 - limit.remaining(provider, parent, 0).unwrap();
        let cost = IntervalDataLimit::tx_cost(tx);
        assert!(used.is_multiple_of(cost));
        used / cost
    }

    /// Each interval starts afresh after its Sync height, whose block gets
    /// nothing, wherever the grid lies relative to genesis.
    #[test]
    fn an_interval_shares_one_capacity() {
        for offset in 0..6 {
            let on_grid = |number: u64| (number + offset).is_multiple_of(6);
            let (provider, blocks) = chain(20, on_grid);
            let limit = limit(vec![(0, 2_000)]);
            assert!(
                limit.remaining(&provider, blocks[1], 0).is_err(),
                "no grid yet"
            );
            // Two L1 blocks after a genesis `offset` L2 blocks past an L1 one.
            limit.set_sync_grid(GENESIS_TS + 24 - 2 * offset);
            for parent in &blocks {
                let number = parent.number;
                if on_grid(number + 1) {
                    assert_eq!(limit.remaining(&provider, *parent, 0).unwrap(), 0);
                } else if number == 0 || on_grid(number) {
                    assert_eq!(limit.remaining(&provider, *parent, 0).unwrap(), 2_000);
                } else {
                    let used = (1..=number).rev().take_while(|number| !on_grid(*number));
                    let used = used.count() as u64;
                    assert_eq!(
                        txs_before(&limit, &provider, *parent),
                        used,
                        "{number}, {offset}"
                    );
                }
            }
        }
    }

    /// When the grid moves from 6 and 12 to 7 and 13, the batch that ends at
    /// 13 starts after 6, since the block at 7 cannot end one: block 7 counts.
    #[test]
    fn an_interval_the_grid_moved_in_counts_every_block() {
        let (provider, blocks) = chain(12, |number| number == 6);
        let limit = limit(vec![(0, 2_000)]);
        limit.set_sync_height(12);
        assert_eq!(txs_before(&limit, &provider, blocks[10]), 4);
        limit.set_sync_height(13);
        assert_eq!(txs_before(&limit, &provider, blocks[10]), 9);
        assert_eq!(limit.remaining(&provider, blocks[12], 0).unwrap(), 0);
    }
}
