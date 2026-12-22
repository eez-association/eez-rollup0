//! The finality sweep: on each move of a finalized head, drops each held tx
//! whose sender's nonce at the finalized block of its source chain has passed
//! it, or whose block stands at or below the finalized L2 block. Nothing else
//! drops a held tx; a charge may evict one.

use std::pin::Pin;
use std::sync::Arc;

use alloy_eips::BlockNumHash;
use futures_util::{Stream, StreamExt};
use reth_chain_state::ForkChoiceSubscriptions;
use reth_primitives_traits::BlockHeader;
use reth_storage_api::StateProviderBox;
use tracing::{Level, event};

use crate::composer::nonces::source_nonce;
use crate::held_pool::HeldPool;
use crate::ingress::Direction;
use crate::local::provider::{ChainProvider, HeaderReader, StateSnapshotProvider};

/// The moves of a chain's finalized block.
pub type FinalizedMoves = Pin<Box<dyn Stream<Item = BlockNumHash> + Send>>;

/// The moves of `chain`'s finalized block from now on, without the block it
/// has finalized when called.
pub fn finalized_moves<P>(chain: &P) -> FinalizedMoves
where
    P: ForkChoiceSubscriptions,
    P::Header: BlockHeader,
{
    Box::pin(
        chain
            .finalized_block_stream()
            .map(|header| header.num_hash()),
    )
}

/// The source chain of one direction's held txs, as the sweep reads it.
struct SourceChain {
    /// Its name in the logs.
    name: &'static str,
    /// The held txs whose nonces it holds.
    direction: Direction,
    headers: Arc<dyn HeaderReader>,
    states: Arc<dyn StateSnapshotProvider>,
    /// Whether the last read found a finalized block. It starts true, so a
    /// chain that reports none is logged at the first sweep.
    reports_finalized: bool,
}

impl SourceChain {
    fn new(name: &'static str, direction: Direction, chain: &ChainProvider) -> Self {
        Self {
            name,
            direction,
            headers: Arc::clone(&chain.headers),
            states: Arc::clone(&chain.provider),
            reports_finalized: true,
        }
    }

    /// Its finalized block and the state after it. `None` when it reports no
    /// finalized block, logged when that starts and when it ends, or when a
    /// read fails, logged.
    fn finalized_state(&mut self) -> Option<(BlockNumHash, StateProviderBox)> {
        let finalized = match self.headers.finalized() {
            Ok(finalized) => finalized,
            Err(error) => {
                self.unread(&error.to_string());
                return None;
            }
        };
        let Some(block) = finalized else {
            if self.reports_finalized {
                event!(
                    name: "eez.composer.held.no_finalized_block",
                    Level::WARN,
                    event_name = "eez.composer.held.no_finalized_block",
                    chain = self.name,
                    direction = ?self.direction,
                    "the {{chain}} reports no finalized block: no held {{direction}} tx is dropped by its nonce until it reports one",
                );
            }
            self.reports_finalized = false;
            return None;
        };
        if !self.reports_finalized {
            event!(
                name: "eez.composer.held.finalized_block_reported",
                Level::INFO,
                event_name = "eez.composer.held.finalized_block_reported",
                chain = self.name,
                direction = ?self.direction,
                finalized.number = block.number,
                finalized.hash = %block.hash,
                "the {{chain}} reports a finalized block, #{{finalized.number}}: held {{direction}} txs whose nonces are final there are dropped",
            );
        }
        self.reports_finalized = true;
        match self.states.state_by_block_hash(block.hash) {
            Ok(state) => Some((block, state)),
            Err(error) => {
                self.unread(&error.to_string());
                None
            }
        }
    }

    fn unread(&self, error: &str) {
        event!(
            name: "eez.composer.held.finalized_state_unread",
            Level::WARN,
            event_name = "eez.composer.held.finalized_state_unread",
            chain = self.name,
            direction = ?self.direction,
            error,
            "cannot read the {{chain}}'s finalized state: {{error}}; no held {{direction}} tx is dropped by its nonce this sweep",
        );
    }
}

/// Drops one rollup's held txs whose nonces are final, an inbound tx at the
/// embedded L1's finalized block and an outbound one at the rollup's L2's,
/// and those whose block is final on the rollup's L2.
pub struct FinalitySweep {
    rollup_id: u64,
    pool: Arc<HeldPool>,
    l1: SourceChain,
    l2: SourceChain,
}

impl std::fmt::Debug for FinalitySweep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FinalitySweep")
            .field("rollup_id", &self.rollup_id)
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

impl FinalitySweep {
    /// The sweep of `rollup_id`'s held `pool`, reading inbound nonces on
    /// `l1`, the embedded L1, and outbound ones on `l2`, the rollup's L2.
    #[must_use]
    pub fn new(
        rollup_id: u64,
        pool: Arc<HeldPool>,
        l1: &ChainProvider,
        l2: &ChainProvider,
    ) -> Self {
        Self {
            rollup_id,
            pool,
            l1: SourceChain::new("embedded L1", Direction::Inbound, l1),
            l2: SourceChain::new("L2", Direction::Outbound, l2),
        }
    }

    /// Drops the held txs whose sender's nonce has passed them at the
    /// finalized block of their source chain, or whose block stands at or
    /// below the L2's finalized block, and logs what it dropped.
    pub fn sweep(&mut self) {
        let rollup_id = self.rollup_id;
        let l1 = self.l1.finalized_state();
        let l2 = self.l2.finalized_state();
        let l2_finalized = l2.as_ref().map(|(block, _)| block.number);
        let swept = self
            .pool
            .drop_finalized(rollup_id, l2_finalized, |sender, direction| {
                let (_, state) = match direction {
                    Direction::Inbound => l1.as_ref(),
                    Direction::Outbound => l2.as_ref(),
                }?;
                source_nonce(state.as_ref(), rollup_id, sender, direction)
            });
        let inbound_dropped = swept
            .dropped
            .iter()
            .filter(|tx| tx.direction == Direction::Inbound)
            .count();
        let outbound_dropped = swept.dropped.len() - inbound_dropped;
        let in_final_block_dropped = swept.in_final_block;
        event!(
            name: "eez.composer.held.swept",
            Level::INFO,
            event_name = "eez.composer.held.swept",
            rollup_id,
            l1_finalized = l1.as_ref().map(|(block, _)| block.number),
            l2_finalized,
            inbound_dropped,
            outbound_dropped,
            in_final_block_dropped,
            held = self.pool.len(),
            "swept the held txs at the finalized blocks: {{inbound_dropped}} inbound and {{outbound_dropped}} outbound dropped, {{in_final_block_dropped}} of them built into a final block, {{held}} held",
        );
    }

    /// Sweeps once, then at each move of `l1` or `l2`, the finalized blocks
    /// of the embedded L1 and the rollup's L2, until both end. Each sweep
    /// runs on a blocking thread, since it reads the chains' databases.
    pub async fn run(mut self, l1: FinalizedMoves, l2: FinalizedMoves) {
        self = self.sweep_on_blocking_thread().await;
        let mut moves = futures_util::stream::select(l1, l2);
        while moves.next().await.is_some() {
            self = self.sweep_on_blocking_thread().await;
        }
    }

    async fn sweep_on_blocking_thread(mut self) -> Self {
        tokio::task::spawn_blocking(move || {
            self.sweep();
            self
        })
        .await
        .expect("the held-pool sweep panicked or was cancelled")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    use alloy_primitives::{Address, B256, TxHash, U256};
    use eez_evm::EezEvmConfig;
    use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};
    use reth_storage_api::{StateProviderFactory, errors::provider::ProviderResult};

    use crate::composer::tests::{chain_spec, held};

    const A: Address = Address::repeat_byte(0x0a);
    const B: Address = Address::repeat_byte(0x0b);

    /// A chain with a state per block hash, whose finalized block the test
    /// sets. Its latest state is the head's.
    #[derive(Debug)]
    struct Chain {
        head: B256,
        states: HashMap<B256, MockEthProvider>,
        finalized: Mutex<Option<BlockNumHash>>,
    }

    impl Chain {
        /// `sender`'s nonce is `nonces[i].1` at the block hashed `nonces[i].0`;
        /// the first is the head.
        fn new(sender: Address, nonces: &[(B256, u64)]) -> Arc<Self> {
            let states = nonces
                .iter()
                .map(|(hash, nonce)| {
                    let state = MockEthProvider::new();
                    state.add_account(sender, ExtendedAccount::new(*nonce, U256::ZERO));
                    (*hash, state)
                })
                .collect();
            Arc::new(Self {
                head: nonces[0].0,
                states,
                finalized: Mutex::new(None),
            })
        }

        fn finalize(&self, number: u64, hash: B256) {
            *self.finalized.lock().unwrap() = Some(BlockNumHash::new(number, hash));
        }

        fn provider(self: &Arc<Self>) -> ChainProvider {
            ChainProvider {
                provider: Arc::clone(self) as _,
                headers: Arc::clone(self) as _,
                evm_config: EezEvmConfig::new(Arc::new(chain_spec())).unwrap(),
            }
        }

        fn state(&self, hash: B256) -> ProviderResult<StateProviderBox> {
            self.states.get(&hash).map_or(
                Err(reth_storage_api::errors::ProviderError::StateForHashNotFound(hash)),
                StateProviderFactory::latest,
            )
        }
    }

    impl HeaderReader for Chain {
        fn header_by_number(
            &self,
            _num: u64,
        ) -> Result<Option<alloy_consensus::Header>, Box<dyn std::error::Error + Send + Sync>>
        {
            Ok(None)
        }

        fn best_block_number(&self) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
            Ok(0)
        }

        fn finalized(
            &self,
        ) -> Result<Option<BlockNumHash>, Box<dyn std::error::Error + Send + Sync>> {
            Ok(*self.finalized.lock().unwrap())
        }
    }

    impl StateSnapshotProvider for Chain {
        fn latest(&self) -> ProviderResult<StateProviderBox> {
            self.state(self.head)
        }

        fn state_by_block_hash(&self, hash: B256) -> ProviderResult<StateProviderBox> {
            self.state(hash)
        }
    }

    fn held_hashes(pool: &HeldPool) -> Vec<TxHash> {
        pool.txs().iter().map(|tx| tx.hash).collect()
    }

    /// A tx in no standing block is dropped only once its sender's nonce has
    /// passed it at the finalized block of its source chain, whatever its
    /// nonce at the head: a chain that reports no finalized block, or whose
    /// finalized state cannot be read, keeps every such tx of its direction.
    #[test]
    fn the_sweep_drops_only_what_finality_decides() {
        let (l1_head, l1_final, l1_unread) = (
            B256::repeat_byte(0x1a),
            B256::repeat_byte(0x1f),
            B256::repeat_byte(0x10),
        );
        let (l2_head, l2_final) = (B256::repeat_byte(0x2a), B256::repeat_byte(0x2f));
        let l1 = Chain::new(A, &[(l1_head, 3), (l1_final, 1)]);
        let l2 = Chain::new(B, &[(l2_head, 3), (l2_final, 2)]);
        let pool = Arc::new(HeldPool::new());
        let txs = [
            held(A, Direction::Inbound, 0, 1),
            held(A, Direction::Inbound, 1, 2),
            held(A, Direction::Inbound, 2, 3),
            held(B, Direction::Outbound, 0, 4),
            held(B, Direction::Outbound, 1, 5),
            held(B, Direction::Outbound, 2, 6),
        ];
        for tx in &txs {
            pool.push_contiguous(tx.clone(), 0).unwrap();
        }
        pool.record_block(
            &[txs[3].hash],
            BlockNumHash::new(5, B256::repeat_byte(0x55)),
        );
        let mut sweep = FinalitySweep::new(1, Arc::clone(&pool), &l1.provider(), &l2.provider());
        let held_from = |first: usize| txs[first..].iter().map(|tx| tx.hash).collect::<Vec<_>>();

        sweep.sweep();
        assert_eq!(held_hashes(&pool), held_from(0), "no finalized block");

        l1.finalize(9, l1_unread);
        sweep.sweep();
        assert_eq!(held_hashes(&pool), held_from(0), "an unread state");

        l1.finalize(10, l1_final);
        sweep.sweep();
        assert_eq!(
            held_hashes(&pool),
            held_from(1),
            "inbound nonce 1 at the L1's finalized block, none at the L2's"
        );

        l2.finalize(20, l2_final);
        sweep.sweep();
        assert_eq!(
            held_hashes(&pool),
            [txs[1].hash, txs[2].hash, txs[5].hash],
            "outbound nonce 2 at the L2's finalized block"
        );
    }
}
