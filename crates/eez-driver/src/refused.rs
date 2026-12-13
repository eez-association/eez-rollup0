//! The txs a node keeps out of its L2 pool after it drops their blocks.

use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex};

use alloy_eips::{Decodable2718 as _, Encodable2718};
use alloy_primitives::TxHash;
use eez_primitives::{EezTxEnvelope, execution_group_end_positions};
use reth_primitives_traits::{Block, BlockBody};
use reth_storage_api::BlockReader;

use crate::error::{DriverError, DriverResult};

/// How many L2 blocks a refusal lasts past the last block dropped. reth
/// re-adds a reorg's dropped txs at the head notification of that reorg,
/// whose new tip is at or below that block, so this is only a margin.
pub const REFUSED_BLOCKS: u64 = 64;

/// Takes the cross-chain user txs of blocks about to be dropped, and the
/// height of the last of those blocks, to keep them out of the L2 pool.
pub type RefuseTxs = Arc<dyn Fn(Vec<TxHash>, u64) + Send + Sync>;

/// The cross-chain user txs among the local `blocks`, in block order: what a
/// node refuses before it drops `blocks`. A user tx is cross-chain when it
/// directly follows a table load, the pairing the executor and the provers
/// apply ([`execution_group_end_positions`]). reth's reorg hands every dropped
/// tx back to the L2 pool, where these, mined as plain L2 calls, revert.
///
/// # Errors
///
/// A block in `blocks` is missing or unreadable, or its txs are not execution
/// groups, which reth would not have executed.
pub fn cross_chain_user_txs<P: BlockReader>(
    provider: &P,
    blocks: RangeInclusive<u64>,
) -> DriverResult<Vec<TxHash>> {
    let mut hashes = Vec::new();
    for number in blocks {
        let block = provider
            .block_by_number(number)
            .map_err(|e| DriverError::Provider(e.to_string()))?
            .ok_or_else(|| DriverError::Provider(format!("no local L2 block {number}")))?;
        let unreadable = |e: &dyn std::fmt::Display| {
            DriverError::Provider(format!("block {number} as execution groups: {e}"))
        };
        let txs = block
            .body()
            .transactions()
            .iter()
            .map(|tx| EezTxEnvelope::decode_2718_exact(&tx.encoded_2718()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| unreadable(&e))?;
        let group_ends = execution_group_end_positions(&txs).map_err(|e| unreadable(&e))?;
        let paired_user_txs = group_ends
            .into_iter()
            .map(|index| &txs[index])
            .filter(|tx| matches!(tx, EezTxEnvelope::Ethereum(_)));
        hashes.extend(paired_user_txs.map(Encodable2718::trie_hash));
    }
    Ok(hashes)
}

/// The cross-chain user txs of the Sync blocks this node dropped, each until
/// its pool hears of a head past the last dropped block by [`REFUSED_BLOCKS`].
/// Its L2 pool turns them away, so it does not mine them as plain L2 calls.
/// The heads the pool has yet to hear of are at or below that block, so the
/// refusal holds when reth re-adds the txs, however late the pool hears of
/// them. The exception is a head more than [`REFUSED_BLOCKS`] above that
/// block, which the node retreated from and its pool has not heard of yet:
/// that notification ends the refusal early.
/// Clones share one set. A replicated sequencer restores it before replay.
#[derive(Debug, Clone, Default)]
pub struct RefusedTxs(Arc<Mutex<Refusals>>);

#[derive(Debug, Default)]
struct Refusals {
    tip: u64,
    // Stable order for comparing replicated checkpoints. Expiry is a local
    // notification, not a mutation to the last replicated production step.
    entries: BTreeMap<TxHash, Window>,
}

#[derive(Debug)]
struct Window {
    until: u64,
    active: bool,
}

impl RefusedTxs {
    /// Refuses `hashes`, txs of blocks dropped up to `last_dropped`, until the
    /// head passes `last_dropped` by [`REFUSED_BLOCKS`]; a tx refused for
    /// longer keeps its window.
    pub fn refuse(&self, hashes: impl IntoIterator<Item = TxHash>, last_dropped: u64) {
        let until = last_dropped.saturating_add(REFUSED_BLOCKS);
        let mut refused = self.0.lock().expect("refused txs mutex poisoned");
        refused.entries.retain(|_, w| w.active);
        for hash in hashes {
            let window = refused.entries.entry(hash).or_insert(Window {
                until,
                active: true,
            });
            window.until = window.until.max(until);
        }
    }

    /// Whether `hash` is refused.
    #[must_use]
    pub fn refuses(&self, hash: &TxHash) -> bool {
        self.0
            .lock()
            .expect("refused txs mutex poisoned")
            .entries
            .get(hash)
            .is_some_and(|w| w.active)
    }

    /// Ends the refusals whose window the node's new head `head` closes.
    pub fn expire(&self, head: u64) {
        let mut refused = self.0.lock().expect("refused txs mutex poisoned");
        refused.tip = head;
        for w in refused.entries.values_mut() {
            w.active &= w.until > head;
        }
    }

    /// Ordered windows, including any that expired since the last drop.
    #[must_use]
    pub fn checkpoint(&self) -> Vec<(TxHash, u64)> {
        self.0
            .lock()
            .expect("refused txs mutex poisoned")
            .entries
            .iter()
            .map(|(&hash, w)| (hash, w.until))
            .collect()
    }

    /// Recover before replay. Preserve local drops, and never reactivate the
    /// same window just because a reorg lowered the local pool's tip.
    pub fn merge(&self, saved: Vec<(TxHash, u64)>) {
        let mut refused = self.0.lock().expect("refused txs mutex poisoned");
        let tip = refused.tip;
        let mut entries = std::mem::take(&mut refused.entries);
        for (hash, until) in saved {
            let window = match entries.remove(&hash) {
                Some(local) if local.until >= until => local,
                _ => Window {
                    until,
                    active: until > tip,
                },
            };
            refused.entries.insert(hash, window);
        }
        refused
            .entries
            .extend(entries.into_iter().filter(|(_, w)| w.active));
    }

    /// The hook that refuses into this set.
    #[must_use]
    pub fn hook(&self) -> RefuseTxs {
        let refused = self.clone();
        Arc::new(move |hashes, height| refused.refuse(hashes, height))
    }
}

/// Blocks and a recording refuse hook for the tests of code that refuses
/// before it drops blocks.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_chain {
    use std::sync::{Arc, Mutex};

    use alloy_consensus::{Header, Signed, TxLegacy};
    use alloy_eips::Encodable2718 as _;
    use alloy_primitives::{B256, Bytes, Signature, TxHash, U256};
    use eez_primitives::{
        Block, BlockBody, EEZL2_ADDRESS, EezTxEnvelope, LOAD_EXECUTION_TABLE_SELECTOR,
        SystemTransaction,
    };
    use reth_primitives_traits::{SealedBlock, SealedHeader};
    use tokio::sync::mpsc;

    use super::RefuseTxs;

    /// A plain user tx at `nonce`.
    #[must_use]
    pub fn user_tx(nonce: u64) -> EezTxEnvelope {
        let tx = TxLegacy {
            nonce,
            ..Default::default()
        };
        EezTxEnvelope::Ethereum(Signed::new_unhashed(tx, Signature::test_signature()).into())
    }

    /// A table load: the user tx right after it is cross-chain.
    #[must_use]
    pub fn load_tx() -> EezTxEnvelope {
        SystemTransaction {
            chain_id: 1,
            source_hash: B256::repeat_byte(7),
            gas_limit: 21_000,
            to: EEZL2_ADDRESS,
            value: U256::ZERO,
            input: Bytes::from_static(&LOAD_EXECUTION_TABLE_SELECTOR),
        }
        .into()
    }

    /// The child of `parent` holding `txs`; `salt` tells siblings apart.
    #[must_use]
    pub fn block_on(
        parent: &SealedHeader,
        txs: Vec<EezTxEnvelope>,
        salt: u8,
    ) -> SealedBlock<Block> {
        SealedBlock::seal_slow(Block {
            header: Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                extra_data: Bytes::from(vec![salt]),
                ..Default::default()
            },
            body: BlockBody {
                transactions: txs,
                ..Default::default()
            },
        })
    }

    /// Genesis; a Sync block holding a load, its cross-chain user tx and a
    /// plain user tx; a Live block above it holding a plain user tx; and an
    /// empty sibling of the Sync block that replaces both.
    #[derive(Debug)]
    pub struct Chain {
        pub genesis: SealedHeader,
        pub sync: SealedBlock<Block>,
        pub live: SealedBlock<Block>,
        pub replacement: SealedBlock<Block>,
        /// The Sync block's cross-chain user tx.
        pub cross_chain: TxHash,
    }

    impl Default for Chain {
        fn default() -> Self {
            let genesis = SealedHeader::seal_slow(Header::default());
            let cross_chain = user_tx(0);
            let sync = block_on(
                &genesis,
                vec![load_tx(), cross_chain.clone(), user_tx(1)],
                0,
            );
            let live = block_on(sync.sealed_header(), vec![user_tx(2)], 0);
            let replacement = block_on(&genesis, Vec::new(), 1);
            Self {
                genesis,
                sync,
                live,
                replacement,
                cross_chain: cross_chain.trie_hash(),
            }
        }
    }

    /// A refuse hook's first call: the hashes, the last dropped height, and
    /// whether the engine had been sent anything by then.
    pub type Refusal = (Vec<TxHash>, u64, bool);

    /// A refuse hook that records its first call, reading `engine` for any
    /// message sent before it.
    pub fn recording_hook<M: Send + 'static>(
        engine: mpsc::UnboundedReceiver<M>,
    ) -> (RefuseTxs, Arc<Mutex<Option<Refusal>>>) {
        let refusal = Arc::new(Mutex::new(None));
        let engine = Mutex::new(engine);
        let recorded = Arc::clone(&refusal);
        let hook: RefuseTxs = Arc::new(move |hashes, height| {
            let engine_called = engine.lock().unwrap().try_recv().is_ok();
            recorded
                .lock()
                .unwrap()
                .get_or_insert((hashes, height, engine_called));
        });
        (hook, refusal)
    }
}

#[cfg(test)]
mod tests {
    use eez_primitives::EezPrimitives;
    use reth_provider::test_utils::MockEthProvider;

    use super::test_chain::Chain;
    use super::*;

    /// Only a user tx right after a table load is refused; one after the
    /// load's group, or in a block without a load, is a plain L2 tx.
    #[test]
    fn only_a_user_tx_right_after_a_load_is_cross_chain() {
        let chain = Chain::default();
        let provider = MockEthProvider::<EezPrimitives>::new();
        for block in [&chain.sync, &chain.live] {
            provider.add_block(block.hash(), block.clone().into_block());
        }
        assert_eq!(
            cross_chain_user_txs(&provider, 1..=2).unwrap(),
            vec![chain.cross_chain]
        );
    }

    /// Refusing a tx again up to an earlier height, as a later disposition
    /// does, does not shorten its window.
    #[test]
    fn a_later_refusal_never_shortens_a_window() {
        let refused = RefusedTxs::default();
        let hash = TxHash::repeat_byte(1);
        refused.refuse([hash], 300);
        refused.refuse([hash], 200);
        refused.expire(300 + REFUSED_BLOCKS - 1);
        assert!(refused.refuses(&hash));
    }

    #[test]
    fn restore_keeps_local_drops_and_expiry_across_retreats() {
        let old = TxHash::repeat_byte(1);
        let local = TxHash::repeat_byte(2);
        let refused = RefusedTxs::default();
        refused.refuse([local], 30);
        let saved = vec![(old, 10 + REFUSED_BLOCKS), (local, 20 + REFUSED_BLOCKS)];
        refused.merge(saved.clone());
        assert!(refused.refuses(&old));
        let captured = refused.checkpoint();
        refused.expire(10 + REFUSED_BLOCKS);
        refused.merge(saved.clone());
        refused.expire(9);
        refused.merge(saved);
        assert!(!refused.refuses(&old));
        assert!(refused.refuses(&local));
        assert_eq!(refused.checkpoint(), captured);
        refused.refuse([old], 9);
        assert!(refused.refuses(&old));
        refused.expire(25 + REFUSED_BLOCKS);
        assert!(refused.refuses(&local));
    }
}
