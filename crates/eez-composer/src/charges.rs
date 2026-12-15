//! Charges against held txs: the attempts and exclusions a failed batch or
//! proof counts, and the eviction of a tx with its nonce suffix at the bound.
//!
//! A charge names the block it is about, which the sequencer has found does
//! not stay on the chain as built. It applies to a held tx built into no block
//! or into that block, also while that block still stands on this composer's
//! chain, and skips a tx built into another block.

use alloy_eips::BlockNumHash;
use alloy_primitives::TxHash;
use tracing::{Level, event};

use crate::disposition::{BatchDisposition, TxDisposition};
use crate::held_pool::{Charged, HeldPool};
use crate::optimistic::AttemptCharge;

/// Settlement failures, funding deferrals and failed proof episodes allowed
/// before a held user_tx is evicted as probable poison. Eviction also removes
/// the nonce-dependent suffix so it cannot block the queue.
///
/// Drain-time simulations are chained per chain in canonical order
/// (`compose_crosschain` over the slot's L1 state and the Sync block under
/// construction), so a co-bundled prerequisite is already visible when its
/// dependant composes. What this bound backstops is the residual: L1 state
/// that moves between compose time and the bundle's inclusion block.
pub const MAX_BUNDLE_ATTEMPTS: u32 = 3;
/// Accepted bundles that missed their target allowed before a held user_tx and
/// its nonce suffix are evicted: about two minutes of 5 second Gnosis slots.
pub const MAX_EXCLUSIONS: u32 = 24;

#[derive(Debug, Clone, Copy)]
pub(crate) enum SettlementFailureSource {
    Prover,
    Relay,
    /// The sequencer's reth refused the block.
    Reth,
}

/// What one round of charges did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ChargeOutcome {
    /// Txs counted and still held.
    pub(crate) charged: usize,
    /// Txs evicted: those past the bound and their nonce suffixes.
    pub(crate) evicted: usize,
}

/// Counts one `charge` against each held tx of `hashes`, about `block`. A tx
/// built into another block since is not charged. A tx that reaches the bound
/// is evicted with its nonce suffix, apart from a later nonce built into
/// another block that stands.
pub(crate) fn charge(
    pool: &HeldPool,
    rollup_id: u64,
    hashes: &[TxHash],
    block: BlockNumHash,
    source: SettlementFailureSource,
    charge: AttemptCharge,
) -> ChargeOutcome {
    debug_assert_ne!(charge, AttemptCharge::None);
    let mut outcome = ChargeOutcome::default();
    let mut evicted: Vec<TxHash> = Vec::new();
    let mut not_held = 0usize;
    for hash in hashes {
        let tx = match pool.charge(*hash, charge, block) {
            Charged::Counted(tx) => tx,
            // An earlier eviction of this round took it with its sender's suffix.
            Charged::NotHeld if evicted.contains(hash) => continue,
            Charged::NotHeld => {
                not_held += 1;
                continue;
            }
            Charged::InAnotherBlock(built) => {
                event!(
                    name: "eez.composer.recovery.charge_skipped",
                    Level::INFO,
                    event_name = "eez.composer.recovery.charge_skipped",
                    rollup_id,
                    tx_hash = %hash,
                    charged.number = block.number,
                    charged.hash = %block.hash,
                    block.number = built.number,
                    block.hash = %built.hash,
                    "not charging held tx {{tx_hash}}: it is built into block {{block.number}} since",
                );
                continue;
            }
        };
        let exhausted = match charge {
            AttemptCharge::Settlement => tx.attempts >= MAX_BUNDLE_ATTEMPTS,
            AttemptCharge::Excluded => tx.exclusions >= MAX_EXCLUSIONS,
            AttemptCharge::None => false,
        };
        if !exhausted {
            outcome.charged += 1;
            continue;
        }
        // Without the missing nonce, later transactions cannot execute and would
        // keep invalidating batches that include them. A replacement admitted
        // since the charge leaves no gap, and nothing is evicted.
        for gone in pool.evict_with_later_nonces(tx.hash, Some(block)) {
            if gone.hash != tx.hash {
                event!(
                    name: "eez.composer.recovery.nonce_chain_evicted",
                    Level::ERROR,
                    event_name = "eez.composer.recovery.nonce_chain_evicted",
                    rollup_id,
                    source = ?source,
                    tx_hash = %gone.hash,
                    sender = %gone.sender,
                    direction = ?gone.direction,
                    nonce = gone.nonce,
                    gap_at = tx.nonce,
                    "potentially valid same-sender tx depends on an evicted nonce; evicting nonce suffix for liveness (resubmit in order)",
                );
            } else if charge == AttemptCharge::Settlement {
                event!(
                    name: "eez.composer.recovery.poison_evicted",
                    Level::ERROR,
                    event_name = "eez.composer.recovery.poison_evicted",
                    rollup_id,
                    source = ?source,
                    tx_hash = %tx.hash,
                    sender = %tx.sender,
                    direction = ?tx.direction,
                    nonce = tx.nonce,
                    attempts = tx.attempts,
                    "potentially valid user_tx evicted after MAX_BUNDLE_ATTEMPTS failed settlement episodes to preserve chain liveness; repeated component disagreement requires investigation; resubmit required",
                );
            } else {
                event!(
                    name: "eez.composer.recovery.exclusion_evicted",
                    Level::ERROR,
                    event_name = "eez.composer.recovery.exclusion_evicted",
                    rollup_id,
                    tx_hash = %tx.hash,
                    sender = %tx.sender,
                    direction = ?tx.direction,
                    nonce = tx.nonce,
                    attempts = tx.attempts,
                    exclusions = tx.exclusions,
                    "user_tx evicted after MAX_EXCLUSIONS excluded bundles; resubmit required",
                );
            }
            outcome.evicted += 1;
            evicted.push(gone.hash);
        }
    }
    if not_held > 0 {
        event!(
            name: "eez.composer.recovery.unknown_txs",
            Level::WARN,
            event_name = "eez.composer.recovery.unknown_txs",
            rollup_id,
            charged.number = block.number,
            charged.hash = %block.hash,
            unknown = not_held,
            "a charge names {{unknown}} txs this composer does not hold; leaving them alone",
        );
    }
    outcome
}

/// Carries out recovery's charges on `pool`: each `Charge` tx is counted an
/// attempt and each `Exclude` tx an exclusion, about the disposition's Sync
/// block. Which txs a drain takes and which the sweep drops, the composer
/// reads from the chains.
pub(crate) fn dispose(rollup_id: u64, pool: &HeldPool, dispositions: Vec<BatchDisposition>) {
    for disposition in dispositions {
        let named = |fate| -> Vec<TxHash> {
            disposition
                .txs
                .iter()
                .filter(|(_, named)| *named == fate)
                .map(|(hash, _)| *hash)
                .collect()
        };
        let (attempts, exclusions) = (named(TxDisposition::Charge), named(TxDisposition::Exclude));
        if attempts.is_empty() && exclusions.is_empty() {
            continue;
        }
        let block = disposition.block;
        let charged = charge(
            pool,
            rollup_id,
            &attempts,
            block,
            SettlementFailureSource::Relay,
            AttemptCharge::Settlement,
        );
        let excluded = charge(
            pool,
            rollup_id,
            &exclusions,
            block,
            SettlementFailureSource::Relay,
            AttemptCharge::Excluded,
        );
        event!(
            name: "eez.composer.recovery.charged",
            Level::INFO,
            event_name = "eez.composer.recovery.charged",
            rollup_id,
            batch_id = %disposition.batch_id,
            block.number = block.number,
            block.hash = %block.hash,
            charged = charged.charged,
            excluded = excluded.charged,
            evicted = charged.evicted + excluded.evicted,
            "batch {{batch_id}} recovered: {{charged}} held txs charged an attempt, {{excluded}} an exclusion, {{evicted}} evicted",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer::tests::held;
    use crate::ingress::Direction;
    use alloy_primitives::{Address, B256};

    const A: Address = Address::repeat_byte(0x0a);
    const B: Address = Address::repeat_byte(0x0b);

    /// Hash, attempts and exclusions of every held tx, in order.
    fn counts(pool: &HeldPool) -> Vec<(TxHash, u32, u32)> {
        pool.txs()
            .iter()
            .map(|tx| (tx.hash, tx.attempts, tx.exclusions))
            .collect()
    }

    /// Each kind of charge counts on its own: a tx reaching its bound leaves
    /// with its sender's suffix in that direction, and the other kind's
    /// count, the other direction and other senders stay.
    #[test]
    fn a_charge_at_the_bound_evicts_the_nonce_suffix() {
        for (charged, bound) in [
            (AttemptCharge::Settlement, MAX_BUNDLE_ATTEMPTS),
            (AttemptCharge::Excluded, MAX_EXCLUSIONS),
        ] {
            let pool = HeldPool::new();
            let mut root = held(A, Direction::Inbound, 0, 1);
            match charged {
                AttemptCharge::Settlement => root.attempts = bound - 1,
                _ => root.exclusions = bound - 1,
            }
            let others = [
                held(B, Direction::Inbound, 0, 2),
                held(A, Direction::Inbound, 1, 3),
                held(A, Direction::Outbound, 0, 4),
                held(A, Direction::Inbound, 2, 5),
            ];
            for tx in std::iter::once(&root).chain(&others) {
                pool.push_contiguous(tx.clone(), 0).unwrap();
            }

            let hashes = [
                TxHash::repeat_byte(2),
                TxHash::repeat_byte(1),
                TxHash::repeat_byte(3),
            ];
            let outcome = charge(
                &pool,
                1,
                &hashes,
                BlockNumHash::new(5, B256::repeat_byte(0x55)),
                SettlementFailureSource::Relay,
                charged,
            );

            assert_eq!(
                outcome,
                ChargeOutcome {
                    charged: 1,
                    evicted: 3
                },
                "{charged:?}"
            );
            let one = |tx: &crate::HeldTx| match charged {
                AttemptCharge::Settlement => (tx.hash, 1, 0),
                _ => (tx.hash, 0, 1),
            };
            assert_eq!(
                counts(&pool),
                vec![one(&others[0]), (others[2].hash, 0, 0)],
                "{charged:?}"
            );
        }
    }

    /// A charge names a block the sequencer found does not stay on the chain
    /// as built, so at the bound it evicts the tx, and a later nonce built into
    /// the same block, while that block is still canonical here. A tx built
    /// into another block, at the same height too, is skipped.
    #[test]
    fn a_charge_evicts_at_the_bound_while_its_block_stands_and_skips_another_blocks_tx() {
        let charged_block = BlockNumHash::new(5, B256::repeat_byte(0x55));
        let pool = HeldPool::new();
        pool.read_canonical_chain(Box::new(move |number| {
            Ok((number == charged_block.number).then_some(charged_block.hash))
        }));
        let mut bounded = held(A, Direction::Inbound, 0, 1);
        bounded.attempts = MAX_BUNDLE_ATTEMPTS - 1;
        let suffix = held(A, Direction::Inbound, 1, 2);
        let moved = held(B, Direction::Inbound, 0, 3);
        for tx in [&bounded, &suffix, &moved] {
            pool.push_contiguous(tx.clone(), 0).unwrap();
        }
        pool.record_block(&[bounded.hash, suffix.hash], charged_block);
        pool.record_block(&[moved.hash], BlockNumHash::new(5, B256::repeat_byte(0x99)));

        let outcome = charge(
            &pool,
            1,
            &[bounded.hash, moved.hash],
            charged_block,
            SettlementFailureSource::Relay,
            AttemptCharge::Settlement,
        );

        assert_eq!(
            outcome,
            ChargeOutcome {
                charged: 0,
                evicted: 2
            }
        );
        assert_eq!(counts(&pool), vec![(moved.hash, 0, 0)]);
    }
}
