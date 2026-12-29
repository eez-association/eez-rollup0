//! Each rollup's held cross-chain txs, in admission order but for those sent
//! to the back.
//!
//! A tx keeps its place in the held pool from admission until an eviction or
//! the finality sweep removes it, but one too large for the bytes a Sync slot
//! has left goes behind the others ([`HeldPool::send_to_back`]). A drain for a
//! Sync ticket reads the chains and picks the usable txs in order
//! ([`HeldPool::drain`]); the held pool records the block this composer built
//! each into, so that a later drain can tell whether that block still stands.
//! What a drain or the sweep decides on is read from a chain; a message can
//! only charge a tx or name it as the prover's culprit, which may evict it.
//!
//! Concurrency: one `Mutex` over the entries, which the L2 pool's validator
//! also takes for each tx it checks. A drain and the sweep copy what they
//! need under it, read the chains without it, and apply what they found under
//! it again. Admission reads the canonical hash of one block under it, and an
//! eviction that of each block the evicted sender's txs are built into.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, OnceLock};

use alloy_eips::BlockNumHash;
use alloy_primitives::{Address, B256, Bytes, TxHash};
use eez_driver::RefusedTxs;
use tracing::{Level, event};

use crate::disposition::BatchTx;
use crate::ingress::Direction;
use crate::optimistic::AttemptCharge;

/// A cross-chain transaction held between submission and the finality of its
/// nonce or of the block it is built into.
#[derive(Debug, Clone)]
pub struct HeldTx {
    /// RLP-encoded source transaction (signed envelope). Handed to
    /// the composer's chained simulation verbatim.
    pub raw_tx: Bytes,
    /// Cached hash of the signed envelope, by which the held pool dedupes.
    pub hash: TxHash,
    /// Charged settlement failures, prover failures and funding deferrals.
    pub attempts: u32,
    /// Accepted bundles that missed their target, counted apart from
    /// `attempts`.
    pub exclusions: u32,
    /// Recovered sender. Together with `nonce`, lets the held pool and the
    /// eviction path keep each sender's nonce chain contiguous: ingress rejects
    /// out-of-sequence submissions, and evicting a tx cascades to the sender's
    /// higher nonces (they can never land once the gap exists).
    pub sender: Address,
    /// The tx's nonce, in the sender's chain for this `direction`
    /// (inbound: the originating chain's nonce; outbound: this L2's).
    pub nonce: u64,
    /// Cross-chain axis. Inbound and outbound txs of the same EOA keep
    /// independent nonce chains, keyed on `(sender, direction)`.
    pub direction: Direction,
    /// Declared `max_fee_per_gas` (legacy: `gas_price`). The held pool's order
    /// ignores it, so this buys no priority — it only enforces the replacement
    /// bump.
    pub max_fee_per_gas: u128,
    /// Effective priority fee (legacy/2930: `gas_price`, which is both cap
    /// and tip). Replacements must bump it alongside the cap (geth rule).
    pub priority_fee_per_gas: u128,
}

impl From<&HeldTx> for BatchTx {
    fn from(tx: &HeldTx) -> Self {
        Self {
            hash: tx.hash,
            sender: tx.sender,
            direction: tx.direction,
            nonce: tx.nonce,
        }
    }
}

/// Minimum bump (percent) a same-nonce replacement must offer on BOTH
/// `max_fee_per_gas` and the priority fee, each over its replaced value
/// (geth's price-bump rule). The cap bump bounds churn via the ingress
/// balance check; the tip bump keeps a replacement a real better offer.
pub const REPLACEMENT_TX_COST_PERCENT: u128 = 10;

/// A pool admission failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionError {
    /// The nonce is spent, taken by a held tx that may not be replaced, or not
    /// the next one after the held txs.
    Nonce { expected: u64, on_chain: u64 },
    /// Same-nonce replacement did not bump both fees by the required
    /// percent. `required_*` values are what the replacement had to offer.
    UnderpricedReplacement {
        offered_max_fee: u128,
        required_max_fee: u128,
        offered_priority_fee: u128,
        required_priority_fee: u128,
    },
}

/// Smallest fee a replacement must offer over `replaced`: ≥10% more,
/// always at least +1 (bars equal-fee churn).
fn min_replacement_fee(replaced: u128) -> u128 {
    let required_increase = (replaced.saturating_mul(REPLACEMENT_TX_COST_PERCENT) / 100).max(1);
    replaced.saturating_add(required_increase)
}

/// Reads the canonical L2 block hash at a height: `None` above the head,
/// `Err` when the read fails, which the reader logs.
pub type CanonicalHash = Box<dyn Fn(u64) -> Result<Option<B256>, ()> + Send + Sync>;

/// A held tx and what the held pool knows of it.
#[derive(Debug, Clone)]
struct HeldEntry {
    tx: HeldTx,
    /// The block this composer built the tx into, until a drain finds that
    /// block off its ticket's chain.
    block: Option<BlockNumHash>,
    /// The tx only reads L2: it has no entry in `block`, which then stands
    /// whether or not the tx landed on L1. Only its nonce tells.
    reads_only: bool,
    /// The last drain that read the tx's nonce found it passed.
    waiting: bool,
}

impl HeldEntry {
    fn new(tx: HeldTx) -> Self {
        Self {
            tx,
            block: None,
            reads_only: false,
            waiting: false,
        }
    }

    /// The block whose standing settles the tx's fate, if any.
    fn deciding_block(&self) -> Option<BlockNumHash> {
        self.block.filter(|_| !self.reads_only)
    }

    fn in_chain(&self, sender: Address, direction: Direction) -> bool {
        self.tx.sender == sender && self.tx.direction == direction
    }
}

/// Next nonce that keeps the `(sender, direction)` chain contiguous: one past
/// the highest held nonce at or above `on_chain`, held in any state, or
/// `on_chain` if there is none. `None` on nonce overflow.
fn next_expected_nonce(
    entries: &[HeldEntry],
    sender: Address,
    direction: Direction,
    on_chain: u64,
) -> Option<u64> {
    let highest = entries
        .iter()
        .filter(|entry| entry.in_chain(sender, direction) && entry.tx.nonce >= on_chain)
        .map(|entry| entry.tx.nonce)
        .max();
    match highest {
        Some(nonce) => nonce.checked_add(1),
        None => Some(on_chain),
    }
}

/// What a drain found of one held tx.
#[derive(Debug, Clone, Copy)]
enum Found {
    /// Its block stands on the ticket's chain.
    Standing,
    /// Its sender's nonce could not be read.
    Unread,
    /// Its sender's nonce, `source_nonce`, has passed it.
    Waiting { source_nonce: u64 },
    /// Its sender's nonce has not passed it.
    Usable,
}

/// What a drain found among the held txs.
#[derive(Debug, Default)]
pub struct Drained {
    /// The usable txs it took, at most the drain's `max`, in the pool's order.
    pub usable: Vec<HeldTx>,
    /// Txs whose block stands on the ticket's chain.
    pub standing: usize,
    /// Txs whose nonce has passed at the ticket's parent.
    pub waiting: usize,
    /// Txs whose sender's nonce could not be read.
    pub skipped: usize,
}

/// What a sweep dropped.
#[derive(Debug, Default)]
pub struct Swept {
    /// The dropped txs, in the pool's order.
    pub dropped: Vec<HeldTx>,
    /// How many of them were built into a block that stands at or below the
    /// finalized L2 block.
    pub in_final_block: usize,
}

/// What a charge did to a held tx.
#[derive(Debug)]
pub(crate) enum Charged {
    /// Counted: the tx with its new counts.
    Counted(HeldTx),
    /// The held pool does not hold it.
    NotHeld,
    /// It is built into this block, another than the one the charge is
    /// about.
    InAnotherBlock(BlockNumHash),
}

/// Per-rollup pool of held cross-chain transactions.
///
/// Every [`RollupPool`](crate::RollupPool) owned by a composer has one;
/// follower and development binaries do not construct `RollupPool`.
#[derive(Default)]
pub struct HeldPool {
    entries: Mutex<Vec<HeldEntry>>,
    refused: RefusedTxs,
    /// The canonical L2 chain, once the L2 node is up.
    canonical: OnceLock<CanonicalHash>,
}

impl std::fmt::Debug for HeldPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldPool")
            .field("held", &self.len())
            .field("reads_canonical_chain", &self.canonical.get().is_some())
            .finish_non_exhaustive()
    }
}

impl HeldPool {
    /// Empty pool — no held txs.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn entries(&self) -> MutexGuard<'_, Vec<HeldEntry>> {
        self.entries.lock().expect("held_pool mutex poisoned")
    }

    /// Reads the canonical L2 chain through `canonical_hash` from now on. Set
    /// once, when the L2 node is up; a second reader is refused, logged.
    pub fn read_canonical_chain(&self, canonical_hash: CanonicalHash) {
        if self.canonical.set(canonical_hash).is_err() {
            event!(
                name: "eez.composer.held.canonical_reader_refused",
                Level::ERROR,
                event_name = "eez.composer.held.canonical_reader_refused",
                "the held pool already reads a canonical chain; keeping the first reader",
            );
        }
    }

    fn canonical_hash(&self, number: u64) -> Result<Option<B256>, ()> {
        self.canonical.get().map_or(Ok(None), |read| read(number))
    }

    /// Whether `block` is on the canonical chain.
    fn stands(&self, block: BlockNumHash) -> bool {
        self.canonical_hash(block.number) == Ok(Some(block.hash))
    }

    /// Whether `block` is on the canonical chain or its height cannot be read.
    fn may_stand(&self, block: BlockNumHash) -> bool {
        match self.canonical_hash(block.number) {
            Ok(hash) => hash == Some(block.hash),
            Err(()) => true,
        }
    }

    /// Whether `entry` may be replaced by a new tx at its nonce: it is built
    /// into no block, or another block is canonical at its block's height.
    fn replaceable(&self, entry: &HeldEntry) -> bool {
        entry.block.is_none_or(|block| {
            matches!(self.canonical_hash(block.number), Ok(Some(hash)) if hash != block.hash)
        })
    }

    /// Admit `tx` into the contiguous held nonce chain for `(sender,
    /// direction)`. A new hash at a held nonce replaces that tx in its place,
    /// if the held one may be replaced ([`Self::replaceable`]) and the new one
    /// bumps both fees by [`REPLACEMENT_TX_COST_PERCENT`]. Held txs below
    /// `on_chain` have landed and do not advance the expected nonce a second
    /// time. Duplicate hashes are idempotent, also once their nonce is below
    /// `on_chain`: a held tx stays held until finality, and resubmitting it
    /// answers as its first submission did, though it may have spent that nonce.
    pub fn push_contiguous(&self, tx: HeldTx, on_chain: u64) -> Result<(), AdmissionError> {
        let mut entries = self.entries();
        if entries.iter().any(|entry| entry.tx.hash == tx.hash) {
            return Ok(());
        }
        let expected = next_expected_nonce(&entries, tx.sender, tx.direction, on_chain);
        let refused = AdmissionError::Nonce {
            expected: expected.unwrap_or(u64::MAX),
            on_chain,
        };
        if tx.nonce < on_chain {
            return Err(refused);
        }
        let same_nonce = entries.iter().position(|entry| {
            entry.in_chain(tx.sender, tx.direction) && entry.tx.nonce == tx.nonce
        });
        if let Some(at) = same_nonce {
            if !self.replaceable(&entries[at]) {
                return Err(refused);
            }
            // Geth price-bump rule: BOTH fees must bump over the replaced tx.
            let required_max_fee = min_replacement_fee(entries[at].tx.max_fee_per_gas);
            let required_priority_fee = min_replacement_fee(entries[at].tx.priority_fee_per_gas);
            if tx.max_fee_per_gas < required_max_fee
                || tx.priority_fee_per_gas < required_priority_fee
            {
                return Err(AdmissionError::UnderpricedReplacement {
                    offered_max_fee: tx.max_fee_per_gas,
                    required_max_fee,
                    offered_priority_fee: tx.priority_fee_per_gas,
                    required_priority_fee,
                });
            }
            entries[at] = HeldEntry::new(tx);
            return Ok(());
        }
        if Some(tx.nonce) != expected {
            return Err(refused);
        }
        entries.push(HeldEntry::new(tx));
        Ok(())
    }

    /// Classifies every held tx for a Sync ticket and takes up to `max` usable
    /// ones, in the pool's order. A tx whose block `stands` on the chain of the
    /// ticket's L2 parent is not usable, unless it only reads: a ticket comes
    /// once every earlier batch is resolved, so its nonce tells whether it
    /// landed. Of the others, `nonce` reads the sender's next nonce on the tx's
    /// source chain at the ticket's parent (inbound: the pinned L1 parent; outbound: the L2 parent): a nonce it has
    /// not passed is usable, a passed one waits, and a failed read (`None`)
    /// skips the sender for this drain. A tx whose block left the chain forgets
    /// it once its nonce is read. A usable tx above a lower nonce of its sender,
    /// not passed, that the drain does not take is not taken either: it cannot
    /// run without it. Nothing leaves the held pool.
    ///
    /// `stands` and `nonce` run without the held pool's lock. What they decide
    /// applies only to a tx still held with the block it had when read: a tx
    /// admitted, replaced or built into another block meanwhile waits for the
    /// next drain, and so do its sender's later nonces.
    pub fn drain(
        &self,
        rollup_id: u64,
        max: usize,
        mut stands: impl FnMut(BlockNumHash) -> bool,
        mut nonce: impl FnMut(Address, Direction) -> Option<u64>,
    ) -> Drained {
        let held: Vec<HeldEntry> = self.entries().clone();
        let mut standing_blocks: HashMap<BlockNumHash, bool> = HashMap::new();
        let mut nonces: HashMap<(Address, Direction), Option<u64>> = HashMap::new();
        let mut found: HashMap<TxHash, (Option<BlockNumHash>, Found)> =
            HashMap::with_capacity(held.len());
        for entry in held {
            let standing = entry.deciding_block().is_some_and(|block| {
                *standing_blocks
                    .entry(block)
                    .or_insert_with(|| stands(block))
            });
            let (sender, direction) = (entry.tx.sender, entry.tx.direction);
            let class = if standing {
                Found::Standing
            } else {
                match *nonces
                    .entry((sender, direction))
                    .or_insert_with(|| nonce(sender, direction))
                {
                    None => Found::Unread,
                    Some(source_nonce) if source_nonce > entry.tx.nonce => {
                        Found::Waiting { source_nonce }
                    }
                    Some(_) => Found::Usable,
                }
            };
            found.insert(entry.tx.hash, (entry.block, class));
        }

        // The lowest nonce of each sender and direction, not passed, that this
        // drain leaves: a later nonce cannot run without it.
        let mut left_at: HashMap<(Address, Direction), u64> = HashMap::new();
        let mut drained = Drained::default();
        let mut entries = self.entries();
        for entry in entries.iter_mut() {
            let (sender, direction) = (entry.tx.sender, entry.tx.direction);
            let class = match found.get(&entry.tx.hash) {
                Some(&(block, class)) if entry.block == block => Some(class),
                _ => None,
            };
            let taken = matches!(class, Some(Found::Usable))
                && drained.usable.len() < max
                && !left_at.contains_key(&(sender, direction));
            let not_passed = nonces
                .get(&(sender, direction))
                .copied()
                .flatten()
                .is_some_and(|source_nonce| source_nonce <= entry.tx.nonce);
            if !taken && not_passed {
                left_at.entry((sender, direction)).or_insert(entry.tx.nonce);
            }
            let Some(class) = class else {
                continue;
            };
            match class {
                Found::Standing => drained.standing += 1,
                Found::Unread => drained.skipped += 1,
                Found::Waiting { source_nonce } => {
                    let left = entry.block.take();
                    if !entry.waiting {
                        event!(
                            name: "eez.composer.held.waiting",
                            Level::INFO,
                            event_name = "eez.composer.held.waiting",
                            rollup_id,
                            tx_hash = %entry.tx.hash,
                            sender = %sender,
                            direction = ?direction,
                            nonce = entry.tx.nonce,
                            source_nonce,
                            left.number = left.map(|block| block.number),
                            left.hash = left.map(|block| block.hash.to_string()),
                            "held tx {{tx_hash}}: its sender's nonce has passed it at the ticket's parent; it waits, held, until that nonce is final",
                        );
                    }
                    entry.waiting = true;
                    drained.waiting += 1;
                }
                Found::Usable => {
                    entry.waiting = false;
                    if let Some(left) = entry.block.take() {
                        event!(
                            name: "eez.composer.held.returned",
                            Level::INFO,
                            event_name = "eez.composer.held.returned",
                            rollup_id,
                            tx_hash = %entry.tx.hash,
                            sender = %sender,
                            direction = ?direction,
                            nonce = entry.tx.nonce,
                            block.number = left.number,
                            block.hash = %left.hash,
                            "held tx {{tx_hash}} is usable again: block {{block.number}}, which carried it, is not on the ticket's chain, or the tx only reads and did not land",
                        );
                    }
                    if taken {
                        drained.usable.push(entry.tx.clone());
                    }
                }
            }
        }
        drained
    }

    /// Records `block` as the block this composer built each of `hashes`
    /// into, in place of any block recorded before.
    pub fn record_block(&self, hashes: &[TxHash], block: BlockNumHash) {
        self.record(hashes, block, false);
    }

    /// [`Self::record_block`] for txs that only read L2 in `block`.
    pub fn record_reads_only(&self, hashes: &[TxHash], block: BlockNumHash) {
        self.record(hashes, block, true);
    }

    fn record(&self, hashes: &[TxHash], block: BlockNumHash, reads_only: bool) {
        let mut entries = self.entries();
        for entry in entries
            .iter_mut()
            .filter(|entry| hashes.contains(&entry.tx.hash))
        {
            entry.block = Some(block);
            entry.reads_only = reads_only;
            entry.waiting = false;
        }
    }

    /// The held txs this composer built into `block`, in the pool's order.
    #[must_use]
    pub fn built_into(&self, block: BlockNumHash) -> Vec<HeldTx> {
        self.entries()
            .iter()
            .filter(|entry| entry.block == Some(block))
            .map(|entry| entry.tx.clone())
            .collect()
    }

    /// Keeps the attempts and exclusions of `txs`, copies a drain charged, on
    /// the held txs with the same hashes.
    pub(crate) fn keep_counts(&self, txs: &[HeldTx]) {
        let mut entries = self.entries();
        for tx in txs {
            if let Some(entry) = entries.iter_mut().find(|entry| entry.tx.hash == tx.hash) {
                entry.tx.attempts = tx.attempts;
                entry.tx.exclusions = tx.exclusions;
            }
        }
    }

    /// Moves each of `hashes` still held, with its sender's later nonces in that
    /// direction, behind the other held txs, each sender's in their order.
    pub(crate) fn send_to_back(&self, hashes: &[TxHash]) {
        let mut entries = self.entries();
        for hash in hashes {
            let Some(root) = entries.iter().find(|entry| entry.tx.hash == *hash) else {
                continue;
            };
            let (sender, direction, nonce) = (root.tx.sender, root.tx.direction, root.tx.nonce);
            // A stable sort: `false` comes first.
            entries
                .sort_by_key(|entry| entry.in_chain(sender, direction) && entry.tx.nonce >= nonce);
        }
    }

    /// Counts one `charge` against the held tx `hash`, built into no block or
    /// into `block`, the one the charge is about. A tx built into another
    /// block is not counted. Whether `block` stands does not matter: a charge
    /// is issued only for a block that does not stay on the chain as built.
    pub(crate) fn charge(
        &self,
        hash: TxHash,
        charge: AttemptCharge,
        block: BlockNumHash,
    ) -> Charged {
        let mut entries = self.entries();
        let Some(entry) = entries.iter_mut().find(|entry| entry.tx.hash == hash) else {
            return Charged::NotHeld;
        };
        if let Some(built) = entry.block
            && built != block
        {
            return Charged::InAnotherBlock(built);
        }
        match charge {
            AttemptCharge::Settlement => entry.tx.attempts = entry.tx.attempts.saturating_add(1),
            AttemptCharge::Excluded => {
                entry.tx.exclusions = entry.tx.exclusions.saturating_add(1);
            }
            AttemptCharge::None => {}
        }
        Charged::Counted(entry.tx.clone())
    }

    /// Evicts the held tx `hash` with the held txs of its sender and direction
    /// at higher nonces, except those built into a block other than `charged`,
    /// the block whose charge or rejection evicts them, that stands on the
    /// canonical chain or whose height cannot be read: they stay until that
    /// block or their nonce is final.
    /// `charged` is `None` for an eviction no block's fate decided. A tx no
    /// longer held, replaced at its nonce or dropped, or itself spared,
    /// evicts nothing: its nonce leaves no gap. Returns the evicted txs.
    #[must_use]
    pub fn evict_with_later_nonces(
        &self,
        hash: TxHash,
        charged: Option<BlockNumHash>,
    ) -> Vec<HeldTx> {
        let mut standing_blocks: HashMap<BlockNumHash, bool> = HashMap::new();
        let mut spared_by = |block: Option<BlockNumHash>| {
            block.filter(|block| {
                Some(*block) != charged
                    && *standing_blocks
                        .entry(*block)
                        .or_insert_with(|| self.may_stand(*block))
            })
        };
        let mut entries = self.entries();
        let Some(root) = entries.iter().find(|entry| entry.tx.hash == hash) else {
            return Vec::new();
        };
        let (sender, direction, nonce) = (root.tx.sender, root.tx.direction, root.tx.nonce);
        let root_spared = spared_by(root.block).is_some();
        let mut evicted = Vec::new();
        entries.retain(|entry| {
            if !entry.in_chain(sender, direction)
                || entry.tx.nonce < nonce
                || (root_spared && entry.tx.hash != hash)
            {
                return true;
            }
            if let Some(block) = spared_by(entry.block) {
                event!(
                    name: "eez.composer.held.eviction_spared",
                    Level::WARN,
                    event_name = "eez.composer.held.eviction_spared",
                    tx_hash = %entry.tx.hash,
                    sender = %sender,
                    direction = ?direction,
                    nonce = entry.tx.nonce,
                    gap_at = nonce,
                    block.number = block.number,
                    block.hash = %block.hash,
                    "held tx {{tx_hash}} is not evicted: block {{block.number}}, which carries it, stands or its height cannot be read; it stays held until that block or its nonce is final",
                );
                return true;
            }
            evicted.push(entry.tx.clone());
            false
        });
        evicted
    }

    /// Whether a tx is held that is built into no block, or into one that
    /// `stands` finds off the chain, or that only reads: a tx a drain on that
    /// chain classifies by its nonce, a waiting one included. `stands` runs
    /// without the held pool's lock.
    pub fn holds_tx_outside_standing_blocks(
        &self,
        mut stands: impl FnMut(BlockNumHash) -> bool,
    ) -> bool {
        // `None` when some held tx is built into no block.
        let blocks: Option<HashSet<BlockNumHash>> = self
            .entries()
            .iter()
            .map(HeldEntry::deciding_block)
            .collect();
        blocks.is_none_or(|blocks| blocks.into_iter().any(|block| !stands(block)))
    }

    /// Whether a tx is held, inbound or outbound, that a drain may take: it is
    /// built into no block on the canonical chain, or only reads, and does not
    /// wait for its passed nonce. The blocks are read without the held pool's lock.
    #[must_use]
    pub fn holds_tx_a_drain_may_take(&self) -> bool {
        // `None` when some such tx is built into no block.
        let blocks: Option<HashSet<BlockNumHash>> = self
            .entries()
            .iter()
            .filter(|entry| !entry.waiting)
            .map(HeldEntry::deciding_block)
            .collect();
        blocks.is_none_or(|blocks| blocks.into_iter().any(|block| !self.stands(block)))
    }

    /// Drops each held tx that has run for good: its sender's nonce at the
    /// finalized state of its source chain, as `finalized_nonce` reads it,
    /// has passed it, or the block it is built into stands on the canonical
    /// L2 chain at or below `finalized_l2`, the finalized L2 block's number,
    /// also when that nonce never passes it, unless it only reads. `None` from
    /// `finalized_nonce` drops nothing of that sender by its nonce;
    /// `finalized_l2` `None` drops no tx by its block.
    ///
    /// The chains are read without the held pool's lock. A finalized nonce past
    /// a tx's stays past it, so that drop applies as well to a tx of a sender
    /// read that was admitted meanwhile; a final block drops only a tx still
    /// held with the block it had when read.
    pub fn drop_finalized(
        &self,
        rollup_id: u64,
        finalized_l2: Option<u64>,
        mut finalized_nonce: impl FnMut(Address, Direction) -> Option<u64>,
    ) -> Swept {
        let (senders, built): (HashSet<(Address, Direction)>, Vec<(TxHash, BlockNumHash)>) = {
            let entries = self.entries();
            let senders = entries
                .iter()
                .map(|entry| (entry.tx.sender, entry.tx.direction))
                .collect();
            let built = entries
                .iter()
                .filter_map(|entry| Some((entry.tx.hash, entry.deciding_block()?)))
                .filter(|(_, block)| {
                    finalized_l2.is_some_and(|finalized| block.number <= finalized)
                })
                .collect();
            (senders, built)
        };
        let finalized: HashMap<(Address, Direction), u64> = senders
            .into_iter()
            .filter_map(|(sender, direction)| {
                finalized_nonce(sender, direction).map(|nonce| ((sender, direction), nonce))
            })
            .collect();
        let mut standing_blocks: HashMap<BlockNumHash, bool> = HashMap::new();
        let in_final_block: HashSet<(TxHash, BlockNumHash)> = built
            .into_iter()
            .filter(|(_, block)| {
                *standing_blocks
                    .entry(*block)
                    .or_insert_with(|| self.stands(*block))
            })
            .collect();
        let mut swept = Swept::default();
        self.entries().retain(|entry| {
            let (sender, direction) = (entry.tx.sender, entry.tx.direction);
            let final_block = entry
                .deciding_block()
                .filter(|block| in_final_block.contains(&(entry.tx.hash, *block)));
            let nonce_passed = finalized
                .get(&(sender, direction))
                .is_some_and(|finalized| *finalized > entry.tx.nonce);
            if let Some(block) = final_block {
                event!(
                    name: "eez.composer.held.dropped",
                    Level::DEBUG,
                    event_name = "eez.composer.held.dropped",
                    rollup_id,
                    tx_hash = %entry.tx.hash,
                    sender = %sender,
                    direction = ?direction,
                    nonce = entry.tx.nonce,
                    block.number = block.number,
                    block.hash = %block.hash,
                    "held tx {{tx_hash}} dropped: block {{block.number}}, which carries it, is final",
                );
                swept.in_final_block += 1;
            } else if nonce_passed {
                event!(
                    name: "eez.composer.held.dropped",
                    Level::DEBUG,
                    event_name = "eez.composer.held.dropped",
                    rollup_id,
                    tx_hash = %entry.tx.hash,
                    sender = %sender,
                    direction = ?direction,
                    nonce = entry.tx.nonce,
                    "held tx {{tx_hash}} dropped: its nonce is final",
                );
            } else {
                return true;
            }
            swept.dropped.push(entry.tx.clone());
            false
        });
        swept
    }

    /// Whether `hash` is held, in any state. The L2 pool refuses these, and
    /// the [`Self::refused`] ones: only the composer includes a cross-chain tx.
    pub fn contains(&self, hash: &TxHash) -> bool {
        self.entries().iter().any(|entry| entry.tx.hash == *hash)
    }

    /// The refused part of this pool, which the L2 pool's filter expires as
    /// the head moves.
    #[must_use]
    pub fn refused(&self) -> RefusedTxs {
        self.refused.clone()
    }

    /// Refuse `hashes` ([`RefusedTxs::refuse`]): cross-chain txs in blocks a
    /// reorg drops up to `last_dropped`, which this pool may not hold when
    /// reth re-adds them.
    pub fn refuse(&self, hashes: impl IntoIterator<Item = TxHash>, last_dropped: u64) {
        self.refused.refuse(hashes, last_dropped);
    }

    /// The held txs, in the pool's order.
    #[must_use]
    pub fn txs(&self) -> Vec<HeldTx> {
        self.entries()
            .iter()
            .map(|entry| entry.tx.clone())
            .collect()
    }

    /// Number of held txs.
    pub fn len(&self) -> usize {
        self.entries().len()
    }

    /// True iff no tx is held.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composer::tests::held;

    const A: Address = Address::repeat_byte(0x0a);
    const B: Address = Address::repeat_byte(0x0b);
    const C: Address = Address::repeat_byte(0x0c);

    fn block(number: u64, byte: u8) -> BlockNumHash {
        BlockNumHash::new(number, B256::repeat_byte(byte))
    }

    fn hashes(txs: &[HeldTx]) -> Vec<TxHash> {
        txs.iter().map(|tx| tx.hash).collect()
    }

    /// A pool whose canonical chain holds `blocks`, one per height.
    fn pool_on(blocks: &'static [(u64, u8)]) -> HeldPool {
        let pool = HeldPool::new();
        pool.read_canonical_chain(Box::new(move |number| {
            Ok(blocks
                .iter()
                .find(|(height, _)| *height == number)
                .map(|(_, byte)| B256::repeat_byte(*byte)))
        }));
        pool
    }

    /// Duplicates are idempotent; each sender and direction keeps its own
    /// contiguous chain from the source nonce, counting held txs in any state
    /// at or above it; a spent or gapped nonce is refused.
    #[test]
    fn admission_keeps_each_senders_nonces_contiguous() {
        let pool = HeldPool::new();
        pool.push_contiguous(held(A, Direction::Inbound, 0, 1), 0)
            .unwrap();
        pool.push_contiguous(held(A, Direction::Inbound, 0, 1), 0)
            .unwrap();
        pool.push_contiguous(held(A, Direction::Outbound, 0, 2), 0)
            .unwrap();
        // Nonce 0 landed: the source nonce is 1 and the held tx is not
        // counted a second time.
        pool.push_contiguous(held(A, Direction::Inbound, 1, 3), 1)
            .unwrap();
        assert_eq!(
            pool.push_contiguous(held(A, Direction::Inbound, 3, 4), 1),
            Err(AdmissionError::Nonce {
                expected: 2,
                on_chain: 1
            })
        );
        assert_eq!(
            pool.push_contiguous(held(A, Direction::Inbound, 0, 5), 1),
            Err(AdmissionError::Nonce {
                expected: 2,
                on_chain: 1
            }),
            "a spent nonce"
        );
        // The highest nonce has no next one, and its tx can still be replaced.
        pool.push_contiguous(held(B, Direction::Inbound, u64::MAX, 6), u64::MAX)
            .unwrap();
        pool.push_contiguous(held(B, Direction::Inbound, u64::MAX, 7), u64::MAX)
            .unwrap();
        assert_eq!(
            hashes(&pool.txs()),
            [1, 2, 3, 7].map(TxHash::repeat_byte).to_vec()
        );
    }

    #[test]
    fn underpriced_replacement_is_rejected() {
        let pool = HeldPool::new();
        let mut original = held(A, Direction::Inbound, 1, 1);
        original.max_fee_per_gas = 100;
        original.priority_fee_per_gas = 10;
        pool.push_contiguous(original, 1).unwrap();

        // Cap bumped but tip not (geth rule: BOTH must bump).
        let mut replacement = held(A, Direction::Inbound, 1, 9);
        replacement.max_fee_per_gas = 110;
        replacement.priority_fee_per_gas = 10;
        assert_eq!(
            pool.push_contiguous(replacement.clone(), 1).unwrap_err(),
            AdmissionError::UnderpricedReplacement {
                offered_max_fee: 110,
                required_max_fee: 110,
                offered_priority_fee: 10,
                required_priority_fee: 11
            }
        );

        // Tip bumped but cap not.
        replacement.max_fee_per_gas = 109;
        replacement.priority_fee_per_gas = 11;
        assert!(pool.push_contiguous(replacement.clone(), 1).is_err());

        // Both bumped → replaces.
        replacement.max_fee_per_gas = 110;
        pool.push_contiguous(replacement.clone(), 1).unwrap();
        assert_eq!(hashes(&pool.txs()), vec![replacement.hash]);
    }

    #[test]
    fn queued_nonce_replacement_preserves_position_and_suffix() {
        let pool = HeldPool::new();
        for tx in [
            held(A, Direction::Inbound, 0, 1),
            held(B, Direction::Inbound, 0, 10),
            held(A, Direction::Inbound, 1, 2),
            held(A, Direction::Outbound, 0, 20),
            held(A, Direction::Inbound, 2, 3),
        ] {
            pool.push_contiguous(tx, 0).unwrap();
        }

        pool.push_contiguous(held(A, Direction::Inbound, 1, 9), 0)
            .unwrap();

        assert_eq!(
            hashes(&pool.txs()),
            [1, 10, 9, 20, 3].map(TxHash::repeat_byte).to_vec()
        );
    }

    /// A same-nonce replacement takes the held tx's place only while that tx
    /// is usable: built into no block, or into one another block replaced at
    /// its height. Its block standing, or above the head, refuses it.
    #[test]
    fn a_replacement_is_refused_unless_its_tx_is_usable() {
        let pool = pool_on(&[(5, 0x55), (6, 0x66)]);
        let replacement = |nonce, byte| held(A, Direction::Inbound, nonce, byte);
        for nonce in 0..4 {
            pool.push_contiguous(replacement(nonce, nonce as u8 + 1), 0)
                .unwrap();
        }
        pool.record_block(&[TxHash::repeat_byte(1)], block(5, 0x55));
        pool.record_block(&[TxHash::repeat_byte(2)], block(6, 0xee));
        pool.record_block(&[TxHash::repeat_byte(3)], block(7, 0x77));
        let refused = Err(AdmissionError::Nonce {
            expected: 4,
            on_chain: 0,
        });

        assert_eq!(
            pool.push_contiguous(replacement(0, 0x91), 0),
            refused,
            "its block stands"
        );
        assert_eq!(
            pool.push_contiguous(replacement(2, 0x93), 0),
            refused,
            "above the head"
        );
        pool.push_contiguous(replacement(1, 0x92), 0)
            .expect("another block is canonical at its block's height");
        pool.push_contiguous(replacement(3, 0x94), 0)
            .expect("built into no block");
        assert_eq!(
            hashes(&pool.txs()),
            [1, 0x92, 3, 0x94].map(TxHash::repeat_byte).to_vec()
        );
    }

    /// One sender and direction loses its suffix from the evicted nonce up,
    /// apart from a tx whose block stands; other chains are untouched. A tx
    /// replaced at its nonce evicts nothing.
    #[test]
    fn nonce_chain_eviction_spares_a_tx_whose_block_stands() {
        let pool = pool_on(&[(5, 0x55)]);
        for tx in [
            held(A, Direction::Inbound, 0, 1),
            held(A, Direction::Inbound, 1, 2),
            held(A, Direction::Outbound, 0, 3),
            held(B, Direction::Inbound, 0, 4),
            held(A, Direction::Inbound, 2, 5),
            held(A, Direction::Inbound, 3, 6),
        ] {
            pool.push_contiguous(tx, 0).unwrap();
        }
        pool.record_block(&[TxHash::repeat_byte(5)], block(5, 0x55));
        pool.record_block(&[TxHash::repeat_byte(2)], block(6, 0x66));

        let evicted = pool.evict_with_later_nonces(TxHash::repeat_byte(2), None);

        assert_eq!(hashes(&evicted), [2, 6].map(TxHash::repeat_byte).to_vec());
        assert_eq!(
            hashes(&pool.txs()),
            [1, 3, 4, 5].map(TxHash::repeat_byte).to_vec()
        );

        pool.push_contiguous(held(B, Direction::Inbound, 1, 7), 0)
            .unwrap();
        pool.push_contiguous(held(B, Direction::Inbound, 0, 8), 0)
            .unwrap();
        assert!(
            pool.evict_with_later_nonces(TxHash::repeat_byte(4), None)
                .is_empty()
        );
        assert_eq!(
            hashes(&pool.txs()),
            [1, 3, 8, 5, 7].map(TxHash::repeat_byte).to_vec()
        );
    }

    /// A later nonce whose block cannot be read is spared, as one whose block
    /// stands.
    #[test]
    fn nonce_chain_eviction_spares_a_tx_whose_block_is_unread() {
        let pool = HeldPool::new();
        pool.read_canonical_chain(Box::new(|number| match number {
            6 => Err(()),
            _ => Ok(None),
        }));
        for tx in [
            held(A, Direction::Inbound, 0, 1),
            held(A, Direction::Inbound, 1, 2),
        ] {
            pool.push_contiguous(tx, 0).unwrap();
        }
        pool.record_block(&[TxHash::repeat_byte(2)], block(6, 0x66));

        let evicted = pool.evict_with_later_nonces(TxHash::repeat_byte(1), None);

        assert_eq!(hashes(&evicted), [TxHash::repeat_byte(1)]);
        assert_eq!(hashes(&pool.txs()), [TxHash::repeat_byte(2)]);
    }

    /// A tx spared for its block keeps its later nonces: it leaves no gap.
    #[test]
    fn a_spared_tx_keeps_its_later_nonces() {
        let pool = pool_on(&[(5, 0x55)]);
        pool.push_contiguous(held(A, Direction::Inbound, 0, 1), 0)
            .unwrap();
        pool.push_contiguous(held(A, Direction::Inbound, 1, 2), 0)
            .unwrap();
        pool.record_block(&[TxHash::repeat_byte(1)], block(5, 0x55));

        assert!(
            pool.evict_with_later_nonces(TxHash::repeat_byte(1), None)
                .is_empty()
        );
        assert_eq!(
            hashes(&pool.txs()),
            [1, 2].map(TxHash::repeat_byte).to_vec()
        );
    }

    /// A tx whose block stands is not usable; another reads its sender's nonce:
    /// not passed is usable, passed waits, and a failed read skips the sender.
    /// Usable txs come in admission order, capped at `max`, a block that left
    /// the chain is forgotten, and nothing leaves the held pool.
    #[test]
    fn a_drain_classifies_each_tx_from_the_chains() {
        let pool = HeldPool::new();
        let built = held(A, Direction::Inbound, 0, 1);
        let returned = held(A, Direction::Outbound, 4, 2);
        let spent = held(B, Direction::Inbound, 2, 3);
        let unread = held(C, Direction::Inbound, 0, 4);
        let next = held(B, Direction::Inbound, 3, 5);
        let unread_next = held(C, Direction::Inbound, 1, 6);
        let fresh = held(B, Direction::Outbound, 0, 7);
        for tx in [
            &built,
            &returned,
            &spent,
            &unread,
            &next,
            &unread_next,
            &fresh,
        ] {
            pool.push_contiguous(tx.clone(), tx.nonce).unwrap();
        }
        let (standing, left) = (block(5, 0x55), block(6, 0x66));
        pool.record_block(&[built.hash], standing);
        pool.record_block(&[returned.hash], left);
        let nonce = |sender, direction| match (sender, direction) {
            (A, Direction::Outbound) => Some(4),
            (B, Direction::Inbound) => Some(3),
            (B, Direction::Outbound) => Some(0),
            _ => None,
        };

        let drained = pool.drain(1, 2, |block| block == standing, nonce);
        assert_eq!(hashes(&drained.usable), vec![returned.hash, next.hash]);
        assert_eq!(
            (drained.standing, drained.waiting, drained.skipped),
            (1, 1, 2)
        );
        assert_eq!(pool.len(), 7, "a drain removes nothing");
        assert_eq!(pool.built_into(standing)[0].hash, built.hash);
        assert!(
            pool.built_into(left).is_empty(),
            "the left block is forgotten"
        );

        // Every block off the chain, every source nonce at 1: the spent tx's
        // nonce went back, so it is usable again.
        let drained = pool.drain(1, usize::MAX, |_| false, |_, _| Some(1));
        assert_eq!(
            hashes(&drained.usable),
            vec![returned.hash, spent.hash, next.hash, unread_next.hash]
        );
        assert_eq!(drained.waiting, 3, "{drained:?}");
    }

    /// A drain reads the chains without the held pool's lock, and what it found
    /// applies only to a tx still held with the block it had when read: a
    /// replaced tx, its replacement, its later nonce and a tx built into
    /// another block meanwhile keep their state until the next drain.
    #[test]
    fn a_drain_applies_what_it_read_only_to_the_tx_it_read() {
        let pool = HeldPool::new();
        let replaced = held(A, Direction::Inbound, 0, 1);
        let rebuilt = held(B, Direction::Outbound, 0, 2);
        let replacement = held(A, Direction::Inbound, 0, 9);
        let later = held(A, Direction::Inbound, 1, 3);
        for tx in [&replaced, &rebuilt, &later] {
            pool.push_contiguous(tx.clone(), 0).unwrap();
        }
        let (left, rebuilt_into) = (block(5, 0x55), block(6, 0x66));
        pool.record_block(&[rebuilt.hash], left);

        let drained = pool.drain(
            1,
            usize::MAX,
            |_| false,
            |sender, _| {
                if sender == A {
                    pool.push_contiguous(replacement.clone(), 0).unwrap();
                    pool.record_block(&[rebuilt.hash], rebuilt_into);
                }
                Some(0)
            },
        );

        assert!(drained.usable.is_empty(), "{drained:?}");
        assert_eq!(hashes(&pool.built_into(rebuilt_into)), vec![rebuilt.hash]);
        let drained = pool.drain(1, usize::MAX, |_| false, |_, _| Some(0));
        assert_eq!(
            hashes(&drained.usable),
            vec![replacement.hash, rebuilt.hash, later.hash]
        );
    }

    /// A drain takes a sender's txs in nonce order: a usable tx above a nonce
    /// not passed whose block stands is not taken, and is once that nonce has
    /// passed.
    #[test]
    fn a_drain_takes_no_tx_above_a_nonce_it_leaves() {
        let pool = HeldPool::new();
        let (standing, next) = (
            held(A, Direction::Inbound, 0, 1),
            held(A, Direction::Inbound, 1, 2),
        );
        for tx in [&standing, &next] {
            pool.push_contiguous(tx.clone(), 0).unwrap();
        }
        pool.record_block(&[standing.hash], block(5, 0x55));

        let drained = pool.drain(1, usize::MAX, |_| true, |_, _| Some(0));
        assert!(drained.usable.is_empty(), "{drained:?}");

        let drained = pool.drain(1, usize::MAX, |_| true, |_, _| Some(1));
        assert_eq!(hashes(&drained.usable), vec![next.hash]);
    }

    /// The sweep drops a tx whose block stands at or below the finalized L2
    /// block though its nonce has not passed, and keeps one whose block
    /// stands above it or whose height holds another block.
    #[test]
    fn the_sweep_drops_a_tx_whose_block_is_final() {
        let pool = pool_on(&[(5, 0x55), (6, 0x66)]);
        let in_final_block = held(A, Direction::Inbound, 0, 1);
        let above_final = held(B, Direction::Outbound, 0, 2);
        let off_chain = held(C, Direction::Inbound, 0, 3);
        for tx in [&in_final_block, &above_final, &off_chain] {
            pool.push_contiguous(tx.clone(), 0).unwrap();
        }
        pool.record_block(&[in_final_block.hash], block(5, 0x55));
        pool.record_block(&[above_final.hash], block(6, 0x66));
        pool.record_block(&[off_chain.hash], block(5, 0xee));

        let swept = pool.drop_finalized(1, Some(5), |_, _| Some(0));

        assert_eq!(hashes(&swept.dropped), vec![in_final_block.hash]);
        assert_eq!(swept.in_final_block, 1);
        assert_eq!(hashes(&pool.txs()), vec![above_final.hash, off_chain.hash]);
    }

    /// A tx that only reads has no entry in its block, so the block standing,
    /// or being final, does not show that the tx landed: its nonce decides.
    /// Building it into a block again with an entry lets the block decide.
    #[test]
    fn a_read_only_tx_is_decided_by_its_nonce() {
        let pool = pool_on(&[(5, 0x55)]);
        let read = held(A, Direction::Inbound, 0, 1);
        pool.push_contiguous(read.clone(), 0).unwrap();
        let standing = block(5, 0x55);
        pool.record_reads_only(&[read.hash], standing);

        let swept = pool.drop_finalized(1, Some(5), |_, _| Some(0));
        assert!(swept.dropped.is_empty(), "{swept:?}");
        assert!(pool.holds_tx_a_drain_may_take());
        assert!(pool.holds_tx_outside_standing_blocks(|_| true));
        let drained = pool.drain(1, usize::MAX, |_| true, |_, _| Some(0));
        assert_eq!(hashes(&drained.usable), vec![read.hash]);

        pool.record_block(&[read.hash], standing);
        let drained = pool.drain(1, usize::MAX, |_| true, |_, _| Some(0));
        assert_eq!(drained.standing, 1, "{drained:?}");

        pool.record_reads_only(&[read.hash], standing);
        let drained = pool.drain(1, usize::MAX, |_| true, |_, _| Some(1));
        assert_eq!(drained.waiting, 1, "{drained:?}");
        let swept = pool.drop_finalized(1, Some(5), |_, _| Some(1));
        assert_eq!(hashes(&swept.dropped), vec![read.hash]);
    }

    /// An outbound tx in no standing block makes the composition wait for
    /// the L1 parent as an inbound one does, and a drain run; a tx whose
    /// block stands does neither. A tx waiting for its passed nonce makes a
    /// drain run, which classifies it again, but no composition wait.
    #[test]
    fn a_held_tx_of_either_direction_outside_a_standing_block_counts() {
        let pool = pool_on(&[(5, 0x55)]);
        let standing = block(5, 0x55);
        let stands = |built: BlockNumHash| built == standing;
        assert!(!pool.holds_tx_a_drain_may_take());
        assert!(!pool.holds_tx_outside_standing_blocks(stands));
        let outbound = held(A, Direction::Outbound, 0, 1);
        pool.push_contiguous(outbound.clone(), 0).unwrap();
        assert!(pool.holds_tx_a_drain_may_take());
        assert!(pool.holds_tx_outside_standing_blocks(stands));
        pool.record_block(&[outbound.hash], standing);
        assert!(!pool.holds_tx_a_drain_may_take());
        assert!(!pool.holds_tx_outside_standing_blocks(stands));
        pool.record_block(&[outbound.hash], block(5, 0xee));
        assert!(pool.holds_tx_a_drain_may_take(), "its block left");
        assert!(pool.holds_tx_outside_standing_blocks(stands));

        let drained = pool.drain(1, usize::MAX, stands, |_, _| Some(1));
        assert_eq!(drained.waiting, 1, "{drained:?}");
        assert!(!pool.holds_tx_a_drain_may_take(), "it waits");
        assert!(pool.holds_tx_outside_standing_blocks(stands));
    }
}
