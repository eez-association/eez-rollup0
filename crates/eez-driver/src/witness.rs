//! Per-block execution-witness generation for the proving feed (Phase 0a).
//!
//! Replicates reth's `debug_executionWitness` path as a standalone
//! function so the block committer can call it once per canonical block:
//!   1. re-execute the block on its parent state → exact access set,
//!   2. record it (`ExecutionWitnessRecord` borrows the executed state; no trie),
//!   3. one batched trie pass → the trie nodes + ancestor headers.
//!
//! Mirrors `reth_engine_tree`'s invalid-block witness hook
//! (`re_execute_block`) and `DebugApi::debug_execution_witness_for_block`.
//! The node's prover feed defaults to `ExecutionWitnessMode::Legacy`
//! (ZisK's `native-validate` needs it for outbound/cross-chain blocks);
//! `Canonical` is the minimal witness (sorted, deduped, no empty nodes).
//!
//! Why re-execute instead of capturing during the build: the witness must
//! be **exact** (the prover requires a minimal witness), and only an
//! execution of the *final* tx list yields that. The Normal build path
//! (mempool fill) warms a superset; `newPayload` validation would be exact
//! but lives in reth's engine tree (a deep fork). Re-executing the
//! canonical block here is `debug_executionWitness`'s own approach and is
//! cheap for small L2 blocks.

use alloy_consensus::{BlockHeader, Header};
use alloy_primitives::{B256, Bytes, U256, keccak256};
use alloy_rpc_types_debug::ExecutionWitness;
use eez_primitives::{Block, EezPrimitives};
use eez_prover::BlockWitness;
use evm2::block::bundle_state::{AccountStatus, BundleAccount};
use evm2::evm::{Cache, CacheDB, Db};
use reth_evm::{
    BundleState, ConfigureEvm, database::StateProviderDatabase, execute::Executor,
    witness::ExecutionWitnessRecord,
};
use reth_primitives_traits::RecoveredBlock;
use reth_storage_api::{
    AccountReader, HashedPostStateProvider, HeaderProvider, StateProvider, StateProviderFactory,
};
use reth_trie::{HashedPostState, HashedStorage};
use std::collections::HashSet;
use tracing::{debug, trace};
// Re-exported so the prover-feed binary can pick a mode without depending on reth-trie.
pub use reth_trie::ExecutionWitnessMode;

/// Re-execute `block` on its parent state and produce its execution witness
/// (trie nodes + contract codes + key preimages + ancestor headers).
///
/// The endpoint witness is augmented with a removals-first closure over every
/// touched storage slot. EEZ's prover recomputes intermediate per-transaction
/// state roots, not only the final block root. A parent->final witness can be
/// sufficient for whole-block stateless execution while still missing sibling
/// nodes needed to collapse a storage trie after an intermediate deletion. The
/// extra closure supplies those content-addressed nodes without changing the
/// consumer: validators still compute roots independently and reject corrupted
/// or unrelated nodes by hash mismatch.
///
/// `provider` must expose the block's parent state. When the parent is an
/// in-memory (not-yet-persisted) block, the memory-overlay provider folds
/// the parent's `TrieInput` in internally — no manual `TrieInput` needed.
///
/// The block's txs are executed exactly as committed, so the recorded
/// access set is exact; the removal-closure augmentation is intentionally a
/// proof superset for intermediate roots.
/// Build the full [`BlockWitness`] for an already-recovered block: its consensus
/// RLP plus the augmented execution witness the prover's re-execution needs.
///
/// The caller supplies the block — freshly built (the composer's Sync block, not
/// yet committed) or fetched from the provider (the node's commit-time capture) —
/// and this re-executes it on its parent's state to record the witness. Single
/// source of truth for turning a block into prover input. `extra` is state the
/// prover reads beyond the block's own execution; only a legacy witness carries
/// its code.
///
/// # Errors
///
/// Propagates re-execution / witness-augmentation failures.
pub fn block_witness<P, E>(
    provider: &P,
    evm_config: &E,
    block: &RecoveredBlock<Block>,
    extra: Cache,
    mode: ExecutionWitnessMode,
) -> eyre::Result<BlockWitness>
where
    P: StateProviderFactory + HeaderProvider<Header = Header>,
    E: ConfigureEvm<Primitives = EezPrimitives>,
{
    let witness = block_execution_witness(provider, evm_config, block, extra, mode)?;
    Ok(BlockWitness {
        number: block.header().number(),
        hash: block.hash(),
        parent_hash: block.header().parent_hash(),
        rlp: alloy_rlp::encode(block.clone().into_sealed_block().into_block()).into(),
        witness,
    })
}

pub fn block_execution_witness<P, E>(
    provider: &P,
    evm_config: &E,
    block: &RecoveredBlock<Block>,
    extra: Cache,
    mode: ExecutionWitnessMode,
) -> eyre::Result<ExecutionWitness>
where
    P: StateProviderFactory + HeaderProvider<Header = Header>,
    E: ConfigureEvm<Primitives = EezPrimitives>,
{
    let parent_hash = block.header().parent_hash();
    let block_number = block.header().number();
    trace!(
        target: "eez::witness",
        block_number,
        %parent_hash,
        "block_execution_witness: re-executing block on parent state",
    );

    // 1. Re-execute the exact canonical block on the parent state, as reth's
    //    `debug_executionWitness` does. Every read falls through to and is
    //    cached in `db` → that cache is the exact access set. Committing the
    //    block's changes leaves post-state values in it.
    let mut db = CacheDB::new(Db::new(StateProviderDatabase::new(
        provider
            .state_by_block_hash(parent_hash)?
            .into_evm_state_provider(),
    )));
    let output = evm_config.executor(&mut db).execute(block)?;
    let codes = ExecutionWitnessRecord::commit_execution(&mut db, &output.state);
    // The block's own values win: `extra` only adds what it never touched.
    let block_cache = std::mem::replace(&mut db.cache, extra);
    db.cache.merge(block_cache);

    // 2. Record the access set (cheap: cache walk, no trie).
    let state_provider = provider.state_by_block_hash(parent_hash)?;
    let accesses = witness_access_state(&db, state_provider.as_ref())?;
    let (account_removal_state, removal_accounts) = touched_account_removal_state(&accesses);
    let (storage_removal_state, removal_slots) = touched_storage_removal_state(&accesses)?;

    // 3. One batched trie pass against the parent → trie nodes + headers.
    let mut witness = ExecutionWitnessRecord::new(&db)
        .with_canonical_codes(codes)
        .into_execution_witness(state_provider.as_ref(), provider, block_number, mode)?;
    let endpoint_state_nodes = witness.state.len();

    // 4. EEZ-specific augmentation: two removals-first witness passes emit the
    //    trie collapse siblings the prover's sparse trie needs but the final
    //    post-state witness omits.
    //    (a) account-collapse: an account deleted mid-block and re-funded before
    //        block end (EIP-6780 CREATE2+SELFDESTRUCT+refund) shows a present
    //        end-state that masks the deletion, so stage every touched account as
    //        a removal to force the sibling.
    //    (b) storage-collapse: a slot cleared mid-block needs its branch sibling.
    //    Separate passes: staging an account as removed discards its storage
    //    trie, which would suppress (b). Both are content-addressed → superset-safe.
    let mut extra_state_nodes = 0usize;
    if removal_accounts > 0 {
        let extra = state_provider.as_ref().witness(
            Default::default(),
            account_removal_state,
            ExecutionWitnessMode::Legacy,
        )?;
        extra_state_nodes += extend_unique_by_hash(&mut witness.state, extra);
    }
    if removal_slots > 0 {
        let extra = state_provider.as_ref().witness(
            Default::default(),
            storage_removal_state,
            ExecutionWitnessMode::Legacy,
        )?;
        extra_state_nodes += extend_unique_by_hash(&mut witness.state, extra);
    }

    debug!(
        target: "eez::witness",
        block_number,
        state_nodes = witness.state.len(),
        endpoint_state_nodes,
        removal_accounts,
        removal_slots,
        extra_state_nodes,
        codes = witness.codes.len(),
        keys = witness.keys.len(),
        headers = witness.headers.len(),
        "block_execution_witness: generated augmented witness",
    );
    Ok(witness)
}

/// The executed block's access set, as `ExecutionWitnessRecord` collects it
/// internally (reth keeps that private): every cached account and slot at its
/// post-state value, plus the parent provider's zero-expansion of storage the
/// block wiped.
fn witness_access_state<DB>(
    db: &CacheDB<DB>,
    provider: &(impl HashedPostStateProvider + AccountReader + ?Sized),
) -> eyre::Result<HashedPostState> {
    let mut accesses = HashedPostState::default();
    let mut wiped = BundleState::default();
    for (address, account) in &db.cache.accounts {
        let hashed_address = keccak256(address);
        accesses
            .accounts
            .insert(hashed_address, account.as_ref().map(Into::into));
        let storage = accesses.storages.entry(hashed_address).or_default();
        if let Some(cached) = db.cache.storage.get(address) {
            for (slot, value) in &cached.slots {
                storage.storage.insert(keccak256(B256::from(*slot)), *value);
            }
            if cached.wiped {
                wiped.state.insert(
                    *address,
                    BundleAccount::new(
                        provider.basic_account(address)?.map(Into::into),
                        account.clone(),
                        Default::default(),
                        if account.is_some() {
                            AccountStatus::DestroyedChanged
                        } else {
                            AccountStatus::Destroyed
                        },
                    ),
                );
            }
        }
    }
    if !wiped.is_empty() {
        accesses.extend(provider.hashed_post_state(&wiped)?);
    }
    Ok(accesses)
}

/// Every touched account staged as a removal (`None`), so reth fetches the
/// account-trie collapse siblings even for accounts whose end-state is present
/// (deleted mid-block then re-funded). Returns the state and the account count.
fn touched_account_removal_state(accesses: &HashedPostState) -> (HashedPostState, usize) {
    let mut state = HashedPostState::default();
    for &hashed_address in accesses.accounts.keys() {
        state.accounts.insert(hashed_address, None);
    }
    let count = state.accounts.len();
    (state, count)
}

/// Every touched storage slot staged as removed, account kept present, so reth
/// fetches the storage-trie collapse siblings. Returns the state and slot count.
fn touched_storage_removal_state(
    accesses: &HashedPostState,
) -> eyre::Result<(HashedPostState, usize)> {
    let mut state = HashedPostState::with_capacity(accesses.storages.len());
    let mut slot_count = 0usize;

    for (&hashed_address, storage) in &accesses.storages {
        if storage.storage.is_empty() {
            continue;
        }

        let account = accesses
            .accounts
            .get(&hashed_address)
            .copied()
            .ok_or_else(|| {
                eyre::eyre!(
                    "execution witness access set has storage changes for {hashed_address} \
                     but no matching account entry"
                )
            })?;
        state.accounts.insert(hashed_address, account);

        let mut removals = HashedStorage::default();
        for &hashed_slot in storage.storage.keys() {
            removals.storage.insert(hashed_slot, U256::ZERO);
            slot_count += 1;
        }
        state.storages.insert(hashed_address, removals);
    }

    Ok((state, slot_count))
}

fn extend_unique_by_hash(target: &mut Vec<Bytes>, extra: impl IntoIterator<Item = Bytes>) -> usize {
    let mut seen: HashSet<B256> = target.iter().map(keccak256).collect();
    let mut added = 0usize;

    for node in extra {
        if seen.insert(keccak256(&node)) {
            target.push(node);
            added += 1;
        }
    }

    added
}

#[cfg(test)]
mod tests {
    use super::{
        B256, Bytes, HashedPostState, HashedStorage, U256, extend_unique_by_hash,
        touched_account_removal_state, touched_storage_removal_state,
    };

    /// Every touched account is staged as a removal (`None`) — including one whose
    /// end-state is present (the delete-then-refund case) — so reth fetches the
    /// account-collapse siblings.
    #[test]
    fn account_removal_stages_all_as_none() {
        let present = B256::repeat_byte(0x11); // present end-state (masks mid-block delete)
        let destroyed = B256::repeat_byte(0x22); // destroyed end-state
        let mut hashed_state = HashedPostState::default();
        hashed_state
            .accounts
            .insert(present, Some(Default::default()));
        hashed_state.accounts.insert(destroyed, None);

        let (state, count) = touched_account_removal_state(&hashed_state);
        assert_eq!(count, 2);
        assert!(matches!(state.accounts.get(&present), Some(None)));
        assert!(matches!(state.accounts.get(&destroyed), Some(None)));
    }

    /// Storage removals keep the account present (so reth processes its storage
    /// trie) and stage each touched slot as zero.
    #[test]
    fn storage_removal_stages_slots_zero_account_present() {
        let addr = B256::repeat_byte(0x11);
        let (s1, s2) = (B256::repeat_byte(0xaa), B256::repeat_byte(0xbb));
        let mut hashed_state = HashedPostState::default();
        hashed_state.accounts.insert(addr, Some(Default::default()));
        let mut storage = HashedStorage::default();
        storage.storage.insert(s1, U256::from(5));
        storage.storage.insert(s2, U256::from(7));
        hashed_state.storages.insert(addr, storage);

        let (state, slots) = touched_storage_removal_state(&hashed_state).unwrap();
        assert_eq!(slots, 2);
        assert!(matches!(state.accounts.get(&addr), Some(Some(_)))); // account kept present
        let st = state.storages.get(&addr).unwrap();
        assert_eq!(st.storage.get(&s1), Some(&U256::ZERO));
        assert_eq!(st.storage.get(&s2), Some(&U256::ZERO));
    }

    /// The removal-closure augmentation dedups by node hash: only genuinely new
    /// nodes are appended, and the reported count matches.
    #[test]
    fn extend_unique_by_hash_dedups() {
        let mut target = vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")];
        let added = extend_unique_by_hash(
            &mut target,
            [
                Bytes::from_static(b"b"), // dup of existing
                Bytes::from_static(b"c"), // new
                Bytes::from_static(b"c"), // dup within extra
            ],
        );
        assert_eq!(added, 1, "only 'c' is new");
        assert_eq!(target.len(), 3);
        assert_eq!(target[2], Bytes::from_static(b"c"));
    }
}
