//! The beacon chain wind-down: who is paid in which EEZ-era block, and the
//! beacon state root after each block's exits.
//!
//! The beacon state is frozen at the fork. From the first EEZ-era block on,
//! each block exits the next [`exits_per_block`](WindDown::new) registry
//! entries, in index order, that hold a balance and name a payee. An exit pays
//! out the entry's whole balance, sets that balance to zero and marks the
//! validator exited. Nothing else in the state changes: pending deposits,
//! withdrawals and consolidations stay where they were and are never
//! processed.
//!
//! Every exit is behind the cursor once it is made, so the exits of a block
//! depend only on the frozen state and on how many EEZ-era blocks came before
//! it. The whole schedule is therefore computed once, when the state is
//! loaded, and a block only looks its part up.

use crate::{
    beacon_state::{
        BALANCE_LEN, BALANCES_FIELD, BeaconState, BeaconStateError, SLOTS_PER_EPOCH, VALIDATOR,
        VALIDATOR_CREDENTIALS, VALIDATOR_EXIT_EPOCH, VALIDATOR_LEN, VALIDATOR_REGISTRY_LIMIT,
        VALIDATOR_WITHDRAWABLE_EPOCH, VALIDATORS_FIELD, state_root,
    },
    ssz::{self, ListTree, Node},
};
use alloy_primitives::{Address, B256};

/// Balances in a 32-byte chunk of the balances list.
const BALANCES_PER_CHUNK: usize = 32 / BALANCE_LEN;

/// Withdrawal credentials that commit to a BLS key.
const BLS_WITHDRAWAL_PREFIX: u8 = 0x00;
/// Withdrawal credentials that name an execution address.
const ETH1_ADDRESS_WITHDRAWAL_PREFIX: u8 = 0x01;
/// Withdrawal credentials of a compounding validator, which name an execution address.
const COMPOUNDING_WITHDRAWAL_PREFIX: u8 = 0x02;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WindDownError {
    #[error(transparent)]
    BeaconState(#[from] BeaconStateError),
    #[error("a block must exit at least one validator")]
    NoExitsPerBlock,
}

/// Who an exit pays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Payee {
    /// The execution address in `0x01` or `0x02` withdrawal credentials.
    Address(Address),
    /// The owner of the BLS key `0x00` withdrawal credentials commit to, who
    /// claims from the claim contract.
    BlsKey,
}

impl Payee {
    /// The payee withdrawal credentials name, if they name one.
    fn of(credentials: &B256) -> Option<Self> {
        match credentials[0] {
            BLS_WITHDRAWAL_PREFIX => Some(Self::BlsKey),
            ETH1_ADDRESS_WITHDRAWAL_PREFIX | COMPOUNDING_WITHDRAWAL_PREFIX => {
                Some(Self::Address(Address::from_slice(&credentials[12..])))
            }
            _ => None,
        }
    }
}

/// One validator's exit: its whole frozen balance, paid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Exit {
    pub validator_index: u64,
    pub withdrawal_credentials: B256,
    /// The balance in the beacon chain's unit: Gwei, 32 of which pay out one
    /// Gwei of GNO.
    pub amount: u64,
}

impl Exit {
    /// Who the exit pays.
    pub fn payee(&self) -> Payee {
        Payee::of(&self.withdrawal_credentials).expect("only entries that name a payee are exited")
    }
}

/// The wind-down of one frozen beacon state.
#[derive(Debug, Clone)]
pub struct WindDown {
    exits: Vec<Exit>,
    exits_per_block: usize,
    /// `roots[n]` is the beacon state root once the first `n` blocks' exits
    /// are applied; `roots[0]` is the frozen state's.
    roots: Vec<B256>,
    slot: u64,
    unpayable: u64,
}

impl WindDown {
    /// Run the wind-down of the serialized beacon state `frozen_state`, each
    /// block exiting up to `exits_per_block` validators.
    pub fn new(frozen_state: &[u8], exits_per_block: u64) -> Result<Self, WindDownError> {
        let exits_per_block = usize::try_from(exits_per_block)
            .ok()
            .filter(|count| *count > 0)
            .ok_or(WindDownError::NoExitsPerBlock)?;
        let state = BeaconState::decode(frozen_state)?;
        let epoch = state.slot / SLOTS_PER_EPOCH;
        let count = state.balances.len() / BALANCE_LEN;

        let mut balances = state.balances.to_vec();
        let mut field_roots = state.field_roots;
        let mut validator_tree = ListTree::new(
            ssz::elements("validators", &VALIDATOR, state.validators)
                .map_err(BeaconStateError::from)?
                .map(|record| ssz::hash_tree_root(&VALIDATOR, record))
                .collect::<Result<_, _>>()
                .map_err(BeaconStateError::from)?,
            VALIDATOR_REGISTRY_LIMIT,
            count as u64,
        );
        let mut balance_tree = ListTree::new(
            ssz::pack(&balances),
            VALIDATOR_REGISTRY_LIMIT.div_ceil(BALANCES_PER_CHUNK as u64),
            count as u64,
        );
        let mut root = |validators: &ListTree, balances: &ListTree| {
            field_roots[VALIDATORS_FIELD] = validators.root();
            field_roots[BALANCES_FIELD] = balances.root();
            B256::from(state_root(&field_roots))
        };

        let mut exits = Vec::new();
        let mut roots = vec![root(&validator_tree, &balance_tree)];
        let mut unpayable = 0;
        for index in 0..count {
            let balance = &mut balances[index * BALANCE_LEN..][..BALANCE_LEN];
            let amount = u64::from_le_bytes((&*balance).try_into().expect("eight bytes"));
            if amount == 0 {
                continue;
            }
            let record = &state.validators[index * VALIDATOR_LEN..][..VALIDATOR_LEN];
            let withdrawal_credentials = B256::from_slice(&record[VALIDATOR_CREDENTIALS..][..32]);
            if Payee::of(&withdrawal_credentials).is_none() {
                unpayable += 1;
                continue;
            }
            exits.push(Exit {
                validator_index: index as u64,
                withdrawal_credentials,
                amount,
            });

            balance.fill(0);
            let chunk = index / BALANCES_PER_CHUNK;
            let mut leaf: Node = [0; 32];
            let packed = &balances[chunk * 32..(chunk * 32 + 32).min(balances.len())];
            leaf[..packed.len()].copy_from_slice(packed);
            balance_tree.set_leaf(chunk, leaf);

            let mut exited = [0u8; VALIDATOR_LEN];
            exited.copy_from_slice(record);
            for field in [VALIDATOR_EXIT_EPOCH, VALIDATOR_WITHDRAWABLE_EPOCH] {
                let at = u64::from_le_bytes(exited[field..][..8].try_into().expect("eight bytes"));
                exited[field..][..8].copy_from_slice(&at.min(epoch).to_le_bytes());
            }
            validator_tree.set_leaf(
                index,
                ssz::hash_tree_root(&VALIDATOR, &exited).map_err(BeaconStateError::from)?,
            );

            if exits.len().is_multiple_of(exits_per_block) {
                roots.push(root(&validator_tree, &balance_tree));
            }
        }
        if !exits.len().is_multiple_of(exits_per_block) {
            roots.push(root(&validator_tree, &balance_tree));
        }

        Ok(Self {
            exits,
            exits_per_block,
            roots,
            slot: state.slot,
            unpayable,
        })
    }

    /// The slot of the frozen state.
    pub const fn frozen_slot(&self) -> u64 {
        self.slot
    }

    /// The number of EEZ-era blocks that exit validators.
    pub fn blocks(&self) -> u64 {
        (self.roots.len() - 1) as u64
    }

    /// Every exit, in the order they are made.
    pub fn all_exits(&self) -> &[Exit] {
        &self.exits
    }

    /// Entries that hold a balance but whose withdrawal credentials name no
    /// payee. They are skipped and keep their balance.
    pub const fn unpayable(&self) -> u64 {
        self.unpayable
    }

    /// The exits made by EEZ-era block `block`, the first one being block 0.
    /// Empty once the registry is exhausted.
    pub fn exits(&self, block: u64) -> &[Exit] {
        let Some(start) = usize::try_from(block)
            .ok()
            .and_then(|block| block.checked_mul(self.exits_per_block))
            .filter(|start| *start < self.exits.len())
        else {
            return &[];
        };
        &self.exits[start..(start + self.exits_per_block).min(self.exits.len())]
    }

    /// The beacon state root once the exits of the first `blocks` EEZ-era
    /// blocks are applied: the frozen state's root for 0, and the final one
    /// from the block that exhausts the registry on.
    pub fn state_root_after(&self, blocks: u64) -> B256 {
        let last = self.roots.len() - 1;
        self.roots[usize::try_from(blocks).map_or(last, |blocks| blocks.min(last))]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::beacon_state::testing::{TestValidator, encode_state, generic_state_root};
    use alloy_primitives::address;

    const SLOT: u64 = 16 * 1000 + 3;
    const EPOCH: u64 = 1000;

    fn address_credentials(prefix: u8, address: Address) -> [u8; 32] {
        let mut credentials = [0u8; 32];
        credentials[0] = prefix;
        credentials[12..].copy_from_slice(address.as_slice());
        credentials
    }

    fn bls_credentials(seed: u8) -> [u8; 32] {
        let mut credentials = [seed; 32];
        credentials[0] = 0;
        credentials
    }

    /// Seven entries: two empty, one unpayable, four that exit.
    fn registry() -> Vec<TestValidator> {
        let alice = address!("0x00000000000000000000000000000000000a11ce");
        let bob = address!("0x0000000000000000000000000000000000000b0b");
        let mut exited_early = TestValidator::new(5, address_credentials(1, bob), 77);
        exited_early.exit_epoch = 10;
        exited_early.withdrawable_epoch = EPOCH + 50;
        vec![
            TestValidator::new(1, address_credentials(1, alice), 32_000_000_000),
            TestValidator::new(2, address_credentials(1, alice), 0),
            TestValidator::new(3, bls_credentials(3), 1_000_000_000),
            TestValidator::new(4, [0xfe; 32], 9),
            exited_early,
            TestValidator::new(6, address_credentials(2, bob), 0),
            TestValidator::new(7, address_credentials(2, bob), 64_000_000_123),
        ]
    }

    #[test]
    fn exits_skip_empty_and_unpayable_entries_and_fill_blocks_in_index_order() {
        let wind_down = WindDown::new(&encode_state(SLOT, &registry()), 3).unwrap();

        let indices = |block| -> Vec<u64> {
            wind_down
                .exits(block)
                .iter()
                .map(|exit| exit.validator_index)
                .collect()
        };
        assert_eq!(indices(0), [0, 2, 4]);
        assert_eq!(indices(1), [6]);
        assert_eq!(indices(2), [] as [u64; 0]);
        assert_eq!(indices(u64::MAX), [] as [u64; 0]);
        assert_eq!(wind_down.blocks(), 2);
        assert_eq!(wind_down.unpayable(), 1);

        let exits = wind_down.all_exits();
        assert_eq!(exits[0].amount, 32_000_000_000);
        assert_eq!(
            exits[0].payee(),
            Payee::Address(address!("0x00000000000000000000000000000000000a11ce"))
        );
        assert_eq!(exits[1].payee(), Payee::BlsKey);
        assert_eq!(
            exits[1].withdrawal_credentials,
            B256::from(bls_credentials(3))
        );
        assert_eq!(
            exits[3].payee(),
            Payee::Address(address!("0x0000000000000000000000000000000000000b0b"))
        );
        assert_eq!(exits[3].amount, 64_000_000_123);
    }

    /// The state after `exited` entries left: balance zero, exit and
    /// withdrawable epochs no later than the frozen epoch.
    fn after_exits(exited: &[usize]) -> Vec<u8> {
        let mut validators = registry();
        for index in exited {
            let validator = &mut validators[*index];
            validator.balance = 0;
            validator.exit_epoch = validator.exit_epoch.min(EPOCH);
            validator.withdrawable_epoch = validator.withdrawable_epoch.min(EPOCH);
        }
        encode_state(SLOT, &validators)
    }

    #[test]
    fn roots_are_those_of_the_state_with_each_block_of_exits_applied() {
        let wind_down = WindDown::new(&after_exits(&[]), 3).unwrap();

        let root = |exited: &[usize]| B256::from(generic_state_root(&after_exits(exited)));
        assert_eq!(wind_down.state_root_after(0), root(&[]));
        assert_eq!(wind_down.state_root_after(1), root(&[0, 2, 4]));
        assert_eq!(wind_down.state_root_after(2), root(&[0, 2, 4, 6]));
        // The root stays the final one after the registry is exhausted.
        assert_eq!(wind_down.state_root_after(3), wind_down.state_root_after(2));
        assert_eq!(
            wind_down.state_root_after(u64::MAX),
            wind_down.state_root_after(2)
        );
        assert_ne!(wind_down.state_root_after(0), wind_down.state_root_after(1));
        assert_ne!(wind_down.state_root_after(1), wind_down.state_root_after(2));
    }

    #[test]
    fn a_full_last_block_adds_no_empty_step() {
        // Four exits, two per block.
        let wind_down = WindDown::new(&after_exits(&[]), 2).unwrap();
        assert_eq!(wind_down.blocks(), 2);
        assert_eq!(wind_down.exits(1).len(), 2);
        assert!(wind_down.exits(2).is_empty());
    }

    #[test]
    fn a_registry_with_nothing_to_pay_has_no_blocks() {
        let empty = [
            TestValidator::new(1, [1; 32], 0),
            TestValidator::new(2, [0xfe; 32], 5),
        ];
        let bytes = encode_state(SLOT, &empty);
        let wind_down = WindDown::new(&bytes, 16).unwrap();
        assert_eq!(wind_down.blocks(), 0);
        assert!(wind_down.exits(0).is_empty());
        assert_eq!(
            wind_down.state_root_after(0),
            B256::from(generic_state_root(&bytes))
        );
        assert_eq!(wind_down.state_root_after(7), wind_down.state_root_after(0));
    }

    #[test]
    fn zero_exits_per_block_is_refused() {
        assert_eq!(
            WindDown::new(&encode_state(SLOT, &registry()), 0).unwrap_err(),
            WindDownError::NoExitsPerBlock
        );
    }

    /// The real thing: `EEZ_GNOSIS_BEACON_STATE` names a serialized Gnosis
    /// mainnet state and `EEZ_GNOSIS_BEACON_STATE_ROOT` the `state_root` of
    /// the beacon block it is the post-state of.
    #[test]
    #[ignore = "needs a Gnosis Beacon Chain state; see the test's doc comment"]
    fn mainnet_state_root_matches_its_block() {
        let path = std::env::var("EEZ_GNOSIS_BEACON_STATE").expect("EEZ_GNOSIS_BEACON_STATE");
        let expected: B256 = std::env::var("EEZ_GNOSIS_BEACON_STATE_ROOT")
            .expect("EEZ_GNOSIS_BEACON_STATE_ROOT")
            .parse()
            .expect("a 32-byte hex root");
        let bytes = std::fs::read(path).expect("the state file is readable");

        let started = std::time::Instant::now();
        let wind_down = WindDown::new(&bytes, 16).unwrap();
        eprintln!(
            "slot {}: {} exits in {} blocks, {} unpayable, {:?}",
            wind_down.frozen_slot(),
            wind_down.all_exits().len(),
            wind_down.blocks(),
            wind_down.unpayable(),
            started.elapsed(),
        );
        let bls = wind_down
            .all_exits()
            .iter()
            .filter(|exit| exit.payee() == Payee::BlsKey)
            .count();
        let total: u128 = wind_down
            .all_exits()
            .iter()
            .map(|exit| u128::from(exit.amount))
            .sum();
        eprintln!(
            "{bls} exits to BLS keys, {} GNO paid out",
            total / 32_000_000_000
        );

        assert_eq!(wind_down.state_root_after(0), expected);
    }
}
