//! The layout of the Gnosis Beacon Chain state the wind-down starts from.
//!
//! The state is the Fulu `BeaconState` with the Gnosis preset. Field order
//! and limits are consensus: they decide both the decoding and the root.

use crate::ssz::{self, Node, SszError, Ty};

/// Slots in a Gnosis Beacon Chain epoch.
pub(crate) const SLOTS_PER_EPOCH: u64 = 16;

/// `fork.current_version` of a Gnosis Beacon Chain state under Fulu.
pub(crate) const FULU_FORK_VERSION: [u8; 4] = [0x06, 0x00, 0x00, 0x64];

const SLOTS_PER_HISTORICAL_ROOT: u64 = 8192;
const EPOCHS_PER_HISTORICAL_VECTOR: u64 = 65_536;
const EPOCHS_PER_SLASHINGS_VECTOR: u64 = 8192;
const HISTORICAL_ROOTS_LIMIT: u64 = 1 << 24;
pub(crate) const VALIDATOR_REGISTRY_LIMIT: u64 = 1 << 40;
const EPOCHS_PER_ETH1_VOTING_PERIOD: u64 = 64;
const SYNC_COMMITTEE_SIZE: u64 = 512;
const PENDING_DEPOSITS_LIMIT: u64 = 1 << 27;
const PENDING_PARTIAL_WITHDRAWALS_LIMIT: u64 = 1 << 27;
const PENDING_CONSOLIDATIONS_LIMIT: u64 = 1 << 18;
const MIN_SEED_LOOKAHEAD: u64 = 1;

const ROOT: Ty = Ty::Bytes(32);
const PUBKEY: Ty = Ty::Bytes(48);
const FORK: Ty = Ty::Container(&[Ty::Bytes(4), Ty::Bytes(4), Ty::U64]);
const BEACON_BLOCK_HEADER: Ty = Ty::Container(&[Ty::U64, Ty::U64, ROOT, ROOT, ROOT]);
const ETH1_DATA: Ty = Ty::Container(&[ROOT, Ty::U64, ROOT]);
const CHECKPOINT: Ty = Ty::Container(&[Ty::U64, ROOT]);
const SYNC_COMMITTEE: Ty = Ty::Container(&[Ty::Vector(&PUBKEY, SYNC_COMMITTEE_SIZE), PUBKEY]);
const HISTORICAL_SUMMARY: Ty = Ty::Container(&[ROOT, ROOT]);
const PENDING_DEPOSIT: Ty = Ty::Container(&[PUBKEY, ROOT, Ty::U64, Ty::Bytes(96), Ty::U64]);
const PENDING_PARTIAL_WITHDRAWAL: Ty = Ty::Container(&[Ty::U64, Ty::U64, Ty::U64]);
const PENDING_CONSOLIDATION: Ty = Ty::Container(&[Ty::U64, Ty::U64]);

/// The Deneb `ExecutionPayloadHeader`, unchanged through Fulu.
const EXECUTION_PAYLOAD_HEADER: Ty = Ty::Container(&[
    ROOT,             // parent_hash
    Ty::Bytes(20),    // fee_recipient
    ROOT,             // state_root
    ROOT,             // receipts_root
    Ty::Bytes(256),   // logs_bloom
    ROOT,             // prev_randao
    Ty::U64,          // block_number
    Ty::U64,          // gas_limit
    Ty::U64,          // gas_used
    Ty::U64,          // timestamp
    Ty::ByteList(32), // extra_data
    Ty::U256,         // base_fee_per_gas
    ROOT,             // block_hash
    ROOT,             // transactions_root
    ROOT,             // withdrawals_root
    Ty::U64,          // blob_gas_used
    Ty::U64,          // excess_blob_gas
]);

/// A `Validator` record.
pub(crate) const VALIDATOR: Ty = Ty::Container(&[
    PUBKEY,   // pubkey
    ROOT,     // withdrawal_credentials
    Ty::U64,  // effective_balance
    Ty::Bool, // slashed
    Ty::U64,  // activation_eligibility_epoch
    Ty::U64,  // activation_epoch
    Ty::U64,  // exit_epoch
    Ty::U64,  // withdrawable_epoch
]);

/// Serialized length of a [`VALIDATOR`].
pub(crate) const VALIDATOR_LEN: usize = 121;
/// Where a validator's withdrawal credentials start.
pub(crate) const VALIDATOR_CREDENTIALS: usize = 48;
/// Where a validator's exit epoch starts.
pub(crate) const VALIDATOR_EXIT_EPOCH: usize = 105;
/// Where a validator's withdrawable epoch starts.
pub(crate) const VALIDATOR_WITHDRAWABLE_EPOCH: usize = 113;

/// Serialized length of a balance.
pub(crate) const BALANCE_LEN: usize = 8;

const SLOT_FIELD: usize = 2;
const FORK_FIELD: usize = 3;
pub(crate) const VALIDATORS_FIELD: usize = 11;
pub(crate) const BALANCES_FIELD: usize = 12;

/// The Fulu `BeaconState`.
const STATE: &[Ty] = &[
    Ty::U64,                                                               // genesis_time
    ROOT,                                         // genesis_validators_root
    Ty::U64,                                      // slot
    FORK,                                         // fork
    BEACON_BLOCK_HEADER,                          // latest_block_header
    Ty::Vector(&ROOT, SLOTS_PER_HISTORICAL_ROOT), // block_roots
    Ty::Vector(&ROOT, SLOTS_PER_HISTORICAL_ROOT), // state_roots
    Ty::List(&ROOT, HISTORICAL_ROOTS_LIMIT),      // historical_roots
    ETH1_DATA,                                    // eth1_data
    Ty::List(&ETH1_DATA, EPOCHS_PER_ETH1_VOTING_PERIOD * SLOTS_PER_EPOCH), // eth1_data_votes
    Ty::U64,                                      // eth1_deposit_index
    Ty::List(&VALIDATOR, VALIDATOR_REGISTRY_LIMIT), // validators
    Ty::List(&Ty::U64, VALIDATOR_REGISTRY_LIMIT), // balances
    Ty::Vector(&ROOT, EPOCHS_PER_HISTORICAL_VECTOR), // randao_mixes
    Ty::Vector(&Ty::U64, EPOCHS_PER_SLASHINGS_VECTOR), // slashings
    Ty::List(&Ty::U8, VALIDATOR_REGISTRY_LIMIT),  // previous_epoch_participation
    Ty::List(&Ty::U8, VALIDATOR_REGISTRY_LIMIT),  // current_epoch_participation
    Ty::Bitvector(4),                             // justification_bits
    CHECKPOINT,                                   // previous_justified_checkpoint
    CHECKPOINT,                                   // current_justified_checkpoint
    CHECKPOINT,                                   // finalized_checkpoint
    Ty::List(&Ty::U64, VALIDATOR_REGISTRY_LIMIT), // inactivity_scores
    SYNC_COMMITTEE,                               // current_sync_committee
    SYNC_COMMITTEE,                               // next_sync_committee
    EXECUTION_PAYLOAD_HEADER,                     // latest_execution_payload_header
    Ty::U64,                                      // next_withdrawal_index
    Ty::U64,                                      // next_withdrawal_validator_index
    Ty::List(&HISTORICAL_SUMMARY, HISTORICAL_ROOTS_LIMIT), // historical_summaries
    Ty::U64,                                      // deposit_requests_start_index
    Ty::U64,                                      // deposit_balance_to_consume
    Ty::U64,                                      // exit_balance_to_consume
    Ty::U64,                                      // earliest_exit_epoch
    Ty::U64,                                      // consolidation_balance_to_consume
    Ty::U64,                                      // earliest_consolidation_epoch
    Ty::List(&PENDING_DEPOSIT, PENDING_DEPOSITS_LIMIT), // pending_deposits
    Ty::List(
        &PENDING_PARTIAL_WITHDRAWAL,
        PENDING_PARTIAL_WITHDRAWALS_LIMIT,
    ), // pending_partial_withdrawals
    Ty::List(&PENDING_CONSOLIDATION, PENDING_CONSOLIDATIONS_LIMIT), // pending_consolidations
    Ty::Vector(&Ty::U64, (MIN_SEED_LOOKAHEAD + 1) * SLOTS_PER_EPOCH), // proposer_lookahead
];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BeaconStateError {
    #[error("the beacon state does not decode: {0}")]
    Ssz(#[from] SszError),
    #[error(
        "the beacon state's fork version is {0:02x?}; only Gnosis Fulu ({FULU_FORK_VERSION:02x?}) is supported"
    )]
    ForkVersion([u8; 4]),
    #[error("the beacon state has {validators} validators and {balances} balances")]
    RegistryMismatch { validators: usize, balances: usize },
}

/// A decoded beacon state: its slot, its registry and the roots of its fields.
#[derive(Debug)]
pub(crate) struct BeaconState<'a> {
    pub(crate) slot: u64,
    /// `hash_tree_root` of every field, in order. The entries at
    /// [`VALIDATORS_FIELD`] and [`BALANCES_FIELD`] are left zero: the caller
    /// keeps those two lists as trees.
    pub(crate) field_roots: Vec<Node>,
    /// The serialized validators, [`VALIDATOR_LEN`] bytes each.
    pub(crate) validators: &'a [u8],
    /// The serialized balances, [`BALANCE_LEN`] bytes each.
    pub(crate) balances: &'a [u8],
}

impl<'a> BeaconState<'a> {
    pub(crate) fn decode(bytes: &'a [u8]) -> Result<Self, BeaconStateError> {
        let fields = ssz::container_fields(STATE, bytes)?;

        // `fork` is previous version, current version, epoch.
        let version: [u8; 4] = fields[FORK_FIELD][4..8].try_into().expect("four bytes");
        if version != FULU_FORK_VERSION {
            return Err(BeaconStateError::ForkVersion(version));
        }

        let validators = fields[VALIDATORS_FIELD];
        let balances = fields[BALANCES_FIELD];
        let validator_count = ssz::elements("validators", &VALIDATOR, validators)?.len();
        let balance_count = ssz::elements("balances", &Ty::U64, balances)?.len();
        if validator_count != balance_count {
            return Err(BeaconStateError::RegistryMismatch {
                validators: validator_count,
                balances: balance_count,
            });
        }

        let field_roots = STATE
            .iter()
            .zip(&fields)
            .enumerate()
            .map(|(index, (ty, part))| match index {
                VALIDATORS_FIELD | BALANCES_FIELD => Ok([0u8; 32]),
                _ => ssz::hash_tree_root(ty, part),
            })
            .collect::<Result<_, _>>()?;

        Ok(Self {
            slot: u64::from_le_bytes(fields[SLOT_FIELD].try_into().expect("eight bytes")),
            field_roots,
            validators,
            balances,
        })
    }
}

/// The state's `hash_tree_root` from the roots of its fields.
pub(crate) fn state_root(field_roots: &[Node]) -> Node {
    ssz::merkleize(field_roots.to_vec(), STATE.len() as u64)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    //! A beacon state small enough to build by hand.

    use super::{
        BALANCES_FIELD, FORK_FIELD, FULU_FORK_VERSION, SLOT_FIELD, STATE, Ty, VALIDATOR_LEN,
        VALIDATORS_FIELD,
    };

    /// A validator of the test state.
    #[derive(Debug, Clone)]
    pub struct TestValidator {
        pub pubkey: [u8; 48],
        pub withdrawal_credentials: [u8; 32],
        pub balance: u64,
        pub exit_epoch: u64,
        pub withdrawable_epoch: u64,
    }

    impl TestValidator {
        /// A validator that has not exited, paid to `credentials`.
        pub fn new(seed: u8, credentials: [u8; 32], balance: u64) -> Self {
            Self {
                pubkey: [seed; 48],
                withdrawal_credentials: credentials,
                balance,
                exit_epoch: u64::MAX,
                withdrawable_epoch: u64::MAX,
            }
        }

        /// The serialized validator.
        pub fn encode(&self) -> Vec<u8> {
            let mut bytes = Vec::with_capacity(VALIDATOR_LEN);
            bytes.extend(self.pubkey);
            bytes.extend(self.withdrawal_credentials);
            bytes.extend(32_000_000_000u64.to_le_bytes()); // effective_balance
            bytes.push(0); // slashed
            bytes.extend(0u64.to_le_bytes()); // activation_eligibility_epoch
            bytes.extend(0u64.to_le_bytes()); // activation_epoch
            bytes.extend(self.exit_epoch.to_le_bytes());
            bytes.extend(self.withdrawable_epoch.to_le_bytes());
            bytes
        }
    }

    /// A serialized container of `fields`, each field's encoding given.
    fn encode_container(fields: &[Ty], contents: Vec<Vec<u8>>) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut variable = Vec::new();
        for (ty, content) in fields.iter().zip(contents) {
            if ty.fixed_len().is_some() {
                bytes.extend(content);
            } else {
                variable.push((bytes.len(), content));
                bytes.extend([0u8; 4]);
            }
        }
        for (position, content) in variable {
            let offset = u32::try_from(bytes.len()).unwrap();
            bytes[position..position + 4].copy_from_slice(&offset.to_le_bytes());
            bytes.extend(content);
        }
        bytes
    }

    /// A value of `ty`: every fixed part filled with `byte`, every list empty.
    fn filled(ty: &Ty, byte: u8) -> Vec<u8> {
        match (ty, ty.fixed_len()) {
            (_, Some(len)) => vec![byte; len],
            (Ty::Container(fields), None) => encode_container(
                fields,
                fields.iter().map(|field| filled(field, byte)).collect(),
            ),
            (_, None) => Vec::new(),
        }
    }

    /// A serialized Fulu state at `slot` whose registry is the serialized
    /// `validators` and `balances`. Every other list is empty and every other
    /// fixed part is filled with a byte that depends on its field's position,
    /// so that a misplaced field changes the root.
    pub(crate) fn encode_raw_state(slot: u64, validators: Vec<u8>, balances: Vec<u8>) -> Vec<u8> {
        let mut registry = [Some(validators), Some(balances)].into_iter();
        let contents = STATE
            .iter()
            .enumerate()
            .map(|(index, ty)| match index {
                SLOT_FIELD => slot.to_le_bytes().to_vec(),
                FORK_FIELD => {
                    let mut fork = vec![0x05, 0, 0, 0x64];
                    fork.extend(FULU_FORK_VERSION);
                    fork.extend(7u64.to_le_bytes());
                    fork
                }
                VALIDATORS_FIELD | BALANCES_FIELD => registry.next().flatten().unwrap(),
                _ => filled(ty, index as u8),
            })
            .collect();
        encode_container(STATE, contents)
    }

    /// A serialized Fulu state at `slot` holding `validators`.
    pub fn encode_state(slot: u64, validators: &[TestValidator]) -> Vec<u8> {
        encode_raw_state(
            slot,
            validators.iter().flat_map(TestValidator::encode).collect(),
            validators
                .iter()
                .flat_map(|validator| validator.balance.to_le_bytes())
                .collect(),
        )
    }

    /// The root of a serialized state, through the generic merkleization only.
    #[cfg(test)]
    pub(crate) fn generic_state_root(bytes: &[u8]) -> crate::ssz::Node {
        crate::ssz::hash_tree_root(&Ty::Container(STATE), bytes).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::{testing::*, *};

    #[test]
    fn fixed_lengths_match_the_consensus_layout() {
        assert_eq!(VALIDATOR.fixed_len(), Some(VALIDATOR_LEN));
        assert_eq!(PENDING_DEPOSIT.fixed_len(), Some(192));
        assert_eq!(SYNC_COMMITTEE.fixed_len(), Some(48 * 513));
        assert_eq!(EXECUTION_PAYLOAD_HEADER.fixed_len(), None);
        assert_eq!(STATE.len(), 38);
    }

    #[test]
    fn decode_refuses_another_fork_version() {
        let mut bytes = encode_state(100, &[]);
        // `fork.current_version` follows genesis_time, genesis_validators_root,
        // slot and `fork.previous_version`.
        bytes[52] = 0x05;
        assert_eq!(
            BeaconState::decode(&bytes).unwrap_err(),
            BeaconStateError::ForkVersion([0x05, 0, 0, 0x64])
        );
    }

    #[test]
    fn decode_refuses_a_registry_whose_lists_differ_in_length() {
        let validators = [
            TestValidator::new(1, [1; 32], 5),
            TestValidator::new(2, [1; 32], 6),
        ];
        let bytes = encode_raw_state(
            100,
            validators.iter().flat_map(TestValidator::encode).collect(),
            5u64.to_le_bytes().to_vec(),
        );
        assert_eq!(
            BeaconState::decode(&bytes).unwrap_err(),
            BeaconStateError::RegistryMismatch {
                validators: 2,
                balances: 1
            }
        );
    }
}
