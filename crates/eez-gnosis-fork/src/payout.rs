//! The system calls that pay a block's exits.
//!
//! The deposit contract credits each payee through
//! `executeSystemWithdrawals`, as it does for a beacon chain withdrawal. A
//! validator with BLS withdrawal credentials has no address: the claim
//! contract is credited in its place and is told, in a second call, which
//! validator the amount belongs to.

use crate::wind_down::{Exit, Payee};
use alloy_primitives::{Address, Bytes, U256};
use alloy_sol_types::{SolCall, sol};

sol! {
    /// The deposit contract's entry for withdrawals, as the Gnosis execution
    /// clients call it.
    function executeSystemWithdrawals(
        uint256 maxFailedWithdrawalsToProcess,
        uint64[] calldata _amounts,
        address[] calldata _addresses
    );
}

/// The deposit contract ignores this argument. Gnosis execution clients pass
/// this value.
const MAX_FAILED_WITHDRAWALS_TO_PROCESS: u64 = 4;

/// Beacon chain Gwei that pay out one Gwei of GNO.
const BEACON_GWEI_PER_GNO_GWEI: u64 = 32;

const WEI_PER_GWEI: u64 = 1_000_000_000;

/// The GNO, in its base unit, that the deposit contract credits for a beacon
/// chain balance of `amount` Gwei.
pub fn gno_base_units(amount: u64) -> U256 {
    U256::from(amount) * U256::from(WEI_PER_GWEI) / U256::from(BEACON_GWEI_PER_GNO_GWEI)
}

/// The system calls of one block's exits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Payout {
    /// Call data for the deposit contract: every exit's amount, credited to
    /// its address or to the claim contract.
    pub deposit_contract: Bytes,
    /// Call data for the claim contract: one record per exit with BLS
    /// withdrawal credentials. `None` when the block has no such exit.
    pub claim_contract: Option<Bytes>,
}

impl Payout {
    /// The calls that pay `exits`, `claim_contract` standing in for
    /// validators with BLS withdrawal credentials. `None` without exits.
    pub fn of(exits: &[Exit], claim_contract: Address) -> Option<Self> {
        if exits.is_empty() {
            return None;
        }
        let deposit_contract = executeSystemWithdrawalsCall {
            maxFailedWithdrawalsToProcess: U256::from(MAX_FAILED_WITHDRAWALS_TO_PROCESS),
            _amounts: exits.iter().map(|exit| exit.amount).collect(),
            _addresses: exits
                .iter()
                .map(|exit| match exit.payee() {
                    Payee::Address(address) => address,
                    Payee::BlsKey => claim_contract,
                })
                .collect(),
        }
        .abi_encode()
        .into();

        // The claim contract's system entry: 96-byte records of validator
        // index, withdrawal credentials and amount, each a 32-byte word.
        let records: Vec<u8> = exits
            .iter()
            .filter(|exit| exit.payee() == Payee::BlsKey)
            .flat_map(|exit| {
                let mut record = [0u8; 96];
                record[..32].copy_from_slice(&U256::from(exit.validator_index).to_be_bytes::<32>());
                record[32..64].copy_from_slice(exit.withdrawal_credentials.as_slice());
                record[64..].copy_from_slice(&gno_base_units(exit.amount).to_be_bytes::<32>());
                record
            })
            .collect();

        Some(Self {
            deposit_contract,
            claim_contract: (!records.is_empty()).then(|| records.into()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::{B256, address, hex};

    const CLAIM: Address = address!("0x00000000000000000000000000000000000c1a13");

    fn to_address(validator_index: u64, address: Address, amount: u64) -> Exit {
        let mut credentials = [0u8; 32];
        credentials[0] = 1;
        credentials[12..].copy_from_slice(address.as_slice());
        Exit {
            validator_index,
            withdrawal_credentials: B256::from(credentials),
            amount,
        }
    }

    fn to_bls_key(validator_index: u64, amount: u64) -> Exit {
        let mut credentials = [0xab; 32];
        credentials[0] = 0;
        Exit {
            validator_index,
            withdrawal_credentials: B256::from(credentials),
            amount,
        }
    }

    #[test]
    fn a_whole_gno_is_32_beacon_units() {
        assert_eq!(
            gno_base_units(32_000_000_000),
            U256::from(10u64).pow(U256::from(18))
        );
        // The deposit contract's own arithmetic: `amount * 1 gwei / 32`.
        assert_eq!(gno_base_units(33), U256::from(1_031_250_000u64));
        assert_eq!(
            gno_base_units(u64::MAX),
            U256::from(u64::MAX) * U256::from(31_250_000u64)
        );
    }

    #[test]
    fn no_exits_make_no_calls() {
        assert_eq!(Payout::of(&[], CLAIM), None);
    }

    #[test]
    fn the_deposit_contract_call_is_the_withdrawal_call_gnosis_clients_make() {
        let alice = address!("0x00000000000000000000000000000000000a11ce");
        let payout = Payout::of(&[to_address(7, alice, 5), to_bls_key(9, 6)], CLAIM).unwrap();

        // `executeSystemWithdrawals(uint256,uint64[],address[])`, selector
        // from the Gnosis withdrawals specification.
        let word = |value: u64| U256::from(value).to_be_bytes::<32>();
        let mut expected = hex!("79d0c0bc").to_vec();
        expected.extend(word(4)); // maxFailedWithdrawalsToProcess
        expected.extend(word(0x60)); // offset of the amounts
        expected.extend(word(0xc0)); // offset of the addresses
        expected.extend(word(2));
        expected.extend(word(5));
        expected.extend(word(6));
        expected.extend(word(2));
        expected.extend(alice.into_word());
        expected.extend(CLAIM.into_word());
        assert_eq!(payout.deposit_contract, Bytes::from(expected));
    }

    #[test]
    fn the_claim_contract_is_told_of_bls_exits_only() {
        let alice = address!("0x00000000000000000000000000000000000a11ce");
        let first = to_bls_key(9, 32_000_000_000);
        let second = to_bls_key(0x0102, 64);

        let payout = Payout::of(&[first, to_address(7, alice, 5), second], CLAIM).unwrap();
        let mut expected = Vec::new();
        for exit in [first, second] {
            expected.extend(U256::from(exit.validator_index).to_be_bytes::<32>());
            expected.extend(exit.withdrawal_credentials);
            expected.extend(gno_base_units(exit.amount).to_be_bytes::<32>());
        }
        assert_eq!(payout.claim_contract, Some(Bytes::from(expected)));

        let without = Payout::of(&[to_address(7, alice, 5)], CLAIM).unwrap();
        assert_eq!(without.claim_contract, None);
    }
}
