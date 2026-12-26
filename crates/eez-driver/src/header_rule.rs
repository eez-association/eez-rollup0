//! The header fields of an L2 block that its builder does not choose.
//!
//! Every block builder and the Deriver take a block's attributes from
//! [`next_block_attributes`]. The caller gives the timestamp. The builder
//! chooses the transactions, the beneficiary and the extra data, and the DA
//! payload carries all three; the fields execution yields from them (state,
//! receipts and transactions roots, bloom, gas used, requests hash) and the
//! ones reth derives from the parent and the chain spec (base fee, excess blob
//! gas, difficulty, nonce, ommers hash) are enforced by `newPayload`. The rule
//! fixes the rest.
//!
//! The sequencer checks every block a composer hands it with
//! [`check_next_header`]; `newPayload` also bounds extra data to 32 bytes.
//!
//! On a chain with a Gnosis fork, `prevRandao` of an EEZ-era block is hashed
//! from its parent's, so the rule reads the [`Parent`].

use core::fmt;

use alloy_consensus::{BlockHeader, Header, proofs::calculate_withdrawals_root};
use alloy_eips::{BlockNumHash, eip4895::Withdrawals};
use alloy_primitives::{Address, B256, Bytes, Sealable};
use eez_gnosis_fork::GnosisFork;
use reth_chainspec::{EthChainSpec, EthereumHardforks};
use reth_evm::NextBlockEnvAttributes;
use reth_primitives_traits::SealedHeader;

/// The version of the rules that decide on our side whether an L2 block is
/// valid: this header rule and the block builders that follow it. Bumped
/// whenever a change makes a block built by one release invalid for another,
/// so that a composer and a sequencer of two such releases refuse to pair
/// instead of refusing every block.
pub const BLOCK_RULES_VERSION: u32 = 1;

/// The extra data this node's builders write. The rule does not fix it: the
/// builder chooses it, and the DA payload carries each block's.
/// Another builder may write its own, up to 32 bytes.
pub const BUILDER_EXTRA_DATA: &[u8] = &[];

/// What the rule reads of the block a block follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Parent {
    pub number: u64,
    pub hash: B256,
    /// Its `mixHash`.
    pub prev_randao: B256,
}

impl Parent {
    /// What the rule reads of `header`.
    pub fn of<H: BlockHeader + Sealable>(header: &SealedHeader<H>) -> Self {
        Self {
            number: header.number(),
            hash: header.hash(),
            prev_randao: header.mix_hash().unwrap_or_default(),
        }
    }

    pub const fn num_hash(&self) -> BlockNumHash {
        BlockNumHash {
            number: self.number,
            hash: self.hash,
        }
    }
}

/// The attributes of the block after `parent` at the caller's `timestamp`
/// whose builder sends its fees to `fee_recipient` and writes
/// [`BUILDER_EXTRA_DATA`]. The beneficiary and the extra data are the
/// builder's choice, which the DA payload carries; the rule fixes the rest.
/// Every block has the genesis block's gas limit. The rule sets no slot
/// number, so an L2 chain spec that schedules Amsterdam is not supported.
///
/// `gnosis` is the chain's Gnosis fork, if it has one: `prevRandao` of an
/// EEZ-era block is then hashed from the value below and its parent's.
pub fn next_block_attributes(
    chain_spec: &(impl EthChainSpec + EthereumHardforks),
    gnosis: Option<&GnosisFork>,
    parent: &Parent,
    timestamp: u64,
    fee_recipient: Address,
) -> NextBlockEnvAttributes {
    // The Ethereum RANDAO the block reads. Nothing reads L1 for it yet.
    let l1_randao = B256::ZERO;
    let in_eez_era = |fork: &&GnosisFork| {
        parent
            .number
            .checked_add(1)
            .is_some_and(|number| fork.era_index(number).is_some())
    };
    NextBlockEnvAttributes {
        timestamp,
        suggested_fee_recipient: fee_recipient,
        prev_randao: gnosis.filter(in_eez_era).map_or(l1_randao, |fork| {
            fork.prev_randao(l1_randao, parent.prev_randao)
        }),
        gas_limit: chain_spec.genesis_header().gas_limit(),
        parent_beacon_block_root: chain_spec
            .is_cancun_active_at_timestamp(timestamp)
            .then_some(B256::ZERO),
        withdrawals: chain_spec
            .is_shanghai_active_at_timestamp(timestamp)
            .then(Withdrawals::default),
        extra_data: Bytes::from_static(BUILDER_EXTRA_DATA),
        slot_number: None,
    }
}

/// A header field the rule fixes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaderField {
    ParentHash,
    Number,
    Timestamp,
    MixHash,
    GasLimit,
    ParentBeaconBlockRoot,
    WithdrawalsRoot,
    SlotNumber,
}

impl HeaderField {
    /// The field's name in a header.
    pub const fn name(self) -> &'static str {
        match self {
            Self::ParentHash => "parent_hash",
            Self::Number => "number",
            Self::Timestamp => "timestamp",
            Self::MixHash => "mix_hash",
            Self::GasLimit => "gas_limit",
            Self::ParentBeaconBlockRoot => "parent_beacon_block_root",
            Self::WithdrawalsRoot => "withdrawals_root",
            Self::SlotNumber => "slot_number",
        }
    }
}

impl fmt::Display for HeaderField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A header field that differs from the rule, with the header's value and
/// the rule's.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{field} is {found}, the rule gives {expected}")]
pub struct HeaderMismatch {
    pub field: HeaderField,
    pub found: String,
    pub expected: String,
}

/// Checks that `header` is the block after `parent` at `timestamp` in every
/// field the rule fixes. Its beneficiary and extra data are its builder's
/// choice.
///
/// # Errors
///
/// The first field that differs, with both values.
pub fn check_next_header(
    chain_spec: &(impl EthChainSpec + EthereumHardforks),
    gnosis: Option<&GnosisFork>,
    parent: &Parent,
    timestamp: u64,
    header: &Header,
) -> Result<(), HeaderMismatch> {
    let rule = next_block_attributes(chain_spec, gnosis, parent, timestamp, header.beneficiary);
    let withdrawals_root = rule
        .withdrawals
        .as_ref()
        .map(|withdrawals| calculate_withdrawals_root(withdrawals));
    same(HeaderField::ParentHash, header.parent_hash, parent.hash)?;
    same(HeaderField::Number, header.number, parent.number + 1)?;
    same(HeaderField::Timestamp, header.timestamp, rule.timestamp)?;
    same(HeaderField::MixHash, header.mix_hash, rule.prev_randao)?;
    same(HeaderField::GasLimit, header.gas_limit, rule.gas_limit)?;
    same(
        HeaderField::ParentBeaconBlockRoot,
        header.parent_beacon_block_root,
        rule.parent_beacon_block_root,
    )?;
    same(
        HeaderField::WithdrawalsRoot,
        header.withdrawals_root,
        withdrawals_root,
    )?;
    same(
        HeaderField::SlotNumber,
        header.slot_number,
        rule.slot_number,
    )
}

fn same<T: PartialEq + fmt::Debug>(
    field: HeaderField,
    found: T,
    expected: T,
) -> Result<(), HeaderMismatch> {
    if found == expected {
        return Ok(());
    }
    Err(HeaderMismatch {
        field,
        found: format!("{found:?}"),
        expected: format!("{expected:?}"),
    })
}

#[cfg(test)]
mod tests {
    use alloy_consensus::constants::EMPTY_WITHDRAWALS;
    use eez_gnosis_fork::GnosisForkConfig;
    use reth_chainspec::{ChainSpec, ChainSpecBuilder, MAINNET};

    use super::*;

    const FEE_RECIPIENT: Address = Address::repeat_byte(0xfe);
    const TIMESTAMP: u64 = 1_700_000_002;
    const GAS_LIMIT: u64 = 45_000_000;

    /// Mainnet's forks through Cancun, on a genesis whose gas limit is
    /// [`GAS_LIMIT`].
    fn all_forks() -> ChainSpec {
        ChainSpecBuilder::mainnet()
            .genesis(MAINNET.genesis().clone().with_gas_limit(GAS_LIMIT))
            .cancun_activated()
            .build()
    }

    fn parent() -> SealedHeader<Header> {
        SealedHeader::seal_slow(Header {
            number: 7,
            timestamp: TIMESTAMP - 2,
            gas_limit: GAS_LIMIT,
            ..Default::default()
        })
    }

    /// The header fields the rule fixes, set by hand from the attributes.
    fn ruled(
        chain_spec: &ChainSpec,
        gnosis: Option<&GnosisFork>,
        parent: &SealedHeader<Header>,
    ) -> Header {
        let rule = next_block_attributes(
            chain_spec,
            gnosis,
            &Parent::of(parent),
            TIMESTAMP,
            FEE_RECIPIENT,
        );
        Header {
            parent_hash: parent.hash(),
            number: parent.number + 1,
            timestamp: rule.timestamp,
            beneficiary: rule.suggested_fee_recipient,
            extra_data: rule.extra_data,
            mix_hash: rule.prev_randao,
            gas_limit: rule.gas_limit,
            parent_beacon_block_root: rule.parent_beacon_block_root,
            withdrawals_root: rule.withdrawals.map(|_| EMPTY_WITHDRAWALS),
            slot_number: rule.slot_number,
            ..Default::default()
        }
    }

    /// Each rule-fixed field changed alone is refused with that field named;
    /// the header it was changed from passes, and so does one with its
    /// builder's own beneficiary and 32 bytes of extra data.
    #[test]
    fn a_header_off_the_rule_in_any_fixed_field_is_refused_naming_it() {
        let chain_spec = all_forks();
        let parent = parent();
        let good = ruled(&chain_spec, None, &parent);
        let check = |header: &Header| {
            check_next_header(&chain_spec, None, &Parent::of(&parent), TIMESTAMP, header)
        };
        assert_eq!(check(&good), Ok(()));
        let chosen = Header {
            beneficiary: Address::repeat_byte(1),
            extra_data: Bytes::from(vec![0xee; 32]),
            ..good.clone()
        };
        assert_eq!(check(&chosen), Ok(()));

        let changes: [(HeaderField, fn(&mut Header)); 8] = [
            (HeaderField::ParentHash, |h| {
                h.parent_hash = B256::repeat_byte(2)
            }),
            (HeaderField::Number, |h| h.number += 1),
            (HeaderField::Timestamp, |h| h.timestamp += 1),
            (HeaderField::MixHash, |h| {
                h.mix_hash = B256::with_last_byte(1)
            }),
            (HeaderField::GasLimit, |h| h.gas_limit -= 1),
            (HeaderField::ParentBeaconBlockRoot, |h| {
                h.parent_beacon_block_root = Some(B256::with_last_byte(1));
            }),
            (HeaderField::WithdrawalsRoot, |h| h.withdrawals_root = None),
            (HeaderField::SlotNumber, |h| h.slot_number = Some(1)),
        ];
        for (field, change) in changes {
            let mut header = good.clone();
            change(&mut header);
            let mismatch = check(&header).expect_err(field.name());
            assert_eq!(mismatch.field, field);
            assert!(
                mismatch.to_string().starts_with(&format!("{field} is ")),
                "{mismatch}"
            );
        }
    }

    /// A fork whose fork block is block `fork_block`.
    fn gnosis_fork(fork_block: u64) -> GnosisFork {
        let config = GnosisForkConfig {
            fork_timestamp: 1_800_000_155,
            exits_per_block: 16,
            bls_claim_contract: Address::repeat_byte(0xc1),
            deposit_contract: Address::repeat_byte(0xd0),
            randao_domain: B256::repeat_byte(0xd0),
        };
        GnosisFork::new(config, fork_block, 1_800_000_150).unwrap()
    }

    /// From the fork block's child on, `prevRandao` is the hash of the
    /// domain, the L1 value and the parent's `prevRandao`; a header carrying
    /// anything else is refused.
    #[test]
    fn eez_era_prev_randao_chains_from_the_parent() {
        let chain_spec = all_forks();
        let fork = gnosis_fork(7);
        let parent = SealedHeader::seal_slow(Header {
            mix_hash: B256::repeat_byte(0x22),
            ..parent().unseal()
        });
        let expected = fork.prev_randao(B256::ZERO, B256::repeat_byte(0x22));

        let good = ruled(&chain_spec, Some(&fork), &parent);
        assert_eq!(good.mix_hash, expected);
        assert_ne!(expected, B256::ZERO);
        let check = |header: &Header| {
            check_next_header(
                &chain_spec,
                Some(&fork),
                &Parent::of(&parent),
                TIMESTAMP,
                header,
            )
        };
        assert_eq!(check(&good), Ok(()));

        // The value of a chain without the fork is refused, and so is the
        // hash from another parent.
        let unchained = Header {
            mix_hash: B256::ZERO,
            ..good.clone()
        };
        assert_eq!(check(&unchained).unwrap_err().field, HeaderField::MixHash);
        let other_parent = Header {
            mix_hash: fork.prev_randao(B256::ZERO, B256::repeat_byte(0x23)),
            ..good
        };
        assert_eq!(
            check(&other_parent).unwrap_err().field,
            HeaderField::MixHash
        );
    }

    /// A block of the Gnosis era keeps the rule of a chain without the fork.
    #[test]
    fn gnosis_era_prev_randao_is_not_chained() {
        let chain_spec = all_forks();
        // The parent is block 7 and the fork block is block 8: the child is
        // the fork block itself.
        let fork = gnosis_fork(8);
        let parent = SealedHeader::seal_slow(Header {
            mix_hash: B256::repeat_byte(0x22),
            ..parent().unseal()
        });
        assert_eq!(
            ruled(&chain_spec, Some(&fork), &parent).mix_hash,
            B256::ZERO
        );
    }
}
