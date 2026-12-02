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

use alloy_consensus::BlockHeader as _;
use alloy_eips::eip4895::Withdrawals;
use alloy_primitives::{Address, B256, Bytes};
use reth_chainspec::{EthChainSpec, EthereumHardforks};
use reth_evm::NextBlockEnvAttributes;

/// The extra data this node's builders write. The rule does not fix it: the
/// builder chooses it, and the DA payload carries each block's.
pub const BUILDER_EXTRA_DATA: &[u8] = &[];

/// The attributes of the block at the caller's `timestamp` whose builder sends
/// its fees to `fee_recipient` and writes [`BUILDER_EXTRA_DATA`], whatever its
/// parent. The beneficiary and the extra data are the builder's choice, which
/// the DA payload carries; the rule fixes the rest. Every block has the
/// genesis block's gas limit. The rule sets no slot number, so an L2 chain
/// spec that schedules Amsterdam is not supported.
pub fn next_block_attributes(
    chain_spec: &(impl EthChainSpec + EthereumHardforks),
    timestamp: u64,
    fee_recipient: Address,
) -> NextBlockEnvAttributes {
    NextBlockEnvAttributes {
        timestamp,
        suggested_fee_recipient: fee_recipient,
        prev_randao: B256::ZERO,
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
