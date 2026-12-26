//! The fork's parameters and the block rules that follow from them alone:
//! which block is the first of the EEZ era, its timestamp, and `prevRandao`.

use alloy_genesis::Genesis;
use alloy_primitives::{Address, B256, keccak256};
use serde::{Deserialize, Serialize};

/// The key of the fork's parameters in the genesis `config` object.
pub const CONFIG_KEY: &str = "gnosisFork";

/// The second of a minute that starts both a Gnosis Beacon Chain slot and an
/// Ethereum slot.
const FORK_SECOND: u64 = 35;

/// The fork's parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GnosisForkConfig {
    /// `FORK_TIMESTAMP`: the timestamp of the first EEZ-era block.
    pub fork_timestamp: u64,
    /// `EXITS_PER_BLOCK`: the validators each EEZ-era block exits.
    pub exits_per_block: u64,
    /// `BLS_CLAIM_CONTRACT_ADDRESS`: where validators with BLS withdrawal
    /// credentials are paid.
    pub bls_claim_contract: Address,
    /// The deposit contract, whose `executeSystemWithdrawals` pays the exits.
    pub deposit_contract: Address,
    /// `RANDAO_DOMAIN`: the tag hashed into every EEZ-era `prevRandao`.
    pub randao_domain: B256,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("`{CONFIG_KEY}` does not parse: {0}")]
    Malformed(String),
    #[error(
        "forkTimestamp {0} is second {second} of its minute; the fork must start at second {FORK_SECOND}",
        second = .0 % 60
    )]
    ForkSecond(u64),
    #[error("exitsPerBlock is zero")]
    NoExitsPerBlock,
    #[error("the fork block's timestamp {fork_block} is not before forkTimestamp {fork}")]
    ForkBlockTooLate { fork_block: u64, fork: u64 },
    #[error("the fork block's number {0} leaves no number for its child")]
    ForkBlockNumber(u64),
}

impl GnosisForkConfig {
    /// Checks the parameters against the rules that bind them.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.fork_timestamp % 60 != FORK_SECOND {
            return Err(ConfigError::ForkSecond(self.fork_timestamp));
        }
        if self.exits_per_block == 0 {
            return Err(ConfigError::NoExitsPerBlock);
        }
        Ok(())
    }

    /// Whether the last Gnosis Beacon Chain slot is the third of its epoch,
    /// as the fork timestamp should make it: epoch processing has then just
    /// run.
    pub const fn follows_epoch_processing(&self) -> bool {
        self.fork_timestamp % 240 == 155
    }
}

/// The fork as one chain runs it: the parameters and the fork block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GnosisFork {
    config: GnosisForkConfig,
    /// The number of the first EEZ-era block, the fork block's child.
    first_block: u64,
}

impl GnosisFork {
    /// The fork of a chain whose fork block has `fork_block_number` and
    /// `fork_block_timestamp`.
    pub fn new(
        config: GnosisForkConfig,
        fork_block_number: u64,
        fork_block_timestamp: u64,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        if fork_block_timestamp >= config.fork_timestamp {
            return Err(ConfigError::ForkBlockTooLate {
                fork_block: fork_block_timestamp,
                fork: config.fork_timestamp,
            });
        }
        let first_block = fork_block_number
            .checked_add(1)
            .ok_or(ConfigError::ForkBlockNumber(fork_block_number))?;
        Ok(Self {
            config,
            first_block,
        })
    }

    /// The fork a genesis configures, if it configures one. The genesis block
    /// is the fork block: the chain's first block is the first of the EEZ era.
    pub fn from_genesis(genesis: &Genesis) -> Result<Option<Self>, ConfigError> {
        let Some(value) = genesis.config.extra_fields.get(CONFIG_KEY) else {
            return Ok(None);
        };
        let config = serde_json::from_value(value.clone())
            .map_err(|error| ConfigError::Malformed(error.to_string()))?;
        Self::new(
            config,
            genesis.number.unwrap_or_default(),
            genesis.timestamp,
        )
        .map(Some)
    }

    pub const fn config(&self) -> &GnosisForkConfig {
        &self.config
    }

    /// The number of the first EEZ-era block.
    pub const fn first_block(&self) -> u64 {
        self.first_block
    }

    /// How many EEZ-era blocks precede block `number`; `None` for a block of
    /// the Gnosis era.
    pub const fn era_index(&self, number: u64) -> Option<u64> {
        number.checked_sub(self.first_block)
    }

    /// The timestamp from which blocks `block_time` seconds apart, one per
    /// number from the fork block on, put the first EEZ-era block at
    /// `FORK_TIMESTAMP`. It stands in for the fork block's own timestamp
    /// wherever a timestamp is turned into a block number.
    pub const fn grid_origin(&self, block_time: u64) -> u64 {
        self.config.fork_timestamp.saturating_sub(block_time)
    }

    /// `prevRandao` of the EEZ-era block after a block whose `prevRandao` is
    /// `parent`, `l1_randao` being the Ethereum RANDAO the block reads:
    /// `keccak256(RANDAO_DOMAIN ‖ l1_randao ‖ parent)`.
    pub fn prev_randao(&self, l1_randao: B256, parent: B256) -> B256 {
        let mut preimage = [0u8; 96];
        preimage[..32].copy_from_slice(self.config.randao_domain.as_slice());
        preimage[32..64].copy_from_slice(l1_randao.as_slice());
        preimage[64..].copy_from_slice(parent.as_slice());
        keccak256(preimage)
    }
}

/// The timestamp of the block after block `parent_number` at
/// `parent_timestamp`, on a chain whose blocks are `block_time` seconds
/// apart. The first EEZ-era block is at `FORK_TIMESTAMP` whatever the fork
/// block's timestamp; every other block follows its parent's.
pub fn child_timestamp(
    fork: Option<&GnosisFork>,
    parent_number: u64,
    parent_timestamp: u64,
    block_time: u64,
) -> u64 {
    match fork {
        Some(fork) if parent_number.checked_add(1) == Some(fork.first_block) => {
            fork.config.fork_timestamp
        }
        _ => parent_timestamp.saturating_add(block_time),
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use alloy_primitives::address;

    /// A timestamp at second 35 of a minute, and at second 155 of a
    /// four-minute period.
    pub(crate) const FORK_TIMESTAMP: u64 = 1_800_000_155;

    pub(crate) fn config() -> GnosisForkConfig {
        GnosisForkConfig {
            fork_timestamp: FORK_TIMESTAMP,
            exits_per_block: 16,
            bls_claim_contract: address!("0x00000000000000000000000000000000000c1a13"),
            deposit_contract: address!("0x0b98057ea310f4d31f2a452b414647007d1645d9"),
            randao_domain: B256::repeat_byte(0xd0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{testing::*, *};
    use alloy_primitives::b256;

    fn genesis(config: serde_json::Value, timestamp: u64) -> Genesis {
        let mut genesis = Genesis {
            timestamp,
            ..Default::default()
        };
        genesis
            .config
            .extra_fields
            .insert(CONFIG_KEY.into(), config);
        genesis
    }

    #[test]
    fn a_genesis_without_the_key_configures_no_fork() {
        assert_eq!(GnosisFork::from_genesis(&Genesis::default()), Ok(None));
    }

    #[test]
    fn a_genesis_configures_the_fork_with_itself_as_the_fork_block() {
        let json = serde_json::json!({
            "forkTimestamp": FORK_TIMESTAMP,
            "exitsPerBlock": 16,
            "blsClaimContract": "0x00000000000000000000000000000000000c1a13",
            "depositContract": "0x0b98057ea310f4d31f2a452b414647007d1645d9",
            "randaoDomain": "0xd0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0",
        });
        let fork = GnosisFork::from_genesis(&genesis(json, FORK_TIMESTAMP - 5))
            .unwrap()
            .unwrap();
        assert_eq!(*fork.config(), config());
        assert_eq!(fork.first_block(), 1);
        assert_eq!(fork.era_index(0), None);
        assert_eq!(fork.era_index(1), Some(0));
        assert_eq!(fork.era_index(8), Some(7));
    }

    #[test]
    fn a_fork_timestamp_off_second_35_is_refused() {
        for (timestamp, ok) in [
            (FORK_TIMESTAMP, true),
            (FORK_TIMESTAMP + 60, true),
            (FORK_TIMESTAMP + 12, false),
            (FORK_TIMESTAMP - 35, false),
            (FORK_TIMESTAMP + 5, false),
        ] {
            let config = GnosisForkConfig {
                fork_timestamp: timestamp,
                ..config()
            };
            assert_eq!(config.validate().is_ok(), ok, "{timestamp}");
        }
        assert!(config().follows_epoch_processing());
        let off_epoch = GnosisForkConfig {
            fork_timestamp: FORK_TIMESTAMP + 60,
            ..config()
        };
        assert!(!off_epoch.follows_epoch_processing());
    }

    #[test]
    fn a_malformed_or_inconsistent_configuration_is_refused() {
        let valid = serde_json::to_value(config()).unwrap();

        let mut unknown = valid.clone();
        unknown["forkBlock"] = 7.into();
        assert!(matches!(
            GnosisFork::from_genesis(&genesis(unknown, 0)),
            Err(ConfigError::Malformed(_))
        ));

        let mut no_exits = valid.clone();
        no_exits["exitsPerBlock"] = 0.into();
        assert_eq!(
            GnosisFork::from_genesis(&genesis(no_exits, 0)),
            Err(ConfigError::NoExitsPerBlock)
        );

        // The fork block must be a block of the Gnosis era.
        assert_eq!(
            GnosisFork::from_genesis(&genesis(valid, FORK_TIMESTAMP)),
            Err(ConfigError::ForkBlockTooLate {
                fork_block: FORK_TIMESTAMP,
                fork: FORK_TIMESTAMP
            })
        );
    }

    #[test]
    fn the_first_eez_block_is_at_the_fork_timestamp_and_the_rest_follow_their_parent() {
        // The fork block is block 100, five seconds before the fork.
        let fork = GnosisFork::new(config(), 100, FORK_TIMESTAMP - 5).unwrap();
        let child = |number, timestamp| child_timestamp(Some(&fork), number, timestamp, 2);

        assert_eq!(child(100, FORK_TIMESTAMP - 5), FORK_TIMESTAMP);
        // Whatever the fork block's timestamp: missed Gnosis slots make it older.
        assert_eq!(child(100, FORK_TIMESTAMP - 40), FORK_TIMESTAMP);
        assert_eq!(child(101, FORK_TIMESTAMP), FORK_TIMESTAMP + 2);
        assert_eq!(child(107, FORK_TIMESTAMP + 12), FORK_TIMESTAMP + 14);

        // Without a fork, and before it, a block follows its parent.
        assert_eq!(child_timestamp(None, 100, 1_000, 2), 1_002);
        assert_eq!(child(99, FORK_TIMESTAMP - 10), FORK_TIMESTAMP - 8);
    }

    #[test]
    fn the_grid_origin_numbers_eez_blocks_from_the_fork_block() {
        let fork = GnosisFork::new(config(), 0, FORK_TIMESTAMP - 5).unwrap();
        let origin = fork.grid_origin(2);
        // Block `n` of a chain forked at genesis is at `origin + 2n`.
        assert_eq!((FORK_TIMESTAMP - origin) / 2, 1);
        assert_eq!((FORK_TIMESTAMP + 12 - origin) / 2, 7);
    }

    #[test]
    fn prev_randao_hashes_the_domain_the_l1_value_and_the_parent() {
        let fork = GnosisFork::new(config(), 0, 0).unwrap();
        let l1 = B256::repeat_byte(0x11);
        let parent = B256::repeat_byte(0x22);

        // keccak256(0xd0 × 32 ‖ 0x11 × 32 ‖ 0x22 × 32), from an independent
        // Keccak-256 implementation.
        assert_eq!(
            fork.prev_randao(l1, parent),
            b256!("0x999bc4b99fd83d6f365075c21fd5ca0cb1a56e02ec3049dd674196735d94977f")
        );
        assert_ne!(fork.prev_randao(parent, l1), fork.prev_randao(l1, parent));
        let other_domain = GnosisForkConfig {
            randao_domain: B256::repeat_byte(0xd1),
            ..config()
        };
        let other = GnosisFork::new(other_domain, 0, 0).unwrap();
        assert_ne!(other.prev_randao(l1, parent), fork.prev_randao(l1, parent));
    }
}
