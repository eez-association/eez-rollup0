//! What block execution needs of the fork: for each block, the beacon state
//! root it starts with and the exits it pays.

use crate::{
    fork::GnosisFork,
    payout::Payout,
    wind_down::{WindDown, WindDownError},
};
use alloy_primitives::B256;

/// A chain's fork with the wind-down of its frozen beacon state.
#[derive(Debug, Clone)]
pub struct Transition {
    fork: GnosisFork,
    wind_down: WindDown,
}

impl Transition {
    /// The transition of `fork` from the serialized beacon state
    /// `frozen_state`, the post-state of the beacon block that carries the
    /// fork block.
    pub fn new(fork: GnosisFork, frozen_state: &[u8]) -> Result<Self, WindDownError> {
        let wind_down = WindDown::new(frozen_state, fork.config().exits_per_block)?;
        Ok(Self { fork, wind_down })
    }

    pub const fn fork(&self) -> &GnosisFork {
        &self.fork
    }

    pub const fn wind_down(&self) -> &WindDown {
        &self.wind_down
    }

    /// The beacon state root block `number` starts with: the frozen state
    /// with the exits of every earlier EEZ-era block applied. `None` for a
    /// block of the Gnosis era.
    pub fn beacon_state_root(&self, number: u64) -> Option<B256> {
        self.fork
            .era_index(number)
            .map(|index| self.wind_down.state_root_after(index))
    }

    /// The system calls that pay the exits block `number` makes. `None` for a
    /// block that makes none: one of the Gnosis era, or one after the
    /// registry is exhausted.
    pub fn payout(&self, number: u64) -> Option<Payout> {
        let index = self.fork.era_index(number)?;
        Payout::of(
            self.wind_down.exits(index),
            self.fork.config().bls_claim_contract,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        beacon_state::testing::{TestValidator, encode_state},
        fork::{
            GnosisForkConfig,
            testing::{FORK_TIMESTAMP, config},
        },
    };

    #[test]
    fn blocks_are_counted_from_the_fork_blocks_child() {
        let mut to_address = [0x11; 32];
        to_address[0] = 1;
        let validators: Vec<_> = (1..=3)
            .map(|seed| TestValidator::new(seed, to_address, u64::from(seed)))
            .collect();
        let state = encode_state(16 * 500, &validators);
        // The fork block is block 40; each block exits one validator.
        let config = GnosisForkConfig {
            exits_per_block: 1,
            ..config()
        };
        let fork = GnosisFork::new(config, 40, FORK_TIMESTAMP - 5).unwrap();
        let transition = Transition::new(fork, &state).unwrap();
        let wind_down = transition.wind_down();

        assert_eq!(transition.beacon_state_root(40), None);
        assert_eq!(transition.payout(40), None);

        assert_eq!(
            transition.beacon_state_root(41),
            Some(wind_down.state_root_after(0))
        );
        assert_eq!(
            transition.beacon_state_root(42),
            Some(wind_down.state_root_after(1))
        );
        assert_eq!(
            transition.beacon_state_root(44),
            Some(wind_down.state_root_after(3))
        );
        assert_eq!(
            transition.beacon_state_root(45),
            Some(wind_down.state_root_after(3))
        );

        for (number, index) in [(41, 0), (42, 1), (43, 2)] {
            assert_eq!(
                transition.payout(number),
                Payout::of(wind_down.exits(index), config.bls_claim_contract),
                "block {number}"
            );
            assert!(transition.payout(number).is_some());
        }
        assert_eq!(transition.payout(44), None);
    }
}
