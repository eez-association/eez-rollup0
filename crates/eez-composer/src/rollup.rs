//! Per-rollup state on each side of the composer cut.
//!
//! [`RollupConfig`] is the immutable, env-derived knobs for one rollup
//! (its id and mode flag). [`RollupState`] adds the runtime references the
//! [`Batcher`](crate::Batcher) reads while settling batches: the local L2
//! provider, the L1-confirmed cursor and the optimistic ledger.
//! [`RollupPool`] is what the [`LocalComposer`](crate::LocalComposer) drains:
//! the held pool and the bodies of the txs in flight.
//!
//! Single-rollup-in-`HashMap<RollupId, _>` from day one (S4.2 has one
//! entry; stage-N grows to N entries without restructuring).

use std::sync::{Arc, Mutex};

use alloy_eips::BlockNumberOrTag;
use alloy_primitives::{Address, B256};
use alloy_provider::{Provider, RootProvider};
use alloy_rpc_types_eth::TransactionRequest;
use alloy_sol_types::SolCall;
use eez_l1::{L1CanonicalHead, L1Error, L1Result};
use eez_protocol::abi::{rollupsCall, rollupsReturn};

use crate::held_pool::HeldPool;
use crate::in_flight::InFlightBatches;
use crate::optimistic::OptimisticallyIncluded;

/// Immutable per-rollup configuration. Sourced from env at startup.
#[derive(Debug, Clone)]
pub struct RollupConfig {
    /// `rollupId` returned by `EEZ.registerRollup` for this L2.
    pub rollup_id: u64,
    /// Based-rollup mode flag. `true`: external batches log at INFO
    /// (anyone can post). `false`: external batches log at ERROR (this
    /// rollup is sequenced, no one else should be posting). Same code
    /// path either way; only log level differs.
    pub expect_external_batches: bool,
    /// Address receiving priority fees from locally composed L2 blocks.
    pub fee_recipient: Address,
}

impl RollupConfig {
    /// Read from `EEZ_*` env vars: `EEZ_ROLLUP_ID` and
    /// `EEZ_COMPOSER_EXPECT_EXTERNAL_BATCHES` (defaults to `false`), and
    /// `EEZ_L2_FEE_RECIPIENT` (defaults to the supplied genesis fee collector,
    /// or zero for a legacy chain with no collector).
    ///
    /// # Errors
    ///
    /// Returns [`L1Error::Config`] for any missing required var or
    /// malformed value.
    pub fn from_env(default_fee_recipient: Address) -> L1Result<Self> {
        use std::env;

        let rollup_id = env::var("EEZ_ROLLUP_ID")
            .map_err(|_| L1Error::Config("EEZ_ROLLUP_ID is required".into()))?
            .parse::<u64>()
            .map_err(|e| L1Error::Config(format!("EEZ_ROLLUP_ID: {e}")))?;
        let expect_external_batches = match env::var("EEZ_COMPOSER_EXPECT_EXTERNAL_BATCHES") {
            Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => true,
                "0" | "false" | "no" | "off" | "" => false,
                other => {
                    return Err(L1Error::Config(format!(
                        "EEZ_COMPOSER_EXPECT_EXTERNAL_BATCHES: expected boolean, got {other:?}"
                    )));
                }
            },
            Err(env::VarError::NotPresent) => false,
            Err(_) => {
                return Err(L1Error::Config(
                    "EEZ_COMPOSER_EXPECT_EXTERNAL_BATCHES contains non-UTF-8 bytes".into(),
                ));
            }
        };
        let fee_recipient = match env::var("EEZ_L2_FEE_RECIPIENT") {
            Ok(value) => value.trim().parse::<Address>().map_err(|e| {
                L1Error::Config(format!("EEZ_L2_FEE_RECIPIENT: expected address: {e}"))
            })?,
            Err(env::VarError::NotPresent) => default_fee_recipient,
            Err(_) => {
                return Err(L1Error::Config(
                    "EEZ_L2_FEE_RECIPIENT contains non-UTF-8 bytes".into(),
                ));
            }
        };

        Ok(Self {
            rollup_id,
            expect_external_batches,
            fee_recipient,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fee_recipient_configuration() {
        let default = Address::repeat_byte(0x11);
        let explicit = Address::repeat_byte(0x22);
        let cases = [
            (None, Some(default)),
            (
                Some("  0x2222222222222222222222222222222222222222  "),
                Some(explicit),
            ),
            (
                Some("0x0000000000000000000000000000000000000000"),
                Some(Address::ZERO),
            ),
            (Some(""), None),
            (Some("0x1234"), None),
        ];
        if let Ok(index) = std::env::var("EEZ_FEE_RECIPIENT_TEST_CASE") {
            let index = index.parse::<usize>().unwrap();
            let result = RollupConfig::from_env(default);
            if let Some(expected) = cases[index].1 {
                assert_eq!(result.unwrap().fee_recipient, expected);
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("EEZ_L2_FEE_RECIPIENT")
                );
            }
            return;
        }

        // Exercise the actual env reader in isolated child processes, without
        // changing the parent test process's environment under parallel tests.
        for (index, (value, _)) in cases.iter().enumerate() {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args(["--exact", "rollup::tests::fee_recipient_configuration"])
                .env_clear()
                .env("EEZ_ROLLUP_ID", "1")
                .env("EEZ_FEE_RECIPIENT_TEST_CASE", index.to_string());
            if let Some(value) = value {
                command.env("EEZ_L2_FEE_RECIPIENT", value);
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout)
                        .contains("test result: ok. 1 passed;"),
                "configuration case {index}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
    }
}

/// Runtime state for one rollup the [`Batcher`](crate::Batcher) settles.
///
/// `Batcher<L2>` is generic over the L2 provider type; all entries in
/// the `HashMap<u64, RollupState<L2>>` share that type today
/// (single chainspec for all rollups). Stage-N multi-L2 with
/// heterogeneous chainspecs is a separate refactor.
#[derive(Debug)]
pub struct RollupState<L2> {
    pub config: RollupConfig,
    pub l2_provider: Arc<L2>,
    pub l1_head: Arc<L1CanonicalHead>,
    /// Ledger of optimistically-committed Sync blocks whose L1 bundle
    /// is in flight or settled-but-unfinalized. Always present (empty
    /// map costs nothing); only the cross-chain compose path writes it.
    pub optimistic: Arc<OptimisticallyIncluded>,
    /// The committed range the batcher read last, so a slot's blob budget and
    /// its post read it once.
    pub committed_da: CommittedDa,
}

/// The committed blocks the batcher read last for one rollup.
#[derive(Debug, Default)]
pub struct CommittedDa {
    pub(crate) last: Mutex<Option<CommittedRange>>,
    /// Blocks read from the L2 provider for the range.
    #[cfg(test)]
    pub(crate) reads: std::sync::atomic::AtomicUsize,
}

/// Committed blocks `from` up to the block hashed `parent`.
#[derive(Debug)]
pub(crate) struct CommittedRange {
    pub(crate) parent: B256,
    pub(crate) from: u64,
    pub(crate) blocks: Arc<[(eez_prover::WitnessBlock, eez_payload_codec::SpanBlock)]>,
}

/// The held transactions of one rollup the
/// [`LocalComposer`](crate::LocalComposer) composes.
#[derive(Debug)]
pub struct RollupPool<L2> {
    pub config: RollupConfig,
    pub l2_provider: Arc<L2>,
    /// Per-rollup cross-chain held-tx pool, drained on each Sync-slot
    /// trigger by [`Composer::compose_sync`](crate::Composer::compose_sync).
    pub held_pool: Arc<HeldPool>,
    /// Bodies of the held txs in each in-flight batch, until recovery
    /// disposes of them.
    pub in_flight: Arc<InFlightBatches>,
}

/// The registry's record of `rollup_id` at the latest L1 block.
pub(crate) async fn read_registered_rollup(
    provider: &RootProvider,
    registry: Address,
    rollup_id: u64,
) -> Result<rollupsReturn, String> {
    let call = rollupsCall {
        rollupId: rollup_id,
    };
    let request = TransactionRequest::default()
        .to(registry)
        .input(call.abi_encode().into());
    let output = provider
        .call(request)
        .block(BlockNumberOrTag::Latest.into())
        .await
        .map_err(|error| error.to_string())?;
    rollupsCall::abi_decode_returns(&output).map_err(|error| error.to_string())
}
