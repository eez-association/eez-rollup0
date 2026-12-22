//! Configuration for read-only L1 access and signed batch submission,
//! populated from `EEZ_*` environment variables.
//!
//! Per-rollup composer/orchestration knobs remain in
//! `eez-composer::RollupConfig`; the registry deploy block lives here because
//! it defines the lower bound of the L1 reader's historical scan.

use std::{env, str::FromStr, time::Duration};

use alloy_primitives::Address;
use alloy_signer_local::PrivateKeySigner;
use url::Url;

use crate::error::{L1Error, L1Result};

const ENV_RPC_URL: &str = "EEZ_L1_RPC_URL";
const ENV_TRACE_RPC_URL: &str = "EEZ_L1_TRACE_RPC_URL";
const ENV_BEACON_URL: &str = "EEZ_L1_BEACON_URL";
const ENV_BUILDER_RPC_URL: &str = "EEZ_L1_BUILDER_RPC_URL";
const ENV_TARGET_RPC_URL: &str = "EEZ_L1_TARGET_RPC_URL";
const ENV_POSTER_KEY: &str = "EEZ_L1_POSTER_KEY";
const ENV_EEZ_ADDRESS: &str = "EEZ_REGISTRY_ADDRESS";
const ENV_ROLLUP_ID: &str = "EEZ_ROLLUP_ID";
const ENV_REGISTRY_DEPLOY_BLOCK: &str = "EEZ_REGISTRY_DEPLOY_BLOCK";

/// Read-only L1 connectivity used by the Deriver's canonical-chain scans.
#[derive(Clone)]
pub struct L1ReaderConfig {
    /// L1 RPC endpoint (HTTP / HTTPS).
    pub rpc_url: Url,
    /// L1 RPC serving `debug_traceBlockByHash`, read only for blocks where a
    /// contract posted a batch for our rollup.
    pub trace_rpc_url: Url,
    /// Deployed `EEZ` (rollups registry) address.
    pub eez: Address,
    /// Our rollup's id. The batch scan reads only posts whose `BatchPosted`
    /// lists it.
    pub rollup_id: u64,
    /// L1 block where `EEZ` was deployed. Lower bound for historical batch
    /// scans and boot-time source-readiness checks.
    pub deploy_block: u64,
    /// Beacon REST endpoint, required for blob DA.
    pub beacon_url: Option<Url>,
}

impl std::fmt::Debug for L1ReaderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("L1ReaderConfig")
            .field("rpc_url", &self.rpc_url.as_str())
            .field("trace_rpc_url", &self.trace_rpc_url.as_str())
            .field("eez", &self.eez)
            .field("rollup_id", &self.rollup_id)
            .field("deploy_block", &self.deploy_block)
            .finish()
    }
}

impl L1ReaderConfig {
    /// Read the canonical-chain scan configuration from `EEZ_*` env vars.
    ///
    /// # Errors
    ///
    /// Returns [`L1Error::Config`] for any missing required var or
    /// malformed value.
    pub fn from_env() -> L1Result<Self> {
        let rpc_url = parse_url(ENV_RPC_URL)?;
        let beacon_url = env::var(ENV_BEACON_URL)
            .ok()
            .filter(|url| !url.trim().is_empty())
            .map(|url| {
                Url::parse(url.trim())
                    .map_err(|error| L1Error::Config(format!("{ENV_BEACON_URL}: {error}")))
            })
            .transpose()?;
        if blob_da_enabled()? && beacon_url.is_none() {
            return Err(L1Error::Config(format!(
                "{ENV_BEACON_URL} is required for blob DA"
            )));
        }
        Ok(Self {
            trace_rpc_url: trace_rpc_url(&rpc_url)?,
            rpc_url,
            eez: parse_address(ENV_EEZ_ADDRESS)?,
            rollup_id: parse_u64(ENV_ROLLUP_ID)?,
            deploy_block: parse_u64(ENV_REGISTRY_DEPLOY_BLOCK)?,
            beacon_url,
        })
    }
}

/// Signed submission configuration. Read-side settings are grouped in
/// [`L1ReaderConfig`]; the remaining fields exist only for posting batches.
#[derive(Clone)]
pub struct SubmitterConfig {
    /// Canonical L1 source used for reads and as the default target-tip RPC.
    pub reader: L1ReaderConfig,
    /// L1 builder relay accepting `eth_sendBundle`. All postBatch txs
    /// go here; [`L1ReaderConfig::rpc_url`] is used for reads only.
    pub builder_rpc_url: Url,
    /// Optional RPC used ONLY for `BundleTarget::NextBlock` target-block
    /// calculation. The embedded L1 can lag the canonical tip by 2-3
    /// blocks, so a target counted from its latest block lands already-past
    /// and the bundler drops it; point this at a tip-following node to pick
    /// an unproposed future block. `None` falls back to
    /// [`L1ReaderConfig::rpc_url`].
    pub target_rpc_url: Option<Url>,
    /// L1 block time, which places the next L1 slot for
    /// `BundleTarget::NextBlock`.
    pub l1_block_time: Duration,
    /// The least lead on an L1 block's slot at which a `BundleTarget::NextBlock`
    /// bundle still targets that block (`EEZ_SUBMISSION_SLACK_MS`).
    pub submission_slack: Duration,
    /// EOA that signs L1 txs (pays gas).
    pub poster: PrivateKeySigner,
}

impl std::fmt::Debug for SubmitterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubmitterConfig")
            .field("reader", &self.reader)
            .field("builder_rpc_url", &self.builder_rpc_url.as_str())
            .field(
                "target_rpc_url",
                &self.target_rpc_url.as_ref().map(Url::as_str),
            )
            .field("l1_block_time", &self.l1_block_time)
            .field("submission_slack", &self.submission_slack)
            .field("poster", &self.poster.address())
            .finish()
    }
}

impl SubmitterConfig {
    /// Read from `EEZ_*` env vars, with the rollup timing's L1 block time
    /// and submission slack.
    ///
    /// # Errors
    ///
    /// Returns [`L1Error::Config`] for any missing required var or
    /// malformed value.
    pub fn from_env(l1_block_time: Duration, submission_slack: Duration) -> L1Result<Self> {
        let target_rpc_url = match env::var(ENV_TARGET_RPC_URL) {
            Ok(raw) if !raw.is_empty() => Some(
                Url::parse(&raw)
                    .map_err(|e| L1Error::Config(format!("{ENV_TARGET_RPC_URL}: {e}")))?,
            ),
            _ => None,
        };
        // Builder relay endpoint. On chiado this is an external
        // Flashbots-style relay. On the embedded dev/testing L1 the node
        // serves `eth_sendBundle` itself (see `eez-node::bundle_rpc`), so
        // set this to the same value as EEZ_L1_RPC_URL.
        let builder_rpc_url = parse_url(ENV_BUILDER_RPC_URL)?;
        Ok(Self {
            reader: L1ReaderConfig::from_env()?,
            builder_rpc_url,
            target_rpc_url,
            l1_block_time,
            submission_slack,
            poster: parse_key(ENV_POSTER_KEY)?,
        })
    }
}

fn require(name: &str) -> L1Result<String> {
    env::var(name).map_err(|_| L1Error::Config(format!("{name} is required (see .env.example)")))
}

fn parse_url(name: &str) -> L1Result<Url> {
    Url::parse(&require(name)?).map_err(|e| L1Error::Config(format!("{name}: {e}")))
}

/// `EEZ_L1_TRACE_RPC_URL`, else `rpc_url`: the reader and the watcher both
/// resolve their trace endpoint here.
pub(crate) fn trace_rpc_url(rpc_url: &Url) -> L1Result<Url> {
    resolve_trace_rpc_url(rpc_url, env::var(ENV_TRACE_RPC_URL).ok())
}

fn resolve_trace_rpc_url(rpc_url: &Url, raw: Option<String>) -> L1Result<Url> {
    match raw {
        Some(raw) if !raw.is_empty() => {
            Url::parse(&raw).map_err(|e| L1Error::Config(format!("{ENV_TRACE_RPC_URL}: {e}")))
        }
        _ => Ok(rpc_url.clone()),
    }
}

fn parse_address(name: &str) -> L1Result<Address> {
    Address::from_str(&require(name)?).map_err(|e| L1Error::Config(format!("{name}: {e}")))
}

fn parse_key(name: &str) -> L1Result<PrivateKeySigner> {
    let raw = require(name)?;
    PrivateKeySigner::from_str(raw.trim_start_matches("0x"))
        .map_err(|e| L1Error::Config(format!("{name}: {e}")))
}

fn parse_u64(name: &str) -> L1Result<u64> {
    require(name)?
        .parse::<u64>()
        .map_err(|e| L1Error::Config(format!("{name}: {e}")))
}

/// Whether the optional blob DA profile is selected.
///
/// # Errors
///
/// [`L1Error::Config`] for an unknown settlement profile.
pub fn blob_da_enabled() -> L1Result<bool> {
    match env::var("EEZ_SETTLEMENT_PROFILE") {
        Err(env::VarError::NotPresent) => Ok(false),
        Ok(value) => match value.trim() {
            "" | "calldata" => Ok(false),
            "blob" => Ok(true),
            other => Err(L1Error::Config(format!(
                "invalid EEZ_SETTLEMENT_PROFILE {other:?}"
            ))),
        },
        Err(error) => Err(L1Error::Config(format!("EEZ_SETTLEMENT_PROFILE: {error}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_trace_rpc_url_defaults_to_the_rpc_url() {
        let rpc_url = Url::parse("http://logs.example").expect("static url");
        for (raw, want) in [
            (None, "http://logs.example/"),
            (Some(""), "http://logs.example/"),
            (Some("http://archive.example"), "http://archive.example/"),
        ] {
            let got = resolve_trace_rpc_url(&rpc_url, raw.map(String::from)).expect("valid");
            assert_eq!(got.as_str(), want, "{raw:?}");
        }
        let err = resolve_trace_rpc_url(&rpc_url, Some("not a url".into())).expect_err("garbage");
        assert!(
            matches!(err, L1Error::Config(ref m) if m.starts_with("EEZ_L1_TRACE_RPC_URL")),
            "{err}"
        );
    }
}
