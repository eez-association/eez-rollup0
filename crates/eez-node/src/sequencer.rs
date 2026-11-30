//! The sequencer side's settings and boot steps: the attesters and witness
//! store it proves with, blob posting, the head signer's key, and the drop of
//! the unsettled tail at boot.

use std::{env, str::FromStr, sync::Arc, time::Duration};

use alloy_consensus::{BlockHeader as _, Header, transaction::TxHashRef as _};
use alloy_primitives::{Address, B256};
use alloy_signer_local::PrivateKeySigner;
use eez_driver::BlockCommitterHandle;
use eez_engine::EezEngineTypes;
use reth_storage_api::{BlockReader, HeaderProvider};
use tokio::sync::mpsc;
use tracing::{Level, event};

use crate::witness_source;

/// Witness-capture resources selected by the mandatory composer prover.
pub(crate) enum WitnessCapture {
    Remote {
        sender: mpsc::UnboundedSender<B256>,
        receiver: mpsc::UnboundedReceiver<B256>,
        store: witness_source::WitnessStore,
    },
}

pub(crate) struct ComposerProving {
    pub(crate) quorum: eez_composer::AttestationQuorum,
    pub(crate) witness_capture: WitnessCapture,
}

impl WitnessCapture {
    pub(crate) fn sender(&self) -> mpsc::UnboundedSender<B256> {
        match self {
            Self::Remote { sender, .. } => sender.clone(),
        }
    }
}

/// The attesters the composer collects proofs from.
fn attestation_quorum_from_env() -> eyre::Result<eez_composer::AttestationQuorum> {
    let config = AttesterConfig::read(|name| env::var(name).ok())?;
    let members = config
        .attesters
        .into_iter()
        .map(|spec| eez_composer::QuorumMember {
            proof_system: spec.proof_system,
            attester: spec.attester,
            prover: Arc::new(eez_prover_client::RemoteProver::new(
                spec.url,
                spec.attester,
            )),
        })
        .collect();
    let quorum = eez_composer::AttestationQuorum::new(members, config.grace)
        .map_err(|e| eyre::eyre!("attester set: {e}"))?;
    event!(
        name: "eez.node.attestation_quorum.configured",
        Level::INFO,
        event_name = "eez.node.attestation_quorum.configured",
        attesters = quorum.len(),
        proof_systems = ?quorum.proof_systems().collect::<Vec<_>>(),
        grace_ms = u64::try_from(config.grace.as_millis()).unwrap_or(u64::MAX),
        "attester set configured; the threshold is read from the rollup manager",
    );
    Ok(quorum)
}

/// The attester set as the environment configures it.
///
/// `EEZ_PROVERS` lists the attesters as comma-separated
/// `url=attester=proof_system` triples; each attester's proofs are checked
/// against its own proof system. Unset or blank, the single attester of
/// [`SINGLE_ATTESTER_VARS`] is used. `EEZ_ATTESTATION_GRACE_MS` (default 250,
/// also when blank) is how long collection continues once the on-chain
/// threshold is met.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AttesterConfig {
    attesters: Vec<AttesterSpec>,
    grace: Duration,
}

/// One configured attester.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AttesterSpec {
    url: String,
    attester: Address,
    proof_system: Address,
}

/// The single attester's settings, which `EEZ_PROVERS` takes precedence over.
const SINGLE_ATTESTER_VARS: [&str; 3] = [
    "EEZ_PROVER_URL",
    "EEZ_ATTESTER_ADDRESS",
    "EEZ_ECDSA_PROOF_SYSTEM_ADDRESS",
];

impl AttesterConfig {
    fn read(var: impl Fn(&str) -> Option<String>) -> eyre::Result<Self> {
        let set = |name: &str| var(name).filter(|value| !value.trim().is_empty());
        let attesters = match set("EEZ_PROVERS") {
            Some(list) => {
                let ignored: Vec<_> = SINGLE_ATTESTER_VARS
                    .into_iter()
                    .filter(|name| set(name).is_some())
                    .collect();
                if !ignored.is_empty() {
                    event!(
                        name: "eez.node.attestation_quorum.single_attester_vars_ignored",
                        Level::INFO,
                        event_name = "eez.node.attestation_quorum.single_attester_vars_ignored",
                        ignored = ?ignored,
                        "EEZ_PROVERS lists the attesters; the single-attester variables are ignored",
                    );
                }
                list.split(',')
                    .map(str::trim)
                    .filter(|entry| !entry.is_empty())
                    .map(AttesterSpec::parse)
                    .collect::<eyre::Result<Vec<_>>>()?
            }
            None => vec![AttesterSpec::legacy(&var)?],
        };
        let grace = match set("EEZ_ATTESTATION_GRACE_MS") {
            Some(ms) => Duration::from_millis(
                ms.trim()
                    .parse()
                    .map_err(|e| eyre::eyre!("EEZ_ATTESTATION_GRACE_MS `{ms}`: {e}"))?,
            ),
            None => eez_composer::DEFAULT_ATTESTATION_GRACE,
        };
        Ok(Self { attesters, grace })
    }
}

impl AttesterSpec {
    /// One `url=attester=proof_system` entry of `EEZ_PROVERS`, split from the
    /// right so a URL may itself contain `=`.
    fn parse(entry: &str) -> eyre::Result<Self> {
        let mut parts = entry.rsplitn(3, '=');
        let (Some(proof_system), Some(attester), Some(url)) =
            (parts.next(), parts.next(), parts.next())
        else {
            return Err(eyre::eyre!(
                "EEZ_PROVERS entry `{entry}` is not `url=attester=proof_system`"
            ));
        };
        let field = |name: &str| format!("EEZ_PROVERS entry `{entry}`: {name}");
        Ok(Self {
            url: parse_prover_url(url, &field("url"))?,
            attester: parse_address(attester, &field("attester"))?,
            proof_system: parse_address(proof_system, &field("proof system"))?,
        })
    }

    fn legacy(var: &impl Fn(&str) -> Option<String>) -> eyre::Result<Self> {
        let read = |name: &str| {
            var(name).ok_or_else(|| {
                eyre::eyre!("{name} is required for composer proving when EEZ_PROVERS is unset")
            })
        };
        Ok(Self {
            url: parse_prover_url(&read("EEZ_PROVER_URL")?, "EEZ_PROVER_URL")?,
            attester: parse_address(&read("EEZ_ATTESTER_ADDRESS")?, "EEZ_ATTESTER_ADDRESS")?,
            proof_system: parse_address(
                &read("EEZ_ECDSA_PROOF_SYSTEM_ADDRESS")?,
                "EEZ_ECDSA_PROOF_SYSTEM_ADDRESS",
            )?,
        })
    }
}

/// `name` labels the value in the error.
fn parse_prover_url(url: &str, name: &str) -> eyre::Result<String> {
    let url = url.trim();
    if url.is_empty() {
        return Err(eyre::eyre!("{name}: prover URL must not be empty"));
    }
    Ok(url.to_owned())
}

/// `name` labels the value in the error.
fn parse_address(value: &str, name: &str) -> eyre::Result<Address> {
    Address::from_str(value.trim())
        .map_err(|e| eyre::eyre!("{name}: `{value}` is not an address: {e}"))
}

pub(crate) fn composer_proving_from_env() -> eyre::Result<ComposerProving> {
    let quorum = attestation_quorum_from_env()?;
    let (sender, receiver) = mpsc::unbounded_channel::<B256>();
    let witness_db_path =
        env::var("EEZ_WITNESS_DB_PATH").unwrap_or_else(|_| "eez-witnesses".to_owned());
    let store = witness_source::new_store(std::path::Path::new(&witness_db_path))?;
    event!(
        name: "eez.node.witness_store.opened",
        Level::INFO,
        path = %witness_db_path,
        "persistent witness store opened",
    );
    Ok(ComposerProving {
        quorum,
        witness_capture: WitnessCapture::Remote {
            sender,
            receiver,
            store,
        },
    })
}

/// Blob posting uses the embedded L1 fork schedule.
pub(crate) fn blob_posting_from_env(
    chain_spec: Arc<reth_chainspec::ChainSpec>,
) -> eyre::Result<eez_composer::BlobPostingConfig> {
    let max_fee_per_blob_gas = env::var("EEZ_L1_MAX_FEE_PER_BLOB_GAS")
        .map_err(|_| eyre::eyre!("EEZ_L1_MAX_FEE_PER_BLOB_GAS is required for blob profile"))?
        .parse::<u128>()
        .ok()
        .filter(|cap| *cap > 0)
        .ok_or_else(|| eyre::eyre!("EEZ_L1_MAX_FEE_PER_BLOB_GAS must be a nonzero wei amount"))?;
    Ok(eez_composer::BlobPostingConfig {
        chain_spec,
        max_fee_per_blob_gas,
    })
}

/// `EEZ_SEQUENCER_KEY`: the key that signs this composer's heads; unset disables signing.
pub(crate) fn sequencer_key_from_env() -> eyre::Result<Option<PrivateKeySigner>> {
    match env::var("EEZ_SEQUENCER_KEY") {
        // The parse error is dropped on purpose: it must never echo the key.
        Ok(value) => PrivateKeySigner::from_str(value.trim())
            .map(Some)
            .map_err(|_| eyre::eyre!("EEZ_SEQUENCER_KEY is not a valid private key")),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(eyre::eyre!("EEZ_SEQUENCER_KEY is not valid unicode")),
    }
}

/// Rewinds the head to `settled`, L1's cursor, and returns how many transactions
/// the dropped blocks held. A restarted composer lost the optimistic ledger
/// that could post them, and reth's rewind doesn't return them to its pool.
pub(crate) async fn drop_unsettled_tail<P>(
    provider: &P,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    settled: u64,
) -> eyre::Result<usize>
where
    P: BlockReader<Block = eez_primitives::Block> + HeaderProvider<Header = Header>,
{
    let head = committer.last_header().number();
    if head <= settled {
        return Ok(0);
    }
    let mut tx_hashes = Vec::new();
    for number in settled + 1..=head {
        let block = provider
            .block_by_number(number)?
            .ok_or_else(|| eyre::eyre!("no local block at L2 height {number}"))?;
        tx_hashes.extend(block.body.transactions.iter().map(|tx| *tx.tx_hash()));
    }
    let target = provider
        .sealed_header(settled)?
        .ok_or_else(|| eyre::eyre!("no local header at settled L2 height {settled}"))?;
    committer.reorg_to(target).await?;
    event!(
        name: "eez.node.composer.unsettled_tail.dropped",
        Level::WARN,
        event_name = "eez.node.composer.unsettled_tail.dropped",
        from = settled + 1,
        to = head,
        tx_count = tx_hashes.len(),
        ?tx_hashes,
        "dropped the L2 blocks L1 has not settled; their transactions are lost and users resubmit",
    );
    Ok(tx_hashes.len())
}


#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const ATTESTER: &str = "0x70997970C51812dc3A010C7d01b50e0d17dc79C8";
    const PROOF_SYSTEM: &str = "0xe7f1725E7734CE288F8367e1Bb143E90bb3F0512";

    fn attester_config(vars: &[(&str, &str)]) -> eyre::Result<AttesterConfig> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        AttesterConfig::read(|name| vars.get(name).cloned())
    }

    fn spec(url: &str) -> AttesterSpec {
        AttesterSpec {
            url: url.to_owned(),
            attester: Address::from_str(ATTESTER).unwrap(),
            proof_system: Address::from_str(PROOF_SYSTEM).unwrap(),
        }
    }

    #[test]
    fn provers_list_splits_each_entry_from_the_right() {
        let list = format!(
            " http://a:1?k=v={ATTESTER}={PROOF_SYSTEM} ,, http://b:2={ATTESTER}={PROOF_SYSTEM},"
        );
        let config =
            attester_config(&[("EEZ_PROVERS", &list), ("EEZ_ATTESTATION_GRACE_MS", " ")]).unwrap();

        assert_eq!(
            config.attesters,
            vec![spec("http://a:1?k=v"), spec("http://b:2")],
            "a URL may contain `=`, and blank entries are skipped"
        );
        assert_eq!(
            config.grace,
            eez_composer::DEFAULT_ATTESTATION_GRACE,
            "a blank grace is the default"
        );
    }

    #[test]
    fn provers_entry_with_a_missing_field_is_refused() {
        let err = attester_config(&[("EEZ_PROVERS", &format!("http://a:1={ATTESTER}"))])
            .unwrap_err()
            .to_string();
        assert!(err.contains("is not `url=attester=proof_system`"), "{err}");

        let err = attester_config(&[("EEZ_PROVERS", &format!("={ATTESTER}={PROOF_SYSTEM}"))])
            .unwrap_err()
            .to_string();
        assert!(err.contains("url: prover URL must not be empty"), "{err}");

        let err = attester_config(&[("EEZ_PROVERS", &format!("http://a:1=0x12={PROOF_SYSTEM}"))])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(": attester: `0x12` is not an address"),
            "{err}"
        );
    }

    #[test]
    fn blank_provers_list_falls_back_to_the_single_attester_variables() {
        let config = attester_config(&[
            ("EEZ_PROVERS", "  "),
            ("EEZ_PROVER_URL", "http://signer:50051"),
            ("EEZ_ATTESTER_ADDRESS", ATTESTER),
            ("EEZ_ECDSA_PROOF_SYSTEM_ADDRESS", PROOF_SYSTEM),
            ("EEZ_ATTESTATION_GRACE_MS", " 40 "),
        ])
        .unwrap();

        assert_eq!(config.attesters, vec![spec("http://signer:50051")]);
        assert_eq!(config.grace, Duration::from_millis(40));
    }

    #[test]
    fn single_attester_errors_name_the_variable_at_fault() {
        let err = attester_config(&[("EEZ_PROVER_URL", "http://signer:50051")])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("EEZ_ATTESTER_ADDRESS is required for composer proving"),
            "{err}"
        );

        let err = attester_config(&[
            ("EEZ_PROVER_URL", "http://signer:50051"),
            ("EEZ_ATTESTER_ADDRESS", ATTESTER),
            ("EEZ_ECDSA_PROOF_SYSTEM_ADDRESS", "nope"),
        ])
        .unwrap_err()
        .to_string();
        assert!(
            err.starts_with("EEZ_ECDSA_PROOF_SYSTEM_ADDRESS: `nope` is not an address"),
            "{err}"
        );
    }

    #[test]
    fn malformed_grace_is_refused() {
        let err = attester_config(&[
            (
                "EEZ_PROVERS",
                &format!("http://a:1={ATTESTER}={PROOF_SYSTEM}"),
            ),
            ("EEZ_ATTESTATION_GRACE_MS", "250ms"),
        ])
        .unwrap_err()
        .to_string();
        assert!(err.contains("EEZ_ATTESTATION_GRACE_MS `250ms`"), "{err}");
    }
}
