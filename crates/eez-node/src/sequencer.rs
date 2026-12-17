//! The sequencer side of the composer node: it decides when a block is due,
//! commits it, watches L1, batches, proves, posts and recovers. From the
//! composer side it takes only an `Arc<dyn Composer>` and an
//! `Arc<dyn BlockBuilder>`; everything else it shares is the node's
//! [`Shared`] handles.

use std::{collections::HashMap, env, str::FromStr, sync::Arc, time::Duration};

use alloy_consensus::{BlockHeader as _, Header, transaction::TxHashRef as _};
use alloy_eips::Encodable2718;
use alloy_primitives::{Address, B256};
use alloy_provider::Provider as _;
use alloy_signer_local::PrivateKeySigner;
use eez_composer::{Batcher, RollupState};
use eez_deriver::Deriver;
use eez_driver::{
    BlockCommitterHandle, Clock as _, DEFAULT_MAX_SPECULATIVE_DEPTH, RollupTiming, Sequencer,
    SharedClock, SyncSlotBatcherHandle, SystemClock, spawn_l1_anchored,
};
use eez_engine::EezEngineTypes;
use eez_l1::{
    L1CanonicalHead, L1HeadStream, L1Watcher, L1WatcherConfig, Submitter, SubmitterConfig,
};
use eez_node_common::SyncMode;
use reth_network::{NetworkHandle, NetworkPrimitives};
use reth_storage_api::{
    BlockReader, HeaderProvider, ReceiptProvider, StateProviderFactory, TransactionsProvider,
};
use tokio::sync::{mpsc, watch};
use tracing::{Level, event};

use crate::Shared;
use crate::composer::ComposerHandles;
use crate::{head_signer, witness_source};

const L1_CHAIN_ID_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Witness-capture resources selected by the mandatory composer prover.
enum WitnessCapture {
    Remote {
        sender: mpsc::UnboundedSender<B256>,
        receiver: mpsc::UnboundedReceiver<B256>,
        store: witness_source::WitnessStore,
    },
}

/// The attesters and the witness capture the sequencer proves with.
pub(crate) struct Proving {
    quorum: eez_composer::AttestationQuorum,
    witness_capture: WitnessCapture,
}

impl WitnessCapture {
    fn sender(&self) -> mpsc::UnboundedSender<B256> {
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
            prover: Arc::new(eez_prover_client::RemoteProver::with_early_window(
                spec.url,
                spec.attester,
                config.early_window,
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
    early_window: bool,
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
        let early_window = set("EEZ_PROVER_EARLY_WINDOW").map_or(Ok(true), |value| {
            value
                .trim()
                .parse()
                .map_err(|err| eyre::eyre!("EEZ_PROVER_EARLY_WINDOW `{value}`: {err}"))
        })?;
        Ok(Self {
            attesters,
            grace,
            early_window,
        })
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

/// The attester set and the opened witness store, from the environment.
pub(crate) fn proving_from_env() -> eyre::Result<Proving> {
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
    Ok(Proving {
        quorum,
        witness_capture: WitnessCapture::Remote {
            sender,
            receiver,
            store,
        },
    })
}

/// Blob posting uses the embedded L1 fork schedule.
fn blob_posting_from_env(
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

/// Reads `EEZ_P2P_*`; a gossiping node must sign the heads it gossips.
pub(crate) fn p2p_config_from_env(
    l2_chain_id: u64,
    rollup_id: u64,
    signs_heads: bool,
) -> eyre::Result<Option<eez_p2p::P2pConfig>> {
    let p2p_config = eez_p2p::P2pConfig::from_env(l2_chain_id, rollup_id)?;
    if p2p_config.is_some() && !signs_heads {
        eyre::bail!("EEZ_P2P_LISTEN requires EEZ_SEQUENCER_KEY on a composer");
    }
    Ok(p2p_config)
}

/// What the sequencer side reads from the environment before it is built.
pub(crate) struct Settings {
    pub(crate) replicated: bool,
    pub(crate) sequencer_key: Option<PrivateKeySigner>,
    pub(crate) proving: Proving,
    pub(crate) blob_da: bool,
    pub(crate) p2p_config: Option<eez_p2p::P2pConfig>,
    pub(crate) timing: RollupTiming,
    pub(crate) submitter_config: SubmitterConfig,
    pub(crate) l1_watcher_config: L1WatcherConfig,
}

impl Settings {
    /// The channel the committer feeds produced block hashes into.
    pub(crate) fn witness_sender(&self) -> mpsc::UnboundedSender<B256> {
        self.proving.witness_capture.sender()
    }
}

/// The sequencer side, built and waiting to be spawned once boot is done.
pub(crate) struct SequencerSide<P: BlockReader> {
    sequencer: Sequencer<EezEngineTypes>,
    pub(crate) batcher: Batcher<P>,
    pub(crate) ledger: Arc<eez_composer::OptimisticallyIncluded>,
    pub(crate) deriver: Deriver<P>,
    pub(crate) submitter: Submitter,
    l1_watcher: L1Watcher,
    pub(crate) l1_head: Arc<L1CanonicalHead>,
    pub(crate) deploy_block: u64,
    sequencer_key: Option<PrivateKeySigner>,
    p2p_config: Option<eez_p2p::P2pConfig>,
}

impl<P> SequencerSide<P>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>
        + HeaderProvider<Header = Header>
        + StateProviderFactory
        + Clone
        + Send
        + Sync
        + 'static,
    <P as TransactionsProvider>::Transaction: Encodable2718,
    <P as ReceiptProvider>::Receipt: alloy_consensus::TxReceipt<Log = alloy_primitives::Log>,
{
    /// Builds the batcher, the driver's Sequencer and the Deriver around the
    /// shared committer, from the composer side's `handles`. Spawns the
    /// witness capture and the slot scheduler; everything else starts in
    /// [`Self::spawn`].
    ///
    /// # Errors
    ///
    /// A missing or malformed posting env var, an unreachable L1 RPC, or a
    /// postBatch signer the submitter does not track.
    #[allow(clippy::too_many_lines)]
    pub(crate) async fn build(
        shared: &Shared<P>,
        block_committer: &BlockCommitterHandle<EezEngineTypes>,
        handles: ComposerHandles,
        settings: Settings,
        l1_chain_spec: Arc<reth_chainspec::ChainSpec>,
        sync_mode: SyncMode,
    ) -> eyre::Result<Self> {
        let Settings {
            replicated,
            sequencer_key,
            proving:
                Proving {
                    quorum,
                    witness_capture,
                },
            blob_da,
            p2p_config,
            timing,
            submitter_config,
            l1_watcher_config,
        } = settings;
        let ComposerHandles {
            composer,
            block_builder,
        } = handles;
        let Shared {
            rollup_config,
            eez_registry,
            eezl2_address,
            l1_source_chain_id,
            chain_spec,
            provider,
            evm_config,
            l1_provider,
            task_executor,
        } = shared;
        let rollup_id = rollup_config.rollup_id;
        let l2_genesis_timestamp = chain_spec.genesis().timestamp;

        // Shared L1-confirmed L2 head. The Deriver is its sole writer.
        let l1_head = Arc::new(L1CanonicalHead::default());
        // The one wall clock behind every slot-time read.
        let clock: SharedClock = Arc::new(SystemClock);

        let depth = env::var("EEZ_MAX_SPECULATIVE_DEPTH")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_MAX_SPECULATIVE_DEPTH);

        let deploy_block = submitter_config.reader.deploy_block;

        let submitter = Submitter::new(submitter_config);
        // Handle only — polling starts after boot catch-up fixes the
        // seed and every consumer has subscribed.
        let l1_watcher = L1Watcher::new(l1_watcher_config);

        // Build the Batcher and Sequencer around the same binary-owned
        // BlockCommitter handle. The Deriver receives another clone below, so all
        // engine traffic shares one actor, reconcile lock, and head mirror.
        let rollup_state = RollupState {
            config: rollup_config.clone(),
            l2_provider: Arc::new(provider.clone()),
            l1_head: Arc::clone(&l1_head),
            optimistic: Arc::new(eez_composer::OptimisticallyIncluded::new()),
            committed_da: Default::default(),
        };
        let mut rollups = HashMap::with_capacity(1);
        let ledger = rollup_state.optimistic.clone();
        rollups.insert(rollup_id, rollup_state);

        // Submission RPC for postBatch. This can differ from the embedded L1
        // used for local source simulation (the E2E harness deliberately uses
        // Anvil here), so derive the signing chain ID from this provider
        // rather than the embedded chain spec.
        let l1_submission_chain_id =
            tokio::time::timeout(L1_CHAIN_ID_READ_TIMEOUT, l1_provider.get_chain_id())
                .await
                .map_err(|_| eyre::eyre!("timed out reading chain id from EEZ_L1_RPC_URL"))?
                .map_err(|e| eyre::eyre!("read chain id from EEZ_L1_RPC_URL: {e}"))?;
        // Use the fork schedule of the chain receiving the blob transaction.
        if blob_da {
            eyre::ensure!(
                *l1_source_chain_id == l1_submission_chain_id,
                "blob profile binds L1 chain {} but EEZ_L1_RPC_URL serves chain {l1_submission_chain_id}",
                l1_source_chain_id,
            );
        }
        let l1_poster_key = env::var("EEZ_L1_POSTER_KEY")
            .map_err(|_| eyre::eyre!("EEZ_L1_POSTER_KEY required for L1 postBatch signing"))?;
        let l1_poster_signer =
            PrivateKeySigner::from_bytes(&B256::from_str(l1_poster_key.trim_start_matches("0x"))?)?;
        // 10 gwei comfortably exceeds the smoke user_tx's
        // 2-gwei priority fee, so dev-reth's payload builder
        // orders postBatch ahead of the user_tx within the
        // L1 block.
        let l1_post_batch_priority_fee: u128 = env::var("EEZ_L1_POSTBATCH_PRIORITY_FEE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10_000_000_000);
        // One submission path everywhere: the composer always
        // routes `[postBatch, user_tx_1, …]` through the shared
        // Submitter. The Submitter owns the transport decision —
        // `eth_sendBundle` on relays that support it (rbuilder),
        // the postBatch alone through the mempool on plain execution RPCs
        // (dev reth, anvil) detected via JSON-RPC -32601.
        let posting = eez_composer::L1Posting {
            l1_provider: l1_provider.clone(),
            submitter: submitter.clone(),
            l1_poster_signer,
            l1_chain_id: l1_submission_chain_id,
            l1_post_batch_priority_fee,
            eez_registry: *eez_registry,
            blob_posting: blob_da
                .then(|| blob_posting_from_env(l1_chain_spec))
                .transpose()?,
        };

        // The Deriver reconstructs the same L2 system txs the composer
        // produces, from the same addresses (single-source STF).
        let deriver_system_tx_cfg = eez_protocol::system_tx::SystemTxContext {
            eezl2_address: *eezl2_address,
            l2_chain_id: chain_spec.chain().id(),
            this_rollup_id: rollup_id,
        };
        // Remote-prover mode: spawn the commit-time witness capture and back the
        // batcher's witness source with its store. Capturing at commit (parent
        // state still fresh) is why this works on a non-archival node.
        let witness_source = match witness_capture {
            WitnessCapture::Remote {
                receiver: rx,
                store,
                ..
            } => {
                let cap_provider = provider.clone();
                let cap_evm = evm_config.clone();
                let ws_provider = provider.clone();
                let ws_evm = evm_config.clone();
                let cap_store = Arc::clone(&store);
                // Purge floor = L1-FINALIZED height (a reorg could un-settle a posted batch).
                let cap_l1_head = Arc::clone(&l1_head);
                let cap_finalized_head = Arc::clone(&l1_head);
                let cap_prevalidation = eez_composer::Prevalidation::new(&quorum);
                task_executor.spawn_critical_task("eez-witness-capture", async move {
                    witness_source::run_capture(
                        rx,
                        cap_store,
                        cap_provider,
                        cap_evm,
                        cap_prevalidation,
                        rollup_id,
                        move || cap_l1_head.cursor(),
                        move || cap_finalized_head.finalized_l2(),
                    )
                    .await;
                });
                // Hybrid: read the store, else re-exec on demand the newest block
                // the async capture hasn't drained yet (state still retained; fast
                // for near-empty blocks).
                Some(Arc::new(witness_source::NodeWitnessSource::new(
                    store,
                    ws_provider,
                    ws_evm,
                ))
                    as Arc<dyn eez_prover::ProvingWitnessSource>)
            }
        };
        let batcher = Batcher::new(
            rollups,
            quorum,
            evm_config.clone(),
            posting,
            Arc::clone(&composer),
            block_committer.clone(),
            witness_source,
            timing,
            Arc::clone(&clock),
        )?;
        let sync_slot_handle: SyncSlotBatcherHandle = Arc::new(batcher.clone());

        let schedule_rx = spawn_l1_anchored(
            L1HeadStream::from_watcher(&l1_watcher),
            timing,
            l2_genesis_timestamp,
            Arc::clone(&clock),
            replicated,
        );
        let sequencer = Sequencer::composer(
            block_builder,
            block_committer.clone(),
            schedule_rx,
            timing,
            clock,
            rollup_id,
            sync_slot_handle,
            depth,
            Arc::clone(&l1_head),
        );

        // Deriver: drives BlockCommitter from L1Events (follower +
        // composer). A wired `SystemTxContext` makes it reconstruct the
        // same L2 system txs the composer produced (single-source STF).
        let l2_block_time_secs = timing.l2_block_time().as_secs();
        let deriver = Deriver::new(
            block_committer.clone(),
            Arc::new(provider.clone()),
            submitter.reader(),
            Arc::clone(chain_spec),
            l2_block_time_secs,
            deploy_block,
            Arc::clone(&l1_head),
            Some(deriver_system_tx_cfg),
            sync_mode.deriver_boot(),
            Some(Arc::new(move |hashes, height| {
                composer.refuse(rollup_id, hashes, height)
            })),
        );

        Ok(Self {
            sequencer,
            batcher,
            ledger,
            deriver,
            submitter,
            l1_watcher,
            l1_head,
            deploy_block,
            sequencer_key,
            p2p_config,
        })
    }

    /// Starts the Deriver, the head signer, the Sequencer, the batcher and,
    /// last, L1 polling from the seed boot settled on. Returns a subscription
    /// to the signed heads when this node signs them.
    ///
    /// # Errors
    ///
    /// The p2p overlay fails to start, or the system clock is before 1970.
    pub(crate) fn spawn<N: NetworkPrimitives>(
        self,
        shared: &Shared<P>,
        block_committer: &BlockCommitterHandle<EezEngineTypes>,
        network: NetworkHandle<N>,
        (l1_seed_number, l1_seed_hash): (u64, B256),
    ) -> eyre::Result<Option<watch::Receiver<Option<eez_seq_sig::Envelope>>>> {
        let Self {
            sequencer,
            batcher,
            ledger: _,
            deriver,
            submitter: _,
            l1_watcher,
            l1_head: _,
            deploy_block: _,
            sequencer_key,
            p2p_config,
        } = self;
        let task_executor = &shared.task_executor;

        event!(
            name: "eez.node.deriver.spawned",
            Level::INFO,
            mode = "composer",
            initial_posted_through = deriver.cursor(),
            "spawning eez deriver",
        );
        let deriver_run = deriver.clone();
        let deriver_events = l1_watcher.subscribe();
        task_executor.spawn_critical_task("eez-deriver", async move {
            deriver_run.run(deriver_events).await;
        });

        // Signing only after boot: a syncing composer would sign stale heads under
        // the newest version, which followers prefer.
        let mut signed_heads = None;
        if let Some(key) = sequencer_key {
            let domain = eez_seq_sig::HeadDomain {
                l2_chain_id: shared.chain_spec.chain().id(),
                registry: shared.eez_registry,
                rollup_id: shared.rollup_config.rollup_id,
            };
            let head_store = head_signer::SignedHeadStore::default();
            if let Some(cfg) = p2p_config {
                let overlay = eez_p2p::Overlay::new(
                    cfg,
                    eez_p2p::keypair(&network.secret_key().to_secret_bytes())?,
                    eez_p2p::Validator::new(domain, key.address()),
                    eez_node_common::discover(network),
                )?;
                task_executor.spawn_critical_task(
                    "eez-p2p",
                    overlay.run(Some(head_store.subscribe()), None),
                );
            }
            signed_heads = Some(head_store.subscribe());
            if let Some(journal) = block_committer.journal() {
                task_executor.spawn_critical_task(
                    "eez-head-signer",
                    head_signer::run_replicated_signer(
                        block_committer.subscribe_head(),
                        shared.provider.clone(),
                        key,
                        domain,
                        journal.authority(),
                        head_store,
                    ),
                );
            } else {
                let now_ms = SystemClock.now_unix_ms();
                task_executor.spawn_critical_task(
                    "eez-head-signer",
                    head_signer::run_head_signer(
                        block_committer.subscribe_head(),
                        shared.provider.clone(),
                        eez_seq_sig::HeadSigner::new(key, domain, now_ms),
                        head_store,
                    ),
                );
            }
        }

        event!(name: "eez.node.sequencer.spawned", Level::INFO, mode = "composer", "spawning eez sequencer (L1-anchored)");
        task_executor.spawn_critical_task("eez-sequencer", async move {
            sequencer.run().await;
        });

        event!(name: "eez.node.composer.spawned", Level::INFO, "spawning eez composer umbrella");
        let composer_events = l1_watcher.subscribe();
        task_executor.spawn_critical_task("eez-composer", async move {
            batcher.run(composer_events).await;
        });

        // Start polling last: every consumer is subscribed and catch-up
        // covered every block up to its seed, so the watcher owns all blocks
        // strictly after its seed — no startup scan gap.
        task_executor.spawn_critical_task(
            "eez-l1-watcher",
            l1_watcher.polling(l1_seed_number, l1_seed_hash),
        );
        Ok(signed_heads)
    }
}

/// Moves the head back to `settled`, L1's cursor, through
/// [`Deriver::drop_above`], and returns how many transactions the dropped
/// blocks held. The optimistic ledger that could post those blocks did not
/// survive this process's restart. The drop is a reth reorg: the pool takes
/// back the blocks' pure L2 txs and the Deriver refuses their cross-chain ones.
pub(crate) async fn drop_unsettled_tail<P>(
    provider: &P,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    deriver: &Deriver<P>,
    settled: u64,
) -> eyre::Result<usize>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>
        + HeaderProvider<Header = Header>
        + StateProviderFactory
        + Send
        + Sync
        + 'static,
    <P as TransactionsProvider>::Transaction: Encodable2718,
    <P as ReceiptProvider>::Receipt: alloy_consensus::TxReceipt<Log = alloy_primitives::Log>,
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
    {
        let _reconcile = committer.begin_reconcile().await;
        deriver.drop_above(target).await?;
    }
    event!(
        name: "eez.node.composer.unsettled_tail.dropped",
        Level::WARN,
        event_name = "eez.node.composer.unsettled_tail.dropped",
        from = settled + 1,
        to = head,
        tx_count = tx_hashes.len(),
        ?tx_hashes,
        "dropped the L2 blocks L1 has not settled as a reorg: their pure L2 transactions are back in the pool, their cross-chain ones are refused and users resubmit them",
    );
    Ok(tx_hashes.len())
}

#[cfg(test)]
mod tests {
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
        assert!(config.early_window);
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
    fn early_window_is_selectable_for_all_attesters() {
        let endpoints = format!("http://a:1={ATTESTER}={PROOF_SYSTEM}");
        let read = |value| {
            attester_config(&[
                ("EEZ_PROVERS", &endpoints),
                ("EEZ_PROVER_EARLY_WINDOW", value),
            ])
        };
        assert!(!read("false").unwrap().early_window);
        assert!(read("true").unwrap().early_window);
        assert!(
            read("sometimes")
                .unwrap_err()
                .to_string()
                .contains("EEZ_PROVER_EARLY_WINDOW")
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
