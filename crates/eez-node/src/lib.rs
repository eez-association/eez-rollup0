//! Launchers for the production eez nodes.
//!
//! Wraps reth with our stack: reth provides the EVM, storage,
//! networking, RPC, and engine; we provide block production
//! (Sequencer + Scheduler), L1 anchoring (`L1Watcher` + Deriver), and
//! batch submission (Composer umbrella).
//!
//! The stack is cut in two sides that talk only through the `Composer` and
//! `BlockBuilder` traits: `composer` (embedded L1, held pool, fronts,
//! composition, block building) and `sequencer` (commit, L1 over RPC,
//! batching, proving, posting, recovery). Each side's handles of the one L2
//! reth it runs on are the `Shared` ones.
//!
//! [`run_composer`] runs both sides in one process or, with
//! `EEZ_SEQUENCER_URL` set, the composer role: the composer side on the
//! follower's launch, fed by that sequencer's `compose.v1` stream, building
//! and composing the blocks it asks for. [`run_sequencer`] runs the sequencer
//! side and serves `compose.v1` to the composers that follow it; it asks them
//! for every block but its empty Sync blocks and its catch-up blocks, through
//! `eez_compose_rpc::RemoteComposers`, and builds the block itself, from its
//! own pool, when none gives one it accepts.
mod bundle_rpc;
mod compose_listener;
mod composer;
mod composer_role;
mod composer_rpc;
mod head_signer;
mod ingress;
mod l1_embedded;
mod link_tls;
mod sequencer;
mod witness_source;

use std::{env, str::FromStr, sync::Arc, time::Duration};

use alloy_primitives::Address;
use eez_compose_rpc::{check_sync_compose_time, sync_compose_time};
use eez_composer::{FallbackBuilder, RollupConfig};
use eez_driver::{
    BlockCommitterHandle, EthAttributesBuilder, LocalBlockBuilder, MIN_TICKET_TIME, RollupTiming,
    millis,
};
use eez_l1::{L1WatcherConfig, SubmitterConfig};
use eez_node_common::{EezNode, PoolRefusals};
use eez_node_common::{
    L2NodeBuilder, NoRoleArgs, boot, node_cli, sync_mode_from_env, wait_for_idle_engine,
    wait_for_l1_ready, warn_on_deprecated_env,
};
use eez_timing::{TimingError, deadline::SYNC_PREPARE_MARGIN};
use reth_chainspec::EthChainSpec as _;
use reth_network::{NetworkInfo as _, PeersInfo as _};
use tracing::{Level, event};

use crate::compose_listener::ComposeListener;
use crate::composer::{ComposerHandles, ComposerSide, ComposerStart};

/// Launch a production composer node: the whole stack in one process, or with
/// `EEZ_SEQUENCER_URL` set, the composer role following that sequencer. In one
/// process it refuses to start with a timing whose Sync trigger fires at the
/// proof-start cutoff.
pub fn run_composer() -> eyre::Result<()> {
    node_cli::<NoRoleArgs>()?.run(|builder, _| async move {
        if env::var_os("EEZ_CONDUCTOR_CONFIG").is_some() {
            eyre::bail!("high availability runs only in eez-sequencer");
        }
        match optional_env("EEZ_SEQUENCER_URL")? {
            None => Box::pin(launch_stack(builder, Role::Single)).await,
            Some(url) => composer_role::launch(builder, url).await,
        }
    })
}

/// Launch a sequencer node: the whole stack, serving `compose.v1` on
/// `EEZ_COMPOSE_LISTEN` to the composers that follow it, which build its Live,
/// Future and plain Sync blocks. It refuses to start with a timing whose Sync
/// trigger leaves a rich Sync ticket under 100 ms ([`check_sync_compose_time`]).
pub fn run_sequencer(
    configure: fn(&str) -> eyre::Result<Box<dyn Replication>>,
) -> eyre::Result<()> {
    node_cli::<NoRoleArgs>()?.run(move |builder, _| async move {
        let replication = if let Some(path) = optional_env("EEZ_CONDUCTOR_CONFIG")? {
            if matches!(
                l1_embedded::L1ChainKind::from_env(),
                l1_embedded::L1ChainKind::Testing
            ) {
                let set = match env::var("EEZ_L1_CHAIN") {
                    Err(env::VarError::NotPresent) => "unset".to_owned(),
                    Err(env::VarError::NotUnicode(_)) => "not valid unicode".to_owned(),
                    Ok(value) => format!("{value:?}"),
                };
                eyre::bail!(
                    "high availability (EEZ_CONDUCTOR_CONFIG) needs EEZ_L1_CHAIN=devnet or EEZ_L1_CHAIN=chiado and an L1 relay that enforces bundle targets; EEZ_L1_CHAIN is {set}, which runs the embedded testing chain, whose bundle shim ignores targets"
                );
            }
            Some(configure(&path)?)
        } else {
            None
        };
        Box::pin(launch_stack(builder, Role::Sequencer(replication))).await
    })
}

type Provider = <reth_node_builder::RethFullAdapter<reth_db::DatabaseEnv, EezNode> as reth_node_api::FullNodeTypes>::Provider;

/// Constructed only by the standalone role, after L1 boot, before production.
#[allow(missing_debug_implementations)]
pub struct SequencerContext {
    pub chain_id: u64,
    pub registry: Address,
    pub rollup_id: u64,
    pub genesis_hash: alloy_primitives::B256,
    pub provider: Provider,
    pub executor: reth_tasks::TaskExecutor,
    pub committer: BlockCommitterHandle<eez_engine::EezEngineTypes>,
    pub batcher: eez_composer::Batcher<Provider>,
    /// Moves the head down as a reth reorg.
    pub deriver: eez_deriver::Deriver<Provider>,
    pub l1_head: Arc<eez_l1::L1CanonicalHead>,
    pub reader: eez_l1::L1Reader,
    pub composers: eez_compose_rpc::RemoteComposers,
    pub refused: eez_driver::RefusedTxs,
}

/// Stop replication after the node exits.
pub type Shutdown = std::pin::Pin<Box<dyn Future<Output = eyre::Result<()>> + Send>>;

/// The sequencer binary supplies the replication backend.
#[async_trait::async_trait]
pub trait Replication: Send {
    async fn start(self: Box<Self>, ctx: SequencerContext) -> eyre::Result<Shutdown>;
}

enum Role {
    /// Composer and sequencer in one process.
    Single,
    /// The sequencer side alone, serving `compose.v1` to the composers that
    /// follow its chain and asking them for every block but its empty Sync
    /// blocks and its catch-up blocks.
    Sequencer(Option<Box<dyn Replication>>),
}

impl Role {
    const fn name(&self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::Sequencer(_) => "sequencer",
        }
    }
}

/// What a whole-stack launch runs beside its sequencer side, at each stage
/// of the launch: `Local`, the composer side in this process, or `Remote`,
/// what serves the composers of other processes.
enum Side<Local, Remote> {
    Local(Local),
    Remote(Remote),
}

/// What both sides hold for the one L2 reth and the L1 this process runs
/// against: shared configuration and handles, never one side's own state.
struct Shared<P> {
    /// This rollup's id, fee recipient and external-batch mode.
    rollup_config: RollupConfig,
    /// The EEZ registry on L1.
    eez_registry: Address,
    /// The `EEZL2` predeploy on L2.
    eezl2_address: Address,
    /// The L1 chain id.
    l1_source_chain_id: u64,
    /// The L2 chain spec.
    chain_spec: Arc<reth_chainspec::ChainSpec>,
    /// The L2 reth's provider.
    provider: P,
    /// The L2 EVM config, the one the engine validates with.
    evm_config: eez_evm::EezEvmConfig,
    /// The L1 RPC: postBatch submission, the escrow read and recovery's
    /// inbound nonce reads.
    l1_provider: alloy_provider::RootProvider,
    /// The L2 node's task executor.
    task_executor: reth_tasks::TaskExecutor,
}

/// Logs the slot layout of `timing`. In the sequencer role, whose block
/// tickets wait up to `ticket_timeout` and whose composers answer a rich Sync
/// ticket by the compose deadline, [`SYNC_PREPARE_MARGIN`] before the
/// proof-start cutoff, also WARNs when the trigger leaves under
/// `ticket_timeout` plus [`MIN_TICKET_TIME`] to that deadline: a block ticket
/// that takes its whole timeout just before the trigger can then leave no
/// time for a rich Sync ticket. The WARN's `fix` comes from [`timing_fix`].
/// With under [`MIN_TICKET_TIME`] the sequencer does not start
/// ([`check_sync_compose_time`]).
fn log_timing(timing: RollupTiming, ticket_timeout: Option<Duration>) {
    let compose_window = timing.compose_window();
    let compose_window_ms = millis(compose_window);
    // One event, with the sequencer's time to its compose deadline added.
    macro_rules! timing {
        ($($rest:tt)*) => {
            event!(
                name: "eez.node.timing",
                Level::INFO,
                event_name = "eez.node.timing",
                l1_block_time_ms = millis(timing.l1_block_time()),
                l2_block_time_ms = millis(timing.l2_block_time()),
                proof_time_ms = millis(timing.proof_time()),
                submission_slack_ms = millis(timing.submission_slack()),
                compose_time_ms = millis(timing.compose_time()),
                live = timing.live_count(),
                future = timing.future_count(),
                compose_window_ms,
                $($rest)*
            )
        };
    }
    let Some(ticket_timeout) = ticket_timeout else {
        timing!(
            "each slot has {{live}} Live and {{future}} Future blocks; the Sync trigger fires {{compose_window_ms}} ms before the proof-start cutoff",
        );
        return;
    };
    let composing = sync_compose_time(timing);
    let composing_ms = millis(composing);
    let min_ticket_ms = millis(MIN_TICKET_TIME);
    let ticket_timeout_ms = millis(ticket_timeout);
    timing!(
        composing_ms,
        ticket_timeout_ms,
        "each slot has {{live}} Live and {{future}} Future blocks; the Sync trigger fires {{compose_window_ms}} ms before the proof-start cutoff, which leaves {{composing_ms}} ms to the Sync block's compose deadline",
    );
    // A compose time of `needed` leaves the trigger at least that long before
    // the cutoff, which clears the WARN.
    if composing < ticket_timeout.saturating_add(MIN_TICKET_TIME) {
        let needed = SYNC_PREPARE_MARGIN + MIN_TICKET_TIME + ticket_timeout;
        let fix = timing_fix(timing, needed, true);
        event!(
            name: "eez.node.timing.ticket_timeout_over_compose_window",
            Level::WARN,
            event_name = "eez.node.timing.ticket_timeout_over_compose_window",
            composing_ms,
            ticket_timeout_ms,
            min_ticket_ms,
            needed_compose_time_ms = millis(needed),
            fix = fix.as_str(),
            "the Sync trigger leaves {{composing_ms}} ms to the Sync block's compose deadline, under EEZ_TICKET_TIMEOUT_MS={{ticket_timeout_ms}} plus the {{min_ticket_ms}} ms a rich Sync ticket needs, so a block ticket that takes its whole timeout just before a Sync trigger leaves no time for a rich Sync ticket; {{fix}}",
        );
    }
}

/// The single process's refusal of a `timing` whose Sync trigger fires at the
/// proof-start cutoff, where every Sync slot is deferred as late. Its fix
/// comes from [`timing_fix`].
fn check_compose_window(timing: RollupTiming) -> Result<(), TimingError> {
    if !timing.compose_window().is_zero() {
        return Ok(());
    }
    Err(TimingError(format!(
        "proof_time ({} ms) + submission_slack ({} ms) is a whole multiple of the L2 block time ({} ms) and compose_time is 0, so the Sync trigger fires at the proof-start cutoff and every Sync slot misses its L1 block; {}",
        millis(timing.proof_time()),
        millis(timing.submission_slack()),
        millis(timing.l2_block_time()),
        timing_fix(timing, Duration::from_millis(1), false),
    )))
}

/// How to clear what a compose time of `needed` clears, the single process's
/// or the sequencer's refusal of `timing` or the sequencer's WARN: set
/// `EEZ_COMPOSE_TIME_MS` to at least that when `timing` validates with it,
/// else lower what leaves it no room. With `ticket_timeout`, lowering
/// `EEZ_TICKET_TIMEOUT_MS` comes first.
fn timing_fix(timing: RollupTiming, needed: Duration, ticket_timeout: bool) -> String {
    let needed_ms = millis(needed);
    let fits =
        u32::try_from(needed_ms).is_ok_and(|ms| timing.with_compose_time(ms).validate().is_ok());
    let ticket = if ticket_timeout {
        "EEZ_TICKET_TIMEOUT_MS, "
    } else {
        ""
    };
    if !fits {
        return format!(
            "no EEZ_COMPOSE_TIME_MS fits this timing: lower {ticket}EEZ_PROOF_TIME_MS or EEZ_SUBMISSION_SLACK_MS"
        );
    }
    let set = format!(
        "set EEZ_COMPOSE_TIME_MS to at least {needed_ms} ms, or change EEZ_PROOF_TIME_MS or EEZ_SUBMISSION_SLACK_MS"
    );
    if ticket_timeout {
        format!("lower EEZ_TICKET_TIMEOUT_MS, or {set}")
    } else {
        set
    }
}

#[allow(clippy::too_many_lines)]
async fn launch_stack(builder: L2NodeBuilder, role: Role) -> eyre::Result<()> {
    event!(
        name: "eez.node.launching",
        Level::INFO,
        mode = role.name(),
        "launching eez {{mode}}",
    );

    warn_on_deprecated_env();
    let sync_mode = sync_mode_from_env()?;
    let sequencer_key = sequencer::sequencer_key_from_env()?;
    if sequencer_key.is_none() {
        event!(
            name: "eez.node.head_signer.disabled",
            Level::WARN,
            "EEZ_SEQUENCER_KEY not set; this sequencer does not sign heads",
        );
    }
    // Fail before launching either reth if no usable prover is configured.
    let proving = sequencer::proving_from_env()?;
    let (eez_registry, eezl2_address) = contracts_from_env()?;
    let l2_chain_id = builder.config().chain.chain().id();
    // The L1 chain spec, read without a node: the blob schedule and, where no
    // L1 is embedded, the L1 chain id the readiness gate checks.
    let l1_chain_spec = l1_embedded::chain_spec_from_env()?;
    // Read before the sequencer's ticket timeout, which must stay below a block.
    let timing = RollupTiming::from_env()?;
    // A single process launches its embedded L1 first: its state backs the
    // source-tx simulation, and it runs until this node shuts down. The held
    // pool exists before the L2 launch, whose pool filter reads it.
    let side: Side<ComposerStart, ComposeListener> = match &role {
        Role::Single => {
            check_compose_window(timing)?;
            let (l1, start) =
                ComposerStart::launch(eez_registry, eezl2_address, l2_chain_id).await?;
            l1.stop_with(builder.task_executor());
            Side::Local(start)
        }
        Role::Sequencer(_) => {
            // A Sync trigger that leaves a rich Sync ticket too little time
            // would have no composer compose a cross-chain block.
            check_sync_compose_time(timing).map_err(|error| {
                let fix = timing_fix(timing, SYNC_PREPARE_MARGIN + MIN_TICKET_TIME, false);
                eyre::eyre!("{error}; {fix}")
            })?;
            Side::Remote(
                compose_listener::bind_from_env(sequencer_key.as_ref(), timing.l2_block_time())
                    .await?,
            )
        }
    };
    log_timing(
        timing,
        match &side {
            Side::Local(_) => None,
            Side::Remote(listener) => Some(listener.ticket_timeout()),
        },
    );
    // The pool turns away the cross-chain user txs of the Sync blocks this
    // node drops: a composer side's held pool refuses them, else the
    // sequencer's own set, which its `RemoteComposers` fills.
    let (l1_source_chain_id, refusals, composer_info) = match &side {
        Side::Local(start) => (
            start.l1_chain_id,
            start.pool_refusals(),
            Some(start.info.clone()),
        ),
        Side::Remote(listener) => (
            l1_chain_spec.chain().id(),
            PoolRefusals::new(listener.refused.clone()),
            None,
        ),
    };
    let blob_da = eez_l1::config::blob_da_enabled()?;
    let rollup_config = RollupConfig::from_env(
        eez_evm::fee_collector(&builder.config().chain.genesis.config)?.unwrap_or_default(),
    )?;
    // Read before launch so a misconfiguration fails fast.
    let p2p_config = sequencer::p2p_config_from_env(
        l2_chain_id,
        rollup_config.rollup_id,
        sequencer_key.is_some(),
    )?;
    let handle = builder
        .node(EezNode::new(refusals))
        .extend_rpc_modules(move |ctx| match composer_info {
            Some(info) => composer_rpc::install_composer_rpc(ctx, info),
            None => Ok(()),
        })
        .launch_with_debug_capabilities()
        .await?;

    let chain_spec: Arc<_> = handle.node.chain_spec();
    let provider = handle.node.provider.clone();
    let payload_builder_handle = handle.node.payload_builder_handle.clone();
    let beacon_engine_handle = handle.node.add_ons_handle.beacon_engine_handle.clone();
    let task_executor = handle.node.task_executor.clone();
    let network = handle.node.network.clone();

    // Env reads come first so a bad L1 env fails at startup, not after a backfill.
    let settings = sequencer::Settings {
        sequencer_key,
        proving,
        blob_da,
        p2p_config,
        timing,
        submitter_config: SubmitterConfig::from_env(
            timing.l1_block_time(),
            timing.submission_slack(),
        )?,
        l1_watcher_config: L1WatcherConfig::from_env()?,
    };

    // EVM config feeds the manual Sync-block construction path
    // (build_sync_block → reth-evm BlockBuilder). Same chain spec
    // the engine uses, so blocks produced here pass validation
    // when reth ingests them via newPayload.
    let evm_config = eez_evm::EezEvmConfig::new_l2(chain_spec.clone())?;
    let shared = Shared {
        rollup_config,
        eez_registry,
        eezl2_address,
        l1_source_chain_id,
        chain_spec,
        provider,
        evm_config,
        l1_provider: l1_provider_from_env()?,
        task_executor,
    };
    let side = match side {
        Side::Local(start) => Side::Local(ComposerSide::bind(&start, &shared)?),
        Side::Remote(listener) => Side::Remote(listener),
    };

    // The committer reads reth's head, which a resumed backfill is still moving.
    wait_for_idle_engine(|| network.is_syncing()).await;
    let block_committer = BlockCommitterHandle::spawn_from_provider(
        &shared.provider,
        beacon_engine_handle,
        payload_builder_handle,
        Some(settings.witness_sender()),
    )?;

    // A sequencer's blocks come from the composers that follow it; when none
    // gives one, the sequencer builds it itself, from its own pool.
    let (side, handles) = match side {
        Side::Local(local) => {
            let (composer, block_builder) = local.build(&shared, &block_committer)?;
            let handles = ComposerHandles {
                composer,
                block_builder,
            };
            (Side::Local(local), handles)
        }
        Side::Remote(listener) => {
            let remote = listener.remote_composers(&shared, &block_committer, timing);
            let handles = ComposerHandles {
                composer: Arc::new(remote.clone()),
                block_builder: Arc::new(FallbackBuilder::new(
                    remote.clone(),
                    LocalBlockBuilder::new(
                        EthAttributesBuilder::new(Arc::clone(&shared.chain_spec))
                            .with_fee_recipient(shared.rollup_config.fee_recipient),
                        block_committer.clone(),
                    ),
                    Arc::new(shared.provider.clone()),
                    shared.evm_config.clone(),
                    shared.rollup_config.fee_recipient,
                    // ERROR once a whole L1 slot's blocks came from no composer.
                    timing.k(),
                    remote.composer_has_joined(),
                )),
            };
            (Side::Remote((listener, remote)), handles)
        }
    };
    let sequencer_side = sequencer::SequencerSide::build(
        &shared,
        &block_committer,
        handles,
        settings,
        l1_chain_spec,
        sync_mode,
    )
    .await?;

    let l1_reader = sequencer_side.submitter.reader();
    let probe = sync_mode.readiness_probe(sequencer_side.deploy_block);
    wait_for_l1_ready(&l1_reader, probe, shared.l1_source_chain_id).await?;
    if let Side::Local(local) = &side {
        local.validate_fronts().await?;
    }

    let l1_seed = boot(
        sync_mode,
        &shared.provider,
        &block_committer,
        &sequencer_side.deriver,
        &l1_reader,
        || network.num_connected_peers(),
        "composer",
    )
    .await?;
    sequencer::drop_unsettled_tail(
        &shared.provider,
        &block_committer,
        &sequencer_side.deriver,
        sequencer_side.l1_head.cursor(),
    )
    .await?;

    let shutdown = if let (Role::Sequencer(Some(replication)), Side::Remote((listener, remote))) =
        (role, &side)
    {
        Some(
            replication
                .start(SequencerContext {
                    chain_id: shared.chain_spec.chain().id(),
                    registry: shared.eez_registry,
                    rollup_id: shared.rollup_config.rollup_id,
                    genesis_hash: shared.chain_spec.genesis_hash(),
                    provider: shared.provider.clone(),
                    executor: shared.task_executor.clone(),
                    committer: block_committer.clone(),
                    batcher: sequencer_side.batcher.clone(),
                    deriver: sequencer_side.deriver.clone(),
                    l1_head: sequencer_side.l1_head.clone(),
                    reader: l1_reader.clone(),
                    composers: remote.clone(),
                    refused: listener.refused.clone(),
                })
                .await?,
        )
    } else {
        None
    };
    let signed_heads = sequencer_side.spawn(&shared, &block_committer, network, l1_seed)?;
    match side {
        Side::Local(local) => local.open_fronts(),
        Side::Remote((listener, remote)) => {
            let heads = signed_heads.expect("a sequencer serving composers has a key, so it signs");
            listener.spawn(&shared, timing, heads, remote)?;
        }
    }

    let result = handle.wait_for_node_exit().await;
    if let Some(shutdown) = shutdown {
        shutdown.await?;
    }
    result
}

/// The value of the environment variable `name`; `None` when it is unset.
///
/// # Errors
///
/// The value is not unicode.
fn optional_env(name: &str) -> eyre::Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(eyre::eyre!("{name} is not valid unicode")),
    }
}

/// `EEZ_REGISTRY_ADDRESS` and `EEZL2_ADDRESS`, both set by `deploy.sh`.
///
/// # Errors
///
/// Either is missing or not an address.
fn contracts_from_env() -> eyre::Result<(Address, Address)> {
    let read = |name: &str| -> eyre::Result<Address> {
        let raw =
            env::var(name).map_err(|_| eyre::eyre!("{name} is required (set by deploy.sh)"))?;
        Address::from_str(&raw).map_err(|e| eyre::eyre!("{name}={raw:?}: {e}"))
    };
    Ok((read("EEZ_REGISTRY_ADDRESS")?, read("EEZL2_ADDRESS")?))
}

/// The L1 RPC at `EEZ_L1_RPC_URL`: postBatch submission, the escrow read and
/// recovery's inbound nonce reads. It can differ from the embedded L1 the
/// composer simulates on; the e2e harness uses Anvil here.
///
/// # Errors
///
/// The variable is missing or not a URL.
fn l1_provider_from_env() -> eyre::Result<alloy_provider::RootProvider> {
    let url: reqwest::Url = env::var("EEZ_L1_RPC_URL")
        .map_err(|_| eyre::eyre!("EEZ_L1_RPC_URL required for L1 forwarding"))?
        .parse()
        .map_err(|e| eyre::eyre!("EEZ_L1_RPC_URL malformed: {e}"))?;
    Ok(alloy_provider::RootProvider::new_http(url))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The fix names a compose time only when the timing validates with it.
    #[test]
    fn timing_fix_names_a_compose_time_only_when_it_fits() {
        let rich_sync = SYNC_PREPARE_MARGIN + MIN_TICKET_TIME;
        for (timing, needed, ticket_timeout, fix) in [
            (
                RollupTiming::new(12_000, 2_000, 3_000, 900),
                rich_sync,
                false,
                "set EEZ_COMPOSE_TIME_MS to at least 300 ms, or change EEZ_PROOF_TIME_MS or EEZ_SUBMISSION_SLACK_MS",
            ),
            (
                RollupTiming::new(5_000, 1_000, 2_500, 1_300),
                rich_sync,
                false,
                "no EEZ_COMPOSE_TIME_MS fits this timing: lower EEZ_PROOF_TIME_MS or EEZ_SUBMISSION_SLACK_MS",
            ),
            (
                RollupTiming::new(4_000, 2_000, 1_000, 100),
                rich_sync + Duration::from_millis(1_500),
                true,
                "no EEZ_COMPOSE_TIME_MS fits this timing: lower EEZ_TICKET_TIMEOUT_MS, EEZ_PROOF_TIME_MS or EEZ_SUBMISSION_SLACK_MS",
            ),
        ] {
            assert_eq!(
                timing_fix(timing, needed, ticket_timeout),
                fix,
                "{timing:?}"
            );
        }
    }

    /// A Sync trigger at the proof-start cutoff is refused with the fix that
    /// clears it, and the timing that fix names starts.
    #[test]
    fn a_trigger_at_the_cutoff_is_refused() {
        let at_the_cutoff = RollupTiming::new(12_000, 2_000, 1_900, 100);
        let full = RollupTiming::new(4_000, 2_000, 1_900, 100);
        for (timing, fix) in [
            (at_the_cutoff, "set EEZ_COMPOSE_TIME_MS to at least 1 ms"),
            (full, "no EEZ_COMPOSE_TIME_MS fits this timing"),
        ] {
            let error = check_compose_window(timing).unwrap_err().to_string();
            assert!(error.contains(fix), "{error}");
        }
        check_compose_window(at_the_cutoff.with_compose_time(1)).unwrap();
    }
}
