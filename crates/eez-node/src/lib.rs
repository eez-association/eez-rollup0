//! Launcher for the production eez Composer node.
//!
//! Wraps reth with our composer stack: reth provides the EVM, storage,
//! networking, RPC, and engine; we provide block production
//! (Sequencer + Scheduler), L1 anchoring (`L1Watcher` + Deriver), and
//! batch submission (Composer umbrella).
//!
//! The stack is cut in two sides that talk only through the `Composer` and
//! `BlockBuilder` traits: `composer` (held pool, fronts, composition, block
//! building) and `sequencer` (commit, L1, batching, proving, posting,
//! recovery). `launch_composer` starts both in order and hands each the
//! `Shared` handles of the one L2 reth and L1 this process runs.
//!
mod bundle_rpc;
mod composer;
mod composer_rpc;
mod head_signer;
mod ingress;
mod l1_embedded;
mod sequencer;
mod witness_source;

use std::{env, str::FromStr, sync::Arc};

use alloy_primitives::Address;
use eez_composer::{HeldPool, RollupConfig};
use eez_driver::{BlockCommitterHandle, RollupTiming};
use eez_l1::{L1WatcherConfig, SubmitterConfig};
use eez_node_common::EezNode;
use eez_node_common::{
    L2NodeBuilder, NoRoleArgs, boot, node_cli, sync_mode_from_env, wait_for_idle_engine,
    wait_for_l1_ready, warn_on_deprecated_env,
};
use eez_protocol::rollup_id::RollupId;
use reth_network::{NetworkInfo as _, PeersInfo as _};
use tracing::{Level, event};

/// Launch a production composer node.
pub fn run_composer() -> eyre::Result<()> {
    node_cli::<NoRoleArgs>()?.run(launch_composer)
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
    /// The embedded L1's chain id.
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

#[allow(clippy::too_many_lines)]
async fn launch_composer(builder: L2NodeBuilder, _ext: NoRoleArgs) -> eyre::Result<()> {
    event!(
        name: "eez.node.launching",
        Level::INFO,
        mode = "composer",
        "launching eez composer",
    );

    warn_on_deprecated_env();
    let sync_mode = sync_mode_from_env()?;
    let sequencer_key = sequencer::sequencer_key_from_env()?;
    if sequencer_key.is_none() {
        event!(
            name: "eez.node.head_signer.disabled",
            Level::WARN,
            "EEZ_SEQUENCER_KEY not set; this composer does not sign heads",
        );
    }
    // Fail before launching either reth if no usable prover is configured.
    let proving = sequencer::proving_from_env()?;
    let eez_registry: Address =
        Address::from_str(&env::var("EEZ_REGISTRY_ADDRESS").map_err(|_| {
            eyre::eyre!(
                "EEZ_REGISTRY_ADDRESS required for the cross-chain composer (set by deploy.sh)"
            )
        })?)?;
    let eezl2_address: Address = Address::from_str(&env::var("EEZL2_ADDRESS").map_err(|_| {
        eyre::eyre!("EEZL2_ADDRESS required for the cross-chain composer (set by deploy.sh)")
    })?)?;
    // The embedded L1 launches first: its state backs the source-tx
    // simulation. `_l1_node` holds its handle until this function returns,
    // after the L2 node exits: dropping it would stop the embedded L1's RPC
    // and engine-API servers.
    let l1_rollup_id = RollupId(composer::read_l1_rollup_id()?);
    let l1_embedded::EmbeddedL1 {
        node: _l1_node,
        chain_spec: l1_chain_spec,
        entry_client: l1_entry_client,
    } = l1_embedded::launch(l1_rollup_id, eez_registry).await?;

    // L2 reth. Beyond the timestamp and the fee recipient its payload
    // attributes give, `EezPayloadBuilder` takes a block's attributes from
    // `eez_driver::next_block_attributes`, as the Deriver's replay does, so
    // both yield identical headers.
    let l1_source_chain_id = l1_chain_spec.chain().id();
    let l2_chain_id = builder.config().chain.chain().id();
    let blob_da = eez_l1::config::blob_da_enabled()?;
    let composer_info =
        composer::composer_info(eez_registry, eezl2_address, l1_source_chain_id, l2_chain_id)?;
    let front_composer_info = Arc::new(serde_json::to_value(&composer_info)?);
    let rollup_config = RollupConfig::from_env(
        eez_evm::fee_collector(&builder.config().chain.genesis.config)?.unwrap_or_default(),
    )?;
    // Read before launch so a misconfiguration fails fast.
    let p2p_config = sequencer::p2p_config_from_env(
        l2_chain_id,
        rollup_config.rollup_id,
        sequencer_key.is_some(),
    )?;
    // Before launch: the L2 pool turns away the cross-chain txs this pool holds
    // or refused.
    let held_pool = Arc::new(HeldPool::new());
    let handle = builder
        .node(EezNode::new(composer::pool_refusals(&held_pool)))
        .extend_rpc_modules(move |ctx| {
            composer_rpc::install_composer_rpc(ctx, composer_info.clone())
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
        timing: RollupTiming::from_env()?,
        submitter_config: SubmitterConfig::from_env()?,
        l1_watcher_config: L1WatcherConfig::from_env()?,
    };

    // EVM config feeds the manual Sync-block construction path
    // (build_sync_block → reth-evm BlockBuilder). Same chain spec
    // the engine uses, so blocks produced here pass validation
    // when reth ingests them via newPayload.
    let evm_config = eez_evm::EezEvmConfig::new_l2(chain_spec.clone())?;

    // The L1 RPC for postBatch submission, the escrow read and recovery's
    // inbound nonce reads. This can differ from the embedded L1 used for local
    // source simulation (the E2E harness deliberately uses Anvil here).
    let l1_rpc_url: reqwest::Url = env::var("EEZ_L1_RPC_URL")
        .map_err(|_| eyre::eyre!("EEZ_L1_RPC_URL required for L1 forwarding"))?
        .parse()
        .map_err(|e| eyre::eyre!("EEZ_L1_RPC_URL malformed: {e}"))?;
    let shared = Shared {
        rollup_config,
        eez_registry,
        eezl2_address,
        l1_source_chain_id,
        chain_spec,
        provider,
        evm_config,
        l1_provider: alloy_provider::RootProvider::new_http(l1_rpc_url),
        task_executor,
    };
    let composer_side = composer::ComposerSide::bind(
        &shared,
        held_pool,
        l1_rollup_id,
        l1_entry_client,
        front_composer_info,
    )?;

    // The committer reads reth's head, which a resumed backfill is still moving.
    wait_for_idle_engine(|| network.is_syncing()).await;
    let block_committer = BlockCommitterHandle::spawn_from_provider(
        &shared.provider,
        beacon_engine_handle,
        payload_builder_handle,
        Some(settings.witness_sender()),
    )?;

    let handles = composer_side.build(&shared, &block_committer)?;
    // Blob posting uses the fork schedule of the embedded L1.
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
    composer_side.validate_fronts().await?;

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
        sequencer_side.l1_head.cursor(),
    )
    .await?;

    sequencer_side.spawn(&shared, &block_committer, network, l1_seed)?;
    composer_side.open_fronts();

    handle.wait_for_node_exit().await
}
