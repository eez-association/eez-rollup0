//! The composer side: the embedded L1, the held pool and the L2 pool's
//! filter, `eez_composerInfo`, the cross-chain fronts, the simulation
//! clients, the [`LocalComposer`] and the [`LocalBlockBuilder`]. A single
//! process hands the sequencer side only [`ComposerHandles`]; the composer
//! role hands its composer and builder to the block producer. Everything else
//! it shares is the node's [`Shared`] handles.

use std::{
    collections::HashMap,
    env,
    str::FromStr,
    sync::{Arc, atomic::AtomicBool},
};

use alloy_consensus::Header;
use alloy_eips::Encodable2718;
use alloy_primitives::Address;
use eez_composer::composer::CrossChainWiring;
use eez_composer::{
    Composer, FinalitySweep, HeldPool, LocalChainClient, LocalComposer, RollupPool, finalized_moves,
};
use eez_driver::{BlockBuilder, BlockCommitterHandle, EthAttributesBuilder, LocalBlockBuilder};
use eez_engine::EezEngineTypes;
use eez_node_common::PoolRefusals;
use eez_protocol::rollup_id::RollupId;
use reth_chain_state::ForkChoiceSubscriptions;
use reth_storage_api::{
    BlockIdReader, BlockReader, HeaderProvider, StateProviderFactory, TransactionsProvider,
};
use tracing::{Level, event};

use crate::l1_embedded::{self, EmbeddedL1, L1Node, SubscribeFinalized};
use crate::{Shared, composer_rpc, ingress};

/// What `eez_composerInfo` serves: this composer's contracts and networks.
pub(crate) fn composer_info(
    eez_registry: Address,
    eezl2_address: Address,
    l1_source_chain_id: u64,
    l2_chain_id: u64,
) -> eyre::Result<composer_rpc::ComposerInfo> {
    Ok(composer_rpc::ComposerInfo::new(
        composer_rpc::ComposerContracts {
            registry: eez_registry,
            rollup_manager: optional_address_from_env("EEZ_ROLLUP_MANAGER_ADDRESS")?,
            l1_bridge_sender: optional_address_from_env("EEZ_L1_BRIDGE_SENDER")?,
            l2_predeploy: eezl2_address,
            l2_bridge_receiver: optional_address_from_env("EEZ_L2_BRIDGE_RECEIVER")?,
        },
        composer_rpc::SupportedNetworks {
            eez_l1: l1_source_chain_id,
            eez_l2: l2_chain_id,
        },
    ))
}

fn optional_address_from_env(name: &str) -> eyre::Result<Option<Address>> {
    match env::var(name) {
        Ok(value) => Address::from_str(value.trim())
            .map(Some)
            .map_err(|err| eyre::eyre!("{name}: {err}")),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(err) => Err(eyre::eyre!("{name}: {err}")),
    }
}

/// What the composer side has before the L2 node launches: the embedded L1's
/// entry client its simulations run on and its finalized block, the held pool
/// the L2 pool's filter reads, and what `eez_composerInfo` serves.
pub(crate) struct ComposerStart {
    /// The embedded L1's chain id.
    pub(crate) l1_chain_id: u64,
    l1_entry_client: Arc<LocalChainClient>,
    l1_finalized_moves: SubscribeFinalized,
    pub(crate) held_pool: Arc<HeldPool>,
    pub(crate) info: composer_rpc::ComposerInfo,
    l1_rollup_id: RollupId,
}

impl ComposerStart {
    /// Launches the embedded L1, which runs as long as the returned node
    /// lives, and opens an empty held pool.
    ///
    /// # Errors
    ///
    /// `EEZ_L1_ROLLUP_ID` or a composer-info address is malformed, or the
    /// embedded L1 fails to launch.
    pub(crate) async fn launch(
        eez_registry: Address,
        eezl2_address: Address,
        l2_chain_id: u64,
    ) -> eyre::Result<(L1Node, Self)> {
        let l1_rollup_id = RollupId(read_l1_rollup_id()?);
        let EmbeddedL1 {
            node,
            chain_spec,
            entry_client,
            finalized_moves,
        } = l1_embedded::launch(l1_rollup_id, eez_registry).await?;
        let l1_chain_id = chain_spec.chain().id();
        let info = composer_info(eez_registry, eezl2_address, l1_chain_id, l2_chain_id)?;
        let start = Self {
            l1_chain_id,
            l1_entry_client: entry_client,
            l1_finalized_moves: finalized_moves,
            held_pool: Arc::new(HeldPool::new()),
            info,
            l1_rollup_id,
        };
        Ok((node, start))
    }

    /// What the L2 pool turns away: the cross-chain txs the held pool holds,
    /// in any state, or refused.
    pub(crate) fn pool_refusals(&self) -> PoolRefusals {
        let held = Arc::clone(&self.held_pool);
        PoolRefusals::new(self.held_pool.refused()).with_held(move |hash| held.contains(hash))
    }
}

/// What the composer side gives the sequencer side.
pub(crate) struct ComposerHandles {
    /// Composes rich Sync blocks and carries out recovery's charges.
    pub(crate) composer: Arc<dyn Composer>,
    /// Builds the Live, Future and plain Sync blocks.
    pub(crate) block_builder: Arc<dyn BlockBuilder<EezEngineTypes>>,
}

/// The composer side: its simulation clients and its cross-chain fronts,
/// bound before the sync and L1 waits; [`Self::build`] adds the composer, the
/// block builder and the finality sweep once the committer is up.
pub(crate) struct ComposerSide {
    held_pool: Arc<HeldPool>,
    l1_rollup_id: RollupId,
    l1_entry_client: Arc<LocalChainClient>,
    l1_finalized_moves: SubscribeFinalized,
    l2_entry_client: Arc<LocalChainClient>,
    /// Each front's upstream, with the chain id it must serve.
    xchain_checks: Vec<(u64, alloy_provider::RootProvider)>,
    /// Submissions are refused until [`Self::open_fronts`].
    xchain_ready: Arc<AtomicBool>,
}

impl ComposerSide {
    /// Opens the L2 entry client and binds the cross-chain fronts of `start`.
    ///
    /// Bind before the sync and L1 waits, so a restarted node answers
    /// "starting up" instead of resetting the connection. Submissions are
    /// refused until catch-up completes and the watcher owns subsequent
    /// blocks. The upstream chain-id checks run after the L1 readiness gate,
    /// in [`Self::validate_fronts`].
    ///
    /// # Errors
    ///
    /// A front's port or upstream URL is missing or malformed.
    pub(crate) fn bind<P>(start: &ComposerStart, shared: &Shared<P>) -> eyre::Result<Self>
    where
        P: StateProviderFactory
            + HeaderProvider<Header = Header>
            + BlockIdReader
            + Clone
            + Send
            + Sync
            + 'static,
    {
        // L2 ENTRY client (follower's provider/dialect, but
        // Role::Entry) — the follower client errors `Unavailable` for
        // the outbound source-sim `simulate_and_resolve_recorded_for`.
        let l2_entry_client = LocalChainClient::new_entry(
            shared.provider.clone(),
            shared.evm_config.clone(),
            RollupId(shared.rollup_config.rollup_id),
            shared.eezl2_address,
            eez_protocol::ChainDialect::EvmL2Style,
        );

        let ComposerStart {
            l1_entry_client,
            l1_finalized_moves,
            held_pool,
            info,
            l1_rollup_id,
            ..
        } = start;
        let front_composer_info = Arc::new(serde_json::to_value(info)?);
        let l2_source_chain_id = shared.chain_spec.chain().id();
        let xchain_ready = Arc::new(AtomicBool::new(false));
        let mut xchain_checks = Vec::new();
        for spec in xchain_front_specs(shared.l1_source_chain_id, l2_source_chain_id) {
            let (port, url, parsed) = read_xchain_front_config(spec.port_env, spec.url_env)?;
            let validation_provider = alloy_provider::RootProvider::new_http(parsed);
            xchain_checks.push((spec.expected_source_chain_id, validation_provider.clone()));
            let pool = Arc::clone(held_pool);
            let ready = Arc::clone(&xchain_ready);
            let cap_source = match spec.direction {
                eez_composer::Direction::Inbound => Arc::clone(l1_entry_client),
                eez_composer::Direction::Outbound => Arc::clone(&l2_entry_client),
            };
            let tx_gas_limit_cap: ingress::TxGasLimitCapResolver =
                Arc::new(move || cap_source.current_declared_tx_gas_limit_cap());
            let front_info = Arc::clone(&front_composer_info);
            shared
                .task_executor
                .spawn_critical_task(spec.task, async move {
                    ingress::run_cross_chain_front(
                        port,
                        url,
                        spec.direction,
                        pool,
                        validation_provider,
                        spec.expected_source_chain_id,
                        tx_gas_limit_cap,
                        ready,
                        front_info,
                    )
                    .await
                    .unwrap_or_else(|e| panic!("configured cross-chain front exited: {e:#}"));
                });
        }

        Ok(Self {
            held_pool: Arc::clone(held_pool),
            l1_rollup_id: *l1_rollup_id,
            l1_entry_client: Arc::clone(l1_entry_client),
            l1_finalized_moves: Arc::clone(l1_finalized_moves),
            l2_entry_client,
            xchain_checks,
            xchain_ready,
        })
    }

    /// Builds the [`LocalComposer`] over the held pool and the embedded L1,
    /// and the [`LocalBlockBuilder`] on `block_committer`; the held pool reads
    /// the canonical L2 chain from now on, and the [`FinalitySweep`] drops
    /// its txs as the finalized blocks of the embedded L1 and the L2 move.
    ///
    /// # Errors
    ///
    /// `EEZ_ROLLUP_ID` collides with `EEZ_L1_ROLLUP_ID`, or the L2 system
    /// transaction gas limit exceeds the active transaction gas limit cap.
    #[allow(clippy::type_complexity)]
    pub(crate) fn build<P>(
        &self,
        shared: &Shared<P>,
        block_committer: &BlockCommitterHandle<EezEngineTypes>,
    ) -> eyre::Result<(Arc<LocalComposer<P>>, Arc<dyn BlockBuilder<EezEngineTypes>>)>
    where
        P: BlockReader<Header = Header>
            + StateProviderFactory
            + HeaderProvider<Header = Header>
            + BlockIdReader
            + ForkChoiceSubscriptions<Header = Header>
            + Clone
            + Send
            + Sync
            + 'static,
        <P as TransactionsProvider>::Transaction: Encodable2718,
    {
        let rollup_id = shared.rollup_config.rollup_id;
        let l1_rollup_id = self.l1_rollup_id;
        let l2_rollup_id_typed = RollupId(rollup_id);
        let eez_registry = shared.eez_registry;
        let eezl2_address = shared.eezl2_address;

        let canonical = shared.provider.clone();
        self.held_pool.read_canonical_chain(Box::new(move |number| {
            match canonical.block_hash(number) {
                Ok(hash) => hash,
                Err(error) => {
                    event!(
                        name: "eez.composer.held.canonical_read_failed",
                        Level::WARN,
                        event_name = "eez.composer.held.canonical_read_failed",
                        number,
                        %error,
                        "cannot read the canonical L2 block at #{{number}}: {{error}}",
                    );
                    None
                }
            }
        }));
        let rollup_pool = RollupPool {
            config: shared.rollup_config.clone(),
            l2_provider: Arc::new(shared.provider.clone()),
            held_pool: Arc::clone(&self.held_pool),
        };
        let mut pools = HashMap::with_capacity(1);
        pools.insert(rollup_id, rollup_pool);

        // Build the cross-chain composer over the mandatory embedded L1.
        use eez_protocol::{ProxyLookupConfig, TargetConfig};

        let entry_client_view: Arc<dyn eez_protocol::executor::ChainClient + Send + Sync> =
            self.l1_entry_client.clone();

        // L2 follower — EvmL2Style. Its dispatch contract is the
        // `EEZL2` predeploy, whose inherited `authorizedProxies`
        // mapping occupies slot 0.
        let l2_follower = LocalChainClient::new_follower(
            shared.provider.clone(),
            shared.evm_config.clone(),
            l2_rollup_id_typed,
            eezl2_address,
            eez_protocol::ChainDialect::EvmL2Style,
        );
        let l2_follower_view: std::sync::Arc<
            dyn eez_protocol::executor::ChainClient + Send + Sync,
        > = l2_follower;

        let entry_cfg = TargetConfig {
            proxy_lookup: ProxyLookupConfig {
                contract_address: eez_registry,
                authorized_proxies_slot: eez_protocol::ChainDialect::EvmL1Style.proxy_lookup_slot(),
            },
            dialect: eez_protocol::ChainDialect::EvmL1Style,
        };
        let l2_follower_cfg = TargetConfig {
            proxy_lookup: ProxyLookupConfig {
                contract_address: eezl2_address,
                authorized_proxies_slot: eez_protocol::ChainDialect::EvmL2Style.proxy_lookup_slot(),
            },
            dialect: eez_protocol::ChainDialect::EvmL2Style,
        };

        let mut wired_rollups = std::collections::HashMap::new();
        wired_rollups.insert(l1_rollup_id, (entry_client_view, entry_cfg));
        // A colliding id would silently overwrite the L1 entry
        // registration (EEZ_L1_ROLLUP_ID defaults to 0).
        if wired_rollups
            .insert(l2_rollup_id_typed, (l2_follower_view, l2_follower_cfg))
            .is_some()
        {
            return Err(eyre::eyre!(
                "duplicate rollup id {l2_rollup_id_typed}: EEZ_ROLLUP_ID collides \
                     with EEZ_L1_ROLLUP_ID; the L2 follower registration would \
                     overwrite the L1 entry"
            ));
        }
        // CrossChainExecCtx: the L2 addresses needed to wrap
        // EvmComposer's `(load_table, execute)` calldata pairs
        // into unsigned native L2 system txs at Sync-slot time,
        // and the L1 RPC where the drain reads the rollup's escrow.
        let exec_ctx = Arc::new(eez_composer::CrossChainExecCtx {
            eezl2_address,
            l2_chain_id: shared.chain_spec.chain().id(),
            l1_provider: shared.l1_provider.clone(),
            eez_registry,
        });
        event!(
            name: "eez.node.evm_composer.ready",
            Level::INFO,
            l1_rollup_id = l1_rollup_id.0,
            l2_rollup_id = rollup_id,
            eez_registry = %eez_registry,
            %eezl2_address,
            "cross-chain composer constructed (L1 entry + L2 follower)",
        );
        let cross_chain = CrossChainWiring {
            entry_rollup_id: l1_rollup_id,
            rollups: wired_rollups,
            exec_ctx,
            local: eez_composer::LocalComposeClients {
                l1_entry: Arc::clone(&self.l1_entry_client),
                l2_entry: Arc::clone(&self.l2_entry_client),
            },
        };
        let composer = Arc::new(LocalComposer::new(
            pools,
            shared.evm_config.clone(),
            cross_chain,
        ));
        let attributes = EthAttributesBuilder::new(shared.chain_spec.clone())
            .with_fee_recipient(shared.rollup_config.fee_recipient);
        let block_builder: Arc<dyn BlockBuilder<EezEngineTypes>> =
            Arc::new(LocalBlockBuilder::new(attributes, block_committer.clone()));

        if let Some(cap) = self
            .l2_entry_client
            .current_declared_tx_gas_limit_cap()
            .map_err(|error| eyre::eyre!("resolve active L2 declared gas cap: {error}"))?
            && eez_primitives::SYSTEM_TX_GAS_CAP > cap
        {
            return Err(eyre::eyre!(
                "L2 system transaction gas limit {} exceeds the active transaction gas limit cap {cap}",
                eez_primitives::SYSTEM_TX_GAS_CAP,
            ));
        }

        // One sweep per rollup, over its held pool and its L2.
        let sweep = FinalitySweep::new(
            rollup_id,
            Arc::clone(&self.held_pool),
            self.l1_entry_client.chain_provider(),
            self.l2_entry_client.chain_provider(),
        );
        let l1_moves = (self.l1_finalized_moves)();
        let l2_moves = finalized_moves(&shared.provider);
        shared
            .task_executor
            .spawn_critical_task("eez-held-sweep", sweep.run(l1_moves, l2_moves));

        Ok((composer, block_builder))
    }

    /// Checks that each front's upstream serves the chain it fronts.
    ///
    /// # Errors
    ///
    /// An upstream is unreachable or serves another chain.
    pub(crate) async fn validate_fronts(&self) -> eyre::Result<()> {
        for (expected_chain_id, provider) in &self.xchain_checks {
            ingress::validate_cross_chain_front(provider, *expected_chain_id).await?;
        }
        Ok(())
    }

    /// Lets the fronts accept submissions.
    pub(crate) fn open_fronts(&self) {
        self.xchain_ready
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Read the L1 rollup id from env. Defaults to `0` to match the bridge
/// E2E fixture's `MAINNET_ROLLUP_ID` only when the variable is absent.
pub(crate) fn read_l1_rollup_id() -> eyre::Result<u64> {
    match env::var("EEZ_L1_ROLLUP_ID") {
        Ok(raw) => parse_l1_rollup_id(Some(&raw)),
        Err(env::VarError::NotPresent) => parse_l1_rollup_id(None),
        Err(env::VarError::NotUnicode(_)) => {
            Err(eyre::eyre!("EEZ_L1_ROLLUP_ID contains non-UTF-8 bytes"))
        }
    }
}

fn parse_l1_rollup_id(raw: Option<&str>) -> eyre::Result<u64> {
    let Some(raw) = raw else {
        return Ok(0);
    };
    raw.trim()
        .parse::<u64>()
        .map_err(|e| eyre::eyre!("EEZ_L1_ROLLUP_ID={raw:?} malformed: {e}"))
}

#[derive(Debug, Clone, Copy)]
struct XchainFrontSpec {
    port_env: &'static str,
    url_env: &'static str,
    direction: eez_composer::Direction,
    task: &'static str,
    expected_source_chain_id: u64,
}

fn xchain_front_specs(l1_chain_id: u64, l2_chain_id: u64) -> [XchainFrontSpec; 2] {
    [
        XchainFrontSpec {
            port_env: "EEZ_L1_XCHAIN_PORT",
            url_env: "EEZ_L1_RPC_URL",
            direction: eez_composer::Direction::Inbound,
            task: "eez-l1-xchain-front",
            expected_source_chain_id: l1_chain_id,
        },
        XchainFrontSpec {
            port_env: "EEZ_L2_XCHAIN_PORT",
            url_env: "EEZ_L2_RPC_URL",
            direction: eez_composer::Direction::Outbound,
            task: "eez-l2-xchain-front",
            expected_source_chain_id: l2_chain_id,
        },
    ]
}

fn read_xchain_front_config(
    port_env: &str,
    url_env: &str,
) -> eyre::Result<(u16, String, reqwest::Url)> {
    let port = match env::var(port_env) {
        Ok(value) => Some(value),
        Err(env::VarError::NotPresent) => None,
        Err(err) => return Err(eyre::eyre!("{port_env} is not valid unicode: {err}")),
    };
    let url = match env::var(url_env) {
        Ok(value) => Some(value),
        Err(env::VarError::NotPresent) => None,
        Err(err) => return Err(eyre::eyre!("{url_env} is not valid unicode: {err}")),
    };
    parse_xchain_front_config(port_env, url_env, port.as_deref(), url.as_deref())
}

fn parse_xchain_front_config(
    port_env: &str,
    url_env: &str,
    port: Option<&str>,
    url: Option<&str>,
) -> eyre::Result<(u16, String, reqwest::Url)> {
    let port_raw = port.ok_or_else(|| eyre::eyre!("{port_env} is required in composer mode"))?;
    let port = port_raw
        .parse::<u16>()
        .map_err(|err| eyre::eyre!("{port_env}={port_raw:?} malformed: {err}"))?;
    let Some(url_raw) = url else {
        return Err(eyre::eyre!("{port_env} is set but {url_env} is missing"));
    };
    let parsed = url_raw
        .parse::<reqwest::Url>()
        .map_err(|err| eyre::eyre!("{url_env}={url_raw:?} malformed: {err}"))?;
    Ok((port, url_raw.to_string(), parsed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn l1_rollup_id_defaults_only_when_absent() {
        assert_eq!(parse_l1_rollup_id(None).unwrap(), 0);
        assert_eq!(parse_l1_rollup_id(Some(" 7 ")).unwrap(), 7);
        let err = parse_l1_rollup_id(Some("1o")).unwrap_err().to_string();
        assert!(err.contains("EEZ_L1_ROLLUP_ID=\"1o\" malformed"));
    }

    #[test]
    fn xchain_front_missing_port_fails_fast() {
        let err = parse_xchain_front_config("PORT", "URL", None, Some("http://127.0.0.1:8545"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("PORT is required in composer mode"));
    }

    #[test]
    fn xchain_front_malformed_port_fails_fast() {
        let err =
            parse_xchain_front_config("PORT", "URL", Some("not-a-port"), Some("http://127.0.0.1"))
                .unwrap_err()
                .to_string();
        assert!(err.contains("PORT=\"not-a-port\" malformed"));
    }

    #[test]
    fn xchain_front_missing_upstream_fails_fast() {
        let err = parse_xchain_front_config("PORT", "URL", Some("8546"), None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("PORT is set but URL is missing"));
    }

    #[test]
    fn xchain_front_malformed_upstream_fails_fast() {
        let err = parse_xchain_front_config("PORT", "URL", Some("8546"), Some("not a url"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("URL=\"not a url\" malformed"));
    }

    #[test]
    fn xchain_front_valid_config_is_returned() {
        let (port, url, parsed) =
            parse_xchain_front_config("PORT", "URL", Some("8546"), Some("http://127.0.0.1:8545"))
                .expect("valid config");

        assert_eq!(port, 8546);
        assert_eq!(url, "http://127.0.0.1:8545");
        assert_eq!(parsed.as_str(), "http://127.0.0.1:8545/");
    }

    #[test]
    fn xchain_front_specs_assign_source_chain_ids() {
        let specs = xchain_front_specs(31_337, 90_210);

        assert_eq!(specs[0].port_env, "EEZ_L1_XCHAIN_PORT");
        assert_eq!(specs[0].direction, eez_composer::Direction::Inbound);
        assert_eq!(specs[0].expected_source_chain_id, 31_337);

        assert_eq!(specs[1].port_env, "EEZ_L2_XCHAIN_PORT");
        assert_eq!(specs[1].direction, eez_composer::Direction::Outbound);
        assert_eq!(specs[1].expected_source_chain_id, 90_210);
    }
}
