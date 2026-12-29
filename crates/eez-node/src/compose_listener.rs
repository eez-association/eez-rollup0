//! `compose.v1` on the sequencer: the composers that follow this node's chain
//! subscribe to its signed heads, fetch blocks from it and answer its tickets.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use alloy_primitives::Address;
use alloy_signer_local::PrivateKeySigner;
use eez_compose_rpc::{ComposeConfig, ComposeServer, LinkSecurity, RemoteComposers, ServerTls};
use eez_driver::{
    BlockCommitterHandle, IntervalDataLimit, MIN_TICKET_TIME, RefusedTxs, RollupTiming, SystemClock,
};
use eez_engine::EezEngineTypes;
use eez_seq_sig::Envelope;
use reth_storage_api::BlockReader;
use tokio::{net::TcpListener, sync::watch};
use tracing::{Level, event};

use crate::{Shared, link_tls, optional_env};

/// How long the sequencer waits for a composer's block by default.
const DEFAULT_TICKET_TIMEOUT: Duration = Duration::from_millis(500);

/// What the sequencer serves its composers from: where they subscribe and the
/// TLS they speak there, the signer of the heads they follow, how long a
/// ticket waits, and the txs its pool refuses, which its `RemoteComposers`
/// fills.
#[derive(Debug)]
pub(crate) struct ComposeListener {
    listener: TcpListener,
    tls: Option<ServerTls>,
    sequencer: Address,
    ticket_timeout: Duration,
    pub(crate) refused: RefusedTxs,
}

/// Binds `EEZ_COMPOSE_LISTEN`, with mutual TLS when the `EEZ_COMPOSE_TLS_*`
/// files are set, and reads `EEZ_TICKET_TIMEOUT_MS`, which must be below
/// `l2_block_time`, as a stuck composer costs every block that timeout, and
/// at least [`MIN_TICKET_TIME`], the least time a ticket is given. Composers
/// follow only signed heads, so `key` (`EEZ_SEQUENCER_KEY`) is required.
///
/// # Errors
///
/// A variable is unset or malformed, the ticket timeout is under
/// [`MIN_TICKET_TIME`] or not below the L2 block time, the key is missing,
/// some but not all TLS files are set or one is unusable, or the address
/// cannot be bound.
pub(crate) async fn bind_from_env(
    key: Option<&PrivateKeySigner>,
    l2_block_time: Duration,
) -> eyre::Result<ComposeListener> {
    let raw = optional_env("EEZ_COMPOSE_LISTEN")?.ok_or_else(|| {
        eyre::eyre!("EEZ_COMPOSE_LISTEN is required: the address composers subscribe on")
    })?;
    let addr: SocketAddr = raw
        .trim()
        .parse()
        .map_err(|e| eyre::eyre!("EEZ_COMPOSE_LISTEN={raw:?} is not a socket address: {e}"))?;
    let sequencer = key.map(PrivateKeySigner::address).ok_or_else(|| {
        eyre::eyre!(
            "EEZ_SEQUENCER_KEY is required: composers follow only the heads this sequencer signs"
        )
    })?;
    let ticket_timeout = match optional_env("EEZ_TICKET_TIMEOUT_MS")? {
        None => DEFAULT_TICKET_TIMEOUT,
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(ms) => Duration::from_millis(ms),
            Err(_) => eyre::bail!("EEZ_TICKET_TIMEOUT_MS={raw:?} is not a number of milliseconds"),
        },
    };
    if ticket_timeout < MIN_TICKET_TIME {
        eyre::bail!(
            "EEZ_TICKET_TIMEOUT_MS={} is under {} ms, the least time a ticket is given",
            ticket_timeout.as_millis(),
            MIN_TICKET_TIME.as_millis()
        );
    }
    if ticket_timeout >= l2_block_time {
        eyre::bail!(
            "EEZ_TICKET_TIMEOUT_MS={} must be below the L2 block time, EEZ_L2_BLOCK_TIME_MS={}",
            ticket_timeout.as_millis(),
            l2_block_time.as_millis()
        );
    }
    let tls = link_tls::files_from_env(link_tls::SEQUENCER)?
        .map(|files| ServerTls::load(&files))
        .transpose()
        .map_err(|e| eyre::eyre!("compose.v1 TLS: {e}"))?;
    let link = if tls.is_some() {
        LinkSecurity::MutualTls
    } else {
        LinkSecurity::Plaintext
    };
    if tls.is_none() && !addr.ip().is_loopback() {
        event!(
            name: "eez.node.compose_listen.not_loopback",
            Level::WARN,
            event_name = "eez.node.compose_listen.not_loopback",
            %addr,
            "compose.v1 is plaintext and unauthenticated; {{addr}} is reachable beyond this host",
        );
    }
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| eyre::eyre!("EEZ_COMPOSE_LISTEN: binding {addr}: {e}"))?;
    event!(
        name: "eez.node.compose_listen.bound",
        Level::INFO,
        event_name = "eez.node.compose_listen.bound",
        %addr,
        %link,
        "composers subscribe on {{addr}} over {{link}}",
    );
    Ok(ComposeListener {
        listener,
        tls,
        sequencer,
        ticket_timeout,
        refused: RefusedTxs::default(),
    })
}

impl ComposeListener {
    /// How long a Live, Future or plain Sync ticket waits for its answers.
    pub(crate) const fn ticket_timeout(&self) -> Duration {
        self.ticket_timeout
    }

    /// The composers this sequencer asks for its blocks, whose answers it
    /// imports through `block_committer`. Their inbound L1 txs must name no
    /// chain or the one the readiness gate holds `EEZ_L1_RPC_URL` to, and
    /// their blocks must be within `data_limit`.
    pub(crate) fn remote_composers<P>(
        &self,
        shared: &Shared<P>,
        block_committer: &BlockCommitterHandle<EezEngineTypes>,
        timing: RollupTiming,
        data_limit: IntervalDataLimit,
    ) -> RemoteComposers
    where
        P: BlockReader + Clone + Send + Sync + 'static,
    {
        let provider = shared.provider.clone();
        RemoteComposers::new(
            shared.rollup_config.rollup_id,
            Arc::clone(&shared.chain_spec),
            shared.l1_source_chain_id,
            block_committer.clone(),
            self.ticket_timeout,
            timing,
            Arc::new(SystemClock),
            self.refused.clone(),
            Arc::new(move |parent, timestamp, txs| {
                data_limit.excess(&provider, parent, timestamp, txs)
            }),
        )
    }

    /// Serves `compose.v1` for the signed heads in `heads`, sending the
    /// tickets of `composers`. The node stops if the server does.
    ///
    /// # Errors
    ///
    /// The L2 genesis config names a fee collector that is not an address.
    pub(crate) fn spawn<P>(
        self,
        shared: &Shared<P>,
        timing: RollupTiming,
        heads: watch::Receiver<Option<Envelope>>,
        composers: RemoteComposers,
    ) -> eyre::Result<()>
    where
        P: BlockReader<Block = eez_primitives::Block> + Clone + Send + Sync + 'static,
    {
        let config = ComposeConfig::new(
            shared.rollup_config.rollup_id,
            &shared.chain_spec,
            shared.eez_registry,
            shared.eezl2_address,
            timing,
            eez_evm::fee_collector(&shared.chain_spec.genesis().config)?,
        );
        let server = ComposeServer::new(
            config,
            self.sequencer,
            heads,
            shared.provider.clone(),
            composers,
        );
        let Self { listener, tls, .. } = self;
        shared
            .task_executor
            .spawn_critical_task("eez-compose-listener", async move {
                let result = server.serve(listener, tls).await;
                event!(
                    name: "eez.node.compose_listen.stopped",
                    Level::ERROR,
                    event_name = "eez.node.compose_listen.stopped",
                    result = ?result,
                    "the compose.v1 server stopped",
                );
                panic!("the compose.v1 server stopped: {result:?}");
            });
        Ok(())
    }
}
