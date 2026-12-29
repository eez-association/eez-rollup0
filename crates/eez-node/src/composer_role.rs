//! The composer role: an L2 node that follows the chain of the sequencer at
//! `EEZ_SEQUENCER_URL`, or of the leading member of the replicated sequencers
//! it lists, and builds the blocks that sequencer asks for. Its safe
//! and finalized heads are derived from L1, as a follower's are; its unsafe
//! head follows the signed heads the sequencer streams, accepted only when
//! `EEZ_SEQUENCER_ADDRESS` signed them.
//!
//! It hosts the composer side: the embedded L1, the held pool as the L2 pool's
//! filter, `eez_composerInfo`, the cross-chain fronts and the
//! `LocalComposer`. Its `BlockProducer` builds each ticket's block from this
//! node's own pools, on that head, and carries out what the sequencer tells it
//! became of its rich Sync blocks.
//!
//! When this node drops a Sync block (the sequencer replaced it, or an L1 reorg
//! did), reth hands the block's cross-chain user txs back to the pool. The
//! follower and the Deriver refuse them first, into the held pool, whose
//! filter keeps them out of the next block. When the sequencer refuses a
//! block of this node's for txs it refuses, the cross-chain txs of a Sync
//! block this node never held, they are refused into the same set and
//! dropped from the L2 pool.

use std::{collections::HashSet, str::FromStr, sync::Arc};

use alloy_primitives::Address;
use eez_compose_rpc::{
    BlockProducer, ClientTls, ComposeConfig, EndpointError, HeldPoolComposer, NewestTicket,
    SequencerClient, SequencerEndpoint,
};
use eez_composer::RollupConfig;
use eez_driver::RefuseTxs;
use eez_follower::{HeadFeed, HeadFeedContext, LaunchedNode, NodeParts};
use eez_node_common::{EezNode, L2NodeBuilder};
use reth_chainspec::EthChainSpec as _;
use tokio::sync::mpsc;
use tracing::{Level, event};

use crate::composer::{ComposerSide, ComposerStart};
use crate::{
    Shared, composer_rpc, contracts_from_env, l1_provider_from_env, link_tls, optional_env,
};

/// Heads queued between the stream and the unsafe-head follower; past it the
/// client drops the newest and WARNs.
const HEAD_BUFFER: usize = 64;

/// Outcome and dispose frames on their way to the block producer, which moves
/// them to its own queue before each request and while it waits, so they fill
/// this only while it builds or composes a block. Past it the client waits to
/// pass on the next frame and reads nothing more from the sequencer
/// meanwhile. Tickets do not queue here: each takes the place of the one the
/// producer has not taken.
const REQUEST_BUFFER: usize = 64;

/// The sequencer's private keys: the one that signs its heads, the one that
/// signs its postBatches and its TLS key on the link. A composer process
/// reads none of them.
const SEQUENCER_KEYS: [&str; 3] = [
    "EEZ_SEQUENCER_KEY",
    "EEZ_L1_POSTER_KEY",
    "EEZ_COMPOSE_TLS_KEY",
];

/// Launches the composer role against the sequencer at `url`, or the members
/// it lists, separated by commas.
///
/// # Errors
///
/// One of the sequencer's keys is set, `EEZ_SEQUENCER_ADDRESS` is missing or
/// malformed, `url` is not a list of distinct URIs of one scheme, the TLS
/// files and that scheme do not go together or a TLS file is unusable, a
/// composer-side variable is missing or malformed, the embedded L1 fails to
/// launch, or the follower launch fails.
pub(crate) async fn launch(builder: L2NodeBuilder, url: String) -> eyre::Result<()> {
    event!(
        name: "eez.node.launching",
        Level::INFO,
        mode = "composer",
        %url,
        "launching eez composer following the sequencer at {{url}}",
    );
    no_sequencer_keys(optional_env)?;
    let sequencer = sequencer_address_from_env()?;
    let members = sequencer_endpoints_from_env(&url)?;
    let name = composer_name_from_env()?;
    event!(
        name: "eez.node.sequencer_link",
        Level::INFO,
        event_name = "eez.node.sequencer_link",
        %url,
        link = %members[0].security(),
        "the link to the sequencer at {{url}} is {{link}}",
    );
    let (eez_registry, eezl2_address) = contracts_from_env()?;
    let l2_chain_id = builder.config().chain.chain().id();
    // The same rollup config a single process composes with.
    let rollup_config = RollupConfig::from_env(
        eez_evm::fee_collector(&builder.config().chain.genesis.config)?.unwrap_or_default(),
    )?;
    let (embedded_l1, start) =
        ComposerStart::launch(eez_registry, eezl2_address, l2_chain_id).await?;
    embedded_l1.stop_with(builder.task_executor());
    let rpc = composer_rpc::composer_rpc_module(start.info.clone())?;
    // The pool filter and the hook share the held pool's refused set.
    let refusals = start.pool_refusals();
    let parts = NodeParts {
        node: EezNode::new(refusals.clone()),
        refuse_txs: start.held_pool.refused().hook(),
        rpc: Some(rpc.into()),
    };
    // The txs the sequencer refuses a block of this composer for: this
    // composer refuses them too, and drops them from its L2 pool, which may
    // hold them as plain txs, so its next block does not carry them.
    let refused_by_sequencer: RefuseTxs =
        Arc::new(move |hashes, head| refusals.refuse_pooled(hashes, head));
    // Bound before the sync and L1 waits, so a booting composer answers its
    // fronts' clients "starting up" instead of resetting the connection.
    let bind = move |node: &LaunchedNode| {
        let shared = Shared {
            rollup_config,
            eez_registry,
            eezl2_address,
            l1_source_chain_id: start.l1_chain_id,
            chain_spec: Arc::clone(&node.chain_spec),
            provider: node.provider.clone(),
            evm_config: eez_evm::EezEvmConfig::new_l2(Arc::clone(&node.chain_spec))?,
            l1_provider: l1_provider_from_env()?,
            task_executor: node.task_executor.clone(),
        };
        let side = ComposerSide::bind(&start, &shared)?;
        Ok((shared, side))
    };
    let feed = move |context: &HeadFeedContext, (shared, side): (Shared<_>, ComposerSide)| {
        let node = &context.node;
        let (composer, block_builder) = side.build(&shared, &node.committer)?;
        // The fronts take submissions once their upstreams answer for the
        // chains they front.
        node.task_executor
            .spawn_critical_task("eez-xchain-fronts", async move {
                if let Err(error) = side.validate_fronts().await {
                    panic!("a cross-chain front's upstream is unusable: {error:#}");
                }
                side.open_fronts();
            });
        let config = ComposeConfig::new(
            context.domain.rollup_id,
            &node.chain_spec,
            context.domain.registry,
            context.eezl2_address,
            context.timing,
            eez_evm::fee_collector(&node.chain_spec.genesis().config)?,
        );
        let client = SequencerClient::new(&members, sequencer, config);
        let client = match name {
            Some(name) => client.with_name(name),
            None => client,
        };
        let (requests, request_queue) = mpsc::channel(REQUEST_BUFFER);
        let newest = Arc::new(NewestTicket::default());
        let producer = BlockProducer::new(
            request_queue,
            Arc::clone(&newest),
            node.committer.subscribe_head(),
            block_builder,
            composer as Arc<dyn HeldPoolComposer>,
            client.clone(),
            config.rollup_id,
            refused_by_sequencer,
        );
        node.task_executor
            .spawn_critical_task("eez-block-producer", producer.run());
        let (heads, received) = mpsc::channel(HEAD_BUFFER);
        let following = client.clone();
        node.task_executor
            .spawn_critical_task("eez-sequencer-client", async move {
                // The client has logged why it stopped; stopping the node makes
                // it exit non-zero.
                match following.follow(heads, requests, newest).await {
                    Err(refused) => panic!("{refused}"),
                    Ok(()) => {
                        panic!("the sequencer client stopped: nothing takes what it receives")
                    }
                }
            });
        Ok(HeadFeed {
            heads: received,
            blocks: client,
        })
    };
    Box::pin(eez_follower::launch_with_head_feed(
        builder, parts, bind, feed,
    ))
    .await
}

/// The sequencer addresses in `urls`, separated by commas, in the order the
/// composer tries them: plaintext for `http`, mutual TLS for `https` with the
/// `EEZ_SEQUENCER_TLS_*` files.
fn sequencer_endpoints_from_env(urls: &str) -> eyre::Result<Vec<SequencerEndpoint>> {
    let tls = link_tls::files_from_env(link_tls::COMPOSER)?
        .map(|files| ClientTls::load(&files))
        .transpose()
        .map_err(|e| eyre::eyre!("compose.v1 TLS: {e}"))?;
    sequencer_endpoints(urls, tls.as_ref())
}

/// The addresses in `urls` with the TLS settings `tls`. An empty entry, an
/// entry listed twice, `http` beside `https`, or an entry
/// [`SequencerEndpoint::new`] refuses is an error naming `EEZ_SEQUENCER_URL`.
fn sequencer_endpoints(
    urls: &str,
    tls: Option<&ClientTls>,
) -> eyre::Result<Vec<SequencerEndpoint>> {
    let refused = |reason: String| eyre::eyre!("EEZ_SEQUENCER_URL={urls:?}: {reason}");
    let entries: Vec<&str> = urls.split(',').map(str::trim).collect();
    if entries.iter().any(|url| url.is_empty()) {
        return Err(refused(
            "an address is empty; separate the addresses with single commas".to_owned(),
        ));
    }
    let mut seen = HashSet::new();
    if let Some(url) = entries
        .iter()
        .find(|url| !seen.insert(url.trim_end_matches('/').to_ascii_lowercase()))
    {
        return Err(refused(format!("{url} is listed twice")));
    }
    let scheme = |url: &str| {
        url.split_once("://")
            .map(|(scheme, _)| scheme.to_ascii_lowercase())
    };
    let has = |name: &str| {
        entries
            .iter()
            .any(|url| scheme(url).as_deref() == Some(name))
    };
    if has("http") && has("https") {
        return Err(refused(format!(
            "it mixes http and https addresses; one TLS configuration ({}) serves all of them",
            link_tls::COMPOSER.join(", ")
        )));
    }
    entries
        .into_iter()
        .map(|url| {
            SequencerEndpoint::new(url, tls).map_err(|error| match error {
                EndpointError::HttpsWithoutTls | EndpointError::TlsWithoutHttps => refused(
                    format!("{url}: {error} ({})", link_tls::COMPOSER.join(", ")),
                ),
                error => refused(format!("{url}: {error}")),
            })
        })
        .collect()
}

/// `EEZ_COMPOSER_NAME`, this composer's name in its sequencer's logs; unset,
/// the sequencer names it after the process's instance.
fn composer_name_from_env() -> eyre::Result<Option<String>> {
    Ok(optional_env("EEZ_COMPOSER_NAME")?
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty()))
}

/// `EEZ_SEQUENCER_ADDRESS`, the only signer whose heads a composer follows.
fn sequencer_address_from_env() -> eyre::Result<Address> {
    let raw = optional_env("EEZ_SEQUENCER_ADDRESS")?.ok_or_else(|| {
        eyre::eyre!(
            "EEZ_SEQUENCER_ADDRESS is required with EEZ_SEQUENCER_URL: \
             the composer follows only the heads that address signs"
        )
    })?;
    Address::from_str(raw.trim())
        .map_err(|e| eyre::eyre!("EEZ_SEQUENCER_ADDRESS={raw:?} is not an address: {e}"))
}

/// Only the sequencer holds its keys, so each of [`SEQUENCER_KEYS`] that
/// `value` gives a value in a composer's environment is an error naming it.
/// An empty value counts as unset, as for the link's TLS variables.
fn no_sequencer_keys(value: impl Fn(&str) -> eyre::Result<Option<String>>) -> eyre::Result<()> {
    let mut set = Vec::new();
    for name in SEQUENCER_KEYS {
        if value(name)?.is_some_and(|value| !value.trim().is_empty()) {
            set.push(name);
        }
    }
    eyre::ensure!(
        set.is_empty(),
        "only the sequencer holds its keys: unset {} in this composer's environment",
        set.join(" and "),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One address or several, each distinct and of one scheme, is a list;
    /// an empty entry, a repeated one or `http` beside `https` is refused
    /// naming the variable.
    #[test]
    fn sequencer_addresses_are_distinct_and_of_one_scheme() {
        for (urls, members) in [("http://a:1", 1), ("http://a:1, http://b:2,http://c:3", 3)] {
            assert_eq!(
                sequencer_endpoints(urls, None).unwrap().len(),
                members,
                "{urls}"
            );
        }
        for (urls, says) in [
            ("http://a:1,,http://b:2", "an address is empty"),
            ("http://a:1,", "an address is empty"),
            ("http://a:1,http://A:1/", "http://A:1/ is listed twice"),
            ("http://a:1,https://b:2", "mixes http and https"),
        ] {
            let error = sequencer_endpoints(urls, None).unwrap_err().to_string();
            assert!(error.starts_with("EEZ_SEQUENCER_URL="), "{error}");
            assert!(error.contains(says), "{urls}: {error}");
        }
    }

    /// Each key set is refused by name; an unset or empty one is not.
    #[test]
    fn refuses_the_sequencers_keys() {
        let env = |values: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                Ok(values
                    .iter()
                    .find(|(set, _)| *set == name)
                    .map(|(_, value)| (*value).to_owned()))
            }
        };
        assert!(no_sequencer_keys(env(&[])).is_ok());
        let empty = &[("EEZ_SEQUENCER_KEY", ""), ("EEZ_L1_POSTER_KEY", " ")];
        assert!(no_sequencer_keys(env(empty)).is_ok());
        for values in [
            &[("EEZ_SEQUENCER_KEY", "0x01")][..],
            &[("EEZ_L1_POSTER_KEY", "0x02")],
            &[("EEZ_COMPOSE_TLS_KEY", "/tls/sequencer.key")],
            &[("EEZ_SEQUENCER_KEY", "0x01"), ("EEZ_L1_POSTER_KEY", "0x02")],
        ] {
            let err = no_sequencer_keys(env(values)).unwrap_err().to_string();
            for (name, _) in values {
                assert!(err.contains(name), "{err}");
            }
            assert!(err.contains("only the sequencer holds"), "{err}");
        }
    }
}
