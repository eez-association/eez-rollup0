//! A long cut of the composer's link to its sequencer, and the sequencer
//! restarting alone, with cross-chain traffic. Pair topology only: in one
//! process there is no link to cut and nothing to restart alone.

use alloy_primitives::{Address, TxHash, U256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_sol_types::{SolCall, SolEvent};

use eez_testkit::signals::{self, NodeSignal};
use eez_testkit::{
    BuilderStubMode, CrossChainWorld, DEV_CHAIN_ID, INBOUND_USER, IValue, NodeHandle,
    OUTBOUND_USER, SETTLE_TIMEOUT, SignalCursor, Stop, Topology, events_since, onchain_nonce,
    require_topology, rollup_commitment, safe_block_hash, setup_cross_chain_with_builder_stub,
    sign_and_send, wait_for,
};

use super::assert_all_transactions_succeeded;

/// Cross-chain txs from one sender, each setting its own value.
struct Sent {
    hashes: Vec<TxHash>,
    values: Vec<u64>,
}

/// Sends `count` inbound setValue calls from `INBOUND_USER`, from its next L1
/// nonce, with values from `first_value`.
async fn send_inbound(w: &CrossChainWorld, count: u64, first_value: u64) -> Sent {
    let nonce = onchain_nonce(&w.l1_rpc(), INBOUND_USER).await.unwrap();
    send_from(w, Direction::Inbound, nonce, count, first_value).await
}

/// Sends `count` outbound setValue calls from `OUTBOUND_USER`, from its next
/// L2 nonce, with values from `first_value`.
async fn send_outbound(w: &CrossChainWorld, count: u64, first_value: u64) -> Sent {
    let nonce = onchain_nonce(&w.l2_rpc(), OUTBOUND_USER).await.unwrap();
    send_from(w, Direction::Outbound, nonce, count, first_value).await
}

#[derive(Clone, Copy)]
enum Direction {
    Inbound,
    Outbound,
}

async fn send_from(
    w: &CrossChainWorld,
    direction: Direction,
    first_nonce: u64,
    count: u64,
    first_value: u64,
) -> Sent {
    let mut sent = Sent {
        hashes: Vec::new(),
        values: Vec::new(),
    };
    for i in 0..count {
        let value = first_value + i;
        let call = IValue::setValueCall {
            v: U256::from(value),
        }
        .abi_encode();
        let (front, key, chain_id, proxy, gas) = match direction {
            Direction::Inbound => (
                w.l1_xchain(),
                INBOUND_USER,
                DEV_CHAIN_ID,
                w.setter_proxy,
                600_000,
            ),
            Direction::Outbound => (
                w.l2_xchain(),
                OUTBOUND_USER,
                w.l2_chain_id,
                w.outbound_proxy,
                900_000,
            ),
        };
        let hash = sign_and_send(
            &front,
            key,
            chain_id,
            first_nonce + i,
            Some(proxy),
            U256::ZERO,
            call,
            gas,
        )
        .await
        .unwrap_or_else(|err| panic!("value {value} was not admitted: {err:#}"));
        sent.hashes.push(hash);
        sent.values.push(value);
    }
    sent
}

/// How many `ValueSet` events `target` on `rpc` emitted with each of `values`.
async fn times_set(rpc: &str, target: Address, values: &[u64]) -> Vec<usize> {
    let logs = events_since(rpc, target, IValue::ValueSet::SIGNATURE_HASH, 0)
        .await
        .unwrap();
    let set: Vec<U256> = logs
        .iter()
        .map(|log| {
            IValue::ValueSet::decode_log(&log.inner)
                .expect("decode ValueSet")
                .newValue
        })
        .collect();
    values
        .iter()
        .map(|value| set.iter().filter(|v| **v == U256::from(*value)).count())
        .collect()
}

/// Waits until every inbound and outbound value took effect on its
/// destination, then asserts each took effect exactly once.
async fn assert_each_applied_once(w: &CrossChainWorld, inbound: &[u64], outbound: &[u64]) {
    let (l1_rpc, l2_rpc) = (w.l1_rpc(), w.l2_rpc());
    let applied = wait_for(SETTLE_TIMEOUT, || {
        let (l1_rpc, l2_rpc) = (l1_rpc.clone(), l2_rpc.clone());
        async move {
            let on_l2 = times_set(&l2_rpc, w.value_l2, inbound).await;
            let on_l1 = times_set(&l1_rpc, w.outbound_value, outbound).await;
            Ok((on_l2.iter().chain(&on_l1).all(|n| *n > 0)).then_some((on_l2, on_l1)))
        }
    })
    .await;
    let (on_l2, on_l1) = match applied {
        Ok(applied) => applied,
        Err(err) => panic!(
            "not every cross-chain call took effect: {err:#}{}",
            w.settlement_diagnostics()
        ),
    };
    assert!(
        on_l2.iter().all(|n| *n == 1),
        "inbound values {inbound:?} took effect {on_l2:?} times on L2"
    );
    assert!(
        on_l1.iter().all(|n| *n == 1),
        "outbound values {outbound:?} took effect {on_l1:?} times on L1"
    );
}

/// Waits until L1's stored commitment is the L2 safe block of both processes.
async fn assert_l1_commitment_is_l2_safe(w: &CrossChainWorld) {
    let (l1_rpc, sequencer_rpc, composer_rpc) = (w.l1_rpc(), w.sequencer_rpc(), w.l2_rpc());
    let (eez, rollup_id) = (w.cfg.eez_address, w.cfg.rollup_id);
    let reconciled = wait_for(SETTLE_TIMEOUT, || {
        let (l1_rpc, sequencer_rpc, composer_rpc) =
            (l1_rpc.clone(), sequencer_rpc.clone(), composer_rpc.clone());
        async move {
            let committed = rollup_commitment(&l1_rpc, eez, rollup_id).await?;
            let sequencer = safe_block_hash(&sequencer_rpc).await?;
            let composer = safe_block_hash(&composer_rpc).await?;
            Ok((sequencer == Some(committed) && composer == Some(committed)).then_some(()))
        }
    })
    .await;
    if let Err(err) = reconciled {
        panic!(
            "L1's commitment is not the L2 safe block: {err:#}{}",
            w.settlement_diagnostics()
        );
    }
}

/// The first `name` signal of `node` after `cursor`.
async fn signal_after(node: &NodeHandle, cursor: SignalCursor, name: &str) -> NodeSignal {
    wait_for(SETTLE_TIMEOUT, || async {
        if let Some(failure) = node.progress_failure()? {
            anyhow::bail!("{failure}");
        }
        Ok(node
            .signals_since(cursor)?
            .into_iter()
            .find(|signal| signal.name == name))
    })
    .await
    .unwrap_or_else(|err| panic!("no {name} after the cursor: {err:#}"))
}

/// Waits until the composer applied a staged outcome after `cursor`: that rich
/// Sync block's bundle is staged. Returns the composer's record of it.
async fn wait_for_staged(node: &NodeHandle, cursor: SignalCursor) -> NodeSignal {
    wait_for(SETTLE_TIMEOUT, || async {
        Ok(node.signals_since(cursor)?.into_iter().find(|signal| {
            signal.name == signals::COMPOSER_OUTCOME_APPLIED
                && signal.fields.get("outcome").and_then(|v| v.as_str()) == Some("staged")
        }))
    })
    .await
    .expect("no rich Sync block of the submitted txs was staged")
}

/// The first `held.returned` signal of `node` after `cursor` for a tx built
/// into the block at `height`.
async fn returned_from(node: &NodeHandle, cursor: SignalCursor, height: u64) -> NodeSignal {
    wait_for(SETTLE_TIMEOUT, || async {
        Ok(node.signals_since(cursor)?.into_iter().find(|signal| {
            signal.name == signals::COMPOSER_HELD_RETURNED
                && signal.u64("block.number").ok() == Some(height)
        }))
    })
    .await
    .unwrap_or_else(|err| panic!("no tx of block {height} returned: {err:#}"))
}

/// Kills the sequencer once the composer's rich Sync block of the txs sent is
/// staged and starts it again two L1 blocks later; returns those txs once a
/// ticket of the new process was answered. With `drop_bundle` the builder
/// drops that block's bundle, so none of its txs lands before the restart,
/// and the composer finds them usable again once the block is off the new
/// process's chain; without it, the kill waits until the sequencer sent that
/// bundle.
async fn restart_with_a_staged_block(
    w: &CrossChainWorld,
    drop_bundle: bool,
    first_value: u64,
) -> (Sent, Sent) {
    let node = &w.node;
    let mode = if drop_bundle {
        BuilderStubMode::Drop
    } else {
        BuilderStubMode::Forward
    };
    w.set_builder_mode(mode).await.unwrap();
    let cursor = node.signal_cursor().unwrap();
    let inbound = send_inbound(w, 2, first_value).await;
    let outbound = send_outbound(w, 2, first_value + 500).await;
    let staged = wait_for_staged(node, cursor).await;
    let sync_height = staged.u64("block.number").unwrap();
    if !drop_bundle {
        wait_for(SETTLE_TIMEOUT, || async {
            Ok(node.signals_since(cursor)?.into_iter().find(|signal| {
                signal.name == signals::COMPOSER_BUNDLE_DISPATCHED
                    && signal.u64("sync_height").ok() == Some(sync_height)
            }))
        })
        .await
        .expect("the sequencer never sent the staged rich Sync block's bundle");
    }
    node.stop(Stop::Kill).await.unwrap();
    w.set_builder_mode(BuilderStubMode::Forward).await.unwrap();
    // L1 runs on in the composer process, which waits for its sequencer.
    let l1 = ProviderBuilder::new().connect_http(w.l1_rpc().parse().unwrap());
    let stopped_at = l1.get_block_number().await.unwrap();
    wait_for(SETTLE_TIMEOUT, || async {
        Ok((l1.get_block_number().await? >= stopped_at + 2).then_some(()))
    })
    .await
    .expect("L1 stopped while the sequencer was down");
    let restarted = node.signal_cursor().unwrap();
    node.start_again().unwrap();
    signal_after(node, restarted, signals::COMPOSER_SEQUENCER_RESTARTED).await;
    if drop_bundle {
        returned_from(node, restarted, sync_height).await;
    }
    signal_after(node, restarted, signals::SEQUENCER_TICKET_ANSWERED).await;
    (inbound, outbound)
}

/// The composer's link to its sequencer is cut across several L1 slots while
/// its rich Sync block's bundle fails and more cross-chain txs queue at its
/// fronts: once the link is back, the composer follows the sequencer past the
/// block that replaced the failed one and finds each of its txs usable again,
/// once. Then the sequencer restarts alone, twice, while a rich Sync block of
/// the composer's is staged, once after its bundle went to L1 and once with
/// the builder set to drop it. Every tx takes effect exactly once, a later tx
/// from each sender lands, L1 settles the chain and the pair converges.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pair_a_cut_link_or_a_restarted_sequencer_strands_no_cross_chain_tx() {
    require_topology(Topology::Pair);
    let w = setup_cross_chain_with_builder_stub().await.unwrap();
    let node = &w.node;

    // The staged bundle is dropped: recovery decides on its txs during the cut.
    let start = node.signal_cursor().unwrap();
    w.set_builder_mode(BuilderStubMode::Drop).await.unwrap();
    let in_nonce = onchain_nonce(&w.l1_rpc(), INBOUND_USER).await.unwrap();
    let out_nonce = onchain_nonce(&w.l2_rpc(), OUTBOUND_USER).await.unwrap();
    // Sent right after an L1 block, so one Sync slot drains both into one
    // rich Sync block.
    let l1 = ProviderBuilder::new().connect_http(w.l1_rpc().parse().unwrap());
    let l1_at = l1.get_block_number().await.unwrap();
    wait_for(SETTLE_TIMEOUT, || async {
        Ok((l1.get_block_number().await? > l1_at).then_some(()))
    })
    .await
    .expect("L1 made no block");
    let first_in = send_from(&w, Direction::Inbound, in_nonce, 1, 5_000).await;
    let first_out = send_from(&w, Direction::Outbound, out_nonce, 1, 6_000).await;
    let staged = wait_for_staged(node, start).await;
    let sync_height = staged.u64("block.number").unwrap();
    let cut = node.signal_cursor().unwrap();
    node.composer(0).unwrap().set_link_open(false).unwrap();
    // Held at the composer's fronts behind the txs of that rich Sync block.
    let queued_in = send_from(&w, Direction::Inbound, in_nonce + 1, 2, 5_100).await;
    let queued_out = send_from(&w, Direction::Outbound, out_nonce + 1, 2, 6_100).await;
    signal_after(node, cut, signals::COMPOSER_RECOVERY_SUBSTITUTED).await;
    let recovered_at = l1.get_block_number().await.unwrap();
    wait_for(SETTLE_TIMEOUT, || async {
        Ok((l1.get_block_number().await? >= recovered_at + 3).then_some(()))
    })
    .await
    .expect("L1 stopped during the cut");
    w.set_builder_mode(BuilderStubMode::Forward).await.unwrap();
    let restored = node.signal_cursor().unwrap();
    node.composer(0).unwrap().set_link_open(true).unwrap();
    let failed_txs = [first_in.hashes[0], first_out.hashes[0]];
    let returned = wait_for(SETTLE_TIMEOUT, || async {
        let returned: Vec<TxHash> = node
            .signals_since(restored)?
            .iter()
            .filter(|s| {
                s.name == signals::COMPOSER_HELD_RETURNED
                    && s.u64("block.number").ok() == Some(sync_height)
            })
            .map(|s| s.b256("tx_hash"))
            .collect::<anyhow::Result<_>>()?;
        Ok((returned.len() >= failed_txs.len()).then_some(returned))
    })
    .await
    .expect("the composer never found the failed block's txs usable again");
    assert!(
        failed_txs.iter().all(|tx| returned.contains(tx)),
        "{returned:?}"
    );
    let inbound = [first_in, queued_in];
    let outbound = [first_out, queued_out];
    let hashes = |sent: &[Sent]| -> Vec<TxHash> {
        sent.iter().flat_map(|sent| sent.hashes.clone()).collect()
    };
    let values =
        |sent: &[Sent]| -> Vec<u64> { sent.iter().flat_map(|sent| sent.values.clone()).collect() };
    assert_all_transactions_succeeded(&w, &w.l1_rpc(), &hashes(&inbound), "inbound").await;
    assert_all_transactions_succeeded(&w, &w.l2_rpc(), &hashes(&outbound), "outbound").await;
    assert_each_applied_once(&w, &values(&inbound), &values(&outbound)).await;
    let since_start = node.signals_since(start).unwrap();
    let count = |name: &str| since_start.iter().filter(|s| s.name == name).count();
    assert_eq!(count("eez.composer.sequencer.frames_missing"), 0);
    assert_eq!(
        count(signals::SEQUENCER_COMPOSER_JOINED),
        0,
        "the same process got a new session"
    );
    assert_eq!(count(signals::COMPOSER_SEQUENCER_RESTARTED), 0);
    let returns = since_start
        .iter()
        .filter(|s| {
            s.name == signals::COMPOSER_HELD_RETURNED
                && s.u64("block.number").ok() == Some(sync_height)
        })
        .count();
    assert_eq!(
        returns,
        failed_txs.len(),
        "the failed block's txs returned {returns} times"
    );

    let (mut all_inbound, mut all_outbound) = (values(&inbound), values(&outbound));
    for (drop_bundle, first_value) in [(false, 1_000), (true, 1_100)] {
        let (inbound, outbound) = restart_with_a_staged_block(&w, drop_bundle, first_value).await;
        assert_all_transactions_succeeded(&w, &w.l1_rpc(), &inbound.hashes, "inbound").await;
        assert_all_transactions_succeeded(&w, &w.l2_rpc(), &outbound.hashes, "outbound").await;
        assert_each_applied_once(&w, &inbound.values, &outbound.values).await;
        all_inbound.extend(inbound.values);
        all_outbound.extend(outbound.values);
    }
    // A tx left behind in the held pool would refuse or strand a sender's next
    // nonce.
    let inbound_after = send_inbound(&w, 1, 1_200).await;
    let outbound_after = send_outbound(&w, 1, 1_700).await;
    assert_all_transactions_succeeded(&w, &w.l1_rpc(), &inbound_after.hashes, "inbound after")
        .await;
    assert_all_transactions_succeeded(&w, &w.l2_rpc(), &outbound_after.hashes, "outbound after")
        .await;
    assert_each_applied_once(&w, &inbound_after.values, &outbound_after.values).await;
    all_inbound.extend(inbound_after.values);
    all_outbound.extend(outbound_after.values);

    assert_l1_commitment_is_l2_safe(&w).await;
    // Every phase's values again: a later phase that replayed an earlier
    // phase's tx would pass its own check.
    assert_each_applied_once(&w, &all_inbound, &all_outbound).await;
    node.assert_pair_converged().await;
    node.assert_no_divergence_failure_logs();
}
