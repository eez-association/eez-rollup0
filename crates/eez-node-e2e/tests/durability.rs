//! Restart/durability regressions whose oracle is the L1-confirmed L2 cursor.
//!
//! These deliberately use a persistent datadir and the real node process. A
//! unit test of checkpoint parsing cannot detect an execution database whose
//! canonical head is ahead of the history reconstructible from L1.

use std::time::Duration;

use alloy_primitives::U256;
use alloy_provider::{Provider, ProviderBuilder};
use alloy_rpc_types_eth::BlockNumberOrTag;
use eez_deriver::ReconcileCheckpoint;
use eez_testkit::{
    ANVIL_ADDR_3, ANVIL_KEY, ANVIL_KEY_1, ANVIL_KEY_4, Chain, Harness, NodeBinary, NodeConfig,
    NodeHandle, STAGING_USER_KEY, Topology, block_number_and_hash_at,
    send_l2_value_transfer_confirmed, signals, wait_for, wait_for_latest_height,
    wait_for_new_attested_safe_block, wait_for_safe_chain_contains,
};

const TIMEOUT: Duration = Duration::from_mins(5);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_with_datadir_ahead_of_l1_retreats_before_production() {
    // G-10 / P-03 / P-05: stage a crash boundary after L2 commit but before L1.
    let harness = Harness::fresh().await.unwrap();
    let chain = harness.chain();
    let datadir = tempfile::tempdir().unwrap();
    // reth persists only past 50 in-memory blocks by default; at 0 it saves
    // every block, and the WebSocket `reth` namespace reports each save.
    let cfg = NodeConfig {
        genesis_path: Some(harness.l2_genesis_path()),
        extra_args: [
            "--engine.persistence-threshold",
            "0",
            "--ws",
            "--ws.api",
            "reth",
        ]
        .map(String::from)
        .to_vec(),
        ..Default::default()
    };
    let env = harness.env_for(STAGING_USER_KEY, true).await.unwrap();

    let (staged_tx, staged_block);
    {
        let node = NodeHandle::start_with_datadir("ahead-of-l1-stage", datadir.path(), &cfg, &env)
            .await
            .unwrap();
        staged_tx = send_l2_value_transfer_confirmed(
            &node.l2_rpc_url(),
            ANVIL_KEY_1,
            ANVIL_ADDR_3,
            U256::from(23u64),
            TIMEOUT,
        )
        .await
        .expect("staged transaction did not land");
        let staged = wait_for_latest_height(&node, 4, TIMEOUT)
            .await
            .expect("failed to stage a multi-block unconfirmed suffix");
        // reth saves in the background; the kill must find the suffix on disk.
        node.wait_for_persisted(staged.number, TIMEOUT)
            .await
            .expect("reth did not save the staged suffix to disk");
        let receipt = ProviderBuilder::new()
            .connect_http(node.sequencer_rpc_url().parse().unwrap())
            .get_transaction_receipt(staged_tx)
            .await
            .unwrap()
            .expect("the sequencer holds the staged transfer");
        staged_block = (receipt.block_number.unwrap(), receipt.block_hash.unwrap());
        assert_eq!(
            chain.batches_posted().await.unwrap(),
            0,
            "the precondition requires every staged L2 block to be absent from L1"
        );
    }

    let restarted =
        NodeHandle::start_with_datadir("ahead-of-l1-restart", datadir.path(), &cfg, &env)
            .await
            .unwrap();
    let dropped = wait_for(Duration::from_mins(1), || async {
        Ok(restarted
            .signals_since(eez_testkit::SignalCursor::START)?
            .into_iter()
            .find(|s| s.name == signals::COMPOSER_UNSETTLED_TAIL_DROPPED))
    })
    .await
    .expect("the restarted composer never dropped its unsettled tail");
    assert_eq!(
        dropped.u64("from").unwrap(),
        1,
        "the drop must start right above the L1-confirmed cursor, block 0"
    );
    assert!(
        dropped.u64("to").unwrap() >= 4,
        "the drop missed part of the persisted staged suffix: {:?}",
        dropped.fields
    );
    assert!(
        dropped.fields["tx_hashes"]
            .as_str()
            .is_some_and(|hashes| hashes.contains(&format!("{staged_tx:#x}"))),
        "the dropped staged transaction is not reported: {:?}",
        dropped.fields
    );
    // Waits until reth serves the transfer from the restarted chain: no
    // receipt while the dropped block is gone from its height, or a receipt
    // naming the canonical block at its height. The boot drop is a reorg, on the composer of a pair too, which returns
    // the transfer to the pool, so it can be mined again, even in a block that
    // matches the dropped one, as the restarted chain is rebuilt on the same
    // slot grid; the test does not wait for that.
    let url = restarted.sequencer_rpc_url();
    let l2 = ProviderBuilder::new().connect_http(url.parse().unwrap());
    let canonical_hash = async |number| {
        block_number_and_hash_at(&url, BlockNumberOrTag::Number(number))
            .await
            .map(|block| block.map(|(_, hash)| hash))
    };
    wait_for(Duration::from_mins(1), || async {
        let served = match l2.get_transaction_receipt(staged_tx).await? {
            None => canonical_hash(staged_block.0).await? != Some(staged_block.1),
            Some(receipt) => {
                let number = receipt
                    .block_number
                    .expect("a mined receipt names its block");
                canonical_hash(number).await? == receipt.block_hash
            }
        };
        Ok(served.then_some(()))
    })
    .await
    .expect("reth serves the dropped staged transfer from a block off the canonical chain");
    // Catchup ignores the speculative cap, so the restarted chain's height says nothing;
    // the order does: the tail goes before the first Sync slot.
    let order: Vec<_> = restarted
        .signals_since(eez_testkit::SignalCursor::START)
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .filter(|name| {
            name == signals::COMPOSER_UNSETTLED_TAIL_DROPPED
                || name == signals::COMPOSER_SYNC_SLOT_INVOKED
        })
        .collect();
    assert_eq!(
        order.first().map(String::as_str),
        Some(signals::COMPOSER_UNSETTLED_TAIL_DROPPED),
        "the restarted composer produced before dropping its unsettled tail",
    );
    assert_eq!(
        chain.batches_posted().await.unwrap(),
        0,
        "the unfunded poster must not accidentally make the staged suffix L1-canonical"
    );
    restarted.assert_pair_converged().await;
    restarted.assert_no_process_death();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settled_safe_prefix_survives_restart_and_fresh_follower_replay() {
    let harness = Harness::fresh().await.unwrap();
    let chain = harness.chain();
    let datadir = tempfile::tempdir().unwrap();
    let cfg = NodeConfig {
        genesis_path: Some(harness.l2_genesis_path()),
        ..Default::default()
    };
    let env = harness.env().await.unwrap();
    let states_before = chain.executed_states().await.unwrap();

    let settled_before_restart;
    {
        let node =
            NodeHandle::start_with_datadir("durability-before-restart", datadir.path(), &cfg, &env)
                .await
                .unwrap();
        send_l2_value_transfer_confirmed(
            &node.l2_rpc_url(),
            ANVIL_KEY_1,
            ANVIL_ADDR_3,
            U256::from(17u64),
            TIMEOUT,
        )
        .await
        .expect("pre-restart transaction did not land");
        settled_before_restart =
            wait_for_new_attested_safe_block(&node, &chain, &states_before, TIMEOUT)
                .await
                .expect("pre-restart transaction never became safe");
        wait_for_safe_chain_contains(
            &node,
            settled_before_restart.0,
            settled_before_restart.1,
            TIMEOUT,
        )
        .await
        .expect("composer did not retain its newly settled safe block");
    }

    let restarted =
        NodeHandle::start_with_datadir("durability-after-restart", datadir.path(), &cfg, &env)
            .await
            .unwrap();
    wait_for_safe_chain_contains(
        &restarted,
        settled_before_restart.0,
        settled_before_restart.1,
        TIMEOUT,
    )
    .await
    .expect("restarted composer did not restore the exact pre-crash safe prefix");
    restarted.assert_no_process_death();

    let states_before_fresh_tx = chain.executed_states().await.unwrap();
    send_l2_value_transfer_confirmed(
        &restarted.l2_rpc_url(),
        ANVIL_KEY_1,
        ANVIL_ADDR_3,
        U256::from(19u64),
        TIMEOUT,
    )
    .await
    .expect("post-restart transaction did not land");
    let settled_after_restart =
        wait_for_new_attested_safe_block(&restarted, &chain, &states_before_fresh_tx, TIMEOUT)
            .await
            .expect("post-restart transaction never became safe");

    let follower_env = harness.follower_env().await.unwrap();
    let follower_cfg = NodeConfig {
        binary: NodeBinary::Follower,
        genesis_path: Some(harness.l2_genesis_path()),
        ..Default::default()
    };
    let follower = NodeHandle::start("durability-fresh-follower", &follower_cfg, &follower_env)
        .await
        .unwrap();
    for (height, hash) in [settled_before_restart, settled_after_restart] {
        wait_for_safe_chain_contains(&follower, height, hash, TIMEOUT)
            .await
            .unwrap_or_else(|err| {
                panic!("fresh follower did not replay exact safe block {height} {hash}: {err:#}")
            });
    }

    restarted.assert_pair_converged().await;
    restarted.assert_no_divergence_failure_logs();
    restarted.assert_no_process_death();
    follower.assert_no_divergence_failure_logs();
    follower.assert_no_process_death();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l1_only_restart_restores_finalized() {
    // L1 finalizes 16 blocks behind its head.
    let harness = Harness::fresh_with_slots_in_an_epoch(8).await.unwrap();
    let chain = harness.chain();
    let datadir = tempfile::tempdir().unwrap();
    let cfg = NodeConfig {
        genesis_path: Some(harness.l2_genesis_path()),
        extra_args: vec!["--engine.persistence-threshold".into(), "0".into()],
        ..Default::default()
    };
    // As in production, the boot checkpoint lives in the datadir; the testkit
    // default disables it.
    let mut env = harness.env().await.unwrap();
    env.push((
        "EEZ_L2_DATADIR",
        datadir.path().to_string_lossy().into_owned(),
    ));

    {
        let node =
            NodeHandle::start_with_datadir("finalized-before-restart", datadir.path(), &cfg, &env)
                .await
                .unwrap();
        let rpc = node.sequencer_rpc_url();
        wait_for(TIMEOUT, || async {
            Ok(tag_number(&rpc, BlockNumberOrTag::Finalized)
                .await?
                .filter(|number| *number > 0))
        })
        .await
        .expect("composer never finalized an L1-settled batch");
        node.assert_no_process_death();
    }

    // The node finalizes only what L1's finalized state names, so a later root
    // there is newer than any finalized block reth can have saved.
    let (_, at_kill) = chain.finalized_commitment().await.unwrap();
    wait_for(TIMEOUT, || async {
        Ok((chain.finalized_commitment().await?.1 != at_kill).then_some(()))
    })
    .await
    .expect("L1 never finalized a newer root");
    // Stopping L1 freezes its finality.
    chain.set_interval_mining(0).await.unwrap();
    let (l1_finalized, root) = chain.finalized_commitment().await.unwrap();
    // L1 finality is below every boot checkpoint, so a reorg can drop each
    // checkpoint's block and keep L1's finalized one.
    let lowest_checkpoint = process_dirs(datadir.path())
        .iter()
        .map(|dir| {
            let checkpoint = ReconcileCheckpoint::load(dir)
                .unwrap_or_else(|| panic!("no boot checkpoint in {}", dir.display()));
            assert!(
                l1_finalized < checkpoint.l1_block,
                "L1 finalized #{l1_finalized} is not below the boot checkpoint at L1 #{} in {}",
                checkpoint.l1_block,
                dir.display(),
            );
            checkpoint.l1_block
        })
        .min()
        .unwrap();

    let restarted =
        NodeHandle::restart_while_l1_stopped("finalized-after-restart", datadir.path(), &cfg, &env)
            .await
            .unwrap();
    // Each process of a pair raises its own finalized; a single process serves both URLs.
    for rpc in [restarted.sequencer_rpc_url(), restarted.l2_rpc_url()] {
        // Boot takes seconds; with L1 stopped, a longer wait changes nothing.
        wait_for(Duration::from_secs(30), || async {
            Ok(block_number_and_hash_at(&rpc, BlockNumberOrTag::Finalized)
                .await?
                .filter(|(_, hash)| *hash == root))
        })
        .await
        .unwrap_or_else(|err| {
            panic!("boot did not raise finalized at {rpc} to L1's finalized root {root}: {err:#}")
        });
    }

    // A reorg that drops every checkpoint's L1 block but keeps L1's finalized one
    // retreats L2 to the batches L1 still holds, never below the finalized root.
    // Boot seeds finalized before its scan; reorg only once each process's watcher
    // holds its seed block, since a reorg of that block before then stalls the watcher.
    // Each process of a pair runs its own watcher and Deriver.
    let processes: Vec<&NodeHandle> = std::iter::once(&restarted)
        .chain(restarted.composers())
        .collect();
    for process in &processes {
        wait_for(TIMEOUT, || async {
            Ok((process.count_signal(signals::L1_WATCHER_STARTED)? > 0).then_some(()))
        })
        .await
        .unwrap_or_else(|err| panic!("{}'s L1 watcher never started: {err:#}", process.name));
    }
    let l1_head = chain.block_number().await.unwrap();
    harness
        .anvil
        .reorg(l1_head + 1 - lowest_checkpoint)
        .await
        .unwrap();
    for process in &processes {
        wait_for(TIMEOUT, || async {
            Ok((process.count_signal(signals::DERIVER_REORG_RETREATED)? > 0).then_some(()))
        })
        .await
        .unwrap_or_else(|err| {
            panic!(
                "{}'s deriver never retreated for the L1 reorg: {err:#}",
                process.name
            )
        });
    }
    for rpc in [restarted.sequencer_rpc_url(), restarted.l2_rpc_url()] {
        let finalized = block_number_and_hash_at(&rpc, BlockNumberOrTag::Finalized)
            .await
            .unwrap();
        assert_eq!(
            finalized.map(|(_, hash)| hash),
            Some(root),
            "the L1 reorg moved finalized at {rpc} off L1's finalized root",
        );
        wait_for(Duration::from_secs(30), || async {
            let stored = chain.commitment().await?;
            Ok(block_number_and_hash_at(&rpc, BlockNumberOrTag::Safe)
                .await?
                .filter(|(_, hash)| *hash == stored))
        })
        .await
        .unwrap_or_else(|err| {
            panic!("safe at {rpc} is not the block L1 stores after the reorg: {err:#}")
        });
    }
    // Once L1 runs again, the restarted node settles a new batch.
    let rpc = restarted.sequencer_rpc_url();
    let safe = tag_number(&rpc, BlockNumberOrTag::Safe)
        .await
        .unwrap()
        .unwrap();
    chain
        .set_interval_mining(Chain::block_time_secs())
        .await
        .unwrap();
    wait_for(TIMEOUT, || async {
        Ok(tag_number(&rpc, BlockNumberOrTag::Safe)
            .await?
            .filter(|number| *number > safe))
    })
    .await
    .expect("restarted composer never settled a new batch");
    restarted.assert_pair_converged().await;
    restarted.assert_no_process_death();
}

/// A composer down while another settles past it boots behind L1 finality: L1's
/// finalized root is a block it never held. It seeds at its checkpoint, scans
/// forward, and leaves boot at L1's safe and finalized roots.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l1_only_restart_behind_finality_seeds_at_the_checkpoint() {
    // L1 finalizes 16 blocks behind its head.
    let harness = Harness::fresh_with_slots_in_an_epoch(8).await.unwrap();
    let chain = harness.chain();
    // reth saves every block, so A's datadir holds its checkpoint's block.
    let cfg = NodeConfig {
        genesis_path: Some(harness.l2_genesis_path()),
        extra_args: vec!["--engine.persistence-threshold".into(), "0".into()],
        ..Default::default()
    };
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // A keeps a boot checkpoint, as in production; the testkit default disables it.
    let mut env_a = harness.env_for(ANVIL_KEY, true).await.unwrap();
    env_a.push((
        "EEZ_L2_DATADIR",
        dir_a.path().to_string_lossy().into_owned(),
    ));
    let env_b = harness.env_for(ANVIL_KEY_4, true).await.unwrap();

    let composer_a = NodeHandle::start_with_datadir("behind-a1", dir_a.path(), &cfg, &env_a)
        .await
        .unwrap();
    chain
        .wait_for_batches_or_node_failure(2, &[&composer_a], TIMEOUT)
        .await
        .expect("composer A settled no batches");
    for dir in process_dirs(dir_a.path()) {
        wait_for(TIMEOUT, || async { Ok(ReconcileCheckpoint::load(&dir)) })
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "composer A saved no boot checkpoint in {}: {err:#}",
                    dir.display()
                )
            });
    }
    composer_a.assert_no_process_death();
    drop(composer_a);

    // B settles a transaction A never saw, and L1 finalizes it.
    let composer_b = NodeHandle::start_with_datadir("behind-b", dir_b.path(), &cfg, &env_b)
        .await
        .unwrap();
    let rpc_b = composer_b.l2_rpc_url();
    send_l2_value_transfer_confirmed(&rpc_b, ANVIL_KEY_1, ANVIL_ADDR_3, U256::from(7u64), TIMEOUT)
        .await
        .expect("B's transaction did not land");
    let unseen = tag_number(&rpc_b, BlockNumberOrTag::Latest)
        .await
        .unwrap()
        .unwrap();
    wait_for(TIMEOUT, || async {
        Ok(tag_number(&rpc_b, BlockNumberOrTag::Finalized)
            .await?
            .filter(|number| *number >= unseen))
    })
    .await
    .expect("L1 never finalized B's transaction");
    composer_b.assert_no_process_death();
    drop(composer_b);
    // A restarted pair's sequencer takes its first slot before its composer joins; with
    // L1 stopped, the next comes only from an L1 head above its watcher's seed, its last
    // batch's block. B's last bundle can still land in the next L1 block; the one after
    // is empty.
    chain.wait_for_l1_blocks(2, TIMEOUT).await.unwrap();
    // Stopping L1 freezes its finality and roots.
    chain.set_interval_mining(0).await.unwrap();
    let (_, root) = chain.finalized_commitment().await.unwrap();

    let composer_a = NodeHandle::restart_while_l1_stopped("behind-a2", dir_a.path(), &cfg, &env_a)
        .await
        .unwrap();
    // Each process of a pair boots on its own, from its own checkpoint.
    for process in std::iter::once(&composer_a).chain(composer_a.composers()) {
        let seed = wait_for(TIMEOUT, || async {
            Ok(process
                .signals_since(eez_testkit::SignalCursor::START)?
                .into_iter()
                .find(|signal| signal.name == signals::DERIVER_L1_ONLY_SEED))
        })
        .await
        .unwrap_or_else(|err| panic!("{}'s boot never seeded: {err:#}", process.name));
        assert_eq!(
            seed.fields.get("case").and_then(|case| case.as_str()),
            Some("checkpoint"),
            "{} did not seed at its checkpoint: {seed:?}",
            process.name,
        );
        // Boot starts the watcher last, after raising finalized itself.
        wait_for(TIMEOUT, || async {
            Ok((process.count_signal(signals::L1_WATCHER_STARTED)? > 0).then_some(()))
        })
        .await
        .unwrap_or_else(|err| panic!("{}'s L1 watcher never started: {err:#}", process.name));
    }
    let stored = chain.commitment().await.unwrap();
    for rpc in [composer_a.sequencer_rpc_url(), composer_a.l2_rpc_url()] {
        let finalized = block_number_and_hash_at(&rpc, BlockNumberOrTag::Finalized)
            .await
            .unwrap();
        assert_eq!(
            finalized.map(|(_, hash)| hash),
            Some(root),
            "boot did not raise finalized at {rpc} to L1's finalized root",
        );
        let safe = block_number_and_hash_at(&rpc, BlockNumberOrTag::Safe)
            .await
            .unwrap();
        assert_eq!(
            safe.map(|(_, hash)| hash),
            Some(stored),
            "safe at {rpc} is not L1's commitment"
        );
    }
    composer_a.assert_pair_converged().await;
    composer_a.assert_no_divergence_failure_logs();
    composer_a.assert_no_process_death();
}

/// The datadir of each process of a node started on `datadir`: a pair's
/// processes each boot L1-only from their own under it.
fn process_dirs(datadir: &std::path::Path) -> Vec<std::path::PathBuf> {
    match Topology::current() {
        Topology::Single => vec![datadir.to_path_buf()],
        Topology::Pair => vec![datadir.join("sequencer"), datadir.join("composer")],
    }
}

async fn tag_number(rpc: &str, tag: BlockNumberOrTag) -> anyhow::Result<Option<u64>> {
    Ok(block_number_and_hash_at(rpc, tag)
        .await?
        .map(|(number, _)| number))
}
