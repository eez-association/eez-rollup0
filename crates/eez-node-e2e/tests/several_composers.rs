//! One sequencer serving several composer processes at once. Pair topology
//! only: in one process there is one composer.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use alloy_primitives::{TxHash, U256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_sol_types::SolCall;

use eez_testkit::signals::{self, NodeSignal};
use eez_testkit::{
    ANVIL_ADDR_3, ANVIL_KEY_1, ANVIL_KEY_2, ANVIL_KEY_3, ANVIL_KEY_4, ANVIL_KEY_6, BuilderStubMode,
    CrossChainWorld, DEV_CHAIN_ID, Harness, INBOUND_USER, ISetterWrapper, NodeBinary, NodeConfig,
    NodeHandle, OUTBOUND_USER, SignalCursor, Topology, l2_value, onchain_nonce, overlay_follower,
    receipt_ok, require_topology, rollup_commitment, send_l2_value_transfer,
    setup_cross_chain_with_builder_stub, sign_and_send, wait_for, wait_for_l2_success,
    wait_for_safe_chain_contains,
};

const TIMEOUT: Duration = Duration::from_mins(5);

/// Anvil's account 9, funded on both chains of the fixtures and used by no
/// other role.
const KEY_9: &str = "0x2a871d0798f97d79848a013d4936a73bf4cc922c825d33c1cf7073dff6d409c6";

/// How long [`send_through`] holds back the other composers' answers: within
/// the ticket timeout, so a ticket given the whole timeout still waits for
/// them.
const HELD_BACK: Duration = Duration::from_millis(250);

/// The other composers' link delays while [`send_through`] holds them back;
/// dropped, also when the test fails, it restores them.
struct HeldBack<'a>(Vec<(&'a NodeHandle, Duration)>);

impl Drop for HeldBack<'_> {
    fn drop(&mut self) {
        for (composer, delay) in &self.0 {
            let _ = composer.set_link_delay(*delay);
        }
    }
}

/// Sends a plain L2 transfer from `key` to composer `index`, waits until it
/// lands and returns its block, which that composer built. Gossip gives every
/// pool the tx, so the other composers build the same block: their answers are
/// held back meanwhile, and the sequencer takes the earlier one.
async fn send_through(node: &NodeHandle, index: usize, key: &str) -> u64 {
    let held_back = HeldBack(
        (0..node.composers().len())
            .filter(|other| *other != index)
            .map(|other| {
                let composer = node.composer(other).unwrap();
                (composer, composer.link_delay().unwrap())
            })
            .collect(),
    );
    for (composer, delay) in &held_back.0 {
        composer.set_link_delay((*delay).max(HELD_BACK)).unwrap();
    }
    let rpc = node.composer(index).unwrap().l2_rpc_url();
    let hash = send_l2_value_transfer(&rpc, key, ANVIL_ADDR_3, U256::from(1u64))
        .await
        .unwrap();
    let block = landed(node, index, hash).await;
    drop(held_back);
    assert_eq!(
        node.composer_that_built(block).await.unwrap(),
        Some(index),
        "the L2 tx {hash} sent to composer {index} landed in block {block}, which another built"
    );
    block
}

/// Waits until composer `index`, which joined after `cursor`, is established:
/// the sequencer took an answer to the ticket its join line names as
/// `established_from`, or a later one. Until then its blocks rank behind those
/// of the composers established before it, whatever their gas.
async fn wait_until_established(node: &NodeHandle, index: usize, cursor: SignalCursor) {
    let name = node.composer(index).unwrap().compose_name().unwrap();
    let established_from = wait_for(TIMEOUT, || async {
        node.signals_since(cursor)?
            .into_iter()
            .find(|signal| {
                signal.name == signals::SEQUENCER_COMPOSER_JOINED
                    && signal.fields.get("name").and_then(|field| field.as_str()) == Some(name)
            })
            .map(|signal| signal.u64("established_from"))
            .transpose()
    })
    .await
    .unwrap_or_else(|err| panic!("the sequencer did not log composer {name} joining: {err:#}"));
    wait_for(TIMEOUT, || async {
        let established = node.signals_since(cursor)?.iter().any(|signal| {
            signal.name == signals::SEQUENCER_TICKET_ANSWERED
                && signal
                    .u64("ticket")
                    .is_ok_and(|ticket| ticket >= established_from)
        });
        Ok(established.then_some(()))
    })
    .await
    .unwrap_or_else(|err| panic!("composer {name} stayed newly joined: {err:#}"));
}

/// The block of the sequencer's chain that holds `hash`, sent to composer
/// `index`, once it landed.
async fn landed(node: &NodeHandle, index: usize, hash: TxHash) -> u64 {
    let rpc = node.sequencer_rpc_url();
    wait_for_l2_success(&rpc, hash, TIMEOUT)
        .await
        .unwrap_or_else(|err| {
            panic!("the L2 tx {hash} sent to composer {index} did not land: {err:#}")
        });
    ProviderBuilder::new()
        .connect_http(rpc.parse().unwrap())
        .get_transaction_receipt(hash)
        .await
        .unwrap()
        .and_then(|receipt| receipt.block_number)
        .expect("a landed tx has a block")
}

/// A deposit of `unit << bit` from `key` at `nonce` to the fixture's deposit
/// proxy, through the L1 front at `front`.
async fn deposit(w: &CrossChainWorld, front: &str, key: &str, nonce: u64, bit: usize) -> TxHash {
    let unit = U256::from(1_000_000_000_000_000u64);
    sign_and_send(
        front,
        key,
        DEV_CHAIN_ID,
        nonce,
        Some(w.deposit_proxy),
        unit << bit,
        Vec::new(),
        600_000,
    )
    .await
    .unwrap_or_else(|err| panic!("deposit {bit} was not admitted at {front}: {err:#}"))
}

/// Two composer processes and an L1-derived follower behind one sequencer, on
/// the fixture's L1, which the first composer hosts; their L2 nodes are devp2p
/// peers. Plain L2 txs sent to each composer land in blocks that composer built
/// and is paid for; one sent to a composer cut from its sequencer lands in a
/// block another built. Deposits held by either composer settle; one held by
/// both settles once, the other finds its copy spent and keeps it waiting
/// until its nonce is final, and the sender's next deposit still lands. A
/// cross-chain tx enters no node's normal pool, not when it is held and not
/// when the rich Sync block that carries it is rolled back, and settles at
/// the retry. The follower derives the chain L1 settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pair_two_composers_share_one_sequencer() {
    require_topology(Topology::Pair);
    let mut w = setup_cross_chain_with_builder_stub().await.unwrap();
    let start = w.node.signal_cursor().unwrap();
    let second = w.node.start_another_composer().await.unwrap();
    let w = w;
    let node = &w.node;
    node.wait_for_composer_served(second, start, TIMEOUT)
        .await
        .unwrap();
    // Until then the first composer's block ranks before the second's.
    wait_until_established(node, second, start).await;
    for (index, key) in [(0, ANVIL_KEY_1), (second, ANVIL_KEY_2)] {
        send_through(node, index, key).await;
    }
    let mut follower_cfg = NodeConfig {
        binary: NodeBinary::Follower,
        genesis_path: Some(w.cfg.l2_genesis.0.as_path()),
        ..Default::default()
    };
    let mut follower_env = w.follower_env();
    overlay_follower(node, &mut follower_cfg, &mut follower_env);
    follower_cfg.extra_args.extend(node.peer_args());
    let follower = NodeHandle::start("several-follower", &follower_cfg, &follower_env)
        .await
        .unwrap();
    let sequencer_rpc = w.sequencer_rpc();
    let sequencer = ProviderBuilder::new().connect_http(sequencer_rpc.parse().unwrap());

    // A plain L2 tx sent to the first composer while its link is cut.
    node.composer(0).unwrap().set_link_open(false).unwrap();
    let cut = send_l2_value_transfer(
        &node.composer(0).unwrap().l2_rpc_url(),
        KEY_9,
        ANVIL_ADDR_3,
        U256::from(1u64),
    )
    .await
    .unwrap();
    let block = landed(node, 0, cut).await;
    let builder = node.composer_that_built(block).await.unwrap();
    assert_eq!(
        builder,
        Some(second),
        "block {block}, with the cut composer's tx, was built by {}",
        builder.map_or_else(
            || "the sequencer".to_owned(),
            |index| format!("composer {index}")
        )
    );
    let restored = node.signal_cursor().unwrap();
    node.composer(0).unwrap().set_link_open(true).unwrap();
    node.wait_for_composer_served(0, restored, TIMEOUT)
        .await
        .unwrap();
    // Its own copy left its pool once it followed the block that has it.
    let composer = [(
        "composer-1".to_owned(),
        node.composer(0).unwrap().l2_rpc_url(),
    )];
    wait_for(TIMEOUT, || async {
        Ok(pools_holding(&composer, cut).await.is_empty().then_some(()))
    })
    .await
    .expect("the cut composer kept the tx another built in its pool");

    // Deposits to one recipient: one sent to both composers, its sender's
    // next held by the second behind that copy, and one more held by each.
    let l1_rpc = w.l1_rpc();
    let l1 = ProviderBuilder::new().connect_http(l1_rpc.parse().unwrap());
    let fronts = [
        node.composer(0).unwrap().l1_xchain_url(),
        node.composer(second).unwrap().l1_xchain_url(),
    ];
    let mut nonces = Vec::new();
    for key in [INBOUND_USER, ANVIL_KEY_4, ANVIL_KEY_6] {
        nonces.push(onchain_nonce(&l1_rpc, key).await.unwrap());
    }
    let [double_nonce, nonce_4, nonce_6] = nonces[..] else {
        unreachable!()
    };
    let credited_before = sequencer.get_balance(w.recipient).await.unwrap();
    // Sent right after an L1 block, so every deposit is held before the next
    // Sync slot drains either pool.
    let l1_at = l1.get_block_number().await.unwrap();
    wait_for(TIMEOUT, || async {
        Ok((l1.get_block_number().await? > l1_at).then_some(()))
    })
    .await
    .expect("L1 made no block");
    let double = deposit(&w, &fronts[0], INBOUND_USER, double_nonce, 0).await;
    let double_again = deposit(&w, &fronts[1], INBOUND_USER, double_nonce, 0).await;
    assert_eq!(double, double_again, "the double deposit was signed twice");
    let deposits = [
        double,
        deposit(&w, &fronts[1], INBOUND_USER, double_nonce + 1, 1).await,
        deposit(&w, &fronts[0], ANVIL_KEY_4, nonce_4, 2).await,
        deposit(&w, &fronts[1], ANVIL_KEY_6, nonce_6, 3).await,
    ];
    for (bit, hash) in deposits.iter().enumerate() {
        let ok = wait_for(TIMEOUT, || async { receipt_ok(&l1_rpc, *hash).await })
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "deposit {bit} never ran on L1: {err:#}{}",
                    w.settlement_diagnostics()
                )
            });
        assert!(ok, "deposit {bit} reverted on L1");
    }
    let all = U256::from(1_000_000_000_000_000u64) * U256::from(0b1111);
    wait_for(TIMEOUT, || async {
        let credited = sequencer.get_balance(w.recipient).await?;
        Ok((credited == credited_before + all).then_some(()))
    })
    .await
    .expect("L2 never credited every deposit exactly once");
    wait_for(TIMEOUT, || async {
        let mut waits = false;
        for index in [0, second] {
            waits |= node
                .composer_signals_since(index, SignalCursor::START)?
                .iter()
                .any(|signal| {
                    signal.name == signals::COMPOSER_HELD_WAITING
                        && signal.b256("tx_hash").ok() == Some(double)
                });
        }
        Ok(waits.then_some(()))
    })
    .await
    .expect("no composer found its copy of the double deposit spent");
    let evicted: Vec<NodeSignal> = node
        .signals_since(start)
        .unwrap()
        .into_iter()
        .filter(|signal| {
            matches!(
                signal.name.as_str(),
                signals::TX_POISON_EVICTED | signals::TX_NONCE_CHAIN_EVICTED
            )
        })
        .collect();
    assert!(evicted.is_empty(), "a valid tx was evicted: {evicted:?}");

    // An outbound call whose rich Sync block is rolled back: its bundle is
    // dropped. From a fresh drain boundary, so it rides the next rich block.
    let pools: Vec<(String, String)> = [
        ("sequencer", sequencer_rpc.clone()),
        ("composer-1", node.composer(0).unwrap().l2_rpc_url()),
        ("composer-2", node.composer(second).unwrap().l2_rpc_url()),
        ("follower", follower.l2_rpc_url()),
    ]
    .into_iter()
    .map(|(name, rpc)| (name.to_owned(), rpc))
    .collect();
    w.set_builder_mode(BuilderStubMode::Drop).await.unwrap();
    let drained_from = node.signal_cursor().unwrap();
    wait_for(TIMEOUT, || async {
        let drained = node
            .signals_since(drained_from)?
            .iter()
            .any(|signal| signal.name == signals::COMPOSER_SYNC_SLOT_DRAIN);
        Ok(drained.then_some(()))
    })
    .await
    .expect("no fresh sync-slot drain boundary");
    let sent_from = node.signal_cursor().unwrap();
    let l2_rpc = node.composer(0).unwrap().l2_rpc_url();
    let nonce = onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap();
    let outbound = sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        nonce,
        Some(w.outbound_wrapper),
        U256::ZERO,
        ISetterWrapper::setViaProxyCall {
            v: U256::from(91u64),
        }
        .abi_encode(),
        1_200_000,
    )
    .await
    .expect("the outbound call was not admitted at the front");
    let watching = Arc::new(AtomicBool::new(true));
    let watcher = tokio::spawn({
        let (pools, watching) = (pools.clone(), Arc::clone(&watching));
        async move {
            let mut seen = Vec::new();
            while watching.load(Ordering::Relaxed) {
                for name in pools_holding(&pools, outbound).await {
                    if !seen.contains(&name) {
                        seen.push(name);
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            seen
        }
    });
    let n = wait_for(TIMEOUT, || async {
        let dispatched = node
            .signals_since(sent_from)?
            .into_iter()
            .find(|signal| signal.name == signals::COMPOSER_BUNDLE_DISPATCHED);
        dispatched
            .map(|signal| signal.u64("sync_height"))
            .transpose()
    })
    .await
    .expect("no rich bundle was dispatched");
    wait_for(TIMEOUT, || async {
        let substituted = node.signals_since(sent_from)?.iter().any(|signal| {
            signal.name == signals::COMPOSER_RECOVERY_SUBSTITUTED
                && signal.u64("sync_height").ok() == Some(n)
        });
        Ok(substituted.then_some(()))
    })
    .await
    .expect("the dropped rich Sync block was not rolled back");
    // Restored before repeated drops evict the call.
    w.set_builder_mode(BuilderStubMode::Forward).await.unwrap();
    wait_for(TIMEOUT, || async {
        Ok((l2_value(&l1_rpc, w.outbound_value).await? == U256::from(91u64)).then_some(()))
    })
    .await
    .unwrap_or_else(|err| {
        panic!(
            "the outbound call never settled after the rollback: {err:#}{}",
            w.settlement_diagnostics()
        )
    });
    watching.store(false, Ordering::Relaxed);
    let seen = watcher.await.unwrap();
    assert!(
        seen.is_empty(),
        "the cross-chain tx {outbound} was in the normal pool of {seen:?}"
    );
    let receipt = wait_for(TIMEOUT, || async {
        Ok(sequencer.get_transaction_receipt(outbound).await?)
    })
    .await
    .unwrap();
    assert!(
        receipt.status(),
        "the cross-chain tx {outbound} was mined as a plain L2 call in block {:?}",
        receipt.block_number
    );
    let settles_at = receipt.block_number.unwrap();
    assert!(
        settles_at > n,
        "the cross-chain tx {outbound} is still in the rolled-back block {n}"
    );
    assert_eq!(
        onchain_nonce(&sequencer_rpc, OUTBOUND_USER).await.unwrap(),
        nonce + 1
    );

    // L1 settles past the call, and the follower derives that chain.
    let (eez, rollup_id) = (w.cfg.eez_address, w.cfg.rollup_id);
    let (settled, root) = wait_for(TIMEOUT, || async {
        let root = rollup_commitment(&l1_rpc, eez, rollup_id).await?;
        let block = sequencer.get_block_by_hash(root).await?;
        Ok(block
            .filter(|block| block.header.number >= settles_at)
            .map(|block| (block.header.number, root)))
    })
    .await
    .unwrap_or_else(|err| {
        panic!(
            "L1 never settled block {settles_at}: {err:#}{}",
            w.settlement_diagnostics()
        )
    });
    wait_for_safe_chain_contains(&follower, settled, root, TIMEOUT)
        .await
        .unwrap_or_else(|err| {
            panic!("the follower did not derive block {settled} {root}: {err:#}")
        });
    follower.assert_no_process_death();
    node.assert_pair_converged().await;
    node.assert_no_divergence_failure_logs();
}

/// The ticket timeout of this test, the default.
const TICKET_TIMEOUT_MS: u64 = 500;

/// How long the slowed composer's link holds back what it sends: past the
/// ticket timeout, within the link's 2 s keepalive timeout.
const LATE: Duration = Duration::from_secs(1);

/// The Live and Future tickets the sequencer took an answer to after
/// `cursor`, with a ticket id above `after`.
fn block_answers(node: &NodeHandle, cursor: SignalCursor, after: u64) -> Vec<NodeSignal> {
    node.signals_since(cursor)
        .unwrap()
        .into_iter()
        .filter(|signal| {
            signal.name == signals::SEQUENCER_TICKET_ANSWERED
                && signal.u64("ticket").unwrap() > after
                && matches!(
                    signal.fields.get("kind").and_then(|kind| kind.as_str()),
                    Some("live" | "future")
                )
        })
        .collect()
}

/// The block tickets after `cursor` on which the sequencer logged composer
/// `name` falling behind. Each is the first block ticket it missed since it
/// last caught up: the sequencer logs a composer falling behind only when it
/// was not behind, and a block ticket waits for a composer that is behind
/// only while no block has arrived.
fn fell_behind_on(node: &NodeHandle, cursor: SignalCursor, name: &str) -> anyhow::Result<Vec<u64>> {
    node.signals_since(cursor)?
        .into_iter()
        .filter(|signal| {
            signal.name == signals::SEQUENCER_COMPOSER_SLOW
                && signal.fields.get("name").and_then(|field| field.as_str()) == Some(name)
                && signal
                    .fields
                    .get("tickets")
                    .and_then(|field| field.as_str())
                    == Some("block")
        })
        .map(|signal| signal.u64("ticket"))
        .collect()
}

/// The sequencer's own blocks after `cursor`, built when no composer answered.
fn fallbacks(node: &NodeHandle, cursor: SignalCursor) -> Vec<NodeSignal> {
    node.signals_since(cursor)
        .unwrap()
        .into_iter()
        .filter(|signal| signal.name == signals::SEQUENCER_BLOCK_FALLBACK)
        .collect()
}

/// A composer that answers late costs the wait of the one block ticket it
/// falls behind on, after which the block tickets close on the other
/// composer's blocks and the blocks keep their grid; a third composer that
/// joins meanwhile syncs and is served; the late one, in time again, is
/// served; hung (SIGSTOP), it costs at most one block ticket's wait, and
/// resumed, it is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pair_a_late_composer_is_waited_for_once_and_served_again() {
    require_topology(Topology::Pair);
    let harness = Harness::fresh().await.unwrap();
    let chain = harness.chain();
    let mut env = harness.env().await.unwrap();
    env.push(("EEZ_TICKET_TIMEOUT_MS", TICKET_TIMEOUT_MS.to_string()));
    let cfg = NodeConfig {
        genesis_path: Some(harness.l2_genesis_path()),
        ..Default::default()
    };
    let mut node = NodeHandle::start("silent-composer", &cfg, &env)
        .await
        .unwrap();
    let start = node.signal_cursor().unwrap();
    let slow = node.start_another_composer().await.unwrap();
    node.wait_for_composer_served(slow, start, TIMEOUT)
        .await
        .unwrap();
    wait_until_established(&node, slow, start).await;
    // Its block taken: it answers in time, so the tickets wait for it.
    send_through(&node, slow, ANVIL_KEY_2).await;
    // A tx a second to the other composer while the second one is late.
    let rpc = node.composer(0).unwrap().l2_rpc_url();
    let traffic = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let _ = send_l2_value_transfer(&rpc, ANVIL_KEY_1, ANVIL_ADDR_3, U256::from(1u64)).await;
        }
    });

    let slowed = node.signal_cursor().unwrap();
    node.composer(slow).unwrap().set_link_delay(LATE).unwrap();
    let slow_name = node
        .composer(slow)
        .unwrap()
        .compose_name()
        .unwrap()
        .to_owned();
    let affected = wait_for(TIMEOUT, || async {
        Ok(fell_behind_on(&node, slowed, &slow_name)?.first().copied())
    })
    .await
    .expect("no block ticket missed the late composer");
    chain.wait_for_l1_blocks(3, TIMEOUT).await.unwrap();

    // The late composer, late on every ticket, never caught up: the sequencer
    // logged it falling behind once. So no later block ticket waited for it
    // once the other composer's block had arrived.
    assert_eq!(
        fell_behind_on(&node, slowed, &slow_name).unwrap(),
        [affected],
        "the late composer was waited for again after ticket {affected}"
    );
    let answers = block_answers(&node, slowed, affected);
    assert!(
        !answers.is_empty(),
        "no Live block was built after the first miss"
    );
    let other = node.composer(0).unwrap().compose_name().unwrap();
    for answer in &answers {
        assert_eq!(
            answer.fields.get("composer").and_then(|name| name.as_str()),
            Some(other),
            "{:?}",
            answer.fields
        );
        // None ran to its deadline: each closed early, once the other
        // composer's block had arrived.
        assert!(
            !answer.bool("ran_to_deadline").unwrap(),
            "ticket {} after the first one the late composer missed (ticket {affected}) ran to its deadline",
            answer.u64("ticket").unwrap(),
        );
    }
    let own = fallbacks(&node, slowed);
    assert!(
        own.is_empty(),
        "the sequencer built blocks itself while a composer answered: {own:?}"
    );

    // On the grid: from the first of those blocks to the head, one block per
    // 2 s; the other composer's blocks carry txs and the Sync blocks are the
    // sequencer's.
    let l2 = ProviderBuilder::new().connect_http(node.sequencer_rpc_url().parse().unwrap());
    let from = answers[0].u64("block.number").unwrap();
    let to = l2.get_block_number().await.unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(
        to >= from + 3,
        "blocks {from}..={to} do not span a whole L1 slot"
    );
    let mut previous = l2
        .get_block_by_number((from - 1).into())
        .await
        .unwrap()
        .unwrap()
        .header;
    let (mut by_other, mut by_sequencer) = (0, 0);
    for number in from..=to {
        let block = l2
            .get_block_by_number(number.into())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            block.header.timestamp,
            previous.timestamp + 2,
            "block {number} is off the 2 s grid"
        );
        match node.composer_that_built(number).await.unwrap() {
            Some(0) => {
                by_other += 1;
                assert!(
                    !block.transactions.is_empty(),
                    "block {number} of the other composer carries no tx"
                );
            }
            None => by_sequencer += 1,
            Some(index) => panic!("composer {index} built block {number}"),
        }
        previous = block.header;
    }
    assert!(by_other > 0 && by_sequencer > 0, "blocks {from}..={to}");
    assert!(
        previous.timestamp + 4 >= now,
        "the head at {} is more than an L1 slot behind the clock at {now}",
        previous.timestamp
    );
    // Without the traffic, no block below is fuller than the one carrying the
    // tx sent.
    traffic.abort();

    // A third composer joins while the second is late.
    let joined = node.signal_cursor().unwrap();
    let late = node.start_another_composer().await.unwrap();
    node.wait_for_composer_served(late, joined, TIMEOUT)
        .await
        .unwrap();
    wait_until_established(&node, late, joined).await;
    send_through(&node, late, ANVIL_KEY_3).await;

    // The slow one answers in time again: tickets wait for it and take its
    // block.
    node.composer(slow)
        .unwrap()
        .set_link_delay(Duration::ZERO)
        .unwrap();
    send_through(&node, slow, ANVIL_KEY_2).await;

    // Hung, it costs at most one block ticket's wait, on the ticket it falls
    // behind on; resumed, it is served again. At most one block ticket
    // answered while it hung ran to its deadline.
    let paused = node.signal_cursor().unwrap();
    node.composer(slow).unwrap().pause().unwrap();
    wait_for(TIMEOUT, || async {
        Ok((block_answers(&node, paused, 0).len() >= 3).then_some(()))
    })
    .await
    .expect("the chain did not go on while a composer hung");
    let waited: Vec<NodeSignal> = block_answers(&node, paused, 0)
        .into_iter()
        .filter(|answer| answer.bool("ran_to_deadline").unwrap())
        .collect();
    assert!(
        waited.len() <= 1,
        "more than one block ticket ran to its deadline while a composer hung: {waited:?}"
    );
    let own = fallbacks(&node, paused);
    assert!(
        own.is_empty(),
        "the sequencer built blocks itself while composers answered: {own:?}"
    );
    let resumed = node.signal_cursor().unwrap();
    node.composer(slow).unwrap().resume().unwrap();
    node.wait_for_composer_served(slow, resumed, TIMEOUT)
        .await
        .unwrap();
    send_through(&node, slow, ANVIL_KEY_2).await;

    node.assert_pair_converged().await;
    node.assert_no_process_death();
}

/// How long the slowed composer's link holds back what it sends, in ms. The
/// cross-chain fixture's Sync trigger fires 900 ms before the proof-start
/// cutoff (two 1 s L2 blocks less 1000 ms of proof time and 100 ms of slack),
/// 700 ms before the Sync block's compose deadline, by which its rich Sync
/// answers are due. So the composer answers a block ticket that gets the whole
/// 500 ms timeout in time, but no block ticket of a trigger, whose share of
/// those 700 ms is at most a third; two such tickets that waited for it would
/// take more than the 700 ms.
const SLOW_LINK_MS: u64 = 400;

/// L1 blocks after the one it is sent at within which a deposit runs on L1.
const SETTLED_WITHIN: u64 = 3;

/// A composer whose answers come back within the ticket timeout, but too late
/// for every block a Sync trigger makes to wait for them, does not take the
/// time of the Sync block: a deposit the other composer holds settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pair_a_composer_on_a_slow_link_does_not_take_the_time_of_the_sync_block() {
    require_topology(Topology::Pair);
    let mut w = setup_cross_chain_with_builder_stub().await.unwrap();
    let start = w.node.signal_cursor().unwrap();
    let slow = w.node.start_another_composer().await.unwrap();
    let w = w;
    let node = &w.node;
    node.wait_for_composer_served(slow, start, TIMEOUT)
        .await
        .unwrap();
    let l1_rpc = w.l1_rpc();
    let l1 = ProviderBuilder::new().connect_http(l1_rpc.parse().unwrap());
    let sequencer = ProviderBuilder::new().connect_http(w.sequencer_rpc().parse().unwrap());

    let slowed = node.signal_cursor().unwrap();
    node.composer(slow)
        .unwrap()
        .set_link_delay(Duration::from_millis(SLOW_LINK_MS))
        .unwrap();
    // Block tickets wait for the slowed composer: it answers those with the
    // whole timeout, a live tick's among them, in time.
    wait_for(TIMEOUT, || async {
        let waited = block_answers(node, slowed, 0).iter().any(|answer| {
            let elapsed = answer.u64("elapsed_ms").unwrap();
            (SLOW_LINK_MS..TICKET_TIMEOUT_MS).contains(&elapsed)
        });
        Ok(waited.then_some(()))
    })
    .await
    .expect("no block ticket waited for the slowed composer's answer within the timeout");
    let credited_before = sequencer.get_balance(w.recipient).await.unwrap();
    let nonce = onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap();
    let sent_at = l1.get_block_number().await.unwrap();
    let front = node.composer(0).unwrap().l1_xchain_url();
    let hash = deposit(&w, &front, INBOUND_USER, nonce, 0).await;
    let receipt = wait_for(TIMEOUT, || async {
        let head = l1.get_block_number().await?;
        let receipt = l1.get_transaction_receipt(hash).await?;
        Ok((receipt.is_some() || head > sent_at + SETTLED_WITHIN).then_some(receipt))
    })
    .await
    .unwrap()
    .filter(|receipt| receipt.block_number.unwrap() <= sent_at + SETTLED_WITHIN)
    .unwrap_or_else(|| {
        panic!(
            "the deposit sent at L1 block {sent_at} did not run on L1 within {SETTLED_WITHIN} blocks{}",
            w.settlement_diagnostics()
        )
    });
    assert!(receipt.status(), "the deposit reverted on L1");
    let unit = U256::from(1_000_000_000_000_000u64);
    wait_for(TIMEOUT, || async {
        let credited = sequencer.get_balance(w.recipient).await?;
        Ok((credited == credited_before + unit).then_some(()))
    })
    .await
    .expect("L2 never credited the deposit");
    // A Sync trigger's share cut a block's time. Neither sign of it below can
    // appear without the shares: every block ticket would have the 500 ms
    // timeout and close on the slowed composer's answer, some 410 ms after it
    // was asked, and no block would be built without a ticket. Which sign
    // appears depends on the phase of the live ticks against the trigger.
    // While the trigger leaves its blocks 100 ms or more, each gets a ticket
    // of at most a third of its 700 ms, which runs to its deadline before the
    // slowed composer answers. When a live tick due just before the trigger
    // waits for that answer, the trigger starts some 400 ms late, its Future
    // block's share falls under 100 ms, and the sequencer builds that block
    // without a ticket, at every slot while the phase holds.
    wait_for(TIMEOUT, || async {
        let cut_short = block_answers(node, slowed, 0).iter().any(|answer| {
            answer.bool("ran_to_deadline").unwrap()
                && answer.u64("elapsed_ms").unwrap() < SLOW_LINK_MS
        });
        let built_without_ticket = node
            .signals_since(slowed)?
            .iter()
            .any(|signal| signal.name == signals::SEQUENCER_BLOCK_BUILT_WITHOUT_TICKET);
        Ok((cut_short || built_without_ticket).then_some(()))
    })
    .await
    .expect(
        "no block ticket ran to a deadline shorter than the slowed composer's answer, and no block was built without a ticket",
    );
    node.assert_no_process_death();
}

/// The nodes among `nodes` whose pool holds `hash`: they know the tx, and no
/// block of their chain has it. Panics when a node's RPC fails.
async fn pools_holding(nodes: &[(String, String)], hash: TxHash) -> Vec<String> {
    let mut holding = Vec::new();
    for (name, rpc) in nodes {
        let provider = ProviderBuilder::new().connect_http(rpc.parse().unwrap());
        let tx = provider
            .get_transaction_by_hash(hash)
            .await
            .unwrap_or_else(|err| panic!("{name}: eth_getTransactionByHash {hash}: {err}"));
        if tx.is_some_and(|tx| tx.block_number.is_none()) {
            holding.push(name.clone());
        }
    }
    holding
}
