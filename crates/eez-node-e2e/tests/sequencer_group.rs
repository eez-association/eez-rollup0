//! Three `eez-sequencer` members that agree their chain through Raft
//! (`docs/conductor.md`), with a composer process that follows whichever
//! member leads through its member list. Each test sends pure L2 txs to the
//! leader and to the composer and a deposit and a withdrawal through the
//! composer, makes one thing happen to the group, and ends with every member,
//! the composer and an L1-derived follower on one chain at every height up to
//! the committed head, no tx landed twice, and later traffic settling. The L1
//! reorg test runs on Anvil, where no cross-chain tx can be composed, so it
//! sends pure L2 txs only.

use std::time::{Duration, Instant};

use alloy_primitives::{B256, TxHash, U256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_rpc_types_eth::BlockNumberOrTag;
use alloy_signer_local::PrivateKeySigner;
use eez_testkit::{
    ANVIL_ADDR_3, ANVIL_KEY_1, ANVIL_KEY_6, CrossChainWorld, Harness, NodeBinary, NodeConfig,
    NodeHandle, SignalCursor, Stop, Traffic, batches_posted,
    group::{self, CanonicalBlock},
    send_l2_value_transfer, setup_cross_chain_group, signals, wait_for, wait_for_l2_success,
};

const MEMBERS: usize = 3;
const TIMEOUT: Duration = Duration::from_mins(3);

/// Sends the pure L2 txs to a leader.
const TO_LEADER: &str = ANVIL_KEY_1;
/// Sends the pure L2 txs to the composer.
const TO_COMPOSER: &str = ANVIL_KEY_6;

/// The cross-chain fixture with its sequencer side run by a group of
/// [`MEMBERS`], the last `held_back` of them not started, and an L1-derived
/// follower.
async fn start(held_back: usize) -> (CrossChainWorld, NodeHandle) {
    let w = setup_cross_chain_group(MEMBERS, held_back, &[])
        .await
        .unwrap();
    let follower = w.start_l1_follower("group-follower").await.unwrap();
    (w, follower)
}

/// The L2 RPC of member `index`.
fn member_rpc(node: &NodeHandle, index: usize) -> String {
    node.member(index).unwrap().sequencer_rpc_url()
}

/// Sends a pure L2 tx to the leader `leader` and one to the composer, and a
/// deposit and a withdrawal through the composer.
async fn send_traffic(w: &CrossChainWorld, traffic: &mut Traffic, leader: usize) {
    traffic
        .send_l2(&member_rpc(&w.node, leader), TO_LEADER)
        .await
        .unwrap();
    traffic.send_l2(&w.l2_rpc(), TO_COMPOSER).await.unwrap();
    traffic.send_deposit(w, &w.l1_xchain()).await.unwrap();
    traffic.send_withdrawal(w, &w.l2_xchain()).await.unwrap();
}

/// Waits until everything `traffic` sent settled.
async fn settle(w: &CrossChainWorld, traffic: &Traffic) {
    traffic
        .wait_settled(w, &w.l2_rpc(), TIMEOUT)
        .await
        .unwrap_or_else(|err| panic!("{err:#}{}", w.settlement_diagnostics()));
}

/// How each test ends: more traffic settles in a later batch, every member,
/// the composer and `follower` return the same block at every height up to
/// the committed head, every tx of `traffic` landed once, and no process died.
async fn finish(w: &CrossChainWorld, follower: &NodeHandle, traffic: &mut Traffic) {
    let node = &w.node;
    let leader = node.wait_for_leader(TIMEOUT).await.unwrap();
    let posted = batches_posted(&w.l1_rpc(), w.cfg.eez_address, w.dep.deploy_block)
        .await
        .unwrap();
    send_traffic(w, traffic, leader).await;
    settle(w, traffic).await;
    assert!(
        batches_posted(&w.l1_rpc(), w.cfg.eez_address, w.dep.deploy_block)
            .await
            .unwrap()
            > posted,
        "the last traffic settled in no new batch"
    );
    agree(node, &[follower]).await;
    traffic
        .assert_landed_once(w, &w.l2_rpc())
        .await
        .unwrap_or_else(|err| panic!("{err:#}"));
    node.assert_no_process_death();
    follower.assert_no_process_death();
}

/// Waits until the group, its composer and `followers` agree at every height
/// up to the committed head.
async fn agree(node: &NodeHandle, followers: &[&NodeHandle]) {
    let height = node
        .wait_for_agreement(followers, TIMEOUT)
        .await
        .unwrap_or_else(|err| panic!("{err:#}"));
    eprintln!("the group, its composer and its follower agree up to block {height}");
}

/// The structured records member `index` emitted since `cursor`, a cursor
/// of the node.
fn member_signals(
    node: &NodeHandle,
    index: usize,
    cursor: SignalCursor,
) -> Vec<eez_testkit::NodeSignal> {
    node.member_signals_since(index, cursor).unwrap()
}

/// Waits until a member other than `old` leads, and returns it.
async fn wait_for_new_leader(node: &NodeHandle, old: usize) -> usize {
    wait_for(TIMEOUT, || async {
        let leader = node.wait_for_leader(TIMEOUT).await?;
        Ok((leader != old).then_some(leader))
    })
    .await
    .unwrap_or_else(|err| panic!("no member but {} came to lead: {err:#}", old + 1))
}

/// Waits until member `leader` took an answer of the composer to one of its
/// tickets after `cursor`, a cursor of the node.
async fn wait_for_composer_on(node: &NodeHandle, leader: usize, cursor: SignalCursor) {
    wait_for(TIMEOUT, || async {
        let served = node
            .member_signals_since(leader, cursor)?
            .iter()
            .any(|signal| signal.name == signals::SEQUENCER_TICKET_ANSWERED);
        Ok(served.then_some(()))
    })
    .await
    .unwrap_or_else(|err| panic!("the composer never served member {}: {err:#}", leader + 1));
}

/// Member `index`'s committed head as its `/status` names it.
async fn committed_head(node: &NodeHandle, index: usize) -> (u64, B256) {
    let status = node.member_status(index).await.unwrap();
    let head = &status["state"]["head"];
    (
        head["number"].as_u64().unwrap(),
        head["hash"].as_str().unwrap().parse().unwrap(),
    )
}

/// The index of the Raft log entry `field` of member `index`'s metrics names,
/// such as `purged` or `snapshot`.
async fn log_index(node: &NodeHandle, index: usize, field: &str) -> anyhow::Result<Option<u64>> {
    Ok(node.member_status(index).await?["metrics"][field]["index"].as_u64())
}

/// Whether the node at `rpc` knows the tx `hash`, pending or mined.
async fn knows(rpc: &str, hash: TxHash) -> bool {
    ProviderBuilder::new()
        .connect_http(rpc.parse().unwrap())
        .get_transaction_by_hash(hash)
        .await
        .is_ok_and(|tx| tx.is_some())
}

/// Batches settle and the members agree at every height, and the leader
/// builds every Future block itself: no answered ticket names one, and each
/// pays the sequencer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steady_state_leader_builds_every_future_block() {
    let (w, follower) = start(0).await;
    let leader = w.node.wait_for_leader(TIMEOUT).await.unwrap();
    let mut traffic = w.traffic().await.unwrap();
    send_traffic(&w, &mut traffic, leader).await;
    settle(&w, &traffic).await;
    finish(&w, &follower, &mut traffic).await;
    let node = &w.node;
    let mut future = Vec::new();
    let mut answered = Vec::new();
    for index in 0..MEMBERS {
        for signal in member_signals(node, index, SignalCursor::START) {
            let kind = |field: &str| signal.fields.get(field).and_then(|kind| kind.as_str());
            if signal.name == "eez.sequencer.block.produced" && kind("slot.kind") == Some("future")
            {
                future.push(signal.u64("block.number").unwrap());
            } else if signal.name == signals::SEQUENCER_TICKET_ANSWERED {
                assert_ne!(kind("kind"), Some("future"), "{:?}", signal.fields);
                answered.extend(signal.u64("block.number").ok());
            }
        }
    }
    assert!(!future.is_empty(), "the leader made no Future block");
    for number in future {
        assert!(
            !answered.contains(&number),
            "an answered ticket names the Future block {number}"
        );
        assert_eq!(
            node.composer_that_built(number).await.unwrap(),
            None,
            "a composer built the Future block {number}"
        );
    }
}

/// The leader is killed right after it sent a rich bundle, before its
/// verdict, with a pure L2 tx it took just before gossiped to the other
/// members. A standby takes over, the composer moves to it, the cross-chain
/// txs land once, the pure L2 tx lands on the new chain, and the killed member
/// comes back as a standby on the same chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_killed_with_a_rich_bundle_in_flight() {
    let (w, follower) = start(0).await;
    let node = &w.node;
    let old = node.wait_for_leader(TIMEOUT).await.unwrap();
    let mut traffic = w.traffic().await.unwrap();
    // The first deposit funds the withdrawals on L1.
    send_traffic(&w, &mut traffic, old).await;
    settle(&w, &traffic).await;

    let cursor = node.signal_cursor().unwrap();
    traffic.send_deposit(&w, &w.l1_xchain()).await.unwrap();
    traffic.send_withdrawal(&w, &w.l2_xchain()).await.unwrap();
    let dispatched = wait_for(TIMEOUT, || async {
        Ok(member_signals(node, old, cursor)
            .into_iter()
            .find(|signal| {
                signal.name == signals::COMPOSER_BUNDLE_DISPATCHED
                    && signal.u64("tx_count").is_ok_and(|txs| txs > 0)
            }))
    })
    .await
    .expect("the leader sent no rich bundle");
    let gossiped = traffic
        .send_l2(&member_rpc(node, old), TO_LEADER)
        .await
        .unwrap();
    let others: Vec<usize> = (0..MEMBERS).filter(|index| *index != old).collect();
    wait_for(TIMEOUT, || async {
        for index in &others {
            if !knows(&member_rpc(node, *index), gossiped).await {
                return Ok(None);
            }
        }
        Ok(Some(()))
    })
    .await
    .expect("the pure L2 tx sent to the leader did not reach the other members");
    node.member(old).unwrap().stop(Stop::Kill).await.unwrap();
    let sync_height = dispatched.u64("sync_height").unwrap();
    eprintln!(
        "killed member {} after it sent the rich bundle of Sync block {sync_height}",
        old + 1
    );
    // The bundle was still in flight: the killed leader never logged its verdict.
    let observed = member_signals(node, old, cursor)
        .into_iter()
        .find(|signal| {
            signal.name == signals::COMPOSER_BUNDLE_OBSERVED
                && signal.u64("sync_height").ok() == Some(sync_height)
        });
    assert!(
        observed.is_none(),
        "the killed leader observed its bundle before the kill: {observed:?}"
    );

    let new = wait_for_new_leader(node, old).await;
    wait_for_composer_on(node, new, cursor).await;
    settle(&w, &traffic).await;
    wait_for_l2_success(&member_rpc(node, new), gossiped, TIMEOUT)
        .await
        .expect("the pure L2 tx sent to the killed leader never landed");

    node.member(old).unwrap().start_again().unwrap();
    wait_for(TIMEOUT, || async {
        let status = node.member_status(old).await.ok();
        Ok(status
            .filter(|status| status["ready"] == false && status["metrics"]["state"] == "Follower")
            .map(|_| ()))
    })
    .await
    .expect("the killed member did not come back as a standby");
    finish(&w, &follower, &mut traffic).await;
}

/// How long the Raft relays hold each message to a member while the test
/// waits to cut a leader inside its run: far longer than reading the run's
/// Future block from the leader's log takes on a loaded runner. Replies are
/// not held, so a heartbeat's round trip (120 ms) stays within its timeout,
/// which is the heartbeat interval (200 ms), and heartbeats arrive at most
/// 320 ms apart, within the shortest election timeout (1 s).
const RAFT_DELAY: Duration = Duration::from_millis(120);

/// How often a pure L2 tx may go to the leader while the test waits for its
/// run: well within the time from a Sync trigger's second-to-last Live block
/// to its Future block, so one of the blocks the run holds carries one.
const TX_INTERVAL: Duration = Duration::from_millis(50);

/// The most txs of [`TO_LEADER`] the test lets wait unmined on any node:
/// within reth's 16 per sender, past which a peer refuses the gossiped copies
/// and only the leader holds them (`docs/conductor.md`).
const MAX_UNMINED: u64 = 8;

/// How many txs of [`TO_LEADER`] some node has not mined: the leader
/// `leader`'s pending nonce less the lowest mined nonce among the members and
/// the composer.
async fn unmined(node: &NodeHandle, leader: usize) -> u64 {
    let from = TO_LEADER.parse::<PrivateKeySigner>().unwrap().address();
    let provider = |rpc: &str| ProviderBuilder::new().connect_http(rpc.parse().unwrap());
    let sent = provider(&member_rpc(node, leader))
        .get_transaction_count(from)
        .pending()
        .await
        .unwrap();
    let mut mined = sent;
    for rpc in (0..MEMBERS)
        .map(|index| member_rpc(node, index))
        .chain([node.l2_rpc_url()])
    {
        mined = mined.min(
            provider(&rpc)
                .get_transaction_count(from)
                .latest()
                .await
                .unwrap(),
        );
    }
    sent - mined
}

/// Delays the group's Raft messages by [`RAFT_DELAY`] and sends pure L2 txs to
/// the leader `leader`, at most [`MAX_UNMINED`] unmined at a time, until it
/// adopts a Future block, which it does before its run's write. Then cuts the
/// leader's Raft traffic, which drops that write in the relays before it
/// reaches a peer, and ends the delay. Returns when the cut came and the
/// blocks the leader holds above its committed head.
async fn cut_inside_a_run(
    node: &NodeHandle,
    traffic: &mut Traffic,
    leader: usize,
) -> (Instant, Vec<(u64, CanonicalBlock)>) {
    let rpc = member_rpc(node, leader);
    node.set_raft_delay(RAFT_DELAY).unwrap();
    // After the delay: the write of a Future block read below is still held.
    let cursor = node.signal_cursor().unwrap();
    let adopted = async {
        loop {
            let future = member_signals(node, leader, cursor).iter().any(|signal| {
                signal.name == "eez.sequencer.block.produced"
                    && signal
                        .fields
                        .get("slot.kind")
                        .and_then(|kind| kind.as_str())
                        == Some("future")
            });
            if future {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    let mut adopted = std::pin::pin!(adopted);
    tokio::time::timeout(TIMEOUT, async {
        loop {
            // A send runs to its end: `traffic` records a tx once the call returns.
            if unmined(node, leader).await < MAX_UNMINED {
                traffic.send_l2(&rpc, TO_LEADER).await.unwrap();
            }
            tokio::select! {
                () = &mut adopted => return,
                () = tokio::time::sleep(TX_INTERVAL) => {}
            }
        }
    })
    .await
    .expect("the leader adopted no Future block");
    node.set_raft_cut(leader, true).unwrap();
    let cut_at = Instant::now();
    let unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    eprintln!(
        "cut member {} at {unix_ms} ms after the Unix epoch",
        leader + 1
    );
    node.set_raft_delay(Duration::ZERO).unwrap();
    let (committed, _) = committed_head(node, leader).await;
    let latest = ProviderBuilder::new()
        .connect_http(rpc.parse().unwrap())
        .get_block_number()
        .await
        .unwrap();
    let blocks = group::canonical_blocks(&rpc, latest).await.unwrap();
    let above = (committed + 1..=latest)
        .zip(
            blocks
                .get(committed as usize + 1..)
                .unwrap_or_default()
                .iter()
                .cloned(),
        )
        .collect();
    (cut_at, above)
}

/// The leader loses its Raft peers while the composer still reaches it and
/// while it holds blocks above the committed head: a Sync trigger's last Live
/// block and Future blocks, adopted before their run's write, which the cut
/// keeps from every peer. A pure L2 tx the cut leader never took then goes to
/// the composer, so the new leader cannot build the held blocks as they were.
/// The cut leader stands by within its health timeout and, still cut, serves
/// its committed head again before its watchdog quarantines it; every block
/// it held leaves its chain and the new leader's, and their pure L2 txs land later on
/// the new leader's chain; the composer follows the new leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_cut_off_from_its_raft_peers() {
    let (w, follower) = start(0).await;
    let node = &w.node;
    let old = node.wait_for_leader(TIMEOUT).await.unwrap();
    let mut traffic = w.traffic().await.unwrap();
    send_traffic(&w, &mut traffic, old).await;
    settle(&w, &traffic).await;

    let cursor = node.signal_cursor().unwrap();
    let (cut_at, held) = cut_inside_a_run(node, &mut traffic, old).await;
    assert!(
        held.iter().any(|(_, block)| !block.txs.is_empty()),
        "no block the cut leader held above the committed head carries a tx: {held:?}"
    );
    traffic.send_l2(&w.l2_rpc(), TO_COMPOSER).await.unwrap();
    let bound = group::HEALTH_TIMEOUT + group::RPC_TIMEOUT;
    wait_for(bound + Duration::from_secs(5), || async {
        Ok((node.member_status(old).await?["ready"] == false).then_some(()))
    })
    .await
    .expect("the cut leader never stood by");
    let stood_by = cut_at.elapsed();
    eprintln!("the cut leader stood by after {stood_by:?}");
    assert!(
        stood_by <= bound,
        "the cut leader stood by after {stood_by:?}, past its health timeout and one write ({bound:?})"
    );
    // The failed write drops the blocks the log does not name at once: the
    // cut leader serves its committed head again while it is still cut, before
    // its watchdog quarantines it.
    let (_, committed) = committed_head(node, old).await;
    let old_rpc = member_rpc(node, old);
    wait_for(group::HEALTH_TIMEOUT, || async {
        let quarantined = node.member_status(old).await?["quarantined"] == true;
        let latest = ProviderBuilder::new()
            .connect_http(old_rpc.parse().unwrap())
            .get_block_by_number(BlockNumberOrTag::Latest)
            .await?
            .map(|block| block.header.hash);
        if latest != Some(committed) {
            return Ok(None);
        }
        anyhow::ensure!(!quarantined, "it left them only once quarantined");
        Ok(Some(()))
    })
    .await
    .expect("the cut leader kept serving blocks above its committed head");
    eprintln!(
        "the cut leader served its committed head again {:?} after it stood by",
        cut_at.elapsed().saturating_sub(stood_by)
    );
    let new = wait_for_new_leader(node, old).await;
    wait_for_composer_on(node, new, cursor).await;

    let (old_rpc, new_rpc) = (member_rpc(node, old), member_rpc(node, new));
    wait_for(TIMEOUT, || async {
        for (number, block) in &held {
            for rpc in [&old_rpc, &new_rpc] {
                let at = ProviderBuilder::new()
                    .connect_http(rpc.parse().unwrap())
                    .get_block_by_number(BlockNumberOrTag::Number(*number))
                    .await?
                    .map(|at| at.header.hash);
                if at == Some(block.hash) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(()))
    })
    .await
    .expect("a block the log does not name stayed on the cut leader's or the new leader's chain");
    eprintln!(
        "the {} blocks the cut leader held above the committed head, with {} txs, left the chain",
        held.len(),
        held.iter().map(|(_, block)| block.txs.len()).sum::<usize>()
    );
    for tx in held.iter().flat_map(|(_, block)| &block.txs) {
        wait_for_l2_success(&new_rpc, *tx, TIMEOUT)
            .await
            .unwrap_or_else(|err| {
                panic!("the pure L2 tx {tx} of a dropped block never landed: {err:#}")
            });
        let landed_in = ProviderBuilder::new()
            .connect_http(new_rpc.parse().unwrap())
            .get_transaction_receipt(*tx)
            .await
            .unwrap()
            .and_then(|receipt| receipt.block_hash);
        assert!(
            !held.iter().any(|(_, block)| Some(block.hash) == landed_in),
            "the pure L2 tx {tx} is read in a dropped block"
        );
    }

    node.set_raft_cut(old, false).unwrap();
    finish(&w, &follower, &mut traffic).await;
}

/// Leadership moves by `/admin/transfer` to the last member, which the
/// composer tries after a standby. The composer follows it, the old leader
/// takes no answer after the move, and settlement goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_transferred_to_a_member_late_in_the_list() {
    let (w, follower) = start(0).await;
    let node = &w.node;
    let old = node.wait_for_leader(TIMEOUT).await.unwrap();
    // The composer lists the members in member order; the target is never
    // the first.
    let target = if old == MEMBERS - 1 { 1 } else { MEMBERS - 1 };
    let mut traffic = w.traffic().await.unwrap();
    send_traffic(&w, &mut traffic, old).await;
    settle(&w, &traffic).await;

    let target_cursor = node.signal_cursor().unwrap();
    node.transfer_leadership(old, target).await.unwrap();
    let moved = node.signal_cursor().unwrap();
    wait_for(TIMEOUT, || async {
        Ok((node.wait_for_leader(TIMEOUT).await? == target).then_some(()))
    })
    .await
    .expect("the target member never came to lead");
    wait_for_composer_on(node, target, target_cursor).await;
    finish(&w, &follower, &mut traffic).await;
    let late: Vec<_> = member_signals(node, old, moved)
        .into_iter()
        .filter(|signal| signal.name == signals::SEQUENCER_TICKET_ANSWERED)
        .collect();
    assert!(
        late.is_empty(),
        "member {} took {} answers after it handed its leadership over: {:?}",
        old + 1,
        late.len(),
        late.first().map(|signal| &signal.fields)
    );
}

/// How long the leader may take to purge its first log entry. It takes a
/// snapshot every 128 entries and keeps the 128 before it (`eez-conductor`),
/// so it first purges at about entry 256; the group writes 0.8 to 1 entry a
/// second (heads, runs and deliveries), so that comes 250 to 330 s after it
/// starts. This allows about half as much again.
const PURGE_TIMEOUT: Duration = Duration::from_mins(8);

/// A member that was down while the group advanced, past the log entries the
/// leader compacted into a snapshot, joins by that snapshot and holds the
/// same chain. The binary sends a snapshot in pieces of 4 MiB; a test cannot
/// make them smaller, so this one takes a single piece.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn member_down_while_the_group_advanced_joins_by_snapshot() {
    let (w, follower) = start(1).await;
    let node = &w.node;
    let down = MEMBERS - 1;
    let leader = node.wait_for_leader(TIMEOUT).await.unwrap();
    let mut traffic = w.traffic().await.unwrap();
    send_traffic(&w, &mut traffic, leader).await;
    settle(&w, &traffic).await;
    // The member never held an entry, so once the leader purged one only a
    // snapshot can bring it in.
    let purged = wait_for(PURGE_TIMEOUT, || log_index(node, leader, "purged"))
        .await
        .expect("the leader purged no log entry");
    let status = node.member_status(leader).await.unwrap();
    let written = &status["metrics"]["last_log_index"];
    eprintln!("the leader purged up to entry {purged} with its log at entry {written}");
    node.member(down).unwrap().start_again().unwrap();
    let installed = wait_for(TIMEOUT, || async {
        Ok(log_index(node, down, "snapshot").await.ok().flatten())
    })
    .await
    .expect("the member that was down holds no snapshot");
    assert!(
        installed >= purged,
        "the member's snapshot ends at entry {installed}, before the leader's purged entry {purged}"
    );
    finish(&w, &follower, &mut traffic).await;
}

/// Every member is stopped, for two L1 blocks, and started again. The first
/// leader's catch-up, which its first Sync trigger makes, is built by the
/// sequencer, asking the composer nothing; then the composer follows it and
/// settlement resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whole_group_stopped_and_started_again() {
    let (w, follower) = start(0).await;
    let node = &w.node;
    let leader = node.wait_for_leader(TIMEOUT).await.unwrap();
    let mut traffic = w.traffic().await.unwrap();
    send_traffic(&w, &mut traffic, leader).await;
    settle(&w, &traffic).await;

    for member in node.sequencers() {
        member.stop(Stop::Term).await.unwrap();
    }
    // Down while L1 makes two blocks, so closing the next L1 slot takes more
    // blocks than one slot holds: a catch-up.
    let l1 = ProviderBuilder::new().connect_http(w.l1_rpc().parse().unwrap());
    let stopped_at = l1.get_block_number().await.unwrap();
    wait_for(TIMEOUT, || async {
        Ok((l1.get_block_number().await? >= stopped_at + 2).then_some(()))
    })
    .await
    .expect("L1 made no blocks while the group was down");
    let cursor = node.signal_cursor().unwrap();
    for member in node.sequencers() {
        member.start_again().unwrap();
    }
    let leader = node.wait_for_leader(TIMEOUT).await.unwrap();
    let records = wait_for(TIMEOUT, || async {
        let records = member_signals(node, leader, cursor);
        Ok(records
            .iter()
            .any(|signal| signal.name == "eez.sequencer.catchup.built")
            .then_some(records))
    })
    .await
    .expect("the first leader after the restart built no catch-up");
    let built = records
        .iter()
        .find(|signal| signal.name == "eez.sequencer.catchup.built")
        .unwrap();
    let catch_up = built.u64("first").unwrap()..=built.u64("last").unwrap();
    eprintln!("the first leader after the restart caught up blocks {catch_up:?}");
    let answered: Vec<u64> = records
        .iter()
        .filter(|signal| signal.name == signals::SEQUENCER_TICKET_ANSWERED)
        .filter_map(|signal| signal.u64("block.number").ok())
        .filter(|number| catch_up.contains(number))
        .collect();
    assert!(
        answered.is_empty(),
        "the first leader took answers to tickets for blocks {answered:?} of its catch-up"
    );
    wait_for_composer_on(node, leader, cursor).await;
    finish(&w, &follower, &mut traffic).await;
    for number in catch_up {
        assert_eq!(
            node.composer_that_built(number).await.unwrap(),
            None,
            "the composer built block {number} of the catch-up"
        );
    }
}

/// An L1 reorg on Anvil under three members: every member ends on the same
/// chain, the leader keeps writing, and the log's base moves to a lower L2
/// block only with another L1 block. Anvil's L1 cannot compose cross-chain
/// txs, so the traffic is pure L2 txs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l1_reorg_under_the_group() {
    let harness = Harness::fresh().await.unwrap();
    let chain = harness.chain();
    let cfg = NodeConfig {
        genesis_path: Some(harness.l2_genesis_path()),
        sequencers: MEMBERS,
        ..Default::default()
    };
    let follower_cfg = NodeConfig {
        binary: NodeBinary::Follower,
        genesis_path: Some(harness.l2_genesis_path()),
        ..Default::default()
    };
    let (env, follower_env) = (
        harness.env().await.unwrap(),
        harness.follower_env().await.unwrap(),
    );
    let (node, follower) = tokio::try_join!(
        NodeHandle::start("group", &cfg, &env),
        NodeHandle::start("group-follower", &follower_cfg, &follower_env),
    )
    .unwrap();
    let leader = node.wait_for_leader(TIMEOUT).await.unwrap();
    let mut sent = Vec::new();
    for (rpc, key) in [
        (member_rpc(&node, leader), TO_LEADER),
        (node.l2_rpc_url(), TO_COMPOSER),
    ] {
        let hash = send_l2_value_transfer(&rpc, key, ANVIL_ADDR_3, U256::from(1u64))
            .await
            .unwrap();
        wait_for_l2_success(&rpc, hash, TIMEOUT).await.unwrap();
        sent.push(hash);
    }
    chain.wait_for_batches(2, TIMEOUT).await.unwrap();

    let base = |status: &serde_json::Value| {
        let base = &status["state"]["base"];
        (
            base["l2_number"].as_u64().unwrap(),
            base["l1_number"].as_u64().unwrap(),
            base["l1_hash"].as_str().unwrap().to_owned(),
        )
    };
    let (committed_before, _) = committed_head(&node, leader).await;
    let mut last = base(&node.member_status(leader).await.unwrap());
    harness.anvil.reorg(3).await.unwrap();
    // Watch the base through the reorg, for 30 s and until it moved back once:
    // each move to a lower L2 block comes with another L1 block.
    let mut moved_back = 0;
    let watched = Instant::now();
    while watched.elapsed() < TIMEOUT
        && (moved_back == 0 || watched.elapsed() < Duration::from_secs(30))
    {
        let Ok(leader) = node.wait_for_leader(Duration::from_secs(5)).await else {
            continue;
        };
        let Ok(status) = node.member_status(leader).await else {
            continue;
        };
        let now = base(&status);
        if now.0 < last.0 {
            moved_back += 1;
            assert!(
                now.1 != last.1 || now.2 != last.2,
                "the base moved from L2 block {} to {} on the same L1 block {} ({})",
                last.0,
                now.0,
                now.1,
                now.2
            );
        }
        last = now;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        moved_back > 0,
        "the base never moved back through the reorg"
    );
    node.wait_for_reorg_seen(TIMEOUT).await.unwrap();

    let leader = node.wait_for_leader(TIMEOUT).await.unwrap();
    let batches = chain.batches_posted().await.unwrap();
    for (rpc, key) in [
        (member_rpc(&node, leader), TO_LEADER),
        (node.l2_rpc_url(), TO_COMPOSER),
    ] {
        let hash = send_l2_value_transfer(&rpc, key, ANVIL_ADDR_3, U256::from(1u64))
            .await
            .unwrap();
        wait_for_l2_success(&rpc, hash, TIMEOUT).await.unwrap();
        sent.push(hash);
    }
    chain
        .wait_for_batches_or_node_failure(batches + 1, &[&node, &follower], TIMEOUT)
        .await
        .expect("no batch landed after the reorg");
    let (committed_after, _) = committed_head(&node, leader).await;
    assert!(
        committed_after > committed_before,
        "the leader wrote no head past block {committed_before} after the reorg"
    );
    agree(&node, &[&follower]).await;
    for hash in &sent {
        wait_for_l2_success(&member_rpc(&node, leader), *hash, TIMEOUT)
            .await
            .unwrap();
    }
    group::assert_landed_once(&member_rpc(&node, leader), &sent)
        .await
        .unwrap_or_else(|err| panic!("{err:#}"));
    node.assert_no_process_death();
    follower.assert_no_process_death();
}
