//! Tickets over a real loopback socket: when they go out, what a block answer
//! must pass, and how a build ends without a composer's block.

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use alloy_consensus::transaction::TxHashRef as _;
use alloy_primitives::B256;
use eez_composer::{CandidateOutcome, Composer as _};
use eez_control_rpc::compose::v1::{Dispose, SubmitRefusal, Unit, answer, frame};
use eez_driver::{DriverError, REFUSED_BLOCKS, SlotKind};
use eez_primitives::Block;
use reth_primitives_traits::SealedBlock;
use tokio::time::Instant;

use crate::support::{
    AnsweredLines, Composer, FEE_RECIPIENT, HOUR_MS, NewPayloadAnswer, Sequencer, SkewedClock,
    WAIT, block_with, chain, changed, ended, is_accepted, l1_parent, next_ticket, refusal,
    rich_block, secret, several, sync_ticket_due_soon, system_tx, unavailable, user_tx,
};
use crate::{Ticket, TicketKind};

/// A ticket goes out only after the head of its parent; frames sent while it
/// waits for that head go out meanwhile. It closes on its composer's block,
/// before its deadline.
#[tokio::test]
async fn a_ticket_goes_out_only_after_the_head_of_its_parent() {
    let answered = AnsweredLines::capture();
    let blocks = chain(3);
    let mut sequencer = Sequencer::start(WAIT).await;
    sequencer.publish(&blocks[0]);
    let mut composer = sequencer.subscribe().await;
    assert_eq!(composer.head().await, blocks[0].hash());

    // The Sequencer builds on block 1 before its head is signed.
    let build = sequencer.build(SlotKind::Live, &blocks[1]);
    let dispose = frame::Kind::Dispose(Dispose::default());
    let session = sequencer.session_of(secret(0x1c));
    assert!(
        sequencer
            .composer
            .send_frame(secret(0x1c).instance(), session, dispose)
    );
    assert!(matches!(
        composer.next(WAIT).await,
        Some(frame::Kind::Dispose(_))
    ));
    assert_eq!(
        composer.next(Duration::from_millis(300)).await,
        None,
        "no ticket before the head of its parent",
    );
    sequencer.publish(&blocks[1]);
    assert_eq!(composer.head().await, blocks[1].hash());
    let ticket = composer.ticket().await;
    assert_eq!(
        (ticket.parent, ticket.timestamp),
        (blocks[1].num_hash(), blocks[2].timestamp)
    );
    assert!(is_accepted(
        &composer.submit_block(ticket.id, &blocks[2]).await
    ));
    assert_eq!(ended(build).await.unwrap().header.hash(), blocks[2].hash());
    assert_eq!(answered.ran_to_deadline(), [false]);
}

/// With no composer the build fails at once. A lone composer silent past the
/// deadline fails it then, and its late answer is refused.
#[tokio::test]
async fn without_a_block_the_build_fails_and_a_late_answer_is_refused() {
    let deadline = Duration::from_millis(1_000);
    let blocks = chain(3);
    let mut sequencer = Sequencer::start(deadline).await;
    let started = Instant::now();
    let reason = unavailable(ended(sequencer.build(SlotKind::Future, &blocks[1])).await);
    assert_eq!(reason, "no composer is connected");
    assert!(started.elapsed() < deadline, "{:?}", started.elapsed());
    let joined = sequencer.composer.composer_has_joined();
    assert!(!joined.load(Ordering::Relaxed));

    sequencer.publish(&blocks[1]);
    let mut composer = sequencer.subscribe().await;
    assert!(joined.load(Ordering::Relaxed));
    composer.head().await;
    let started = Instant::now();
    let build = sequencer.build(SlotKind::Live, &blocks[1]);
    let ticket = composer.ticket().await;
    assert_eq!(unavailable(ended(build).await), "no answer within 1000 ms");
    assert!(started.elapsed() >= deadline);
    let late = composer.submit_block(ticket.id, &blocks[2]).await;
    assert_eq!(refusal(&late), SubmitRefusal::Late, "{late:?}");
}

/// The Sync trigger gives a block less time than the timeout: its ticket
/// waits for a silent composer until then, takes the other's block and its
/// answered line says it ran to its deadline; the silent one falls behind.
#[tokio::test]
async fn a_ticket_closes_within_the_time_the_sync_trigger_gives() {
    let (timeout, within) = (Duration::from_millis(3_000), Duration::from_millis(300));
    let answered = AnsweredLines::capture();
    let (sequencer, mut composers, blocks) = several(timeout, &[0x1c, 0xb]).await;

    let started = Instant::now();
    let build = sequencer.build_within(SlotKind::Live, &blocks[1], Some(within));
    let ticket = next_ticket(&mut composers).await;
    assert!(is_accepted(
        &composers[1].submit_block(ticket.id, &blocks[2]).await
    ));
    assert_eq!(ended(build).await.unwrap().header.hash(), blocks[2].hash());
    let elapsed = started.elapsed();
    assert!(within <= elapsed && elapsed < timeout, "{elapsed:?}");
    assert_eq!(answered.ran_to_deadline(), [true]);
    assert!(sequencer.behind(0x1c));
}

/// Each check refuses the block answer that fails it, naming what failed;
/// the block that passes them all is taken.
#[tokio::test]
async fn every_block_check_refuses_its_block() {
    let sequencer = Sequencer::start(WAIT).await;
    let blocks = chain(3);
    let good = &blocks[2];
    let ticket = Ticket {
        sequencer_instance: sequencer.composer.instance(),
        id: 1,
        kind: TicketKind::Block(SlotKind::Live),
        parent: blocks[1].num_hash(),
        timestamp: good.timestamp,
    };
    let block = |block: &SealedBlock<Block>| {
        answer::Kind::Block(alloy_rlp::encode(block.clone().into_block()))
    };
    let with_a_system_tx = block_with(
        good.parent_hash,
        good.number,
        good.timestamp,
        FEE_RECIPIENT,
        vec![user_tx(0), system_tx(&[])],
    );
    let rows = [
        // The block is the child of the ticket's parent at the ticket's
        // timestamp, which only the caller of the header rule can pass.
        (
            block(&changed(good, |header| header.parent_hash = B256::ZERO)),
            SubmitRefusal::Invalid,
            "parent_hash is ",
        ),
        (
            block(&changed(good, |header| header.timestamp += 1)),
            SubmitRefusal::Invalid,
            "timestamp is ",
        ),
        // A field the header rule fixes and `newPayload` does not check; the
        // rule's other fields are tested with the rule.
        (
            block(&changed(good, |header| {
                header.mix_hash = B256::with_last_byte(1);
            })),
            SubmitRefusal::Invalid,
            "mix_hash is ",
        ),
        (
            block(&with_a_system_tx),
            SubmitRefusal::Invalid,
            "is a system transaction",
        ),
        (
            answer::Kind::Block(vec![0xc0]),
            SubmitRefusal::Malformed,
            "the block",
        ),
        (
            answer::Kind::Nothing(Unit {}),
            SubmitRefusal::Invalid,
            "does not fit",
        ),
    ];
    for (answer, expected, detail) in rows {
        let (reply, _) = sequencer.composer.check(answer, &ticket);
        assert_eq!(refusal(&reply), expected, "{reply:?}");
        assert!(reply.detail.contains(detail), "{detail}: {reply:?}");
    }
    // A tx this sequencer refuses: the reply names it. A block with another
    // tx passes, and so does this one once the refusal has expired.
    let refused_tx = *good.body().transactions[0].tx_hash();
    let refused_txs = &sequencer.composer.inner.refused;
    refused_txs.refuse([refused_tx], good.number);
    let (reply, _) = sequencer.composer.check(block(good), &ticket);
    assert_eq!(refusal(&reply), SubmitRefusal::RefusedTxs, "{reply:?}");
    assert_eq!(reply.refused_txs, [refused_tx.to_vec()]);
    let another_tx = block_with(
        good.parent_hash,
        good.number,
        good.timestamp,
        FEE_RECIPIENT,
        vec![user_tx(7)],
    );
    let (reply, _) = sequencer.composer.check(block(&another_tx), &ticket);
    assert!(is_accepted(&reply), "{reply:?}");
    refused_txs.expire(good.number + REFUSED_BLOCKS);
    let (reply, _) = sequencer.composer.check(block(good), &ticket);
    assert!(is_accepted(&reply), "{reply:?}");
}

/// A ticket's deadline goes out as the time left, so a ticket does not
/// depend on the two wall clocks agreeing: with the sequencer's an hour off
/// either way, a rich Sync ticket due by the sequencer's clock is composed
/// and taken, and a block ticket whose parent the composer never adopts is
/// answered "not ready" shortly before its deadline.
#[tokio::test]
async fn a_composer_answers_in_time_whatever_the_wall_clocks_say() {
    let blocks = chain(3);
    let deadline = Duration::from_millis(400);
    for offset in [-HOUR_MS, HOUR_MS] {
        let clock = SkewedClock(offset);
        let mut sequencer =
            Sequencer::start_with(deadline, Arc::new(SkewedClock(offset)), None).await;
        sequencer.publish(&blocks[0]);
        let composer = Composer::start(&sequencer, &blocks[0]).await;
        let slot = sync_ticket_due_soon(&blocks[0], &clock);
        composer.will_compose(rich_block(
            blocks[0].num_hash(),
            slot.timestamp,
            FEE_RECIPIENT,
            l1_parent().hash,
        ));
        let drain = ended(sequencer.compose(slot)).await.unwrap();
        assert!(drain.block.is_some(), "clock off by {offset} ms");
        sequencer
            .composer
            .candidate_outcome(1, CandidateOutcome::NotPosted)
            .await
            .unwrap();

        // The composer's head stays on block 0.
        sequencer.publish(&blocks[1]);
        let started = Instant::now();
        let reason = unavailable(ended(sequencer.build(SlotKind::Live, &blocks[1])).await);
        let waited = started.elapsed();
        assert!(
            reason.starts_with("the composer was not ready: the parent was not adopted in time"),
            "clock off by {offset} ms: {reason}"
        );
        assert!(
            waited >= deadline / 2,
            "clock off by {offset} ms: not ready after {waited:?}"
        );
        assert_eq!(composer.built(), 0);
    }
}

/// The head moves off the parent of an outstanding ticket, as when the
/// Deriver replaces it: the build ends as a stale parent, not as an
/// unavailable composer, whether no answer came or the engine could not
/// import the answer's block.
#[tokio::test]
async fn a_build_whose_parent_the_head_left_ends_as_a_stale_parent() {
    let blocks = chain(3);
    for answered in [false, true] {
        let mut sequencer = Sequencer::start(Duration::from_millis(300)).await;
        sequencer.publish(&blocks[1]);
        let mut composer = sequencer.subscribe().await;
        composer.head().await;
        let build = sequencer.build(SlotKind::Live, &blocks[1]);
        let ticket = composer.ticket().await;
        sequencer
            .committer
            .reorg_to(blocks[0].clone_sealed_header())
            .await
            .unwrap();
        if answered {
            sequencer.engine.answer_next(NewPayloadAnswer::Syncing);
            assert!(is_accepted(
                &composer.submit_block(ticket.id, &blocks[2]).await
            ));
        }
        match ended(build).await {
            Err(DriverError::StaleParent { expected, actual }) => {
                assert_eq!((expected, actual), (blocks[1].hash(), blocks[0].hash()));
            }
            other => panic!("answered {answered}: expected a stale parent, got {other:?}"),
        }
    }
}
