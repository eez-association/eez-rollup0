//! Several composers on one sequencer, over a real loopback socket: the best
//! block reth accepts is taken, a composer that misses a ticket is not waited
//! for until it answers in time, and the session an answer carries says who
//! sent it.

use std::{task::Poll, time::Duration};

use alloy_primitives::{B128, Signature};
use eez_control_rpc::compose::v1::{
    Answer, Dispose, SubmitRefusal, answer, compose_client::ComposeClient, frame,
};
use eez_driver::SlotKind;
use eez_primitives::{Block, EezTxEnvelope};
use reth_primitives_traits::SealedBlock;
use tokio::time::Instant;
use tonic::Code;

use crate::secret::Secret;
use crate::sessions::MAX_COMPOSERS;
use crate::support::{
    EngineCall, FEE_RECIPIENT, Sequencer, WAIT, block_with, changed, config, ended, eventually,
    fuller, is_accepted, next_ticket, refusal, secret, several, unavailable,
};

/// Long enough to tell that no frame comes.
const QUIET: Duration = Duration::from_millis(300);

/// The block answers of a ticket, imported best first until reth accepts
/// one: the fuller block A and B both sent is imported once, refused, and
/// strikes both; C's is taken. On the next ticket their fuller block ranks
/// below C's.
#[tokio::test]
async fn a_refused_block_is_imported_once_and_strikes_every_composer_that_sent_it() {
    let (sequencer, mut composers, blocks) = several(WAIT, &[0xa, 0xb, 0xc]).await;
    let (full, plain) = (changed(&blocks[2], fuller), blocks[2].clone());
    sequencer.engine.reject_next();
    for round in 0..2 {
        let build = sequencer.build(SlotKind::Live, &blocks[1]);
        let ticket = next_ticket(&mut composers).await;
        for (composer, block) in composers.iter_mut().zip([&full, &full, &plain]) {
            assert!(is_accepted(&composer.submit_block(ticket.id, block).await));
        }
        assert_eq!(
            ended(build).await.unwrap().header.hash(),
            plain.hash(),
            "round {round}"
        );
        if round == 0 {
            assert_eq!(
                sequencer.engine.calls(),
                [
                    EngineCall::NewPayload(full.hash()),
                    EngineCall::NewPayload(plain.hash())
                ]
            );
            assert!(sequencer.struck(0xa, &ticket) && sequencer.struck(0xb, &ticket));
            assert!(!sequencer.struck(0xc, &ticket));
        }
    }
}

/// A's block, the fullest, is over the data limit: it is not imported and
/// strikes A, and B's, next in rank, is taken.
#[tokio::test]
async fn a_block_over_the_data_limit_strikes_its_composer_and_the_next_is_taken() {
    let (sequencer, mut composers, blocks) = several(WAIT, &[0xa, 0xb]).await;
    let parent = &blocks[1];
    let tx = alloy_consensus::TxLegacy {
        input: vec![1; 1_000].into(),
        ..Default::default()
    };
    let tx = alloy_consensus::Signed::new_unhashed(tx, Signature::test_signature());
    let over = block_with(
        parent.hash(),
        parent.number + 1,
        parent.timestamp + 2,
        FEE_RECIPIENT,
        vec![EezTxEnvelope::Ethereum(tx.into())],
    );
    let over = changed(&over, fuller);
    let build = sequencer.build(SlotKind::Live, parent);
    let ticket = next_ticket(&mut composers).await;
    for (composer, block) in composers.iter_mut().zip([&over, &blocks[2]]) {
        assert!(is_accepted(&composer.submit_block(ticket.id, block).await));
    }
    assert_eq!(ended(build).await.unwrap().header.hash(), blocks[2].hash());
    assert_eq!(
        sequencer.engine.calls(),
        [EngineCall::NewPayload(blocks[2].hash())]
    );
    assert!(sequencer.struck(0xa, &ticket) && !sequencer.struck(0xb, &ticket));
}

/// A ticket that runs to its deadline still imports its best block, and no
/// other: reth refuses A's, which strikes A, and B's behind it is refused for
/// time, unimported and without a strike, so the build fails and the
/// fallback builds the block. C, silent, keeps the ticket open to its
/// deadline.
#[tokio::test]
async fn past_the_deadline_only_the_best_block_is_imported() {
    let timeout = Duration::from_millis(500);
    let (sequencer, mut composers, blocks) = several(timeout, &[0xa, 0xb, 0xc]).await;
    let full = changed(&blocks[2], fuller);
    sequencer.engine.reject_next();
    let build = sequencer.build(SlotKind::Live, &blocks[1]);
    let ticket = next_ticket(&mut composers).await;
    for (composer, block) in composers.iter_mut().zip([&full, &blocks[2]]) {
        assert!(is_accepted(&composer.submit_block(ticket.id, block).await));
    }
    let reason = unavailable(ended(build).await);
    assert_eq!(
        sequencer.engine.calls(),
        [EngineCall::NewPayload(full.hash())]
    );
    assert!(sequencer.struck(0xa, &ticket) && !sequencer.struck(0xb, &ticket));
    assert!(
        reason.contains("the ticket's deadline passed before it was imported"),
        "{reason}"
    );
}

/// B gives no usable answer to a ticket: silent, not ready or failed. It
/// falls behind, and the next tickets close at once on A's block. Its block
/// in time to one of them, closed as it is, catches it up, and it is waited
/// for again.
#[tokio::test]
async fn a_composer_without_a_usable_answer_is_not_waited_for_until_it_answers_in_time() {
    // The late answer to the burst's first ticket comes after all three of
    // the burst's tickets and must beat that ticket's deadline: room for a
    // slow runner.
    let timeout = Duration::from_millis(3_000);
    let rows = [
        None,
        Some(answer::Kind::NotReady("its head is behind".to_owned())),
        Some(answer::Kind::Failed("the build failed".to_owned())),
    ];
    for b_answer in rows {
        let (sequencer, mut composers, blocks) = several(timeout, &[0xa, 0xb]).await;
        let build = sequencer.build(SlotKind::Live, &blocks[1]);
        let ticket = next_ticket(&mut composers).await;
        assert!(is_accepted(
            &composers[0].submit_block(ticket.id, &blocks[2]).await
        ));
        if let Some(kind) = b_answer.clone() {
            assert!(is_accepted(&composers[1].submit(ticket.id, kind).await));
        }
        ended(build).await.unwrap();
        assert!(sequencer.behind(0xb), "{b_answer:?}");

        let mut burst = Vec::new();
        for _ in 0..3 {
            let started = Instant::now();
            let build = sequencer.build(SlotKind::Live, &blocks[1]);
            let ticket = next_ticket(&mut composers).await;
            assert!(is_accepted(
                &composers[0].submit_block(ticket.id, &blocks[2]).await
            ));
            ended(build).await.unwrap();
            assert!(started.elapsed() < timeout, "{b_answer:?}");
            burst.push(ticket.id);
        }
        let late = composers[1].submit_block(burst[0], &blocks[2]).await;
        assert_eq!(refusal(&late), SubmitRefusal::Late, "{late:?}");
        assert!(!sequencer.behind(0xb), "{b_answer:?}");

        let started = Instant::now();
        let build = sequencer.build(SlotKind::Live, &blocks[1]);
        let ticket = next_ticket(&mut composers).await;
        assert!(is_accepted(
            &composers[0].submit_block(ticket.id, &blocks[2]).await
        ));
        ended(build).await.unwrap();
        assert!(
            started.elapsed() >= timeout,
            "{b_answer:?}: B is waited for again"
        );
    }
}

/// A and B both missed a ticket's deadline: the next ticket takes the first
/// block either sends, at once.
#[tokio::test]
async fn when_every_composer_is_behind_the_first_block_closes_the_ticket() {
    let timeout = Duration::from_millis(1_000);
    let (sequencer, mut composers, blocks) = several(timeout, &[0xa, 0xb]).await;
    unavailable(ended(sequencer.build(SlotKind::Live, &blocks[1])).await);
    next_ticket(&mut composers).await;

    let started = Instant::now();
    let build = sequencer.build(SlotKind::Live, &blocks[1]);
    let ticket = next_ticket(&mut composers).await;
    assert!(is_accepted(
        &composers[1].submit_block(ticket.id, &blocks[2]).await
    ));
    assert_eq!(ended(build).await.unwrap().header.hash(), blocks[2].hash());
    assert!(started.elapsed() < timeout, "{:?}", started.elapsed());
}

/// An answer counts for the session its secret stands for, whatever
/// connection sends it, to a ticket of this sequencer process that went to
/// that session, and once.
#[tokio::test]
async fn an_answer_counts_once_for_the_session_of_its_secret() {
    let (sequencer, mut composers, blocks) = several(WAIT, &[0xa, 0xb]).await;
    let build = sequencer.build(SlotKind::Live, &blocks[1]);
    let ticket = next_ticket(&mut composers).await;
    let block = |block: &SealedBlock<Block>| {
        answer::Kind::Block(alloy_rlp::encode(block.clone().into_block()))
    };
    let own = composers[0].sequencer.to_vec();
    let answer = |ticket_id: u64, sequencer: Vec<u8>, byte: u8| Answer {
        ticket_id: Some(ticket_id),
        kind: Some(block(&blocks[2])),
        sequencer_instance: sequencer,
        secret: secret(byte).to_vec(),
    };
    let rows = [
        (
            answer(ticket.id, B128::repeat_byte(0x77).to_vec(), 0xa),
            SubmitRefusal::WrongSequencer,
        ),
        (answer(ticket.id, Vec::new(), 0xa), SubmitRefusal::Malformed),
        (
            answer(ticket.id, own.clone(), 0x99),
            SubmitRefusal::UnknownSession,
        ),
        (
            answer(ticket.id + 1, own.clone(), 0xa),
            SubmitRefusal::UnknownTicket,
        ),
    ];
    for (answer, expected) in rows {
        let reply = composers[0].rpc.submit(answer).await.unwrap().into_inner();
        assert_eq!(refusal(&reply), expected, "{reply:?}");
    }
    // A's secret on B's connection: A's answer.
    let full = changed(&blocks[2], fuller);
    let a = composers[0].secret;
    assert!(is_accepted(
        &composers[1].submit_in(a, ticket.id, block(&full)).await
    ));
    let again = composers[0].submit_block(ticket.id, &blocks[2]).await;
    assert_eq!(refusal(&again), SubmitRefusal::Duplicate, "{again:?}");
    assert!(is_accepted(
        &composers[1].submit_block(ticket.id, &blocks[2]).await
    ));
    assert_eq!(ended(build).await.unwrap().header.hash(), full.hash());
    // A composer that joined after the ticket went out is not one it waits for.
    let mut later = sequencer.subscribe_as(secret(0xc)).await;
    let reply = later.submit_block(ticket.id, &blocks[2]).await;
    assert_eq!(refusal(&reply), SubmitRefusal::UnknownTicket, "{reply:?}");
}

/// A `Submit` dropped while its answer is being checked does not drop the
/// answer: it is checked, recorded and taken, before the ticket's deadline.
#[tokio::test]
async fn an_answer_is_taken_though_its_submit_is_dropped_during_its_checks() {
    let (sequencer, mut composers, blocks) = several(Duration::from_secs(3), &[0xa]).await;
    let build = sequencer.build(SlotKind::Live, &blocks[1]);
    let ticket = next_ticket(&mut composers).await;
    let answer = Answer {
        ticket_id: Some(ticket.id),
        kind: Some(answer::Kind::Block(alloy_rlp::encode(
            blocks[2].clone().into_block(),
        ))),
        sequencer_instance: composers[0].sequencer.to_vec(),
        secret: composers[0].secret.to_vec(),
    };
    // One poll: the answer arrives and its checks start; then the call is dropped.
    let mut submit = Box::pin(sequencer.composer.take_answer(answer));
    let polled = std::future::poll_fn(|cx| Poll::Ready(submit.as_mut().poll(cx))).await;
    assert!(polled.is_pending(), "{polled:?}");
    drop(submit);
    assert_eq!(ended(build).await.unwrap().header.hash(), blocks[2].hash());
}

/// An answer whose composer's session ends during its checks is refused, and
/// its block is not taken: its composer could hear no outcome. The ticket
/// stops waiting for that composer, long before its deadline.
#[tokio::test]
async fn an_answer_whose_session_ended_during_its_checks_is_refused() {
    let (sequencer, mut composers, blocks) = several(10 * WAIT, &[0xa]).await;
    let build = sequencer.build(SlotKind::Live, &blocks[1]);
    let ticket = next_ticket(&mut composers).await;
    let answer = Answer {
        ticket_id: Some(ticket.id),
        kind: Some(answer::Kind::Block(alloy_rlp::encode(
            blocks[2].clone().into_block(),
        ))),
        sequencer_instance: composers[0].sequencer.to_vec(),
        secret: composers[0].secret.to_vec(),
    };
    let (arrived, kind) = sequencer.composer.arrive(answer).unwrap();
    let (reply, checked) = sequencer.composer.check(kind, &arrived.ticket);
    let instance = composers[0].secret.instance();
    sequencer.composer.lock().sessions.remove(instance);
    let (reply, _) = sequencer.composer.record(arrived, reply, checked);
    assert_eq!(refusal(&reply), SubmitRefusal::UnknownSession, "{reply:?}");
    unavailable(ended(build).await);
}

/// With every session connected a ninth composer is refused as the table is
/// full; once one disconnects, the ninth takes its session's place. Back, the
/// third gets a new session, which no frame of its old one reaches.
#[tokio::test]
async fn a_ninth_composer_is_refused_or_takes_the_place_of_a_disconnected_one() {
    let sequencer = Sequencer::start(WAIT).await;
    let mut composers = Vec::new();
    for byte in 1..=MAX_COMPOSERS as u8 {
        composers.push(sequencer.subscribe_as(secret(byte)).await);
    }
    let ninth = secret(0x99);
    let status = ComposeClient::connect(sequencer.url.clone())
        .await
        .unwrap()
        .subscribe(config().subscribe_request(ninth))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");

    let all_but_one = || sequencer.composer.connected().len() == MAX_COMPOSERS - 1;
    let old = sequencer.session_of(secret(3));
    drop(composers.remove(2));
    eventually("the third disconnects", all_but_one).await;
    let _ninth = sequencer.subscribe_as(ninth).await;
    {
        let state = sequencer.composer.lock();
        assert!(state.sessions.get(ninth.instance()).is_some());
        assert!(
            state.sessions.get(secret(3).instance()).is_none(),
            "the ninth took the third's place"
        );
    }

    drop(composers.remove(0));
    eventually("the first disconnects", all_but_one).await;
    let mut third = sequencer.subscribe_as(secret(3)).await;
    let new = sequencer.session_of(secret(3));
    assert_ne!(new, old);
    let send = |session| {
        let dispose = frame::Kind::Dispose(Dispose::default());
        sequencer
            .composer
            .send_frame(secret(3).instance(), session, dispose)
    };
    assert!(!send(old), "a frame of the old session is dropped");
    assert!(send(new));
    assert!(matches!(
        third.next(WAIT).await,
        Some(frame::Kind::Dispose(_))
    ));
}

/// A composer process subscribing again, even before its old connection is
/// noticed dead, ends the older subscription with ABORTED and keeps its
/// session. A frame goes out once, to the subscription open when it is sent:
/// one sent while the process is away is not sent again. Another session's
/// stream goes on untouched.
#[tokio::test]
async fn a_reconnect_keeps_the_session_and_frames_go_out_once() {
    let sequencer = Sequencer::start(WAIT).await;
    let (a, b) = (secret(0xa), secret(0xb));
    let mut first = sequencer.subscribe_as(a).await;
    let mut other = sequencer.subscribe_as(b).await;
    let session = sequencer.session_of(a);
    let send = |secret: Secret| {
        let dispose = frame::Kind::Dispose(Dispose::default());
        let session = sequencer.session_of(secret);
        sequencer
            .composer
            .send_frame(secret.instance(), session, dispose)
    };
    assert!(send(a) && send(b));
    for subscriber in [&mut first, &mut other] {
        assert!(matches!(
            subscriber.next(WAIT).await,
            Some(frame::Kind::Dispose(_))
        ));
    }

    let mut again = sequencer.subscribe_as(a).await;
    let ended = tokio::time::timeout(WAIT, async {
        loop {
            match first.stream.message().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("the stream ended without its reason"),
                Err(status) => return status,
            }
        }
    })
    .await
    .expect("the older subscription was not ended");
    assert_eq!(ended.code(), Code::Aborted, "{ended:?}");
    assert_eq!(sequencer.session_of(a), session, "the session stays");
    assert!(again.next(QUIET).await.is_none(), "nothing is sent again");
    assert!(send(a) && send(b));
    assert!(matches!(
        again.next(WAIT).await,
        Some(frame::Kind::Dispose(_))
    ));
    assert!(
        matches!(other.next(WAIT).await, Some(frame::Kind::Dispose(_))),
        "B's stream goes on"
    );

    drop(again);
    eventually("A disconnects", || {
        sequencer.composer.connected() == [b.instance()]
    })
    .await;
    assert!(!send(a), "a frame for a disconnected session is dropped");
    let mut back = sequencer.subscribe_as(a).await;
    assert_eq!(sequencer.session_of(a), session);
    assert!(back.next(QUIET).await.is_none(), "nothing is sent again");
}
