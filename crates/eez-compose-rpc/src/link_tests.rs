//! A composer's subscription: who is refused at it, which heads it follows,
//! which member of replicated sequencers it follows, and the blocks it
//! fetches.

use alloy_primitives::B128;
use eez_control_rpc::compose::v1::{Answer, Unit, answer};
use eez_follower::BlockSource as _;
use eez_seq_sig::HeadDomain;
use tokio::time::Instant;

use crate::client::RECONNECT_MIN;
use crate::support::{
    Sequencer, WAIT, chain, config, eventually, follow, key, next_head, plaintext, sign, signer,
};
use crate::{ComposeConfig, SequencerClient};

/// A composer whose config or expected sequencer key differs from the
/// sequencer's is refused naming both values, and stops following.
#[tokio::test]
async fn a_mismatch_at_subscription_stops_the_composer() {
    let sequencer = Sequencer::start(WAIT).await;
    let other_chain = ComposeConfig {
        l2_chain_id: 7,
        ..config()
    };
    let other_key = key(2).address();
    let rows = [
        (
            other_chain,
            sequencer.signer.address(),
            "l2_chain_id: composer has 7, sequencer has 1337".to_owned(),
        ),
        (
            config(),
            other_key,
            format!(
                "sequencer: composer has {other_key}, sequencer has {}",
                sequencer.signer.address()
            ),
        ),
    ];
    for (composer, sequencer_key, expected) in rows {
        let client = SequencerClient::new(&[plaintext(&sequencer.url)], sequencer_key, composer);
        let (_heads, _requests, task) = follow(client);
        let refused = tokio::time::timeout(WAIT, task)
            .await
            .expect("a refused composer must stop following")
            .unwrap()
            .unwrap_err();
        assert!(refused.reason.contains(&expected), "{}", refused.reason);
    }
}

/// Heads signed by another key, or for another chain, are not followed.
#[tokio::test]
async fn only_the_sequencers_heads_for_its_chain_are_followed() {
    let sequencer = Sequencer::start(WAIT).await;
    let domain = config().head_domain();
    let mut rogue = signer(key(2), domain);
    let mut other_chain = signer(
        key(1),
        HeadDomain {
            l2_chain_id: 7,
            ..domain
        },
    );
    let mut own = signer(key(1), domain);
    let blocks = chain(4);
    let client = SequencerClient::new(
        &[plaintext(&sequencer.url)],
        sequencer.signer.address(),
        config(),
    );
    let (mut heads, _requests, _task) = follow(client);
    eventually("the client is served", || {
        sequencer.composer.connected().len() == 1
    })
    .await;
    // A raw subscriber sees each head go out before the next replaces it.
    let mut witness = sequencer.subscribe().await;
    for envelope in [
        sign(&mut rogue, &blocks[1]),
        sign(&mut other_chain, &blocks[2]),
        sign(&mut own, &blocks[3]),
    ] {
        let hash = envelope.head.block_hash;
        sequencer.heads.send_replace(Some(envelope));
        assert_eq!(witness.head().await, hash);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert_eq!(next_head(&mut heads).await.block.hash(), blocks[3].hash());
    assert!(heads.try_recv().is_err());
}

/// `Blocks` serves at most a reply's worth, newest first.
#[tokio::test]
async fn blocks_come_back_newest_first_up_to_the_cap() {
    let sequencer = Sequencer::start(WAIT).await;
    let blocks = chain(100);
    sequencer.blocks.extend_blocks(
        blocks
            .iter()
            .map(|block| (block.hash(), block.clone().into_block())),
    );
    let client = SequencerClient::new(
        &[plaintext(&sequencer.url)],
        sequencer.signer.address(),
        config(),
    );
    let got = client.blocks_back(blocks[99].hash(), 100).await.unwrap();
    let numbers: Vec<u64> = got.iter().map(|block| block.number).collect();
    assert_eq!(numbers, (36..=99).rev().collect::<Vec<_>>());
}

#[tokio::test]
async fn old_disconnect_cannot_remove_reactivated_subscription() {
    let server = Sequencer::start(WAIT).await;
    let remote = server.composer;
    let instance = alloy_primitives::B128::repeat_byte(1);
    let old = remote.subscribe(instance, "first").unwrap();
    remote.stand_by();
    assert!(old.ended.await.is_ok());
    assert_eq!(
        remote.subscribe(instance, "standby").err().unwrap().code(),
        tonic::Code::Unavailable
    );
    remote.resume();
    let new = remote.subscribe(instance, "next").unwrap();
    assert_ne!(old.session, new.session);
    remote.unsubscribe(old.id);
    assert!(remote.is_current(new.id));
}

/// An address where nothing listens.
async fn unreachable() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

/// A standby's refusal and an unreachable member each move the composer to
/// the next address at once, so the third member welcomes it within its first
/// round, without a wait between tries.
#[tokio::test]
async fn the_composer_follows_the_ready_member_after_a_standby_and_an_unreachable_one() {
    let standby = Sequencer::start(WAIT).await;
    standby.composer.stand_by();
    let mut ready = Sequencer::start(WAIT).await;
    let block = chain(3)[2].clone();
    ready.publish(&block);
    let members = [
        plaintext(&standby.url),
        plaintext(&unreachable().await),
        plaintext(&ready.url),
    ];
    let started = Instant::now();
    let (mut heads, _requests, _task) = follow(SequencerClient::new(
        &members,
        ready.signer.address(),
        config(),
    ));
    assert_eq!(next_head(&mut heads).await.block.hash(), block.hash());
    let waited = started.elapsed();
    assert!(waited < RECONNECT_MIN, "welcomed after {waited:?}");
}

/// `FAILED_PRECONDITION` from one member moves the composer to the next, so
/// it follows the ready member behind it; a whole round with a refusal and no
/// welcome stops it, also when the other members are on standby.
#[tokio::test]
async fn a_refusal_stops_the_composer_after_a_round_without_a_welcome() {
    let serving_chain = |l2_chain_id| {
        Sequencer::start_serving(ComposeConfig {
            l2_chain_id,
            ..config()
        })
    };
    let other_chain = serving_chain(7).await;
    let mut ready = Sequencer::start(WAIT).await;
    let block = chain(3)[2].clone();
    ready.publish(&block);
    let members = [
        plaintext(&other_chain.url),
        plaintext(&unreachable().await),
        plaintext(&ready.url),
    ];
    let (mut heads, _requests, _task) = follow(SequencerClient::new(
        &members,
        ready.signer.address(),
        config(),
    ));
    assert_eq!(next_head(&mut heads).await.block.hash(), block.hash());

    let third_chain = serving_chain(8).await;
    let members = [plaintext(&other_chain.url), plaintext(&third_chain.url)];
    let (_heads, _requests, task) = follow(SequencerClient::new(
        &members,
        ready.signer.address(),
        config(),
    ));
    let refused = tokio::time::timeout(WAIT, task)
        .await
        .expect("a composer every member refuses must stop following")
        .unwrap()
        .unwrap_err();
    assert_eq!(refused.url, third_chain.url);
    assert!(refused.reason.contains("l2_chain_id"), "{}", refused.reason);

    let standby = Sequencer::start(WAIT).await;
    standby.composer.stand_by();
    let members = [plaintext(&other_chain.url), plaintext(&standby.url)];
    let (_heads, _requests, task) = follow(SequencerClient::new(
        &members,
        ready.signer.address(),
        config(),
    ));
    let refused = tokio::time::timeout(WAIT, task)
        .await
        .expect("a composer the only serving member refuses must stop following")
        .unwrap()
        .unwrap_err();
    assert_eq!(refused.url, other_chain.url);
}

/// An answer goes only to the sequencer process that issued its ticket: one
/// naming another process is not sent.
#[tokio::test]
async fn an_answer_to_another_sequencer_process_is_not_sent() {
    let mut sequencer = Sequencer::start(WAIT).await;
    let block = chain(2)[1].clone();
    sequencer.publish(&block);
    let client = SequencerClient::new(
        &[plaintext(&sequencer.url)],
        sequencer.signer.address(),
        config(),
    );
    let (mut heads, _requests, _task) = follow(client.clone());
    assert_eq!(next_head(&mut heads).await.block.hash(), block.hash());
    let answer = |process: B128| Answer {
        ticket_id: Some(1),
        kind: Some(answer::Kind::Nothing(Unit {})),
        sequencer_instance: process.to_vec(),
        secret: Vec::new(),
    };
    let other = client
        .submit(answer(B128::repeat_byte(9)))
        .await
        .unwrap_err();
    assert_eq!(other.code(), tonic::Code::Aborted, "{other}");
    // The issuing process gets it and replies.
    client
        .submit(answer(sequencer.composer.instance()))
        .await
        .unwrap();
}
