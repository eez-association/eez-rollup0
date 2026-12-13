//! A composer's subscription: who is refused at it, which heads it follows,
//! and the blocks it fetches.

use eez_follower::BlockSource as _;
use eez_seq_sig::HeadDomain;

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
        let client = SequencerClient::new(&plaintext(&sequencer.url), sequencer_key, composer);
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
        &plaintext(&sequencer.url),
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
        &plaintext(&sequencer.url),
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
    assert_ne!(old.numbering, new.numbering);
    remote.unsubscribe(old.id);
    assert!(remote.is_current(new.id));
}

#[tokio::test]
async fn resubscribe_redials_a_proxy_that_pinned_the_old_leader() {
    use tokio::net::{TcpListener, TcpStream};
    let standby = Sequencer::start(WAIT).await;
    standby.composer.stand_by();
    let mut leader = Sequencer::start(WAIT).await;
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", proxy.local_addr().unwrap());
    let targets = [standby.url.clone(), leader.url.clone()];
    let accept = tokio::spawn(async move {
        for target in targets {
            let (mut down, _) = proxy.accept().await.unwrap();
            let mut up = TcpStream::connect(target.strip_prefix("http://").unwrap())
                .await
                .unwrap();
            tokio::spawn(async move {
                let _ = tokio::io::copy_bidirectional(&mut up, &mut down).await;
            });
        }
    });
    let (mut heads, _requests, task) = follow(SequencerClient::new(
        &plaintext(&url),
        leader.signer.address(),
        config(),
    ));
    let block = chain(3)[2].clone();
    leader.publish(&block);
    assert_eq!(next_head(&mut heads).await.block.hash(), block.hash());
    accept.await.unwrap();
    task.abort();
}
