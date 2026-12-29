//! Signs every change of the canonical head for the p2p overlay to publish.

use std::time::Duration;

use alloy_consensus::Header;
use alloy_primitives::{B256, Bytes};
use eez_driver::millis;
use eez_seq_sig::{Envelope, HeadSigner};
use reth_primitives_traits::SealedHeader;
use reth_storage_api::BlockReader;
use tokio::{sync::watch, time::Instant};
use tracing::{Level, event};

/// A head can reach the watch before its block is readable; it is read again
/// this often until it is, or a newer head replaces it.
const BLOCK_READ_RETRY: Duration = Duration::from_millis(50);
/// After its first log line, a head still unreadable is logged again at this
/// interval.
const UNREADABLE_LOG_INTERVAL: Duration = Duration::from_secs(5);
/// How long a head may stay unreadable before the first log line.
const UNREADABLE_GRACE: Duration = Duration::from_secs(1);

/// Latest signed head, which the overlay publishes.
pub(crate) type SignedHeadStore = watch::Sender<Option<Envelope>>;

/// Sign every change of the canonical head, starting with the head current at
/// launch. The newest head is never given up: its block is read until it is
/// readable or a newer head replaces it. Returns when the committer is gone;
/// never panics.
pub(crate) async fn run_head_signer<P>(
    mut heads: watch::Receiver<SealedHeader<Header>>,
    blocks: P,
    mut signer: HeadSigner,
    store: SignedHeadStore,
) where
    P: BlockReader<Block = eez_primitives::Block>,
{
    let mut last_signed: Option<B256> = None;
    loop {
        // The boot head is already marked seen, so it is signed here rather than on a change.
        let header = heads.borrow_and_update().clone();
        if last_signed != Some(header.hash()) {
            match read_head_block(&blocks, &mut heads, &header).await {
                HeadBlock::Readable(block) => {
                    if let Some(envelope) = sign_head(&mut signer, &header, &block) {
                        last_signed = Some(header.hash());
                        store.send_replace(Some(envelope));
                    }
                }
                // Sign the newer head next, without waiting for another change.
                HeadBlock::Replaced => continue,
                HeadBlock::CommitterGone => return,
            }
        }
        if heads.changed().await.is_err() {
            return;
        }
    }
}

/// Sign the local parent for composers immediately. Publish it on the
/// overlay only when the same hash has committed. The journal may advance
/// without another local head notification, and vice versa.
pub(crate) async fn run_replicated_signer<P>(
    mut heads: watch::Receiver<SealedHeader<Header>>,
    blocks: P,
    key: alloy_signer_local::PrivateKeySigner,
    domain: eez_seq_sig::HeadDomain,
    authority: std::sync::Arc<dyn eez_driver::block_committer::Authority>,
    public: SignedHeadStore,
    private: SignedHeadStore,
) where
    P: BlockReader<Block = eez_primitives::Block>,
{
    let mut signer = None;
    let mut last = None;
    let mut ticks = tokio::time::interval(Duration::from_millis(100));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = ticks.tick() => {}
            changed = heads.changed() => if changed.is_err() {return;},
        }
        let generation = authority.generation();
        // The journal write already fenced a public head. A provisional
        // parent is valid only on compose.v1 and cannot authorize a write.
        let Some(session) = authority
            .local_session()
            .ok()
            .filter(|&s| authority.is_current(s))
        else {
            if last.take().is_some() {
                public.send_replace(None);
                private.send_replace(None);
            }
            continue;
        };
        let header = heads.borrow_and_update().clone();
        let (epoch, committed) = authority.published_head();
        let publish = committed == Some(header.hash());
        let version = (epoch, generation, header.hash(), publish);
        if last == Some(version) {
            continue;
        }
        if !publish {
            public.send_if_modified(|old| old.take().is_some());
        }
        // An unreadable block must not delay observing a pause.
        let Ok(Some(block)) = blocks.block_by_hash(header.hash()) else {
            continue;
        };
        if !authority.is_current(session)
            || generation != authority.generation()
            || heads.has_changed().unwrap_or(true)
            || authority.published_head() != (epoch, committed)
        {
            continue;
        }
        // A pause followed by reactivation within the same term keeps the
        // signing epoch. Never reset its counter, even if the head rewound.
        let (active, current) =
            signer.get_or_insert_with(|| (epoch, HeadSigner::new(key.clone(), domain, epoch)));
        if *active != epoch {
            *active = epoch;
            *current = HeadSigner::new(key.clone(), domain, epoch);
        }
        let bytes = Bytes::from(alloy_rlp::encode(&block));
        let signed = if publish {
            current.sign(&header, bytes)
        } else {
            current.sign_provisional(&header, bytes)
        };
        match signed {
            Ok(envelope) => {
                if publish {
                    public.send_replace(Some(envelope.clone()));
                }
                private.send_replace(Some(envelope));
                last = Some(version);
            }
            Err(err) => tracing::error!(%err, "signing replicated head failed"),
        }
    }
}

/// What reading a head's block came to.
enum HeadBlock {
    Readable(Box<eez_primitives::Block>),
    /// A newer head arrived first; the old one is not signed.
    Replaced,
    CommitterGone,
}

/// Reads `header`'s block, again every [`BLOCK_READ_RETRY`] while it is not
/// readable, until it is or `heads` moves on. A head unreadable past
/// [`UNREADABLE_GRACE`] logs a WARN, then one every [`UNREADABLE_LOG_INTERVAL`].
async fn read_head_block<P>(
    blocks: &P,
    heads: &mut watch::Receiver<SealedHeader<Header>>,
    header: &SealedHeader<Header>,
) -> HeadBlock
where
    P: BlockReader<Block = eez_primitives::Block>,
{
    let started = Instant::now();
    let mut next_log = started + UNREADABLE_GRACE;
    let mut logged = false;
    loop {
        let error = match blocks.block_by_hash(header.hash()) {
            Ok(Some(block)) => {
                if logged {
                    event!(
                        name: "eez.node.head_signer.block_readable",
                        Level::INFO,
                        number = header.number,
                        hash = %header.hash(),
                        waited_ms = millis(started.elapsed()),
                        "head block readable after {{waited_ms}} ms; signing it",
                    );
                }
                return HeadBlock::Readable(Box::new(block));
            }
            Ok(None) => None,
            Err(err) => Some(err.to_string()),
        };
        let now = Instant::now();
        if now >= next_log {
            event!(
                name: "eez.node.head_signer.block_unreadable",
                Level::WARN,
                number = header.number,
                hash = %header.hash(),
                waited_ms = millis(now.duration_since(started)),
                error = error.as_deref().unwrap_or("not found"),
                "head block not readable yet; not signed until it is or a newer head replaces it: {{error}}",
            );
            logged = true;
            next_log = now + UNREADABLE_LOG_INTERVAL;
        }
        tokio::select! {
            () = tokio::time::sleep(BLOCK_READ_RETRY) => {}
            changed = heads.changed() => {
                if changed.is_err() {
                    return HeadBlock::CommitterGone;
                }
                event!(
                    name: "eez.node.head_signer.superseded",
                    Level::INFO,
                    number = header.number,
                    hash = %header.hash(),
                    "head replaced before its block was readable; signing the newer head",
                );
                return HeadBlock::Replaced;
            }
        }
    }
}

fn sign_head(
    signer: &mut HeadSigner,
    header: &SealedHeader<Header>,
    block: &eez_primitives::Block,
) -> Option<Envelope> {
    match signer.sign(header, Bytes::from(alloy_rlp::encode(block))) {
        Ok(envelope) => Some(envelope),
        Err(err) => {
            event!(
                name: "eez.node.head_signer.sign_failed",
                Level::ERROR,
                number = header.number,
                %err,
                "signing head failed",
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_signer_local::PrivateKeySigner;
    use eez_primitives::{BlockBody, EezPrimitives};
    use eez_seq_sig::HeadDomain;
    use reth_provider::test_utils::MockEthProvider;

    type Mock = MockEthProvider<EezPrimitives>;

    fn block(number: u64) -> eez_primitives::Block {
        let header = Header {
            number,
            ..Default::default()
        };
        eez_primitives::Block {
            header,
            body: BlockBody::default(),
        }
    }

    fn sealed(block: &eez_primitives::Block) -> SealedHeader<Header> {
        SealedHeader::seal_slow(block.header.clone())
    }

    /// A signer task on `provider` whose head starts at `boot`, and its store.
    fn spawn_signer(
        provider: &Mock,
        boot: &SealedHeader<Header>,
    ) -> (watch::Sender<SealedHeader<Header>>, SignedHeadStore) {
        let (tx, rx) = watch::channel(boot.clone());
        let store = SignedHeadStore::default();
        let domain = HeadDomain {
            l2_chain_id: 1,
            registry: Default::default(),
            rollup_id: 1,
        };
        let signer = HeadSigner::new(PrivateKeySigner::random(), domain, 1);
        tokio::spawn(run_head_signer(rx, provider.clone(), signer, store.clone()));
        (tx, store)
    }

    /// Steps paused time in retry-sized slices so the task runs between wake-ups.
    async fn advance(steps: u32) {
        for _ in 0..steps {
            tokio::time::advance(BLOCK_READ_RETRY).await;
        }
    }

    fn signed(store: &SignedHeadStore) -> Option<(B256, u64)> {
        store
            .borrow()
            .as_ref()
            .map(|envelope| (envelope.head.block_hash, envelope.head.counter))
    }

    /// A head whose block is not readable yet is signed once it is, unless a
    /// newer head replaced it first; a replaced head takes no counter value.
    #[tokio::test(start_paused = true)]
    async fn a_head_is_signed_once_its_block_is_readable_unless_replaced() {
        let provider = Mock::new();
        let (a, b, c, d) = (block(1), block(2), block(3), block(4));
        let (ha, hb, hc, hd) = (sealed(&a), sealed(&b), sealed(&c), sealed(&d));
        let (tx, store) = spawn_signer(&provider, &ha);

        // The boot head waits for its block, then is signed.
        advance(10).await;
        assert_eq!(signed(&store), None);
        provider.add_block(ha.hash(), a);
        advance(2).await;
        assert_eq!(signed(&store), Some((ha.hash(), 1)));

        // B's block appears only after three seconds; B is still signed.
        tx.send(hb.clone()).unwrap();
        advance(60).await;
        assert_eq!(signed(&store), Some((ha.hash(), 1)));
        provider.add_block(hb.hash(), b);
        advance(2).await;
        assert_eq!(signed(&store), Some((hb.hash(), 2)));

        // C never becomes readable before D replaces it, and is never signed.
        tx.send(hc.clone()).unwrap();
        advance(30).await;
        provider.add_block(hd.hash(), d);
        tx.send(hd.clone()).unwrap();
        advance(2).await;
        assert_eq!(signed(&store), Some((hd.hash(), 3)));
        provider.add_block(hc.hash(), c);
        advance(10).await;
        assert_eq!(signed(&store), Some((hd.hash(), 3)));
    }

    #[tokio::test]
    async fn provisional_parent_stays_private_and_pause_does_not_reuse_versions() {
        use eez_conductor::{
            Authority as _,
            state::{Base, Branch, Change, Head},
        };
        use eez_p2p::{Validator, Verdict, encode};
        let cluster = eez_conductor::testing::leader_cluster("publish").await;
        let provider = Mock::new();
        let child = block(1);
        let header = sealed(&child);
        provider.add_block(header.hash(), child);
        let (_tx, rx) = watch::channel(header.clone());
        let key = PrivateKeySigner::random();
        let domain = HeadDomain {
            l2_chain_id: 1,
            registry: Default::default(),
            rollup_id: 1,
        };
        let mut overlay = Validator::new(domain, key.address());
        let mut composer = Validator::new(domain, key.address());
        let (public, mut gossip) = watch::channel(None);
        let (private, mut link) = watch::channel(None);
        let reads = cluster.leader.read_index_requests();
        assert!(reads > 0, "activation must confirm quorum");
        let task = tokio::spawn(run_replicated_signer(
            rx,
            provider,
            key,
            domain,
            std::sync::Arc::new(cluster.leader.clone()),
            public,
            private,
        ));
        let wait = Duration::from_secs(5);
        tokio::time::timeout(wait, link.changed())
            .await
            .unwrap()
            .unwrap();
        let provisional = encode(link.borrow().as_ref().unwrap()).unwrap();
        assert!(matches!(
            overlay.check(&provisional, 1000),
            Verdict::Reject(_)
        ));
        assert!(matches!(
            composer.check_composer(&provisional, 1000),
            Verdict::Accept(_)
        ));
        assert!(gossip.borrow().is_none());
        // Allow several idle ticks before advancing the journal alone.
        assert!(
            tokio::time::timeout(Duration::from_millis(350), link.changed())
                .await
                .is_err()
        );
        assert_eq!(cluster.leader.read_index_requests(), reads);
        cluster
            .leader
            .write(
                cluster.session,
                Change::Head {
                    expected: None,
                    branch: Branch {
                        base: Base {
                            l2_number: 0,
                            l2_hash: header.parent_hash.to_string(),
                            l1_number: 0,
                            l1_hash: B256::ZERO.to_string(),
                            l1_log_index: 0,
                        },
                        blocks: vec![Head {
                            hash: header.hash().to_string(),
                            parent: header.parent_hash.to_string(),
                            number: 1,
                            payload: vec![1],
                            header: vec![1],
                        }],
                    },
                    checkpoint: vec![],
                },
            )
            .await
            .unwrap();
        for resumed in [false, true] {
            if resumed {
                cluster.leader.pause();
                tokio::time::timeout(wait, gossip.changed())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(gossip.borrow().is_none());
                cluster
                    .leader
                    .activate(cluster.session, 2, cluster.leader.state().revision)
                    .await
                    .unwrap();
            }
            tokio::time::timeout(wait, gossip.changed())
                .await
                .unwrap()
                .unwrap();
            let env = gossip.borrow().clone().unwrap();
            if !resumed {
                assert_eq!(cluster.leader.read_index_requests(), reads);
            }
            assert_eq!(env.head.epoch_ms, 1);
            let bytes = encode(&env).unwrap();
            assert!(matches!(overlay.check(&bytes, 1000), Verdict::Accept(_)));
            assert!(matches!(
                composer.check_composer(&bytes, 1000),
                Verdict::Accept(_)
            ));
        }
        task.abort();
        cluster.shutdown().await;
    }
}
