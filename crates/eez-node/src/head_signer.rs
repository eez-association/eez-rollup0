//! Signs every change of the canonical head for the p2p overlay to publish.

use std::time::Duration;

use alloy_consensus::Header;
use alloy_primitives::{B256, Bytes};
use eez_seq_sig::{Envelope, HeadSigner};
use reth_primitives_traits::SealedHeader;
use reth_storage_api::BlockReader;
use tokio::sync::watch;
use tracing::{Level, event};

/// A head can reach the watch before its block is readable.
const BLOCK_READ_RETRY: Duration = Duration::from_millis(50);
const BLOCK_READ_DEADLINE: Duration = Duration::from_secs(1);

/// Latest signed head, which the overlay publishes.
pub(crate) type SignedHeadStore = watch::Sender<Option<Envelope>>;

/// Sign every change of the canonical head, starting with the head current at
/// launch. Returns when the committer is gone; never panics.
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
        if last_signed != Some(header.hash())
            && let Some(envelope) = sign_head(&blocks, &heads, &mut signer, &header).await
        {
            last_signed = Some(header.hash());
            store.send_replace(Some(envelope));
        }
        if heads.changed().await.is_err() {
            return;
        }
    }
}

/// Use the replicated activation epoch, never a standby process's boot time.
/// Only a committed, current head is eligible for signed publication.
pub(crate) async fn run_coordinated_head_signer<P>(
    mut heads: watch::Receiver<SealedHeader<Header>>,
    blocks: P,
    key: alloy_signer_local::PrivateKeySigner,
    domain: eez_seq_sig::HeadDomain,
    store: SignedHeadStore,
    conductor: eez_conductor::Conductor,
) where
    P: BlockReader<Block = eez_primitives::Block>,
{
    let mut signer = None;
    let mut last_signed = None;
    let mut ticks = tokio::time::interval(Duration::from_millis(100));
    loop {
        tokio::select! {
            _ = ticks.tick() => {},
            changed = heads.changed() => { if changed.is_err() { return; } },
        }
        if !conductor.is_ready() {
            store.send_replace(None);
            last_signed = None;
            continue;
        }
        let Ok(session) = conductor.session().await else {
            store.send_replace(None);
            last_signed = None;
            continue;
        };
        let state = conductor.state();
        let header = heads.borrow_and_update().clone();
        if state
            .head
            .as_ref()
            .is_none_or(|h| h.hash != header.hash().to_string())
        {
            continue;
        }
        if signer
            .as_ref()
            .is_some_and(|(previous, _)| *previous != session)
        {
            signer = None;
            last_signed = None;
        }
        let (_, active_signer) = signer.get_or_insert_with(|| {
            (
                session,
                HeadSigner::new(key.clone(), domain, state.epoch_ms),
            )
        });
        if last_signed == Some(header.hash()) {
            continue;
        }
        if let Some(envelope) = sign_head(&blocks, &heads, active_signer, &header).await
            && conductor.session().await.ok() == Some(session)
            && conductor
                .state()
                .head
                .as_ref()
                .is_some_and(|head| head.hash == header.hash().to_string())
            && heads.borrow().hash() == header.hash()
        {
            last_signed = Some(header.hash());
            store.send_replace(Some(envelope));
        }
    }
}

async fn sign_head<P>(
    blocks: &P,
    heads: &watch::Receiver<SealedHeader<Header>>,
    signer: &mut HeadSigner,
    header: &SealedHeader<Header>,
) -> Option<Envelope>
where
    P: BlockReader<Block = eez_primitives::Block>,
{
    let deadline = tokio::time::Instant::now() + BLOCK_READ_DEADLINE;
    let block = loop {
        match blocks.block_by_hash(header.hash()) {
            Ok(Some(block)) => break block,
            // A replaced head is never readable (canonical-only lookup), so stop waiting.
            Ok(None) if heads.has_changed().unwrap_or(true) => {
                event!(
                    name: "eez.node.head_signer.superseded",
                    Level::INFO,
                    number = header.number,
                    hash = %header.hash(),
                    "head replaced before its block was readable; skipping it",
                );
                return None;
            }
            Ok(None) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(BLOCK_READ_RETRY).await;
            }
            Ok(None) => {
                event!(
                    name: "eez.node.head_signer.block_unreadable",
                    Level::WARN,
                    number = header.number,
                    hash = %header.hash(),
                    "head block not readable; not signing it",
                );
                return None;
            }
            Err(err) => {
                event!(
                    name: "eez.node.head_signer.read_failed",
                    Level::ERROR,
                    number = header.number,
                    hash = %header.hash(),
                    %err,
                    "reading head block failed; not signing it",
                );
                return None;
            }
        }
    };
    match signer.sign(header, Bytes::from(alloy_rlp::encode(&block))) {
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

    #[tokio::test(start_paused = true)]
    async fn signer_skips_unreadable_head() {
        let provider = Mock::new();
        let (a, b, c) = (block(1), block(2), block(3));
        let (ha, hb, hc) = (sealed(&a), sealed(&b), sealed(&c));
        let (tx, rx) = watch::channel(ha.clone());
        let store = SignedHeadStore::default();
        let domain = HeadDomain {
            l2_chain_id: 1,
            registry: Default::default(),
            rollup_id: 1,
        };
        let signer = HeadSigner::new(PrivateKeySigner::random(), domain, 1);
        tokio::spawn(run_head_signer(rx, provider.clone(), signer, store.clone()));
        // Step in retry-sized slices so the task runs between timer wake-ups.
        let advance = |steps: u32| async move {
            for _ in 0..steps {
                tokio::time::advance(BLOCK_READ_RETRY).await;
            }
        };

        // The startup pass retries while A's block is absent, then signs it.
        advance(10).await;
        assert!(store.borrow().is_none());
        provider.add_block(ha.hash(), a);
        advance(2).await;
        let got = store.borrow().clone().expect("A signed");
        assert_eq!((got.head.block_hash, got.head.counter), (ha.hash(), 1));

        // B's block never appears: the retry window ends and A stays.
        tx.send(hb.clone()).unwrap();
        advance(30).await;
        assert_eq!(store.borrow().as_ref().unwrap().head.block_hash, ha.hash());

        // The skipped B consumed no counter value.
        provider.add_block(hc.hash(), c);
        tx.send(hc.clone()).unwrap();
        advance(2).await;
        let got = store.borrow().clone().unwrap();
        assert_eq!((got.head.block_hash, got.head.counter), (hc.hash(), 2));
    }
}
