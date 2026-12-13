//! Production recovery with scripted source nonces and a mock Engine API.
//! Barriers force consumer orderings; no mining, live reorg, or timing sleeps.

use super::*;
use crate::attestation_quorum::AttestationQuorum;
use crate::composer::tests::{chain_spec, held};
use crate::composer::{CrossChainExecCtx, CrossChainWiring, L1Posting, LocalComposer};
use crate::held_pool::{HeldPool, HeldTx};
use crate::in_flight::{InFlightBatches, MAX_BUNDLE_ATTEMPTS};
use crate::rollup::RollupPool;
use alloy_consensus::Header;
use alloy_primitives::U256;
use alloy_provider::{ProviderBuilder, RootProvider, mock::Asserter};
use async_trait::async_trait;
use eez_conductor::Authority as _;
use eez_driver::{BlockCommitterHandle, RollupTiming};
use eez_evm::EezEvmConfig;
use eez_l1::{BatchRecord, L1CanonicalHead, L1ReaderConfig, SubmitterConfig, scan::PostId};
use eez_prover::{ProverError, ProvingContext};
use reth_engine_primitives::{BeaconEngineMessage, ConsensusEngineHandle, OnForkChoiceUpdated};
use reth_payload_builder::PayloadBuilderHandle;
use reth_primitives_traits::SealedHeader;
use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

const SENDER: Address = Address::repeat_byte(0x11);
const BATCH: B256 = B256::repeat_byte(0xa1);

#[derive(Debug)]
struct UnusedProver;

#[async_trait]
impl eez_prover::Prover for UnusedProver {
    async fn prove(&self, _: ProvingContext) -> Result<Bytes, ProverError> {
        panic!("recovery must not invoke the prover")
    }

    fn vkey(&self) -> B256 {
        B256::ZERO
    }
}

fn header(number: u64) -> SealedHeader<Header> {
    SealedHeader::seal_slow(Header {
        number,
        ..Default::default()
    })
}

fn record(l1: u64, l2: u64, tx_hash: B256) -> BatchRecord {
    BatchRecord {
        post: PostId {
            l1_block: l1,
            l1_block_hash: B256::from(U256::from(l1)),
            log_index: 0,
        },
        tx_hash,
        last_l2_block: l2,
    }
}

struct Fixture {
    batcher: Batcher<MockEthProvider>,
    /// The composer side's pool and in-flight bodies.
    pool: Arc<HeldPool>,
    in_flight: Arc<InFlightBatches>,
    engine: tokio::task::JoinHandle<()>,
    hold_adoption: Arc<std::sync::atomic::AtomicBool>,
    adoption_started: Arc<tokio::sync::Notify>,
    resume_adoption: Arc<tokio::sync::Notify>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.engine.abort();
    }
}

impl Fixture {
    fn new(l1_provider: RootProvider) -> Self {
        Self::with_reader_rpc(l1_provider, "http://127.0.0.1:1")
    }

    fn with_reader_rpc(l1_provider: RootProvider, rpc: &str) -> Self {
        let l2 = Arc::new(MockEthProvider::new());
        let evm_config = EezEvmConfig::new(Arc::new(chain_spec())).unwrap();
        let (engine_tx, mut engine_rx) = mpsc::unbounded_channel();
        let hold_adoption = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let adoption_started = Arc::new(tokio::sync::Notify::new());
        let resume_adoption = Arc::new(tokio::sync::Notify::new());
        let (hold, started, resume) = (
            hold_adoption.clone(),
            adoption_started.clone(),
            resume_adoption.clone(),
        );
        let engine = tokio::spawn(async move {
            while let Some(message) = engine_rx.recv().await {
                match message {
                    BeaconEngineMessage::ForkchoiceUpdated { tx, .. } => {
                        if hold.swap(false, std::sync::atomic::Ordering::AcqRel) {
                            started.notify_one();
                            resume.notified().await;
                        }
                        tx.send(Ok(OnForkChoiceUpdated::valid(
                            alloy_rpc_types_engine::PayloadStatus::from_status(
                                alloy_rpc_types_engine::PayloadStatusEnum::Valid,
                            ),
                        )))
                        .unwrap();
                    }
                    BeaconEngineMessage::NewPayload { tx, .. } => {
                        tx.send(Ok(alloy_rpc_types_engine::PayloadStatus::from_status(
                            alloy_rpc_types_engine::PayloadStatusEnum::Valid,
                        )))
                        .unwrap();
                    }
                    _ => panic!("unexpected recovery engine message"),
                }
            }
        });
        let committer = BlockCommitterHandle::spawn(
            header(10),
            header(9),
            B256::ZERO,
            ConsensusEngineHandle::new(engine_tx),
            PayloadBuilderHandle::new(mpsc::unbounded_channel().0),
            None,
        );
        let signer =
            alloy_signer_local::PrivateKeySigner::from_bytes(&B256::repeat_byte(1)).unwrap();
        let reader = L1ReaderConfig {
            rpc_url: rpc.parse().unwrap(),
            trace_rpc_url: rpc.parse().unwrap(),
            eez: Address::ZERO,
            rollup_id: 1,
            deploy_block: 0,
            beacon_url: None,
        };
        let submitter = Submitter::new(SubmitterConfig {
            builder_rpc_url: reader.rpc_url.clone(),
            reader,
            target_rpc_url: None,
            poster: signer.clone(),
        });
        let client = crate::LocalChainClient::new_entry(
            l2.as_ref().clone(),
            evm_config.clone(),
            eez_protocol::RollupId(1),
            Address::ZERO,
            eez_protocol::ChainDialect::EvmL2Style,
        );
        let quorum = AttestationQuorum::new(
            vec![crate::attestation_quorum::QuorumMember {
                proof_system: Address::repeat_byte(1),
                attester: Address::repeat_byte(2),
                prover: Arc::new(UnusedProver),
            }],
            Duration::ZERO,
        )
        .unwrap();
        let config = crate::RollupConfig {
            rollup_id: 1,
            expect_external_batches: true,
            fee_recipient: Address::ZERO,
        };
        let pool = Arc::new(HeldPool::new());
        let in_flight = Arc::new(InFlightBatches::new());
        let composer = LocalComposer::new(
            HashMap::from([(
                1,
                RollupPool {
                    config: config.clone(),
                    l2_provider: Arc::clone(&l2),
                    held_pool: Arc::clone(&pool),
                    in_flight: Arc::clone(&in_flight),
                },
            )]),
            evm_config.clone(),
            CrossChainWiring {
                entry_rollup_id: eez_protocol::RollupId(1),
                rollups: HashMap::new(),
                exec_ctx: Arc::new(CrossChainExecCtx {
                    eezl2_address: Address::ZERO,
                    l2_chain_id: 1,
                    l1_provider: l1_provider.clone(),
                    eez_registry: Address::ZERO,
                }),
                local: crate::local::LocalComposeClients {
                    l1_entry: client.clone(),
                    l2_entry: client,
                },
            },
        );
        let batcher = Batcher::new(
            HashMap::from([(
                1,
                RollupState {
                    config,
                    l2_provider: l2,
                    l1_head: Arc::new(L1CanonicalHead::default()),
                    optimistic: Arc::new(OptimisticallyIncluded::new()),
                    committed_da: Default::default(),
                },
            )]),
            quorum,
            evm_config,
            L1Posting {
                l1_provider,
                submitter,
                l1_poster_signer: signer,
                l1_chain_id: 1,
                l1_post_batch_priority_fee: 0,
                eez_registry: Address::ZERO,
                blob_posting: None,
            },
            Arc::new(composer),
            committer,
            None,
            RollupTiming::new(5000, 1000, 1000, 100),
            Arc::new(eez_timing::TokioClock::new()),
        )
        .unwrap();
        Self {
            batcher,
            pool,
            in_flight,
            engine,
            hold_adoption,
            adoption_started,
            resume_adoption,
        }
    }

    fn rollup(&self) -> &RollupState<MockEthProvider> {
        &self.batcher.inner.rollups[&1]
    }

    fn prepare(
        &self,
        direction: Direction,
        canonical_batch: B256,
    ) -> (Vec<HeldTx>, crate::optimistic::FailedBatch) {
        let txs = self.prepare_pending(direction);
        let rollup = self.rollup();
        rollup.l1_head.append(record(101, 10, canonical_batch));
        rollup.optimistic.resolve_below_cursor(10);
        rollup
            .l2_provider
            .add_account(SENDER, ExtendedAccount::new(1, U256::ZERO));
        let partial = rollup.optimistic.partial_to_dispose(10).unwrap();
        (txs, partial)
    }

    fn prepare_pending(&self, direction: Direction) -> Vec<HeldTx> {
        let rollup = self.rollup();
        let txs: Vec<_> = (0..3u8)
            .map(|n| HeldTx {
                raw_tx: Bytes::from(vec![n]),
                hash: B256::with_last_byte(n + 1),
                attempts: if n == 0 { MAX_BUNDLE_ATTEMPTS - 1 } else { 0 },
                exclusions: 0,
                sender: SENDER,
                nonce: u64::from(n),
                direction,
                max_fee_per_gas: 1,
                priority_fee_per_gas: 1,
            })
            .collect();
        for tx in &txs {
            self.pool.push_contiguous(tx.clone(), 0).unwrap();
        }
        // One suffix is in the batch and one remains queued outside it.
        let drained = self.pool.pop_n(2);
        let records = drained.iter().map(BatchTx::from).collect();
        self.in_flight.begin(BATCH, drained);
        let _ = rollup
            .optimistic
            .begin(10, BATCH, header(9), header(10).hash(), records);
        rollup
            .l1_head
            .append(record(100, 9, B256::repeat_byte(0x90)));
        txs
    }

    /// The real shared index mutation and committer FCU used by Deriver rollback.
    /// Caller holds begin_reconcile, as the Deriver does; Engine replies are mocked.
    async fn retreat_deriver(&self) {
        assert_eq!(self.rollup().l1_head.retreat_on_l1_reorg(100).unwrap().0, 9);
        self.batcher
            .inner
            .committer
            .reorg_to(header(9))
            .await
            .unwrap();
        self.rollup()
            .l2_provider
            .add_account(SENDER, ExtendedAccount::new(0, U256::ZERO));
        assert_eq!(self.batcher.inner.committer.last_header().number(), 9);
    }

    fn notify_composer(&self) {
        self.batcher.inner.on_l1_event(
            &Ok(L1Event::Reorg {
                common_ancestor_number: 100,
                common_ancestor_hash: record(100, 9, B256::ZERO).post.l1_block_hash,
                old_head_hash: record(101, 10, BATCH).post.l1_block_hash,
                new_head_number: 101,
                new_head_hash: B256::repeat_byte(0xff),
            }),
            Address::ZERO,
        );
    }

    fn assert_requeued(&self, expected: &[HeldTx]) {
        let pool = &self.pool;
        let queued = pool.pop_all();
        let identity = |txs: &[HeldTx]| {
            txs.iter()
                .map(|tx| {
                    (
                        tx.hash,
                        tx.sender,
                        tx.direction,
                        tx.nonce,
                        tx.attempts,
                        tx.exclusions,
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            identity(&queued),
            identity(expected),
            "no loss or retry charges"
        );
        pool.release_in_flight_batch(&queued);
        // A new hash must be admitted: duplicate hashes could hide a stranded reservation.
        let mut replacement = expected[0].clone();
        replacement.hash = B256::repeat_byte(0xee);
        pool.push_contiguous(replacement, expected[0].nonce)
            .unwrap();
        pool.release_in_flight_batch(&pool.pop_all());
        pool.push_front_batch(queued);
    }
}

/// Whether an L1 reorg finds no tx left in the ledger to re-queue.
fn no_txs_rolled_out(fixture: &Fixture) -> bool {
    fixture
        .rollup()
        .optimistic
        .take_rolled_out(9)
        .iter()
        .all(|(_, txs)| txs.is_empty())
}

#[tokio::test]
async fn deriver_first_retreat_preserves_inbound_at_retry_limit() {
    deriver_first_retreat(Direction::Inbound).await;
}

#[tokio::test]
async fn deriver_first_retreat_preserves_outbound_at_retry_limit() {
    deriver_first_retreat(Direction::Outbound).await;
}

async fn deriver_first_retreat(direction: Direction) {
    let rpc = Asserter::new();
    rpc.push_success(&"0x0"); // Surviving ancestor has not consumed nonce 0.
    let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(rpc));
    let (txs, partial) = fixture.prepare(direction, BATCH);
    let guard = fixture.batcher.inner.committer.begin_reconcile().await;
    fixture.retreat_deriver().await;
    // The stale selection survives the Deriver retreat. Composer has not
    // received its own Reorg notification yet. Start recovery before the
    // Deriver releases its guard, so this also checks the shared lock.
    let recovery = fixture
        .batcher
        .recover_partial_batch(1, fixture.rollup(), partial);
    tokio::pin!(recovery);
    let completed_during_retreat = futures_util::poll!(&mut recovery).is_ready();
    drop(guard);
    if !completed_during_retreat {
        recovery.await;
    }
    fixture.notify_composer();
    assert!(no_txs_rolled_out(&fixture));
    fixture.assert_requeued(&txs);
    assert!(
        !completed_during_retreat,
        "recovery bypassed the Deriver's guard"
    );
}

/// Stop a real nonce RPC at its response, so tests control the read/rollback ordering.
async fn nonce_barrier() -> (
    RootProvider,
    jsonrpsee::server::ServerHandle,
    mpsc::UnboundedReceiver<serde_json::Value>,
    oneshot::Sender<u64>,
) {
    let (seen_tx, seen_rx) = mpsc::unbounded_channel();
    let (reply_tx, reply_rx) = oneshot::channel();
    let mut module = jsonrpsee::RpcModule::new((seen_tx, tokio::sync::Mutex::new(Some(reply_rx))));
    module
        .register_async_method("eth_getTransactionCount", |params, ctx, _| async move {
            let request: serde_json::Value = params.parse().unwrap();
            ctx.0.send(request).unwrap();
            let nonce = ctx.1.lock().await.take().unwrap().await.unwrap();
            Ok::<_, jsonrpsee::types::ErrorObjectOwned>(format!("{nonce:#x}"))
        })
        .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default()
        .build("127.0.0.1:0")
        .await
        .unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let handle = server.start(module);
    (
        ProviderBuilder::default().connect_http(url.parse().unwrap()),
        handle,
        seen_rx,
        reply_tx,
    )
}

#[tokio::test]
async fn same_height_replacement_invalidates_pending_nonce_reads() {
    let (provider, server, mut seen, reply) = nonce_barrier().await;
    let fixture = Fixture::new(provider);
    let (txs, partial) = fixture.prepare(Direction::Inbound, BATCH);
    let recovery = fixture
        .batcher
        .recover_partial_batch(1, fixture.rollup(), partial);
    tokio::pin!(recovery);
    let request = tokio::select! {
        request = seen.recv() => request.unwrap(),
        () = &mut recovery => panic!("recovery must wait for the nonce response"),
    };
    assert_eq!(
        serde_json::from_value::<alloy_eips::BlockId>(request[1].clone()).unwrap(),
        alloy_eips::BlockId::hash(record(101, 10, BATCH).post.l1_block_hash)
    );
    // Deriver is allowed to finish while the RPC is pending. Composer's own
    // Reorg notification stays delayed until after the stale read returns.
    {
        let _guard = fixture.batcher.inner.committer.begin_reconcile().await;
        fixture.retreat_deriver().await;
        // Our batch lands again in a new L1 block. Cursor and L2 head match
        // the old snapshot; only the changed L1 post invalidates the read.
        fixture.rollup().l1_head.append(record(102, 10, BATCH));
        fixture
            .batcher
            .inner
            .committer
            .reorg_to(header(10))
            .await
            .unwrap();
        assert_eq!(fixture.rollup().l1_head.cursor(), 10);
    }
    reply.send(0).unwrap();
    recovery.await;
    fixture.notify_composer();
    fixture.assert_requeued(&txs);
    server.stop().unwrap();
    server.stopped().await;
}

#[tokio::test]
async fn composer_first_reorg_invalidates_pending_partial_disposition() {
    let (provider, server, mut seen, reply) = nonce_barrier().await;
    let fixture = Fixture::new(provider);
    let (txs, partial) = fixture.prepare(Direction::Inbound, BATCH);
    let recovery = fixture
        .batcher
        .recover_partial_batch(1, fixture.rollup(), partial);
    tokio::pin!(recovery);
    tokio::select! {
        request = seen.recv() => { assert!(request.is_some()); },
        () = &mut recovery => panic!("recovery must wait for the nonce response"),
    }
    fixture.notify_composer();
    reply.send(0).unwrap(); // A stale unspent verdict must not charge the restored tx.
    recovery.await;
    {
        let _guard = fixture.batcher.inner.committer.begin_reconcile().await;
        fixture.retreat_deriver().await;
    }
    fixture.assert_requeued(&txs);
    server.stop().unwrap();
    server.stopped().await;
}

#[tokio::test]
async fn lost_race_preserves_inbound_attempts_and_nonce_suffix() {
    lost_race(Direction::Inbound).await;
}

#[tokio::test]
async fn lost_race_preserves_outbound_attempts_and_nonce_suffix() {
    lost_race(Direction::Outbound).await;
}

async fn lost_race(direction: Direction) {
    let rpc = Asserter::new();
    rpc.push_success(&"0x0");
    let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(rpc));
    let winner = B256::repeat_byte(0xb2);
    let (txs, partial) = fixture.prepare(direction, winner);
    fixture
        .rollup()
        .l2_provider
        .add_account(SENDER, ExtendedAccount::new(0, U256::ZERO));
    // One wrong charge would evict tx0 and both its batched and queued suffixes.
    fixture
        .batcher
        .recover_partial_batch(1, fixture.rollup(), partial)
        .await;
    fixture.assert_requeued(&txs);
    // Requeued transactions must not also remain in the recovery ledger.
    assert!(no_txs_rolled_out(&fixture));
}

#[tokio::test]
async fn own_partial_batch_still_charges_the_culprit() {
    for direction in [Direction::Inbound, Direction::Outbound] {
        let rpc = Asserter::new();
        rpc.push_success(&"0x0");
        let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(rpc));
        let (txs, partial) = fixture.prepare(direction, BATCH);
        fixture
            .rollup()
            .l2_provider
            .add_account(SENDER, ExtendedAccount::new(0, U256::ZERO));
        fixture
            .batcher
            .recover_partial_batch(1, fixture.rollup(), partial)
            .await;
        assert!(
            fixture.pool.is_empty(),
            "an attributable third failure still evicts the nonce suffix"
        );
        assert!(no_txs_rolled_out(&fixture));
        let mut replacement = txs[0].clone();
        replacement.hash = B256::repeat_byte(0xee);
        fixture.pool.push_contiguous(replacement, 0).unwrap();
    }
}

#[tokio::test]
async fn excluded_failure_before_rival_is_indexed_does_not_evict() {
    for direction in [Direction::Inbound, Direction::Outbound] {
        let fixture =
            Fixture::new(ProviderBuilder::default().connect_mocked_client(Asserter::new()));
        let mut expected = fixture.prepare_pending(direction);
        let rollup = fixture.rollup();
        assert_eq!(rollup.l1_head.cursor(), 9);

        // The rival's bundle won the target block, so the builder left ours out.
        let sent = SentBundle {
            reply: RelayReply::Accepted,
            outcome: SendOutcome::Dropped {
                tx_hash: BATCH,
                target_block: 101,
                reason: DropReason::PinnedSlotExcluded,
            },
        };
        let verdict = bundle_verdict(&sent, B256::ZERO, false);
        let BundleVerdict::Failed { charge } = verdict else {
            panic!("expected an excluded bundle, got {verdict:?}");
        };
        assert_eq!(charge, AttemptCharge::Excluded);
        rollup.optimistic.mark_failed(10, BATCH, charge);
        let failed = rollup.optimistic.failed_for_recovery(9).unwrap();

        // Exercise disposition directly: rollback receipt checks use a separate
        // HTTP client that is outside the fixture's mocked provider.
        let disposition = recovered_disposition(
            failed.post_batch_hash,
            failed.sync_height,
            &failed.txs,
            &[],
            failed.charge,
            false,
        );
        fixture.batcher.inner.composer.dispose(1, vec![disposition]);

        assert!(rollup.optimistic.finish_failed_recovery(10, BATCH));
        // The rival's batch is indexed only after our failure was recovered. It
        // must not reach partial disposition and charge a culprit.
        rollup
            .l1_head
            .append(record(101, 10, B256::repeat_byte(0xb2)));
        assert!(rollup.optimistic.resolve_below_cursor(10).is_empty());
        assert!(rollup.optimistic.partial_to_dispose(10).is_none());
        assert!(rollup.optimistic.failed_for_recovery(9).is_none());

        // tx0 was one strike from MAX_BUNDLE_ATTEMPTS; only the batched txs
        // pay an exclusion, and the queued suffix is untouched.
        for tx in &mut expected[..2] {
            tx.exclusions = 1;
        }
        fixture.assert_requeued(&expected);
    }
}

/// A batch replaced at its height leaves the ledger, so its bodies go and its
/// reservation stays; the same batch begun again keeps its bodies.
#[tokio::test]
async fn a_batch_replaced_at_its_height_is_forgotten() {
    let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(Asserter::new()));
    let rollup = fixture.rollup();
    let (old, new) = (B256::repeat_byte(0xb1), B256::repeat_byte(0xb2));
    let replaced = held(SENDER, Direction::Inbound, 0, 0x01);
    let kept = held(Address::repeat_byte(0x22), Direction::Inbound, 0, 0x02);
    for tx in [&replaced, &kept] {
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    }
    let _reserved = fixture.pool.pop_all();
    for (batch_id, tx) in [(old, &replaced), (new, &kept), (new, &kept)] {
        fixture.in_flight.begin(batch_id, vec![tx.clone()]);
        let txs = vec![BatchTx::from(tx)];
        let parent = header(4);
        fixture
            .batcher
            .begin_batch(1, rollup, 5, batch_id, parent, B256::ZERO, txs);
    }

    // Only the batch the ledger still holds has a body to re-queue.
    let requeue = [(old, &replaced), (new, &kept)]
        .map(|(batch_id, tx)| whole_batch(batch_id, &[tx.into()], TxDisposition::Requeue, false));
    fixture.batcher.inner.composer.dispose(1, requeue.to_vec());
    let queued = fixture.pool.pop_all();
    assert_eq!(
        queued.iter().map(|tx| tx.hash).collect::<Vec<_>>(),
        vec![kept.hash]
    );
    assert!(
        fixture.pool.contains(&replaced.hash),
        "the replaced batch's reservation stays"
    );
}

#[tokio::test]
async fn sibling_commit_keeps_failed_transactions_in_the_checkpoint() {
    let (server, url) = null_receipt_server().await;
    let fixture = Fixture::with_reader_rpc(
        ProviderBuilder::default().connect_mocked_client(Asserter::new()),
        &url,
    );
    let rollup = fixture.rollup();
    let tx = held(SENDER, Direction::Outbound, 0, 1);
    fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    fixture.in_flight.begin(BATCH, fixture.pool.pop_all());
    for h in [header(9), header(10)] {
        rollup.l2_provider.add_header(h.hash(), h.header().clone());
    }
    let _ = rollup
        .optimistic
        .begin(10, BATCH, header(9), header(10).hash(), vec![(&tx).into()]);
    rollup
        .optimistic
        .mark_failed(10, BATCH, AttemptCharge::None);
    fixture
        .hold_adoption
        .store(true, std::sync::atomic::Ordering::Release);
    let recovery = fixture.batcher.recover_batches(1, rollup, 0);
    tokio::pin!(recovery);
    tokio::select! {
        () = fixture.adoption_started.notified() => {},
        result = &mut recovery => panic!("recovery never reached sibling adoption: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("sibling adoption did not start"),
    }
    // The journal checkpoint precedes this adoption, so the failed batch and
    // its reserved tx must still be live state with disposition suspended.
    assert_eq!(
        rollup.optimistic.failed_for_recovery(0).unwrap().txs[0].hash,
        tx.hash
    );
    assert!(fixture.pool.contains(&tx.hash));
    fixture.resume_adoption.notify_one();
    assert!(matches!(recovery.await, Some(RecoveryOutcome::HeadMoved)));
    assert!(rollup.optimistic.failed_for_recovery(0).is_none());
    assert_eq!(fixture.pool.pop_all()[0].hash, tx.hash);
    server.stop().unwrap();
    server.stopped().await;
}

/// A successor restores the sibling checkpoint: the entry is still Failed but
/// the sibling already holds its height. Recovery must only dispose of the
/// transactions, once, without building another sibling.
#[tokio::test]
async fn restored_sibling_checkpoint_only_disposes_the_failed_batch() {
    let (server, url) = null_receipt_server().await;
    let fixture = Fixture::with_reader_rpc(
        ProviderBuilder::default().connect_mocked_client(Asserter::new()),
        &url,
    );
    let rollup = fixture.rollup();
    let tx = held(SENDER, Direction::Outbound, 0, 1);
    fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    fixture.in_flight.begin(BATCH, fixture.pool.pop_all());
    // The committer's head, header(10), is the sibling; the failed block differs.
    let sibling = header(10);
    rollup
        .l2_provider
        .add_header(sibling.hash(), sibling.header().clone());
    let failed_block = B256::repeat_byte(0xfb);
    let _ = rollup
        .optimistic
        .begin(10, BATCH, header(9), failed_block, vec![(&tx).into()]);
    rollup
        .optimistic
        .mark_failed(10, BATCH, AttemptCharge::None);
    // Any sibling build would adopt through a forkchoice update and stall here.
    fixture
        .hold_adoption
        .store(true, std::sync::atomic::Ordering::Release);

    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        fixture.batcher.recover_batches(1, rollup, 0),
    )
    .await
    .expect("recovery must not build another sibling");
    assert!(matches!(outcome, Some(RecoveryOutcome::HeadUnchanged)));
    assert_eq!(
        fixture.batcher.inner.committer.last_header().hash(),
        sibling.hash()
    );
    assert!(rollup.optimistic.failed_for_recovery(0).is_none());
    assert!(
        fixture
            .batcher
            .recover_batches(1, rollup, 0)
            .await
            .is_none(),
        "a second pass finds nothing left to recover"
    );
    fixture.assert_requeued(&[tx]);
    server.stop().unwrap();
    server.stopped().await;
}

/// The cursor releases a settled batch and the partial sweep a spent tx, but
/// the ledger keeps both until L1 finality: a reorg that rolls them out must
/// still find their bodies and re-queue them.
#[tokio::test]
async fn txs_released_before_finality_return_on_an_l1_reorg() {
    let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(Asserter::new()));
    let rollup = fixture.rollup();
    let partial_batch = B256::repeat_byte(0xa2);
    let settled = held(Address::repeat_byte(0x22), Direction::Outbound, 0, 0x01);
    let spent = held(SENDER, Direction::Outbound, 0, 0x02);
    for (height, batch_id, tx) in [(10, BATCH, &settled), (12, partial_batch, &spent)] {
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
        fixture.in_flight.begin(batch_id, fixture.pool.pop_n(1));
        let parent = header(height - 1);
        let block = header(height).hash();
        let _ = rollup
            .optimistic
            .begin(height, batch_id, parent, block, vec![tx.into()]);
    }
    rollup.optimistic.mark_settled(10, BATCH);
    rollup
        .l1_head
        .append(record(100, 9, B256::repeat_byte(0x90)));
    rollup.l1_head.append(record(101, 12, partial_batch));
    // L2 has used `spent`'s nonce, so the sweep of the partial batch releases it.
    rollup
        .l2_provider
        .add_account(SENDER, ExtendedAccount::new(1, U256::ZERO));

    let outcome = fixture.batcher.reconcile_slot_batches(1, rollup, 12).await;
    assert!(outcome.is_none(), "nothing failed");
    assert!(
        !fixture.pool.contains(&settled.hash),
        "the cursor released it"
    );
    assert!(
        rollup.optimistic.partial_to_dispose(12).is_none(),
        "the partial sweep disposed its batch"
    );

    fixture.notify_composer();
    let queued = fixture.pool.pop_all();
    assert_eq!(
        queued.iter().map(|tx| tx.hash).collect::<Vec<_>>(),
        vec![settled.hash, spent.hash],
    );
}

/// Replies `null` to every receipt query.
async fn null_receipt_server() -> (jsonrpsee::server::ServerHandle, String) {
    let mut rpc = jsonrpsee::RpcModule::new(());
    rpc.register_method("eth_getTransactionReceipt", |_, _, _| {
        serde_json::Value::Null
    })
    .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default()
        .build("127.0.0.1:0")
        .await
        .unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    (server.start(rpc), url)
}

/// Real Raft replication with the ledger as the application checkpoint; no L1 mining.
async fn observer_cluster(
    ledger: &Arc<OptimisticallyIncluded>,
) -> eez_conductor::testing::LeaderCluster {
    let cluster = eez_conductor::testing::leader_cluster("observer-regression").await;
    let ledger = ledger.clone();
    cluster
        .leader
        .install_checkpoint(Arc::new(move || ledger.checkpoint()))
        .unwrap();
    cluster
}

/// Commits a delivery for `id` and returns the authority that observes it.
async fn authorize(
    conductor: &eez_conductor::Conductor,
    session: eez_conductor::state::Session,
    ledger: &OptimisticallyIncluded,
    id: &str,
) -> DeliveryAuthority {
    conductor
        .write(
            session,
            eez_conductor::state::Change::Delivery {
                id: id.into(),
                data: vec![1],
                checkpoint: ledger.checkpoint().unwrap(),
                branch: None,
                expected: None,
            },
        )
        .await
        .unwrap();
    DeliveryAuthority {
        authority: Arc::new(conductor.clone()),
        session,
        generation: conductor.generation(),
        id: id.into(),
    }
}

#[tokio::test]
async fn pre_pause_observer_cannot_retire_or_fail_a_restored_delivery() {
    let ledger = Arc::new(OptimisticallyIncluded::new());
    let cluster = observer_cluster(&ledger).await;
    let (conductor, session) = (&cluster.leader, cluster.session);
    let _ = ledger.begin(10, BATCH, header(9), header(10).hash(), vec![]);
    let old = authorize(conductor, session, &ledger, "batch").await;
    ledger.resolve_below_cursor(10);
    let operation = conductor.operations().lock().await;
    let observer = record_verdict(&ledger, 10, BATCH, None, Some(&old));
    tokio::pin!(observer);
    assert!(futures_util::poll!(&mut observer).is_pending());
    conductor.pause();
    ledger.restore(&conductor.state().checkpoint).unwrap();
    conductor
        .activate(session, 2, conductor.state().revision)
        .await
        .unwrap();
    assert!(
        conductor.is_current(session),
        "the Raft term alone would accept the old task"
    );
    drop(operation);
    observer.await;
    record_verdict(
        &ledger,
        10,
        BATCH,
        Some(BundleVerdict::Failed {
            charge: AttemptCharge::None,
        }),
        Some(&old),
    )
    .await;
    assert!(ledger.is_pending(10, BATCH));
    assert!(conductor.state().deliveries.contains_key("batch"));
    let current = DeliveryAuthority {
        generation: conductor.generation(),
        authority: Arc::new(conductor.clone()),
        session,
        id: old.id.clone(),
    };
    // Also guard a same-activation empty verdict, independently of generation.
    record_verdict(&ledger, 10, BATCH, None, Some(&current)).await;
    assert!(conductor.state().deliveries.contains_key("batch"));
    ledger.resolve_below_cursor(10);
    record_verdict(&ledger, 10, BATCH, None, Some(&current)).await;
    assert!(!conductor.state().deliveries.contains_key("batch"));
    cluster.shutdown().await;
}

#[test]
fn only_committed_settlements_wait_for_the_cursor() {
    let mut settlement = eez_l1::scan::Settlement::default();
    settlement.final_state = Some(B256::repeat_byte(7));
    let included = SendOutcome::Included {
        tx_hash: BATCH,
        l1_block: 42,
        settlement,
    };
    for verdict in [BundleVerdict::Settled, BundleVerdict::SettledPartial] {
        assert_eq!(awaits_cursor(verdict, &included, true), Some(42));
        assert_eq!(awaits_cursor(verdict, &included, false), None);
    }
    let unresolved = BundleVerdict::Unresolved { l1_block: 9 };
    assert_eq!(awaits_cursor(unresolved, &included, false), Some(9));
    let failed = BundleVerdict::Failed {
        charge: AttemptCharge::None,
    };
    assert_eq!(awaits_cursor(failed, &included, true), None);
}

/// A committed settlement observer must stay registered until the cursor
/// resolves its entry: if it returned, takeover replay would respawn an
/// observer for the retained delivery on every controller tick.
#[tokio::test]
async fn committed_settlement_observer_holds_until_the_cursor_resolves() {
    let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(Asserter::new()));
    let ledger = Arc::new(OptimisticallyIncluded::new());
    let cluster = observer_cluster(&ledger).await;
    let (conductor, session) = (&cluster.leader, cluster.session);
    let _ = ledger.begin(10, BATCH, header(9), header(10).hash(), vec![]);
    let authority = authorize(conductor, session, &ledger, "batch").await;
    let settles = [BundleVerdict::Settled, BundleVerdict::SettledPartial];
    // An RPC settle verdict cannot retire the delivery before canonical reconciliation.
    for verdict in settles {
        record_verdict(&ledger, 10, BATCH, Some(verdict), Some(&authority)).await;
        assert!(ledger.is_pending(10, BATCH));
        assert!(conductor.state().deliveries.contains_key("batch"));
    }
    let submitter = fixture.batcher.inner.submitter.clone();
    let watcher = watch_unresolved(1, 10, BATCH, 100, &ledger, &submitter, Some(&authority));
    tokio::pin!(watcher);
    assert!(
        tokio::time::timeout(UNRESOLVED_POLL_INTERVAL * 3, &mut watcher)
            .await
            .is_err(),
        "the observer must keep running while the entry is pending"
    );
    assert!(conductor.state().deliveries.contains_key("batch"));
    ledger.resolve_below_cursor(10);
    tokio::time::timeout(Duration::from_secs(5), watcher)
        .await
        .expect("the cursor resolution ends the observer");
    assert!(!conductor.state().deliveries.contains_key("batch"));
    assert!(ledger.partial_to_dispose(10).is_some());
    // A settle verdict reaching a resolved entry while its delivery is still
    // journaled retires the delivery without overwriting canonical disposition.
    for (i, verdict) in settles.into_iter().enumerate() {
        let id = format!("late-{i}");
        let late = authorize(conductor, session, &ledger, &id).await;
        record_verdict(&ledger, 10, BATCH, Some(verdict), Some(&late)).await;
        assert!(!conductor.state().deliveries.contains_key(&id));
        assert!(
            ledger.partial_to_dispose(10).is_some(),
            "canonical nonce disposition must not be overwritten by the old verdict"
        );
    }
    cluster.shutdown().await;
}

/// A successor restores a checkpoint taken before an L1 reorg it already
/// consumed: a settlement above its retreated cursor would block emission with
/// no observer left. Before activation, the ones L1 dropped or reverted
/// re-queue; the one L1 still holds stays for the lagging index to confirm, and
/// nothing at or below the cursor is touched.
#[tokio::test]
async fn takeover_requeues_restored_settlements_l1_no_longer_holds() {
    let (at_cursor, reverted, kept) = (
        B256::repeat_byte(0xa0),
        B256::repeat_byte(0xa4),
        B256::repeat_byte(0xa3),
    );
    let mut rpc = jsonrpsee::RpcModule::new(());
    rpc.register_method("eth_getTransactionReceipt", move |params, _, _| {
        let (hash,): (B256,) = params.parse().unwrap();
        let status = match hash {
            h if h == kept => "0x1",
            h if h == reverted => "0x0",
            _ => return serde_json::Value::Null,
        };
        serde_json::json!({
            "transactionHash": hash, "transactionIndex": "0x0", "blockHash": B256::repeat_byte(1),
            "blockNumber": "0x65", "from": Address::ZERO, "to": Address::ZERO,
            "cumulativeGasUsed": "0x5208", "gasUsed": "0x5208", "effectiveGasPrice": "0x1",
            "status": status, "type": "0x0", "logs": [], "logsBloom": format!("0x{}", "00".repeat(256))
        })
    })
    .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default()
        .build("127.0.0.1:0")
        .await
        .unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let server = server.start(rpc);
    let fixture = Fixture::with_reader_rpc(
        ProviderBuilder::default().connect_mocked_client(Asserter::new()),
        &url,
    );
    let rollup = fixture.rollup();
    let txs: Vec<_> = (1..=4)
        .map(|i| held(Address::repeat_byte(0x20 + i), Direction::Outbound, 0, i))
        .collect();
    let entries = [(9, at_cursor), (10, BATCH), (11, reverted), (12, kept)];
    for ((height, post), tx) in entries.into_iter().zip(&txs) {
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
        fixture.in_flight.begin(post, fixture.pool.pop_n(1));
        let _ = rollup.optimistic.begin(
            height,
            post,
            header(height - 1),
            header(height).hash(),
            vec![tx.into()],
        );
        if post == reverted {
            rollup.optimistic.mark_settled_partial(height, post);
        } else {
            rollup.optimistic.mark_settled(height, post);
        }
    }
    // The reorg already retreated this node's cursor to 9.
    rollup
        .l1_head
        .append(record(100, 9, B256::repeat_byte(0x90)));
    assert_eq!(rollup.optimistic.blocking_height(9), Some(10));

    let batcher = &fixture.batcher;
    let budget = Duration::from_secs(5);
    assert!(
        batcher
            .reconcile_restored_settlements(budget)
            .await
            .unwrap()
    );
    assert_eq!(rollup.optimistic.settled_above(9), vec![(12, kept)]);
    assert_eq!(rollup.optimistic.blocking_height(9), Some(12));
    let mut requeued: Vec<_> = fixture.pool.pop_all().iter().map(|tx| tx.hash).collect();
    requeued.sort();
    let mut expected = vec![txs[1].hash, txs[2].hash];
    expected.sort();
    assert_eq!(requeued, expected, "only the dropped and reverted batches");
    assert!(fixture.pool.contains(&txs[0].hash) && fixture.pool.contains(&txs[3].hash));
    // Nothing left to roll out: the caller need not retreat again.
    assert!(
        !batcher
            .reconcile_restored_settlements(budget)
            .await
            .unwrap()
    );
    server.stop().unwrap();
    server.stopped().await;
}

/// A takeover retreat must drop the blocks above `safe` by committing an empty
/// sibling, as the Deriver does, not by rewinding: a rewind loses the dropped
/// blocks' pure L2 txs instead of returning them to reth's pool.
#[tokio::test]
async fn retreat_commits_an_empty_sibling_instead_of_rewinding() {
    let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(Asserter::new()));
    let l2 = &fixture.rollup().l2_provider;
    let (safe, dropped) = (header(9), header(10));
    l2.add_header(safe.hash(), safe.header().clone());
    l2.add_block(
        dropped.hash(),
        reth_ethereum_primitives::Block::new(dropped.header().clone(), Default::default()),
    );
    fixture.batcher.retreat_to(safe.clone()).await.unwrap();
    let head = fixture.batcher.inner.committer.last_header();
    assert_eq!(head.number(), 10, "a rewind would leave the head at 9");
    assert_eq!(head.parent_hash(), safe.hash());
    assert_ne!(head.hash(), dropped.hash());
}
