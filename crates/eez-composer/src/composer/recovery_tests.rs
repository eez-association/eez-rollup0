//! Production recovery with scripted source nonces and a mock Engine API.
//! Barriers force consumer orderings; no mining, live reorg, or timing sleeps.

use super::*;
use crate::attestation_quorum::AttestationQuorum;
use crate::charges::MAX_BUNDLE_ATTEMPTS;
use crate::composer::tests::{chain_spec, held};
use crate::composer::{CrossChainExecCtx, CrossChainWiring, L1Posting, LocalComposer};
use crate::held_pool::{HeldPool, HeldTx};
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
    /// The composer side's pool.
    pool: Arc<HeldPool>,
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
        let config = SubmitterConfig {
            builder_rpc_url: reader.rpc_url.clone(),
            reader,
            target_rpc_url: None,
            l1_block_time: Duration::from_secs(5),
            submission_slack: Duration::from_millis(100),
            poster: signer.clone(),
        };
        let submitter = Submitter::new(config, Arc::new(eez_timing::SystemClock));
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
        let composer = LocalComposer::new(
            HashMap::from([(
                1,
                RollupPool {
                    config: config.clone(),
                    l2_provider: Arc::clone(&l2),
                    held_pool: Arc::clone(&pool),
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
        // One suffix is in the batch and one remains outside it.
        let records = txs[..2].iter().map(BatchTx::from).collect();
        let block = header(10).num_hash();
        let _ = rollup
            .optimistic
            .begin(10, BATCH, header(9), block.hash, records);
        let batched: Vec<_> = txs[..2].iter().map(|tx| tx.hash).collect();
        self.pool.record_block(&batched, block);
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

    /// The pool holds exactly `expected`, with their counts: nothing lost and
    /// nothing wrongly charged.
    fn assert_held(&self, expected: &[HeldTx]) {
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
            identity(&self.pool.txs()),
            identity(expected),
            "no loss or retry charges"
        );
    }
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
    fixture.assert_held(&txs);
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
    fixture.assert_held(&txs);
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
    fixture.assert_held(&txs);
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
    fixture.assert_held(&txs);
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
        let mut replacement = txs[0].clone();
        replacement.hash = B256::repeat_byte(0xee);
        fixture.pool.push_contiguous(replacement, 0).unwrap();
    }
}

/// An L1 where a postBatch of one anchor entry landed in block 101 and reached
/// `root`. Returns a submitter on it, the raw postBatch and the server.
async fn l1_with_settled_post(root: B256) -> (Submitter, Bytes, jsonrpsee::server::ServerHandle) {
    use alloy_consensus::{SignableTransaction, TxEnvelope, TxLegacy, transaction::Recovered};
    use alloy_network::TxSignerSync;
    use alloy_rpc_types_eth::{Log, Transaction, TransactionInfo, TransactionReceipt};
    use alloy_sol_types::SolEvent;
    use eez_protocol::abi::{
        BatchPosted, EntryExecuted, EvmBatch, ExecutionEntrySol, L2ExecutionPerformed,
        RollupIdWithProofSystemsSol, RollupUpdateSol,
    };

    let eez = Address::repeat_byte(0xee);
    let block_hash = B256::repeat_byte(0xb1);
    let signer = alloy_signer_local::PrivateKeySigner::from_bytes(&B256::repeat_byte(1)).unwrap();
    let mut batch = EvmBatch {
        entries: vec![ExecutionEntrySol {
            rollupUpdates: vec![RollupUpdateSol {
                rollupId: 1,
                currentRoot: B256::ZERO,
                newRoot: root,
                etherDelta: Default::default(),
            }],
            destinationRollupId: 1,
            success: true,
            ..Default::default()
        }],
        immediateEntryCount: U256::from(1),
        rollupIdsWithProofSystems: vec![RollupIdWithProofSystemsSol {
            rollupId: 1,
            proofSystemIndexes: Vec::new(),
        }],
        ..Default::default()
    };
    eez_protocol::entries::finalize_l1_rolling_hashes(&mut batch).unwrap();
    let mut tx = TxLegacy {
        to: eez.into(),
        input: eez_protocol::entries::encode_postbatch(&batch).into(),
        ..Default::default()
    };
    let signature = signer.sign_transaction_sync(&mut tx).unwrap();
    let envelope = TxEnvelope::Legacy(tx.into_signed(signature));
    let (raw, tx_hash) = (Bytes::from(envelope.encoded_2718()), *envelope.tx_hash());

    let emitted = [
        L2ExecutionPerformed {
            rollupId: 1,
            newRoot: root,
            etherBalance: U256::ZERO,
        }
        .encode_log_data(),
        EntryExecuted {
            entryIndex: U256::ZERO,
            rollingHash: batch.entries[0].rollingHash,
        }
        .encode_log_data(),
        BatchPosted {
            sharedPublicInput: eez_protocol::public_inputs::batch_shared_public_input_with_context(
                &batch,
                signer.address(),
                None,
            )
            .unwrap(),
            rollupIds: vec![1],
        }
        .encode_log_data(),
    ];
    let logs: Vec<Log> = (0u64..)
        .zip(emitted)
        .map(|(index, data)| Log {
            inner: alloy_primitives::Log { address: eez, data },
            block_hash: Some(block_hash),
            block_number: Some(101),
            transaction_hash: Some(tx_hash),
            transaction_index: Some(0),
            log_index: Some(index),
            ..Default::default()
        })
        .collect();
    let receipt = TransactionReceipt {
        inner: alloy_consensus::ReceiptEnvelope::Legacy(alloy_consensus::ReceiptWithBloom {
            receipt: alloy_consensus::Receipt {
                status: true.into(),
                cumulative_gas_used: 0,
                logs: logs.clone(),
            },
            logs_bloom: Default::default(),
        }),
        transaction_hash: tx_hash,
        transaction_index: Some(0),
        block_hash: Some(block_hash),
        block_number: Some(101),
        gas_used: 0,
        effective_gas_price: 0,
        blob_gas_used: None,
        blob_gas_price: None,
        from: signer.address(),
        to: Some(eez),
        contract_address: None,
    };
    let transaction = Transaction::from_transaction(
        Recovered::new_unchecked(envelope, signer.address()),
        TransactionInfo {
            hash: Some(tx_hash),
            index: Some(0),
            block_hash: Some(block_hash),
            block_number: Some(101),
            ..Default::default()
        },
    );

    let mut module = jsonrpsee::RpcModule::new(());
    for (method, answer) in [
        ("eth_sendBundle", serde_json::Value::Null),
        (
            "eth_getTransactionReceipt",
            serde_json::to_value(receipt).unwrap(),
        ),
        ("eth_getLogs", serde_json::to_value(logs).unwrap()),
        (
            "eth_getTransactionByBlockHashAndIndex",
            serde_json::to_value(transaction).unwrap(),
        ),
    ] {
        module
            .register_method(method, move |_, _, _| answer.clone())
            .unwrap();
    }
    let server = jsonrpsee::server::ServerBuilder::default()
        .build("127.0.0.1:0")
        .await
        .unwrap();
    let url = format!("http://{}", server.local_addr().unwrap());
    let config = SubmitterConfig {
        builder_rpc_url: url.parse().unwrap(),
        reader: L1ReaderConfig {
            rpc_url: url.parse().unwrap(),
            trace_rpc_url: url.parse().unwrap(),
            eez,
            rollup_id: 1,
            deploy_block: 0,
            beacon_url: None,
        },
        target_rpc_url: None,
        l1_block_time: Duration::from_secs(5),
        submission_slack: Duration::from_millis(100),
        poster: signer,
    };
    let submitter = Submitter::new(config, Arc::new(eez_timing::SystemClock));
    (submitter, raw, server.start(module))
}

/// A dropped tx that only reads leaves the batch at its final root. Behind a tx
/// that landed it is not charged, and though its block stands, its unspent nonce
/// makes it usable again.
#[tokio::test]
async fn a_dropped_read_only_tx_is_usable_after_its_batch_fully_settled() {
    for has_reads in [true, false] {
        let root = B256::repeat_byte(0xaa);
        let (submitter, post, _server) = l1_with_settled_post(root).await;
        let rpc = Asserter::new();
        rpc.push_success(&"0x1"); // tx0 landed; tx1, the read, did not.
        let fixture = Fixture::new(ProviderBuilder::default().connect_mocked_client(rpc));
        let txs = fixture.prepare_pending(Direction::Inbound);
        let rollup = fixture.rollup();
        tokio::time::timeout(
            Duration::from_secs(10),
            observe_bundle_outcome(
                1,
                10,
                vec![post],
                BATCH,
                root,
                Arc::clone(&rollup.optimistic),
                submitter,
                BundleTarget::ExactBlock { block: 101 },
                || (),
                false,
                has_reads,
                Duration::from_millis(100),
                None,
            ),
        )
        .await
        .expect("the post landed");
        assert!(!rollup.optimistic.is_pending(10, BATCH));
        assert!(
            !rollup.optimistic.awaits_l1_verdict(9),
            "a full settlement keeps its block, reads or not"
        );

        rollup.l1_head.append(record(101, 10, BATCH));
        rollup.optimistic.resolve_below_cursor(10);
        rollup
            .l2_provider
            .add_account(SENDER, ExtendedAccount::new(0, U256::ZERO));
        let partial = rollup.optimistic.partial_to_dispose(10);
        assert_eq!(partial.is_some(), has_reads, "only reads need the nonces");
        let Some(partial) = partial else { continue };
        fixture
            .batcher
            .recover_partial_batch(1, rollup, partial)
            .await;

        fixture.assert_held(&txs);

        fixture
            .pool
            .record_reads_only(&[txs[1].hash], header(10).num_hash());
        let drained = fixture.pool.drain(1, usize::MAX, |_| true, |_, _| Some(1));
        let usable: Vec<_> = drained.usable.iter().map(|tx| tx.hash).collect();
        assert_eq!(usable, [txs[1].hash, txs[2].hash]);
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

        // Exercise the charges directly: rollback receipt checks use a separate
        // HTTP client that is outside the fixture's mocked provider.
        let disposition = failed_batch_charges(&failed, &[]);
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
        fixture.assert_held(&expected);
    }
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
    // The journal checkpoint precedes this adoption, so the failed batch must
    // still be live state with its charges suspended.
    assert_eq!(
        rollup.optimistic.failed_for_recovery(0).unwrap().txs[0].hash,
        tx.hash
    );
    fixture.resume_adoption.notify_one();
    assert!(matches!(recovery.await, Some(RecoveryOutcome::HeadMoved)));
    assert!(rollup.optimistic.failed_for_recovery(0).is_none());
    fixture.assert_held(&[tx]);
    server.stop().unwrap();
    server.stopped().await;
}

/// A successor restores the sibling checkpoint: the entry is still Failed but
/// the sibling already holds its height. Recovery must only remove the batch
/// with its charges, once, without building another sibling.
#[tokio::test]
async fn restored_sibling_checkpoint_builds_no_second_sibling() {
    let (server, url) = null_receipt_server().await;
    let fixture = Fixture::with_reader_rpc(
        ProviderBuilder::default().connect_mocked_client(Asserter::new()),
        &url,
    );
    let rollup = fixture.rollup();
    let tx = held(SENDER, Direction::Outbound, 0, 1);
    fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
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
    fixture.assert_held(&[tx]);
    server.stop().unwrap();
    server.stopped().await;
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
    let observer = record_verdict(&ledger, 10, BATCH, None, false, Some(&old));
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
        false,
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
    record_verdict(&ledger, 10, BATCH, None, false, Some(&current)).await;
    assert!(conductor.state().deliveries.contains_key("batch"));
    ledger.resolve_below_cursor(10);
    record_verdict(&ledger, 10, BATCH, None, false, Some(&current)).await;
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
        record_verdict(&ledger, 10, BATCH, Some(verdict), false, Some(&authority)).await;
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
        record_verdict(&ledger, 10, BATCH, Some(verdict), false, Some(&late)).await;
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
/// no observer left. Before activation, the ones L1 dropped or reverted leave
/// the ledger uncharged; the one L1 still holds stays for the lagging index to
/// confirm, and nothing at or below the cursor is touched.
#[tokio::test]
async fn takeover_drops_restored_settlements_l1_no_longer_holds() {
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
    // The ledger names no bodies: every tx stays held, uncharged.
    fixture.assert_held(&txs);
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
