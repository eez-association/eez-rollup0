//! Production recovery with scripted source nonces and a mock Engine API.
//! Barriers force consumer orderings; no mining, live reorg, or timing sleeps.

use super::*;
use crate::attestation_quorum::AttestationQuorum;
use crate::charges::MAX_BUNDLE_ATTEMPTS;
use crate::composer::tests::chain_spec;
use crate::composer::{CrossChainExecCtx, CrossChainWiring, L1Posting, LocalComposer};
use crate::held_pool::{HeldPool, HeldTx};
use crate::rollup::RollupPool;
use alloy_consensus::Header;
use alloy_primitives::U256;
use alloy_provider::{ProviderBuilder, RootProvider, mock::Asserter};
use async_trait::async_trait;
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
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.engine.abort();
    }
}

impl Fixture {
    fn new(l1_provider: RootProvider) -> Self {
        let l2 = Arc::new(MockEthProvider::new());
        let evm_config = EezEvmConfig::new(Arc::new(chain_spec())).unwrap();
        let (engine_tx, mut engine_rx) = mpsc::unbounded_channel();
        let engine = tokio::spawn(async move {
            while let Some(message) = engine_rx.recv().await {
                match message {
                    BeaconEngineMessage::ForkchoiceUpdated { tx, .. } => {
                        tx.send(Ok(OnForkChoiceUpdated::valid(
                            alloy_rpc_types_engine::PayloadStatus::from_status(
                                alloy_rpc_types_engine::PayloadStatusEnum::Valid,
                            ),
                        )))
                        .unwrap();
                    }
                    _ => panic!("recovery fixture only expects rollback FCUs"),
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
            rpc_url: "http://127.0.0.1:1".parse().unwrap(),
            trace_rpc_url: "http://127.0.0.1:1".parse().unwrap(),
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
        let failed = rollup.optimistic.take_failed_for_recovery(9).unwrap();

        // Exercise the charges directly: rollback receipt checks use a separate
        // HTTP client that is outside the fixture's mocked provider.
        let disposition = failed_batch_charges(&failed, &[]);
        fixture.batcher.inner.composer.dispose(1, vec![disposition]);

        // The rival's batch is indexed only after our failure was recovered. It
        // must not reach partial disposition and charge a culprit.
        rollup
            .l1_head
            .append(record(101, 10, B256::repeat_byte(0xb2)));
        assert!(rollup.optimistic.resolve_below_cursor(10).is_empty());
        assert!(rollup.optimistic.partial_to_dispose(10).is_none());
        assert!(rollup.optimistic.take_failed_for_recovery(9).is_none());

        // tx0 was one strike from MAX_BUNDLE_ATTEMPTS; only the batched txs
        // pay an exclusion, and the queued suffix is untouched.
        for tx in &mut expected[..2] {
            tx.exclusions = 1;
        }
        fixture.assert_held(&expected);
    }
}
