//! The batcher driven through a fake [`Composer`]: what it does with each
//! `compose_sync` reply and what it tells the composer about each candidate.
//! Prepare, prove and sign run for real over a mock L2, a scripted prover and
//! a mocked L1 RPC.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use alloy_consensus::Header;
use alloy_primitives::{TxHash, U64};
use alloy_provider::{ProviderBuilder, mock::Asserter};
use alloy_sol_types::SolValue as _;
use async_trait::async_trait;
use eez_driver::{BlockCommitterHandle, ParentContext, SyncSlotBatcher as _};
use eez_engine::EezEngineTypes;
use eez_evm::EezEvmConfig;
use eez_l1::{L1CanonicalHead, L1ReaderConfig, SubmitterConfig};
use eez_prover::RetryableProverError;
use reth_chainspec::ChainSpecBuilder;
use reth_engine_primitives::{BeaconEngineMessage, ConsensusEngineHandle};
use reth_payload_builder::PayloadBuilderHandle;
use reth_primitives_traits::SealedHeader;
use reth_provider::test_utils::MockEthProvider;
use tokio::sync::mpsc;

use super::*;
use crate::attestation_quorum::{AttestationQuorum, QuorumMember};
use crate::composer::Composer;
use crate::composer::tests::{BLOCK_GAS_LIMIT, chain_spec};
use crate::disposition::BatchDisposition;
use crate::ingress::Direction;
use crate::rollup::RollupConfig;

const SLOT_TIMESTAMP: u64 = 1001;
const TIMING: RollupTiming = RollupTiming::new(5000, 1000, 1000, 100);
/// The L1 block every slot's bundle extends.
const L1_PARENT: L1BlockRef = L1BlockRef {
    number: 41,
    hash: B256::repeat_byte(0x41),
    timestamp: SLOT_TIMESTAMP - 5,
};
/// One proof time before the slot's proof-start cutoff.
const START_MS: u64 = SLOT_TIMESTAMP * 1000 - 100 - 2 * 1000;

/// The prover's answer to a batch with effects; anchor-only batches prove.
type RichAnswer = fn(&ProvingContext) -> Result<Bytes, ProverError>;

#[derive(Debug)]
struct ScriptedProver {
    /// `None` proves every batch.
    rich: Option<RichAnswer>,
    calls: AtomicUsize,
}

#[async_trait]
impl eez_prover::Prover for ScriptedProver {
    async fn prove(&self, ctx: ProvingContext) -> Result<Bytes, ProverError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.rich {
            Some(answer) if ctx.batch.entries.len() > 1 => answer(&ctx),
            _ => Ok(Bytes::from(vec![0; 65])),
        }
    }

    fn vkey(&self) -> B256 {
        B256::ZERO
    }
}

/// Answers `compose_sync` once and records every outcome it hears.
#[derive(Default)]
struct FakeComposer {
    reply: Mutex<Option<Result<SyncDrain, String>>>,
    recomposed: Mutex<Option<RichSyncBlock>>,
    outcomes: Mutex<Vec<CandidateOutcome>>,
}

#[async_trait]
impl Composer for FakeComposer {
    async fn compose_sync(&self, _ticket: SyncTicket) -> Result<SyncDrain, String> {
        self.reply
            .lock()
            .unwrap()
            .take()
            .expect("one compose per slot")
    }

    async fn candidate_outcome(
        &self,
        rollup_id: u64,
        outcome: CandidateOutcome,
    ) -> Result<Option<RichSyncBlock>, String> {
        assert_eq!(rollup_id, 1);
        let recompose = matches!(
            outcome,
            CandidateOutcome::Rejected {
                culprit: Some(_),
                ..
            }
        );
        self.outcomes.lock().unwrap().push(outcome);
        Ok(recompose
            .then(|| self.recomposed.lock().unwrap().take())
            .flatten())
    }

    fn dispose(&self, _: u64, _: Vec<BatchDisposition>) {
        panic!("a Sync slot with an empty ledger disposes of nothing")
    }

    fn refuse(&self, _: u64, _: Vec<TxHash>, _: u64) {
        panic!("a Sync slot refuses nothing")
    }
}

struct Fixture {
    batcher: Batcher<MockEthProvider>,
    composer: Arc<FakeComposer>,
    prover: Arc<ScriptedProver>,
    l2: Arc<MockEthProvider>,
    evm_config: EezEvmConfig,
    parent: SealedHeader<Header>,
    optimistic: Arc<OptimisticallyIncluded>,
    /// Keeps the committer's engine channel open.
    _engine: mpsc::UnboundedReceiver<BeaconEngineMessage<EezEngineTypes>>,
}

impl Fixture {
    /// A batcher whose L1 RPC answers `signs` postBatch signings.
    fn new(rich: Option<RichAnswer>, signs: usize) -> Self {
        Self::posting(rich, signs, None)
    }

    /// As [`Self::new`], posting blobs under `blob_posting`.
    fn posting(
        rich: Option<RichAnswer>,
        signs: usize,
        blob_posting: Option<crate::BlobPostingConfig>,
    ) -> Self {
        let parent = SealedHeader::seal_slow(Header {
            number: 0,
            timestamp: SLOT_TIMESTAMP - 1,
            gas_limit: BLOCK_GAS_LIMIT,
            base_fee_per_gas: Some(0),
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..Default::default()
        });
        let l2 = Arc::new(MockEthProvider::new());
        l2.add_header(parent.hash(), parent.header().clone());
        let evm_config = EezEvmConfig::new(Arc::new(chain_spec())).unwrap();
        let rpc = Asserter::new();
        for _ in 0..signs {
            if blob_posting.is_some() {
                // The slot's fee gate, then the sidecar, read the blob base fee.
                rpc.push_success(&U64::from(1));
                rpc.push_success(&U64::from(1));
            }
            rpc.push_success(&U64::from(7));
            rpc.push_success(&alloy_rpc_types_eth::Block::<
                alloy_rpc_types_eth::Transaction,
            >::default());
            rpc.push_success(&U256::MAX);
        }
        let signer = alloy_signer_local::PrivateKeySigner::random();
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
            l1_block_time: TIMING.l1_block_time(),
            submission_slack: TIMING.submission_slack(),
            poster: signer.clone(),
        };
        let submitter = Submitter::new(config, Arc::new(eez_timing::SystemClock));
        let prover = Arc::new(ScriptedProver {
            rich,
            calls: AtomicUsize::new(0),
        });
        let quorum = AttestationQuorum::new(
            vec![QuorumMember {
                proof_system: Address::repeat_byte(1),
                attester: Address::repeat_byte(2),
                prover: Arc::clone(&prover) as Arc<dyn eez_prover::Prover>,
            }],
            Duration::ZERO,
        )
        .unwrap();
        let (engine_tx, engine) = mpsc::unbounded_channel();
        let committer = BlockCommitterHandle::spawn(
            parent.clone(),
            parent.clone(),
            B256::ZERO,
            ConsensusEngineHandle::new(engine_tx),
            PayloadBuilderHandle::new(mpsc::unbounded_channel().0),
            None,
        );
        let optimistic = Arc::new(OptimisticallyIncluded::new());
        let composer = Arc::new(FakeComposer::default());
        let batcher = Batcher::new(
            HashMap::from([(
                1,
                RollupState {
                    config: RollupConfig {
                        rollup_id: 1,
                        expect_external_batches: false,
                        fee_recipient: Address::ZERO,
                    },
                    l2_provider: Arc::clone(&l2),
                    l1_head: Arc::new(L1CanonicalHead::default()),
                    optimistic: Arc::clone(&optimistic),
                    committed_da: Default::default(),
                },
            )]),
            quorum,
            evm_config.clone(),
            L1Posting {
                l1_provider: ProviderBuilder::default().connect_mocked_client(rpc),
                submitter,
                l1_poster_signer: signer,
                l1_chain_id: 1,
                l1_post_batch_priority_fee: 1,
                eez_registry: Address::repeat_byte(0xee),
                blob_posting,
            },
            Arc::clone(&composer) as Arc<dyn Composer>,
            committer,
            None,
            TIMING,
            Arc::new(eez_timing::TokioClock::starting_at(START_MS)),
        )
        .unwrap();
        Self {
            batcher,
            composer,
            prover,
            l2,
            evm_config,
            parent,
            optimistic,
            _engine: engine,
        }
    }

    /// A rich Sync block carrying `held` inbound txs, one entry each, the
    /// first addressed to `destination`.
    fn rich(&self, held: &[TxHash], destination: u64) -> RichSyncBlock {
        let built = build_sync_block(
            self.l2.as_ref(),
            &self.evm_config,
            &self.parent,
            SLOT_TIMESTAMP,
            // Blocks with different numbers of txs differ by hash.
            Address::with_last_byte(held.len() as u8),
            &[],
        )
        .unwrap();
        let compositions: Vec<_> = held
            .iter()
            .enumerate()
            .map(|(i, hash)| {
                let entry = eez_protocol::abi::ExecutionEntrySol {
                    proxyEntryHash: B256::repeat_byte(0x10 + i as u8),
                    destinationRollupId: if i == 0 { destination } else { 1 },
                    success: true,
                    ..Default::default()
                };
                let composition = eez_protocol::Composition {
                    source: eez_protocol::SourceComposition {
                        rollup_id: eez_protocol::RollupId(1),
                        batch: eez_protocol::EvmBatch {
                            entries: vec![entry],
                            ..Default::default()
                        },
                    },
                    targets: Vec::new(),
                };
                (composition, *hash)
            })
            .collect();
        let per_effect = if held.is_empty() {
            Vec::new()
        } else {
            let mut roots: Vec<_> = (1..held.len())
                .map(|i| B256::repeat_byte(0xc0 + i as u8))
                .collect();
            roots.push(built.header.hash());
            roots
        };
        let anchor = if held.is_empty() {
            built.header.hash()
        } else {
            B256::repeat_byte(0xa0)
        };
        RichSyncBlock {
            candidates: SyncCandidates { anchor, per_effect },
            compositions,
            outbound_entries: Vec::new(),
            outbound_user_txs: Vec::new(),
            outbound_target_gas: 0,
            inbound_l1_txs: held
                .iter()
                .map(|hash| Bytes::copy_from_slice(&hash[..]))
                .collect(),
            l1_context: eez_protocol::l1_context::LiveSettlementContext {
                parent_hash: L1_PARENT.hash,
                timestamp: SLOT_TIMESTAMP,
            },
            txs: held
                .iter()
                .enumerate()
                .map(|(i, hash)| BatchTx {
                    hash: *hash,
                    sender: Address::repeat_byte(0x50 + i as u8),
                    direction: Direction::Inbound,
                    nonce: 0,
                })
                .collect(),
            evicted_poison: 0,
            payload: built.payload,
            header: built.header,
            block: built.block,
        }
    }

    fn reply(&self, reply: Result<SyncDrain, String>) {
        *self.composer.reply.lock().unwrap() = Some(reply);
    }

    /// A steady slot on [`L1_PARENT`], its bundle pinned to the child.
    async fn steady_slot(&self) -> Option<SyncSlotBlock> {
        self.batcher
            .prepare_sync_slot(
                1,
                ParentContext {
                    header: self.parent.clone(),
                },
                SLOT_TIMESTAMP,
                L1_PARENT,
                SyncSlotMode::Steady,
            )
            .await
    }

    /// The call bytes a steady slot's drain charges against.
    async fn call_budget(&self) -> CallBytes {
        let slot = SlotTarget {
            parent_header: &self.parent,
            timestamp: SLOT_TIMESTAMP,
            fee_recipient: Address::ZERO,
            bundle_target: BundleTarget::NextBlock,
        };
        let rollup = &self.batcher.inner.rollups[&1];
        self.batcher.batch_budget(1, rollup, slot).await.call
    }

    fn outcomes(&self) -> Vec<CandidateOutcome> {
        self.composer.outcomes.lock().unwrap().clone()
    }

    fn proofs(&self) -> usize {
        self.prover.calls.load(Ordering::SeqCst)
    }

    /// The ledger's batch at the Sync height, as `(batch id, txs)`.
    fn ledger(&self) -> Option<(TxHash, Vec<BatchTx>)> {
        // A cursor covering the height hands the batch to nonce disposition.
        let _ = self.optimistic.resolve_below_cursor(1);
        let batch = self.optimistic.partial_to_dispose(1)?;
        Some((batch.post_batch_hash, batch.txs))
    }
}

fn unavailable(_: &ProvingContext) -> Result<Bytes, ProverError> {
    Err(ProverError::Retryable {
        kind: RetryableProverError::Unavailable,
        message: "connection refused".to_owned(),
    })
}

fn invalid(_: &ProvingContext) -> Result<Bytes, ProverError> {
    Err(ProverError::Backend("invalid proof".to_owned()))
}

/// Rejects the entry at `entry_index`, naming it exactly as the request has it.
fn rejects_entry(ctx: &ProvingContext, entry_index: usize) -> Result<Bytes, ProverError> {
    Err(ProverError::Actionable {
        failure: ActionableProverFailure::Inbound {
            entry_index,
            entry_hash: alloy_primitives::keccak256(ctx.batch.entries[entry_index].abi_encode()),
        },
        message: "rejected".to_owned(),
    })
}

/// Rejects the first inbound entry of a batch that carries two.
fn rejects_first_of_two_inbound(ctx: &ProvingContext) -> Result<Bytes, ProverError> {
    if ctx.batch.entries.len() == 3 {
        rejects_entry(ctx, 1)
    } else {
        Ok(Bytes::from(vec![0; 65]))
    }
}

fn rejects_anchor(ctx: &ProvingContext) -> Result<Bytes, ProverError> {
    rejects_entry(ctx, 0)
}

const HELD: TxHash = TxHash::repeat_byte(0x77);

#[tokio::test]
async fn a_compose_error_commits_a_plain_block_with_no_post() {
    let fixture = Fixture::new(None, 0);
    fixture.reply(Err("state unavailable".to_owned()));

    assert!(fixture.steady_slot().await.is_none());
    assert!(fixture.outcomes().is_empty());
    assert_eq!(fixture.proofs(), 0);
    assert!(fixture.ledger().is_none());
}

#[tokio::test]
async fn a_proven_rich_block_is_staged_under_its_post_batch() {
    let fixture = Fixture::new(None, 1);
    let rich = fixture.rich(&[], 1);
    let txs = vec![BatchTx {
        hash: HELD,
        sender: Address::repeat_byte(0x50),
        direction: Direction::Outbound,
        nonce: 0,
    }];
    let rich = RichSyncBlock {
        txs: txs.clone(),
        ..rich
    };
    let hash = rich.header.hash();
    fixture.reply(Ok(SyncDrain {
        drained: 1,
        block: Some(rich),
    }));

    let block = fixture.steady_slot().await.unwrap();
    assert_eq!(
        block.header.hash(),
        hash,
        "the composer's block is committed"
    );
    assert!(block.release.is_some());
    let (batch_id, ledger) = fixture.ledger().unwrap();
    assert_eq!(
        fixture.outcomes(),
        vec![CandidateOutcome::Staged { batch_id }]
    );
    assert_eq!(ledger, txs, "the ledger keeps the block's txs");
}

/// A rich block whose postBatch is not staged gives way to a minimal postBatch,
/// and the composer hears whether its txs are charged: not for a batch that
/// cannot be built, a prover that is unavailable, or a proof that would start
/// past the cutoff.
#[tokio::test(start_paused = true)]
async fn an_unstaged_rich_block_tells_the_composer_whether_to_charge() {
    type Expected = fn(BatchBudget) -> CandidateOutcome;
    let rows: [(Option<RichAnswer>, u64, Expected); 4] = [
        // The entry names another rollup, so the settlement batch is refused.
        (None, 2, |_| CandidateOutcome::NotPosted),
        (Some(unavailable), 1, |_| CandidateOutcome::ProverFailed {
            charge_attempt: false,
        }),
        (Some(invalid), 1, |budget| CandidateOutcome::Rejected {
            culprit: None,
            budget,
        }),
        (Some(rejects_anchor), 1, |budget| {
            CandidateOutcome::Rejected {
                culprit: None,
                budget,
            }
        }),
    ];
    for (answer, destination, expected) in rows {
        let fixture = Fixture::new(answer, 1);
        fixture.reply(Ok(SyncDrain {
            drained: 1,
            block: Some(fixture.rich(&[HELD], destination)),
        }));

        let block = fixture.steady_slot().await.unwrap();
        let emission = fixture.batcher.inner.emission;
        let budget = BatchBudget {
            max_user_txs: emission.max_user_txs,
            max_gas: emission.max_gas,
            attesters: 1,
            blob: Ok(None),
            call: fixture.call_budget().await,
        };
        let expected = expected(budget);
        assert_eq!(fixture.outcomes(), vec![expected.clone()]);
        assert!(block.release.is_some(), "{expected:?}: a minimal postBatch");
        assert!(fixture.ledger().unwrap().1.is_empty(), "{expected:?}");
    }
    // Past the proof-start cutoff no proof starts, which says nothing of the
    // txs: they are not charged.
    let fixture = Fixture::new(None, 1);
    fixture.reply(Ok(SyncDrain {
        drained: 1,
        block: Some(fixture.rich(&[HELD], 1)),
    }));
    tokio::time::advance(TIMING.proof_time() + Duration::from_millis(1)).await;
    fixture.steady_slot().await;
    assert_eq!(fixture.outcomes(), vec![CandidateOutcome::NotPosted]);
    assert_eq!(fixture.proofs(), 0);
}

#[tokio::test]
async fn a_rejection_naming_a_held_tx_prepares_the_recomposed_block() {
    let fixture = Fixture::new(Some(rejects_first_of_two_inbound), 1);
    let other = TxHash::repeat_byte(0x78);
    fixture.reply(Ok(SyncDrain {
        drained: 2,
        block: Some(fixture.rich(&[HELD, other], 1)),
    }));
    let recomposed = fixture.rich(&[other], 1);
    let recomposed_hash = recomposed.header.hash();
    let survivors = recomposed.txs.clone();
    *fixture.composer.recomposed.lock().unwrap() = Some(recomposed);

    let block = fixture.steady_slot().await.unwrap();
    let outcomes = fixture.outcomes();
    assert_eq!(outcomes.len(), 2, "{outcomes:?}");
    let CandidateOutcome::Rejected { culprit, budget } = &outcomes[0] else {
        panic!("first outcome {:?}", outcomes[0]);
    };
    assert_eq!(*culprit, Some(HELD));
    assert_eq!(budget.blob, Ok(None));
    let (batch_id, ledger) = fixture.ledger().unwrap();
    assert_eq!(outcomes[1], CandidateOutcome::Staged { batch_id });
    assert_eq!(fixture.proofs(), 2, "the rejected and the recomposed block");
    assert_eq!(block.header.hash(), recomposed_hash);
    assert_eq!(ledger, survivors, "the ledger keeps only the surviving tx");
}

#[test]
fn witness_worker_panic_is_a_build_error_even_if_the_attester_polls_first() {
    #[derive(Debug)]
    struct PanickingSource(std::sync::Barrier);
    impl eez_prover::ProvingWitnessSource for PanickingSource {
        fn block_witness(&self, _: u64) -> Result<BlockWitness, String> {
            self.0.wait();
            panic!("injected witness panic");
        }
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let source = Arc::new(PanickingSource(std::sync::Barrier::new(2)));
        let mut fixture = Fixture::new(None, 0);
        Arc::get_mut(&mut fixture.batcher.inner).unwrap().witness_source = Some(source.clone());
        let block = eez_prover::WitnessBlock {
            number: 1,
            hash: B256::repeat_byte(1),
            parent_hash: B256::ZERO,
        };
        let (writer, pending) = eez_prover::PendingWitness::channel(block);
        let prepare = fixture.batcher.window_witnesses(1, 1, None, Vec::new(), vec![writer], vec![block]);
        tokio::pin!(prepare);
        assert!(futures_util::poll!(prepare.as_mut()).is_pending());
        source.0.wait();
        // The sole blocking thread must finish unwinding before it can run this job.
        tokio::task::spawn_blocking(|| ()).await.unwrap();

        let attesting = async { pending.witness().await.map_err(PreparePostBatchError::Prover) };
        let error = tokio::try_join!(biased; attesting, prepare).unwrap_err();
        assert!(
            matches!(&error, PreparePostBatchError::Build(message) if message.contains("injected witness panic")),
            "{error}"
        );
    });
}

/// With nothing composed, the blob budget and the minimal post read the
/// committed range once between them; a parent that has left the canonical
/// chain is read afresh.
#[tokio::test]
async fn an_empty_slot_reads_its_committed_range_once() {
    let fixture = Fixture::posting(
        None,
        1,
        Some(crate::BlobPostingConfig {
            chain_spec: Arc::new(ChainSpecBuilder::mainnet().cancun_activated().build()),
            max_fee_per_blob_gas: 1_000_000_000,
        }),
    );
    let committed = SealedHeader::seal_slow(Header {
        number: 1,
        parent_hash: fixture.parent.hash(),
        ..fixture.parent.header().clone()
    });
    fixture.l2.add_block(
        committed.hash(),
        reth_ethereum_primitives::Block::new(committed.header().clone(), Default::default()),
    );
    fixture.reply(Ok(SyncDrain {
        drained: 0,
        block: None,
    }));
    let rollup = &fixture.batcher.inner.rollups[&1];
    let reads = || rollup.committed_da.reads.load(Ordering::SeqCst);

    let block = fixture
        .batcher
        .prepare_sync_slot(
            1,
            ParentContext {
                header: committed.clone(),
            },
            SLOT_TIMESTAMP,
            L1_PARENT,
            SyncSlotMode::Steady,
        )
        .await
        .unwrap();
    assert!(block.release.is_some(), "the minimal postBatch is staged");
    assert_eq!(reads(), 1, "the budget and the post read the block once");

    let cached = fixture
        .batcher
        .committed_da_blocks(rollup, &committed, 1)
        .unwrap();
    assert_eq!(cached.len(), 1);
    assert_eq!(
        cached[0].0,
        eez_prover::WitnessBlock {
            number: 1,
            hash: committed.hash(),
            parent_hash: fixture.parent.hash(),
        }
    );
    assert_eq!(reads(), 1, "a cache hit also supplies the witness ancestry");

    // Another block becomes canonical at the parent's height.
    let other = SealedHeader::seal_slow(Header {
        extra_data: Bytes::from_static(b"other"),
        ..committed.header().clone()
    });
    let mut headers = fixture.l2.headers.lock();
    headers.remove(&committed.hash());
    headers.insert(other.hash(), other.header().clone());
    drop(headers);
    fixture
        .batcher
        .committed_da_blocks(rollup, &committed, 1)
        .unwrap();
    assert_eq!(
        reads(),
        2,
        "a parent off the canonical chain is read afresh"
    );
}

#[tokio::test]
async fn a_minimal_post_over_the_l1_pools_tx_size_is_not_staged() {
    for (bytes, staged) in [(100_000, true), (128 * 1024, false)] {
        let fixture = Fixture::new(None, 1);
        let committed = SealedHeader::seal_slow(Header {
            number: 1,
            parent_hash: fixture.parent.hash(),
            ..fixture.parent.header().clone()
        });
        let tx = alloy_consensus::TxLegacy {
            input: vec![1; bytes].into(),
            ..Default::default()
        };
        let signature = alloy_primitives::Signature::test_signature();
        let body = reth_ethereum_primitives::BlockBody {
            transactions: vec![reth_ethereum_primitives::TransactionSigned::new_unhashed(
                tx.into(),
                signature,
            )],
            ..Default::default()
        };
        fixture.l2.add_block(
            committed.hash(),
            reth_ethereum_primitives::Block::new(committed.header().clone(), body),
        );
        fixture.reply(Ok(SyncDrain {
            drained: 0,
            block: None,
        }));
        let parent = ParentContext { header: committed };
        let block = fixture
            .batcher
            .prepare_sync_slot(1, parent, SLOT_TIMESTAMP, L1_PARENT, SyncSlotMode::Steady)
            .await
            .unwrap();
        assert_eq!(block.release.is_some(), staged, "{bytes} bytes");
    }
}

#[tokio::test]
async fn a_rich_post_over_the_l1_pools_tx_size_gives_way_to_a_minimal_one() {
    let fixture = Fixture::new(None, 1);
    let mut rich = fixture.rich(&[HELD], 1);
    let entry = &mut rich.compositions[0].0.source.batch.entries[0];
    entry.returnData = vec![1; 128 * 1024].into();
    fixture.reply(Ok(SyncDrain {
        drained: 1,
        block: Some(rich),
    }));

    let block = fixture.steady_slot().await.unwrap();
    assert_eq!(fixture.outcomes(), vec![CandidateOutcome::NotPosted]);
    assert!(block.release.is_some(), "the minimal postBatch is staged");
    assert!(fixture.ledger().unwrap().1.is_empty());
}

/// When a committed block cannot be read for the batch, no composer is asked,
/// and the slot still settles the chunk below that block.
#[tokio::test]
async fn an_unreadable_committed_block_leaves_the_chunk_below_it_settling() {
    const UNREADABLE: u64 = 6;
    let fixture = Fixture::new(None, 1);
    let mut parent = fixture.parent.clone();
    for number in 1..=8 {
        // No signer recovers from a zero signature.
        let tx = reth_ethereum_primitives::TransactionSigned::new_unhashed(
            alloy_consensus::TxLegacy::default().into(),
            alloy_primitives::Signature::new(U256::ZERO, U256::ZERO, false),
        );
        let transactions = if number == UNREADABLE {
            vec![tx]
        } else {
            vec![]
        };
        let header = Header {
            number,
            parent_hash: parent.hash(),
            transactions_root: alloy_consensus::proofs::calculate_transaction_root(&transactions),
            ..parent.header().clone()
        };
        let body = reth_ethereum_primitives::BlockBody {
            transactions,
            ..Default::default()
        };
        parent = SealedHeader::seal_slow(header.clone());
        fixture.l2.add_block(
            parent.hash(),
            reth_ethereum_primitives::Block::new(header, body),
        );
    }
    fixture.reply(Err("the budget is unsized".to_owned()));

    let block = fixture
        .batcher
        .prepare_sync_slot(
            1,
            ParentContext { header: parent },
            SLOT_TIMESTAMP,
            L1_PARENT,
            SyncSlotMode::Steady,
        )
        .await
        .expect("the slot has an empty block");
    assert!(block.release.is_none(), "the whole range is not staged");
    assert!(
        fixture.composer.reply.lock().unwrap().is_some(),
        "not asked"
    );
    let _ = fixture.optimistic.resolve_below_cursor(4);
    let chunk = fixture.optimistic.partial_to_dispose(4);
    assert!(chunk.is_some(), "blocks 1 to 4 are posted");
}

/// The composer chooses the Sync block's beneficiary and extra data: the blob
/// budget covers the stream of a Sync block that pays another address than its
/// parent and carries 32 bytes of extra data.
#[tokio::test]
async fn the_blob_budget_covers_a_sync_block_with_its_builders_choices() {
    let fixture = Fixture::posting(
        None,
        0,
        Some(crate::BlobPostingConfig {
            chain_spec: Arc::new(ChainSpecBuilder::mainnet().cancun_activated().build()),
            max_fee_per_blob_gas: 1_000_000_000,
        }),
    );
    let rollup = &fixture.batcher.inner.rollups[&1];
    // The committed block pays the sequencer's own fee recipient.
    let committed = SealedHeader::seal_slow(Header {
        number: 1,
        parent_hash: fixture.parent.hash(),
        beneficiary: rollup.config.fee_recipient,
        ..fixture.parent.header().clone()
    });
    fixture.l2.add_block(
        committed.hash(),
        reth_ethereum_primitives::Block::new(committed.header().clone(), Default::default()),
    );
    let slot = SlotTarget {
        parent_header: &committed,
        timestamp: SLOT_TIMESTAMP,
        fee_recipient: rollup.config.fee_recipient,
        bundle_target: BundleTarget::Exact {
            block: 42,
            timestamp: SLOT_TIMESTAMP,
        },
    };
    let budget = fixture
        .batcher
        .byte_budget(1, rollup, slot)
        .await
        .unwrap()
        .0
        .unwrap();

    let sync = SealedHeader::seal_slow(Header {
        number: 2,
        parent_hash: committed.hash(),
        beneficiary: Address::repeat_byte(0xc0),
        extra_data: Bytes::from(vec![0xee; eez_payload_codec::MAX_EXTRA_DATA]),
        ..committed.header().clone()
    });
    let committed_blocks = fixture
        .batcher
        .committed_da_blocks(rollup, &committed, 1)
        .unwrap()
        .into_iter()
        .map(|(_, block)| block)
        .collect();
    let (blocks, actions) = build_da_payload(1, committed_blocks, &sync, &[], &[], &[]).unwrap();
    let stream = blob_stream_len(1, &blocks, &actions).unwrap();
    assert!(budget.used >= stream, "{} < {stream}", budget.used);
}
