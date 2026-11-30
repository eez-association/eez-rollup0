//! What the composer does with its held txs for each candidate outcome.

use alloy_provider::{ProviderBuilder, mock::Asserter};
use reth_chainspec::ChainSpecBuilder;
use reth_provider::test_utils::MockEthProvider;

use super::*;
use crate::composer::tests::held;
use crate::composer::{BlobBytes, CrossChainExecCtx};
use crate::disposition::TxDisposition;
use crate::in_flight::InFlightBatches;
use crate::local::LocalComposeClients;
use crate::rollup::RollupConfig;

const BATCH: B256 = B256::repeat_byte(0xb1);
const A: Address = Address::repeat_byte(0x0a);
const B: Address = Address::repeat_byte(0x0b);

struct Fixture {
    composer: LocalComposer<MockEthProvider>,
    pool: Arc<HeldPool>,
}

impl Fixture {
    fn new() -> Self {
        let l2 = Arc::new(MockEthProvider::new());
        let evm_config = EezEvmConfig::new(Arc::new(
            ChainSpecBuilder::mainnet().cancun_activated().build(),
        ))
        .unwrap();
        let client = crate::LocalChainClient::new_entry(
            l2.as_ref().clone(),
            evm_config.clone(),
            eez_protocol::RollupId(1),
            Address::ZERO,
            eez_protocol::ChainDialect::EvmL2Style,
        );
        let pool = Arc::new(HeldPool::new());
        let composer = LocalComposer::new(
            HashMap::from([(
                1,
                RollupPool {
                    config: RollupConfig {
                        rollup_id: 1,
                        expect_external_batches: false,
                        fee_recipient: Address::ZERO,
                    },
                    l2_provider: l2,
                    held_pool: Arc::clone(&pool),
                    in_flight: Arc::new(InFlightBatches::new()),
                },
            )]),
            evm_config,
            CrossChainWiring {
                entry_rollup_id: eez_protocol::RollupId(1),
                rollups: HashMap::new(),
                exec_ctx: Arc::new(CrossChainExecCtx {
                    eezl2_address: Address::ZERO,
                    l2_chain_id: 1,
                    l1_provider: ProviderBuilder::default().connect_mocked_client(Asserter::new()),
                    eez_registry: Address::ZERO,
                }),
                local: LocalComposeClients {
                    l1_entry: client.clone(),
                    l2_entry: client,
                },
            },
        );
        Self { composer, pool }
    }

    /// Admit `txs` and the `queued` behind them, then drain `txs` into a rich
    /// Sync block awaiting its outcome.
    fn pending(&self, txs: &[&HeldTx], queued: &[&HeldTx]) {
        for tx in txs.iter().chain(queued) {
            self.pool.push_contiguous((*tx).clone(), 0).unwrap();
        }
        let survivors = self.pool.pop_n(txs.len());
        self.composer.hold(
            1,
            Candidate {
                parent: SealedHeader::seal_slow(Header::default()),
                timestamp: 1,
                target: BundleTarget::NextBlock,
                survivors,
            },
        );
    }

    async fn outcome(&self, outcome: CandidateOutcome) -> Result<Option<RichSyncBlock>, String> {
        self.composer.candidate_outcome(1, outcome).await
    }

    /// Hash and attempts of every queued tx, front first; leaves the pool empty.
    fn queued(&self) -> Vec<(TxHash, u32)> {
        let queued = self.pool.pop_all();
        self.pool.release_in_flight_batch(&queued);
        queued.iter().map(|tx| (tx.hash, tx.attempts)).collect()
    }

    /// Whether a new tx may take `tx`'s nonce: its reservation is gone.
    fn nonce_is_free(&self, tx: &HeldTx) -> bool {
        let mut replacement = tx.clone();
        replacement.hash = TxHash::repeat_byte(0xee);
        let free = self.pool.push_contiguous(replacement, tx.nonce).is_ok();
        self.queued();
        free
    }
}

fn budget(blob: Result<Option<BlobBytes>, String>) -> BatchBudget {
    BatchBudget {
        max_user_txs: 50,
        max_gas: 16_777_216,
        attesters: 1,
        blob,
    }
}

#[tokio::test]
async fn a_staged_candidate_keeps_its_bodies_for_recovery() {
    let fixture = Fixture::new();
    let tx = held(A, Direction::Inbound, 0, 1);
    fixture.pending(&[&tx], &[]);

    let staged = fixture
        .outcome(CandidateOutcome::Staged { batch_id: BATCH })
        .await;
    assert!(matches!(staged, Ok(None)));
    assert!(fixture.queued().is_empty(), "in flight, not queued");
    assert!(!fixture.nonce_is_free(&tx), "its nonce stays reserved");

    // Recovery can return it, so its body was kept under the batch.
    fixture.composer.dispose(
        1,
        vec![BatchDisposition {
            batch_id: BATCH,
            refuse_at: None,
            txs: vec![(tx.hash, TxDisposition::Requeue)],
            keep_released: false,
        }],
    );
    assert_eq!(fixture.queued(), vec![(tx.hash, 0)]);
}

/// A candidate that posts nothing returns to the front of the pool, each tx
/// charged an attempt only when its outcome says so.
#[tokio::test]
async fn an_unposted_candidate_requeues_charged_as_its_outcome_says() {
    let rows = [
        (CandidateOutcome::NotPosted, 0),
        (
            CandidateOutcome::ProverFailed {
                charge_attempt: false,
            },
            0,
        ),
        (
            CandidateOutcome::ProverFailed {
                charge_attempt: true,
            },
            1,
        ),
        (
            CandidateOutcome::Rejected {
                culprit: None,
                budget: budget(Ok(None)),
            },
            1,
        ),
    ];
    for (outcome, attempts) in rows {
        let fixture = Fixture::new();
        let first = held(A, Direction::Inbound, 0, 1);
        let second = held(B, Direction::Outbound, 0, 2);
        fixture.pending(&[&first, &second], &[]);

        let answer = fixture.outcome(outcome.clone()).await;
        assert!(matches!(answer, Ok(None)), "{outcome:?}");
        assert_eq!(
            fixture.queued(),
            vec![(first.hash, attempts), (second.hash, attempts)],
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn a_culprit_leaves_with_its_nonce_suffix_and_the_rest_recomposes() {
    let fixture = Fixture::new();
    let culprit = held(A, Direction::Inbound, 0, 1);
    let suffix = held(A, Direction::Inbound, 1, 2);
    let other = held(B, Direction::Inbound, 0, 3);
    let queued_suffix = held(A, Direction::Inbound, 2, 4);
    fixture.pending(&[&culprit, &suffix, &other], &[&queued_suffix]);

    // An unsized blob budget fails the recomposition before it classifies the
    // rest, which therefore re-queues untouched.
    let rejected = fixture
        .outcome(CandidateOutcome::Rejected {
            culprit: Some(culprit.hash),
            budget: budget(Err("no blob fork".to_owned())),
        })
        .await;
    assert_eq!(rejected.unwrap_err(), "no blob fork");
    assert_eq!(fixture.queued(), vec![(other.hash, 0)]);
    assert!(
        fixture.nonce_is_free(&culprit),
        "the whole suffix is evicted"
    );
}
