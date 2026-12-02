//! What the composer does with its held txs for each candidate outcome.

use alloy_provider::{ProviderBuilder, mock::Asserter};
use eez_protocol::ChainDialect;
use reth_chainspec::ChainSpecBuilder;
use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};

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
/// Where the L1 side records which proxies stand for which rollup's targets.
const REGISTRY: Address = Address::repeat_byte(0x40);

/// A block header the EVM can build on.
fn header(number: u64, timestamp: u64) -> SealedHeader<Header> {
    SealedHeader::seal_slow(Header {
        number,
        timestamp,
        gas_limit: BUILDER_GAS_LIMIT,
        base_fee_per_gas: Some(0),
        excess_blob_gas: Some(0),
        blob_gas_used: Some(0),
        ..Default::default()
    })
}

struct Fixture {
    composer: LocalComposer<MockEthProvider>,
    pool: Arc<HeldPool>,
    /// The one mock chain both the L1 and the L2 side execute on.
    chain: Arc<MockEthProvider>,
}

impl Fixture {
    fn new() -> Self {
        let chain = Arc::new(MockEthProvider::new());
        // The L1 side composes against its best block.
        let best = header(7, 1_000);
        chain.add_header(best.hash(), best.header().clone());
        let evm_config = EezEvmConfig::new(Arc::new(
            ChainSpecBuilder::mainnet().cancun_activated().build(),
        ))
        .unwrap();
        let l2_client = crate::LocalChainClient::new_entry(
            chain.as_ref().clone(),
            evm_config.clone(),
            eez_protocol::RollupId(1),
            eez_primitives::EEZL2_ADDRESS,
            ChainDialect::EvmL2Style,
        );
        let l1_client = crate::LocalChainClient::new_entry(
            chain.as_ref().clone(),
            evm_config.clone(),
            eez_protocol::RollupId::MAINNET,
            REGISTRY,
            ChainDialect::EvmL1Style,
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
                    l2_provider: Arc::clone(&chain),
                    held_pool: Arc::clone(&pool),
                    in_flight: Arc::new(InFlightBatches::new()),
                },
            )]),
            evm_config,
            CrossChainWiring {
                entry_rollup_id: eez_protocol::RollupId::MAINNET,
                rollups: HashMap::from([(
                    eez_protocol::RollupId(1),
                    (
                        l2_client.clone() as Arc<dyn eez_protocol::ChainClient + Send + Sync>,
                        eez_protocol::TargetConfig {
                            proxy_lookup: eez_protocol::ProxyLookupConfig {
                                contract_address: eez_primitives::EEZL2_ADDRESS,
                                authorized_proxies_slot: ChainDialect::EvmL2Style
                                    .proxy_lookup_slot(),
                            },
                            dialect: ChainDialect::EvmL2Style,
                        },
                    ),
                )]),
                exec_ctx: Arc::new(CrossChainExecCtx {
                    eezl2_address: eez_primitives::EEZL2_ADDRESS,
                    l2_chain_id: 1,
                    // Answers nothing, so no inbound tx is found stale.
                    l1_provider: ProviderBuilder::default().connect_mocked_client(Asserter::new()),
                    eez_registry: REGISTRY,
                }),
                local: LocalComposeClients {
                    l1_entry: l1_client,
                    l2_entry: l2_client,
                },
            },
        );
        Self {
            composer,
            pool,
            chain,
        }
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
                parent: header(1, 1_000),
                timestamp: 1_012,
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

/// A recomposition that succeeds is the candidate the next outcome answers:
/// staged, exactly its survivors go in flight.
#[tokio::test]
async fn a_recomposed_candidate_is_staged_with_only_its_survivors() {
    use alloy_consensus::{SignableTransaction as _, TxLegacy};
    use alloy_network::TxSignerSync as _;
    use alloy_primitives::{TxKind, bytes};

    let fixture = Fixture::new();
    let chain = &fixture.chain;
    // An L1 contract calls a proxy for an L2 target, which EEZL2 then calls.
    let (proxy, wrapper, target) = (
        Address::repeat_byte(0x41),
        Address::repeat_byte(0x51),
        Address::repeat_byte(0x24),
    );
    // The proxy's registration: rollup 1, its target, authorized.
    let mut registration = [0u8; 32];
    registration[3..11].copy_from_slice(&1u64.to_be_bytes());
    registration[11..31].copy_from_slice(target.as_ref());
    registration[31] = 1;
    chain.add_account(
        REGISTRY,
        ExtendedAccount::new(0, U256::ZERO).extend_storage([(
            eez_protocol::proxy_mapping_key(proxy, ChainDialect::EvmL1Style.proxy_lookup_slot()),
            U256::from_be_bytes(registration),
        )]),
    );
    let mut call_proxy = bytes!("5f5f5f5f5f73").to_vec();
    call_proxy.extend_from_slice(proxy.as_ref());
    call_proxy.extend_from_slice(&bytes!("5af15000"));
    chain.add_account(
        wrapper,
        ExtendedAccount::new(0, U256::ZERO).with_bytecode(call_proxy.into()),
    );
    let genesis: serde_json::Value =
        serde_json::from_str(include_str!("../../../../genesis.json")).unwrap();
    let eezl2_code = genesis["alloc"][eez_primitives::EEZL2_ADDRESS.to_string()]["code"]
        .as_str()
        .unwrap()
        .parse::<Bytes>()
        .unwrap();
    chain.add_account(
        eez_primitives::EEZL2_ADDRESS,
        ExtendedAccount::new(0, U256::ZERO).with_bytecode(eezl2_code),
    );
    chain.add_account(
        target,
        ExtendedAccount::new(0, U256::ZERO).with_bytecode(bytes!("5f54600101805f555f5260205ff3")),
    );
    let signer =
        alloy_signer_local::PrivateKeySigner::from_bytes(&B256::with_last_byte(8)).unwrap();
    chain.add_account(
        signer.address(),
        ExtendedAccount::new(0, U256::from(10u64.pow(18))),
    );
    let mut call = TxLegacy {
        chain_id: Some(1),
        gas_price: 1,
        gas_limit: 1_000_000,
        to: TxKind::Call(wrapper),
        ..Default::default()
    };
    let signature = signer.sign_transaction_sync(&mut call).unwrap();
    let raw_tx: Bytes = eez_primitives::EezTxEnvelope::from(call.into_signed(signature))
        .encoded_2718()
        .into();
    let survivor = HeldTx {
        hash: alloy_primitives::keccak256(&raw_tx),
        raw_tx,
        attempts: 0,
        max_fee_per_gas: 1,
        priority_fee_per_gas: 1,
        sender: signer.address(),
        nonce: 0,
        direction: Direction::Inbound,
    };
    let culprit = held(A, Direction::Inbound, 0, 1);
    let suffix = held(A, Direction::Inbound, 1, 2);
    let queued_suffix = held(A, Direction::Inbound, 2, 4);
    // Not a valid tx: retried, but it does not survive the recomposition.
    let dropped = held(B, Direction::Inbound, 0, 3);
    fixture.pending(&[&culprit, &suffix, &dropped, &survivor], &[&queued_suffix]);

    let recomposed = fixture
        .outcome(CandidateOutcome::Rejected {
            culprit: Some(culprit.hash),
            budget: budget(Ok(None)),
        })
        .await;
    assert!(matches!(recomposed, Ok(Some(_))), "the rest recomposes");
    assert!(matches!(
        fixture
            .outcome(CandidateOutcome::Staged { batch_id: BATCH })
            .await,
        Ok(None)
    ));
    // Re-queueing every tx of the first candidate returns only what is in flight.
    let requeue = [&culprit, &suffix, &dropped, &survivor]
        .map(|tx| (tx.hash, TxDisposition::Requeue))
        .to_vec();
    fixture.composer.dispose(
        1,
        vec![BatchDisposition {
            batch_id: BATCH,
            refuse_at: None,
            txs: requeue,
            keep_released: false,
        }],
    );
    assert_eq!(fixture.queued(), vec![(survivor.hash, 0)]);
}

/// An interrupted proof can leave a local candidate while another leader
/// settles its txs. Restoring a checkpoint must not let the next hold requeue it.
#[tokio::test]
async fn checkpoint_restore_discards_an_unfinished_candidate() {
    let fixture = Fixture::new();
    let recovery = crate::recovery::RecoveryState::new(std::collections::BTreeMap::from([(
        1,
        (
            fixture.pool.clone(),
            Arc::new(crate::OptimisticallyIncluded::new()),
            fixture.composer.rollups[&1].in_flight.clone(),
        ),
    )]));
    let restored = recovery.checkpoint().unwrap();
    let stale = held(A, Direction::Inbound, 0, 1);
    fixture.pending(&[&stale], &[]);
    assert!(fixture.composer.candidates.lock().unwrap().contains_key(&1));
    fixture.composer.discard_candidates();
    recovery.restore(&restored).unwrap();
    let next = held(B, Direction::Outbound, 0, 2);
    fixture.pending(&[&next], &[]);
    assert!(
        fixture.queued().is_empty(),
        "stale candidate must not be requeued"
    );
    fixture.outcome(CandidateOutcome::NotPosted).await.unwrap();
    assert_eq!(fixture.queued(), vec![(next.hash, 0)]);
    assert!(!fixture.pool.holds(&stale.hash));
}
