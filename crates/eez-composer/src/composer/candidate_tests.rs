//! What the composer does with its held txs for each candidate outcome, and
//! when a Sync ticket drains them at all.

use alloy_consensus::{SignableTransaction as _, TxLegacy};
use alloy_network::TxSignerSync as _;
use alloy_primitives::{TxKind, bytes};
use alloy_provider::{ProviderBuilder, mock::Asserter};
use alloy_signer_local::PrivateKeySigner;
use eez_protocol::ChainDialect;
use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};

use super::*;
use crate::composer::tests::{BLOCK_GAS_LIMIT, chain_spec, held};
use crate::composer::{BlobBytes, CrossChainExecCtx};
use crate::disposition::TxDisposition;
use crate::in_flight::InFlightBatches;
use crate::local::LocalComposeClients;
use crate::rollup::RollupConfig;

const BATCH: B256 = B256::repeat_byte(0xb1);
const A: Address = Address::repeat_byte(0x0a);
const B: Address = Address::repeat_byte(0x0b);
/// Where the L1 node records which proxies stand for which rollup's targets.
const REGISTRY: Address = Address::repeat_byte(0x40);

/// A block header the EVM can build on.
fn header(number: u64, timestamp: u64) -> SealedHeader<Header> {
    SealedHeader::seal_slow(Header {
        number,
        timestamp,
        gas_limit: BLOCK_GAS_LIMIT,
        base_fee_per_gas: Some(0),
        excess_blob_gas: Some(0),
        blob_gas_used: Some(0),
        ..Default::default()
    })
}

fn l1_ref(header: &SealedHeader<Header>) -> L1BlockRef {
    L1BlockRef {
        number: header.number,
        hash: header.hash(),
        timestamp: header.timestamp,
    }
}

struct Fixture {
    composer: LocalComposer<MockEthProvider>,
    pool: Arc<HeldPool>,
    l2: Arc<MockEthProvider>,
    /// The composer's L1 node.
    l1: MockEthProvider,
    /// The best block of `l1`, the L1 parent of every candidate.
    l1_parent: L1BlockRef,
}

impl Fixture {
    fn new() -> Self {
        let l2 = Arc::new(MockEthProvider::new());
        let evm_config = EezEvmConfig::new(Arc::new(chain_spec())).unwrap();
        let client = crate::LocalChainClient::new_entry(
            l2.as_ref().clone(),
            evm_config.clone(),
            eez_protocol::RollupId(1),
            eez_primitives::EEZL2_ADDRESS,
            ChainDialect::EvmL2Style,
        );
        let l1 = MockEthProvider::new();
        let best = header(7, 1_000);
        l1.add_header(best.hash(), best.header().clone());
        let l1_client = crate::LocalChainClient::new_entry(
            l1.clone(),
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
                    l2_provider: Arc::clone(&l2),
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
                        client.clone() as Arc<dyn eez_protocol::ChainClient + Send + Sync>,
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
                    // Answers nothing: the drain reads L1 nonces from `l1`.
                    l1_provider: ProviderBuilder::default().connect_mocked_client(Asserter::new()),
                    eez_registry: REGISTRY,
                }),
                local: LocalComposeClients {
                    l1_entry: l1_client,
                    l2_entry: client,
                },
            },
        );
        Self {
            composer,
            pool,
            l2,
            l1,
            l1_parent: l1_ref(&best),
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
                l1_parent: self.l1_parent,
                target: BundleTarget::NextBlock,
                survivors,
            },
        );
    }

    async fn outcome(&self, outcome: CandidateOutcome) -> Result<Option<RichSyncBlock>, String> {
        self.composer.candidate_outcome(1, outcome).await
    }

    /// A Sync ticket naming `l1_parent`, its target that block's child.
    async fn compose(
        &self,
        l1_parent: L1BlockRef,
        blob: Result<Option<BlobBytes>, String>,
    ) -> Result<SyncDrain, String> {
        self.composer
            .compose_sync(SyncTicket {
                rollup_id: 1,
                parent: header(1, 1_000),
                timestamp: 1_012,
                l1_parent,
                target: BundleTarget::Exact {
                    block: l1_parent.number + 1,
                    timestamp: 1_012,
                },
                budget: budget(blob),
                cursor: 0,
            })
            .await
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

    /// An L1 contract that calls a proxy for an L2 target, which EEZL2 then
    /// calls: a tx calling it composes.
    fn inbound_call(&self) -> Address {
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
        self.l1.add_account(
            REGISTRY,
            ExtendedAccount::new(0, U256::ZERO).extend_storage([(
                eez_protocol::proxy_mapping_key(
                    proxy,
                    ChainDialect::EvmL1Style.proxy_lookup_slot(),
                ),
                U256::from_be_bytes(registration),
            )]),
        );
        let mut call_proxy = bytes!("5f5f5f5f5f73").to_vec();
        call_proxy.extend_from_slice(proxy.as_ref());
        call_proxy.extend_from_slice(&bytes!("5af15000"));
        self.l1.add_account(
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
        self.l2.add_account(
            eez_primitives::EEZL2_ADDRESS,
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(eezl2_code),
        );
        self.l2.add_account(
            target,
            ExtendedAccount::new(0, U256::ZERO)
                .with_bytecode(bytes!("5f54600101805f555f5260205ff3")),
        );
        wrapper
    }

    /// A funded L1 sender whose next nonce is `nonce`.
    fn sender(&self, nonce: u64) -> PrivateKeySigner {
        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(8)).unwrap();
        self.l1.add_account(
            signer.address(),
            ExtendedAccount::new(nonce, U256::from(10u64.pow(18))),
        );
        signer
    }
}

/// `signer`'s call to `to` at `nonce`, held as an inbound tx.
fn inbound_tx(signer: &PrivateKeySigner, to: Address, nonce: u64) -> HeldTx {
    let mut call = TxLegacy {
        chain_id: Some(1),
        nonce,
        gas_price: 1,
        gas_limit: 1_000_000,
        to: TxKind::Call(to),
        ..Default::default()
    };
    let signature = signer.sign_transaction_sync(&mut call).unwrap();
    let raw_tx: Bytes = eez_primitives::EezTxEnvelope::from(call.into_signed(signature))
        .encoded_2718()
        .into();
    HeldTx {
        hash: alloy_primitives::keccak256(&raw_tx),
        raw_tx,
        attempts: 0,
        exclusions: 0,
        max_fee_per_gas: 1,
        priority_fee_per_gas: 1,
        sender: signer.address(),
        nonce,
        direction: Direction::Inbound,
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

fn at_attempts(mut tx: HeldTx, attempts: u32) -> HeldTx {
    tx.attempts = attempts;
    tx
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

/// A block the sequencer's reth refused charges each of its txs an attempt;
/// they re-queue in drain order.
#[tokio::test]
async fn a_refused_block_charges_each_of_its_txs() {
    let fixture = Fixture::new();
    let first = held(A, Direction::Inbound, 0, 1);
    let second = at_attempts(held(B, Direction::Outbound, 0, 2), 1);
    fixture.pending(&[&first, &second], &[]);

    let refused = fixture.outcome(CandidateOutcome::BlockRefused).await;
    assert!(matches!(refused, Ok(None)));
    assert_eq!(fixture.queued(), vec![(first.hash, 1), (second.hash, 2)]);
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
    let fixture = Fixture::new();
    let survivor = inbound_tx(&fixture.sender(0), fixture.inbound_call(), 0);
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

/// An inbound tx whose nonce the ticket's L1 parent has used is stale: it is
/// dropped alone, and the sender's next nonce is still composed.
#[tokio::test]
async fn an_inbound_nonce_spent_at_the_l1_parent_is_stale_not_poison() {
    let fixture = Fixture::new();
    let to = fixture.inbound_call();
    let signer = fixture.sender(1);
    let spent = inbound_tx(&signer, to, 0);
    let next = inbound_tx(&signer, to, 1);
    for tx in [&spent, &next] {
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    }

    let drain = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
    let rich = drain.block.expect("the next nonce is composed");
    assert_eq!(
        rich.txs.iter().map(|tx| tx.hash).collect::<Vec<_>>(),
        vec![next.hash]
    );
    assert_eq!((rich.evicted_stale, rich.evicted_poison), (1, 0));
}

/// The batcher is gone: its candidate and every batch in flight return to the
/// front of the pool uncharged, in drain order, ahead of what was queued; a
/// body kept after its release, whose nonce is spent, does not.
#[tokio::test]
async fn requeue_in_flight_returns_every_reserved_tx_uncharged_in_drain_order() {
    let fixture = Fixture::new();
    let first = at_attempts(held(A, Direction::Inbound, 0, 1), 1);
    let settled = held(B, Direction::Outbound, 0, 2);
    fixture.pending(&[&first, &settled], &[]);
    fixture
        .outcome(CandidateOutcome::Staged { batch_id: BATCH })
        .await
        .unwrap();
    // Settled: released, its body kept until finality in case of an L1 reorg.
    fixture.composer.dispose(
        1,
        vec![BatchDisposition {
            batch_id: BATCH,
            refuse_at: None,
            txs: vec![(settled.hash, TxDisposition::Release)],
            keep_released: true,
        }],
    );
    let second = held(A, Direction::Inbound, 1, 3);
    fixture.pending(&[&second], &[]);
    let next_batch = B256::repeat_byte(0xb2);
    fixture
        .outcome(CandidateOutcome::Staged {
            batch_id: next_batch,
        })
        .await
        .unwrap();
    let candidate = held(A, Direction::Inbound, 2, 4);
    let queued = held(A, Direction::Inbound, 3, 5);
    fixture.pending(&[&candidate], &[&queued]);

    let requeued = fixture.composer.requeue_in_flight(1);

    assert_eq!(
        requeued,
        InFlightRequeued {
            candidate_txs: 1,
            batches: 2,
            batch_txs: 2,
            spent: 1,
        }
    );
    assert_eq!(
        fixture.queued(),
        vec![
            (first.hash, 1),
            (second.hash, 0),
            (candidate.hash, 0),
            (queued.hash, 0),
        ],
        "in drain order, attempts as they were"
    );
    assert!(
        fixture.outcome(CandidateOutcome::NotPosted).await.is_err(),
        "no candidate awaits an outcome any more"
    );
    assert_eq!(
        fixture.composer.requeue_in_flight(1),
        InFlightRequeued::default(),
        "nothing is left in flight"
    );
}

/// A rich Sync block that never got its outcome: the next Sync ticket
/// returns its txs to the pool uncharged, though nothing else is held.
#[tokio::test]
async fn a_candidate_with_no_outcome_is_released_at_the_next_sync_ticket() {
    let fixture = Fixture::new();
    let tx = at_attempts(held(A, Direction::Inbound, 0, 1), MAX_BUNDLE_ATTEMPTS - 1);
    fixture.pending(&[&tx], &[]);

    // An unsized blob budget fails the composition after the drain, so the
    // error shows the released tx was drained again.
    let composed = fixture
        .compose(fixture.l1_parent, Err("no blob fork".to_owned()))
        .await;
    assert_eq!(composed.unwrap_err(), "no blob fork");
    assert_eq!(fixture.queued(), vec![(tx.hash, MAX_BUNDLE_ATTEMPTS - 1)]);
    assert!(
        fixture.outcome(CandidateOutcome::NotPosted).await.is_err(),
        "no candidate awaits an outcome any more"
    );
}

/// A ticket whose L1 parent is not this L1 node's best block drains nothing:
/// another block at its number, or a parent whose child this node holds.
#[tokio::test]
async fn a_ticket_on_another_l1_block_drains_nothing() {
    let fixture = Fixture::new();
    let tx = held(A, Direction::Inbound, 0, 1);
    fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    let parent = fixture.l1_parent;
    let other = L1BlockRef {
        hash: B256::repeat_byte(0x99),
        ..parent
    };
    let composed = fixture.compose(other, Ok(None)).await.unwrap();
    assert_eq!((composed.drained, composed.block.is_none()), (0, true));

    let child = header(parent.number + 1, parent.timestamp + 12);
    fixture.l1.add_header(child.hash(), child.header().clone());
    let composed = fixture.compose(parent, Ok(None)).await.unwrap();
    assert_eq!(composed.drained, 0);
    assert_eq!(fixture.queued(), vec![(tx.hash, 0)]);
}

/// A composer process settles a rejection naming a culprit without
/// recomposing: the culprit leaves with its nonce suffix, the rest goes back
/// to the pool uncharged for the next Sync slot, and no candidate is held.
#[tokio::test]
async fn a_culprit_settled_without_recomposing_leaves_the_rest_queued() {
    let fixture = Fixture::new();
    let survivor = inbound_tx(&fixture.sender(0), fixture.inbound_call(), 0);
    let culprit = held(A, Direction::Inbound, 0, 1);
    let suffix = held(A, Direction::Inbound, 1, 2);
    let queued_suffix = held(A, Direction::Inbound, 2, 4);
    fixture.pending(&[&culprit, &suffix, &survivor], &[&queued_suffix]);

    fixture.composer.settle_candidate(
        1,
        CandidateOutcome::Rejected {
            culprit: Some(culprit.hash),
            budget: budget(Ok(None)),
        },
    );
    assert_eq!(fixture.queued(), vec![(survivor.hash, 0)]);
    assert!(
        fixture.nonce_is_free(&culprit),
        "the whole suffix is evicted"
    );
    assert!(
        fixture.outcome(CandidateOutcome::NotPosted).await.is_err(),
        "no candidate is held"
    );
}
