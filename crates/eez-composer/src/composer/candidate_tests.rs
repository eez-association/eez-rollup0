//! What the composer does with its held txs for each candidate outcome, and
//! which of them a Sync ticket drains.

use alloy_consensus::{SignableTransaction as _, TxLegacy};
use alloy_network::TxSignerSync as _;
use alloy_primitives::{TxKind, bytes};
use alloy_provider::{ProviderBuilder, mock::Asserter};
use alloy_signer_local::PrivateKeySigner;
use eez_protocol::ChainDialect;
use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};
use reth_storage_api::BlockHashReader as _;

use super::*;
use crate::composer::tests::{BLOCK_GAS_LIMIT, chain_spec, held};
use crate::composer::{BlobBytes, CrossChainExecCtx};
use crate::local::LocalComposeClients;
use crate::rollup::RollupConfig;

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
    /// The L2 parent of every ticket, canonical on `l2`.
    parent: SealedHeader<Header>,
}

/// The rich Sync block [`Fixture::pending`] records its txs as built into,
/// on no chain.
const PENDING: BlockNumHash = BlockNumHash::new(2, B256::repeat_byte(0xc0));

impl Fixture {
    fn new() -> Self {
        let l2 = Arc::new(MockEthProvider::new());
        let parent = header(1, 1_000);
        l2.add_header(parent.hash(), parent.header().clone());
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
        let canonical = Arc::clone(&l2);
        pool.read_canonical_chain(Box::new(move |number| {
            canonical.block_hash(number).map_err(|_| ())
        }));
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
            parent,
        }
    }

    /// Admit `txs` and the `queued` behind them, with `txs` built into
    /// [`PENDING`], the rich Sync block awaiting its outcome.
    fn pending(&self, txs: &[&HeldTx], queued: &[&HeldTx]) {
        for tx in txs.iter().chain(queued) {
            self.pool.push_contiguous((*tx).clone(), 0).unwrap();
        }
        let built: Vec<TxHash> = txs.iter().map(|tx| tx.hash).collect();
        self.pool.record_block(&built, PENDING);
        self.composer.candidates.lock().unwrap().insert(
            1,
            Candidate {
                parent: self.parent.clone(),
                timestamp: 1_012,
                l1_parent: self.l1_parent,
                target: BundleTarget::NextBlock,
                block: PENDING,
            },
        );
    }

    async fn outcome(&self, outcome: CandidateOutcome) -> Result<Option<RichSyncBlock>, String> {
        self.composer.candidate_outcome(1, outcome).await
    }

    /// A Sync ticket on `parent` naming `l1_parent`, its target that block's
    /// child.
    async fn compose_on(
        &self,
        parent: &SealedHeader<Header>,
        l1_parent: L1BlockRef,
        blob: Result<Option<BlobBytes>, String>,
    ) -> Result<SyncDrain, String> {
        self.composer
            .compose_sync(SyncTicket {
                rollup_id: 1,
                parent: parent.clone(),
                timestamp: parent.timestamp + 12,
                l1_parent,
                target: BundleTarget::Exact {
                    block: l1_parent.number + 1,
                    timestamp: parent.timestamp + 12,
                },
                budget: budget(blob),
                cursor: 0,
            })
            .await
    }

    /// A Sync ticket on [`Self::parent`] naming `l1_parent`.
    async fn compose(
        &self,
        l1_parent: L1BlockRef,
        blob: Result<Option<BlobBytes>, String>,
    ) -> Result<SyncDrain, String> {
        let parent = self.parent.clone();
        self.compose_on(&parent, l1_parent, blob).await
    }

    /// Hash and attempts of every held tx, in order.
    fn held(&self) -> Vec<(TxHash, u32)> {
        self.pool
            .txs()
            .iter()
            .map(|tx| (tx.hash, tx.attempts))
            .collect()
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

/// Each outcome carries out on the txs built into its block: a refused
/// block, a charging prover failure and a rejection without a culprit charge
/// each an attempt; the others charge nothing. The txs stay held in order.
#[tokio::test]
async fn each_outcome_charges_the_blocks_txs_as_it_says() {
    let rows = [
        (
            CandidateOutcome::Staged {
                batch_id: B256::ZERO,
            },
            0,
        ),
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
        (CandidateOutcome::BlockRefused, 1),
    ];
    for (outcome, attempts) in rows {
        let fixture = Fixture::new();
        let first = held(A, Direction::Inbound, 0, 1);
        let second = at_attempts(held(B, Direction::Outbound, 0, 2), 1);
        let queued = held(A, Direction::Inbound, 1, 3);
        fixture.pending(&[&first, &second], &[&queued]);

        let answer = fixture.outcome(outcome.clone()).await;
        assert!(matches!(answer, Ok(None)), "{outcome:?}");
        assert_eq!(
            fixture.held(),
            vec![
                (first.hash, attempts),
                (second.hash, 1 + attempts),
                (queued.hash, 0)
            ],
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
    // rest, which therefore stays held, uncharged.
    let rejected = fixture
        .outcome(CandidateOutcome::Rejected {
            culprit: Some(culprit.hash),
            budget: budget(Err("no blob fork".to_owned())),
        })
        .await;
    assert_eq!(rejected.unwrap_err(), "no blob fork");
    assert_eq!(
        fixture.held(),
        vec![(other.hash, 0)],
        "the whole suffix is evicted"
    );
}

/// A recomposition that succeeds records its block on its survivors, and is
/// the candidate the next outcome answers.
#[tokio::test]
async fn a_recomposition_records_its_block_on_its_survivors() {
    let fixture = Fixture::new();
    let survivor = inbound_tx(&fixture.sender(0), fixture.inbound_call(), 0);
    let culprit = held(A, Direction::Inbound, 0, 1);
    let suffix = held(A, Direction::Inbound, 1, 2);
    let queued_suffix = held(A, Direction::Inbound, 2, 4);
    // Not a valid tx: retried, but evicted by the recomposition.
    let dropped = held(B, Direction::Inbound, 0, 3);
    fixture.pending(&[&culprit, &suffix, &dropped, &survivor], &[&queued_suffix]);

    let recomposed = fixture
        .outcome(CandidateOutcome::Rejected {
            culprit: Some(culprit.hash),
            budget: budget(Ok(None)),
        })
        .await
        .unwrap()
        .expect("the rest recomposes");
    let block = recomposed.header.num_hash();
    assert_eq!(fixture.held(), vec![(survivor.hash, 0)]);
    assert_eq!(fixture.pool.built_into(block)[0].hash, survivor.hash);
    assert!(fixture.pool.built_into(PENDING).is_empty());
    fixture
        .outcome(CandidateOutcome::BlockRefused)
        .await
        .unwrap();
    assert_eq!(fixture.held(), vec![(survivor.hash, 1)]);
}

/// An inbound tx whose nonce the ticket's L1 parent has used waits, held:
/// it is not composed, and the sender's next nonce is.
#[tokio::test]
async fn an_inbound_nonce_spent_at_the_l1_parent_waits() {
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
    assert_eq!(rich.evicted_poison, 0);
    assert_eq!(fixture.held(), vec![(spent.hash, 0), (next.hash, 0)]);
}

/// A tx built into a block that stands on the ticket's chain is not drained;
/// once that block is off the chain of a later ticket, the tx is usable
/// again and composed once more.
#[tokio::test]
async fn a_tx_whose_block_left_the_chain_is_usable_again() {
    let fixture = Fixture::new();
    let tx = inbound_tx(&fixture.sender(0), fixture.inbound_call(), 0);
    fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    let first = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
    let built = first.block.expect("the tx is composed").header;
    fixture.l2.add_header(built.hash(), built.header().clone());

    let on_it = fixture
        .compose_on(&built, fixture.l1_parent, Ok(None))
        .await
        .unwrap();
    assert_eq!(
        (on_it.drained, on_it.block.is_none()),
        (0, true),
        "its block stands"
    );

    // A ticket below the block, as after the sequencer dropped it.
    let again = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
    assert_eq!(again.drained, 1);
    let rich = again.block.expect("the tx is composed again");
    assert_eq!(rich.txs[0].hash, tx.hash);
    assert_eq!(fixture.held(), vec![(tx.hash, 0)], "nothing left the store");
}

/// A tx that only reads L2 is composed again while the block it was built into
/// stands, since its nonce shows that it did not land.
#[tokio::test]
async fn a_read_only_tx_that_did_not_land_is_usable_though_its_block_stands() {
    let fixture = Fixture::new();
    let wrapper = fixture.inbound_call();
    // The wrapper reads the proxy, and the target only loads its storage.
    let mut read_proxy = bytes!("5f5f5f5f73").to_vec();
    read_proxy.extend_from_slice(Address::repeat_byte(0x41).as_ref());
    read_proxy.extend_from_slice(&bytes!("5afa5000"));
    fixture.l1.add_account(
        wrapper,
        ExtendedAccount::new(0, U256::ZERO).with_bytecode(read_proxy.into()),
    );
    fixture.l2.add_account(
        Address::repeat_byte(0x24),
        ExtendedAccount::new(0, U256::ZERO).with_bytecode(bytes!("5f545f5260205ff3")),
    );
    let tx = inbound_tx(&fixture.sender(0), wrapper, 0);
    fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    let first = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
    let rich = first.block.expect("the read is composed");
    let batch = &rich.compositions[0].0.source.batch;
    assert_eq!((batch.entries.len(), batch.staticEntries.len()), (0, 1));
    let built = rich.header;
    fixture.l2.add_header(built.hash(), built.header().clone());

    let again = fixture
        .compose_on(&built, fixture.l1_parent, Ok(None))
        .await
        .unwrap();
    let rich = again.block.expect("the read is composed again");
    assert_eq!(rich.txs[0].hash, tx.hash);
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
    assert_eq!(fixture.held(), vec![(tx.hash, 0)]);
}

/// A composer process carries out a rejection naming a culprit without
/// recomposing: the culprit leaves with its nonce suffix, and the rest stay
/// held, uncharged, for the next Sync slot.
#[tokio::test]
async fn a_culprit_applied_without_recomposing_leaves_the_rest_held() {
    let fixture = Fixture::new();
    let survivor = held(B, Direction::Inbound, 0, 3);
    let culprit = held(A, Direction::Inbound, 0, 1);
    let suffix = held(A, Direction::Inbound, 1, 2);
    let queued_suffix = held(A, Direction::Inbound, 2, 4);
    fixture.pending(&[&culprit, &suffix, &survivor], &[&queued_suffix]);

    fixture.composer.apply_outcome(
        1,
        PENDING,
        CandidateOutcome::Rejected {
            culprit: Some(culprit.hash),
            budget: budget(Ok(None)),
        },
    );
    assert_eq!(fixture.held(), vec![(survivor.hash, 0)]);
}
