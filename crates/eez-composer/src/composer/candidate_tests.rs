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
use crate::composer::budget::MAX_POSTBATCH_CALL_BYTES;
use crate::composer::tests::{BLOCK_GAS_LIMIT, chain_spec, held};
use crate::composer::{BlobBytes, CallBytes, CrossChainExecCtx};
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
        let target =
            |rollup_id, client: &Arc<crate::LocalChainClient>, manager, dialect: ChainDialect| {
                let config = eez_protocol::TargetConfig {
                    proxy_lookup: eez_protocol::ProxyLookupConfig {
                        contract_address: manager,
                        authorized_proxies_slot: dialect.proxy_lookup_slot(),
                    },
                    dialect,
                };
                let client = Arc::clone(client) as Arc<dyn eez_protocol::ChainClient + Send + Sync>;
                (rollup_id, (client, config))
            };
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
                rollups: HashMap::from([
                    target(
                        eez_protocol::RollupId::MAINNET,
                        &l1_client,
                        REGISTRY,
                        ChainDialect::EvmL1Style,
                    ),
                    target(
                        eez_protocol::RollupId(1),
                        &client,
                        eez_primitives::EEZL2_ADDRESS,
                        ChainDialect::EvmL2Style,
                    ),
                ]),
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
            ExtendedAccount::new(0, U256::ZERO)
                .extend_storage([(
                    eez_protocol::proxy_mapping_key(
                        proxy,
                        ChainDialect::EvmL1Style.proxy_lookup_slot(),
                    ),
                    U256::from_be_bytes(registration),
                )])
                // Three words of 1 to any call: an outbound sender's proxy is
                // the precompile at address 1, authorized.
                .with_bytecode(bytes!("60015f526001602052600160405260605ff3")),
        );
        let mut call_proxy = bytes!("5f5f5f5f5f73").to_vec();
        call_proxy.extend_from_slice(proxy.as_ref());
        call_proxy.extend_from_slice(&bytes!("5af15000"));
        self.l1.add_account(
            wrapper,
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(call_proxy.into()),
        );
        self.l2.add_account(
            eez_primitives::EEZL2_ADDRESS,
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(eezl2_code()),
        );
        self.l2.add_account(
            target,
            ExtendedAccount::new(0, U256::ZERO)
                .with_bytecode(bytes!("5f54600101805f555f5260205ff3")),
        );
        wrapper
    }

    /// As [`Self::inbound_call`], whose accounts it needs, with `bytes` of
    /// calldata for the L2 target.
    fn large_inbound_call(&self, bytes: u16) -> Address {
        let wrapper = Address::repeat_byte(0x52);
        self.l1.add_account(
            wrapper,
            ExtendedAccount::new(0, U256::ZERO)
                .with_bytecode(call_with_data(Address::repeat_byte(0x41), bytes)),
        );
        wrapper
    }

    /// An L2 contract that calls a proxy for an L1 target with `bytes` of
    /// calldata. It needs the accounts of [`Self::inbound_call`].
    fn large_outbound_call(&self, bytes: u16) -> Address {
        let (proxy, wrapper) = (Address::repeat_byte(0x42), Address::repeat_byte(0x53));
        // The proxy's registration: rollup 0, its target, authorized.
        let mut registration = [0u8; 32];
        registration[11..31].copy_from_slice(&[0x25; 20]);
        registration[31] = 1;
        self.l2.add_account(
            eez_primitives::EEZL2_ADDRESS,
            ExtendedAccount::new(0, U256::ZERO)
                .with_bytecode(eezl2_code())
                .extend_storage([(
                    eez_protocol::proxy_mapping_key(
                        proxy,
                        ChainDialect::EvmL2Style.proxy_lookup_slot(),
                    ),
                    U256::from_be_bytes(registration),
                )]),
        );
        self.l2.add_account(
            wrapper,
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(call_with_data(proxy, bytes)),
        );
        wrapper
    }

    /// Composes a Sync ticket of at most `max_user_txs` held txs whose
    /// postBatch call has `left` bytes free; the hashes of the block's txs.
    async fn compose_with_call_bytes(&self, left: usize, max_user_txs: usize) -> Vec<TxHash> {
        let drain = self
            .composer
            .compose_sync(SyncTicket {
                rollup_id: 1,
                parent: self.parent.clone(),
                timestamp: self.parent.timestamp + 12,
                l1_parent: self.l1_parent,
                target: BundleTarget::Exact {
                    block: self.l1_parent.number + 1,
                    timestamp: self.parent.timestamp + 12,
                },
                budget: BatchBudget {
                    max_user_txs,
                    call: CallBytes {
                        used: MAX_POSTBATCH_CALL_BYTES - left,
                        floor: 0,
                    },
                    ..budget(Ok(None))
                },
                cursor: 0,
            })
            .await
            .unwrap();
        drain
            .block
            .map_or_else(Vec::new, |rich| rich.txs.iter().map(|tx| tx.hash).collect())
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

    /// The sender with secret key `key`, funded on both chains.
    fn funded(&self, key: u8) -> PrivateKeySigner {
        let signer = PrivateKeySigner::from_bytes(&B256::with_last_byte(key)).unwrap();
        for provider in [&self.l1, self.l2.as_ref()] {
            provider.add_account(
                signer.address(),
                ExtendedAccount::new(0, U256::from(10u64.pow(18))),
            );
        }
        signer
    }
}

/// The genesis code of EEZL2.
fn eezl2_code() -> Bytes {
    let genesis: serde_json::Value =
        serde_json::from_str(include_str!("../../../../genesis.json")).unwrap();
    genesis["alloc"][eez_primitives::EEZL2_ADDRESS.to_string()]["code"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

/// Code that calls `to` with `bytes` of calldata.
fn call_with_data(to: Address, bytes: u16) -> Bytes {
    let mut code = bytes!("5f5f61").to_vec();
    code.extend_from_slice(&bytes.to_be_bytes());
    code.extend_from_slice(&bytes!("5f5f73"));
    code.extend_from_slice(to.as_ref());
    code.extend_from_slice(&bytes!("5af15000"));
    code.into()
}

/// `signer`'s call to `to` at `nonce`, held as an inbound tx.
fn inbound_tx(signer: &PrivateKeySigner, to: Address, nonce: u64) -> HeldTx {
    inbound_tx_with_gas(signer, to, nonce, 1_000_000)
}

fn inbound_tx_with_gas(signer: &PrivateKeySigner, to: Address, nonce: u64, gas: u64) -> HeldTx {
    held_call(signer, to, nonce, gas, Bytes::new(), Direction::Inbound)
}

/// `signer`'s call to `to`, held as a tx in `direction`.
fn held_call(
    signer: &PrivateKeySigner,
    to: Address,
    nonce: u64,
    gas_limit: u64,
    input: Bytes,
    direction: Direction,
) -> HeldTx {
    let mut call = TxLegacy {
        chain_id: Some(1),
        nonce,
        gas_price: 1,
        gas_limit,
        to: TxKind::Call(to),
        input,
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
        direction,
    }
}

fn budget(blob: Result<Option<BlobBytes>, String>) -> BatchBudget {
    BatchBudget {
        max_user_txs: 50,
        max_gas: 16_777_216,
        attesters: 1,
        blob,
        call: Default::default(),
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

/// An L1 contract that reads the proxy with `args` bytes of calldata.
fn read_wrapper(fixture: &Fixture, at: u8, args: u8) -> Address {
    let mut code = vec![0x5f, 0x5f, 0x60, args, 0x5f, 0x73];
    code.extend_from_slice(Address::repeat_byte(0x41).as_ref());
    code.extend_from_slice(&bytes!("5afa5000"));
    let wrapper = Address::repeat_byte(at);
    fixture.l1.add_account(
        wrapper,
        ExtendedAccount::new(0, U256::ZERO).with_bytecode(code.into()),
    );
    wrapper
}

/// Txs over their share of the read budget are evicted. Once they used the
/// slot's up, a reading tx waits with its sender's later nonces, and the other
/// txs still compose.
#[tokio::test]
async fn used_up_reads_hold_back_only_reading_txs() {
    let fixture = Fixture::new();
    let deliver = fixture.inbound_call();
    // One byte of calldata: load storage. More: burn all gas. None: increment.
    fixture.l2.add_account(
        Address::repeat_byte(0x24),
        ExtendedAccount::new(0, U256::ZERO).with_bytecode(bytes!(
            "36600114601957366022575f54600101805f555f5260205ff35b5f545f5260205ff35bfe"
        )),
    );
    let (read, burn) = (
        read_wrapper(&fixture, 0x52, 1),
        read_wrapper(&fixture, 0x53, 2),
    );
    for key in 21..25 {
        let tx = inbound_tx(&fixture.funded(key), burn, 0);
        fixture.pool.push_contiguous(tx, 0).unwrap();
    }
    let reader = fixture.funded(25);
    let txs = [
        inbound_tx(&reader, read, 0),
        inbound_tx(&reader, deliver, 1),
        inbound_tx(&fixture.funded(26), deliver, 0),
    ];
    for tx in &txs {
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    }
    let hashes = txs.each_ref().map(|tx| tx.hash);

    for expected in [&hashes[2..], &hashes[..]] {
        let drain = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
        let rich = drain.block.expect("something composes");
        let built: Vec<_> = rich.txs.iter().map(|tx| tx.hash).collect();
        assert_eq!(built, expected);
        assert_eq!(fixture.held(), hashes.map(|hash| (hash, 0)));
    }
}

/// A read over the whole postBatch gas budget is evicted even behind an accepted
/// tx, and the txs behind it still compose.
#[tokio::test]
async fn an_oversized_read_does_not_hold_back_the_queue() {
    let fixture = Fixture::new();
    let deliver = fixture.inbound_call();
    // With calldata: return 20 KiB. None: increment.
    fixture.l2.add_account(
        Address::repeat_byte(0x24),
        ExtendedAccount::new(0, U256::ZERO)
            .with_bytecode(bytes!("366012575f54600101805f555f5260205ff35b6150005ff3")),
    );
    let oversized = read_wrapper(&fixture, 0x52, 1);
    let txs = [(21, deliver), (22, oversized), (23, deliver)]
        .map(|(key, to)| inbound_tx(&fixture.funded(key), to, 0));
    for tx in &txs {
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    }
    let drain = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
    let built = drain.block.expect("the deliveries compose").txs;
    let built: Vec<_> = built.iter().map(|tx| tx.hash).collect();
    assert_eq!(built, [txs[0].hash, txs[2].hash]);
    assert_eq!(fixture.held().len(), 2, "the oversized read is evicted");
}

/// Reads of the L2 manager run nothing, but the read budget still bounds them.
#[tokio::test]
async fn reads_of_the_manager_are_bounded() {
    for (reads, composes) in [(10u16, true), (400, false)] {
        let fixture = Fixture::new();
        fixture.inbound_call();
        let proxies = [
            (Address::repeat_byte(0x41), Address::repeat_byte(0x24)),
            (Address::repeat_byte(0x42), eez_primitives::EEZL2_ADDRESS),
        ];
        let registrations = proxies.map(|(proxy, target)| {
            let mut word = [0u8; 32];
            word[3..11].copy_from_slice(&1u64.to_be_bytes());
            word[11..31].copy_from_slice(target.as_ref());
            word[31] = 1;
            let slot = ChainDialect::EvmL1Style.proxy_lookup_slot();
            (
                eez_protocol::proxy_mapping_key(proxy, slot),
                U256::from_be_bytes(word),
            )
        });
        fixture.l1.add_account(
            REGISTRY,
            ExtendedAccount::new(0, U256::ZERO).extend_storage(registrations),
        );
        // Catch `reads` failed reads of the manager, then deliver.
        let mut code = vec![0x61];
        code.extend_from_slice(&reads.to_be_bytes());
        code.extend_from_slice(&bytes!("5b5f5f5f5f73"));
        code.extend_from_slice(proxies[1].0.as_ref());
        code.extend_from_slice(&bytes!("5afa50600190038060035750"));
        code.extend_from_slice(&bytes!("5f5f5f5f5f73"));
        code.extend_from_slice(proxies[0].0.as_ref());
        code.extend_from_slice(&bytes!("5af15000"));
        let wrapper = Address::repeat_byte(0x52);
        fixture.l1.add_account(
            wrapper,
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(code.into()),
        );
        let tx = inbound_tx(&fixture.funded(21), wrapper, 0);
        fixture.pool.push_contiguous(tx, 0).unwrap();
        let drain = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
        assert_eq!(drain.block.is_some(), composes, "{reads} reads");
        assert_eq!(fixture.held().len(), usize::from(composes));
    }
}

/// A read behind another tx's needs gas to scan that entry on L1, which the
/// simulation does not charge.
#[tokio::test]
async fn a_read_with_a_tight_gas_limit_is_not_put_behind_others() {
    for tight_first in [true, false] {
        let fixture = Fixture::new();
        fixture.inbound_call();
        fixture.l2.add_account(
            Address::repeat_byte(0x24),
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(bytes!("5f545f5260205ff3")),
        );
        let read = read_wrapper(&fixture, 0x52, 0);
        let tight = inbound_tx_with_gas(&fixture.funded(21), read, 0, 75_000);
        let roomy = inbound_tx(&fixture.funded(22), read, 0);
        let txs = if tight_first {
            [&tight, &roomy]
        } else {
            [&roomy, &tight]
        };
        for tx in txs {
            fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
        }
        let drain = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
        let built = drain.block.expect("a read composes").txs;
        assert_eq!(built.len(), if tight_first { 2 } else { 1 });
        assert_eq!(built[0].hash, txs[0].hash);
        assert_eq!(fixture.held().len(), 2, "the tight read stays held");
    }
}

/// A tx's own reads are ahead of each other in every slot, so one whose gas
/// limit does not cover their lookups is evicted.
#[tokio::test]
async fn a_tx_without_gas_for_its_own_reads_is_evicted() {
    for (gas_limit, composes) in [(60_000, false), (140_000, true)] {
        let fixture = Fixture::new();
        fixture.inbound_call();
        fixture.l2.add_account(
            Address::repeat_byte(0x24),
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(bytes!("5f545f5260205ff3")),
        );
        let mut read = bytes!("5f5f5f5f73").to_vec();
        read.extend_from_slice(Address::repeat_byte(0x41).as_ref());
        read.extend_from_slice(&bytes!("5afa50"));
        let twice = Address::repeat_byte(0x52);
        fixture.l1.add_account(
            twice,
            ExtendedAccount::new(0, U256::ZERO).with_bytecode(read.repeat(2).into()),
        );
        let tx = inbound_tx_with_gas(&fixture.funded(21), twice, 0, gas_limit);
        fixture.pool.push_contiguous(tx, 0).unwrap();
        let drain = fixture.compose(fixture.l1_parent, Ok(None)).await.unwrap();
        assert_eq!(drain.block.is_some(), composes);
        assert_eq!(fixture.held().len(), usize::from(composes));
    }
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

/// A tx too large for the bytes the L2 txs leave waits with its sender's later
/// nonces, uncharged, while the txs behind it settle, also when a drain takes
/// only one tx. It settles once there is room.
#[tokio::test]
async fn a_tx_over_the_bytes_left_does_not_hold_up_the_others() {
    for max_user_txs in [50, 1] {
        let fixture = Fixture::new();
        let small = fixture.inbound_call();
        let (signer, other) = (fixture.funded(8), fixture.funded(9));
        let large = inbound_tx(&signer, fixture.large_inbound_call(30_000), 0);
        let after_large = inbound_tx(&signer, small, 1);
        let behind = inbound_tx(&other, small, 0);
        for tx in [&large, &after_large, &behind] {
            fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
        }

        let mut composed = fixture.compose_with_call_bytes(20_000, max_user_txs).await;
        if max_user_txs == 1 {
            assert!(composed.is_empty(), "the drain took only the large tx");
            composed = fixture.compose_with_call_bytes(20_000, max_user_txs).await;
        }
        assert_eq!(composed, vec![behind.hash], "at most {max_user_txs}");
        assert_eq!(
            fixture.held(),
            vec![(behind.hash, 0), (large.hash, 0), (after_large.hash, 0)]
        );

        let composed = fixture.compose_with_call_bytes(100_000, 50).await;
        assert!(composed.contains(&large.hash) && composed.contains(&after_large.hash));
    }
}

/// A tx that only the txs before it leave no room for keeps its place, so the
/// next drain takes it first.
#[tokio::test]
async fn a_tx_that_fits_the_next_slot_keeps_its_place() {
    let fixture = Fixture::new();
    fixture.inbound_call();
    let to = fixture.large_inbound_call(30_000);
    let txs = [8, 9, 10].map(|key| {
        let tx = inbound_tx(&fixture.funded(key), to, 0);
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
        (tx.hash, 0)
    });

    let composed = fixture.compose_with_call_bytes(50_000, 50).await;
    assert_eq!(composed, vec![txs[0].0]);
    assert_eq!(fixture.held(), txs);
}

/// The txs of each direction that do not fit are simulated for at most about a
/// block's gas per drain. Those go behind the others, so the next drain reaches
/// the inbound tx that inbounds held up; outbounds do not hold it up.
#[tokio::test]
async fn a_drain_simulates_a_bounded_gas_of_txs_that_do_not_fit() {
    for direction in [Direction::Inbound, Direction::Outbound] {
        let fixture = Fixture::new();
        let small = fixture.inbound_call();
        let to = match direction {
            Direction::Inbound => fixture.large_inbound_call(30_000),
            Direction::Outbound => fixture.large_outbound_call(30_000),
        };
        let large = [8, 9, 10, 11].map(|key| {
            let gas_limit = BLOCK_GAS_LIMIT / 3;
            let signer = fixture.funded(key);
            held_call(&signer, to, 0, gas_limit, Bytes::new(), direction)
        });
        let behind = inbound_tx(&fixture.funded(12), small, 0);
        for tx in large.iter().chain([&behind]) {
            fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
        }

        let mut composed = fixture.compose_with_call_bytes(20_000, 50).await;
        let order = [&large[3], &behind, &large[0], &large[1], &large[2]];
        assert_eq!(fixture.held(), order.map(|tx| (tx.hash, 0)));
        if direction == Direction::Inbound {
            assert!(composed.is_empty(), "the large txs spent the gas");
            composed = fixture.compose_with_call_bytes(20_000, 50).await;
        }
        assert_eq!(composed, vec![behind.hash], "{direction:?}");
    }
}

/// An outbound tx whose raw bytes alone do not fit is set aside unsimulated:
/// this one calls no contract, which a simulation evicts, as it does once
/// there is room. The inbound tx behind it settles.
#[tokio::test]
async fn an_outbound_tx_too_large_unsimulated_waits_and_the_inbound_settles() {
    let fixture = Fixture::new();
    let small = fixture.inbound_call();
    let signer = fixture.funded(8);
    let input = Bytes::from(vec![1; 30_000]);
    let to = Address::repeat_byte(0x77);
    let large = held_call(&signer, to, 0, 2_000_000, input, Direction::Outbound);
    let inbound = inbound_tx(&signer, small, 0);
    for tx in [&large, &inbound] {
        fixture.pool.push_contiguous(tx.clone(), 0).unwrap();
    }

    let composed = fixture.compose_with_call_bytes(20_000, 50).await;
    assert_eq!(composed, vec![inbound.hash]);
    assert_eq!(fixture.held(), vec![(inbound.hash, 0), (large.hash, 0)]);

    fixture.compose_with_call_bytes(100_000, 50).await;
    assert!(!fixture.held().contains(&(large.hash, 0)));
}
