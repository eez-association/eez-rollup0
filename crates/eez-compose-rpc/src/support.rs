//! What the crate's tests share: a sequencer's [`RemoteComposers`] behind a
//! [`ComposeServer`] on a loopback port, raw subscribers that answer by hand,
//! a composer process in miniature, and the blocks and tickets they trade.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use alloy_consensus::{
    Header, SignableTransaction as _, TxEip1559, TxEnvelope,
    proofs::{calculate_transaction_root, calculate_withdrawals_root},
};
use alloy_eips::{BlockNumHash, Encodable2718 as _};
use alloy_network::TxSignerSync as _;
use alloy_primitives::{Address, B128, B256, Bytes, Signature, TxHash, TxKind, U256};
use alloy_rpc_types_engine::{PayloadStatus, PayloadStatusEnum};
use alloy_signer_local::PrivateKeySigner;
use async_trait::async_trait;
use eez_composer::local::SyncCandidates;
use eez_composer::{
    BatchBudget, BatchDisposition, BatchTx, CandidateOutcome, ComposeError, Direction,
    RichSyncBlock, SyncDrain, SyncTicket,
};
use eez_control_rpc::compose::v1::{
    Answer, Frame, SubmitRefusal, SubmitReply, answer, compose_client::ComposeClient, frame,
    submit_reply,
};
use eez_driver::{
    BlockBuilder, BlockCommitterHandle, BuiltBlock, DriverError, DriverResult, L1BlockRef, SlotKind,
};
use eez_engine::EezEngineTypes;
use eez_l1::BundleTarget;
use eez_primitives::{Block, BlockBody, EezPrimitives, EezTxEnvelope};
use eez_protocol::abi::ExecutionEntrySol;
use eez_protocol::l1_context::LiveSettlementContext;
use eez_protocol::{Composition, EvmBatch, RollupId, SourceComposition, TargetComposition};
use eez_seq_sig::{Envelope, HeadDomain, HeadSigner, VerifiedHead};
use reth_engine_primitives::{
    BeaconEngineMessage, BeaconOnNewPayloadError, ConsensusEngineHandle, OnForkChoiceUpdated,
};
use reth_payload_builder::PayloadBuilderHandle;
use reth_payload_primitives::PayloadTypes as _;
use reth_primitives_traits::{RecoveredBlock, SealedBlock, SealedHeader};
use reth_provider::test_utils::MockEthProvider;
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tonic::{Streaming, transport::Channel};

use crate::secret::Secret;
use crate::sessions::Standing;
use crate::{
    BlockProducer, ComposeConfig, ComposeServer, HeldPoolComposer, NewestTicket, Refused,
    RemoteComposers, Request, SequencerClient, SequencerEndpoint, ServerTls, Ticket,
};

pub(crate) const WAIT: Duration = Duration::from_secs(10);

/// The beneficiary of the tests' blocks.
pub(crate) const FEE_RECIPIENT: Address = Address::repeat_byte(0xfe);

/// The chain id of the tests' L1, which inbound L1 txs are signed on.
pub(crate) const L1_CHAIN_ID: u64 = 10_200;

/// The gas limit of [`chain_spec`]'s genesis and so of every L2 block.
pub(crate) const GAS_LIMIT: u64 = 30_000_000;

const GENESIS_TS: u64 = 1_700_000_000;

/// A signer epoch in the past, as a real signer's start time is.
const EPOCH_MS: u64 = 1_700_000_000_000;

/// An hour, in milliseconds.
pub(crate) const HOUR_MS: i64 = 3_600_000;

/// The secret of a composer process, made of `byte`.
pub(crate) fn secret(byte: u8) -> Secret {
    B256::repeat_byte(byte).into()
}

pub(crate) fn config() -> ComposeConfig {
    ComposeConfig {
        rollup_id: 1,
        l2_chain_id: 1337,
        genesis_hash: B256::repeat_byte(0x11),
        registry: Address::repeat_byte(0xaa),
        eezl2_address: Address::repeat_byte(0xbb),
        l1_block_time_ms: 4_000,
        l2_block_time_ms: 2_000,
        chain_spec_digest: B256::repeat_byte(0x33),
        block_rules_version: 1,
        fee_collector: Some(Address::repeat_byte(0xfc)),
    }
}

pub(crate) fn key(byte: u8) -> PrivateKeySigner {
    PrivateKeySigner::from_slice(&[byte; 32]).unwrap()
}

pub(crate) fn signer(key: PrivateKeySigner, domain: HeadDomain) -> HeadSigner {
    HeadSigner::new(key, domain, EPOCH_MS)
}

pub(crate) fn sign(signer: &mut HeadSigner, block: &SealedBlock<Block>) -> Envelope {
    let rlp = Bytes::from(alloy_rlp::encode(block.clone().into_block()));
    signer.sign(&block.clone_sealed_header(), rlp).unwrap()
}

/// The L2 chain spec of the tests: every fork through Cancun active, on a
/// genesis whose gas limit is [`GAS_LIMIT`].
pub(crate) fn chain_spec() -> Arc<reth_chainspec::ChainSpec> {
    Arc::new(
        reth_chainspec::ChainSpecBuilder::mainnet()
            .genesis(
                reth_chainspec::MAINNET
                    .genesis()
                    .clone()
                    .with_gas_limit(GAS_LIMIT),
            )
            .cancun_activated()
            .build(),
    )
}

/// L1 4 s, L2 2 s, a 1 s proof and 100 ms slack: a rich Sync ticket for a
/// block at `t` must be answered by `t` - 1.3 s.
pub(crate) fn timing() -> eez_driver::RollupTiming {
    eez_driver::RollupTiming::new(4_000, 2_000, 1_000, 100)
}

pub(crate) fn user_tx(nonce: u64) -> EezTxEnvelope {
    let tx = alloy_consensus::TxLegacy {
        nonce,
        ..Default::default()
    };
    EezTxEnvelope::Ethereum(
        alloy_consensus::Signed::new_unhashed(tx, Signature::test_signature()).into(),
    )
}

/// A system tx; with `input`, a table load when that is its selector.
pub(crate) fn system_tx(input: &'static [u8]) -> EezTxEnvelope {
    eez_primitives::SystemTransaction {
        chain_id: 1,
        source_hash: B256::repeat_byte(7),
        gas_limit: 21_000,
        to: eez_primitives::EEZL2_ADDRESS,
        value: U256::ZERO,
        input: Bytes::from_static(input),
    }
    .into()
}

/// An EIP-1559 tx signed by `key_byte`'s key on `chain_id`.
pub(crate) fn signed(key_byte: u8, chain_id: u64, nonce: u64) -> TxEnvelope {
    let mut tx = TxEip1559 {
        chain_id,
        nonce,
        gas_limit: 50_000,
        max_fee_per_gas: 2,
        max_priority_fee_per_gas: 1,
        to: TxKind::Call(Address::repeat_byte(0x70)),
        value: U256::from(5),
        access_list: Default::default(),
        input: Bytes::from_static(&[1, 2, 3]),
    };
    let signature = key(key_byte).sign_transaction_sync(&mut tx).unwrap();
    TxEnvelope::from(tx.into_signed(signature))
}

/// A block whose engine payload converts back to it: Cancun fields set and
/// roots from its body.
pub(crate) fn block_with(
    parent: B256,
    number: u64,
    timestamp: u64,
    beneficiary: Address,
    transactions: Vec<EezTxEnvelope>,
) -> SealedBlock<Block> {
    let body = BlockBody {
        transactions,
        ommers: Vec::new(),
        withdrawals: Some(Default::default()),
    };
    SealedBlock::seal_slow(Block {
        header: Header {
            parent_hash: parent,
            number,
            timestamp,
            beneficiary,
            gas_limit: GAS_LIMIT,
            base_fee_per_gas: Some(7),
            transactions_root: calculate_transaction_root(&body.transactions),
            withdrawals_root: Some(calculate_withdrawals_root(&[])),
            blob_gas_used: Some(0),
            excess_blob_gas: Some(0),
            parent_beacon_block_root: Some(B256::ZERO),
            ..Default::default()
        },
        body,
    })
}

/// The child of `parent` a ticket for it asks for, with one user tx.
pub(crate) fn child(parent: &SealedBlock<Block>) -> SealedBlock<Block> {
    block_with(
        parent.hash(),
        parent.number + 1,
        parent.timestamp + 2,
        FEE_RECIPIENT,
        vec![user_tx(parent.number)],
    )
}

/// `block` with `change` made to its header, sealed again.
pub(crate) fn changed(block: &SealedBlock<Block>, change: fn(&mut Header)) -> SealedBlock<Block> {
    let mut block = block.clone().into_block();
    change(&mut block.header);
    SealedBlock::seal_slow(block)
}

/// The change that makes a block the fuller one: it uses more gas.
pub(crate) fn fuller(header: &mut Header) {
    header.gas_used = 42_000;
}

/// Genesis and `len - 1` children.
pub(crate) fn chain(len: usize) -> Vec<SealedBlock<Block>> {
    let mut chain = vec![block_with(
        B256::ZERO,
        0,
        GENESIS_TS,
        FEE_RECIPIENT,
        Vec::new(),
    )];
    while chain.len() < len {
        chain.push(child(chain.last().unwrap()));
    }
    chain
}

pub(crate) fn l1_parent() -> L1BlockRef {
    L1BlockRef {
        number: 41,
        hash: B256::repeat_byte(0x41),
        timestamp: 1_700_000_200,
    }
}

/// A Sync ticket on `parent` whose deadline, 1.3 s before the block's
/// timestamp, is 1.7 to 2.7 s away.
pub(crate) fn sync_ticket(parent: &SealedBlock<Block>) -> SyncTicket {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    sync_ticket_at(parent, now.as_secs() + 4)
}

/// A Sync ticket on `parent` whose deadline is 0.3 to 1.3 s away on `clock`.
pub(crate) fn sync_ticket_due_soon(
    parent: &SealedBlock<Block>,
    clock: &dyn eez_driver::Clock,
) -> SyncTicket {
    sync_ticket_at(parent, (clock.now_unix_ms() + 1_300 + 300).div_ceil(1_000))
}

fn sync_ticket_at(parent: &SealedBlock<Block>, timestamp: u64) -> SyncTicket {
    SyncTicket {
        rollup_id: 1,
        parent: parent.clone_sealed_header(),
        timestamp,
        l1_parent: l1_parent(),
        target: BundleTarget::Exact {
            block: 42,
            timestamp,
        },
        budget: BatchBudget {
            max_user_txs: 8,
            max_gas: 4_000_000,
            attesters: 1,
            blob: Ok(None),
        },
        cursor: 7,
    }
}

fn batch(byte: u8) -> EvmBatch {
    EvmBatch {
        entries: vec![ExecutionEntrySol {
            rollingHash: B256::repeat_byte(byte),
            destinationRollupId: u64::from(byte),
            ..Default::default()
        }],
        callData: Bytes::from(vec![byte; 3]),
        ..Default::default()
    }
}

/// A rich Sync block on `parent` at `timestamp` for `beneficiary`: a table
/// load, the outbound user tx it pairs with, one inbound tx with its
/// composition, and everything else filled in.
pub(crate) fn rich_block(
    parent: BlockNumHash,
    timestamp: u64,
    beneficiary: Address,
    l1_parent: B256,
) -> RichSyncBlock {
    let outbound = signed(5, 6290, 3);
    let inbound = signed(6, L1_CHAIN_ID, 11);
    let load = system_tx(&eez_primitives::LOAD_EXECUTION_TABLE_SELECTOR);
    let sealed = block_with(
        parent.hash,
        parent.number + 1,
        timestamp,
        beneficiary,
        vec![load, EezTxEnvelope::Ethereum(outbound.clone().into())],
    );
    let block = RecoveredBlock::try_recover_sealed(sealed).unwrap();
    let composition = Composition {
        source: SourceComposition {
            rollup_id: RollupId(0),
            batch: batch(1),
        },
        targets: vec![TargetComposition {
            rollup_id: RollupId(1),
            batch: batch(2),
        }],
    };
    RichSyncBlock {
        payload: EezEngineTypes::block_to_payload(block.clone_sealed_block(), None),
        header: block.clone_sealed_header(),
        block,
        candidates: SyncCandidates {
            anchor: B256::repeat_byte(0xa0),
            per_effect: vec![B256::repeat_byte(0xa1), B256::repeat_byte(0xa2)],
        },
        compositions: vec![(composition, *inbound.tx_hash())],
        outbound_entries: vec![vec![ExecutionEntrySol {
            rollingHash: B256::repeat_byte(3),
            ..Default::default()
        }]],
        outbound_user_txs: vec![Bytes::from(outbound.encoded_2718())],
        outbound_target_gas: 21_000,
        inbound_l1_txs: vec![Bytes::from(inbound.encoded_2718())],
        l1_context: LiveSettlementContext {
            parent_hash: l1_parent,
            timestamp,
        },
        txs: vec![
            BatchTx {
                hash: *inbound.tx_hash(),
                sender: key(6).address(),
                direction: Direction::Inbound,
                nonce: 11,
            },
            BatchTx {
                hash: *outbound.tx_hash(),
                sender: key(5).address(),
                direction: Direction::Outbound,
                nonce: 3,
            },
        ],
        evicted_poison: 1,
    }
}

/// A rich Sync block for `ticket` that passes every check, paying `byte`'s
/// address: a block of its own for each `byte`.
pub(crate) fn rich_of(ticket: &Ticket, byte: u8) -> RichSyncBlock {
    rich_block(
        ticket.parent,
        ticket.timestamp,
        Address::repeat_byte(byte),
        l1_parent().hash,
    )
}

/// One call the test engine took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EngineCall {
    NewPayload(B256),
    Forkchoice(B256),
}

/// How the test engine answers a `newPayload` other than VALID.
#[derive(Debug, Clone)]
pub(crate) enum NewPayloadAnswer {
    /// INVALID, with this validation error.
    Invalid(String),
    /// INVALID, at this time.
    InvalidAt(tokio::time::Instant),
    /// SYNCING: reth has not validated the block yet.
    Syncing,
    /// No status: the engine is gone.
    Unavailable,
}

/// An engine that logs every call, answers each `newPayload` VALID unless
/// another answer is queued, and every forkchoice update VALID.
#[derive(Debug, Clone, Default)]
pub(crate) struct Engine {
    calls: Arc<Mutex<Vec<EngineCall>>>,
    answers: Arc<Mutex<VecDeque<NewPayloadAnswer>>>,
}

impl Engine {
    /// A committer on a new test engine, with `head` as its head, safe and
    /// finalized block.
    fn committer(head: &SealedHeader<Header>) -> (Self, BlockCommitterHandle<EezEngineTypes>) {
        let engine = Self::default();
        let (to_engine, messages) = mpsc::unbounded_channel();
        tokio::spawn(engine.clone().run(messages));
        let committer = BlockCommitterHandle::spawn(
            head.clone(),
            head.clone(),
            head.hash(),
            ConsensusEngineHandle::new(to_engine),
            PayloadBuilderHandle::new(mpsc::unbounded_channel().0),
            None,
        );
        (engine, committer)
    }

    /// Answers the next `newPayload` with `answer`.
    pub(crate) fn answer_next(&self, answer: NewPayloadAnswer) {
        self.answers.lock().unwrap().push_back(answer);
    }

    /// Answers the next `newPayload` INVALID.
    pub(crate) fn reject_next(&self) {
        self.answer_next(NewPayloadAnswer::Invalid("state root mismatch".to_owned()));
    }

    /// Every call so far, in order.
    pub(crate) fn calls(&self) -> Vec<EngineCall> {
        self.calls.lock().unwrap().clone()
    }

    async fn run(self, mut messages: mpsc::UnboundedReceiver<BeaconEngineMessage<EezEngineTypes>>) {
        while let Some(message) = messages.recv().await {
            match message {
                BeaconEngineMessage::NewPayload { payload, tx, .. } => {
                    let hash = payload.block_hash();
                    self.calls
                        .lock()
                        .unwrap()
                        .push(EngineCall::NewPayload(hash));
                    let answer = self.answers.lock().unwrap().pop_front();
                    let status = match answer {
                        Some(NewPayloadAnswer::Invalid(validation_error)) => {
                            Ok(PayloadStatus::from_status(PayloadStatusEnum::Invalid {
                                validation_error,
                            }))
                        }
                        Some(NewPayloadAnswer::InvalidAt(at)) => {
                            tokio::time::sleep_until(at).await;
                            Ok(PayloadStatus::from_status(PayloadStatusEnum::Invalid {
                                validation_error: "refused late".to_owned(),
                            }))
                        }
                        Some(NewPayloadAnswer::Syncing) => {
                            Ok(PayloadStatus::from_status(PayloadStatusEnum::Syncing))
                        }
                        Some(NewPayloadAnswer::Unavailable) => {
                            Err(BeaconOnNewPayloadError::EngineUnavailable)
                        }
                        None => Ok(PayloadStatus::new(PayloadStatusEnum::Valid, Some(hash))),
                    };
                    let _ = tx.send(status);
                }
                BeaconEngineMessage::ForkchoiceUpdated { state, tx, .. } => {
                    let head = state.head_block_hash;
                    self.calls
                        .lock()
                        .unwrap()
                        .push(EngineCall::Forkchoice(head));
                    let status = PayloadStatus::new(PayloadStatusEnum::Valid, Some(head));
                    let _ = tx.send(Ok(OnForkChoiceUpdated::valid(status)));
                }
                other => panic!("the test engine got an unexpected message: {other}"),
            }
        }
    }
}

/// A wall clock this many milliseconds off this host's: another host's.
#[derive(Debug)]
pub(crate) struct SkewedClock(pub(crate) i64);

impl eez_driver::Clock for SkewedClock {
    fn now_unix_ms(&self) -> u64 {
        eez_driver::SystemClock
            .now_unix_ms()
            .saturating_add_signed(self.0)
    }
}

/// A sequencer's builder, server and head store on a loopback port.
pub(crate) struct Sequencer {
    pub(crate) url: String,
    pub(crate) composer: RemoteComposers,
    /// The engine behind `committer`.
    pub(crate) engine: Engine,
    /// Imports the blocks; its head is `chain(2)[1]`.
    pub(crate) committer: BlockCommitterHandle<EezEngineTypes>,
    /// The blocks the server serves.
    pub(crate) blocks: MockEthProvider<EezPrimitives>,
    pub(crate) heads: watch::Sender<Option<Envelope>>,
    pub(crate) signer: HeadSigner,
}

impl Sequencer {
    pub(crate) async fn start(timeout: Duration) -> Self {
        Self::start_with(timeout, Arc::new(eez_driver::SystemClock), None).await
    }

    /// A sequencer whose wall clock is `clock`, serving with mutual TLS when
    /// `tls` is set; its URL is `https` then.
    pub(crate) async fn start_with(
        timeout: Duration,
        clock: eez_driver::SharedClock,
        tls: Option<ServerTls>,
    ) -> Self {
        Self::launch(timeout, clock, tls, config()).await
    }

    /// A sequencer whose compose config is `serving`, so it refuses a
    /// composer of [`config`].
    pub(crate) async fn start_serving(serving: ComposeConfig) -> Self {
        Self::launch(WAIT, Arc::new(eez_driver::SystemClock), None, serving).await
    }

    async fn launch(
        timeout: Duration,
        clock: eez_driver::SharedClock,
        tls: Option<ServerTls>,
        serving: ComposeConfig,
    ) -> Self {
        let signer = signer(key(1), config().head_domain());
        let (heads, receiver) = watch::channel(None);
        let (engine, committer) = Engine::committer(&chain(2)[1].clone_sealed_header());
        let composer = RemoteComposers::new(
            config().rollup_id,
            chain_spec(),
            L1_CHAIN_ID,
            committer.clone(),
            timeout,
            timing(),
            clock,
            eez_driver::RefusedTxs::default(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let scheme = if tls.is_some() { "https" } else { "http" };
        let url = format!("{scheme}://{}", listener.local_addr().unwrap());
        let blocks = MockEthProvider::<EezPrimitives>::new();
        let server = ComposeServer::new(
            serving,
            signer.address(),
            receiver,
            blocks.clone(),
            composer.clone(),
        );
        tokio::spawn(async move { server.serve(listener, tls).await.unwrap() });
        Self {
            url,
            composer,
            engine,
            committer,
            blocks,
            heads,
            signer,
        }
    }

    /// Signs `block` as the newest head.
    pub(crate) fn publish(&mut self, block: &SealedBlock<Block>) {
        self.heads.send_replace(Some(sign(&mut self.signer, block)));
    }

    /// The Sequencer's build of the `kind` child of `parent`.
    pub(crate) fn build(
        &self,
        kind: SlotKind,
        parent: &SealedBlock<Block>,
    ) -> JoinHandle<DriverResult<BuiltBlock<EezEngineTypes>>> {
        self.build_within(kind, parent, None)
    }

    /// [`Self::build`], given `within` as the most time the builder may wait
    /// for the block from others.
    pub(crate) fn build_within(
        &self,
        kind: SlotKind,
        parent: &SealedBlock<Block>,
        within: Option<Duration>,
    ) -> JoinHandle<DriverResult<BuiltBlock<EezEngineTypes>>> {
        let composer = self.composer.clone();
        let parent = parent.clone_sealed_header();
        let timestamp = parent.timestamp + 2;
        tokio::spawn(async move { composer.build(kind, parent, timestamp, within).await })
    }

    /// The Batcher's composition of `ticket`.
    pub(crate) fn compose(&self, ticket: SyncTicket) -> JoinHandle<Result<SyncDrain, String>> {
        let composer = self.composer.clone();
        tokio::spawn(async move { eez_composer::Composer::compose_sync(&composer, ticket).await })
    }

    pub(crate) async fn subscribe(&self) -> Subscriber {
        self.subscribe_as(secret(0x1c)).await
    }

    /// Subscribes as the composer process with `secret`.
    pub(crate) async fn subscribe_as(&self, secret: Secret) -> Subscriber {
        let mut rpc = ComposeClient::connect(self.url.clone()).await.unwrap();
        let mut stream = rpc
            .subscribe(config().subscribe_request(secret))
            .await
            .unwrap()
            .into_inner();
        let welcome = stream.message().await.unwrap().unwrap();
        let Some(frame::Kind::Welcome(welcome)) = welcome.kind else {
            panic!("expected a welcome, got {welcome:?}");
        };
        Subscriber {
            rpc,
            stream,
            sequencer: B128::from_slice(&welcome.instance),
            secret,
        }
    }

    /// The id of the session of the composer process with `secret`.
    pub(crate) fn session_of(&self, secret: Secret) -> u64 {
        let state = self.composer.lock();
        state.sessions.get(secret.instance()).unwrap().id
    }

    /// Whether the composer process with `byte`'s secret is struck for the
    /// ticket after `ticket`.
    pub(crate) fn struck(&self, byte: u8, ticket: &Ticket) -> bool {
        let state = self.composer.lock();
        let standing = state
            .sessions
            .standing(secret(byte).instance(), ticket.id + 1);
        standing == Standing::Struck
    }

    /// Whether the composer process with `byte`'s secret is behind on block
    /// tickets.
    pub(crate) fn behind(&self, byte: u8) -> bool {
        let state = self.composer.lock();
        let session = state.sessions.get(secret(byte).instance()).unwrap();
        session.block_pace.behind
    }
}

/// A sequencer whose head is `chain(3)[1]`, with a raw composer subscribed
/// with the secret of each of `secrets`, each holding that head.
pub(crate) async fn several(
    timeout: Duration,
    secrets: &[u8],
) -> (Sequencer, Vec<Subscriber>, Vec<SealedBlock<Block>>) {
    let blocks = chain(3);
    let mut sequencer = Sequencer::start(timeout).await;
    sequencer.publish(&blocks[1]);
    let mut subscribers = Vec::new();
    for byte in secrets {
        let mut subscriber = sequencer.subscribe_as(secret(*byte)).await;
        subscriber.head().await;
        subscribers.push(subscriber);
    }
    (sequencer, subscribers, blocks)
}

/// The ticket each of `subscribers` got, which is the same one.
pub(crate) async fn next_ticket(subscribers: &mut [Subscriber]) -> Ticket {
    let mut tickets = Vec::new();
    for subscriber in subscribers {
        tickets.push(subscriber.ticket().await);
    }
    assert!(tickets.windows(2).all(|pair| pair[0].id == pair[1].id));
    tickets.remove(0)
}

/// A composer reading the raw frames and answering by hand.
pub(crate) struct Subscriber {
    pub(crate) rpc: ComposeClient<Channel>,
    pub(crate) stream: Streaming<Frame>,
    /// The sequencer process its welcome named.
    pub(crate) sequencer: B128,
    /// The secret it subscribed with.
    pub(crate) secret: Secret,
}

impl Subscriber {
    /// The next frame, or `None` if none comes within `wait`.
    pub(crate) async fn next(&mut self, wait: Duration) -> Option<frame::Kind> {
        let frame = tokio::time::timeout(wait, self.stream.message())
            .await
            .ok()?
            .unwrap()
            .expect("the stream ended");
        Some(frame.kind.expect("a frame without a kind"))
    }

    /// The block hash of the next frame, which must be a head.
    pub(crate) async fn head(&mut self) -> B256 {
        match self.next(WAIT).await {
            Some(frame::Kind::Head(bytes)) => eez_p2p::decode(&bytes).unwrap().head.block_hash,
            other => panic!("expected a head, got {other:?}"),
        }
    }

    /// The next frame, which must be a ticket.
    pub(crate) async fn ticket(&mut self) -> Ticket {
        match self.next(WAIT).await {
            Some(frame::Kind::Ticket(ticket)) => {
                Ticket::from_wire(self.sequencer, &ticket).unwrap().0
            }
            other => panic!("expected a ticket, got {other:?}"),
        }
    }

    /// Nothing but heads arrive for a while.
    pub(crate) async fn no_frame(&mut self) {
        while let Some(kind) = self.next(Duration::from_millis(300)).await {
            assert!(
                matches!(kind, frame::Kind::Head(_)),
                "unexpected frame {kind:?}"
            );
        }
    }

    pub(crate) async fn submit(&mut self, ticket_id: u64, kind: answer::Kind) -> SubmitReply {
        let secret = self.secret;
        self.submit_in(secret, ticket_id, kind).await
    }

    /// Answers with `secret`, whoever's it is.
    pub(crate) async fn submit_in(
        &mut self,
        secret: Secret,
        ticket_id: u64,
        kind: answer::Kind,
    ) -> SubmitReply {
        self.rpc
            .submit(Answer {
                ticket_id: Some(ticket_id),
                kind: Some(kind),
                sequencer_instance: self.sequencer.to_vec(),
                secret: secret.to_vec(),
            })
            .await
            .unwrap()
            .into_inner()
    }

    pub(crate) async fn submit_block(
        &mut self,
        ticket_id: u64,
        block: &SealedBlock<Block>,
    ) -> SubmitReply {
        let rlp = alloy_rlp::encode(block.clone().into_block());
        self.submit(ticket_id, answer::Kind::Block(rlp)).await
    }
}

pub(crate) fn is_accepted(reply: &SubmitReply) -> bool {
    matches!(reply.outcome, Some(submit_reply::Outcome::Accepted(_)))
}

pub(crate) fn refusal(reply: &SubmitReply) -> SubmitRefusal {
    match reply.outcome {
        Some(submit_reply::Outcome::Refused(refusal)) => SubmitRefusal::try_from(refusal).unwrap(),
        _ => panic!("not refused: {reply:?}"),
    }
}

/// What `task` returned, within the wait.
pub(crate) async fn ended<T>(task: JoinHandle<T>) -> T {
    tokio::time::timeout(WAIT, task)
        .await
        .expect("never ended")
        .unwrap()
}

pub(crate) fn unavailable(result: DriverResult<BuiltBlock<EezEngineTypes>>) -> String {
    match result {
        Err(DriverError::ComposerUnavailable(reason)) => reason,
        other => panic!("expected ComposerUnavailable, got {other:?}"),
    }
}

pub(crate) async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The sequencer at `url`, dialled in plaintext.
pub(crate) fn plaintext(url: &str) -> SequencerEndpoint {
    SequencerEndpoint::new(url, None).unwrap()
}

/// Starts `client.follow`; returns where its heads and outcome and dispose
/// frames arrive and how it ended. Nothing takes its tickets.
pub(crate) fn follow(
    client: SequencerClient,
) -> (
    mpsc::Receiver<VerifiedHead>,
    mpsc::Receiver<Request>,
    JoinHandle<Result<(), Refused>>,
) {
    let (heads, received) = mpsc::channel(64);
    let (requests, unread) = mpsc::channel(64);
    let newest = Arc::new(NewestTicket::default());
    let task = tokio::spawn(async move { client.follow(heads, requests, newest).await });
    (received, unread, task)
}

pub(crate) async fn next_head(received: &mut mpsc::Receiver<VerifiedHead>) -> VerifiedHead {
    tokio::time::timeout(WAIT, received.recv())
        .await
        .expect("no head within the wait")
        .expect("head channel closed")
}

/// Builds the child of its parent with one user tx, and records each call.
#[derive(Default)]
pub(crate) struct ChildBuilder {
    calls: Mutex<usize>,
}

#[async_trait]
impl BlockBuilder<EezEngineTypes> for ChildBuilder {
    async fn build(
        &self,
        _kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
        _within: Option<Duration>,
    ) -> DriverResult<BuiltBlock<EezEngineTypes>> {
        *self.calls.lock().unwrap() += 1;
        let block = block_with(
            parent.hash(),
            parent.number + 1,
            timestamp,
            FEE_RECIPIENT,
            vec![user_tx(parent.number)],
        );
        Ok(BuiltBlock {
            header: block.clone_sealed_header(),
            payload: EezEngineTypes::block_to_payload(block, None),
        })
    }
}

/// The composition side as the producer drives it: each call recorded, each
/// result scripted.
#[derive(Default)]
pub(crate) struct ScriptedComposition {
    /// What each `drain_and_compose` returns, in order; nothing when empty.
    pub(crate) drains: Mutex<VecDeque<SyncDrain>>,
    pub(crate) composed: Mutex<Vec<SyncTicket>>,
    /// Each outcome applied, with the block it names.
    pub(crate) outcomes: Mutex<Vec<(BlockNumHash, CandidateOutcome)>>,
    /// Whether the composer's L1 node has not reached the L1 parent yet.
    pub(crate) l1_behind: AtomicBool,
}

#[async_trait]
impl eez_composer::Composer for ScriptedComposition {
    /// A composer process composes through
    /// [`HeldPoolComposer::drain_and_compose`].
    async fn compose_sync(&self, _ticket: SyncTicket) -> Result<SyncDrain, String> {
        panic!("a composer process composed through the batcher's call")
    }

    /// A composer process never asks for this: it applies each outcome
    /// without recomposing.
    async fn candidate_outcome(
        &self,
        _rollup_id: u64,
        outcome: CandidateOutcome,
    ) -> Result<Option<RichSyncBlock>, String> {
        panic!("a composer process recomposed after {outcome:?}")
    }

    fn dispose(&self, _rollup_id: u64, _dispositions: Vec<BatchDisposition>) {}

    fn refuse(&self, _rollup_id: u64, _hashes: Vec<alloy_primitives::TxHash>, _height: u64) {}
}

#[async_trait]
impl HeldPoolComposer for ScriptedComposition {
    fn awaits_l1_parent(&self, _rollup_id: u64, _l1_parent: L1BlockRef) -> bool {
        self.l1_behind.load(Ordering::Relaxed)
    }

    async fn drain_and_compose(&self, ticket: SyncTicket) -> Result<SyncDrain, ComposeError> {
        self.composed.lock().unwrap().push(ticket);
        Ok(self
            .drains
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(SyncDrain {
                drained: 0,
                block: None,
            }))
    }

    fn apply_outcome(&self, _rollup_id: u64, block: BlockNumHash, outcome: CandidateOutcome) {
        self.outcomes.lock().unwrap().push((block, outcome));
    }
}

/// A composer process in miniature: its client follows the sequencer and its
/// producer builds on the head `head` holds and composes with `composition`.
pub(crate) struct Composer {
    /// Holds the producer's head where it started.
    _head: watch::Sender<SealedHeader<Header>>,
    builder: Arc<ChildBuilder>,
    pub(crate) composition: Arc<ScriptedComposition>,
    pub(crate) requests: mpsc::Sender<Request>,
    /// Each set of txs the sequencer refused a block of this composer for,
    /// with the composer's head then.
    pub(crate) refused: Arc<Mutex<Vec<(Vec<TxHash>, u64)>>>,
}

impl Composer {
    /// Follows `sequencer` with its head at `head`, once it is served.
    pub(crate) async fn start(sequencer: &Sequencer, head: &SealedBlock<Block>) -> Self {
        let client = SequencerClient::new(
            &[plaintext(&sequencer.url)],
            sequencer.signer.address(),
            config(),
        );
        let (head, head_rx) = watch::channel(head.clone_sealed_header());
        let builder = Arc::new(ChildBuilder::default());
        let composition = Arc::new(ScriptedComposition::default());
        let (requests, request_rx) = mpsc::channel(64);
        let newest = Arc::new(NewestTicket::default());
        let refused: Arc<Mutex<Vec<(Vec<TxHash>, u64)>>> = Arc::default();
        let refuse_txs = {
            let refused = Arc::clone(&refused);
            Arc::new(move |txs, head| refused.lock().unwrap().push((txs, head)))
        };
        let producer = BlockProducer::new(
            request_rx,
            Arc::clone(&newest),
            head_rx,
            builder.clone(),
            composition.clone(),
            client.clone(),
            config().rollup_id,
            refuse_txs,
        );
        tokio::spawn(producer.run());
        let (heads, mut heads_rx) = mpsc::channel(64);
        let following = requests.clone();
        // Heads are read and dropped: this composer moves its head by hand.
        tokio::spawn(async move { while heads_rx.recv().await.is_some() {} });
        tokio::spawn(async move { client.follow(heads, following, newest).await });
        eventually("the composer is served", || {
            !sequencer.composer.connected().is_empty()
        })
        .await;
        Self {
            _head: head,
            builder,
            composition,
            requests,
            refused,
        }
    }

    /// How many blocks its builder built.
    pub(crate) fn built(&self) -> usize {
        *self.builder.calls.lock().unwrap()
    }

    /// Its composition answers the next Sync ticket with `rich`.
    pub(crate) fn will_compose(&self, rich: RichSyncBlock) {
        self.composition
            .drains
            .lock()
            .unwrap()
            .push_back(SyncDrain {
                drained: 2,
                block: Some(rich),
            });
    }
}

/// The `ran_to_deadline` field of each `eez.sequencer.ticket.answered` line
/// logged on this thread while it lives, in order.
pub(crate) struct AnsweredLines {
    lines: Arc<Mutex<Vec<bool>>>,
    _guard: tracing::subscriber::DefaultGuard,
}

impl AnsweredLines {
    /// Starts reading the answered lines this thread logs.
    pub(crate) fn capture() -> Self {
        use tracing_subscriber::layer::SubscriberExt as _;

        let lines = Arc::default();
        let layer = AnsweredLayer(Arc::clone(&lines));
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        Self {
            lines,
            _guard: guard,
        }
    }

    /// Each answered line's `ran_to_deadline` so far.
    pub(crate) fn ran_to_deadline(&self) -> Vec<bool> {
        self.lines.lock().unwrap().clone()
    }
}

struct AnsweredLayer(Arc<Mutex<Vec<bool>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AnsweredLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().name() != "eez.sequencer.ticket.answered" {
            return;
        }
        let mut field = RanToDeadline(None);
        event.record(&mut field);
        let ran = field.0.expect("the answered line carries ran_to_deadline");
        self.0.lock().unwrap().push(ran);
    }
}

/// The `ran_to_deadline` field of an event.
struct RanToDeadline(Option<bool>);

impl tracing::field::Visit for RanToDeadline {
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        if field.name() == "ran_to_deadline" {
            self.0 = Some(value);
        }
    }

    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
}
