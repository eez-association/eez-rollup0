//! What the crate's tests share: a sequencer's [`RemoteComposers`] behind a
//! [`ComposeServer`] on a loopback port, raw subscribers that answer by hand,
//! and the blocks and tickets they trade.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use alloy_consensus::{
    Header,
    proofs::{calculate_transaction_root, calculate_withdrawals_root},
};
use alloy_primitives::{Address, B128, B256, Bytes, Signature, U256};
use alloy_rpc_types_engine::{PayloadStatus, PayloadStatusEnum};
use alloy_signer_local::PrivateKeySigner;
use eez_control_rpc::compose::v1::{
    Answer, Frame, SubmitRefusal, SubmitReply, answer, compose_client::ComposeClient, frame,
    submit_reply,
};
use eez_driver::{
    BlockBuilder, BlockCommitterHandle, BuiltBlock, DriverError, DriverResult, SlotKind,
};
use eez_engine::EezEngineTypes;
use eez_primitives::{Block, BlockBody, EezTxEnvelope};
use eez_seq_sig::{Envelope, HeadDomain, HeadSigner};
use reth_engine_primitives::{BeaconEngineMessage, ConsensusEngineHandle, OnForkChoiceUpdated};
use reth_payload_builder::PayloadBuilderHandle;
use reth_primitives_traits::{SealedBlock, SealedHeader};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tonic::{Streaming, transport::Channel};

use crate::secret::Secret;
use crate::sessions::Standing;
use crate::{ComposeConfig, ComposeServer, RemoteComposers, Ticket};

pub(crate) const WAIT: Duration = Duration::from_secs(10);

/// The beneficiary of the tests' blocks.
pub(crate) const FEE_RECIPIENT: Address = Address::repeat_byte(0xfe);

/// The gas limit of [`chain_spec`]'s genesis and so of every L2 block.
pub(crate) const GAS_LIMIT: u64 = 30_000_000;

const GENESIS_TS: u64 = 1_700_000_000;

/// A signer epoch in the past, as a real signer's start time is.
const EPOCH_MS: u64 = 1_700_000_000_000;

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

pub(crate) fn user_tx(nonce: u64) -> EezTxEnvelope {
    let tx = alloy_consensus::TxLegacy {
        nonce,
        ..Default::default()
    };
    EezTxEnvelope::Ethereum(
        alloy_consensus::Signed::new_unhashed(tx, Signature::test_signature()).into(),
    )
}

/// A system tx with `input`.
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
    /// SYNCING: reth has not validated the block yet.
    Syncing,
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
                    let status = match self.answers.lock().unwrap().pop_front() {
                        Some(NewPayloadAnswer::Invalid(validation_error)) => {
                            Ok(PayloadStatus::from_status(PayloadStatusEnum::Invalid {
                                validation_error,
                            }))
                        }
                        Some(NewPayloadAnswer::Syncing) => {
                            Ok(PayloadStatus::from_status(PayloadStatusEnum::Syncing))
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

/// A sequencer's builder, server and head store on a loopback port.
pub(crate) struct Sequencer {
    pub(crate) url: String,
    pub(crate) composer: RemoteComposers,
    /// The engine behind `committer`.
    pub(crate) engine: Engine,
    /// Imports the blocks; its head is `chain(2)[1]`.
    pub(crate) committer: BlockCommitterHandle<EezEngineTypes>,
    pub(crate) heads: watch::Sender<Option<Envelope>>,
    pub(crate) signer: HeadSigner,
}

impl Sequencer {
    pub(crate) async fn start(timeout: Duration) -> Self {
        let signer = signer(key(1), config().head_domain());
        let (heads, receiver) = watch::channel(None);
        let (engine, committer) = Engine::committer(&chain(2)[1].clone_sealed_header());
        let composer =
            RemoteComposers::new(config().rollup_id, chain_spec(), committer.clone(), timeout);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = ComposeServer::new(config(), signer.address(), receiver, composer.clone());
        tokio::spawn(async move { server.serve(listener).await.unwrap() });
        Self {
            url,
            composer,
            engine,
            committer,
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

    /// Whether the composer process with `byte`'s secret is struck for the
    /// ticket after `ticket`.
    pub(crate) fn struck(&self, byte: u8, ticket: &Ticket) -> bool {
        let state = self.composer.lock();
        let standing = state
            .sessions
            .standing(secret(byte).instance(), ticket.id + 1);
        standing == Standing::Struck
    }

    /// Whether the composer process with `byte`'s secret is behind.
    pub(crate) fn behind(&self, byte: u8) -> bool {
        let state = self.composer.lock();
        state.sessions.get(secret(byte).instance()).unwrap().behind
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
