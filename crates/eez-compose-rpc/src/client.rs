//! The composer's side of `compose.v1`.

use std::{sync::Arc, time::Duration};

use alloy_primitives::{Address, B128, B256};
use eez_composer::BatchDisposition;
use eez_control_rpc::compose::v1::{
    Answer, BlocksRequest, Frame, SubmitReply, SubscribeRequest, compose_client::ComposeClient,
    frame,
};
use eez_control_rpc::presence::{self, WireError, address, required};
use eez_follower::{BlockSource, FollowerError};
use eez_p2p::{Validator, Verdict};
use eez_primitives::Block;
use eez_seq_sig::{Observation, VerifiedHead};
use eez_timing::{Clock as _, SystemClock};
use reth_primitives_traits::SealedBlock;
use tokio::{
    sync::{mpsc, mpsc::error::TrySendError},
    time::Instant,
};
use tonic::{
    Code, Status,
    transport::{Channel, Endpoint},
};
use tracing::{Level, event};

use crate::config::describe;
use crate::newest_ticket::{NewestTicket, superseded};
use crate::secret::Secret;
use crate::wire::{TicketOutcome, Wire};
use crate::{
    COMPOSE_VERSION, ClientTls, ComposeConfig, KEEPALIVE_INTERVAL, KEEPALIVE_TIMEOUT, LinkSecurity,
    MAX_MESSAGE_BYTES, Mismatch, Ticket,
};

/// Wait before the first resubscription; it doubles up to [`RECONNECT_MAX`]
/// and starts over after a subscription the sequencer welcomed.
const RECONNECT_MIN: Duration = Duration::from_millis(250);
const RECONNECT_MAX: Duration = Duration::from_secs(5);

/// Time-box for each step of one connect: the TCP connect and, with mutual
/// TLS, the handshake.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Time-box for one `Blocks` call.
const BLOCKS_TIMEOUT: Duration = Duration::from_secs(5);

/// Time-box for one `Submit` call.
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(2);

/// The sequencer refused this composer's config, or welcomed it with another
/// version, rollup or signer. No retry can fix it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the sequencer at {url} refused this composer: {reason}")]
pub struct Refused {
    pub url: String,
    pub reason: String,
}

/// The sequencer a composer dials: an `http` URL in plaintext, an `https`
/// URL with mutual TLS.
#[derive(Clone, Debug)]
pub struct SequencerEndpoint {
    url: String,
    endpoint: Endpoint,
    security: LinkSecurity,
}

/// A sequencer URL and TLS settings that do not go together.
#[derive(Debug, thiserror::Error)]
pub enum EndpointError {
    #[error("not a URI: {0}")]
    Uri(tonic::transport::Error),
    #[error("the scheme is {0:?}; it must be http or https")]
    Scheme(Option<String>),
    #[error("the URL is https, but no TLS files are set")]
    HttpsWithoutTls,
    #[error("TLS files are set, but the URL is http; mutual TLS needs https")]
    TlsWithoutHttps,
    #[error("TLS: {0}")]
    Tls(tonic::transport::Error),
}

impl SequencerEndpoint {
    /// The sequencer at `url`, dialled with `tls` when it is set. Nothing is
    /// connected yet.
    ///
    /// # Errors
    ///
    /// `url` is not a URI, its scheme is neither `http` nor `https`, `https`
    /// comes without `tls` or `tls` without `https`, or tonic refuses `tls`.
    pub fn new(url: &str, tls: Option<&ClientTls>) -> Result<Self, EndpointError> {
        let endpoint = Endpoint::from_shared(url.to_owned())
            .map_err(EndpointError::Uri)?
            .connect_timeout(CONNECT_TIMEOUT)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true);
        let (endpoint, security) = match (endpoint.uri().scheme_str(), tls) {
            (Some("http"), None) => (endpoint, LinkSecurity::Plaintext),
            (Some("https"), Some(tls)) => (
                endpoint
                    .tls_config(tls.config().timeout(CONNECT_TIMEOUT))
                    .map_err(EndpointError::Tls)?,
                LinkSecurity::MutualTls,
            ),
            (Some("https"), None) => return Err(EndpointError::HttpsWithoutTls),
            (Some("http"), Some(_)) => return Err(EndpointError::TlsWithoutHttps),
            (scheme, _) => return Err(EndpointError::Scheme(scheme.map(str::to_owned))),
        };
        Ok(Self {
            url: url.to_owned(),
            endpoint,
            security,
        })
    }

    pub fn security(&self) -> LinkSecurity {
        self.security
    }
}

/// A composer's link to the sequencer whose chain it follows: [`Self::follow`]
/// feeds the sequencer's verified signed heads to the unsafe-head follower and
/// its tickets, outcome and dispose frames to the block producer,
/// [`Self::submit`] answers a ticket, and the client is the follower's
/// [`BlockSource`].
#[derive(Clone, Debug)]
pub struct SequencerClient {
    url: String,
    endpoint: Endpoint,
    security: LinkSecurity,
    rpc: Arc<std::sync::RwLock<ComposeClient<Channel>>>,
    config: ComposeConfig,
    sequencer: Address,
    /// Chosen at random when this process starts; it proves this process's
    /// session to the sequencer.
    secret: Secret,
    /// This composer's name in the sequencer's logs; empty, the sequencer
    /// names it after its instance.
    name: String,
}

/// An outcome or dispose frame for the block producer, in the order the
/// client took them from the sequencer. Tickets do not come this way: the
/// client puts each in a [`NewestTicket`].
#[derive(Debug)]
pub enum Request {
    /// What became of the answer to a Sync ticket.
    Outcome(TicketOutcome),
    /// Recovery's charges on held txs.
    Dispose(Vec<BatchDisposition>),
}

/// How one subscription ended.
#[derive(Debug)]
enum Ended {
    /// The connection, its TLS handshake or the stream failed; subscribing
    /// again can work.
    Lost { error: String, welcomed: bool },
    /// The sequencer refused this composer.
    Refused(String),
    /// The follower no longer takes heads, or the block producer is gone.
    Closed,
}

impl SequencerClient {
    fn connect(endpoint: &Endpoint) -> ComposeClient<Channel> {
        ComposeClient::new(endpoint.connect_lazy())
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
    }

    fn rpc(&self) -> ComposeClient<Channel> {
        self.rpc
            .read()
            .expect("compose client lock poisoned")
            .clone()
    }

    /// A client of the sequencer at `endpoint`, whose heads `sequencer`
    /// signs. It connects on first use. Its name in the sequencer's logs is
    /// the first four bytes of its instance, in hex.
    pub fn new(endpoint: &SequencerEndpoint, sequencer: Address, config: ComposeConfig) -> Self {
        Self {
            url: endpoint.url.clone(),
            endpoint: endpoint.endpoint.clone(),
            security: endpoint.security,
            rpc: Arc::new(std::sync::RwLock::new(Self::connect(&endpoint.endpoint))),
            config,
            sequencer,
            secret: Secret::random(),
            name: String::new(),
        }
    }

    /// This composer process as its sequencer knows it.
    pub(crate) fn instance(&self) -> B128 {
        self.secret.instance()
    }

    /// This client, named `name` in the sequencer's logs.
    #[must_use]
    pub fn with_name(mut self, name: String) -> Self {
        self.name = name;
        self
    }

    /// Feeds the sequencer's heads into `heads` once each passes the p2p
    /// overlay's validator, its tickets into `newest`, each in place of the
    /// one the block producer has not taken, and its outcome and dispose
    /// frames into `requests`, and subscribes again after every lost
    /// connection, failed TLS handshake or stream the sequencer ends, each
    /// logged at WARN. Returns, logged, once `heads` or `requests` is closed:
    /// nothing takes what the sequencer sends any more.
    ///
    /// # Errors
    ///
    /// [`Refused`] when the sequencer refuses this composer's config, or
    /// welcomes it with another version, rollup or signer.
    pub async fn follow(
        &self,
        heads: mpsc::Sender<VerifiedHead>,
        requests: mpsc::Sender<Request>,
        newest: Arc<NewestTicket>,
    ) -> Result<(), Refused> {
        let mut validator = Validator::new(self.config.head_domain(), self.sequencer);
        let mut retry_in = RECONNECT_MIN;
        loop {
            match self
                .subscribe(&mut validator, &heads, &requests, &newest)
                .await
            {
                Ended::Closed => {
                    event!(
                        name: "eez.composer.sequencer.follow_ended",
                        Level::ERROR,
                        event_name = "eez.composer.sequencer.follow_ended",
                        url = %self.url,
                        "the unsafe-head follower or the block producer stopped taking what the sequencer sends; no longer following it",
                    );
                    return Ok(());
                }
                Ended::Refused(reason) => {
                    event!(
                        name: "eez.composer.sequencer.refused",
                        Level::ERROR,
                        event_name = "eez.composer.sequencer.refused",
                        url = %self.url,
                        %reason,
                        "the sequencer refused this composer: {{reason}}",
                    );
                    return Err(Refused {
                        url: self.url.clone(),
                        reason,
                    });
                }
                Ended::Lost { error, welcomed } => {
                    if welcomed {
                        retry_in = RECONNECT_MIN;
                    }
                    event!(
                        name: "eez.composer.sequencer.disconnected",
                        Level::WARN,
                        event_name = "eez.composer.sequencer.disconnected",
                        url = %self.url,
                        %error,
                        retry_in_ms = retry_in.as_millis() as u64,
                        "no subscription to the sequencer: {{error}}; retrying",
                    );
                }
            }
            tokio::time::sleep(retry_in).await;
            retry_in = (retry_in * 2).min(RECONNECT_MAX);
        }
    }

    /// Answers a ticket, with this process's secret.
    ///
    /// # Errors
    ///
    /// The call fails or gets no reply within two seconds.
    pub async fn submit(&self, mut answer: Answer) -> Result<SubmitReply, Status> {
        answer.secret = self.secret.to_vec();
        tokio::time::timeout(SUBMIT_TIMEOUT, self.rpc().submit(answer))
            .await
            .map_err(|_| {
                Status::deadline_exceeded(format!("Submit gave no reply within {SUBMIT_TIMEOUT:?}"))
            })?
            .map(tonic::Response::into_inner)
    }

    /// One subscription, from the handshake until it ends.
    async fn subscribe(
        &self,
        validator: &mut Validator,
        heads: &mpsc::Sender<VerifiedHead>,
        requests: &mpsc::Sender<Request>,
        newest: &NewestTicket,
    ) -> Ended {
        let lost = |status: Status, welcomed: bool| Ended::Lost {
            error: with_sources(&status),
            welcomed,
        };
        // A TCP proxy can leave an HTTP/2 channel pinned to the old leader.
        // Move submit and backfill onto each new subscription's channel.
        let mut rpc = Self::connect(&self.endpoint);
        *self.rpc.write().expect("compose client lock poisoned") = rpc.clone();
        let mut stream = match rpc
            .subscribe(SubscribeRequest {
                name: self.name.clone(),
                ..self.config.subscribe_request(self.secret)
            })
            .await
        {
            Ok(response) => response.into_inner(),
            Err(status) if status.code() == Code::FailedPrecondition => {
                return Ended::Refused(status.message().to_owned());
            }
            Err(status) => return lost(status, false),
        };
        let sequencer = match stream.message().await {
            Ok(Some(frame)) => match self.check_welcome(frame) {
                Ok(sequencer) => sequencer,
                Err(ended) => return ended,
            },
            Ok(None) => {
                return Ended::Lost {
                    error: "the stream ended before the welcome".into(),
                    welcomed: false,
                };
            }
            Err(status) => return lost(status, false),
        };
        event!(
            name: "eez.composer.sequencer.connected",
            Level::INFO,
            event_name = "eez.composer.sequencer.connected",
            url = %self.url,
            sequencer = %self.sequencer,
            sequencer_instance = %sequencer,
            instance = %self.instance(),
            link = %self.security,
            "subscribed to the sequencer's signed heads over {{link}} as composer process {{instance}}",
        );
        loop {
            let frame = match stream.message().await {
                Ok(Some(frame)) => frame,
                Ok(None) => {
                    return Ended::Lost {
                        error: "the sequencer ended the stream".into(),
                        welcomed: true,
                    };
                }
                Err(status) => return lost(status, true),
            };
            if frame.rollup_id != Some(self.config.rollup_id) {
                return Ended::Lost {
                    error: format!("a frame for rollup {:?}", frame.rollup_id),
                    welcomed: true,
                };
            }
            let bytes = match frame.kind {
                Some(frame::Kind::Head(bytes)) => bytes,
                Some(frame::Kind::Ticket(ticket)) => {
                    let received = Instant::now();
                    if !self.hand_over(sequencer, &ticket, received, requests, newest) {
                        return Ended::Closed;
                    }
                    continue;
                }
                Some(frame::Kind::Outcome(outcome)) => {
                    let request = TicketOutcome::from_wire(&outcome).map(Request::Outcome);
                    if !self.pass_on(request, requests).await {
                        return Ended::Closed;
                    }
                    continue;
                }
                Some(frame::Kind::Dispose(dispose)) => {
                    let request =
                        Vec::<BatchDisposition>::from_wire(&dispose).map(Request::Dispose);
                    if !self.pass_on(request, requests).await {
                        return Ended::Closed;
                    }
                    continue;
                }
                Some(frame::Kind::Welcome(_)) => {
                    return Ended::Lost {
                        error: "a second welcome".into(),
                        welcomed: true,
                    };
                }
                None => {
                    return Ended::Lost {
                        error: "a frame without a kind".into(),
                        welcomed: true,
                    };
                }
            };
            if !self.forward(
                validator.check_composer(&bytes, SystemClock.now_unix_ms()),
                heads,
            ) {
                return Ended::Closed;
            }
        }
    }

    /// Passes an outcome or dispose frame to the block producer; logs a
    /// malformed one and skips it. False once the producer is gone.
    async fn pass_on(
        &self,
        request: Result<Request, WireError>,
        requests: &mpsc::Sender<Request>,
    ) -> bool {
        match request {
            Ok(request) => requests.send(request).await.is_ok(),
            Err(error) => {
                event!(
                    name: "eez.composer.sequencer.frame_malformed",
                    Level::ERROR,
                    event_name = "eez.composer.sequencer.frame_malformed",
                    url = %self.url,
                    %error,
                    "an outcome or dispose frame is malformed and is skipped: {{error}}",
                );
                true
            }
        }
    }

    /// The first frame must welcome this composer as its version, rollup and
    /// signer; returns the sequencer process it comes from.
    fn check_welcome(&self, frame: Frame) -> Result<B128, Ended> {
        let malformed = |error: WireError| Ended::Lost {
            error: format!("malformed welcome: {error}"),
            welcomed: false,
        };
        let Some(frame::Kind::Welcome(welcome)) = frame.kind else {
            return Err(Ended::Lost {
                error: "the first frame is not a welcome".into(),
                welcomed: false,
            });
        };
        let rollup_id = required(frame.rollup_id, "rollup_id").map_err(malformed)?;
        let version = required(welcome.version, "version").map_err(malformed)?;
        let sequencer = address(&welcome.sequencer, "sequencer").map_err(malformed)?;
        let process = presence::instance(&welcome.instance, "instance").map_err(malformed)?;
        let mismatches: Vec<Mismatch> = [
            Mismatch::of("version", COMPOSE_VERSION, version),
            Mismatch::of("rollup_id", self.config.rollup_id, rollup_id),
            Mismatch::of("sequencer", self.sequencer, sequencer),
        ]
        .into_iter()
        .flatten()
        .collect();
        if mismatches.is_empty() {
            Ok(process)
        } else {
            Err(Ended::Refused(describe(&mismatches)))
        }
    }

    /// Puts a ticket of sequencer process `sequencer`, `received` at this
    /// process, in `newest` for the block producer, and logs the ticket it
    /// takes the place of as superseded; logs a malformed one and drops it.
    /// False once the producer is gone: nothing takes from `requests`.
    pub(crate) fn hand_over(
        &self,
        sequencer: B128,
        ticket: &eez_control_rpc::compose::v1::Ticket,
        received: Instant,
        requests: &mpsc::Sender<Request>,
        newest: &NewestTicket,
    ) -> bool {
        if requests.is_closed() {
            return false;
        }
        let checked = Ticket::from_wire(sequencer, ticket).and_then(|(ticket, time_left)| {
            let deadline = received
                .checked_add(time_left)
                .ok_or_else(|| WireError::Invalid {
                    field: "time_left_ms",
                    reason: format!("{time_left:?} is past the end of this process's clock"),
                })?;
            Ok((ticket, deadline))
        });
        let (ticket, deadline) = match checked {
            Ok(checked) => checked,
            Err(error) => {
                event!(
                    name: "eez.composer.ticket.malformed",
                    Level::WARN,
                    event_name = "eez.composer.ticket.malformed",
                    url = %self.url,
                    id = ?ticket.id,
                    %error,
                    "dropped a malformed ticket: {{error}}",
                );
                return true;
            }
        };
        let id = ticket.id;
        if let Some(untaken) = newest.put(ticket, deadline) {
            superseded(&untaken, id);
        }
        true
    }

    /// Hands an accepted head to the follower and logs every other verdict;
    /// false once the follower is gone.
    fn forward(&self, verdict: Verdict, heads: &mpsc::Sender<VerifiedHead>) -> bool {
        match verdict {
            Verdict::Accept(head) => match heads.try_send(*head) {
                Ok(()) => {}
                Err(TrySendError::Full(head)) => event!(
                    name: "eez.composer.sequencer.head_dropped",
                    Level::WARN,
                    event_name = "eez.composer.sequencer.head_dropped",
                    number = head.claim.number,
                    counter = head.claim.counter,
                    "the follower's head queue is full; dropped head {{number}}",
                ),
                Err(TrySendError::Closed(_)) => return false,
            },
            // The sequencer resends its current head on every subscription.
            Verdict::Ignore(Observation::Duplicate) => event!(
                name: "eez.composer.sequencer.head_duplicate",
                Level::DEBUG,
                "head already followed",
            ),
            Verdict::Ignore(observation) => event!(
                name: "eez.composer.sequencer.head_ignored",
                Level::WARN,
                event_name = "eez.composer.sequencer.head_ignored",
                url = %self.url,
                ?observation,
                "signed head not followed: {{observation}}",
            ),
            Verdict::Reject(reason) => event!(
                name: "eez.composer.sequencer.head_rejected",
                Level::WARN,
                event_name = "eez.composer.sequencer.head_rejected",
                url = %self.url,
                %reason,
                "signed head rejected: {{reason}}",
            ),
        }
        true
    }
}

impl BlockSource for SequencerClient {
    async fn blocks_back(
        &self,
        from: B256,
        count: u64,
    ) -> Result<Vec<SealedBlock<Block>>, FollowerError> {
        let source = |error: String| FollowerError::Source(format!("{}: {error}", self.url));
        let request = BlocksRequest {
            from_hash: from.to_vec(),
            count: Some(count),
        };
        let reply = tokio::time::timeout(BLOCKS_TIMEOUT, self.rpc().blocks(request))
            .await
            .map_err(|_| source(format!("Blocks gave no answer within {BLOCKS_TIMEOUT:?}")))?
            .map_err(|status| source(format!("Blocks: {status}")))?
            .into_inner();
        linked_blocks(from, &reply.blocks).map_err(source)
    }
}

/// `error` followed by each error under it, so a failed TLS handshake names
/// rustls's reason.
pub(crate) fn with_sources(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(error) = source {
        text = format!("{text}: {error}");
        source = error.source();
    }
    text
}

/// Decodes blocks that run from `from` down through parent hashes, newest first.
fn linked_blocks(from: B256, blocks: &[Vec<u8>]) -> Result<Vec<SealedBlock<Block>>, String> {
    let mut expected = from;
    blocks
        .iter()
        .map(|rlp| {
            let block = eez_seq_sig::decode_block(rlp)
                .map_err(|e| format!("block where {expected} was expected: {e}"))?;
            if block.hash() != expected {
                return Err(format!("asked for block {expected}, got {}", block.hash()));
            }
            expected = block.parent_hash;
            Ok(block)
        })
        .collect()
}
