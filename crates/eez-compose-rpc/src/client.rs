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

/// Wait after a welcomed subscription ends, and after a first round of the
/// addresses without a welcome; it doubles after each further round up to
/// [`RECONNECT_MAX`] and starts over at the next welcome.
pub(crate) const RECONNECT_MIN: Duration = Duration::from_millis(250);
const RECONNECT_MAX: Duration = Duration::from_secs(5);

/// Time-box for one try to reach its welcome: the connect, the handshake and
/// the first frame, so a member that never answers does not hold up the round.
const WELCOME_TIMEOUT: Duration = Duration::from_secs(5);

/// Time-box for each step of one connect: the TCP connect and, with mutual
/// TLS, the handshake.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Time-box for one `Blocks` call.
const BLOCKS_TIMEOUT: Duration = Duration::from_secs(5);

/// Time-box for one `Submit` call.
const SUBMIT_TIMEOUT: Duration = Duration::from_secs(2);

/// The sequencer refused this composer's config, or welcomed it with another
/// version, rollup or signer: the last refusal, once every listed member's
/// latest try ended in one. No retry can fix it.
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

/// A composer's link to the sequencer whose chain it follows, or to the
/// leading member of replicated sequencers: [`Self::follow`] feeds the
/// sequencer's verified signed heads to the unsafe-head follower and its
/// tickets, outcome and dispose frames to the block producer,
/// [`Self::submit`] answers a ticket, and the client is the follower's
/// [`BlockSource`].
#[derive(Clone, Debug)]
pub struct SequencerClient {
    /// The sequencer's address, or each member's, in the order
    /// [`Self::follow`] tries them.
    members: Arc<[Member]>,
    /// The latest welcome; answers and block requests go to its member.
    welcomed: Arc<std::sync::Mutex<Option<Welcome>>>,
    config: ComposeConfig,
    sequencer: Address,
    /// Chosen at random when this process starts; it proves this process's
    /// session to the sequencer.
    secret: Secret,
    /// This composer's name in the sequencer's logs; empty, the sequencer
    /// names it after its instance.
    name: String,
}

/// One sequencer address and its channel, which connects on first use and
/// again after each loss.
#[derive(Clone, Debug)]
struct Member {
    url: String,
    security: LinkSecurity,
    rpc: ComposeClient<Channel>,
}

/// A welcome: the member it came from and the sequencer process it named.
#[derive(Clone, Copy, Debug)]
struct Welcome {
    member: usize,
    process: B128,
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

    fn latest_welcome(&self) -> Option<Welcome> {
        *self.welcomed.lock().expect("welcome lock poisoned")
    }

    /// The member of the latest welcome; the first member before any.
    fn followed(&self) -> &Member {
        let member = self.latest_welcome().map_or(0, |welcome| welcome.member);
        &self.members[member]
    }

    /// A client of the sequencer at `members`, one address, or each member's
    /// of replicated sequencers, whose heads `sequencer` signs. Each member's
    /// channel connects on first use. Its name in the sequencer's logs is the
    /// first four bytes of its instance, in hex.
    ///
    /// # Panics
    ///
    /// `members` is empty.
    pub fn new(members: &[SequencerEndpoint], sequencer: Address, config: ComposeConfig) -> Self {
        assert!(!members.is_empty(), "a composer needs a sequencer address");
        let members = members
            .iter()
            .map(|endpoint| Member {
                url: endpoint.url.clone(),
                security: endpoint.security,
                rpc: Self::connect(&endpoint.endpoint),
            })
            .collect();
        Self {
            members,
            welcomed: Arc::default(),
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

    /// Records a welcome from sequencer process `process` at the first member,
    /// as a subscription does, for tests that hand tickets over without one.
    #[cfg(test)]
    pub(crate) fn welcomed_by(&self, process: B128) {
        *self.welcomed.lock().expect("welcome lock poisoned") =
            Some(Welcome { member: 0, process });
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
    /// logged at WARN. It tries the addresses in their order, starting with
    /// the first: a try that ends before the welcome moves to the next address
    /// at once, a whole round without a welcome waits [`RECONNECT_MIN`]
    /// doubling to [`RECONNECT_MAX`], and a welcomed subscription that ends
    /// waits [`RECONNECT_MIN`] before the next address. A member that refuses
    /// this composer's config, or welcomes it with another version, rollup or
    /// signer, is logged at ERROR and counts as a try that ended before the
    /// welcome. Each move to another address is logged at INFO. Returns,
    /// logged, once `heads` or `requests` is closed: nothing takes what the
    /// sequencer sends any more.
    ///
    /// # Errors
    ///
    /// [`Refused`], the latest refusal, once a whole round of the members
    /// met one and no welcome. A standby's `UNAVAILABLE` is no refusal.
    pub async fn follow(
        &self,
        heads: mpsc::Sender<VerifiedHead>,
        requests: mpsc::Sender<Request>,
        newest: Arc<NewestTicket>,
    ) -> Result<(), Refused> {
        let mut validator = Validator::new(self.config.head_domain(), self.sequencer);
        let mut member = 0;
        let mut retry_in = RECONNECT_MIN;
        // Tries of this round that ended before a welcome.
        let mut unwelcomed = 0;
        // The latest refusal of this round. A standby's `UNAVAILABLE`, like
        // any lost link, neither counts as one nor clears it.
        let mut refusal = None;
        loop {
            let url = &self.members[member].url;
            let (error, welcomed) = match self
                .subscribe(member, &mut validator, &heads, &requests, &newest)
                .await
            {
                Ended::Closed => {
                    event!(
                        name: "eez.composer.sequencer.follow_ended",
                        Level::ERROR,
                        event_name = "eez.composer.sequencer.follow_ended",
                        %url,
                        "the unsafe-head follower or the block producer stopped taking what the sequencer sends; no longer following it",
                    );
                    return Ok(());
                }
                Ended::Refused(reason) => {
                    event!(
                        name: "eez.composer.sequencer.refused",
                        Level::ERROR,
                        event_name = "eez.composer.sequencer.refused",
                        %url,
                        %reason,
                        "the sequencer at {{url}} refused this composer: {{reason}}",
                    );
                    refusal = Some(Refused {
                        url: url.clone(),
                        reason: reason.clone(),
                    });
                    (reason, false)
                }
                Ended::Lost { error, welcomed } => (error, welcomed),
            };
            if welcomed {
                retry_in = RECONNECT_MIN;
                unwelcomed = 0;
                refusal = None;
            } else {
                unwelcomed += 1;
            }
            // A whole round without a welcome that met a refusal ends it.
            if unwelcomed == self.members.len()
                && let Some(refused) = refusal.take()
            {
                return Err(refused);
            }
            let wait = if welcomed || unwelcomed == self.members.len() {
                unwelcomed = 0;
                let wait = retry_in;
                retry_in = (retry_in * 2).min(RECONNECT_MAX);
                wait
            } else {
                Duration::ZERO
            };
            let next = (member + 1) % self.members.len();
            let next_url = &self.members[next].url;
            event!(
                name: "eez.composer.sequencer.disconnected",
                Level::WARN,
                event_name = "eez.composer.sequencer.disconnected",
                %url,
                %error,
                next = %next_url,
                retry_in_ms = wait.as_millis() as u64,
                "no subscription to the sequencer at {{url}}: {{error}}; trying {{next}} in {{retry_in_ms}} ms",
            );
            tokio::time::sleep(wait).await;
            if next != member {
                event!(
                    name: "eez.composer.sequencer.member_changed",
                    Level::INFO,
                    event_name = "eez.composer.sequencer.member_changed",
                    from = %url,
                    to = %next_url,
                    "moved from the sequencer at {{from}} to the one at {{to}}",
                );
            }
            member = next;
        }
    }

    /// Answers a ticket, with this process's secret, through the member whose
    /// latest welcome named the ticket's sequencer process. Tickets belong to
    /// a session, so an answer to a ticket of any other process is not sent.
    ///
    /// # Errors
    ///
    /// The latest welcome named another sequencer process than the ticket,
    /// or the call fails or gets no reply within two seconds.
    pub async fn submit(&self, mut answer: Answer) -> Result<SubmitReply, Status> {
        let welcome = self
            .latest_welcome()
            .filter(|welcome| welcome.process.as_slice() == answer.sequencer_instance);
        let Some(welcome) = welcome else {
            return Err(Status::aborted(
                "the sequencer process that issued the ticket no longer serves this composer; the answer is not sent",
            ));
        };
        answer.secret = self.secret.to_vec();
        let mut rpc = self.members[welcome.member].rpc.clone();
        tokio::time::timeout(SUBMIT_TIMEOUT, rpc.submit(answer))
            .await
            .map_err(|_| {
                Status::deadline_exceeded(format!("Submit gave no reply within {SUBMIT_TIMEOUT:?}"))
            })?
            .map(tonic::Response::into_inner)
    }

    /// One subscription to `member`, from the handshake until it ends.
    async fn subscribe(
        &self,
        member: usize,
        validator: &mut Validator,
        heads: &mpsc::Sender<VerifiedHead>,
        requests: &mpsc::Sender<Request>,
        newest: &NewestTicket,
    ) -> Ended {
        let lost = |status: Status, welcomed: bool| Ended::Lost {
            error: with_sources(&status),
            welcomed,
        };
        let Member { url, security, rpc } = &self.members[member];
        let mut rpc = rpc.clone();
        let welcomed = tokio::time::timeout(WELCOME_TIMEOUT, async {
            let mut stream = match rpc
                .subscribe(SubscribeRequest {
                    name: self.name.clone(),
                    ..self.config.subscribe_request(self.secret)
                })
                .await
            {
                Ok(response) => response.into_inner(),
                Err(status) if status.code() == Code::FailedPrecondition => {
                    return Err(Ended::Refused(status.message().to_owned()));
                }
                Err(status) => return Err(lost(status, false)),
            };
            match stream.message().await {
                Ok(Some(frame)) => self.check_welcome(frame).map(|process| (stream, process)),
                Ok(None) => Err(Ended::Lost {
                    error: "the stream ended before the welcome".into(),
                    welcomed: false,
                }),
                Err(status) => Err(lost(status, false)),
            }
        })
        .await;
        let (mut stream, sequencer) = match welcomed {
            Ok(Ok(welcomed)) => welcomed,
            Ok(Err(ended)) => return ended,
            Err(_) => {
                return Ended::Lost {
                    error: format!("no welcome within {WELCOME_TIMEOUT:?}"),
                    welcomed: false,
                };
            }
        };
        *self.welcomed.lock().expect("welcome lock poisoned") = Some(Welcome {
            member,
            process: sequencer,
        });
        event!(
            name: "eez.composer.sequencer.connected",
            Level::INFO,
            event_name = "eez.composer.sequencer.connected",
            %url,
            sequencer = %self.sequencer,
            sequencer_instance = %sequencer,
            instance = %self.instance(),
            link = %security,
            "subscribed to the signed heads of the sequencer at {{url}} over {{link}} as composer process {{instance}}",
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
                    if !self.pass_on(url, request, requests).await {
                        return Ended::Closed;
                    }
                    continue;
                }
                Some(frame::Kind::Dispose(dispose)) => {
                    let request =
                        Vec::<BatchDisposition>::from_wire(&dispose).map(Request::Dispose);
                    if !self.pass_on(url, request, requests).await {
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
                url,
                validator.check_composer(&bytes, SystemClock.now_unix_ms()),
                heads,
            ) {
                return Ended::Closed;
            }
        }
    }

    /// Passes an outcome or dispose frame from the sequencer at `url` to the block
    /// producer; logs a malformed one and skips it. False once the producer is
    /// gone.
    async fn pass_on(
        &self,
        url: &str,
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
                    %url,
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
                    %sequencer,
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

    /// Hands an accepted head from the sequencer at `url` to the follower and logs
    /// every other verdict; false once the follower is gone.
    fn forward(&self, url: &str, verdict: Verdict, heads: &mpsc::Sender<VerifiedHead>) -> bool {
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
                %url,
                ?observation,
                "signed head not followed: {{observation}}",
            ),
            Verdict::Reject(reason) => event!(
                name: "eez.composer.sequencer.head_rejected",
                Level::WARN,
                event_name = "eez.composer.sequencer.head_rejected",
                %url,
                %reason,
                "signed head rejected: {{reason}}",
            ),
        }
        true
    }
}

/// Asks the member of the latest welcome, whose heads the follower has.
impl BlockSource for SequencerClient {
    async fn blocks_back(
        &self,
        from: B256,
        count: u64,
    ) -> Result<Vec<SealedBlock<Block>>, FollowerError> {
        let member = self.followed();
        let source = |error: String| FollowerError::Source(format!("{}: {error}", member.url));
        let request = BlocksRequest {
            from_hash: from.to_vec(),
            count: Some(count),
        };
        let mut rpc = member.rpc.clone();
        let reply = tokio::time::timeout(BLOCKS_TIMEOUT, rpc.blocks(request))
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
