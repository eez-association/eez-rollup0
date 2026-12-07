//! The composer's side of `compose.v1`.

use std::time::Duration;

use alloy_primitives::{Address, B128, B256};
use eez_composer::BatchDisposition;
use eez_control_rpc::compose::v1::{
    Acknowledgement, Answer, BlocksRequest, Frame, SubmitReply, SubscribeRequest,
    compose_client::ComposeClient, frame,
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

/// The sequencer refused this composer: its config, or this process, which
/// left too many outcome and dispose frames unacknowledged; or it welcomed it
/// with another version, rollup or signer. No retry can fix it.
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
/// [`Self::submit`] answers a ticket, [`Self::acknowledge`] the frames the
/// producer applied, and the client is the follower's [`BlockSource`].
#[derive(Clone, Debug)]
pub struct SequencerClient {
    url: String,
    security: LinkSecurity,
    rpc: ComposeClient<Channel>,
    config: ComposeConfig,
    sequencer: Address,
    /// Chosen at random when this process starts; it proves this process's
    /// session to the sequencer.
    secret: Secret,
    /// This composer's name in the sequencer's logs; empty, the sequencer
    /// names it after its instance.
    name: String,
}

/// What the sequencer asks of the block producer, in the order it sent it.
#[derive(Debug)]
pub enum Request {
    /// Build or compose a ticket's block, answering by `deadline`: the time
    /// left the ticket named, counted on this process's clock from when it
    /// arrived.
    Ticket { ticket: Ticket, deadline: Instant },
    /// What became of the answer to a Sync ticket.
    Outcome {
        frame: FrameNumber,
        outcome: TicketOutcome,
    },
    /// Recovery's decisions on held txs.
    Dispose {
        frame: FrameNumber,
        dispositions: Vec<BatchDisposition>,
    },
    /// The sequencer sent `frame` again, the last frame this process took:
    /// acknowledge it again once it is applied.
    Resent { frame: FrameNumber },
    /// Another sequencer process took the place of the last one, or the same
    /// one numbers this process's frames afresh: nothing it sends says what
    /// became of what this process holds in flight.
    Restarted { reason: String },
}

/// An outcome or dispose frame's sequence number, within the numbering of
/// the sequencer process that sent it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameNumber {
    pub sequencer_instance: B128,
    pub numbering: u64,
    pub seq: u64,
}

/// How far this client got in the frame numbering of one sequencer process:
/// the outcome and dispose frames it took from that numbering.
#[derive(Debug, Default)]
struct FramePosition {
    sequencer: Option<B128>,
    numbering: u64,
    /// The last sequence number taken.
    through: u64,
}

impl FramePosition {
    /// Takes frames numbered in `numbering` from sequencer process
    /// `sequencer`, counting from 1 unless they are the numbering it took
    /// last. Returns what the block producer must hear first when another
    /// process took the place of the last one, or the same one numbers this
    /// process's frames afresh.
    fn follow(&mut self, sequencer: B128, numbering: u64) -> Option<Request> {
        let reason = match self.sequencer {
            None => None,
            Some(previous) if previous != sequencer => Some(format!(
                "sequencer process {sequencer} took the place of {previous}"
            )),
            Some(_) if self.numbering != numbering => Some(format!(
                "sequencer process {sequencer} numbers this process's frames afresh in numbering {numbering}; frames of numbering {} after {} are lost",
                self.numbering, self.through
            )),
            Some(_) => return None,
        };
        *self = Self {
            sequencer: Some(sequencer),
            numbering,
            through: 0,
        };
        reason.map(|reason| Request::Restarted { reason })
    }
}

/// How one subscription ended.
#[derive(Debug)]
enum Ended {
    /// The connection, its TLS handshake or the stream failed; subscribing
    /// again can work.
    Lost { error: String, welcomed: bool },
    /// The sequencer refused this composer.
    Refused(String),
    /// The follower no longer takes heads, or the producer tickets.
    Closed,
}

impl SequencerClient {
    /// A client of the sequencer at `endpoint`, whose heads `sequencer`
    /// signs. It connects on first use. Its name in the sequencer's logs is
    /// the first four bytes of its instance, in hex.
    pub fn new(endpoint: &SequencerEndpoint, sequencer: Address, config: ComposeConfig) -> Self {
        let rpc = ComposeClient::new(endpoint.endpoint.connect_lazy())
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Self {
            url: endpoint.url.clone(),
            security: endpoint.security,
            rpc,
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
    /// overlay's validator, and its tickets, outcome and dispose frames into
    /// `requests`, and subscribes again after every lost connection, failed
    /// TLS handshake or stream the sequencer ends, each logged at WARN. A
    /// frame the sequencer sends again is passed on once.
    /// Returns, logged, once either is closed: nothing takes what the
    /// sequencer sends any more.
    ///
    /// # Errors
    ///
    /// [`Refused`] when the sequencer refuses this composer's config, or
    /// welcomes it with another version, rollup or signer.
    pub async fn follow(
        &self,
        heads: mpsc::Sender<VerifiedHead>,
        requests: mpsc::Sender<Request>,
    ) -> Result<(), Refused> {
        let mut validator = Validator::new(self.config.head_domain(), self.sequencer);
        let mut retry_in = RECONNECT_MIN;
        let mut position = FramePosition::default();
        loop {
            match self
                .subscribe(&mut validator, &heads, &requests, &mut position)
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
        tokio::time::timeout(SUBMIT_TIMEOUT, self.rpc.clone().submit(answer))
            .await
            .map_err(|_| {
                Status::deadline_exceeded(format!("Submit gave no reply within {SUBMIT_TIMEOUT:?}"))
            })?
            .map(tonic::Response::into_inner)
    }

    /// Acknowledges every frame through `frame` the block producer applied.
    /// The sequencer refuses an acknowledgement of another process's or
    /// numbering's frames. A failed call is logged; the next acknowledgement
    /// covers it.
    pub async fn acknowledge(&self, frame: FrameNumber) {
        let request = Acknowledgement {
            through: Some(frame.seq),
            sequencer_instance: frame.sequencer_instance.to_vec(),
            numbering: Some(frame.numbering),
            secret: self.secret.to_vec(),
        };
        let result =
            tokio::time::timeout(SUBMIT_TIMEOUT, self.rpc.clone().acknowledge(request)).await;
        let error = match result {
            Ok(Ok(_)) => return,
            Ok(Err(status)) => status.to_string(),
            Err(_) => format!("no reply within {SUBMIT_TIMEOUT:?}"),
        };
        event!(
            name: "eez.composer.sequencer.acknowledge_failed",
            Level::WARN,
            event_name = "eez.composer.sequencer.acknowledge_failed",
            url = %self.url,
            seq = frame.seq,
            %error,
            "could not acknowledge frame {{seq}}: {{error}}",
        );
    }

    /// One subscription, from the handshake until it ends.
    async fn subscribe(
        &self,
        validator: &mut Validator,
        heads: &mpsc::Sender<VerifiedHead>,
        requests: &mpsc::Sender<Request>,
        position: &mut FramePosition,
    ) -> Ended {
        let lost = |status: Status, welcomed: bool| Ended::Lost {
            error: with_sources(&status),
            welcomed,
        };
        let mut stream = match self
            .rpc
            .clone()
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
        match stream.message().await {
            Ok(Some(frame)) => match self.check_welcome(frame) {
                Ok((sequencer, numbering)) => {
                    if let Some(restarted) = position.follow(sequencer, numbering)
                        && requests.send(restarted).await.is_err()
                    {
                        return Ended::Closed;
                    }
                }
                Err(ended) => return ended,
            },
            Ok(None) => {
                return Ended::Lost {
                    error: "the stream ended before the welcome".into(),
                    welcomed: false,
                };
            }
            Err(status) => return lost(status, false),
        }
        event!(
            name: "eez.composer.sequencer.connected",
            Level::INFO,
            event_name = "eez.composer.sequencer.connected",
            url = %self.url,
            sequencer = %self.sequencer,
            instance = %self.instance(),
            numbering = position.numbering,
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
                    let sequencer = position.sequencer.expect("a ticket follows the welcome");
                    if !self.hand_over(sequencer, &ticket, received, requests) {
                        return Ended::Closed;
                    }
                    continue;
                }
                Some(kind @ (frame::Kind::Outcome(_) | frame::Kind::Dispose(_))) => {
                    match self.take_frame(frame.seq, kind, position, requests).await {
                        Ok(()) => continue,
                        Err(ended) => return ended,
                    }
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
            if !self.forward(validator.check(&bytes, SystemClock.now_unix_ms()), heads) {
                return Ended::Closed;
            }
        }
    }

    /// Passes an outcome or dispose frame to the block producer once: a frame
    /// sent again is skipped, and acknowledged again when it is the last one
    /// taken; a missing one ends the subscription so the sequencer sends what
    /// is missing.
    async fn take_frame(
        &self,
        seq: Option<u64>,
        kind: frame::Kind,
        position: &mut FramePosition,
        requests: &mpsc::Sender<Request>,
    ) -> Result<(), Ended> {
        let lost = |error: String| Ended::Lost {
            error,
            welcomed: true,
        };
        let Some(seq) = seq.filter(|seq| *seq > 0) else {
            return Err(lost(format!(
                "an outcome or dispose frame numbered {seq:?}, not from 1"
            )));
        };
        let frame = FrameNumber {
            sequencer_instance: position.sequencer.expect("a frame follows the welcome"),
            numbering: position.numbering,
            seq,
        };
        if seq <= position.through {
            event!(
                name: "eez.composer.sequencer.frame_repeated",
                Level::DEBUG,
                seq,
                through = position.through,
                "skipped a frame already taken",
            );
            if seq == position.through && requests.send(Request::Resent { frame }).await.is_err() {
                return Err(Ended::Closed);
            }
            return Ok(());
        }
        if seq != position.through.saturating_add(1) {
            event!(
                name: "eez.composer.sequencer.frames_missing",
                Level::ERROR,
                event_name = "eez.composer.sequencer.frames_missing",
                url = %self.url,
                seq,
                through = position.through,
                "frame {{seq}} arrived after {{through}}; subscribing again for the frames between",
            );
            return Err(lost(format!(
                "frame {seq} arrived after {}",
                position.through
            )));
        }
        let request = match &kind {
            frame::Kind::Outcome(outcome) => {
                TicketOutcome::from_wire(outcome).map(|outcome| Request::Outcome { frame, outcome })
            }
            frame::Kind::Dispose(dispose) => {
                Vec::<BatchDisposition>::from_wire(dispose).map(|dispositions| Request::Dispose {
                    frame,
                    dispositions,
                })
            }
            frame::Kind::Welcome(_) | frame::Kind::Head(_) | frame::Kind::Ticket(_) => {
                unreachable!("only outcome and dispose frames are taken here")
            }
        };
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                event!(
                    name: "eez.composer.sequencer.frame_malformed",
                    Level::ERROR,
                    event_name = "eez.composer.sequencer.frame_malformed",
                    url = %self.url,
                    seq,
                    %error,
                    "frame {{seq}} is malformed and is skipped: {{error}}",
                );
                position.through = seq;
                return Ok(());
            }
        };
        if requests.send(request).await.is_err() {
            return Err(Ended::Closed);
        }
        position.through = seq;
        Ok(())
    }

    /// The first frame must welcome this composer as its version, rollup and
    /// signer; returns the sequencer process it comes from and the numbering
    /// of its frames.
    fn check_welcome(&self, frame: Frame) -> Result<(B128, u64), Ended> {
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
        let numbering = required(welcome.numbering, "numbering").map_err(malformed)?;
        let mismatches: Vec<Mismatch> = [
            Mismatch::of("version", COMPOSE_VERSION, version),
            Mismatch::of("rollup_id", self.config.rollup_id, rollup_id),
            Mismatch::of("sequencer", self.sequencer, sequencer),
        ]
        .into_iter()
        .flatten()
        .collect();
        if mismatches.is_empty() {
            Ok((process, numbering))
        } else {
            Err(Ended::Refused(describe(&mismatches)))
        }
    }

    /// Hands a ticket of sequencer process `sequencer`, `received` at this
    /// process, to the block producer, or logs why not; false once the
    /// producer is gone.
    fn hand_over(
        &self,
        sequencer: B128,
        ticket: &eez_control_rpc::compose::v1::Ticket,
        received: Instant,
        requests: &mpsc::Sender<Request>,
    ) -> bool {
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
        let (id, kind, number) = (ticket.id, ticket.kind.to_string(), ticket.number());
        match requests.try_send(Request::Ticket { ticket, deadline }) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                event!(
                    name: "eez.composer.ticket.dropped",
                    Level::WARN,
                    event_name = "eez.composer.ticket.dropped",
                    id,
                    kind,
                    number,
                    "the block producer's queue is full; dropped ticket {{id}}",
                );
                true
            }
            Err(TrySendError::Closed(_)) => false,
        }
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
        let reply = tokio::time::timeout(BLOCKS_TIMEOUT, self.rpc.clone().blocks(request))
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

#[cfg(test)]
mod tests {
    use eez_control_rpc::compose::v1::Dispose;

    use super::*;
    use crate::support::{config, plaintext};

    fn dispose() -> frame::Kind {
        frame::Kind::Dispose(Dispose::default())
    }

    /// What reached the block producer: each frame passed on, and each frame
    /// resent for its acknowledgement, by sequence number.
    fn passed_on(requests: &mut mpsc::Receiver<Request>) -> Vec<(&'static str, u64)> {
        let mut seqs = Vec::new();
        while let Ok(request) = requests.try_recv() {
            match request {
                Request::Dispose { frame, .. } | Request::Outcome { frame, .. } => {
                    seqs.push(("taken", frame.seq));
                }
                Request::Resent { frame } => seqs.push(("resent", frame.seq)),
                Request::Ticket { .. } | Request::Restarted { .. } => {
                    panic!("only frames were sent")
                }
            }
        }
        seqs
    }

    async fn take(
        client: &SequencerClient,
        seqs: &[u64],
        position: &mut FramePosition,
        requests: &mpsc::Sender<Request>,
    ) {
        for seq in seqs {
            assert!(
                client
                    .take_frame(Some(*seq), dispose(), position, requests)
                    .await
                    .is_ok(),
                "frame {seq} ended the subscription"
            );
        }
    }

    /// Each frame reaches the block producer once, a resent one only to be
    /// acknowledged again; a gap or a frame numbered 0 ends the subscription;
    /// another sequencer process, or a new numbering of the same one, counts
    /// from 1 again and is reported first.
    #[tokio::test]
    async fn each_frame_is_passed_on_once_in_its_numbering() {
        let client =
            SequencerClient::new(&plaintext("http://127.0.0.1:1"), Address::ZERO, config());
        let (requests, mut taken_requests) = mpsc::channel(16);
        let mut position = FramePosition::default();
        let first = B128::repeat_byte(1);
        assert!(position.follow(first, 1).is_none());
        take(&client, &[1, 2, 1, 2, 3], &mut position, &requests).await;
        // The second 2 was the last frame taken then: acknowledged again.
        assert_eq!(
            passed_on(&mut taken_requests),
            [("taken", 1), ("taken", 2), ("resent", 2), ("taken", 3)]
        );
        for seq in [5, 0] {
            assert!(matches!(
                client
                    .take_frame(Some(seq), dispose(), &mut position, &requests)
                    .await,
                Err(Ended::Lost { .. })
            ));
        }
        assert!(passed_on(&mut taken_requests).is_empty());
        // The same process and numbering again: the count goes on, and the
        // resend of what was taken is acknowledged once, at its end.
        assert!(position.follow(first, 1).is_none());
        take(&client, &[2, 3, 4], &mut position, &requests).await;
        assert_eq!(
            passed_on(&mut taken_requests),
            [("resent", 3), ("taken", 4)]
        );
        let second = B128::repeat_byte(2);
        assert!(matches!(
            position.follow(second, 1),
            Some(Request::Restarted { reason }) if reason.contains(&format!("took the place of {first}"))
        ));
        take(&client, &[1], &mut position, &requests).await;
        assert_eq!(passed_on(&mut taken_requests), [("taken", 1)]);
        assert!(matches!(
            position.follow(second, 3),
            Some(Request::Restarted { reason })
                if reason.contains("afresh in numbering 3; frames of numbering 1 after 1")
        ));
        take(&client, &[1, 2], &mut position, &requests).await;
        assert_eq!(passed_on(&mut taken_requests), [("taken", 1), ("taken", 2)]);
    }
}
