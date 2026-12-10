//! The Batcher's [`Composer`] on the wire: the rich Sync answers are ranked,
//! the best one this sequencer's reth imports is held for the batcher to
//! prove, and the next takes its place when the prover rejects it.
//! Outcomes go to the composer that answered, dispositions to the composer
//! that built the batch.

use std::{
    collections::{HashMap, VecDeque},
    time::Duration,
};

use alloy_consensus::transaction::TxHashRef as _;
use alloy_consensus::{Transaction as _, TxEnvelope, transaction::SignerRecoverable as _};
use alloy_eips::{BlockNumHash, Decodable2718 as _, Encodable2718 as _, Typed2718 as _};
use alloy_primitives::{B128, B256, TxHash};
use async_trait::async_trait;
use eez_composer::{
    BatchDisposition, BatchTx, CandidateOutcome, Composer, Direction, RichSyncBlock, SyncDrain,
    SyncTicket, TxDisposition,
};
use eez_control_rpc::compose::v1::frame;
use eez_driver::{MIN_TICKET_TIME, RollupTiming, check_next_header};
use eez_primitives::{EezTxEnvelope, SYSTEM_TX_TYPE, execution_group_end_positions};
use eez_timing::{
    TimingError,
    deadline::{SYNC_PREPARE_MARGIN, sync_compose_deadline_ms},
    millis,
};
use reth_chainspec::ChainSpec;
use tokio::time::Instant;
use tracing::{Level, event};

use crate::remote_composers::{BatchBuilder, RemoteComposers, State, unavailable};
use crate::selection::{Collected, Received, Verdict, describe, log_strike, verdict_on};
use crate::ticket::{Ticket, TicketKind};
use crate::wire::{RichSyncTerms, TicketOutcome, Wire};

/// The time from the Sync trigger to the Sync block's compose deadline under
/// `timing`: the trigger fires `ceil((proof + slack) / L2) × L2` before the
/// Sync block, the proof-start cutoff is `proof + slack` before it, and the
/// compose deadline [`SYNC_PREPARE_MARGIN`] before the cutoff. Zero when the
/// margin takes all of it.
#[must_use]
pub fn sync_compose_time(timing: RollupTiming) -> Duration {
    trigger_to_cutoff(timing).saturating_sub(SYNC_PREPARE_MARGIN)
}

/// The time from the Sync trigger to the slot's proof-start cutoff.
fn trigger_to_cutoff(timing: RollupTiming) -> Duration {
    trigger_to_sync(timing).saturating_sub(timing.proof_time() + timing.submission_slack())
}

/// The time from the Sync trigger to the Sync block: the trigger fires
/// [`RollupTiming::proof_window_open`] after the L1 block it is anchored on,
/// and the Sync block is the next L1 block's.
fn trigger_to_sync(timing: RollupTiming) -> Duration {
    timing
        .l1_block_time()
        .saturating_sub(timing.proof_window_open())
}

/// [`sync_compose_time`], unless it is under [`MIN_TICKET_TIME`]: with less,
/// no rich Sync ticket is issued at any Sync slot, so no composer composes a
/// cross-chain block.
///
/// # Errors
///
/// The time is under [`MIN_TICKET_TIME`]; the error states the times and
/// what to change.
pub fn check_sync_compose_time(timing: RollupTiming) -> Result<Duration, TimingError> {
    let left = sync_compose_time(timing);
    if left >= MIN_TICKET_TIME {
        return Ok(left);
    }
    let needed = SYNC_PREPARE_MARGIN + MIN_TICKET_TIME;
    Err(TimingError(format!(
        "EEZ_PROOF_TIME_MS={} and EEZ_SUBMISSION_SLACK_MS={} on {} ms L2 blocks fire the Sync trigger {} ms before the proof-start cutoff, which leaves {} ms to the Sync block's compose deadline, {} ms before the cutoff, under the {} ms a rich Sync ticket needs, so no composer can compose a cross-chain block; change EEZ_PROOF_TIME_MS or EEZ_SUBMISSION_SLACK_MS so that their sum is at least {} ms below a whole multiple of the L2 block time, such as {} ms",
        millis(timing.proof_time()),
        millis(timing.submission_slack()),
        millis(timing.l2_block_time()),
        millis(trigger_to_cutoff(timing)),
        millis(left),
        millis(SYNC_PREPARE_MARGIN),
        millis(MIN_TICKET_TIME),
        millis(needed),
        millis(trigger_to_sync(timing).saturating_sub(needed)),
    )))
}

/// The rich Sync answers to one ticket while the batcher decides its slot:
/// the composer of the block it holds, and the other answers, best first.
pub(crate) struct SyncAnswers {
    ticket: Ticket,
    /// Another answer is taken only before it.
    deadline: Instant,
    asked: Instant,
    /// The ticket closed at its deadline, not early on its answers.
    ran_to_deadline: bool,
    /// The verdict on each block reth refused, by the block's hash, and on
    /// each answer the prover rejected, by the answer's digest; see
    /// [`verdict_on`].
    judged: HashMap<B256, Verdict>,
    builder: B128,
    /// The numbering of the builder's session when it answered.
    numbering: u64,
    builder_name: String,
    block: BlockNumHash,
    /// The digest of the held answer.
    digest: B256,
    rest: VecDeque<Received>,
}

impl RemoteComposers {
    /// The time left to answer the rich Sync ticket for the Sync block at
    /// `timestamp`: until the Sync block's compose deadline, zero once that
    /// has passed.
    fn sync_time_left(&self, timestamp: u64) -> Duration {
        let deadline_ms = sync_compose_deadline_ms(self.inner.timing, timestamp);
        Duration::from_millis(deadline_ms.saturating_sub(self.inner.clock.now_unix_ms()))
    }

    /// Sends `composer` in its session of `numbering` what became of `block`,
    /// its answer to `ticket`.
    pub(crate) fn send_outcome(
        &self,
        composer: B128,
        numbering: u64,
        ticket: u64,
        block: BlockNumHash,
        outcome: &CandidateOutcome,
    ) {
        let outcome = TicketOutcome {
            ticket_id: ticket,
            block,
            outcome: outcome.clone(),
        };
        let frame = frame::Kind::Outcome(outcome.to_wire());
        self.push_frame(composer, numbering, frame);
    }

    /// Tells `composer`, in its session of `numbering`, the sequencer did not
    /// take `block`, its answer to `ticket`, so it re-queues the block's txs.
    pub(crate) fn give_up(
        &self,
        composer: B128,
        numbering: u64,
        ticket: u64,
        block: BlockNumHash,
        reason: &str,
    ) {
        event!(
            name: "eez.sequencer.ticket.given_up",
            Level::WARN,
            event_name = "eez.sequencer.ticket.given_up",
            %composer,
            ticket,
            block.number = block.number,
            block.hash = %block.hash,
            %reason,
            "did not take the rich Sync block {{block.number}} of composer {{composer}}; it re-queues its txs: {{reason}}",
        );
        let outcome = CandidateOutcome::NotPosted;
        self.send_outcome(composer, numbering, ticket, block, &outcome);
    }

    /// Releases `answers` to the rich Sync `ticket`, which the sequencer did
    /// not take: one with a [`verdict_on`] it in `judged` gets that verdict
    /// and a strike, every other `NotPosted`. Answers to any other ticket hold
    /// nothing to release.
    pub(crate) fn release(
        &self,
        ticket: &Ticket,
        answers: impl IntoIterator<Item = Received>,
        judged: &HashMap<B256, Verdict>,
    ) {
        if !ticket.kind.is_rich() {
            return;
        }
        for answer in answers {
            let Some((header, ..)) = answer.answer.block() else {
                continue;
            };
            let block = header.num_hash();
            if let Some(verdict) = verdict_on(judged, block.hash, &answer.answer) {
                self.judge(
                    ticket,
                    answer.composer,
                    answer.numbering,
                    &answer.name,
                    block,
                    verdict,
                );
                continue;
            }
            event!(
                name: "eez.sequencer.composer.not_chosen",
                Level::DEBUG,
                event_name = "eez.sequencer.composer.not_chosen",
                composer = %answer.composer,
                name = answer.name,
                ticket = ticket.id,
                block.number = block.number,
                block.hash = %block.hash,
                "the rich Sync block {{block.number}} of composer {{name}} was not chosen; it re-queues its txs",
            );
            self.send_outcome(
                answer.composer,
                answer.numbering,
                ticket.id,
                block,
                &CandidateOutcome::NotPosted,
            );
        }
    }

    /// Releases the rich Sync answers the batcher left undecided, logged: the
    /// held block's composer hears `NotPosted`, every other answer as
    /// [`Self::release`] says. Done before the next Sync ticket goes out, so
    /// each composer hears it while it still holds the block.
    fn release_unanswered(&self) {
        let Some(answers) = self.lock().sync_answers.take() else {
            return;
        };
        event!(
            name: "eez.sequencer.rich_block.unanswered",
            Level::WARN,
            event_name = "eez.sequencer.rich_block.unanswered",
            ticket = answers.ticket.id,
            block.number = answers.block.number,
            block.hash = %answers.block.hash,
            composer = answers.builder_name,
            "the rich Sync block {{block.number}} of composer {{composer}} got no outcome before the next Sync ticket; released it and the other answers to ticket {{ticket}}",
        );
        self.send_outcome(
            answers.builder,
            answers.numbering,
            answers.ticket.id,
            answers.block,
            &CandidateOutcome::NotPosted,
        );
        self.release(&answers.ticket, answers.rest, &answers.judged);
    }

    /// Holds `taken`, the answer reth accepted, with `rest` behind it until
    /// the slot is decided; returns its block.
    fn hold(
        &self,
        (ticket, deadline, asked, ran_to_deadline): (Ticket, Instant, Instant, bool),
        judged: HashMap<B256, Verdict>,
        taken: Received,
        rest: VecDeque<Received>,
    ) -> RichSyncBlock {
        let (rich, digest) = taken
            .answer
            .into_rich()
            .expect("check takes only rich Sync blocks on a Sync ticket");
        self.lock().sync_answers = Some(SyncAnswers {
            ticket,
            deadline,
            asked,
            ran_to_deadline,
            judged,
            builder: taken.composer,
            numbering: taken.numbering,
            builder_name: taken.name,
            block: rich.header.num_hash(),
            digest,
            rest,
        });
        rich
    }

    /// The best rich Sync block of `collected` this sequencer's reth imports,
    /// held: the first block always, each further one only before the
    /// ticket's `deadline`. No block when no composer composed one. An error
    /// when none said "nothing to compose" and one failed, or every block was
    /// refused or left past the deadline.
    async fn take_sync_answers(
        &self,
        ticket: Ticket,
        deadline: Instant,
        asked: Instant,
        collected: Collected,
    ) -> Result<SyncDrain, String> {
        let mut sorted = self.sort(&ticket, collected);
        let offered = !sorted.blocks.is_empty();
        let mut judged = HashMap::new();
        let taken = self
            .take_best(
                &ticket,
                sorted.blocks,
                &mut judged,
                deadline,
                true,
                sorted.ran_to_deadline,
                asked,
            )
            .await;
        match taken {
            Ok(Ok((taken, rest))) => {
                let held = (ticket, deadline, asked, sorted.ran_to_deadline);
                let rich = self.hold(held, judged, taken, rest);
                return Ok(SyncDrain {
                    drained: rich.txs.len(),
                    block: Some(rich),
                });
            }
            Ok(Err(refusals)) => sorted.reasons.extend(refusals),
            Err(error) => {
                let reason = format!("a rich Sync block was not imported: {error}");
                self.no_block(&ticket, &reason);
                return Err(reason);
            }
        }
        if let Some(name) = sorted.nothing {
            let waited = (asked.elapsed(), sorted.ran_to_deadline);
            self.answered(&ticket, &name, "nothing", None, waited, 0);
            return Ok(SyncDrain {
                drained: 0,
                block: None,
            });
        }
        let reason = if sorted.reasons.is_empty() {
            "no composer answered".to_owned()
        } else {
            describe(sorted.reasons)
        };
        self.no_block(&ticket, &reason);
        if sorted.failed || offered {
            Err(reason)
        } else {
            Ok(SyncDrain {
                drained: 0,
                block: None,
            })
        }
    }

    /// Errs, logged, unless this sequencer's composers serve `rollup_id`.
    fn serves(&self, rollup_id: u64) -> Result<(), String> {
        if rollup_id == self.inner.rollup_id {
            return Ok(());
        }
        event!(
            name: "eez.sequencer.unknown_rollup",
            Level::ERROR,
            rollup_id,
            "no composer of this sequencer serves this rollup",
        );
        Err(format!(
            "rollup {rollup_id}; this sequencer's composers serve rollup {}",
            self.inner.rollup_id
        ))
    }
}

#[async_trait]
impl Composer for RemoteComposers {
    async fn compose_sync(&self, ticket: SyncTicket) -> Result<SyncDrain, String> {
        let SyncTicket {
            rollup_id,
            parent,
            timestamp,
            l1_parent,
            target,
            budget,
            cursor,
        } = ticket;
        self.serves(rollup_id)?;
        self.release_unanswered();
        let kind = TicketKind::RichSync(Box::new(RichSyncTerms {
            l1_parent,
            target,
            budget,
            cursor,
        }));
        let asked = Instant::now();
        let parent = parent.num_hash();
        let left = self.sync_time_left(timestamp);
        if left < MIN_TICKET_TIME {
            let reason = format!(
                "{} ms are left to the Sync block's compose deadline, under the {} ms a ticket gets at least",
                millis(left),
                millis(MIN_TICKET_TIME)
            );
            unavailable(parent, timestamp, &reason);
            return Ok(SyncDrain {
                drained: 0,
                block: None,
            });
        }
        let (ticket, collected) = self.collect(kind, parent, timestamp, asked, left).await;
        match collected {
            Ok(collected) => {
                self.take_sync_answers(ticket, asked + left, asked, collected)
                    .await
            }
            Err(reason) => {
                self.no_block(&ticket, &reason);
                Ok(SyncDrain {
                    drained: 0,
                    block: None,
                })
            }
        }
    }

    /// `Staged` records the held block's composer as the batch's builder,
    /// whom the batch's dispositions strike if it fails on L1 or is not
    /// included ([`Composer::dispose`]). A prover that could not finish, or a
    /// postBatch that could not be built, would fail any block: the slot ends,
    /// the latter striking the held block's composer; the outcome reaches it
    /// as the batcher gave it. A rejection or a refused block strikes its
    /// composer, and the next answer takes its place before the ticket's
    /// deadline. A rejection turns down an identical answer too, and a
    /// refused block every answer carrying it.
    async fn candidate_outcome(
        &self,
        rollup_id: u64,
        outcome: CandidateOutcome,
    ) -> Result<Option<RichSyncBlock>, String> {
        self.serves(rollup_id)?;
        let Some(answers) = self.lock().sync_answers.take() else {
            event!(
                name: "eez.sequencer.rich_block.missing",
                Level::ERROR,
                rollup_id,
                outcome = ?outcome,
                "no rich Sync block awaits this outcome",
            );
            return Err(format!(
                "no rich Sync block of rollup {rollup_id} awaits an outcome"
            ));
        };
        let SyncAnswers {
            ticket,
            deadline,
            asked,
            ran_to_deadline,
            mut judged,
            builder,
            numbering,
            builder_name,
            block,
            digest,
            rest,
        } = answers;
        let ends = match &outcome {
            CandidateOutcome::Staged { batch_id } => {
                let built = BatchBuilder {
                    composer: builder,
                    numbering,
                    block,
                    struck: false,
                };
                self.lock().batch_builder.insert(*batch_id, built);
                true
            }
            CandidateOutcome::NotPosted | CandidateOutcome::ProverFailed { .. } => true,
            CandidateOutcome::BlockRefused | CandidateOutcome::Rejected { .. } => false,
        };
        if ends {
            if outcome == CandidateOutcome::NotPosted {
                // Had it not been this block's fault, every block would fail
                // alike, and the strike only ranks this composer's blocks last
                // for the next STRIKE_TICKETS tickets of every kind.
                let verdict = Verdict {
                    outcome,
                    reason: "the batcher could not build its postBatch".to_owned(),
                };
                self.judge(&ticket, builder, numbering, &builder_name, block, &verdict);
            } else {
                self.send_outcome(builder, numbering, ticket.id, block, &outcome);
            }
            self.release(&ticket, rest, &judged);
            return Ok(None);
        }
        let verdict = Verdict {
            outcome,
            reason: "the batcher could not stage it".to_owned(),
        };
        self.judge(&ticket, builder, numbering, &builder_name, block, &verdict);
        let judged_as = match verdict.outcome {
            CandidateOutcome::Rejected { .. } => digest,
            _ => block.hash,
        };
        judged.insert(judged_as, verdict);
        let taken = self
            .take_best(
                &ticket,
                rest,
                &mut judged,
                deadline,
                false,
                ran_to_deadline,
                asked,
            )
            .await;
        let Ok(Ok((taken, rest))) = taken else {
            return Ok(None);
        };
        Ok(Some(self.hold(
            (ticket, deadline, asked, ran_to_deadline),
            judged,
            taken,
            rest,
        )))
    }

    /// Each disposition that names a tx goes to the composer that built its
    /// batch, in the session it answered in, and the builder is forgotten
    /// with the batch's last disposition. A disposition that charges or
    /// excludes a tx says the batch failed on L1 or was not included: it
    /// strikes the batch's builder, once per batch, unless the session the
    /// builder answered in is gone.
    fn dispose(&self, rollup_id: u64, dispositions: Vec<BatchDisposition>) {
        if self.serves(rollup_id).is_err() {
            return;
        }
        let mut frames: Vec<((B128, u64), Vec<BatchDisposition>)> = Vec::new();
        let mut unknown = Vec::new();
        let mut struck = Vec::new();
        {
            let mut state = self.lock();
            for disposition in &dispositions {
                struck.extend(strike_builder(&mut state, disposition));
            }
            let builders: Vec<Option<(B128, u64)>> = dispositions
                .iter()
                .map(|disposition| {
                    let builder = state.batch_builder.get(&disposition.batch_id);
                    builder.map(|builder| (builder.composer, builder.numbering))
                })
                .collect();
            for disposition in dispositions.iter().filter(|d| !d.keep_released) {
                state.batch_builder.remove(&disposition.batch_id);
            }
            for (disposition, builder) in dispositions.into_iter().zip(builders) {
                if disposition.txs.is_empty() {
                    continue;
                }
                match builder {
                    None => unknown.push(disposition.batch_id),
                    Some(builder) => match frames.iter_mut().find(|(to, _)| *to == builder) {
                        Some((_, frame)) => frame.push(disposition),
                        None => frames.push((builder, vec![disposition])),
                    },
                }
            }
        }
        for (builder, name, ticket, (outcome, reason)) in struck {
            log_strike(
                builder.composer,
                &name,
                ticket,
                builder.block,
                outcome,
                &reason,
            );
        }
        if !unknown.is_empty() {
            event!(
                name: "eez.sequencer.composer.dispose_dropped",
                Level::WARN,
                event_name = "eez.sequencer.composer.dispose_dropped",
                batches = ?unknown,
                "dropped the dispositions of {{batches}}: no composer is recorded as their builder",
            );
        }
        for ((builder, numbering), dispositions) in frames {
            let frame = frame::Kind::Dispose(dispositions.to_wire());
            self.push_frame(builder, numbering, frame);
        }
    }

    /// This node's pool refuses them; each composer refuses those of the
    /// Sync blocks it drops itself.
    fn refuse(&self, _rollup_id: u64, hashes: Vec<TxHash>, height: u64) {
        self.inner.refused.refuse(hashes, height);
    }
}

#[cfg(test)]
impl RemoteComposers {
    pub(crate) fn held_ticket(&self) -> Option<u64> {
        self.lock()
            .sync_answers
            .as_ref()
            .map(|answers| answers.ticket.id)
    }
}

/// Strikes the builder of `disposition`'s batch at the last ticket issued
/// when the disposition charges or excludes a tx, unless a disposition of the
/// batch struck it already or the session it answered in is gone. Returns the
/// builder, its name, the ticket and what to log.
fn strike_builder(
    state: &mut State,
    disposition: &BatchDisposition,
) -> Option<(BatchBuilder, String, u64, (&'static str, String))> {
    let failure = failure_on_l1(disposition)?;
    let ticket = state.last_ticket;
    let builder = state.batch_builder.get_mut(&disposition.batch_id)?;
    if std::mem::replace(&mut builder.struck, true) {
        return None;
    }
    let builder = *builder;
    let name = state
        .sessions
        .get(builder.composer)
        .filter(|session| session.outbox.numbering() == builder.numbering)?
        .name
        .clone();
    state.sessions.strike(builder.composer, ticket);
    Some((builder, name, ticket, failure))
}

/// What a disposition says of its batch on L1, and why, when it charges or
/// excludes a tx. Recovery charges a tx only when this node's own batch
/// failed: L1 ran none or only part of its post, or reth refused its Sync
/// block at the commit; and excludes one only for a bundle the relay took
/// that its target L1 block was built without.
fn failure_on_l1(disposition: &BatchDisposition) -> Option<(&'static str, String)> {
    let batch = disposition.batch_id;
    let charged = |fate| disposition.txs.iter().any(|(_, tx_fate)| *tx_fate == fate);
    if charged(TxDisposition::Charge) {
        Some(("failed_on_l1", format!("its batch {batch} failed on L1")))
    } else if charged(TxDisposition::Exclude) {
        let reason = format!("its batch {batch} was not included at its L1 target");
        Some(("not_included", reason))
    } else {
        None
    }
}

/// A rich Sync block's header against the header rule, its L1 context
/// against the ticket's, and what it says of its txs against their bytes and
/// `l1_chain_id`, the L1's chain id.
pub(crate) fn check_rich(
    rich: &RichSyncBlock,
    ticket: &Ticket,
    terms: &RichSyncTerms,
    chain_spec: &ChainSpec,
    l1_chain_id: u64,
) -> Result<(), String> {
    check_next_header(
        chain_spec,
        ticket.parent,
        ticket.timestamp,
        rich.header.header(),
    )
    .map_err(|mismatch| mismatch.to_string())?;
    if rich.l1_context.parent_hash != terms.l1_parent.hash
        || rich.l1_context.timestamp != ticket.timestamp
    {
        return Err(format!(
            "L1 context {} at {}, the ticket names {} at {}",
            rich.l1_context.parent_hash,
            rich.l1_context.timestamp,
            terms.l1_parent.hash,
            ticket.timestamp
        ));
    }
    check_txs(rich, l1_chain_id)
}

/// The block's txs form execution groups and each user tx follows a table
/// load, as the prover requires; the outbound user txs are the block's, in
/// order; each inbound L1 tx decodes, its signer recovers, it names no chain
/// or `l1_chain_id`, and no other inbound tx or block user tx has its hash;
/// `rich.txs` lists each tx the answer carries once, with the hash, sender,
/// direction and nonce of its bytes, which recovery reads; and the
/// compositions name the inbound L1 txs by hash, one each, in their order.
/// The batcher chains the inbound entries in the compositions' order and the
/// bundle carries the inbound L1 txs in theirs, and EEZ.sol applies an
/// inbound entry only when the proxy call that matches it comes next.
///
/// Neither this check nor the proof signer, which never sees the L1 txs,
/// checks what an inbound L1 tx calls, that its composition is what it does
/// on L1, or the gas the answer says its outbound target calls take: each
/// needs L1 execution, and this sequencer runs no L1 node. Nor does this
/// check hold an inbound L1 tx's gas limit to the L1's per-tx cap. A bundle
/// that then fails on L1, or is not included, strikes the block's composer
/// ([`Composer::dispose`]).
fn check_txs(rich: &RichSyncBlock, l1_chain_id: u64) -> Result<(), String> {
    let txs = &rich.block.body().transactions;
    let group_ends = execution_group_end_positions(txs)
        .map_err(|e| format!("the block's txs are not execution groups: {e}"))?;
    let unpaired = txs.iter().enumerate().find(|(index, tx)| {
        matches!(tx, EezTxEnvelope::Ethereum(_)) && !group_ends.contains(index)
    });
    if let Some((index, tx)) = unpaired {
        return Err(format!(
            "user tx {} at position {index} follows no table load",
            tx.tx_hash()
        ));
    }
    let mut carried: HashMap<TxHash, BatchTx> = HashMap::new();
    let mut user_txs = Vec::new();
    for (sender, tx) in rich.block.transactions_with_sender() {
        if tx.ty() == SYSTEM_TX_TYPE {
            continue;
        }
        user_txs.push(tx.encoded_2718());
        let hash = *tx.tx_hash();
        carried.insert(
            hash,
            BatchTx {
                hash,
                sender: *sender,
                direction: Direction::Outbound,
                nonce: tx.nonce(),
            },
        );
    }
    if rich
        .outbound_user_txs
        .iter()
        .map(|tx| tx.to_vec())
        .ne(user_txs)
    {
        return Err("the outbound user txs are not the block's user txs".to_owned());
    }
    let mut inbound = Vec::with_capacity(rich.inbound_l1_txs.len());
    for (index, raw) in rich.inbound_l1_txs.iter().enumerate() {
        let tx = TxEnvelope::decode_2718_exact(raw)
            .map_err(|e| format!("inbound L1 tx {index}: {e}"))?;
        let sender = tx
            .recover_signer()
            .map_err(|e| format!("inbound L1 tx {index}: {e}"))?;
        let hash = *tx.tx_hash();
        if let Some(chain_id) = tx.chain_id()
            && chain_id != l1_chain_id
        {
            return Err(format!(
                "inbound L1 tx {index}, {hash}, is signed for chain {chain_id}, not the L1's, {l1_chain_id}"
            ));
        }
        let batch_tx = BatchTx {
            hash,
            sender,
            direction: Direction::Inbound,
            nonce: tx.nonce(),
        };
        if carried.insert(hash, batch_tx).is_some() {
            return Err(format!("inbound L1 tx {index}, {hash}, is carried twice"));
        }
        inbound.push(hash);
    }
    let expected = carried.len();
    for tx in &rich.txs {
        match carried.remove(&tx.hash) {
            Some(actual) if actual == *tx => {}
            Some(actual) => {
                return Err(format!(
                    "tx {} is {actual:?} by its bytes, the answer says {tx:?}",
                    tx.hash
                ));
            }
            None => {
                return Err(format!(
                    "tx {} is not among the txs the answer carries, or is listed twice",
                    tx.hash
                ));
            }
        }
    }
    if let Some(missing) = carried.keys().next() {
        return Err(format!(
            "tx {missing} of the {expected} the answer carries is not listed"
        ));
    }
    let named: Vec<TxHash> = rich.compositions.iter().map(|(_, held)| *held).collect();
    if named == inbound {
        return Ok(());
    }
    let index = named
        .iter()
        .zip(&inbound)
        .position(|(named, tx)| named != tx)
        .unwrap_or(named.len().min(inbound.len()));
    let detail = match (named.get(index), inbound.get(index)) {
        (Some(named), Some(tx)) => {
            format!("composition {index} names {named}, inbound L1 tx {index} is {tx}")
        }
        (Some(named), None) => {
            format!("composition {index} names {named}, and there is no inbound L1 tx {index}")
        }
        (None, Some(tx)) => format!("inbound L1 tx {index}, {tx}, has no composition"),
        (None, None) => unreachable!("lists that differ differ at a position"),
    };
    Err(format!(
        "the compositions do not name the inbound L1 txs in their order: {detail}"
    ))
}
