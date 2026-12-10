//! The sequencer's side of the rich Sync path: what each answer to a Sync
//! ticket comes to, what a rich block must pass, the next answer proven when
//! the prover turns the held one down, and outcomes and dispositions that
//! reach only the composer they are about.

use std::time::Duration;

use alloy_consensus::Header;
use alloy_eips::{BlockNumHash, Encodable2718 as _};
use alloy_primitives::{Address, B128, B256, Bytes, TxHash};
use eez_composer::{
    BatchDisposition, BatchTx, CandidateOutcome, Composer as _, Direction, RichSyncBlock,
    TxDisposition,
};
use eez_control_rpc::compose::v1::{SubmitRefusal, Unit, answer, frame};
use eez_driver::{Clock as _, SlotKind, SystemClock};
use eez_engine::EezEngineTypes;
use eez_l1::BundleTarget;
use eez_primitives::EezTxEnvelope;
use reth_payload_primitives::PayloadTypes as _;
use reth_primitives_traits::{RecoveredBlock, SealedBlock};
use tokio::task::JoinHandle;

use crate::check_sync_compose_time;
use crate::remote_sync::check_rich;
use crate::sessions::STRIKE_TICKETS;
use crate::support::{
    EngineCall, FEE_RECIPIENT, L1_CHAIN_ID, NewPayloadAnswer, Sequencer, Subscriber, WAIT,
    block_with, chain, chain_spec, ended, eventually, fuller, is_accepted, key, l1_parent,
    next_ticket, refusal, rich_of, secret, several, signed, sync_ticket, sync_ticket_due_soon,
};
use crate::wire::{NO_BUDGET, RichSyncTerms, TicketOutcome, Wire};
use crate::{Ticket, TicketKind};

/// `rich` with `change` made to its block's header.
fn reheaded(rich: &mut RichSyncBlock, change: fn(&mut Header)) {
    let mut block = rich.block.clone_sealed_block().into_block();
    change(&mut block.header);
    set_block(rich, SealedBlock::seal_slow(block));
}

fn set_block(rich: &mut RichSyncBlock, block: SealedBlock<eez_primitives::Block>) {
    let block = RecoveredBlock::try_recover_sealed(block).unwrap();
    rich.payload = EezEngineTypes::block_to_payload(block.clone_sealed_block(), None);
    rich.header = block.clone_sealed_header();
    rich.block = block;
}

fn rich_answer(rich: RichSyncBlock) -> answer::Kind {
    answer::Kind::Rich(rich.to_wire())
}

/// The next frame, which must be an outcome frame.
async fn outcome_frame(subscriber: &mut Subscriber) -> TicketOutcome {
    match subscriber.next(WAIT).await {
        Some(frame::Kind::Outcome(outcome)) => TicketOutcome::from_wire(&outcome).unwrap(),
        other => panic!("expected an outcome frame, got {other:?}"),
    }
}

/// What `ticket`'s composer hears of `block`; a rejection's budget stays home.
fn outcome_of(ticket: &Ticket, block: BlockNumHash, outcome: CandidateOutcome) -> TicketOutcome {
    TicketOutcome {
        ticket_id: ticket.id,
        block,
        outcome: match outcome {
            CandidateOutcome::Rejected { culprit, .. } => CandidateOutcome::Rejected {
                culprit,
                budget: NO_BUDGET,
            },
            outcome => outcome,
        },
    }
}

/// The batch `byte`'s disposition naming one tx; the batch's last unless
/// `keep_released`.
fn disposition(byte: u8, keep_released: bool) -> BatchDisposition {
    BatchDisposition {
        batch_id: B256::repeat_byte(byte),
        refuse_at: None,
        txs: vec![(TxHash::repeat_byte(byte), TxDisposition::Requeue)],
        keep_released,
    }
}

/// Each answer a lone composer gives a Sync ticket takes the Batcher down
/// its path: no block and a minimal batch, a failed composition, or the
/// block held. Reth refusing the block charges its txs; this node failing to
/// import it does not. A refused answer gets no outcome. The head stays on
/// the parent throughout. No answer to a Sync ticket, nor silence past its
/// deadline, puts the composer behind on block tickets. A block still held at
/// the next Sync ticket is released before it.
#[tokio::test]
async fn each_answer_to_a_sync_ticket_takes_the_batchers_path() {
    let (sequencer, mut subscribers, blocks) = several(WAIT, &[0x1c]).await;
    let composer = &mut subscribers[0];
    fn rich(ticket: &Ticket) -> answer::Kind {
        rich_answer(rich_of(ticket, 0xfe))
    }
    let rows: [(
        fn(&Ticket) -> answer::Kind,
        Option<NewPayloadAnswer>,
        Result<bool, &str>,
        Option<CandidateOutcome>,
    ); 8] = [
        (|_| answer::Kind::Nothing(Unit {}), None, Ok(false), None),
        (
            |_| answer::Kind::NotReady("its L1 node is behind".to_owned()),
            None,
            Ok(false),
            None,
        ),
        (
            |_| answer::Kind::Failed("simulation failed".to_owned()),
            None,
            Err("simulation failed"),
            None,
        ),
        (
            |ticket| {
                let mut broken = rich_of(ticket, 0xfe);
                broken.txs[1].nonce += 1;
                rich_answer(broken)
            },
            None,
            Err("SUBMIT_REFUSAL_INVALID"),
            None,
        ),
        (
            rich,
            Some(NewPayloadAnswer::Invalid("state root mismatch".to_owned())),
            Err("state root mismatch"),
            Some(CandidateOutcome::BlockRefused),
        ),
        (
            rich,
            Some(NewPayloadAnswer::Syncing),
            Err("was not imported"),
            Some(CandidateOutcome::NotPosted),
        ),
        (
            rich,
            Some(NewPayloadAnswer::Unavailable),
            Err("was not imported"),
            Some(CandidateOutcome::NotPosted),
        ),
        (rich, None, Ok(true), None),
    ];
    for (answer, engine, expected, heard) in rows {
        if let Some(engine) = engine {
            sequencer.engine.answer_next(engine);
        }
        let task = sequencer.compose(sync_ticket(&blocks[1]));
        let ticket = composer.ticket().await;
        assert!(
            matches!(ticket.kind, TicketKind::RichSync(ref terms) if terms.l1_parent == l1_parent())
        );
        composer.submit(ticket.id, answer(&ticket)).await;
        let block = rich_of(&ticket, 0xfe).header.num_hash();
        match (ended(task).await, expected) {
            (Ok(drain), Ok(held)) => {
                assert_eq!(
                    drain.block.map(|rich| rich.header.num_hash()),
                    held.then_some(block)
                );
            }
            (Err(error), Err(expected)) => assert!(error.contains(expected), "{error}"),
            (result, expected) => panic!("{expected:?}: got {result:?}"),
        }
        match heard {
            Some(outcome) => assert_eq!(
                outcome_frame(composer).await,
                outcome_of(&ticket, block, outcome)
            ),
            None => composer.no_frame().await,
        }
        assert_eq!(sequencer.committer.last_header().hash(), blocks[1].hash());
        assert!(!sequencer.behind(0x1c), "{expected:?}");
    }
    // The last row's block is still held: the next ticket releases it first.
    let task = sequencer.compose(sync_ticket_due_soon(&blocks[1], &SystemClock));
    let released = outcome_frame(composer).await.outcome;
    assert_eq!(released, CandidateOutcome::NotPosted);
    composer.ticket().await;
    assert!(ended(task).await.unwrap().block.is_none());
    assert!(!sequencer.behind(0x1c), "silent past the deadline");
    assert!(
        !sequencer
            .engine
            .calls()
            .iter()
            .any(|call| matches!(call, EngineCall::Forkchoice(_))),
        "a rich Sync block is imported without moving the head"
    );
}

/// With under 100 ms left to the Sync block's compose deadline, no rich Sync
/// ticket is issued: the slot gets no block and the composer no ticket.
#[tokio::test]
async fn a_sync_ticket_is_not_issued_with_under_100_ms_to_compose() {
    let (sequencer, mut subscribers, blocks) = several(WAIT, &[0x1c]).await;
    let slot = sync_ticket_due_soon(&blocks[1], &SystemClock);
    // The compose deadline is the Sync block's timestamp less 1.3 s; ask
    // 70 ms before it.
    let asked_ms = slot.timestamp * 1_000 - 1_300 - 70;
    let wait_ms = asked_ms.saturating_sub(SystemClock.now_unix_ms());
    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
    let drain = ended(sequencer.compose(slot)).await.unwrap();
    assert!(drain.block.is_none());
    subscribers[0].no_frame().await;
}

/// On 5 s L1 and 1 s L2 blocks with a 2.5 s proof, the slack decides the time
/// from the Sync trigger to the compose deadline: 1300 ms leaves none, 1201
/// ms leaves 99, under the 100 a rich Sync ticket needs; 1200 ms leaves 100
/// and 900 ms leaves 400. On 12 s L1 and 2 s L2 blocks, a 2.9 s proof and 1 s
/// of slack leave none, and a 300 ms compose time moves the trigger a block
/// earlier, which leaves 1900.
#[test]
fn a_timing_must_leave_a_rich_sync_ticket_its_least_time() {
    let with_slack = |slack| eez_driver::RollupTiming::new(5_000, 1_000, 2_500, slack);
    let tight = eez_driver::RollupTiming::new(12_000, 2_000, 2_900, 1_000);
    let rows = [
        (with_slack(1_300), None),
        (with_slack(1_201), None),
        (with_slack(1_200), Some(100)),
        (with_slack(900), Some(400)),
        (tight, None),
        (tight.with_compose_time(300), Some(1_900)),
    ];
    for (timing, left_ms) in rows {
        timing.validate().unwrap();
        match (check_sync_compose_time(timing), left_ms) {
            (Ok(left), Some(left_ms)) => assert_eq!(left, Duration::from_millis(left_ms)),
            (Err(error), None) => {
                let error = error.to_string();
                assert!(error.contains("EEZ_SUBMISSION_SLACK_MS"), "{error}");
            }
            (checked, _) => panic!("{timing:?}: {checked:?}"),
        }
    }
}

/// Whether `task` is still running a while later.
async fn still_running<T>(task: &mut JoinHandle<T>) -> bool {
    tokio::time::timeout(Duration::from_millis(300), task)
        .await
        .is_err()
}

/// A is silent on a Sync ticket, which waits for it to its deadline: A falls
/// behind on Sync tickets alone. The next Sync ticket closes at once on B's
/// block, while a Live ticket still waits for A. A's "nothing to compose" in
/// time to that Sync ticket, closed early as it is, catches A up: the third
/// waits for it again though B sent a block. A's "not ready" to it puts A
/// behind again, and on the fourth B's "nothing to compose" closes nothing:
/// the ticket waits and takes A's block.
#[tokio::test]
async fn a_composer_behind_on_sync_tickets_is_not_waited_for_on_them_alone() {
    let (sequencer, mut composers, blocks) = several(WAIT, &[0xa, 0xb]).await;
    let nothing = || answer::Kind::Nothing(Unit {});
    let rich = |ticket: &Ticket, byte| rich_answer(rich_of(ticket, byte));
    let held = |drain: eez_composer::SyncDrain| drain.block.map(|rich| rich.header.num_hash());
    // A rich Sync ticket's deadline is its timestamp less 1.3 s.
    let deadline_ms = |slot: &eez_composer::SyncTicket| slot.timestamp * 1_000 - 1_300;

    let slot = sync_ticket_due_soon(&blocks[1], &SystemClock);
    let first_deadline = deadline_ms(&slot);
    let task = sequencer.compose(slot);
    let first = next_ticket(&mut composers).await;
    assert!(is_accepted(&composers[1].submit(first.id, nothing()).await));
    ended(task).await.unwrap();
    assert!(
        SystemClock.now_unix_ms() >= first_deadline,
        "it waited for A"
    );

    let slot = sync_ticket(&blocks[1]);
    let second_deadline = deadline_ms(&slot);
    let task = sequencer.compose(slot);
    let second = next_ticket(&mut composers).await;
    let b_block = rich_of(&second, 0xb).header.num_hash();
    assert!(is_accepted(
        &composers[1].submit(second.id, rich(&second, 0xb)).await
    ));
    assert_eq!(held(ended(task).await.unwrap()), Some(b_block));
    assert!(
        SystemClock.now_unix_ms() + 1_000 < second_deadline,
        "it closed on B's block"
    );

    let mut build = sequencer.build(SlotKind::Live, &blocks[1]);
    let live = next_ticket(&mut composers).await;
    assert!(is_accepted(
        &composers[1].submit_block(live.id, &blocks[2]).await
    ));
    assert!(still_running(&mut build).await, "a Live ticket waits for A");
    assert!(is_accepted(
        &composers[0].submit_block(live.id, &blocks[2]).await
    ));
    ended(build).await.unwrap();

    let late = composers[0].submit(second.id, nothing()).await;
    assert_eq!(refusal(&late), SubmitRefusal::Late, "{late:?}");
    let mut task = sequencer.compose(sync_ticket(&blocks[1]));
    outcome_frame(&mut composers[1]).await;
    let third = next_ticket(&mut composers).await;
    assert!(is_accepted(
        &composers[1].submit(third.id, rich(&third, 0xb)).await
    ));
    assert!(still_running(&mut task).await, "it waits for A again");
    let not_ready = answer::Kind::NotReady("its L1 node is behind".to_owned());
    assert!(is_accepted(&composers[0].submit(third.id, not_ready).await));
    ended(task).await.unwrap();

    let mut task = sequencer.compose(sync_ticket(&blocks[1]));
    outcome_frame(&mut composers[1]).await;
    let fourth = next_ticket(&mut composers).await;
    assert!(is_accepted(
        &composers[1].submit(fourth.id, nothing()).await
    ));
    assert!(
        still_running(&mut task).await,
        "B's nothing to compose does not close it"
    );
    assert!(is_accepted(
        &composers[0].submit(fourth.id, rich(&fourth, 0xa)).await
    ));
    let a_block = rich_of(&fourth, 0xa).header.num_hash();
    assert_eq!(held(ended(task).await.unwrap()), Some(a_block));
}

fn terms() -> RichSyncTerms {
    RichSyncTerms {
        l1_parent: l1_parent(),
        target: BundleTarget::NextBlock,
        budget: sync_ticket(&chain(1)[0]).budget,
        cursor: 7,
    }
}

/// A rich block whose user tx follows no table load: the block could not be
/// proven.
fn with_an_unpaired_user_tx(rich: &mut RichSyncBlock) {
    let plain = signed(7, 6290, 0);
    let mut txs = rich.block.body().transactions.clone();
    txs.push(EezTxEnvelope::Ethereum(plain.clone().into()));
    let header = rich.header.header();
    let block = block_with(
        header.parent_hash,
        header.number,
        header.timestamp,
        FEE_RECIPIENT,
        txs,
    );
    set_block(rich, block);
    // Listed as the answer's own, so only the pairing is wrong.
    rich.outbound_user_txs
        .push(Bytes::from(plain.encoded_2718()));
    rich.txs.push(BatchTx {
        hash: *plain.tx_hash(),
        sender: key(7).address(),
        direction: Direction::Outbound,
        nonce: 0,
    });
}

/// A rich block whose second inbound L1 tx its compositions name first: the
/// batch would chain its entries in an order the bundle does not call them.
fn with_inbound_txs_named_out_of_order(rich: &mut RichSyncBlock) {
    let second = signed(8, L1_CHAIN_ID, 0);
    rich.inbound_l1_txs.push(Bytes::from(second.encoded_2718()));
    rich.txs.push(BatchTx {
        hash: *second.tx_hash(),
        sender: key(8).address(),
        direction: Direction::Inbound,
        nonce: 0,
    });
    let composition = rich.compositions[0].0.clone();
    rich.compositions
        .insert(0, (composition, *second.tx_hash()));
}

/// A rich block is checked against its ticket and against its txs' bytes, so
/// a composer cannot misstate the txs its block and its bundle carry.
#[test]
fn every_rich_block_check_refuses_its_block() {
    let terms = terms();
    let ticket = Ticket {
        sequencer_instance: B128::repeat_byte(0x5c),
        id: 4,
        kind: TicketKind::RichSync(Box::new(terms.clone())),
        parent: BlockNumHash::new(80, B256::repeat_byte(0x80)),
        timestamp: 1_700_000_212,
    };
    let check =
        |rich: &RichSyncBlock| check_rich(rich, &ticket, &terms, &chain_spec(), L1_CHAIN_ID);
    assert_eq!(check(&rich_of(&ticket, 0xfe)), Ok(()));
    let rows: [(fn(&mut RichSyncBlock), &str); 16] = [
        // One field stands for every field of a listed tx: they are compared
        // whole.
        (
            |rich| rich.txs[0].sender = Address::repeat_byte(9),
            "by its bytes",
        ),
        (
            |rich| rich.txs[1].hash = TxHash::repeat_byte(9),
            "not among the txs",
        ),
        (|rich| rich.txs.push(rich.txs[0]), "listed twice"),
        (
            |rich| {
                rich.txs.pop();
            },
            "is not listed",
        ),
        (
            |rich| rich.outbound_user_txs = vec![Bytes::from_static(&[1])],
            "the outbound user txs are not the block's user txs",
        ),
        (
            |rich| rich.inbound_l1_txs.push(rich.inbound_l1_txs[0].clone()),
            "is carried twice",
        ),
        (
            |rich| {
                let other_chain = signed(6, L1_CHAIN_ID + 1, 11);
                rich.inbound_l1_txs[0] = Bytes::from(other_chain.encoded_2718());
                rich.txs[0].hash = *other_chain.tx_hash();
                rich.compositions[0].1 = *other_chain.tx_hash();
            },
            "is signed for chain",
        ),
        (
            |rich| rich.compositions[0].1 = TxHash::repeat_byte(7),
            "composition 0 names",
        ),
        (with_inbound_txs_named_out_of_order, "inbound L1 tx 0 is"),
        (|rich| rich.compositions.clear(), "has no composition"),
        (
            |rich| rich.compositions.push(rich.compositions[0].clone()),
            "there is no inbound L1 tx 1",
        ),
        (with_an_unpaired_user_tx, "follows no table load"),
        (
            |rich| rich.l1_context.parent_hash = B256::repeat_byte(0x42),
            "L1 context",
        ),
        // The block is the child of the ticket's parent at the ticket's
        // timestamp, which only the caller of the header rule can pass.
        (
            |rich| reheaded(rich, |header| header.parent_hash = B256::repeat_byte(0x79)),
            "parent_hash is ",
        ),
        (
            |rich| reheaded(rich, |header| header.timestamp += 1),
            "timestamp is ",
        ),
        // One field stands for the rest of the header rule, which is tested
        // with the rule.
        (
            |rich| reheaded(rich, |header| header.mix_hash = B256::with_last_byte(1)),
            "mix_hash is ",
        ),
    ];
    for (break_it, expected) in rows {
        let mut broken = rich_of(&ticket, 0xfe);
        break_it(&mut broken);
        let detail = check(&broken).unwrap_err();
        assert!(detail.contains(expected), "{expected}: {detail}");
    }
}

/// Composers A and B answer the Sync ticket on `parent` with a rich Sync
/// block each, A's the fuller; returns the ticket, both blocks and the block
/// held.
async fn two_rich_answers(
    sequencer: &Sequencer,
    subscribers: &mut [Subscriber],
    slot: eez_composer::SyncTicket,
) -> (Ticket, BlockNumHash, BlockNumHash, Option<BlockNumHash>) {
    let task = sequencer.compose(slot);
    let ticket = next_ticket(subscribers).await;
    let mut full = rich_of(&ticket, 0xa);
    reheaded(&mut full, fuller);
    let plain = rich_of(&ticket, 0xb);
    let blocks = (full.header.num_hash(), plain.header.num_hash());
    for (subscriber, rich) in subscribers.iter_mut().zip([full, plain]) {
        assert!(is_accepted(
            &subscriber.submit(ticket.id, rich_answer(rich)).await
        ));
    }
    let held = ended(task)
        .await
        .ok()
        .and_then(|drain| drain.block)
        .map(|rich| rich.header.num_hash());
    (ticket, blocks.0, blocks.1, held)
}

/// The prover rejects the held block: its composer hears so and is struck,
/// and the next answer is imported and returned to be proven, without asking
/// any composer again; staged, its composer is the batch's builder.
#[tokio::test]
async fn a_rejected_block_strikes_its_composer_and_the_next_answer_is_proven() {
    let (sequencer, mut subscribers, blocks) = several(WAIT, &[0xa, 0xb]).await;
    let (ticket, full, plain, held) = Box::pin(two_rich_answers(
        &sequencer,
        &mut subscribers,
        sync_ticket(&blocks[1]),
    ))
    .await;
    assert_eq!(held, Some(full), "the fuller block is held");
    let rejected = CandidateOutcome::Rejected {
        culprit: Some(rich_of(&ticket, 0xa).txs[0].hash),
        budget: sync_ticket(&blocks[1]).budget,
    };
    let next = sequencer
        .composer
        .candidate_outcome(1, rejected.clone())
        .await
        .unwrap()
        .expect("the next answer is proven");
    assert_eq!(next.header.num_hash(), plain);
    assert_eq!(
        sequencer.engine.calls(),
        [
            EngineCall::NewPayload(full.hash),
            EngineCall::NewPayload(plain.hash)
        ]
    );
    assert_eq!(
        outcome_frame(&mut subscribers[0]).await,
        outcome_of(&ticket, full, rejected)
    );
    assert!(sequencer.struck(0xa, &ticket) && !sequencer.struck(0xb, &ticket));

    let staged = CandidateOutcome::Staged {
        batch_id: B256::repeat_byte(0xb1),
    };
    let next = sequencer
        .composer
        .candidate_outcome(1, staged.clone())
        .await;
    assert!(next.unwrap().is_none());
    assert_eq!(
        outcome_frame(&mut subscribers[1]).await,
        outcome_of(&ticket, plain, staged)
    );
    subscribers[0].no_frame().await;
}

/// The held block's failure takes no next answer when another block would
/// fare no better, a prover that could not finish or a postBatch that cannot
/// be built, or when the ticket's deadline has passed; nor does the first
/// choice import a second block past that deadline, though it always imports
/// its first. The answer left is released as not taken. A postBatch that
/// cannot be built, a rejection and a block reth refuses strike its
/// composer; a prover failure does not, and reaches it as the batcher gave
/// it.
#[tokio::test]
async fn the_slot_ends_without_a_next_answer_when_none_could_be_proven() {
    let failed = |charge_attempt| CandidateOutcome::ProverFailed { charge_attempt };
    let rejected = CandidateOutcome::Rejected {
        culprit: None,
        budget: NO_BUDGET,
    };
    // The outcome, whether the block is taken late, and whether its composer
    // is struck. Late, a third composer stays silent, so the first import
    // starts at the deadline.
    let rows = [
        (Some(failed(false)), false, false),
        (Some(failed(true)), false, false),
        (Some(CandidateOutcome::NotPosted), false, true),
        (Some(rejected), true, true),
        // Reth refuses the first block after the deadline, before the cutoff.
        (None, true, true),
    ];
    for (ends, late, struck) in rows {
        let row = format!("{ends:?}, late: {late}");
        let secrets: &[u8] = if late { &[0xa, 0xb, 0xc] } else { &[0xa, 0xb] };
        let (sequencer, mut subscribers, blocks) = several(WAIT, secrets).await;
        let slot = if late {
            sync_ticket_due_soon(&blocks[1], &SystemClock)
        } else {
            sync_ticket(&blocks[1])
        };
        if ends.is_none() {
            // The deadline is the timestamp less 1.3 s, the cutoff 200 ms later.
            let refused_ms = slot.timestamp * 1_000 - 1_300 + 100;
            let wait = refused_ms.saturating_sub(SystemClock.now_unix_ms());
            let at = tokio::time::Instant::now() + std::time::Duration::from_millis(wait);
            sequencer
                .engine
                .answer_next(NewPayloadAnswer::InvalidAt(at));
        }
        let (ticket, full, plain, held) =
            Box::pin(two_rich_answers(&sequencer, &mut subscribers, slot)).await;
        let heard = match ends {
            Some(ends) => {
                assert_eq!(held, Some(full), "the fuller block is held");
                let next = sequencer.composer.candidate_outcome(1, ends.clone()).await;
                assert!(next.unwrap().is_none(), "{row}");
                ends
            }
            None => {
                assert_eq!(held, None, "no second block is imported past the deadline");
                CandidateOutcome::BlockRefused
            }
        };
        assert_eq!(
            outcome_frame(&mut subscribers[0]).await,
            outcome_of(&ticket, full, heard),
            "{row}"
        );
        assert_eq!(
            outcome_frame(&mut subscribers[1]).await,
            outcome_of(&ticket, plain, CandidateOutcome::NotPosted),
            "{row}"
        );
        assert_eq!(
            sequencer.engine.calls(),
            [EngineCall::NewPayload(full.hash)],
            "{row}"
        );
        assert_eq!(sequencer.struck(0xa, &ticket), struck, "{row}");
        assert!(!sequencer.struck(0xb, &ticket), "{row}");
    }
}

/// A and B send the same block X, C another, ranked A, C, B. Reth refuses X:
/// A hears so and is struck, C's block is held and staged, and B, whose X was
/// never imported again, hears X's verdict and is struck too.
#[tokio::test]
async fn a_copy_of_a_judged_block_gets_that_blocks_verdict() {
    let (sequencer, mut subscribers, blocks) = several(WAIT, &[0xa, 0xc, 0xb]).await;
    sequencer.engine.reject_next();
    let task = sequencer.compose(sync_ticket(&blocks[1]));
    let ticket = next_ticket(&mut subscribers).await;
    let (x, y) = (
        rich_of(&ticket, 0xa).header.num_hash(),
        rich_of(&ticket, 0xc).header.num_hash(),
    );
    for (subscriber, byte) in subscribers.iter_mut().zip([0xa, 0xc, 0xa]) {
        let answer = rich_answer(rich_of(&ticket, byte));
        assert!(is_accepted(&subscriber.submit(ticket.id, answer).await));
    }
    let held = ended(task).await.unwrap().block.unwrap();
    assert_eq!(held.header.num_hash(), y);
    let refused = outcome_of(&ticket, x, CandidateOutcome::BlockRefused);
    assert_eq!(outcome_frame(&mut subscribers[0]).await, refused);

    let staged = CandidateOutcome::Staged {
        batch_id: B256::repeat_byte(0xb1),
    };
    let next = sequencer
        .composer
        .candidate_outcome(1, staged.clone())
        .await;
    assert!(next.unwrap().is_none());
    assert_eq!(
        outcome_frame(&mut subscribers[1]).await,
        outcome_of(&ticket, y, staged)
    );
    assert_eq!(outcome_frame(&mut subscribers[2]).await, refused);
    assert!(sequencer.struck(0xa, &ticket) && sequencer.struck(0xb, &ticket));
    assert!(!sequencer.struck(0xc, &ticket));
    assert_eq!(
        sequencer.engine.calls(),
        [
            EngineCall::NewPayload(x.hash),
            EngineCall::NewPayload(y.hash)
        ]
    );
}

/// A and B send the same block, B with another anchor claim, A first. The
/// prover's rejection of A's answer does not judge B's, which the batch is
/// built from differently: B's is imported, proven in its place, and hears
/// its own outcome.
#[tokio::test]
async fn a_rejection_does_not_reach_another_answer_with_the_same_block() {
    let (sequencer, mut subscribers, blocks) = several(WAIT, &[0xa, 0xb]).await;
    let task = sequencer.compose(sync_ticket(&blocks[1]));
    let ticket = next_ticket(&mut subscribers).await;
    let block = rich_of(&ticket, 0xa).header.num_hash();
    let anchor = B256::repeat_byte(0xb0);
    let mut b = rich_of(&ticket, 0xa);
    b.candidates.anchor = anchor;
    for (subscriber, rich) in subscribers.iter_mut().zip([rich_of(&ticket, 0xa), b]) {
        let answer = rich_answer(rich);
        assert!(is_accepted(&subscriber.submit(ticket.id, answer).await));
    }
    let held = ended(task).await.unwrap().block.unwrap();
    assert_ne!(held.candidates.anchor, anchor, "A's answer is held");
    let rejected = CandidateOutcome::Rejected {
        culprit: None,
        budget: sync_ticket(&blocks[1]).budget,
    };
    let next = sequencer
        .composer
        .candidate_outcome(1, rejected.clone())
        .await
        .unwrap()
        .expect("B's answer is proven");
    assert_eq!(next.candidates.anchor, anchor);
    assert_eq!(
        sequencer.engine.calls(),
        [EngineCall::NewPayload(block.hash); 2]
    );
    assert_eq!(
        outcome_frame(&mut subscribers[0]).await,
        outcome_of(&ticket, block, rejected)
    );
    assert!(sequencer.struck(0xa, &ticket) && !sequencer.struck(0xb, &ticket));

    let staged = CandidateOutcome::Staged {
        batch_id: B256::repeat_byte(0xb1),
    };
    let next = sequencer
        .composer
        .candidate_outcome(1, staged.clone())
        .await;
    assert!(next.unwrap().is_none());
    assert_eq!(
        outcome_frame(&mut subscribers[1]).await,
        outcome_of(&ticket, block, staged)
    );
}

/// The frames `subscriber` gets until none comes for a while, heads left out.
async fn frames(subscriber: &mut Subscriber) -> Vec<frame::Kind> {
    let mut frames = Vec::new();
    while let Some(kind) = subscriber.next(std::time::Duration::from_millis(300)).await {
        if !matches!(kind, frame::Kind::Head(_)) {
            frames.push(kind);
        }
    }
    frames
}

/// A batch's outcome and dispositions reach only its builder: of the same
/// rich block from A and B, the earlier answer's composer, A. B hears its
/// block was not taken only once the slot is decided. While A's link is down
/// they wait in its session. A's record as the builder ends with the batch's
/// last disposition; a later one, and a minimal batch's, reach nobody.
#[tokio::test]
async fn outcomes_and_dispositions_reach_only_the_batchs_builder() {
    let (sequencer, mut subscribers, blocks) = several(WAIT, &[0xa, 0xb]).await;
    let task = sequencer.compose(sync_ticket(&blocks[1]));
    let ticket = next_ticket(&mut subscribers).await;
    let block = rich_of(&ticket, 0xfe).header.num_hash();
    for subscriber in &mut subscribers {
        let answer = rich_answer(rich_of(&ticket, 0xfe));
        assert!(is_accepted(&subscriber.submit(ticket.id, answer).await));
    }
    assert_eq!(
        ended(task).await.unwrap().block.unwrap().header.num_hash(),
        block
    );
    subscribers[1].no_frame().await;

    drop(subscribers.remove(0));
    let b = &mut subscribers[0];
    eventually("A disconnects", || {
        sequencer.composer.connected() == [secret(0xb).instance()]
    })
    .await;
    let staged = CandidateOutcome::Staged {
        batch_id: B256::repeat_byte(0xb1),
    };
    let next = sequencer
        .composer
        .candidate_outcome(1, staged.clone())
        .await;
    assert!(next.unwrap().is_none());
    assert_eq!(
        outcome_frame(b).await,
        outcome_of(&ticket, block, CandidateOutcome::NotPosted)
    );
    let minimal = BatchDisposition {
        txs: Vec::new(),
        ..disposition(0xb0, false)
    };
    sequencer
        .composer
        .dispose(1, vec![minimal, disposition(0xb1, true)]);
    sequencer
        .composer
        .dispose(1, vec![disposition(0xb1, false)]);

    let mut a = sequencer.subscribe_as(secret(0xa)).await;
    let got = frames(&mut a).await;
    let batches: Vec<Vec<B256>> = got
        .iter()
        .filter_map(|kind| match kind {
            frame::Kind::Dispose(dispose) => Some(
                Vec::<BatchDisposition>::from_wire(dispose)
                    .unwrap()
                    .iter()
                    .map(|disposition| disposition.batch_id)
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    assert!(
        matches!(&got[0], frame::Kind::Outcome(outcome)
            if TicketOutcome::from_wire(outcome).unwrap() == outcome_of(&ticket, block, staged)),
        "{got:?}"
    );
    assert_eq!(
        batches,
        [vec![B256::repeat_byte(0xb1)], vec![B256::repeat_byte(0xb1)]]
    );
    b.no_frame().await;

    sequencer
        .composer
        .dispose(1, vec![disposition(0xb1, false)]);
    a.no_frame().await;
    b.no_frame().await;
}

/// A batch's dispositions strike its builder once they say the batch failed
/// on L1 or was not included, and only once: a re-queue or a release strikes
/// no one, a charge does, and the exclusion after it strikes no more.
#[tokio::test]
async fn a_batch_that_fails_on_l1_strikes_its_builder_once() {
    let (sequencer, mut subscribers, blocks) = several(WAIT, &[0xa]).await;
    let task = sequencer.compose(sync_ticket(&blocks[1]));
    let ticket = next_ticket(&mut subscribers).await;
    let answer = rich_answer(rich_of(&ticket, 0xa));
    assert!(is_accepted(&subscribers[0].submit(ticket.id, answer).await));
    assert!(ended(task).await.unwrap().block.is_some());
    let staged = CandidateOutcome::Staged {
        batch_id: B256::repeat_byte(0xb1),
    };
    let next = sequencer.composer.candidate_outcome(1, staged).await;
    assert!(next.unwrap().is_none());
    let of_the_batch = |fate, keep_released| BatchDisposition {
        txs: vec![(TxHash::repeat_byte(0xb1), fate)],
        ..disposition(0xb1, keep_released)
    };
    for fate in [TxDisposition::Requeue, TxDisposition::Release] {
        sequencer
            .composer
            .dispose(1, vec![of_the_batch(fate, true)]);
        assert!(!sequencer.struck(0xa, &ticket), "{fate:?}");
    }
    sequencer
        .composer
        .dispose(1, vec![of_the_batch(TxDisposition::Charge, true)]);
    assert!(sequencer.struck(0xa, &ticket));
    // A second strike, at a ticket this much later, would outlast the first.
    let later = Ticket {
        id: ticket.id + STRIKE_TICKETS,
        ..ticket.clone()
    };
    sequencer.composer.lock().last_ticket = later.id;
    sequencer
        .composer
        .dispose(1, vec![of_the_batch(TxDisposition::Exclude, false)]);
    assert!(!sequencer.struck(0xa, &later));
}
