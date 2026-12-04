//! The composer process's side of the rich Sync path, against a real
//! sequencer server: when a Sync ticket is composed, which outcomes settle
//! the block it holds, and the release of a block whose answer is refused.

use std::sync::atomic::Ordering;
use std::time::Duration;

use alloy_eips::BlockNumHash;
use alloy_primitives::{B128, B256};
use eez_composer::{CandidateOutcome, Composer as _, RichSyncBlock, SyncTicket};
use eez_control_rpc::compose::v1::frame;
use eez_driver::SystemClock;
use eez_primitives::Block;
use reth_primitives_traits::SealedBlock;
use tokio::time::Instant;

use crate::support::{
    Composer, FEE_RECIPIENT, Sequencer, WAIT, chain, ended, eventually, l1_parent, rich_block,
    sync_ticket, sync_ticket_due_soon,
};
use crate::wire::{RichSyncTerms, TicketOutcome, Wire};
use crate::{FrameNumber, Request, Ticket, TicketKind};

/// A sequencer whose head is `chain[1]`, and a composer process holding it.
async fn pair() -> (Sequencer, Composer, SealedBlock<Block>) {
    let blocks = chain(2);
    let mut sequencer = Sequencer::start(WAIT).await;
    sequencer.publish(&blocks[1]);
    let composer = Composer::start(&sequencer, &blocks[1]).await;
    (sequencer, composer, blocks[1].clone())
}

/// A rich Sync block that passes the sequencer's checks for `slot`.
fn rich_for(slot: &SyncTicket) -> RichSyncBlock {
    rich_block(
        slot.parent.num_hash(),
        slot.timestamp,
        FEE_RECIPIENT,
        l1_parent().hash,
    )
}

/// A Sync ticket is composed only once this composer's L1 node holds the
/// ticket's L1 parent, with what the ticket names.
#[tokio::test]
async fn a_sync_ticket_is_composed_only_once_the_l1_node_holds_its_l1_parent() {
    let (sequencer, composer, parent) = pair().await;
    let composed = || composer.composition.composed.lock().unwrap().clone();
    composer
        .composition
        .l1_behind
        .store(true, Ordering::Relaxed);
    let never = ended(sequencer.compose(sync_ticket_due_soon(&parent, &SystemClock))).await;
    assert!(never.unwrap().block.is_none());
    assert!(composed().is_empty(), "composed without the L1 parent");

    let slot = sync_ticket(&parent);
    let rich = rich_for(&slot);
    composer.will_compose(rich_for(&slot));
    let task = sequencer.compose(slot.clone());
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(composed().is_empty(), "composed without the L1 parent");
    composer
        .composition
        .l1_behind
        .store(false, Ordering::Relaxed);
    let taken = ended(task).await.unwrap().block.unwrap();
    assert_eq!(taken.header.hash(), rich.header.hash());
    let composed = composed();
    assert_eq!(composed.len(), 1);
    assert_eq!(
        (
            composed[0].parent.hash(),
            composed[0].timestamp,
            composed[0].l1_parent,
            &composed[0].budget,
            composed[0].cursor
        ),
        (
            parent.hash(),
            slot.timestamp,
            l1_parent(),
            &slot.budget,
            slot.cursor
        )
    );
}

/// An outcome naming another block, or from another sequencer process,
/// settles nothing and is acknowledged; the held block still takes its own.
#[tokio::test]
async fn an_outcome_settles_only_the_block_it_names() {
    for from_another_process in [false, true] {
        let (sequencer, composer, parent) = pair().await;
        let slot = sync_ticket(&parent);
        composer.will_compose(rich_for(&slot));
        let drain = ended(sequencer.compose(slot)).await.unwrap();
        let held = drain.block.unwrap().header.num_hash();
        let ticket_id = sequencer.composer.held_ticket().unwrap();
        let stray = |block| TicketOutcome {
            ticket_id,
            block,
            outcome: CandidateOutcome::BlockRefused,
        };
        if from_another_process {
            let frame = FrameNumber {
                sequencer_instance: B128::repeat_byte(0x77),
                numbering: 1,
                seq: 1,
            };
            let outcome = stray(held);
            let request = Request::Outcome { frame, outcome };
            composer.requests.send(request).await.unwrap();
        } else {
            let other = BlockNumHash::new(held.number, B256::repeat_byte(0xee));
            let outcome = frame::Kind::Outcome(stray(other).to_wire());
            let process = sequencer.composer.connected()[0];
            let numbering = sequencer
                .composer
                .lock()
                .sessions
                .get(process)
                .unwrap()
                .outbox
                .numbering();
            sequencer
                .composer
                .push_frame(process, numbering, outcome)
                .unwrap();
        }
        sequencer
            .composer
            .candidate_outcome(1, CandidateOutcome::NotPosted)
            .await
            .unwrap();
        eventually("every frame is acknowledged", || {
            sequencer.composer.unacknowledged() == 0
        })
        .await;
        let outcomes = || composer.composition.outcomes.lock().unwrap().clone();
        eventually("the held block's outcome is applied", || {
            !outcomes().is_empty()
        })
        .await;
        assert_eq!(
            outcomes(),
            [CandidateOutcome::NotPosted],
            "from another process: {from_another_process}"
        );
    }
}

/// A refused rich Sync answer gets no outcome: the producer releases the
/// block on the refusal, uncharged.
#[tokio::test]
async fn a_refused_rich_answer_is_released_at_once() {
    let (sequencer, composer, parent) = pair().await;
    let slot = sync_ticket(&parent);
    composer.will_compose(rich_for(&slot));
    // A ticket the sequencer never issued: it refuses the answer.
    let ticket = Ticket {
        sequencer_instance: sequencer.composer.instance(),
        id: 1001,
        kind: TicketKind::RichSync(Box::new(RichSyncTerms {
            l1_parent: slot.l1_parent,
            target: slot.target,
            budget: slot.budget.clone(),
            cursor: slot.cursor,
        })),
        parent: parent.num_hash(),
        timestamp: slot.timestamp,
    };
    let deadline = Instant::now() + WAIT;
    composer
        .requests
        .send(Request::Ticket { ticket, deadline })
        .await
        .unwrap();
    eventually("the refused block is released", || {
        *composer.composition.outcomes.lock().unwrap() == vec![CandidateOutcome::NotPosted]
    })
    .await;
}
