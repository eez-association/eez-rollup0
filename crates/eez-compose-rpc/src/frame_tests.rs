//! Outcome and dispose frames on the subscription: their delivery across
//! subscriptions of one composer process, each session apart from the
//! others, and the bound on what a process leaves unacknowledged.

use std::time::Duration;

use alloy_primitives::B128;
use eez_control_rpc::compose::v1::{
    Acknowledgement, Dispose, compose_client::ComposeClient, frame,
};
use tonic::{Code, Status};

use crate::outbox::MAX_UNACKNOWLEDGED;
use crate::server::SUBSCRIBER_QUEUE;
use crate::support::{Sequencer, Subscriber, WAIT, config, secret};

const QUIET: Duration = Duration::from_millis(300);

/// The sequence number of the next frame, which must be a dispose frame.
async fn dispose_seq(subscriber: &mut Subscriber) -> u64 {
    let frame = tokio::time::timeout(WAIT, subscriber.stream.message())
        .await
        .expect("no frame")
        .unwrap()
        .expect("the stream ended");
    assert!(
        matches!(frame.kind, Some(frame::Kind::Dispose(_))),
        "expected a dispose frame, got {frame:?}"
    );
    frame
        .seq
        .expect("a dispose frame carries its sequence number")
}

/// Pushes a dispose frame for the session `subscriber` joined.
fn push_dispose(sequencer: &Sequencer, subscriber: &Subscriber) -> Option<u64> {
    let frame = frame::Kind::Dispose(Dispose::default());
    let composer = subscriber.secret.instance();
    sequencer
        .composer
        .push_frame(composer, subscriber.numbering, frame)
}

/// How `subscriber`'s subscription ended: the status it was ended with.
async fn ended_with(subscriber: &mut Subscriber) -> Status {
    let ended = tokio::time::timeout(WAIT, async {
        loop {
            match subscriber.stream.message().await {
                // Frames queued before the end may come first.
                Ok(Some(_)) => {}
                Ok(None) => panic!("the stream ended without its reason"),
                Err(status) => return status,
            }
        }
    })
    .await;
    ended.expect("the subscription was not ended")
}

/// A composer process subscribing again, even before its old connection is
/// noticed dead, ends the older subscription, keeps its session's numbering
/// and gets again what it has not acknowledged, in order. An acknowledgement
/// counts for the session its secret stands for, whichever connection sends
/// it, and not when it names another sequencer process. Another session's
/// stream goes on untouched.
#[tokio::test]
async fn a_sessions_frames_survive_its_reconnect_and_no_other_session_moves() {
    let sequencer = Sequencer::start(WAIT).await;
    let (a, b) = (secret(0xa), secret(0xb));
    let mut first = sequencer.subscribe_as(a).await;
    let mut other = sequencer.subscribe_as(b).await;
    assert_ne!(first.numbering, other.numbering);
    for _ in 0..3 {
        push_dispose(&sequencer, &first);
    }
    assert_eq!(push_dispose(&sequencer, &other), Some(1));
    for expected in 1..=3 {
        assert_eq!(dispose_seq(&mut first).await, expected);
    }
    assert_eq!(dispose_seq(&mut other).await, 1);
    let numbering = first.numbering;
    let acknowledge = |sequencer: B128, through| Acknowledgement {
        through: Some(through),
        sequencer_instance: sequencer.to_vec(),
        numbering: Some(numbering),
        secret: a.to_vec(),
    };
    let status = other
        .rpc
        .acknowledge(acknowledge(B128::repeat_byte(0x77), 3))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    other
        .rpc
        .acknowledge(acknowledge(first.sequencer, 1))
        .await
        .unwrap();
    assert_eq!(sequencer.composer.unacknowledged(), 3);

    let mut again = sequencer.subscribe_as(a).await;
    assert_eq!(ended_with(&mut first).await.code(), Code::Aborted);
    assert_eq!(again.numbering, numbering);
    assert_eq!(dispose_seq(&mut again).await, 2);
    assert_eq!(dispose_seq(&mut again).await, 3);
    assert_eq!(push_dispose(&sequencer, &other), Some(2));
    assert_eq!(dispose_seq(&mut other).await, 2, "B's stream goes on");
    assert_eq!(push_dispose(&sequencer, &again), Some(4));
    assert_eq!(dispose_seq(&mut again).await, 4);
}

/// What a process never read goes out again whole and in order, though it is
/// more than its writer's queue holds.
#[tokio::test]
async fn a_resend_larger_than_the_queue_arrives_whole_and_in_order() {
    let sequencer = Sequencer::start(WAIT).await;
    let process = secret(0xa);
    let count = 3 * SUBSCRIBER_QUEUE as u64;
    // Never read and never acknowledged: the writer fills the queue and waits.
    let first = sequencer.subscribe_as(process).await;
    for _ in 0..count {
        push_dispose(&sequencer, &first);
    }
    tokio::time::sleep(QUIET).await;
    drop(first);

    let mut again = sequencer.subscribe_as(process).await;
    for expected in 1..=count {
        assert_eq!(dispose_seq(&mut again).await, expected);
    }
    assert!(again.next(QUIET).await.is_none(), "nothing more");
}

/// A process that leaves the bound of frames unacknowledged loses them with
/// its session, its subscription ends and it is refused until it restarts;
/// another process is served in a session of its own, from 1.
#[tokio::test]
async fn a_process_that_leaves_too_many_frames_unacknowledged_is_refused() {
    let sequencer = Sequencer::start(WAIT).await;
    let process = secret(0xa);
    let mut subscriber = sequencer.subscribe_as(process).await;
    for expected in 1..=MAX_UNACKNOWLEDGED as u64 {
        assert_eq!(push_dispose(&sequencer, &subscriber), Some(expected));
        assert_eq!(dispose_seq(&mut subscriber).await, expected);
    }
    assert_eq!(
        push_dispose(&sequencer, &subscriber),
        None,
        "one more frame than the bound"
    );
    assert_eq!(sequencer.composer.unacknowledged(), 0);
    assert_eq!(ended_with(&mut subscriber).await.code(), Code::Aborted);

    let status = ComposeClient::connect(sequencer.url.clone())
        .await
        .unwrap()
        .subscribe(config().subscribe_request(process))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");

    let other = secret(0xb);
    let mut subscriber = sequencer.subscribe_as(other).await;
    assert_eq!(push_dispose(&sequencer, &subscriber), Some(1));
    assert_eq!(dispose_seq(&mut subscriber).await, 1);
}
