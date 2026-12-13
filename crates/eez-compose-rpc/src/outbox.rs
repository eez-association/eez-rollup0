//! One composer session's outcome and dispose frames, kept until acknowledged.

use std::collections::VecDeque;

use eez_control_rpc::compose::v1::{Frame, frame};

/// Outcome and dispose frames kept for one composer process at most.
pub(crate) const MAX_UNACKNOWLEDGED: usize = 1024;

/// One session's outcome and dispose frames in sequence order, each kept until
/// its composer process acknowledges it, so a resubscription gets them again.
/// One past [`MAX_UNACKNOWLEDGED`] is refused: the process missed decisions
/// nothing can replay, and its session goes with every frame.
#[derive(Debug)]
pub(crate) struct Outbox {
    /// Unique within the sequencer process.
    numbering: u64,
    frames: VecDeque<Frame>,
    /// The sequence number of the last frame pushed; the first is 1.
    last: u64,
}

/// The frames lost past [`MAX_UNACKNOWLEDGED`], counting the one refused.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Overflow {
    pub(crate) frames: usize,
}

impl Outbox {
    pub(crate) fn new(numbering: u64) -> Self {
        Self {
            numbering,
            frames: VecDeque::new(),
            last: 0,
        }
    }

    /// Appends a frame of `kind` for `rollup_id`; returns its sequence number.
    ///
    /// # Errors
    ///
    /// [`MAX_UNACKNOWLEDGED`] frames await their acknowledgement.
    pub(crate) fn push(&mut self, rollup_id: u64, kind: frame::Kind) -> Result<u64, Overflow> {
        if self.frames.len() >= MAX_UNACKNOWLEDGED {
            return Err(Overflow {
                frames: self.frames.len() + 1,
            });
        }
        self.last += 1;
        self.frames.push_back(Frame {
            rollup_id: Some(rollup_id),
            kind: Some(kind),
            seq: Some(self.last),
        });
        Ok(self.last)
    }

    /// Drops the frames acknowledged in `numbering`, through `through`;
    /// false when `numbering` is not theirs.
    pub(crate) fn acknowledge(&mut self, numbering: u64, through: u64) -> bool {
        if self.numbering != numbering {
            return false;
        }
        while self
            .frames
            .front()
            .is_some_and(|frame| frame.seq.is_some_and(|seq| seq <= through))
        {
            self.frames.pop_front();
        }
        true
    }

    /// The unacknowledged frames after sequence number `after`, in order.
    pub(crate) fn after(&self, after: u64) -> Vec<Frame> {
        self.frames
            .iter()
            .filter(|frame| frame.seq.is_some_and(|seq| seq > after))
            .cloned()
            .collect()
    }

    pub(crate) fn len(&self) -> usize {
        self.frames.len()
    }

    pub(crate) const fn numbering(&self) -> u64 {
        self.numbering
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use eez_control_rpc::compose::v1::Dispose;

    /// An acknowledgement in another numbering drops nothing.
    #[test]
    fn an_acknowledgement_in_another_numbering_is_ignored() {
        let mut outbox = Outbox::new(3);
        outbox
            .push(1, frame::Kind::Dispose(Dispose::default()))
            .unwrap();
        assert!(!outbox.acknowledge(2, 1));
        assert_eq!(outbox.len(), 1);
    }
}
