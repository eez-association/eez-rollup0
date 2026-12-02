use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// A complete payload, rather than just a hash: takeover cannot depend on the
/// failed leader to serve the last block. Encoding belongs to the node adapter.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Head {
    pub hash: String,
    pub parent: String,
    pub number: u64,
    /// Settlement-origin identity checked by the application before replay.
    pub anchor: Option<(u64, String)>,
    pub payload: Vec<u8>,
    pub header: Vec<u8>,
}

/// A fence captured before starting work. Never refreshed midway through a job.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct Session {
    pub term: u64,
    pub node: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Command {
    pub session: Session,
    pub change: Change,
}

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "conductor term={} node={}",
            self.session.term, self.session.node
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Change {
    Activate {
        epoch_ms: u64,
        expected_revision: u64,
    },
    /// Compare-and-set prevents a proposal computed on a displaced head from
    /// replacing the new head. Reconciliation may move height backwards.
    Head {
        expected: Option<String>,
        head: Head,
        checkpoint: Vec<u8>,
    },
    Checkpoint {
        data: Vec<u8>,
    },
    /// Durable authorization precedes dispatch. The value contains the exact
    /// signed transaction bytes and target, never instructions to sign again.
    Delivery {
        id: String,
        data: Vec<u8>,
        checkpoint: Vec<u8>,
        head: Option<Head>,
        expected: Option<String>,
    },
    RetireDelivery {
        id: String,
        checkpoint: Vec<u8>,
    },
    Prune {
        finalized: u64,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct State {
    pub session: Option<Session>,
    pub epoch_ms: u64,
    pub revision: u64,
    pub finalized: u64,
    pub head: Option<Head>,
    /// Indexed by hash, so same-height replacements remain recoverable.
    pub blocks: BTreeMap<String, Head>,
    pub checkpoint: Vec<u8>,
    pub deliveries: BTreeMap<String, Vec<u8>>,
}

impl State {
    pub(crate) fn apply(
        &mut self,
        command: Command,
        log_term: u64,
        log_node: u64,
    ) -> Result<(), String> {
        let mut next = self.clone();
        next.apply_inner(command, log_term, log_node)?;
        // Bound the snapshot as well as individual RPCs. An oversized state
        // must not commit successfully and then strand recovering replicas.
        if serde_json::to_vec(&next).map_err(|e| e.to_string())?.len() > 16 * 1024 * 1024 {
            return Err(
                "conductor application state exceeds 16 MiB; advance finality or reduce backlog"
                    .into(),
            );
        }
        *self = next;
        Ok(())
    }

    fn apply_inner(
        &mut self,
        command: Command,
        log_term: u64,
        log_node: u64,
    ) -> Result<(), String> {
        let revision = self.revision.checked_add(1).ok_or("revision exhausted")?;
        if command.session
            != (Session {
                term: log_term,
                node: log_node,
            })
        {
            return Err("proposal belongs to a former leader".into());
        }
        if let Change::Activate {
            epoch_ms,
            expected_revision,
        } = command.change
        {
            if self.revision != expected_revision {
                return Err("application state changed during reconciliation".into());
            }
            if self.session != Some(command.session) {
                self.epoch_ms =
                    epoch_ms.max(self.epoch_ms.checked_add(1).ok_or("epoch exhausted")?);
                self.session = Some(command.session);
            }
        } else {
            if self.session != Some(command.session) {
                return Err("leader has not reconciled and activated".into());
            }
            match command.change {
                Change::Head {
                    expected,
                    head,
                    checkpoint,
                } => {
                    if self.head.as_ref().map(|h| &h.hash) != expected.as_ref() {
                        return Err("committed head changed".into());
                    }
                    self.blocks.insert(head.hash.clone(), head.clone());
                    self.head = Some(head);
                    self.checkpoint = checkpoint;
                }
                Change::Checkpoint { data } => self.checkpoint = data,
                Change::Delivery {
                    id,
                    data,
                    checkpoint,
                    head,
                    expected,
                } => {
                    if self.head.as_ref().map(|h| &h.hash) != expected.as_ref() {
                        return Err("committed head changed".into());
                    }
                    if let Some(previous) = self.deliveries.get(&id)
                        && previous != &data
                    {
                        return Err("delivery identity reused with different bytes".into());
                    }
                    if let Some(head) = head {
                        self.blocks.insert(head.hash.clone(), head.clone());
                        self.head = Some(head);
                    }
                    self.deliveries.insert(id, data);
                    self.checkpoint = checkpoint;
                }
                Change::RetireDelivery { id, checkpoint } => {
                    self.deliveries.remove(&id);
                    self.checkpoint = checkpoint;
                }
                Change::Prune { finalized } => {
                    let head = self.head.as_ref().map(|h| h.hash.clone());
                    self.finalized = self.finalized.max(finalized);
                    self.blocks.retain(|hash, block| {
                        block.number >= self.finalized || Some(hash) == head.as_ref()
                    });
                }
                Change::Activate { .. } => unreachable!(),
            }
        }
        self.revision = revision;
        Ok(())
    }
}
