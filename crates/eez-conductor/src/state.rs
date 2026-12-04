use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Opaque payloads as base64 strings. serde_json writes a plain `Vec<u8>` as a
/// number array (~3.6 chars per byte), and these fields nest JSON documents,
/// which made the 16 MiB state cap hold a fraction of its size in real data.
pub(crate) mod base64_bytes {
    use std::collections::BTreeMap;

    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(crate) fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(bytes))
    }
    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(d)?)
            .map_err(D::Error::custom)
    }

    pub(crate) mod map {
        use super::{BTreeMap, Deserialize, Deserializer, Engine, Error, STANDARD, Serializer};
        use serde::ser::SerializeMap;

        pub(crate) fn serialize<S: Serializer>(
            map: &BTreeMap<String, Vec<u8>>,
            s: S,
        ) -> Result<S::Ok, S::Error> {
            let mut out = s.serialize_map(Some(map.len()))?;
            for (key, bytes) in map {
                out.serialize_entry(key, &STANDARD.encode(bytes))?;
            }
            out.end()
        }
        pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
            d: D,
        ) -> Result<BTreeMap<String, Vec<u8>>, D::Error> {
            BTreeMap::<String, String>::deserialize(d)?
                .into_iter()
                .map(|(key, text)| Ok((key, STANDARD.decode(text).map_err(D::Error::custom)?)))
                .collect()
        }
    }
}

/// A complete payload, rather than just a hash: takeover cannot depend on the
/// failed leader to serve the last block. Encoding belongs to the node adapter.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Head {
    pub hash: String,
    pub parent: String,
    pub number: u64,
    /// Settlement-origin identity checked by the application before replay.
    pub anchor: Option<(u64, String)>,
    #[serde(with = "base64_bytes")]
    pub payload: Vec<u8>,
    #[serde(with = "base64_bytes")]
    pub header: Vec<u8>,
}

/// An unsafe branch rooted in an L1-settled L2 block. `blocks` supplies any
/// ancestors absent from the journal and ends with the proposed head. A local
/// Deriver replacement and its first produced child must commit atomically.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Branch {
    pub settled: (u64, String),
    pub blocks: Vec<Head>,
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
        branch: Branch,
        #[serde(with = "base64_bytes")]
        checkpoint: Vec<u8>,
    },
    Checkpoint {
        #[serde(with = "base64_bytes")]
        data: Vec<u8>,
    },
    /// Durable authorization precedes dispatch. The value contains the exact
    /// signed transaction bytes and target, never instructions to sign again.
    Delivery {
        id: String,
        #[serde(with = "base64_bytes")]
        data: Vec<u8>,
        #[serde(with = "base64_bytes")]
        checkpoint: Vec<u8>,
        branch: Option<Branch>,
        expected: Option<String>,
    },
    RetireDelivery {
        id: String,
        #[serde(with = "base64_bytes")]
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
    #[serde(with = "base64_bytes")]
    pub checkpoint: Vec<u8>,
    #[serde(with = "base64_bytes::map")]
    pub deliveries: BTreeMap<String, Vec<u8>>,
}

impl State {
    pub(crate) fn apply(
        &mut self,
        command: Command,
        log_term: u64,
        log_node: u64,
    ) -> Result<(), String> {
        // These commands can only remove payload or change fixed-width integer
        // metadata. Its JSON representation grows by a bounded number of digits,
        // even across repeated activations. Let a full state activate and prune;
        // payload-bearing commands must still fit the admission limit.
        let maintenance = matches!(
            command.change,
            Change::Activate { .. } | Change::Prune { .. }
        );
        let mut next = self.clone();
        next.apply_inner(command, log_term, log_node)?;
        // Bound the snapshot as well as individual RPCs. An oversized state
        // must not commit successfully and then strand recovering replicas.
        if !maintenance
            && serde_json::to_vec(&next).map_err(|e| e.to_string())?.len() > 16 * 1024 * 1024
        {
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
                    branch,
                    checkpoint,
                } => {
                    if self.head.as_ref().map(|h| &h.hash) != expected.as_ref() {
                        return Err("committed head changed".into());
                    }
                    self.adopt_branch(branch)?;
                    self.checkpoint = checkpoint;
                }
                Change::Checkpoint { data } => self.checkpoint = data,
                Change::Delivery {
                    id,
                    data,
                    checkpoint,
                    branch,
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
                    if let Some(branch) = branch {
                        self.adopt_branch(branch)?;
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

    fn adopt_branch(&mut self, branch: Branch) -> Result<(), String> {
        let head = branch.blocks.last().ok_or("empty branch")?.clone();
        for block in branch.blocks {
            if let Some(existing) = self.blocks.get(&block.hash)
                && existing != &block
            {
                // The settlement anchor may advance without changing a block.
                if existing.parent != block.parent
                    || existing.number != block.number
                    || existing.payload != block.payload
                    || existing.header != block.header
                {
                    return Err("block identity reused with different contents".into());
                }
            }
            self.blocks.insert(block.hash.clone(), block);
        }
        let (settled_number, settled_hash) = branch.settled;
        let mut cursor = &head;
        while cursor.number > settled_number {
            if cursor.number == settled_number + 1 && cursor.parent == settled_hash {
                self.head = Some(head);
                return Ok(());
            }
            let parent = self
                .blocks
                .get(&cursor.parent)
                .ok_or("committed ancestry unavailable")?;
            if parent.number.checked_add(1) != Some(cursor.number) {
                return Err("non-contiguous committed ancestry".into());
            }
            cursor = parent;
        }
        if cursor.number != settled_number || cursor.hash != settled_hash {
            return Err("branch does not descend from its settled base".into());
        }
        self.head = Some(head);
        Ok(())
    }
}
