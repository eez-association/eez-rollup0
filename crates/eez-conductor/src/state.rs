use std::collections::{BTreeMap, BTreeSet};
use std::io;

use serde::{Deserialize, Serialize};

/// Opaque bytes in JSON records, never serde_json's number array (~3.6 chars
/// per byte). Bytes that are themselves a JSON object or array (checkpoints,
/// deliveries, payloads) are embedded verbatim: base64 text is a third larger
/// and compresses far worse on the wire. Anything else is a base64 string, and
/// older base64-only records still decode. Only `serde_json` readers can decode
/// the verbatim form, and never through `serde_json::Value`, which would turn
/// `u128` fees into floats.
pub(crate) mod base64_bytes {
    use std::collections::BTreeMap;

    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
    use serde_json::value::RawValue;

    fn verbatim(bytes: &[u8]) -> Option<Box<RawValue>> {
        if !matches!(
            (bytes.first(), bytes.last()),
            (Some(b'{'), Some(b'}')) | (Some(b'['), Some(b']'))
        ) {
            return None;
        }
        RawValue::from_string(String::from_utf8(bytes.to_vec()).ok()?).ok()
    }
    fn decode<E: Error>(raw: &RawValue) -> Result<Vec<u8>, E> {
        let text = raw.get();
        if text.starts_with('"') {
            let encoded: String = serde_json::from_str(text).map_err(E::custom)?;
            STANDARD.decode(encoded).map_err(E::custom)
        } else if text.starts_with(['{', '[']) {
            Ok(text.as_bytes().to_vec())
        } else {
            Err(E::custom("expected base64 text or a JSON object or array"))
        }
    }

    pub(crate) fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        match verbatim(bytes) {
            Some(raw) => raw.serialize(s),
            None => s.serialize_str(&STANDARD.encode(bytes)),
        }
    }
    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        decode(&Box::<RawValue>::deserialize(d)?)
    }

    pub(crate) mod map {
        use super::{BTreeMap, Deserialize, Deserializer, RawValue, Serializer, decode};
        use serde::ser::SerializeMap;

        pub(crate) fn serialize<S: Serializer>(
            map: &BTreeMap<String, Vec<u8>>,
            s: S,
        ) -> Result<S::Ok, S::Error> {
            struct Bytes<'a>(&'a [u8]);
            impl serde::Serialize for Bytes<'_> {
                fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                    super::serialize(self.0, s)
                }
            }
            let mut out = s.serialize_map(Some(map.len()))?;
            for (key, bytes) in map {
                out.serialize_entry(key, &Bytes(bytes))?;
            }
            out.end()
        }
        pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
            d: D,
        ) -> Result<BTreeMap<String, Vec<u8>>, D::Error> {
            BTreeMap::<String, Box<RawValue>>::deserialize(d)?
                .into_iter()
                .map(|(key, raw)| Ok((key, decode(&raw)?)))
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
    #[serde(with = "base64_bytes")]
    pub payload: Vec<u8>,
    #[serde(with = "base64_bytes")]
    pub header: Vec<u8>,
}

/// The committed head without its payload and header, which its stored row
/// holds ([`crate::Conductor::block`]).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommittedHead {
    pub hash: String,
    pub parent: String,
    pub number: u64,
}

impl From<&Head> for CommittedHead {
    fn from(head: &Head) -> Self {
        Self {
            hash: head.hash.clone(),
            parent: head.parent.clone(),
            number: head.number,
        }
    }
}

/// The log's base: the L1-confirmed L2 block, and the L1 block and log index
/// of the latest post that confirmed it. Until a post confirms any block it is
/// the L2 genesis block at L1 block 0 with a zero hash.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Base {
    pub l2_number: u64,
    pub l2_hash: String,
    pub l1_number: u64,
    pub l1_hash: String,
    /// The post's `BatchPosted` log index in its L1 block.
    pub l1_log_index: u64,
}

/// The refusal of a head write that breaks the descent rule.
pub const DESCENT_REFUSED: &str =
    "head descends from neither the committed head nor its L1-confirmed base";

/// A block's place in the chain: what the descent rule walks.
#[derive(Debug, Clone)]
pub(crate) struct Link {
    pub hash: String,
    pub number: u64,
    pub parent: String,
}

impl From<&Head> for Link {
    fn from(head: &Head) -> Self {
        Self {
            hash: head.hash.clone(),
            number: head.number,
            parent: head.parent.clone(),
        }
    }
}

/// A head write's blocks above its base. `blocks` supplies any ancestors absent
/// from the log and ends with the proposed head. A local Deriver replacement
/// and its first produced child must commit atomically.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Branch {
    pub base: Base,
    pub blocks: Vec<Head>,
}

pub use eez_coordination::Session;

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
    /// `clock_ms` is the activating member's wall clock in milliseconds,
    /// used only by the cluster's first activation.
    Activate {
        clock_ms: u64,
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
}

/// The application state without the blocks, which are rows of their own
/// table: the small record each applied entry rewrites.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct State {
    pub session: Option<Session>,
    /// The signed-head epoch: the first activation's clock, then the previous
    /// epoch plus 1 at each later activation.
    pub epoch: u64,
    pub revision: u64,
    /// Set by every head write, with the head.
    pub base: Option<Base>,
    pub head: Option<CommittedHead>,
    #[serde(with = "base64_bytes")]
    pub checkpoint: Vec<u8>,
    #[serde(with = "base64_bytes::map")]
    pub deliveries: BTreeMap<String, Vec<u8>>,
}

/// One stored block: its encoded [`Head`], with the number and parent its
/// height index needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Row {
    pub number: u64,
    pub parent: String,
    pub bytes: Vec<u8>,
}

/// What a command does to the stored blocks. It is written in the same
/// transaction as the state the command produced, or not at all.
#[derive(Debug, Default)]
pub(crate) struct RowChanges {
    /// Rows to write, by block hash.
    pub put: BTreeMap<String, Row>,
    /// Stored rows to delete, by number and hash.
    pub delete: BTreeSet<(u64, String)>,
}

/// The stored blocks, as a command reads them while it applies.
pub(crate) trait Rows {
    /// The encoded row of the stored block with this hash.
    fn get(&self, hash: &str) -> io::Result<Option<Vec<u8>>>;
    /// The parent of the block stored at `number` with this hash, if one is.
    fn parent(&self, number: u64, hash: &str) -> io::Result<Option<String>>;
    /// Each stored block below `number`: its number and hash.
    fn below(&self, number: u64) -> io::Result<Vec<(u64, String)>>;
}

/// Why applying a command changed nothing. A refusal is the command's
/// outcome and commits like any other; a storage error must stop the apply.
enum Failure {
    Refused(String),
    Storage(io::Error),
}

impl From<&str> for Failure {
    fn from(reason: &str) -> Self {
        Self::Refused(reason.into())
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Storage(error)
    }
}

fn storage_error(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

impl State {
    /// Apply `command` from a log entry of `(log_term, log_node)`. `Ok(Err)`
    /// is a refusal, which leaves the state and the rows unchanged; `Err` is a
    /// storage failure.
    pub(crate) fn apply(
        &mut self,
        command: Command,
        log_term: u64,
        log_node: u64,
        rows: &impl Rows,
    ) -> io::Result<Result<RowChanges, String>> {
        let mut next = self.clone();
        let mut changes = RowChanges::default();
        match next.apply_inner(command, log_term, log_node, rows, &mut changes) {
            Ok(()) => {}
            Err(Failure::Refused(reason)) => return Ok(Err(reason)),
            Err(Failure::Storage(error)) => return Err(error),
        }
        *self = next;
        Ok(Ok(changes))
    }

    fn apply_inner(
        &mut self,
        command: Command,
        log_term: u64,
        log_node: u64,
        rows: &impl Rows,
        changes: &mut RowChanges,
    ) -> Result<(), Failure> {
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
            clock_ms,
            expected_revision,
        } = command.change
        {
            if self.revision != expected_revision {
                return Err("application state changed during reconciliation".into());
            }
            if self.session != Some(command.session) {
                self.epoch = match self.epoch {
                    0 => clock_ms,
                    previous => previous.checked_add(1).ok_or("epoch exhausted")?,
                };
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
                    self.adopt_branch(branch, rows, changes)?;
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
                        self.adopt_branch(branch, rows, changes)?;
                    }
                    self.deliveries.insert(id, data);
                    self.checkpoint = checkpoint;
                }
                Change::RetireDelivery { id, checkpoint } => {
                    self.deliveries.remove(&id);
                    self.checkpoint = checkpoint;
                }
                Change::Activate { .. } => unreachable!(),
            }
        }
        self.revision = revision;
        Ok(())
    }

    /// Whether a head write of `blocks` on `base` keeps the descent rule here:
    /// the leader's check before it proposes. `Ok(Err)` is the refusal.
    pub(crate) fn check_head_write(
        &self,
        base: &Base,
        blocks: &[Link],
        rows: &impl Rows,
    ) -> io::Result<Result<(), String>> {
        match self.check_descent(base, blocks, rows) {
            Ok(()) => Ok(Ok(())),
            Err(Failure::Refused(reason)) => Ok(Err(reason)),
            Err(Failure::Storage(error)) => Err(error),
        }
    }

    /// The descent rule. Walking parents from the head, through `blocks` and
    /// then the stored rows, must reach the committed head above the base's
    /// height, or `base`; arriving at the base's height on another block
    /// fails. The base moves to a lower L2 number only on another L1 block,
    /// and to another block at its height on the same L1 block only by a
    /// later post there, which resumed the batch that confirmed it.
    fn check_descent(&self, base: &Base, blocks: &[Link], rows: &impl Rows) -> Result<(), Failure> {
        let refused = || Failure::Refused(DESCENT_REFUSED.into());
        if let Some(stored) = &self.base
            && stored.l1_number == base.l1_number
            && stored.l1_hash == base.l1_hash
            && (base.l2_number < stored.l2_number
                || (base.l2_number == stored.l2_number
                    && base.l2_hash != stored.l2_hash
                    && base.l1_log_index <= stored.l1_log_index))
        {
            return Err(refused());
        }
        let head = blocks.last().ok_or("empty branch")?;
        let committed = self.head.as_ref().map(|h| h.hash.as_str());
        let (mut number, mut hash, mut parent) =
            (head.number, head.hash.clone(), head.parent.clone());
        loop {
            if number <= base.l2_number {
                let at_base = number == base.l2_number && hash == base.l2_hash;
                return if at_base { Ok(()) } else { Err(refused()) };
            }
            if number == base.l2_number + 1 {
                return if parent == base.l2_hash {
                    Ok(())
                } else {
                    Err(refused())
                };
            }
            if Some(hash.as_str()) == committed {
                return Ok(());
            }
            let written = blocks.iter().find(|link| link.hash == parent);
            let grandparent = match written {
                Some(link) if link.number.checked_add(1) == Some(number) => link.parent.clone(),
                Some(_) => return Err(refused()),
                None => rows.parent(number - 1, &parent)?.ok_or_else(refused)?,
            };
            number -= 1;
            hash = std::mem::replace(&mut parent, grandparent);
        }
    }

    /// A head write: check the descent rule, store the branch's blocks, then
    /// take the head and the base and delete the stored blocks at or below the
    /// base except the head.
    fn adopt_branch(
        &mut self,
        branch: Branch,
        rows: &impl Rows,
        changes: &mut RowChanges,
    ) -> Result<(), Failure> {
        let links: Vec<Link> = branch.blocks.iter().map(Link::from).collect();
        self.check_descent(&branch.base, &links, rows)?;
        let head = CommittedHead::from(branch.blocks.last().ok_or("empty branch")?);
        for block in branch.blocks {
            let bytes = serde_json::to_vec(&block).map_err(storage_error)?;
            let existing = match changes.put.get(&block.hash) {
                Some(row) => Some(row.bytes.clone()),
                None => rows.get(&block.hash)?,
            };
            if let Some(existing) = existing {
                if existing != bytes {
                    return Err("block identity reused with different contents".into());
                }
                continue;
            }
            let row = Row {
                number: block.number,
                parent: block.parent,
                bytes,
            };
            changes.put.insert(block.hash, row);
        }
        let base_number = branch.base.l2_number;
        self.head = Some(head);
        self.base = Some(branch.base);
        self.delete_through(base_number, rows, changes)
    }

    /// Delete every block at or below `number` except the committed head: the
    /// stored rows, and any row this command wrote.
    fn delete_through(
        &mut self,
        number: u64,
        rows: &impl Rows,
        changes: &mut RowChanges,
    ) -> Result<(), Failure> {
        let head = self.head.as_ref().map(|h| h.hash.clone());
        for (stored_number, hash) in rows.below(number.saturating_add(1))? {
            if Some(&hash) != head.as_ref() {
                changes.put.remove(&hash);
                changes.delete.insert((stored_number, hash));
            }
        }
        changes
            .put
            .retain(|hash, row| row.number > number || Some(hash) == head.as_ref());
        Ok(())
    }
}

#[cfg(test)]
mod encoding_tests {
    use super::*;

    #[test]
    fn json_bytes_round_trip_verbatim_and_others_as_base64() {
        // A u128 fee above u64::MAX must survive byte for byte.
        let checkpoint =
            br#"{"1":[{"fee":340282366920938463463374607431768211455}, [] ]}"#.to_vec();
        for bytes in [
            checkpoint.clone(),
            b"*".to_vec(),
            b"\"quoted\"".to_vec(),
            Vec::new(),
        ] {
            let change = Change::Checkpoint {
                data: bytes.clone(),
            };
            let json = serde_json::to_vec(&change).unwrap();
            let Change::Checkpoint { data } = serde_json::from_slice(&json).unwrap() else {
                panic!("variant changed");
            };
            assert_eq!(data, bytes);
        }
        let json = serde_json::to_string(&Change::Checkpoint { data: checkpoint }).unwrap();
        assert!(
            json.contains("340282366920938463463374607431768211455"),
            "{json}"
        );
        let legacy = r#"{"Checkpoint":{"data":"Kg=="}}"#;
        let Change::Checkpoint { data } = serde_json::from_str(legacy).unwrap() else {
            panic!("variant changed");
        };
        assert_eq!(data, b"*");
    }
}
