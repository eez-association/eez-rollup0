use alloy_primitives::B256;
use anyhow::{Context, Result, anyhow};

pub const BUNDLE_ACCEPTED: &str = "eez.node.l1_embedded.bundle.accepted";
pub const BUNDLE_DROPPED: &str = "eez.submitter.bundle.dropped";
pub const BUNDLE_MEMPOOL_FALLBACK: &str = "eez.submitter.bundle.mempool_fallback";
pub const DERIVER_REORG_NOOP: &str = "eez.deriver.l1.reorg.noop";
pub const DERIVER_REORG_RETREATED: &str = "eez.deriver.l1.reorg.retreated";
pub const DERIVER_STATE_DIVERGED_POST: &str = "eez.deriver.state.diverged_post";
pub const DERIVER_STATE_DIVERGED_PRE: &str = "eez.deriver.state.diverged_pre";
pub const DERIVER_RESUMED_PLACEMENT: &str = "eez.deriver.resumed.placement";
pub const DERIVER_RESUMED_APPENDED: &str = "eez.deriver.resumed.appended";
pub const DERIVER_SAFE_RETREATED_FOR_RESUME: &str = "eez.deriver.safe.retreated_for_resume";
pub const DERIVER_SAFE_ADVANCED: &str = "eez.deriver.safe.advanced";
pub const DERIVER_FINALIZED_ADVANCED: &str = "eez.deriver.finalized.advanced";
pub const DERIVER_SYNC_BLOCK_BUILT: &str = "eez.deriver.reconcile.sync_block_built";
pub const DERIVER_RESYNC_FAILED: &str = "eez.deriver.resync.failed";
pub const DERIVER_RESYNC_RECOVERED: &str = "eez.deriver.resync.recovered";
pub const DERIVER_COMMITTER_CLOSED: &str = "eez.deriver.committer.closed";
/// The deriver stops the node on an error no resync can fix.
pub const DERIVER_FATAL: &str = "eez.deriver.fatal";
pub const NODE_BOOT_CATCH_UP_FAILED: &str = "eez.node.deriver.boot_catch_up.failed";
/// A peers-mode node waits for its peers to serve the L1-finalized root.
pub const NODE_SYNC_WAITING_FOR_PEERS: &str = "eez.node.sync.waiting_for_peers";
pub const DERIVER_CATCH_UP_START: &str = "eez.deriver.catch_up.start";
/// A restarted composer rewinds to L1's cursor, dropping the blocks L1 never settled.
pub const COMPOSER_UNSETTLED_TAIL_DROPPED: &str = "eez.node.composer.unsettled_tail.dropped";
pub const COMPOSER_BUNDLE_DISPATCHED: &str = "eez.composer.bundle.dispatched";
/// The observer's verdict on a bundle; `settled` says whether L1 reached its endpoint.
pub const COMPOSER_BUNDLE_OBSERVED: &str = "eez.composer.bundle.observed";
pub const COMPOSER_SYNC_SLOT_INVOKED: &str = "eez.composer.sync_slot.invoked";
pub const COMPOSER_SYNC_SLOT_DRAIN: &str = "eez.composer.sync_slot.drain";
pub const COMPOSER_PHASE1_BUNDLE_DISPATCHED: &str = "eez.composer.phase1.bundle.dispatched";
pub const COMPOSER_HISTORICAL_CHUNK: &str = "eez.composer.emission.historical_chunk";
pub const COMPOSER_OUTBOUND_MULTICALL_UNSUPPORTED: &str =
    "eez.composer.cc_compose.outbound_multicall_unsupported";
pub const COMPOSER_POISON_EVICTION_COMPLETED: &str =
    "eez.composer.cc_compose.poison_eviction_completed";
pub const POOL_TX_REJECTED: &str = "eez.node.pool.tx_rejected";
pub const FOLLOWER_HEAD_ADVANCED: &str = "eez.node.follower.head.advanced";
pub const FOLLOWER_HEAD_REJECTED: &str = "eez.node.follower.head.rejected";
pub const P2P_MESSAGE_REJECTS: &str = "eez.p2p.message.rejects";
pub const L1_REORG_DETECTED: &str = "eez.l1_watcher.reorg.detected";
/// Where an L1-only boot seeded its index; `case` names which seed.
pub const DERIVER_L1_ONLY_SEED: &str = "eez.deriver.l1_only.seed";
/// The L1 watcher holds its seed block and polls; boot is done.
pub const L1_WATCHER_STARTED: &str = "eez.l1_watcher.started";
pub const TX_NONCE_CHAIN_EVICTED: &str = "eez.composer.recovery.nonce_chain_evicted";
/// L1 kept only some of a batch's entries — the composer's partial verdict.
pub const COMPOSER_SETTLED_PARTIAL: &str = "eez.composer.recovery.settled_partial";
/// A user_tx whose nonce is spent is not re-queued; if it reverted, its user resubmits.
pub const COMPOSER_NONCE_BURNED: &str = "eez.composer.recovery.nonce_burned";
/// The deriver rebuilt only the entries L1 ran.
pub const DERIVER_PARTIAL_CONSUMPTION: &str = "eez.deriver.reconcile.partial_consumption";
pub const TX_POISON_EVICTED: &str = "eez.composer.recovery.poison_evicted";
/// Rollback charged an exclusion to at least one recovered user transaction.
pub const COMPOSER_EXCLUSION_CHARGED: &str = "eez.composer.recovery.exclusion_charged";
pub const TX_EXCLUSION_EVICTED: &str = "eez.composer.recovery.exclusion_evicted";
pub const COMPOSER_RECOVERY_SUBSTITUTED: &str = "eez.composer.recovery.substituted";
/// The composer built a block for one of its sequencer's tickets.
pub const COMPOSER_BLOCK_BUILT: &str = "eez.composer.block.built";
/// The sequencer got a block for one of its tickets.
pub const SEQUENCER_TICKET_ANSWERED: &str = "eez.sequencer.ticket.answered";
/// No composer gave a block for a ticket; the sequencer built it itself.
pub const SEQUENCER_BLOCK_FALLBACK: &str = "eez.sequencer.block.fallback";
/// A Sync trigger left a block too little time for a ticket; the sequencer built it.
pub const SEQUENCER_BLOCK_BUILT_WITHOUT_TICKET: &str = "eez.sequencer.block.built_without_ticket";
/// A composer process the sequencer had no session for subscribed and got
/// one.
pub const SEQUENCER_COMPOSER_JOINED: &str = "eez.sequencer.composer.joined";
/// The composer carried out the sequencer's outcome for its rich Sync block.
pub const COMPOSER_OUTCOME_APPLIED: &str = "eez.composer.outcome.applied";
/// The composer follows another sequencer process: what it dropped and
/// re-queued.
pub const COMPOSER_SEQUENCER_RESTARTED: &str = "eez.composer.sequencer.restarted";
/// The drain dropped a held tx whose nonce its source chain has spent.
pub const COMPOSER_STALE_NONCE_EVICTED: &str = "eez.composer.cc_compose.stale_nonce_evicted";
/// The composer carried out a disposition that returned a batch's txs to its
/// pool.
pub const COMPOSER_RE_PUSHED: &str = "eez.composer.recovery.re_pushed";
/// A composer missed a ticket's deadline or was not ready. Its pace is kept
/// per kind of ticket: until it answers one of that kind in time, a ticket of
/// that kind waits for it only while no block has arrived.
pub const SEQUENCER_COMPOSER_SLOW: &str = "eez.sequencer.composer.slow";

pub const FATAL: &[&str] = &[
    NODE_BOOT_CATCH_UP_FAILED,
    DERIVER_RESYNC_FAILED,
    DERIVER_COMMITTER_CLOSED,
    DERIVER_FATAL,
    DERIVER_STATE_DIVERGED_PRE,
    DERIVER_STATE_DIVERGED_POST,
];

/// Event name prefixes of the components both processes of a pair run on
/// the same chain: the Deriver, the L1 watcher and the boot sequence. Their
/// events are read from the sequencer alone, so one step is never counted
/// twice. Every other event is read from every process, so a test finds it
/// wherever it is emitted; one emitted by both, such as
/// `eez.node.pool.tx_rejected`, counts each process's.
const SEQUENCER_ONLY_PREFIXES: &[&str] = &[
    "eez.deriver.",
    "eez.l1_watcher.",
    "eez.node.deriver.",
    "eez.node.sync.",
];

/// Whether the tests read the event `name` from the sequencer process of a
/// pair alone rather than from every process.
pub fn read_from_sequencer_only(name: &str) -> bool {
    SEQUENCER_ONLY_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// One machine-readable tracing record emitted by an EEZ process.
#[derive(Clone, Debug)]
pub struct NodeSignal {
    pub name: String,
    pub fields: serde_json::Map<String, serde_json::Value>,
}

impl NodeSignal {
    pub fn u64(&self, field: &str) -> Result<u64> {
        let value = self
            .fields
            .get(field)
            .ok_or_else(|| anyhow!("signal {} has no {field} field", self.name))?;
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
            .ok_or_else(|| anyhow!("signal {} field {field} is not a u64: {value}", self.name))
    }

    pub fn bool(&self, field: &str) -> Result<bool> {
        let value = self
            .fields
            .get(field)
            .ok_or_else(|| anyhow!("signal {} has no {field} field", self.name))?;
        value
            .as_bool()
            .ok_or_else(|| anyhow!("signal {} field {field} is not a bool: {value}", self.name))
    }

    pub fn b256(&self, field: &str) -> Result<B256> {
        let value = self
            .fields
            .get(field)
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| anyhow!("signal {} has no string {field} field", self.name))?;
        value
            .parse()
            .with_context(|| format!("signal {} has invalid {field}: {value}", self.name))
    }
}

/// Parse one JSON tracing line using the stable event schema shared by the
/// node and proof signer. Non-JSON and ordinary tracing records are ignored.
pub(crate) fn parse(line: &str) -> Option<NodeSignal> {
    parse_timed(line).map(|(_, signal)| signal)
}

/// [`parse`], with the record's timestamp.
pub(crate) fn parse_timed(line: &str) -> Option<(String, NodeSignal)> {
    let record = serde_json::from_str::<serde_json::Value>(line).ok()?;
    let timestamp = record
        .get("timestamp")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let fields = record.get("fields")?.as_object()?.clone();
    let name = fields.get("event_name")?.as_str()?.to_owned();
    Some((timestamp, NodeSignal { name, fields }))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn quoted_value(line: &str) -> Option<&str> {
        let start = line.find('"')? + 1;
        let end = line[start..].find('"')? + start;
        Some(&line[start..end])
    }

    fn declared_signals() -> Vec<&'static str> {
        let mut signals = Vec::new();
        let mut lines = include_str!("signals.rs").lines();
        while let Some(line) = lines.next() {
            let line = line.trim();
            if !line.starts_with("pub const ") || !line.contains(": &str =") {
                continue;
            }
            let value = quoted_value(line).or_else(|| lines.next().and_then(quoted_value));
            signals.push(value.expect("signal constant must contain a string literal"));
        }
        signals
    }

    fn visit_rust_sources(dir: &Path, visit: &mut impl FnMut(&str)) {
        for entry in std::fs::read_dir(dir).expect("read source directory") {
            let path = entry.expect("read source entry").path();
            if path.is_dir() {
                visit_rust_sources(&path, visit);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                let source = std::fs::read_to_string(&path).expect("read Rust source");
                visit(&source);
            }
        }
    }

    #[test]
    fn parses_stable_event_name_and_typed_fields() {
        let signal = parse(
            r#"{"fields":{"event_name":"eez.test.ready","rollup_id":7,"done":true,"root":"0x000000000000000000000000000000000000000000000000000000000000002a"}}"#,
        )
        .expect("structured signal");

        assert_eq!(signal.name, "eez.test.ready");
        assert_eq!(signal.u64("rollup_id").unwrap(), 7);
        assert!(signal.bool("done").unwrap());
        let mut expected_root = [0; 32];
        expected_root[31] = 42;
        assert_eq!(signal.b256("root").unwrap(), B256::from(expected_root));
    }

    #[test]
    fn ignores_human_only_or_malformed_records() {
        assert!(parse(r#"{"fields":{"message":"ready"}}"#).is_none());
        assert!(parse("not json").is_none());
    }

    #[test]
    fn every_tracked_signal_has_a_stable_event_name_field() {
        let mut sources = Vec::new();
        visit_rust_sources(&crate::repo_root().join("crates"), &mut |source| {
            sources.push(source.to_owned());
        });
        let source = sources.join("\n");

        // Tracing's JSON fields do not include the event metadata name. Every
        // signal in the E2E API therefore needs an explicit `event_name` field.
        for signal in declared_signals() {
            let metadata_name = format!("name: \"{signal}\"");
            let field_name = format!("event_name = \"{signal}\"");
            let emitted = source.matches(&metadata_name).count();
            let structured = source.matches(&field_name).count();
            assert!(emitted > 0, "tracked signal {signal} is never emitted");
            assert_eq!(
                structured, emitted,
                "every {signal} event must emit event_name so the E2E harness can observe it",
            );
        }
    }
}
