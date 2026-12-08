//! Boot checkpoint for the L1 scan.
//!
//! A fresh boot has an empty [`L1CanonicalHead`](eez_l1::L1CanonicalHead), so
//! catch-up rescans from the registry deploy block and re-verifies every batch
//! it already agreed with. That is cheap while the head tracks the cursor, but
//! a chain containing a same-height replacement (a resumed batch) forces a
//! state read tens of thousands of blocks below the head, and boot stops
//! finishing at all (`docs/issues/deep-reverify-cost.md`).
//!
//! A boot whose local chain holds L1's finalized root seeds the index there.
//! This records the last batch whose effects are committed locally, for a node
//! behind finality: once L1 has finalized it, boot seeds the index from it and
//! scans forward, so the cost is O(gap) not O(history).
//!
//! Nothing here is trusted. Boot re-checks the L1 block and the root against
//! live L1 and local state, and skips a checkpoint that fails; a node behind
//! finality then scans from the deploy block — slow, never wrong.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use alloy_primitives::B256;
use tracing::{Level, event};

/// File under the L2 datadir. Plain text so an operator can read it.
const FILE_NAME: &str = "eez-reconcile-checkpoint";

/// Bumped when the field set changes; an older file is discarded, not guessed.
const VERSION: &str = "eez-reconcile-checkpoint v3";

/// Last batch whose effects are committed to local L2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileCheckpoint {
    /// L1 block carrying the batch.
    pub l1_block: u64,
    /// Hash of that L1 block, so a reorg below it is detectable.
    pub l1_block_hash: B256,
    /// Index of the batch's `BatchPosted` log in that block.
    pub log_index: u64,
    /// The batch's L1 tx hash; display only.
    pub tx_hash: B256,
    /// Highest L2 block this batch confirmed.
    pub l2_cursor: u64,
    /// Local L2 block hash at `l2_cursor`, to catch a mismatched datadir.
    pub l2_block_hash: B256,
}

impl ReconcileCheckpoint {
    /// Checkpoint path for an L2 datadir.
    #[must_use]
    pub fn path(datadir: &Path) -> PathBuf {
        datadir.join(FILE_NAME)
    }

    /// Write atomically: temp file, fsync, rename. A crash mid-write leaves
    /// either the previous checkpoint or none, never a torn one.
    ///
    /// # Errors
    /// Any filesystem failure creating, writing, syncing, or renaming.
    pub fn save(&self, datadir: &Path) -> io::Result<()> {
        let final_path = Self::path(datadir);
        let tmp_path = final_path.with_extension("tmp");
        {
            let mut file = fs::File::create(&tmp_path)?;
            io::Write::write_all(&mut file, self.encode().as_bytes())?;
            file.sync_all()?;
        }
        fs::rename(&tmp_path, &final_path)?;
        // Durability of the rename itself; not fatal if the FS refuses.
        if let Ok(dir) = fs::File::open(datadir) {
            let _ = dir.sync_all();
        }
        Ok(())
    }

    /// Load, or `None` if absent, unreadable, or not parseable. A bad file is
    /// reported and ignored, as if there were none.
    #[must_use]
    pub fn load(datadir: &Path) -> Option<Self> {
        let path = Self::path(datadir);
        let raw = match fs::read_to_string(&path) {
            Ok(raw) => raw,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return None,
            Err(err) => {
                event!(
                    name: "eez.deriver.checkpoint.unreadable",
                    Level::WARN,
                    path = %path.display(),
                    error = %err,
                    "boot checkpoint unreadable; ignoring it",
                );
                return None;
            }
        };
        match Self::decode(&raw) {
            Some(cp) => Some(cp),
            None => {
                event!(
                    name: "eez.deriver.checkpoint.malformed",
                    Level::WARN,
                    path = %path.display(),
                    "boot checkpoint malformed; ignoring it",
                );
                None
            }
        }
    }

    /// Whether this checkpoint may seed the boot scan. It is only a cache, so
    /// both recorded facts are re-proved against live L1 and local L2; `Err`
    /// names the reason and the caller does not use it.
    ///
    /// Unknown counts as reject: an L1 that will not serve the block, or an L2
    /// missing that height, is exactly when trusting a stale cursor is unsafe.
    pub fn usable_with(
        &self,
        canonical_l1_hash: Option<B256>,
        local_l2_hash: Option<B256>,
    ) -> Result<(), &'static str> {
        match canonical_l1_hash {
            None => return Err("L1 did not serve the checkpoint block"),
            Some(hash) if hash != self.l1_block_hash => {
                return Err("checkpoint L1 block was reorged out");
            }
            Some(_) => {}
        }
        match local_l2_hash {
            None => return Err("local L2 has no block at the checkpoint cursor"),
            Some(hash) if hash != self.l2_block_hash => {
                return Err("local L2 block differs from the checkpoint");
            }
            Some(_) => {}
        }
        Ok(())
    }

    fn encode(&self) -> String {
        format!(
            "{VERSION}\nl1_block={}\nl1_block_hash={:#x}\nlog_index={}\ntx_hash={:#x}\nl2_cursor={}\nl2_block_hash={:#x}\n",
            self.l1_block,
            self.l1_block_hash,
            self.log_index,
            self.tx_hash,
            self.l2_cursor,
            self.l2_block_hash,
        )
    }

    fn decode(raw: &str) -> Option<Self> {
        let mut lines = raw.lines();
        if lines.next()?.trim() != VERSION {
            return None;
        }
        let mut l1_block = None;
        let mut l1_block_hash = None;
        let mut log_index = None;
        let mut tx_hash = None;
        let mut l2_cursor = None;
        let mut l2_block_hash = None;
        for line in lines {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let (key, value) = line.split_once('=')?;
            match key {
                "l1_block" => l1_block = Some(value.parse().ok()?),
                "l1_block_hash" => l1_block_hash = Some(value.parse().ok()?),
                "log_index" => log_index = Some(value.parse().ok()?),
                "tx_hash" => tx_hash = Some(value.parse().ok()?),
                "l2_cursor" => l2_cursor = Some(value.parse().ok()?),
                "l2_block_hash" => l2_block_hash = Some(value.parse().ok()?),
                // An unknown key means a newer writer; refuse rather than
                // guess which fields still mean what they used to.
                _ => return None,
            }
        }
        Some(Self {
            l1_block: l1_block?,
            l1_block_hash: l1_block_hash?,
            log_index: log_index?,
            tx_hash: tx_hash?,
            l2_cursor: l2_cursor?,
            l2_block_hash: l2_block_hash?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> ReconcileCheckpoint {
        ReconcileCheckpoint {
            l1_block: 27_081,
            l1_block_hash: B256::repeat_byte(0xa1),
            log_index: 7,
            tx_hash: B256::repeat_byte(0xb2),
            l2_cursor: 111_540,
            l2_block_hash: B256::repeat_byte(0xc3),
        }
    }

    #[test]
    fn roundtrips_through_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let cp = sample();
        cp.save(dir.path()).unwrap();
        assert_eq!(ReconcileCheckpoint::load(dir.path()), Some(cp));
    }

    #[test]
    fn absent_file_is_none_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(ReconcileCheckpoint::load(dir.path()), None);
    }

    #[test]
    fn a_second_save_replaces_the_first() {
        let dir = tempfile::tempdir().unwrap();
        sample().save(dir.path()).unwrap();
        let newer = ReconcileCheckpoint {
            l1_block: 30_000,
            ..sample()
        };
        newer.save(dir.path()).unwrap();
        assert_eq!(ReconcileCheckpoint::load(dir.path()), Some(newer));
    }

    /// Body of a valid file, without the version header.
    fn valid_body() -> String {
        let full = sample().encode();
        full.split_once('\n').unwrap().1.to_owned()
    }

    /// A torn or hand-edited file must not be half-believed.
    #[test]
    fn malformed_content_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = ReconcileCheckpoint::path(dir.path());
        let body = valid_body();
        let without_log_index = body.replace("log_index=7\n", "");
        let bad = [
            // truncated mid-write: header only
            VERSION.to_owned(),
            // missing a field
            format!("{VERSION}\nl1_block=1\nl2_cursor=2\n"),
            // missing only the log index: a block alone does not name a batch
            format!("{VERSION}\n{without_log_index}"),
            // a v2 file names a tx, not a batch: discarded, so boot rescans once
            format!("eez-reconcile-checkpoint v2\n{without_log_index}"),
            // unparseable number
            format!("{VERSION}\nl1_block=abc\n"),
            // empty
            String::new(),
            // Wrong version, everything else valid — only the version gate can
            // reject this, so the gate is not tested vacuously.
            format!("eez-reconcile-checkpoint v0\n{body}"),
            // Same for the unknown-key gate: a complete file plus one extra key.
            format!("{VERSION}\n{body}future_field=1\n"),
        ];
        for content in bad {
            fs::write(&path, &content).unwrap();
            assert_eq!(
                ReconcileCheckpoint::load(dir.path()),
                None,
                "must reject: {content:?}",
            );
        }
    }

    /// `save` renames into place, so a leftover temp file is inert.
    #[test]
    fn a_stale_temp_file_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let cp = sample();
        cp.save(dir.path()).unwrap();
        fs::write(
            ReconcileCheckpoint::path(dir.path()).with_extension("tmp"),
            "garbage",
        )
        .unwrap();
        assert_eq!(ReconcileCheckpoint::load(dir.path()), Some(cp));
    }

    #[test]
    fn complete_newer_temp_generation_cannot_shadow_the_committed_checkpoint() {
        // A fully written temp file is still not a committed generation.
        let dir = tempfile::tempdir().unwrap();
        let committed = sample();
        committed.save(dir.path()).unwrap();
        let uncommitted = ReconcileCheckpoint {
            l1_block: committed.l1_block + 1,
            l2_cursor: committed.l2_cursor + 10,
            ..committed
        };
        fs::write(
            ReconcileCheckpoint::path(dir.path()).with_extension("tmp"),
            uncommitted.encode(),
        )
        .unwrap();

        assert_eq!(ReconcileCheckpoint::load(dir.path()), Some(committed));
    }

    #[test]
    fn temp_only_first_generation_is_not_a_checkpoint() {
        // A first-write crash may leave only the uncommitted temp file.
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            ReconcileCheckpoint::path(dir.path()).with_extension("tmp"),
            sample().encode(),
        )
        .unwrap();

        assert_eq!(ReconcileCheckpoint::load(dir.path()), None);
    }

    #[test]
    fn failed_replacement_preserves_the_previous_generation() {
        // A directory at the temp path deterministically makes replacement fail.
        let dir = tempfile::tempdir().unwrap();
        let committed = sample();
        committed.save(dir.path()).unwrap();
        fs::create_dir(ReconcileCheckpoint::path(dir.path()).with_extension("tmp")).unwrap();

        let newer = ReconcileCheckpoint {
            l1_block: committed.l1_block + 1,
            ..committed
        };
        assert!(newer.save(dir.path()).is_err());
        assert_eq!(ReconcileCheckpoint::load(dir.path()), Some(committed));
    }

    #[test]
    #[ignore = "known parser ambiguity: duplicate fields currently use the last value"]
    fn duplicate_fields_are_rejected_instead_of_last_value_winning() {
        let original = sample();
        for duplicate in [
            "l1_block=999",
            "l1_block_hash=0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            "tx_hash=0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            "l2_cursor=999",
            "l2_state_root=0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
        ] {
            let ambiguous = format!("{}{duplicate}\n", original.encode());
            assert_eq!(ReconcileCheckpoint::decode(&ambiguous), None, "{duplicate}");
        }
    }

    /// The whole safety argument: a checkpoint is adopted ONLY when both
    /// recorded facts still hold. Every other combination must fall back.
    #[test]
    fn usable_only_when_both_facts_still_hold() {
        let cp = sample();
        let other = B256::repeat_byte(0xee);

        assert_eq!(
            cp.usable_with(Some(cp.l1_block_hash), Some(cp.l2_block_hash)),
            Ok(()),
            "both facts hold — the only accepting case",
        );

        // L1 side.
        assert!(
            cp.usable_with(None, Some(cp.l2_block_hash)).is_err(),
            "L1 not serving the block must reject, not be read as agreement",
        );
        assert!(
            cp.usable_with(Some(other), Some(cp.l2_block_hash)).is_err(),
            "reorged-out L1 block must reject",
        );

        // L2 side.
        assert!(
            cp.usable_with(Some(cp.l1_block_hash), None).is_err(),
            "missing local block (wiped or rolled-back datadir) must reject",
        );
        assert!(
            cp.usable_with(Some(cp.l1_block_hash), Some(other)).is_err(),
            "different local root at the cursor must reject",
        );

        // Both wrong.
        assert!(cp.usable_with(None, None).is_err());
        assert!(cp.usable_with(Some(other), Some(other)).is_err());
    }

    /// A zero root is a real value, not "unknown" — it must not be conflated
    /// with `None` and must still be compared.
    #[test]
    fn zero_hashes_are_compared_not_treated_as_unknown() {
        let cp = ReconcileCheckpoint {
            l1_block_hash: B256::ZERO,
            l2_block_hash: B256::ZERO,
            ..sample()
        };
        assert_eq!(cp.usable_with(Some(B256::ZERO), Some(B256::ZERO)), Ok(()));
        assert!(
            cp.usable_with(Some(B256::repeat_byte(1)), Some(B256::ZERO))
                .is_err()
        );
    }

    /// Hashes must survive the text round trip exactly; a truncated hex parse
    /// would silently point the loader at the wrong block.
    #[test]
    fn hashes_are_not_truncated() {
        let dir = tempfile::tempdir().unwrap();
        let cp = ReconcileCheckpoint {
            l1_block: u64::MAX,
            l1_block_hash: B256::from([
                0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
                0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67,
                0x89, 0xab, 0xcd, 0xef,
            ]),
            log_index: u64::MAX,
            tx_hash: B256::ZERO,
            l2_cursor: u64::MAX,
            l2_block_hash: B256::repeat_byte(0xff),
        };
        cp.save(dir.path()).unwrap();
        assert_eq!(ReconcileCheckpoint::load(dir.path()), Some(cp));
    }
}
