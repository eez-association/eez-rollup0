//! Rollup adapter for the operational Raft log. Settlement still belongs to L1.
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use alloy_consensus::{BlockHeader as _, Header};
use alloy_primitives::B256;
use alloy_rpc_types_engine::ExecutionData;
use eez_composer::{Batcher, OptimisticallyIncluded};
use eez_conductor::{
    Authority, Conductor,
    state::{Branch, Change, Head, Session},
};
use eez_driver::{
    BlockCommitterHandle, DriverError, DriverResult, block_committer::PayloadJournal,
};
use eez_engine::EezEngineTypes;
use eez_l1::{L1CanonicalHead, L1Reader};
use eez_node::{Replication, SequencerContext, Shutdown};
use eyre::{Result, WrapErr as _, bail, eyre};
use reth_primitives_traits::SealedHeader;
use reth_storage_api::{BlockReader, StateProviderFactory};

/// Launch the standalone sequencer, optionally with a replicated journal.
pub fn run() -> Result<()> {
    eez_node::run_sequencer(|path| {
        let config: eez_conductor::Config = serde_json::from_slice(
            &std::fs::read(path)
                .wrap_err_with(|| format!("reading EEZ_CONDUCTOR_CONFIG {path}"))?,
        )?;
        config.validate()?;
        Ok(Box::new(Replicated(config)))
    })
}

struct Replicated(eez_conductor::Config);

#[async_trait::async_trait]
impl Replication for Replicated {
    async fn start(self: Box<Self>, ctx: SequencerContext) -> Result<Shutdown> {
        let mut config = self.0;
        config.cluster = format!(
            "{}:{}:{}:{}:{}",
            config.cluster, ctx.chain_id, ctx.registry, ctx.rollup_id, ctx.genesis_hash
        );
        ctx.composers.stand_by();
        let conductor = Arc::new(Conductor::start(config).await?);
        let recovery = RecoveryState {
            rollup_id: ctx.rollup_id,
            ledger: ctx.ledger,
            refused: ctx.refused,
        };
        let source = recovery.clone();
        conductor.install_checkpoint(Arc::new(move || source.checkpoint()))?;
        ctx.committer.install_journal(Arc::new(Journal(
            conductor.clone(),
            ctx.l1_head.clone(),
            ctx.provider.clone(),
        )))?;
        ctx.executor.spawn_critical_task(
            "sequencer replication",
            control(
                conductor.clone(),
                ctx.committer,
                ctx.provider,
                ctx.batcher,
                recovery,
                ctx.l1_head,
                ctx.reader,
                ctx.composers,
            ),
        );
        Ok(Box::pin(async move { conductor.shutdown().await }))
    }
}

// The sequencer owns the batch ledger and exclusion windows. Candidate
// queues and transaction bodies belong to the remote composers.
#[derive(Clone)]
struct RecoveryState {
    rollup_id: u64,
    ledger: Arc<OptimisticallyIncluded>,
    refused: eez_driver::RefusedTxs,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Checkpoint<L> {
    // Keep the v3 checkpoint keyed by rollup, even with one ledger per node.
    ledgers: BTreeMap<u64, L>,
    refused: Vec<(B256, u64)>,
}

impl RecoveryState {
    fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&Checkpoint {
            ledgers: BTreeMap::from([(self.rollup_id, self.ledger.as_ref())]),
            refused: self.refused.checkpoint(),
        })
        .map_err(|e| e.to_string())
    }

    fn restore(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty() {
            return Ok(());
        }
        let mut saved: Checkpoint<OptimisticallyIncluded> =
            serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        let Some(ledger) = saved.ledgers.remove(&self.rollup_id) else {
            return Err("checkpoint missing the sequencer rollup".into());
        };
        if !saved.ledgers.is_empty() {
            return Err("checkpoint contains an unexpected rollup".into());
        }
        self.refused.merge(saved.refused);
        self.ledger.replace(ledger);
        Ok(())
    }
}

struct Journal<P>(Arc<Conductor>, Arc<L1CanonicalHead>, P);

impl<P> Journal<P>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>,
{
    /// Called with the operations and reconciliation locks held. L1 derivation
    /// can adopt blocks without Raft authority, including on standbys. Gather
    /// any such parents in the same write as the next produced head/delivery.
    fn branch(&self, payload: &ExecutionData, header: &SealedHeader<Header>) -> Result<Branch> {
        let safe = self
            .2
            .sealed_header(self.1.cursor())?
            .ok_or_else(|| eyre!("L1-settled local header unavailable"))?;
        let state = self.0.state();
        let mut cursor = encode(payload, header, &self.1)?;
        let mut blocks = vec![cursor.clone()];
        while cursor.number > safe.number {
            if cursor.number == safe.number + 1 {
                if cursor.parent != safe.hash().to_string() {
                    bail!("proposed branch does not descend from L1");
                }
                break;
            }
            let parent = if let Some(parent) = state.blocks.get(&cursor.parent) {
                parent.clone()
            } else {
                let hash: B256 = cursor.parent.parse()?;
                let block = self
                    .2
                    .block_by_hash(hash)?
                    .ok_or_else(|| eyre!("local parent block unavailable"))?;
                let payload = ExecutionData::from_block_unchecked(hash, &block);
                let header = SealedHeader::seal_slow(block.header);
                let parent = encode(&payload, &header, &self.1)?;
                blocks.push(parent.clone());
                parent
            };
            if parent.number.checked_add(1) != Some(cursor.number) || parent.hash != cursor.parent {
                bail!("non-contiguous local ancestry");
            }
            cursor = parent;
        }
        if cursor.number < safe.number
            || (cursor.number == safe.number && cursor.hash != safe.hash().to_string())
        {
            bail!("proposed branch is behind L1");
        }
        blocks.reverse();
        Ok(Branch {
            settled: (safe.number, safe.hash().to_string()),
            blocks,
        })
    }
}

fn coordination(error: impl std::fmt::Display) -> DriverError {
    DriverError::Coordination(error.to_string())
}

fn encode(
    payload: &ExecutionData,
    header: &SealedHeader<Header>,
    l1_head: &L1CanonicalHead,
) -> Result<Head> {
    Ok(Head {
        hash: header.hash().to_string(),
        parent: header.parent_hash().to_string(),
        number: header.number,
        anchor: l1_head
            .last_indexed()
            .map(|r| (r.post.l1_block, r.post.l1_block_hash.to_string())),
        payload: serde_json::to_vec(payload)?,
        header: serde_json::to_vec(header.header())?,
    })
}

fn decode(head: &Head) -> Result<(ExecutionData, SealedHeader<Header>)> {
    let header = SealedHeader::seal_slow(serde_json::from_slice::<Header>(&head.header)?);
    let payload: ExecutionData = serde_json::from_slice(&head.payload)?;
    if header.hash().to_string() != head.hash
        || header.parent_hash().to_string() != head.parent
        || header.number != head.number
        || payload.payload.block_hash() != header.hash()
    {
        bail!("committed payload/header identity mismatch");
    }
    Ok((payload, header))
}

#[async_trait::async_trait]
impl<P> PayloadJournal<EezEngineTypes> for Journal<P>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header> + Send + Sync + 'static,
{
    fn authority(&self) -> Arc<dyn Authority> {
        self.0.clone()
    }

    async fn commit(
        &self,
        session: Session,
        payload: &ExecutionData,
        header: &SealedHeader<Header>,
    ) -> DriverResult<()> {
        // No quorum read first: the term-fenced write below is the fence.
        let result = async {
            let previous = self.0.state().head.map(|h| h.hash);
            if previous.as_deref() == Some(header.hash().to_string().as_str()) {
                return Ok(());
            }
            self.0
                .write(
                    session,
                    Change::Head {
                        expected: previous,
                        branch: self.branch(payload, header)?,
                        checkpoint: self.0.checkpoint_data()?,
                    },
                )
                .await
        }
        .await;
        if result.is_err() {
            self.0.pause();
        }
        result.map_err(coordination)
    }

    async fn checkpoint(&self, session: Session) -> DriverResult<()> {
        self.0.save_checkpoint(session).await.map_err(coordination)
    }

    async fn delivery(
        &self,
        session: Session,
        id: String,
        data: Vec<u8>,
        block: Option<(&ExecutionData, &SealedHeader<Header>)>,
    ) -> DriverResult<()> {
        let branch = block
            .map(|(payload, header)| self.branch(payload, header))
            .transpose()
            .map_err(coordination)?;
        self.0
            .write(
                session,
                Change::Delivery {
                    id,
                    data,
                    checkpoint: self.0.checkpoint_data().map_err(coordination)?,
                    branch,
                    expected: self.0.state().head.map(|h| h.hash),
                },
            )
            .await
            .map_err(coordination)
    }
}

/// Keep replicas warm and promote only after importing the committed branch and
/// restoring its ledger. Never replace an L1-settled block with a Raft block.
#[allow(clippy::too_many_arguments)]
async fn control<P>(
    conductor: Arc<Conductor>,
    committer: BlockCommitterHandle<EezEngineTypes>,
    provider: P,
    batcher: Batcher<P>,
    recovery: RecoveryState,
    l1_head: Arc<L1CanonicalHead>,
    reader: L1Reader,
    remote: eez_compose_rpc::RemoteComposers,
) where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>
        + StateProviderFactory
        + Clone
        + Send
        + Sync
        + 'static,
{
    let mut ticks = tokio::time::interval(Duration::from_millis(100));
    let mut last_candidate = None;
    let mut serving = None;
    loop {
        ticks.tick().await;
        let candidate = conductor.candidate();
        if candidate != last_candidate {
            last_candidate = candidate;
            conductor.progress().await;
        }
        let stalled = conductor.stalled().await;
        if candidate.is_some() && stalled {
            conductor.quarantine();
            tracing::warn!(
                ?candidate,
                "sequencer stalled or unable to reconcile; quarantined pending recovery"
            );
        }
        let candidate = conductor.candidate();
        if serving.is_some_and(|s| !conductor.is_current(s)) {
            remote.stand_by();
            serving = None;
        }
        // The controller must keep checking health while a stuck operation owns
        // this lock. A stale operation cannot publish in the successor's term.
        let Ok(_operation) = conductor.operations().try_lock() else {
            continue;
        };
        // Rewinds may be initiated by L1 or existing optimistic recovery:
        // serialize them into the same log before signing or producing. The
        // Deriver can hold this lock for a whole catch-up, so waiting for it is
        // not charged to the RPC budget below; that would pause a healthy leader.
        // Bounded, though: the health check above must still run if it hangs.
        let Ok(reconcile) =
            tokio::time::timeout(conductor.health_timeout(), committer.begin_reconcile()).await
        else {
            continue;
        };
        let result = tokio::time::timeout(conductor.timeout() * 3, async {
            if conductor.is_ready() {
                let session = conductor.session().await?;
                commit_local_head(&conductor, session, &committer, &provider, &l1_head).await?;
                if l1_head.finalized_l2() > conductor.state().finalized {
                    conductor.write(session, Change::Prune { finalized: l1_head.finalized_l2() }).await?;
                }
                batcher.resume_deliveries().map_err(eyre::Report::msg)?;
                return Ok::<_, eyre::Report>(());
            }
            if let Some(session) = candidate { conductor.confirm(session).await?; }
            let expected_revision = conductor.state().revision;
            let superseded = restore(&conductor, &committer, &batcher, &provider, &recovery, &l1_head, &reader).await?;
            if conductor.is_quarantined() && conductor.resume_campaigning(expected_revision).await {
                tracing::info!("application reconciled; sequencer eligible for leadership again");
            }
            if let Some(session) = candidate {
                // The checkpoint can predate an L1 reorg this node already consumed.
                // Re-queued settlements leave a restored block L1 no longer backs:
                // retreat to the cursor as the Deriver did, then journal that head.
                let rolled_out = batcher
                    .reconcile_restored_settlements(conductor.timeout())
                    .await
                    .map_err(eyre::Report::msg)?;
                if rolled_out {
                    let safe = provider
                        .sealed_header(l1_head.cursor())?
                        .ok_or_else(|| eyre!("L1-confirmed local header unavailable"))?;
                    batcher.retreat_to(safe).await.map_err(eyre::Report::msg)?;
                }
                let superseded = superseded || rolled_out;
                conductor.activate(session, u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?, expected_revision).await?;
                if superseded || conductor.state().head.is_none() {
                    commit_local_head(&conductor, session, &committer, &provider, &l1_head).await?;
                }
                conductor.write(session, Change::Prune { finalized: l1_head.finalized_l2() }).await?;
                // Commit what restore produced (merged local refusals, reconciled
                // settlements), so the first failed slot compares against it
                // instead of pausing for a mismatch it did not cause. After Prune,
                // which frees state, since a checkpoint must fit the state cap.
                // Best effort: at the cap it can be refused, and promotion must
                // still reach resume_deliveries, whose settlements let Prune free space.
                if conductor.checkpoint_data().ok() != Some(conductor.state().checkpoint)
                    && let Err(error) = conductor.save_checkpoint(session).await
                {
                    tracing::warn!(%error, "could not commit the restored checkpoint after activation");
                }
                batcher.resume_deliveries().map_err(eyre::Report::msg)?;
                tracing::info!(?session, hash = %committer.last_header().hash(), "conductor sequencer ready");
            }
            Ok(())
        }).await.unwrap_or_else(|error| Err(error.into()));
        drop(reconcile);
        if let Err(error) = result {
            conductor.pause();
            if serving.take().is_some() {
                remote.stand_by();
            }
            tracing::warn!(%error, "conductor waiting for application reconciliation");
            tokio::time::sleep(Duration::from_millis(500)).await;
        } else if serving.is_none()
            && let Ok(session) = conductor.local_session()
        {
            remote.resume();
            serving = Some(session);
        }
    }
}

async fn commit_local_head<P>(
    conductor: &Arc<Conductor>,
    session: Session,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    provider: &P,
    l1_head: &Arc<L1CanonicalHead>,
) -> Result<()>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header> + Clone + Send + Sync + 'static,
{
    let header = committer.last_header();
    if conductor
        .state()
        .head
        .is_some_and(|h| h.hash == header.hash().to_string())
    {
        return Ok(());
    }
    let block = provider
        .block_by_hash(header.hash())?
        .ok_or_else(|| eyre!("local head block unavailable"))?;
    let payload = ExecutionData::from_block_unchecked(header.hash(), &block);
    Journal(conductor.clone(), l1_head.clone(), provider.clone())
        .commit(session, &payload, &header)
        .await?;
    Ok(())
}

async fn restore<P>(
    conductor: &Conductor,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    batcher: &Batcher<P>,
    provider: &P,
    recovery: &RecoveryState,
    l1_head: &L1CanonicalHead,
    reader: &L1Reader,
) -> Result<bool>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>
        + StateProviderFactory
        + Send
        + Sync
        + 'static,
{
    // A cursor from a stale/offline L1 view cannot veto the committed branch.
    // Let the Deriver catch up before attempting either replay or promotion.
    if let Some(tail) = l1_head.last_indexed() {
        let canonical = tokio::time::timeout(
            conductor.timeout(),
            reader.canonical_l1_hash(tail.post.l1_block),
        )
        .await??;
        if canonical != Some(tail.post.l1_block_hash) {
            bail!("L1 index needs reconciliation");
        }
    }
    let state = conductor.state();
    recovery
        .restore(&state.checkpoint)
        .map_err(eyre::Report::msg)?;
    let Some(mut head) = state.head.clone() else {
        return Ok(true);
    };
    let safe = provider
        .sealed_header(l1_head.cursor())?
        .ok_or_else(|| eyre!("L1-confirmed local header unavailable"))?;
    if let Some((number, hash)) = &head.anchor {
        let canonical =
            tokio::time::timeout(conductor.timeout(), reader.canonical_l1_hash(*number))
                .await??
                .ok_or_else(|| eyre!("committed settlement origin unavailable from L1"))?;
        if canonical.to_string() != *hash {
            batcher
                .retreat_to(safe.clone())
                .await
                .map_err(eyre::Report::msg)?;
            return Ok(true);
        }
    }
    let mut path = Vec::new();
    while head.number > safe.number {
        let parent_hash: B256 = head.parent.parse()?;
        path.push(head.clone());
        if head.number == safe.number + 1 {
            if parent_hash != safe.hash() {
                batcher
                    .retreat_to(safe.clone())
                    .await
                    .map_err(eyre::Report::msg)?;
                return Ok(true);
            }
            break;
        }
        head = state
            .blocks
            .get(&head.parent)
            .cloned()
            .ok_or_else(|| eyre!("committed ancestry unavailable; waiting for L1 catch-up"))?;
    }
    if path.is_empty() {
        if head.number < safe.number || head.hash != safe.hash().to_string() {
            batcher
                .retreat_to(safe.clone())
                .await
                .map_err(eyre::Report::msg)?;
            return Ok(true);
        }
        if committer.last_header().hash() != safe.hash() {
            batcher
                .retreat_to(safe.clone())
                .await
                .map_err(eyre::Report::msg)?;
        }
        return Ok(false);
    }
    // Replaying from the safe anchor also replaces same-height unsafe forks.
    for head in path.into_iter().rev() {
        if provider
            .sealed_header(head.number)?
            .is_some_and(|h| h.hash().to_string() == head.hash)
        {
            continue;
        }
        let (payload, header) = decode(&head)?;
        committer.commit_derived(payload, header, false).await?;
        conductor.progress().await;
    }
    let target = state.head.expect("head checked");
    if committer.last_header().hash().to_string() != target.hash {
        let (_, header) = decode(&target)?;
        committer.reorg_to(header).await?;
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reth_provider::test_utils::MockEthProvider;

    #[test]
    fn takeover_restores_recovery_charge_and_merges_local_refusals() {
        use eez_composer::{BatchTx, Direction, optimistic::AttemptCharge};
        let fresh = || RecoveryState {
            rollup_id: 19,
            ledger: Arc::default(),
            refused: Default::default(),
        };
        let leader = fresh();
        let post = B256::repeat_byte(1);
        let parent = SealedHeader::seal_slow(Header::default());
        let tx = BatchTx {
            hash: B256::repeat_byte(2),
            sender: Default::default(),
            direction: Direction::Outbound,
            nonce: 9,
        };
        assert!(
            leader
                .ledger
                .begin(1, post, parent.clone(), B256::repeat_byte(3), vec![tx])
                .is_none()
        );
        leader.ledger.mark_failed(1, post, AttemptCharge::Excluded);
        leader.refused.refuse([tx.hash], 1);
        let wrong = RecoveryState {
            rollup_id: 20,
            ..fresh()
        };
        assert!(wrong.restore(&leader.checkpoint().unwrap()).is_err());
        assert!(!wrong.refused.refuses(&tx.hash));
        let successor = fresh();
        let local = B256::repeat_byte(4);
        successor.refused.refuse([local], 1);
        successor.restore(&leader.checkpoint().unwrap()).unwrap();
        let recovered = successor.ledger.failed_for_recovery(0).unwrap();
        assert_eq!(recovered.charge, AttemptCharge::Excluded);
        assert_eq!(recovered.txs, [tx]);
        assert_eq!(recovered.parent, parent);
        assert!(successor.refused.refuses(&tx.hash));
        assert!(successor.refused.refuses(&local));
        let merged = successor.checkpoint().unwrap();
        assert!(successor.restore(&merged[..merged.len() / 2]).is_err());
        assert_eq!(successor.checkpoint().unwrap(), merged);
    }

    #[tokio::test]
    async fn first_child_journals_unpublished_deriver_ancestors() {
        let dir = tempfile::tempdir().unwrap();
        let conductor = eez_conductor::testing::standby("deriver-ancestry", dir.path()).await;
        let provider = MockEthProvider::<eez_primitives::EezPrimitives>::new();
        let safe = SealedHeader::seal_slow(Header::default());
        provider.add_header(safe.hash(), safe.header().clone());
        let replacement = eez_primitives::Block {
            header: Header {
                number: 1,
                parent_hash: safe.hash(),
                ..Default::default()
            },
            body: Default::default(),
        };
        let replacement_header = SealedHeader::seal_slow(replacement.header.clone());
        provider.add_block(replacement_header.hash(), replacement);
        let child = eez_primitives::Block {
            header: Header {
                number: 2,
                parent_hash: replacement_header.hash(),
                ..Default::default()
            },
            body: Default::default(),
        };
        let header = SealedHeader::seal_slow(child.header.clone());
        let payload = ExecutionData::from_block_unchecked(header.hash(), &child);
        // Deliberately skip the controller's local-head publication: the next
        // production/delivery write must supply R even when Raft has never seen it.
        let journal = Journal(
            Arc::new(conductor.clone()),
            Arc::new(L1CanonicalHead::default()),
            provider,
        );
        let branch = journal.branch(&payload, &header).unwrap();
        assert_eq!(branch.settled, (0, safe.hash().to_string()));
        assert_eq!(branch.blocks.len(), 2);
        assert_eq!(branch.blocks[0].hash, replacement_header.hash().to_string());
        assert_eq!(branch.blocks[1].parent, branch.blocks[0].hash);
        assert_eq!(decode(&branch.blocks[0]).unwrap().1, replacement_header);
        conductor.shutdown().await.unwrap();
    }
}
