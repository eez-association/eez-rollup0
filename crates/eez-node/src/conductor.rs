//! Rollup adapter for the operational Raft log. Settlement still belongs to L1.
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use alloy_consensus::{BlockHeader as _, Header};
use alloy_primitives::B256;
use alloy_rpc_types_engine::ExecutionData;
use eez_composer::{Composer, recovery::RecoveryState};
use eez_conductor::{
    Conductor,
    state::{Change, Head, Session},
};
use eez_driver::{
    BlockCommitterHandle, DriverError, DriverResult, block_committer::PayloadJournal,
};
use eez_engine::EezEngineTypes;
use eez_l1::{L1CanonicalHead, L1Reader};
use eyre::{Result, bail, eyre};
use reth_primitives_traits::SealedHeader;
use reth_storage_api::BlockReader;

pub(crate) struct Journal(pub Conductor, pub Arc<L1CanonicalHead>);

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
impl PayloadJournal<EezEngineTypes> for Journal {
    fn conductor(&self) -> &Conductor {
        &self.0
    }

    async fn commit(
        &self,
        session: Session,
        payload: &ExecutionData,
        header: &SealedHeader<Header>,
    ) -> DriverResult<()> {
        let result = async {
            self.0.confirm(session).await?;
            let previous = self.0.state().head.map(|h| h.hash);
            if previous.as_deref() == Some(header.hash().to_string().as_str()) {
                return Ok(());
            }
            self.0
                .write(
                    session,
                    Change::Head {
                        expected: previous,
                        head: encode(payload, header, &self.1)?,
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
        let head = block
            .map(|(payload, header)| encode(payload, header, &self.1))
            .transpose()
            .map_err(coordination)?;
        self.0
            .write(
                session,
                Change::Delivery {
                    id,
                    data,
                    checkpoint: self.0.checkpoint_data().map_err(coordination)?,
                    head,
                    expected: self.0.state().head.map(|h| h.hash),
                },
            )
            .await
            .map_err(coordination)
    }
}

/// Keep replicas warm and promote only after importing the committed branch and
/// restoring its pool/ledger. Never replace an L1-settled block with a Raft block.
pub(crate) async fn run<P>(
    conductor: Conductor,
    committer: BlockCommitterHandle<EezEngineTypes>,
    provider: P,
    composer: Composer<P>,
    recovery: RecoveryState,
    l1_head: Arc<L1CanonicalHead>,
    reader: L1Reader,
) where
    P: BlockReader<Block = eez_primitives::Block, Header = Header> + Clone + Send + Sync + 'static,
{
    let mut ticks = tokio::time::interval(Duration::from_millis(100));
    let mut unhealthy = None;
    let mut last_candidate = None;
    loop {
        ticks.tick().await;
        let candidate = conductor.candidate();
        if candidate != last_candidate {
            last_candidate = candidate;
            conductor.progress().await;
        }
        let stalled = conductor.stalled().await;
        if candidate.is_some() && candidate != unhealthy && (stalled || unhealthy.is_some()) {
            unhealthy = candidate;
            conductor.pause();
            if let Some(target) = conductor
                .peers()
                .keys()
                .copied()
                .filter(|id| candidate.is_some_and(|s| s.node != *id))
                // Rotate through the membership rather than bouncing between
                // the two lowest IDs when both have quarantined themselves.
                .min_by_key(|id| (candidate.is_some_and(|s| *id < s.node), *id))
            {
                let _ = conductor.transfer(target).await;
            }
            tracing::warn!(
                ?candidate,
                "sequencer stalled or unable to reconcile; relinquishing leadership"
            );
        }
        // The controller must keep checking health while a stuck operation owns
        // this lock. A stale operation cannot publish in the successor's term.
        let Ok(_operation) = conductor.operations.try_lock() else {
            continue;
        };
        let result = tokio::time::timeout(conductor.timeout() * 3, async {
            if conductor.is_ready() {
                let session = conductor.session().await?;
                // Rewinds may be initiated by L1 or existing optimistic recovery.
                // Serialize them into the same log before signing or producing.
                let _reconcile = committer.begin_reconcile().await;
                commit_local_head(&conductor, session, &committer, &provider, &l1_head).await?;
                if l1_head.finalized_l2() > conductor.state().finalized {
                    conductor.write(session, Change::Prune { finalized: l1_head.finalized_l2() }).await?;
                }
                composer.resume_deliveries(&conductor).map_err(eyre::Report::msg)?;
                return Ok::<_, eyre::Report>(());
            }
            let _reconcile = committer.begin_reconcile().await;
            if let Some(session) = candidate { conductor.confirm(session).await?; }
            let expected_revision = conductor.state().revision;
            let superseded = restore(&conductor, &committer, &provider, &recovery, &l1_head, &reader).await?;
            if let Some(session) = candidate.filter(|s| Some(*s) != unhealthy) {
                conductor.activate(session, u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?, expected_revision).await?;
                if superseded || conductor.state().head.is_none() {
                    commit_local_head(&conductor, session, &committer, &provider, &l1_head).await?;
                }
                conductor.write(session, Change::Prune { finalized: l1_head.finalized_l2() }).await?;
                composer.resume_deliveries(&conductor).map_err(eyre::Report::msg)?;
                tracing::info!(?session, hash = %committer.last_header().hash(), "conductor sequencer ready");
            }
            Ok(())
        }).await.unwrap_or_else(|error| Err(error.into()));
        if let Err(error) = result {
            conductor.pause();
            tracing::warn!(%error, "conductor waiting for application reconciliation");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

async fn commit_local_head<P>(
    conductor: &Conductor,
    session: Session,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    provider: &P,
    l1_head: &Arc<L1CanonicalHead>,
) -> Result<()>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>,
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
    Journal(conductor.clone(), l1_head.clone())
        .commit(session, &payload, &header)
        .await?;
    Ok(())
}

async fn restore<P>(
    conductor: &Conductor,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    provider: &P,
    recovery: &RecoveryState,
    l1_head: &L1CanonicalHead,
    reader: &L1Reader,
) -> Result<bool>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>,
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
            committer.reorg_to(safe).await?;
            return Ok(true);
        }
    }
    let mut path = Vec::new();
    while head.number > safe.number {
        let parent_hash: B256 = head.parent.parse()?;
        path.push(head.clone());
        if head.number == safe.number + 1 {
            if parent_hash != safe.hash() {
                committer.reorg_to(safe).await?;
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
            committer.reorg_to(safe).await?;
            return Ok(true);
        }
        if committer.last_header().hash() != safe.hash() {
            committer.reorg_to(safe).await?;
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
