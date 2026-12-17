//! Rollup adapter for the operational Raft log. Settlement still belongs to L1.
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use alloy_consensus::{BlockHeader as _, Header};
use alloy_primitives::B256;
use alloy_rpc_types_engine::ExecutionData;
use eez_composer::{Batcher, OptimisticallyIncluded};
use eez_conductor::{
    Authority, Conductor,
    state::{Base, Branch, Change, Head, Session},
};
use eez_driver::{
    BlockCommitterHandle, DriverError, DriverResult, block_committer::PayloadJournal,
};
use eez_engine::EezEngineTypes;
use eez_l1::{Confirmed, L1CanonicalHead, L1Reader, PostId};
use eez_node::{Replication, SequencerContext, Shutdown};
use eyre::{Result, WrapErr as _, bail, eyre};
use reth_primitives_traits::SealedHeader;
use reth_storage_api::{BlockReader, StateProviderFactory};
use tracing::{Level, event};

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
        let hour_of_blocks = hour_of_blocks(eez_timing::RollupTiming::from_env()?.l2_block_time());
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
                LogSize::new(hour_of_blocks),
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

/// How many L2 blocks one hour holds.
fn hour_of_blocks(l2_block_time: Duration) -> u64 {
    let millis = l2_block_time.as_millis().max(1);
    u64::try_from(Duration::from_secs(3600).as_millis() / millis).unwrap_or(u64::MAX)
}

struct Journal<P>(Arc<Conductor>, Arc<L1CanonicalHead>, P);

impl<P> Journal<P>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>,
{
    /// The log's base as this member's L1 view names it: the L1-confirmed L2
    /// number and the latest post that confirmed it, in one read, then the
    /// local header at that number. Called under the reconcile lock, under
    /// which the Deriver indexes a post only after committing its blocks.
    fn base(&self) -> Result<Base> {
        let (l2_number, post) = match self.1.confirmed() {
            Some(confirmed) => (confirmed.l2_number, confirmed.post),
            // No post yet: the rollup's registration confirms genesis.
            None => (
                0,
                PostId {
                    l1_block: 0,
                    l1_block_hash: B256::ZERO,
                    log_index: 0,
                },
            ),
        };
        let header = self
            .2
            .sealed_header(l2_number)?
            .ok_or_else(|| eyre!("L1-confirmed local header {l2_number} unavailable"))?;
        Ok(Base {
            l2_number,
            l2_hash: header.hash().to_string(),
            l1_number: post.l1_block,
            l1_hash: post.l1_block_hash.to_string(),
            l1_log_index: post.log_index,
        })
    }

    /// The head write of `header`: its base, and every local block between
    /// the base and the head that the log does not hold. It stops at the
    /// committed head when the base did not move down, since the log holds the
    /// committed head's ancestry down to the stored base. Called with the
    /// operations and reconciliation locks held. L1 derivation can adopt
    /// blocks without Raft authority, including on standbys, and a lower base
    /// after an L1 reorg names blocks the log deleted: the write carries them.
    async fn branch(
        &self,
        payload: &ExecutionData,
        header: &SealedHeader<Header>,
    ) -> Result<Branch> {
        let base = self.base()?;
        let state = self.0.state();
        let committed = state.head.map(|head| head.hash).filter(|_| {
            state
                .base
                .is_some_and(|stored| stored.l2_number <= base.l2_number)
        });
        let head = encode(payload, header)?;
        if head.number <= base.l2_number {
            if head.number == base.l2_number && head.hash == base.l2_hash {
                return Ok(Branch {
                    base,
                    blocks: vec![head],
                });
            }
            bail!("proposed branch is behind L1");
        }
        let (mut number, mut parent) = (head.number, head.parent.clone());
        let mut blocks = vec![head];
        while number > base.l2_number + 1 {
            if committed.as_ref() == Some(&parent) {
                blocks.reverse();
                return Ok(Branch { base, blocks });
            }
            let hash: B256 = parent.parse()?;
            let grandparent = if self.0.has_block(&parent).await? {
                let header = self
                    .2
                    .header(hash)?
                    .ok_or_else(|| eyre!("local parent header unavailable"))?;
                if header.number.checked_add(1) != Some(number) {
                    bail!("non-contiguous local ancestry");
                }
                header.parent_hash
            } else {
                let block = self
                    .2
                    .block_by_hash(hash)?
                    .ok_or_else(|| eyre!("local parent block unavailable"))?;
                if block.header.number.checked_add(1) != Some(number) {
                    bail!("non-contiguous local ancestry");
                }
                let grandparent = block.header.parent_hash;
                let payload = ExecutionData::from_block_unchecked(hash, &block);
                blocks.push(encode(&payload, &SealedHeader::seal_slow(block.header))?);
                grandparent
            };
            number -= 1;
            parent = grandparent.to_string();
        }
        if parent != base.l2_hash {
            bail!("proposed branch does not descend from L1");
        }
        blocks.reverse();
        Ok(Branch { base, blocks })
    }
}

fn coordination(error: impl std::fmt::Display) -> DriverError {
    DriverError::Coordination(error.to_string())
}

fn encode(payload: &ExecutionData, header: &SealedHeader<Header>) -> Result<Head> {
    Ok(Head {
        hash: header.hash().to_string(),
        parent: header.parent_hash().to_string(),
        number: header.number,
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
            let branch = self.branch(payload, header).await?;
            self.0.check_head_write(&branch).await?;
            self.0
                .write(
                    session,
                    Change::Head {
                        expected: previous,
                        branch,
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
        let branch = match block {
            Some((payload, header)) => {
                let branch = self.branch(payload, header).await.map_err(coordination)?;
                self.0
                    .check_head_write(&branch)
                    .await
                    .map_err(coordination)?;
                Some(branch)
            }
            None => None,
        };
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
    mut log_size: LogSize,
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
    let mut waiting = RateLimited::default();
    loop {
        ticks.tick().await;
        log_size.check(&conductor).await;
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
                batcher.resume_deliveries().map_err(eyre::Report::msg)?;
                return Ok::<_, eyre::Report>(());
            }
            if let Some(session) = candidate { conductor.confirm(session).await?; }
            let expected_revision = conductor.state().revision;
            let restoration = restore(&conductor, &committer, &batcher, &provider, &recovery, &l1_head, &reader).await?;
            if let Restoration::Waiting { base, own } = restoration {
                if waiting.due() {
                    event!(
                        name: "eez.sequencer.restore.waiting",
                        Level::WARN,
                        base = base.l2_number,
                        base_l1 = base.l1_number,
                        own,
                        candidate = candidate.is_some(),
                        "this member's L1 view is behind the log's base; it waits and cannot activate",
                    );
                }
                return Ok(());
            }
            if conductor.is_quarantined() && conductor.resume_campaigning(expected_revision).await {
                tracing::info!("application reconciled; sequencer eligible for leadership again");
            }
            if let Some(session) = candidate {
                // The checkpoint can predate an L1 reorg this node already consumed.
                // Removed settlements leave a restored block L1 no longer backs:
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
                conductor.activate(session, u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?, expected_revision).await?;
                commit_local_head(&conductor, session, &committer, &provider, &l1_head).await?;
                // Commit what restore produced (merged local refusals, reconciled
                // settlements), so the first failed slot compares against it
                // instead of pausing for a mismatch it did not cause. Best
                // effort: promotion must still reach resume_deliveries.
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

/// How long a member that waits for its L1 view goes between log lines.
const WAIT_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// True at most once every [`WAIT_LOG_INTERVAL`].
#[derive(Default)]
struct RateLimited(Option<Instant>);

impl RateLimited {
    fn due(&mut self) -> bool {
        let now = Instant::now();
        if self
            .0
            .is_some_and(|last| now.duration_since(last) < WAIT_LOG_INTERVAL)
        {
            return false;
        }
        self.0 = Some(now);
        true
    }
}

/// Logs once each time the log's stored blocks cross one hour of L2 blocks,
/// up or back down, checked when the committed state changes.
struct LogSize {
    hour_of_blocks: u64,
    revision: Option<u64>,
    over: bool,
}

impl LogSize {
    fn new(hour_of_blocks: u64) -> Self {
        Self {
            hour_of_blocks,
            revision: None,
            over: false,
        }
    }

    async fn check(&mut self, conductor: &Conductor) {
        let revision = conductor.state().revision;
        if self.revision == Some(revision) {
            return;
        }
        self.revision = Some(revision);
        let stored = match conductor.stored_blocks().await {
            Ok(stored) => stored,
            Err(error) => {
                event!(
                    name: "eez.sequencer.log.count_failed",
                    Level::WARN,
                    %error,
                    "could not count the log's stored blocks",
                );
                return;
            }
        };
        let over = stored > self.hour_of_blocks;
        if over == self.over {
            return;
        }
        self.over = over;
        if over {
            event!(
                name: "eez.sequencer.log.over_an_hour",
                Level::WARN,
                stored,
                hour_of_blocks = self.hour_of_blocks,
                "the log holds more blocks than one hour of L2 blocks; no L1 post has confirmed them",
            );
        } else {
            event!(
                name: "eez.sequencer.log.under_an_hour",
                Level::INFO,
                stored,
                hour_of_blocks = self.hour_of_blocks,
                "the log holds less than one hour of L2 blocks again",
            );
        }
    }
}

/// What a member that does not lead does about the log's base, by its own L1
/// view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BaseCheck {
    /// Its L1 view is behind the base: it does not move and cannot activate.
    Wait,
    /// Its L1 view holds the base's L1 block and has indexed the post there,
    /// or holds the base's block as its own L1-confirmed block.
    Same,
    /// Its L1 view holds another block at the base's L1 height: L1 reorged
    /// the base.
    Reorged,
}

/// Compare `base` with this member's L1 view: `canonical` is the hash it holds
/// at the base's L1 height, `None` when it has no block there yet, and `own`
/// its own L1-confirmed L2 block with the post that confirmed it, `own_hash`
/// that block's hash. Its view is behind while that block is lower, or another
/// block at the base's height confirmed by an earlier post (a later post can
/// resume the batch at that height and rewrite the block). A base at L2 block
/// 0 needs no L1 check, since the rollup's registration names the genesis block.
fn check_base(
    base: &Base,
    canonical: Option<B256>,
    own: Option<Confirmed>,
    own_hash: B256,
) -> BaseCheck {
    if base.l2_number == 0 {
        return BaseCheck::Same;
    }
    let own = own.map_or((0, 0, 0), |c| {
        (c.l2_number, c.post.l1_block, c.post.log_index)
    });
    // The base's own block needs no later post, nor one it may never index: a
    // boot seed names the L1-finalized block with no post (log index u64::MAX).
    let same_block = own.0 == base.l2_number && own_hash.to_string() == base.l2_hash;
    match canonical {
        None => BaseCheck::Wait,
        Some(hash) if hash.to_string() != base.l1_hash => BaseCheck::Reorged,
        Some(_) if same_block => BaseCheck::Same,
        Some(_) if own < (base.l2_number, base.l1_number, base.l1_log_index) => BaseCheck::Wait,
        Some(_) => BaseCheck::Same,
    }
}

/// The outcome of a [`restore`] pass.
#[derive(Debug)]
enum Restoration {
    /// The member's L1 view is behind the log's base.
    Waiting { base: Base, own: u64 },
    /// The member's head is where the log and its L1 view put it.
    Restored,
}

/// Moves this member's head by the three cases of the log's base: no move
/// while its L1 view is behind; its own L1-confirmed block when L1 reorged the
/// base; otherwise the committed head when it descends from its own
/// L1-confirmed block, and its own L1-confirmed block when it does not. Moves
/// up or across replay the committed blocks above its own L1-confirmed block,
/// under the reconcile lock the caller holds.
async fn restore<P>(
    conductor: &Conductor,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    batcher: &Batcher<P>,
    provider: &P,
    recovery: &RecoveryState,
    l1_head: &L1CanonicalHead,
    reader: &L1Reader,
) -> Result<Restoration>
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
    let (Some(base), Some(committed)) = (state.base, state.head) else {
        return Ok(Restoration::Restored);
    };
    let canonical = if base.l2_number == 0 {
        None
    } else {
        tokio::time::timeout(
            conductor.timeout(),
            reader.canonical_l1_hash(base.l1_number),
        )
        .await??
    };
    let confirmed = l1_head.confirmed();
    let own = provider
        .sealed_header(confirmed.map_or(0, |c| c.l2_number))?
        .ok_or_else(|| eyre!("L1-confirmed local header unavailable"))?;
    match check_base(&base, canonical, confirmed, own.hash()) {
        BaseCheck::Wait => {
            return Ok(Restoration::Waiting {
                base,
                own: own.number,
            });
        }
        BaseCheck::Reorged => {
            batcher.retreat_to(own).await.map_err(eyre::Report::msg)?;
            return Ok(Restoration::Restored);
        }
        BaseCheck::Same => {}
    }
    // Walk the committed chain down to this member's L1-confirmed height by
    // its parent links, reading no payload.
    let own_hash = own.hash().to_string();
    let mut path = Vec::new();
    let (mut number, mut hash) = (committed.number, committed.hash.clone());
    let descends = loop {
        if number <= own.number {
            break number == own.number && hash == own_hash;
        }
        let parent = conductor.parent(number, &hash).await?.ok_or_else(|| {
            if path.is_empty() {
                eyre!("committed head block unavailable")
            } else {
                eyre!("committed ancestry unavailable")
            }
        })?;
        path.push((number, hash));
        if number - 1 == own.number {
            break parent == own_hash;
        }
        (number, hash) = (number - 1, parent);
    };
    if !descends {
        // L1 wins locally.
        batcher.retreat_to(own).await.map_err(eyre::Report::msg)?;
        return Ok(Restoration::Restored);
    }
    if path.is_empty() {
        if committer.last_header().hash() != own.hash() {
            batcher.retreat_to(own).await.map_err(eyre::Report::msg)?;
        }
        return Ok(Restoration::Restored);
    }
    // Replaying above the L1-confirmed block also replaces same-height forks.
    // Only a block this member does not hold at its height is read.
    for (number, hash) in path.into_iter().rev() {
        if provider
            .sealed_header(number)?
            .is_some_and(|h| h.hash().to_string() == hash)
        {
            continue;
        }
        let head = conductor
            .block(&hash)
            .await?
            .ok_or_else(|| eyre!("committed ancestry unavailable"))?;
        let (payload, header) = decode(&head)?;
        committer.commit_derived(payload, header, false).await?;
        conductor.progress().await;
    }
    if committer.last_header().hash().to_string() != committed.hash {
        let header = provider
            .sealed_header(committed.number)?
            .filter(|h| h.hash().to_string() == committed.hash)
            .ok_or_else(|| eyre!("committed head not canonical after its replay"))?;
        committer.reorg_to(header).await?;
    }
    Ok(Restoration::Restored)
}

#[cfg(test)]
mod tests {
    use super::*;
    use eez_l1::BatchRecord;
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
        let branch = journal.branch(&payload, &header).await.unwrap();
        // No post yet: genesis is the base.
        assert_eq!(
            (branch.base.l2_number, branch.base.l2_hash.as_str()),
            (0, safe.hash().to_string().as_str())
        );
        assert_eq!(branch.blocks.len(), 2);
        assert_eq!(branch.blocks[0].hash, replacement_header.hash().to_string());
        assert_eq!(branch.blocks[1].parent, branch.blocks[0].hash);
        assert_eq!(decode(&branch.blocks[0]).unwrap().1, replacement_header);
        conductor.shutdown().await.unwrap();
    }

    /// A post that resumes a batch confirms the L1-confirmed height again,
    /// with another block there: the base follows that later post, here in
    /// the same L1 block, and the log takes a head on the rewritten block.
    #[tokio::test]
    async fn a_resumed_post_moves_the_base_to_the_block_it_rewrote() {
        let cluster = eez_conductor::testing::leader_cluster("resumed-post").await;
        let l1_head = Arc::new(L1CanonicalHead::default());
        let genesis = SealedHeader::seal_slow(Header::default());
        // Writes the child of block 1, whose extra data is `extra`, as the head.
        let write = async |extra: u8, expected: Option<String>| {
            let provider = MockEthProvider::<eez_primitives::EezPrimitives>::new();
            provider.add_header(genesis.hash(), genesis.header().clone());
            let confirmed = SealedHeader::seal_slow(Header {
                number: 1,
                parent_hash: genesis.hash(),
                extra_data: vec![extra].into(),
                ..Default::default()
            });
            provider.add_header(confirmed.hash(), confirmed.header().clone());
            let child = eez_primitives::Block {
                header: Header {
                    number: 2,
                    parent_hash: confirmed.hash(),
                    ..Default::default()
                },
                body: Default::default(),
            };
            let header = SealedHeader::seal_slow(child.header.clone());
            let payload = ExecutionData::from_block_unchecked(header.hash(), &child);
            let journal = Journal(Arc::new(cluster.leader.clone()), l1_head.clone(), provider);
            let branch = journal.branch(&payload, &header).await?;
            let checkpoint = Vec::new();
            let change = Change::Head {
                expected,
                branch,
                checkpoint,
            };
            cluster.leader.write(cluster.session, change).await?;
            Ok::<_, eyre::Report>(header.hash().to_string())
        };
        let post = |log_index| BatchRecord {
            post: PostId {
                l1_block: 7,
                l1_block_hash: B256::repeat_byte(7),
                log_index,
            },
            tx_hash: B256::ZERO,
            last_l2_block: 1,
        };
        l1_head.append(post(0));
        let first = write(1, None).await.unwrap();
        l1_head.append(post(1));
        write(2, Some(first)).await.unwrap();
        let base = cluster.leader.state().base.unwrap();
        assert_eq!((base.l2_number, base.l1_log_index), (1, 1));
        cluster.shutdown().await;
    }

    /// The three cases of the log's base, by this member's L1 view.
    #[test]
    fn base_check_waits_replays_or_retreats() {
        let block = B256::repeat_byte(0x20);
        let base = Base {
            l2_number: 20,
            l2_hash: block.to_string(),
            l1_number: 100,
            l1_hash: B256::repeat_byte(1).to_string(),
            l1_log_index: 3,
        };
        // Another block than the base's at its own L1-confirmed height.
        let rewritten = B256::repeat_byte(0x21);
        let same = Some(B256::repeat_byte(1));
        let other = Some(B256::repeat_byte(2));
        // Its own L1-confirmed block and the post's L1 block and log index.
        let own = |l2_number, l1_block, log_index| {
            Some(Confirmed {
                l2_number,
                post: PostId {
                    l1_block,
                    l1_block_hash: B256::repeat_byte(1),
                    log_index,
                },
            })
        };
        for (canonical, own, expected) in [
            (None, own(30, 101, 0), BaseCheck::Wait),
            (same, own(19, 99, 0), BaseCheck::Wait),
            (same, own(20, 100, 2), BaseCheck::Wait),
            (same, own(20, 100, 3), BaseCheck::Same),
            (same, own(25, 101, 0), BaseCheck::Same),
            (other, own(19, 99, 0), BaseCheck::Reorged),
            (other, own(25, 101, 0), BaseCheck::Reorged),
        ] {
            assert_eq!(
                check_base(&base, canonical, own, rewritten),
                expected,
                "{canonical:?} {own:?}"
            );
        }
        // A boot seed at the L1-finalized block 100 names no post: the base's
        // block confirmed by the real post, at L1 block 90, is the same block.
        let seeded = Base {
            l1_log_index: u64::MAX,
            ..base.clone()
        };
        let real = own(20, 90, 0);
        assert_eq!(check_base(&seeded, same, real, block), BaseCheck::Same);
        assert_eq!(check_base(&seeded, same, real, rewritten), BaseCheck::Wait);
        let genesis = Base {
            l2_number: 0,
            l1_number: 0,
            l1_hash: B256::ZERO.to_string(),
            l1_log_index: 0,
            ..base
        };
        assert_eq!(
            check_base(&genesis, None, None, B256::ZERO),
            BaseCheck::Same
        );
    }
}
