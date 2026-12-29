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
    Authority, Conductor, MAX_ENTRY_BYTES,
    state::{Base, Branch, Change, Command, Head, Session},
};
use eez_deriver::Deriver;
use eez_driver::{
    BlockCommitterHandle, DriverError, DriverResult, MAX_RUN_BLOCKS, MAX_RUN_BYTES,
    block_committer::PayloadJournal, millis,
};
use eez_engine::EezEngineTypes;
use eez_l1::{Confirmed, L1CanonicalHead, L1Reader, PostId};
use eez_node::{Replication, SequencerContext, Shutdown};
use eyre::{Result, WrapErr as _, bail, eyre};
use reth_primitives_traits::SealedHeader;
use reth_storage_api::{BlockReader, HeaderProvider as _, ReceiptProvider, StateProviderFactory};
use tokio::time::MissedTickBehavior;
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
        let genesis = ctx
            .provider
            .sealed_header(0)?
            .ok_or_else(|| eyre!("L2 genesis header unavailable"))?;
        check_sync_write_fits_entry(genesis.gas_limit, ctx.batcher.max_postbatch_gas())?;
        let hour_of_blocks = hour_of_blocks(eez_timing::RollupTiming::from_env()?.l2_block_time());
        ctx.composers.stand_by();
        let conductor = Arc::new(Conductor::start(config).await?);
        let recovery = RecoveryState {
            ledgers: ctx.batcher.ledgers(),
            refused: ctx.refused,
        };
        let source = recovery.clone();
        conductor.install_checkpoint(Arc::new(move || source.checkpoint()))?;
        ctx.committer.install_journal(Arc::new(Journal(
            conductor.clone(),
            ctx.l1_head.clone(),
            ctx.provider.clone(),
        )))?;
        let control = Control {
            conductor: conductor.clone(),
            committer: ctx.committer,
            deriver: ctx.deriver,
            provider: ctx.provider,
            batcher: ctx.batcher,
            recovery,
            l1_head: ctx.l1_head,
            reader: ctx.reader,
            remote: ctx.composers,
            serving: None,
            log_size: LogSize::new(hour_of_blocks),
            waiting: RateLimited::default(),
        };
        ctx.executor
            .spawn_critical_task("sequencer replication", control.run());
        Ok(Box::pin(async move { conductor.shutdown().await }))
    }
}

// The sequencer owns the batch ledger and exclusion windows. Candidate
// queues and transaction bodies belong to the remote composers.
#[derive(Clone)]
struct RecoveryState {
    /// Each rollup's ledger, by rollup ID.
    ledgers: BTreeMap<u64, Arc<OptimisticallyIncluded>>,
    refused: eez_driver::RefusedTxs,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Checkpoint<L> {
    ledgers: BTreeMap<u64, L>,
    refused: Vec<(B256, u64)>,
}

impl RecoveryState {
    fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&Checkpoint {
            ledgers: self
                .ledgers
                .iter()
                .map(|(&id, ledger)| (id, ledger.as_ref()))
                .collect(),
            refused: self.refused.checkpoint(),
        })
        .map_err(|e| e.to_string())
    }

    /// Restores every rollup's ledger and merges the refusals, or changes
    /// nothing when the checkpoint's rollups differ from this member's.
    fn restore(&self, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty() {
            return Ok(());
        }
        let saved: Checkpoint<OptimisticallyIncluded> =
            serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if !saved.ledgers.keys().eq(self.ledgers.keys()) {
            return Err(format!(
                "the checkpoint holds rollups {:?}, but this member runs rollups {:?}",
                saved.ledgers.keys().collect::<Vec<_>>(),
                self.ledgers.keys().collect::<Vec<_>>(),
            ));
        }
        self.refused.merge(saved.refused);
        for ((_, ledger), (_, saved)) in self.ledgers.iter().zip(saved.ledgers) {
            ledger.replace(saved);
        }
        Ok(())
    }
}

/// EIP-7623's floor: the least gas one byte of calldata costs.
const CALLDATA_FLOOR_GAS_PER_BYTE: u64 = 10;

/// Refuse an L2 gas limit and postBatch gas that allow a Sync delivery whose
/// encoding could exceed a log entry: one block at the gas limit and a
/// postBatch at `max_postbatch_gas`, each zero-byte calldata at the floor
/// price, hex-encoded at two characters a byte. A run below the Sync block is
/// written ahead of it when carrying it would pass a run bound.
fn check_sync_write_fits_entry(gas_limit: u64, max_postbatch_gas: u64) -> Result<()> {
    let block = gas_limit / CALLDATA_FLOOR_GAS_PER_BYTE * 2;
    let post_batch = max_postbatch_gas / CALLDATA_FLOOR_GAS_PER_BYTE * 2;
    let largest = block.saturating_add(post_batch);
    if largest > MAX_ENTRY_BYTES as u64 {
        bail!(
            "the L2 gas limit {gas_limit} and EEZ_MAX_POSTBATCH_GAS {max_postbatch_gas} allow a \
             Sync delivery whose encoding could reach {largest} bytes (a {block}-byte block and \
             a {post_batch}-byte postBatch), above the {MAX_ENTRY_BYTES}-byte conductor log \
             entry limit"
        );
    }
    Ok(())
}

/// Takes the blocks of `branch` below its newest block, for a write ahead of
/// it, when the newest block and `bundle` bytes beside it, counted as one more
/// block of that run, would take the run past [`MAX_RUN_BLOCKS`] or
/// [`MAX_RUN_BYTES`]. `branch` keeps the newest block.
fn run_ahead(branch: &mut Branch, bundle: usize) -> Option<Branch> {
    let run = branch.blocks.len().checked_sub(1)?;
    if run == 0 {
        return None;
    }
    let bytes = branch
        .blocks
        .iter()
        .map(|block| block.payload.len())
        .sum::<usize>()
        .saturating_add(bundle);
    if run < MAX_RUN_BLOCKS && bytes <= MAX_RUN_BYTES {
        return None;
    }
    let newest = branch.blocks.pop()?;
    let run = std::mem::replace(&mut branch.blocks, vec![newest]);
    Some(Branch {
        base: branch.base.clone(),
        blocks: run,
    })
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

impl<P> Journal<P>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header> + Send + Sync + 'static,
{
    /// Writes `header` as the committed head, with the ancestors the log does
    /// not hold, and logs the write as `kind`. Pauses on failure.
    async fn write_head(
        &self,
        session: Session,
        payload: &ExecutionData,
        header: &SealedHeader<Header>,
        kind: &'static str,
    ) -> DriverResult<()> {
        // No quorum read first: the term-fenced write below is the fence.
        let result: Result<()> = async {
            let previous = self.0.state().head.map(|h| h.hash);
            if previous.as_deref() == Some(header.hash().to_string().as_str()) {
                event!(
                    name: "eez.sequencer.journal.already_committed",
                    Level::DEBUG,
                    kind,
                    number = header.number,
                    hash = %header.hash(),
                    "{{kind}} write skipped: block {{number}} is already the committed head",
                );
                return Ok(());
            }
            let mut branch = self.branch(payload, header).await?;
            let mut expected = previous;
            if let Some(run) = run_ahead(&mut branch, 0) {
                expected = Some(self.write_run_ahead(session, expected, run).await?);
            }
            self.0.check_head_write(&branch).await?;
            let blocks = branch.blocks.len();
            let change = Change::Head {
                expected,
                branch,
                checkpoint: self.0.checkpoint_data()?,
            };
            self.write_logged(session, change, kind, blocks).await
        }
        .await;
        if result.is_err() {
            self.0.pause();
        }
        result.map_err(coordination)
    }

    /// Writes `run`, the blocks below a write's newest block, ahead of that
    /// write, on the committed head `expected`, and returns the run's newest
    /// hash. It keeps the committed checkpoint: the newest block's write
    /// carries the current one, which can hold a batch staged for that block.
    async fn write_run_ahead(
        &self,
        session: Session,
        expected: Option<String>,
        run: Branch,
    ) -> Result<String> {
        self.0.check_head_write(&run).await?;
        let newest = run
            .blocks
            .last()
            .map(|block| block.hash.clone())
            .ok_or_else(|| eyre!("a run written ahead holds no block"))?;
        let blocks = run.blocks.len();
        let change = Change::Head {
            expected,
            branch: run,
            checkpoint: self.0.state().checkpoint,
        };
        self.write_logged(session, change, "run", blocks).await?;
        Ok(newest)
    }

    /// Writes `change`, which carries `blocks` blocks, and logs the write as
    /// `kind` with the entry's size as the conductor measures it.
    async fn write_logged(
        &self,
        session: Session,
        change: Change,
        kind: &'static str,
        blocks: usize,
    ) -> Result<()> {
        let command = Command { session, change };
        let bytes = serde_json::to_vec(&command)?.len();
        let started = Instant::now();
        self.0.write(session, command.change).await?;
        log_written(kind, blocks, bytes, started);
        Ok(())
    }
}

/// Logs a committed write of `kind` (head, run or delivery) that carried
/// `blocks` blocks and `bytes` bytes, proposed at `started`.
fn log_written(kind: &str, blocks: usize, bytes: usize, started: Instant) {
    event!(
        name: "eez.sequencer.journal.written",
        Level::INFO,
        event_name = "eez.sequencer.journal.written",
        kind,
        blocks,
        bytes,
        elapsed_ms = millis(started.elapsed()),
        "{{kind}} write of {{blocks}} blocks and {{bytes}} bytes committed in {{elapsed_ms}} ms",
    );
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
        self.write_head(session, payload, header, "head").await
    }

    async fn commit_run(
        &self,
        session: Session,
        payload: &ExecutionData,
        header: &SealedHeader<Header>,
    ) -> DriverResult<()> {
        self.write_head(session, payload, header, "run").await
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
        let mut run_head = None;
        let branch = match block {
            Some((payload, header)) => {
                let mut branch = self.branch(payload, header).await.map_err(coordination)?;
                if let Some(run) = run_ahead(&mut branch, data.len()) {
                    let expected = self.0.state().head.map(|h| h.hash);
                    run_head = Some(
                        self.write_run_ahead(session, expected, run)
                            .await
                            .map_err(coordination)?,
                    );
                }
                self.0
                    .check_head_write(&branch)
                    .await
                    .map_err(coordination)?;
                Some(branch)
            }
            None => None,
        };
        let blocks = branch.as_ref().map_or(0, |branch| branch.blocks.len());
        let change = Change::Delivery {
            id,
            data,
            checkpoint: self.0.checkpoint_data().map_err(coordination)?,
            branch,
            expected: run_head.or_else(|| self.0.state().head.map(|h| h.hash)),
        };
        self.write_logged(session, change, "delivery", blocks)
            .await
            .map_err(coordination)
    }
}

/// How long a member goes without a pass when nothing it watches changes.
const BACKSTOP_INTERVAL: Duration = Duration::from_secs(5);
/// How soon a member passes again after a pass that failed.
const RETRY_AFTER_FAILURE: Duration = Duration::from_millis(500);
/// How often the watchdog checks this member's progress.
const WATCHDOG_INTERVAL: Duration = Duration::from_millis(500);
/// Tries of the leader's quorum read within one RPC timeout.
const QUORUM_TRIES: u32 = 3;

/// What the control loop waits for before its next pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// A change it watches, or the backstop.
    Change,
    /// Production releasing the operations lock, which made this pass skip.
    Release,
    /// [`RETRY_AFTER_FAILURE`]: the pass failed and this member paused.
    Retry,
}

/// Keeps replicas warm and promotes only after importing the committed branch
/// and restoring its ledger. Never replaces an L1-settled block with a Raft
/// block.
struct Control<P: BlockReader> {
    conductor: Arc<Conductor>,
    committer: BlockCommitterHandle<EezEngineTypes>,
    deriver: Deriver<P>,
    provider: P,
    batcher: Batcher<P>,
    recovery: RecoveryState,
    l1_head: Arc<L1CanonicalHead>,
    reader: L1Reader,
    remote: eez_compose_rpc::RemoteComposers,
    /// The session composers are served under.
    serving: Option<Session>,
    log_size: LogSize,
    waiting: RateLimited,
}

impl<P> Control<P>
where
    P: BlockReader<Block = eez_primitives::Block, Header = Header>
        + StateProviderFactory
        + Clone
        + Send
        + Sync
        + 'static,
    <P as ReceiptProvider>::Receipt: alloy_consensus::TxReceipt<Log = alloy_primitives::Log>,
{
    /// Runs the passes beside the watchdog until a watched channel closes.
    async fn run(mut self) {
        let conductor = self.conductor.clone();
        tokio::select! {
            () = watchdog(&conductor) => {}
            () = self.passes() => {}
        }
    }

    /// One pass for each wake, however many changes it covers: a change of
    /// the committed state, the leadership, the head or the L1 confirmations,
    /// production releasing the operations lock after a pass skipped for it,
    /// [`RETRY_AFTER_FAILURE`] after a failed pass, and at least every
    /// [`BACKSTOP_INTERVAL`].
    async fn passes(&mut self) {
        let mut state = self.conductor.subscribe();
        let mut leadership = self.conductor.subscribe_leadership();
        let mut heads = self.committer.subscribe_head();
        let mut confirmed = self.l1_head.subscribe();
        let mut backstop = tokio::time::interval(BACKSTOP_INTERVAL);
        backstop.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut next = Next::Change;
        loop {
            if next == Next::Retry {
                tokio::time::sleep(RETRY_AFTER_FAILURE).await;
            } else {
                // While production holds the operations lock, its own head
                // and state changes wait for it to release the lock.
                let busy = next == Next::Release;
                let closed = tokio::select! {
                    _ = backstop.tick() => None,
                    () = released(&self.conductor), if busy => None,
                    changed = leadership.changed() => changed.err().map(|_| "leadership"),
                    changed = state.changed(), if !busy => changed.err().map(|_| "committed state"),
                    changed = heads.changed(), if !busy => changed.err().map(|_| "head"),
                    changed = confirmed.changed(), if !busy => changed.err().map(|_| "L1 confirmation"),
                };
                if let Some(watch) = closed {
                    event!(
                        name: "eez.sequencer.control.stopped",
                        Level::INFO,
                        watch,
                        "the {{watch}} watch closed; the control loop stops",
                    );
                    return;
                }
            }
            state.mark_unchanged();
            leadership.mark_seen();
            heads.mark_unchanged();
            confirmed.mark_unchanged();
            backstop.reset();
            next = self.pass().await;
        }
    }

    async fn pass(&mut self) -> Next {
        let conductor = self.conductor.clone();
        self.log_size.check(&conductor).await;
        if self.serving.is_some_and(|s| !self.conductor.is_current(s)) {
            self.remote.stand_by();
            self.serving = None;
        }
        // The leader confirms quorum before it takes either lock, so a slow
        // read never holds up production.
        let ready = if self.conductor.is_ready() {
            match confirm_quorum(&self.conductor).await {
                Ok(session) => Some(session),
                Err(error) => {
                    event!(
                        name: "eez.sequencer.control.quorum_failed",
                        Level::WARN,
                        %error,
                        "the leader could not confirm quorum; it pauses",
                    );
                    self.fail();
                    return Next::Retry;
                }
            }
        } else {
            None
        };
        // A stale operation cannot publish in the successor's term.
        let Ok(_operation) = conductor.operations().try_lock() else {
            event!(
                name: "eez.sequencer.control.busy",
                Level::DEBUG,
                "production holds the operations lock; the pass waits for it to finish",
            );
            return Next::Release;
        };
        // Rewinds may be initiated by L1 or existing optimistic recovery:
        // serialize them into the same log before signing or producing. The
        // Deriver can hold this lock for a whole catch-up, so waiting for it is
        // not charged to the RPC budget below; that would pause a healthy leader.
        let health_timeout = self.conductor.health_timeout();
        let Ok(reconcile) =
            tokio::time::timeout(health_timeout, self.committer.begin_reconcile()).await
        else {
            event!(
                name: "eez.sequencer.control.reconcile_wait",
                Level::WARN,
                waited_ms = millis(health_timeout),
                "the reconcile lock stayed held past the health timeout; the pass is skipped",
            );
            return Next::Change;
        };
        let result = tokio::time::timeout(self.conductor.timeout() * 3, async {
            match ready {
                Some(session) if self.conductor.is_current(session) => self.lead(session).await,
                _ => self.follow().await,
            }
        })
        .await
        .unwrap_or_else(|error| Err(error.into()));
        drop(reconcile);
        if let Err(error) = result {
            event!(
                name: "eez.sequencer.control.failed",
                Level::WARN,
                %error,
                "the pass failed; this member pauses until a pass restores it",
            );
            self.fail();
            return Next::Retry;
        }
        if self.serving.is_none()
            && let Ok(session) = self.conductor.local_session()
        {
            self.remote.resume();
            self.serving = Some(session);
        }
        Next::Change
    }

    /// Pauses this member and stops serving composers.
    fn fail(&mut self) {
        self.conductor.pause();
        if self.serving.take().is_some() {
            self.remote.stand_by();
        }
    }

    /// Drops this member's blocks above the committed head when its head
    /// descends from that head, such as a run whose write failed: a local
    /// step, before a quorum or L1 read can fail, so a member never stays on a
    /// block it built that the log does not name. Blocks at or below its own
    /// L1-confirmed block are left to [`restore`].
    async fn drop_unwritten(&self) -> Result<()> {
        let Some(committed) = self.conductor.state().head else {
            return Ok(());
        };
        if self.committer.last_header().number() <= committed.number
            || committed.number < self.l1_head.cursor()
        {
            return Ok(());
        }
        let Some(header) = self
            .provider
            .sealed_header(committed.number)?
            .filter(|header| header.hash().to_string() == committed.hash)
        else {
            return Ok(());
        };
        self.deriver.drop_above(header).await?;
        Ok(())
    }

    /// The leader's pass, under both locks: it writes its head when that head
    /// differs from the committed head and resumes deliveries. It does not
    /// renew the watchdog: only the slot loop's finished ticks do.
    async fn lead(&self, session: Session) -> Result<()> {
        commit_local_head(
            &self.conductor,
            session,
            &self.committer,
            &self.provider,
            &self.l1_head,
        )
        .await?;
        self.batcher
            .resume_deliveries()
            .map_err(eyre::Report::msg)?;
        Ok(())
    }

    /// The pass of a member that is not ready, under both locks: drop the
    /// blocks the log does not name above the committed head, restore by the
    /// log's base, then activate if Raft elected this member.
    async fn follow(&mut self) -> Result<()> {
        self.drop_unwritten().await?;
        let conductor = &self.conductor;
        let candidate = conductor.candidate();
        if let Some(session) = candidate {
            conductor.confirm(session).await?;
        }
        let expected_revision = conductor.state().revision;
        let restoration = restore(
            conductor,
            &self.committer,
            &self.deriver,
            &self.provider,
            &self.recovery,
            &self.l1_head,
            &self.reader,
        )
        .await?;
        if let Restoration::Waiting { base, own } = restoration {
            if self.waiting.due() {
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
            event!(
                name: "eez.sequencer.control.eligible",
                Level::INFO,
                "application reconciled; this member may lead again",
            );
        }
        let Some(session) = candidate else {
            return Ok(());
        };
        // The checkpoint can predate an L1 reorg this node already consumed.
        // Removed settlements leave a restored block L1 no longer backs:
        // retreat to the cursor as the Deriver did, then journal that head.
        let rolled_out = self
            .batcher
            .reconcile_restored_settlements(conductor.timeout())
            .await
            .map_err(eyre::Report::msg)?;
        if rolled_out {
            let safe = self
                .provider
                .sealed_header(self.l1_head.cursor())?
                .ok_or_else(|| eyre!("L1-confirmed local header unavailable"))?;
            self.deriver.drop_above(safe).await?;
        }
        let clock_ms = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        conductor
            .activate(session, clock_ms, expected_revision)
            .await?;
        commit_local_head(
            conductor,
            session,
            &self.committer,
            &self.provider,
            &self.l1_head,
        )
        .await?;
        // Commit what restore produced (merged local refusals, reconciled
        // settlements), so the first failed slot compares against it
        // instead of pausing for a mismatch it did not cause. Best
        // effort: promotion must still reach resume_deliveries.
        if conductor.checkpoint_data().ok() != Some(conductor.state().checkpoint)
            && let Err(error) = conductor.save_checkpoint(session).await
        {
            event!(
                name: "eez.sequencer.activation.checkpoint_failed",
                Level::WARN,
                %error,
                "could not commit the restored checkpoint after activation",
            );
        }
        self.batcher
            .resume_deliveries()
            .map_err(eyre::Report::msg)?;
        event!(
            name: "eez.sequencer.activated",
            Level::INFO,
            term = session.term,
            node = session.node,
            hash = %self.committer.last_header().hash(),
            "this member leads and is ready",
        );
        Ok(())
    }
}

/// Completes once production has released the operations lock.
async fn released(conductor: &Conductor) {
    let _released = conductor.operations().lock().await;
}

/// Quarantines this member when Raft elected it and it has made no progress
/// within its budget. It runs on its own timer and takes neither the
/// operations nor the reconcile lock, so a production or a pass that hangs
/// cannot keep it from firing. A new candidate starts with fresh progress.
async fn watchdog(conductor: &Conductor) {
    let mut ticks = tokio::time::interval(WATCHDOG_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_candidate = None;
    loop {
        ticks.tick().await;
        let candidate = conductor.candidate();
        if candidate != last_candidate {
            last_candidate = candidate;
            conductor.progress().await;
        } else if let Some(session) = candidate
            && conductor.stalled().await
        {
            conductor.quarantine();
            event!(
                name: "eez.sequencer.watchdog.quarantined",
                Level::WARN,
                term = session.term,
                node = session.node,
                "this member made no progress within its budget; it is quarantined so another member can lead",
            );
        }
    }
}

/// The leader's quorum read, taken before the pass takes either lock: up to
/// [`QUORUM_TRIES`] tries within one RPC timeout.
async fn confirm_quorum(conductor: &Conductor) -> Result<Session> {
    let budget = conductor.timeout();
    let started = Instant::now();
    let mut tries = 0;
    loop {
        tries += 1;
        let left = budget.saturating_sub(started.elapsed());
        let error = match tokio::time::timeout(left, conductor.session()).await {
            Ok(Ok(session)) => return Ok(session),
            Ok(Err(error)) => error,
            Err(_) => eyre!("quorum read timed out"),
        };
        let leads = conductor.is_ready();
        let Some(wait) = next_quorum_try(tries, leads, started.elapsed(), budget) else {
            return Err(error.wrap_err(format!("quorum read failed after {tries} tries")));
        };
        event!(
            name: "eez.sequencer.control.quorum_retry",
            Level::DEBUG,
            tries,
            %error,
            wait_ms = millis(wait),
            "the leader's quorum read failed; it tries again in {{wait_ms}} ms",
        );
        tokio::time::sleep(wait).await;
    }
}

/// How long the leader's quorum read waits before trying again, after try
/// `tries` failed `elapsed` into its `budget`: until the next third of the
/// budget begins. `None` gives up: Raft says this member no longer leads
/// (`leads` is false), it tried [`QUORUM_TRIES`] times, or the budget is
/// spent.
fn next_quorum_try(
    tries: u32,
    leads: bool,
    elapsed: Duration,
    budget: Duration,
) -> Option<Duration> {
    if !leads || tries >= QUORUM_TRIES || elapsed >= budget {
        return None;
    }
    Some((budget / QUORUM_TRIES * tries).saturating_sub(elapsed))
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
    let replaced = conductor.state().head.map(|h| h.hash);
    if replaced.as_deref() == Some(header.hash().to_string().as_str()) {
        return Ok(());
    }
    let block = provider
        .block_by_hash(header.hash())?
        .ok_or_else(|| eyre!("local head block unavailable"))?;
    let payload = ExecutionData::from_block_unchecked(header.hash(), &block);
    Journal(conductor.clone(), l1_head.clone(), provider.clone())
        .commit(session, &payload, &header)
        .await?;
    event!(
        name: "eez.sequencer.head.written",
        Level::INFO,
        replaced = replaced.as_deref().unwrap_or("none"),
        written = %header.hash(),
        number = header.number,
        "wrote this member's head over the committed head",
    );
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
/// down use [`Deriver::drop_above`] and moves up or across replay the committed
/// blocks above its own L1-confirmed block, under the reconcile lock the caller
/// holds. It runs only while this member is not ready, and the head signer
/// signs only for a ready session, so it never signs the empty block a move
/// down commits and unwinds.
async fn restore<P>(
    conductor: &Conductor,
    committer: &BlockCommitterHandle<EezEngineTypes>,
    deriver: &Deriver<P>,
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
    <P as ReceiptProvider>::Receipt: alloy_consensus::TxReceipt<Log = alloy_primitives::Log>,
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
            deriver.drop_above(own).await?;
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
        deriver.drop_above(own).await?;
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
    let header = provider
        .sealed_header(committed.number)?
        .filter(|h| h.hash().to_string() == committed.hash)
        .ok_or_else(|| eyre!("committed head not canonical after its replay"))?;
    deriver.drop_above(header).await?;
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
        let fresh = |rollups: &[u64]| RecoveryState {
            ledgers: rollups.iter().map(|&id| (id, Arc::default())).collect(),
            refused: Default::default(),
        };
        let leader = fresh(&[19, 20]);
        let parent = SealedHeader::seal_slow(Header::default());
        let tx = |byte, nonce| BatchTx {
            hash: B256::repeat_byte(byte),
            sender: Default::default(),
            direction: Direction::Outbound,
            nonce,
        };
        // One failed batch in each rollup's ledger, each with its own charge.
        let batches = [
            (19, B256::repeat_byte(1), tx(2, 9), AttemptCharge::Excluded),
            (
                20,
                B256::repeat_byte(5),
                tx(6, 4),
                AttemptCharge::Settlement,
            ),
        ];
        for (rollup, post, tx, charge) in batches {
            let ledger = &leader.ledgers[&rollup];
            assert!(
                ledger
                    .begin(1, post, parent.clone(), B256::repeat_byte(3), vec![tx])
                    .is_none()
            );
            ledger.mark_failed(1, post, charge);
        }
        let tx = batches[0].2;
        leader.refused.refuse([tx.hash], 1);
        for rollups in [&[19][..], &[19, 21][..], &[19, 20, 21][..]] {
            let wrong = fresh(rollups);
            let error = wrong.restore(&leader.checkpoint().unwrap()).unwrap_err();
            assert!(
                error.contains("[19, 20]") && error.contains(&format!("{rollups:?}")),
                "{error}"
            );
            assert!(!wrong.refused.refuses(&tx.hash));
            assert!(wrong.ledgers[&19].failed_for_recovery(0).is_none());
        }
        let successor = fresh(&[19, 20]);
        let local = B256::repeat_byte(4);
        successor.refused.refuse([local], 1);
        successor.restore(&leader.checkpoint().unwrap()).unwrap();
        for (rollup, _, tx, charge) in batches {
            let recovered = successor.ledgers[&rollup].failed_for_recovery(0).unwrap();
            assert_eq!(recovered.charge, charge);
            assert_eq!(recovered.txs, [tx]);
            assert_eq!(recovered.parent, parent);
        }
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

    /// The leader's quorum read tries again at each third of one RPC
    /// timeout, and gives up after three tries or when it no longer leads.
    #[test]
    fn quorum_read_retries_within_one_rpc_timeout() {
        let ms = Duration::from_millis;
        let budget = ms(1500);
        for (tries, leads, elapsed, expected) in [
            (1, true, ms(10), Some(ms(490))),
            (1, true, ms(700), Some(ms(0))),
            (2, true, ms(600), Some(ms(400))),
            (2, true, ms(1500), None),
            (3, true, ms(1100), None),
            (1, false, ms(10), None),
        ] {
            assert_eq!(
                next_quorum_try(tries, leads, elapsed, budget),
                expected,
                "{tries} {leads} {elapsed:?}"
            );
        }
    }

    #[test]
    fn largest_sync_delivery_must_fit_an_entry() {
        check_sync_write_fits_entry(60_000_000, 16_777_216).unwrap();
        // The block alone fits; with the postBatch it does not.
        let error = check_sync_write_fits_entry(70_000_000, 16_777_216)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("70000000") && error.contains("EEZ_MAX_POSTBATCH_GAS 16777216"),
            "{error}"
        );
    }

    /// A write that ends a run carries the run unless its block and bundle,
    /// counted as one more block of the run, would pass a run bound.
    #[test]
    fn run_is_written_ahead_of_a_block_that_would_pass_a_bound() {
        const MIB: usize = 1024 * 1024;
        // The payload bytes of the run's blocks, of the newest block and of its
        // bundle, and whether the run is written ahead.
        let rows = [
            (vec![], 12 * MIB, 3 * MIB, false),
            (vec![3 * MIB; 2], MIB, MIB, false),
            (vec![3 * MIB; 2], MIB, 2 * MIB, true),
            (vec![3 * MIB; 2], 3 * MIB, 0, true),
            (vec![1_000; MAX_RUN_BLOCKS - 1], 1_000, 0, false),
            (vec![1_000; MAX_RUN_BLOCKS], 1_000, 0, true),
        ];
        for (row, (run, newest, bundle, ahead)) in rows.into_iter().enumerate() {
            let blocks: Vec<Head> = run
                .iter()
                .chain([&newest])
                .zip(1_u64..)
                .map(|(&bytes, number)| Head {
                    hash: number.to_string(),
                    parent: (number - 1).to_string(),
                    number,
                    payload: vec![0; bytes],
                    header: Vec::new(),
                })
                .collect();
            let base = Base {
                l2_number: 0,
                l2_hash: "0".into(),
                l1_number: 0,
                l1_hash: "0".into(),
                l1_log_index: 0,
            };
            let mut branch = Branch {
                base: base.clone(),
                blocks: blocks.clone(),
            };
            let hashes =
                |blocks: &[Head]| blocks.iter().map(|b| b.hash.clone()).collect::<Vec<_>>();
            let written = run_ahead(&mut branch, bundle);
            let (expected_run, expected_rest) = if ahead {
                (
                    Some(hashes(&blocks[..run.len()])),
                    hashes(&blocks[run.len()..]),
                )
            } else {
                (None, hashes(&blocks))
            };
            assert_eq!(
                written.as_ref().map(|run| hashes(&run.blocks)),
                expected_run,
                "row {row}"
            );
            assert!(written.is_none_or(|run| run.base == base), "row {row}");
            assert_eq!(hashes(&branch.blocks), expected_rest, "row {row}");
        }
    }
}
