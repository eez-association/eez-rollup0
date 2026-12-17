//! The sequencer's own block when no composer gives it one.

use core::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use alloy_consensus::Header;
use alloy_primitives::Address;
use async_trait::async_trait;
use eez_driver::{BlockBuilder, BuiltBlock, DriverError, DriverResult, MIN_TICKET_TIME, SlotKind};
use eez_engine::EezEngineTypes;
use eez_evm::EezEvmConfig;
use reth_primitives_traits::SealedHeader;
use reth_storage_api::StateProviderFactory;
use tracing::{Level, event};

use super::build::build_sync_block;

/// Whether the sequencer builds the empty block after its own build failed
/// with `error`. A moved head, an engine still syncing or a stopped committer
/// mean no block is due now, so they pass through. Any other error means reth
/// built no block from its pool; the empty block needs neither the engine API
/// nor reth's payload job.
fn falls_to_the_empty_block(error: &DriverError) -> bool {
    !matches!(
        error,
        DriverError::StaleParent { .. }
            | DriverError::EngineNotReady(_)
            | DriverError::CommitterClosed
    )
}

/// Builds each block through `composers`. When none gives a block
/// ([`DriverError::ComposerUnavailable`]), builds it on the same parent and
/// timestamp through `local`, the sequencer's builder: a
/// [`LocalBlockBuilder`](eez_driver::LocalBlockBuilder) whose block carries
/// the txs in this node's pool. When that fails too, builds the empty block on
/// `l2`'s state, as the Batcher builds an empty Sync block, so the chain keeps
/// its cadence. Every other result passes through. A block given less than
/// [`MIN_TICKET_TIME`], or asked for through
/// [`BlockBuilder::build_locally`], is built the sequencer's way at once, and
/// is no fallback.
pub struct FallbackBuilder<B, F, L2> {
    composers: B,
    local: F,
    l2: Arc<L2>,
    evm_config: EezEvmConfig,
    /// The sequencer's fee recipient, which the empty block pays.
    fee_recipient: Address,
    /// Fallback blocks since a composer's last block, or since the first
    /// fallback after a composer first joined, whichever is later.
    fallbacks_in_a_row: AtomicU32,
    /// Set once a composer has joined this process.
    composer_has_joined: Arc<AtomicBool>,
    /// Set by the first fallback after a composer joined, which starts the
    /// count again.
    counting_since_join: AtomicBool,
    /// A fallback is logged at ERROR once no composer has given a block for
    /// this many asked blocks in a row, counted from the first fallback after
    /// a composer joined: the blocks a starting sequencer builds while its
    /// composers connect are WARNs that do not count. The node passes the
    /// number of blocks in one L1 slot, so a composer that misses a Sync
    /// trigger's shorter tickets but serves the other blocks does not raise
    /// it.
    fallbacks_logged_as_error: u32,
}

impl<B, F, L2> FallbackBuilder<B, F, L2> {
    /// Asks `composers` first, then builds with `local`, then the empty block
    /// on `l2`'s state with `evm_config`, paying `fee_recipient`. Logs a
    /// fallback at ERROR from `fallbacks_logged_as_error` in a row, counted
    /// from the first fallback after `composer_has_joined` is set.
    #[must_use]
    pub const fn new(
        composers: B,
        local: F,
        l2: Arc<L2>,
        evm_config: EezEvmConfig,
        fee_recipient: Address,
        fallbacks_logged_as_error: u32,
        composer_has_joined: Arc<AtomicBool>,
    ) -> Self {
        Self {
            composers,
            local,
            l2,
            evm_config,
            fee_recipient,
            fallbacks_in_a_row: AtomicU32::new(0),
            composer_has_joined,
            counting_since_join: AtomicBool::new(false),
            fallbacks_logged_as_error,
        }
    }

    /// Counts one more fallback and returns the fallbacks in a row. The first
    /// fallback after a composer joined starts the count again.
    fn count_fallback(&self) -> u32 {
        if self.composer_has_joined.load(Ordering::Relaxed)
            && !self.counting_since_join.swap(true, Ordering::Relaxed)
        {
            self.fallbacks_in_a_row.store(0, Ordering::Relaxed);
        }
        self.fallbacks_in_a_row.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Whether the fallback that makes `in_a_row` fallbacks in a row is
    /// logged at ERROR: only once the count runs from a composer's join.
    fn logs_as_error(&self, in_a_row: u32) -> bool {
        in_a_row >= self.fallbacks_logged_as_error
            && self.counting_since_join.load(Ordering::Relaxed)
    }
}

impl<B: fmt::Debug, F: fmt::Debug, L2> fmt::Debug for FallbackBuilder<B, F, L2> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FallbackBuilder")
            .field("composers", &self.composers)
            .field("local", &self.local)
            .field("fee_recipient", &self.fee_recipient)
            .field("fallbacks_in_a_row", &self.fallbacks_in_a_row)
            .field("composer_has_joined", &self.composer_has_joined)
            .field("counting_since_join", &self.counting_since_join)
            .field("fallbacks_logged_as_error", &self.fallbacks_logged_as_error)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<B, F, L2> BlockBuilder<EezEngineTypes> for FallbackBuilder<B, F, L2>
where
    B: BlockBuilder<EezEngineTypes>,
    F: BlockBuilder<EezEngineTypes>,
    L2: StateProviderFactory + Send + Sync + 'static,
{
    /// Gives the composers `within`, unless it is under [`MIN_TICKET_TIME`];
    /// its own build ignores it.
    async fn build(
        &self,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
        within: Option<Duration>,
    ) -> DriverResult<BuiltBlock<EezEngineTypes>> {
        if let Some(given) = within.filter(|given| *given < MIN_TICKET_TIME) {
            let given_ms = given.as_millis();
            let reason = format!("the Sync trigger left it {given_ms} ms, too little for a ticket");
            let (built, source) = self.own_block(kind, &parent, timestamp, &reason).await?;
            let block = built.header.num_hash();
            event!(
                name: "eez.sequencer.block.built_without_ticket",
                Level::INFO,
                event_name = "eez.sequencer.block.built_without_ticket",
                %kind,
                block.number = block.number,
                block.hash = %block.hash,
                parent.number = parent.number,
                parent.hash = %parent.hash(),
                timestamp,
                source,
                given_ms,
                "the Sync trigger left the {{kind}} block {{block.number}} {{given_ms}} ms, too little for a ticket; built the {{source}} block itself",
            );
            return Ok(built);
        }
        let reason = match self
            .composers
            .build(kind, parent.clone(), timestamp, within)
            .await
        {
            Err(DriverError::ComposerUnavailable(reason)) => reason,
            built => {
                if built.is_ok() {
                    self.fallbacks_in_a_row.store(0, Ordering::Relaxed);
                }
                return built;
            }
        };
        let (built, source) = self.own_block(kind, &parent, timestamp, &reason).await?;
        let in_a_row = self.count_fallback();
        let block = built.header.num_hash();
        let txs = built.payload.payload.transactions().len();
        // A tracing event's level is fixed where it is written: one event, at
        // two levels.
        macro_rules! fallback {
            ($level:expr) => {
                event!(
                    name: "eez.sequencer.block.fallback",
                    $level,
                    event_name = "eez.sequencer.block.fallback",
                    %kind,
                    block.number = block.number,
                    block.hash = %block.hash,
                    parent.number = parent.number,
                    parent.hash = %parent.hash(),
                    timestamp,
                    source,
                    txs,
                    in_a_row,
                    %reason,
                    "no {{kind}} block from a composer: {{reason}}; built the {{source}} block {{block.number}} itself with {{txs}} txs, {{in_a_row}} in a row",
                )
            };
        }
        if self.logs_as_error(in_a_row) {
            fallback!(Level::ERROR);
        } else {
            fallback!(Level::WARN);
        }
        Ok(built)
    }

    /// The sequencer's own block, from its pool, else the empty block. No
    /// composer is asked, so it is no fallback and leaves the count alone.
    async fn build_locally(
        &self,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
    ) -> DriverResult<BuiltBlock<EezEngineTypes>> {
        let (built, _source) = self
            .own_block(kind, &parent, timestamp, "none is asked for it")
            .await?;
        Ok(built)
    }
}

impl<B, F, L2> FallbackBuilder<B, F, L2>
where
    F: BlockBuilder<EezEngineTypes>,
    L2: StateProviderFactory,
{
    /// The sequencer's own `kind` child of `parent` at `timestamp`, which no
    /// composer builds for `reason`, and its source: through `local`, else,
    /// when that fails with an error that falls to it, the empty block.
    async fn own_block(
        &self,
        kind: SlotKind,
        parent: &SealedHeader<Header>,
        timestamp: u64,
        reason: &str,
    ) -> DriverResult<(BuiltBlock<EezEngineTypes>, &'static str)> {
        match self
            .local
            .build(kind, parent.clone(), timestamp, None)
            .await
        {
            Ok(built) => Ok((built, "pool")),
            Err(error) if !falls_to_the_empty_block(&error) => Err(error),
            Err(error) => {
                event!(
                    name: "eez.sequencer.block.own_build_failed",
                    Level::WARN,
                    event_name = "eez.sequencer.block.own_build_failed",
                    %kind,
                    parent.number = parent.number,
                    parent.hash = %parent.hash(),
                    timestamp,
                    %reason,
                    %error,
                    "no {{kind}} block from a composer ({{reason}}), and the sequencer's own build failed: {{error}}; building the empty block",
                );
                let empty = self.empty_block(parent, timestamp).map_err(|empty_error| {
                    DriverError::Provider(format!(
                        "no block from a composer ({reason}), the sequencer's own build failed ({error}), and the empty block on {} could not be built: {empty_error}",
                        parent.hash()
                    ))
                })?;
                Ok((empty, "empty"))
            }
        }
    }

    /// The empty child of `parent` at `timestamp`, paying the sequencer.
    fn empty_block(
        &self,
        parent: &SealedHeader<Header>,
        timestamp: u64,
    ) -> Result<BuiltBlock<EezEngineTypes>, String> {
        let built = build_sync_block(
            self.l2.as_ref(),
            &self.evm_config,
            parent,
            timestamp,
            self.fee_recipient,
            &[],
        )
        .map_err(|error| error.to_string())?;
        Ok(BuiltBlock {
            header: built.header,
            payload: built.payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use alloy_primitives::B256;
    use reth_chainspec::{ChainSpecBuilder, MAINNET};
    use reth_provider::test_utils::MockEthProvider;

    use super::*;

    const GAS_LIMIT: u64 = 45_000_000;
    const TIMESTAMP: u64 = 1_002;
    /// The sequencer's fee recipient.
    const SEQUENCER: Address = Address::repeat_byte(0x0f);

    /// Returns the result it holds, once; `None` once it has.
    struct Once(Mutex<Option<DriverResult<BuiltBlock<EezEngineTypes>>>>);

    #[async_trait]
    impl BlockBuilder<EezEngineTypes> for Once {
        async fn build(
            &self,
            _kind: SlotKind,
            _parent: SealedHeader<Header>,
            _timestamp: u64,
            _within: Option<Duration>,
        ) -> DriverResult<BuiltBlock<EezEngineTypes>> {
            self.0.lock().unwrap().take().expect("built twice")
        }
    }

    fn once(result: DriverResult<BuiltBlock<EezEngineTypes>>) -> Once {
        Once(Mutex::new(Some(result)))
    }

    fn never() -> Once {
        Once(Mutex::new(None))
    }

    fn unavailable() -> Once {
        once(Err(DriverError::ComposerUnavailable(
            "no answer within 500 ms".to_owned(),
        )))
    }

    fn parent() -> SealedHeader<Header> {
        SealedHeader::seal_slow(Header {
            number: 1,
            timestamp: 1_000,
            gas_limit: GAS_LIMIT,
            base_fee_per_gas: Some(0),
            excess_blob_gas: Some(0),
            blob_gas_used: Some(0),
            ..Default::default()
        })
    }

    fn evm_config() -> EezEvmConfig {
        EezEvmConfig::new(Arc::new(
            ChainSpecBuilder::mainnet()
                .genesis(MAINNET.genesis().clone().with_gas_limit(GAS_LIMIT))
                .cancun_activated()
                .build(),
        ))
        .unwrap()
    }

    /// Asks `composers`, then `local`, then builds the empty block paying
    /// [`SEQUENCER`]; logs a fallback at ERROR from `fallbacks_logged_as_error`
    /// in a row.
    fn fallback(
        composers: Once,
        local: Once,
        fallbacks_logged_as_error: u32,
    ) -> FallbackBuilder<Once, Once, MockEthProvider> {
        FallbackBuilder::new(
            composers,
            local,
            Arc::new(MockEthProvider::new()),
            evm_config(),
            SEQUENCER,
            fallbacks_logged_as_error,
            Arc::new(AtomicBool::new(true)),
        )
    }

    /// The empty child of [`parent`] paying `beneficiary`.
    fn block(beneficiary: Address) -> BuiltBlock<EezEngineTypes> {
        let provider: MockEthProvider = MockEthProvider::new();
        let built = build_sync_block(
            &provider,
            &evm_config(),
            &parent(),
            TIMESTAMP,
            beneficiary,
            &[],
        )
        .unwrap();
        BuiltBlock {
            header: built.header,
            payload: built.payload,
        }
    }

    /// What the fallback builder returns.
    enum Expected {
        Block(alloy_primitives::B256),
        /// The empty child of the parent by the header rule, paying the
        /// sequencer.
        Empty,
        StaleParent,
    }

    /// A composer's block, else the sequencer's own, else, when its own
    /// build fails, the empty block; an error that means "not now" passes
    /// through, from either builder. Each row starts at two fallbacks in a
    /// row since a composer joined: a composer's block resets the count, a
    /// fallback makes it three, logged at ERROR when that reaches the
    /// builder's threshold, and an error leaves it.
    #[tokio::test]
    async fn a_composers_block_else_the_sequencers_else_the_empty_block() {
        let stale = || {
            Err(DriverError::StaleParent {
                expected: parent().hash(),
                actual: B256::repeat_byte(1),
            })
        };
        let (composers, own) = (Address::repeat_byte(0xc0), Address::repeat_byte(0x5e));
        // The ERROR threshold, the result, the count after it and whether a
        // fallback at that count is logged at ERROR.
        let rows = vec![
            (
                3,
                once(Ok(block(composers))),
                never(),
                Expected::Block(block(composers).header.hash()),
                0,
                false,
            ),
            (
                3,
                unavailable(),
                once(Ok(block(own))),
                Expected::Block(block(own).header.hash()),
                3,
                true,
            ),
            (
                3,
                unavailable(),
                once(Err(DriverError::PayloadMissing)),
                Expected::Empty,
                3,
                true,
            ),
            (
                3,
                unavailable(),
                once(stale()),
                Expected::StaleParent,
                2,
                false,
            ),
            (3, once(stale()), never(), Expected::StaleParent, 2, false),
            (
                4,
                unavailable(),
                once(Ok(block(own))),
                Expected::Block(block(own).header.hash()),
                3,
                false,
            ),
        ];
        for (row, (threshold, inner, own, expected, in_a_row, error)) in
            rows.into_iter().enumerate()
        {
            let builder = fallback(inner, own, threshold);
            builder.fallbacks_in_a_row.store(2, Ordering::Relaxed);
            builder.counting_since_join.store(true, Ordering::Relaxed);
            match (
                builder
                    .build(SlotKind::Live, parent(), TIMESTAMP, None)
                    .await,
                expected,
            ) {
                (Ok(built), Expected::Block(hash)) => assert_eq!(built.header.hash(), hash),
                (Ok(built), Expected::Empty) => {
                    let chain_spec = builder.evm_config.chain_spec();
                    let header = built.header.header();
                    let rule = eez_driver::check_next_header(
                        chain_spec.as_ref(),
                        parent().num_hash(),
                        TIMESTAMP,
                        header,
                    );
                    assert_eq!(rule, Ok(()));
                    assert_eq!(header.beneficiary, SEQUENCER);
                    assert!(built.payload.payload.transactions().is_empty());
                }
                (Err(DriverError::StaleParent { .. }), Expected::StaleParent) => {}
                (other, _) => panic!("row {row}: got {other:?}"),
            }
            let count = builder.fallbacks_in_a_row.load(Ordering::Relaxed);
            assert_eq!(count, in_a_row, "row {row}");
            assert_eq!(builder.logs_as_error(count), error, "row {row}");
        }
        // A fallback on a block given a time limit counts like any other.
        let builder = fallback(unavailable(), once(Ok(block(own))), 3);
        let limit = Some(MIN_TICKET_TIME);
        builder
            .build(SlotKind::Live, parent(), TIMESTAMP, limit)
            .await
            .unwrap();
        assert_eq!(builder.fallbacks_in_a_row.load(Ordering::Relaxed), 1);
        // Before a composer has joined no count of fallbacks is an ERROR, and
        // the first fallback after the join counts from one.
        let builder = fallback(never(), never(), 3);
        builder.composer_has_joined.store(false, Ordering::Relaxed);
        let before: Vec<u32> = (0..3).map(|_| builder.count_fallback()).collect();
        assert_eq!(before, [1, 2, 3]);
        assert!(!builder.logs_as_error(3));
        builder.composer_has_joined.store(true, Ordering::Relaxed);
        assert_eq!(builder.count_fallback(), 1);
        assert!(builder.logs_as_error(3));
    }

    /// A block given less than [`MIN_TICKET_TIME`] gets no ticket: the
    /// sequencer builds it at once, and it leaves the fallback count alone.
    /// At the floor the composers are asked.
    #[tokio::test]
    async fn a_block_given_too_little_time_gets_no_ticket() {
        let (composers, own) = (Address::repeat_byte(0xc0), Address::repeat_byte(0x5e));
        let short = MIN_TICKET_TIME.saturating_sub(Duration::from_millis(1));
        let builder = fallback(never(), once(Ok(block(own))), 3);
        builder.fallbacks_in_a_row.store(2, Ordering::Relaxed);
        let built = builder
            .build(SlotKind::Future, parent(), TIMESTAMP, Some(short))
            .await
            .unwrap();
        assert_eq!(built.header.hash(), block(own).header.hash());
        assert_eq!(builder.fallbacks_in_a_row.load(Ordering::Relaxed), 2);

        let builder = fallback(once(Ok(block(composers))), never(), 3);
        let built = builder
            .build(SlotKind::Future, parent(), TIMESTAMP, Some(MIN_TICKET_TIME))
            .await
            .unwrap();
        assert_eq!(built.header.hash(), block(composers).header.hash());
    }

    /// A block built locally never asks the composers ([`never`] panics if
    /// asked) and leaves the fallback count alone.
    #[tokio::test]
    async fn a_block_built_locally_asks_no_composer() {
        let own = Address::repeat_byte(0x5e);
        let builder = fallback(never(), once(Ok(block(own))), 3);
        builder.fallbacks_in_a_row.store(2, Ordering::Relaxed);
        let built = builder
            .build_locally(SlotKind::Live, parent(), TIMESTAMP)
            .await
            .unwrap();
        assert_eq!(built.header.hash(), block(own).header.hash());
        assert_eq!(builder.fallbacks_in_a_row.load(Ordering::Relaxed), 2);
    }
}
