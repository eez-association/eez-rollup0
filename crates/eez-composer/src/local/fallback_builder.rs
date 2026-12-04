//! The sequencer's own block when no composer gives it one.

use core::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use alloy_consensus::Header;
use alloy_primitives::Address;
use async_trait::async_trait;
use eez_driver::{BlockBuilder, BuiltBlock, DriverError, DriverResult, SlotKind};
use eez_engine::EezEngineTypes;
use eez_evm::EezEvmConfig;
use reth_primitives_traits::SealedHeader;
use reth_storage_api::StateProviderFactory;
use tracing::{Level, event};

use super::build::build_sync_block;

/// From this many fallback blocks in a row, each is logged at ERROR.
const FALLBACKS_LOGGED_AS_ERROR: u32 = 3;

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
/// its cadence. Every other result passes through.
pub struct FallbackBuilder<B, F, L2> {
    composers: B,
    local: F,
    l2: Arc<L2>,
    evm_config: EezEvmConfig,
    /// The sequencer's fee recipient, which the empty block pays.
    fee_recipient: Address,
    /// Fallback blocks since a composer's last block.
    fallbacks_in_a_row: AtomicU32,
}

impl<B, F, L2> FallbackBuilder<B, F, L2> {
    /// Asks `composers` first, then builds with `local`, then the empty block
    /// on `l2`'s state with `evm_config`, paying `fee_recipient`.
    #[must_use]
    pub const fn new(
        composers: B,
        local: F,
        l2: Arc<L2>,
        evm_config: EezEvmConfig,
        fee_recipient: Address,
    ) -> Self {
        Self {
            composers,
            local,
            l2,
            evm_config,
            fee_recipient,
            fallbacks_in_a_row: AtomicU32::new(0),
        }
    }
}

impl<B: fmt::Debug, F: fmt::Debug, L2> fmt::Debug for FallbackBuilder<B, F, L2> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FallbackBuilder")
            .field("composers", &self.composers)
            .field("local", &self.local)
            .field("fee_recipient", &self.fee_recipient)
            .field("fallbacks_in_a_row", &self.fallbacks_in_a_row)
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
    async fn build(
        &self,
        kind: SlotKind,
        parent: SealedHeader<Header>,
        timestamp: u64,
    ) -> DriverResult<BuiltBlock<EezEngineTypes>> {
        let reason = match self.composers.build(kind, parent.clone(), timestamp).await {
            Err(DriverError::ComposerUnavailable(reason)) => reason,
            built => {
                if built.is_ok() {
                    self.fallbacks_in_a_row.store(0, Ordering::Relaxed);
                }
                return built;
            }
        };
        let (built, source) = match self.local.build(kind, parent.clone(), timestamp).await {
            Ok(built) => (built, "pool"),
            Err(error) if !falls_to_the_empty_block(&error) => return Err(error),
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
                let empty = self.empty_block(&parent, timestamp).map_err(|empty_error| {
                    DriverError::Provider(format!(
                        "no block from a composer ({reason}), the sequencer's own build failed ({error}), and the empty block on {} could not be built: {empty_error}",
                        parent.hash()
                    ))
                })?;
                (empty, "empty")
            }
        };
        let in_a_row = self.fallbacks_in_a_row.fetch_add(1, Ordering::Relaxed) + 1;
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
        if in_a_row >= FALLBACKS_LOGGED_AS_ERROR {
            fallback!(Level::ERROR);
        } else {
            fallback!(Level::WARN);
        }
        Ok(built)
    }
}

impl<B, F, L2: StateProviderFactory> FallbackBuilder<B, F, L2> {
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
    /// [`SEQUENCER`].
    fn fallback(composers: Once, local: Once) -> FallbackBuilder<Once, Once, MockEthProvider> {
        FallbackBuilder::new(
            composers,
            local,
            Arc::new(MockEthProvider::new()),
            evm_config(),
            SEQUENCER,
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
    /// through, from either builder.
    #[tokio::test]
    async fn a_composers_block_else_the_sequencers_else_the_empty_block() {
        let stale = || {
            Err(DriverError::StaleParent {
                expected: parent().hash(),
                actual: B256::repeat_byte(1),
            })
        };
        let (composers, own) = (Address::repeat_byte(0xc0), Address::repeat_byte(0x5e));
        let rows = [
            (
                once(Ok(block(composers))),
                never(),
                Expected::Block(block(composers).header.hash()),
            ),
            (
                unavailable(),
                once(Ok(block(own))),
                Expected::Block(block(own).header.hash()),
            ),
            (
                unavailable(),
                once(Err(DriverError::PayloadMissing)),
                Expected::Empty,
            ),
            (unavailable(), once(stale()), Expected::StaleParent),
            (once(stale()), never(), Expected::StaleParent),
        ];
        for (row, (inner, own, expected)) in rows.into_iter().enumerate() {
            let builder = fallback(inner, own);
            match (
                builder.build(SlotKind::Live, parent(), TIMESTAMP).await,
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
        }
    }
}
