//! L2 pool that disables blobs and refuses SYSTEM_ADDRESS txs. Native system
//! txs ride in Sync blocks over the Engine API; the pool gate also covers reorg
//! reinjection. Every node's pool also refuses the cross-chain txs of the Sync
//! blocks it dropped, and a composer's those it holds. It takes back every
//! other tx of the blocks a reorg drops, as a local tx.
//!
//! Pool setup adapted from reth's `EthereumPoolBuilder` at the pinned revision:
//! <https://github.com/paradigmxyz/reth/blob/v2.7.0/crates/ethereum/node/src/node.rs>.

use std::{
    any::Any,
    collections::HashSet,
    fmt,
    sync::{Arc, OnceLock},
};

use crate::pool_transaction::EezPooledTransaction;
use alloy_consensus::transaction::TxHashRef as _;
use alloy_primitives::{Address, TxHash};
use eez_driver::{Clock as _, IntervalDataLimit, RefusedTxs, SystemClock};
use eez_primitives::EezTxEnvelope;
use reth_chainspec::EthereumHardforks;
use reth_evm::ConfigureEvm;
use reth_node_api::{NodePrimitives, PrimitivesTy};
use reth_node_builder::{
    BuilderContext,
    components::{PoolBuilder, TxPoolBuilder},
    node::{FullNodeTypes, NodeTypes},
};
use reth_primitives_traits::{AlloyBlockHeader as _, SealedBlock};
use reth_provider::{CanonStateNotifications, CanonStateSubscriptions as _};
use reth_transaction_pool::{
    CoinbaseTipOrdering, Pool, PoolTransaction, TransactionOrigin, TransactionPool,
    TransactionValidationOutcome, TransactionValidationTaskExecutor, TransactionValidator,
    blobstore::NoopBlobStore,
    error::{InvalidPoolTransactionError, PoolErrorKind, PoolTransactionError},
    validate::EthTransactionValidator,
};
use tokio::sync::broadcast::error::RecvError;
use tracing::{Level, event};

/// reth's Ethereum pool with [`SystemAddressGate`] around its validator.
pub type EezTransactionPool<Client, S, Evm> = Pool<
    TransactionValidationTaskExecutor<
        SystemAddressGate<EthTransactionValidator<Client, EezPooledTransaction, Evm>>,
    >,
    CoinbaseTipOrdering<EezPooledTransaction>,
    S,
>;

/// The cross-chain txs a node's L2 pool turns away: those of the Sync blocks
/// it dropped, and on a composer those it holds. A reorg hands reth such a tx
/// back, and a block built from the pool would mine it as a plain L2 call.
#[derive(Clone)]
pub struct PoolRefusals {
    refused: RefusedTxs,
    held: Option<Arc<dyn Fn(&TxHash) -> bool + Send + Sync>>,
    /// Drops txs from the pool these refusals gate, once it is built.
    drop_pooled: Arc<OnceLock<DropPooled>>,
}

/// Drops txs from an L2 pool.
type DropPooled = Box<dyn Fn(Vec<TxHash>) + Send + Sync>;

impl PoolRefusals {
    /// Turns away what `refused` holds; its refusals expire as the head moves.
    #[must_use]
    pub fn new(refused: RefusedTxs) -> Self {
        Self {
            refused,
            held: None,
            drop_pooled: Arc::default(),
        }
    }

    /// Refuses `hashes` until the head passes `head` by
    /// [`eez_driver::REFUSED_BLOCKS`], then drops them from the pool these
    /// refusals gate. A dropped block's txs come back to the pool only after
    /// they are refused; these may be in it already, as on a composer whose
    /// sequencer refused its block for them.
    pub fn refuse_pooled(&self, hashes: Vec<TxHash>, head: u64) {
        self.refused.refuse(hashes.iter().copied(), head);
        if let Some(drop_pooled) = self.drop_pooled.get() {
            drop_pooled(hashes);
        }
    }

    /// Also turns away the txs a composer holds, as `held` tells.
    #[must_use]
    pub fn with_held(mut self, held: impl Fn(&TxHash) -> bool + Send + Sync + 'static) -> Self {
        self.held = Some(Arc::new(held));
        self
    }

    /// The held set is read first: recovery refuses a tx before it releases
    /// it, so a tx released between the two reads is still found refused.
    fn refuses(&self, hash: &TxHash) -> bool {
        self.held.as_ref().is_some_and(|held| held(hash)) || self.refused.refuses(hash)
    }
}

impl fmt::Debug for PoolRefusals {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolRefusals")
            .field("refused", &self.refused)
            .field("held", &self.held.is_some())
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
enum Refused {
    #[error("SYSTEM_ADDRESS transactions are not accepted via the mempool")]
    SystemSender,
    #[error("held or refused cross-chain transactions are included only by a composer")]
    CrossChain,
    #[error("the transaction's data exceeds what one L1 settlement can carry")]
    OverDataLimit,
}

impl PoolTransactionError for Refused {
    fn is_bad_transaction(&self) -> bool {
        // A system tx is never valid from anyone, so its peer earns a penalty.
        matches!(self, Self::SystemSender)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Prevents RPC, gossip, and reorg reinjection from admitting the reserved
/// sender, a tx the [`PoolRefusals`] name or one no Sync interval could carry.
#[derive(Debug)]
pub struct SystemAddressGate<V> {
    inner: V,
    system_address: Address,
    refusals: PoolRefusals,
    data_limit: Option<IntervalDataLimit>,
}

impl<V> SystemAddressGate<V> {
    pub const fn new(
        inner: V,
        system_address: Address,
        refusals: PoolRefusals,
        data_limit: Option<IntervalDataLimit>,
    ) -> Self {
        Self {
            inner,
            system_address,
            refusals,
            data_limit,
        }
    }
}

impl<V> SystemAddressGate<V>
where
    V: TransactionValidator,
{
    fn refusal(&self, tx: &V::Transaction) -> Option<Refused> {
        if self.system_address == tx.sender() {
            return Some(Refused::SystemSender);
        }
        if self.refusals.refuses(tx.hash()) {
            return Some(Refused::CrossChain);
        }
        let limit = self.data_limit.as_ref()?;
        let cost = IntervalDataLimit::tx_cost(tx.encoded_length());
        (cost > limit.capacity(SystemClock.now_unix_ms() / 1_000)).then_some(Refused::OverDataLimit)
    }

    /// Turns away a tx the inner validator found valid if it is refused by
    /// now. A node refuses a tx before it drops the tx's block, and the inner
    /// validator finds it valid only after the drop, so this read sees every
    /// refusal the first one was too early for.
    fn recheck_refusal(
        &self,
        outcome: TransactionValidationOutcome<V::Transaction>,
    ) -> TransactionValidationOutcome<V::Transaction> {
        match outcome {
            TransactionValidationOutcome::Valid { transaction, .. }
                if self.refusals.refuses(transaction.hash()) =>
            {
                Self::reject(transaction.into_transaction(), Refused::CrossChain)
            }
            outcome => outcome,
        }
    }

    fn reject(
        tx: V::Transaction,
        refusal: Refused,
    ) -> TransactionValidationOutcome<V::Transaction> {
        event!(
            name: "eez.node.pool.tx_rejected",
            Level::WARN,
            event_name = "eez.node.pool.tx_rejected",
            tx_hash = %tx.hash(),
            sender = %tx.sender(),
            reason = %refusal,
            "rejected a transaction offered to the L2 pool",
        );
        TransactionValidationOutcome::Invalid(tx, InvalidPoolTransactionError::other(refusal))
    }
}

impl<V> TransactionValidator for SystemAddressGate<V>
where
    V: TransactionValidator,
{
    type Transaction = V::Transaction;
    type Block = V::Block;

    async fn validate_transaction(
        &self,
        origin: TransactionOrigin,
        transaction: Self::Transaction,
    ) -> TransactionValidationOutcome<Self::Transaction> {
        if let Some(refusal) = self.refusal(&transaction) {
            return Self::reject(transaction, refusal);
        }
        let outcome = self.inner.validate_transaction(origin, transaction).await;
        self.recheck_refusal(outcome)
    }

    /// Preserve input order after filtering: callers associate each outcome
    /// with the transaction at the same position in the request.
    async fn validate_transactions(
        &self,
        transactions: impl IntoIterator<Item = (TransactionOrigin, Self::Transaction), IntoIter: Send>
        + Send,
    ) -> Vec<TransactionValidationOutcome<Self::Transaction>> {
        let mut slots = Vec::new();
        let mut forwarded = Vec::new();
        for (origin, tx) in transactions {
            if let Some(refusal) = self.refusal(&tx) {
                slots.push(Some(Self::reject(tx, refusal)));
            } else {
                slots.push(None);
                forwarded.push((origin, tx));
            }
        }
        let mut inner = self
            .inner
            .validate_transactions(forwarded)
            .await
            .into_iter()
            .map(|outcome| self.recheck_refusal(outcome));
        // A short inner result would silently drop a transaction's outcome.
        slots
            .into_iter()
            .map(|slot| {
                slot.unwrap_or_else(|| {
                    inner
                        .next()
                        .expect("inner validator returned fewer outcomes than transactions")
                })
            })
            .collect()
    }

    fn on_new_head_block(&self, new_tip_block: &SealedBlock<Self::Block>) {
        self.refusals
            .refused
            .expire(new_tip_block.header().number());
        self.inner.on_new_head_block(new_tip_block);
    }
}

/// Upstream Ethereum pool with the reserved-sender gate and blob support disabled.
#[derive(Debug, Clone)]
pub struct EezPoolBuilder {
    system_address: Address,
    refusals: PoolRefusals,
    data_limit: Option<IntervalDataLimit>,
}

impl EezPoolBuilder {
    pub const fn new(
        system_address: Address,
        refusals: PoolRefusals,
        data_limit: Option<IntervalDataLimit>,
    ) -> Self {
        Self {
            system_address,
            refusals,
            data_limit,
        }
    }
}

impl<Types, Node, Evm> PoolBuilder<Node, Evm> for EezPoolBuilder
where
    Types: NodeTypes<
            ChainSpec: EthereumHardforks,
            Primitives: NodePrimitives<SignedTx = EezTxEnvelope>,
        >,
    Node: FullNodeTypes<Types = Types>,
    Evm: ConfigureEvm<Primitives = PrimitivesTy<Types>> + Clone + 'static,
{
    type Pool = EezTransactionPool<Node::Provider, NoopBlobStore, Evm>;

    /// Disable L2 blob admission and storage, and gate reserved senders for every origin.
    fn build_pool(
        self,
        ctx: &BuilderContext<Node>,
        evm_config: Evm,
    ) -> impl Future<Output = eyre::Result<Self::Pool>> + Send {
        let build = move || -> eyre::Result<Self::Pool> {
            let pool_config = ctx.pool_config();

            let blob_store = NoopBlobStore::default();

            let eth_validator =
                TransactionValidationTaskExecutor::eth_builder(ctx.provider().clone(), evm_config)
                    .no_eip4844()
                    .with_max_tx_input_bytes(ctx.config().txpool.max_tx_input_bytes)
                    .with_local_transactions_config(pool_config.local_transactions_config.clone())
                    .set_tx_fee_cap(ctx.config().rpc.rpc_tx_fee_cap)
                    .with_max_tx_gas_limit(ctx.config().txpool.max_tx_gas_limit)
                    .with_minimum_priority_fee(ctx.config().txpool.minimum_priority_fee)
                    .with_additional_tasks(ctx.config().txpool.additional_validation_tasks)
                    .build_with_tasks(ctx.task_executor().clone(), blob_store);

            let system_address = self.system_address;
            let validator = eth_validator.map(|inner| {
                SystemAddressGate::new(
                    inner,
                    system_address,
                    self.refusals.clone(),
                    self.data_limit.clone(),
                )
            });

            let transaction_pool = TxPoolBuilder::new(ctx)
                .with_validator(validator)
                .build_and_spawn_maintenance_task(blob_store, pool_config)?;
            // One node builds one pool from its refusals.
            let pool = transaction_pool.clone();
            let _ = self.refusals.drop_pooled.set(Box::new(move |hashes| {
                pool.remove_transactions(hashes);
            }));
            ctx.task_executor().spawn_critical_task(
                "eez reorged txs re-add",
                readd_reorged_txs(
                    transaction_pool.clone(),
                    ctx.provider().subscribe_to_canonical_state(),
                    self.refusals.clone(),
                ),
            );

            event!(
                name: "eez.node.pool.ready",
                Level::INFO,
                %system_address,
                "L2 transaction pool initialized with the SYSTEM_ADDRESS gate",
            );

            Ok(transaction_pool)
        };
        std::future::ready(build())
    }
}

/// Takes back into `pool`, as local txs, the txs of the blocks each reorg
/// drops that its new blocks did not mine. reth's pool maintenance re-adds
/// them as external txs, which the pool caps per sender
/// (`--txpool.max-account-slots`); a local tx is exempt, so a sender's txs
/// past the cap come back too. A tx reth took back is already known; a
/// refused cross-chain tx stays out, turned away and logged by the gate.
/// Either task may add first: both validate against the new tip's state,
/// which reth sets before it notifies.
async fn readd_reorged_txs<P, N>(
    pool: P,
    mut notifications: CanonStateNotifications<N>,
    refusals: PoolRefusals,
) where
    P: TransactionPool<Transaction = EezPooledTransaction>,
    N: NodePrimitives<SignedTx = EezTxEnvelope>,
{
    loop {
        let notification = match notifications.recv().await {
            Ok(notification) => notification,
            Err(RecvError::Lagged(skipped)) => {
                event!(
                    name: "eez.node.pool.readd_lagged",
                    Level::WARN,
                    event_name = "eez.node.pool.readd_lagged",
                    skipped,
                    "missed canonical-state notifications; a reorg among them returned only what reth re-added",
                );
                continue;
            }
            Err(RecvError::Closed) => return,
        };
        let Some(old) = notification.reverted() else {
            continue;
        };
        let new = notification.committed();
        let mined: HashSet<TxHash> = new.transaction_hashes().copied().collect();
        let dropped: Vec<_> = old
            .transactions_recovered_iter()
            .filter(|tx| !matches!(tx.inner(), EezTxEnvelope::System(_)))
            .filter(|tx| !mined.contains(tx.tx_hash()) && !refusals.refuses(tx.tx_hash()))
            .filter_map(|tx| {
                let tx_hash = *tx.tx_hash();
                EezPooledTransaction::try_from_consensus(tx.cloned())
                    .map_err(|error| readd_failed(tx_hash, &error))
                    .ok()
            })
            .collect();
        if dropped.is_empty() {
            continue;
        }
        let results = pool
            .add_transactions(TransactionOrigin::Local, dropped)
            .await;
        for result in results {
            let Err(error) = result else { continue };
            let refused = matches!(
                &error.kind,
                PoolErrorKind::InvalidTransaction(InvalidPoolTransactionError::Other(inner))
                    if inner.as_any().is::<Refused>()
            );
            if !refused && !matches!(error.kind, PoolErrorKind::AlreadyImported) {
                readd_failed(error.hash, &error.kind);
            }
        }
    }
}

fn readd_failed(tx_hash: TxHash, reason: &dyn fmt::Display) {
    event!(
        name: "eez.node.pool.readd_failed",
        Level::WARN,
        event_name = "eez.node.pool.readd_failed",
        %tx_hash,
        %reason,
        "could not return a tx of a block a reorg dropped to the L2 pool",
    );
}

#[cfg(test)]
mod tests {
    use alloy_consensus::{TxLegacy, transaction::Recovered};
    use alloy_primitives::{Signature, TxKind, U256, address};
    use reth_ethereum_primitives::{Transaction, TransactionSigned};
    use reth_transaction_pool::EthPooledTransaction;
    use reth_transaction_pool::validate::ValidTransaction;

    use super::*;

    const SYSTEM: Address = address!("1111111111111111111111111111111111111111");
    const USER: Address = address!("2222222222222222222222222222222222222222");

    #[derive(Debug)]
    struct AcceptAll;

    impl TransactionValidator for AcceptAll {
        type Transaction = EthPooledTransaction;
        type Block = reth_ethereum_primitives::Block;

        fn validate_transaction(
            &self,
            _origin: TransactionOrigin,
            transaction: Self::Transaction,
        ) -> impl Future<Output = TransactionValidationOutcome<Self::Transaction>> + Send {
            std::future::ready(TransactionValidationOutcome::Valid {
                balance: U256::ZERO,
                state_nonce: 0,
                bytecode_hash: None,
                transaction: ValidTransaction::Valid(transaction),
                propagate: false,
                authorities: None,
            })
        }
    }

    fn pooled_tx(sender: Address, nonce: u64) -> EthPooledTransaction {
        let tx = Transaction::Legacy(TxLegacy {
            chain_id: Some(1),
            nonce,
            gas_price: 1,
            gas_limit: 21_000,
            to: TxKind::Call(Address::ZERO),
            value: U256::ZERO,
            input: Default::default(),
        });
        // The sender is asserted, so the signature never has to be valid.
        let signed =
            TransactionSigned::new_unhashed(tx, Signature::new(U256::ONE, U256::ONE, false));
        EthPooledTransaction::new(Recovered::new_unchecked(signed, sender), 100)
    }

    #[tokio::test]
    async fn rejects_system_sender_and_admits_others() {
        let gate = SystemAddressGate::new(
            AcceptAll,
            SYSTEM,
            PoolRefusals::new(RefusedTxs::default()),
            None,
        );

        let out = gate
            .validate_transaction(TransactionOrigin::External, pooled_tx(SYSTEM, 0))
            .await;
        assert!(matches!(
            out.as_invalid(),
            Some(InvalidPoolTransactionError::Other(_))
        ));

        let out = gate
            .validate_transaction(TransactionOrigin::Local, pooled_tx(USER, 0))
            .await;
        assert!(out.is_valid());
    }

    #[tokio::test]
    async fn a_tx_over_the_data_limit_is_turned_away() {
        let tx = pooled_tx(USER, 0);
        let timing = eez_driver::RollupTiming::new(12_000, 2_000, 4_000, 1_500);
        let limit = |capacity| IntervalDataLimit::new(timing, 0, vec![(0, capacity)]);
        let cost = IntervalDataLimit::tx_cost(tx.encoded_length());
        for (capacity, admitted) in [(cost, true), (cost - 1, false)] {
            let refusals = PoolRefusals::new(RefusedTxs::default());
            let gate = SystemAddressGate::new(AcceptAll, SYSTEM, refusals, Some(limit(capacity)));
            let out = gate
                .validate_transaction(TransactionOrigin::External, tx.clone())
                .await;
            assert_eq!(out.is_valid(), admitted);
        }
    }

    /// A refused tx is turned away until the pool's head passes its window.
    #[tokio::test]
    async fn a_refused_tx_is_turned_away_until_its_window_closes() {
        let refused = RefusedTxs::default();
        let gate =
            SystemAddressGate::new(AcceptAll, SYSTEM, PoolRefusals::new(refused.clone()), None);
        let tx = pooled_tx(USER, 0);
        refused.refuse([*tx.hash()], 10);
        let head = |number| {
            SealedBlock::seal_slow(reth_ethereum_primitives::Block {
                header: alloy_consensus::Header {
                    number,
                    ..Default::default()
                },
                body: Default::default(),
            })
        };

        gate.on_new_head_block(&head(10 + eez_driver::REFUSED_BLOCKS - 1));
        let out = gate
            .validate_transaction(TransactionOrigin::External, tx.clone())
            .await;
        assert!(out.is_invalid());
        gate.on_new_head_block(&head(10 + eez_driver::REFUSED_BLOCKS));
        let out = gate
            .validate_transaction(TransactionOrigin::External, tx)
            .await;
        assert!(out.is_valid());
    }

    /// Refuses the tx it validates before it finds it valid, as a block drop
    /// that lands during validation does.
    #[derive(Debug)]
    struct RefusedDuringValidation(RefusedTxs);

    impl TransactionValidator for RefusedDuringValidation {
        type Transaction = EthPooledTransaction;
        type Block = reth_ethereum_primitives::Block;

        fn validate_transaction(
            &self,
            origin: TransactionOrigin,
            transaction: Self::Transaction,
        ) -> impl Future<Output = TransactionValidationOutcome<Self::Transaction>> + Send {
            self.0.refuse([*transaction.hash()], 10);
            AcceptAll.validate_transaction(origin, transaction)
        }
    }

    #[tokio::test]
    async fn a_tx_refused_during_its_validation_is_turned_away() {
        let refused = RefusedTxs::default();
        let gate = SystemAddressGate::new(
            RefusedDuringValidation(refused.clone()),
            SYSTEM,
            PoolRefusals::new(refused),
            None,
        );

        let out = gate
            .validate_transaction(TransactionOrigin::External, pooled_tx(USER, 0))
            .await;
        assert!(out.is_invalid());

        let batch = vec![(TransactionOrigin::External, pooled_tx(USER, 1))];
        assert!(gate.validate_transactions(batch).await[0].is_invalid());
    }

    #[tokio::test]
    async fn batch_keeps_input_order() {
        let gate = SystemAddressGate::new(
            AcceptAll,
            SYSTEM,
            PoolRefusals::new(RefusedTxs::default()),
            None,
        );
        let batch = vec![
            (TransactionOrigin::External, pooled_tx(USER, 0)),
            (TransactionOrigin::External, pooled_tx(SYSTEM, 1)),
            (TransactionOrigin::External, pooled_tx(USER, 2)),
        ];
        let hashes: Vec<_> = batch.iter().map(|(_, tx)| *tx.hash()).collect();

        let out = gate.validate_transactions(batch).await;

        assert_eq!(
            out.iter()
                .map(TransactionValidationOutcome::tx_hash)
                .collect::<Vec<_>>(),
            hashes
        );
        assert!(out[0].is_valid());
        assert!(out[1].is_invalid());
        assert!(out[2].is_valid());
    }
}
