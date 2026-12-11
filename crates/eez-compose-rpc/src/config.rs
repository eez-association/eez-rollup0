use std::fmt;

use alloy_primitives::{Address, B256, keccak256};
use eez_control_rpc::compose::v1::SubscribeRequest;
use eez_control_rpc::presence::{WireError, address, hash, required};
use eez_driver::BLOCK_RULES_VERSION;
use eez_seq_sig::HeadDomain;
use eez_timing::{RollupTiming, millis};
use reth_chainspec::{ChainSpec, ForkCondition, Hardforks as _};
use tonic::Status;

use crate::COMPOSE_VERSION;
use crate::secret::Secret;

/// The config a composer and its sequencer must agree on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComposeConfig {
    pub rollup_id: u64,
    pub l2_chain_id: u64,
    /// The L2 genesis block hash.
    pub genesis_hash: B256,
    /// The EEZ registry on L1.
    pub registry: Address,
    /// The `EEZL2` predeploy on L2.
    pub eezl2_address: Address,
    pub l1_block_time_ms: u64,
    pub l2_block_time_ms: u64,
    /// The L2 chain spec's [`chain_spec_digest`].
    pub chain_spec_digest: B256,
    /// The version of the rules this binary builds and checks blocks by,
    /// [`eez_driver::BLOCK_RULES_VERSION`].
    pub block_rules_version: u32,
    /// The `feeCollector` of the L2 genesis config, which the genesis hash
    /// does not cover: execution credits the base fees to it, and burns them
    /// when it is `None`.
    pub fee_collector: Option<Address>,
}

/// A digest of `chain_spec`'s genesis hash and every hardfork with its
/// activation condition, sorted by name. It covers every scheduled fork,
/// where the EIP-2124 fork id names only those a head has passed and the
/// next one.
pub fn chain_spec_digest(chain_spec: &ChainSpec) -> B256 {
    let mut forks: Vec<String> = chain_spec
        .forks_iter()
        .map(|(fork, condition)| format!("{}: {}\n", fork.name(), activation(condition)))
        .collect();
    forks.sort_unstable();
    let mut preimage = chain_spec.genesis_hash().to_vec();
    preimage.extend_from_slice(forks.concat().as_bytes());
    keccak256(preimage)
}

/// A fork's activation condition, as [`chain_spec_digest`] reads it.
fn activation(condition: ForkCondition) -> String {
    match condition {
        ForkCondition::Block(block) => format!("block {block}"),
        ForkCondition::Timestamp(timestamp) => format!("timestamp {timestamp}"),
        ForkCondition::TTD {
            activation_block_number,
            fork_block,
            total_difficulty,
        } => format!(
            "total difficulty {total_difficulty} from block {activation_block_number}, fork block {fork_block:?}"
        ),
        ForkCondition::Never => "never".to_owned(),
    }
}

/// One field on which a composer and its sequencer disagree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mismatch {
    pub field: &'static str,
    pub composer: String,
    pub sequencer: String,
}

impl Mismatch {
    /// The mismatch on `field`, or `None` when the two values are the same.
    pub(crate) fn of(
        field: &'static str,
        composer: impl ToString,
        sequencer: impl ToString,
    ) -> Option<Self> {
        let (composer, sequencer) = (composer.to_string(), sequencer.to_string());
        (composer != sequencer).then_some(Self {
            field,
            composer,
            sequencer,
        })
    }
}

impl fmt::Display for Mismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: composer has {}, sequencer has {}",
            self.field, self.composer, self.sequencer
        )
    }
}

impl ComposeConfig {
    /// The config of rollup `rollup_id` on the L2 `chain_spec`, with the EEZ
    /// `registry`, the `EEZL2` predeploy at `eezl2_address`, the block times
    /// of `timing`, `fee_collector`, the one the genesis config of
    /// `chain_spec` names (`eez_evm::fee_collector`), and this binary's block
    /// rules.
    pub fn new(
        rollup_id: u64,
        chain_spec: &ChainSpec,
        registry: Address,
        eezl2_address: Address,
        timing: RollupTiming,
        fee_collector: Option<Address>,
    ) -> Self {
        Self {
            rollup_id,
            l2_chain_id: chain_spec.chain().id(),
            genesis_hash: chain_spec.genesis_hash(),
            registry,
            eezl2_address,
            l1_block_time_ms: millis(timing.l1_block_time()),
            l2_block_time_ms: millis(timing.l2_block_time()),
            chain_spec_digest: chain_spec_digest(chain_spec),
            block_rules_version: BLOCK_RULES_VERSION,
            fee_collector,
        }
    }

    /// The EIP-712 domain the sequencer signs its heads in.
    pub fn head_domain(&self) -> HeadDomain {
        HeadDomain {
            l2_chain_id: self.l2_chain_id,
            registry: self.registry,
            rollup_id: self.rollup_id,
        }
    }

    /// The subscription the composer process with `secret` sends with this
    /// config, unnamed.
    pub(crate) fn subscribe_request(&self, secret: Secret) -> SubscribeRequest {
        SubscribeRequest {
            version: Some(COMPOSE_VERSION),
            rollup_id: Some(self.rollup_id),
            l2_chain_id: Some(self.l2_chain_id),
            genesis_hash: self.genesis_hash.to_vec(),
            registry: self.registry.to_vec(),
            eezl2: self.eezl2_address.to_vec(),
            l1_block_time_ms: Some(self.l1_block_time_ms),
            l2_block_time_ms: Some(self.l2_block_time_ms),
            chain_spec_digest: self.chain_spec_digest.to_vec(),
            block_rules_version: Some(self.block_rules_version),
            name: String::new(),
            secret: secret.to_vec(),
            fee_collector: self
                .fee_collector
                .map_or_else(Vec::new, |fee_collector| fee_collector.to_vec()),
        }
    }

    /// The config a subscription carries. Its version is compared first: a
    /// composer speaking another version need not send this version's fields,
    /// and is refused FAILED_PRECONDITION for its version, not as malformed.
    pub(crate) fn from_request(request: &SubscribeRequest) -> Result<Self, Status> {
        let malformed = |e: WireError| Status::invalid_argument(e.to_string());
        let version = required(request.version, "version").map_err(malformed)?;
        if let Some(mismatch) = Mismatch::of("version", version, COMPOSE_VERSION) {
            return Err(Status::failed_precondition(describe(&[mismatch])));
        }
        let config = || -> Result<Self, WireError> {
            Ok(Self {
                rollup_id: required(request.rollup_id, "rollup_id")?,
                l2_chain_id: required(request.l2_chain_id, "l2_chain_id")?,
                genesis_hash: hash(&request.genesis_hash, "genesis_hash")?,
                registry: address(&request.registry, "registry")?,
                eezl2_address: address(&request.eezl2, "eezl2")?,
                l1_block_time_ms: required(request.l1_block_time_ms, "l1_block_time_ms")?,
                l2_block_time_ms: required(request.l2_block_time_ms, "l2_block_time_ms")?,
                chain_spec_digest: hash(&request.chain_spec_digest, "chain_spec_digest")?,
                block_rules_version: required(request.block_rules_version, "block_rules_version")?,
                fee_collector: (!request.fee_collector.is_empty())
                    .then(|| address(&request.fee_collector, "fee_collector"))
                    .transpose()?,
            })
        };
        config().map_err(malformed)
    }

    /// Every field where `composer` differs from this, the sequencer's config.
    pub(crate) fn mismatches(&self, composer: &Self) -> Vec<Mismatch> {
        let Self {
            rollup_id,
            l2_chain_id,
            genesis_hash,
            registry,
            eezl2_address,
            l1_block_time_ms,
            l2_block_time_ms,
            chain_spec_digest,
            block_rules_version,
            fee_collector,
        } = *self;
        let or_none = |address: Option<Address>| {
            address.map_or_else(|| "none".to_owned(), |address| address.to_string())
        };
        [
            Mismatch::of("rollup_id", composer.rollup_id, rollup_id),
            Mismatch::of("l2_chain_id", composer.l2_chain_id, l2_chain_id),
            Mismatch::of("genesis_hash", composer.genesis_hash, genesis_hash),
            Mismatch::of("registry", composer.registry, registry),
            Mismatch::of("eezl2", composer.eezl2_address, eezl2_address),
            Mismatch::of(
                "l1_block_time_ms",
                composer.l1_block_time_ms,
                l1_block_time_ms,
            ),
            Mismatch::of(
                "l2_block_time_ms",
                composer.l2_block_time_ms,
                l2_block_time_ms,
            ),
            Mismatch::of(
                "chain_spec_digest",
                composer.chain_spec_digest,
                chain_spec_digest,
            ),
            Mismatch::of(
                "block_rules_version",
                composer.block_rules_version,
                block_rules_version,
            ),
            Mismatch::of(
                "fee_collector",
                or_none(composer.fee_collector),
                or_none(fee_collector),
            ),
        ]
        .into_iter()
        .flatten()
        .collect()
    }
}

/// `mismatches` as one line, for a refusal's status message and the logs.
pub(crate) fn describe(mismatches: &[Mismatch]) -> String {
    let list: Vec<String> = mismatches.iter().map(ToString::to_string).collect();
    format!("config mismatch: {}", list.join("; "))
}

#[cfg(test)]
mod tests {
    use reth_chainspec::{ChainSpecBuilder, EthereumHardfork, Head};

    use super::*;

    const PRAGUE_AT: u64 = 1_900_000_000;
    const OSAKA_AT: u64 = 2_000_000_000;

    /// Every fork through Cancun at genesis, Prague and Osaka later.
    fn with_osaka_at(osaka_at: u64) -> ChainSpec {
        ChainSpecBuilder::mainnet()
            .cancun_activated()
            .with_fork(
                EthereumHardfork::Prague,
                ForkCondition::Timestamp(PRAGUE_AT),
            )
            .with_fork(EthereumHardfork::Osaka, ForkCondition::Timestamp(osaka_at))
            .build()
    }

    /// Two schedules that differ only in their second future fork share the
    /// genesis hash and, at genesis, the fork id; the digest tells them apart.
    #[test]
    fn the_digest_covers_every_scheduled_fork() {
        let ours = with_osaka_at(OSAKA_AT);
        let theirs = with_osaka_at(OSAKA_AT + 1);
        assert_eq!(
            chain_spec_digest(&ours),
            chain_spec_digest(&with_osaka_at(OSAKA_AT))
        );
        assert_eq!(ours.genesis_hash(), theirs.genesis_hash());
        assert_eq!(
            ours.fork_id(&Head::default()),
            theirs.fork_id(&Head::default())
        );
        assert_ne!(chain_spec_digest(&ours), chain_spec_digest(&theirs));
    }

    /// A composer whose config differs in one field alone mismatches on that
    /// field alone, by its name, once its subscription is read; one that
    /// differs in none, on none. A composer without a fee collector mismatches
    /// a sequencer whose fee collector is the zero address: absent on the wire
    /// is not the zero address, and the refusal says "none".
    #[test]
    fn each_field_mismatches_by_its_own_name() {
        let ours = ComposeConfig {
            rollup_id: 1,
            l2_chain_id: 2,
            genesis_hash: B256::repeat_byte(3),
            registry: Address::repeat_byte(4),
            eezl2_address: Address::repeat_byte(5),
            l1_block_time_ms: 6,
            l2_block_time_ms: 7,
            chain_spec_digest: B256::repeat_byte(8),
            block_rules_version: 9,
            fee_collector: Some(Address::ZERO),
        };
        let read = |theirs: &ComposeConfig| {
            let request = theirs.subscribe_request(B256::repeat_byte(1).into());
            ComposeConfig::from_request(&request).unwrap()
        };
        let fields = |theirs: &ComposeConfig| -> Vec<&str> {
            let mismatches = ours.mismatches(&read(theirs));
            mismatches.iter().map(|mismatch| mismatch.field).collect()
        };
        assert!(fields(&ours).is_empty());
        let rows: [(&str, fn(&mut ComposeConfig)); 11] = [
            ("rollup_id", |c| c.rollup_id += 10),
            ("l2_chain_id", |c| c.l2_chain_id += 10),
            ("genesis_hash", |c| c.genesis_hash = B256::ZERO),
            ("registry", |c| c.registry = Address::ZERO),
            ("eezl2", |c| c.eezl2_address = Address::ZERO),
            ("l1_block_time_ms", |c| c.l1_block_time_ms += 10),
            ("l2_block_time_ms", |c| c.l2_block_time_ms += 10),
            ("chain_spec_digest", |c| c.chain_spec_digest = B256::ZERO),
            ("block_rules_version", |c| c.block_rules_version += 10),
            ("fee_collector", |c| {
                c.fee_collector = Some(Address::repeat_byte(10))
            }),
            ("fee_collector", |c| c.fee_collector = None),
        ];
        for (field, change) in rows {
            let mut theirs = ours;
            change(&mut theirs);
            assert_eq!(fields(&theirs), [field]);
        }
        let without = ComposeConfig {
            fee_collector: None,
            ..ours
        };
        assert_eq!(
            describe(&ours.mismatches(&read(&without))),
            format!(
                "config mismatch: fee_collector: composer has none, sequencer has {}",
                Address::ZERO
            )
        );
    }

    /// A subscription in another version is refused for its version, though
    /// it leaves out a field this version requires.
    #[test]
    fn another_version_is_refused_before_its_fields_are_read() {
        let request = SubscribeRequest {
            version: Some(COMPOSE_VERSION + 1),
            ..Default::default()
        };
        let status = ComposeConfig::from_request(&request).unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
        let versions = format!(
            "composer has {}, sequencer has {COMPOSE_VERSION}",
            COMPOSE_VERSION + 1
        );
        assert!(status.message().contains(&versions), "{status:?}");
    }
}
