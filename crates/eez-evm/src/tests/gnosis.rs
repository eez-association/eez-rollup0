//! The Gnosis fork's beacon chain wind-down through the block executor.

use super::*;
use alloy_consensus::BlockBody;
use alloy_eips::eip4788::{
    BEACON_ROOTS_ADDRESS, BEACON_ROOTS_CODE, SYSTEM_ADDRESS as SYSTEM_CALLER,
};
use alloy_primitives::keccak256;
use eez_gnosis_fork::{
    CONFIG_KEY, GnosisForkConfig, Payout,
    testing::{TestValidator, encode_state},
};
use reth_evm::{BlockExecutionError, BlockExecutionOutput, BlockExecutor, BlockExecutorFactory};

const FORK_TIMESTAMP: u64 = 1_800_000_155;
const DEPOSIT: Address = address!("0x0b98057ea310f4d31f2a452b414647007d1645d9");
const CLAIM: Address = address!("0x00000000000000000000000000000000000c1a13");
const ALICE: Address = address!("0x00000000000000000000000000000000000a11ce");
const BOB: Address = address!("0x0000000000000000000000000000000000000b0b");

/// The ring buffer length of the EIP-4788 contract.
const HISTORY_BUFFER_LENGTH: u64 = 8191;

/// Records its caller in slot 0 and the hash of its call data in slot 1, and
/// counts its calls in slot 2.
const RECORDER: [u8; 23] = [
    0x33, 0x5f, 0x55, // sstore(0, caller)
    0x36, 0x5f, 0x5f, 0x37, // calldatacopy(0, 0, calldatasize)
    0x36, 0x5f, 0x20, 0x60, 0x01, 0x55, // sstore(1, keccak256(0, calldatasize))
    0x60, 0x01, 0x60, 0x02, 0x54, 0x01, 0x60, 0x02, 0x55, // sstore(2, sload(2) + 1)
    0x00,
];

/// Reverts every call.
const REVERTER: [u8; 3] = [0x5f, 0x5f, 0xfd];

fn fork_config() -> GnosisForkConfig {
    GnosisForkConfig {
        fork_timestamp: FORK_TIMESTAMP,
        exits_per_block: 2,
        bls_claim_contract: CLAIM,
        deposit_contract: DEPOSIT,
        randao_domain: B256::repeat_byte(0xd0),
    }
}

/// A frozen beacon state of three validators: Alice's, one with BLS
/// withdrawal credentials, and Bob's compounding one.
fn frozen_state() -> Vec<u8> {
    let to_address = |prefix: u8, address: Address| {
        let mut credentials = [0u8; 32];
        credentials[0] = prefix;
        credentials[12..].copy_from_slice(address.as_slice());
        credentials
    };
    let mut bls_key = [0xb1; 32];
    bls_key[0] = 0;
    encode_state(
        16 * 1000 + 3,
        &[
            TestValidator::new(1, to_address(1, ALICE), 32_000_000_000),
            TestValidator::new(2, bls_key, 1_000_000_000),
            TestValidator::new(3, to_address(2, BOB), 5),
        ],
    )
}

/// The wind-down of [`frozen_state`], two exits per block, on a chain whose
/// genesis block is the fork block.
fn transition() -> Arc<Transition> {
    let fork = GnosisFork::new(fork_config(), 0, FORK_TIMESTAMP - 5).unwrap();
    Arc::new(Transition::new(fork, &frozen_state()).unwrap())
}

fn osaka() -> reth_chainspec::ChainSpec {
    ChainSpecBuilder::mainnet().osaka_activated().build()
}

fn config_with(transition: Option<Arc<Transition>>) -> EezEvmConfig {
    EezEvmConfig::with_gnosis_transition(Arc::new(osaka()), transition).unwrap()
}

/// A state with the EIP-4788 contract and `deposit` and `claim` as the
/// deposit and claim contracts' code.
fn state(deposit: &[u8], claim: &[u8]) -> InMemoryDB {
    let mut db = InMemoryDB::default();
    for (address, code) in [
        (BEACON_ROOTS_ADDRESS, BEACON_ROOTS_CODE.clone()),
        (DEPOSIT, Bytes::copy_from_slice(deposit)),
        (CLAIM, Bytes::copy_from_slice(claim)),
    ] {
        db.insert_account_info(&address, contract(code).with_nonce(1));
    }
    db
}

/// The timestamp of EEZ-era block `number`, the first being block 1.
fn timestamp(number: u64) -> u64 {
    FORK_TIMESTAMP + 2 * (number - 1)
}

/// Executes the empty block `number` on `db`.
fn execute(
    config: &EezEvmConfig,
    db: &InMemoryDB,
    number: u64,
) -> Result<BlockExecutionOutput<Receipt>, BlockExecutionError> {
    let block = SealedBlock::seal_slow(Block::new(
        Header {
            number,
            timestamp: timestamp(number),
            ..block(0, 1).into_block().header
        },
        BlockBody::default(),
    ));
    let mut state = db.clone();
    let evm = config.evm_with_env(&mut state, config.evm_env(block.header()).unwrap());
    let mut executor = config
        .block_executor_factory()
        .create_executor(evm, config.context_for_block(&block).unwrap());
    executor.apply_pre_execution_changes()?;
    executor.finish()
}

/// The value the block left in `slot` of `address`, if it wrote there.
fn written(output: &BlockExecutionOutput<Receipt>, address: Address, slot: u64) -> Option<U256> {
    let account = output.state.state.get(&address)?;
    Some(account.storage.get(&U256::from(slot))?.present_value)
}

/// What a [`RECORDER`] holds after it was called once with `call_data` by the
/// system caller.
fn recorded(call_data: &Bytes) -> [Option<U256>; 3] {
    [
        Some(U256::from_be_bytes(SYSTEM_CALLER.into_word().0)),
        Some(U256::from_be_bytes(keccak256(call_data).0)),
        Some(U256::from(1)),
    ]
}

fn recorder_slots(output: &BlockExecutionOutput<Receipt>, address: Address) -> [Option<U256>; 3] {
    [0, 1, 2].map(|slot| written(output, address, slot))
}

/// The beacon root the EIP-4788 contract holds for block `number`.
fn beacon_root(output: &BlockExecutionOutput<Receipt>, number: u64) -> Option<B256> {
    let index = timestamp(number) % HISTORY_BUFFER_LENGTH;
    assert_eq!(
        written(output, BEACON_ROOTS_ADDRESS, index),
        Some(U256::from(timestamp(number))),
        "the EIP-4788 contract was not called for block {number}"
    );
    written(output, BEACON_ROOTS_ADDRESS, HISTORY_BUFFER_LENGTH + index).map(B256::from)
}

#[test]
fn each_eez_block_pays_its_exits_and_starts_with_the_beacon_state_root_so_far() {
    let transition = transition();
    let wind_down = transition.wind_down();
    let config = config_with(Some(Arc::clone(&transition)));
    let db = state(&RECORDER, &RECORDER);

    // Block 1 exits Alice's validator and the one with BLS credentials: the
    // deposit contract credits both, the claim contract records the second.
    let first = execute(&config, &db, 1).unwrap();
    let payout = Payout::of(wind_down.exits(0), CLAIM).unwrap();
    assert_eq!(wind_down.exits(0).len(), 2);
    assert_eq!(
        recorder_slots(&first, DEPOSIT),
        recorded(&payout.deposit_contract)
    );
    assert_eq!(
        recorder_slots(&first, CLAIM),
        recorded(payout.claim_contract.as_ref().expect("a BLS exit"))
    );
    // It starts with the frozen state's root.
    assert_eq!(beacon_root(&first, 1), Some(wind_down.state_root_after(0)));

    // Block 2 exits Bob's: no BLS exit, so the claim contract is not called.
    let second = execute(&config, &db, 2).unwrap();
    let payout = Payout::of(wind_down.exits(1), CLAIM).unwrap();
    assert_eq!(payout.claim_contract, None);
    assert_eq!(
        recorder_slots(&second, DEPOSIT),
        recorded(&payout.deposit_contract)
    );
    assert!(!second.state.state.contains_key(&CLAIM));
    assert_eq!(beacon_root(&second, 2), Some(wind_down.state_root_after(1)));

    // The registry is exhausted: later blocks pay nothing and keep the final
    // root.
    for number in [3, 9] {
        let after = execute(&config, &db, number).unwrap();
        assert!(!after.state.state.contains_key(&DEPOSIT), "block {number}");
        assert!(!after.state.state.contains_key(&CLAIM), "block {number}");
        assert_eq!(
            beacon_root(&after, number),
            Some(wind_down.state_root_after(2)),
            "block {number}"
        );
    }
    assert_ne!(wind_down.state_root_after(0), wind_down.state_root_after(1));
    assert_ne!(wind_down.state_root_after(1), wind_down.state_root_after(2));
}

#[test]
fn a_block_whose_exits_cannot_be_paid_is_invalid() {
    let config = config_with(Some(transition()));

    let error = execute(&config, &state(&REVERTER, &RECORDER), 1).unwrap_err();
    assert!(error.to_string().contains(&DEPOSIT.to_string()), "{error}");

    let failing_claim = state(&RECORDER, &REVERTER);
    let error = execute(&config, &failing_claim, 1).unwrap_err();
    assert!(error.to_string().contains(&CLAIM.to_string()), "{error}");
    // Block 2 has no BLS exit and does not call the claim contract.
    execute(&config, &failing_claim, 2).unwrap();
}

#[test]
fn a_chain_without_the_fork_winds_nothing_down() {
    let output = execute(&config_with(None), &state(&RECORDER, &RECORDER), 1).unwrap();
    for address in [DEPOSIT, CLAIM, BEACON_ROOTS_ADDRESS] {
        assert!(!output.state.state.contains_key(&address), "{address}");
    }
}

/// A file in the system's temporary directory, removed when dropped.
struct TempFile(std::path::PathBuf);

impl TempFile {
    fn new(name: &str, content: &[u8]) -> Self {
        let path = std::env::temp_dir().join(format!("eez-evm-{}-{name}", std::process::id()));
        std::fs::write(&path, content).unwrap();
        Self(path)
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn a_genesis_that_configures_the_fork_needs_its_frozen_beacon_state() {
    let mut forked = osaka().genesis;
    forked.config.extra_fields.insert(
        CONFIG_KEY.into(),
        serde_json::to_value(fork_config()).unwrap(),
    );

    // Without the fork no state is read, whatever the path.
    let missing = std::path::Path::new("/nonexistent/beacon-state.ssz");
    assert!(
        gnosis_transition_from(&osaka().genesis, None)
            .unwrap()
            .is_none()
    );
    assert!(
        gnosis_transition_from(&osaka().genesis, Some(missing))
            .unwrap()
            .is_none()
    );

    let error = gnosis_transition_from(&forked, None).unwrap_err();
    assert!(
        error.to_string().contains(GNOSIS_BEACON_STATE_ENV),
        "{error}"
    );
    assert!(gnosis_transition_from(&forked, Some(missing)).is_err());

    let garbage = TempFile::new("garbage.ssz", &[0xff; 64]);
    assert!(gnosis_transition_from(&forked, Some(&garbage.0)).is_err());

    let state = TempFile::new("state.ssz", &frozen_state());
    let transition = gnosis_transition_from(&forked, Some(&state.0))
        .unwrap()
        .unwrap();
    assert_eq!(transition.fork().first_block(), 1);
    assert_eq!(transition.wind_down().all_exits().len(), 3);
    let config = config_with(Some(transition));
    assert_eq!(
        config.gnosis_fork().map(GnosisFork::config),
        Some(&fork_config())
    );
    assert_eq!(config_with(None).gnosis_fork(), None);
}
