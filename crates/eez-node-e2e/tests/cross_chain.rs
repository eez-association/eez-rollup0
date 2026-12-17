//! Cross-chain integration and nonce-gap regression tests.

#[path = "cross_chain/restarts.rs"]
mod restarts;

use std::time::Duration;

use alloy_primitives::{Address, Bytes, TxHash, U256, keccak256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_rpc_types_eth::BlockNumberOrTag;
use alloy_sol_types::{SolCall, SolError, SolEvent, SolValue};

use eez_protocol::EEZL2_ADDRESS;
use eez_protocol::abi::computeCrossChainProxyAddressCall;
use eez_testkit::signals;
use eez_testkit::{
    ANVIL_ATTESTER_KEY, BuilderStubMode, DEV_CHAIN_ID, IEEZL2Direct, IEmptyCall, INBOUND_USER,
    INestedSetterInner, INestedSetterOuter, IReturnData, IReturnDataWrapper, IRevertBubbleWrapper,
    IRevertingTarget, ISetterWrapper, IValue, IValueNoRet, L1_ROLLUP_ID, NodeBinary, NodeConfig,
    NodeHandle, OUTBOUND_USER, ProverMutation, SETTLE_TIMEOUT, Scenario, ScenarioCall, StateRead,
    TARGET_DEPLOYER, Topology, account_code, assert_latest_batch_signature, batches_posted,
    block_number_and_hash_at, call_read, call_revert_data, completed_proxy_calls, count_events,
    create_l2_cross_chain_proxy, cross_chain_source_proxy, deploy_nested_setter_inner,
    deploy_nested_setter_outer, events_since, l2_balance, l2_value, last_proxy_result,
    onchain_nonce, overlay_follower, override_env, read_state_word, receipt_ok, require_topology,
    rollup_commitment, run_scenarios, safe_block_hash, setter_call, setup_cross_chain,
    setup_cross_chain_codeless, setup_cross_chain_empty_call, setup_cross_chain_nested_setter,
    setup_cross_chain_outbound_return_data, setup_cross_chain_proxied,
    setup_cross_chain_return_data, setup_cross_chain_reverting,
    setup_cross_chain_with_builder_stub, sign_and_send, signer_address, value_no_ret, value_read,
    wait_for, wait_for_safe_chain_contains,
};

const WAVE_SETTERS: &[u64] = &[7, 11, 17];
const WAVE_DEPOSITS: &[u128] = &[
    1_000_000_000_000_000,
    2_000_000_000_000_000,
    3_000_000_000_000_000,
];

// Source-chain receipts only: a mined user tx is not proof of cross-chain
// settlement. Callers that need delivery must wait on destination state / L1
// vs the L2 safe block hash after this helper returns.
async fn assert_all_transactions_succeeded(
    w: &eez_testkit::CrossChainWorld,
    rpc_url: &str,
    hashes: &[TxHash],
    label: &str,
) {
    assert!(!hashes.is_empty(), "no {label} transactions were submitted");
    for &hash in hashes {
        let hash_string = hash.to_string();
        let landed = wait_for(SETTLE_TIMEOUT, || async {
            if let Some(failure) = w.node.progress_failure()? {
                anyhow::bail!("{failure}");
            }
            if let Some(status) = receipt_ok(rpc_url, hash).await? {
                return Ok(Some(status));
            }
            let evictions = w.node.log_lines_matching(&["evict"], usize::MAX);
            if let Some(line) = evictions.lines().find(|line| line.contains(&hash_string)) {
                anyhow::bail!("transaction was permanently evicted before landing: {line}");
            }
            Ok(None)
        })
        .await;
        let status = match landed {
            Ok(status) => status,
            Err(err) => {
                panic!(
                    "{label} transaction {hash} did not land: {err:#}{}",
                    w.settlement_diagnostics()
                );
            }
        };
        assert!(status, "{label} transaction {hash} reverted");
    }
}

// Reject-policy scenarios must be mined failures, not ingress rejections.
async fn assert_transaction_reverted(rpc_url: &str, hash: TxHash, label: &str) {
    let status = wait_for(SETTLE_TIMEOUT, || {
        let rpc_url = rpc_url.to_owned();
        async move { receipt_ok(&rpc_url, hash).await }
    })
    .await
    .unwrap_or_else(|err| panic!("{label} transaction {hash} did not land: {err:#}"));
    assert!(!status, "{label} transaction {hash} unexpectedly succeeded");
}

fn calls_read(target: Address) -> StateRead {
    call_read(target, "calls()", IEmptyCall::callsCall {}.abi_encode())
}

fn received_read(target: Address) -> StateRead {
    call_read(
        target,
        "received()",
        IEmptyCall::receivedCall {}.abi_encode(),
    )
}

fn last_value_read(target: Address) -> StateRead {
    call_read(
        target,
        "lastValue()",
        IEmptyCall::lastValueCall {}.abi_encode(),
    )
}

fn return_length_read(wrapper: Address) -> StateRead {
    call_read(
        wrapper,
        "lastReturnDataLength()",
        IReturnDataWrapper::lastReturnDataLengthCall {}.abi_encode(),
    )
}

fn return_hash_read(wrapper: Address) -> StateRead {
    call_read(
        wrapper,
        "lastReturnDataHash()",
        IReturnDataWrapper::lastReturnDataHashCall {}.abi_encode(),
    )
}

// Derive the source address observed on the destination chain.
async fn attributed_sender(
    destination_rpc: &str,
    manager: Address,
    source: Address,
    source_rollup_id: u64,
) -> Address {
    cross_chain_source_proxy(destination_rpc, manager, source, source_rollup_id)
        .await
        .expect("derive destination-side source proxy")
}

// Assert the number and sender of newly emitted `ValueSet` events.
async fn assert_value_set_attribution(
    rpc: &str,
    target: Address,
    before: usize,
    expected_new: usize,
    expected_sender: Address,
    label: &str,
) {
    let logs = wait_for(SETTLE_TIMEOUT, || {
        let rpc = rpc.to_owned();
        async move {
            let logs = events_since(&rpc, target, IValue::ValueSet::SIGNATURE_HASH, 0).await?;
            Ok((logs.len() >= before + expected_new).then_some(logs))
        }
    })
    .await
    .unwrap_or_else(|err| panic!("{label}: destination events were not retained: {err:#}"));
    assert_eq!(
        logs.len(),
        before + expected_new,
        "{label} must emit exactly {expected_new} new ValueSet event(s)",
    );
    for log in &logs[before..] {
        let event = IValue::ValueSet::decode_log(&log.inner).expect("decode ValueSet");
        assert_eq!(
            event.by, expected_sender,
            "{label} must attribute the destination write to the originating source proxy",
        );
    }
}

/// Exercise one signed and derived transaction in each direction, including
/// verification of the posted proof's recomputed public-input hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn minimal_bidirectional_cross_chain_smoke() {
    let attester = signer_address(ANVIL_ATTESTER_KEY).unwrap();
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let batches_before = batches_posted(&l1_rpc, w.cfg.eez_address, w.dep.deploy_block)
        .await
        .unwrap();

    let inbound = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap(),
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall {
            v: U256::from(41u64),
        }
        .abi_encode(),
        600_000,
    )
    .await
    .expect("inbound smoke transaction must be admitted");
    let outbound = sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap(),
        Some(w.outbound_proxy),
        U256::ZERO,
        IValue::setValueCall {
            v: U256::from(43u64),
        }
        .abi_encode(),
        900_000,
    )
    .await
    .expect("outbound smoke transaction must be admitted");

    let inbound_hashes = [inbound];
    let outbound_hashes = [outbound];
    tokio::join!(
        assert_all_transactions_succeeded(&w, &l1_rpc, &inbound_hashes, "inbound smoke"),
        assert_all_transactions_succeeded(&w, &l2_rpc, &outbound_hashes, "outbound smoke"),
    );

    let (eez, rollup_id) = (w.cfg.eez_address, w.cfg.rollup_id);
    let converged = wait_for(SETTLE_TIMEOUT, || {
        let (l1_rpc, l2_rpc) = (l1_rpc.clone(), l2_rpc.clone());
        async move {
            let inbound_applied = l2_value(&l2_rpc, w.value_l2).await? == U256::from(41u64);
            let outbound_applied = l2_value(&l1_rpc, w.outbound_value).await? == U256::from(43u64);
            let l1_commitment = rollup_commitment(&l1_rpc, eez, rollup_id).await?;
            let l2_hash = safe_block_hash(&l2_rpc).await?;
            Ok(
                (inbound_applied && outbound_applied && l2_hash == Some(l1_commitment))
                    .then_some(()),
            )
        }
    })
    .await;
    if let Err(err) = converged {
        panic!(
            "minimal smoke did not settle both directions: {err:#}{}",
            w.settlement_diagnostics(),
        );
    }

    assert!(
        batches_posted(&l1_rpc, w.cfg.eez_address, w.dep.deploy_block)
            .await
            .unwrap()
            > batches_before,
        "minimal smoke must post a batch for the submitted transactions",
    );
    assert_latest_batch_signature(&l1_rpc, &w.dep, attester)
        .await
        .expect("posted proof must recover over the recomputed public-input hash");
    assert_eq!(
        w.node
            .count_signals(&[
                signals::COMPOSER_POISON_EVICTION_COMPLETED,
                signals::TX_POISON_EVICTED,
                signals::TX_NONCE_CHAIN_EVICTED,
            ])
            .unwrap(),
        0,
        "valid smoke transactions must not be evicted",
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();
}

async fn assert_real_signer_rejects(mutation: ProverMutation, tampered_input: &str) {
    let attester = signer_address(ANVIL_ATTESTER_KEY).unwrap();
    let w = setup_cross_chain_proxied(mutation, attester).await.unwrap();
    let l1_rpc = w.l1_rpc();
    let proxy = w.prover_proxy.as_ref().expect("real signer proxy");

    let rejected = wait_for(SETTLE_TIMEOUT, || async {
        Ok((proxy.rejections() >= 1).then_some(()))
    })
    .await;
    if rejected.is_err() {
        w.proof_signer.assert_alive();
        assert_ne!(
            proxy.attempts(),
            0,
            "composer never proved a window, so tampered {tampered_input} was never exercised",
        );
        panic!(
            "signer accepted tampered {tampered_input}: {} attempts, {} attested",
            proxy.attempts(),
            proxy.successes(),
        );
    }
    let batches_after_rejection = batches_posted(&l1_rpc, w.cfg.eez_address, w.dep.deploy_block)
        .await
        .unwrap();
    let root_after_rejection = rollup_commitment(&l1_rpc, w.cfg.eez_address, w.cfg.rollup_id)
        .await
        .unwrap();
    wait_for(SETTLE_TIMEOUT, || async {
        Ok((proxy.rejections() >= 2).then_some(()))
    })
    .await
    .expect("composer did not retry the rejected proof window");
    assert_eq!(
        batches_posted(&l1_rpc, w.cfg.eez_address, w.dep.deploy_block)
            .await
            .unwrap(),
        batches_after_rejection,
        "batch count advanced while the signer repeatedly rejected tampered {tampered_input}",
    );
    assert_eq!(
        rollup_commitment(&l1_rpc, w.cfg.eez_address, w.cfg.rollup_id)
            .await
            .unwrap(),
        root_after_rejection,
        "state root advanced while the signer repeatedly rejected tampered {tampered_input}",
    );
    w.proof_signer.assert_alive();
    w.node.assert_pair_converged().await;
    w.node.assert_no_process_death();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_signer_rejects_tampered_post_batch_calldata() {
    assert_real_signer_rejects(ProverMutation::PostBatch, "PostBatch calldata").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_signer_rejects_tampered_witness() {
    assert_real_signer_rejects(ProverMutation::Witness, "witness").await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signer_outage_blocks_settlement_then_recovers_pending_and_fresh_transactions() {
    let attester = signer_address(ANVIL_ATTESTER_KEY).unwrap();
    let w = setup_cross_chain_proxied(ProverMutation::None, attester)
        .await
        .unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let proxy = w.prover_proxy.as_ref().expect("observability proxy");
    let source_nonce = onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap();
    let destination_before = l2_value(&l2_rpc, w.value_l2).await.unwrap();

    w.proof_signer.pause().expect("pause real proof signer");
    let attempts_before = proxy.attempts();
    let successes_before = proxy.successes();
    let submitted = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        source_nonce,
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall { v: U256::from(81) }.abi_encode(),
        600_000,
    )
    .await
    .expect("transaction must be admitted while the signer is unavailable");

    wait_for(SETTLE_TIMEOUT, || async {
        Ok((proxy.attempts() > attempts_before).then_some(()))
    })
    .await
    .expect("composer never attempted to prove the pending transaction");

    // Observe two L1 blocks after the proof attempt. This distinguishes a real
    // outage from an assertion made before the builder had an inclusion chance.
    let outage_start = block_number_and_hash_at(&l1_rpc, BlockNumberOrTag::Latest)
        .await
        .unwrap()
        .expect("L1 latest block")
        .0;
    wait_for(SETTLE_TIMEOUT, || {
        let l1_rpc = l1_rpc.clone();
        async move {
            let height = block_number_and_hash_at(&l1_rpc, BlockNumberOrTag::Latest)
                .await?
                .map(|head| head.0)
                .unwrap_or_default();
            Ok((height >= outage_start + 2).then_some(()))
        }
    })
    .await
    .expect("L1 did not advance during the signer outage");
    assert_eq!(
        receipt_ok(&l1_rpc, submitted).await.unwrap(),
        None,
        "a transaction whose window was not attested must not appear settled",
    );
    assert_eq!(
        proxy.successes(),
        successes_before,
        "a paused signer must not complete an attestation",
    );
    assert_eq!(
        l2_value(&l2_rpc, w.value_l2).await.unwrap(),
        destination_before,
        "an unattested cross-chain call must not mutate destination state",
    );

    w.proof_signer.resume().expect("resume real proof signer");
    assert_all_transactions_succeeded(&w, &l1_rpc, &[submitted], "outage-pending").await;
    wait_for(SETTLE_TIMEOUT, || {
        let l2_rpc = l2_rpc.clone();
        async move { Ok((l2_value(&l2_rpc, w.value_l2).await? == U256::from(81)).then_some(())) }
    })
    .await
    .expect("pending transaction did not reach its destination after signer recovery");

    // A fresh nonce after recovery catches a prover client left wedged behind
    // the request that was suspended in flight.
    let fresh = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        source_nonce + 1,
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall { v: U256::from(83) }.abi_encode(),
        600_000,
    )
    .await
    .expect("fresh post-recovery transaction must be admitted");
    assert_all_transactions_succeeded(&w, &l1_rpc, &[fresh], "post-outage fresh").await;
    wait_for(SETTLE_TIMEOUT, || {
        let (l1_rpc, l2_rpc) = (l1_rpc.clone(), l2_rpc.clone());
        async move {
            let applied = l2_value(&l2_rpc, w.value_l2).await? == U256::from(83);
            let committed = rollup_commitment(&l1_rpc, w.cfg.eez_address, w.cfg.rollup_id).await?;
            let safe = safe_block_hash(&l2_rpc).await?;
            Ok((applied && safe == Some(committed)).then_some(()))
        }
    })
    .await
    .expect("fresh transaction did not settle to a reconciled safe block");
    w.proof_signer.assert_alive();
    w.node.assert_pair_converged().await;
    w.node.assert_no_process_death();
}

/// Whether the response is intrinsically opaque (`ResourceExhausted`) or becomes
/// opaque because its actionable identity is unsafe, a valid transaction may be
/// sacrificed but must leave the retry loop at the bound.
async fn assert_opaque_prover_rejection_eventually_evicts_the_candidate(mutation: ProverMutation) {
    let attester = signer_address(ANVIL_ATTESTER_KEY).unwrap();
    let w = setup_cross_chain_proxied(mutation, attester).await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let starting_nonce = onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap();
    let starting_value = l2_value(&l2_rpc, w.value_l2).await.unwrap();
    let tx_hash = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        starting_nonce,
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall { v: U256::from(76) }.abi_encode(),
        600_000,
    )
    .await
    .expect("valid transaction must be admitted before the prover rejects its batch");

    let evicted = wait_for(SETTLE_TIMEOUT, || async {
        let logs = w
            .node
            .log_lines_matching(&["potentially valid user_tx evicted"], 20);
        Ok(logs
            .lines()
            .any(|line| line.contains("ERROR") && line.contains(&tx_hash.to_string()))
            .then_some(()))
    })
    .await;
    if let Err(error) = evicted {
        panic!(
            "opaque prover rejection did not reach bounded eviction: {error:#}{}",
            w.settlement_diagnostics(),
        );
    }

    let proxy = w.prover_proxy.as_ref().expect("rejection proxy");
    assert!(
        proxy.rejections() >= 3,
        "eviction must require three distinct rejected proof episodes"
    );
    assert_eq!(
        receipt_ok(&l1_rpc, tx_hash).await.unwrap(),
        None,
        "a sacrificed valid transaction must not appear to have landed"
    );
    assert_eq!(
        onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap(),
        starting_nonce,
        "the rejected transaction must not burn its source nonce"
    );
    assert_eq!(
        l2_value(&l2_rpc, w.value_l2).await.unwrap(),
        starting_value,
        "the rejected cross-chain call must not change its target value"
    );
    assert!(
        proxy.successes() > 0,
        "anchor-only fallback proofs must remain healthy so recovery can make progress"
    );
    if matches!(mutation, ProverMutation::MismatchedActionable) {
        let logs = w.node.log_lines_matching(
            &["actionable failure details that do not match the current request"],
            20,
        );
        assert!(
            logs.lines().any(|line| line.contains("ERROR")),
            "mismatched actionable details must produce a severe diagnostic log"
        );
    }
    w.node.assert_pair_converged().await;
    w.node.assert_no_process_death();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opaque_prover_rejection_eventually_evicts_the_candidate() {
    assert_opaque_prover_rejection_eventually_evicts_the_candidate(
        ProverMutation::ResourceExhausted,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mismatched_actionable_rejection_eventually_evicts_the_candidate() {
    assert_opaque_prover_rejection_eventually_evicts_the_candidate(
        ProverMutation::MismatchedActionable,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_signer_attester_mismatch_never_submits_a_batch() {
    let wrong_attester = Address::repeat_byte(0x44);
    let w = setup_cross_chain_proxied(ProverMutation::None, wrong_attester)
        .await
        .unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let proxy = w.prover_proxy.as_ref().expect("real signer proxy");
    let destination_before = l2_value(&l2_rpc, w.value_l2).await.unwrap();
    let submitted = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap(),
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall { v: U256::from(77) }.abi_encode(),
        600_000,
    )
    .await
    .expect("mismatch test transaction must be admitted");

    let attested = wait_for(SETTLE_TIMEOUT, || async {
        Ok((proxy.successes() >= 1).then_some(()))
    })
    .await;
    if let Err(err) = attested {
        w.proof_signer.assert_alive();
        panic!("signer never returned a mismatched attestation: {err:#}");
    }
    assert_eq!(
        proxy.rejections(),
        0,
        "the signer must have attested; only the composer may refuse here",
    );
    assert_eq!(
        receipt_ok(&l1_rpc, submitted).await.unwrap(),
        None,
        "a mismatched attester must not settle the user transaction",
    );
    assert_eq!(
        batches_posted(&l1_rpc, w.cfg.eez_address, w.dep.deploy_block)
            .await
            .unwrap(),
        0,
        "an attestation from an unexpected signer must never reach L1",
    );
    assert_eq!(
        rollup_commitment(&w.l1_rpc(), w.cfg.eez_address, w.cfg.rollup_id)
            .await
            .unwrap(),
        w.cfg.initial_state,
        "signer mismatch must leave the registered state root unchanged",
    );
    assert_eq!(
        l2_value(&l2_rpc, w.value_l2).await.unwrap(),
        destination_before,
        "signer mismatch must not mutate destination state",
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_process_death();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_directions_zero_value_direct_proxy_success_single_call() {
    let w = setup_cross_chain().await.unwrap();
    run_scenarios(
        &w,
        [Scenario::new("Bidirectional zero-value direct proxy")
            .inbound(setter_call(w.setter_proxy, 41u64))
            .outbound(setter_call(w.outbound_proxy, 43u64))
            .expect_l2_state(value_read(w.value_l2), 41u64)
            .expect_l1_state(value_read(w.outbound_value), 43u64)
            .expect_settled_fully()],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_empty_calldata_and_zero_value_is_not_skipped() {
    // Verify that an all-zero call is materialized without being rewritten.
    let w = setup_cross_chain_empty_call().await.unwrap();
    Scenario::new("empty-calldata zero-value inbound")
        .inbound(ScenarioCall::new(w.empty_call_proxy, Vec::new()).with_gas_limit(600_000))
        .expect_l2_state(calls_read(w.empty_call_l2), 1u64)
        .expect_l2_state(received_read(w.empty_call_l2), 0u64)
        .expect_l2_state(last_value_read(w.empty_call_l2), 0u64)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_deposit_to_payable_contract_runs_fallback() {
    // `EmptyCall` has no `receive`, so empty calldata exercises its fallback.
    let w = setup_cross_chain_empty_call().await.unwrap();
    let value = U256::from(123_456u64);
    Scenario::new("payable inbound deposit")
        .inbound(
            ScenarioCall::new(w.empty_call_proxy, Vec::new())
                .with_value(value)
                .with_gas_limit(600_000),
        )
        .expect_l2_state(calls_read(w.empty_call_l2), 1u64)
        .expect_l2_state(received_read(w.empty_call_l2), value)
        .expect_l2_state(last_value_read(w.empty_call_l2), 0u64)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_value_and_calldata_apply_atomically() {
    // Bind the transferred value and decoded argument to one destination call.
    let w = setup_cross_chain_empty_call().await.unwrap();
    let value = U256::from(456_789u64);
    let next = U256::from(91u64);
    Scenario::new("value-and-calldata inbound")
        .inbound(
            ScenarioCall::new(
                w.empty_call_proxy,
                IEmptyCall::setValueCall { next }.abi_encode(),
            )
            .with_value(value)
            .with_gas_limit(600_000),
        )
        .expect_l2_state(calls_read(w.empty_call_l2), 1u64)
        .expect_l2_state(received_read(w.empty_call_l2), value)
        .expect_l2_state(last_value_read(w.empty_call_l2), next)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_ccm_l2_outbound_call_is_rejected() {
    // Direct CCM-L2 access is mined, then rejected during execution.
    let w = setup_cross_chain().await.unwrap();
    let l2_rpc = w.l2_rpc();
    let caller: Address = signer_address(OUTBOUND_USER).unwrap();
    let tx = sign_and_send(
        &l2_rpc,
        OUTBOUND_USER,
        w.l2_chain_id,
        onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap(),
        Some(EEZL2_ADDRESS),
        U256::ZERO,
        IEEZL2Direct::executeCrossChainCallCall {
            sourceAddress: caller,
            callData: Bytes::new(),
        }
        .abi_encode(),
        600_000,
    )
    .await
    .expect("direct CCM-L2 transaction must be accepted for execution");

    // Admission is expected; only execution must fail for an unauthorized caller.
    assert_transaction_reverted(&l2_rpc, tx, "direct CCM-L2 outbound").await;

    // Pin the failure to `EEZL2`'s authorization check.
    let revert_data = call_revert_data(
        &l2_rpc,
        caller,
        EEZL2_ADDRESS,
        IEEZL2Direct::executeCrossChainCallCall {
            sourceAddress: caller,
            callData: Bytes::new(),
        }
        .abi_encode(),
    )
    .await
    .expect("direct CCM-L2 call must revert with data");
    assert_eq!(
        revert_data.as_ref(),
        IEEZL2Direct::UnauthorizedProxy::SELECTOR.as_slice(),
        "direct CCM-L2 access must be rejected as an unauthorized proxy",
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_process_death();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_directions_return_value_and_wrapper_success_repeated_waves() {
    // Sustained matrix: direct, no-return, wrapper, and value-transfer calls
    // in both directions.
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l1_xchain = w.l1_xchain();
    let l2_xchain = w.l2_xchain();
    let l2_rpc = w.l2_rpc();

    let recipient_before = l2_balance(&l2_rpc, w.recipient).await.unwrap();
    let withdrawal_before = l2_balance(&l1_rpc, w.withdrawal_recipient).await.unwrap();
    let deposit_sum: u128 = WAVE_DEPOSITS.iter().sum();
    // Deltas, not totals: batches and bundles counted from deployment include
    // the background minimal batches the composer posts on an idle chain, so an
    // absolute threshold can be met without this wave contributing anything.
    let batches_before = batches_posted(&l1_rpc, w.cfg.eez_address, w.dep.deploy_block)
        .await
        .unwrap();
    let bundles_before = w.node.count_signal(signals::BUNDLE_ACCEPTED).unwrap();

    let mut inbound_hashes = Vec::new();
    let mut outbound_hashes = Vec::new();

    for (set_v, dep_v) in WAVE_SETTERS.iter().zip(WAVE_DEPOSITS.iter()) {
        // Each wave settles before the next source nonces are derived. A compose
        // tick can leave the prior wave in flight, so deriving from chain state
        // before its receipts land would reuse those reserved nonces.
        let mut l1_nonce = onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap();
        let mut l2_nonce = onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap();
        let inbound_wave_start = inbound_hashes.len();
        let outbound_wave_start = outbound_hashes.len();

        let set_input = IValue::setValueCall {
            v: U256::from(*set_v),
        }
        .abi_encode();
        let no_ret_input = IValueNoRet::setValueCall {
            v: U256::from(*set_v + 200),
        }
        .abi_encode();
        let wrapper_input = ISetterWrapper::setViaProxyCall {
            v: U256::from(*set_v + 100),
        }
        .abi_encode();
        inbound_hashes.push(
            sign_and_send(
                &l1_xchain,
                INBOUND_USER,
                DEV_CHAIN_ID,
                l1_nonce,
                Some(w.setter_proxy),
                U256::ZERO,
                set_input.clone(),
                600_000,
            )
            .await
            .unwrap(),
        );
        l1_nonce += 1;
        inbound_hashes.push(
            sign_and_send(
                &l1_xchain,
                INBOUND_USER,
                DEV_CHAIN_ID,
                l1_nonce,
                Some(w.deposit_proxy),
                U256::from(*dep_v),
                Vec::new(),
                600_000,
            )
            .await
            .unwrap(),
        );
        l1_nonce += 1;
        for (to, input, value) in [
            (w.inbound_no_ret_proxy, no_ret_input.clone(), U256::ZERO),
            (w.inbound_wrapper, wrapper_input.clone(), U256::ZERO),
        ] {
            inbound_hashes.push(
                sign_and_send(
                    &l1_xchain,
                    INBOUND_USER,
                    DEV_CHAIN_ID,
                    l1_nonce,
                    Some(to),
                    value,
                    input,
                    900_000,
                )
                .await
                .unwrap(),
            );
            l1_nonce += 1;
        }

        for (to, input, value) in [
            (w.outbound_proxy, set_input, U256::ZERO),
            (w.outbound_no_ret_proxy, no_ret_input, U256::ZERO),
            (w.withdrawal_proxy, Vec::new(), U256::from(*dep_v)),
            (w.outbound_wrapper, wrapper_input, U256::ZERO),
        ] {
            outbound_hashes.push(
                sign_and_send(
                    &l2_xchain,
                    OUTBOUND_USER,
                    w.l2_chain_id,
                    l2_nonce,
                    Some(to),
                    value,
                    input,
                    900_000,
                )
                .await
                .unwrap(),
            );
            l2_nonce += 1;
        }

        tokio::join!(
            assert_all_transactions_succeeded(
                &w,
                &l1_rpc,
                &inbound_hashes[inbound_wave_start..],
                "inbound wave",
            ),
            assert_all_transactions_succeeded(
                &w,
                &l2_rpc,
                &outbound_hashes[outbound_wave_start..],
                "outbound wave",
            ),
        );
    }

    let expected_per_direction = WAVE_SETTERS.len() * 4;
    assert_eq!(
        inbound_hashes.len(),
        expected_per_direction,
        "every inbound wave operation must be submitted",
    );
    assert_eq!(
        outbound_hashes.len(),
        expected_per_direction,
        "every outbound wave operation must be submitted",
    );

    // Source receipts prove admission; destination effects arrive after settlement.
    let setter_final = U256::from(*WAVE_SETTERS.last().unwrap() + 100);
    let no_ret_final = U256::from(*WAVE_SETTERS.last().unwrap() + 200);
    let recipient_final = recipient_before + U256::from(deposit_sum);
    let withdrawal_final = withdrawal_before + U256::from(deposit_sum);
    let effects_converged = wait_for(SETTLE_TIMEOUT, || {
        let (l1_rpc, l2_rpc) = (l1_rpc.clone(), l2_rpc.clone());
        async move {
            let converged = l2_value(&l2_rpc, w.value_l2).await? == setter_final
                && l2_value(&l1_rpc, w.outbound_value).await? == setter_final
                && value_no_ret(&l2_rpc, w.inbound_no_ret).await? == no_ret_final
                && value_no_ret(&l1_rpc, w.outbound_no_ret).await? == no_ret_final
                && l2_balance(&l2_rpc, w.recipient).await? == recipient_final
                && l2_balance(&l1_rpc, w.withdrawal_recipient).await? == withdrawal_final;
            Ok(converged.then_some(()))
        }
    })
    .await;
    if let Err(err) = effects_converged {
        panic!(
            "cross-chain wave effects did not converge: {err:#}{}",
            w.settlement_diagnostics(),
        );
    }

    assert_eq!(
        last_proxy_result(&l1_rpc, w.inbound_wrapper).await.unwrap(),
        (true, setter_final),
        "inbound wrapper must receive the exact destination return",
    );
    assert_eq!(
        last_proxy_result(&l2_rpc, w.outbound_wrapper)
            .await
            .unwrap(),
        (true, setter_final),
        "outbound wrapper must receive the exact destination return",
    );

    let (eez, rollup_id) = (w.cfg.eez_address, w.cfg.rollup_id);
    wait_for(SETTLE_TIMEOUT, || {
        let (l1_rpc, l2_rpc) = (l1_rpc.clone(), l2_rpc.clone());
        async move {
            let l1_commitment = rollup_commitment(&l1_rpc, eez, rollup_id).await?;
            let l2_hash = safe_block_hash(&l2_rpc).await?;
            Ok(l2_hash.filter(|r| *r == l1_commitment).map(|_| ()))
        }
    })
    .await
    .expect("L1 commitment never matched the L2 safe block hash");

    let batches = batches_posted(&l1_rpc, w.cfg.eez_address, w.dep.deploy_block)
        .await
        .unwrap();
    assert!(
        batches >= batches_before + WAVE_SETTERS.len(),
        "expected ≥{} new BatchPosted events, got {}",
        WAVE_SETTERS.len(),
        batches - batches_before,
    );
    assert_eq!(
        w.node
            .count_signals(&[
                signals::DERIVER_STATE_DIVERGED_PRE,
                signals::DERIVER_STATE_DIVERGED_POST,
            ])
            .unwrap(),
        0,
        "zero state-root divergence events",
    );
    assert_eq!(
        w.node
            .count_signals(&[
                signals::COMPOSER_POISON_EVICTION_COMPLETED,
                signals::TX_POISON_EVICTED,
                signals::TX_NONCE_CHAIN_EVICTED,
            ])
            .unwrap(),
        0,
        "all non-poison wave transactions must settle without eviction",
    );
    assert!(
        w.node
            .log_count_matching(&[
                "temporarily underfunded outbound tx stays held for a later slot"
            ])
            .unwrap()
            >= WAVE_SETTERS.len(),
        "every deposit-funded withdrawal wave must exercise the bounded funding retry",
    );
    assert_eq!(
        w.node
            .log_count_matching(&["underfunded outbound tx exhausted MAX_BUNDLE_ATTEMPTS"])
            .unwrap(),
        0,
        "deposit-funded withdrawals must settle before exhausting their retry limit",
    );

    assert!(
        w.node.count_signal(signals::BUNDLE_ACCEPTED).unwrap() > bundles_before,
        "embedded dev L1 eth_sendBundle was exercised by this wave",
    );
    assert_eq!(
        w.node
            .count_signal(signals::BUNDLE_MEMPOOL_FALLBACK)
            .unwrap(),
        0,
        "composer must not fall back to eth_sendRawTransaction",
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();
}

/// Both pool-bypassing fronts must apply the EVM rules of their source chain
/// before a transaction can enter the held pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_chain_fronts_reject_declared_gas_above_the_active_cap() {
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let over_cap = alloy_eips::eip7825::MAX_TX_GAS_LIMIT_OSAKA + 1;

    let cases = [
        (
            "inbound",
            w.l1_xchain(),
            l1_rpc.clone(),
            INBOUND_USER,
            DEV_CHAIN_ID,
            w.setter_proxy,
        ),
        (
            "outbound",
            w.l2_xchain(),
            l2_rpc.clone(),
            OUTBOUND_USER,
            w.l2_chain_id,
            w.outbound_proxy,
        ),
    ];

    for (label, front, source_rpc, key, chain_id, target) in cases {
        let nonce = onchain_nonce(&source_rpc, key).await.unwrap();
        let error = sign_and_send(
            &front,
            key,
            chain_id,
            nonce,
            Some(target),
            U256::ZERO,
            IValue::setValueCall { v: U256::from(1) }.abi_encode(),
            over_cap,
        )
        .await
        .expect_err("one-over-cap cross-chain transaction must be rejected at ingress");
        let message = error.to_string();
        assert!(
            message.contains(&over_cap.to_string())
                && message.contains(&alloy_eips::eip7825::MAX_TX_GAS_LIMIT_OSAKA.to_string()),
            "{label} rejection must name the declared gas and active cap: {message}",
        );
        assert_eq!(
            onchain_nonce(&source_rpc, key).await.unwrap(),
            nonce,
            "{label} rejection must not consume the source nonce",
        );
    }
    w.node.assert_pair_converged().await;
}

/// Ingress must reject a gap nonce immediately. The held pool only admits the
/// next contiguous nonce, so N+1 cannot sit in the queue ahead of N.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_nonce_gap_is_rejected_then_contiguous_nonces_settle() {
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let nonce = onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap();
    let destination_before = l2_value(&l2_rpc, w.value_l2).await.unwrap();

    let gap_err = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        nonce + 1,
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall {
            v: U256::from(91u64),
        }
        .abi_encode(),
        600_000,
    )
    .await
    .expect_err("gap nonce N+1 must be refused at the L1 front");
    let gap_msg = gap_err.to_string();
    assert!(
        gap_msg.contains("invalid nonce"),
        "ingress must name the nonce gap, got: {gap_msg}",
    );
    assert_eq!(
        l2_value(&l2_rpc, w.value_l2).await.unwrap(),
        destination_before,
        "a rejected gap nonce must not mutate destination state",
    );
    assert_eq!(
        onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap(),
        nonce,
        "a rejected gap nonce must not consume the source-chain nonce",
    );

    let first = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        nonce,
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall {
            v: U256::from(91u64),
        }
        .abi_encode(),
        600_000,
    )
    .await
    .expect("contiguous nonce N must be admitted");
    let second = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        nonce + 1,
        Some(w.setter_proxy),
        U256::ZERO,
        IValue::setValueCall {
            v: U256::from(92u64),
        }
        .abi_encode(),
        600_000,
    )
    .await
    .expect("contiguous nonce N+1 must be admitted after N is held");
    assert_all_transactions_succeeded(&w, &l1_rpc, &[first, second], "nonce-gap recovery").await;

    let (eez, rollup_id) = (w.cfg.eez_address, w.cfg.rollup_id);
    wait_for(SETTLE_TIMEOUT, || {
        let (l1_rpc, l2_rpc) = (l1_rpc.clone(), l2_rpc.clone());
        async move {
            let applied = l2_value(&l2_rpc, w.value_l2).await? == U256::from(92u64);
            let committed = rollup_commitment(&l1_rpc, eez, rollup_id).await?;
            let safe = safe_block_hash(&l2_rpc).await?;
            Ok((applied && safe == Some(committed)).then_some(()))
        }
    })
    .await
    .expect("contiguous nonces did not settle to a reconciled safe block");
    w.node.assert_pair_converged().await;
    w.node.assert_no_process_death();
}

/// A late-joining L1-derived follower must replay the exact safe block that
/// delivered a settled inbound call, not merely converge on a later head.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_replays_settled_inbound_safe_block() {
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    Scenario::new("follower-replay inbound")
        .inbound(setter_call(w.setter_proxy, 71u64).with_gas_limit(600_000))
        .expect_l2_state(value_read(w.value_l2), 71u64)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();

    let settled = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Safe)
        .await
        .unwrap()
        .expect("composer has a safe head after inbound settlement");
    let follower_cfg = NodeConfig {
        binary: NodeBinary::Follower,
        genesis_path: Some(w.cfg.l2_genesis.0.as_path()),
        ..Default::default()
    };
    let follower = NodeHandle::start("xchain-inbound-follower", &follower_cfg, &w.follower_env())
        .await
        .unwrap();
    wait_for_safe_chain_contains(&follower, settled.0, settled.1, SETTLE_TIMEOUT)
        .await
        .unwrap_or_else(|err| {
            panic!(
                "follower did not replay exact safe block {} {}: {err:#}",
                settled.0, settled.1
            )
        });
    assert_eq!(
        l2_value(&follower.l2_rpc_url(), w.value_l2).await.unwrap(),
        U256::from(71u64),
        "follower execution must reproduce the inbound destination write",
    );
    // L1 goes on settling while the follower derives, so the follower's safe
    // chain must come to hold exactly the block L1 commits to.
    let committed = rollup_commitment(&l1_rpc, w.cfg.eez_address, w.cfg.rollup_id)
        .await
        .unwrap();
    let committed_number = ProviderBuilder::new()
        .connect_http(w.sequencer_rpc().parse().unwrap())
        .get_block_by_hash(committed)
        .await
        .unwrap()
        .expect("the sequencer has the block L1 commits to")
        .header
        .number;
    if let Err(err) =
        wait_for_safe_chain_contains(&follower, committed_number, committed, SETTLE_TIMEOUT).await
    {
        let safe = block_number_and_hash_at(&follower.l2_rpc_url(), BlockNumberOrTag::Safe).await;
        panic!(
            "the follower's safe chain never held the block L1 commits to, \
             #{committed_number} {committed}; its safe block is {safe:?}: {err:#}"
        );
    }
    follower.assert_no_process_death();
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn valid_cross_chain_tx_survives_repeated_builder_exclusions() {
    let w = setup_cross_chain_with_builder_stub().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let value = U256::from(87u64);
    let l2 = ProviderBuilder::new().connect_http(l2_rpc.parse().unwrap());

    // Drop the first bundle carrying the call as well as its retries.
    w.set_builder_mode(BuilderStubMode::Drop).await.unwrap();
    let cursor = w.node.signal_cursor().unwrap();
    let hash = sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap(),
        Some(w.outbound_wrapper),
        U256::ZERO,
        ISetterWrapper::setViaProxyCall { v: value }.abi_encode(),
        1_200_000,
    )
    .await
    .expect("valid outbound call must be admitted");

    let assert_no_evictions = |emitted: &[signals::NodeSignal]| {
        for signal in emitted {
            assert!(
                !matches!(
                    signal.name.as_str(),
                    signals::TX_POISON_EVICTED
                        | signals::TX_NONCE_CHAIN_EVICTED
                        | signals::TX_EXCLUSION_EVICTED
                ),
                "transaction {hash} lost during builder drops: {signal:?}",
            );
        }
    };

    wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(cursor)?;
        assert_no_evictions(&emitted);
        let mut rich_posts = std::collections::HashSet::new();
        let mut charged_posts = std::collections::HashSet::new();
        for signal in &emitted {
            match signal.name.as_str() {
                signals::COMPOSER_BUNDLE_DISPATCHED => {
                    rich_posts.insert(signal.b256("post_batch_hash")?);
                }
                signals::COMPOSER_EXCLUSION_CHARGED => {
                    charged_posts.insert(signal.b256("post_batch_hash")?);
                }
                _ => {}
            }
        }
        Ok((rich_posts.intersection(&charged_posts).count() >= 4).then_some(()))
    })
    .await
    .expect("four distinct rich posts charged an exclusion for the outbound call");

    w.set_builder_mode(BuilderStubMode::Forward).await.unwrap();
    wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(cursor)?;
        assert_no_evictions(&emitted);
        if l2_value(&l1_rpc, w.outbound_value).await? != value {
            return Ok(None);
        }
        let Some(receipt) = l2.get_transaction_receipt(hash).await? else {
            return Ok(None);
        };
        let (Some(number), Some(block_hash)) = (receipt.block_number, receipt.block_hash) else {
            return Ok(None);
        };
        let safe = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Safe).await?;
        let canonical = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(number)).await?;
        Ok((receipt.status()
            && canonical == Some((number, block_hash))
            && safe.is_some_and(|(height, _)| height >= number))
        .then_some(()))
    })
    .await
    .expect("the original outbound call must settle after forwarding resumes");
    assert_no_evictions(&w.node.signals_since(cursor).unwrap());
    w.node.assert_no_divergence_failure_logs();
    w.node.assert_pair_converged().await;
}

/// When a dropped bundle makes the composer replace its rich Sync block, a
/// follower on the composer's signed heads adopts the replacement before L1
/// settles that height.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_adopts_replaced_sync_block() {
    let w = setup_cross_chain_with_builder_stub().await.unwrap();
    let l2_rpc = w.l2_rpc();
    let mut follower_cfg = NodeConfig {
        binary: NodeBinary::Follower,
        genesis_path: Some(w.cfg.l2_genesis.0.as_path()),
        ..Default::default()
    };
    let mut follower_env = w.follower_env();
    overlay_follower(&w.node, &mut follower_cfg, &mut follower_env);
    let follower_env = override_env(
        follower_env,
        "RUST_LOG",
        "warn,eez_follower::unsafe_head=info",
    );
    let follower = NodeHandle::start("replaced-sync-follower", &follower_cfg, &follower_env)
        .await
        .unwrap();
    let follower_rpc = follower.l2_rpc_url();

    w.set_builder_mode(BuilderStubMode::Drop).await.unwrap();
    let drained_from = w.node.signal_cursor().unwrap();
    wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(drained_from)?;
        let drained = emitted
            .iter()
            .any(|s| s.name == signals::COMPOSER_SYNC_SLOT_DRAIN);
        Ok(drained.then_some(()))
    })
    .await
    .expect("composer did not report a fresh sync-slot drain boundary");
    // Outbound: its rich bundle is the lone postBatch the stub can forward later.
    let sent_from = w.node.signal_cursor().unwrap();
    let follower_from = follower.signal_cursor().unwrap();
    let nonce = onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap();
    sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        nonce,
        Some(w.outbound_wrapper),
        U256::ZERO,
        ISetterWrapper::setViaProxyCall {
            v: U256::from(83u64),
        }
        .abi_encode(),
        1_200_000,
    )
    .await
    .expect("outbound call must be admitted");

    let n = wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(sent_from)?;
        let dispatched = emitted
            .iter()
            .find(|s| s.name == signals::COMPOSER_BUNDLE_DISPATCHED);
        dispatched.map(|s| s.u64("sync_height")).transpose()
    })
    .await
    .expect("composer did not dispatch the rich bundle");
    let rich = wait_for(SETTLE_TIMEOUT, || async {
        block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(n)).await
    })
    .await
    .expect("composer did not commit the rich Sync block")
    .1;

    wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(sent_from)?;
        let substituted = emitted.iter().any(|s| {
            s.name == signals::COMPOSER_RECOVERY_SUBSTITUTED && s.u64("sync_height").ok() == Some(n)
        });
        Ok(substituted.then_some(()))
    })
    .await
    .expect("composer did not substitute the dropped rich Sync block");
    // Restore before MAX_BUNDLE_ATTEMPTS evicts the outbound call.
    w.set_builder_mode(BuilderStubMode::Forward).await.unwrap();

    let replacement = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(n))
        .await
        .unwrap()
        .expect("composer has a block at the replaced height")
        .1;
    assert_ne!(
        replacement, rich,
        "the composer must replace the dropped rich block at {n}"
    );

    // A signed-head import covering `n`, ending at a head the composer holds,
    // carried the replacement. Records are read before safe, so safe < n held at the import.
    let outcome = wait_for(SETTLE_TIMEOUT, || async {
        let mut adopted = false;
        for s in follower.signals_since(follower_from)? {
            if s.name != signals::FOLLOWER_HEAD_ADVANCED {
                continue;
            }
            let (m, imported) = (s.u64("block.number")?, s.u64("imported")?);
            if m < n || m.saturating_sub(imported) >= n {
                continue;
            }
            let at_composer =
                block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(m)).await?;
            adopted |= at_composer == Some((m, s.b256("block.hash")?));
        }
        let safe = block_number_and_hash_at(&follower_rpc, BlockNumberOrTag::Safe).await?;
        Ok(match safe {
            Some((safe, _)) if safe >= n => Some(Err(safe)),
            _ => adopted.then_some(Ok(())),
        })
    })
    .await
    .expect("follower never adopted the replacement through a signed head");
    if let Err(safe) = outcome {
        panic!("follower safe reached {safe} before it adopted the replacement at {n}");
    }

    follower.assert_no_process_death();
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_destination_events_are_retained_in_the_l2_block() {
    let w = setup_cross_chain().await.unwrap();
    let l2_rpc = w.l2_rpc();
    // Capture the event count before submitting the scenario.
    let before = count_events(&l2_rpc, w.value_l2, IValue::ValueSet::SIGNATURE_HASH, 0)
        .await
        .unwrap();
    // The destination must see the L1 sender's source proxy.
    let expected_sender = attributed_sender(
        &l2_rpc,
        EEZL2_ADDRESS,
        signer_address(INBOUND_USER).unwrap(),
        L1_ROLLUP_ID,
    )
    .await;

    Scenario::new("event-emitting inbound")
        .inbound(setter_call(w.setter_proxy, 61u64).with_gas_limit(600_000))
        .expect_l2_state(value_read(w.value_l2), 61u64)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();

    assert_value_set_attribution(
        &l2_rpc,
        w.value_l2,
        before,
        1,
        expected_sender,
        "event-emitting inbound",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn codeless_registered_targets_complete_deterministically_in_both_directions() {
    let w = setup_cross_chain_codeless().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let data = IReturnDataWrapper::callAndRecordCall { data: Bytes::new() }.abi_encode();

    assert!(
        account_code(&l2_rpc, w.recipient).await.unwrap().is_empty(),
        "inbound target must be codeless",
    );
    assert!(
        account_code(&l1_rpc, w.withdrawal_recipient)
            .await
            .unwrap()
            .is_empty(),
        "outbound target must be codeless",
    );

    // The nonzero empty-buffer hash proves the wrapper ran.
    let empty_hash = keccak256(Bytes::new());
    Scenario::new("codeless registered targets")
        .inbound(ScenarioCall::new(w.inbound_wrapper, data.clone()))
        .outbound(ScenarioCall::new(w.outbound_wrapper, data))
        .expect_l1_state(return_length_read(w.inbound_wrapper), 0u64)
        .expect_l1_state(return_hash_read(w.inbound_wrapper), empty_hash)
        .expect_l2_state(return_length_read(w.outbound_wrapper), 0u64)
        .expect_l2_state(return_hash_read(w.outbound_wrapper), empty_hash)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_dynamic_and_empty_bytes_returns_are_preserved_distinctly() {
    // Length and hash distinguish dynamic bytes from ABI-encoded empty bytes.
    let w = setup_cross_chain_outbound_return_data().await.unwrap();
    let payload = Bytes::from(vec![0x5a; 96]);
    let wrapper = w.return_data_wrapper;
    run_scenarios(
        &w,
        [
            Scenario::new("outbound dynamic return")
                .outbound(
                    ScenarioCall::new(
                        wrapper,
                        IReturnDataWrapper::callAndRecordCall {
                            data: IReturnData::echoCall {
                                value: payload.clone(),
                            }
                            .abi_encode()
                            .into(),
                        }
                        .abi_encode(),
                    )
                    .with_gas_limit(1_200_000),
                )
                .expect_l2_state(return_length_read(wrapper), 160u64)
                .expect_l2_state(return_hash_read(wrapper), keccak256(payload.abi_encode()))
                .expect_settled_fully(),
            Scenario::new("outbound empty-bytes return")
                .outbound(
                    ScenarioCall::new(
                        wrapper,
                        IReturnDataWrapper::callAndRecordCall {
                            data: IReturnData::emptyBytesCall {}.abi_encode().into(),
                        }
                        .abi_encode(),
                    )
                    .with_gas_limit(1_200_000),
                )
                .expect_l2_state(return_length_read(wrapper), 64u64)
                .expect_l2_state(
                    return_hash_read(wrapper),
                    keccak256(Bytes::new().abi_encode()),
                )
                .expect_settled_fully(),
        ],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_static_read_returns_l1_data_and_settles() {
    let w = setup_cross_chain_outbound_return_data().await.unwrap();
    let payload = Bytes::from(vec![0x5a; 96]);
    let wrapper = w.return_data_wrapper;
    run_scenarios(
        &w,
        [Scenario::new("outbound static read")
            .outbound(
                ScenarioCall::new(
                    wrapper,
                    IReturnDataWrapper::staticCallAndRecordCall {
                        data: IReturnData::echoCall {
                            value: payload.clone(),
                        }
                        .abi_encode()
                        .into(),
                    }
                    .abi_encode(),
                )
                .with_gas_limit(1_200_000),
            )
            .expect_l2_state(return_length_read(wrapper), 160u64)
            .expect_l2_state(return_hash_read(wrapper), keccak256(payload.abi_encode()))
            .expect_settled_fully()],
    )
    .await
    .unwrap();

    // An earlier settlement also satisfies `expect_settled_fully`.
    let l2 = ProviderBuilder::new().connect_http(w.sequencer_rpc().parse().unwrap());
    wait_for(SETTLE_TIMEOUT, || async {
        let length = l2
            .get_storage_at(wrapper, U256::ZERO)
            .block_id(BlockNumberOrTag::Safe.into())
            .await?;
        Ok((length == U256::from(160)).then_some(()))
    })
    .await
    .expect("the read did not settle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_call_reads_the_l1_block_it_settles_in() {
    let w = setup_cross_chain_outbound_return_data().await.unwrap();
    let input = IReturnDataWrapper::callAndRecordCall {
        data: IReturnData::currentBlockCall {}.abi_encode().into(),
    };
    assert_outbound_settles(&w, w.return_data_wrapper, input.abi_encode()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_static_read_observes_the_l1_block_it_settles_in() {
    let w = setup_cross_chain_outbound_return_data().await.unwrap();
    let input = IReturnDataWrapper::staticCallAndRecordCall {
        data: IReturnData::currentBlockCall {}.abi_encode().into(),
    };
    assert_outbound_settles(&w, w.return_data_wrapper, input.abi_encode()).await;

    // The rolling hash binds all three ABI words to the L1 replay.
    let l2 = ProviderBuilder::new().connect_http(w.sequencer_rpc().parse().unwrap());
    let length = l2
        .get_storage_at(w.return_data_wrapper, U256::ZERO)
        .block_id(BlockNumberOrTag::Safe.into())
        .await
        .unwrap();
    assert_eq!(length, U256::from(96));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_static_reads_around_a_write_settle() {
    let w = setup_cross_chain().await.unwrap();
    let value = U256::from(43);
    let input = ISetterWrapper::readSetReadCall {
        expectedBefore: U256::from(5),
        v: value,
    };
    // The wrapper reverts unless both reads see the expected value at their cursor.
    assert_outbound_settles(&w, w.outbound_wrapper, input.abi_encode()).await;
    assert_eq!(
        l2_value(&w.l1_rpc(), w.outbound_value).await.unwrap(),
        value
    );
}

async fn assert_outbound_settles(
    w: &eez_testkit::CrossChainWorld,
    wrapper: Address,
    input: Vec<u8>,
) {
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.sequencer_rpc();
    let nonce = onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap();
    let hash = sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        nonce,
        Some(wrapper),
        U256::ZERO,
        input,
        2_000_000,
    )
    .await
    .unwrap();

    // L1 applies the entry only if replay returns what L2 recorded.
    let l2 = ProviderBuilder::new().connect_http(l2_rpc.parse().unwrap());
    wait_for(SETTLE_TIMEOUT, || async {
        let Some(receipt) = l2.get_transaction_receipt(hash).await? else {
            return Ok(None);
        };
        let (Some(number), Some(block_hash)) = (receipt.block_number, receipt.block_hash) else {
            return Ok(None);
        };
        let safe = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Safe).await?;
        let canonical = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(number)).await?;
        Ok((receipt.status()
            && canonical == Some((number, block_hash))
            && safe.is_some_and(|(height, _)| height >= number))
        .then_some(()))
    })
    .await
    .expect("outbound transaction did not settle successfully");
    let skipped = count_events(
        &l1_rpc,
        w.cfg.eez_address,
        eez_testkit::IEEZ::L2TxSkipped::SIGNATURE_HASH,
        0,
    )
    .await
    .unwrap();
    assert_eq!(skipped, 0, "L1 skipped an entry");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_destination_events_are_retained_in_the_l1_block() {
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let before = count_events(
        &l1_rpc,
        w.outbound_value,
        IValue::ValueSet::SIGNATURE_HASH,
        0,
    )
    .await
    .unwrap();
    let expected_sender = attributed_sender(
        &l1_rpc,
        w.cfg.eez_address,
        signer_address(OUTBOUND_USER).unwrap(),
        w.cfg.rollup_id,
    )
    .await;

    Scenario::new("event-emitting outbound")
        .outbound(setter_call(w.outbound_proxy, 67u64))
        .expect_l1_state(value_read(w.outbound_value), 67u64)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();

    assert_value_set_attribution(
        &l1_rpc,
        w.outbound_value,
        before,
        1,
        expected_sender,
        "event-emitting outbound",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_dynamic_and_empty_bytes_returns_are_preserved_distinctly() {
    // Mirror the outbound return-data assertions.
    let w = setup_cross_chain_return_data().await.unwrap();
    let payload = Bytes::from(vec![0xa5; 96]);
    let wrapper = w.return_data_wrapper;
    run_scenarios(
        &w,
        [
            Scenario::new("inbound dynamic return")
                .inbound(
                    ScenarioCall::new(
                        wrapper,
                        IReturnDataWrapper::callAndRecordCall {
                            data: IReturnData::echoCall {
                                value: payload.clone(),
                            }
                            .abi_encode()
                            .into(),
                        }
                        .abi_encode(),
                    )
                    .with_gas_limit(1_200_000),
                )
                .expect_l1_state(return_length_read(wrapper), 160u64)
                .expect_l1_state(return_hash_read(wrapper), keccak256(payload.abi_encode()))
                .expect_settled_fully(),
            Scenario::new("inbound empty-bytes return")
                .inbound(
                    ScenarioCall::new(
                        wrapper,
                        IReturnDataWrapper::callAndRecordCall {
                            data: IReturnData::emptyBytesCall {}.abi_encode().into(),
                        }
                        .abi_encode(),
                    )
                    .with_gas_limit(1_200_000),
                )
                .expect_l1_state(return_length_read(wrapper), 64u64)
                .expect_l1_state(
                    return_hash_read(wrapper),
                    keccak256(Bytes::new().abi_encode()),
                )
                .expect_settled_fully(),
        ],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the provers in provers/ cannot replay L1-to-L2 reads yet"]
async fn inbound_static_read_returns_l2_data_and_settles() {
    let w = setup_cross_chain_return_data().await.unwrap();
    let wrapper = w.return_data_wrapper;
    let echo = |byte: u8| {
        let value = Bytes::from(vec![byte; 96]);
        let expected = keccak256(value.abi_encode());
        let data: Bytes = IReturnData::echoCall { value }.abi_encode().into();
        (data, expected)
    };
    let read = |data: Bytes| {
        ScenarioCall::new(
            wrapper,
            IReturnDataWrapper::staticCallAndRecordCall { data }.abi_encode(),
        )
        .with_gas_limit(1_200_000)
    };
    let (only, only_hash) = echo(0x5a);
    let (first, _) = echo(0x11);
    let (delivered, _) = echo(0x22);
    let (last, last_hash) = echo(0x33);
    run_scenarios(
        &w,
        [
            Scenario::new("inbound static read")
                .inbound(read(only))
                .expect_l1_state(return_length_read(wrapper), 160u64)
                .expect_l1_state(return_hash_read(wrapper), only_hash)
                .expect_settled_fully(),
            Scenario::new("inbound static reads around other effects")
                .outbound(setter_call(w.outbound_proxy, 71u64))
                .inbound(read(first))
                .inbound(
                    ScenarioCall::new(
                        wrapper,
                        IReturnDataWrapper::callAndRecordCall { data: delivered }.abi_encode(),
                    )
                    .with_gas_limit(1_200_000),
                )
                .inbound(read(last))
                .expect_l1_state(value_read(w.outbound_value), 71u64)
                .expect_l1_state(return_hash_read(wrapper), last_hash)
                .expect_settled_fully(),
        ],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_nested_contract_to_contract_to_proxy_preserves_source_attribution() {
    // Only the inner frame invokes the proxy, so it must own the source identity.
    let w = setup_cross_chain_nested_setter().await.unwrap();
    let l2_rpc = w.l2_rpc();
    let value_l2 = w.world.value_l2;
    let value = U256::from(89u64);
    let before = count_events(&l2_rpc, value_l2, IValue::ValueSet::SIGNATURE_HASH, 0)
        .await
        .unwrap();
    let inner_sender =
        attributed_sender(&l2_rpc, EEZL2_ADDRESS, w.nested_setter_inner, L1_ROLLUP_ID).await;
    let outer_sender =
        attributed_sender(&l2_rpc, EEZL2_ADDRESS, w.nested_setter_outer, L1_ROLLUP_ID).await;
    let eoa_sender = attributed_sender(
        &l2_rpc,
        EEZL2_ADDRESS,
        signer_address(INBOUND_USER).unwrap(),
        L1_ROLLUP_ID,
    )
    .await;
    assert!(
        inner_sender != outer_sender && inner_sender != eoa_sender,
        "the attribution candidates must be distinguishable for this assertion to mean anything",
    );

    Scenario::new("nested inbound proxy call")
        .inbound(
            ScenarioCall::new(
                w.nested_setter_outer,
                INestedSetterOuter::setViaInnerCall { v: value }.abi_encode(),
            )
            .with_gas_limit(1_200_000),
        )
        .expect_l2_state(value_read(value_l2), value)
        // The return must reach the inner caller.
        .expect_l1_state(
            call_read(
                w.nested_setter_inner,
                "completedProxyCalls()",
                INestedSetterInner::completedProxyCallsCall {}.abi_encode(),
            ),
            1u64,
        )
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();

    assert_value_set_attribution(
        &l2_rpc,
        value_l2,
        before,
        1,
        inner_sender,
        "nested inbound proxy call",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_nested_contract_to_contract_to_proxy_preserves_source_attribution() {
    // The L1 destination must see the inner contract's source proxy.
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let inner =
        deploy_nested_setter_inner(&l2_rpc, TARGET_DEPLOYER, w.l2_chain_id, w.outbound_proxy)
            .await
            .unwrap();
    let outer = deploy_nested_setter_outer(&l2_rpc, TARGET_DEPLOYER, w.l2_chain_id, inner)
        .await
        .unwrap();
    let value = U256::from(97u64);
    let before = count_events(
        &l1_rpc,
        w.outbound_value,
        IValue::ValueSet::SIGNATURE_HASH,
        0,
    )
    .await
    .unwrap();
    let inner_sender = attributed_sender(&l1_rpc, w.cfg.eez_address, inner, w.cfg.rollup_id).await;
    let outer_sender = attributed_sender(&l1_rpc, w.cfg.eez_address, outer, w.cfg.rollup_id).await;
    let eoa_sender = attributed_sender(
        &l1_rpc,
        w.cfg.eez_address,
        signer_address(OUTBOUND_USER).unwrap(),
        w.cfg.rollup_id,
    )
    .await;
    assert!(
        inner_sender != outer_sender && inner_sender != eoa_sender,
        "the attribution candidates must be distinguishable for this assertion to mean anything",
    );

    Scenario::new("nested outbound proxy call")
        .outbound(
            ScenarioCall::new(
                outer,
                INestedSetterOuter::setViaInnerCall { v: value }.abi_encode(),
            )
            .with_gas_limit(1_200_000),
        )
        .expect_l1_state(value_read(w.outbound_value), value)
        .expect_l2_state(
            call_read(
                inner,
                "completedProxyCalls()",
                INestedSetterInner::completedProxyCallsCall {}.abi_encode(),
            ),
            1u64,
        )
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();

    assert_value_set_attribution(
        &l1_rpc,
        w.outbound_value,
        before,
        1,
        inner_sender,
        "nested outbound proxy call",
    )
    .await;
}

fn failures_read(wrapper: Address) -> StateRead {
    call_read(
        wrapper,
        "failures()",
        IRevertBubbleWrapper::failuresCall {}.abi_encode(),
    )
}

fn successes_read(wrapper: Address) -> StateRead {
    call_read(
        wrapper,
        "successes()",
        IRevertBubbleWrapper::successesCall {}.abi_encode(),
    )
}

fn target_calls_read(target: Address) -> StateRead {
    call_read(
        target,
        "calls()",
        IRevertingTarget::callsCall {}.abi_encode(),
    )
}

fn target_last_value_read(target: Address) -> StateRead {
    call_read(
        target,
        "lastValue()",
        IRevertingTarget::lastValueCall {}.abi_encode(),
    )
}

fn record_call(wrapper: Address, inner: Vec<u8>) -> ScenarioCall {
    ScenarioCall::new(
        wrapper,
        IRevertBubbleWrapper::callAndRecordCall { data: inner.into() }.abi_encode(),
    )
    .with_gas_limit(1_200_000)
}

fn revert_cases(value: U256) -> [(&'static str, Vec<u8>); 3] {
    [
        (
            "custom error",
            IRevertingTarget::revertCustomCall { v: value }.abi_encode(),
        ),
        (
            "string reason",
            IRevertingTarget::revertStringCall { v: value }.abi_encode(),
        ),
        (
            // Writes two slots before reverting, so a surviving write is visible.
            "write then revert",
            IRevertingTarget::writeThenRevertCall { v: value }.abi_encode(),
        ),
    ]
}

async fn assert_destination_untouched(rpc: &str, target: Address, label: &str) {
    for read in [target_calls_read(target), target_last_value_read(target)] {
        let observed = read_state_word(rpc, &read).await.unwrap();
        assert_eq!(
            observed,
            U256::ZERO,
            "{label}: reverted destination must not persist state",
        );
    }
}

async fn wait_for_poison_eviction(
    w: &eez_testkit::CrossChainWorld,
    cursor: eez_testkit::SignalCursor,
    hash: TxHash,
    _direction: &str,
    label: &str,
) {
    let tx_hash = hash.to_string();
    wait_for(SETTLE_TIMEOUT, || async {
        let evicted = w.node.signals_since(cursor)?.into_iter().any(|record| {
            record.name == signals::COMPOSER_POISON_EVICTION_COMPLETED
                && record.fields.get("tx_hash").and_then(|v| v.as_str()) == Some(tx_hash.as_str())
        });
        Ok(evicted.then_some(()))
    })
    .await
    .unwrap_or_else(|err| panic!("{label} was not poison-evicted: {err:#}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_reverting_destination_is_evicted_without_state_changes() {
    let w = setup_cross_chain_reverting().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let wrapper = w.inbound_wrapper;
    let target = w.reverting_target_l2;
    let value = U256::from(31u64);

    for (label, inner) in revert_cases(value) {
        let nonce = onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap();
        let call = record_call(wrapper, inner);
        let cursor = w.node.signal_cursor().unwrap();
        let hash = sign_and_send(
            &w.l1_xchain(),
            INBOUND_USER,
            DEV_CHAIN_ID,
            nonce,
            Some(call.to),
            call.value,
            call.data,
            call.gas_limit,
        )
        .await
        .unwrap_or_else(|err| panic!("submit inbound {label}: {err:#}"));
        wait_for_poison_eviction(&w, cursor, hash, "Inbound", label).await;
        assert_eq!(
            receipt_ok(&l1_rpc, hash).await.unwrap(),
            None,
            "inbound {label} must not settle on its source chain",
        );
        assert_eq!(
            read_state_word(&l1_rpc, &failures_read(wrapper))
                .await
                .unwrap(),
            U256::ZERO
        );
        assert_eq!(
            read_state_word(&l1_rpc, &successes_read(wrapper))
                .await
                .unwrap(),
            U256::ZERO
        );
        assert_destination_untouched(&l2_rpc, target, label).await;
    }

    // Reusing the released nonce proves the poison entries left no stuck gap.
    Scenario::new("inbound valid call after reverts")
        .inbound(record_call(
            wrapper,
            IRevertingTarget::succeedCall { v: value }.abi_encode(),
        ))
        .expect_l2_state(target_calls_read(target), 1u64)
        .expect_l2_state(target_last_value_read(target), value)
        .expect_l1_state(successes_read(wrapper), 1u64)
        .expect_l1_state(failures_read(wrapper), 0u64)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_reverting_destination_is_evicted_without_state_changes() {
    let w = setup_cross_chain_reverting().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let wrapper = w.outbound_wrapper;
    let target = w.reverting_target_l1;
    let value = U256::from(37u64);

    for (label, inner) in revert_cases(value) {
        let nonce = onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap();
        let call = record_call(wrapper, inner);
        let cursor = w.node.signal_cursor().unwrap();
        let hash = sign_and_send(
            &w.l2_xchain(),
            OUTBOUND_USER,
            w.l2_chain_id,
            nonce,
            Some(call.to),
            call.value,
            call.data,
            call.gas_limit,
        )
        .await
        .unwrap_or_else(|err| panic!("submit outbound {label}: {err:#}"));
        wait_for_poison_eviction(&w, cursor, hash, "Outbound", label).await;
        assert_eq!(
            receipt_ok(&l2_rpc, hash).await.unwrap(),
            None,
            "outbound {label} must not settle on its source chain",
        );
        assert_eq!(
            read_state_word(&l2_rpc, &failures_read(wrapper))
                .await
                .unwrap(),
            U256::ZERO
        );
        assert_eq!(
            read_state_word(&l2_rpc, &successes_read(wrapper))
                .await
                .unwrap(),
            U256::ZERO
        );
        assert_destination_untouched(&l1_rpc, target, label).await;
    }

    Scenario::new("outbound valid call after reverts")
        .outbound(record_call(
            wrapper,
            IRevertingTarget::succeedCall { v: value }.abi_encode(),
        ))
        .expect_l1_state(target_calls_read(target), 1u64)
        .expect_l1_state(target_last_value_read(target), value)
        .expect_l2_state(successes_read(wrapper), 1u64)
        .expect_l2_state(failures_read(wrapper), 0u64)
        .expect_settled_fully()
        .run(&w)
        .await
        .unwrap();
}

async fn composer_info(url: &str) -> serde_json::Value {
    let response: serde_json::Value = reqwest::Client::new()
        .post(url)
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eez_composerInfo",
            "params": [],
        }))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .unwrap_or_else(|err| panic!("eez_composerInfo at {url}: {err:#}"))
        .json()
        .await
        .unwrap_or_else(|err| panic!("eez_composerInfo body at {url}: {err:#}"));
    response
        .get("result")
        .cloned()
        .unwrap_or_else(|| panic!("eez_composerInfo at {url} returned no result: {response}"))
}

/// The protocol's network harness discovers the deployment through the L1
/// front, so both fronts must advertise exactly what the L2 RPC of the process
/// that runs them does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_chain_fronts_answer_composer_info() {
    let w = setup_cross_chain().await.unwrap();
    // The composer's RPC: in pair topology the sequencer serves no composer info.
    let expected = composer_info(&w.l2_rpc()).await;
    let registry = expected["eezContracts"]["eezRegistryAddress"]
        .as_str()
        .and_then(|address| address.parse::<Address>().ok());
    assert_eq!(registry, Some(w.cfg.eez_address), "{expected}");
    for front in [w.l1_xchain(), w.l2_xchain()] {
        assert_eq!(composer_info(&front).await, expected, "front {front}");
    }
    w.node.assert_pair_converged().await;
}

/// The L2 front forwards a contract creation to the L2 RPC of the composer
/// that hosts it, whose pool the blocks are built from, where it lands. A
/// single process's forwarding is covered by the ingress unit test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pair_a_creation_through_the_l2_front_lands() {
    require_topology(Topology::Pair);
    let w = setup_cross_chain().await.unwrap();
    let front = w.l2_xchain();
    let artifact: serde_json::Value = serde_json::from_slice(
        &std::fs::read(eez_testkit::repo_root().join("contracts/out/GasBurner.sol/GasBurner.json"))
            .unwrap(),
    )
    .unwrap();
    let creation: Bytes = artifact["bytecode"]["object"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let deployment = sign_and_send(
        &front,
        TARGET_DEPLOYER,
        w.l2_chain_id,
        onchain_nonce(&front, TARGET_DEPLOYER).await.unwrap(),
        None,
        U256::ZERO,
        creation.to_vec(),
        2_000_000,
    )
    .await
    .unwrap();
    let l2 = ProviderBuilder::new().connect_http(w.l2_rpc().parse().unwrap());
    let receipt = wait_for(SETTLE_TIMEOUT, || async {
        Ok(l2.get_transaction_receipt(deployment).await?)
    })
    .await
    .unwrap();
    assert!(receipt.status());
    assert!(receipt.contract_address.is_some());
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();
}

/// EEZ rejects a forwarded call whose destination is the manager itself
/// (`EEZDestinationForbidden`), so the composer evicts it at compose time
/// instead of posting a batch L1 cannot apply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_call_targeting_the_l1_manager_is_evicted() {
    let w = setup_cross_chain().await.unwrap();
    let l2_rpc = w.l2_rpc();
    let manager_proxy =
        create_l2_cross_chain_proxy(&l2_rpc, TARGET_DEPLOYER, w.cfg.eez_address, L1_ROLLUP_ID)
            .await
            .unwrap();
    let nonce = onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap();
    let cursor = w.node.signal_cursor().unwrap();
    let hash = sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        nonce,
        Some(manager_proxy),
        U256::ZERO,
        computeCrossChainProxyAddressCall {
            originalAddress: Address::ZERO,
            originalRollupId: w.cfg.rollup_id,
        }
        .abi_encode(),
        1_200_000,
    )
    .await
    .expect("an outbound call to the manager's proxy must be admitted");

    wait_for_poison_eviction(&w, cursor, hash, "Outbound", "manager destination").await;
    assert_eq!(
        receipt_ok(&l2_rpc, hash).await.unwrap(),
        None,
        "an evicted manager-destination call must never land on its source chain",
    );
    let reason = w.node.log_lines_matching(&["EEZDestinationForbidden"], 5);
    assert!(
        !reason.is_empty(),
        "the eviction must name EEZDestinationForbidden; log tail:\n{}",
        w.node.log_tail(40),
    );
    w.node.assert_pair_converged().await;
}

/// Anvil account #8: funded in the L2 genesis and used by no other role.
const L2_ONLY_USER: &str = "0xdbda1821b80551c9d65939329250298aa3472ba22feea921c0cf5d620ea67b97";

/// Pure L2 transfers mined above a rich Sync block must return to the chain
/// after its failed bundle is rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_rich_bundle_keeps_live_l2_txs() {
    let w = setup_cross_chain_with_builder_stub().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let l2 = ProviderBuilder::new().connect_http(l2_rpc.parse().unwrap());
    w.set_builder_mode(BuilderStubMode::Drop).await.unwrap();
    // A slow relay keeps the bundle in flight while Live blocks build on it.
    w.set_builder_ack_delay(Duration::from_secs(5))
        .await
        .unwrap();
    // From a fresh drain boundary, the outbound call rides a dropped bundle.
    let from = w.node.signal_cursor().unwrap();
    wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(from)?;
        let drained = emitted
            .iter()
            .any(|s| s.name == signals::COMPOSER_SYNC_SLOT_DRAIN);
        Ok(drained.then_some(()))
    })
    .await
    .unwrap();

    let from = w.node.signal_cursor().unwrap();
    let outbound = sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap(),
        Some(w.outbound_wrapper),
        U256::ZERO,
        ISetterWrapper::setViaProxyCall {
            v: U256::from(83u64),
        }
        .abi_encode(),
        1_200_000,
    )
    .await
    .unwrap();
    let n = wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(from)?;
        let dispatched = emitted
            .iter()
            .find(|s| s.name == signals::COMPOSER_BUNDLE_DISPATCHED);
        dispatched.map(|s| s.u64("sync_height")).transpose()
    })
    .await
    .unwrap();

    let nonce = onchain_nonce(&l2_rpc, L2_ONLY_USER).await.unwrap();
    let mut transfers = Vec::new();
    for i in 0..3 {
        let to = Some(Address::repeat_byte(0x44));
        let hash = sign_and_send(
            &l2_rpc,
            L2_ONLY_USER,
            w.l2_chain_id,
            nonce + i,
            to,
            U256::from(1u64),
            Vec::new(),
            21_000,
        );
        transfers.push(hash.await.unwrap());
    }
    for &hash in &transfers {
        let receipt = wait_for(SETTLE_TIMEOUT, || async {
            Ok(l2.get_transaction_receipt(hash).await?)
        })
        .await
        .unwrap();
        assert!(
            receipt.block_number.unwrap() > n,
            "inconclusive: transfer {hash} landed at or below the rich Sync block {n}",
        );
    }
    let rich = l2.get_block_by_number(n.into()).await.unwrap().unwrap();
    assert!(
        rich.transactions.hashes().any(|tx| tx == outbound),
        "inconclusive: the rich Sync block {n} was rolled back before the transfers landed above it",
    );

    w.set_builder_ack_delay(Duration::ZERO).await.unwrap();
    w.set_builder_mode(BuilderStubMode::Forward).await.unwrap();
    // The outbound call settles, and every transfer is back in the safe chain.
    let settled = wait_for(SETTLE_TIMEOUT, || async {
        if l2_value(&l1_rpc, w.outbound_value).await? != U256::from(83u64) {
            return Ok(None);
        }
        let Some((safe, _)) = block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Safe).await?
        else {
            return Ok(None);
        };
        for &hash in &transfers {
            let Some(receipt) = l2.get_transaction_receipt(hash).await? else {
                return Ok(None);
            };
            let number = receipt
                .block_number
                .expect("mined receipt has a block number");
            let canonical =
                block_number_and_hash_at(&l2_rpc, BlockNumberOrTag::Number(number)).await?;
            anyhow::ensure!(
                canonical.map(|(_, hash)| hash) == receipt.block_hash,
                "stale receipt: transfer {hash} names block {number}, which is not canonical",
            );
            if number > safe {
                return Ok(None);
            }
        }
        Ok(Some(()))
    })
    .await;
    if let Err(err) = settled {
        panic!("{err:#}{}", w.settlement_diagnostics());
    }
    // Checked directly: if the dropped bundle lands late, L1's block hides a
    // plain-call mining of the outbound tx.
    let refused =
        w.node.signals_since(from).unwrap().iter().any(|s| {
            s.name == signals::POOL_TX_REJECTED && s.b256("tx_hash").ok() == Some(outbound)
        });
    assert!(
        refused,
        "the L2 pool never refused the rolled-back outbound call"
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();
}

/// The relay queues the bundle but its reply is lost. L1 decides the outcome,
/// so the batch settles and its block is never rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_reply_lost_bundle_still_settles() {
    let w = setup_cross_chain_with_builder_stub().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let l2 = ProviderBuilder::new().connect_http(l2_rpc.parse().unwrap());
    w.set_builder_mode(BuilderStubMode::AckLost).await.unwrap();

    let from = w.node.signal_cursor().unwrap();
    let outbound = sign_and_send(
        &w.l2_xchain(),
        OUTBOUND_USER,
        w.l2_chain_id,
        onchain_nonce(&l2_rpc, OUTBOUND_USER).await.unwrap(),
        Some(w.outbound_wrapper),
        U256::ZERO,
        ISetterWrapper::setViaProxyCall {
            v: U256::from(84u64),
        }
        .abi_encode(),
        1_200_000,
    )
    .await
    .unwrap();
    let n = wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(from)?;
        let dispatched = emitted
            .iter()
            .find(|s| s.name == signals::COMPOSER_BUNDLE_DISPATCHED);
        dispatched.map(|s| s.u64("sync_height")).transpose()
    })
    .await
    .unwrap();

    let at_n = |s: &signals::NodeSignal, name: &str| {
        s.name == name && s.u64("sync_height").ok() == Some(n)
    };
    let observed = wait_for(SETTLE_TIMEOUT, || async {
        let emitted = w.node.signals_since(from)?;
        anyhow::ensure!(
            !emitted
                .iter()
                .any(|s| at_n(s, signals::COMPOSER_RECOVERY_SUBSTITUTED)),
            "the Sync block {n} was rolled back",
        );
        let verdict = emitted
            .iter()
            .find(|s| at_n(s, signals::COMPOSER_BUNDLE_OBSERVED));
        Ok(verdict.map(|s| s.fields.get("settled").and_then(serde_json::Value::as_bool)))
    })
    .await;
    match observed {
        Ok(settled) => assert_eq!(settled, Some(true), "the bundle at {n} did not settle"),
        Err(err) => panic!(
            "no verdict for the bundle at {n}: {err:#}{}",
            w.settlement_diagnostics()
        ),
    }

    let value = wait_for(SETTLE_TIMEOUT, || async {
        let value = l2_value(&l1_rpc, w.outbound_value).await?;
        Ok((value == U256::from(84u64)).then_some(value))
    })
    .await;
    assert!(value.is_ok(), "the L1 target never read 84");

    let rich = l2.get_block_by_number(n.into()).await.unwrap().unwrap();
    assert!(
        rich.transactions.hashes().any(|tx| tx == outbound),
        "the Sync block {n} does not carry the outbound call",
    );
    wait_for_safe_chain_contains(&w.node, n, rich.header.hash, SETTLE_TIMEOUT)
        .await
        .unwrap();
    assert!(
        !w.node
            .signals_since(from)
            .unwrap()
            .iter()
            .any(|s| at_n(s, signals::COMPOSER_RECOVERY_SUBSTITUTED)),
        "the Sync block {n} was rolled back",
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_capacity_in_empty_sync_block_is_evicted_and_nonce_released() {
    let w = setup_cross_chain().await.unwrap();
    let l1_rpc = w.l1_rpc();
    let l2_rpc = w.l2_rpc();
    let l2 = ProviderBuilder::new().connect_http(l2_rpc.parse().unwrap());
    let artifact: serde_json::Value = serde_json::from_slice(
        &std::fs::read(eez_testkit::repo_root().join("contracts/out/GasBurner.sol/GasBurner.json"))
            .unwrap(),
    )
    .unwrap();
    let creation: Bytes = artifact["bytecode"]["object"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let deployment = sign_and_send(
        &l2_rpc,
        TARGET_DEPLOYER,
        w.l2_chain_id,
        onchain_nonce(&l2_rpc, TARGET_DEPLOYER).await.unwrap(),
        None,
        U256::ZERO,
        creation.to_vec(),
        2_000_000,
    )
    .await
    .unwrap();
    let receipt = wait_for(SETTLE_TIMEOUT, || async {
        Ok(l2.get_transaction_receipt(deployment).await?)
    })
    .await
    .unwrap();
    assert!(receipt.status());
    let target = receipt.contract_address.unwrap();
    let proxy = eez_testkit::create_cross_chain_proxy(
        &l1_rpc,
        w.cfg.deployer_key,
        w.cfg.eez_address,
        target,
        w.cfg.rollup_id,
    )
    .await
    .unwrap();
    let wrapper = eez_testkit::deploy_setter_wrapper(&l1_rpc, TARGET_DEPLOYER, DEV_CHAIN_ID, proxy)
        .await
        .unwrap();
    let nonce = onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap();
    let cursor = w.node.signal_cursor().unwrap();
    // Each delivery fits the 2^24 cap; two cannot fit the 29M Sync block.
    // This is the only held tx, so Capacity occurs with no accepted groups.
    let rejected = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        nonce,
        Some(wrapper),
        U256::ZERO,
        ISetterWrapper::setSameValueTwiceCall {
            v: U256::from(15_200_000),
        }
        .abi_encode(),
        1_200_000,
    )
    .await
    .unwrap();
    wait_for_poison_eviction(&w, cursor, rejected, "Inbound", "empty-block capacity").await;
    let hash = rejected.to_string();
    let logs = w.node.log_lines_matching(&[hash.as_str()], usize::MAX);
    assert!(
        logs.lines().any(|line| {
            serde_json::from_str::<serde_json::Value>(line).is_ok_and(|record| {
                record["fields"]["error"].as_str()
                    == Some("executor: insufficient remaining L2 block gas")
            })
        }),
        "must evict for Capacity, not an unrelated multicall or execution error: {logs}"
    );
    assert_eq!(onchain_nonce(&l1_rpc, INBOUND_USER).await.unwrap(), nonce);
    assert_eq!(
        l2.get_storage_at(target, U256::ZERO).await.unwrap(),
        U256::ZERO
    );

    let replacement = sign_and_send(
        &w.l1_xchain(),
        INBOUND_USER,
        DEV_CHAIN_ID,
        nonce,
        Some(wrapper),
        U256::ZERO,
        ISetterWrapper::setViaProxyCall {
            v: U256::from(15_200_000),
        }
        .abi_encode(),
        1_200_000,
    )
    .await
    .expect("eviction must free the evicted tx's nonce for a replacement");
    assert_all_transactions_succeeded(&w, &l1_rpc, &[replacement], "capacity replacement").await;
    wait_for(SETTLE_TIMEOUT, || async {
        Ok((l2.get_storage_at(target, U256::ZERO).await? == U256::from(1)).then_some(()))
    })
    .await
    .expect("one full-cap delivery must settle after rejecting the pair");
    assert_eq!(receipt_ok(&l1_rpc, rejected).await.unwrap(), None);
    assert_eq!(
        completed_proxy_calls(&l1_rpc, wrapper).await.unwrap(),
        U256::from(1)
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_process_death();
}
