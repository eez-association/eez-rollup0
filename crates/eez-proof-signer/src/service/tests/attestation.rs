//! End-to-end RPC validation and attestation behavior.

use super::*;

#[tokio::test]
async fn a_stubbed_canonical_outbound_window_returns_a_recoverable_attestation() {
    let (batch, block_rlp, _user, call_hash) = canonical_outbound_case();
    let expected_hash = recompute_test_public_inputs_hash(&batch);
    // Receipt extraction has dedicated adapter and golden tests; this stub
    // isolates the settlement-to-signature path.
    let validator = StubBackend::with_settlement_evidence(
        outbound_backend_output(),
        vec![outbound_evidence(call_hash)],
    );
    let server = TestServer::new(inner(validator)).await;

    let response = server
        .attest(single_block_settlement_window(batch, block_rlp))
        .await;

    assert_attestation(&response, expected_hash, test_attester().address());
}

#[tokio::test]
async fn system_transactions_require_live_binding_before_attestation() {
    // Reuse the successful outbound fixture above. Execution is stubbed, but
    // the RPC, settlement validation and signature path are real. In
    // particular, selecting zero without context used to produce a signature.
    for (block_number, with_context) in [(0, false), (0, true), (u64::MAX, false)] {
        let (mut batch, block_rlp, _user, call_hash) = canonical_outbound_case();
        batch.blockNumber = block_number;
        let validator = StubBackend::with_settlement_evidence(
            outbound_backend_output(),
            vec![outbound_evidence(call_hash)],
        );
        let state = inner(validator);
        let server = TestServer::new(Arc::clone(&state)).await;
        let mut window = single_block_settlement_window(batch, block_rlp);
        window.settlement.posting_context = with_context.then(|| {
            let context = crate::testkit::live_context();
            eez_control_rpc::v1::L1PostingContext {
                parent_hash: context.parent_hash.to_vec(),
                target_timestamp: context.timestamp,
                ..Default::default()
            }
        });

        let status = server.prove(window).await;

        assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
        assert_eq!(status.message(), "settlement validation rejected");
        assert_eq!(state.backend.remaining_test_actions().unwrap(), 0);
    }
}

#[tokio::test]
async fn a_stubbed_mixed_outbound_then_inbound_window_returns_an_attestation() {
    let (batch, block_rlp, outbound_call_hash) = mixed_outbound_inbound_case();
    let expected_hash = recompute_test_public_inputs_hash(&batch);
    let validator = StubBackend::with_settlement_evidence(
        mixed_backend_output(),
        vec![mixed_evidence(outbound_call_hash)],
    );
    let server = TestServer::new(inner(validator)).await;

    let response = server
        .attest(single_block_settlement_window(batch, block_rlp))
        .await;

    assert_attestation(&response, expected_hash, test_attester().address());
}

#[tokio::test]
async fn a_stubbed_value_bearing_outbound_window_returns_an_attestation() {
    let value = U256::from(1);
    let (batch, block_rlp, _user, call_hash) = outbound_case(value);
    let expected_hash = recompute_test_public_inputs_hash(&batch);
    let validator = StubBackend::with_settlement_evidence(
        outbound_backend_output(),
        vec![outbound_evidence(call_hash)],
    );
    let server = TestServer::new(inner(validator)).await;

    let response = server
        .attest(single_block_settlement_window(batch, block_rlp))
        .await;

    assert_attestation(&response, expected_hash, test_attester().address());
}

#[tokio::test]
async fn a_valid_anchor_only_window_returns_a_recoverable_attestation() {
    let server = TestServer::new(one_accepting_validator()).await;
    let window = happy_window();
    let batch = settlement::decode_canonical_post_batch(window.settlement.abi_calldata.clone())
        .expect("test batch must decode");
    let expected_hash = recompute_test_public_inputs_hash(&batch);

    let response = server.attest(window).await;

    assert_eq!(response.public_inputs_hash, expected_hash.as_slice());
    assert_eq!(response.proof.len(), 65);
    assert!(matches!(response.proof[64], 27 | 28));
    let signature = Signature::try_from(response.proof.as_slice()).unwrap();
    assert!(
        signature.normalize_s().is_none(),
        "signature must use low-s"
    );
    let recovered = signature
        .recover_address_from_prehash(&expected_hash)
        .unwrap();
    assert_eq!(
        recovered,
        address!("70997970c51812dc3a010c7d01b50e0d17dc79c8")
    );
}

#[tokio::test]
async fn matching_intermediate_transaction_da_payload_is_attested() {
    let server = TestServer::new(two_block_validator_with_execution_evidence(
        vec![true],
        vec![false],
        Vec::new(),
        Vec::new(),
    ))
    .await;
    let mut window = TestWindow::new(
        5,
        6,
        vec![
            transaction_block_chunk(5, 0x04, 0x05, non_system_transaction()),
            block_chunk(6, 0x05, 0x06),
        ],
    );
    // Ordinary history followed by an empty terminal Sync block can still
    // settle without an L1 parent/time constraint.
    let mut batch = anchor_batch_spanning(5, 6);
    batch.blockNumber = 0;
    replace_batch_bound_to_window(&mut window, batch);

    let _response = server.attest(window).await;
}

#[tokio::test]
async fn mismatched_intermediate_transaction_da_payload_is_rejected() {
    let inner = two_block_validator_with_execution_evidence(
        vec![true],
        vec![false],
        Vec::new(),
        Vec::new(),
    );
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut window = TestWindow::new(
        5,
        6,
        vec![
            transaction_block_chunk(5, 0x04, 0x05, non_system_transaction()),
            block_chunk(6, 0x05, 0x06),
        ],
    );
    let payload_source = TestWindow::new(
        5,
        6,
        vec![
            transaction_block_chunk(5, 0x04, 0x05, system_transaction()),
            block_chunk(6, 0x05, 0x06),
        ],
    );
    let mut batch = anchor_batch_spanning(5, 6);
    batch.callData = da_payload_for_window(&payload_source).into();
    replace_post_batch(&mut window, public_input_post_batch_for(batch));

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn mismatched_immediate_entry_count_is_rejected() {
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output_for(
        &happy_block_inputs(),
    ))])))
    .await;
    let mut batch = anchor_batch();
    batch.immediateEntryCount = U256::ZERO;
    let mut window = happy_window();
    replace_post_batch(
        &mut window,
        public_input_post_batch_for_empty_blocks(batch, 3),
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn an_empty_batch_is_rejected_by_the_state_update_chain_gate() {
    let server = TestServer::new(one_accepting_validator()).await;
    let mut window = happy_window();
    replace_post_batch(
        &mut window,
        public_input_post_batch_for(eez_protocol::EvmBatch::default()),
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn a_noncanonical_anchor_is_rejected_by_the_effect_prefix_gate() {
    let server = TestServer::new(one_accepting_validator()).await;
    let mut batch = anchor_batch_spanning(5, 7);
    batch.entries[0].rollingHash = B256::repeat_byte(0xee);
    let mut window = happy_window();
    replace_post_batch(&mut window, public_input_post_batch_for(batch));

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn a_nonzero_anchor_ether_delta_is_rejected() {
    let server = TestServer::new(one_accepting_validator()).await;
    let mut batch = anchor_batch_spanning(5, 7);
    batch.entries[0].rollupUpdates[0].etherDelta = alloy_primitives::aliases::I192::ONE;
    let mut window = happy_window();
    replace_post_batch(&mut window, public_input_post_batch_for(batch));

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn a_second_anchor_is_rejected_by_the_effect_prefix_gate() {
    let server = TestServer::new(one_accepting_validator()).await;
    let mut batch = anchor_batch_spanning(5, 7);
    let second_anchor = batch.entries[0].clone();
    batch.entries.push(second_anchor);
    batch.immediateEntryCount = U256::from(2);
    let mut window = happy_window();
    replace_post_batch(&mut window, public_input_post_batch_for(batch));

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn anchor_only_output_requires_empty_prefix_checkpoint() {
    let inputs = happy_block_inputs();
    let mut backend_output = backend_output_for(&inputs);
    backend_output[2].transaction_state_checkpoints = Vec::new();
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output)]))).await;

    let status = server.prove(happy_window()).await;

    assert_eq!(status.code(), Code::Internal, "{status:?}");
    assert_eq!(
        status.message(),
        "validation backend returned invalid output"
    );
}

#[tokio::test]
async fn an_anchor_only_batch_rejects_a_different_empty_prefix() {
    let inputs = happy_block_inputs();
    let mut backend_output = backend_output_for(&inputs);
    backend_output[2].transaction_state_checkpoints =
        vec![pre_execution_checkpoint(B256::repeat_byte(0xee))];
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output)]))).await;

    let status = server.prove(happy_window()).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn an_anchor_only_batch_rejects_a_settling_transaction() {
    let server = TestServer::new(single_block_validator_with_execution_evidence(
        vec![true],
        vec![false],
    ))
    .await;

    let status = server.prove(single_non_system_transaction_window()).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn an_outbound_effect_without_an_observed_call_is_rejected() {
    let (batch, block_rlp, _user, _call_hash) = canonical_outbound_case();
    // The RLP still supplies the canonical [load, user] positions, but this
    // test backend intentionally supplies no receipt observation.
    let server =
        TestServer::new(inner(StubBackend::new(vec![Ok(outbound_backend_output())]))).await;

    let status = server
        .prove(single_block_settlement_window(batch, block_rlp))
        .await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn a_multi_block_outbound_effect_without_an_observed_call_is_rejected() {
    // The window closes on real block hashes, so the batch must claim the
    // blocks the fixture actually seals rather than arbitrary roots.
    let (window_pre, pre_settling_root, final_root) = window_endpoints(5, 6);
    let inputs = [
        AdmittedBlock::test(5, 0x04, 0x05),
        AdmittedBlock::test(6, 0x05, 0x06),
    ];
    let mut backend_output = backend_output_for(&inputs);
    backend_output[0].post_state_root = pre_settling_root;
    backend_output[1].post_state_root = final_root;
    backend_output[0].set_transaction_results_for_test(vec![true]);
    backend_output[1].set_transaction_results_for_test(vec![true]);
    backend_output[0]
        .settlement_evidence
        .set_system_sender_flags_for_test(vec![false]);
    backend_output[1]
        .settlement_evidence
        .set_system_sender_flags_for_test(vec![false]);
    backend_output[1].transaction_state_checkpoints = vec![
        pre_execution_checkpoint(empty_prefix_candidate()),
        checkpoint(0, final_root),
    ];
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output)]))).await;

    let mut window =
        two_block_transaction_window(non_system_transaction(), non_system_transaction());
    replace_post_batch(
        &mut window,
        public_input_post_batch_for(outbound_batch(window_pre, final_root)),
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn a_state_update_final_block_mismatch_is_rejected() {
    // The window closes on the settling block's own hash, so a window that
    // seals a block other than the one the batch claims is the mismatch.
    let mut blocks = happy_block_inputs();
    *blocks.last_mut().unwrap() = AdmittedBlock::test(7, 0x06, 0xee);
    let backend_output = backend_output_for(&blocks);
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output)]))).await;
    let mut window = happy_window();
    window.blocks.last_mut().unwrap().hash = vec![0xee; 32];

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn a_state_update_rollup_mismatch_is_rejected() {
    let inner = one_accepting_validator();
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut batch = anchor_batch();
    batch.entries[0].rollupUpdates[0].rollupId = 2;
    let mut window = happy_window();
    replace_post_batch(&mut window, public_input_post_batch_for(batch));

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn malformed_settling_block_rlp_after_backend_success_is_internal() {
    let server = TestServer::new(one_accepting_validator()).await;
    let mut window = happy_window();
    window.blocks.last_mut().unwrap().rlp = vec![0xff];

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::Internal, "{status:?}");
    assert_eq!(
        status.message(),
        "validation backend returned invalid output"
    );
}

#[tokio::test]
async fn distinct_reexecuted_roots_are_attested_when_the_anchor_matches() {
    // Re-executed state roots share nothing with the claimed chain: the anchor
    // matches because the window's endpoints are block hashes.
    let mut backend_output = backend_output_for(&happy_block_inputs());
    backend_output.last_mut().unwrap().post_state_root = B256::repeat_byte(0x12);
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output)]))).await;
    let mut window = happy_window();
    replace_post_batch(
        &mut window,
        public_input_post_batch_for_empty_blocks(anchor_batch_spanning(5, 7), 3),
    );

    let _response = server.attest(window).await;
}

#[tokio::test]
async fn a_matching_nondefault_rollup_identity_is_attested() {
    const ROLLUP_ID: u64 = 7;

    let server = TestServer::new(inner_with_rollup(
        StubBackend::new(vec![Ok(backend_output_for(&happy_block_inputs()))]),
        expected_rollup_id(ROLLUP_ID),
    ))
    .await;
    let mut window = happy_window();
    window.rollup_id = ROLLUP_ID;
    replace_post_batch(
        &mut window,
        public_input_post_batch_for_empty_blocks(anchor_batch_spanning_for(ROLLUP_ID, 5, 7), 3),
    );

    let _response = server.attest(window).await;
}

#[tokio::test]
async fn short_settling_statuses_are_an_invalid_backend_output() {
    let inner = single_block_validator_with_execution_evidence(Vec::new(), vec![false]);
    let server = TestServer::new(Arc::clone(&inner)).await;

    let status = server.prove(single_non_system_transaction_window()).await;

    assert_eq!(status.code(), Code::Internal, "{status:?}");
    assert_eq!(
        status.message(),
        "validation backend returned invalid output"
    );
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn a_reverted_system_transaction_is_failed_precondition_after_validation() {
    let inner = single_block_validator_with_execution_evidence(vec![false], vec![true]);
    let server = TestServer::new(Arc::clone(&inner)).await;

    let status = server.prove(single_system_transaction_window()).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn a_user_revert_passes_the_system_gate_before_effect_prefix_rejection() {
    let server = TestServer::new(single_block_validator_with_execution_evidence(
        vec![false],
        vec![false],
    ))
    .await;

    let status = server.prove(single_non_system_transaction_window()).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
}

#[tokio::test]
async fn an_intermediate_system_transaction_is_rejected() {
    let inner =
        two_block_validator_with_execution_evidence(vec![true], vec![true], Vec::new(), Vec::new());
    let server = TestServer::new(Arc::clone(&inner)).await;
    let window = TestWindow::new(
        5,
        6,
        vec![
            transaction_block_chunk(5, 0x04, 0x05, system_transaction()),
            block_chunk(6, 0x05, 0x06),
        ],
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn a_successful_system_transaction_reaches_the_effect_prefix_gate() {
    let server = TestServer::new(two_block_validator_with_execution_evidence(
        vec![false],
        vec![false],
        vec![true],
        vec![true],
    ))
    .await;
    let window = two_block_transaction_window(non_system_transaction(), system_transaction());

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
}

#[tokio::test]
async fn an_inbound_candidate_hidden_in_an_outbound_pair_is_rejected() {
    let (window_pre, _settling_pre, window_post) = window_endpoints(5, 5);
    let inputs = [AdmittedBlock::test(5, 0x04, 0x05)];
    let mut backend_output = backend_output_for(&inputs);
    backend_output[0].set_transaction_results_for_test(vec![true, true]);
    backend_output[0]
        .settlement_evidence
        .set_system_sender_flags_for_test(vec![true, false]);
    backend_output[0].transaction_state_checkpoints = vec![
        pre_execution_checkpoint(empty_prefix_candidate()),
        checkpoint(1, block_hash_of(5)),
    ];
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output)]))).await;
    let mut window = TestWindow::new(
        5,
        5,
        vec![transactions_block_chunk(
            5,
            0x04,
            0x05,
            vec![
                strict_inbound_transaction(U256::ZERO).0,
                non_system_transaction(),
            ],
        )],
    );
    replace_post_batch(
        &mut window,
        public_input_post_batch_for(outbound_batch(window_pre, window_post)),
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

#[tokio::test]
async fn a_static_entry_carrier_is_rejected() {
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output_for(
        &happy_block_inputs(),
    ))])))
    .await;
    let mut batch = anchor_batch();
    batch.staticEntries.push(Default::default());
    let mut window = happy_window();
    replace_post_batch(&mut window, public_input_post_batch_for(batch));

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
}

/// An L1 read is signed only if its sidecar rebuilds it, its pin is a settling
/// candidate and the replay returns what it claims.
#[tokio::test]
async fn an_l1_read_is_signed_only_as_replayed() {
    use eez_control_rpc::v1::{InboundReadFailure, ProveFailure};
    use eez_payload_codec::Action;
    type Mutate = fn(&mut eez_protocol::EvmBatch, &mut Vec<Vec<Action>>);
    let cases: [(&str, Mutate, Option<&str>); 9] = [
        ("replayed read", |_, _| {}, None),
        (
            "wrong return data",
            |batch, actions| {
                batch.staticEntries[0].returnData = Bytes::from_static(b"other");
                actions[0][0].return_data = b"other".to_vec();
            },
            Some("window validation rejected"),
        ),
        (
            "failed read",
            |batch, actions| {
                batch.staticEntries[0].success = false;
                actions[0][0].success = false;
            },
            Some("settlement validation rejected"),
        ),
        (
            "different call",
            |_, actions| actions[0][0].data = b"other".to_vec(),
            Some("settlement validation rejected"),
        ),
        (
            "unknown root",
            |batch, _| batch.staticEntries[0].expectedRoots[0].root = block_hash_of(6),
            Some("settlement validation rejected"),
        ),
        (
            "root of another rollup",
            |batch, _| batch.staticEntries[0].expectedRoots[0].rollupId = 2,
            Some("settlement validation rejected"),
        ),
        (
            "no expected root",
            |batch, _| batch.staticEntries[0].expectedRoots.clear(),
            Some("settlement validation rejected"),
        ),
        (
            "missing sidecar",
            |_, actions| actions.clear(),
            Some("settlement validation rejected"),
        ),
        (
            "unclaimed sidecar",
            |batch, _| batch.staticEntries.clear(),
            Some("settlement validation rejected"),
        ),
    ];
    for (name, mutate, rejection) in cases {
        let action = Action {
            source_rollup_id: 0,
            target_rollup_id: 1,
            source_address: [0x11; 20],
            target_address: [0x22; 20],
            value: [0; 32],
            is_static: true,
            gas: 0,
            data: b"echo".to_vec(),
            success: true,
            return_data: b"echo".to_vec(),
        };
        let mut read = eez_protocol::entries::manifest::static_entry_from_action(
            &action,
            eez_protocol::RollupId(1),
        )
        .unwrap();
        read.expectedRoots = vec![eez_protocol::abi::ExpectedRootPerRollupSol {
            rollupId: 1,
            root: block_hash_of(7),
        }];
        let mut batch = anchor_batch_spanning(5, 7);
        batch.staticEntries.push(read);
        let mut actions = vec![vec![action]];
        mutate(&mut batch, &mut actions);
        let span = vec![eez_payload_codec::SpanBlock::default(); 3];
        batch.callData = eez_payload_codec::encode_container(1, &span, &actions)
            .unwrap()
            .into();
        let expected_hash = recompute_test_public_inputs_hash(&batch);
        let read_hash = batch
            .staticEntries
            .first()
            .map(|entry| keccak256(entry.abi_encode()));
        let mut window = happy_window();
        replace_post_batch(&mut window, public_input_post_batch_for(batch));
        let server = TestServer::new(one_accepting_validator()).await;

        match rejection {
            None => assert_attestation(
                &server.attest(window).await,
                expected_hash,
                test_attester().address(),
            ),
            Some(message) => {
                let status = server.prove(window).await;
                assert_eq!(
                    status.code(),
                    Code::FailedPrecondition,
                    "{name}: {status:?}"
                );
                assert_eq!(status.message(), message, "{name}");
                // Only a failed replay names the read to remove.
                let failure = (!status.details().is_empty())
                    .then(|| eez_control_rpc::decode_prove_failure(status.details()).unwrap());
                let expected = (name == "wrong return data").then(|| ProveFailure {
                    actionable_failure: Some(prove_failure::ActionableFailure::InboundRead(
                        InboundReadFailure {
                            static_entry_index: 0,
                            static_entry_hash: read_hash.unwrap().to_vec(),
                        },
                    )),
                });
                assert_eq!(failure, expected, "{name}");
            }
        }
    }
}

#[tokio::test]
async fn invalid_public_input_structure_is_failed_precondition_after_validation() {
    let inner = inner(StubBackend::new(vec![Ok(backend_output_for(
        &happy_block_inputs(),
    ))]));
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut batch = anchor_batch();
    batch.proofSystems.clear();
    let mut window = happy_window();
    replace_post_batch(&mut window, public_input_post_batch_for(batch));

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn a_batch_for_a_different_proof_system_is_rejected() {
    let inner = one_accepting_validator();
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut batch = anchor_batch();
    batch.proofSystems[0] = address!("00000000000000000000000000000000000000bb");
    let mut window = happy_window();
    replace_post_batch(
        &mut window,
        public_input_post_batch_for_empty_blocks(batch, 3),
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

/// The current proof signer supports exactly one configured proof system.
#[tokio::test]
async fn rejects_batch_with_more_than_one_proof_system() {
    let inner = one_accepting_validator();
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut batch = anchor_batch();
    batch
        .proofSystems
        .push(address!("00000000000000000000000000000000000000bb"));
    let mut window = happy_window();
    replace_post_batch(
        &mut window,
        public_input_post_batch_for_empty_blocks(batch, 3),
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

/// Block-number-bound public inputs remain disabled until the signer has an
/// authenticated L1 block oracle.
#[tokio::test]
async fn rejects_block_number_bound_batch_without_l1_oracle() {
    let inner = one_accepting_validator();
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut batch = anchor_batch();
    batch.blockNumber = 7;
    let mut window = happy_window();
    replace_post_batch(
        &mut window,
        public_input_post_batch_for_empty_blocks(batch, 3),
    );

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "settlement validation rejected");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn malformed_settlement_calldata_is_rejected_after_validation() {
    let inner = one_accepting_validator();
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut window = happy_window();
    window.settlement.abi_calldata = vec![0xde, 0xad, 0xbe, 0xef];

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert_eq!(status.message(), "invalid PostBatch calldata");
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn malformed_or_trailing_da_payload_is_an_invalid_argument() {
    let backend_outputs = vec![
        Ok(backend_output_for(&happy_block_inputs())),
        Ok(backend_output_for(&happy_block_inputs())),
    ];
    let inner = inner(StubBackend::new(backend_outputs));
    let server = TestServer::new(Arc::clone(&inner)).await;
    let mut trailing = settlement::encode_da_payload(&vec![Vec::new(); 3], &[]);
    trailing.push(0xff);

    for payload in [vec![0x00], trailing] {
        let mut batch = anchor_batch_spanning(5, 7);
        batch.callData = payload.into();
        let mut window = happy_window();
        replace_post_batch(&mut window, public_input_post_batch_for(batch));

        let status = server.prove(window).await;

        assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
        assert_eq!(status.message(), "invalid batch callData");
    }
    assert_eq!(inner.backend.remaining_test_actions().unwrap(), 0);
}

#[tokio::test]
async fn validator_rejection_precedes_settlement_decoding() {
    let server = TestServer::new(inner(StubBackend::new(vec![Err(
        "re-execution mismatch".to_owned()
    )])))
    .await;
    let mut window = happy_window();
    window.settlement.abi_calldata.clear();

    let status = server.prove(window).await;

    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "window validation rejected");
}

#[tokio::test]
async fn invalid_backend_outputs_are_internal_errors() {
    let server = TestServer::new(inner(StubBackend::new(vec![Ok(backend_output_for(&[]))]))).await;

    let status = server.prove(happy_window()).await;
    assert_eq!(status.code(), Code::Internal, "{status:?}");
    assert_eq!(
        status.message(),
        "validation backend returned invalid output"
    );
}

#[tokio::test]
async fn the_validator_is_consulted_and_its_rejection_refuses() {
    let inner = inner(StubBackend::new(vec![
        Ok(backend_output_for(&happy_block_inputs())),
        Err("re-execution mismatch".to_owned()),
    ]));
    let server = TestServer::new(Arc::clone(&inner)).await;

    // First window: the stub accepts and the service attests.
    let _response = server.attest(happy_window()).await;

    // Second window: the stub rejects with a stable, redacted status.
    let status = server.prove(happy_window()).await;
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(status.message(), "window validation rejected");

    assert_eq!(
        inner.backend.remaining_test_actions(),
        Some(0),
        "both windows reached the backend"
    );
}
