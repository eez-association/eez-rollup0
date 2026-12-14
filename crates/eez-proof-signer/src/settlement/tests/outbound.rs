use super::*;

#[test]
fn only_positioned_outbound_observation_failures_identify_a_user_transaction() {
    assert_eq!(
        OutboundEffectError::MissingObservation {
            entry_index: 1,
            transaction_index: 3,
        }
        .poisoned_transaction_index(),
        Some(3)
    );
    assert_eq!(
        OutboundEffectError::UnexpectedObservation {
            transaction_index: 2,
            receipt_log_index: 0,
        }
        .poisoned_transaction_index(),
        None
    );
    assert_eq!(
        OutboundEffectError::NonCanonicalReturnData { entry_index: 1 }.poisoned_transaction_index(),
        None
    );
    assert_eq!(
        OutboundEffectError::CallHashMismatch {
            entry_index: 1,
            transaction_index: 3,
            recomputed: B256::ZERO,
            observed: B256::repeat_byte(0x22),
        }
        .poisoned_transaction_index(),
        None
    );
}

fn refresh_outbound_rolling_hash(entry: &mut ExecutionEntrySol) {
    let [update] = entry.rollupUpdates.as_slice() else {
        panic!("outbound fixture must contain one state update");
    };
    let [call] = entry.l2ToL1Calls.as_slice() else {
        panic!("outbound fixture must contain one call");
    };
    let call_hash = eez_protocol::common_cross_chain_call_hash(CallHashInput {
        call_mode: eez_protocol::CallMode::from_is_static(call.isStatic),
        source_address: call.sourceAddress,
        source_rollup_id: RollupId(call.sourceRollupId),
        target_address: call.targetAddress,
        target_rollup_id: RollupId::MAINNET,
        value: call.value,
        data: &call.data,
    });
    let mut rolling_hash = eez_protocol::rolling_hash::EntryRollingHash::seed_for_l1(
        [(update.rollupId, update.currentRoot)],
        entry.proxyEntryHash,
    );
    rolling_hash.call_begin(call_hash);
    rolling_hash.call_end(entry.success, &entry.returnData);
    entry.rollingHash = rolling_hash.current();
}

#[test]
fn outbound_event_and_l1_rolling_hash_share_the_zero_gas_identity() {
    let batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let entry = &batch.entries[1];
    let call = &entry.l2ToL1Calls[0];
    let input = CallHashInput {
        call_mode: CallMode::Mutable,
        source_address: call.sourceAddress,
        source_rollup_id: RollupId(call.sourceRollupId),
        target_address: call.targetAddress,
        target_rollup_id: RollupId::MAINNET,
        value: call.value,
        data: &call.data,
    };
    let event_hash = eez_protocol::l2_outbound_call_hash(input, 0);
    let l1_call_hash = eez_protocol::common_cross_chain_call_hash(input);

    assert_eq!(event_hash, l1_call_hash);
    let mut expected_rolling = eez_protocol::rolling_hash::EntryRollingHash::seed_for_l1(
        [(
            entry.rollupUpdates[0].rollupId,
            entry.rollupUpdates[0].currentRoot,
        )],
        entry.proxyEntryHash,
    );
    expected_rolling.call_begin(event_hash);
    expected_rolling.call_end(entry.success, &entry.returnData);
    assert_eq!(entry.rollingHash, expected_rolling.current());
}

#[test]
fn outbound_events_bind_by_transaction_and_preserve_duplicate_hashes() {
    let mut batch = effect_batch(
        &[B256::ZERO; 4],
        &[ClaimedEntryShape::Outbound, ClaimedEntryShape::Outbound],
    );
    batch.entries[1].l2ToL1Calls[0].data = Bytes::from_static(&[0x01]);
    batch.entries[2].l2ToL1Calls[0].data = Bytes::from_static(&[0x02]);
    refresh_outbound_rolling_hash(&mut batch.entries[1]);
    refresh_outbound_rolling_hash(&mut batch.entries[2]);
    let mut settling = settling_with_outbound_pairs(2);
    *settling.outbound_event_candidates_mut_for_test() = vec![
        observed_outbound_call(1, 0, &batch.entries[1].l2ToL1Calls[0]),
        observed_outbound_call(3, 0, &batch.entries[2].l2ToL1Calls[0]),
    ];
    let plan = effect_plan(&batch, &settling);
    let authorized = authorize_outbound_effects(&plan).unwrap();
    for binding in authorized.iter() {
        let da_entry = binding.derived_da_entry(0, &Bytes::new()).unwrap();
        assert!(da_entry.rollupUpdates.is_empty());
        assert_eq!(da_entry.rollingHash, B256::ZERO);
        assert_eq!(binding.bind_return_data(&[Bytes::new()]), Ok(()));
    }

    let duplicate_batch = effect_batch(
        &[B256::ZERO; 4],
        &[ClaimedEntryShape::Outbound, ClaimedEntryShape::Outbound],
    );
    let call = &duplicate_batch.entries[1].l2ToL1Calls[0];
    let mut duplicates = settling_with_outbound_pairs(2);
    *duplicates.outbound_event_candidates_mut_for_test() = vec![
        observed_outbound_call(1, 0, call),
        observed_outbound_call(3, 0, call),
    ];
    let duplicate_plan = effect_plan(&duplicate_batch, &duplicates);
    assert!(authorize_outbound_effects(&duplicate_plan).is_ok());

    let mut reordered = settling_with_outbound_pairs(2);
    *reordered.outbound_event_candidates_mut_for_test() = vec![
        observed_outbound_call(1, 0, &batch.entries[2].l2ToL1Calls[0]),
        observed_outbound_call(3, 0, &batch.entries[1].l2ToL1Calls[0]),
    ];
    let reordered_plan = effect_plan(&batch, &reordered);
    assert!(matches!(
        authorize_outbound_effects(&reordered_plan),
        Err(OutboundEffectError::CallHashMismatch {
            entry_index: 1,
            transaction_index: 1,
            ..
        })
    ));
}

#[test]
fn outbound_bindings_require_a_preceding_load_and_outbound_first_order() {
    let outbound_batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let mut missing_load = settling_with_system_flags(vec![false]);
    missing_load
        .outbound_event_candidates_mut_for_test()
        .push(observed_outbound_call(
            0,
            0,
            &outbound_batch.entries[1].l2ToL1Calls[0],
        ));
    let missing_load_plan = effect_plan(&outbound_batch, &missing_load);
    assert_eq!(
        authorize_outbound_effects(&missing_load_plan).err(),
        Some(OutboundEffectError::MissingPrecedingSystemTransaction {
            entry_index: 1,
            transaction_index: 0,
        })
    );

    let mixed_batch = effect_batch(
        &[B256::ZERO; 4],
        &[ClaimedEntryShape::Inbound, ClaimedEntryShape::Outbound],
    );
    let mut inbound_first = settling_with_system_flags(vec![true, true, false]);
    inbound_first
        .outbound_event_candidates_mut_for_test()
        .push(observed_outbound_call(
            2,
            0,
            &mixed_batch.entries[2].l2ToL1Calls[0],
        ));
    let inbound_first_plan = effect_plan(&mixed_batch, &inbound_first);
    assert_eq!(
        authorize_outbound_effects(&inbound_first_plan).err(),
        Some(OutboundEffectError::NonCanonicalEffectOrder {
            entry_index: 2,
            transaction_index: 2,
        })
    );
}

#[test]
fn outbound_events_reject_missing_extra_multiple_and_malformed_observations() {
    let outbound_batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let call = &outbound_batch.entries[1].l2ToL1Calls[0];

    let missing = settling_with_outbound_pairs(1);
    let missing_plan = effect_plan(&outbound_batch, &missing);
    assert_eq!(
        authorize_outbound_effects(&missing_plan).err(),
        Some(OutboundEffectError::MissingObservation {
            entry_index: 1,
            transaction_index: 1,
        })
    );

    let mut malformed = settling_with_outbound_pairs(1);
    malformed
        .outbound_event_candidates_mut_for_test()
        .push(OutboundEventObservation::malformed_for_test(1, 3));
    let malformed_plan = effect_plan(&outbound_batch, &malformed);
    assert_eq!(
        authorize_outbound_effects(&malformed_plan).err(),
        Some(OutboundEffectError::MalformedObservation {
            transaction_index: 1,
            receipt_log_index: 3,
        })
    );

    let observation = observed_outbound_call(1, 0, call);
    let decoded_event = observation.decoded_event().unwrap();
    let mut multiple = settling_with_outbound_pairs(1);
    *multiple.outbound_event_candidates_mut_for_test() = vec![
        observation,
        OutboundEventObservation::decoded_for_test(
            observation.transaction_index(),
            1,
            decoded_event.call_hash(),
            decoded_event.call_gas(),
        ),
    ];
    let multiple_plan = effect_plan(&outbound_batch, &multiple);
    assert_eq!(
        authorize_outbound_effects(&multiple_plan).err(),
        Some(OutboundEffectError::UnexpectedObservation {
            transaction_index: 1,
            receipt_log_index: 1,
        })
    );

    let mut extra = settling_with_outbound_pairs(1);
    *extra.outbound_event_candidates_mut_for_test() = vec![
        observation,
        OutboundEventObservation::decoded_for_test(
            2,
            0,
            decoded_event.call_hash(),
            decoded_event.call_gas(),
        ),
    ];
    let extra_plan = effect_plan(&outbound_batch, &extra);
    assert_eq!(
        authorize_outbound_effects(&extra_plan).err(),
        Some(OutboundEffectError::UnexpectedObservation {
            transaction_index: 2,
            receipt_log_index: 0,
        })
    );

    // The system/user pair makes transaction 1 the outbound effect position;
    // an otherwise matching event from the preceding transaction cannot be
    // reassociated with it.
    let mut early = settling_with_system_flags(vec![true, false]);
    early
        .outbound_event_candidates_mut_for_test()
        .push(observed_outbound_call(0, 0, call));
    let early_plan = effect_plan(&outbound_batch, &early);
    assert_eq!(
        authorize_outbound_effects(&early_plan).err(),
        Some(OutboundEffectError::UnexpectedObservation {
            transaction_index: 0,
            receipt_log_index: 0,
        })
    );

    let inbound_batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Inbound]);
    let mut inbound = settling_with_system_flags(vec![true]);
    inbound
        .outbound_event_candidates_mut_for_test()
        .push(observation);
    let inbound_plan = effect_plan(&inbound_batch, &inbound);
    assert_eq!(
        authorize_outbound_effects(&inbound_plan).err(),
        Some(OutboundEffectError::UnexpectedObservation {
            transaction_index: 1,
            receipt_log_index: 0,
        })
    );
}

#[test]
fn outbound_events_reject_nonzero_manager_entry_gas() {
    let batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let call = &batch.entries[1].l2ToL1Calls[0];
    let call_gas = 1;
    let mut settling = settling_with_outbound_pairs(1);
    settling
        .outbound_event_candidates_mut_for_test()
        .push(observed_outbound_call_with_gas(1, 2, call, call_gas));

    assert_eq!(
        authorize_outbound_effects(&effect_plan(&batch, &settling)).err(),
        Some(OutboundEffectError::UnsupportedCallGas {
            transaction_index: 1,
            receipt_log_index: 2,
            actual: call_gas,
        })
    );
}

#[test]
fn outbound_events_bind_the_single_call_and_expected_rollup() {
    let valid = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let observation = observed_outbound_call(1, 0, &valid.entries[1].l2ToL1Calls[0]);

    let verify = |batch: &CanonicalPostBatch| {
        let mut settling = settling_with_outbound_pairs(1);
        settling
            .outbound_event_candidates_mut_for_test()
            .push(observation);
        let plan = effect_plan(batch, &settling);
        authorize_outbound_effects(&plan).err()
    };

    let mut wrong_destination = valid.clone();
    wrong_destination.entries[1].destinationRollupId = 2;
    assert_eq!(
        verify(&wrong_destination),
        Some(OutboundEffectError::DestinationRollupMismatch {
            entry_index: 1,
            expected: 1,
            actual: 2,
        })
    );

    let mut wrong_source = valid.clone();
    wrong_source.entries[1].l2ToL1Calls[0].sourceRollupId = 2;
    assert_eq!(
        verify(&wrong_source),
        Some(OutboundEffectError::SourceRollupMismatch {
            entry_index: 1,
            expected: 1,
            actual: 2,
        })
    );

    let hash_mutations: [fn(&mut L2ToL1CallSol); 4] = [
        |call| call.targetAddress = Address::repeat_byte(0xcc),
        |call| call.value = U256::from(8),
        |call| call.data = Bytes::from_static(&[0xff]),
        |call| call.sourceAddress = Address::repeat_byte(0xdd),
    ];
    for mutate in hash_mutations {
        let mut wrong_call = valid.clone();
        mutate(&mut wrong_call.entries[1].l2ToL1Calls[0]);
        assert!(matches!(
            verify(&wrong_call),
            Some(OutboundEffectError::CallHashMismatch {
                entry_index: 1,
                transaction_index: 1,
                ..
            })
        ));
    }
}

#[test]
fn outbound_effect_prefix_rejects_unsupported_target_shapes() {
    let valid = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let settling = settling_with_outbound_pairs(1);
    let checkpoints = [checkpoint(1, B256::ZERO)];
    let shape_mutations: [fn(&mut ExecutionEntrySol); 4] = [
        |entry| entry.success = false,
        (|entry| {
            entry.expectedL1ToL2Calls.push(expected_call());
        }),
        |entry| entry.l2ToL1Calls[0].revertNextNCalls = 1,
        |entry| entry.l2ToL1Calls[0].gas = 1,
    ];
    for mutate in shape_mutations {
        let mut batch = valid.clone();
        mutate(&mut batch.entries[1]);
        assert_eq!(
            verify_effect_prefix(&batch, B256::ZERO, &checkpoints, &settling).err(),
            Some(EffectPrefixError::InvalidEntry { entry_index: 1 })
        );
    }
}

#[test]
fn a_static_outbound_read_binds_without_an_event() {
    let return_data = Bytes::from_static(&[0xca, 0xfe]);
    let mut batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    batch.entries[1].l2ToL1Calls[0].isStatic = true;
    batch.entries[1].returnData = return_data.clone();
    refresh_outbound_rolling_hash(&mut batch.entries[1]);
    batch.entries[1].returnData = Bytes::new();

    let settling = settling_with_outbound_pairs(1);
    let authorized = authorize_outbound_effects(&effect_plan(&batch, &settling)).unwrap();
    let binding = authorized.iter().next().unwrap();
    assert_eq!(
        binding.bind_return_data(std::slice::from_ref(&return_data)),
        Ok(())
    );
    assert!(binding.bind_return_data(&[Bytes::new()]).is_err());

    let mut with_event = settling_with_outbound_pairs(1);
    with_event
        .outbound_event_candidates_mut_for_test()
        .push(observed_outbound_call(
            1,
            0,
            &batch.entries[1].l2ToL1Calls[0],
        ));
    assert!(matches!(
        authorize_outbound_effects(&effect_plan(&batch, &with_event)),
        Err(OutboundEffectError::UnexpectedObservation {
            transaction_index: 1,
            ..
        })
    ));

    let mut value_bearing = batch;
    value_bearing.entries[1].l2ToL1Calls[0].value = U256::from(1);
    value_bearing.entries[1].rollupUpdates[0].etherDelta = -alloy_primitives::aliases::I192::ONE;
    assert_eq!(
        authorize_outbound_effects(&effect_plan(&value_bearing, &settling)).err(),
        Some(OutboundEffectError::StaticCallWithValue { entry_index: 1 })
    );
}

#[test]
fn outbound_l1_rolling_hash_is_closed_by_the_da_return_data() {
    let return_data = Bytes::from_static(&[0xca, 0xfe]);
    let mut batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    batch.entries[1].returnData = return_data.clone();
    refresh_outbound_rolling_hash(&mut batch.entries[1]);
    batch.entries[1].returnData = Bytes::new();
    let authorize = |batch: &CanonicalPostBatch| {
        let mut settling = settling_with_outbound_pairs(1);
        settling
            .outbound_event_candidates_mut_for_test()
            .push(observed_outbound_call(
                1,
                0,
                &batch.entries[1].l2ToL1Calls[0],
            ));
        let plan = effect_plan(batch, &settling);
        authorize_outbound_effects(&plan).unwrap()
    };

    let authorized = authorize(&batch);
    let binding = authorized.iter().next().unwrap();
    assert_eq!(
        binding.bind_return_data(std::slice::from_ref(&return_data)),
        Ok(())
    );
    assert_eq!(
        binding
            .derived_da_entry(0, &return_data)
            .unwrap()
            .returnData,
        return_data
    );
    assert!(binding.bind_return_data(&[Bytes::new()]).is_err());
    assert!(
        binding
            .bind_return_data(&[Bytes::from_static(&[0xbe, 0xef])])
            .is_err()
    );

    let mut wrong_rolling_hash = batch;
    wrong_rolling_hash.entries[1].rollingHash = B256::repeat_byte(2);
    let authorized = authorize(&wrong_rolling_hash);
    let binding = authorized.iter().next().unwrap();
    assert!(
        binding
            .bind_return_data(std::slice::from_ref(&return_data))
            .is_err()
    );
}

/// One user transaction's sibling calls settle as one entry: each call binds
/// the event at its own position and passes the per-call checks, the entry
/// releases the calls' summed value, and the DA closes the rolling hash with
/// each call's own result, in order.
#[test]
fn outbound_sibling_calls_bind_ordered_events_and_their_own_results() {
    use alloy_primitives::aliases::I192;

    let mut batch = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let mut sibling = batch.entries[1].l2ToL1Calls[0].clone();
    sibling.data = Bytes::from_static(&[0x02]);
    batch.entries[1].l2ToL1Calls.push(sibling);
    let results = [Bytes::from_static(&[0x01]), Bytes::from_static(&[0x02])];
    let update = &batch.entries[1].rollupUpdates[0];
    let mut rolling_hash = eez_protocol::rolling_hash::EntryRollingHash::seed_for_l1(
        [(update.rollupId, update.currentRoot)],
        B256::ZERO,
    );
    for (call, result) in batch.entries[1].l2ToL1Calls.iter().zip(&results) {
        rolling_hash.call_begin(eez_protocol::common_cross_chain_call_hash(CallHashInput {
            call_mode: CallMode::Mutable,
            source_address: call.sourceAddress,
            source_rollup_id: RollupId(call.sourceRollupId),
            target_address: call.targetAddress,
            target_rollup_id: RollupId::MAINNET,
            value: call.value,
            data: &call.data,
        }));
        rolling_hash.call_end(true, result);
    }
    batch.entries[1].rollingHash = rolling_hash.current();
    let calls = batch.entries[1].l2ToL1Calls.clone();
    let authorize = |batch: &CanonicalPostBatch, events: &[&L2ToL1CallSol]| {
        let mut settling = settling_with_outbound_pairs(1);
        *settling.outbound_event_candidates_mut_for_test() = events
            .iter()
            .enumerate()
            .map(|(log, call)| observed_outbound_call(1, log, call))
            .collect();
        authorize_outbound_effects(&effect_plan(batch, &settling))
    };
    // A mutated batch, each call observed in order.
    let check = |batch: &CanonicalPostBatch| {
        let calls = batch.entries[1].l2ToL1Calls.iter().collect::<Vec<_>>();
        authorize(batch, &calls).err()
    };

    let authorized = authorize(&batch, &[&calls[0], &calls[1]]).unwrap();
    let binding = authorized.iter().next().unwrap();
    assert_eq!(binding.call_count(), 2);
    assert_eq!(binding.bind_return_data(&results), Ok(()));
    let swapped = [results[1].clone(), results[0].clone()];
    assert!(binding.bind_return_data(&swapped).is_err());
    assert!(binding.bind_return_data(&results[..1]).is_err());
    let second = binding.derived_da_entry(1, &results[1]).unwrap();
    assert_eq!(second.l2ToL1Calls.len(), 1);
    assert_eq!(second.l2ToL1Calls[0].data, calls[1].data);
    assert_eq!(second.returnData, results[1]);
    assert!(binding.derived_da_entry(2, &results[0]).is_none());

    assert_eq!(
        authorize(&batch, &[&calls[0]]).err(),
        Some(OutboundEffectError::MissingObservation {
            entry_index: 1,
            transaction_index: 1,
        })
    );
    assert_eq!(
        authorize(&batch, &[&calls[0], &calls[1], &calls[1]]).err(),
        Some(OutboundEffectError::UnexpectedObservation {
            transaction_index: 1,
            receipt_log_index: 2,
        })
    );
    assert!(matches!(
        authorize(&batch, &[&calls[1], &calls[0]]),
        Err(OutboundEffectError::CallHashMismatch {
            entry_index: 1,
            transaction_index: 1,
            ..
        })
    ));

    // The delta covers every call; a sum of in-range values can leave range,
    // and an overflowing sum saturates out of range.
    let neg = |value: u64| -I192::try_from(value).unwrap();
    let half = U256::from(1) << 190;
    for (first, second, delta, expected) in [
        (U256::from(5), U256::from(7), neg(12), None),
        (
            U256::from(5),
            U256::from(7),
            neg(5),
            Some(OutboundEffectError::EtherDeltaMismatch {
                entry_index: 1,
                expected: neg(12),
                actual: neg(5),
            }),
        ),
        (
            half,
            half,
            I192::ZERO,
            Some(OutboundEffectError::ValueOutOfRange {
                entry_index: 1,
                value: U256::from(1) << 191,
            }),
        ),
        (
            U256::MAX,
            U256::from(1),
            I192::ZERO,
            Some(OutboundEffectError::ValueOutOfRange {
                entry_index: 1,
                value: U256::MAX,
            }),
        ),
    ] {
        let mut valued = batch.clone();
        valued.entries[1].l2ToL1Calls[0].value = first;
        valued.entries[1].l2ToL1Calls[1].value = second;
        valued.entries[1].rollupUpdates[0].etherDelta = delta;
        assert_eq!(check(&valued), expected);
    }

    // The second call is checked too, not only the first.
    let mut reserved_second = batch.clone();
    reserved_second.entries[1].l2ToL1Calls[1].sourceAddress = TEST_SYSTEM_ADDRESS;
    assert_eq!(
        check(&reserved_second),
        Some(OutboundEffectError::ReservedSourceAddress { entry_index: 1 })
    );
    let mut wrong_second_source = batch.clone();
    wrong_second_source.entries[1].l2ToL1Calls[1].sourceRollupId = 2;
    assert_eq!(
        check(&wrong_second_source),
        Some(OutboundEffectError::SourceRollupMismatch {
            entry_index: 1,
            expected: 1,
            actual: 2,
        })
    );
}

#[test]
fn outbound_effects_require_a_successful_outcome_and_exact_value_accounting() {
    let valid = effect_batch(&[B256::ZERO; 3], &[ClaimedEntryShape::Outbound]);
    let verify = |batch: &CanonicalPostBatch| {
        let mut settling = settling_with_outbound_pairs(1);
        settling
            .outbound_event_candidates_mut_for_test()
            .push(observed_outbound_call(
                1,
                0,
                &batch.entries[1].l2ToL1Calls[0],
            ));
        let plan = effect_plan(batch, &settling);
        authorize_outbound_effects(&plan).err()
    };

    let mut noncanonical_return_data = valid.clone();
    noncanonical_return_data.entries[1].returnData = Bytes::from_static(&[0xca, 0xfe]);
    assert_eq!(
        verify(&noncanonical_return_data),
        Some(OutboundEffectError::NonCanonicalReturnData { entry_index: 1 })
    );

    let mut wrong_delta = valid.clone();
    wrong_delta.entries[1].rollupUpdates[0].etherDelta = alloy_primitives::aliases::I192::ONE;
    assert_eq!(
        verify(&wrong_delta),
        Some(OutboundEffectError::EtherDeltaMismatch {
            entry_index: 1,
            expected: alloy_primitives::aliases::I192::ZERO,
            actual: alloy_primitives::aliases::I192::ONE,
        })
    );

    for value in [U256::from(1), (U256::from(1) << 191) - U256::from(1)] {
        let mut value_bearing = valid.clone();
        value_bearing.entries[1].l2ToL1Calls[0].value = value;
        value_bearing.entries[1].rollupUpdates[0].etherDelta =
            -eez_protocol::abi::u256_to_i192(value).unwrap();
        refresh_outbound_rolling_hash(&mut value_bearing.entries[1]);
        assert_eq!(verify(&value_bearing), None);

        value_bearing.entries[1].rollupUpdates[0].etherDelta +=
            alloy_primitives::aliases::I192::ONE;
        assert_eq!(
            verify(&value_bearing),
            Some(OutboundEffectError::EtherDeltaMismatch {
                entry_index: 1,
                expected: -eez_protocol::abi::u256_to_i192(value).unwrap(),
                actual: -eez_protocol::abi::u256_to_i192(value).unwrap()
                    + alloy_primitives::aliases::I192::ONE,
            })
        );
    }

    for value in [U256::from(1) << 191, U256::MAX] {
        let mut out_of_range = valid.clone();
        out_of_range.entries[1].l2ToL1Calls[0].value = value;
        refresh_outbound_rolling_hash(&mut out_of_range.entries[1]);
        assert_eq!(
            verify(&out_of_range),
            Some(OutboundEffectError::ValueOutOfRange {
                entry_index: 1,
                value,
            })
        );
    }

    let mut reserved_source = valid;
    reserved_source.entries[1].l2ToL1Calls[0].sourceAddress = TEST_SYSTEM_ADDRESS;
    refresh_outbound_rolling_hash(&mut reserved_source.entries[1]);
    assert_eq!(
        verify(&reserved_source),
        Some(OutboundEffectError::ReservedSourceAddress { entry_index: 1 })
    );

    let mut settling = settling_with_outbound_pairs(1);
    settling
        .outbound_event_candidates_mut_for_test()
        .push(observed_outbound_call(
            1,
            0,
            &reserved_source.entries[1].l2ToL1Calls[0],
        ));
    let plan = effect_plan(&reserved_source, &settling);
    assert!(
        authorize_outbound_effects_for_rollup(
            &plan,
            expected_rollup_id(),
            Address::repeat_byte(0xbb),
        )
        .is_ok()
    );
}
