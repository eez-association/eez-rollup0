//! Outbound event binding and settlement-effect authorization.

use std::num::NonZeroU64;

use alloy_primitives::{Address, B256, Bytes, U256};
use eez_protocol::abi::ExecutionEntrySol;
use eez_protocol::rolling_hash::EntryRollingHash;
use eez_protocol::{CallHashInput, CallMode, RollupId, l2_outbound_call_hash};
use thiserror::Error;

use super::effect_binding::{BoundEffect, BoundEffectSequence, EffectKind};
use crate::validate::OutboundEventObservation;

#[derive(Debug, Error, PartialEq, Eq)]
pub(crate) enum OutboundEffectError {
    #[error(
        "outbound effect entry {entry_index} at transaction {transaction_index} is not immediately preceded by a system transaction"
    )]
    MissingPrecedingSystemTransaction {
        entry_index: usize,
        transaction_index: usize,
    },
    #[error(
        "outbound effect entry {entry_index} at transaction {transaction_index} follows an inbound effect"
    )]
    NonCanonicalEffectOrder {
        entry_index: usize,
        transaction_index: usize,
    },
    #[error(
        "outbound effect entry {entry_index} at transaction {transaction_index} has no matching event"
    )]
    MissingObservation {
        entry_index: usize,
        transaction_index: usize,
    },
    #[error(
        "outbound event at transaction {transaction_index}, receipt log {receipt_log_index}, has no matching effect"
    )]
    UnexpectedObservation {
        transaction_index: usize,
        receipt_log_index: usize,
    },
    #[error(
        "outbound event at transaction {transaction_index}, receipt log {receipt_log_index}, is malformed"
    )]
    MalformedObservation {
        transaction_index: usize,
        receipt_log_index: usize,
    },
    #[error(
        "outbound event at transaction {transaction_index}, receipt log {receipt_log_index}, uses callGas {actual}; expected 0"
    )]
    UnsupportedCallGas {
        transaction_index: usize,
        receipt_log_index: usize,
        actual: u64,
    },
    #[error("outbound entry {entry_index} targets rollup {actual}; expected rollup {expected}")]
    DestinationRollupMismatch {
        entry_index: usize,
        expected: u64,
        actual: u64,
    },
    #[error(
        "outbound entry {entry_index} call has source rollup {actual}; expected rollup {expected}"
    )]
    SourceRollupMismatch {
        entry_index: usize,
        expected: u64,
        actual: u64,
    },
    #[error(
        "outbound entry {entry_index} recomputes call hash {recomputed}; transaction {transaction_index} emitted {observed}"
    )]
    CallHashMismatch {
        entry_index: usize,
        transaction_index: usize,
        recomputed: B256,
        observed: B256,
    },
    #[error("outbound entry {entry_index} has non-empty return data")]
    NonCanonicalReturnData { entry_index: usize },
    #[error("outbound entry {entry_index} is a static call carrying value")]
    StaticCallWithValue { entry_index: usize },
    #[error("outbound entry {entry_index} uses the reserved system account as its source")]
    ReservedSourceAddress { entry_index: usize },
    #[error("outbound entry {entry_index} value {value} exceeds the non-negative int192 range")]
    ValueOutOfRange { entry_index: usize, value: U256 },
    #[error(
        "outbound entry {entry_index} has ether delta {actual}; expected released value delta {expected}"
    )]
    EtherDeltaMismatch {
        entry_index: usize,
        expected: alloy_primitives::aliases::I192,
        actual: alloy_primitives::aliases::I192,
    },
}

impl OutboundEffectError {
    /// Return the user transaction responsible for an execution observation
    /// failure. Structural and claim-only mismatches are not eviction hints.
    pub(crate) const fn poisoned_transaction_index(&self) -> Option<usize> {
        match self {
            Self::MissingObservation {
                transaction_index, ..
            }
            | Self::MalformedObservation {
                transaction_index, ..
            }
            | Self::UnsupportedCallGas {
                transaction_index, ..
            } => Some(*transaction_index),
            Self::MissingPrecedingSystemTransaction { .. }
            | Self::NonCanonicalEffectOrder { .. }
            | Self::UnexpectedObservation { .. }
            | Self::DestinationRollupMismatch { .. }
            | Self::SourceRollupMismatch { .. }
            | Self::CallHashMismatch { .. }
            | Self::NonCanonicalReturnData { .. }
            | Self::StaticCallWithValue { .. }
            | Self::ReservedSourceAddress { .. }
            | Self::ValueOutOfRange { .. }
            | Self::EtherDeltaMismatch { .. } => None,
        }
    }
}

/// Outbound effects bound to positioned EEZL2 events and state-update-free
/// sidecar projections.
///
/// `verify_da_payload` binds each projection to its canonical `[load, user]`
/// transaction pair.
/// Only [`authorize_outbound_effects`] can construct this in production.
#[cfg_attr(test, derive(Default))]
pub(crate) struct AuthorizedOutboundEffects {
    bindings: Vec<AuthorizedOutboundEffect>,
}

/// One authorized effect: the preceding system-load position, the user
/// transaction position, and the unfinished source entry carried in DA.
pub(super) struct AuthorizedOutboundEffect {
    load_transaction_index: usize,
    transaction_index: usize,
    base_da_entry: ExecutionEntrySol,
    pending_rolling_hash: EntryRollingHash,
    call_hashes: Vec<B256>,
    claimed_rolling_hash: B256,
}

impl AuthorizedOutboundEffects {
    pub(super) fn len(&self) -> usize {
        self.bindings.len()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &AuthorizedOutboundEffect> {
        self.bindings.iter()
    }
}

impl AuthorizedOutboundEffect {
    pub(super) const fn load_transaction_index(&self) -> usize {
        self.load_transaction_index
    }

    pub(super) const fn transaction_index(&self) -> usize {
        self.transaction_index
    }

    pub(super) fn call_count(&self) -> usize {
        self.call_hashes.len()
    }

    /// The single-call DA entry of sibling call `call_index`, or `None` past
    /// the last call.
    pub(super) fn derived_da_entry(
        &self,
        call_index: usize,
        return_data: &Bytes,
    ) -> Option<ExecutionEntrySol> {
        let base = &self.base_da_entry;
        Some(ExecutionEntrySol {
            rollupUpdates: base.rollupUpdates.clone(),
            proxyEntryHash: base.proxyEntryHash,
            l2ToL1Calls: vec![base.l2ToL1Calls.get(call_index)?.clone()],
            expectedL1ToL2Calls: base.expectedL1ToL2Calls.clone(),
            rollingHash: base.rollingHash,
            destinationRollupId: base.destinationRollupId,
            success: base.success,
            returnData: return_data.clone(),
        })
    }

    /// Fold one result per sibling call, in call order, into the claimed L1
    /// rolling hash.
    pub(super) fn bind_return_data(&self, return_data: &[Bytes]) -> Result<(), B256> {
        let mut rolling_hash = self.pending_rolling_hash.clone();
        for (call_hash, return_data) in self.call_hashes.iter().zip(return_data) {
            rolling_hash.call_begin(*call_hash);
            rolling_hash.call_end(self.base_da_entry.success, return_data);
        }
        let recomputed = rolling_hash.current();
        if return_data.len() != self.call_hashes.len() || recomputed != self.claimed_rolling_hash {
            return Err(recomputed);
        }
        Ok(())
    }
}

/// Authorize outbound effects from re-executed transaction events and
/// settlement entries.
///
/// Each outbound effect must occupy a user transaction immediately after a
/// system load. The function enforces outbound-before-inbound ordering, one
/// matching event per mutable call in call order, matching rollup IDs and call
/// hashes, successful calls with empty return data, non-system sources, and an
/// ether delta of `-value` summed over the calls. A static read emits no event,
/// so it matches none and must carry no value; L1 binds its result when it
/// replays the read. Stored entries omit state updates and their unfinished L1
/// rolling hash for DA reconstruction.
pub(crate) fn authorize_outbound_effects(
    bound_effects: &BoundEffectSequence<'_, '_>,
    expected_rollup_id: NonZeroU64,
    expected_l2_system_address: Address,
) -> Result<AuthorizedOutboundEffects, OutboundEffectError> {
    let mut observations = bound_effects
        .settling_observations()
        .outbound_event_candidates()
        .iter()
        .peekable();
    let mut authorized_bindings = Vec::with_capacity(bound_effects.outbound_count());
    let mut saw_inbound = false;

    // Effects and observations both ascend by transaction index, so one forward
    // merge suffices; any event no outbound effect claims fails closed.
    for effect in bound_effects.effects() {
        if let Some(observation) = observations.peek()
            && observation.transaction_index() < effect.transaction_index()
        {
            return Err(unexpected_outbound_observation(observation));
        }

        match effect.kind() {
            EffectKind::Inbound => {
                saw_inbound = true;
                if let Some(observation) = observations.peek()
                    && observation.transaction_index() == effect.transaction_index()
                {
                    return Err(unexpected_outbound_observation(observation));
                }
            }
            EffectKind::Outbound => {
                if saw_inbound {
                    return Err(OutboundEffectError::NonCanonicalEffectOrder {
                        entry_index: effect.entry_index(),
                        transaction_index: effect.transaction_index(),
                    });
                }
                let Some(load_transaction_index) = effect.transaction_index().checked_sub(1) else {
                    return Err(OutboundEffectError::MissingPrecedingSystemTransaction {
                        entry_index: effect.entry_index(),
                        transaction_index: effect.transaction_index(),
                    });
                };
                if bound_effects
                    .settling_observations()
                    .system_sender_flags()
                    .get(load_transaction_index)
                    .copied()
                    != Some(true)
                {
                    return Err(OutboundEffectError::MissingPrecedingSystemTransaction {
                        entry_index: effect.entry_index(),
                        transaction_index: effect.transaction_index(),
                    });
                }
                // The user transaction emits one event per mutable sibling
                // call, in call order; each binds the call at its own
                // position. A static read emits none.
                let call_count = effect
                    .claimed_entry()
                    .l2ToL1Calls
                    .iter()
                    .filter(|call| !call.isStatic)
                    .count();
                let mut effect_observations = Vec::with_capacity(call_count);
                while let Some(observation) = observations.next_if(|observation| {
                    observation.transaction_index() == effect.transaction_index()
                }) {
                    effect_observations.push(observation);
                }
                if let Some(extra) = effect_observations.get(call_count) {
                    return Err(unexpected_outbound_observation(extra));
                }
                if effect_observations.len() != call_count {
                    return Err(OutboundEffectError::MissingObservation {
                        entry_index: effect.entry_index(),
                        transaction_index: effect.transaction_index(),
                    });
                }
                let (pending_rolling_hash, call_hashes) = authorize_outbound_effect(
                    effect,
                    &effect_observations,
                    expected_rollup_id,
                    expected_l2_system_address,
                )?;
                let mut base_da_entry = effect.claimed_entry().clone();
                base_da_entry.rollupUpdates.clear();
                base_da_entry.rollingHash = B256::ZERO;
                authorized_bindings.push(AuthorizedOutboundEffect {
                    load_transaction_index,
                    transaction_index: effect.transaction_index(),
                    claimed_rolling_hash: effect.claimed_entry().rollingHash,
                    base_da_entry,
                    pending_rolling_hash,
                    call_hashes,
                });
            }
        }
    }

    if let Some(observation) = observations.next() {
        return Err(unexpected_outbound_observation(observation));
    }
    Ok(AuthorizedOutboundEffects {
        bindings: authorized_bindings,
    })
}

fn unexpected_outbound_observation(observation: &OutboundEventObservation) -> OutboundEffectError {
    OutboundEffectError::UnexpectedObservation {
        transaction_index: observation.transaction_index(),
        receipt_log_index: observation.receipt_log_index(),
    }
}

/// `observation` is `None` exactly for a static read.
/// `observations` holds one event per mutable call; static reads have none.
fn authorize_outbound_effect(
    effect: &BoundEffect<'_>,
    observations: &[&OutboundEventObservation],
    expected_rollup_id: NonZeroU64,
    expected_l2_system_address: Address,
) -> Result<(EntryRollingHash, Vec<B256>), OutboundEffectError> {
    let entry_index = effect.entry_index();
    let entry = effect.claimed_entry();
    if entry.destinationRollupId != expected_rollup_id.get() {
        return Err(OutboundEffectError::DestinationRollupMismatch {
            entry_index,
            expected: expected_rollup_id.get(),
            actual: entry.destinationRollupId,
        });
    }
    let mut call_hashes = Vec::with_capacity(entry.l2ToL1Calls.len());
    let mut observations = observations.iter();
    for call in &entry.l2ToL1Calls {
        if call.sourceRollupId != expected_rollup_id.get() {
            return Err(OutboundEffectError::SourceRollupMismatch {
                entry_index,
                expected: expected_rollup_id.get(),
                actual: call.sourceRollupId,
            });
        }
        let recomputed_call_hash = l2_outbound_call_hash(
            CallHashInput {
                call_mode: CallMode::from_is_static(call.isStatic),
                source_address: call.sourceAddress,
                source_rollup_id: RollupId(expected_rollup_id.get()),
                target_address: call.targetAddress,
                target_rollup_id: RollupId::MAINNET,
                value: call.value,
                data: &call.data,
            },
            0,
        );
        if call.isStatic {
            if !call.value.is_zero() {
                return Err(OutboundEffectError::StaticCallWithValue { entry_index });
            }
            call_hashes.push(recomputed_call_hash);
            continue;
        }
        // The caller matched one observation to each mutable call.
        let Some(observation) = observations.next() else {
            return Err(OutboundEffectError::MissingObservation {
                entry_index,
                transaction_index: effect.transaction_index(),
            });
        };
        let decoded_event =
            observation
                .decoded_event()
                .ok_or(OutboundEffectError::MalformedObservation {
                    transaction_index: observation.transaction_index(),
                    receipt_log_index: observation.receipt_log_index(),
                })?;
        if decoded_event.call_gas() != 0 {
            return Err(OutboundEffectError::UnsupportedCallGas {
                transaction_index: observation.transaction_index(),
                receipt_log_index: observation.receipt_log_index(),
                actual: decoded_event.call_gas(),
            });
        }
        let observed_call_hash = decoded_event.call_hash();
        if observed_call_hash != recomputed_call_hash {
            return Err(OutboundEffectError::CallHashMismatch {
                entry_index,
                transaction_index: observation.transaction_index(),
                recomputed: recomputed_call_hash,
                observed: observed_call_hash,
            });
        }
        // With the supported zero-callGas profile, the recomputed hash is also
        // the call identity committed by the L1 entry rolling hash.
        call_hashes.push(recomputed_call_hash);
    }

    // The contract rejects L2Tx entries carrying return data.
    if !entry.returnData.is_empty() {
        return Err(OutboundEffectError::NonCanonicalReturnData { entry_index });
    }

    // Each call's begin and end fold after the seed once the DA supplies its
    // result.
    let update = effect.claimed_state_update();
    let rolling_hash = EntryRollingHash::seed_for_l1(
        [(update.rollupId, update.currentRoot)],
        entry.proxyEntryHash,
    );

    if entry
        .l2ToL1Calls
        .iter()
        .any(|call| call.sourceAddress == expected_l2_system_address)
    {
        return Err(OutboundEffectError::ReservedSourceAddress { entry_index });
    }
    // Available L1 funding is outside this claim; bind the ledger delta to
    // `-value`, summed over the calls. A saturated sum is out of range anyway.
    let value = entry
        .l2ToL1Calls
        .iter()
        .fold(U256::ZERO, |total, call| total.saturating_add(call.value));
    let expected_delta = -eez_protocol::abi::u256_to_i192(value)
        .ok_or(OutboundEffectError::ValueOutOfRange { entry_index, value })?;
    if update.etherDelta != expected_delta {
        return Err(OutboundEffectError::EtherDeltaMismatch {
            entry_index,
            expected: expected_delta,
            actual: update.etherDelta,
        });
    }
    Ok((rolling_hash, call_hashes))
}
