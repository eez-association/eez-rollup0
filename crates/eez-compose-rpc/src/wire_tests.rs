//! Every value of the Sync path comes back from the wire as it went.

use std::time::Duration;

use alloy_eips::BlockNumHash;
use alloy_primitives::{Address, B128, B256, TxHash};
use eez_composer::{
    BatchBudget, BatchDisposition, BlobBytes, CandidateOutcome, RichSyncBlock, TxDisposition,
};
use eez_control_rpc::compose::v1 as wire;
use eez_l1::BundleTarget;

use crate::support::{key, l1_parent, rich_block};
use crate::wire::{NO_BUDGET, RichSyncTerms, TicketOutcome, Wire};
use crate::{Ticket, TicketKind};

/// The fields of two rich Sync blocks agree, compared through their
/// encodings where the types have no equality.
fn assert_same(decoded: &RichSyncBlock, rich: &RichSyncBlock) {
    assert_eq!(decoded.header, rich.header);
    assert_eq!(decoded.block, rich.block);
    assert_eq!(decoded.payload.block_hash(), rich.payload.block_hash());
    assert_eq!(decoded.candidates, rich.candidates);
    let compositions = |rich: &RichSyncBlock| -> Vec<wire::Composition> {
        rich.compositions.iter().map(Wire::to_wire).collect()
    };
    assert_eq!(compositions(decoded), compositions(rich));
    let entries = |rich: &RichSyncBlock| -> Vec<Vec<u8>> {
        rich.outbound_entries
            .iter()
            .map(alloy_sol_types::SolValue::abi_encode)
            .collect()
    };
    assert_eq!(entries(decoded), entries(rich));
    assert_eq!(decoded.outbound_user_txs, rich.outbound_user_txs);
    assert_eq!(decoded.outbound_target_gas, rich.outbound_target_gas);
    assert_eq!(decoded.inbound_l1_txs, rich.inbound_l1_txs);
    assert_eq!(decoded.l1_context, rich.l1_context);
    assert_eq!(decoded.txs, rich.txs);
}

/// A Sync ticket with each bundle target and blob budget, a rich Sync block
/// with its senders recovered from their signatures, every outcome and every
/// disposition.
#[test]
fn every_sync_path_value_round_trips() {
    let sequencer = B128::repeat_byte(0x5c);
    for target in [
        BundleTarget::NextBlock,
        BundleTarget::ExactBlock { block: 42 },
        BundleTarget::Exact {
            block: 42,
            timestamp: 1_700_000_212,
        },
    ] {
        for blob in [
            Ok(None),
            Ok(Some(BlobBytes {
                limit: 131_072,
                used: 300,
                floor: 120,
            })),
            Err("the blob fee is unreadable".to_owned()),
        ] {
            let slot = RichSyncTerms {
                l1_parent: l1_parent(),
                target,
                budget: BatchBudget {
                    max_user_txs: 8,
                    max_gas: 4_000_000,
                    attesters: 2,
                    blob,
                },
                cursor: 77,
            };
            let ticket = Ticket {
                sequencer_instance: sequencer,
                id: 9,
                kind: TicketKind::RichSync(Box::new(slot)),
                parent: BlockNumHash::new(80, B256::repeat_byte(0x80)),
                timestamp: 1_700_000_212,
            };
            let left = Duration::from_millis(1_234);
            let decoded = Ticket::from_wire(sequencer, &ticket.to_wire(left)).unwrap();
            assert_eq!(decoded, (ticket, left));
        }
    }

    let rich = rich_block(
        BlockNumHash::new(80, B256::repeat_byte(0x80)),
        1_700_000_212,
        Address::repeat_byte(0xfe),
        B256::repeat_byte(0x41),
    );
    let decoded = RichSyncBlock::from_wire(&rich.to_wire()).unwrap();
    assert_same(&decoded, &rich);
    assert_eq!(
        decoded.block.senders()[1],
        key(5).address(),
        "the user tx's sender is recovered from its signature"
    );

    for outcome in [
        CandidateOutcome::Staged {
            batch_id: B256::repeat_byte(0xba),
        },
        CandidateOutcome::NotPosted,
        CandidateOutcome::BlockRefused,
        CandidateOutcome::ProverFailed {
            charge_attempt: true,
        },
        CandidateOutcome::ProverFailed {
            charge_attempt: false,
        },
        CandidateOutcome::Rejected {
            culprit: Some(TxHash::repeat_byte(0xcc)),
            budget: NO_BUDGET,
        },
        CandidateOutcome::Rejected {
            culprit: None,
            budget: NO_BUDGET,
        },
    ] {
        let outcome = TicketOutcome {
            ticket_id: 9,
            block: BlockNumHash::new(81, B256::repeat_byte(0x81)),
            outcome,
        };
        assert_eq!(
            TicketOutcome::from_wire(&outcome.to_wire()).unwrap(),
            outcome
        );
    }

    let dispositions = vec![
        BatchDisposition {
            batch_id: B256::repeat_byte(0xb1),
            refuse_at: Some(81),
            txs: vec![
                (TxHash::repeat_byte(1), TxDisposition::Release),
                (TxHash::repeat_byte(2), TxDisposition::Requeue),
                (TxHash::repeat_byte(3), TxDisposition::Charge),
                (TxHash::repeat_byte(4), TxDisposition::Forget),
                (TxHash::repeat_byte(5), TxDisposition::Exclude),
            ],
            keep_released: true,
        },
        BatchDisposition {
            batch_id: B256::repeat_byte(0xb2),
            refuse_at: None,
            txs: Vec::new(),
            keep_released: false,
        },
    ];
    assert_eq!(
        Vec::<BatchDisposition>::from_wire(&dispositions.to_wire()).unwrap(),
        dispositions
    );
}
