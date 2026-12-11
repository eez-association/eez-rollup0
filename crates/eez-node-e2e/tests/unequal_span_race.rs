//! Issue #121: two Composers prove overlapping windows from the same settled
//! cursor but with different terminal heights (A: H+1..T-1, B: H+1..T). The
//! issue claims that when A lands first, B settles a strict suffix, is
//! classified as resumed, and `batch_l2_range` collapses it onto height T-1.
//!
//! B here is the composer's REAL pending batch. A is cut from it: the same
//! payload minus its last block, settled by a single anchor to the real L2
//! block T-1. Both are signed for the same L1 inclusion context (live proofs
//! bind the inclusion block's parent and timestamp), and A lands first in the
//! same L1 block.
//!
//! Every root B pins names a block at height T and A leaves one at T-1, so B
//! must apply nothing and revert. The deriver must never take the resumed
//! path, and the composer and a live follower must drop their height-T block,
//! converge on L1 and keep settling. (The reverse order is the plain
//! stale-anchor revert already covered by `EEZImmediatePrefix.t.sol`; a
//! reverted post is invisible to the scanner.)

use std::time::Duration;

use alloy_consensus::Transaction as _;
use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_rpc_types_eth::TransactionReceipt;
use alloy_sol_types::{SolCall, SolEvent};
use eez_protocol::abi::{EvmBatch, postAndVerifyBatchCall};
use eez_protocol::l1_context::LiveSettlementContext;
use eez_protocol::signer::EcdsaProofSigner;
use eez_testkit::{
    CrossChainWorld, IValue, NodeBinary, NodeConfig, NodeHandle, OUTBOUND_USER, onchain_nonce,
    rollup_root_at, setup_cross_chain, sign_and_send, signals, wait_for,
    wait_for_safe_chain_contains,
};

const TIMEOUT: Duration = Duration::from_mins(6);
/// Above the composer's 10 gwei postBatch tip: lands A ahead of B.
const AHEAD_TIP: u128 = 100_000_000_000;

alloy_sol_types::sol! {
    event EntryExecuted(uint256 indexed entryIndex, bytes32 rollingHash);
}

struct Candidate {
    b_tx: B256,
    b: EvmBatch,
    parent_hash: B256,
    h: u64,
    t: u64,
    t_minus_1_hash: B256,
    t_ts: u64,
}

/// The composer's pending batch B, if it spans at least two L2 blocks and
/// carries effects after its anchor (so a suffix could exist). A transaction
/// that does not qualify, or cannot be resolved yet, moves on to the next.
async fn pending_b(l1_rpc: &str, l2_rpc: &str, eez: Address) -> Option<Candidate> {
    let l1 = ProviderBuilder::new().connect_http(l1_rpc.parse().ok()?);
    let l2 = ProviderBuilder::new().connect_http(l2_rpc.parse().ok()?);
    let pending = l1
        .get_block_by_number(alloy_eips::BlockNumberOrTag::Pending)
        .full()
        .await
        .ok()??;
    for tx in pending.transactions.txns() {
        if tx.to() != Some(eez) || !tx.input().starts_with(&postAndVerifyBatchCall::SELECTOR) {
            continue;
        }
        let candidate = async {
            let b = postAndVerifyBatchCall::abi_decode(tx.input()).ok()?.batch;
            if b.immediateEntryCount < U256::from(2) || b.callData.is_empty() {
                return None;
            }
            let start_root = b.entries.first()?.rollupUpdates.first()?.currentRoot;
            let terminal_root = b.entries.last()?.rollupUpdates.last()?.newRoot;
            let h = l2.get_block_by_hash(start_root).await.ok()??.header.number;
            let term = l2.get_block_by_hash(terminal_root).await.ok()??.header;
            if term.number < h + 2 {
                return None;
            }
            let prev = l2
                .get_block_by_number((term.number - 1).into())
                .await
                .ok()??;
            Some(Candidate {
                b_tx: *tx.inner.tx_hash(),
                b,
                parent_hash: pending.header.parent_hash,
                h,
                t: term.number,
                t_minus_1_hash: prev.header.hash,
                t_ts: term.timestamp,
            })
        };
        if let Some(candidate) = candidate.await {
            return Some(candidate);
        }
    }
    None
}

/// A: B's payload minus the last block, settled by one anchor R_H -> hash(T-1).
fn shorter_window(c: &Candidate) -> EvmBatch {
    let container = eez_payload_codec::decode_container(&c.b.callData).expect("decode B payload");
    let span = &container.span;
    let mut blocks = Vec::new();
    let mut offset = 0usize;
    for (i, &count) in span.block_tx_counts.iter().enumerate() {
        let n = count as usize;
        blocks.push(eez_payload_codec::SpanBlock {
            beneficiary: span.beneficiaries[i],
            extra_data: span.extra_data[i].clone(),
            transactions: span.transactions[offset..offset + n].to_vec(),
        });
        offset += n;
    }
    blocks.pop();
    let call_data = eez_payload_codec::encode_container(container.rollup_id, &blocks, &[])
        .expect("encode A payload");

    let mut a = c.b.clone();
    a.entries.truncate(1);
    a.entries[0].rollupUpdates[0].newRoot = c.t_minus_1_hash;
    a.immediateEntryCount = U256::from(1);
    a.callData = Bytes::from(call_data);
    a.proofs = Vec::new();
    eez_protocol::entries::finalize_l1_rolling_hashes(&mut a).expect("A rolling hash");
    a
}

/// Attest `batch` for `context` and submit it at `tip`.
async fn post_with_tip(
    w: &CrossChainWorld,
    mut batch: EvmBatch,
    context: LiveSettlementContext,
    tip: u128,
) -> eyre::Result<B256> {
    let attester = EcdsaProofSigner::from_private_key(
        w.cfg
            .attester_key
            .trim_start_matches("0x")
            .parse::<B256>()?,
    )?;
    let vkey = B256::left_padding_from(attester.address().as_slice());
    let hashes = eez_protocol::public_inputs::public_inputs_hashes_with_context(
        &batch,
        vkey,
        Some(context),
    )?;
    batch.proofs = hashes
        .iter()
        .map(|h| attester.sign_prehash(*h))
        .collect::<Result<Vec<Bytes>, _>>()?;
    let signer: alloy_signer_local::PrivateKeySigner =
        w.cfg.deployer_key.trim_start_matches("0x").parse()?;
    let provider = ProviderBuilder::new()
        .wallet(alloy_network::EthereumWallet::from(signer))
        .connect_http(w.l1_rpc().parse()?);
    let pending = provider
        .send_transaction(
            alloy_rpc_types_eth::TransactionRequest::default()
                .to(w.cfg.eez_address)
                .input(postAndVerifyBatchCall { batch }.abi_encode().into())
                .max_priority_fee_per_gas(tip)
                .max_fee_per_gas(2 * AHEAD_TIP)
                .gas_limit(4_000_000),
        )
        .await?;
    Ok(*pending.tx_hash())
}

/// Keep outbound traffic flowing, catch a multi-block pending B, and post A
/// ahead of it. Returns A's tx hash and B.
async fn race(w: &CrossChainWorld) -> (B256, Candidate) {
    let (l1, l2) = (w.l1_rpc(), w.l2_rpc());
    let deadline = std::time::Instant::now() + TIMEOUT;
    let mut nonce = onchain_nonce(&l2, OUTBOUND_USER).await.unwrap();
    while std::time::Instant::now() < deadline {
        for bump in 0..2u64 {
            if sign_and_send(
                &w.l2_xchain(),
                OUTBOUND_USER,
                w.l2_chain_id,
                nonce,
                Some(w.outbound_proxy),
                U256::ZERO,
                IValue::setValueCall {
                    v: U256::from(70u64 + nonce + bump),
                }
                .abi_encode(),
                900_000,
            )
            .await
            .is_ok()
            {
                nonce += 1;
            }
        }
        for _ in 0..80 {
            if let Some(c) = pending_b(&l1, &l2, w.cfg.eez_address).await {
                let ctx = LiveSettlementContext {
                    parent_hash: c.parent_hash,
                    timestamp: c.t_ts,
                };
                if let Ok(a_tx) = post_with_tip(w, shorter_window(&c), ctx, AHEAD_TIP).await {
                    eprintln!(
                        "raced: H={} T={} B entries={} B tx={} A tx={a_tx}",
                        c.h,
                        c.t,
                        c.b.entries.len(),
                        c.b_tx
                    );
                    return (a_tx, c);
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    panic!(
        "never caught a multi-block pending batch to race\n{}",
        w.settlement_diagnostics()
    );
}

/// `tx`'s receipt, or `None` if it is not mined within `timeout` (dropped or
/// replaced by the composer).
async fn try_receipt(
    w: &CrossChainWorld,
    tx: B256,
    timeout: Duration,
) -> Option<TransactionReceipt> {
    let provider = ProviderBuilder::new().connect_http(w.l1_rpc().parse().unwrap());
    wait_for(timeout, || async {
        Ok(provider.get_transaction_receipt(tx).await?)
    })
    .await
    .ok()
}

fn executed(r: &TransactionReceipt) -> usize {
    r.inner
        .logs()
        .iter()
        .filter(|l| l.topic0() == Some(&EntryExecuted::SIGNATURE_HASH))
        .count()
}

fn position(r: &TransactionReceipt) -> (Option<u64>, Option<u64>) {
    (r.block_number, r.transaction_index)
}

/// The losing post must revert with exactly `AllImmediateL2TxsFailed()`.
async fn assert_all_immediate_failed(w: &CrossChainWorld, tx: B256, who: &str) {
    let provider = ProviderBuilder::new().connect_http(w.l1_rpc().parse().unwrap());
    let trace: serde_json::Value = provider
        .raw_request(
            "debug_traceTransaction".into(),
            (tx, serde_json::json!({ "tracer": "callTracer" })),
        )
        .await
        .expect("trace the losing post");
    let output = trace["output"].as_str().unwrap_or_default().to_lowercase();
    let selector = format!(
        "0x{}",
        alloy_primitives::hex::encode(&keccak256("AllImmediateL2TxsFailed()")[..4])
    );
    assert!(
        output.starts_with(&selector),
        "{who} reverted for another reason: output={output} trace={trace}"
    );
}

async fn follower(w: &CrossChainWorld, name: &str) -> NodeHandle {
    let cfg = NodeConfig {
        binary: NodeBinary::Follower,
        genesis_path: Some(w.cfg.l2_genesis.0.as_path()),
        ..Default::default()
    };
    NodeHandle::start(name, &cfg, &w.follower_env())
        .await
        .unwrap()
}

/// Settlement continues past `after_l1`, and every node's safe chain holds the
/// L2 block L1 then commits to.
async fn assert_converges_and_keeps_settling(
    w: &CrossChainWorld,
    nodes: &[&NodeHandle],
    after_l1: u64,
) {
    let (eez, id) = (w.cfg.eez_address, w.cfg.rollup_id);
    let l1 = ProviderBuilder::new().connect_http(w.l1_rpc().parse().unwrap());
    let raced_root = rollup_root_at(&w.l1_rpc(), eez, id, Some(after_l1))
        .await
        .unwrap();
    let commitment = wait_for(TIMEOUT, || async {
        let root = rollup_root_at(&w.l1_rpc(), eez, id, Some(l1.get_block_number().await?)).await?;
        Ok((root != raced_root).then_some(root))
    })
    .await
    .unwrap_or_else(|e| {
        panic!(
            "composer stopped settling after the race: {e:#}\n{}",
            w.settlement_diagnostics()
        )
    });
    let l2 = ProviderBuilder::new().connect_http(w.l2_rpc().parse().unwrap());
    let number = wait_for(TIMEOUT, || async {
        Ok(l2
            .get_block_by_hash(commitment)
            .await?
            .map(|b| b.header.number))
    })
    .await
    .expect("composer holds L1's commitment");
    for node in nodes {
        wait_for_safe_chain_contains(node, number, commitment, TIMEOUT)
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "{}: safe chain lacks {commitment} at {number}: {e:#}",
                    node.name
                )
            });
    }
}

fn assert_never_resumed(nodes: &[&NodeHandle]) {
    for node in nodes {
        assert_eq!(
            node.count_signal(signals::DERIVER_RESUMED_PLACEMENT)
                .unwrap_or_default(),
            0,
            "ISSUE #121: {} classified a raced batch as resumed",
            node.name
        );
        node.assert_no_divergence_failure_logs();
    }
}

/// The issue's order: shorter A lands first, longer B second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn longer_overlapping_window_settles_nothing_after_shorter_one() {
    let w = setup_cross_chain().await.unwrap();
    let live = follower(&w, "live-follower").await;

    // A race can miss on timing alone (B dropped or re-signed, A mined in
    // another block); only a same-block, A-then-B outcome tests anything.
    // Retry until one happens.
    let deadline = std::time::Instant::now() + TIMEOUT;
    let (a, b, c) = loop {
        assert!(
            std::time::Instant::now() < deadline,
            "never landed A ahead of B in one L1 block\n{}",
            w.settlement_diagnostics()
        );
        let (a_tx, c) = race(&w).await;
        let wait = Duration::from_secs(60);
        let (Some(a), Some(b)) = (
            try_receipt(&w, a_tx, wait).await,
            try_receipt(&w, c.b_tx, wait).await,
        ) else {
            eprintln!("retrying: A or B was not mined");
            continue;
        };
        eprintln!(
            "A: status={} at={:?} executed={}",
            a.status(),
            position(&a),
            executed(&a)
        );
        eprintln!(
            "B: status={} at={:?} executed={}",
            b.status(),
            position(&b),
            executed(&b)
        );
        if a.status() && a.block_number == b.block_number && position(&b) > position(&a) {
            break (a, b, c);
        }
        eprintln!("retrying: A did not land ahead of B in the same L1 block");
    };

    assert!(a.status(), "A (shorter window) must settle");
    assert_eq!(executed(&a), 1, "A's anchor must apply");
    assert_eq!(
        a.block_number, b.block_number,
        "A and B must share an L1 block"
    );
    assert!(
        position(&b) > position(&a),
        "B must land after A for the race to mean anything"
    );
    assert!(
        !b.status(),
        "B must revert: none of its height-T pins match A's root"
    );
    assert_eq!(executed(&b), 0, "ISSUE #121: B settled a suffix after A");
    assert_all_immediate_failed(&w, c.b_tx, "B").await;

    // The composer had already built height T on its losing prediction: it
    // and a follower that saw that block must drop it and follow A.
    let a_block = a.block_number.unwrap();
    assert_converges_and_keeps_settling(&w, &[&w.node, &live], a_block).await;
    assert_never_resumed(&[&w.node, &live]);
}
