//! The resumed-batch REPLAY arm: a resumed batch carrying L2 content to append.
//!
//! `resumption.rs` reaches the resumed branch, but its crafted suffix is
//! state-only, so `new_content` is empty and the deriver skips. This drives the
//! other arm — a peer settles a strict PREFIX of a real cross-chain batch, so
//! when that batch lands its leading entries are already applied and only the
//! suffix runs. That suffix carries system transactions the deriver must append
//! to the Sync block the prefix built.
//!
//! The prefix cannot be synthesised from nothing. Its `newRoot` has to be a
//! candidate block hash the composer actually computed for that transaction
//! prefix; any other value names a block the deriver cannot build, so it would
//! diverge instead of appending. So the prefix is cut from a real batch while
//! that batch is still pending, and raced in front of it with a higher tip.

use std::time::Duration;

use alloy_consensus::Transaction as _;
use alloy_primitives::{B256, Bytes, U256};
use alloy_provider::{Provider, ProviderBuilder};
use alloy_sol_types::SolCall;
use eez_protocol::abi::{EvmBatch, postAndVerifyBatchCall};
use eez_protocol::l1_context::LiveSettlementContext;
use eez_protocol::signer::EcdsaProofSigner;
use eez_testkit::{
    IValue, OUTBOUND_USER, all_l2_execution_states, onchain_nonce, setup_cross_chain,
    sign_and_send, signals,
};

const TIMEOUT: Duration = Duration::from_mins(6);

/// Find a pending batch in the embedded Reth L1, whose development bundle RPC
/// forwards directly into the pool. Bind the prefix proof to the same L1 parent
/// and to the timestamp of the exact terminal L2 block the original proof covers.
async fn pending_batch_with_producing_entries(
    l1_rpc: &str,
    l2_rpc: &str,
    eez: alloy_primitives::Address,
) -> Option<(EvmBatch, LiveSettlementContext)> {
    let provider = ProviderBuilder::new().connect_http(l1_rpc.parse().ok()?);
    let l2 = ProviderBuilder::new().connect_http(l2_rpc.parse().ok()?);
    let pending = provider
        .get_block_by_number(alloy_eips::BlockNumberOrTag::Pending)
        .full()
        .await
        .ok()??;
    for tx in pending.transactions.txns() {
        if tx.to() != Some(eez) || !tx.input().starts_with(&postAndVerifyBatchCall::SELECTOR) {
            continue;
        }
        let call = postAndVerifyBatchCall::abi_decode(tx.input()).ok()?;
        if call.batch.immediateEntryCount >= U256::from(3) && call.batch.blockNumber == u64::MAX {
            let terminal_hash = call.batch.entries.last()?.rollupUpdates.last()?.newRoot;
            let terminal = l2.get_block_by_hash(terminal_hash).await.ok()??;
            return Some((
                call.batch,
                LiveSettlementContext {
                    parent_hash: pending.header.parent_hash,
                    timestamp: terminal.header.timestamp,
                },
            ));
        }
    }
    None
}

/// Re-attest the prefix for the same live target and order it ahead of the
/// composer's original batch by tip. This deliberately uses the test attester
/// directly: it tests derivation, not signer authorization.
async fn post_ahead(
    l1_rpc: &str,
    eez: alloy_primitives::Address,
    sender_key: &str,
    attester_key: &str,
    mut batch: EvmBatch,
    context: LiveSettlementContext,
) -> eyre::Result<B256> {
    let attester =
        EcdsaProofSigner::from_private_key(attester_key.trim_start_matches("0x").parse::<B256>()?)?;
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
        sender_key.trim_start_matches("0x").parse()?;
    let provider = ProviderBuilder::new()
        .wallet(alloy_network::EthereumWallet::from(signer))
        .connect_http(l1_rpc.parse()?);
    let pending = provider
        .send_transaction(
            alloy_rpc_types_eth::TransactionRequest::default()
                .to(eez)
                .input(postAndVerifyBatchCall { batch }.abi_encode().into())
                // The embedded Reth miner orders by tip. Keep the worst-case
                // fee below its 1 ETH RPC transaction-fee cap.
                .max_priority_fee_per_gas(100_000_000_000u128)
                .max_fee_per_gas(200_000_000_000u128)
                .gas_limit(4_000_000),
        )
        .await?;
    Ok(*pending.tx_hash())
}

/// Cut `batch` down to its anchor plus one outbound entry, both drained inline.
///
/// Only the leading `proxyEntryHash == 0` run is taken: those settle on their
/// own, whereas a deferred entry waits on a bundled user transaction this
/// synthetic peer does not have.
fn strict_prefix(batch: &EvmBatch) -> EvmBatch {
    let mut prefix = batch.clone();
    prefix.entries.truncate(2);
    prefix.immediateEntryCount = U256::from(prefix.entries.len());
    prefix.proofs = Vec::new();
    // Truncation keeps each entry's seed and call, so the posted rolling hashes
    // stay valid. Never re-finalize: L1 entries no longer carry the outbound
    // return data those hashes fold.
    prefix
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_batch_appends_the_l2_content_of_the_entries_it_settled() {
    let w = setup_cross_chain().await.unwrap();
    let l1 = w.l1_rpc();
    let l2 = w.l2_rpc();
    let eez = w.cfg.eez_address;

    let deadline = std::time::Instant::now() + TIMEOUT;
    let mut raced = 0usize;
    let mut nonce = onchain_nonce(&l2, OUTBOUND_USER).await.unwrap();

    // Keep outbound traffic flowing so batches carry several immediate entries,
    // and try to cut a prefix out of each one before it lands.
    while std::time::Instant::now() < deadline {
        // Outbound calls, because they become IMMEDIATE entries: the batch then
        // carries `[anchor, outbound, outbound, …]` and a cut prefix still
        // leaves one that applies. Two per attempt so `immediateEntryCount`
        // reaches three.
        for bump in 0..2u64 {
            if sign_and_send(
                &w.l2_xchain(),
                OUTBOUND_USER,
                w.l2_chain_id,
                nonce,
                Some(w.outbound_proxy),
                U256::ZERO,
                IValue::setValueCall {
                    v: U256::from(40u64 + raced as u64 * 2 + bump),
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

        // Poll tightly: the batch is only pending for part of one L1 slot.
        for _ in 0..80 {
            if let Some((batch, context)) =
                pending_batch_with_producing_entries(&l1, &l2, eez).await
            {
                if post_ahead(
                    &l1,
                    eez,
                    w.cfg.deployer_key,
                    w.cfg.attester_key,
                    strict_prefix(&batch),
                    context,
                )
                .await
                .is_ok()
                {
                    raced += 1;
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Did any race land the deriver in the replay arm?
        let replayed = w
            .node
            .count_signal(signals::DERIVER_RESUMED_APPENDED)
            .unwrap_or_default();
        if replayed > 0 {
            break;
        }

        // Let the composer recover before racing again. Front-running it back
        // to back starves the held pool, and the batches that follow carry only
        // an anchor — a resumed batch with nothing to append, which is the skip
        // arm, not the one under test.
        let settled_before = w
            .node
            .log_count_matching(&["\"settled\":true"])
            .unwrap_or_default();
        let recovered = std::time::Instant::now() + Duration::from_secs(20);
        while std::time::Instant::now() < recovered {
            let now = w
                .node
                .log_count_matching(&["\"settled\":true"])
                .unwrap_or_default();
            if now > settled_before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    let resumed = w
        .node
        .count_signal(signals::DERIVER_RESUMED_PLACEMENT)
        .unwrap_or_default();
    let replayed = w
        .node
        .count_signal(signals::DERIVER_RESUMED_APPENDED)
        .unwrap_or_default();

    assert!(
        resumed > 0,
        "no resumed batch was produced in {TIMEOUT:?} after {raced} prefix races\n{}",
        w.settlement_diagnostics()
    );
    assert!(
        replayed > 0,
        "resumed batches occurred ({resumed}) but none took the replay arm: the \
         settled suffix carried no L2 content to append after {raced} races\n{}",
        w.settlement_diagnostics()
    );

    // Appending must rebuild the Sync block, not corrupt it.
    w.node.assert_no_divergence_failure_logs();
    w.node.assert_no_process_death();

    // A rising local head proves nothing: a wrongly rebuilt Sync block still
    // produces blocks while L1 stops accepting them. Require a later L1
    // execution, not the resumed batch's own commitment, to settle.
    let rollup_id = w.cfg.rollup_id;
    let executions_before = all_l2_execution_states(&l1, eez, rollup_id, w.dep.deploy_block)
        .await
        .expect("read L1 executions after resumed append")
        .len();
    let before = eez_testkit::safe_block_hash(&l2).await.unwrap();
    eez_testkit::wait_for(TIMEOUT, || async {
        let Some(safe) = eez_testkit::safe_block_hash(&l2).await? else {
            return Ok(None);
        };
        if Some(safe) == before {
            return Ok(None);
        }
        let executions = all_l2_execution_states(&l1, eez, rollup_id, w.dep.deploy_block).await?;
        if executions.len() <= executions_before || executions.last() != Some(&safe) {
            return Ok(None);
        }
        let settled = eez_testkit::rollup_commitment(&l1, eez, rollup_id).await?;
        Ok((settled == safe).then_some(safe))
    })
    .await
    .expect(
        "no batch settled after the resumed append: the L1 commitment never \
         caught up to a new L2 safe block",
    );
    w.node.assert_pair_converged().await;
    w.node.assert_no_divergence_failure_logs();

    // A follower started now rebuilds the appended Sync block on its boot
    // catch-up scan, not the live path, and must reach the same settled block.
    let follower_cfg = eez_testkit::NodeConfig {
        binary: eez_testkit::NodeBinary::Follower,
        genesis_path: Some(w.cfg.l2_genesis.0.as_path()),
        ..Default::default()
    };
    let follower =
        eez_testkit::NodeHandle::start("append-follower", &follower_cfg, &w.follower_env())
            .await
            .unwrap();
    let commitment = eez_testkit::rollup_commitment(&l1, eez, rollup_id)
        .await
        .unwrap();
    let l2_provider = ProviderBuilder::new().connect_http(l2.parse().unwrap());
    let number = eez_testkit::wait_for(TIMEOUT, || async {
        Ok(l2_provider
            .get_block_by_hash(commitment)
            .await?
            .map(|b| b.header.number))
    })
    .await
    .expect("composer holds L1's commitment");
    eez_testkit::wait_for_safe_chain_contains(&follower, number, commitment, TIMEOUT)
        .await
        .expect("catch-up follower never reached L1's commitment past the resumed append");
    assert!(
        follower
            .count_signal(signals::DERIVER_RESUMED_APPENDED)
            .unwrap_or_default()
            > 0,
        "the catch-up follower never took the resumed replay arm"
    );
    // It must be the boot catch-up scan that handled it, not the live path:
    // between the first catch-up start and the first catch-up completion.
    let start = "eez.deriver.catch_up.start";
    let done = "catch-up replay complete";
    let lines = eez_testkit::wait_for(TIMEOUT, || async {
        let lines =
            follower.log_lines_matching(&[start, "eez.deriver.resumed.appended", done], usize::MAX);
        Ok(lines.contains(done).then_some(lines))
    })
    .await
    .unwrap_or_else(|e| panic!("the follower's boot catch-up never completed: {e:#}"));
    let first = |needle: &str| lines.lines().position(|l| l.contains(needle));
    assert!(
        matches!((first(start), first("eez.deriver.resumed.appended"), first(done)), (Some(s), Some(r), Some(d)) if s < r && r < d),
        "the resumed batch was not handled during boot catch-up:\n{lines}"
    );
    follower.assert_no_divergence_failure_logs();
}
