//! Run a fresh window, then extend its proven prefix on the same signer sessions.
use std::{collections::HashSet, env, fs, path::Path, time::Instant};

use alloy_consensus::{Header, constants::EMPTY_ROOT_HASH, proofs::calculate_withdrawals_root};
use alloy_primitives::{Address, B256, Bytes};
use alloy_sol_types::SolCall;
use eez_control_rpc::v1::{Begin, Block as WireBlock, Finalize};
use eez_protocol::{
    abi::{RollupIdWithProofSystemsSol, postAndVerifyBatchCall},
    l1_context::LiveSettlementContext,
};
use eez_prover::{BlockWitness, Prover, ProvingAnchor, ProvingContext};
use eez_prover_client::RemoteProver;
use eyre::{Result, WrapErr, ensure, eyre};
use prost::Message;
use tokio::task::JoinSet;

fn generated(template: &Path, count: usize, fork_at: Option<u64>) -> Result<ProvingContext> {
    let bytes = hex::decode(
        fs::read_to_string(template)?
            .trim()
            .trim_start_matches("0x"),
    )?;
    let mut batch = postAndVerifyBatchCall::abi_decode(&bytes)?.batch;
    let mut parent = Header {
        gas_limit: 30_000_000,
        base_fee_per_gas: Some(1),
        state_root: EMPTY_ROOT_HASH,
        withdrawals_root: Some(calculate_withdrawals_root(&[])),
        blob_gas_used: Some(0),
        excess_blob_gas: Some(0),
        parent_beacon_block_root: Some(B256::ZERO),
        ..Default::default()
    };
    let anchor = ProvingAnchor {
        number: 0,
        hash: parent.hash_slow(),
        state_root: parent.state_root,
    };
    let mut blocks = Vec::with_capacity(count);
    let mut span = Vec::with_capacity(count);
    for number in 1..=count as u64 {
        let header = Header {
            number,
            timestamp: number,
            extra_data: if Some(number) == fork_at {
                Bytes::from_static(b"fork")
            } else {
                parent.extra_data.clone()
            },
            parent_hash: parent.hash_slow(),
            ..parent.clone()
        };
        let block = eez_primitives::Block::new(
            header.clone(),
            eez_primitives::BlockBody {
                withdrawals: Some(Default::default()),
                ..Default::default()
            },
        );
        blocks.push(BlockWitness {
            number,
            hash: header.hash_slow(),
            parent_hash: header.parent_hash,
            rlp: alloy_rlp::encode(block).into(),
            witness: alloy_rpc_types_debug::ExecutionWitness {
                state: vec![Bytes::from_static(&[0x80])],
                headers: vec![alloy_rlp::encode(&parent).into()],
                ..Default::default()
            },
        });
        span.push(eez_payload_codec::SpanBlock {
            beneficiary: header.beneficiary.into_array(),
            extra_data: header.extra_data.to_vec(),
            transactions: Vec::new(),
        });
        parent = header;
    }
    let update = &mut batch.entries[0].rollupUpdates[0];
    update.currentRoot = anchor.hash;
    update.newRoot = parent.hash_slow();
    batch.callData = eez_payload_codec::encode_container(1, &span, &[])?.into();
    eez_protocol::entries::finalize_l1_rolling_hashes(&mut batch)?;
    Ok(ProvingContext {
        rollup_id: 1,
        from_block: 1,
        to_block: count as u64,
        anchor,
        batch,
        blocks,
        ..Default::default()
    })
}

// The same format as the original live-devnet gRPC capture. Decode the
// recorded frames into client inputs, so the selected client controls pacing.
fn recorded(dir: &Path) -> Result<ProvingContext> {
    let begin = Begin::decode(fs::read(dir.join("begin.pb"))?.as_slice())?;
    let end = Finalize::decode(fs::read(dir.join("finalize.pb"))?.as_slice())?;
    let settlement = end.settlement.ok_or_else(|| eyre!("missing settlement"))?;
    let mut blocks = Vec::new();
    for number in end.from_block..=end.to_block {
        let wire = WireBlock::decode(fs::read(dir.join(format!("{number}.pb")))?.as_slice())?
            .data
            .ok_or_else(|| eyre!("missing block {number}"))?;
        let witness = wire
            .witness
            .ok_or_else(|| eyre!("missing witness {number}"))?;
        ensure!(wire.number == number, "wrong block number");
        blocks.push(BlockWitness {
            number,
            hash: B256::try_from(wire.hash.as_slice())?,
            parent_hash: B256::try_from(wire.parent_hash.as_slice())?,
            rlp: wire.rlp.into(),
            witness: alloy_rpc_types_debug::ExecutionWitness {
                state: witness.state.into_iter().map(Into::into).collect(),
                codes: witness.codes.into_iter().map(Into::into).collect(),
                keys: witness.keys.into_iter().map(Into::into).collect(),
                headers: witness.headers.into_iter().map(Into::into).collect(),
            },
        });
    }
    let l1_context = settlement
        .posting_context
        .map(|p| -> Result<_> {
            Ok(LiveSettlementContext {
                parent_hash: B256::try_from(p.parent_hash.as_slice())?,
                timestamp: p.target_timestamp,
            })
        })
        .transpose()?;
    ensure!(
        blocks
            .last()
            .is_some_and(|b| b.hash.as_slice() == end.terminal_hash),
        "wrong terminal"
    );
    Ok(ProvingContext {
        rollup_id: begin.rollup_id,
        from_block: end.from_block,
        to_block: end.to_block,
        anchor: ProvingAnchor {
            number: begin.anchor_number,
            hash: B256::try_from(begin.anchor_hash.as_slice())?,
            state_root: B256::try_from(begin.anchor_state_root.as_slice())?,
        },
        batch: postAndVerifyBatchCall::abi_decode(&settlement.abi_calldata)?.batch,
        blocks,
        blobs: settlement.blobs.into_iter().map(Into::into).collect(),
        l1_context,
        verification_key: None,
    })
}

async fn measure(
    label: &str,
    ctx: &ProvingContext,
    members: &[(RemoteProver, Address, B256)],
    threshold: usize,
) -> Result<()> {
    let requests = members
        .iter()
        .map(|(client, system, vkey)| {
            let mut req = ctx.clone();
            req.verification_key = Some(*vkey);
            req.batch.proofSystems = vec![*system];
            req.batch.rollupIdsWithProofSystems = vec![RollupIdWithProofSystemsSol {
                rollupId: req.rollup_id,
                proofSystemIndexes: vec![0],
            }];
            (client.clone(), *system, req)
        })
        .collect::<Vec<_>>();
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    for (client, system, req) in requests {
        tasks.spawn(async move {
            let proof = client.prove(req).await?;
            Ok::<_, eez_prover::ProverError>((start.elapsed().as_micros() as u64, system, proof))
        });
    }
    let mut responses = Vec::new();
    while let Some(result) = tasks.join_next().await {
        match result? {
            Ok(response) => responses.push(response),
            Err(error) => eprintln!("member failed in {label}: {error}"),
        }
    }
    ensure!(
        responses.len() >= threshold,
        "{label}: only {} verified proofs for threshold {threshold}",
        responses.len()
    );
    responses.sort_by_key(|r| r.0);
    let quorum_us = responses[threshold - 1].0;
    let all_us = (responses.len() == members.len()).then(|| responses.last().unwrap().0);
    responses.sort_by_key(|r| r.1);
    let proofs: Vec<_> = responses
        .into_iter()
        .map(|(_, system, proof)| (system.to_string(), hex::encode(proof)))
        .collect();
    println!(
        "{}",
        serde_json::json!({"scenario":label,"blocks":ctx.blocks.len(),"quorum_us":quorum_us,"all_us":all_us,"proofs":proofs})
    );
    Ok(())
}

fn clients(specs: &[String]) -> Result<Vec<(RemoteProver, Address, B256)>> {
    let mut members = Vec::new();
    let mut systems = HashSet::new();
    let mut signers = HashSet::new();
    for member in specs {
        let fields: Vec<_> = member.split(',').collect();
        ensure!(fields.len() == 4, "member must be URL,SIGNER,SYSTEM,VKEY");
        let signer = fields[1].parse::<Address>().wrap_err("invalid signer")?;
        let system = fields[2]
            .parse::<Address>()
            .wrap_err("invalid proof system")?;
        ensure!(
            signers.insert(signer) && systems.insert(system),
            "each benchmark member needs a distinct signer and proof system"
        );
        members.push((
            RemoteProver::new(fields[0], signer),
            system,
            fields[3].parse()?,
        ));
    }
    Ok(members)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    ensure!(
        args.len() >= 5,
        "usage: quorum_bench TEMPLATE_OR_CAPTURE_DIR BLOCKS EXTENSION THRESHOLD URL,SIGNER,SYSTEM,VKEY ..."
    );
    let path = Path::new(&args[0]);
    let count = args[1].parse::<usize>()?;
    let extension = args[2].parse::<usize>()?;
    let threshold = args[3].parse::<usize>()?;
    ensure!(count > 0 && extension > 0, "positive window sizes required");
    let extended = count
        .checked_add(extension)
        .ok_or_else(|| eyre!("window length overflow"))?;
    let (first, next) = if path.is_dir() {
        (
            recorded(&path.join("batch"))?,
            recorded(&path.join("extension"))?,
        )
    } else {
        (
            generated(path, count, None)?,
            generated(path, extended, None)?,
        )
    };
    ensure!(
        first.blocks.len() == count
            && next.blocks.len() == extended
            && first.anchor == next.anchor
            && first.rollup_id == next.rollup_id
            && first
                .blocks
                .iter()
                .zip(&next.blocks)
                .all(|(a, b)| a.number == b.number && a.hash == b.hash),
        "extension must contain the identical proven prefix and requested suffix"
    );
    let members = clients(&args[4..])?;
    ensure!(
        (1..=members.len()).contains(&threshold),
        "invalid threshold"
    );
    measure("fresh", &first, &members, threshold).await?;
    measure("extension", &next, &members, threshold).await?;
    if env::var_os("BENCH_CHECK_REWIND").is_some() {
        let original = generated(path, 2, None)?;
        let fork = generated(path, 4, Some(2))?;
        let attached = clients(&args[4..])?;
        for (client, _, _) in &attached {
            for block in &original.blocks {
                client
                    .prevalidate(original.rollup_id, original.anchor, block.clone())
                    .await?;
            }
        }
        measure("rewind", &fork, &attached, threshold).await?;
    }
    Ok(())
}
