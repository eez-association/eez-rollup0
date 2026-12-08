// Compile this identical driver against each revision of eez-prover-client.
use alloy_primitives::{Address, B256, Bytes, hex};
use alloy_sol_types::SolCall;
use eez_control_rpc::v1::{Begin, Block, Finalize};
use eez_protocol::{abi::postAndVerifyBatchCall, l1_context::LiveSettlementContext};
use eez_prover::{BlockWitness, Prover, ProvingAnchor, ProvingContext};
use eez_prover_client::RemoteProver;
use prost::Message;
use std::{env, fs, path::Path, time::Instant};

fn load(dir: &Path) -> (ProvingContext, Vec<u8>) {
    let open = Begin::decode(fs::read(dir.join("begin.pb")).unwrap().as_slice()).unwrap();
    let f = Finalize::decode(fs::read(dir.join("finalize.pb")).unwrap().as_slice()).unwrap();
    let s = f.settlement.unwrap();
    let blocks = (f.from_block..=f.to_block)
        .map(|n| {
            let b = Block::decode(fs::read(dir.join(format!("{n}.pb"))).unwrap().as_slice())
                .unwrap()
                .data
                .unwrap();
            let w = b.witness.unwrap();
            let mut block = BlockWitness {
                number: n,
                hash: B256::from_slice(&b.hash),
                parent_hash: B256::from_slice(&b.parent_hash),
                rlp: b.rlp.into(),
                witness: Default::default(),
            };
            block.witness.state = w.state.into_iter().map(Into::into).collect();
            block.witness.codes = w.codes.into_iter().map(Into::into).collect();
            block.witness.keys = w.keys.into_iter().map(Into::into).collect();
            block.witness.headers = w.headers.into_iter().map(Into::into).collect();
            block
        })
        .collect();
    (
        ProvingContext {
            rollup_id: open.rollup_id,
            from_block: f.from_block,
            to_block: f.to_block,
            anchor: ProvingAnchor {
                number: open.anchor_number,
                hash: B256::from_slice(&open.anchor_hash),
                state_root: B256::from_slice(&open.anchor_state_root),
            },
            batch: postAndVerifyBatchCall::abi_decode(&s.abi_calldata)
                .unwrap()
                .batch,
            blocks,
            l1_context: s.posting_context.map(|c| LiveSettlementContext {
                parent_hash: B256::from_slice(&c.parent_hash),
                timestamp: c.target_timestamp,
            }),
            blobs: s.blobs.into_iter().map(Bytes::from).collect(),
            verification_key: None,
        },
        fs::read(dir.join("proof.bin")).unwrap(),
    )
}
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<_> = env::args().collect();
    let addr: Address = args[2].parse().unwrap();
    let (first, first_proof) = load(Path::new(&args[3]));
    let (next, next_proof) = load(Path::new(&args[4]));
    for _ in 0..args[6].parse::<usize>().unwrap() {
        let p = RemoteProver::new(&args[1], addr);
        let (ctx, oracle) = match args[5].as_str() {
            "warm" => {
                for b in &next.blocks {
                    p.prevalidate(next.rollup_id, next.anchor, b.clone())
                        .await
                        .unwrap();
                }
                (&next, &next_proof)
            }
            "cold" => (&next, &next_proof),
            "resume" | "rewind" => {
                assert_eq!(
                    p.prove(first.clone()).await.unwrap().as_ref(),
                    first_proof.as_slice()
                );
                (&next, &next_proof)
            }
            _ => panic!("unknown scenario"),
        };
        let ctx = ctx.clone();
        let start = Instant::now();
        let result = p.prove(ctx).await.unwrap();
        let us = start.elapsed().as_micros();
        assert_eq!(result.as_ref(), oracle.as_slice());
        println!("{us},{}", hex::encode(result));
    }
}
