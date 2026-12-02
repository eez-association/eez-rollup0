//! End-to-end proof vectors: recorded devnet windows proven through
//! `RemoteProver` against a real stateless signer.
//!
//! The wire transcripts in `eez-control-rpc/conformance` pin the signer's
//! replies to fixed request frames. These vectors instead pin the *result* of
//! the Composer's client and the signer together: whatever frames a client
//! revision chooses to send (fresh session, extension, background
//! prevalidation, rewind), each window must yield the exact signature recorded
//! from the live devnet, and every tampered input must be refused. See
//! `fixtures/proof-vectors/README.md`.

use alloy_primitives::{Address, B256, Bytes, U256, hex};
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::SolCall;
use anyhow::{Context, Result, ensure};
use eez_control_rpc::v1::{Begin, Block, Finalize};
use eez_protocol::{abi::postAndVerifyBatchCall, l1_context::LiveSettlementContext};
use eez_prover::{BlockWitness, Prover, ProverError, ProvingAnchor, ProvingContext};
use eez_prover_client::RemoteProver;
use eez_testkit::{ANVIL_ATTESTER_KEY, ProofSignerHandle};
use prost::Message;
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Deserialize)]
struct Fixture {
    rollup_id: u64,
    attester: Address,
    vkey: B256,
    proof_system: Address,
    windows: Vec<Window>,
}

/// One recorded settlement window. Frames are hex-encoded `prove.v1` messages.
#[derive(Deserialize)]
struct Window {
    name: String,
    begin: String,
    blocks: Vec<String>,
    finalize: String,
    /// The signature the live Composer settled on L1 with.
    live_proof: String,
    /// The signature for the same window re-encoded as a blob carrier.
    blob_proof: String,
}

fn dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/proof-vectors")
}

fn decode<M: Message + Default>(frame: &str) -> M {
    M::decode(hex::decode(frame).unwrap().as_slice()).unwrap()
}

fn context(window: &Window) -> ProvingContext {
    let begin: Begin = decode(&window.begin);
    let finalize: Finalize = decode(&window.finalize);
    let settlement = finalize.settlement.unwrap();
    let blocks = window
        .blocks
        .iter()
        .map(|frame| {
            let data = decode::<Block>(frame).data.unwrap();
            let witness = data.witness.unwrap();
            let mut block = BlockWitness {
                number: data.number,
                hash: B256::from_slice(&data.hash),
                parent_hash: B256::from_slice(&data.parent_hash),
                rlp: data.rlp.into(),
                witness: Default::default(),
            };
            block.witness.state = witness.state.into_iter().map(Into::into).collect();
            block.witness.codes = witness.codes.into_iter().map(Into::into).collect();
            block.witness.keys = witness.keys.into_iter().map(Into::into).collect();
            block.witness.headers = witness.headers.into_iter().map(Into::into).collect();
            block
        })
        .collect();
    ProvingContext {
        rollup_id: begin.rollup_id,
        from_block: finalize.from_block,
        to_block: finalize.to_block,
        anchor: ProvingAnchor {
            number: begin.anchor_number,
            hash: B256::from_slice(&begin.anchor_hash),
            state_root: B256::from_slice(&begin.anchor_state_root),
        },
        verification_key: None,
        batch: postAndVerifyBatchCall::abi_decode(&settlement.abi_calldata)
            .unwrap()
            .batch,
        blocks,
        l1_context: settlement.posting_context.map(|c| LiveSettlementContext {
            parent_hash: B256::from_slice(&c.parent_hash),
            timestamp: c.target_timestamp,
        }),
        blobs: settlement.blobs.into_iter().map(Bytes::from).collect(),
    }
}

/// The same window settled through a blob carrier instead of calldata.
fn blob_carrier(ctx: &ProvingContext) -> ProvingContext {
    let mut blob = ctx.clone();
    let decoded = eez_payload_codec::decode_container(&blob.batch.callData).unwrap();
    let mut txs = decoded.span.transactions.into_iter();
    let blocks: Vec<_> = decoded
        .span
        .block_tx_counts
        .iter()
        .enumerate()
        .map(|(i, &count)| eez_payload_codec::SpanBlock {
            beneficiary: decoded.span.beneficiaries[i],
            extra_data: decoded.span.extra_data[i].clone(),
            transactions: txs.by_ref().take(count as usize).collect(),
        })
        .collect();
    blob.blobs =
        eez_payload_codec::encode_blob_container(blob.rollup_id, &blocks, &decoded.actions)
            .unwrap()
            .into_iter()
            .map(Into::into)
            .collect();
    blob.batch.callData = Bytes::new();
    blob.batch.blobIndices = (0..blob.blobs.len()).map(U256::from).collect();
    blob
}

/// The window with one input corrupted; the signer must refuse to sign it.
fn tampered(ctx: &ProvingContext, how: &str) -> ProvingContext {
    let mut bad = ctx.clone();
    match how {
        "terminal-witness" => {
            let terminal = bad.blocks.last_mut().unwrap();
            let node = terminal
                .witness
                .state
                .iter_mut()
                .max_by_key(|node| node.len())
                .unwrap();
            let mut bytes = node.to_vec();
            *bytes.last_mut().unwrap() ^= 1;
            *node = bytes.into();
        }
        "calldata" => {
            let mut bytes = bad.batch.callData.to_vec();
            *bytes.last_mut().unwrap() ^= 1;
            bad.batch.callData = bytes.into();
        }
        "anchor-root" => bad.anchor.state_root = B256::repeat_byte(0x11),
        "missing-terminal" => {
            bad.blocks.pop();
        }
        other => unreachable!("{other}"),
    }
    bad
}

struct Vectors {
    fixture: Fixture,
    contexts: Vec<ProvingContext>,
}

impl Vectors {
    fn load() -> Result<Self> {
        let fixture: Fixture =
            serde_json::from_str(&std::fs::read_to_string(dir().join("windows.json"))?)?;
        let key: PrivateKeySigner = ANVIL_ATTESTER_KEY.parse()?;
        ensure!(
            key.address() == fixture.attester,
            "fixture attester is not the test key"
        );
        let contexts = fixture.windows.iter().map(context).collect();
        Ok(Self { fixture, contexts })
    }

    /// A fresh signer per scenario, so no scenario depends on another's cache.
    async fn signer(&self) -> Result<ProofSignerHandle> {
        ProofSignerHandle::spawn_standalone(
            &dir().join("chain-config.json"),
            self.fixture.rollup_id,
            ANVIL_ATTESTER_KEY,
            self.fixture.vkey,
            self.fixture.proof_system,
        )
        .await
    }

    fn client(&self, signer: &ProofSignerHandle) -> RemoteProver {
        RemoteProver::new(signer.endpoint(), self.fixture.attester)
    }

    fn expect_live(
        &self,
        index: usize,
        step: &str,
        result: Result<Bytes, ProverError>,
    ) -> Result<()> {
        let window = &self.fixture.windows[index];
        let proof = result.with_context(|| format!("{step}: {}", window.name))?;
        ensure!(
            hex::encode(&proof) == window.live_proof,
            "{step}: {} signed {proof} instead of the recorded live proof",
            window.name,
        );
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_sessions_reproduce_live_proofs() -> Result<()> {
    let v = Vectors::load()?;
    let signer = v.signer().await?;
    for (i, ctx) in v.contexts.iter().enumerate() {
        v.expect_live(i, "fresh", v.client(&signer).prove(ctx.clone()).await)?;
    }
    Ok(())
}

/// Consecutive windows on one session: each request extends the last proof.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_session_extends_through_every_window() -> Result<()> {
    let v = Vectors::load()?;
    let signer = v.signer().await?;
    let client = v.client(&signer);
    for (i, ctx) in v.contexts.iter().enumerate() {
        v.expect_live(i, "chain", client.prove(ctx.clone()).await)?;
    }
    Ok(())
}

/// Background prevalidation of all, then half, of a window before proving it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prevalidated_windows_reproduce_live_proofs() -> Result<()> {
    let v = Vectors::load()?;
    for fraction in [1, 2] {
        let signer = v.signer().await?;
        for (i, ctx) in v.contexts.iter().enumerate() {
            let client = v.client(&signer);
            for block in &ctx.blocks[..ctx.blocks.len() / fraction] {
                client
                    .prevalidate(ctx.rollup_id, ctx.anchor, block.clone())
                    .await?;
            }
            v.expect_live(
                i,
                &format!("prevalidated 1/{fraction}"),
                client.prove(ctx.clone()).await,
            )?;
        }
    }
    Ok(())
}

/// Prove the newest windows newest-first (each a rewind of the session to an
/// earlier anchor), then forwards again over the replaced suffix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rewinds_reproduce_live_proofs() -> Result<()> {
    let v = Vectors::load()?;
    let signer = v.signer().await?;
    let client = v.client(&signer);
    let newest: Vec<usize> = (0..v.contexts.len()).rev().take(4).collect();
    for &i in newest.iter().chain(newest.iter().rev().skip(1)) {
        v.expect_live(i, "rewind", client.prove(v.contexts[i].clone()).await)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blob_carriers_reproduce_recorded_proofs() -> Result<()> {
    let v = Vectors::load()?;
    let signer = v.signer().await?;
    for (window, ctx) in v.fixture.windows.iter().zip(&v.contexts) {
        let proof = v
            .client(&signer)
            .prove(blob_carrier(ctx))
            .await
            .with_context(|| format!("blob: {}", window.name))?;
        ensure!(
            hex::encode(&proof) == window.blob_proof,
            "blob: {} signed {proof} instead of the recorded blob proof",
            window.name,
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tampered_windows_are_refused() -> Result<()> {
    let v = Vectors::load()?;
    for how in [
        "terminal-witness",
        "calldata",
        "anchor-root",
        "missing-terminal",
    ] {
        // Fresh signer: a cached execution could otherwise mask a bad witness.
        let signer = v.signer().await?;
        for (window, ctx) in v.fixture.windows.iter().zip(&v.contexts) {
            match v.client(&signer).prove(tampered(ctx, how)).await {
                Err(ProverError::Backend(_)) => {}
                other => anyhow::bail!(
                    "{how}: {} expected a backend refusal, got {other:?}",
                    window.name
                ),
            }
        }
    }
    Ok(())
}
