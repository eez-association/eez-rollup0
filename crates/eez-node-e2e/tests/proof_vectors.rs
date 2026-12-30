//! End-to-end proof vectors: recorded devnet windows proven through
//! `RemoteProver` against real stateless signers.
//!
//! The wire transcripts in `eez-control-rpc/conformance` pin the signer's
//! replies to fixed request frames. These vectors instead pin the *result* of
//! the Composer's client and the signer together: whatever frames a client
//! revision chooses to send (fresh session, extension, background
//! prevalidation, rewind), each window must yield the exact signature recorded
//! from the live devnet, and every tampered input must be refused. Each
//! subdirectory of `fixtures/proof-vectors` is one recorded chain. See
//! `fixtures/proof-vectors/README.md`.

use alloy_primitives::{Address, B256, Bytes, U256, hex};
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::SolCall;
use anyhow::{Context, Result, bail, ensure};
use eez_control_rpc::v1::{Begin, Block, Finalize};
use eez_payload_codec::{Action, SpanBlock};
use eez_protocol::{abi::postAndVerifyBatchCall, l1_context::LiveSettlementContext};
use eez_prover::{BlockWitness, Prover, ProverError, ProvingAnchor, ProvingContext};
use eez_prover_client::RemoteProver;
use eez_testkit::{ANVIL_ATTESTER_KEY, ANVIL_KEY_4, ProofSignerHandle};
use prost::Message;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Deserialize)]
struct Fixture {
    rollup_id: u64,
    /// The Composer passed each attester's vkey as `ProvingContext::verification_key`.
    verification_key_set: bool,
    attesters: Vec<SignerParams>,
    windows: Vec<Window>,
}

/// One registered attester and the parameters its signer runs with.
#[derive(Deserialize)]
struct SignerParams {
    attester: Address,
    /// Name of the public test key in `eez_testkit`.
    key: String,
    vkey: B256,
    proof_system: Address,
}

/// One recorded settlement window. Frames are hex-encoded `prove.v1` messages.
#[derive(Deserialize)]
struct Window {
    name: String,
    begin: String,
    blocks: Vec<String>,
    /// One per attester, in `attesters` order.
    attestations: Vec<Attestation>,
}

#[derive(Deserialize)]
struct Attestation {
    /// The settlement this attester was asked to sign.
    finalize: String,
    /// The signature the live Composer settled on L1 with.
    live_proof: String,
    /// The signature for the same window re-encoded as a blob carrier.
    blob_proof: String,
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/proof-vectors")
}

fn decode<M: Message + Default>(frame: &str) -> M {
    M::decode(hex::decode(frame).unwrap().as_slice()).unwrap()
}

fn context(window: &Window, finalize: &str) -> ProvingContext {
    let begin: Begin = decode(&window.begin);
    let finalize: Finalize = decode(finalize);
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

/// The window's calldata DA as span blocks and action brackets.
fn da(ctx: &ProvingContext) -> (Vec<SpanBlock>, Vec<Vec<Action>>) {
    let decoded = eez_payload_codec::decode_container(&ctx.batch.callData).unwrap();
    let mut txs = decoded.span.transactions.into_iter();
    let blocks = decoded
        .span
        .block_tx_counts
        .iter()
        .enumerate()
        .map(|(i, &count)| SpanBlock {
            beneficiary: decoded.span.beneficiaries[i],
            extra_data: decoded.span.extra_data[i].clone(),
            transactions: txs.by_ref().take(count as usize).collect(),
        })
        .collect();
    (blocks, decoded.actions)
}

/// The window with its calldata DA edited and re-encoded.
fn edit_da(
    ctx: &ProvingContext,
    edit: impl FnOnce(&mut [SpanBlock], &mut [Vec<Action>]),
) -> ProvingContext {
    let mut bad = ctx.clone();
    let (mut blocks, mut actions) = da(ctx);
    edit(&mut blocks, &mut actions);
    bad.batch.callData = eez_payload_codec::encode_container(ctx.rollup_id, &blocks, &actions)
        .unwrap()
        .into();
    bad
}

/// The same window settled through a blob carrier instead of calldata.
fn blob_carrier(ctx: &ProvingContext) -> ProvingContext {
    let mut blob = ctx.clone();
    let (blocks, actions) = da(ctx);
    blob.blobs = eez_payload_codec::encode_blob_container(blob.rollup_id, &blocks, &actions)
        .unwrap()
        .into_iter()
        .map(Into::into)
        .collect();
    blob.batch.callData = Bytes::new();
    blob.batch.blobIndices = (0..blob.blobs.len()).map(U256::from).collect();
    blob
}

fn flip_last(bytes: &mut [u8]) {
    *bytes.last_mut().unwrap() ^= 1;
}

/// Tampering that applies to every window.
const TAMPERING: [&str; 4] = [
    "terminal-witness",
    "calldata",
    "anchor-root",
    "missing-terminal",
];

/// Tampering of cross-chain settlement inputs; each applies only to the
/// windows that carry the field.
const CROSS_CHAIN_TAMPERING: [&str; 7] = [
    "entry-new-root",
    "entry-proxy-entry-hash",
    "entry-l2-to-l1-call-data",
    "action-call-data",
    "posting-parent-hash",
    "posting-timestamp",
    "outbound-user-tx",
];

/// The window with one input corrupted, or `None` when it lacks that input.
fn tampered(ctx: &ProvingContext, how: &str) -> Option<ProvingContext> {
    let mut bad = ctx.clone();
    let terminal = ctx.blocks.last().unwrap().hash;
    let entries = &mut bad.batch.entries;
    match how {
        "terminal-witness" => {
            let node = bad
                .blocks
                .last_mut()
                .unwrap()
                .witness
                .state
                .iter_mut()
                .max_by_key(|node| node.len())
                .unwrap();
            let mut bytes = node.to_vec();
            flip_last(&mut bytes);
            *node = bytes.into();
        }
        "calldata" => {
            let mut bytes = bad.batch.callData.to_vec();
            flip_last(&mut bytes);
            bad.batch.callData = bytes.into();
        }
        "anchor-root" => bad.anchor.state_root = B256::repeat_byte(0x11),
        "missing-terminal" => {
            bad.blocks.pop();
        }
        // An intermediate per-effect root, which differs from the terminal one.
        "entry-new-root" => {
            let update = entries
                .iter_mut()
                .flat_map(|entry| entry.rollupUpdates.iter_mut())
                .find(|update| update.newRoot != terminal)?;
            update.newRoot = B256::repeat_byte(0x22);
        }
        "entry-proxy-entry-hash" => {
            let entry = entries
                .iter_mut()
                .find(|entry| entry.proxyEntryHash != B256::ZERO)?;
            entry.proxyEntryHash.0[31] ^= 1;
        }
        "entry-l2-to-l1-call-data" => {
            let call = entries
                .iter_mut()
                .flat_map(|entry| entry.l2ToL1Calls.iter_mut())
                .find(|call| !call.data.is_empty())?;
            let mut data = call.data.to_vec();
            flip_last(&mut data);
            call.data = data.into();
        }
        "action-call-data" => {
            let action = da(ctx)
                .1
                .iter()
                .flatten()
                .position(|a| !a.data.is_empty())?;
            bad = edit_da(ctx, |_, actions| {
                flip_last(&mut actions.iter_mut().flatten().nth(action).unwrap().data);
            });
        }
        "posting-parent-hash" => {
            bad.l1_context.as_mut()?.parent_hash = B256::repeat_byte(0x33);
        }
        "posting-timestamp" => bad.l1_context.as_mut()?.timestamp += 1,
        // The signature of the first user tx in a Sync block that calls L1.
        "outbound-user-tx" => {
            let (blocks, actions) = da(ctx);
            let outbound = actions
                .iter()
                .flatten()
                .any(|a| a.source_rollup_id == ctx.rollup_id);
            if !outbound || blocks.last()?.transactions.is_empty() {
                return None;
            }
            bad = edit_da(ctx, |blocks, _| {
                flip_last(&mut blocks.last_mut().unwrap().transactions[0]);
            });
        }
        other => unreachable!("{other}"),
    }
    Some(bad)
}

/// One recorded chain: its fixture and each window's context per attester.
struct Chain {
    name: String,
    dir: PathBuf,
    fixture: Fixture,
    /// `contexts[window][attester]`.
    contexts: Vec<Vec<ProvingContext>>,
}

impl Chain {
    fn load(dir: PathBuf) -> Result<Self> {
        let name = dir.file_name().unwrap().to_string_lossy().into_owned();
        let fixture: Fixture =
            serde_json::from_str(&std::fs::read_to_string(dir.join("windows.json"))?)
                .with_context(|| format!("{name}/windows.json"))?;
        for attester in &fixture.attesters {
            let key: PrivateKeySigner = key(&attester.key)?.parse()?;
            ensure!(
                key.address() == attester.attester,
                "{name}: attester {} is not {}",
                attester.attester,
                attester.key
            );
        }
        let contexts = fixture
            .windows
            .iter()
            .map(|window| {
                ensure!(
                    window.attestations.len() == fixture.attesters.len(),
                    "{name}: {} needs one attestation per attester",
                    window.name
                );
                Ok(window
                    .attestations
                    .iter()
                    .zip(&fixture.attesters)
                    .map(|(attestation, attester)| {
                        let mut ctx = context(window, &attestation.finalize);
                        ctx.verification_key =
                            fixture.verification_key_set.then_some(attester.vkey);
                        ctx
                    })
                    .collect())
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            name,
            dir,
            fixture,
            contexts,
        })
    }

    /// A fresh signer for one attester, so no scenario depends on another's cache.
    async fn signer(&self, attester: usize) -> Result<ProofSignerHandle> {
        let a = &self.fixture.attesters[attester];
        ProofSignerHandle::spawn_standalone(
            &self.dir.join("chain-config.json"),
            self.fixture.rollup_id,
            key(&a.key)?,
            a.vkey,
            a.proof_system,
        )
        .await
    }

    fn client(&self, signer: &ProofSignerHandle, attester: usize) -> RemoteProver {
        RemoteProver::new(signer.endpoint(), self.fixture.attesters[attester].attester)
    }

    fn label(&self, window: usize, attester: usize) -> String {
        let name = &self.fixture.windows[window].name;
        if self.fixture.attesters.len() == 1 {
            format!("{}/{name}", self.name)
        } else {
            format!("{}/{name} attester {attester}", self.name)
        }
    }

    fn expect_live(
        &self,
        window: usize,
        attester: usize,
        step: &str,
        result: Result<Bytes, ProverError>,
    ) -> Result<()> {
        let label = self.label(window, attester);
        let proof = result.with_context(|| format!("{step}: {label}"))?;
        ensure!(
            hex::encode(&proof) == self.fixture.windows[window].attestations[attester].live_proof,
            "{step}: {label} signed {proof} instead of the recorded live proof",
        );
        Ok(())
    }

    /// Maximal runs of windows that each anchor on the previous one's terminal block.
    fn runs(&self) -> Vec<Vec<usize>> {
        let mut runs: Vec<Vec<usize>> = Vec::new();
        for (i, ctx) in self.contexts.iter().enumerate() {
            let extends = runs.last().and_then(|run| run.last()).is_some_and(|&prev| {
                self.contexts[prev][0].blocks.last().unwrap().hash == ctx[0].anchor.hash
            });
            match runs.last_mut() {
                Some(run) if extends => run.push(i),
                _ => runs.push(vec![i]),
            }
        }
        runs
    }

    fn attesters(&self) -> std::ops::Range<usize> {
        0..self.fixture.attesters.len()
    }
}

fn key(name: &str) -> Result<&'static str> {
    Ok(match name {
        "ANVIL_ATTESTER_KEY" => ANVIL_ATTESTER_KEY,
        "ANVIL_KEY_4" => ANVIL_KEY_4,
        other => bail!("unknown test key {other}"),
    })
}

fn chains() -> Result<Vec<Chain>> {
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(root())?
        .map(|entry| Ok(entry?.path()))
        .collect::<Result<_>>()?;
    dirs.retain(|dir| dir.join("windows.json").is_file());
    dirs.sort();
    ensure!(!dirs.is_empty(), "no recorded chains");
    dirs.into_iter().map(Chain::load).collect()
}

/// Run `scenario` on every recorded chain concurrently, one task per chain.
async fn on_every_chain<F, Fut, T>(scenario: F) -> Result<Vec<T>>
where
    F: Fn(Arc<Chain>) -> Fut,
    Fut: Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let mut tasks = tokio::task::JoinSet::new();
    for chain in chains()? {
        tasks.spawn(scenario(Arc::new(chain)));
    }
    let mut out = Vec::new();
    while let Some(result) = tasks.join_next().await {
        out.push(result??);
    }
    Ok(out)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_sessions_reproduce_live_proofs() -> Result<()> {
    on_every_chain(|chain| async move {
        for a in chain.attesters() {
            let signer = chain.signer(a).await?;
            for (i, ctx) in chain.contexts.iter().enumerate() {
                let result = chain.client(&signer, a).prove(ctx[a].clone()).await;
                chain.expect_live(i, a, "fresh", result)?;
            }
        }
        Ok(())
    })
    .await
    .map(drop)
}

/// Consecutive windows on one session: each request extends the last proof.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_session_extends_through_consecutive_windows() -> Result<()> {
    on_every_chain(|chain| async move {
        for a in chain.attesters() {
            let signer = chain.signer(a).await?;
            for run in chain.runs() {
                let client = chain.client(&signer, a);
                for i in run {
                    let result = client.prove(chain.contexts[i][a].clone()).await;
                    chain.expect_live(i, a, "chain", result)?;
                }
            }
        }
        Ok(())
    })
    .await
    .map(drop)
}

/// Background prevalidation of all, then half, of a window before proving it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prevalidated_windows_reproduce_live_proofs() -> Result<()> {
    on_every_chain(|chain| async move {
        for a in chain.attesters() {
            for fraction in [1, 2] {
                let signer = chain.signer(a).await?;
                for (i, ctx) in chain.contexts.iter().enumerate() {
                    let ctx = &ctx[a];
                    let client = chain.client(&signer, a);
                    for block in &ctx.blocks[..ctx.blocks.len() / fraction] {
                        client
                            .prevalidate(ctx.rollup_id, ctx.anchor, block.clone())
                            .await?;
                    }
                    let result = client.prove(ctx.clone()).await;
                    chain.expect_live(i, a, &format!("prevalidated 1/{fraction}"), result)?;
                }
            }
        }
        Ok(())
    })
    .await
    .map(drop)
}

/// Prove each run's newest windows newest-first (each a rewind of the session
/// to an earlier anchor), then forwards again over the replaced suffix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rewinds_reproduce_live_proofs() -> Result<()> {
    on_every_chain(|chain| async move {
        for a in chain.attesters() {
            let signer = chain.signer(a).await?;
            for run in chain.runs().into_iter().filter(|run| run.len() > 1) {
                let client = chain.client(&signer, a);
                let newest: Vec<usize> = run.into_iter().rev().take(4).collect();
                for &i in newest.iter().chain(newest.iter().rev().skip(1)) {
                    let result = client.prove(chain.contexts[i][a].clone()).await;
                    chain.expect_live(i, a, "rewind", result)?;
                }
            }
        }
        Ok(())
    })
    .await
    .map(drop)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blob_carriers_reproduce_recorded_proofs() -> Result<()> {
    // Each fresh signer initializes KZG. Run chains serially so competing
    // signers don't consume the client's exchange deadline on CI runners.
    for chain in chains()? {
        for a in chain.attesters() {
            let signer = chain.signer(a).await?;
            for (i, ctx) in chain.contexts.iter().enumerate() {
                let label = chain.label(i, a);
                let proof = chain
                    .client(&signer, a)
                    .prove(blob_carrier(&ctx[a]))
                    .await
                    .with_context(|| format!("blob: {label}"))?;
                ensure!(
                    hex::encode(&proof) == chain.fixture.windows[i].attestations[a].blob_proof,
                    "blob: {label} signed {proof} instead of the recorded blob proof",
                );
            }
        }
    }
    Ok(())
}

/// Every tampered window is refused as a backend rejection: no signature, and
/// neither an actionable candidate failure nor a retryable one.
async fn assert_refused(tampering: &'static [&'static str]) -> Result<()> {
    let refused = on_every_chain(|chain| async move {
        let mut refused = vec![0; tampering.len()];
        for (how, count) in tampering.iter().zip(&mut refused) {
            for a in chain.attesters() {
                // Fresh signer: a cached execution could otherwise mask a bad witness.
                let signer = chain.signer(a).await?;
                for (i, ctx) in chain.contexts.iter().enumerate() {
                    let Some(bad) = tampered(&ctx[a], how) else {
                        continue;
                    };
                    match chain.client(&signer, a).prove(bad).await {
                        Err(ProverError::Backend(_)) => *count += 1,
                        other => bail!(
                            "{how}: {} expected a backend refusal, got {other:?}",
                            chain.label(i, a)
                        ),
                    }
                }
            }
        }
        Ok(refused)
    })
    .await?;
    for (k, how) in tampering.iter().enumerate() {
        ensure!(
            refused.iter().any(|counts| counts[k] > 0),
            "{how}: no recorded window carries that input"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tampered_windows_are_refused() -> Result<()> {
    assert_refused(&TAMPERING).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tampered_cross_chain_settlements_are_refused() -> Result<()> {
    assert_refused(&CROSS_CHAIN_TAMPERING).await
}
