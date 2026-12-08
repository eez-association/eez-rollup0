use anyhow::{Result, ensure};
use eez_testkit::*;
use std::{
    fs,
    path::PathBuf,
    time::{Duration, Instant},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_live() -> Result<()> {
    let dir = PathBuf::from(std::env::var("BENCH_DIR")?);
    let harness = Harness::fresh().await?;
    let mut env = harness.env_for(ANVIL_KEY, true).await?;
    let endpoint = &mut env
        .iter_mut()
        .find(|(key, _)| *key == "EEZ_PROVER_URL")
        .unwrap()
        .1;
    fs::write(dir.join("upstream"), &*endpoint)?;
    fs::write(
        dir.join("genesis.path"),
        harness.l2_genesis_path().to_str().unwrap(),
    )?;
    fs::write(
        dir.join("attester"),
        format!("{:#x}", harness.attesters()[0].attester),
    )?;
    fs::write(
        dir.join("proof-system"),
        format!("{:#x}", harness.dep.proof_system_address),
    )?;
    *endpoint = std::env::var("BENCH_PROXY")?;
    let config = NodeConfig {
        genesis_path: Some(harness.l2_genesis_path()),
        ..Default::default()
    };
    let chain = harness.chain();
    let node = NodeHandle::start("early-window-benchmark", &config, &env).await?;
    fs::write(dir.join("l2-url"), node.l2_rpc_url())?;
    node.run_tx_spammer(ANVIL_KEY_1);
    let started = Instant::now();
    let mut dropped = false;
    let mut forwarded = false;
    let second_store = tempfile::tempdir()?;
    let mut second = None;
    let mut last = 0;
    loop {
        let count = chain.batches_posted().await?;
        if count != last {
            eprintln!(
                "batch-posted elapsed_ms={} count={count}",
                started.elapsed().as_millis()
            );
            last = count;
        }
        if count >= 3 && !dropped && dir.join("exercise-rewind").exists() {
            harness.set_builder_mode(BuilderStubMode::Drop).await?;
            dropped = true;
            fs::write(dir.join("drop-start"), "")?;
            // Both Composers extend the same posted anchor with different L2 transactions.
            let other_env = harness
                .env_for_prover(
                    ANVIL_KEY_4,
                    &std::env::var("BENCH_PROXY")?,
                    second_store.path(),
                )
                .await?;
            let other = NodeHandle::start("fork-source", &config, &other_env).await?;
            other.run_tx_spammer(ANVIL_KEY_2);
            second = Some(other);
        }
        if dropped && !forwarded && dir.join("forward").exists() {
            drop(second.take());
            harness.set_builder_mode(BuilderStubMode::Forward).await?;
            forwarded = true;
        }
        node.assert_no_process_death();
        if dir.join("done").exists() {
            break;
        }
        ensure!(
            started.elapsed() < Duration::from_secs(1000),
            "benchmark controller timed out"
        );
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    ensure!(last >= 2, "insufficient L1 postings: {last}");
    eprintln!(
        "complete batches={last} signer_attestations={}",
        harness.successful_attestations()?
    );
    Ok(())
}
