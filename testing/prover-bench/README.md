# Benchmark the Composer–prover gRPC stream

Measure a fresh 150-block batch and an extension that adds five blocks to the same proven prefix. The default quorum is two of three. Each member runs its own stateless signer process, has a distinct signer address, proof system and verification key, and receives a concurrent request from the production Rust client. The reported quorum time ends when the client verifies the second signature.

The [original devnet scripts](devnet/README.md) used for #275 and #280 are included. They capture live Composer windows with transactions on Anvil, replay matched witnesses against two revisions, and check proofs against the captured signatures. The commands below run without an L1 and also accept windows from your own chain.

## Build matched clients and signers

Use the normal Rollup0 build prerequisites, including Rust, Cargo and `protoc`, with Python 3.9+ and Bash. From the repository root, check out this benchmark branch or PR so the scripts exist. Each build reads the named Rollup0 commit and its exact prover and core-protocol gitlinks. Fetch missing commits in those repositories if you use a shallow clone.

```bash
git submodule update --init provers eez-core-protocol
work=$(mktemp -d)
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install grpcio==1.80.1 grpcio-tools==1.80.1 protobuf==6.33.6
bench=testing/prover-bench
"$bench/build.sh" 1575d7e0 "$work/baseline"
"$bench/build.sh" bc082b18 "$work/early"
"$bench/build.sh" fd81017f "$work/upload"
"$bench/build.sh" 8b17375e "$work/stack"
```

The builds use the optimized `ci-e2e` profile in a temporary directory. An optional absolute `BENCH_CACHE_DIR` retains a separate Cargo target for each revision. Point `LLVM_SYS_231_PREFIX` at LLVM 23 on installations that require it.

## Run the 2-of-3 workload

```bash
"$work/venv/bin/python" "$bench/run.py" \
  --arm "$work/baseline" --arm "$work/early" --arm "$work/upload" --arm "$work/stack" \
  --batch 150 --extension 5 --members 3 --threshold 2 --rtt-ms 20 \
  --trials 24 --output "$work/quorum.csv"
```

The default input is a deterministic chain of valid, empty Cancun blocks with distinct headers, executable witnesses and calldata settlement. A fresh client proves blocks 1–150, then the same client asks each signer to prove blocks 1–155. The signer can reuse the retained prefix. Each timed trial starts fresh client sessions. The signer processes and their execution caches stay warm. One warmup per arm is excluded, and arm order alternates every trial.

The optional relay adds half the requested RTT to each direction and allows application frames to overlap. Pass `--rtt-ms 0` for native loopback without the relay. Each CSV row includes both source revisions, the threshold latency, the time to verify all responses when available, and the verified signatures. The local runner checks that each member returns identical proof bytes across revisions. Signer startup, fixture construction, Composer witness preparation, post-quorum grace, and L1 submission are outside the timed interval.

For the original small-window comparisons, use `--members 1 --threshold 1 --batch 4 --extension 2` for #275 and `--members 1 --threshold 1 --batch 14 --extension 2` for #280. Use a new CSV path for each run. The program closes the relays and signers and removes temporary runtime data on exit. The build outputs and CSVs remain in the working directory you selected.

## Check early Rewind on a matched release

```bash
"$work/venv/bin/python" "$bench/run.py" --arm "$work/stack" \
  --batch 4 --extension 2 --members 3 --threshold 2 --rtt-ms 20 \
  --check-rewind --trials 3 --output "$work/rewind.csv"
```

This also prevalidates two blocks, replaces the second on a competing four-block window, and checks the resulting signatures. The relay requires every member to receive an unbound work frame after `Rewind` and before the client receives its reply. It also requires a successful Ready with a new epoch and a proof on that same session and epoch. For a rolling upgrade, set `EEZ_PROVER_EARLY_WINDOW=false` on the Composer until all signer operators have deployed support. Then enable the flag.

## Use your own blocks and provers

Give `--fixture` a directory containing `batch/` and `extension/`. Each contains a serialized `prove.v1.Begin` in `begin.pb`, a `Finalize` in `finalize.pb`, and a `Block` message in `<height>.pb` for each inclusive height. These files use the format emitted by the [devnet capture relay](devnet/proxy.py). The extension must include exactly the same anchor and prefix, followed by the new blocks. Blob settlement inputs and posting context are read from each recorded Finalize.

```bash
"$work/venv/bin/python" "$bench/run.py" --arm "$work/stack" \
  --fixture "$fixture" --batch 150 --extension 5 --threshold 2 --rtt-ms 0 \
  --member "$url1,$signer1,$system1,$vkey1" \
  --member "$url2,$signer2,$system2,$vkey2" \
  --member "$url3,$signer3,$system3,$vkey3" \
  --trials 24 --output "$work/deployment.csv"
```

Use the signer addresses, proof systems, and vkeys registered for that chain. Run once per matching deployment. The Rust client verifies each response against that member's expected digest. A failed member is reported on stderr, and the trial fails if the threshold is unreachable. The client drains remaining member attempts before starting the next scenario. The added-delay relay accepts plaintext gRPC endpoints. Use zero added delay to measure the deployment's actual link. External signer processes remain under their operators' control.
