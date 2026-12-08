# Reproducing the early-window comparison

Use two disposable Rollup0 checkouts with recursively initialized submodules. The baseline is `1575d7e0814b119cafad8aa66e6fec9b51b4127b`. The implementation used for the measurements is `59dda3899989161225b8a3d3c90465abe485f800`. The root checkout supplies the matching shared signer code through `scripts/provers-cargo.sh`. Install the ordinary Rollup0 build prerequisites, Foundry, protobuf and Python. The recorded run used Rust 1.96.0, Python 3.9.6, grpcio and grpcio-tools 1.80.1, and protobuf 6.33.6. Standalone validation and affected-target Clippy used CI's Rust 1.98.1.

In the following commands, set `HARNESS` to this directory, `BASE` and `NEW` to the checkout roots, and `RUN` to an empty temporary directory. Use absolute paths. Set `LLVM_SYS_231_PREFIX` if required by your LLVM installation. These examples assume each checkout uses its default target directory.

```sh
export CARGO_INCREMENTAL=0
for root in "$BASE" "$NEW"; do
    (
        cd "$root" || exit 1
        mkdir -p crates/eez-prover-client/examples
        cp "$HARNESS/client.rs" crates/eez-prover-client/examples/bench_window.rs
        # Add prost.workspace = true under [dev-dependencies] in this temporary copy.
        python3 -c 'from pathlib import Path; p=Path("crates/eez-prover-client/Cargo.toml"); s=p.read_text(); assert "[dev-dependencies]" in s; p.write_text(s.replace("[dev-dependencies]", "[dev-dependencies]\nprost.workspace = true", 1))'
        CARGO_INCREMENTAL=0 cargo build --profile ci-e2e -p eez-node --bin eez-composer &&
        CARGO_INCREMENTAL=0 cargo build --profile ci-e2e -p eez-prover-client --example bench_window &&
        CARGO_INCREMENTAL=0 ./scripts/provers-cargo.sh build --profile ci-e2e --target-dir "$root/target" -p eez-prover-stateless --bin eez-proof-signer
    ) || exit 1
done
mkdir -p "$RUN/bin-baseline" "$RUN/bin-final/examples"
cp "$BASE"/target/ci-e2e/eez-{composer,proof-signer} "$RUN/bin-baseline/"
cp "$NEW"/target/ci-e2e/eez-{composer,proof-signer} "$RUN/bin-final/"
cp "$BASE/target/ci-e2e/examples/bench_window" "$RUN/bin-baseline/"
cp "$NEW/target/ci-e2e/examples/bench_window" "$RUN/bin-final/examples/"
cd "$NEW"
forge build --root contracts
cp "$HARNESS/live.rs" crates/eez-node-e2e/tests/early_window_devnet.rs
CARGO_INCREMENTAL=0 cargo test --profile ci-e2e -p eez-node-e2e --test early_window_devnet --no-run
```

Set `TEST` to the absolute executable path printed by the last command. In an activated Python virtual environment, run the following sequentially on an otherwise idle benchmark setup.

```sh
python -m pip install grpcio==1.80.1 grpcio-tools==1.80.1 protobuf==6.33.6
python -m grpc_tools.protoc -I "$NEW/crates/eez-control-rpc/proto" --python_out="$RUN" "$NEW/crates/eez-control-rpc/proto/prove.proto"
export PYTHONPATH="$RUN"
python "$HARNESS/run_paired.py" "$NEW" "$RUN/quiet-live" "$RUN/quiet-paired" "$RUN/bin-baseline" "$RUN/bin-final" "$TEST"
BENCH_POSTINGS=10 python "$HARNESS/live.py" "$NEW" "$RUN/quiet-baseline" "$RUN/bin-baseline/eez-composer" "$RUN/bin-baseline/eez-proof-signer" "$TEST"
BENCH_POSTINGS=14 BENCH_RTT_MS=20 python "$HARNESS/live.py" "$NEW" "$RUN/quiet-baseline20" "$RUN/bin-baseline/eez-composer" "$RUN/bin-baseline/eez-proof-signer" "$TEST"
BENCH_POSTINGS=14 BENCH_RTT_MS=20 python "$HARNESS/live.py" "$NEW" "$RUN/quiet-early20" "$RUN/bin-final/eez-composer" "$RUN/bin-final/eez-proof-signer" "$TEST"
python "$HARNESS/evidence.py" "$RUN" "$RUN/evidence"
```

The test harness owns its child processes and per-run chain directories. After the four runs finish, copy out the evidence directory and remove the disposable inputs, logs, checkouts and build outputs you created. Each run uses a fresh genesis and real signatures, so block hashes and exact durations vary between runs.

For the #280 comparison, use `c4a6c08d` as the baseline and `2ca06688` as the updated revision. The backfill case selects the longest captured window above eight blocks. Its exact length depends on slot scheduling. The quorum runner one directory up accepts these same captured windows in its `batch/` and `extension/` directories.
