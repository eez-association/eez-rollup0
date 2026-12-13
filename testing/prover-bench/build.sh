#!/usr/bin/env bash
# Build a matched production client and stateless signer at one Rollup0 revision.
set -euo pipefail
if [[ $# != 2 ]]; then echo "usage: $0 ROLLUP_REV NEW_OUTPUT_DIRECTORY" >&2; exit 2; fi
here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)
rev=$(git -C "$root" rev-parse --verify "$1^{commit}")
provers=$(git -C "$root" rev-parse "$rev:provers")
core=$(git -C "$root" rev-parse "$rev:eez-core-protocol")
out=$2
if [[ -e "$out" ]]; then echo "output already exists: $out" >&2; exit 1; fi
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/src"
git -C "$root" archive "$rev" | tar -x -C "$tmp/src"
for pair in "provers:$provers" "eez-core-protocol:$core"; do
    path=${pair%%:*}
    sha=${pair#*:}
    git -C "$root/$path" cat-file -e "$sha^{commit}" || { echo "fetch $sha in $path first" >&2; exit 1; }
    mkdir -p "$tmp/src/$path"
    git -C "$root/$path" archive "$sha" | tar -x -C "$tmp/src/$path"
done
pkg="$tmp/src/provers/stateless-ecdsa/crates/eez-prover-stateless"
mkdir -p "$pkg/examples"
cp "$here/client.rs" "$pkg/examples/quorum_bench.rs"
# Each revision gets a separate Cargo target so generated protobuf bindings match its client.
target="${BENCH_CACHE_DIR:-$tmp}/$rev"
export CARGO_INCREMENTAL=0
"$tmp/src/scripts/provers-cargo.sh" build --profile ci-e2e --target-dir "$target" \
    -p eez-prover-stateless --example quorum_bench --bin eez-proof-signer
mkdir -p "$out"
cp "$target/ci-e2e/examples/quorum_bench" "$target/ci-e2e/eez-proof-signer" "$out/"
cp "$pkg/tests/fixtures/captured-devnet-window-84/postbatch.hex" "$out/"
cp "$tmp/src/crates/eez-control-rpc/proto/prove.proto" "$out/"
printf '%s\n' "$rev" > "$out/rollup-revision"
printf '%s\n' "$provers" > "$out/provers-revision"
