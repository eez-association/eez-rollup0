#!/usr/bin/env bash
# Kurtosis sequencer-group lane: the Raft group of eez-sequencer members and the
# composers of sequencers-args.yaml on the 12 s blob devnet, in their own
# enclave. Waits for a ready leader that every composer has joined, runs a
# wave of every kind through each composer, then verify-sequencer-group.sh and
# the blob-carrier check. EEZ_KEEP_ENCLAVE=1 leaves the enclave running.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
export KURTOSIS_ENCLAVE="${KURTOSIS_ENCLAVE:-eez-sequencers}"
export KURTOSIS_PRIVILEGED=0
export EEZ_NODE_IMAGE="${EEZ_NODE_IMAGE:-eez-node:sequencers}"
export EEZ_PROOF_SIGNER_IMAGE="${EEZ_PROOF_SIGNER_IMAGE:-eez-proof-signer:sequencers}"
export EEZ_DEPLOY_IMAGE="${EEZ_DEPLOY_IMAGE:-eez-deploy:sequencers}"
export EEZ_CI_RESULT_DIR="${EEZ_CI_RESULT_DIR:-$REPO/artifacts/kurtosis-sequencers}"
mkdir -p "$EEZ_CI_RESULT_DIR/checks"
export KURTOSIS_ARGS_FILE="$EEZ_CI_RESULT_DIR/sequencers-args.yaml"

if kurtosis enclave inspect "$KURTOSIS_ENCLAVE" >/dev/null 2>&1; then
    echo "enclave $KURTOSIS_ENCLAVE already exists; choose a fresh sequencers enclave" >&2
    exit 1
fi
sed -e "s|eez_node_image:.*|eez_node_image: $EEZ_NODE_IMAGE|" \
    -e "s|proof_signer_image:.*|proof_signer_image: $EEZ_PROOF_SIGNER_IMAGE|" \
    -e "s|deploy_image:.*|deploy_image: $EEZ_DEPLOY_IMAGE|" \
    "$HERE/sequencers-args.yaml" >"$KURTOSIS_ARGS_FILE"
# shellcheck disable=SC1091
source "$HERE/scripts/ha-lib.sh"
COMPOSERS="$(yaml_value composers || true)"
[[ "$COMPOSERS" =~ ^[1-8]$ ]] || { echo "sequencers-args.yaml sets no eez.composers from 1 to 8" >&2; exit 1; }

cleanup() {
    local status=$?
    trap - EXIT
    kurtosis enclave inspect "$KURTOSIS_ENCLAVE" >"$EEZ_CI_RESULT_DIR/enclave.txt" 2>&1 || true
    for service in $(services_like '^eez-'); do
        timeout 120s kurtosis service logs -a "$KURTOSIS_ENCLAVE" "$service" \
            >"$EEZ_CI_RESULT_DIR/$service.log" 2>&1 || true
    done
    if [[ "${EEZ_KEEP_ENCLAVE:-0}" == "1" ]]; then
        echo "keeping enclave $KURTOSIS_ENCLAVE (EEZ_KEEP_ENCLAVE=1)"
    else
        bash "$HERE/stop.sh" || true
    fi
    exit "$status"
}
trap cleanup EXIT

run_check() { # <name> <cmd...>: runs cmd, its output also in checks/<name>.log
    local name="$1"
    shift
    echo "==> $name"
    "$@" 2>&1 | tee "$EEZ_CI_RESULT_DIR/checks/$name.log"
}

bash "$HERE/start.sh" "$KURTOSIS_ARGS_FILE"

# Ready once a member leads with quorum and every composer has joined a
# member: until then the leader builds every block itself.
joined() {
    local m n log=""
    for m in $(members); do log+="$(docker logs "$(service_container "$m")" 2>&1 || true)"$'\n'; done
    for n in $(seq 1 "$COMPOSERS"); do
        grep -F '"event_name":"eez.sequencer.composer.joined"' <<<"$log" \
            | grep -F "\"name\":\"composer-$n\"" >/dev/null || return 1
    done
}
deadline=$((SECONDS + ${EEZ_CI_READY_TIMEOUT_SECS:-1800}))
until LEADER="$(leader)" && conductor "$LEADER" GET /ready && joined; do
    (( SECONDS < deadline )) || { echo "no ready leader that every composer joined" >&2; exit 1; }
    sleep 10
done
echo "==> $LEADER leads and all $COMPOSERS composers joined, $SECONDS s after the driver started"

# Every kind of tx through each composer: inbound and outbound calls with and
# without a return value, deposits, withdrawals, reverting calls both ways.
for n in $(seq 1 "$COMPOSERS"); do
    run_check "cross-chain-wave-composer-$n" env EEZ_DEVNET_COMPOSER="$n" EEZ_WAVE_MODE=mixed-pure \
        EEZ_WAVE_COUNT=1 EEZ_INCLUDE_REVERTS=1 bash "$HERE/scripts/cross-chain-wave.sh"
done
run_check sequencer-group bash "$HERE/scripts/verify-sequencer-group.sh"

# Every settlement must carry its DA in blobs: a calldata fallback would still
# derive, so the follower check alone cannot catch it.
# shellcheck disable=SC1091
source "$HERE/ports.sh" >/dev/null
kurtosis files download "$KURTOSIS_ENCLAVE" eez-deployments "$EEZ_CI_RESULT_DIR/deployments" >/dev/null
# shellcheck disable=SC1091
source "$EEZ_CI_RESULT_DIR/deployments/deployments.env"
posts="$(cast logs --json --from-block "$EEZ_REGISTRY_DEPLOY_BLOCK" --address "$EEZ_REGISTRY_ADDRESS" \
    'BatchPosted(bytes32,uint64[])' --rpc-url "$EEZ_DEVNET_L1_RPC" | jq -r '[.[].transactionHash] | unique[]')"
[[ -n "$posts" ]] || { echo "no settlement posts found" >&2; exit 1; }
for tx in $posts; do
    jq -e '.type == "0x3" and (.blobVersionedHashes | length > 0)' \
        <<<"$(cast tx "$tx" --json --rpc-url "$EEZ_DEVNET_L1_RPC")" >/dev/null \
        || { echo "settlement $tx is not a blob transaction" >&2; exit 1; }
    jq -e '.status == "0x1"' <<<"$(cast receipt "$tx" --json --rpc-url "$EEZ_DEVNET_L1_RPC")" >/dev/null \
        || { echo "settlement $tx reverted" >&2; exit 1; }
done
echo "$(wc -w <<<"$posts" | tr -d ' ') settlement posts are type-3 blob transactions" \
    | tee "$EEZ_CI_RESULT_DIR/checks/blob-carrier.log"
echo "sequencer-group E2E PASS"
