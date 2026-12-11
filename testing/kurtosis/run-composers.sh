#!/usr/bin/env bash
# Kurtosis sequencer-and-composers lane: one eez-sequencer and the composers of
# composers-args.yaml on the 12 s blob devnet, in their own enclave. Every
# workload runs through a composer's RPC and fronts, then verify-composers.sh
# checks the topology.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
export KURTOSIS_ENCLAVE="${KURTOSIS_ENCLAVE:-eez-composers}"
export KURTOSIS_PRIVILEGED=0
export EEZ_NODE_IMAGE="${EEZ_NODE_IMAGE:-eez-node:composers}"
export EEZ_PROOF_SIGNER_IMAGE="${EEZ_PROOF_SIGNER_IMAGE:-eez-proof-signer:composers}"
export EEZ_DEPLOY_IMAGE="${EEZ_DEPLOY_IMAGE:-eez-deploy:composers}"
export EEZ_CI_RESULT_DIR="${EEZ_CI_RESULT_DIR:-$REPO/artifacts/kurtosis-composers}"
mkdir -p "$EEZ_CI_RESULT_DIR/checks"
export KURTOSIS_ARGS_FILE="$EEZ_CI_RESULT_DIR/composers-args.yaml"

if kurtosis enclave inspect "$KURTOSIS_ENCLAVE" >/dev/null 2>&1; then
    echo "enclave $KURTOSIS_ENCLAVE already exists; choose a fresh composers enclave" >&2
    exit 1
fi
sed -e "s|eez_node_image:.*|eez_node_image: $EEZ_NODE_IMAGE|" \
    -e "s|proof_signer_image:.*|proof_signer_image: $EEZ_PROOF_SIGNER_IMAGE|" \
    -e "s|deploy_image:.*|deploy_image: $EEZ_DEPLOY_IMAGE|" \
    "$HERE/composers-args.yaml" >"$KURTOSIS_ARGS_FILE"
# shellcheck disable=SC1091
source "$HERE/scripts/lib.sh"
COMPOSERS="$(yaml_value composers || true)"
[[ "$COMPOSERS" =~ ^[1-8]$ ]] || { echo "composers-args.yaml sets no eez.composers from 1 to 8" >&2; exit 1; }
SERVICES="eez-sequencer"
for n in $(seq 1 "$COMPOSERS"); do SERVICES="$SERVICES eez-composer-$n eez-composer-$n-lighthouse"; done

cleanup() {
    local status=$?
    trap - EXIT
    kurtosis enclave inspect "$KURTOSIS_ENCLAVE" >"$EEZ_CI_RESULT_DIR/enclave.txt" 2>&1 || true
    for service in $SERVICES eez-proof-signer eez-l2-follower; do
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
# shellcheck disable=SC1091
source "$HERE/ports.sh" >/dev/null
[[ -n "${EEZ_DEVNET_SEQUENCER_RPC:-}" ]] || { echo "the enclave runs no eez-sequencer" >&2; exit 1; }

# Ready once every composer has joined: until then the sequencer builds every
# block itself. No sequencer container fails here, naming the service.
SEQUENCER="$(service_container eez-sequencer)"
ready() {
    local log n
    log="$(docker logs "$SEQUENCER" 2>&1 || true)"
    for n in $(seq 1 "$COMPOSERS"); do
        grep -F '"event_name":"eez.sequencer.composer.joined"' <<<"$log" \
            | grep -F "\"name\":\"composer-$n\"" >/dev/null || return 1
    done
}
deadline=$((SECONDS + ${EEZ_CI_READY_TIMEOUT_SECS:-1800}))
until ready; do
    (( SECONDS < deadline )) || { echo "not every composer joined the sequencer" >&2; exit 1; }
    sleep 10
done
echo "==> all $COMPOSERS composers joined, $SECONDS s after the driver started"

run_check eezl2-deployment env L2="$EEZ_DEVNET_SEQUENCER_RPC" bash "$HERE/scripts/verify-eezl2-deployment.sh"
# Composer 1: the shared wave suite, state chaining and the bridge round trip.
EEZ_DEVNET_COMPOSER=1 bash "$HERE/scripts/verify-cross-chain-waves.sh"
run_check ingress-admission env EEZ_DEVNET_COMPOSER=1 bash "$HERE/scripts/verify-ingress-admission.sh"
# Every other composer: every kind of tx in one wave.
for n in $(seq 2 "$COMPOSERS"); do
    run_check "cross-chain-wave-composer-$n" env EEZ_DEVNET_COMPOSER="$n" EEZ_WAVE_MODE=mixed-pure \
        EEZ_WAVE_COUNT=1 EEZ_INCLUDE_REVERTS=1 bash "$HERE/scripts/cross-chain-wave.sh"
done
run_check composers bash "$HERE/scripts/verify-composers.sh"
# The sequencer restart above moves its host ports.
# shellcheck disable=SC1091
source "$HERE/ports.sh" >/dev/null

# Every settlement must carry its DA in blobs: a calldata fallback would still
# derive, so the follower check alone cannot catch it.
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

# The L1-derived follower must rebuild the sequencer's safe chain.
run_check follower env EEZ_DEVNET_L2_RPC="$EEZ_DEVNET_SEQUENCER_RPC" bash "$HERE/scripts/verify-follower.sh"
echo "sequencer-and-composers E2E PASS"
