#!/usr/bin/env bash
# Checks of the sequencer-and-composers topology that its workloads do not make:
# - the sequencer binds compose.v1 with mutual TLS and every composer joined;
# - its timing line shows the args' compose time, and a Sync trigger that
#   leaves a rich Sync ticket time after a block ticket's whole timeout;
# - every L2 node has a devp2p peer per composer;
# - composer 2 holds a pure L2 tx sent to composer 1's RPC before the tx is in
#   a block: its RPC returns it pending, or the tx lands in a block it built;
# - after composer 1 restarts, the sequencer logs its join again and an
#   outbound call held only by composer 1 lands;
# - after the sequencer restarts, its safe block keeps its hash, it logs every
#   composer's join again and an outbound call held only by each lands.
# Each process is restarted once. KURTOSIS_ARGS_FILE must be the enclave's.
set -euo pipefail
export FOUNDRY_DISABLE_NIGHTLY_WARNING=1

K="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck disable=SC2034 # lib.sh's forge_deploy reads it
REPO="$(cd "$K/../.." && pwd)"
ENCLAVE="${KURTOSIS_ENCLAVE:-eez-ci}"
DEPLOY_DIR="$(mktemp -d "${TMPDIR:-/tmp}/eez-composers.XXXXXX")"

# shellcheck disable=SC1091
source "$K/scripts/lib.sh"

STOPPED=""
cleanup() {
    local status=$?
    trap - EXIT
    [[ -z "$STOPPED" ]] || kurtosis service start "$ENCLAVE" "$STOPPED" >/dev/null 2>&1 || true
    rm -rf "$DEPLOY_DIR"
    exit "$status"
}
trap cleanup EXIT

FAILED=0
ok() { echo "    ✓ $*"; }
bad() { echo "    ✗ $*"; FAILED=1; }

COMPOSERS="$(yaml_value composers || true)"
[[ "$COMPOSERS" =~ ^[1-8]$ ]] \
    || { echo "KURTOSIS_ARGS_FILE sets no eez.composers from 1 to 8" >&2; exit 1; }
COMPOSE_MS="$(yaml_value compose_time_ms || true)"
WAIT_SECS="${EEZ_COMPOSERS_WAIT_SECS:-600}"
DEPLOY_KEY="${EEZ_TEST_DEPLOY_KEY:-0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a}"
kurtosis files download "$ENCLAVE" eez-deployments "$DEPLOY_DIR" >/dev/null
set -a
# shellcheck disable=SC1091
source "$DEPLOY_DIR/deployments.env"
set +a

wait_until() { # <secs> <cmd...>: polls cmd every 3 s until it succeeds
    local deadline=$((SECONDS + $1))
    shift
    until "$@"; do
        (( SECONDS < deadline )) || return 1
        sleep 3
    done
}
resolve_endpoints() {
    # shellcheck disable=SC1091
    source "$K/ports.sh" >/dev/null 2>&1 && [[ -n "${EEZ_DEVNET_SEQUENCER_RPC:-}" ]] || return 1
    L1="$EEZ_DEVNET_L1_RPC"
    SEQ_RPC="$EEZ_DEVNET_SEQUENCER_RPC"
}
refresh_endpoints() { # a restart can move the host ports; no sequencer container fails here, naming the service
    wait_until 120 resolve_endpoints \
        || { echo "could not resolve eez-sequencer's endpoints in enclave '$ENCLAVE'" >&2; exit 1; }
    SEQUENCER="$(service_container eez-sequencer)"
    SEQUENCER_STARTED="$(docker inspect -f '{{.State.StartedAt}}' "$SEQUENCER")"
}
composer_port() { # <composer> <port> → its host URL
    local v
    v="$(kurtosis port print "$ENCLAVE" "eez-composer-$1" "$2")"
    case "$v" in http://*) echo "$v" ;; *) echo "http://$v" ;; esac
}
# seq_log [since, RFC 3339]: the sequencer's log since then, by default since
# its container last started: `kurtosis service stop/start` keeps the container,
# so on a kept enclave its whole log holds an earlier run's lines.
seq_log() {
    docker logs --since "${1:-$SEQUENCER_STARTED}" "$SEQUENCER" 2>&1 || true
}
joined() { # <composer> [since]: the sequencer logged its join
    grep -F '"event_name":"eez.sequencer.composer.joined"' <<<"$(seq_log "${2:-}")" \
        | grep -F "\"name\":\"composer-$1\"" >/dev/null
}
peers() { cast to-dec "$(cast rpc net_peerCount --rpc-url "$1" 2>/dev/null | tr -d '"')" 2>/dev/null || echo 0; }
has_peers() { (( $(peers "$1") >= COMPOSERS )); }
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

refresh_endpoints
echo "==> sequencer and $COMPOSERS composers in enclave $ENCLAVE"

echo "==> link and timing"
log="$(seq_log)"
if grep -F '"event_name":"eez.node.compose_listen.bound"' <<<"$log" \
        | grep -F '"link":"mutual TLS"' >/dev/null; then
    ok "the sequencer binds compose.v1 with mutual TLS"
else
    bad "the sequencer logs no eez.node.compose_listen.bound with mutual TLS"
fi
for n in $(seq 1 "$COMPOSERS"); do
    if joined "$n"; then ok "composer-$n joined"; else bad "composer-$n never joined"; fi
done
timing="$(grep -F '"event_name":"eez.node.timing"' <<<"$log" | tail -1 | jq -c '.fields' 2>/dev/null || true)"
if jq -e --argjson c "${COMPOSE_MS:-0}" \
        '.compose_time_ms == $c and .composing_ms >= .ticket_timeout_ms + 100' <<<"${timing:-null}" >/dev/null 2>&1; then
    ok "$(jq -r '"\(.live) Live and \(.future) Future blocks; the Sync trigger fires \(.compose_window_ms) ms before the proof-start cutoff, \(.composing_ms) ms before the compose deadline"' <<<"$timing")"
else
    bad "eez.node.timing is ${timing:-missing}: not compose_time_ms=$COMPOSE_MS with composing_ms >= ticket_timeout_ms + 100"
fi

echo "==> devp2p peering"
for rpc in "$SEQ_RPC" $(for n in $(seq 1 "$COMPOSERS"); do composer_port "$n" l2-rpc; done); do
    if wait_until 180 has_peers "$rpc"; then ok "$rpc has $(peers "$rpc") peers"
    else bad "$rpc has $(peers "$rpc") peers, under $COMPOSERS"; fi
done

echo "==> setup: an L1 Value, its L2 proxy and two funded L2 senders"
L2="$(composer_port 1 l2-rpc)"
L2_CHAIN_ID="$(cast chain-id --rpc-url "$SEQ_RPC")"
L1_VALUE="$(forge_deploy "$L1" "$DEPLOY_KEY" DeployValueL2.s.sol:DeployValueL2 'run(uint256)' 0 \
    | grab_address EEZ_VALUE_ADDRESS)"
[[ -n "$L1_VALUE" ]] || { echo "L1 Value deployment failed" >&2; exit 1; }
OUT_PROXY="$(create_l2_proxy "$L1_VALUE" "$DEPLOY_KEY" "${EEZ_L1_ROLLUP_ID:-0}")"
OUT_KEY="0x$(openssl rand -hex 32)"
OUT_ADDR="$(cast wallet address --private-key "$OUT_KEY")"
PURE_KEY="0x$(openssl rand -hex 32)"
PURE_ADDR="$(cast wallet address --private-key "$PURE_KEY")"
fund "$L2" "$DEPLOY_KEY" "$OUT_ADDR"
fund "$L2" "$DEPLOY_KEY" "$PURE_ADDR"
NEXT_VALUE=$(( $(date +%s) % 1000000 * 10 ))

l1_value_is() { [[ "$(cast call "$L1_VALUE" 'value()(uint256)' --rpc-url "$L1" 2>/dev/null | cut -d' ' -f1)" == "$1" ]]; }
landed() { [[ "$(receipt_status "$1" "$2")" == 1 ]]; }
rich_slot() { # <composer> <label>: an outbound setValue held only by it lands and sets the L1 value
    local n="$1" rpc raw hash
    NEXT_VALUE=$((NEXT_VALUE + 1))
    rpc="$(composer_port "$n" l2-rpc)"
    raw="$(cast mktx --chain-id "$L2_CHAIN_ID" --private-key "$OUT_KEY" \
        --nonce "$(retry cast nonce "$OUT_ADDR" --rpc-url "$rpc")" --gas-limit 600000 \
        --gas-price "$(gas_price_for "$rpc")" --priority-gas-price "$PRIORITY_GAS_PRICE" \
        "$OUT_PROXY" 'setValue(uint256)' "$NEXT_VALUE")"
    hash="$(cast keccak "$raw")"
    if send_front "$(composer_port "$n" l2-xchain)" "$raw" "$hash" \
            && wait_until "$WAIT_SECS" landed "$hash" "$rpc" && wait_until 120 l1_value_is "$NEXT_VALUE"; then
        ok "$2: outbound setValue $hash through composer-$n landed and set L1 Value to $NEXT_VALUE"
    else
        bad "$2: outbound setValue $hash through composer-$n did not land with L1 Value $NEXT_VALUE"
    fi
}

fee_recipient_of() { printf '0x%036dc00%d' 0 "$1"; } # composer n's blocks pay 0x000…c00n (composers.star)
rpc_result() { # <rpc> <method> <params JSON> → the result, empty when null or on no answer
    curl -s --max-time 3 -X POST "$1" -H 'Content-Type: application/json' \
        -d "{\"jsonrpc\":\"2.0\",\"method\":\"$2\",\"params\":$3,\"id\":1}" \
        | jq -c '.result // empty' 2>/dev/null || true
}
# held_before_block <from rpc> <to rpc> <to name> <to fee recipient>: sends a
# fresh pure L2 tx to <from rpc> and prints the evidence that <to name> held it
# before it was in a block: its RPC returns it pending, or the tx lands in a
# block it built. A block anyone else built proves nothing, since <to name>
# imports that block with gossip broken too. Tries EEZ_GOSSIP_TRIES (3) txs,
# each for up to EEZ_GOSSIP_WAIT_SECS (120); else prints what it saw and fails.
held_before_block() {
    local from="$1" to="$2" name="$3" recipient="${4,,}" wait="${EEZ_GOSSIP_WAIT_SECS:-120}"
    local try nonce raw hash tx block miner deadline seen=""
    for try in $(seq 1 "${EEZ_GOSSIP_TRIES:-3}"); do
        if ! nonce="$(retry cast nonce "$PURE_ADDR" --block pending --rpc-url "$from")" \
                || ! raw="$(cast mktx --chain-id "$L2_CHAIN_ID" --private-key "$PURE_KEY" --nonce "$nonce" \
                    --gas-limit 21000 --gas-price "$(gas_price_for "$from")" \
                    --priority-gas-price "$PRIORITY_GAS_PRICE" \
                    --value 1 0x2222222222222222222222222222222222222222)" \
                || ! hash="$(cast keccak "$raw")" || ! send_front "$from" "$raw" "$hash"; then
            seen="$seen; try $try: no tx sent to $from"
            break
        fi
        tx=""
        deadline=$((SECONDS + wait))
        while [[ -z "$tx" ]] && (( SECONDS < deadline )); do # every 0.1 s, so a pending tx is seen before its block
            tx="$(rpc_result "$to" eth_getTransactionByHash "[\"$hash\"]")"
            [[ -n "$tx" ]] || sleep 0.1
        done
        if [[ -z "$tx" ]]; then
            seen="$seen; try $try: $hash not at $name within $wait s"
            continue
        fi
        block="$(jq -r '.blockHash // empty' <<<"$tx")"
        [[ -n "$block" ]] || { echo "$hash pending at $name"; return 0; }
        miner="$(rpc_result "$to" eth_getBlockByHash "[\"$block\",false]" | jq -r '.miner // empty')"
        block="$(($(jq -r '.blockNumber' <<<"$tx")))"
        if [[ "${miner,,}" == "$recipient" ]]; then
            echo "$hash first seen in block #$block, which $name built"
            return 0
        fi
        seen="$seen; try $try: $hash first seen in block #$block, built by ${miner:-an unknown miner}"
    done
    echo "${seen#; }"
    return 1
}

if (( COMPOSERS >= 2 )); then
    echo "==> composer 2 holds a pure L2 tx sent to composer 1 before its block"
    if evidence="$(held_before_block "$(composer_port 1 l2-rpc)" "$(composer_port 2 l2-rpc)" \
            composer-2 "$(fee_recipient_of 2)")"; then
        ok "composer-2 held a pure L2 tx sent to composer-1 before its block: $evidence"
    else
        bad "composer-2 never held a pure L2 tx sent to composer-1 before its block: ${evidence:-no tx sent}"
    fi
fi

echo "==> composer restart: eez-composer-1"
since="$(now)"
STOPPED=eez-composer-1
kurtosis service stop "$ENCLAVE" eez-composer-1 >/dev/null
kurtosis service start "$ENCLAVE" eez-composer-1 >/dev/null
STOPPED=""
refresh_endpoints
if wait_until "$WAIT_SECS" joined 1 "$since"; then ok "the sequencer logged composer-1's join again"
else bad "the sequencer logged no join of composer-1 within $WAIT_SECS s of its restart"; fi
rich_slot 1 "after composer-1's restart"

echo "==> sequencer restart"
seq_up() { cast block-number --rpc-url "$SEQ_RPC" >/dev/null 2>&1; }
l1_moved() { local h; h="$(cast block-number --rpc-url "$L1" 2>/dev/null || echo 0)"; (( h > $1 )); }
hash_at() { cast block "$1" --field hash --rpc-url "$SEQ_RPC" 2>/dev/null || true; }
safe_kept() { [[ "$(hash_at "$1")" == "$2" ]]; }
safe="$(cast block safe --json --rpc-url "$SEQ_RPC")"
safe_number="$(cast to-dec "$(jq -r '.number' <<<"$safe")")"
safe_hash="$(jq -r '.hash' <<<"$safe")"
l1_height="$(cast block-number --rpc-url "$L1")"
STOPPED=eez-sequencer
kurtosis service stop "$ENCLAVE" eez-sequencer >/dev/null
wait_until 120 l1_moved "$l1_height" || bad "L1 did not move past #$l1_height while the sequencer was down"
since="$(now)"
kurtosis service start "$ENCLAVE" eez-sequencer >/dev/null
STOPPED=""
refresh_endpoints
wait_until "$WAIT_SECS" seq_up || { bad "the sequencer RPC did not come back"; exit 1; }
if wait_until "$WAIT_SECS" safe_kept "$safe_number" "$safe_hash"; then
    ok "safe block #$safe_number kept its hash $safe_hash across the restart"
else
    bad "block #$safe_number is $(hash_at "$safe_number") after the restart, was safe as $safe_hash"
fi
for n in $(seq 1 "$COMPOSERS"); do
    if wait_until "$WAIT_SECS" joined "$n" "$since"; then ok "composer-$n joined the restarted sequencer"
    else bad "composer-$n did not join the restarted sequencer within $WAIT_SECS s"; fi
done
for n in $(seq 1 "$COMPOSERS"); do rich_slot "$n" "after the sequencer's restart"; done

echo
(( FAILED == 0 )) || { echo "==> COMPOSERS TEST FAILED"; exit 1; }
echo "==> COMPOSERS TEST PASSED ($COMPOSERS composers)"
