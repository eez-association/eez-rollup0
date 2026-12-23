#!/usr/bin/env bash
# Shared by ha-status.sh, ha-fault.sh and verify-sequencer-group.sh: the
# services of the selected enclave's sequencer group (eez.sequencers of 3 to
# 5), their addresses, JSON-RPC reads and authenticated conductor requests
# (docs/conductor.md). Reads go to each container's enclave address, which the
# Docker host reaches directly.

# shellcheck disable=SC1091
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export KURTOSIS_ENCLAVE="${KURTOSIS_ENCLAVE:-eez-sequencers}"
CONDUCTOR_PORT=9546
L2_RPC_PORT=18688
NETSHOOT=nicolaka/netshoot:v0.13

services_like() { # <ERE> → the enclave's services whose names match, by number
    { docker ps -a --filter "label=kurtosis_enclave_name=$KURTOSIS_ENCLAVE" \
        --format '{{.Label "kurtosis_service_name"}}' || true; } | grep -E "$1" | sort -uV || true
}

members() { services_like '^eez-sequencer-[0-9]+$'; }

member() { # <n | eez-sequencer-n> → the member's service
    case "$1" in
        eez-sequencer-[0-9]*) echo "$1" ;;
        ''|*[!0-9]*) echo "not a member: $1 (give its number or eez-sequencer-<n>)" >&2; return 1 ;;
        *) echo "eez-sequencer-$1" ;;
    esac
}

state_of() { # <service> → running, paused, exited, ... ("missing" without a container)
    local c
    c="$(service_container "$1" 2>/dev/null)" || { echo missing; return 0; }
    docker inspect -f '{{.State.Status}}' "$c"
}

service_ip() { # <service> → its enclave address, also while stopped
    local c
    c="$(service_container "$1")" || return 1
    docker inspect -f '{{range .NetworkSettings.Networks}}{{if .IPAddress}}{{.IPAddress}}{{else}}{{with .IPAMConfig}}{{.IPv4Address}}{{end}}{{end}}{{end}}' "$c"
}

l2_url() { echo "http://$(service_ip "$1"):$L2_RPC_PORT"; }

rpc() { # <url> <method> [params JSON] → the result as JSON; fails on no answer or an error
    local reply
    reply="$(curl -sf -m 10 -H 'content-type: application/json' \
        --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":${3:-[]}}" "$1")" || return 1
    jq -ce 'if .error then error(.error | tostring) else .result end' <<<"$reply"
}

block_at() { # <service> <tag | number> → "<number> <hash>"
    local tag="$2"
    [[ "$tag" =~ ^[0-9]+$ ]] && tag="$(printf '0x%x' "$tag")"
    rpc "$(l2_url "$1")" eth_getBlockByNumber "[\"$tag\",false]" \
        | jq -er '"\(.number) \(.hash)"' \
        | { read -r n h; echo "$((n)) $h"; }
}

# The bearer token and cluster identity every conductor request carries,
# read once from the first running member that answers every read: one that
# does not (an isolated member, say) is passed over.
CONDUCTOR_AUTH=()
conductor_auth() {
    (( ${#CONDUCTOR_AUTH[@]} )) && return 0
    local m c config registry rollup chain genesis
    for m in $(members); do
        [[ "$(state_of "$m")" == running ]] || continue
        c="$(service_container "$m")" || continue
        config="$(docker exec "$c" cat /identity/conductor.json 2>/dev/null)" || continue
        registry="" rollup=""
        read -r registry rollup < <(docker exec "$c" sh -c '. /out/deployments.env; echo "$EEZ_REGISTRY_ADDRESS $EEZ_ROLLUP_ID"') || true
        chain="$(rpc "$(l2_url "$m")" eth_chainId | jq -r .)" || chain=""
        genesis="$(block_at "$m" 0 | cut -d' ' -f2)" || genesis=""
        [[ -n "$rollup" && -n "$chain" && -n "$genesis" ]] || continue
        CONDUCTOR_AUTH=(
            -H "Authorization: Bearer $(jq -r .token <<<"$config")"
            -H "x-eez-cluster: $(jq -r .cluster <<<"$config"):$((chain)):$(cast to-check-sum-address "$registry"):$rollup:$genesis"
        )
        return 0
    done
    echo "no running member answers with the conductor config and the chain's identity" >&2
    return 1
}

# conductor <service> <GET|POST> <path>: sets CONDUCTOR_CODE (000 when the
# member does not answer) and CONDUCTOR_BODY; fails unless the code is 2xx.
CONDUCTOR_CODE="" CONDUCTOR_BODY=""
conductor() {
    local out
    conductor_auth || return 1
    out="$(curl -s -m 5 -X "$2" "${CONDUCTOR_AUTH[@]}" -w '\n%{http_code}' \
        "http://$(service_ip "$1"):$CONDUCTOR_PORT$3" || true)"
    CONDUCTOR_CODE="${out##*$'\n'}"
    CONDUCTOR_BODY="${out%$'\n'*}"
    [[ "$CONDUCTOR_CODE" == 2* ]]
}

leader() { # → the running member whose /ready answers 200 (it leads and a quorum confirms it), if any
    local m
    for m in $(members); do
        [[ "$(state_of "$m")" == running ]] || continue
        conductor "$m" GET /ready && { echo "$m"; return 0; }
    done
    return 1
}

in_netns() { # <service> <sh script>: runs the script in the service's network namespace, with NET_ADMIN
    local c
    c="$(service_container "$1")" || return 1
    docker run --rm --network "container:$c" --cap-add NET_ADMIN --entrypoint sh "$NETSHOOT" -c "$2"
}
