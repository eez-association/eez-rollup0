#!/usr/bin/env bash
# usage: ha-status.sh
# One line per member of the selected enclave's sequencer group
# (KURTOSIS_ENCLAVE, default eez-sequencers) from its /status: leader or
# standby, Raft term, signed-head epoch, committed head, its own head, /ready
# and quarantine; then each composer's and follower's latest and safe heads.
set -uo pipefail
# shellcheck disable=SC1091
source "$(dirname "${BASH_SOURCE[0]}")/ha-lib.sh"

short() { echo "${1:0:10}"; }
head_of() { # <service> → "#<n> <hash> safe #<n>", or why there is none
    local latest safe
    latest="$(block_at "$1" latest 2>/dev/null)" || { echo "no answer"; return; }
    safe="$(block_at "$1" safe 2>/dev/null)" || safe="-"
    echo "#${latest% *} $(short "${latest#* }") safe #${safe% *}"
}

[[ -n "$(members)" ]] || { echo "enclave $KURTOSIS_ENCLAVE runs no sequencer group" >&2; exit 1; }
printf '%-16s %-3s %-8s %-5s %-14s %-20s %-26s %-6s %s\n' \
    member id role term epoch committed own ready quarantined
for m in $(members); do
    state="$(state_of "$m")"
    if [[ "$state" != running ]]; then
        printf '%-16s %-3s %s\n' "$m" "${m##*-}" "$state"
        continue
    fi
    if ! conductor "$m" GET /status; then
        printf '%-16s %-3s %-8s (/status: HTTP %s)  own %s\n' "$m" "${m##*-}" '?' "$CONDUCTOR_CODE" "$(head_of "$m")"
        continue
    fi
    status="$CONDUCTOR_BODY"
    role="$(jq -r 'if .metrics.state == "Leader" then "leader" elif .metrics.state == "Follower" then "standby" else (.metrics.state | ascii_downcase) end' <<<"$status")"
    ready=no
    conductor "$m" GET /ready && ready=yes
    printf '%-16s %-3s %-8s %-5s %-14s %-20s %-26s %-6s %s\n' "$m" "${m##*-}" "$role" \
        "$(jq -r '.metrics.current_term' <<<"$status")" \
        "$(jq -r '.state.epoch' <<<"$status")" \
        "$(jq -r '.state.head | if . then "#\(.number) \(.hash[0:10])" else "-" end' <<<"$status")" \
        "$(head_of "$m")" "$ready" "$(jq -r '.quarantined' <<<"$status")"
done
for s in $(services_like '^eez-composer-[0-9]+$') $(services_like '^eez-l2-(overlay-)?follower$'); do
    if [[ "$(state_of "$s")" == running ]]; then
        printf '%-26s %s\n' "$s" "$(head_of "$s")"
    else
        printf '%-26s %s\n' "$s" "$(state_of "$s")"
    fi
done
