#!/usr/bin/env bash
# usage: verify-sequencer-group.sh   (enclave: KURTOSIS_ENCLAVE, default eez-sequencers)
# Checks the selected enclave's sequencer group, prints a table and exits 1 on
# any failure:
#   chain    every member, composer and the overlay follower returns the leader's
#            block hash at every height up to the lowest head among them, capped at
#            the committed head; the L1-only follower up to its own head. A node that
#            does not answer fails it. A difference must persist over three reads
#            10 s apart, since L1 may still replace a block near the tip.
#   l1       the L1-only follower's safe block is the rollup's commitment on L1
#            (within 120 s) and every member holds it at that height
#   standby  no standby holds a block above the committed head
#   logs     no panic in any L2 node's log, and no ERROR line of the conductor or the
#            replication in a member's log beyond EXPECTED_ERRORS below
# EEZ_VERIFY_FAKE_HASH_AT=<height> replaces the leader's hash at that height, to
# show that the chain check fails.
set -uo pipefail
# shellcheck disable=SC1091
source "$(dirname "${BASH_SOURCE[0]}")/ha-lib.sh"

# ERROR lines of a member that are part of a fault the test injected, as
# extended regular expressions on the line (none so far).
EXPECTED_ERRORS=()

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
FAILS=0
row() { # <check> <ok|FAIL> <detail>
    printf '%-8s %-5s %s\n' "$1" "$2" "$3"
    [[ "$2" == ok ]] || FAILS=$((FAILS + 1))
}

hashes() { # <service> <from> <to> → "<height> <hash>" lines; fails when the node does not answer
    local url lo hi n body
    url="$(l2_url "$1")" || return 1
    for ((lo = $2; lo <= $3; lo += 100)); do
        hi=$((lo + 99 < $3 ? lo + 99 : $3))
        body="$(for ((n = lo; n <= hi; n++)); do
            printf '{"jsonrpc":"2.0","id":%d,"method":"eth_getBlockByNumber","params":["0x%x",false]},' "$n" "$n"
        done)"
        curl -sf -m 30 -H 'content-type: application/json' --data "[${body%,}]" "$url" \
            | jq -er 'sort_by(.id)[] | "\(.id) \(.result.hash // "none")"' || return 1
    done
}

fake() { # applies EEZ_VERIFY_FAKE_HASH_AT to the leader's "<height> <hash>" lines
    awk -v at="${EEZ_VERIFY_FAKE_HASH_AT:--1}" \
        '$1 == at { $2 = "0x" sprintf("%064d", 0) } { print }'
}

mapfile -t MEMBERS < <(members)
(( ${#MEMBERS[@]} >= 3 )) || { echo "enclave $KURTOSIS_ENCLAVE runs no sequencer group" >&2; exit 1; }
LEADER="$(leader)" || { row chain FAIL "no member leads"; exit 1; }

# standby: each standby's head, read before the committed head so a write that
# passes it in between is not taken for a block above it.
declare -A OWN
for m in "${MEMBERS[@]}"; do
    [[ "$m" != "$LEADER" && "$(state_of "$m")" == running ]] || continue
    OWN[$m]="$(block_at "$m" latest | cut -d' ' -f1)" || OWN[$m]=""
done
conductor "$LEADER" GET /status || { row chain FAIL "$LEADER: /status HTTP $CONDUCTOR_CODE"; exit 1; }
COMMITTED="$(jq -er '.state.head.number' <<<"$CONDUCTOR_BODY")" \
    || { row chain FAIL "the log names no committed head"; exit 1; }
above=""
for m in "${!OWN[@]}"; do
    if [[ -z "${OWN[$m]}" ]]; then above+=" $m:no-answer"
    elif (( OWN[$m] > COMMITTED )); then above+=" $m:#${OWN[$m]}"; fi
done
if [[ -z "$above" ]]; then
    row standby ok "standbys $(for m in "${!OWN[@]}"; do printf '%s:#%s ' "$m" "${OWN[$m]}"; done)<= committed #$COMMITTED (leader $LEADER)"
else
    row standby FAIL "above committed #$COMMITTED:$above"
fi

# chain
LIVE=("${MEMBERS[@]}")
mapfile -t -O "${#LIVE[@]}" LIVE < <(services_like '^eez-composer-[0-9]+$')
mapfile -t -O "${#LIVE[@]}" LIVE < <(services_like '^eez-l2-overlay-follower$')
FOLLOWER=eez-l2-follower
TOP="$COMMITTED" silent=""
declare -A HEAD
for s in "${LIVE[@]}" "$FOLLOWER"; do
    HEAD[$s]="$(block_at "$s" latest 2>/dev/null | cut -d' ' -f1)" || HEAD[$s]=""
    if [[ -z "${HEAD[$s]}" ]]; then silent+=" $s"
    elif [[ "$s" != "$FOLLOWER" ]] && (( HEAD[$s] < TOP )); then TOP="${HEAD[$s]}"; fi
done
hashes "$LEADER" 0 "$TOP" | fake >"$TMP/ref" || { row chain FAIL "$LEADER does not answer"; exit 1; }
declare -A BAD
for s in "${LIVE[@]}" "$FOLLOWER"; do
    [[ "$s" == "$LEADER" || -z "${HEAD[$s]}" ]] && continue
    to=$((HEAD[$s] < TOP ? HEAD[$s] : TOP))
    hashes "$s" 0 "$to" >"$TMP/$s" || { silent+=" $s"; continue; }
    BAD[$s]="$(awk 'NR == FNR { ref[$1] = $2; next } ($1 in ref) && ref[$1] != $2 { printf "%s ", $1 }' "$TMP/ref" "$TMP/$s")"
done
for try in 1 2; do
    [[ -n "$(printf '%s' "${BAD[@]}" | tr -d ' ')" ]] || break
    sleep 10
    for s in "${!BAD[@]}"; do
        still=""
        for h in ${BAD[$s]}; do
            # A read without an answer leaves the difference standing.
            ours="$(block_at "$LEADER" "$h" | fake | cut -d' ' -f2)" || ours=""
            theirs="$(block_at "$s" "$h" | cut -d' ' -f2)" || theirs=""
            [[ -n "$ours" && "$ours" == "$theirs" ]] || still+="$h "
        done
        BAD[$s]="$still"
    done
done
differ=""
for s in "${!BAD[@]}"; do
    read -ra bad <<<"${BAD[$s]}"
    (( ${#bad[@]} )) && differ+=" $s at ${#bad[@]} heights from #${bad[0]} ($(grep "^${bad[0]} " "$TMP/ref" | cut -d' ' -f2 | cut -c1-12)… vs $(grep "^${bad[0]} " "$TMP/$s" | cut -d' ' -f2 | cut -c1-12)…)"
done
detail="$((${#LIVE[@]} + 1)) nodes agree with $LEADER on heights 0..#$TOP (committed #$COMMITTED; L1-only follower to #${HEAD[$FOLLOWER]:-?})"
if [[ -n "$silent$differ" ]]; then
    row chain FAIL "${silent:+no answer from:$silent;}${differ:+ differ:$differ}"
else
    row chain ok "$detail"
fi

# l1
L1="$(kurtosis port print "$KURTOSIS_ENCLAVE" el-1-reth-lighthouse rpc 2>/dev/null)"
[[ "$L1" == http* ]] || L1="http://$L1"
read -r REGISTRY ROLLUP < <(docker exec "$(service_container "$LEADER")" \
    sh -c '. /out/deployments.env; echo "$EEZ_REGISTRY_ADDRESS $EEZ_ROLLUP_ID"')
deadline=$((SECONDS + 120)) root="" safe=""
while :; do
    root="$(cast call "$REGISTRY" 'rollups(uint64)(address,bytes32,uint256)' "$ROLLUP" --rpc-url "$L1" 2>/dev/null | sed -n 2p)"
    safe="$(block_at "$FOLLOWER" safe 2>/dev/null)"
    [[ -n "$root" && "${safe#* }" == "$root" ]] && break
    (( SECONDS < deadline )) || break
    sleep 4
done
if [[ -n "$root" && "${safe#* }" == "$root" ]]; then
    off=""
    for m in "${MEMBERS[@]}"; do
        [[ "$(block_at "$m" "${safe% *}" 2>/dev/null | cut -d' ' -f2)" == "$root" ]] || off+=" $m"
    done
    if [[ -z "$off" ]]; then
        row l1 ok "L1-only follower safe #${safe% *} = L1 commitment ${root:0:18}…, held by every member"
    else
        row l1 FAIL "L1 commitment #${safe% *} ${root:0:18}… is not the block of:$off"
    fi
else
    row l1 FAIL "L1-only follower safe ${safe:-none} != L1 commitment ${root:-unread} for 120 s"
fi

# logs
panics="" errors=0 shown="" unread=""
for s in $(services_like '^eez-(sequencer|composer)-[0-9]+$') $(services_like '^eez-l2-(overlay-)?follower$'); do
    c="$(service_container "$s")" || { unread+=" $s"; continue; }
    docker logs "$c" 2>&1 | grep -E 'panicked at|"level":"ERROR"' >"$TMP/log"
    (( PIPESTATUS[0] == 0 )) || { unread+=" $s"; continue; }
    n="$(grep -c 'panicked at' "$TMP/log" || true)"
    (( n )) && panics+=" $s:$n"
    [[ "$s" == eez-sequencer-* ]] || continue
    grep -E '"level":"ERROR"' "$TMP/log" | grep -E '"target":"(eez_conductor|eez_sequencer|openraft)' >"$TMP/errors" || true
    for e in "${EXPECTED_ERRORS[@]}"; do grep -vE "$e" "$TMP/errors" >"$TMP/e2" || true; mv "$TMP/e2" "$TMP/errors"; done
    n="$(wc -l <"$TMP/errors")"
    errors=$((errors + n))
    (( n )) && shown+=" $s:$n [$(head -1 "$TMP/errors" | cut -c1-240)]"
done
if [[ -z "$panics$unread" && "$errors" == 0 ]]; then
    row logs ok "no panic; no unexpected conductor ERROR"
else
    row logs FAIL "${unread:+no log read from:$unread; }${panics:+panics:$panics; }${errors} unexpected conductor ERROR lines:$shown"
fi

(( FAILS == 0 )) || { echo "verify-sequencer-group: $FAILS check(s) failed" >&2; exit 1; }
echo "verify-sequencer-group: PASS"
