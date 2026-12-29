#!/usr/bin/env bash
# usage: ha-fault.sh <action> [args]   (enclave: KURTOSIS_ENCLAVE, default eez-sequencers)
#   kill <m>              SIGKILL member m (its service stops); start <m> brings it back
#   stop <m> | start <m>  stop (SIGTERM) or start member m's service
#   pause <m> | resume <m>  freeze or thaw m's container (docker pause)
#   transfer <to>         ask the leader to hand leadership to member <to> (/admin/transfer)
#   cut <m>               drop all Raft traffic between m and the other members
#   isolate <m>           drop all of m's traffic but loopback
#   cut-l1 <m>            drop m's traffic to and from the L1 RPC (el-1) and beacon (cl-1) nodes
#   heal <m>              undo cut, isolate and cut-l1 on m
#   delay <ms> [jitter_ms] [loss_pct]  delay the Raft traffic between all members by a round
#                         trip of <ms> (half on each side), +- jitter (half on each side),
#                         and drop loss_pct of it in each direction
#   delay-one <m> <ms>    delay only m's outgoing Raft traffic, by <ms> one way
#   clear                 undo all of it: rules and delays on every member, resume paused
#                         members and start stopped ones
# <m> is a member's number or service (eez-sequencer-<n>). Rules and delays live in the
# member's network namespace, set from a netshoot container sharing it, so a restart
# also clears them; they match the members' enclave addresses and the conductor port.
set -euo pipefail
# shellcheck disable=SC1091
source "$(dirname "${BASH_SOURCE[0]}")/ha-lib.sh"

TAG=eez-ha
usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0" >&2; exit 2; }
say() { echo "$(date -u +%FT%T.%3NZ) $*"; }
need_running() {
    local s
    s="$(state_of "$1")"
    [[ "$s" == running ]] || { echo "$1 is $s, not running" >&2; exit 1; }
}
peers_of() { local p; for p in $(members); do [[ "$p" == "$1" ]] || service_ip "$p"; done; }

drop_rules() { # <m> <iptables match...>: inserts the match as a DROP in INPUT (-s) and OUTPUT (-d) for each address in ADDRS
    local m="$1" script="" a
    shift
    for a in $ADDRS; do
        script+="iptables -I INPUT 1 -s $a $* -m comment --comment $TAG -j DROP && "
        script+="iptables -I OUTPUT 1 -d $a $* -m comment --comment $TAG -j DROP && "
    done
    in_netns "$m" "${script}iptables -S | grep -c -- '--comment $TAG'"
}
HEAL="iptables -S | grep -- '--comment $TAG' | sed 's/^-A /-D /' | while read -r r; do iptables \$r; done"
UNDELAY="for d in \$(ls /sys/class/net); do [ \$d = lo ] || tc qdisc del dev \$d root 2>/dev/null || true; done"

delay_on() { # <m> <one-way ms> <one-way jitter ms> <loss pct>: netem on m's Raft traffic to the other members
    local m="$1" ms="$2" jitter="$3" loss="$4" netem p filters=""
    netem="delay ${ms}ms"
    [[ "$jitter" == 0 ]] || netem+=" ${jitter}ms"
    [[ "$loss" == 0 ]] || netem+=" loss ${loss}%"
    for p in $(peers_of "$m"); do
        for side in dport sport; do
            filters+="tc filter add dev \$dev parent 1: protocol ip prio 1 u32 match ip dst $p/32 match ip $side $CONDUCTOR_PORT 0xffff flowid 1:4 && "
        done
    done
    p="$(peers_of "$m")"
    p="${p%%$'\n'*}"
    in_netns "$m" "set -e; dev=\$(ip -o route get $p | sed -n 's/.* dev \([^ ]*\).*/\1/p'); $UNDELAY
tc qdisc add dev \$dev root handle 1: prio bands 4 priomap 1 2 2 2 1 2 0 0 1 1 1 1 1 1 1 1
tc qdisc add dev \$dev parent 1:4 handle 40: netem $netem
${filters}tc qdisc show dev \$dev | grep netem"
}

half() { awk -v v="$1" 'BEGIN { print v / 2 }'; }

action="${1:-}"
[[ -n "$action" ]] || usage
shift
case "$action" in
    kill)
        m="$(member "${1:-}")"; need_running "$m"
        docker kill -s KILL "$(service_container "$m")" >/dev/null
        say "killed $m (SIGKILL)"
        kurtosis service stop "$KURTOSIS_ENCLAVE" "$m" >/dev/null 2>&1 || true
        ;;
    stop)
        m="$(member "${1:-}")"
        kurtosis service stop "$KURTOSIS_ENCLAVE" "$m" >/dev/null
        say "stopped $m"
        ;;
    start)
        m="$(member "${1:-}")"
        kurtosis service start "$KURTOSIS_ENCLAVE" "$m" >/dev/null
        say "started $m"
        ;;
    pause)
        m="$(member "${1:-}")"; need_running "$m"
        docker pause "$(service_container "$m")" >/dev/null
        say "paused $m"
        ;;
    resume)
        m="$(member "${1:-}")"
        docker unpause "$(service_container "$m")" >/dev/null
        say "resumed $m"
        ;;
    transfer)
        to="$(member "${1:-}")"
        from="$(leader)" || { echo "no member leads" >&2; exit 1; }
        if conductor "$from" POST "/admin/transfer/${to##*-}"; then
            say "asked leader $from to transfer leadership to $to: HTTP $CONDUCTOR_CODE"
        else
            say "leader $from refused the transfer to $to: HTTP $CONDUCTOR_CODE $CONDUCTOR_BODY"
            exit 1
        fi
        ;;
    cut)
        m="$(member "${1:-}")"; need_running "$m"
        ADDRS="$(peers_of "$m")"
        n="$(drop_rules "$m" -p tcp -m multiport --ports "$CONDUCTOR_PORT")"
        say "cut $m's Raft traffic to and from $(echo $ADDRS) ($n rules)"
        ;;
    isolate)
        m="$(member "${1:-}")"; need_running "$m"
        in_netns "$m" "iptables -I INPUT 1 ! -i lo -m comment --comment $TAG -j DROP && iptables -I OUTPUT 1 ! -o lo -m comment --comment $TAG -j DROP" >/dev/null
        say "isolated $m (all but loopback dropped)"
        ;;
    cut-l1)
        m="$(member "${1:-}")"; need_running "$m"
        ADDRS=""
        for s in el-1-reth-lighthouse cl-1-lighthouse-reth; do
            a="$(service_ip "$s")" && [[ -n "$a" ]] || { echo "no address for $s" >&2; exit 1; }
            ADDRS+=" $a"
        done
        n="$(drop_rules "$m")"
        say "cut $m from the L1 RPC and beacon nodes $ADDRS ($n rules)"
        ;;
    heal)
        m="$(member "${1:-}")"; need_running "$m"
        in_netns "$m" "$HEAL"
        say "healed $m (its $TAG rules removed)"
        ;;
    delay)
        ms="${1:-}" jitter="${2:-0}" loss="${3:-0}"
        [[ "$ms" =~ ^[0-9]+$ && "$jitter" =~ ^[0-9]+$ && "$loss" =~ ^[0-9.]+$ ]] || usage
        for m in $(members); do
            [[ "$(state_of "$m")" == running ]] || { say "skipped $m: $(state_of "$m")"; continue; }
            delay_on "$m" "$(half "$ms")" "$(half "$jitter")" "$loss" >/dev/null
            say "delayed $m's Raft traffic to the other members by $(half "$ms") ms +- $(half "$jitter") ms, loss $loss%"
        done
        say "Raft round trip between members: $ms ms +- $jitter ms"
        ;;
    delay-one)
        m="$(member "${1:-}")" ms="${2:-}"; need_running "$m"
        [[ "$ms" =~ ^[0-9]+$ ]] || usage
        delay_on "$m" "$ms" 0 0 >/dev/null
        say "delayed $m's outgoing Raft traffic by $ms ms one way"
        ;;
    clear)
        for m in $(members); do
            case "$(state_of "$m")" in
                paused) docker unpause "$(service_container "$m")" >/dev/null; say "resumed $m" ;;
                running) ;;
                *) kurtosis service start "$KURTOSIS_ENCLAVE" "$m" >/dev/null; say "started $m"; continue ;;
            esac
            in_netns "$m" "$HEAL; $UNDELAY"
            say "cleared $m's $TAG rules and delays"
        done
        ;;
    *) usage ;;
esac
