#!/usr/bin/env bash
# Integration test for unanswered indirect probes (1.8.0): when a
# direct probe goes unanswered past the ack timeout, the node
# escalates to indirect probes — and when no answer arrives before
# the suspect timeout either, the peer is suspected. Before this
# the requester side counted only the escalations out
# (indirect_requested, 1.6.0) and the ones that got an answer
# (indirect_answered, 1.7.0), never the ones that ended in
# suspicion, so a node whose escalations all died looked exactly
# like one whose escalations were still in flight. The probe cycle
# now counts each escalated pending probe that expires unanswered
# at twice the ack timeout as indirect_unanswered.
#  1. Two live nodes: node 1 (under test) and node 2 (its relay),
#     plus a dead target that never answers anything — no process
#     listens on its port — with a long suspect timeout, so the
#     target stays SUSPECT and keeps being probed and escalated
#     instead of going DEAD and leaving the table.
#  2. METRICS indirect_unanswered on node 1 reads at least 2 after
#     a few seconds of probing.
#  3. METRICS indirect_requested on node 1 reads at least as many
#     as indirect_unanswered: every unanswered escalation was
#     first requested.
#  4. METRICS indirect_answered on node 1 stays 0: nothing ever
#     answered, so no escalation counts on the other side.
#  5. METRICS, JSON and PROMETHEUS agree on indirect_unanswered.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-unanswered-test.XXXXXX")"
PASS=0
FAIL=0

cleanup() {
    for f in "$TMP"/*.pid; do
        [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null
    done
    sleep 0.2
    rm -rf "$TMP"
}
trap cleanup EXIT

note() {
    if [ "$1" = "ok" ]; then PASS=$((PASS + 1)); echo "ok - $2";
    else FAIL=$((FAIL + 1)); echo "FAIL - $2"; fi
}

# ctl <control-port> <command...>: run pulse-ctl against a node.
ctl() {
    local port="$1"; shift
    "$CTL" "127.0.0.1:$port" "$@"
}

# indirect_unanswered <control-port>: the counter out of a METRICS reply.
indirect_unanswered() {
    ctl "$1" METRICS | sed -n 's/.*indirect_unanswered=\([0-9]*\).*/\1/p' | head -1
}

# indirect_requested <control-port>: the same for indirect_requested.
indirect_requested() {
    ctl "$1" METRICS | sed -n 's/.*indirect_requested=\([0-9]*\).*/\1/p' | head -1
}

# indirect_answered <control-port>: the same for indirect_answered.
indirect_answered() {
    ctl "$1" METRICS | sed -n 's/.*indirect_answered=\([0-9]*\).*/\1/p' | head -1
}

# json_indirect_unanswered <control-port>: the same count out of JSON.
json_indirect_unanswered() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
print(json.load(sys.stdin)['metrics']['indirect_unanswered'])
"
}

# prom_indirect_unanswered <control-port>: the same count out of PROMETHEUS.
prom_indirect_unanswered() {
    ctl "$1" PROMETHEUS | sed -n 's/^pulse_indirect_unanswered_total \([0-9]*\)$/\1/p'
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17911/18911 (node 2, the live relay) and 17912/18912
# (node 1, under test). The dead target is 127.0.0.1:17913, where
# nothing listens, so it never answers a PING or a relayed PING.
# The suspect timeout is 120 s and the dead retention 300 s, so the
# target sits SUSPECT for the whole test and keeps being probed and
# escalated instead of going DEAD and leaving the table.
(cd "$TMP/n2" && exec "$BIN" --port 17911 --control-port 18911 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
(cd "$TMP/n1" && exec "$BIN" --port 17912 --control-port 18912 --seed 127.0.0.1:17911 --seed 127.0.0.1:17913 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")

# 1. Both nodes answer METRICS.
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18912 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node 1 answers METRICS"
else
    note fail "node 1 answers METRICS"
    tail -5 "$TMP/n1.log"
fi
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18911 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node 2 answers METRICS"
else
    note fail "node 2 answers METRICS"
    tail -5 "$TMP/n2.log"
fi

# 2. Let node 1 probe the dead target for a few seconds: at a
# 100 ms probe interval over two peers, roughly half its cycles
# pick the target, each unanswered PING escalates at the 100 ms
# ack timeout and expires unanswered at the 200 ms suspect
# window — so the counter should climb well past 2. The target
# stays SUSPECT (120 s timeout), so the escalations keep coming
# for the whole wait.
sleep 6

# 3. METRICS indirect_unanswered on node 1 reads at least 2.
UNANSWERED="$(indirect_unanswered 18912)"
if [ -n "$UNANSWERED" ] && [ "$UNANSWERED" -ge 2 ]; then
    note ok "indirect_unanswered is $UNANSWERED (dead target kept escalating and never answering)"
else
    note fail "indirect_unanswered is ${UNANSWERED:-?} (expected >= 2)"
    ctl 18912 METRICS
    ctl 18912 MEMBERS
fi

# 4. METRICS indirect_requested reads at least as many as
# indirect_unanswered: every unanswered escalation was requested
# first, one PING_REQ per escalation here since node 2 is the
# only relay.
REQUESTED="$(indirect_requested 18912)"
if [ -n "$REQUESTED" ] && [ -n "$UNANSWERED" ] && [ "$REQUESTED" -ge "$UNANSWERED" ]; then
    note ok "indirect_requested is $REQUESTED (>= indirect_unanswered $UNANSWERED)"
else
    note fail "indirect_requested is ${REQUESTED:-?} (expected >= indirect_unanswered ${UNANSWERED:-?})"
    ctl 18912 METRICS
fi

# 5. METRICS indirect_answered stays 0: nothing ever answered, so
# no escalation counts on the other side of the ledger.
ANSWERED="$(indirect_answered 18912)"
if [ -n "$ANSWERED" ] && [ "$ANSWERED" -eq 0 ]; then
    note ok "indirect_answered is 0 (nothing ever answered)"
else
    note fail "indirect_answered is ${ANSWERED:-?} (expected 0)"
    ctl 18912 METRICS
fi

# 6. METRICS, JSON and PROMETHEUS agree on the count. The target
# is still SUSPECT, so the counter can still climb between reads
# — the same >= rule the requested test uses, never lower.
M_NOW="$(indirect_unanswered 18912)"
J_NOW="$(json_indirect_unanswered 18912)"
P_NOW="$(prom_indirect_unanswered 18912)"
if [ -n "$M_NOW" ] && [ "$J_NOW" -ge "$M_NOW" ] && [ "$P_NOW" -ge "$M_NOW" ]; then
    note ok "indirect_unanswered agrees across surfaces: METRICS $M_NOW, JSON $J_NOW, PROMETHEUS $P_NOW"
else
    note fail "indirect_unanswered agrees across surfaces (METRICS ${M_NOW:-?}, JSON ${J_NOW:-?}, PROMETHEUS ${P_NOW:-?})"
fi

echo "test_indirect_unanswered: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
