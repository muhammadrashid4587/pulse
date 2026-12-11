#!/usr/bin/env bash
# Integration test for requested indirect probes (1.6.0): when a
# direct probe goes unanswered, the node escalates to indirect
# probes — a PING_REQ to each relay — and each PING_REQ it sends
# as a requester counts as indirect_requested. Before this the
# requester side was silent: expired (1.3.0), dropped (1.4.0) and
# forwarded (1.5.0) only ever count what other nodes asked this
# node to relay, never what this node asked of others, so a node
# whose direct probes kept failing looked exactly like one whose
# probes were always answered.
#  1. Two live nodes: node 1 (under test) and node 2 (its relay).
#  2. Node 1 also seeds a dead target that never answers anything
#     — no process listens on its port — with a long suspect
#     timeout, so the target stays SUSPECT and keeps being probed
#     and escalated instead of going DEAD and leaving the table.
#  3. METRICS indirect_requested on node 1 reads at least 2 after
#     a few seconds of probing.
#  4. METRICS, JSON and PROMETHEUS agree on indirect_requested.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-requested-test.XXXXXX")"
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

# indirect_requested <control-port>: the counter out of a METRICS reply.
indirect_requested() {
    ctl "$1" METRICS | sed -n 's/.*indirect_requested=\([0-9]*\).*/\1/p' | head -1
}

# json_indirect_requested <control-port>: the same count out of JSON.
json_indirect_requested() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
print(json.load(sys.stdin)['metrics']['indirect_requested'])
"
}

# prom_indirect_requested <control-port>: the same count out of PROMETHEUS.
prom_indirect_requested() {
    ctl "$1" PROMETHEUS | sed -n 's/^pulse_indirect_requested_total \([0-9]*\)$/\1/p'
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17905/18905 (node 2, the live relay) and 17906/18906
# (node 1, under test). The dead target is 127.0.0.1:17907, where
# nothing listens, so it never answers a PING or a relayed PING.
# The suspect timeout is 120 s and the dead retention 300 s, so the
# target sits SUSPECT for the whole test and keeps being probed and
# escalated instead of going DEAD and leaving the table.
(cd "$TMP/n2" && exec "$BIN" --port 17905 --control-port 18905 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
(cd "$TMP/n1" && exec "$BIN" --port 17906 --control-port 18906 --seed 127.0.0.1:17905 --seed 127.0.0.1:17907 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")

# 1. Both nodes answer METRICS.
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18906 METRICS 2>/dev/null | head -1)"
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
    UP="$(ctl 18905 METRICS 2>/dev/null | head -1)"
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
# pick the target, each unanswered PING escalates to a PING_REQ
# at the live relay — so the counter should climb well past 2.
# The target stays SUSPECT (120 s timeout), so the escalations
# keep coming for the whole wait.
sleep 6

# 3. METRICS indirect_requested on node 1 reads at least 2.
REQUESTED="$(indirect_requested 18906)"
if [ -n "$REQUESTED" ] && [ "$REQUESTED" -ge 2 ]; then
    note ok "indirect_requested is $REQUESTED (dead target kept escalating)"
else
    note fail "indirect_requested is ${REQUESTED:-?} (expected >= 2)"
    ctl 18906 METRICS
    ctl 18906 MEMBERS
fi

# 4. METRICS, JSON and PROMETHEUS agree on the count. The target
# is still SUSPECT, so the counter can still climb between reads
# — the same >= rule the forwarded test uses, never lower.
M_NOW="$(indirect_requested 18906)"
J_NOW="$(json_indirect_requested 18906)"
P_NOW="$(prom_indirect_requested 18906)"
if [ -n "$M_NOW" ] && [ "$J_NOW" -ge "$M_NOW" ] && [ "$P_NOW" -ge "$M_NOW" ]; then
    note ok "indirect_requested agrees across surfaces: METRICS $M_NOW, JSON $J_NOW, PROMETHEUS $P_NOW"
else
    note fail "indirect_requested agrees across surfaces (METRICS ${M_NOW:-?}, JSON ${J_NOW:-?}, PROMETHEUS ${P_NOW:-?})"
fi

echo "test_indirect_requested: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
