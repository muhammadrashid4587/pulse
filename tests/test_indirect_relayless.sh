#!/usr/bin/env bash
# Integration test for relay-less indirect probes (1.9.0): when a
# direct probe goes unanswered past the ack timeout, the node
# escalates to indirect probes — but when no peer is available to
# relay, the escalation has nothing behind it: no PING_REQ ever
# goes out, and the probe still expires unanswered at twice the
# ack timeout and the peer is suspected. Before this the
# requester side counted the escalations out (indirect_requested,
# 1.6.0), the ones that got an answer (indirect_answered, 1.7.0)
# and the ones that ended in suspicion with a relay behind them
# (indirect_unanswered, 1.8.0), but a lone node escalating against
# its only peer — the target is never its own relay — looked
# exactly like a node whose escalations were still in flight,
# since requested, answered and unanswered all stayed 0. The
# probe cycle now counts each escalated pending probe that
# expires with no relay picked as indirect_relayless.
#  1. One live node, seeded only with a dead target that never
#     answers anything — no process listens on its port — with a
#     long suspect timeout, so the target stays SUSPECT and keeps
#     being probed and escalated instead of going DEAD and
#     leaving the table. There is no other peer, so no relay is
#     ever available.
#  2. METRICS indirect_relayless on node 1 reads at least 2 after
#     a few seconds of probing.
#  3. METRICS indirect_requested on node 1 stays 0: no PING_REQ
#     ever went out, since there was nobody to send one to.
#  4. METRICS indirect_answered and indirect_unanswered on node 1
#     both stay 0: no escalation had a relay behind it, so none
#     counts on either side of the old ledger.
#  5. METRICS, JSON and PROMETHEUS agree on indirect_relayless.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-relayless-test.XXXXXX")"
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

# indirect_relayless <control-port>: the counter out of a METRICS reply.
indirect_relayless() {
    ctl "$1" METRICS | sed -n 's/.*indirect_relayless=\([0-9]*\).*/\1/p' | head -1
}

# indirect_requested <control-port>: the same for indirect_requested.
indirect_requested() {
    ctl "$1" METRICS | sed -n 's/.*indirect_requested=\([0-9]*\).*/\1/p' | head -1
}

# indirect_unanswered <control-port>: the same for indirect_unanswered.
indirect_unanswered() {
    ctl "$1" METRICS | sed -n 's/.*indirect_unanswered=\([0-9]*\).*/\1/p' | head -1
}

# indirect_answered <control-port>: the same for indirect_answered.
indirect_answered() {
    ctl "$1" METRICS | sed -n 's/.*indirect_answered=\([0-9]*\).*/\1/p' | head -1
}

# json_indirect_relayless <control-port>: the same count out of JSON.
json_indirect_relayless() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
print(json.load(sys.stdin)['metrics']['indirect_relayless'])
"
}

# prom_indirect_relayless <control-port>: the same count out of PROMETHEUS.
prom_indirect_relayless() {
    ctl "$1" PROMETHEUS | sed -n 's/^pulse_indirect_relayless_total \([0-9]*\)$/\1/p'
}

mkdir -p "$TMP/n1"

# Port 17922/18922 (node 1, under test). The dead target is
# 127.0.0.1:17923, where nothing listens, so it never answers a
# PING — and it is the node's only peer, so no relay is ever
# available: the target is never its own relay and self is
# excluded too. The suspect timeout is 120 s and the dead
# retention 300 s, so the target sits SUSPECT for the whole test
# and keeps being probed and escalated instead of going DEAD and
# leaving the table.
(cd "$TMP/n1" && exec "$BIN" --port 17922 --control-port 18922 --seed 127.0.0.1:17923 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")

# 1. The node answers METRICS.
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18922 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node 1 answers METRICS"
else
    note fail "node 1 answers METRICS"
    tail -5 "$TMP/n1.log"
fi

# 2. Let node 1 probe the dead target for a few seconds: at a
# 100 ms probe interval the target is its only peer, so every
# cycle probes it, each unanswered PING escalates at the 100 ms
# ack timeout with no relay to ask and expires relay-less at
# the 200 ms suspect window — so the counter should climb well
# past 2. The target stays SUSPECT (120 s timeout), so the
# escalations keep coming for the whole wait.
sleep 6

# 3. METRICS indirect_relayless on node 1 reads at least 2.
RELAYLESS="$(indirect_relayless 18922)"
if [ -n "$RELAYLESS" ] && [ "$RELAYLESS" -ge 2 ]; then
    note ok "indirect_relayless is $RELAYLESS (dead target kept escalating with no relay to ask)"
else
    note fail "indirect_relayless is ${RELAYLESS:-?} (expected >= 2)"
    ctl 18922 METRICS
    ctl 18922 MEMBERS
fi

# 4. METRICS indirect_requested stays 0: no PING_REQ ever went
# out, since there was nobody to send one to.
REQUESTED="$(indirect_requested 18922)"
if [ -n "$REQUESTED" ] && [ "$REQUESTED" -eq 0 ]; then
    note ok "indirect_requested is 0 (no relay, so no PING_REQ ever went out)"
else
    note fail "indirect_requested is ${REQUESTED:-?} (expected 0)"
    ctl 18922 METRICS
fi

# 5. METRICS indirect_unanswered stays 0: every escalation was
# relay-less, so none counts as unanswered-with-a-relay.
UNANSWERED="$(indirect_unanswered 18922)"
if [ -n "$UNANSWERED" ] && [ "$UNANSWERED" -eq 0 ]; then
    note ok "indirect_unanswered is 0 (every escalation was relay-less)"
else
    note fail "indirect_unanswered is ${UNANSWERED:-?} (expected 0)"
    ctl 18922 METRICS
fi

# 6. METRICS indirect_answered stays 0: nothing ever answered,
# so no escalation counts on the other side of the ledger.
ANSWERED="$(indirect_answered 18922)"
if [ -n "$ANSWERED" ] && [ "$ANSWERED" -eq 0 ]; then
    note ok "indirect_answered is 0 (nothing ever answered)"
else
    note fail "indirect_answered is ${ANSWERED:-?} (expected 0)"
    ctl 18922 METRICS
fi

# 7. METRICS, JSON and PROMETHEUS agree on the count. The target
# is still SUSPECT, so the counter can still climb between reads
# — the same >= rule the unanswered test uses, never lower.
M_NOW="$(indirect_relayless 18922)"
J_NOW="$(json_indirect_relayless 18922)"
P_NOW="$(prom_indirect_relayless 18922)"
if [ -n "$M_NOW" ] && [ "$J_NOW" -ge "$M_NOW" ] && [ "$P_NOW" -ge "$M_NOW" ]; then
    note ok "indirect_relayless agrees across surfaces: METRICS $M_NOW, JSON $J_NOW, PROMETHEUS $P_NOW"
else
    note fail "indirect_relayless agrees across surfaces (METRICS ${M_NOW:-?}, JSON ${J_NOW:-?}, PROMETHEUS ${P_NOW:-?})"
fi

echo "test_indirect_relayless: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
