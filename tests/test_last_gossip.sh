#!/usr/bin/env bash
# Integration test for time since last gossip per member (0.90.0):
# each member in JSON carries "last_gossip_ms" — how long since
# this node last received a GOSSIP, SYNC or JOIN datagram from the
# member, in ms, null for self and for a peer never heard gossiping
# from — METRICS carries one "LASTGOSSIP <id> <ms>" line per member
# heard gossiping from, and PROMETHEUS carries one
# pulse_member_last_gossip_ms gauge sample per member heard gossiping
# from, so an operator can see a peer that stopped gossiping while
# it still answers probes — before the STALL warning even fires.
# The values are read off the live control-plane replies and parsed,
# not grepped from source.
#  1. Two nodes start from one shared --peer-file (which also lists
#     a third peer that never starts) and converge on alive=2, with
#     a 10 s suspect timeout so the peer stays SUSPECT long enough
#     to observe.
#  2. While both are ALIVE the live peer's JSON last_gossip_ms is a
#     number in [0, 10000), the METRICS reply has a matching
#     LASTGOSSIP line, and the PROMETHEUS reply has a matching
#     pulse_member_last_gossip_ms sample — while self reports
#     last_gossip_ms null and has no LASTGOSSIP line or gauge sample,
#     and the never-started peer reports null and has neither.
#  3. Kill node 2 with SIGKILL (a crash, so no graceful-leave
#     announcement): node 1 marks it SUSPECT, and its JSON
#     last_gossip_ms keeps growing between two reads a second apart
#     — the silence clock, not a frozen value — while the
#     LASTGOSSIP line and the gauge sample stay present.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-last-gossip-ms-test.XXXXXX)"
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

# wait_for <logfile> <pattern> <timeout-seconds>
wait_for() {
    local log="$1" pat="$2" timeout="$3" i
    for i in $(seq 1 $((timeout * 5))); do
        if grep -Eq "$pat" "$log" 2>/dev/null; then return 0; fi
        sleep 0.2
    done
    return 1
}

# ctl <control-port> <command...>: run pulse-ctl against a node.
ctl() {
    local port="$1"; shift
    "$CTL" "127.0.0.1:$port" "$@"
}

# json_last_gossip_ms <control-port> <member-id>: print the member's
# last_gossip_ms as JSON ("null" when self or never heard gossiping
# from), parsed from the live JSON reply with python3.
json_last_gossip_ms() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '$2':
        print(json.dumps(m.get('last_gossip_ms')))
        break
"
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17951-17952 (gossip) and 18951-18952 (control) so this test
# never clashes with the other suites. 17959 is listed but never
# started: the never-heard-gossiping-from peer.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17951
127.0.0.1:17952
127.0.0.1:17959
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17951 --peer-file "$TMP/peers" --control-port 18951 --suspect-timeout-ms 10000 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17952 --peer-file "$TMP/peers" --control-port 18952 --suspect-timeout-ms 10000 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

# 1. Both nodes converge from the peer file.
if wait_for "$TMP/n1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "2 nodes converge from the peer file"
else
    note fail "2 nodes converge from the peer file"
    for f in n1 n2; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# The JSON reply is still one valid JSON object on one line.
if ctl 18951 JSON | sed -n '1p' | python3 -c "import json,sys; json.load(sys.stdin)" 2>/dev/null; then
    note ok "JSON reply parses as JSON with last_gossip_ms present"
else
    note fail "JSON reply parses as JSON with last_gossip_ms present"
    ctl 18951 JSON
fi

# 2. While both are ALIVE, the live peer's last_gossip_ms is a number
# in [0, 10000); self and the never-started peer report null.
PEER_GOSSIP="$(json_last_gossip_ms 18951 127.0.0.1:17952)"
SELF_GOSSIP="$(json_last_gossip_ms 18951 127.0.0.1:17951)"
DEAD_GOSSIP="$(json_last_gossip_ms 18951 127.0.0.1:17959)"
if python3 -c "exit(0 if 0 <= float('$PEER_GOSSIP') < 10000 else 1)" 2>/dev/null \
   && [ "$SELF_GOSSIP" = "null" ] && [ "$DEAD_GOSSIP" = "null" ]; then
    note ok "JSON last_gossip_ms for the live peer is a number in range ($PEER_GOSSIP ms), self and never-started peer null"
else
    note fail "JSON last_gossip_ms for the live peer is a number in range (peer '$PEER_GOSSIP', self '$SELF_GOSSIP', never-started '$DEAD_GOSSIP')"
    ctl 18951 JSON
fi

# METRICS: one "LASTGOSSIP <id> <ms>" line for the live peer, with
# the value in range, and none for self or the never-started peer.
# It rides after the LASTSEEN lines, like the RTT lines ride after
# it.
METRICS_GOSSIP="$(ctl 18951 METRICS | grep '^LASTGOSSIP 127.0.0.1:17952 ' || true)"
METRICS_SELF="$(ctl 18951 METRICS | grep '^LASTGOSSIP 127.0.0.1:17951 ' || true)"
METRICS_NEVER="$(ctl 18951 METRICS | grep '^LASTGOSSIP 127.0.0.1:17959 ' || true)"
METRICS_MS="$(echo "$METRICS_GOSSIP" | awk '{print $3}')"
if [ -n "$METRICS_GOSSIP" ] && [ -z "$METRICS_SELF" ] && [ -z "$METRICS_NEVER" ] \
   && python3 -c "exit(0 if 0 <= float('$METRICS_MS') < 10000 else 1)" 2>/dev/null; then
    note ok "METRICS carries a LASTGOSSIP line for the peer ($METRICS_GOSSIP), none for self or the never-started peer"
else
    note fail "METRICS carries a LASTGOSSIP line for the peer (got '$METRICS_GOSSIP', self '$METRICS_SELF', never-started '$METRICS_NEVER')"
    ctl 18951 METRICS
fi

# The LASTGOSSIP lines ride after the LASTSEEN lines and before the
# RTT lines, in the same order as the other per-member lines.
METRICS_ORDER="$(ctl 18951 METRICS | grep -n '^LASTSEEN \|^LASTGOSSIP \|^RTT ' | head -3)"
SEEN_LINE="$(echo "$METRICS_ORDER" | grep '^.*:LASTSEEN ' | head -1 | cut -d: -f1)"
GOSSIP_LINE="$(echo "$METRICS_ORDER" | grep '^.*:LASTGOSSIP ' | head -1 | cut -d: -f1)"
RTT_LINE="$(echo "$METRICS_ORDER" | grep '^.*:RTT ' | head -1 | cut -d: -f1)"
if [ -n "$SEEN_LINE" ] && [ -n "$GOSSIP_LINE" ] && [ -n "$RTT_LINE" ] \
   && [ "$SEEN_LINE" -lt "$GOSSIP_LINE" ] && [ "$GOSSIP_LINE" -lt "$RTT_LINE" ]; then
    note ok "LASTGOSSIP lines ride after the LASTSEEN lines and before the RTT lines"
else
    note fail "LASTGOSSIP lines ride after the LASTSEEN lines and before the RTT lines (order: $METRICS_ORDER)"
fi

# PROMETHEUS: one pulse_member_last_gossip_ms sample for the live
# peer, with the value in range, and none for self or the
# never-started peer.
PROM_GOSSIP="$(ctl 18951 PROMETHEUS | grep '^pulse_member_last_gossip_ms{member="127.0.0.1:17952"} ' || true)"
PROM_SELF="$(ctl 18951 PROMETHEUS | grep '^pulse_member_last_gossip_ms{member="127.0.0.1:17951"} ' || true)"
PROM_NEVER="$(ctl 18951 PROMETHEUS | grep '^pulse_member_last_gossip_ms{member="127.0.0.1:17959"} ' || true)"
PROM_MS="$(echo "$PROM_GOSSIP" | awk '{print $2}')"
if [ -n "$PROM_GOSSIP" ] && [ -z "$PROM_SELF" ] && [ -z "$PROM_NEVER" ] \
   && python3 -c "exit(0 if 0 <= float('$PROM_MS') < 10000 else 1)" 2>/dev/null; then
    note ok "PROMETHEUS carries a pulse_member_last_gossip_ms sample for the peer ($PROM_GOSSIP), none for self or the never-started peer"
else
    note fail "PROMETHEUS carries a pulse_member_last_gossip_ms sample for the peer (got '$PROM_GOSSIP', self '$PROM_SELF', never-started '$PROM_NEVER')"
    ctl 18951 PROMETHEUS
fi

# 3. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the death through probing.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17952" 10; then
    note ok "node 1 marks the crashed peer SUSPECT"
else
    note fail "node 1 marks the crashed peer SUSPECT"
    tail -5 "$TMP/n1.log"
fi

# JSON: the SUSPECT peer's last_gossip_ms is a number that keeps
# growing — the silence clock — read twice a second apart.
GOSSIP1="$(json_last_gossip_ms 18951 127.0.0.1:17952)"
sleep 1
GOSSIP2="$(json_last_gossip_ms 18951 127.0.0.1:17952)"
if python3 -c "exit(0 if 0 <= float('$GOSSIP1') < float('$GOSSIP2') else 1)" 2>/dev/null; then
    note ok "JSON last_gossip_ms for the crashed peer grows while it is silent ($GOSSIP1 ms -> $GOSSIP2 ms)"
else
    note fail "JSON last_gossip_ms for the crashed peer grows while it is silent (first '$GOSSIP1', second '$GOSSIP2')"
    ctl 18951 JSON
fi

# METRICS and PROMETHEUS still carry the peer's line/sample while
# it sits SUSPECT — a silent peer is still a heard-gossiping-from peer.
METRICS_SUSPECT="$(ctl 18951 METRICS | grep '^LASTGOSSIP 127.0.0.1:17952 ' || true)"
PROM_SUSPECT="$(ctl 18951 PROMETHEUS | grep '^pulse_member_last_gossip_ms{member="127.0.0.1:17952"} ' || true)"
if [ -n "$METRICS_SUSPECT" ] && [ -n "$PROM_SUSPECT" ]; then
    note ok "METRICS and PROMETHEUS still carry the crashed peer's LASTGOSSIP line/sample while SUSPECT"
else
    note fail "METRICS and PROMETHEUS still carry the crashed peer's LASTGOSSIP line/sample while SUSPECT (metrics '$METRICS_SUSPECT', prom '$PROM_SUSPECT')"
fi

echo "test_last_gossip: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
