#!/usr/bin/env bash
# Integration test for indirect-probe relays (1.2.0): a PING_REQ goes
# to an ALIVE peer first — a SUSPECT peer is asked to relay only
# when no ALIVE peer can fill the slot. Three nodes start — node 1
# from a peer file that also lists two peers that never start — with
# a 60 s suspect timeout, so the never-started peers sit SUSPECT on
# node 1 long enough to observe; node 1 keeps probing them, each
# timed-out direct probe escalating to a PING_REQ, and the PING_REQ
# counts per peer — read off the live METRICS TRAFFIC lines and the
# JSON traffic objects — must show the relay traffic going only to
# the two ALIVE peers. Two ALIVE peers matter: the fanout is two,
# so with only one ALIVE peer the second slot falls back to a
# SUSPECT peer by design, and the SUSPECT counts would move. The
# never-started peers are deliberate: if nodes 4 and 5 ran and were
# killed, nodes 2 and 3 would detect their deaths and gossip DEAD
# to node 1 before node 1's own probe cycle ever timed out on them,
# so node 1 would never escalate a probe and no PING_REQ would fire
# at all.
#  1. Three nodes converge from the peer files.
#  2. Node 1 marks both never-started peers SUSPECT itself.
#  3. Over the next 5 s the ping_req sent count to each ALIVE peer
#     (nodes 2 and 3) grows, while the counts to the two SUSPECT
#     peers do not move from the baseline read taken once both are
#     SUSPECT — a PING_REQ sent to a SUSPECT peer while it was
#     still ALIVE, in the ~200 ms between the first probe and the
#     suspicion, is in the baseline, not in the delta. JSON agrees
#     with METRICS on all four counts.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-ping-req-relays-test.XXXXXX")"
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

# traffic_field <line> <direction> <kind>: print the count for one
# kind out of a TRAFFIC line's sent=/recv= field.
traffic_field() {
    local line="$1" dir="$2" kind="$3" field
    field="$(echo "$line" | sed -n "s/.* $dir=\\([^ ]*\\).*/\\1/p")"
    echo "$field" | tr ',' '\n' | sed -n "s/^$kind://p"
}

# tf0 <line> <direction> <kind>: traffic_field, or 0 when the line
# is absent — a member with no TRAFFIC line exchanged nothing.
tf0() {
    local v
    v="$(traffic_field "$1" "$2" "$3")"
    [ -n "$v" ] && echo "$v" || echo 0
}

# ping_req_sent <control-port> <member-id>: the ping_req count out
# of the member's TRAFFIC line in a METRICS reply, 0 when absent.
ping_req_sent() {
    local line
    line="$(ctl "$1" METRICS | grep "^TRAFFIC $2 " || true)"
    tf0 "$line" sent ping_req
}

# json_ping_req_sent <control-port> <member-id>: the same count out
# of the member's traffic object in a JSON reply.
json_ping_req_sent() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '$2':
        print(m.get('traffic', {}).get('sent', {}).get('ping_req', 0))
        break
"
}

mkdir -p "$TMP/n1" "$TMP/n2" "$TMP/n3"

# Ports 17991-17995 (gossip) and 18991-18995 (control) so this test
# never clashes with the other suites. 17994 and 17995 are listed
# in node 1's peer file but never started: the probed-but-never-
# answering peers node 1 suspects itself.
cat > "$TMP/peers1" <<'EOF'
127.0.0.1:17991
127.0.0.1:17992
127.0.0.1:17993
127.0.0.1:17994
127.0.0.1:17995
EOF
cat > "$TMP/peers23" <<'EOF'
127.0.0.1:17991
127.0.0.1:17992
127.0.0.1:17993
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17991 --peer-file "$TMP/peers1" --control-port 18991 --suspect-timeout-ms 60000 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17992 --peer-file "$TMP/peers23" --control-port 18992 --suspect-timeout-ms 60000 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
(cd "$TMP/n3" && exec "$BIN" --port 17993 --peer-file "$TMP/peers23" --control-port 18993 --suspect-timeout-ms 60000 --dead-retention 120 > "$TMP/n3.log" 2>&1 & echo $! > "$TMP/n3.pid")

# 1. Three nodes converge from the peer files.
if wait_for "$TMP/n1.log" "STATUS alive=3" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=3" 10 \
   && wait_for "$TMP/n3.log" "STATUS alive=3" 10; then
    note ok "3 nodes converge from the peer files"
else
    note fail "3 nodes converge from the peer files"
    for f in n1 n2 n3; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# 2. Node 1 suspects both never-started peers itself (local probe
# timeouts, not gossip — no other node knows them at first).
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17994" 10 \
   && wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17995" 10; then
    note ok "node 1 marks both never-started peers SUSPECT"
else
    note fail "node 1 marks both never-started peers SUSPECT"
    tail -5 "$TMP/n1.log"
fi

# 3. Baseline the ping_req sent counts once both peers are SUSPECT,
# then wait 5 s while node 1 keeps probing the dead peers — each
# timed-out direct probe escalates to a PING_REQ — and re-read.
BASE_A2="$(ping_req_sent 18991 127.0.0.1:17992)"
BASE_A3="$(ping_req_sent 18991 127.0.0.1:17993)"
BASE_S4="$(ping_req_sent 18991 127.0.0.1:17994)"
BASE_S5="$(ping_req_sent 18991 127.0.0.1:17995)"
sleep 5
AFTER_A2="$(ping_req_sent 18991 127.0.0.1:17992)"
AFTER_A3="$(ping_req_sent 18991 127.0.0.1:17993)"
AFTER_S4="$(ping_req_sent 18991 127.0.0.1:17994)"
AFTER_S5="$(ping_req_sent 18991 127.0.0.1:17995)"
JSON_A2="$(json_ping_req_sent 18991 127.0.0.1:17992)"
JSON_A3="$(json_ping_req_sent 18991 127.0.0.1:17993)"
JSON_S4="$(json_ping_req_sent 18991 127.0.0.1:17994)"
JSON_S5="$(json_ping_req_sent 18991 127.0.0.1:17995)"

if [ "$AFTER_A2" -gt "$BASE_A2" ] \
   && [ "$AFTER_A3" -gt "$BASE_A3" ] \
   && [ "$AFTER_S4" = "$BASE_S4" ] \
   && [ "$AFTER_S5" = "$BASE_S5" ] \
   && [ "$JSON_A2" -ge "$AFTER_A2" ] \
   && [ "$JSON_A3" -ge "$AFTER_A3" ] \
   && [ "$JSON_S4" = "$AFTER_S4" ] \
   && [ "$JSON_S5" = "$AFTER_S5" ]; then
    note ok "PING_REQ goes only to ALIVE relays: node 2 ping_req sent $BASE_A2 -> $AFTER_A2 (JSON $JSON_A2), node 3 $BASE_A3 -> $AFTER_A3 (JSON $JSON_A3), SUSPECT peers frozen at $BASE_S4 / $BASE_S5 (JSON $JSON_S4 / $JSON_S5)"
else
    note fail "PING_REQ goes only to ALIVE relays (node 2 ping_req sent $BASE_A2 -> $AFTER_A2, JSON $JSON_A2; node 3 $BASE_A3 -> $AFTER_A3, JSON $JSON_A3; node 4 $BASE_S4 -> $AFTER_S4, JSON $JSON_S4; node 5 $BASE_S5 -> $AFTER_S5, JSON $JSON_S5)"
    ctl 18991 METRICS
fi

echo "test_ping_req_relays: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
