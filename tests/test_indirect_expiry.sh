#!/usr/bin/env bash
# Integration test for relayed indirect probes expiring (1.3.0): a
# PING_REQ this node takes on as a relay leaves a pending entry that
# only an ACK from the target closes — when the target never answers,
# nothing ever cleared it, so after 32 unanswered relays the table
# was full and the node silently stopped relaying anything, forever.
# The probe cycle now sweeps relay entries older than 2 x the ack
# timeout, counts each expiry as indirect_expired, and the relay
# keeps relaying instead of going quiet.
#  1. Two nodes converge; node 1's peer file also lists a silent
#     stand-in target that counts PINGs by sender id and never
#     answers, so node 1 suspects it and escalates every timed-out
#     direct probe to a PING_REQ via node 2.
#  2. Node 2's METRICS indirect_expired climbs past 32 — a full
#     relay table's worth drained — proving the sweep runs.
#  3. After that, the stand-in keeps receiving relay PINGs from
#     node 2 (counted by sender id, so node 1's direct PINGs to the
#     same target do not pollute the count) — proving the relay
#     still relays after its table would have filled.
#  4. METRICS, JSON and PROMETHEUS agree on indirect_expired.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-expiry-test.XXXXXX")"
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

# indirect_expired <control-port>: the counter out of a METRICS reply.
indirect_expired() {
    ctl "$1" METRICS | sed -n 's/.*indirect_expired=\([0-9]*\).*/\1/p' | head -1
}

# json_indirect_expired <control-port>: the same count out of JSON.
json_indirect_expired() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
print(json.load(sys.stdin)['metrics']['indirect_expired'])
"
}

# prom_indirect_expired <control-port>: the same count out of PROMETHEUS.
prom_indirect_expired() {
    ctl "$1" PROMETHEUS | sed -n 's/^pulse_indirect_expired_total \([0-9]*\)$/\1/p'
}

# relay_pings: PINGs the stand-in target received from the relay
# (node 2, 127.0.0.1:17982) — the PING carries its sender id, so
# node 1's direct PINGs to the same target are a separate count.
relay_pings() {
    grep -c "^PING 127.0.0.1:17982$" "$TMP/target.log" 2>/dev/null || echo 0
}

# The silent target: a UDP speaker that logs every PING with its
# sender id and never answers — a target that never answers is what
# strands a relay entry. One bound socket only: it never sends.
cat > "$TMP/target.py" <<'EOF'
import socket

port = 17983
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.bind(("127.0.0.1", port))
sock.settimeout(0.2)
with open("TARGET_LOG", "a") as log:
    while True:
        try:
            data, _ = sock.recvfrom(4096)
        except socket.timeout:
            continue
        parts = data.decode(errors="ignore").split()
        if len(parts) >= 3 and parts[0] == "PING":
            log.write("PING %s\n" % parts[2])
            log.flush()
EOF
sed -i "s|TARGET_LOG|$TMP/target.log|" "$TMP/target.py"

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17981-17982 (gossip) and 18981-18982 (control); 17983 is the
# silent stand-in target, listed in node 1's peer file but never a
# node — node 1 probes it, suspects it, and escalates to PING_REQ.
cat > "$TMP/peers1" <<'EOF'
127.0.0.1:17981
127.0.0.1:17982
127.0.0.1:17983
EOF
cat > "$TMP/peers2" <<'EOF'
127.0.0.1:17981
127.0.0.1:17982
EOF

(python3 "$TMP/target.py" > "$TMP/target.out" 2>&1 & echo $! > "$TMP/target.pid")
(cd "$TMP/n1" && exec "$BIN" --port 17981 --peer-file "$TMP/peers1" --control-port 18981 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17982 --peer-file "$TMP/peers2" --control-port 18982 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

# 1. Two nodes converge.
if wait_for "$TMP/n1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "2 nodes converge from the peer files"
else
    note fail "2 nodes converge from the peer files"
    for f in n1 n2; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# 2. Node 1 suspects the never-answering target itself.
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17983" 10; then
    note ok "node 1 marks the silent target SUSPECT"
else
    note fail "node 1 marks the silent target SUSPECT"
    tail -5 "$TMP/n1.log"
fi

# 3. Node 2's relay table drains a full table's worth: poll until
# indirect_expired passes 32. Before the fix this stayed 0 forever
# — the relay table filled and never drained.
EXPIRED=""
for _ in $(seq 1 120); do
    EXPIRED="$(indirect_expired 18982)"
    [ -n "$EXPIRED" ] && [ "$EXPIRED" -ge 32 ] && break
    sleep 0.5
done
if [ -n "$EXPIRED" ] && [ "$EXPIRED" -ge 32 ]; then
    note ok "node 2 expired $EXPIRED relayed indirect probes (a full 32-slot table drained)"
else
    note fail "node 2 expired only ${EXPIRED:-?} relayed indirect probes (expected >= 32)"
    ctl 18982 METRICS
fi

# 4. The relay still relays after its table would have filled: the
# stand-in's relay-PING count grows over 3 s, and it already holds
# at least a full table's worth of relayed PINGs.
RELAY_BEFORE="$(relay_pings)"
sleep 3
RELAY_AFTER="$(relay_pings)"
if [ "$RELAY_BEFORE" -ge 32 ] && [ "$RELAY_AFTER" -gt "$RELAY_BEFORE" ]; then
    note ok "relay keeps relaying: PINGs from node 2 to the silent target $RELAY_BEFORE -> $RELAY_AFTER"
else
    note fail "relay keeps relaying (PINGs from node 2 to the silent target $RELAY_BEFORE -> $RELAY_AFTER, expected >= 32 and growing)"
fi

# 5. METRICS, JSON and PROMETHEUS agree on the count, and it keeps
# climbing — the sweep keeps draining, it is not a one-off. The
# three reads are sequential and the counter is live, so JSON and
# PROMETHEUS may read a count or two higher than METRICS did — the
# same >= rule the relay test uses — but never lower.
M_NOW="$(indirect_expired 18982)"
J_NOW="$(json_indirect_expired 18982)"
P_NOW="$(prom_indirect_expired 18982)"
if [ -n "$M_NOW" ] && [ "$J_NOW" -ge "$M_NOW" ] && [ "$P_NOW" -ge "$M_NOW" ] \
   && [ "$M_NOW" -gt "$EXPIRED" ]; then
    note ok "indirect_expired agrees across surfaces and keeps climbing: METRICS $M_NOW, JSON $J_NOW, PROMETHEUS $P_NOW (was $EXPIRED)"
else
    note fail "indirect_expired agrees across surfaces (METRICS ${M_NOW:-?}, JSON ${J_NOW:-?}, PROMETHEUS ${P_NOW:-?}, was $EXPIRED)"
fi

echo "test_indirect_expiry: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
