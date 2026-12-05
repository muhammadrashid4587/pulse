#!/usr/bin/env bash
# Integration test for forwarded indirect probes (1.5.0): a PING_REQ
# this node takes on as a relay leaves a pending entry in the relay
# table, and when the target answers, the node forwards the ACK back
# to the requester — the indirect leg doing its job. Before this the
# success was silent: expired (1.3.0) and dropped (1.4.0) were
# counted, but a relay that kept saving peers from false suspicion
# looked exactly like one whose targets never answered. The handler
# now counts each forwarded ACK as indirect_forwarded.
#  1. One lone node, no peers, so nothing else sends it PING_REQs.
#  2. A Python stand-in plays both sides: as requester it sends 5
#     PING_REQs for a target, as target it answers every PING from
#     the relay with an ACK — and counts the ACKs the relay
#     forwards back to the requester.
#  3. METRICS indirect_forwarded reads at least 4, and at least as
#     many as the stand-in saw forwarded.
#  4. METRICS, JSON and PROMETHEUS agree on indirect_forwarded.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-forwarded-test.XXXXXX")"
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

# indirect_forwarded <control-port>: the counter out of a METRICS reply.
indirect_forwarded() {
    ctl "$1" METRICS | sed -n 's/.*indirect_forwarded=\([0-9]*\).*/\1/p' | head -1
}

# json_indirect_forwarded <control-port>: the same count out of JSON.
json_indirect_forwarded() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
print(json.load(sys.stdin)['metrics']['indirect_forwarded'])
"
}

# prom_indirect_forwarded <control-port>: the same count out of PROMETHEUS.
prom_indirect_forwarded() {
    ctl "$1" PROMETHEUS | sed -n 's/^pulse_indirect_forwarded_total \([0-9]*\)$/\1/p'
}

# The stand-in: one process playing requester and target. As
# requester (127.0.0.1:17896) it sends 5 PING_REQs for the target
# (127.0.0.1:17897) to the relay; as target it answers every PING
# the relay sends it with an ACK carrying the PING's seq and its own
# id, and counts the ACKs the relay forwards back to the requester.
# Four sockets, like the expiry test's one bound socket and the
# dropped test's connected one: a bound socket only receives, and
# this sandbox blocks sendto on a socket that was never connect()ed,
# so each side sends on a socket connected to the relay and receives
# on its own bound socket.
cat > "$TMP/forward.py" <<'EOF'
import select
import socket
import sys
import time

RELAY = ("127.0.0.1", 17895)
REQUESTER = ("127.0.0.1", 17896)
TARGET = ("127.0.0.1", 17897)

recv_req = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
recv_req.bind(REQUESTER)
recv_req.setblocking(False)
send_req = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
send_req.connect(RELAY)

recv_tgt = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
recv_tgt.bind(TARGET)
recv_tgt.setblocking(False)
send_tgt = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
send_tgt.connect(RELAY)

# 5 PING_REQs, seqs 101-105, one per relay slot — far under the
# 32-slot table, so none drops; the target answers at once, far
# inside the 200 ms sweep window, so none expires.
for seq in range(101, 106):
    msg = "PING_REQ %d %s %s" % (seq, "%s:%d" % TARGET, "%s:%d" % REQUESTER)
    send_req.send(msg.encode())

forwarded = 0
pings = 0
deadline = time.time() + 5.0
while time.time() < deadline and forwarded < 5:
    readable, _, _ = select.select([recv_req, recv_tgt], [], [], 0.2)
    for sock in readable:
        data, _ = sock.recvfrom(4096)
        parts = data.decode(errors="ignore").split()
        if sock is recv_tgt:
            # A PING from the relay: answer it with an ACK carrying
            # the PING's seq and the target's id, so the relay
            # matches its pending relay entry and forwards it.
            if len(parts) >= 4 and parts[0] == "PING":
                pings += 1
                ack = "ACK %s %s 1" % (parts[1], "%s:%d" % TARGET)
                send_tgt.send(ack.encode())
        else:
            # An ACK the relay forwarded to the requester.
            if len(parts) >= 4 and parts[0] == "ACK":
                forwarded += 1

with open("FORWARD_COUNT", "w") as f:
    f.write("forwarded=%d pings=%d\n" % (forwarded, pings))
sys.exit(0 if forwarded >= 4 else 1)
EOF
sed -i "s|FORWARD_COUNT|$TMP/forward.count|" "$TMP/forward.py"

mkdir -p "$TMP/n1"

# Ports 17895 (gossip) and 18895 (control). A lone node: no peer
# file, no seeds, so nothing else can send it a PING_REQ and the
# stand-in is the only source of relayed probes.
(cd "$TMP/n1" && exec "$BIN" --port 17895 --control-port 18895 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")

# 1. The node answers METRICS.
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18895 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "lone node answers METRICS"
else
    note fail "lone node answers METRICS"
    tail -5 "$TMP/n1.log"
fi

# 2. The stand-in sends 5 PING_REQs and answers the relay's PINGs:
# the relay should forward at least 4 ACKs back to the requester.
python3 "$TMP/forward.py"
STANDIN_OK=$?
ACKS="$(sed -n 's/^forwarded=\([0-9]*\) .*/\1/p' "$TMP/forward.count" 2>/dev/null)"
PINGS="$(sed -n 's/^forwarded=[0-9]* pings=\([0-9]*\)$/\1/p' "$TMP/forward.count" 2>/dev/null)"
if [ "$STANDIN_OK" -eq 0 ]; then
    note ok "relay forwarded ${ACKS:-?} ACKs back to the requester (target answered ${PINGS:-?} PINGs)"
else
    note fail "relay forwarded only ${ACKS:-?} ACKs back to the requester (expected >= 4, target answered ${PINGS:-?} PINGs)"
    ctl 18895 METRICS
fi

# 3. METRICS indirect_forwarded reads at least as many as the
# stand-in saw forwarded — each forwarded ACK is one count, and
# the counter only moves on a forward, so it cannot read lower.
sleep 0.5
FORWARDED="$(indirect_forwarded 18895)"
if [ -n "$FORWARDED" ] && [ -n "$ACKS" ] && [ "$FORWARDED" -ge "$ACKS" ] && [ "$FORWARDED" -ge 4 ]; then
    note ok "indirect_forwarded is $FORWARDED (stand-in saw $ACKS forwarded ACKs)"
else
    note fail "indirect_forwarded is ${FORWARDED:-?} (stand-in saw ${ACKS:-?} forwarded ACKs, expected >= 4)"
    ctl 18895 METRICS
fi

# 4. METRICS, JSON and PROMETHEUS agree on the count. The stand-in
# has stopped, so no more forwards land and the three reads are
# sequential on a stable counter — the same >= rule the dropped
# test uses, but never lower.
M_NOW="$(indirect_forwarded 18895)"
J_NOW="$(json_indirect_forwarded 18895)"
P_NOW="$(prom_indirect_forwarded 18895)"
if [ -n "$M_NOW" ] && [ "$J_NOW" -ge "$M_NOW" ] && [ "$P_NOW" -ge "$M_NOW" ]; then
    note ok "indirect_forwarded agrees across surfaces: METRICS $M_NOW, JSON $J_NOW, PROMETHEUS $P_NOW"
else
    note fail "indirect_forwarded agrees across surfaces (METRICS ${M_NOW:-?}, JSON ${J_NOW:-?}, PROMETHEUS ${P_NOW:-?})"
fi

echo "test_indirect_forwarded: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
