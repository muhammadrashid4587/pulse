#!/usr/bin/env bash
# Integration test for answered indirect probes (1.7.0): when a
# direct probe goes unanswered past the ack timeout, the node
# escalates to indirect probes — and when the answer still arrives
# before the suspect timeout, the peer is not suspected. Before
# this the requester side counted only the escalations out
# (indirect_requested, 1.6.0), never whether they ended in an
# answer, so a node whose escalations kept saving peers looked
# exactly like one whose escalations all ended in suspicion. The
# probe cycle now counts each ACK that matches a pending probe it
# had already escalated as indirect_answered.
#  1. Two live nodes: node 1 (under test) and node 2 (its relay),
#     plus a Python stand-in target that answers every PING after
#     a 150 ms delay — past the 100 ms ack timeout, so each probe
#     escalates, but inside the 200 ms suspect window, so the
#     answer still lands and the peer is never suspected.
#  2. METRICS indirect_answered on node 1 reads at least 2 after
#     a few seconds of probing.
#  3. METRICS indirect_requested on node 1 reads at least as many
#     as indirect_answered: every answered escalation was first
#     requested.
#  4. METRICS, JSON and PROMETHEUS agree on indirect_answered.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-answered-test.XXXXXX")"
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

# indirect_answered <control-port>: the counter out of a METRICS reply.
indirect_answered() {
    ctl "$1" METRICS | sed -n 's/.*indirect_answered=\([0-9]*\).*/\1/p' | head -1
}

# indirect_requested <control-port>: the same for indirect_requested.
indirect_requested() {
    ctl "$1" METRICS | sed -n 's/.*indirect_requested=\([0-9]*\).*/\1/p' | head -1
}

# json_indirect_answered <control-port>: the same count out of JSON.
json_indirect_answered() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
print(json.load(sys.stdin)['metrics']['indirect_answered'])
"
}

# prom_indirect_answered <control-port>: the same count out of PROMETHEUS.
prom_indirect_answered() {
    ctl "$1" PROMETHEUS | sed -n 's/^pulse_indirect_answered_total \([0-9]*\)$/\1/p'
}

# The stand-in: a slow target at 127.0.0.1:17910 that answers every
# PING after 150 ms — past the 100 ms ack timeout, inside the 200 ms
# suspect window — with an ACK carrying the PING's seq and its own
# id. The reply goes to the address the PING advertises as its
# sender (the node's listen port), on a socket connected to that
# address: this sandbox blocks sendto on a socket that was never
# connect()ed, so one connected socket is kept per destination.
# JOINs, GOSSIPs and SYNCs are ignored; only PINGs are answered.
cat > "$TMP/slow.py" <<'EOF'
import select
import socket
import sys
import time

TARGET = ("127.0.0.1", 17910)
DELAY = 0.150

recv_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
recv_sock.bind(TARGET)
recv_sock.setblocking(False)
senders = {}

def sender_for(dest):
    sock = senders.get(dest)
    if sock is None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.connect(dest)
        senders[dest] = sock
    return sock

pending = []  # (due_monotonic, dest, ack_bytes)
deadline = time.time() + 30.0
while time.time() < deadline:
    readable, _, _ = select.select([recv_sock], [], [], 0.01)
    for sock in readable:
        data, _ = sock.recvfrom(4096)
        parts = data.decode(errors="ignore").split()
        if len(parts) >= 4 and parts[0] == "PING":
            hostport = parts[2]
            host, port = hostport.rsplit(":", 1)
            dest = (host, int(port))
            ack = "ACK %s %s 1" % (parts[1], "%s:%d" % TARGET)
            pending.append((time.monotonic() + DELAY, dest, ack.encode()))
    now = time.monotonic()
    due, pending = [p for p in pending if p[0] <= now], [p for p in pending if p[0] > now]
    for _, dest, ack in due:
        sender_for(dest).send(ack)
sys.exit(0)
EOF

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17908/18908 (node 2, the live relay), 17909/18909 (node 1,
# under test), 17910 (the stand-in target). The suspect timeout is
# 120 s and the dead retention 300 s, so the target stays ALIVE for
# the whole test — its 150 ms answers land inside the 200 ms
# suspect window — and keeps being probed and escalated.
(cd "$TMP/n2" && exec "$BIN" --port 17908 --control-port 18908 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
(cd "$TMP/n1" && exec "$BIN" --port 17909 --control-port 18909 --seed 127.0.0.1:17908 --seed 127.0.0.1:17910 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP" && exec python3 "$TMP/slow.py" > "$TMP/slow.log" 2>&1 & echo $! > "$TMP/slow.pid")

# 1. Both nodes answer METRICS.
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18909 METRICS 2>/dev/null | head -1)"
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
    UP="$(ctl 18908 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node 2 answers METRICS"
else
    note fail "node 2 answers METRICS"
    tail -5 "$TMP/n2.log"
fi

# 2. Let node 1 probe the slow target for a few seconds: at a
# 100 ms probe interval over two peers, roughly half its cycles
# pick the target, each unanswered PING escalates at the 100 ms
# ack timeout, and the 150 ms answer still lands inside the
# 200 ms suspect window — so the counter should climb well past
# 2. (About half the probes escalate: a probe cycle landing just
# under 100 ms after the PING sees no escalation yet and the
# answer arrives before the next cycle, so those probes count
# for neither side.)
sleep 6

# 3. METRICS indirect_answered on node 1 reads at least 2.
ANSWERED="$(indirect_answered 18909)"
if [ -n "$ANSWERED" ] && [ "$ANSWERED" -ge 2 ]; then
    note ok "indirect_answered is $ANSWERED (slow target kept answering after escalation)"
else
    note fail "indirect_answered is ${ANSWERED:-?} (expected >= 2)"
    ctl 18909 METRICS
    ctl 18909 MEMBERS
fi

# 4. METRICS indirect_requested reads at least as many as
# indirect_answered: every answered escalation was requested
# first, one PING_REQ per escalation here since node 2 is the
# only relay.
REQUESTED="$(indirect_requested 18909)"
if [ -n "$REQUESTED" ] && [ -n "$ANSWERED" ] && [ "$REQUESTED" -ge "$ANSWERED" ]; then
    note ok "indirect_requested is $REQUESTED (>= indirect_answered $ANSWERED)"
else
    note fail "indirect_requested is ${REQUESTED:-?} (expected >= indirect_answered ${ANSWERED:-?})"
    ctl 18909 METRICS
fi

# 5. METRICS, JSON and PROMETHEUS agree on the count. The target
# is still ALIVE, so the counter can still climb between reads
# — the same >= rule the requested test uses, never lower.
M_NOW="$(indirect_answered 18909)"
J_NOW="$(json_indirect_answered 18909)"
P_NOW="$(prom_indirect_answered 18909)"
if [ -n "$M_NOW" ] && [ "$J_NOW" -ge "$M_NOW" ] && [ "$P_NOW" -ge "$M_NOW" ]; then
    note ok "indirect_answered agrees across surfaces: METRICS $M_NOW, JSON $J_NOW, PROMETHEUS $P_NOW"
else
    note fail "indirect_answered agrees across surfaces (METRICS ${M_NOW:-?}, JSON ${J_NOW:-?}, PROMETHEUS ${P_NOW:-?})"
fi

echo "test_indirect_answered: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
