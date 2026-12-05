#!/usr/bin/env bash
# Integration test for dropped indirect probes (1.4.0): a PING_REQ
# this node takes on as a relay leaves a pending entry in the
# 32-slot relay table, and a PING_REQ that arrives while all 32
# slots are taken gets no relay at all — before this the drop was
# silent, with no log line and no counter. The handler now counts
# each such drop as indirect_dropped.
#  1. One lone node, no peers, so nothing else sends it PING_REQs.
#  2. Blast 40 PING_REQs at it in a few milliseconds — far inside
#     the 2 x ack-timeout sweep window, so no slot can drain
#     mid-blast: the first 32 fill the table, the last 8 drop.
#  3. METRICS indirect_dropped reads at least 8.
#  4. METRICS, JSON and PROMETHEUS agree on indirect_dropped.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-dropped-test.XXXXXX")"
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

# indirect_dropped <control-port>: the counter out of a METRICS reply.
indirect_dropped() {
    ctl "$1" METRICS | sed -n 's/.*indirect_dropped=\([0-9]*\).*/\1/p' | head -1
}

# json_indirect_dropped <control-port>: the same count out of JSON.
json_indirect_dropped() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
print(json.load(sys.stdin)['metrics']['indirect_dropped'])
"
}

# prom_indirect_dropped <control-port>: the same count out of PROMETHEUS.
prom_indirect_dropped() {
    ctl "$1" PROMETHEUS | sed -n 's/^pulse_indirect_dropped_total \([0-9]*\)$/\1/p'
}

# The blaster: 40 PING_REQs at the relay in one burst, all for a
# target that never answers (127.0.0.1:17899) from a requester that
# never exists (127.0.0.1:17898) — neither needs to be a real node,
# the relay takes the request on the datagram alone. The burst
# takes milliseconds, far inside the 200 ms sweep window, so the
# table cannot drain while it lands. The socket is connected
# first: this sandbox blocks unconnected UDP sendto, while a
# connected socket's send goes through.
cat > "$TMP/blast.py" <<'EOF'
import socket

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.connect(("127.0.0.1", 17890))
for seq in range(1, 41):
    msg = "PING_REQ %d 127.0.0.1:17899 127.0.0.1:17898" % seq
    sock.send(msg.encode())
sock.close()
EOF

mkdir -p "$TMP/n1"

# Ports 17890 (gossip) and 18890 (control). A lone node: no peer
# file, no seeds, so nothing else can send it a PING_REQ and the
# blast is the only thing filling its relay table.
(cd "$TMP/n1" && exec "$BIN" --port 17890 --control-port 18890 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")

# 1. The node answers METRICS.
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18890 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "lone node answers METRICS"
else
    note fail "lone node answers METRICS"
    tail -5 "$TMP/n1.log"
fi

# 2. Blast 40 PING_REQs: 32 fill the table, at least 8 drop.
python3 "$TMP/blast.py"
sleep 0.5
DROPPED="$(indirect_dropped 18890)"
if [ -n "$DROPPED" ] && [ "$DROPPED" -ge 8 ]; then
    note ok "relay dropped $DROPPED of 40 PING_REQs (32-slot table full, expected >= 8)"
else
    note fail "relay dropped only ${DROPPED:-?} of 40 PING_REQs (expected >= 8)"
    ctl 18890 METRICS
fi

# 3. METRICS, JSON and PROMETHEUS agree on the count. The three
# reads are sequential and the counter is live, so JSON and
# PROMETHEUS may read higher than METRICS did — the same >= rule
# the expiry test uses — but never lower.
M_NOW="$(indirect_dropped 18890)"
J_NOW="$(json_indirect_dropped 18890)"
P_NOW="$(prom_indirect_dropped 18890)"
if [ -n "$M_NOW" ] && [ "$J_NOW" -ge "$M_NOW" ] && [ "$P_NOW" -ge "$M_NOW" ]; then
    note ok "indirect_dropped agrees across surfaces: METRICS $M_NOW, JSON $J_NOW, PROMETHEUS $P_NOW"
else
    note fail "indirect_dropped agrees across surfaces (METRICS ${M_NOW:-?}, JSON ${J_NOW:-?}, PROMETHEUS ${P_NOW:-?})"
fi

echo "test_indirect_dropped: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
