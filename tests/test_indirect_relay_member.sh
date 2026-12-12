#!/usr/bin/env bash
# Integration test for per-member relay counters (1.12.0): the
# relay-side counters (indirect_expired 1.3.0, indirect_dropped
# 1.4.0, indirect_forwarded 1.5.0) say how this node's relaying
# resolved in total, but not which peer the relayed probes were
# about — a relay shedding load for one dead target looked exactly
# like one shedding it for every peer. The same three counts now
# ride per target member: one "RELAY <id> <forwarded> <expired>
# <dropped>" line in METRICS, the three relay_* fields per member
# in JSON, and labelled pulse_member_relay_*_total counters in
# PROMETHEUS.
#  1. One node seeded with a dead target, so the target is in its
#     table; blast 40 PING_REQs about that target at it in a few
#     milliseconds — far inside the 2 x ack-timeout sweep window,
#     so no slot can drain mid-blast: the first 32 fill the relay
#     table, the last 8 drop (the 1.4.0 scenario, with a tracked
#     target).
#  2. The target's RELAY line reads forwarded 0, expired equal to
#     the global indirect_expired and dropped >= 8 equal to the
#     global indirect_dropped, all in one METRICS reply, and self
#     has no RELAY line.
#  3. JSON's member fields and the PROMETHEUS labelled counters
#     agree with the METRICS line the same way.
#  4. Cluster relay-counts histograms (1.42.0): the one
#     non-self member buckets at <=0 forwarded and above 0
#     dropped on JSON (relay_*_hist), METRICS (RELAY*HIST)
#     and PROMETHEUS (pulse_relay_* histograms).
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-relay-member-test.XXXXXX")"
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

ctl() {
    local port="$1"; shift
    "$CTL" "127.0.0.1:$port" "$@"
}

# The blaster: 40 PING_REQs at the relay in one burst, all about
# the dead target (127.0.0.1:17947) from a requester that never
# exists (127.0.0.1:17948). The burst takes milliseconds, far
# inside the 200 ms sweep window, so the table cannot drain while
# it lands. The socket is connected first: this sandbox blocks
# unconnected UDP sendto, while a connected socket's send goes
# through.
cat > "$TMP/blast.py" <<'EOF'
import socket

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.connect(("127.0.0.1", 17946))
for seq in range(1, 41):
    msg = "PING_REQ %d 127.0.0.1:17947 127.0.0.1:17948" % seq
    sock.send(msg.encode())
sock.close()
EOF

mkdir -p "$TMP/n1"

# Ports 17946/18946 (node under test). The dead target is
# 127.0.0.1:17947, where nothing listens; seeded so it sits in
# the table and the per-member relay counts have a member to land
# on. Long suspect timeout / retention keep it there. The node
# also escalates about the target itself, but with no other peer
# every escalation is relay-less, so nothing but the blast moves
# the relay counters.
(cd "$TMP/n1" && exec "$BIN" --port 17946 --control-port 18946 --seed 127.0.0.1:17947 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18946 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node answers METRICS"
else
    note fail "node answers METRICS"
    tail -5 "$TMP/n1.log"
fi

python3 "$TMP/blast.py"
sleep 0.5

# One METRICS reply carries both the global counters and the
# per-member line, so these comparisons are exact, not racy.
REPLY="$(ctl 18946 METRICS)"
G_EXPIRED="$(printf '%s\n' "$REPLY" | sed -n 's/.*indirect_expired=\([0-9]*\).*/\1/p' | head -1)"
G_DROPPED="$(printf '%s\n' "$REPLY" | sed -n 's/.*indirect_dropped=\([0-9]*\).*/\1/p' | head -1)"
LINE="$(printf '%s\n' "$REPLY" | sed -n 's/^RELAY 127\.0\.0\.1:17947 \([0-9]*\) \([0-9]*\) \([0-9]*\)$/\1 \2 \3/p')"
set -- $LINE
FWD="${1:-}"; EXP="${2:-}"; DROP="${3:-}"
if [ -n "$DROP" ] && [ "$FWD" -eq 0 ] && [ "$DROP" -ge 8 ] && \
   [ "$DROP" -eq "$G_DROPPED" ] && [ "$EXP" -eq "$G_EXPIRED" ]; then
    note ok "RELAY line for the dead target is 0 $EXP $DROP, expired/dropped equal to the globals in the same reply"
else
    note fail "RELAY line for the dead target is '${LINE:-missing}' vs globals expired=${G_EXPIRED:-?} dropped=${G_DROPPED:-?}"
    printf '%s\n' "$REPLY"
fi
if printf '%s\n' "$REPLY" | grep -q '^RELAY 127\.0\.0\.1:17946 '; then
    note fail "self has no RELAY line"
else
    note ok "self has no RELAY line"
fi

# JSON member fields and the Prometheus labelled counters, read a
# moment later: dropped is final (nothing else blasts), expired
# may still climb toward 32 as the table drains, so >= the
# METRICS values.
J_LINE="$(ctl 18946 JSON | sed -n '1p' | python3 -c "
import json, sys
d = json.load(sys.stdin)
m = [x for x in d['members'] if x['id'] == '127.0.0.1:17947'][0]
assert m['relay_forwarded'] == 0, m
print(m['relay_expired'], m['relay_dropped'])
")"
set -- $J_LINE
J_EXP="${1:-}"; J_DROP="${2:-}"
P_DROP="$(ctl 18946 PROMETHEUS | sed -n 's/^pulse_member_relay_dropped_total{member="127\.0\.0\.1:17947"} \([0-9]*\)$/\1/p')"
if [ -n "$J_DROP" ] && [ "$J_DROP" -ge "$DROP" ] && \
   [ -n "$J_EXP" ] && [ "$J_EXP" -ge "$EXP" ] && \
   [ -n "$P_DROP" ] && [ "$P_DROP" -ge "$DROP" ]; then
    note ok "per-member relay dropped agrees across surfaces: METRICS $DROP, JSON $J_DROP, PROMETHEUS $P_DROP"
else
    note fail "per-member relay counters across surfaces (METRICS expired $EXP dropped $DROP, JSON expired ${J_EXP:-?} dropped ${J_DROP:-?}, PROMETHEUS dropped ${P_DROP:-?})"
fi

# Cluster relay-counts histograms (1.42.0): one non-self
# member, never forwarded, dropped climbing -- forwarded
# shape sits at <=0, dropped above 0, members 1 everywhere
# (expired may still be draining, so only its shape sum is
# checked).
RH_JSON="$(ctl 18946 JSON | sed -n '1p' | python3 -c "
import json, sys
m = json.load(sys.stdin)['metrics']
out = []
for k in ('relay_forwarded_hist', 'relay_expired_hist',
          'relay_dropped_hist'):
    g = m[k]
    out.append('%d %d %d' % (g['members'], sum(g['hist']), g['hist'][0]))
print(' '.join(out))
")"
RH_METRICS="$(ctl 18946 METRICS | grep -E '^RELAY(FORWARDED|EXPIRED|DROPPED)HIST ' | tr '\n' ' ')"
RH_PROM="$(ctl 18946 PROMETHEUS)"
case "$RH_JSON" in
    "1 1 1 1 1 "*" 1 1 0") RH_JSON_OK=1 ;;
    *) RH_JSON_OK=0 ;;
esac
if [ "$RH_JSON_OK" -eq 1 ] \
   && echo "$RH_METRICS" | grep -Eq '^RELAYFORWARDEDHIST \[1(,[0-9]+){5}\] 1 RELAYEXPIREDHIST \[[0-9]+(,[0-9]+){5}\] 1 RELAYDROPPEDHIST \[0(,[0-9]+){5}\] 1 $' \
   && printf '%s\n' "$RH_PROM" | grep -q '^# TYPE pulse_relay_forwarded histogram$' \
   && printf '%s\n' "$RH_PROM" | grep -q '^pulse_relay_forwarded_bucket{le="0"} 1$' \
   && printf '%s\n' "$RH_PROM" | grep -q '^pulse_relay_dropped_bucket{le="0"} 0$' \
   && printf '%s\n' "$RH_PROM" | grep -q '^pulse_relay_dropped_count 1$'; then
    note ok "cluster relay-counts histograms count the shed target on all surfaces ($RH_METRICS)"
else
    note fail "cluster relay-counts histograms (json '$RH_JSON', metrics '$RH_METRICS')"
fi

echo "test_indirect_relay_member: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
