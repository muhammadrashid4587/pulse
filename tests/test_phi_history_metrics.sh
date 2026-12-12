#!/usr/bin/env bash
# Integration test for phi history in METRICS (0.86.0): the last 16
# sampled phi values JSON reports as "phi_history" ride in the text
# protocol too — one "PHIHIST <id> <latest> <max> <samples>" line
# per member with at least one sample, after the PHI lines — so a
# text-protocol consumer can see how far a peer's phi climbed
# instead of only its live value. The lines are read off the live
# control-plane reply, not grepped from source.
#  1. Three nodes start from one shared --peer-file and converge on
#     alive=3. Nodes 1 and 2 run with --phi-accrual, node 3 without.
#  2. Node 1's METRICS shows a PHIHIST line for its peer: at least
#     3 samples, latest and max in [0, 30], max at least latest,
#     riding after the PHI line for the same peer.
#  3. Kill node 2 with SIGKILL (a crash, so no graceful-leave
#     announcement): node 1's PHIHIST line for it stays present
#     while the peer is DEAD, frozen — its max at least the max
#     read while the peer was alive, and the whole line identical
#     a second apart.
#  4. Self never has a PHIHIST line, and node 3 (no --phi-accrual)
#     has no PHIHIST line at all.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/pulse-phi-history-metrics-test.XXXXXX")"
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

# phihist <control-port> <member-id>: the PHIHIST line for a member
# ("latest max samples"), or empty when the member has no line.
phihist() {
    ctl "$1" METRICS | grep -E "^PHIHIST $2 " | awk '{print $3, $4, $5}'
}

mkdir -p "$TMP/n1" "$TMP/n2" "$TMP/n3"

# Ports 17931-17933 (gossip) and 18931-18933 (control) so this test
# never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17931
127.0.0.1:17932
127.0.0.1:17933
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17931 --peer-file "$TMP/peers" --control-port 18931 --phi-accrual --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17932 --peer-file "$TMP/peers" --control-port 18932 --phi-accrual --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
(cd "$TMP/n3" && exec "$BIN" --port 17933 --peer-file "$TMP/peers" --control-port 18933 --dead-retention 120 > "$TMP/n3.log" 2>&1 & echo $! > "$TMP/n3.pid")

# 1. All three converge from the peer file.
if wait_for "$TMP/n1.log" "STATUS alive=3" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=3" 10 \
   && wait_for "$TMP/n3.log" "STATUS alive=3" 10; then
    note ok "3 nodes converge from the peer file"
else
    note fail "3 nodes converge from the peer file"
    for f in n1 n2 n3; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# Give the prober a few cycles so the history has samples to show.
sleep 2

# 2. Node 1's PHIHIST line for its peer: at least 3 samples, latest
# and max in [0, 30], max at least latest.
HIST="$(phihist 18931 127.0.0.1:17932)"
CHECK="$(echo "$HIST" | python3 -c "
import sys
parts = sys.stdin.read().split()
ok = len(parts) == 3
ok = ok and float(parts[0]) >= 0.0 and float(parts[0]) <= 30.0
ok = ok and float(parts[1]) >= 0.0 and float(parts[1]) <= 30.0
ok = ok and float(parts[1]) >= float(parts[0])
ok = ok and int(parts[2]) >= 3
print('ok' if ok else 'bad')
" 2>/dev/null || echo bad)"
if [ "$CHECK" = "ok" ]; then
    note ok "PHIHIST for a live peer has 3+ samples, latest/max in range, max >= latest (got '$HIST')"
else
    note fail "PHIHIST for a live peer has 3+ samples, latest/max in range, max >= latest (got '$HIST')"
    ctl 18931 METRICS
fi

# The PHIHIST line rides after the PHI line for the same peer, and
# agrees with JSON's phi_history: latest is the last sampled value,
# max the largest, samples the count.
PHI_LINE="$(ctl 18931 METRICS | grep -n "^PHI 127.0.0.1:17932 " | cut -d: -f1)"
PHIHIST_LINE="$(ctl 18931 METRICS | grep -n "^PHIHIST 127.0.0.1:17932 " | cut -d: -f1)"
if [ -n "$PHI_LINE" ] && [ -n "$PHIHIST_LINE" ] && [ "$PHIHIST_LINE" -gt "$PHI_LINE" ]; then
    note ok "PHIHIST rides after the PHI line for the same peer"
else
    note fail "PHIHIST rides after the PHI line for the same peer (PHI at $PHI_LINE, PHIHIST at $PHIHIST_LINE)"
fi

AGREE="$(ctl 18931 JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '127.0.0.1:17932':
        h = m.get('phi_history')
        print('ok' if isinstance(h, list) and len(h) >= 3 else 'bad')
        break
")"
LATEST="$(echo "$HIST" | awk '{print $1}')"
MAXV="$(echo "$HIST" | awk '{print $2}')"
SAMPLES="$(echo "$HIST" | awk '{print $3}')"
JSON_AGREE="$(ctl 18931 JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '127.0.0.1:17932':
        h = m.get('phi_history') or []
        vals = [s[1] for s in h]
        # A sample can land between the METRICS read and this JSON
        # read, so the count may have grown by one or two since.
        print('ok' if h and abs(vals[-1] - float('$LATEST')) < 0.6 and abs(max(vals) - float('$MAXV')) < 0.6 and len(h) >= int('$SAMPLES') and len(h) <= int('$SAMPLES') + 2 else 'bad')
        break
")"
if [ "$AGREE" = "ok" ] && [ "$JSON_AGREE" = "ok" ]; then
    note ok "PHIHIST agrees with JSON phi_history (latest/max/samples)"
else
    note fail "PHIHIST agrees with JSON phi_history (latest/max/samples) (json hist $AGREE, agree $JSON_AGREE, line '$HIST')"
fi

# Raw phi buckets (1.29.0): PHIHIST trails [a,b,c,d,e,f] summing
# to its sample count, and JSON phi_hist_buckets sums to the
# phi_history length in the same reply; self carries null.
BUCKETS_OK="$(ctl 18931 METRICS | grep -E '^PHIHIST 127.0.0.1:17932 ' | python3 -c "
import re, sys
parts = sys.stdin.read().split()
m = re.fullmatch(r'\[([0-9,]+)\]', parts[5]) if len(parts) == 6 else None
buckets = [int(x) for x in m.group(1).split(',')] if m else []
print('ok' if len(buckets) == 6 and sum(buckets) == int(parts[4]) else 'bad')
" 2>/dev/null || echo bad)"
JSON_BUCKETS_OK="$(ctl 18931 JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
peer = [m for m in obj['members'] if m['id'] == '127.0.0.1:17932'][0]
selfm = [m for m in obj['members'] if m['id'] == '127.0.0.1:17931'][0]
b = peer.get('phi_hist_buckets')
print('ok' if isinstance(b, list) and len(b) == 6 and sum(b) == len(peer.get('phi_history') or []) and selfm.get('phi_hist_buckets') is None else 'bad')
" 2>/dev/null || echo bad)"
if [ "$BUCKETS_OK" = "ok" ] && [ "$JSON_BUCKETS_OK" = "ok" ]; then
    note ok "PHIHIST trails raw phi buckets summing to samples; JSON phi_hist_buckets sums to phi_history, self null"
else
    note fail "PHIHIST/JSON phi buckets (metrics '$BUCKETS_OK', json '$JSON_BUCKETS_OK')"
    ctl 18931 METRICS | grep PHIHIST || true
    ctl 18931 JSON | sed -n '1p'
fi

# 3. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the death: the PHIHIST line for it must stay present while the
# peer is DEAD, frozen — its max at least the max read while the
# peer was alive, and the whole line identical a second apart,
# since no probe cycle samples a DEAD peer. (The frozen max need
# not cross the 8.0 threshold, and the live PHI need not exceed
# it: the suspicion can arrive by gossip from the fixed-timeout
# node and the suspect-to-dead sweep can fire while this node's
# own phi is still climbing, and an earlier refuted spike can
# leave the frozen max above the live value at death.)
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17932" 10; then
    note ok "node 1 marks the crashed peer DEAD"
else
    note fail "node 1 marks the crashed peer DEAD"
    tail -5 "$TMP/n1.log"
fi
HIST_DEAD="$(phihist 18931 127.0.0.1:17932)"
MAX_ALIVE="$(echo "$HIST" | awk '{print $2}')"
CHECK_DEAD="$(echo "$HIST_DEAD" | python3 -c "
import sys
parts = sys.stdin.read().split()
ok = len(parts) == 3
ok = ok and float(parts[1]) >= float('$MAX_ALIVE')
ok = ok and int(parts[2]) >= 3
print('ok' if ok else 'bad')
" 2>/dev/null || echo bad)"
PHI_DEAD="$(ctl 18931 METRICS | grep -E '^PHI 127.0.0.1:17932 ' | awk '{print $3}')"
MAX_DEAD="$(echo "$HIST_DEAD" | awk '{print $2}')"
# Frozen means frozen: the same line a second later, while the
# peer is still DEAD.
sleep 1
HIST_DEAD2="$(phihist 18931 127.0.0.1:17932)"
if [ "$CHECK_DEAD" = "ok" ] && [ "$HIST_DEAD" = "$HIST_DEAD2" ]; then
    note ok "after the peer crashes, its PHIHIST stays present and frozen (max $MAX_ALIVE -> $MAX_DEAD, identical a second apart)"
else
    note fail "after the peer crashes, its PHIHIST stays present and frozen (got '$HIST_DEAD' then '$HIST_DEAD2' after '$HIST', live PHI '$PHI_DEAD')"
    ctl 18931 METRICS
fi

# 4. Self never has a PHIHIST line, and the node without
# --phi-accrual has no PHIHIST line at all.
if [ -z "$(phihist 18931 127.0.0.1:17931)" ]; then
    note ok "self has no PHIHIST line"
else
    note fail "self has no PHIHIST line (got '$(phihist 18931 127.0.0.1:17931)')"
fi

if ! ctl 18933 METRICS | grep -q "^PHIHIST "; then
    note ok "node without --phi-accrual has no PHIHIST line at all"
else
    note fail "node without --phi-accrual has no PHIHIST line at all"
    ctl 18933 METRICS
fi

# Cluster phi histogram (1.35.0): node 1 (phi on) buckets both
# peers' live phi (the DEAD peer still counts until GC) as one
# CLUSTERPHIHIST line summing to 2, mirrored by JSON metrics.phi
# and the cumulative pulse_phi histogram; node 3 (phi off) always
# carries the all-zero line / count 0.
CPHI="$(ctl 18931 METRICS | grep '^CLUSTERPHIHIST ' || true)"
CPHI_JSON="$(ctl 18931 JSON | sed -n '1p' | python3 -c "
import json, sys
p = json.load(sys.stdin)['metrics']['phi']
print('ok' if p['members'] == 2 and len(p['hist']) == 6 and sum(p['hist']) == 2 else 'bad')
" 2>/dev/null || echo bad)"
CPHI_PROM="$(ctl 18931 PROMETHEUS | grep '^pulse_phi_count ' || true)"
CPHI_OFF="$(ctl 18933 METRICS | grep '^CLUSTERPHIHIST ' || true)"
if echo "$CPHI" | grep -Eq '^CLUSTERPHIHIST \[[0-9]+(,[0-9]+){5}\] 2$' \
   && [ "$CPHI_JSON" = "ok" ] \
   && [ "$CPHI_PROM" = "pulse_phi_count 2" ] \
   && [ "$CPHI_OFF" = "CLUSTERPHIHIST [0,0,0,0,0,0] 0" ]; then
    note ok "cluster phi histogram across METRICS/JSON/PROMETHEUS (got '$CPHI', off '$CPHI_OFF')"
else
    note fail "cluster phi histogram (metrics '$CPHI', json '$CPHI_JSON', prom '$CPHI_PROM', off '$CPHI_OFF')"
fi

echo "test_phi_history_metrics: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
