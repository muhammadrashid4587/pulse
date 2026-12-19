#!/usr/bin/env bash
# Integration test for full probe-rate history in event log
# (1.24.0): EVENT lines freeze probe_rate_hist_list pairs matching
# probe_rate_hist summary; persisted/replayed DEAD identical.
# Raw probe-rate buckets (1.30.0) freeze after the summary,
# bucketizing the frozen list, identical persisted/replayed.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"; CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-probe-rate-hist-list-event-log-test.XXXXXX)"
PASS=0; FAIL=0
cleanup() {
    for f in "$TMP"/*.pid; do [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null; done
    sleep 0.2; rm -rf "$TMP"
}
trap cleanup EXIT
note() { if [ "$1" = ok ]; then PASS=$((PASS+1)); echo "ok - $2"; else FAIL=$((FAIL+1)); echo "FAIL - $2"; fi; }
wait_for() { local log="$1" pat="$2" timeout="$3" i; for i in $(seq 1 $((timeout*5))); do grep -Eq "$pat" "$log" 2>/dev/null && return 0; sleep 0.2; done; return 1; }
ctl() { local port="$1"; shift; "$CTL" "127.0.0.1:$port" "$@"; }
json_member() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json,sys
for m in json.load(sys.stdin)['members']:
    if m['id']=='$2': print(m.get('$3','')); break
"
}
# event_list <file> <type>: "latest min samples pairs" or absent
event_list() {
python3 - "$1" "$2" <<'PYEOF'
import re,sys
want=None
for line in open(sys.argv[1]):
    if re.match(r'^EVENT \d+ '+sys.argv[2]+r' 127\.0\.0\.1:17481 ',line): want=line
if want is None: print("absent"); sys.exit(0)
h=re.search(r' probe_rate_hist=([0-9.]+) ([0-9.]+) (\d+)',want)
m=re.search(r' probe_rate_hist_list=(\[[^ ]+\])',want)
print(((h.group(1)+" "+h.group(2)+" "+h.group(3)) if h else "- - -")+" "+(m.group(1) if m else "-"))
PYEOF
}
consistent() {
python3 - "$1" "$2" "$3" "$4" <<'PYEOF'
import json,sys
pairs=json.loads(sys.argv[1]); latest,mn,n=float(sys.argv[2]),float(sys.argv[3]),int(sys.argv[4])
ages=[p[0] for p in pairs]; rates=[p[1] for p in pairs]
ok=(len(pairs)==n and n>=1 and abs(rates[-1]-latest)<0.011 and
    abs(min(rates)-mn)<0.011 and
    all(ages[i]<ages[i+1] for i in range(len(ages)-1)))
sys.exit(0 if ok else 1)
PYEOF
}
dead_list() {
python3 - "$1" "$2" <<'PYEOF'
import re,sys
want=None
for line in open(sys.argv[1]):
    if re.match(r'^(?:EVENT \d+|\d+) DEAD 127\.0\.0\.1:17481 ',line): want=line
if want is None: sys.exit(1)
m=re.search(r' probe_rate_hist_list=(\[[^ ]+\])',want)
sys.exit(0 if m and m.group(1)==sys.argv[2] else 1)
PYEOF
}
# buckets_ok <file> <type>: frozen buckets bucketize frozen list
buckets_ok() {
python3 - "$1" "$2" <<'PYEOF'
import json,re,sys
want=None
for line in open(sys.argv[1]):
    if re.match(r'^(?:EVENT \d+|\d+) '+sys.argv[2]+r' 127\.0\.0\.1:17481 ',line): want=line
if want is None: sys.exit(1)
b=re.search(r' probe_rate_hist_buckets=(\[[0-9,]+\])',want)
m=re.search(r' probe_rate_hist_list=(\[[^ ]+\])',want)
h=re.search(r' probe_rate_hist=[0-9.]+ [0-9.]+ (\d+)',want)
if not (b and m and h): sys.exit(1)
buckets=json.loads(b.group(1)); pairs=json.loads(m.group(1))
bounds=[0.5,0.75,0.9,0.95,1.0]; exp=[0]*6
for _,r in pairs:
    i=0
    while i<5 and r>bounds[i]: i+=1
    exp[i]+=1
sys.exit(0 if buckets==exp and sum(buckets)==int(h.group(1))==len(pairs) else 1)
PYEOF
}
mkdir -p "$TMP/n1" "$TMP/n2"
printf '127.0.0.1:17480\n127.0.0.1:17481\n' > "$TMP/peers"
(cd "$TMP/n1" && exec "$BIN" --port 17480 --peer-file "$TMP/peers" --control-port 18480 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17481 --peer-file "$TMP/peers" --control-port 18481 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
if wait_for "$TMP/n1.log" "STATUS alive=2" 10 && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "2 nodes converge from peer file"
else note fail "2 nodes converge"; tail -5 "$TMP/n1.log" "$TMP/n2.log"; fi
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18480" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then note ok "WATCH opens"; else note fail "WATCH opens"; cat "$TMP/watch1.out"; fi
sleep 2
hist="$(json_member 18480 127.0.0.1:17481 probe_rate_history)"
if [ -n "$hist" ] && [ "$hist" != "[]" ] && [ "$hist" != "None" ] && ! grep -Eq '^EVENT .* probe_rate_hist_list=' "$TMP/watch1.out"; then
    note ok "no EVENT carries list before crash though JSON reports $hist"
else note fail "pre-crash freeze rule (JSON $hist)"; grep '^EVENT' "$TMP/watch1.out" || true; fi
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17481 ' 15; then
    note ok "WATCH streams SUSPECTED"
else note fail "WATCH streams SUSPECTED"; tail -5 "$TMP/n1.log"; fi
S="$(event_list "$TMP/watch1.out" SUSPECTED)"
if [ "$(echo "$S"|awk '{print $4}')" != "-" ] && consistent "$(echo "$S"|awk '{print $4}')" "$(echo "$S"|awk '{print $1}')" "$(echo "$S"|awk '{print $2}')" "$(echo "$S"|awk '{print $3}')"; then
    note ok "SUSPECTED frozen list matches summary: $S"
else note fail "SUSPECTED frozen list matches summary (got $S)"; grep '^EVENT.*SUSPECTED' "$TMP/watch1.out"; fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17481 ' 20; then
    note ok "WATCH streams DEAD"
else note fail "WATCH streams DEAD"; tail -5 "$TMP/n1.log"; fi
D="$(event_list "$TMP/watch1.out" DEAD)"; DPAIRS="$(echo "$D"|awk '{print $4}')"
if [ "$DPAIRS" != "-" ] && consistent "$DPAIRS" "$(echo "$D"|awk '{print $1}')" "$(echo "$D"|awk '{print $2}')" "$(echo "$D"|awk '{print $3}')"; then
    note ok "DEAD frozen list matches summary: $D"
else note fail "DEAD frozen list matches summary (got $D)"; grep '^EVENT.*DEAD' "$TMP/watch1.out"; fi
if dead_list "$TMP/n1/events" "$DPAIRS"; then note ok "persisted events carries same DEAD list"; else note fail "persisted events carries same DEAD list"; grep DEAD "$TMP/n1/events" || true; fi
if buckets_ok "$TMP/watch1.out" SUSPECTED && buckets_ok "$TMP/watch1.out" DEAD && buckets_ok "$TMP/n1/events" DEAD; then
    note ok "SUSPECTED/DEAD/persisted carry frozen probe_rate_hist_buckets bucketizing the list"
else note fail "frozen probe_rate_hist_buckets bucketize the list"; grep -E 'SUSPECTED|DEAD' "$TMP/watch1.out" "$TMP/n1/events" || true; fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18480" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17481 " 10 && dead_list "$TMP/watch2.out" "$DPAIRS"; then
    note ok "replayed WATCH shows same frozen DEAD list"
else note fail "replayed WATCH shows same frozen DEAD list"; grep '^EVENT.*DEAD' "$TMP/watch2.out" || true; fi
if buckets_ok "$TMP/watch2.out" DEAD; then note ok "replayed WATCH restores frozen probe_rate_hist_buckets"; else note fail "replayed WATCH restores frozen probe_rate_hist_buckets"; grep '^EVENT.*DEAD' "$TMP/watch2.out" || true; fi
echo "test_probe_rate_hist_list_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
