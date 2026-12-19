#!/usr/bin/env bash
# Integration test for the full phi history in the event log
# (0.97.0): every WATCH EVENT line for a member with a sampled
# phi history carries the member's whole 16-sample phi history,
# frozen as phi_hist_list=[[age,phi],[age,phi],...] — the same
# [age_ms, phi] pairs JSON reports as "phi_history", oldest
# first — so a replayed SUSPECTED still shows how phi climbed
# sample by sample before the suspicion fired, and a replayed
# DEAD still shows the climb frozen at the death. Phi history is
# only sampled in --phi-accrual mode, so the cluster runs with
# it on.
#  1. Two nodes start from one shared --peer-file and converge
#     on alive=2, with a WATCH open on node 1. Before any crash
#     no EVENT line on the stream carries phi_hist_list — the
#     JOINED was recorded before any phi sample existed — even
#     though JSON already reports a phi_history for the peer, so
#     the absence is the freeze rule, not phi mode being off.
#  2. Kill node 2 with SIGKILL, wait for node 1 to suspect it
#     on phi: the SUSPECTED carries the frozen phi_hist_list —
#     its length equals the phi_hist sample count on the same
#     line, its last pair's phi equals the phi_hist latest, its
#     maximum pair equals the phi_hist maximum (at least the 8.0
#     threshold and at least the crossing phi), and its ages
#     rise oldest first.
#  3. Wait for node 1 to mark it DEAD: the DEAD carries the
#     frozen phi_hist_list too, at least as long as the
#     SUSPECTED's — sampling continues while the peer sits
#     SUSPECT — with the maximum still at least the threshold
#     and its last pair equal to the phi_hist latest on the
#     DEAD line.
#  4. The persisted <data-dir>/events file carries the same DEAD
#     line as the WATCH stream did, and a WATCH FROM 0 replay
#     shows it too, with the same frozen list.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-phi-hist-list-event-log-test.XXXXXX)"
PASS=0
FAIL=0

cleanup() {
    [ -f "$TMP/watch.pid" ] && kill "$(cat "$TMP/watch.pid")" 2>/dev/null
    [ -f "$TMP/watch2.pid" ] && kill "$(cat "$TMP/watch2.pid")" 2>/dev/null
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

# json_member <control-port> <member-id> <field>: the member's
# field from the live JSON reply, parsed with python3, or empty
# when the member is absent.
json_member() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '$2':
        print(m.get('$3', ''))
        break
"
}

# event_phi_hist_list <file> <type>: "phi latest max samples
# list" from the last EVENT line of the given type for the peer,
# with "-" for a field the line does not carry, or "absent" when
# there is no such line at all.
event_phi_hist_list() {
    python3 - "$1" "$2" <<'PYEOF'
import re, sys
want = None
for line in open(sys.argv[1]):
    m = re.match(r'^EVENT \d+ ' + sys.argv[2] +
                 r' 127\.0\.0\.1:17986 ', line)
    if m:
        want = line
if want is None:
    print("absent")
    sys.exit(0)
p = re.search(r' phi=([0-9.]+)', want)
h = re.search(r' phi_hist=([0-9.]+) ([0-9.]+) (\d+)', want)
m = re.search(r' phi_hist_list=(\[[^ ]+\])', want)
print((p.group(1) if p else "-") + " " +
      ((h.group(1) + " " + h.group(2) + " " + h.group(3))
       if h else "- - -") + " " +
      (m.group(1) if m else "-"))
PYEOF
}

# list_consistent <list> <latest> <max> <samples> <floor>: exit 0
# when the list parses as JSON pairs, its length equals the
# sample count, its last pair's phi equals the summary latest,
# its maximum pair equals the summary maximum (at least the
# floor), and its ages rise oldest first.
list_consistent() {
    python3 - "$1" "$2" "$3" "$4" "$5" <<'PYEOF'
import json, sys
pairs = json.loads(sys.argv[1])
latest, mx, n, floor = (float(sys.argv[2]), float(sys.argv[3]),
                        int(sys.argv[4]), float(sys.argv[5]))
ages = [p[0] for p in pairs]
phis = [p[1] for p in pairs]
ok = (len(pairs) == n and n >= 1 and
      abs(phis[-1] - latest) < 0.011 and
      abs(max(phis) - mx) < 0.011 and mx >= floor and
      all(ages[i] < ages[i + 1] for i in range(len(ages) - 1)))
sys.exit(0 if ok else 1)
PYEOF
}

# dead_list <file> <want-list>: exit 0 when the DEAD line for the
# peer in the file carries exactly the given phi_hist_list.
dead_list() {
    python3 - "$1" "$2" <<'PYEOF'
import re, sys
want = None
for line in open(sys.argv[1]):
    m = re.match(r'^(?:EVENT \d+|\d+) DEAD 127\.0\.0\.1:17986 ', line)
    if m:
        want = line
if want is None:
    sys.exit(1)
m = re.search(r' phi_hist_list=(\[[^ ]+\])', want)
sys.exit(0 if m and m.group(1) == sys.argv[2] else 1)
PYEOF
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17985-17986 (gossip) and 18985-18986 (control) so this test
# never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17985
127.0.0.1:17986
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17985 --peer-file "$TMP/peers" --control-port 18985 --phi-accrual --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17986 --peer-file "$TMP/peers" --control-port 18986 --phi-accrual --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

# 1. Both nodes converge from the peer file.
if wait_for "$TMP/n1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "2 nodes converge from the peer file (phi mode)"
else
    note fail "2 nodes converge from the peer file (phi mode)"
    for f in n1 n2; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# Open the WATCH on node 1 in the background: it stays open for
# the whole test so every event is captured live.
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18985" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# Before any crash no EVENT line carries phi_hist_list — the
# JOINED was recorded before any phi sample existed — even though
# JSON already reports a phi_history for the peer, so phi mode is
# sampling and the absence is the freeze rule, not phi mode
# being off.
sleep 1
if [ "$(json_member 18985 127.0.0.1:17986 phi_history)" != "None" ] \
   && [ "$(json_member 18985 127.0.0.1:17986 phi_history)" != "[]" ] \
   && ! grep -Eq '^EVENT .* phi_hist_list=' "$TMP/watch1.out"; then
    note ok "no EVENT line carries phi_hist_list before any crash, though JSON already reports a phi_history"
else
    note fail "no EVENT line carries phi_hist_list before any crash, though JSON already reports a phi_history"
    ctl 18985 JSON | sed -n '1p'
    grep -E '^EVENT .* phi_hist_list=' "$TMP/watch1.out" || true
fi

# 2. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the silence through phi — wait for the SUSPECTED: the crossing
# sample is in the history, so the SUSPECTED carries the frozen
# list whose length, last pair and maximum match the phi_hist
# summary on the same line, with the maximum at least the 8.0
# threshold and at least the crossing phi.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17986" 15; then
    note ok "node 1 suspects the crashed peer (phi mode)"
else
    note fail "node 1 suspects the crashed peer (phi mode)"
    tail -5 "$TMP/n1.log"
fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17986 ' 10; then
    note ok "WATCH streams the SUSPECTED event"
else
    note fail "WATCH streams the SUSPECTED event"
    grep '^EVENT' "$TMP/watch1.out" | tail -5
fi
SUSPECTED_LIST="$(event_phi_hist_list "$TMP/watch1.out" SUSPECTED)"
SUSPECTED_PHI="$(echo "$SUSPECTED_LIST" | awk '{print $1}')"
SUSPECTED_LATEST="$(echo "$SUSPECTED_LIST" | awk '{print $2}')"
SUSPECTED_MAX="$(echo "$SUSPECTED_LIST" | awk '{print $3}')"
SUSPECTED_N="$(echo "$SUSPECTED_LIST" | awk '{print $4}')"
SUSPECTED_PAIRS="$(echo "$SUSPECTED_LIST" | awk '{print $5}')"
if [ "$SUSPECTED_PAIRS" != "-" ] \
   && list_consistent "$SUSPECTED_PAIRS" "$SUSPECTED_LATEST" "$SUSPECTED_MAX" "$SUSPECTED_N" 8.0 \
   && python3 -c "exit(0 if float('$SUSPECTED_MAX') >= float('$SUSPECTED_PHI') else 1)" 2>/dev/null; then
    note ok "SUSPECTED carries frozen phi_hist_list of $SUSPECTED_N samples matching phi_hist $SUSPECTED_LATEST $SUSPECTED_MAX $SUSPECTED_N with max at least the 8.0 threshold and the crossing phi $SUSPECTED_PHI"
else
    note fail "SUSPECTED carries frozen phi_hist_list matching phi_hist with max at least 8.0 and the crossing phi $SUSPECTED_PHI (got '$SUSPECTED_LIST')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17986' "$TMP/watch1.out" | tail -n 1
fi

# 3. Wait for node 1 to mark it DEAD: the DEAD carries the frozen
# phi_hist_list too, at least as long as the SUSPECTED's —
# sampling continues while the peer sits SUSPECT — with the
# maximum still at least the threshold and the last pair equal
# to the phi_hist latest on the DEAD line.
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17986" 15; then
    note ok "node 1 marks the crashed peer DEAD"
else
    note fail "node 1 marks the crashed peer DEAD"
    tail -5 "$TMP/n1.log"
fi
DEAD_LIST="$(event_phi_hist_list "$TMP/watch1.out" DEAD)"
DEAD_LATEST="$(echo "$DEAD_LIST" | awk '{print $2}')"
DEAD_MAX="$(echo "$DEAD_LIST" | awk '{print $3}')"
DEAD_N="$(echo "$DEAD_LIST" | awk '{print $4}')"
DEAD_PAIRS="$(echo "$DEAD_LIST" | awk '{print $5}')"
if [ "$DEAD_PAIRS" != "-" ] \
   && list_consistent "$DEAD_PAIRS" "$DEAD_LATEST" "$DEAD_MAX" "$DEAD_N" 8.0 \
   && python3 -c "exit(0 if int('$DEAD_N') >= int('$SUSPECTED_N') else 1)" 2>/dev/null; then
    note ok "DEAD carries frozen phi_hist_list of $DEAD_N samples (at least the SUSPECTED's $SUSPECTED_N) matching phi_hist $DEAD_LATEST $DEAD_MAX $DEAD_N with max at least the 8.0 threshold"
else
    note fail "DEAD carries frozen phi_hist_list of at least $SUSPECTED_N samples matching phi_hist with max at least 8.0 (got '$DEAD_LIST')"
    grep '^EVENT.*DEAD 127.0.0.1:17986' "$TMP/watch1.out" | tail -n 1
fi

# 4. The persisted <data-dir>/events file carries the same DEAD
# line as the WATCH stream did, and a WATCH FROM 0 replay shows
# it too, with the same frozen list.
if dead_list "$TMP/n1/events" "$DEAD_PAIRS"; then
    note ok "persisted events file carries the DEAD line with phi_hist_list $DEAD_PAIRS"
else
    note fail "persisted events file carries the DEAD line with phi_hist_list $DEAD_PAIRS"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18985" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17986 " 10 \
   && dead_list "$TMP/watch2.out" "$DEAD_PAIRS"; then
    note ok "replayed WATCH shows the DEAD event with the same frozen phi_hist_list"
else
    note fail "replayed WATCH shows the DEAD event with the same frozen phi_hist_list"
    grep '^EVENT.*DEAD 127.0.0.1:17986' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_phi_hist_list_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
