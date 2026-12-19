#!/usr/bin/env bash
# Integration test for the phi-history summary in the event log
# (0.95.0): every WATCH EVENT line for a member with a sampled
# phi history carries the latest and maximum sampled phi and
# how many samples the window holds, frozen as
# phi_hist=<latest> <max> <samples> — the same summary METRICS
# reports as a PHIHIST line — so a replayed SUSPECTED still
# shows how far the peer's phi had climbed before the suspicion
# fired, and a replayed DEAD still shows the summary frozen at
# the death. Phi history is only sampled in --phi-accrual mode,
# so the cluster runs with it on.
#  1. Two nodes start from one shared --peer-file and converge
#     on alive=2, with a WATCH open on node 1. Before any crash
#     no EVENT line on the stream carries phi_hist — the JOINED
#     was recorded before any phi sample existed — even though
#     JSON already reports a phi_history for the peer, so the
#     absence is the freeze rule, not phi mode being off.
#  2. Kill node 2 with SIGKILL, wait for node 1 to suspect it
#     on phi: the SUSPECTED carries the frozen phi_hist — the
#     maximum at least the 8.0 threshold, at least as large as
#     the crossing phi on the same line, with at least one
#     sample.
#  3. Wait for node 1 to mark it DEAD: the DEAD carries the
#     frozen phi_hist too, with the maximum still at least the
#     threshold.
#  4. The persisted <data-dir>/events file carries the same DEAD
#     line as the WATCH stream did, and a WATCH FROM 0 replay
#     shows it too, with the same frozen summary.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-phi-hist-event-log-test.XXXXXX)"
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

# event_phi_hist <file> <type>: "phi latest max samples" from
# the last EVENT line of the given type for the peer, with "-"
# for a field the line does not carry, or "absent" when there is
# no such line at all.
event_phi_hist() {
    python3 - "$1" "$2" <<'PYEOF'
import re, sys
want = None
for line in open(sys.argv[1]):
    m = re.match(r'^EVENT \d+ ' + sys.argv[2] +
                 r' 127\.0\.0\.1:17984 ', line)
    if m:
        want = line
if want is None:
    print("absent")
    sys.exit(0)
p = re.search(r' phi=([0-9.]+)', want)
h = re.search(r' phi_hist=([0-9.]+) ([0-9.]+) (\d+)', want)
print((p.group(1) if p else "-") + " " +
      ((h.group(1) + " " + h.group(2) + " " + h.group(3))
       if h else "- - -"))
PYEOF
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17983-17984 (gossip) and 18983-18984 (control) so this test
# never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17983
127.0.0.1:17984
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17983 --peer-file "$TMP/peers" --control-port 18983 --phi-accrual --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17984 --peer-file "$TMP/peers" --control-port 18984 --phi-accrual --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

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
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18983" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# Before any crash no EVENT line carries phi_hist — the JOINED
# was recorded before any phi sample existed — even though JSON
# already reports a phi_history for the peer, so phi mode is
# sampling and the absence is the freeze rule, not phi mode
# being off.
sleep 1
if [ "$(json_member 18983 127.0.0.1:17984 phi_history)" != "None" ] \
   && [ "$(json_member 18983 127.0.0.1:17984 phi_history)" != "[]" ] \
   && ! grep -q '^EVENT.*phi_hist=' "$TMP/watch1.out"; then
    note ok "no EVENT line carries phi_hist before any crash, though JSON already reports a phi_history"
else
    note fail "no EVENT line carries phi_hist before any crash, though JSON already reports a phi_history"
    ctl 18983 JSON | sed -n '1p'
    grep '^EVENT.*phi_hist=' "$TMP/watch1.out" || true
fi

# 2. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the silence through phi — wait for the SUSPECTED: the crossing
# sample is in the history, so the SUSPECTED carries the frozen
# phi_hist with a maximum at least the 8.0 threshold and at least
# as large as the crossing phi on the same line.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17984" 15; then
    note ok "node 1 suspects the crashed peer (phi mode)"
else
    note fail "node 1 suspects the crashed peer (phi mode)"
    tail -5 "$TMP/n1.log"
fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17984 ' 10; then
    note ok "WATCH streams the SUSPECTED event"
else
    note fail "WATCH streams the SUSPECTED event"
    grep '^EVENT' "$TMP/watch1.out" | tail -5
fi
SUSPECTED_HIST="$(event_phi_hist "$TMP/watch1.out" SUSPECTED)"
SUSPECTED_PHI="$(echo "$SUSPECTED_HIST" | awk '{print $1}')"
SUSPECTED_LATEST="$(echo "$SUSPECTED_HIST" | awk '{print $2}')"
SUSPECTED_MAX="$(echo "$SUSPECTED_HIST" | awk '{print $3}')"
SUSPECTED_N="$(echo "$SUSPECTED_HIST" | awk '{print $4}')"
if [ "$SUSPECTED_LATEST" != "-" ] \
   && python3 -c "exit(0 if float('$SUSPECTED_MAX') >= 8.0 and float('$SUSPECTED_MAX') >= float('$SUSPECTED_PHI') and float('$SUSPECTED_LATEST') >= 0 and int('$SUSPECTED_N') >= 1 else 1)" 2>/dev/null; then
    note ok "SUSPECTED carries frozen phi_hist $SUSPECTED_LATEST $SUSPECTED_MAX $SUSPECTED_N with max at least the 8.0 threshold and the crossing phi $SUSPECTED_PHI"
else
    note fail "SUSPECTED carries frozen phi_hist with max at least 8.0 and the crossing phi $SUSPECTED_PHI (got '$SUSPECTED_HIST')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17984' "$TMP/watch1.out" | tail -n 1
fi

# 3. Wait for node 1 to mark it DEAD: the DEAD carries the frozen
# phi_hist too, with the maximum still at least the threshold —
# the history is frozen at the death, not recomputed.
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17984" 15; then
    note ok "node 1 marks the crashed peer DEAD"
else
    note fail "node 1 marks the crashed peer DEAD"
    tail -5 "$TMP/n1.log"
fi
DEAD_HIST="$(event_phi_hist "$TMP/watch1.out" DEAD)"
DEAD_LATEST="$(echo "$DEAD_HIST" | awk '{print $2}')"
DEAD_MAX="$(echo "$DEAD_HIST" | awk '{print $3}')"
DEAD_N="$(echo "$DEAD_HIST" | awk '{print $4}')"
if [ "$DEAD_LATEST" != "-" ] \
   && python3 -c "exit(0 if float('$DEAD_MAX') >= 8.0 and float('$DEAD_LATEST') >= 0 and int('$DEAD_N') >= 1 else 1)" 2>/dev/null; then
    note ok "DEAD carries frozen phi_hist $DEAD_LATEST $DEAD_MAX $DEAD_N with max at least the 8.0 threshold"
else
    note fail "DEAD carries frozen phi_hist with max at least 8.0 (got '$DEAD_HIST')"
    grep '^EVENT.*DEAD 127.0.0.1:17984' "$TMP/watch1.out" | tail -n 1
fi

# Raw phi buckets (1.29.0) frozen on SUSPECTED and DEAD after
# phi_hist: six counts summing to the frozen sample count, with
# at least one sample in the (4,8] or >8 bucket (max >= 8).
BUCKETS_OK="$(python3 - "$TMP/watch1.out" <<'PYEOF'
import re, sys
seen = {}
for line in open(sys.argv[1]):
    m = re.match(r'^EVENT \d+ (SUSPECTED|DEAD) 127\.0\.0\.1:17984 ', line)
    if not m:
        continue
    h = re.search(r' phi_hist=[0-9.]+ [0-9.]+ (\d+) phi_hist_buckets=\[([0-9,]+)\]', line)
    if h:
        buckets = [int(x) for x in h.group(2).split(',')]
        seen[m.group(1)] = (len(buckets) == 6 and
                            sum(buckets) == int(h.group(1)) and
                            buckets[4] + buckets[5] >= 1)
print('ok' if seen.get('SUSPECTED') and seen.get('DEAD') else 'bad')
PYEOF
)"
if [ "$BUCKETS_OK" = "ok" ]; then
    note ok "SUSPECTED and DEAD carry frozen phi_hist_buckets summing to samples, tail bucket nonempty"
else
    note fail "SUSPECTED and DEAD carry frozen phi_hist_buckets summing to samples (got '$BUCKETS_OK')"
    grep -E '^EVENT.*(SUSPECTED|DEAD) 127.0.0.1:17984' "$TMP/watch1.out" | tail -n 2
fi

# 4. The persisted <data-dir>/events file carries the same DEAD
# line as the WATCH stream did, and a WATCH FROM 0 replay shows
# it too, with the same frozen summary.
if grep -Eq " DEAD 127.0.0.1:17984 [0-9]+ [0-9]+ .* phi_hist=$DEAD_LATEST $DEAD_MAX $DEAD_N phi_hist_buckets=\[[0-9,]+\]( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( phi_hist_list=\[[^ ]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" "$TMP/n1/events"; then
    note ok "persisted events file carries the DEAD line with phi_hist $DEAD_LATEST $DEAD_MAX $DEAD_N"
else
    note fail "persisted events file carries the DEAD line with phi_hist $DEAD_LATEST $DEAD_MAX $DEAD_N"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18983" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17984 [0-9]+ [0-9]+ .* phi_hist=$DEAD_LATEST $DEAD_MAX $DEAD_N phi_hist_buckets=\[[0-9,]+\]( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( phi_hist_list=\[[^ ]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the DEAD event with the same frozen phi_hist"
else
    note fail "replayed WATCH shows the DEAD event with the same frozen phi_hist"
    grep '^EVENT.*DEAD 127.0.0.1:17984' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_phi_hist_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
