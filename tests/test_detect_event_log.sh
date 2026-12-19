#!/usr/bin/env bash
# Integration test for detection latency in the event log (0.94.0):
# every WATCH EVENT line for a member this node has locally
# measured carries the last detection latency frozen as
# detect_ms and the last suspect-to-dead duration frozen as
# suspect_dead_ms — the same values JSON reports as
# "detect_ms" / "suspect_dead_ms" — so a replayed SUSPECTED
# still shows how long the peer had been quiet before this
# suspicion fired, and a replayed DEAD still shows how long
# the suspicion lasted before the death.
#  1. Two nodes start from one shared --peer-file and converge
#     on alive=2, with a WATCH open on node 1. Before any crash
#     the peer reads detect_ms null and suspect_dead_ms null in
#     JSON, and no EVENT line on the stream carries either field.
#  2. Kill node 2 with SIGKILL, wait for node 1 to suspect it:
#     the SUSPECTED carries the frozen detect_ms — the latency
#     this suspicion measured — and no suspect_dead_ms, since
#     the peer has not been swept dead yet; the frozen value
#     agrees with the live JSON detect_ms.
#  3. Wait for node 1 to mark it DEAD: the DEAD carries the
#     same frozen detect_ms and the frozen suspect_dead_ms —
#     how long the peer sat SUSPECT — and both agree with the
#     live JSON values.
#  4. The persisted <data-dir>/events file carries the same DEAD
#     line as the WATCH stream did, and a WATCH FROM 0 replay
#     shows it too, with the same frozen latencies.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-detect-event-log-test.XXXXXX)"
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

# event_detect <file> <type>: "detect_ms suspect_dead_ms" from
# the last EVENT line of the given type for the peer, with "-"
# for a field the line does not carry, or "absent" when there is
# no such line at all.
event_detect() {
    python3 - "$1" "$2" <<'PYEOF'
import re, sys
want = None
for line in open(sys.argv[1]):
    m = re.match(r'^EVENT \d+ ' + sys.argv[2] +
                 r' 127\.0\.0\.1:17982 ', line)
    if m:
        want = line
if want is None:
    print("absent")
    sys.exit(0)
d = re.search(r' detect_ms=(\d+)', want)
s = re.search(r' suspect_dead_ms=(\d+)', want)
print((d.group(1) if d else "-") + " " + (s.group(1) if s else "-"))
PYEOF
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17981-17982 (gossip) and 18981-18982 (control) so this test
# never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17981
127.0.0.1:17982
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17981 --peer-file "$TMP/peers" --control-port 18981 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17982 --peer-file "$TMP/peers" --control-port 18982 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

# 1. Both nodes converge from the peer file.
if wait_for "$TMP/n1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "2 nodes converge from the peer file"
else
    note fail "2 nodes converge from the peer file"
    for f in n1 n2; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# Open the WATCH on node 1 in the background: it stays open for
# the whole test so every event is captured live.
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18981" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# Before any crash the peer has never been suspected: JSON reads
# detect_ms null and suspect_dead_ms null, and no EVENT line on
# the stream carries either field — never a fabricated zero.
if [ "$(json_member 18981 127.0.0.1:17982 detect_ms)" = "None" ] \
   && [ "$(json_member 18981 127.0.0.1:17982 suspect_dead_ms)" = "None" ] \
   && ! grep -q 'detect_ms=' "$TMP/watch1.out" \
   && ! grep -q 'suspect_dead_ms=' "$TMP/watch1.out"; then
    note ok "a healthy peer reads detect_ms/suspect_dead_ms null with no detect fields on the stream"
else
    note fail "a healthy peer reads detect_ms/suspect_dead_ms null with no detect fields on the stream"
    ctl 18981 JSON | sed -n '1p'
    grep 'detect_ms=' "$TMP/watch1.out" || true
fi

# 2. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the silence through probing — wait for the SUSPECTED: the
# suspicion is measured locally, so the SUSPECTED carries the
# frozen detect_ms, but the peer has not been swept dead yet, so
# it carries no suspect_dead_ms.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17982" 10; then
    note ok "node 1 suspects the crashed peer"
else
    note fail "node 1 suspects the crashed peer"
    tail -5 "$TMP/n1.log"
fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17982 ' 10; then
    note ok "WATCH streams the SUSPECTED event"
else
    note fail "WATCH streams the SUSPECTED event"
    grep '^EVENT' "$TMP/watch1.out" | tail -5
fi
SUSPECTED_DETECT="$(event_detect "$TMP/watch1.out" SUSPECTED)"
SUSPECTED_MS="$(echo "$SUSPECTED_DETECT" | awk '{print $1}')"
SUSPECTED_SD="$(echo "$SUSPECTED_DETECT" | awk '{print $2}')"
JSON_DETECT="$(json_member 18981 127.0.0.1:17982 detect_ms)"
if [ "$SUSPECTED_SD" = "-" ] && [ "$SUSPECTED_MS" != "-" ] \
   && [ "$SUSPECTED_MS" = "$JSON_DETECT" ]; then
    note ok "SUSPECTED carries frozen detect_ms $SUSPECTED_MS agreeing with JSON and no suspect_dead_ms"
else
    note fail "SUSPECTED carries frozen detect_ms agreeing with JSON $JSON_DETECT and no suspect_dead_ms (got '$SUSPECTED_DETECT')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17982' "$TMP/watch1.out" | tail -n 1
fi

# 3. Wait for node 1 to mark it DEAD: the DEAD carries the same
# frozen detect_ms and the frozen suspect_dead_ms — how long the
# peer sat SUSPECT — and both agree with the live JSON values.
# The suspect-to-dead duration is the suspect timeout (300 ms
# default), so it reads at least 250 ms and well under 2 s.
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17982" 15; then
    note ok "node 1 marks the crashed peer DEAD"
else
    note fail "node 1 marks the crashed peer DEAD"
    tail -5 "$TMP/n1.log"
fi
DEAD_DETECT="$(event_detect "$TMP/watch1.out" DEAD)"
DEAD_MS="$(echo "$DEAD_DETECT" | awk '{print $1}')"
DEAD_SD="$(echo "$DEAD_DETECT" | awk '{print $2}')"
JSON_DETECT2="$(json_member 18981 127.0.0.1:17982 detect_ms)"
JSON_SD="$(json_member 18981 127.0.0.1:17982 suspect_dead_ms)"
if [ "$DEAD_MS" = "$SUSPECTED_MS" ] && [ "$DEAD_MS" = "$JSON_DETECT2" ] \
   && [ "$DEAD_SD" = "$JSON_SD" ] \
   && python3 -c "exit(0 if 250 <= int('$DEAD_SD') < 2000 else 1)" 2>/dev/null; then
    note ok "DEAD carries frozen detect_ms $DEAD_MS and suspect_dead_ms $DEAD_SD agreeing with JSON"
else
    note fail "DEAD carries frozen detect_ms $SUSPECTED_MS and suspect_dead_ms agreeing with JSON $JSON_DETECT2 / $JSON_SD (got '$DEAD_DETECT')"
    grep '^EVENT.*DEAD 127.0.0.1:17982' "$TMP/watch1.out" | tail -n 1
fi

# 4. The persisted <data-dir>/events file carries the same DEAD
# line as the WATCH stream did, and a WATCH FROM 0 replay shows
# it too, with the same frozen latencies.
if grep -Eq " DEAD 127.0.0.1:17982 [0-9]+ [0-9]+ .* detect_ms=$DEAD_MS suspect_dead_ms=$DEAD_SD( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" "$TMP/n1/events"; then
    note ok "persisted events file carries the DEAD line with detect_ms $DEAD_MS suspect_dead_ms $DEAD_SD"
else
    note fail "persisted events file carries the DEAD line with detect_ms $DEAD_MS suspect_dead_ms $DEAD_SD"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18981" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17982 [0-9]+ [0-9]+ .* detect_ms=$DEAD_MS suspect_dead_ms=$DEAD_SD( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the DEAD event with the same frozen latencies"
else
    note fail "replayed WATCH shows the DEAD event with the same frozen latencies"
    grep '^EVENT.*DEAD 127.0.0.1:17982' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_detect_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
