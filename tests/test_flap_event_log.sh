#!/usr/bin/env bash
# Integration test for flap counts in the event log (0.93.0):
# every WATCH EVENT line for a member that has flapped at least
# once carries the lifetime flap count frozen as flap_count and
# the recent count frozen as flaps_10m — the same values JSON
# reports as "flap_count" / "flaps_10m" — not just a FLAPRATE,
# FLAPOK or FLAP event, so a replayed SUSPECTED still shows how
# often the peer had flapped before it went quiet, a replayed
# DEAD still shows which flap the death completed, and a replayed
# REVIVED still shows which flap the revival completed.
#  1. Two nodes start from one shared --peer-file with a 5 s
#     suspect timeout and converge on alive=2, with a WATCH open
#     on node 1. Before any crash the peer reads flap_count 0
#     and its JOINED event carries no flap fields.
#  2. Kill node 2 with SIGKILL, wait for node 1 to suspect it:
#     the SUSPECTED carries no flap fields either — the flap
#     completes only when the peer comes back or dies. Restart
#     node 2 inside the 5 s suspect window: the REVIVED carries
#     the frozen counts for the flap the revival completed, and
#     the FLAP event right after it carries the same ones.
#  3. Kill node 2 again and do not restart it: the second
#     SUSPECTED carries the settled counts from the first flap,
#     frozen before the death, and the DEAD carries the counts
#     one higher — the flap the death completed.
#  4. The persisted <data-dir>/events file carries the same DEAD
#     line as the WATCH stream did, and a WATCH FROM 0 replay
#     shows it too, with the same frozen counts.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-flap-event-log-test.XXXXXX)"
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

# wait_for_json_state <control-port> <member-id> <state>
# <timeout-seconds>: poll JSON until the member is in the wanted
# state.
wait_for_json_state() {
    local port="$1" id="$2" want="$3" timeout="$4" i st
    for i in $(seq 1 $((timeout * 5))); do
        st=$(ctl "$port" JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '$id':
        print(m['state'])
        break
")
        if [ "$st" = "$want" ]; then return 0; fi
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

# event_flaps <file> <type>: "flaps_10m flap_count" from the last
# EVENT line of the given type for the peer, or "none" when the
# last such line carries no flap fields.
event_flaps() {
    python3 - "$1" "$2" <<'PYEOF'
import re, sys
want = None
for line in open(sys.argv[1]):
    m = re.match(r'^EVENT \d+ ' + sys.argv[2] +
                 r' 127\.0\.0\.1:17980 ', line)
    if m:
        want = line
if want is None:
    print("absent")
    sys.exit(0)
m = re.search(r' flaps_10m=(\d+) flap_count=(\d+)', want)
print(m.group(1) + " " + m.group(2) if m else "none")
PYEOF
}

start_n2() {
    (cd "$TMP/n2" && exec "$BIN" --port 17980 --peer-file "$TMP/peers" --control-port 18980 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17979-17980 (gossip) and 18979-18980 (control) so this test
# never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17979
127.0.0.1:17980
EOF

# A 5 s suspect timeout: long enough to restart node 2 after the
# SUSPECTED fires and still catch the REVIVED, so the first flap
# completes on the revival leg instead of the death leg.
(cd "$TMP/n1" && exec "$BIN" --port 17979 --peer-file "$TMP/peers" --control-port 18979 --suspect-timeout-ms 5000 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
start_n2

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
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18979" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# Before any crash the peer has never flapped: JSON reads
# flap_count 0, and no EVENT line on the stream carries flap
# fields — never a fabricated zero. (A peer-file seed gets no
# JOINED event at all, so there is no JOINED line to check here:
# the first event for the peer is the SUSPECTED after the kill.)
if [ "$(json_member 18979 127.0.0.1:17980 flap_count)" = "0" ] \
   && ! grep -q 'flaps_10m=' "$TMP/watch1.out"; then
    note ok "a healthy peer reads flap_count 0 with no flap fields on the stream"
else
    note fail "a healthy peer reads flap_count 0 with no flap fields on the stream"
    ctl 18979 JSON | sed -n '1p'
    grep 'flaps_10m=' "$TMP/watch1.out" || true
fi

# 2. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the silence through probing — wait for the SUSPECTED: the flap
# has not completed yet, so the SUSPECTED carries no flap fields
# either.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17980" 10; then
    note ok "node 1 suspects the crashed peer"
else
    note fail "node 1 suspects the crashed peer"
    tail -5 "$TMP/n1.log"
fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17980 ' 10; then
    note ok "WATCH streams the SUSPECTED event"
else
    note fail "WATCH streams the SUSPECTED event"
    grep '^EVENT' "$TMP/watch1.out" | tail -5
fi
if [ "$(event_flaps "$TMP/watch1.out" SUSPECTED)" = "none" ]; then
    note ok "first SUSPECTED carries no flap fields — the flap has not completed yet"
else
    note fail "first SUSPECTED carries no flap fields (got '$(event_flaps "$TMP/watch1.out" SUSPECTED)')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17980' "$TMP/watch1.out" | tail -n 1
fi
start_n2
if wait_for_json_state 18979 127.0.0.1:17980 ALIVE 10; then
    note ok "restarted peer comes back ALIVE after the first crash"
else
    note fail "restarted peer comes back ALIVE after the first crash"
    tail -5 "$TMP/n1.log"
fi
# A slow restart can add genuine refuted-suspicion flaps of its
# own for a second or two after the peer comes back ALIVE, so the
# count is left to settle — unchanged across a 1 s gap, up to 10 s
# — before it is judged, the same settle-then-judge the flap
# tests use for the same transient.
COUNT1="$(json_member 18979 127.0.0.1:17980 flap_count)"
for _ in $(seq 1 10); do
    sleep 1
    COUNT1_NEW="$(json_member 18979 127.0.0.1:17980 flap_count)"
    [ "$COUNT1_NEW" = "$COUNT1" ] && break
    COUNT1="$COUNT1_NEW"
done
RECENT1="$(json_member 18979 127.0.0.1:17980 flaps_10m)"
if python3 -c "exit(0 if int('$COUNT1') >= 1 else 1)" 2>/dev/null \
   && [ "$RECENT1" = "$COUNT1" ]; then
    note ok "after the revival the settled flap_count is $COUNT1 with flaps_10m $RECENT1"
else
    note fail "after the revival the settled flap_count is at least 1 with flaps_10m equal to it (got $COUNT1 / $RECENT1)"
    ctl 18979 JSON | sed -n '1p'
fi
# The REVIVED carries the frozen counts for the flap the revival
# completed: at least 1, both equal, and no more than the settled
# count — extra refuted-suspicion flaps can land after the
# REVIVED and lift the settled count past the frozen one.
REVIVED_FLAPS="$(event_flaps "$TMP/watch1.out" REVIVED)"
REVIVED_COUNT="$(echo "$REVIVED_FLAPS" | awk '{print $2}')"
REVIVED_RECENT="$(echo "$REVIVED_FLAPS" | awk '{print $1}')"
if [ "$REVIVED_FLAPS" != "none" ] && [ "$REVIVED_FLAPS" != "absent" ] \
   && python3 -c "exit(0 if 1 <= int('$REVIVED_COUNT') <= int('$COUNT1') else 1)" 2>/dev/null \
   && [ "$REVIVED_RECENT" = "$REVIVED_COUNT" ]; then
    note ok "REVIVED carries frozen flaps_10m $REVIVED_RECENT flap_count $REVIVED_COUNT"
else
    note fail "REVIVED carries frozen flaps_10m/flap_count at least 1 and at most the settled $COUNT1 (got '$REVIVED_FLAPS')"
    grep '^EVENT.*REVIVED 127.0.0.1:17980' "$TMP/watch1.out" | tail -n 1
fi
# The FLAP event right after the REVIVED carries the same frozen
# counts as the REVIVED did.
FLAP_FLAPS="$(event_flaps "$TMP/watch1.out" FLAP)"
if [ "$FLAP_FLAPS" = "$REVIVED_FLAPS" ]; then
    note ok "FLAP after the REVIVED carries the same frozen counts $FLAP_FLAPS"
else
    note fail "FLAP after the REVIVED carries the same frozen counts $REVIVED_FLAPS (got '$FLAP_FLAPS')"
    grep '^EVENT.*FLAP 127.0.0.1:17980' "$TMP/watch1.out" | tail -n 1
fi

# 3. Kill node 2 again and do not restart it: the second
# SUSPECTED carries the settled counts from the first flap,
# frozen before the death, and the DEAD carries the counts one
# higher — the flap the death completed. The SUSPECTED wait is
# count-based: a plain wait_for would match the stale SUSPECTED
# lines from the first crash's slow-restart transient at once.
SUSPECTED_BEFORE="$(grep -c '^EVENT [0-9]* SUSPECTED 127\.0\.0\.1:17980 ' "$TMP/watch1.out" || true)"
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
SUSPECTED2_OK=0
for _ in $(seq 1 50); do
    if [ "$(grep -c '^EVENT [0-9]* SUSPECTED 127\.0\.0\.1:17980 ' "$TMP/watch1.out" || true)" -gt "$SUSPECTED_BEFORE" ]; then
        SUSPECTED2_OK=1
        break
    fi
    sleep 0.2
done
if [ "$SUSPECTED2_OK" = "1" ] \
   && wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17980" 10; then
    note ok "node 1 suspects the crashed peer a second time"
else
    note fail "node 1 suspects the crashed peer a second time"
    tail -5 "$TMP/n1.log"
fi
# The second SUSPECTED is the last one on the stream: the first
# carried no fields, this one carries the settled counts.
SUSPECTED2_FLAPS="$(event_flaps "$TMP/watch1.out" SUSPECTED)"
if [ "$SUSPECTED2_FLAPS" = "$COUNT1 $COUNT1" ]; then
    note ok "second SUSPECTED carries the settled flaps_10m $COUNT1 flap_count $COUNT1"
else
    note fail "second SUSPECTED carries the settled flaps_10m $COUNT1 flap_count $COUNT1 (got '$SUSPECTED2_FLAPS')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17980' "$TMP/watch1.out" | tail -n 1
fi
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17980" 15; then
    note ok "node 1 marks the crashed peer DEAD on the second crash"
else
    note fail "node 1 marks the crashed peer DEAD on the second crash"
    tail -5 "$TMP/n1.log"
fi
# The count cannot move after the death — no more transitions —
# but poll until it settles anyway, in case the DEAD log line
# lands a cycle before the flap is counted.
COUNT2="$(json_member 18979 127.0.0.1:17980 flap_count)"
for _ in $(seq 1 10); do
    sleep 1
    COUNT2_NEW="$(json_member 18979 127.0.0.1:17980 flap_count)"
    [ "$COUNT2_NEW" = "$COUNT2" ] && break
    COUNT2="$COUNT2_NEW"
done
RECENT2="$(json_member 18979 127.0.0.1:17980 flaps_10m)"
if python3 -c "exit(0 if int('$COUNT2') > int('$COUNT1') else 1)" 2>/dev/null \
   && [ "$RECENT2" = "$COUNT2" ]; then
    note ok "after the death the settled flap_count climbed to $COUNT2 with flaps_10m $RECENT2"
else
    note fail "after the death the settled flap_count climbed past $COUNT1 with flaps_10m equal to it (got $COUNT2 / $RECENT2)"
    ctl 18979 JSON | sed -n '1p'
fi
DEAD_FLAPS="$(event_flaps "$TMP/watch1.out" DEAD)"
if [ "$DEAD_FLAPS" = "$COUNT2 $COUNT2" ]; then
    note ok "DEAD carries frozen flaps_10m $COUNT2 flap_count $COUNT2 — the flap the death completed"
else
    note fail "DEAD carries frozen flaps_10m $COUNT2 flap_count $COUNT2 (got '$DEAD_FLAPS')"
    grep '^EVENT.*DEAD 127.0.0.1:17980' "$TMP/watch1.out" | tail -n 1
fi

# 4. The persisted <data-dir>/events file carries the same DEAD
# line as the WATCH stream did, and a WATCH FROM 0 replay shows
# it too, with the same frozen counts.
if grep -Eq " DEAD 127.0.0.1:17980 [0-9]+ [0-9]+ .* flaps_10m=$COUNT2 flap_count=$COUNT2( traffic_sent=[0-9]+ traffic_recv=[0-9]+)?( rtt_hist=\[[0-9,]+\])?( probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" "$TMP/n1/events"; then
    note ok "persisted events file carries the DEAD line with flaps_10m $COUNT2 flap_count $COUNT2"
else
    note fail "persisted events file carries the DEAD line with flaps_10m $COUNT2 flap_count $COUNT2"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18979" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17980 [0-9]+ [0-9]+ .* flaps_10m=$COUNT2 flap_count=$COUNT2( traffic_sent=[0-9]+ traffic_recv=[0-9]+)?( rtt_hist=\[[0-9,]+\])?( probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the DEAD event with the same frozen counts"
else
    note fail "replayed WATCH shows the DEAD event with the same frozen counts"
    grep '^EVENT.*DEAD 127.0.0.1:17980' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_flap_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
