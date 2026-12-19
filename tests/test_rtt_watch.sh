#!/usr/bin/env bash
# Integration test for the probe RTT in the event log (0.92.0):
# a WATCH EVENT line carries trailing " rtt_ms=<ms>
# rtt_max_ms=<ms>" — the last and worst direct-probe round-trip
# time when the event was recorded, the same values JSON reports
# as "rtt_ms" / "rtt_max_ms" — after the last_gossip_ms field
# when it is present, and the mean probe RTT that rode only on
# SLOW/SLOWOK events since 0.73.0 now rides on every event whose
# member answered a probe, as " rtt_mean_ms=<ms>" after the
# suspicion duration when it is present — all three frozen at
# the event instead of recomputed at replay time, so a watcher
# can see how slow a peer's last answer was and the worst probe
# it ever answered before it went quiet — the one slow probe the
# mean hides — without polling JSON for values that have already
# moved on.
#  1. Two nodes start from one shared --peer-file (which also lists
#     a third peer that never starts) and converge on alive=2, with
#     a WATCH open on node 1.
#  2. Kill node 2 with SIGKILL (a crash, so no graceful-leave
#     announcement): node 1 marks it SUSPECT, and the SUSPECTED
#     event carries all three RTT values, sane — 0 <= mean <= max
#     and 0 <= last <= max — and the DEAD event that follows
#     carries the same three values frozen: the peer stopped
#     answering, so no new RTT sample can land.
#  3. The persisted <data-dir>/events file carries the same three
#     values on the SUSPECTED line as the WATCH stream did, so
#     the values survive a restart and a replay.
#  4. A replay from the start shows the same rule at the other end:
#     the SUSPECTED event for the never-started peer carries no
#     rtt_ms, rtt_mean_ms or rtt_max_ms — it never answered a
#     probe — and no EVENT line for self carries any of the three
#     fields either.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/pulse-rtt-watch-test.XXXXXX")"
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

# event_field <file> <pattern> <field-regex>: print the first
# match of the field regex on the first EVENT line matching the
# pattern.
event_field() {
    grep -E "$2" "$1" | head -n 1 | grep -o "$3"
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17370-17371 (gossip) and 18370-18371 (control) so this test
# never clashes with the other suites. 17372 is listed but never
# started: the probed-but-never-answered peer.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17370
127.0.0.1:17371
127.0.0.1:17372
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17370 --peer-file "$TMP/peers" --control-port 18370 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17371 --peer-file "$TMP/peers" --control-port 18371 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

# 1. Both nodes converge from the peer file.
if wait_for "$TMP/n1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "2 nodes converge from the peer file"
else
    note fail "2 nodes converge from the peer file"
    for f in n1 n2; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# Open the WATCH on node 1 in the background: it stays open for
# the whole test (timeout 60 s bounds it if the test hangs).
(timeout 60 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18370" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")

if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# 2. Kill node 2 — with SIGKILL, an unclean crash: a clean SIGTERM
# would announce its leave and node 1 would mark it DEAD straight
# away, never SUSPECTing it, so no RTT would accumulate on the
# SUSPECTED event.
kill -9 "$(cat "$TMP/n2.pid")"
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17371 [0-9]+ [0-9]+ last_seen_ms=[0-9]+ probes_sent=[0-9]+ probes_answered=[0-9]+ rtt_mean_ms=[0-9]+( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+ rtt_hist=\[[0-9,]+\] probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])? last_gossip_ms=[0-9]+ rtt_ms=[0-9]+ rtt_max_ms=[0-9]+( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams SUSPECTED with rtt_ms, rtt_mean_ms and rtt_max_ms"
else
    note fail "WATCH streams SUSPECTED with rtt_ms, rtt_mean_ms and rtt_max_ms"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null; tail -5 "$TMP/n1.log"
fi

SUSPECT_RTT="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17371 ' 'rtt_ms=[0-9]*')"
SUSPECT_MEAN="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17371 ' 'rtt_mean_ms=[0-9]*')"
SUSPECT_MAX="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17371 ' 'rtt_max_ms=[0-9]*')"
if [ -n "$SUSPECT_RTT" ] && [ -n "$SUSPECT_MEAN" ] && [ -n "$SUSPECT_MAX" ] \
   && python3 -c "import sys; last = int(sys.argv[1].split('=')[1]); mean = int(sys.argv[2].split('=')[1]); mx = int(sys.argv[3].split('=')[1]); exit(0 if 0 <= mean <= mx and 0 <= last <= mx else 1)" "$SUSPECT_RTT" "$SUSPECT_MEAN" "$SUSPECT_MAX" 2>/dev/null; then
    note ok "SUSPECTED RTT values are sane: $SUSPECT_RTT $SUSPECT_MEAN $SUSPECT_MAX"
else
    note fail "SUSPECTED RTT values are sane (last '$SUSPECT_RTT', mean '$SUSPECT_MEAN', max '$SUSPECT_MAX')"
fi

# The DEAD event that follows carries the same three values
# frozen — the peer stopped answering, so no new RTT sample can
# land between the suspicion and the death.
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17371 [0-9]+ [0-9]+ last_seen_ms=[0-9]+ probes_sent=[0-9]+ probes_answered=[0-9]+ rtt_mean_ms=[0-9]+( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+ rtt_hist=\[[0-9,]+\] probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])? last_gossip_ms=[0-9]+ rtt_ms=[0-9]+ rtt_max_ms=[0-9]+( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams DEAD with rtt_ms, rtt_mean_ms and rtt_max_ms"
else
    note fail "WATCH streams DEAD with rtt_ms, rtt_mean_ms and rtt_max_ms"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null
fi

DEAD_RTT="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17371 ' 'rtt_ms=[0-9]*')"
DEAD_MEAN="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17371 ' 'rtt_mean_ms=[0-9]*')"
DEAD_MAX="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17371 ' 'rtt_max_ms=[0-9]*')"
if [ -n "$DEAD_RTT" ] && [ "$DEAD_RTT" = "$SUSPECT_RTT" ] \
   && [ -n "$DEAD_MEAN" ] && [ "$DEAD_MEAN" = "$SUSPECT_MEAN" ] \
   && [ -n "$DEAD_MAX" ] && [ "$DEAD_MAX" = "$SUSPECT_MAX" ]; then
    note ok "DEAD RTT values ($DEAD_RTT $DEAD_MEAN $DEAD_MAX) are frozen at the SUSPECTED values"
else
    note fail "DEAD RTT values frozen (dead '$DEAD_RTT $DEAD_MEAN $DEAD_MAX', suspected '$SUSPECT_RTT $SUSPECT_MEAN $SUSPECT_MAX')"
fi

# 3. The persisted event log carries the same three values on the
# SUSPECTED line as the WATCH stream did: the values recorded at
# the event, not values recomputed later.
SUSPECT_PERSISTED=0
for i in $(seq 1 50); do
    if [ -n "$SUSPECT_RTT" ] && [ -n "$SUSPECT_MEAN" ] && [ -n "$SUSPECT_MAX" ] \
       && grep -E "^[0-9]+ SUSPECTED 127\\.0\\.0\\.1:17371 " "$TMP/n1/events" 2>/dev/null \
          | grep -F -q "$SUSPECT_RTT" \
       && grep -E "^[0-9]+ SUSPECTED 127\\.0\\.0\\.1:17371 " "$TMP/n1/events" 2>/dev/null \
          | grep -F -q "$SUSPECT_MEAN" \
       && grep -E "^[0-9]+ SUSPECTED 127\\.0\\.0\\.1:17371 " "$TMP/n1/events" 2>/dev/null \
          | grep -F -q "$SUSPECT_MAX"; then
        SUSPECT_PERSISTED=1
        break
    fi
    sleep 0.2
done
if [ "$SUSPECT_PERSISTED" = "1" ]; then
    note ok "persisted events file carries the same RTT values ($SUSPECT_RTT $SUSPECT_MEAN $SUSPECT_MAX) on the SUSPECTED line"
else
    note fail "persisted events file carries the same RTT values on the SUSPECTED line"
    cat "$TMP/n1/events" 2>/dev/null
fi

# 4. A replay from the start shows the same rule at the other end:
# the SUSPECTED event for the never-started peer carries no RTT
# fields — it never answered a probe — and no EVENT line for self
# carries any of them either.
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18370" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17372 ' 10; then
    note ok "replayed SUSPECTED for the never-started peer is present"
else
    note fail "replayed SUSPECTED for the never-started peer is present"
    grep '^EVENT' "$TMP/watch2.out" 2>/dev/null
fi

REPLAY_LINE="$(grep -E '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17372 ' "$TMP/watch2.out" | head -n 1)"
if [ -n "$REPLAY_LINE" ] && ! echo "$REPLAY_LINE" | grep -q ' rtt_ms=' \
   && ! echo "$REPLAY_LINE" | grep -q ' rtt_mean_ms=' \
   && ! echo "$REPLAY_LINE" | grep -q ' rtt_max_ms='; then
    note ok "replayed SUSPECTED for the never-started peer carries no RTT fields"
else
    note fail "replayed SUSPECTED for the never-started peer carries no RTT fields (line '$REPLAY_LINE')"
fi

SELF_RTT="$(grep -E '^EVENT [0-9]+ .* 127\.0\.0\.1:17370 ' "$TMP/watch2.out" 2>/dev/null | grep -c ' rtt_ms=\| rtt_mean_ms=\| rtt_max_ms=' || true)"
if [ "$SELF_RTT" = "0" ]; then
    note ok "no EVENT line for self carries an RTT field"
else
    note fail "no EVENT line for self carries an RTT field (found $SELF_RTT)"
    grep '^EVENT.*17370' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_rtt_watch: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
