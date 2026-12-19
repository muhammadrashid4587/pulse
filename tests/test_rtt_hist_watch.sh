#!/usr/bin/env bash
# Integration test for the RTT histogram buckets and probe-rate
# history in the event log (0.88.0): a WATCH EVENT line carries
# trailing " rtt_hist=[a,b,c,d,e]" — the five raw per-member probe
# RTT bucket counts (<1, 1-4, 5-9, 10-49, >=50 ms) when the event
# was recorded, the same buckets JSON reports as "rtt_hist" and
# METRICS as an RTTHIST line — and trailing
# " probe_rate_hist=<latest> <min> <samples>" — the latest,
# minimum and sample count of the member's sampled windowed probe
# success rates when the event was recorded, the same summary
# METRICS reports as a RATEHIST line — frozen at the event
# instead of recomputed at replay time, so a watcher can see
# whether a peer's tail was slow and whether its rate had been
# falling before it went quiet, without polling METRICS for
# values that have already moved on.
#  1. Two nodes start from one shared --peer-file (which also lists
#     a third peer that never starts) and converge on alive=2, with
#     a WATCH open on node 1.
#  2. Kill node 2 with SIGKILL (a crash, so no graceful-leave
#     announcement): node 1 marks it SUSPECT, and the SUSPECTED
#     event carries an rtt_hist whose five buckets sum to the
#     probes_answered on the same line, and a probe_rate_hist
#     with at least 1 sample and 0 <= min <= latest <= 1; the
#     DEAD event that follows carries the same rtt_hist bucket
#     sum — the peer stopped answering, so no new RTT sample can
#     land — and a probe_rate_hist with at least as many samples,
#     the rate having kept being sampled while the peer sat
#     SUSPECT (the minimum is not asserted to fall: the history
#     is a sliding 16-sample window, so an old low sample can
#     age out and the minimum can rise again).
#  3. The persisted <data-dir>/events file carries the same
#     rtt_hist and probe_rate_hist on the SUSPECTED line as the
#     WATCH stream did, so the values survive a restart and a
#     replay.
#  4. A replay from the start shows the same rule at the other end:
#     the SUSPECTED event for the never-started peer carries no
#     rtt_hist — it never answered a probe — but carries a
#     probe_rate_hist of 0.00 0.00 with at least 1 sample: this
#     node probed it and sampled a rate of zero every cycle.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/pulse-rtt-hist-watch-test.XXXXXX")"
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

# hist_sum <"rtt_hist=[a,b,c,d,e]">: print the five buckets' sum.
hist_sum() {
    python3 -c "import sys; print(sum(int(x) for x in sys.argv[1].split('[')[1].rstrip(']').split(',')))" "$1"
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17366-17367 (gossip) and 18366-18367 (control) so this test
# never clashes with the other suites. 17368 is listed but never
# started: the probed-but-never-answered peer.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17366
127.0.0.1:17367
127.0.0.1:17368
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17366 --peer-file "$TMP/peers" --control-port 18366 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17367 --peer-file "$TMP/peers" --control-port 18367 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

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
(timeout 60 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18366" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")

if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# 2. Kill node 2 — with SIGKILL, an unclean crash: a clean SIGTERM
# would announce its leave and node 1 would mark it DEAD straight
# away, never SUSPECTing it, so no RTT history would accumulate
# on the SUSPECTED event.
kill -9 "$(cat "$TMP/n2.pid")"
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17367 [0-9]+ [0-9]+ last_seen_ms=[0-9]+ probes_sent=[0-9]+ probes_answered=[0-9]+( rtt_mean_ms=[0-9]+)?( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+ rtt_hist=\[[0-9,]+\] probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams SUSPECTED with rtt_hist and probe_rate_hist"
else
    note fail "WATCH streams SUSPECTED with rtt_hist and probe_rate_hist"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null; tail -5 "$TMP/n1.log"
fi

SUSPECT_HIST="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17367 ' 'rtt_hist=\[[0-9,]*\]')"
SUSPECT_ANS="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17367 ' 'probes_answered=[0-9]*' | cut -d= -f2)"
SUSPECT_RATE="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17367 ' 'probe_rate_hist=[0-9.]* [0-9.]* [0-9]*')"
if [ -n "$SUSPECT_HIST" ] && [ -n "$SUSPECT_ANS" ] \
   && [ "$(hist_sum "$SUSPECT_HIST")" = "$SUSPECT_ANS" ]; then
    note ok "SUSPECTED rtt_hist buckets sum to probes_answered ($SUSPECT_HIST = $SUSPECT_ANS)"
else
    note fail "SUSPECTED rtt_hist buckets sum to probes_answered (hist '$SUSPECT_HIST', answered '$SUSPECT_ANS')"
fi

if [ -n "$SUSPECT_RATE" ] \
   && python3 -c "import sys; latest, mn, n = sys.argv[1].replace('probe_rate_hist=', '').split(); exit(0 if int(n) >= 1 and 0 <= float(mn) <= float(latest) <= 1 else 1)" "$SUSPECT_RATE" 2>/dev/null; then
    note ok "SUSPECTED probe_rate_hist is sane: $SUSPECT_RATE"
else
    note fail "SUSPECTED probe_rate_hist is sane ('$SUSPECT_RATE')"
fi

# The DEAD event that follows carries the same rtt_hist bucket
# sum — the peer stopped answering, so no new RTT sample can
# land — and a probe_rate_hist with at least as many samples,
# the rate having kept being sampled while the peer sat SUSPECT.
# The minimum is NOT asserted to fall: the history is a sliding
# 16-sample window, so an old low sample ages out and the minimum
# can rise again — the summary is frozen at each event, but the
# window behind it keeps sliding.
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17367 [0-9]+ [0-9]+ last_seen_ms=[0-9]+ probes_sent=[0-9]+ probes_answered=[0-9]+( rtt_mean_ms=[0-9]+)?( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+ rtt_hist=\[[0-9,]+\] probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams DEAD with rtt_hist and probe_rate_hist"
else
    note fail "WATCH streams DEAD with rtt_hist and probe_rate_hist"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null
fi

DEAD_HIST="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17367 ' 'rtt_hist=\[[0-9,]*\]')"
DEAD_RATE="$(event_field "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17367 ' 'probe_rate_hist=[0-9.]* [0-9.]* [0-9]*')"
if [ -n "$DEAD_HIST" ] && [ -n "$SUSPECT_HIST" ] \
   && [ "$(hist_sum "$DEAD_HIST")" = "$(hist_sum "$SUSPECT_HIST")" ]; then
    note ok "DEAD rtt_hist bucket sum ($DEAD_HIST) is frozen at the SUSPECTED sum"
else
    note fail "DEAD rtt_hist bucket sum frozen (dead '$DEAD_HIST', suspected '$SUSPECT_HIST')"
fi

if [ -n "$DEAD_RATE" ] && [ -n "$SUSPECT_RATE" ] \
   && python3 -c "import sys; l1, m1, n1 = sys.argv[1].replace('probe_rate_hist=', '').split(); l2, m2, n2 = sys.argv[2].replace('probe_rate_hist=', '').split(); exit(0 if int(n2) >= int(n1) and 0 <= float(m2) <= float(l2) <= 1 and 0 <= float(m1) <= float(l1) <= 1 else 1)" "$SUSPECT_RATE" "$DEAD_RATE" 2>/dev/null; then
    note ok "DEAD probe_rate_hist ($DEAD_RATE) sampled on from SUSPECTED ($SUSPECT_RATE)"
else
    note fail "DEAD probe_rate_hist sampled on (dead '$DEAD_RATE', suspected '$SUSPECT_RATE')"
fi

# 3. The persisted event log carries the same rtt_hist and
# probe_rate_hist on the SUSPECTED line as the WATCH stream did:
# the values recorded at the event, not values recomputed later.
# The histogram brackets are regex-special, so the match is a
# fixed-string grep on the SUSPECTED line, not a pattern.
SUSPECT_PERSISTED=0
for i in $(seq 1 50); do
    if [ -n "$SUSPECT_HIST" ] && [ -n "$SUSPECT_RATE" ] \
       && grep -E "^[0-9]+ SUSPECTED 127\\.0\\.0\\.1:17367 " "$TMP/n1/events" 2>/dev/null \
          | grep -F -q "$SUSPECT_HIST" \
       && grep -E "^[0-9]+ SUSPECTED 127\\.0\\.0\\.1:17367 " "$TMP/n1/events" 2>/dev/null \
          | grep -F -q "$SUSPECT_RATE"; then
        SUSPECT_PERSISTED=1
        break
    fi
    sleep 0.2
done
if [ "$SUSPECT_PERSISTED" = "1" ]; then
    note ok "persisted events file carries the same rtt_hist and probe_rate_hist ($SUSPECT_HIST $SUSPECT_RATE) on the SUSPECTED line"
else
    note fail "persisted events file carries the same rtt_hist and probe_rate_hist on the SUSPECTED line"
    cat "$TMP/n1/events" 2>/dev/null
fi

# 4. A replay from the start shows the same rule at the other end:
# the SUSPECTED event for the never-started peer carries no
# rtt_hist — it never answered a probe — but carries a
# probe_rate_hist of 0.00 0.00 with at least 1 sample: this node
# probed it and sampled a rate of zero every cycle.
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18366" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17368 ' 10; then
    note ok "replayed SUSPECTED for the never-started peer is present"
else
    note fail "replayed SUSPECTED for the never-started peer is present"
    grep '^EVENT' "$TMP/watch2.out" 2>/dev/null
fi

REPLAY_LINE="$(grep -E '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17368 ' "$TMP/watch2.out" | head -n 1)"
REPLAY_RATE="$(echo "$REPLAY_LINE" | grep -o 'probe_rate_hist=[0-9.]* [0-9.]* [0-9]*')"
if [ -n "$REPLAY_LINE" ] && ! echo "$REPLAY_LINE" | grep -q ' rtt_hist=' \
   && [ -n "$REPLAY_RATE" ] \
   && python3 -c "import sys; latest, mn, n = sys.argv[1].replace('probe_rate_hist=', '').split(); exit(0 if latest == '0.00' and mn == '0.00' and int(n) >= 1 else 1)" "$REPLAY_RATE" 2>/dev/null; then
    note ok "replayed SUSPECTED for the never-started peer has no rtt_hist but a zero probe_rate_hist ($REPLAY_RATE)"
else
    note fail "replayed SUSPECTED for the never-started peer has no rtt_hist but a zero probe_rate_hist (line '$REPLAY_LINE')"
fi

echo "test_rtt_hist_watch: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
