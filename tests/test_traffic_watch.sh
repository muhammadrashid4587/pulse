#!/usr/bin/env bash
# Integration test for the traffic totals in the event log (0.87.0):
# a WATCH EVENT line carries trailing
# " traffic_sent=<n> traffic_recv=<n>" — how many gossip-protocol
# messages this node had sent the member and how many it had
# received from it, all kinds summed, when the event was recorded,
# the totals behind the per-kind counts JSON reports as the
# "traffic" object and METRICS as a TRAFFIC line, frozen at the
# event instead of recomputed at replay time — so a watcher can
# see how much traffic the pair had exchanged before a peer went
# quiet without polling METRICS for totals that have already
# moved on.
#  1. Two nodes start from one shared --peer-file (which also lists
#     a third peer that never starts) and converge on alive=2, with
#     a WATCH open on node 1.
#  2. Kill node 2 with SIGKILL (a crash, so no graceful-leave
#     announcement): node 1 marks it SUSPECT, and the SUSPECTED
#     event carries traffic totals with sent and received at
#     least 1 — the pair exchanged probes and gossip before the
#     crash — and the DEAD event that follows carries a sent total
#     at least as large and a received total frozen at the same
#     value, the peer having stopped answering.
#  3. The persisted <data-dir>/events file carries the same traffic
#     totals on the SUSPECTED line as the WATCH stream did, so the
#     totals survive a restart and a replay.
#  4. A replay from the start shows the same rule at the other end:
#     the SUSPECTED event for the never-started peer carries
#     traffic_sent at least 1 with traffic_recv 0 — this node sent
#     it JOINs and probes but never heard back — so sent-but-never-
#     answered is distinguishable from never exchanged at all.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/pulse-traffic-watch-test.XXXXXX")"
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

# event_traffic <file> <pattern> <field>: print the traffic_sent or
# traffic_recv of the first EVENT line in the file matching the
# pattern.
event_traffic() {
    grep -E "$2" "$1" | head -n 1 | grep -o "$3=[0-9]*" | cut -d= -f2
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17361-17362 (gossip) and 18361-18362 (control) so this test
# never clashes with the other suites. 17369 is listed but never
# started: the sent-but-never-answered peer.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17361
127.0.0.1:17362
127.0.0.1:17369
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17361 --peer-file "$TMP/peers" --control-port 18361 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17362 --peer-file "$TMP/peers" --control-port 18362 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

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
(timeout 60 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18361" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")

if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# 2. Kill node 2 — with SIGKILL, an unclean crash: a clean SIGTERM
# would announce its leave and node 1 would mark it DEAD straight
# away, never SUSPECTing it, so no traffic history would
# accumulate on the SUSPECTED event.
kill -9 "$(cat "$TMP/n2.pid")"
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17362 [0-9]+ [0-9]+ last_seen_ms=[0-9]+ probes_sent=[0-9]+ probes_answered=[0-9]+( rtt_mean_ms=[0-9]+)?( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+( rtt_hist=\[[0-9,]+\])?( probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams SUSPECTED with traffic totals"
else
    note fail "WATCH streams SUSPECTED with traffic totals"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null; tail -5 "$TMP/n1.log"
fi

SUSPECT_SENT="$(event_traffic "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17362 ' traffic_sent)"
SUSPECT_RECV="$(event_traffic "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17362 ' traffic_recv)"
if [ -n "$SUSPECT_SENT" ] && [ -n "$SUSPECT_RECV" ] \
   && python3 -c "exit(0 if int('$SUSPECT_SENT') >= 1 and int('$SUSPECT_RECV') >= 1 else 1)" 2>/dev/null; then
    note ok "SUSPECTED event traffic totals are sane: $SUSPECT_SENT sent, $SUSPECT_RECV received"
else
    note fail "SUSPECTED event traffic totals are sane (sent '$SUSPECT_SENT', received '$SUSPECT_RECV')"
fi

# The DEAD event that follows carries a sent total at least as
# large — the node kept gossiping and probing while the peer sat
# SUSPECT — and a received total frozen at the same value, the
# peer having stopped answering.
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17362 [0-9]+ [0-9]+ last_seen_ms=[0-9]+ probes_sent=[0-9]+ probes_answered=[0-9]+( rtt_mean_ms=[0-9]+)?( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+( rtt_hist=\[[0-9,]+\])?( probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams DEAD with traffic totals"
else
    note fail "WATCH streams DEAD with traffic totals"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null
fi

DEAD_SENT="$(event_traffic "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17362 ' traffic_sent)"
DEAD_RECV="$(event_traffic "$TMP/watch1.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17362 ' traffic_recv)"
if [ -n "$DEAD_SENT" ] && [ -n "$DEAD_RECV" ] && [ -n "$SUSPECT_SENT" ] && [ -n "$SUSPECT_RECV" ] \
   && python3 -c "exit(0 if int('$DEAD_SENT') >= int('$SUSPECT_SENT') and int('$DEAD_RECV') == int('$SUSPECT_RECV') else 1)" 2>/dev/null; then
    note ok "DEAD event sent ($DEAD_SENT) grew past SUSPECTED ($SUSPECT_SENT) while received stayed frozen at $DEAD_RECV"
else
    note fail "DEAD event sent grew while received stayed frozen (dead sent '$DEAD_SENT' received '$DEAD_RECV', suspected sent '$SUSPECT_SENT' received '$SUSPECT_RECV')"
fi

# 3. The persisted event log carries the same traffic totals on
# the SUSPECTED line as the WATCH stream did: the values recorded
# at the event, not values recomputed later.
if wait_for "$TMP/n1/events" "^[0-9]+ SUSPECTED 127\\.0\\.0\\.1:17362 [0-9]+ [0-9]+ last_seen_ms=[0-9]+ probes_sent=[0-9]+ probes_answered=[0-9]+( rtt_mean_ms=[0-9]+)?( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=$SUSPECT_SENT traffic_recv=$SUSPECT_RECV( rtt_hist=\[[0-9,]+\])?( probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "persisted events file carries the same traffic totals ($SUSPECT_SENT sent, $SUSPECT_RECV received) on the SUSPECTED line"
else
    note fail "persisted events file carries the same traffic totals on the SUSPECTED line"
    cat "$TMP/n1/events" 2>/dev/null
fi

# 4. A replay from the start shows the same rule at the other end:
# the SUSPECTED event for the never-started peer carries
# traffic_sent at least 1 with traffic_recv 0 — this node sent it
# JOINs and probes but never heard back, so sent-but-never-
# answered is distinguishable from never exchanged at all.
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18361" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17369 [0-9]+ [0-9]+( probes_sent=[0-9]+ probes_answered=[0-9]+)?( rtt_mean_ms=[0-9]+)?( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+( rtt_hist=\[[0-9,]+\])?( probe_rate_hist=[0-9.]+ [0-9.]+ [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)?( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "replayed SUSPECTED for the never-started peer carries traffic totals"
else
    note fail "replayed SUSPECTED for the never-started peer carries traffic totals"
    grep '^EVENT' "$TMP/watch2.out" 2>/dev/null
fi

REPLAY_SENT="$(event_traffic "$TMP/watch2.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17369 ' traffic_sent)"
REPLAY_RECV="$(event_traffic "$TMP/watch2.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17369 ' traffic_recv)"
if [ -n "$REPLAY_SENT" ] && [ -n "$REPLAY_RECV" ] \
   && python3 -c "exit(0 if int('$REPLAY_SENT') >= 1 and int('$REPLAY_RECV') == 0 else 1)" 2>/dev/null; then
    note ok "replayed SUSPECTED for the never-started peer was sent traffic but never answered ($REPLAY_SENT sent, 0 received)"
else
    note fail "replayed SUSPECTED traffic totals are sane (sent '$REPLAY_SENT', received '$REPLAY_RECV')"
fi

echo "test_traffic_watch: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
