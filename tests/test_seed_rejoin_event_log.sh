#!/usr/bin/env bash
# Integration test for seed-rejoin count in the event log
# (1.14.0): seed_rejoins_by_seed (0.54.0) says how many
# re-JOINs this node has sent each seed live, but a replayed
# JOINED for a late seed could not say how many retries the
# merge took. The per-seed count now rides frozen as trailing
# " seed_rejoins=<n>" on every WATCH EVENT line whose member
# is a seed this node has re-joined, and in the persisted
# <data-dir>/events file. Since 1.47.0 the seed's consecutive
# unanswered streak rides too, trailing as
# " seed_rejoin_failures=<n>" after the count on EVENT,
# SNAPSHOT (live, 0 once the seed is ALIVE again) and the
# persisted file. Since 1.48.0 the jittered delay before
# the next re-JOIN rides too, trailing as
# " seed_rejoin_backoff_ms=<n>" after the streak on EVENT,
# SNAPSHOT (live, 0 once the seed is ALIVE again) and the
# persisted file. Since 1.49.0 the wall-clock unix-ms time
# of the most recent re-JOIN rides too, trailing as
# " seed_last_rejoin_ms=<n>" after the backoff on EVENT,
# SNAPSHOT (live, kept once the seed is ALIVE again) and
# the persisted file. Since 1.52.0 the age of that most
# recent re-JOIN rides too, trailing as
# " seed_last_rejoin_age_ms=<n>" after the timestamp on
# EVENT (frozen at record time), SNAPSHOT (live, kept
# ageing once the seed is ALIVE again) and the persisted
# file. Since 1.54.0 when the next re-JOIN is due rides
# too, trailing as " seed_rejoin_next_due_ms=<n>" after
# the age on EVENT (frozen at record time), SNAPSHOT
# (live, 0 once the seed is ALIVE again, no retry
# pending) and the persisted file. Since 1.71.0 the
# cluster-wide pending seed-retry count rides too,
# trailing as " seed_rejoin_pending=<n>" after the
# next-due time on EVENT (frozen at record time, self
# included) and the persisted file. Since 1.72.0 the
# remaining wait rides too, trailing as
# " seed_rejoin_next_due_in_ms=<n>" after the next-due
# time and before the pending count on EVENT (frozen
# at record time, pending-only: a healed seed carries
# none, like SNAPSHOT live since 1.58.0) and the
# persisted file.
#  1. Node 2 starts with its seed (node 1) down, suspects,
#     deads and GCs it, and re-JOINs it (REJOIN).
#  2. Node 1 comes up; the cluster heals (alive=2).
#  3. The JOINED/REVIVED event for the seed, replayed via
#     WATCH FROM 0, carries seed_rejoins >= 1, agreeing with
#     the live seed_rejoins_by_seed count; the persisted file
#     carries the same field; self carries none.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-seed-rejoin-event-log-test.XXXXXX")"
PASS=0
FAIL=0

cleanup() {
    [ -f "$TMP/watch.pid" ] && kill "$(cat "$TMP/watch.pid")" 2>/dev/null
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

wait_for() {
    local log="$1" pat="$2" timeout="$3" i
    for i in $(seq 1 $((timeout * 5))); do
        if grep -Eq "$pat" "$log" 2>/dev/null; then return 0; fi
        sleep 0.2
    done
    return 1
}

mkdir -p "$TMP/n1" "$TMP/n2"
# Ports 17963 (seed) / 17964 (node under test), control 18964.
(cd "$TMP/n2" && exec "$BIN" --port 17964 --seed 127.0.0.1:17963 --control-port 18964 --dead-retention 2 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

if wait_for "$TMP/n2.log" "GC 127.0.0.1:17963" 10; then
    note ok "node 2 GCs its down seed"
else
    note fail "node 2 GCs its down seed"; tail -5 "$TMP/n2.log"
fi

(cd "$TMP/n1" && exec "$BIN" --port 17963 --dead-retention 2 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")

if wait_for "$TMP/n2.log" "REJOIN 127.0.0.1:17963" 15 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "late seed merges via re-JOIN (alive=2)"
else
    note fail "late seed merges via re-JOIN (alive=2)"; tail -5 "$TMP/n2.log"
fi
sleep 1

metrics="$("$CTL" 127.0.0.1:18964 METRICS 2>/dev/null)"
live="$(echo "$metrics" | sed -n 's/.*seed_rejoins_by_seed=127\.0\.0\.1:17963=\([0-9]*\).*/\1/p')"

(timeout 30 stdbuf -o0 -e0 "$CTL" 127.0.0.1:18964 WATCH FROM 0 > "$TMP/watch.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch.out" '^EVENT [0-9]+ (JOINED|REVIVED) 127\.0\.0\.1:17963 .* seed_rejoins=[1-9][0-9]* seed_rejoin_failures=[0-9]+ seed_rejoin_backoff_ms=[0-9]+ seed_last_rejoin_ms=[0-9]+ seed_last_rejoin_age_ms=[0-9]+ seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)? seed_rejoin_pending=[0-9]+$' 10; then
    note ok "replayed seed JOINED/REVIVED carries seed_rejoins + seed_rejoin_failures + seed_rejoin_backoff_ms + seed_last_rejoin_ms + seed_last_rejoin_age_ms + seed_rejoin_next_due_ms"
else
    note fail "replayed seed JOINED/REVIVED carries seed_rejoins + seed_rejoin_failures + seed_rejoin_backoff_ms + seed_last_rejoin_ms + seed_last_rejoin_age_ms + seed_rejoin_next_due_ms"
    grep '^EVENT' "$TMP/watch.out" 2>/dev/null | tail -5
fi

frozen="$(grep -E '^EVENT [0-9]+ (JOINED|REVIVED) 127\.0\.0\.1:17963 ' "$TMP/watch.out" | tail -1 | sed -n 's/.* seed_rejoins=\([0-9]*\) seed_rejoin_failures=[0-9]* seed_rejoin_backoff_ms=[0-9]* seed_last_rejoin_ms=[0-9]* seed_last_rejoin_age_ms=[0-9]* seed_rejoin_next_due_ms=[0-9]*\( seed_rejoin_next_due_in_ms=[0-9][0-9]*\)\? seed_rejoin_pending=[0-9]*$/\1/p')"
# Snapshot counters (1.15.0): the SNAPSHOT line for the seed carries
# the same seed_rejoins count, agreeing with the live ledger, and
# (1.47.0) the live streak after it — 0, the seed is ALIVE again
# and the streak reset, a real zero not an absent field — and
# (1.48.0) the live backoff after that, also 0: no wait
# pending — and (1.49.0) the live last-rejoin time after
# that, kept from the attempt that merged, and (1.52.0)
# its live age after that, kept ageing, and (1.54.0)
# the live next-due time after that, 0: no retry pending.
if grep -Eq "^SNAPSHOT 127\.0\.0\.1:17963 [0-9]+ ALIVE [0-9]+ seed( phi=[0-9]+\.[0-9][0-9])?( probes_sent=[0-9]+ probes_answered=[0-9]+)?( probe_rate=[0-9]+\.[0-9][0-9])?( suspect_ms=[0-9]+)?( rtt_mean_ms=[0-9]+)?( flaps_10m=[0-9]+ flap_count=[0-9]+)?( traffic_sent=[0-9]+ traffic_recv=[0-9]+)?( rtt_hist=\[[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+\]( probe_rate_hist=[0-9]+\.[0-9][0-9] [0-9]+\.[0-9][0-9] [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)? rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( probe_rate_hist=[0-9]+\.[0-9][0-9] [0-9]+\.[0-9][0-9] [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])?)?( last_gossip_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9]+\.[0-9][0-9] [0-9]+\.[0-9][0-9] [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+\] traffic_recv_kinds=\[[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)? seed_rejoins=$live seed_rejoin_failures=0 seed_rejoin_backoff_ms=0 seed_last_rejoin_ms=[0-9]+ seed_last_rejoin_age_ms=[0-9]+ seed_rejoin_next_due_ms=0\$" "$TMP/watch.out"; then
    note ok "SNAPSHOT for the seed carries seed_rejoins=$live seed_rejoin_failures=0 seed_rejoin_backoff_ms=0 seed_last_rejoin_ms + seed_last_rejoin_age_ms + seed_rejoin_next_due_ms=0"
else
    note fail "SNAPSHOT for the seed carries seed_rejoins=$live seed_rejoin_failures=0 seed_rejoin_backoff_ms=0 seed_last_rejoin_ms + seed_last_rejoin_age_ms + seed_rejoin_next_due_ms=0"
    grep '^SNAPSHOT' "$TMP/watch.out" 2>/dev/null
fi
if [ -n "$frozen" ] && [ -n "$live" ] && [ "$frozen" -ge 1 ] && [ "$frozen" -le "$live" ]; then
    note ok "frozen seed_rejoins=$frozen agrees with live count $live"
else
    note fail "frozen seed_rejoins='${frozen}' live='${live}'"
fi

if grep -Eq " (JOINED|REVIVED) 127.0.0.1:17963 [0-9]+ [0-9]+ .* seed_rejoins=[1-9][0-9]* seed_rejoin_failures=[0-9]+ seed_rejoin_backoff_ms=[0-9]+ seed_last_rejoin_ms=[0-9]+ seed_last_rejoin_age_ms=[0-9]+ seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)? seed_rejoin_pending=[0-9]+\$" "$TMP/n2/events"; then
    note ok "persisted events file carries seed_rejoins + seed_rejoin_failures + seed_rejoin_backoff_ms + seed_last_rejoin_ms + seed_last_rejoin_age_ms + seed_rejoin_next_due_ms"
else
    note fail "persisted events file carries seed_rejoins + seed_rejoin_failures + seed_rejoin_backoff_ms + seed_last_rejoin_ms + seed_last_rejoin_age_ms + seed_rejoin_next_due_ms"
    grep '17963' "$TMP/n2/events" 2>/dev/null | tail -3
fi

if grep '^EVENT.*127.0.0.1:17964 ' "$TMP/watch.out" | grep -Eq 'seed_rejoins=|seed_rejoin_failures=|seed_rejoin_backoff_ms=|seed_last_rejoin_ms=|seed_last_rejoin_age_ms=|seed_rejoin_next_due_ms=|seed_rejoin_next_due_in_ms='; then
    note fail "self carries no seed_rejoins/seed_rejoin_failures/seed_rejoin_backoff_ms/seed_last_rejoin_ms/seed_last_rejoin_age_ms/seed_rejoin_next_due_ms/seed_rejoin_next_due_in_ms"
else
    note ok "self carries no seed_rejoins/seed_rejoin_failures/seed_rejoin_backoff_ms/seed_last_rejoin_ms/seed_last_rejoin_age_ms/seed_rejoin_next_due_ms/seed_rejoin_next_due_in_ms"
fi
# Pending count on EVENT (1.71.0): cluster-level, so every
# EVENT line trails seed_rejoin_pending, frozen — not
# only the re-joined seed's.
if grep -q '^EVENT ' "$TMP/watch.out" \
   && ! grep '^EVENT ' "$TMP/watch.out" | grep -qvE ' seed_rejoin_pending=[0-9]+$'; then
    note ok "every EVENT carries frozen seed_rejoin_pending"
else
    note fail "every EVENT carries frozen seed_rejoin_pending"
    grep '^EVENT' "$TMP/watch.out" 2>/dev/null | tail -3
fi

# Next-due-in countdown on EVENT (1.72.0): while the seed
# was down with a retry pending, at least one EVENT for
# it froze the remaining wait after the deadline and
# before the pending count, and the persisted file
# carries the same shape; the healed SNAPSHOT above
# (next_due_ms=0 anchored at line end) carries none.
if grep -Eq '^EVENT [0-9]+ [A-Z]+ 127\.0\.0\.1:17963 .* seed_rejoin_next_due_ms=[1-9][0-9]* seed_rejoin_next_due_in_ms=[0-9]+ seed_rejoin_pending=[1-9][0-9]*$' "$TMP/watch.out"; then
    note ok "pending seed EVENT carries frozen seed_rejoin_next_due_in_ms"
else
    note fail "pending seed EVENT carries frozen seed_rejoin_next_due_in_ms"
    grep '^EVENT.*17963' "$TMP/watch.out" 2>/dev/null | tail -5
fi
if grep -Eq ' 127\.0\.0\.1:17963 [0-9]+ [0-9]+ .* seed_rejoin_next_due_ms=[1-9][0-9]* seed_rejoin_next_due_in_ms=[0-9]+ seed_rejoin_pending=[1-9][0-9]*$' "$TMP/n2/events"; then
    note ok "persisted events file carries frozen seed_rejoin_next_due_in_ms"
else
    note fail "persisted events file carries frozen seed_rejoin_next_due_in_ms"
    grep '17963' "$TMP/n2/events" 2>/dev/null | tail -3
fi

echo "test_seed_rejoin_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
