#!/usr/bin/env bash
# Integration test for seed rejoin: a node that starts while its seed is
# down must eventually join the cluster once the seed comes up.
#  1. Start node 2 with --seed 127.0.0.1:17401 while node 1 is down.
#     Node 2 suspects, deads and GCs the unanswering seed.
#  2. Start node 1. Node 2 re-sends JOIN to the seed every ~5 s
#     (REJOIN log line) until node 1 answers.
#  3. Both nodes converge on alive=2 — the cluster heals instead of
#     leaving node 2 isolated forever.
# Without the rejoin retry, step 3 never happens: node 1 has no reason
# to contact node 2 and node 2 never contacts node 1 again.
#  7. Backoff (0.56.0): a third node whose seed never comes up at all
#     retries on a doubling schedule — 10 s, then 20 s — instead of
#     every 5 s forever, and reports the scheduled delay per seed.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-rejoin-test.XXXXXX)"
PASS=0
FAIL=0

cleanup() {
    # Kill the nodes by pid file (the pid file holds the node pid because
    # the start commands below use exec). jobs -p is not enough: the nodes
    # are children of subshells, not of this script.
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
        if grep -q "$pat" "$log" 2>/dev/null; then return 0; fi
        sleep 0.2
    done
    return 1
}

mkdir -p "$TMP/n1" "$TMP/n2"

# exec: the subshell replaces itself with the node, so $! is the node pid.
# Ports 17401-17402 so this test never clashes with the other tests.
# Node 2 starts first; its seed (node 1) is down. Its control port is
# 18402, so the test can read METRICS at the end.
(cd "$TMP/n2" && exec "$BIN" --port 17402 --seed 127.0.0.1:17401 --control-port 18402 --dead-retention 2 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

# 1. Node 2 suspects, deads and GCs the unanswering seed.
if wait_for "$TMP/n2.log" "GC 127.0.0.1:17401" 10; then
    note ok "node 2 GCs its down seed"
else
    note fail "node 2 GCs its down seed"
    echo "--- n2.log"; tail -20 "$TMP/n2.log"
fi

# 2. Node 1 comes up. Node 2 must re-JOIN it (REJOIN log line) — the
# retry fires every ~5 s, so allow 15 s.
(cd "$TMP/n1" && exec "$BIN" --port 17401 --dead-retention 2 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
if wait_for "$TMP/n2.log" "REJOIN 127.0.0.1:17401" 15; then
    note ok "node 2 re-sends JOIN to the seed once it is GC'd"
else
    note fail "node 2 re-sends JOIN to the seed once it is GC'd"
    echo "--- n2.log"; tail -20 "$TMP/n2.log"
fi

# 3. The cluster heals: node 1 learns about node 2 from the re-JOIN,
# and both nodes report alive=2.
if wait_for "$TMP/n1.log" "JOIN 127.0.0.1:17402" 10; then
    note ok "late seed learns about the waiting node via re-JOIN"
else
    note fail "late seed learns about the waiting node via re-JOIN"
    echo "--- n1.log"; tail -20 "$TMP/n1.log"
fi

if wait_for "$TMP/n1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "both nodes converge on alive=2 after the seed comes up"
else
    note fail "both nodes converge on alive=2 after the seed comes up"
    echo "--- n1.log"; tail -20 "$TMP/n1.log"
    echo "--- n2.log"; tail -20 "$TMP/n2.log"
fi

# 4. The rejoin retry is visible (0.53.0): METRICS on node 2 counts
# the re-JOINs it sent while its seed was down — at least the one
# after the GC, and usually one while the seed was SUSPECT/DEAD in
# the table too. The count is stable now that the seed is ALIVE.
metrics="$("$CTL" 127.0.0.1:18402 METRICS 2>/dev/null)"
if echo "$metrics" | grep -qE "seed_rejoins=[1-9][0-9]*"; then
    note ok "METRICS counts the seed rejoins (seed_rejoins above 0)"
else
    note fail "METRICS counts the seed rejoins (seed_rejoins above 0)"
    echo "--- metrics"; echo "$metrics"
fi

# 5. Per-seed breakdown (0.54.0): the same count broken down by
# seed, so an operator can see which seed a node keeps rejoining.
# Node 2 has exactly one seed, so the breakdown names it and
# agrees with the total.
if echo "$metrics" | grep -qE "seed_rejoins_by_seed=127\.0\.0\.1:17401=[1-9][0-9]*"; then
    note ok "METRICS breaks the rejoins down per seed"
else
    note fail "METRICS breaks the rejoins down per seed"
    echo "--- metrics"; echo "$metrics"
fi
json="$("$CTL" 127.0.0.1:18402 JSON 2>/dev/null)"
if echo "$json" | grep -qE '"seed_rejoins_by_seed":\{"127\.0\.0\.1:17401":[1-9][0-9]*\}'; then
    note ok "JSON breaks the rejoins down per seed"
else
    note fail "JSON breaks the rejoins down per seed"
    echo "--- json"; echo "$json"
fi
# Per-member seed fields in JSON (1.55.0, countdown 1.58.0):
# the healed seed's member object itself carries its retry
# state (count above 0, streak/wait/due reset to 0,
# timestamp kept, age ageing) with a null countdown -- no
# retry pending, so no due-now 0 -- and self carries all
# seven as null.
if echo "$json" | grep -qE '"phi_threshold_effective":null,"phi_threshold_effective_history":null,"phi_envelope_headroom_history":null,"phi_envelope_headroom_margin_samples":null,"phi_envelope_headroom_margin_share":null,"seed_rejoins":[1-9][0-9]*,"seed_rejoin_failures":0,"seed_rejoin_backoff_ms":0,"seed_last_rejoin_ms":[1-9][0-9]*,"seed_last_rejoin_age_ms":[0-9]+,"seed_rejoin_next_due_ms":0,"seed_rejoin_next_due_in_ms":null}'; then
    note ok "JSON member object carries the healed seed's rejoin fields"
else
    note fail "JSON member object carries the healed seed's rejoin fields"
    echo "--- json"; echo "$json"
fi
if echo "$json" | grep -q '"seed_rejoins":null,"seed_rejoin_failures":null,"seed_rejoin_backoff_ms":null,"seed_last_rejoin_ms":null,"seed_last_rejoin_age_ms":null,"seed_rejoin_next_due_ms":null,"seed_rejoin_next_due_in_ms":null}'; then
    note ok "JSON self member carries null seed fields"
else
    note fail "JSON self member carries null seed fields"
    echo "--- json"; echo "$json"
fi
prom="$("$CTL" 127.0.0.1:18402 PROMETHEUS 2>/dev/null)"
if echo "$prom" | grep -qE 'pulse_seed_rejoin_total\{seed="127\.0\.0\.1:17401"\} [1-9][0-9]*'; then
    note ok "PROMETHEUS labels the rejoin counter per seed"
else
    note fail "PROMETHEUS labels the rejoin counter per seed"
    echo "--- prom"; echo "$prom"
fi

# 5b. Cluster seed-rejoin-count histogram (1.43.0): node 2's table
# holds itself plus the healed seed, whose lifetime rejoin count
# is at least 1 and nowhere near 10, so the one non-self member
# sits in the (0,10] bucket on all three surfaces.
if echo "$metrics" | grep -q "SEEDREJOINHIST \[0,1,0,0,0,0\] 1"; then
    note ok "METRICS buckets the seed-rejoin count cluster-wide"
else
    note fail "METRICS buckets the seed-rejoin count cluster-wide"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoins_hist":{"members":1,"hist":\[0,1,0,0,0,0\]}'; then
    note ok "JSON buckets the seed-rejoin count cluster-wide"
else
    note fail "JSON buckets the seed-rejoin count cluster-wide"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_rejoins_bucket{le="0"} 0' \
   && echo "$prom" | grep -q 'pulse_seed_rejoins_bucket{le="10"} 1' \
   && echo "$prom" | grep -qE 'pulse_seed_rejoins_sum [1-9][0-9]*' \
   && echo "$prom" | grep -q 'pulse_seed_rejoins_count 1'; then
    note ok "PROMETHEUS histograms the seed-rejoin count cluster-wide"
else
    note fail "PROMETHEUS histograms the seed-rejoin count cluster-wide"
    echo "--- prom"; echo "$prom"
fi

# 5c. Cluster seed-rejoin-backoff histogram (1.44.0): node 2's
# table holds itself plus the healed seed, whose backoff reset
# to 0 once it came back ALIVE, so the one non-self member sits
# in the <=0 bucket (no backoff pending) on all three surfaces.
if echo "$metrics" | grep -q "SEEDREJOINBACKOFFHIST \[1,0,0,0,0,0\] 1"; then
    note ok "METRICS buckets the seed-rejoin backoff cluster-wide"
else
    note fail "METRICS buckets the seed-rejoin backoff cluster-wide"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_backoff_ms_hist":{"members":1,"hist":\[1,0,0,0,0,0\]}'; then
    note ok "JSON buckets the seed-rejoin backoff cluster-wide"
else
    note fail "JSON buckets the seed-rejoin backoff cluster-wide"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_rejoin_backoff_ms_hist_bucket{le="0"} 1' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_backoff_ms_hist_bucket{le="+Inf"} 1' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_backoff_ms_hist_sum 0' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_backoff_ms_hist_count 1'; then
    note ok "PROMETHEUS histograms the seed-rejoin backoff cluster-wide"
else
    note fail "PROMETHEUS histograms the seed-rejoin backoff cluster-wide"
    echo "--- prom"; echo "$prom"
fi

# 5d. Cluster seed-rejoin-failures histogram (1.45.0): node 2's
# table holds itself plus the healed seed, whose consecutive-
# failure streak reset to 0 once it came back ALIVE, so the one
# non-self member sits in the <=0 bucket (no streak) on all
# three surfaces.
if echo "$metrics" | grep -q "SEEDREJOINFAILURESHIST \[1,0,0,0,0,0\] 1"; then
    note ok "METRICS buckets the seed-rejoin failures cluster-wide"
else
    note fail "METRICS buckets the seed-rejoin failures cluster-wide"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_failures_hist":{"members":1,"hist":\[1,0,0,0,0,0\]}'; then
    note ok "JSON buckets the seed-rejoin failures cluster-wide"
else
    note fail "JSON buckets the seed-rejoin failures cluster-wide"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_rejoin_failures_hist_bucket{le="0"} 1' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_failures_hist_bucket{le="+Inf"} 1' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_failures_hist_sum 0' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_failures_hist_count 1'; then
    note ok "PROMETHEUS histograms the seed-rejoin failures cluster-wide"
else
    note fail "PROMETHEUS histograms the seed-rejoin failures cluster-wide"
    echo "--- prom"; echo "$prom"
fi

# 5e. Cluster seed-last-rejoin-age histogram (1.50.0): node 2's
# table holds itself plus the healed seed, the one re-joined
# seed in the table, so exactly one member is counted and its
# age sits in exactly one bucket (which one depends on how
# long ago the merging re-JOIN fired, so the bucket is not
# pinned) on all three surfaces.
if echo "$metrics" | grep -qE "SEEDLASTREJOINAGEHIST \[(1,0,0,0,0,0|0,1,0,0,0,0|0,0,1,0,0,0|0,0,0,1,0,0|0,0,0,0,1,0|0,0,0,0,0,1)\] 1"; then
    note ok "METRICS buckets the seed last-rejoin age cluster-wide"
else
    note fail "METRICS buckets the seed last-rejoin age cluster-wide"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -qE '"seed_last_rejoin_age_ms_hist":\{"members":1,"hist":\[(1,0,0,0,0,0|0,1,0,0,0,0|0,0,1,0,0,0|0,0,0,1,0,0|0,0,0,0,1,0|0,0,0,0,0,1)\]\}'; then
    note ok "JSON buckets the seed last-rejoin age cluster-wide"
else
    note fail "JSON buckets the seed last-rejoin age cluster-wide"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_last_rejoin_age_ms_hist_bucket{le="+Inf"} 1' \
   && echo "$prom" | grep -qE 'pulse_seed_last_rejoin_age_ms_hist_sum [0-9]+' \
   && echo "$prom" | grep -q 'pulse_seed_last_rejoin_age_ms_hist_count 1'; then
    note ok "PROMETHEUS histograms the seed last-rejoin age cluster-wide"
else
    note fail "PROMETHEUS histograms the seed last-rejoin age cluster-wide"
    echo "--- prom"; echo "$prom"
fi

# 5f. Cluster seed-rejoin next-due-in histogram (1.56.0): node
# 2's seed healed, so its retry is no longer pending (due
# reset to 0) and it drops out of the shape entirely --
# unlike the age histogram above, which still counts it --
# so all three surfaces read all zeros, 0 members.
if echo "$metrics" | grep -q "SEEDREJOINNEXTDUEINHIST \[0,0,0,0,0,0\] 0"; then
    note ok "METRICS buckets the seed-rejoin next-due-in cluster-wide"
else
    note fail "METRICS buckets the seed-rejoin next-due-in cluster-wide"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_next_due_in_ms_hist":{"members":0,"hist":\[0,0,0,0,0,0\]}'; then
    note ok "JSON buckets the seed-rejoin next-due-in cluster-wide"
else
    note fail "JSON buckets the seed-rejoin next-due-in cluster-wide"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_rejoin_next_due_in_ms_hist_bucket{le="+Inf"} 0' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_next_due_in_ms_hist_sum 0' \
   && echo "$prom" | grep -q 'pulse_seed_rejoin_next_due_in_ms_hist_count 0'; then
    note ok "PROMETHEUS histograms the seed-rejoin next-due-in cluster-wide"
else
    note fail "PROMETHEUS histograms the seed-rejoin next-due-in cluster-wide"
    echo "--- prom"; echo "$prom"
fi

# 6. Per-seed last rejoin (0.55.0): when each seed was last retried,
# as unix milliseconds — a 13-digit timestamp, recent (this run),
# in all three views, under the same seed key as the breakdown.
# A seed that was never re-joined has no entry anywhere; node 2
# re-joined exactly one seed, so the value names it and is no
# fabricated zero.
if echo "$metrics" | grep -qE "seed_last_rejoin_ms_by_seed=127\\.0\\.0\\.1:17401=[0-9]{13}"; then
    note ok "METRICS reports when the seed was last rejoined"
else
    note fail "METRICS reports when the seed was last rejoined"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -qE '"seed_last_rejoin_ms":\{"127\.0\.0\.1:17401":[0-9]{13}\}'; then
    note ok "JSON reports when the seed was last rejoined"
else
    note fail "JSON reports when the seed was last rejoined"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -qE 'pulse_seed_last_rejoin_ms\{seed="127\.0\.0\.1:17401"\} [0-9]{13}'; then
    note ok "PROMETHEUS gauges when the seed was last rejoined"
else
    note fail "PROMETHEUS gauges when the seed was last rejoined"
    echo "--- prom"; echo "$prom"
fi

# 6b. Backoff reset (0.56.0): node 2's seed is ALIVE now, so its
# backoff reset — the delay reads 0 (no backoff pending), not the
# 10 s it was scheduled at while the seed was down. A 0 here is a
# healthy seed, not a missing one: the entry still exists, with
# its count and last-rejoin timestamp intact.
if echo "$metrics" | grep -q "seed_rejoin_backoff_ms_by_seed=127.0.0.1:17401=0"; then
    note ok "METRICS resets the backoff to 0 once the seed is ALIVE"
else
    note fail "METRICS resets the backoff to 0 once the seed is ALIVE"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_backoff_ms":{"127.0.0.1:17401":0}'; then
    note ok "JSON resets the backoff to 0 once the seed is ALIVE"
else
    note fail "JSON resets the backoff to 0 once the seed is ALIVE"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_rejoin_backoff_ms{seed="127.0.0.1:17401"} 0'; then
    note ok "PROMETHEUS resets the backoff to 0 once the seed is ALIVE"
else
    note fail "PROMETHEUS resets the backoff to 0 once the seed is ALIVE"
    echo "--- prom"; echo "$prom"
fi

# 6c. Per-seed failures reset (1.46.0): node 2's seed is ALIVE, so
# its consecutive-failure streak reset to 0 on all three surfaces
# (entry intact, like the backoff above).
if echo "$metrics" | grep -q "seed_rejoin_failures_by_seed=127.0.0.1:17401=0"; then
    note ok "METRICS resets the failure streak to 0 once the seed is ALIVE"
else
    note fail "METRICS resets the failure streak to 0 once the seed is ALIVE"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_failures":{"127.0.0.1:17401":0}'; then
    note ok "JSON resets the failure streak to 0 once the seed is ALIVE"
else
    note fail "JSON resets the failure streak to 0 once the seed is ALIVE"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_rejoin_failures{seed="127.0.0.1:17401"} 0'; then
    note ok "PROMETHEUS resets the failure streak to 0 once the seed is ALIVE"
else
    note fail "PROMETHEUS resets the failure streak to 0 once the seed is ALIVE"
    echo "--- prom"; echo "$prom"
fi

# 6d. Per-seed last-rejoin age (1.51.0): node 2's seed is ALIVE
# and its streak/backoff reset, but the age of its most recent
# re-JOIN keeps counting up from the merging attempt -- a real
# number on all three surfaces, naming the seed the cluster
# age histogram (5e) only buckets. The exact value depends on
# when the merge fired, so only its presence is pinned (the
# unit tests pin exact ages at a fixed now).
if echo "$metrics" | grep -qE "seed_last_rejoin_age_ms_by_seed=127\.0\.0\.1:17401=[0-9]+"; then
    note ok "METRICS ages the healed seed's last rejoin"
else
    note fail "METRICS ages the healed seed's last rejoin"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -qE '"seed_last_rejoin_age_ms":\{"127\.0\.0\.1:17401":[0-9]+\}'; then
    note ok "JSON ages the healed seed's last rejoin"
else
    note fail "JSON ages the healed seed's last rejoin"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -qE 'pulse_seed_last_rejoin_age_ms\{seed="127\.0\.0\.1:17401"\} [0-9]+'; then
    note ok "PROMETHEUS ages the healed seed's last rejoin"
else
    note fail "PROMETHEUS ages the healed seed's last rejoin"
    echo "--- prom"; echo "$prom"
fi

# 6e. Per-seed next-rejoin due time (1.53.0): the healed seed
# has no retry pending, so its due time reads 0 on all three
# surfaces (entry intact, like the streak/backoff reset).
if echo "$metrics" | grep -q "seed_rejoin_next_due_ms_by_seed=127.0.0.1:17401=0"; then
    note ok "METRICS clears the healed seed's next-rejoin due time"
else
    note fail "METRICS clears the healed seed's next-rejoin due time"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_next_due_ms":{"127.0.0.1:17401":0}'; then
    note ok "JSON clears the healed seed's next-rejoin due time"
else
    note fail "JSON clears the healed seed's next-rejoin due time"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q 'pulse_seed_rejoin_next_due_ms{seed="127.0.0.1:17401"} 0'; then
    note ok "PROMETHEUS clears the healed seed's next-rejoin due time"
else
    note fail "PROMETHEUS clears the healed seed's next-rejoin due time"
    echo "--- prom"; echo "$prom"
fi

# 6f. Per-seed next-rejoin countdown (1.57.0): the healed
# seed has no retry pending, so it drops out of the
# countdown entirely -- "-" / {} / no gauge sample --
# instead of reading 0, which would claim a retry is due
# now (the histogram's exclusion rule, 5f). The due-time
# entry above still reads 0, so healed stays distinct
# from never-re-joined.
if echo "$metrics" | grep -q "seed_rejoin_next_due_in_ms_by_seed=- "; then
    note ok "METRICS drops the healed seed from the next-rejoin countdown"
else
    note fail "METRICS drops the healed seed from the next-rejoin countdown"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_next_due_in_ms":{}'; then
    note ok "JSON drops the healed seed from the next-rejoin countdown"
else
    note fail "JSON drops the healed seed from the next-rejoin countdown"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q '# TYPE pulse_seed_rejoin_next_due_in_ms gauge' \
   && ! echo "$prom" | grep -q 'pulse_seed_rejoin_next_due_in_ms{seed="127.0.0.1:17401"}'; then
    note ok "PROMETHEUS drops the healed seed from the next-rejoin countdown"
else
    note fail "PROMETHEUS drops the healed seed from the next-rejoin countdown"
    echo "--- prom"; echo "$prom"
fi

# 6g. Pending seed retries (1.59.0): the healed seed has
# nothing pending, so the count reads a real 0 on all
# three surfaces -- distinct from the countdown map
# dropping it entirely above.
if echo "$metrics" | grep -q "seed_rejoin_pending=0 "; then
    note ok "METRICS counts no pending seed retry after healing"
else
    note fail "METRICS counts no pending seed retry after healing"
    echo "--- metrics"; echo "$metrics"
fi
if echo "$json" | grep -q '"seed_rejoin_pending":0'; then
    note ok "JSON counts no pending seed retry after healing"
else
    note fail "JSON counts no pending seed retry after healing"
    echo "--- json"; echo "$json"
fi
if echo "$prom" | grep -q '^pulse_seed_rejoin_pending 0$'; then
    note ok "PROMETHEUS counts no pending seed retry after healing"
else
    note fail "PROMETHEUS counts no pending seed retry after healing"
    echo "--- prom"; echo "$prom"
fi
# 6h. Pending count on STATUS (1.60.0): the one-line health
# check trails the same real 0 after total=.
status="$("$CTL" 127.0.0.1:18402 STATUS 2>/dev/null)"
if echo "$status" | grep -qE " total=[0-9]+ seed_rejoin_pending=0$"; then
    note ok "STATUS counts no pending seed retry after healing"
else
    note fail "STATUS counts no pending seed retry after healing"
    echo "--- status"; echo "$status"
fi

# 6i. Pending count at the JSON top level (1.61.0): the
# header mirrors STATUS, so the healed 0 rides right
# after "total", before "members" -- not only inside
# the metrics object checked in 6g.
if echo "$json" | grep -qE '"total":[0-9]+,"seed_rejoin_pending":0,"phi_envelope_headroom_margin_cluster":null,"members":\['; then
    note ok "JSON top level counts no pending seed retry after healing"
else
    note fail "JSON top level counts no pending seed retry after healing"
    echo "--- json"; echo "$json"
fi

# 6j. Pending count on the WATCH header (1.62.0): a watcher
# connecting to the healed node reads the same real 0 on the
# "OK watching" line, before the SNAPSHOT lines.
watch_head="$(timeout 5 stdbuf -o0 -e0 "$CTL" 127.0.0.1:18402 WATCH 2>/dev/null | head -n 1)"
if [ "$watch_head" = "OK watching seed_rejoin_pending=0" ]; then
    note ok "WATCH header counts no pending seed retry after healing"
else
    note fail "WATCH header counts no pending seed retry after healing"
    echo "--- watch header: $watch_head"
fi

# 7. Seed-rejoin backoff (0.56.0): node 3's seed (127.0.0.1:17409)
# never comes up at all — nothing ever listens there. Its first
# re-JOIN still fires on the ~5 s tick, but the next waits 10 s
# and the one after that 20 s, instead of every 5 s forever.
# Two observations prove the interval grows: after the first retry
# the count is 1 and the scheduled delay is ~10 s (9–11 s with
# jitter), and after the second the count is 2 and the delay is
# ~20 s (18–22 s). Under the old fixed cadence the count would
# already be 2 by the first observation and 5 by the second.
# wait_backoff <timeout-s> <want-count> <want-lo-ms> <want-hi-ms>:
# poll node 3 METRICS until seed_rejoins == want-count and the
# dead seed's backoff delay is inside [lo, hi]. The window each
# state holds is ~9 s (first retry to second) and ~18 s (second
# to third), so the timeouts have ample margin either way.
wait_backoff() {
    local timeout="$1" want_n="$2" lo="$3" hi="$4" i m n b
    for i in $(seq 1 $((timeout * 2))); do
        m="$("$CTL" 127.0.0.1:18403 METRICS 2>/dev/null)"
        n="$(echo "$m" | sed -n 's/.* seed_rejoins=\([0-9]*\) .*/\1/p')"
        b="$(echo "$m" | sed -n 's/.*seed_rejoin_backoff_ms_by_seed=127\.0\.0\.1:17409=\([0-9]*\).*/\1/p')"
        if [ "$n" = "$want_n" ] && [ -n "$b" ] && [ "$b" -ge "$lo" ] && [ "$b" -le "$hi" ]; then return 0; fi
        sleep 0.5
    done
    return 1
}

mkdir -p "$TMP/n3"
(cd "$TMP/n3" && exec "$BIN" --port 17403 --seed 127.0.0.1:17409 --control-port 18403 --dead-retention 2 > "$TMP/n3.log" 2>&1 & echo $! > "$TMP/n3.pid")

if wait_backoff 20 1 9000 11000; then
    note ok "dead seed: first retry schedules a ~10 s backoff (count 1)"
else
    note fail "dead seed: first retry schedules a ~10 s backoff (count 1)"
    echo "--- n3 metrics"; "$CTL" 127.0.0.1:18403 METRICS 2>/dev/null
fi

if wait_backoff 40 2 18000 22000; then
    note ok "dead seed: second retry schedules a ~20 s backoff (count 2)"
else
    note fail "dead seed: second retry schedules a ~20 s backoff (count 2)"
    echo "--- n3 metrics"; "$CTL" 127.0.0.1:18403 METRICS 2>/dev/null
fi

# The backoff rides in all three views, under the same seed key,
# at the ~20 s value the second observation just proved.
n3metrics="$("$CTL" 127.0.0.1:18403 METRICS 2>/dev/null)"
n3b="$(echo "$n3metrics" | sed -n 's/.*seed_rejoin_backoff_ms_by_seed=127\.0\.0\.1:17409=\([0-9]*\).*/\1/p')"
if [ -n "$n3b" ] && [ "$n3b" -ge 18000 ] && [ "$n3b" -le 22000 ]; then
    note ok "METRICS reports the dead seed's backoff delay"
else
    note fail "METRICS reports the dead seed's backoff delay"
    echo "--- n3 metrics"; echo "$n3metrics"
fi
n3json="$("$CTL" 127.0.0.1:18403 JSON 2>/dev/null)"
n3jb="$(echo "$n3json" | sed -n 's/.*"seed_rejoin_backoff_ms":{"127\.0\.0\.1:17409":\([0-9]*\)}.*/\1/p')"
if [ -n "$n3jb" ] && [ "$n3jb" -ge 18000 ] && [ "$n3jb" -le 22000 ]; then
    note ok "JSON reports the dead seed's backoff delay"
else
    note fail "JSON reports the dead seed's backoff delay"
    echo "--- n3 json"; echo "$n3json"
fi
n3prom="$("$CTL" 127.0.0.1:18403 PROMETHEUS 2>/dev/null)"
n3pb="$(echo "$n3prom" | sed -n 's/.*pulse_seed_rejoin_backoff_ms{seed="127\.0\.0\.1:17409"} \([0-9]*\).*/\1/p')"
if [ -n "$n3pb" ] && [ "$n3pb" -ge 18000 ] && [ "$n3pb" -le 22000 ]; then
    note ok "PROMETHEUS gauges the dead seed's backoff delay"
else
    note fail "PROMETHEUS gauges the dead seed's backoff delay"
    echo "--- n3 prom"; echo "$n3prom"
fi

# Per-seed failures (1.46.0): the dead seed missed twice by the
# second observation, so its exact streak reads 2 on all three
# surfaces (the jitter-free stage behind the ~20 s delay).
if echo "$n3metrics" | grep -q "seed_rejoin_failures_by_seed=127.0.0.1:17409=2"; then
    note ok "METRICS reports the dead seed's failure streak"
else
    note fail "METRICS reports the dead seed's failure streak"
    echo "--- n3 metrics"; echo "$n3metrics"
fi
if echo "$n3json" | grep -q '"seed_rejoin_failures":{"127.0.0.1:17409":2}'; then
    note ok "JSON reports the dead seed's failure streak"
else
    note fail "JSON reports the dead seed's failure streak"
    echo "--- n3 json"; echo "$n3json"
fi
if echo "$n3prom" | grep -q 'pulse_seed_rejoin_failures{seed="127.0.0.1:17409"} 2'; then
    note ok "PROMETHEUS gauges the dead seed's failure streak"
else
    note fail "PROMETHEUS gauges the dead seed's failure streak"
    echo "--- n3 prom"; echo "$n3prom"
fi

# Per-seed last-rejoin age (1.51.0): the dead seed's second
# retry just fired, so its last-rejoin age is small -- well
# under the ~20 s wait it just scheduled -- on all three
# surfaces, the firing-now counterpart to the healed seed's
# ageing history above.
for surf in metrics json prom; do
    case "$surf" in
        metrics) age="$(echo "$n3metrics" | sed -n 's/.*seed_last_rejoin_age_ms_by_seed=127\.0\.0\.1:17409=\([0-9]*\).*/\1/p')" ;;
        json) age="$(echo "$n3json" | sed -n 's/.*"seed_last_rejoin_age_ms":{"127\.0\.0\.1:17409":\([0-9]*\)}.*/\1/p')" ;;
        prom) age="$(echo "$n3prom" | sed -n 's/.*pulse_seed_last_rejoin_age_ms{seed="127\.0\.0\.1:17409"} \([0-9]*\).*/\1/p')" ;;
    esac
    if [ -n "$age" ] && [ "$age" -lt 20000 ]; then
        note ok "$(echo "$surf" | tr a-z A-Z) ages the dead seed's last rejoin (firing now)"
    else
        note fail "$(echo "$surf" | tr a-z A-Z) ages the dead seed's last rejoin (firing now)"
        echo "--- $surf age: $age"
    fi
done

# Per-seed next-rejoin due time (1.53.0): the dead seed's
# next attempt is due one scheduled wait (~20 s) after its
# last, so the deadline sits in the near future -- after
# now minus the 1 s whole-second truncation slack, and
# within the wait plus slack -- on all three surfaces.
now_ms=$(( $(date +%s) * 1000 ))
for surf in metrics json prom; do
    case "$surf" in
        metrics) due="$(echo "$n3metrics" | sed -n 's/.*seed_rejoin_next_due_ms_by_seed=127\.0\.0\.1:17409=\([0-9]*\).*/\1/p')" ;;
        json) due="$(echo "$n3json" | sed -n 's/.*"seed_rejoin_next_due_ms":{"127\.0\.0\.1:17409":\([0-9]*\)}.*/\1/p')" ;;
        prom) due="$(echo "$n3prom" | sed -n 's/.*pulse_seed_rejoin_next_due_ms{seed="127\.0\.0\.1:17409"} \([0-9]*\).*/\1/p')" ;;
    esac
    if [ -n "$due" ] && [ "$due" -gt $((now_ms - 2000)) ] && [ "$due" -lt $((now_ms + 23000)) ]; then
        note ok "$(echo "$surf" | tr a-z A-Z) puts the dead seed's next rejoin in the near future"
    else
        note fail "$(echo "$surf" | tr a-z A-Z) puts the dead seed's next rejoin in the near future"
        echo "--- $surf due: $due now_ms: $now_ms"
    fi
done

# Per-seed next-rejoin countdown (1.57.0): the dead
# seed's next attempt is one ~20 s wait out and just
# scheduled, so the time remaining sits inside that wait
# (plus the 1 s truncation slack) and above 0 -- naming
# the seed the cluster histogram only buckets -- on all
# three surfaces.
for surf in metrics json prom; do
    case "$surf" in
        metrics) until_ms="$(echo "$n3metrics" | sed -n 's/.*seed_rejoin_next_due_in_ms_by_seed=127\.0\.0\.1:17409=\([0-9]*\).*/\1/p')" ;;
        json) until_ms="$(echo "$n3json" | sed -n 's/.*"seed_rejoin_next_due_in_ms":{"127\.0\.0\.1:17409":\([0-9]*\)}.*/\1/p')" ;;
        prom) until_ms="$(echo "$n3prom" | sed -n 's/.*pulse_seed_rejoin_next_due_in_ms{seed="127\.0\.0\.1:17409"} \([0-9]*\).*/\1/p')" ;;
    esac
    if [ -n "$until_ms" ] && [ "$until_ms" -gt 0 ] && [ "$until_ms" -le 23000 ]; then
        note ok "$(echo "$surf" | tr a-z A-Z) counts down the dead seed's next rejoin"
    else
        note fail "$(echo "$surf" | tr a-z A-Z) counts down the dead seed's next rejoin"
        echo "--- $surf until_ms: $until_ms"
    fi
done

# Pending seed retries (1.59.0): node 3's dead seed is
# still backing off, so the count reads 1 on all three
# surfaces -- the alertable total behind the countdown.
if echo "$n3metrics" | grep -q "seed_rejoin_pending=1 "; then
    note ok "METRICS counts the dead seed's pending retry"
else
    note fail "METRICS counts the dead seed's pending retry"
    echo "--- metrics"; echo "$n3metrics"
fi
if echo "$n3json" | grep -q '"seed_rejoin_pending":1'; then
    note ok "JSON counts the dead seed's pending retry"
else
    note fail "JSON counts the dead seed's pending retry"
    echo "--- json"; echo "$n3json"
fi
if echo "$n3prom" | grep -q '^pulse_seed_rejoin_pending 1$'; then
    note ok "PROMETHEUS counts the dead seed's pending retry"
else
    note fail "PROMETHEUS counts the dead seed's pending retry"
    echo "--- prom"; echo "$n3prom"
fi
# Pending count on STATUS (1.60.0): node 3's STATUS trails
# the same 1, and its periodic STATUS log line carries it too.
n3status="$("$CTL" 127.0.0.1:18403 STATUS 2>/dev/null)"
if echo "$n3status" | grep -qE " total=[0-9]+ seed_rejoin_pending=1$"; then
    note ok "STATUS counts the dead seed's pending retry"
else
    note fail "STATUS counts the dead seed's pending retry"
    echo "--- status"; echo "$n3status"
fi
if grep -qE "STATUS alive=[0-9]+ suspect=[0-9]+ dead=[0-9]+ total=[0-9]+ seed_rejoin_pending=1$" "$TMP/n3.log"; then
    note ok "periodic STATUS log counts the dead seed's pending retry"
else
    note fail "periodic STATUS log counts the dead seed's pending retry"
    echo "--- n3 log tail"; tail -n 5 "$TMP/n3.log"
fi

# Pending count at the JSON top level (1.61.0): node 3's
# header carries the same 1 after "total", before
# "members", agreeing with STATUS and metrics above.
if echo "$n3json" | grep -qE '"total":[0-9]+,"seed_rejoin_pending":1,"phi_envelope_headroom_margin_cluster":null,"members":\['; then
    note ok "JSON top level counts the dead seed's pending retry"
else
    note fail "JSON top level counts the dead seed's pending retry"
    echo "--- json"; echo "$n3json"
fi

# Pending count on the WATCH header (1.62.0): a watcher
# connecting to node 3 reads the same 1 on the "OK watching"
# line at connect time, before the SNAPSHOT lines.
n3watch_head="$(timeout 5 stdbuf -o0 -e0 "$CTL" 127.0.0.1:18403 WATCH 2>/dev/null | head -n 1)"
if [ "$n3watch_head" = "OK watching seed_rejoin_pending=1" ]; then
    note ok "WATCH header counts the dead seed's pending retry"
else
    note fail "WATCH header counts the dead seed's pending retry"
    echo "--- watch header: $n3watch_head"
fi

# Pending count on the WATCH heartbeat (1.63.0): the dead
# seed is still backing off, so the first idle heartbeat on
# a fresh stream trails the same live 1 after its timestamp
# -- a watcher need not reconnect or poll to learn it.
n3heartbeat="$(timeout 15 stdbuf -o0 -e0 "$CTL" 127.0.0.1:18403 WATCH 2>/dev/null | grep -m 1 '^HEARTBEAT ')"
if echo "$n3heartbeat" | grep -qE '^HEARTBEAT [0-9]+ seed_rejoin_pending=1$'; then
    note ok "WATCH heartbeat counts the dead seed's pending retry"
else
    note fail "WATCH heartbeat counts the dead seed's pending retry"
    echo "--- heartbeat: $n3heartbeat"
fi

echo "test_rejoin: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
