#!/usr/bin/env bash
# Integration test for detection-latency aggregates in the event
# log (0.98.0): every WATCH EVENT line for a member this node has
# locally measured carries the mean and worst detection latency
# and how many suspicions the mean is over frozen as
# detect_mean_ms / detect_max_ms / detect_samples, and the mean
# and worst suspect-to-dead duration and how many deaths the mean
# is over frozen as suspect_dead_mean_ms / suspect_dead_max_ms /
# suspect_dead_samples — the same values JSON reports — so a
# replayed SUSPECTED still shows how long detection usually takes
# for this peer, not only how long this one suspicion took, and a
# replayed DEAD still shows how long suspicions usually last for
# it.
#  1. Two nodes start from one shared --peer-file and converge
#     on alive=2, with a WATCH open on node 1. Before any crash
#     the peer reads detect_mean_ms / detect_max_ms /
#     detect_samples / suspect_dead_mean_ms / suspect_dead_max_ms
#     / suspect_dead_samples null in JSON, and no EVENT line on
#     the stream carries any of the six fields.
#  2. Kill node 2 with SIGKILL, wait for node 1 to suspect it:
#     the SUSPECTED carries the frozen detect triple — the
#     aggregates over the one suspicion so far, so mean and max
#     equal the last latency and samples is 1 — and no
#     suspect-dead triple, since the peer has not been swept
#     dead yet; the frozen values agree with the live JSON
#     aggregates.
#  3. Wait for node 1 to mark it DEAD: the DEAD carries the same
#     frozen detect triple and the frozen suspect-dead triple —
#     how long suspicions usually last for this peer — and both
#     triples agree with the live JSON values.
#  4. The persisted <data-dir>/events file carries the same DEAD
#     line as the WATCH stream did, and a WATCH FROM 0 replay
#     shows it too, with the same frozen aggregates.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-detect-stats-event-log-test.XXXXXX)"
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

# event_detect_stats <file> <type>: "detect_mean_ms detect_max_ms
# detect_samples suspect_dead_mean_ms suspect_dead_max_ms
# suspect_dead_samples" from the last EVENT line of the given type
# for the peer, with "-" for a field the line does not carry, or
# "absent" when there is no such line at all.
event_detect_stats() {
    python3 - "$1" "$2" <<'PYEOF'
import re, sys
want = None
for line in open(sys.argv[1]):
    m = re.match(r'^EVENT \d+ ' + sys.argv[2] +
                 r' 127\.0\.0\.1:17988 ', line)
    if m:
        want = line
if want is None:
    print("absent")
    sys.exit(0)
def field(name):
    m = re.search(r' ' + name + r'=(\d+)', want)
    return m.group(1) if m else "-"
print(" ".join(field(n) for n in (
    "detect_mean_ms", "detect_max_ms", "detect_samples",
    "suspect_dead_mean_ms", "suspect_dead_max_ms",
    "suspect_dead_samples")))
PYEOF
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17987-17988 (gossip) and 18987-18988 (control) so this test
# never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17987
127.0.0.1:17988
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17987 --peer-file "$TMP/peers" --control-port 18987 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17988 --peer-file "$TMP/peers" --control-port 18988 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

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
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18987" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# Before any crash the peer has never been suspected: JSON reads
# all six aggregates null, and no EVENT line on the stream
# carries any of them — never a fabricated zero.
if [ "$(json_member 18987 127.0.0.1:17988 detect_mean_ms)" = "None" ] \
   && [ "$(json_member 18987 127.0.0.1:17988 detect_max_ms)" = "None" ] \
   && [ "$(json_member 18987 127.0.0.1:17988 detect_samples)" = "0" ] \
   && [ "$(json_member 18987 127.0.0.1:17988 suspect_dead_mean_ms)" = "None" ] \
   && [ "$(json_member 18987 127.0.0.1:17988 suspect_dead_max_ms)" = "None" ] \
   && [ "$(json_member 18987 127.0.0.1:17988 suspect_dead_samples)" = "0" ] \
   && ! grep -q 'detect_mean_ms=' "$TMP/watch1.out" \
   && ! grep -q 'suspect_dead_mean_ms=' "$TMP/watch1.out"; then
    note ok "a healthy peer reads all six aggregates null/0 with no aggregate fields on the stream"
else
    note fail "a healthy peer reads all six aggregates null/0 with no aggregate fields on the stream"
    ctl 18987 JSON | sed -n '1p'
    grep 'detect_mean_ms=' "$TMP/watch1.out" || true
fi

# 2. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the silence through probing — wait for the SUSPECTED: the
# suspicion is measured locally, so the SUSPECTED carries the
# frozen detect triple, but the peer has not been swept dead yet,
# so it carries no suspect-dead triple.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17988" 10; then
    note ok "node 1 suspects the crashed peer"
else
    note fail "node 1 suspects the crashed peer"
    tail -5 "$TMP/n1.log"
fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17988 ' 10; then
    note ok "WATCH streams the SUSPECTED event"
else
    note fail "WATCH streams the SUSPECTED event"
    grep '^EVENT' "$TMP/watch1.out" | tail -5
fi
SUSPECTED_STATS="$(event_detect_stats "$TMP/watch1.out" SUSPECTED)"
S_MEAN="$(echo "$SUSPECTED_STATS" | awk '{print $1}')"
S_MAX="$(echo "$SUSPECTED_STATS" | awk '{print $2}')"
S_N="$(echo "$SUSPECTED_STATS" | awk '{print $3}')"
S_SDMEAN="$(echo "$SUSPECTED_STATS" | awk '{print $4}')"
S_SDMAX="$(echo "$SUSPECTED_STATS" | awk '{print $5}')"
S_SDN="$(echo "$SUSPECTED_STATS" | awk '{print $6}')"
JSON_MEAN="$(json_member 18987 127.0.0.1:17988 detect_mean_ms)"
JSON_MAX="$(json_member 18987 127.0.0.1:17988 detect_max_ms)"
JSON_N="$(json_member 18987 127.0.0.1:17988 detect_samples)"
JSON_LAST="$(json_member 18987 127.0.0.1:17988 detect_ms)"
if [ "$S_SDMEAN" = "-" ] && [ "$S_SDMAX" = "-" ] && [ "$S_SDN" = "-" ] \
   && [ "$S_N" = "1" ] && [ "$S_MEAN" = "$JSON_MEAN" ] \
   && [ "$S_MAX" = "$JSON_MAX" ] && [ "$S_N" = "$JSON_N" ] \
   && [ "$S_MEAN" = "$JSON_LAST" ] && [ "$S_MAX" = "$JSON_LAST" ]; then
    note ok "SUSPECTED carries frozen detect triple $S_MEAN/$S_MAX/$S_N agreeing with JSON and no suspect-dead triple"
else
    note fail "SUSPECTED carries frozen detect triple agreeing with JSON $JSON_MEAN/$JSON_MAX/$JSON_N (last $JSON_LAST) and no suspect-dead triple (got '$SUSPECTED_STATS')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17988' "$TMP/watch1.out" | tail -n 1
fi

# 3. Wait for node 1 to mark it DEAD: the DEAD carries the same
# frozen detect triple and the frozen suspect-dead triple — how
# long suspicions usually last for this peer — and both triples
# agree with the live JSON values. The suspect-to-dead duration
# is the suspect timeout (300 ms default), so its mean reads at
# least 250 ms and well under 2 s.
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17988" 15; then
    note ok "node 1 marks the crashed peer DEAD"
else
    note fail "node 1 marks the crashed peer DEAD"
    tail -5 "$TMP/n1.log"
fi
DEAD_STATS="$(event_detect_stats "$TMP/watch1.out" DEAD)"
D_MEAN="$(echo "$DEAD_STATS" | awk '{print $1}')"
D_MAX="$(echo "$DEAD_STATS" | awk '{print $2}')"
D_N="$(echo "$DEAD_STATS" | awk '{print $3}')"
D_SDMEAN="$(echo "$DEAD_STATS" | awk '{print $4}')"
D_SDMAX="$(echo "$DEAD_STATS" | awk '{print $5}')"
D_SDN="$(echo "$DEAD_STATS" | awk '{print $6}')"
JSON_MEAN2="$(json_member 18987 127.0.0.1:17988 detect_mean_ms)"
JSON_MAX2="$(json_member 18987 127.0.0.1:17988 detect_max_ms)"
JSON_N2="$(json_member 18987 127.0.0.1:17988 detect_samples)"
JSON_SDMEAN="$(json_member 18987 127.0.0.1:17988 suspect_dead_mean_ms)"
JSON_SDMAX="$(json_member 18987 127.0.0.1:17988 suspect_dead_max_ms)"
JSON_SDN="$(json_member 18987 127.0.0.1:17988 suspect_dead_samples)"
if [ "$D_MEAN" = "$S_MEAN" ] && [ "$D_MAX" = "$S_MAX" ] && [ "$D_N" = "$S_N" ] \
   && [ "$D_MEAN" = "$JSON_MEAN2" ] && [ "$D_MAX" = "$JSON_MAX2" ] \
   && [ "$D_N" = "$JSON_N2" ] \
   && [ "$D_SDMEAN" = "$JSON_SDMEAN" ] && [ "$D_SDMAX" = "$JSON_SDMAX" ] \
   && [ "$D_SDN" = "$JSON_SDN" ] \
   && python3 -c "exit(0 if 250 <= int('$D_SDMEAN') < 2000 else 1)" 2>/dev/null; then
    note ok "DEAD carries frozen detect triple $D_MEAN/$D_MAX/$D_N and suspect-dead triple $D_SDMEAN/$D_SDMAX/$D_SDN agreeing with JSON"
else
    note fail "DEAD carries frozen detect triple $S_MEAN/$S_MAX/$S_N and suspect-dead triple agreeing with JSON $JSON_MEAN2/$JSON_MAX2/$JSON_N2 / $JSON_SDMEAN/$JSON_SDMAX/$JSON_SDN (got '$DEAD_STATS')"
    grep '^EVENT.*DEAD 127.0.0.1:17988' "$TMP/watch1.out" | tail -n 1
fi

# 4. The persisted <data-dir>/events file carries the same DEAD
# line as the WATCH stream did, and a WATCH FROM 0 replay shows
# it too, with the same frozen aggregates.
if grep -Eq " DEAD 127.0.0.1:17988 [0-9]+ [0-9]+ .* detect_mean_ms=$D_MEAN detect_max_ms=$D_MAX detect_samples=$D_N detect_hist=\[[0-9,]+\] suspect_dead_mean_ms=$D_SDMEAN suspect_dead_max_ms=$D_SDMAX suspect_dead_samples=$D_SDN suspect_dead_hist=\[[0-9,]+\]( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" "$TMP/n1/events"; then
    note ok "persisted events file carries the DEAD line with detect triple $D_MEAN/$D_MAX/$D_N and suspect-dead triple $D_SDMEAN/$D_SDMAX/$D_SDN"
else
    note fail "persisted events file carries the DEAD line with detect triple $D_MEAN/$D_MAX/$D_N and suspect-dead triple $D_SDMEAN/$D_SDMAX/$D_SDN"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18987" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\.0\.0\.1:17988 [0-9]+ [0-9]+ .* detect_mean_ms=$D_MEAN detect_max_ms=$D_MAX detect_samples=$D_N detect_hist=\[[0-9,]+\] suspect_dead_mean_ms=$D_SDMEAN suspect_dead_max_ms=$D_SDMAX suspect_dead_samples=$D_SDN suspect_dead_hist=\[[0-9,]+\]( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the DEAD event with the same frozen aggregates"
else
    note fail "replayed WATCH shows the DEAD event with the same frozen aggregates"
    grep '^EVENT.*DEAD 127.0.0.1:17988' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_detect_stats_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
