#!/usr/bin/env bash
# Integration test for the per-kind gossip traffic counts in the
# event log (0.96.0): every WATCH EVENT line for a member this
# node has exchanged gossip traffic with carries the per-kind
# counts — how many PING, ACK, PING_REQ, JOIN, GOSSIP and SYNC
# messages it had sent the member and how many it had received
# from it — frozen as
# traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]
# — the same per-kind counts JSON reports as the "traffic"
# object — so a replayed SUSPECTED still shows which kinds of
# traffic the pair had exchanged before the peer went quiet, and
# a replayed DEAD still shows the kinds that kept climbing while
# the peer sat SUSPECT.
#  1. Two nodes start from one shared --peer-file and converge
#     on alive=2, with a WATCH open on node 1. After a second of
#     probing and gossip, JSON already reports a traffic object
#     for the peer, so the counts exist to freeze.
#  2. Kill node 2 with SIGKILL, wait for node 1 to suspect it:
#     the SUSPECTED carries the frozen per-kind counts — six
#     sent and six received, each list summing to the
#     traffic_sent / traffic_recv totals on the same line, with
#     at least one PING sent.
#  3. Wait for node 1 to mark it DEAD: the DEAD carries the
#     frozen per-kind counts too, with the sent PING count at
#     least the SUSPECTED's — the counts only grow.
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
TMP="$(mktemp -d /tmp/pulse-traffic-kinds-event-log-test.XXXXXX)"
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

# event_traffic_kinds <file> <type>: "sent-total recv-total
# sent-kinds recv-kinds" from the last EVENT line of the given
# type for the peer — the totals as plain numbers and each kind
# list comma-separated — or "absent" when there is no such line
# at all, with "-" for a field the line does not carry.
event_traffic_kinds() {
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
ts = re.search(r' traffic_sent=(\d+)', want)
tr = re.search(r' traffic_recv=(\d+)', want)
sk = re.search(r' traffic_sent_kinds=\[([0-9,]+)\]', want)
rk = re.search(r' traffic_recv_kinds=\[([0-9,]+)\]', want)
print((ts.group(1) if ts else "-") + " " +
      (tr.group(1) if tr else "-") + " " +
      (sk.group(1) if sk else "-") + " " +
      (rk.group(1) if rk else "-"))
PYEOF
}

mkdir -p "$TMP/n1" "$TMP/n2"

# Ports 17985-17986 (gossip) and 18985-18986 (control) so this test
# never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17985
127.0.0.1:17986
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17985 --peer-file "$TMP/peers" --control-port 18985 --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17986 --peer-file "$TMP/peers" --control-port 18986 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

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
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18985" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# After a second of probing and gossip, JSON already reports a
# traffic object for the peer, so the counts exist to freeze.
sleep 1
if [ "$(json_member 18985 127.0.0.1:17986 traffic)" != "None" ] \
   && [ "$(json_member 18985 127.0.0.1:17986 traffic)" != "{}" ]; then
    note ok "JSON already reports a traffic object for the peer"
else
    note fail "JSON already reports a traffic object for the peer"
    ctl 18985 JSON | sed -n '1p'
fi

# 2. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the silence — wait for the SUSPECTED: it carries the frozen
# per-kind counts, each six-long list summing to the totals on
# the same line, with at least one PING sent.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17986" 15; then
    note ok "node 1 suspects the crashed peer"
else
    note fail "node 1 suspects the crashed peer"
    tail -5 "$TMP/n1.log"
fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17986 ' 10; then
    note ok "WATCH streams the SUSPECTED event"
else
    note fail "WATCH streams the SUSPECTED event"
    grep '^EVENT' "$TMP/watch1.out" | tail -5
fi
SUSPECTED_KINDS="$(event_traffic_kinds "$TMP/watch1.out" SUSPECTED)"
SUSPECTED_SENT="$(echo "$SUSPECTED_KINDS" | awk '{print $1}')"
SUSPECTED_RECV="$(echo "$SUSPECTED_KINDS" | awk '{print $2}')"
SUSPECTED_SK="$(echo "$SUSPECTED_KINDS" | awk '{print $3}')"
SUSPECTED_RK="$(echo "$SUSPECTED_KINDS" | awk '{print $4}')"
if [ "$SUSPECTED_SK" != "-" ] \
   && python3 -c "
import sys
sk = [int(x) for x in '$SUSPECTED_SK'.split(',')]
rk = [int(x) for x in '$SUSPECTED_RK'.split(',')]
sys.exit(0 if len(sk) == 6 and len(rk) == 6 and sum(sk) == int('$SUSPECTED_SENT') and sum(rk) == int('$SUSPECTED_RECV') and sk[0] >= 1 else 1)
" 2>/dev/null; then
    note ok "SUSPECTED carries frozen traffic kinds sent [$SUSPECTED_SK] recv [$SUSPECTED_RK] summing to $SUSPECTED_SENT/$SUSPECTED_RECV"
else
    note fail "SUSPECTED carries frozen traffic kinds summing to its totals with a PING sent (got '$SUSPECTED_KINDS')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17986' "$TMP/watch1.out" | tail -n 1
fi

# 3. Wait for node 1 to mark it DEAD: the DEAD carries the frozen
# per-kind counts too, with the sent PING count at least the
# SUSPECTED's — the counts only grow while the peer sits SUSPECT.
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17986" 15; then
    note ok "node 1 marks the crashed peer DEAD"
else
    note fail "node 1 marks the crashed peer DEAD"
    tail -5 "$TMP/n1.log"
fi
DEAD_KINDS="$(event_traffic_kinds "$TMP/watch1.out" DEAD)"
DEAD_SENT="$(echo "$DEAD_KINDS" | awk '{print $1}')"
DEAD_RECV="$(echo "$DEAD_KINDS" | awk '{print $2}')"
DEAD_SK="$(echo "$DEAD_KINDS" | awk '{print $3}')"
DEAD_RK="$(echo "$DEAD_KINDS" | awk '{print $4}')"
SUSPECTED_PING="$(echo "$SUSPECTED_SK" | cut -d, -f1)"
if [ "$DEAD_SK" != "-" ] \
   && python3 -c "
import sys
sk = [int(x) for x in '$DEAD_SK'.split(',')]
rk = [int(x) for x in '$DEAD_RK'.split(',')]
sys.exit(0 if len(sk) == 6 and len(rk) == 6 and sum(sk) == int('$DEAD_SENT') and sum(rk) == int('$DEAD_RECV') and sk[0] >= int('$SUSPECTED_PING') else 1)
" 2>/dev/null; then
    note ok "DEAD carries frozen traffic kinds sent [$DEAD_SK] recv [$DEAD_RK] summing to $DEAD_SENT/$DEAD_RECV, PING sent at least the SUSPECTED's $SUSPECTED_PING"
else
    note fail "DEAD carries frozen traffic kinds summing to its totals with PING sent at least $SUSPECTED_PING (got '$DEAD_KINDS')"
    grep '^EVENT.*DEAD 127.0.0.1:17986' "$TMP/watch1.out" | tail -n 1
fi

# 4. The persisted <data-dir>/events file carries the same DEAD
# line as the WATCH stream did, and a WATCH FROM 0 replay shows
# it too, with the same frozen counts.
if grep -Eq " DEAD 127.0.0.1:17986 [0-9]+ [0-9]+ .* traffic_sent_kinds=\[$DEAD_SK\] traffic_recv_kinds=\[$DEAD_RK\]( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" "$TMP/n1/events"; then
    note ok "persisted events file carries the DEAD line with traffic kinds [$DEAD_SK] [$DEAD_RK]"
else
    note fail "persisted events file carries the DEAD line with traffic kinds [$DEAD_SK] [$DEAD_RK]"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18985" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17986 [0-9]+ [0-9]+ .* traffic_sent_kinds=\[$DEAD_SK\] traffic_recv_kinds=\[$DEAD_RK\]( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the DEAD event with the same frozen traffic kinds"
else
    note fail "replayed WATCH shows the DEAD event with the same frozen traffic kinds"
    grep '^EVENT.*DEAD 127.0.0.1:17986' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_traffic_kinds_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
