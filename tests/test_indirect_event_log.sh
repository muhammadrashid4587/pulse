#!/usr/bin/env bash
# Integration test for indirect counters in the event log
# (1.11.0): the per-member indirect counters (1.10.0) say how
# this node's escalations about each peer resolved live, but a
# replayed SUSPECTED could not say how many escalations about
# the peer had already failed when the suspicion fired. The
# same four counts now ride frozen on every WATCH EVENT line
# whose member has any indirect count, after the meta field
# when it is present, and in the persisted <data-dir>/events
# file.
#  1. One live node seeded only with a dead target (the 1.9.0
#     relay-less scenario): every escalation about the target
#     expires with no relay to ask, so its counters read
#     requested 0, answered 0, unanswered 0, relayless climbing.
#  2. The SUSPECTED event for the target carries the frozen
#     quad with relayless >= 1 (the expiry that counts it runs
#     before the suspicion is recorded), and the DEAD event
#     carries a relayless at least as large.
#  3. The persisted events file carries the same DEAD quad,
#     and a WATCH FROM 0 replay shows it too.
#  4. Self carries no indirect fields on any event.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/pulse-indirect-event-log-test.XXXXXX")"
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

ctl() {
    local port="$1"; shift
    "$CTL" "127.0.0.1:$port" "$@"
}

# event_indirect <file> <type> <member-id>: "req ans unans
# relayless" from the last EVENT line of the given type for the
# member, or "absent" when there is no such line or it carries
# no indirect fields.
event_indirect() {
    python3 - "$1" "$2" "$3" <<'PYEOF'
import re, sys
want = None
pat = re.compile(r'^EVENT \d+ ' + sys.argv[2] + r' ' +
                 re.escape(sys.argv[3]) + r' ')
for line in open(sys.argv[1]):
    if pat.match(line):
        want = line
if want is None:
    print("absent")
    sys.exit(0)
m = re.search(r' indirect_requested=(\d+) indirect_answered=(\d+)'
              r' indirect_unanswered=(\d+) indirect_relayless=(\d+)',
              want)
print(" ".join(m.groups()) if m else "absent")
PYEOF
}

mkdir -p "$TMP/n1"

# Port 17996/18996 (node 1, under test). The dead target is
# 127.0.0.1:17997, where nothing listens; it is the node's only
# peer, so no relay is ever available. Long retention keeps the
# target in the table for the whole test.
(cd "$TMP/n1" && exec "$BIN" --port 17996 --control-port 18996 --seed 127.0.0.1:17997 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18996 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node 1 answers METRICS"
else
    note fail "node 1 answers METRICS"
    tail -5 "$TMP/n1.log"
fi

# Wait for the target to be suspected and then marked DEAD,
# then replay the whole event log: the replay carries the
# frozen counters exactly as recorded.
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17997" 15; then
    note ok "node 1 marks the dead target DEAD"
else
    note fail "node 1 marks the dead target DEAD"
    tail -5 "$TMP/n1.log"
fi
sleep 1
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18996" WATCH FROM 0 > "$TMP/watch.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17997 ' 10; then
    note ok "WATCH FROM 0 replays the DEAD event"
else
    note fail "WATCH FROM 0 replays the DEAD event"
    grep '^EVENT' "$TMP/watch.out" 2>/dev/null | tail -5
fi

SUSPECTED="$(event_indirect "$TMP/watch.out" SUSPECTED 127.0.0.1:17997)"
DEAD="$(event_indirect "$TMP/watch.out" DEAD 127.0.0.1:17997)"
set -- $SUSPECTED
S_REQ="${1:-}"; S_ANS="${2:-}"; S_UNANS="${3:-}"; S_REL="${4:-}"
set -- $DEAD
D_REQ="${1:-}"; D_ANS="${2:-}"; D_UNANS="${3:-}"; D_REL="${4:-}"
if [ -n "$S_REL" ] && [ "$S_REQ" -eq 0 ] && [ "$S_ANS" -eq 0 ] && \
   [ "$S_UNANS" -eq 0 ] && [ "$S_REL" -ge 1 ]; then
    note ok "SUSPECTED carries frozen indirect quad 0 0 0 $S_REL"
else
    note fail "SUSPECTED indirect quad is '${SUSPECTED}' (expected '0 0 0 N', N >= 1)"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17997' "$TMP/watch.out" | tail -n 1
fi
if [ -n "$D_REL" ] && [ "$D_REQ" -eq 0 ] && [ "$D_ANS" -eq 0 ] && \
   [ "$D_UNANS" -eq 0 ] && [ -n "$S_REL" ] && [ "$D_REL" -ge "$S_REL" ]; then
    note ok "DEAD carries frozen indirect quad 0 0 0 $D_REL, at least the SUSPECTED $S_REL"
else
    note fail "DEAD indirect quad is '${DEAD}' (expected '0 0 0 N', N >= SUSPECTED relayless)"
    grep '^EVENT.*DEAD 127.0.0.1:17997' "$TMP/watch.out" | tail -n 1
fi

# The persisted file carries the same DEAD quad, and self
# carries no indirect fields anywhere.
if grep -Eq " DEAD 127.0.0.1:17997 [0-9]+ [0-9]+ .* indirect_requested=0 indirect_answered=0 indirect_unanswered=0 indirect_relayless=${D_REL:-x} seed_rejoin_pending=[0-9]+\$" "$TMP/n1/events"; then
    note ok "persisted events file carries the DEAD quad 0 0 0 $D_REL"
else
    note fail "persisted events file carries the DEAD quad"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
if grep '^EVENT.*127.0.0.1:17996 ' "$TMP/watch.out" | grep -q 'indirect_requested='; then
    note fail "self carries no indirect fields"
else
    note ok "self carries no indirect fields"
fi

echo "test_indirect_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
