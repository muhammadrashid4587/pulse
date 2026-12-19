#!/usr/bin/env bash
# Integration test for relay counters in the event log
# (1.13.0): the per-member relay counters (1.12.0) say how this
# node's relaying about each peer resolved live, but a replayed
# DEAD could not say how much relay load the peer's silence had
# already shed here when the death was recorded. The same three
# counts now ride frozen on every WATCH EVENT line whose member
# has any relay count, after the indirect counters when they
# are present, and in the persisted <data-dir>/events file.
#  1. One node seeded with a dead target, so the target is in
#     its table; blast 40 PING_REQs about that target at it
#     (the 1.12.0 scenario): the first 32 fill the relay table
#     and expire unanswered, the last 8 drop.
#  2. The DEAD event for the target, replayed via WATCH FROM 0,
#     carries the frozen triple forwarded 0, expired 32,
#     dropped 8 — the blast resolved long before the death.
#  3. The persisted events file carries the same DEAD triple.
#  4. Self carries no relay fields on any event.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-relay-event-log-test.XXXXXX")"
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

# event_relay <file> <type> <member-id>: "forwarded expired
# dropped" from the last EVENT line of the given type for the
# member, or "absent" when there is no such line or it carries
# no relay fields.
event_relay() {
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
m = re.search(r' relay_forwarded=(\d+) relay_expired=(\d+)'
              r' relay_dropped=(\d+)', want)
print(" ".join(m.groups()) if m else "absent")
PYEOF
}

# The blaster: 40 PING_REQs at the relay in one burst, all about
# the dead target (127.0.0.1:17953) from a requester that never
# exists (127.0.0.1:17954). The burst takes milliseconds, far
# inside the 200 ms sweep window, so the table cannot drain
# while it lands. The socket is connected first: this sandbox
# blocks unconnected UDP sendto, while a connected socket's
# send goes through.
cat > "$TMP/blast.py" <<'EOF'
import socket

sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.connect(("127.0.0.1", 17950))
for seq in range(1, 41):
    msg = "PING_REQ %d 127.0.0.1:17953 127.0.0.1:17954" % seq
    sock.send(msg.encode())
sock.close()
EOF

mkdir -p "$TMP/n1"

# Ports 17950/18950 (node under test). The dead target is
# 127.0.0.1:17953, where nothing listens; seeded so it sits in
# the table and the per-member relay counts have a member to
# land on. Long retention keeps it there for the whole test;
# default suspect timing still marks it DEAD, and the blast
# resolves (drops at once, expiries inside a second) long
# before that, so the DEAD event freezes the final triple.
(cd "$TMP/n1" && exec "$BIN" --port 17950 --control-port 18950 --seed 127.0.0.1:17953 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18950 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node answers METRICS"
else
    note fail "node answers METRICS"
    tail -5 "$TMP/n1.log"
fi

python3 "$TMP/blast.py"

if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17953" 15; then
    note ok "node marks the dead target DEAD"
else
    note fail "node marks the dead target DEAD"
    tail -5 "$TMP/n1.log"
fi
sleep 1
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18950" WATCH FROM 0 > "$TMP/watch.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch.out" '^EVENT [0-9]+ DEAD 127\.0\.0\.1:17953 ' 10; then
    note ok "WATCH FROM 0 replays the DEAD event"
else
    note fail "WATCH FROM 0 replays the DEAD event"
    grep '^EVENT' "$TMP/watch.out" 2>/dev/null | tail -5
fi

DEAD="$(event_relay "$TMP/watch.out" DEAD 127.0.0.1:17953)"
set -- $DEAD
D_FWD="${1:-}"; D_EXP="${2:-}"; D_DROP="${3:-}"
if [ -n "$D_DROP" ] && [ "$D_FWD" -eq 0 ] && [ "$D_EXP" -eq 32 ] && \
   [ "$D_DROP" -eq 8 ]; then
    note ok "DEAD carries frozen relay triple 0 32 8"
else
    note fail "DEAD relay triple is '${DEAD}' (expected '0 32 8')"
    grep '^EVENT.*DEAD 127.0.0.1:17953' "$TMP/watch.out" | tail -n 1
fi

# The persisted file carries the same DEAD triple, and self
# carries no relay fields anywhere.
if grep -Eq " DEAD 127.0.0.1:17953 [0-9]+ [0-9]+ .* relay_forwarded=0 relay_expired=32 relay_dropped=8 seed_rejoin_pending=[0-9]+\$" "$TMP/n1/events"; then
    note ok "persisted events file carries the DEAD triple 0 32 8"
else
    note fail "persisted events file carries the DEAD triple"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
if grep '^EVENT.*127.0.0.1:17950 ' "$TMP/watch.out" | grep -q 'relay_forwarded='; then
    note fail "self carries no relay fields"
else
    note ok "self carries no relay fields"
fi

echo "test_indirect_relay_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
