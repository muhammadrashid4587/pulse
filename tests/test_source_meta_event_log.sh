#!/usr/bin/env bash
# Integration test for member source and metadata in the event
# log (0.99.0): every WATCH EVENT line for a member still in the
# table carries where this node learned it from frozen as
# source=<word> — "self", "seed", "peer-file" or "discovered" —
# and, when the member carries at least one annotation, the
# annotations frozen as meta=<k=v,k=v> — the same provenance and
# pairs JSON reports as "source" and "meta" — so a replayed
# SUSPECTED still shows how this node found the peer and what it
# was tagged with when the suspicion fired, and a replayed DEAD
# still shows the same provenance frozen at the death.
#  1. Three nodes start from one shared --peer-file and converge
#     on alive=3, with a WATCH open on node 1. Node 2 carries
#     --meta role=api --meta zone=us-east-1, node 3 carries no
#     --meta at all: node 1's JSON reads node 2 as
#     source peer-file with meta {"role": "api",
#     "zone": "us-east-1"} and node 3 as source peer-file with
#     meta {} — the annotations arrive over gossip, so the test
#     waits for them before killing anything.
#  2. Kill node 2 with SIGKILL, wait for node 1 to suspect it,
#     then mark it DEAD: the SUSPECTED and the DEAD both carry
#     the frozen source=peer-file and
#     meta=role=api,zone=us-east-1 agreeing with the live JSON
#     values.
#  3. Kill node 3 the same way: its SUSPECTED and DEAD both carry
#     the frozen source=peer-file and no meta field at all —
#     never a fabricated empty one.
#  4. The persisted <data-dir>/events file carries the same DEAD
#     lines for both peers, and a WATCH FROM 0 replay shows them
#     too, with the same frozen source and metadata.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/pulse-source-meta-event-log-test.XXXXXX")"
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

# json_meta <control-port> <member-id>: the member's meta object
# from the live JSON reply, printed with sorted keys, or empty
# when the member is absent.
json_meta() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '$2':
        print(json.dumps(m.get('meta', ''), sort_keys=True))
        break
"
}

# wait_json_meta <control-port> <member-id> <expected>: poll JSON
# until the member's meta object prints as <expected> (sorted
# keys), up to 10 s — the annotations arrive over gossip, so a
# node that just converged may not have learned them yet.
wait_json_meta() {
    local i
    for i in $(seq 1 50); do
        if [ "$(json_meta "$1" "$2")" = "$3" ]; then return 0; fi
        sleep 0.2
    done
    return 1
}

# event_source_meta <file> <type> <member-id>: "source meta" from
# the last EVENT line of the given type for the member, with "-"
# for a field the line does not carry, or "absent" when there is
# no such line at all.
event_source_meta() {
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
sm = re.search(r' source=([A-Za-z-]+)', want)
mm = re.search(r' meta=([A-Za-z0-9._=,-]+)', want)
print((sm.group(1) if sm else "-") + " " +
      (mm.group(1) if mm else "-"))
PYEOF
}

mkdir -p "$TMP/n1" "$TMP/n2" "$TMP/n3"

# Ports 17990/17993/17994 (gossip) and 18990/18993/18994 (control)
# so this test never clashes with the other suites.
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17990
127.0.0.1:17993
127.0.0.1:17994
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17990 --peer-file "$TMP/peers" --control-port 18990 --meta role=watcher --dead-retention 120 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17993 --peer-file "$TMP/peers" --control-port 18993 --meta role=api --meta zone=us-east-1 --dead-retention 120 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")
(cd "$TMP/n3" && exec "$BIN" --port 17994 --peer-file "$TMP/peers" --control-port 18994 --dead-retention 120 > "$TMP/n3.log" 2>&1 & echo $! > "$TMP/n3.pid")

# 1. Three nodes converge from the peer file.
if wait_for "$TMP/n1.log" "STATUS alive=3" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=3" 10 \
   && wait_for "$TMP/n3.log" "STATUS alive=3" 10; then
    note ok "3 nodes converge from the peer file"
else
    note fail "3 nodes converge from the peer file"
    for f in n1 n2 n3; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# Open the WATCH on node 1 in the background: it stays open for
# the whole test so every event is captured live.
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18990" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# Before any crash node 1's JSON reads node 2 as source
# peer-file with its two annotations, and node 3 as source
# peer-file with no annotations — the annotations arrive over
# gossip, so wait for them before killing anything.
if [ "$(json_member 18990 127.0.0.1:17993 source)" = "peer-file" ] \
   && wait_json_meta 18990 127.0.0.1:17993 '{"role": "api", "zone": "us-east-1"}' \
   && [ "$(json_member 18990 127.0.0.1:17994 source)" = "peer-file" ] \
   && wait_json_meta 18990 127.0.0.1:17994 '{}'; then
    note ok "JSON reads node 2 as peer-file with meta role=api,zone=us-east-1 and node 3 as peer-file with no meta"
else
    note fail "JSON reads node 2 as peer-file with meta role=api,zone=us-east-1 and node 3 as peer-file with no meta"
    ctl 18990 JSON | sed -n '1p'
fi

# 2. Kill node 2 with SIGKILL — a crash, not a clean shutdown, so
# it sends no graceful-leave announcement and node 1 has to detect
# the silence through probing — wait for the SUSPECTED: the
# SUSPECTED carries the frozen source and metadata, and the DEAD
# carries the same pair, both agreeing with the live JSON values.
kill -9 "$(cat "$TMP/n2.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17993" 10; then
    note ok "node 1 suspects the crashed peer"
else
    note fail "node 1 suspects the crashed peer"
    tail -5 "$TMP/n1.log"
fi
if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17993 ' 10; then
    note ok "WATCH streams the SUSPECTED event"
else
    note fail "WATCH streams the SUSPECTED event"
    grep '^EVENT' "$TMP/watch1.out" | tail -5
fi
SUSPECTED_SM="$(event_source_meta "$TMP/watch1.out" SUSPECTED 127.0.0.1:17993)"
if [ "$SUSPECTED_SM" = "peer-file role=api,zone=us-east-1" ] \
   && [ "$(json_member 18990 127.0.0.1:17993 source)" = "peer-file" ] \
   && [ "$(json_meta 18990 127.0.0.1:17993)" = '{"role": "api", "zone": "us-east-1"}' ]; then
    note ok "SUSPECTED carries frozen source=peer-file meta=role=api,zone=us-east-1 agreeing with JSON"
else
    note fail "SUSPECTED carries frozen source=peer-file meta=role=api,zone=us-east-1 agreeing with JSON (got '$SUSPECTED_SM')"
    grep '^EVENT.*SUSPECTED 127.0.0.1:17993' "$TMP/watch1.out" | tail -n 1
fi
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17993" 15; then
    note ok "node 1 marks the crashed peer DEAD"
else
    note fail "node 1 marks the crashed peer DEAD"
    tail -5 "$TMP/n1.log"
fi
DEAD_SM="$(event_source_meta "$TMP/watch1.out" DEAD 127.0.0.1:17993)"
if [ "$DEAD_SM" = "peer-file role=api,zone=us-east-1" ] \
   && [ "$(json_member 18990 127.0.0.1:17993 source)" = "peer-file" ] \
   && [ "$(json_meta 18990 127.0.0.1:17993)" = '{"role": "api", "zone": "us-east-1"}' ]; then
    note ok "DEAD carries the same frozen source=peer-file meta=role=api,zone=us-east-1 agreeing with JSON"
else
    note fail "DEAD carries the same frozen source=peer-file meta=role=api,zone=us-east-1 agreeing with JSON (got '$DEAD_SM')"
    grep '^EVENT.*DEAD 127.0.0.1:17993' "$TMP/watch1.out" | tail -n 1
fi

# 3. Kill node 3 the same way: its SUSPECTED and DEAD both carry
# the frozen source and no meta field at all — never a fabricated
# empty one.
kill -9 "$(cat "$TMP/n3.pid")" 2>/dev/null
if wait_for "$TMP/n1.log" "SUSPECT 127.0.0.1:17994" 10 \
   && wait_for "$TMP/watch1.out" '^EVENT [0-9]+ SUSPECTED 127\.0\.0\.1:17994 ' 10; then
    note ok "node 1 suspects the crashed meta-less peer"
else
    note fail "node 1 suspects the crashed meta-less peer"
    tail -5 "$TMP/n1.log"
fi
SUSPECTED_SM3="$(event_source_meta "$TMP/watch1.out" SUSPECTED 127.0.0.1:17994)"
if wait_for "$TMP/n1.log" "DEAD 127.0.0.1:17994" 15; then
    note ok "node 1 marks the meta-less peer DEAD"
else
    note fail "node 1 marks the meta-less peer DEAD"
    tail -5 "$TMP/n1.log"
fi
DEAD_SM3="$(event_source_meta "$TMP/watch1.out" DEAD 127.0.0.1:17994)"
if [ "$SUSPECTED_SM3" = "peer-file -" ] && [ "$DEAD_SM3" = "peer-file -" ]; then
    note ok "SUSPECTED and DEAD for the meta-less peer carry frozen source=peer-file and no meta field"
else
    note fail "SUSPECTED and DEAD for the meta-less peer carry frozen source=peer-file and no meta field (got SUSPECTED '$SUSPECTED_SM3', DEAD '$DEAD_SM3')"
    grep '^EVENT.*127.0.0.1:17994' "$TMP/watch1.out" | tail -n 2
fi

# 4. The persisted <data-dir>/events file carries the same DEAD
# lines for both peers, and a WATCH FROM 0 replay shows them too,
# with the same frozen source and metadata.
if grep -Eq " DEAD 127.0.0.1:17993 [0-9]+ [0-9]+ .* source=peer-file meta=role=api,zone=us-east-1( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" "$TMP/n1/events" \
   && grep ' DEAD 127.0.0.1:17994 ' "$TMP/n1/events" | grep -Eq ' source=peer-file( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$'; then
    note ok "persisted events file carries the DEAD lines with frozen source/meta for node 2 and source only for node 3"
else
    note fail "persisted events file carries the DEAD lines with frozen source/meta for node 2 and source only for node 3"
    grep 'DEAD' "$TMP/n1/events" 2>/dev/null || echo "(no events file)"
fi
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18990" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17993 [0-9]+ [0-9]+ .* source=peer-file meta=role=api,zone=us-east-1( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10 \
   && wait_for "$TMP/watch2.out" "^EVENT [0-9]+ DEAD 127\\.0\\.0\\.1:17994 [0-9]+ [0-9]+ .* source=peer-file( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the DEAD events with the same frozen source and metadata"
else
    note fail "replayed WATCH shows the DEAD events with the same frozen source and metadata"
    grep '^EVENT.*DEAD 127.0.0.1:1799' "$TMP/watch2.out" 2>/dev/null
fi

echo "test_source_meta_event_log: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
