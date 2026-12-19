#!/usr/bin/env bash
# Integration test for the gossip-stall alert lifecycle (0.89.0):
# when an ALIVE peer stops sending gossip — no GOSSIP, SYNC or JOIN
# datagram from it for longer than --gossip-stall-ms — the node logs
# one "STALL <id> age=<ms> threshold=<ms>" line and records one
# STALL event on the WATCH stream (and in the persisted events
# file), carrying the last-gossip age as a trailing
# " last_gossip_ms=<ms>"; and when gossip from the peer arrives
# again it logs one "STALLOK <id> age=<ms> threshold=<ms>" line and
# records one STALLOK event carrying the age at the recovery — the
# mirror of QUIET/QUIETOK, completing the gossip-stall alert
# lifecycle. A peer that stops gossiping but keeps answering probes
# is the interesting case — it never gets suspected, so without
# this warning its silence is invisible — and a real pulse-node
# cannot be made to stop gossiping while still answering probes,
# so the peer here is a small Python stand-in: it JOINs the node,
# answers each PING with an ACK at once, and sends a GOSSIP digest
# every 200 ms while a mode file says "gossip" and none while it
# says "quiet". The mode file is the test's only control over the
# peer, so the stalled and gossiping phases are exact. The peer
# starts gossiping and only goes quiet once the WATCH is open: a
# STALL fires on the first silent second, and a WATCH opened after
# it would never see it live (a plain WATCH starts live from the
# latest sequence, it does not replay).
#  1. Node 1 starts with --gossip-stall-ms 1000; the stand-in peer
#     JOINs it while gossiping and the two converge on alive=2,
#     with a WATCH open on node 1.
#  2. The test flips the peer quiet: node 1 logs one STALL line
#     for it and the WATCH stream carries one STALL event with a
#     last_gossip_ms at least the 1000 ms threshold, while the peer
#     is still ALIVE — it keeps answering probes, so no suspicion
#     ever fires.
#  3. The test flips the peer gossiping again: gossip arrives
#     within a few hundred ms, so node 1 logs one STALLOK line
#     for it and the WATCH stream carries one STALLOK event with
#     a last_gossip_ms at or below the threshold, and no SUSPECTED
#     event for the peer appears at all.
#  4. While the peer is stalled its JSON says "gossip_stall":true
#     with a "last_gossip_ms" at least the threshold and METRICS
#     says gossip_stall_peers=1 (PROMETHEUS
#     pulse_gossip_stall_peers 1); once it gossips again the flag
#     reads false and the count reads 0, the STALLOK line and
#     event each fired exactly once, and the persisted
#     <data-dir>/events file and a WATCH FROM 0 replay carry the
#     same STALL and STALLOK lines.
#  5. Flipping the peer quiet again and gossiping again logs and
#     streams a second STALL and a second STALLOK, so the
#     recovery re-arms with the next stalled episode instead of
#     firing once ever.
# The watcher runs under stdbuf -o0: pulse-ctl's stdout is
# block-buffered to a file, so without it the streamed lines would
# sit in the buffer and the test's polling would see nothing.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d /tmp/pulse-gossipstall-test.XXXXXX)"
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

# wait_count <logfile> <pattern> <count> <timeout-seconds>: wait
# until the pattern has matched exactly <count> times — for a
# second episode, where a plain wait_for would match the first
# episode's line at once.
wait_count() {
    local log="$1" pat="$2" want="$3" timeout="$4" i
    for i in $(seq 1 $((timeout * 5))); do
        if [ "$(grep -c "$pat" "$log" 2>/dev/null)" = "$want" ]; then
            return 0
        fi
        sleep 0.2
    done
    return 1
}

# ctl <control-port> <command...>: run pulse-ctl against a node.
ctl() {
    local port="$1"; shift
    "$CTL" "127.0.0.1:$port" "$@"
}

# json_member <control-port> <member-id> <field>: print the
# member's field as JSON, parsed from the live JSON reply.
json_member() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json, sys
obj = json.load(sys.stdin)
for m in obj['members']:
    if m['id'] == '$2':
        print(json.dumps(m.get('$3')))
        break
"
}

# event_gossip_age <file> <pattern>: print the last_gossip_ms of
# the first EVENT line in the file matching the pattern.
event_gossip_age() {
    grep -E "$2" "$1" | head -n 1 | grep -o 'last_gossip_ms=[0-9]*' | cut -d= -f2
}

mkdir -p "$TMP/n1"

# The stand-in gossiping peer: a UDP speaker that JOINs the node,
# answers each PING with an ACK at once, and sends a one-entry
# GOSSIP digest about itself every 200 ms while the mode file says
# "gossip" — and none at all while it says "quiet". It re-JOINs
# every 2 s so a lost first JOIN cannot strand it. Two sockets,
# like pulse-node itself: this sandbox refuses sendto() on a
# socket that was never connect()ed, and a connected socket only
# receives from its peer — but the node's PINGs arrive from its
# send socket's ephemeral port, not its listen port. So one
# connected socket only sends (JOIN/ACK/GOSSIP) and one bound
# socket only receives (PING). The node identifies the sender by
# the id in the message, never by the datagram source port, so the
# ACK's ephemeral source port is irrelevant.
cat > "$TMP/gossip_peer.py" <<'EOF'
import socket, sys, time

port = int(sys.argv[1])
node = ("127.0.0.1", int(sys.argv[2]))
mode_file = sys.argv[3]
peer_id = "127.0.0.1:%d" % port
send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
send_sock.connect(node)
recv_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
recv_sock.bind(("127.0.0.1", port))
recv_sock.settimeout(0.05)

def gossiping():
    try:
        with open(mode_file) as f:
            return f.read().strip() == "gossip"
    except Exception:
        return False

def send_join():
    send_sock.send(("JOIN %s 1" % peer_id).encode())

def send_gossip():
    send_sock.send(("GOSSIP %s 1 1 %s:1:A" % (peer_id, peer_id)).encode())

send_join()
last_join = time.time()
last_gossip = time.time()
while True:
    try:
        data, _ = recv_sock.recvfrom(4096)
    except socket.timeout:
        pass
    else:
        parts = data.decode(errors="ignore").split()
        if len(parts) >= 4 and parts[0] == "PING":
            seq = parts[1]
            send_sock.send(("ACK %s %s 1" % (seq, peer_id)).encode())
    if time.time() - last_join >= 2.0:
        # Re-JOIN only while gossiping: a JOIN counts as gossip
        # received, so re-JOINing while quiet would reset the
        # node's last-gossip age and end the stall the test is
        # measuring — a real peer re-JOINs only at startup, never
        # on a schedule, so a quiet peer sends nothing at all.
        if gossiping():
            send_join()
        last_join = time.time()
    if gossiping() and time.time() - last_gossip >= 0.2:
        send_gossip()
        last_gossip = time.time()
EOF

# Ports 17347 (node) and 17348 (stand-in peer) for gossip, 18347
# for control, so this test never clashes with the other suites.
# The peer starts gossiping: it only goes quiet once the WATCH is
# open, so the STALL event streams live.
echo gossip > "$TMP/mode"

(cd "$TMP/n1" && exec "$BIN" --port 17347 --control-port 18347 --gossip-stall-ms 1000 --data-dir "$TMP/n1" > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
sleep 0.2
(python3 "$TMP/gossip_peer.py" 17348 17347 "$TMP/mode" > "$TMP/peer.log" 2>&1 & echo $! > "$TMP/peer.pid")

# 1. The node and the stand-in peer converge on alive=2 while the
# peer is still gossiping, so no STALL can fire before the WATCH
# opens.
if wait_for "$TMP/n1.log" "STATUS alive=2" 10; then
    note ok "node and stand-in peer converge on alive=2"
else
    note fail "node and stand-in peer converge on alive=2"
    tail -5 "$TMP/n1.log"
fi

# Open the WATCH on node 1 in the background: it stays open for
# the whole test (timeout 120 s bounds it if the test hangs).
(timeout 120 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18347" WATCH > "$TMP/watch1.out" 2>&1 & echo $! > "$TMP/watch.pid")

if wait_for "$TMP/watch1.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch1.out" 2>/dev/null
fi

# 2. Flip the peer quiet (no more GOSSIP, still ACKing probes): the
# last-gossip age climbs past the 1000 ms threshold within a
# couple of seconds, while the peer is still ALIVE — it answers
# every probe, so no suspicion ever fires.
echo quiet > "$TMP/mode"

if wait_for "$TMP/n1.log" 'STALL 127\.0\.0\.1:17348 age=[0-9]+ms threshold=1000ms' 10; then
    note ok "node 1 logs a STALL line for the quiet peer"
else
    note fail "node 1 logs a STALL line for the quiet peer"
    tail -5 "$TMP/n1.log"
fi

if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ STALL 127\.0\.0\.1:17348 [0-9]+ [0-9]+ .* last_gossip_ms=[0-9]+( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams a STALL event with a last_gossip_ms"
else
    note fail "WATCH streams a STALL event with a last_gossip_ms"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null
fi

# The STALL age is the age that crossed the threshold: above 1000.
STALL_AGE="$(event_gossip_age "$TMP/watch1.out" '^EVENT [0-9]+ STALL 127\.0\.0\.1:17348 ')"
if [ -n "$STALL_AGE" ] && python3 -c "exit(0 if int('$STALL_AGE') > 1000 else 1)" 2>/dev/null; then
    note ok "STALL event last_gossip_ms is above the threshold ($STALL_AGE ms)"
else
    note fail "STALL event last_gossip_ms is above the threshold (got '$STALL_AGE')"
fi

# While the peer is stalled its JSON flag reads true and its
# last_gossip_ms is at least the threshold, and METRICS counts
# one stalled peer, and PROMETHEUS agrees.
if [ "$(json_member 18347 127.0.0.1:17348 gossip_stall)" = "true" ]; then
    note ok "JSON flags the peer gossip-stalled while it sends no gossip"
else
    note fail "JSON flags the peer gossip-stalled while it sends no gossip"
    ctl 18347 JSON | sed -n '1p'
fi

STALL_JSON_AGE="$(json_member 18347 127.0.0.1:17348 last_gossip_ms)"
if [ -n "$STALL_JSON_AGE" ] && [ "$STALL_JSON_AGE" != "null" ] && python3 -c "exit(0 if int('$STALL_JSON_AGE') >= 1000 else 1)" 2>/dev/null; then
    note ok "JSON last_gossip_ms is at least the threshold while stalled ($STALL_JSON_AGE ms)"
else
    note fail "JSON last_gossip_ms is at least the threshold while stalled (got '$STALL_JSON_AGE')"
fi

if ctl 18347 METRICS | grep -q "gossip_stall_peers=1"; then
    note ok "METRICS reports gossip_stall_peers=1 while the peer is stalled"
else
    note fail "METRICS reports gossip_stall_peers=1 while the peer is stalled"
    ctl 18347 METRICS
fi

if ctl 18347 PROMETHEUS | grep -q "^pulse_gossip_stall_peers 1$"; then
    note ok "PROMETHEUS reports pulse_gossip_stall_peers 1 while the peer is stalled"
else
    note fail "PROMETHEUS reports pulse_gossip_stall_peers 1 while the peer is stalled"
    ctl 18347 PROMETHEUS | grep stall
fi

# 3. Flip the peer gossiping again: a GOSSIP arrives within a few
# hundred ms, the age drops back below the threshold, and the
# recovery fires while the peer is still ALIVE.
echo gossip > "$TMP/mode"

if wait_for "$TMP/n1.log" 'STALLOK 127\.0\.0\.1:17348 age=[0-9]+ms threshold=1000ms' 10; then
    note ok "node 1 logs a STALLOK line once the peer gossips again"
else
    note fail "node 1 logs a STALLOK line once the peer gossips again"
    tail -5 "$TMP/n1.log"
fi

if wait_for "$TMP/watch1.out" '^EVENT [0-9]+ STALLOK 127\.0\.0\.1:17348 [0-9]+ [0-9]+ .* last_gossip_ms=[0-9]+( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?$' 10; then
    note ok "WATCH streams a STALLOK event with a last_gossip_ms"
else
    note fail "WATCH streams a STALLOK event with a last_gossip_ms"
    grep '^EVENT' "$TMP/watch1.out" 2>/dev/null
fi

# The STALLOK age is the age at the recovery: at or below 1000.
STALLOK_AGE="$(event_gossip_age "$TMP/watch1.out" '^EVENT [0-9]+ STALLOK 127\.0\.0\.1:17348 ')"
if [ -n "$STALLOK_AGE" ] && python3 -c "exit(0 if 0 <= int('$STALLOK_AGE') <= 1000 else 1)" 2>/dev/null; then
    note ok "STALLOK event last_gossip_ms is at or below the threshold ($STALLOK_AGE ms)"
else
    note fail "STALLOK event last_gossip_ms is at or below the threshold (got '$STALLOK_AGE')"
fi

# The peer was never suspected: the recovery landed while it was
# still ALIVE, not on the way back from SUSPECT.
if ! grep -q '^EVENT [0-9]* SUSPECTED 127\.0\.0\.1:17348 ' "$TMP/watch1.out"; then
    note ok "no SUSPECTED event for the peer before the STALLOK"
else
    note fail "no SUSPECTED event for the peer before the STALLOK"
    grep '^EVENT.*SUSPECTED' "$TMP/watch1.out" 2>/dev/null
fi

# 4. While the peer gossips its JSON flag reads false and METRICS
# counts zero stalled peers, and the STALLOK fired exactly once.
if [ "$(json_member 18347 127.0.0.1:17348 gossip_stall)" = "false" ]; then
    note ok "JSON clears the gossip-stall flag once the peer gossips again"
else
    note fail "JSON clears the gossip-stall flag once the peer gossips again"
    ctl 18347 JSON | sed -n '1p'
fi

if ctl 18347 METRICS | grep -q "gossip_stall_peers=0"; then
    note ok "METRICS reports gossip_stall_peers=0 once the peer gossips again"
else
    note fail "METRICS reports gossip_stall_peers=0 once the peer gossips again"
    ctl 18347 METRICS
fi

if [ "$(grep -c ' STALLOK 127\.0\.0\.1:17348 ' "$TMP/n1.log")" = "1" ]; then
    note ok "the STALLOK line fired exactly once for the episode"
else
    note fail "the STALLOK line fired exactly once for the episode"
    grep ' STALLOK ' "$TMP/n1.log"
fi

if [ "$(grep -c '^EVENT [0-9]* STALLOK 127\.0\.0\.1:17348 ' "$TMP/watch1.out")" = "1" ]; then
    note ok "the STALLOK event fired exactly once for the episode"
else
    note fail "the STALLOK event fired exactly once for the episode"
    grep '^EVENT.*STALLOK' "$TMP/watch1.out" 2>/dev/null
fi

# The persisted event log carries the same STALL and STALLOK lines
# as the WATCH stream did: the warning and the recovery survive a
# restart and a replay.
if wait_for "$TMP/n1/events" "^[0-9]+ STALL 127\\.0\\.0\\.1:17348 [0-9]+ [0-9]+ .* last_gossip_ms=$STALL_AGE( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "persisted events file carries the same STALL line ($STALL_AGE ms)"
else
    note fail "persisted events file carries the same STALL line ($STALL_AGE ms)"
    cat "$TMP/n1/events" 2>/dev/null
fi

if wait_for "$TMP/n1/events" "^[0-9]+ STALLOK 127\\.0\\.0\\.1:17348 [0-9]+ [0-9]+ .* last_gossip_ms=$STALLOK_AGE( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "persisted events file carries the same STALLOK line ($STALLOK_AGE ms)"
else
    note fail "persisted events file carries the same STALLOK line ($STALLOK_AGE ms)"
    cat "$TMP/n1/events" 2>/dev/null
fi

# A replay from the start shows the STALL and STALLOK events too.
(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18347" WATCH FROM 0 > "$TMP/watch2.out" 2>&1 & echo $! > "$TMP/watch2.pid")
if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ STALL 127\\.0\\.0\\.1:17348 [0-9]+ [0-9]+ .* last_gossip_ms=$STALL_AGE( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the STALL event with the same age"
else
    note fail "replayed WATCH shows the STALL event with the same age"
    grep '^EVENT' "$TMP/watch2.out" 2>/dev/null
fi

if wait_for "$TMP/watch2.out" "^EVENT [0-9]+ STALLOK 127\\.0\\.0\\.1:17348 [0-9]+ [0-9]+ .* last_gossip_ms=$STALLOK_AGE( rtt_ms=[0-9]+ rtt_max_ms=[0-9]+)?( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9.]+ [0-9.]+ [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9,]+\] traffic_recv_kinds=\[[0-9,]+\])?( probe_rate_hist_list=\[\[[^ ]+\]\])?( source=[a-z-]+)?( meta=[A-Za-z0-9._=,-]+)?( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?( seed_rejoin_pending=[0-9]+)?\$" 10; then
    note ok "replayed WATCH shows the STALLOK event with the same age"
else
    note fail "replayed WATCH shows the STALLOK event with the same age"
    grep '^EVENT' "$TMP/watch2.out" 2>/dev/null
fi

# 5. A second stalled episode re-arms the warning and the recovery:
# flip the peer quiet again, wait for a second STALL, flip it
# gossiping, and wait for a second STALLOK — one per episode, not
# once ever.
echo quiet > "$TMP/mode"

if wait_count "$TMP/n1.log" ' STALL 127\.0\.0\.1:17348 ' 2 15; then
    note ok "a second stalled episode logs a second STALL line"
else
    note fail "a second stalled episode logs a second STALL line"
    grep ' STALL ' "$TMP/n1.log"
fi

echo gossip > "$TMP/mode"

if wait_count "$TMP/n1.log" ' STALLOK 127\.0\.0\.1:17348 ' 2 10; then
    note ok "a second stalled episode logs a second STALLOK line"
else
    note fail "a second stalled episode logs a second STALLOK line"
    grep ' STALLOK ' "$TMP/n1.log"
fi

if wait_count "$TMP/watch1.out" '^EVENT [0-9]* STALLOK 127\.0\.0\.1:17348 ' 2 10; then
    note ok "a second stalled episode streams a second STALLOK event"
else
    note fail "a second stalled episode streams a second STALLOK event"
    grep '^EVENT.*STALLOK' "$TMP/watch1.out" 2>/dev/null
fi

echo "test_gossip_stall: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
