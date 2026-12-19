#!/usr/bin/env bash
# Integration test for snapshot counters (1.15.0, RTT/detect
# 1.16.0, phi/probe-rate 1.17.0, per-kind traffic 1.18.0,
# suspect-age/histories 1.19.0, last-gossip age 1.20.0,
# member metadata 1.21.0, phi-history list 1.22.0,
# probe-rate-history list 1.23.0): a WATCH
# SNAPSHOT line carries the member's live counters as trailing
# key=value fields after the source — phi (phi mode only),
# probes_sent/probes_answered, probe_rate,
# rtt_mean_ms, flaps_10m/flap_count, traffic_sent/traffic_recv
# totals, rtt_hist, probe_rate_hist (latest/min/samples),
# last_gossip_ms, rtt_ms/rtt_max_ms, detect/suspect-dead last
# and aggregates, phi_hist (phi mode only),
# traffic_sent_kinds/traffic_recv_kinds
# (PING/ACK/PING_REQ/JOIN/GOSSIP/SYNC, summing to the totals),
# phi_hist_list=[[age_ms,phi],...] (phi mode only),
# probe_rate_hist_list=[[age_ms,rate],...] (after a sampled
# probe cycle), meta=<k=v,k=v> (the member's annotations, self included),
# indirect_*, relay_* and seed_rejoins, each
# group only when it
# has something to report, in the same names and order the EVENT
# log freezes them in — so a watcher connecting mid-incident sees
# the counts behind the current table without a second poll.
#  1. Two nodes converge from one shared --peer-file; after a
#     second of probing/gossip, a WATCH on node 1 snapshots the
#     peer with probe counts (sent >= answered >= 1) and traffic
#     totals (both >= 1), its live probe_rate in [0,1] with no
#     phi=/phi_hist/phi_hist_list/suspect_ms (phi-accrual off,
#     peer ALIVE),
#     its probe_rate_hist summary, and its live RTT (mean, histogram
#     summing to probes_answered, last <= max; no detect fields,
#     never suspected) and its gossiped annotations as
#     meta=role=worker,zone=us-east-1 after the traffic kinds,
#     while self's SNAPSHOT carries only its own
#     meta=role=gateway and no counters at all.
#  2. PEERS on the same node keeps the plain shape too: counters
#     ride only on the snapshot, taken once at stream open.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-snapshot-counters-test.XXXXXX")"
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
# Ports 17471-17472 (gossip) and 18471-18472 (control).
cat > "$TMP/peers" <<'EOF'
127.0.0.1:17471
127.0.0.1:17472
EOF

(cd "$TMP/n1" && exec "$BIN" --port 17471 --peer-file "$TMP/peers" --control-port 18471 --dead-retention 120 --meta role=gateway > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
(cd "$TMP/n2" && exec "$BIN" --port 17472 --peer-file "$TMP/peers" --control-port 18472 --dead-retention 120 --meta role=worker --meta zone=us-east-1 > "$TMP/n2.log" 2>&1 & echo $! > "$TMP/n2.pid")

if wait_for "$TMP/n1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/n2.log" "STATUS alive=2" 10; then
    note ok "2 nodes converge from the peer file"
else
    note fail "2 nodes converge from the peer file"
    for f in n1 n2; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi
sleep 1
# Member metadata (1.21.0): wait until node 1 has learned the
# peer's annotations via gossip before snapshotting.
for _ in $(seq 1 25); do
    if "$CTL" 127.0.0.1:18471 MEMBERS 2>/dev/null | grep -q 'role=worker,zone=us-east-1'; then break; fi
    sleep 0.2
done

(timeout 30 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18471" WATCH > "$TMP/watch.out" 2>&1 & echo $! > "$TMP/watch.pid")
if wait_for "$TMP/watch.out" "^END seed_rejoin_pending=[0-9]+$" 10; then
    note ok "WATCH opens with snapshot and END"
else
    note fail "WATCH opens with snapshot and END"
    cat "$TMP/watch.out" 2>/dev/null
fi

peer_line="$(grep -E '^SNAPSHOT 127\.0\.0\.1:17472 ' "$TMP/watch.out" | head -n 1)"
if printf '%s' "$peer_line" | grep -Eq '^SNAPSHOT 127\.0\.0\.1:17472 1 ALIVE [0-9]+ peer-file probes_sent=[0-9]+ probes_answered=[0-9]+ probe_rate=[0-9]+\.[0-9][0-9]( suspect_ms=[0-9]+)? rtt_mean_ms=[0-9]+( flaps_10m=[0-9]+ flap_count=[0-9]+)? traffic_sent=[0-9]+ traffic_recv=[0-9]+ rtt_hist=\[[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+\] probe_rate_hist=[0-9]+\.[0-9][0-9] [0-9]+\.[0-9][0-9] [0-9]+( probe_rate_hist_buckets=\[[0-9,]+\])? last_gossip_ms=[0-9]+ rtt_ms=[0-9]+ rtt_max_ms=[0-9]+( detect_ms=[0-9]+)?( suspect_dead_ms=[0-9]+)?( detect_mean_ms=[0-9]+ detect_max_ms=[0-9]+ detect_samples=[0-9]+( detect_hist=\[[0-9,]+\])?)?( suspect_dead_mean_ms=[0-9]+ suspect_dead_max_ms=[0-9]+ suspect_dead_samples=[0-9]+( suspect_dead_hist=\[[0-9,]+\])?)?( refute_ms=[0-9]+ refute_mean_ms=[0-9]+ refute_max_ms=[0-9]+ refute_samples=[0-9]+ refute_hist=\[[0-9,]+\])?( phi_hist=[0-9]+\.[0-9][0-9] [0-9]+\.[0-9][0-9] [0-9]+)?( phi_hist_buckets=\[[0-9,]+\])?( traffic_sent_kinds=\[[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+\] traffic_recv_kinds=\[[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+,[0-9]+\])?( phi_hist_list=\[\[[^ ]+\]\])?( probe_rate_hist_list=\[\[[^ ]+\]\])? meta=role=worker,zone=us-east-1( indirect_requested=[0-9]+ indirect_answered=[0-9]+ indirect_unanswered=[0-9]+ indirect_relayless=[0-9]+)?( relay_forwarded=[0-9]+ relay_expired=[0-9]+ relay_dropped=[0-9]+)?( seed_rejoins=[0-9]+( seed_rejoin_failures=[0-9]+)?( seed_rejoin_backoff_ms=[0-9]+)?( seed_last_rejoin_ms=[0-9]+)?( seed_last_rejoin_age_ms=[0-9]+)?( seed_rejoin_next_due_ms=[0-9]+( seed_rejoin_next_due_in_ms=[0-9]+)?)?)?$'; then
    note ok "peer SNAPSHOT carries probe, RTT and traffic counters"
else
    note fail "peer SNAPSHOT carries probe, RTT and traffic counters (got '$peer_line')"
fi

sent="$(printf '%s' "$peer_line" | sed -n 's/.* probes_sent=\([0-9]*\).*/\1/p')"
ans="$(printf '%s' "$peer_line" | sed -n 's/.* probes_answered=\([0-9]*\).*/\1/p')"
tsent="$(printf '%s' "$peer_line" | sed -n 's/.* traffic_sent=\([0-9]*\).*/\1/p')"
trecv="$(printf '%s' "$peer_line" | sed -n 's/.* traffic_recv=\([0-9]*\).*/\1/p')"
rtt_mean="$(printf '%s' "$peer_line" | sed -n 's/.* rtt_mean_ms=\([0-9]*\).*/\1/p')"
rtt_last="$(printf '%s' "$peer_line" | sed -n 's/.* rtt_ms=\([0-9]*\).*/\1/p')"
rtt_max="$(printf '%s' "$peer_line" | sed -n 's/.* rtt_max_ms=\([0-9]*\).*/\1/p')"
rtt_hist="$(printf '%s' "$peer_line" | sed -n 's/.* rtt_hist=\[\([0-9,]*\)\].*/\1/p')"
probe_rate="$(printf '%s' "$peer_line" | sed -n 's/.* probe_rate=\([0-9.]*\).*/\1/p')"
prh_latest="$(printf '%s' "$peer_line" | sed -n 's/.* probe_rate_hist=\([0-9.]*\) [0-9.]* [0-9]*.*/\1/p')"
prh_min="$(printf '%s' "$peer_line" | sed -n 's/.* probe_rate_hist=[0-9.]* \([0-9.]*\) [0-9]*.*/\1/p')"
prh_samples="$(printf '%s' "$peer_line" | sed -n 's/.* probe_rate_hist=[0-9.]* [0-9.]* \([0-9]*\).*/\1/p')"
last_gossip="$(printf '%s' "$peer_line" | sed -n 's/.* last_gossip_ms=\([0-9]*\).*/\1/p')"
sent_kinds="$(printf '%s' "$peer_line" | sed -n 's/.* traffic_sent_kinds=\[\([0-9,]*\)\].*/\1/p')"
recv_kinds="$(printf '%s' "$peer_line" | sed -n 's/.* traffic_recv_kinds=\[\([0-9,]*\)\].*/\1/p')"
if [ -n "$sent" ] && [ -n "$ans" ] && [ -n "$tsent" ] && [ -n "$trecv" ] \
   && [ -n "$rtt_mean" ] && [ -n "$rtt_last" ] && [ -n "$rtt_max" ] \
   && [ -n "$rtt_hist" ] && [ -n "$probe_rate" ] \
   && [ -n "$prh_latest" ] && [ -n "$prh_min" ] \
   && [ -n "$prh_samples" ] && [ -n "$last_gossip" ] \
   && [ -n "$sent_kinds" ] && [ -n "$recv_kinds" ] \
   && printf '%s' "$peer_line" | grep -Eq ' probe_rate_hist_list=\[\[[0-9]+,[0-9]+\.[0-9][0-9](\],\[[0-9]+,[0-9]+\.[0-9][0-9])*\]\] meta=' \
   && ! printf '%s' "$peer_line" | grep -q ' phi=\|phi_hist=\|phi_hist_list=\|suspect_ms=\|detect_\|suspect_dead_' \
   && python3 -c "exit(0 if int('$sent') >= int('$ans') >= 1 and int('$tsent') >= 1 and int('$trecv') >= 1 and sum(int(x) for x in '$rtt_hist'.split(',')) == int('$ans') and int('$rtt_mean') <= int('$rtt_max') and int('$rtt_last') <= int('$rtt_max') and 0.0 <= float('$probe_rate') <= 1.0 and 0.0 <= float('$prh_min') <= float('$prh_latest') <= 1.0 and int('$prh_samples') >= 1 and int('$last_gossip') >= 0 and len('$sent_kinds'.split(',')) == 6 and len('$recv_kinds'.split(',')) == 6 and sum(int(x) for x in '$sent_kinds'.split(',')) == int('$tsent') and sum(int(x) for x in '$recv_kinds'.split(',')) == int('$trecv') else 1)" 2>/dev/null; then
    note ok "snapshot counters are sane: $sent/$ans probes rate $probe_rate hist $prh_latest/$prh_min/$prh_samples last_gossip ${last_gossip}ms, $tsent/$trecv traffic kinds [$sent_kinds]/[$recv_kinds], rtt mean/last/max $rtt_mean/$rtt_last/$rtt_max hist [$rtt_hist]"
else
    note fail "snapshot counters are sane (sent '$sent' ans '$ans' tsent '$tsent' trecv '$trecv' rtt '$rtt_mean/$rtt_last/$rtt_max' hist '$rtt_hist' line '$peer_line')"
fi

if grep -Eq '^SNAPSHOT 127\.0\.0\.1:17471 1 ALIVE - self meta=role=gateway$' "$TMP/watch.out"; then
    note ok "self SNAPSHOT carries only its meta, no counters"
else
    note fail "self SNAPSHOT carries only its meta, no counters"
    grep '^SNAPSHOT' "$TMP/watch.out" 2>/dev/null
fi

peers_out="$("$CTL" 127.0.0.1:18471 PEERS 2>/dev/null)"
if printf '%s\n' "$peers_out" | grep -Eq '^PEER 127\.0\.0\.1:17472 1 ALIVE [0-9]+ peer-file$' \
   && ! printf '%s\n' "$peers_out" | grep -q 'probes_sent=\|last_gossip_ms=\|phi_hist_list=\|probe_rate_hist_list=\|meta='; then
    note ok "PEERS keeps the plain shape, no counters"
else
    note fail "PEERS keeps the plain shape, no counters"
    printf '%s\n' "$peers_out"
fi

echo "test_snapshot_counters: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
