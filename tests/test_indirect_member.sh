#!/usr/bin/env bash
# Integration test for per-member indirect-probe counters (1.10.0):
# the four global requester-side counters (indirect_requested
# 1.6.0, indirect_answered 1.7.0, indirect_unanswered 1.8.0,
# indirect_relayless 1.9.0) say how this node's escalations
# resolved in total, but not which peer they were about — in a
# cluster with two flaky peers the global ledger cannot say which
# one keeps needing relays. The same four counts now ride per
# target member: one "INDIRECT <id> <requested> <answered>
# <unanswered> <relayless>" line in METRICS, the four fields per
# member in JSON, and labelled pulse_member_indirect_*_total
# counters in PROMETHEUS.
#  1. One live node seeded only with a dead target (the 1.9.0
#     relay-less scenario): every escalation about the target
#     expires with no relay to ask.
#  2. The target's INDIRECT line reads requested 0, answered 0,
#     unanswered 0, relayless >= 2, and self has no INDIRECT line.
#  3. The per-member relayless agrees with the global
#     indirect_relayless (never ahead of it, and the global never
#     ahead by more than the escalations in flight between reads
#     — here the target is the only member escalated about, so
#     the two count the same expiries).
#  4. JSON's member fields and the PROMETHEUS labelled counter
#     agree with the METRICS line the same way.
#  5. Cluster indirect-probe-counts histograms (1.41.0): the
#     one non-self member buckets at <=0 requested / answered /
#     unanswered and above 0 relayless on JSON (indirect_*_hist),
#     METRICS (INDIRECT*HIST) and PROMETHEUS
#     (pulse_indirect_* histograms).
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "$HOME/tmp/pulse-indirect-member-test.XXXXXX")"
PASS=0
FAIL=0

cleanup() {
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

ctl() {
    local port="$1"; shift
    "$CTL" "127.0.0.1:$port" "$@"
}

mkdir -p "$TMP/n1"

# Port 17924/18924 (node 1, under test). The dead target is
# 127.0.0.1:17925, where nothing listens; it is the node's only
# peer, so no relay is ever available and every escalation about
# it is relay-less. Long suspect timeout / retention keep the
# target in the table being probed for the whole test.
(cd "$TMP/n1" && exec "$BIN" --port 17924 --control-port 18924 --seed 127.0.0.1:17925 --suspect-timeout-ms 120000 --dead-retention 300 > "$TMP/n1.log" 2>&1 & echo $! > "$TMP/n1.pid")
UP=""
for _ in $(seq 1 50); do
    UP="$(ctl 18924 METRICS 2>/dev/null | head -1)"
    case "$UP" in METRICS*) break;; esac
    sleep 0.2
done
if [ "${UP#METRICS}" != "$UP" ]; then
    note ok "node 1 answers METRICS"
else
    note fail "node 1 answers METRICS"
    tail -5 "$TMP/n1.log"
fi

sleep 6

# One METRICS reply carries both the global counter and the
# per-member line, so this comparison is exact, not racy.
REPLY="$(ctl 18924 METRICS)"
GLOBAL="$(printf '%s\n' "$REPLY" | sed -n 's/.*indirect_relayless=\([0-9]*\).*/\1/p' | head -1)"
LINE="$(printf '%s\n' "$REPLY" | sed -n 's/^INDIRECT 127\.0\.0\.1:17925 \([0-9]*\) \([0-9]*\) \([0-9]*\) \([0-9]*\)$/\1 \2 \3 \4/p')"
set -- $LINE
REQ="${1:-}"; ANS="${2:-}"; UNANS="${3:-}"; RELAYLESS="${4:-}"
if [ -n "$RELAYLESS" ] && [ "$REQ" -eq 0 ] && [ "$ANS" -eq 0 ] && \
   [ "$UNANS" -eq 0 ] && [ "$RELAYLESS" -ge 2 ]; then
    note ok "INDIRECT line for the dead target is 0 0 0 $RELAYLESS (relay-less only)"
else
    note fail "INDIRECT line for the dead target is '${LINE:-missing}' (expected '0 0 0 N', N >= 2)"
    printf '%s\n' "$REPLY"
fi
if [ -n "$GLOBAL" ] && [ -n "$RELAYLESS" ] && [ "$GLOBAL" -eq "$RELAYLESS" ]; then
    note ok "per-member relayless $RELAYLESS equals global indirect_relayless in the same reply"
else
    note fail "per-member relayless ${RELAYLESS:-?} vs global ${GLOBAL:-?} in the same reply"
fi
if printf '%s\n' "$REPLY" | grep -q '^INDIRECT 127\.0\.0\.1:17924 '; then
    note fail "self has no INDIRECT line"
else
    note ok "self has no INDIRECT line"
fi

# JSON member fields and the Prometheus labelled counter, read a
# moment later: both still climbing, so >= the METRICS value.
J_RELAYLESS="$(ctl 18924 JSON | sed -n '1p' | python3 -c "
import json, sys
d = json.load(sys.stdin)
m = [x for x in d['members'] if x['id'] == '127.0.0.1:17925'][0]
assert m['indirect_requested'] == 0 and m['indirect_answered'] == 0 \
    and m['indirect_unanswered'] == 0, m
print(m['indirect_relayless'])
")"
P_RELAYLESS="$(ctl 18924 PROMETHEUS | sed -n 's/^pulse_member_indirect_relayless_total{member="127\.0\.0\.1:17925"} \([0-9]*\)$/\1/p')"
if [ -n "$J_RELAYLESS" ] && [ "$J_RELAYLESS" -ge "$RELAYLESS" ] && \
   [ -n "$P_RELAYLESS" ] && [ "$P_RELAYLESS" -ge "$RELAYLESS" ]; then
    note ok "per-member relayless agrees across surfaces: METRICS $RELAYLESS, JSON $J_RELAYLESS, PROMETHEUS $P_RELAYLESS"
else
    note fail "per-member relayless across surfaces (METRICS ${RELAYLESS:-?}, JSON ${J_RELAYLESS:-?}, PROMETHEUS ${P_RELAYLESS:-?})"
fi

# Cluster indirect-probe-counts histograms (1.41.0): one
# non-self member, never requested/answered/unanswered, relayless
# climbing -- requested/answered/unanswered shapes sit at <=0,
# relayless above 0, members 1 everywhere.
IH_JSON="$(ctl 18924 JSON | sed -n '1p' | python3 -c "
import json, sys
m = json.load(sys.stdin)['metrics']
out = []
for k in ('indirect_requested_hist', 'indirect_answered_hist',
          'indirect_unanswered_hist', 'indirect_relayless_hist'):
    g = m[k]
    out.append('%d %d %d' % (g['members'], sum(g['hist']), g['hist'][0]))
print(' '.join(out))
")"
IH_METRICS="$(ctl 18924 METRICS | grep -E '^INDIRECT(REQUESTED|ANSWERED|UNANSWERED|RELAYLESS)HIST ' | tr '\n' ' ')"
IH_PROM="$(ctl 18924 PROMETHEUS)"
if [ "$IH_JSON" = "1 1 1 1 1 1 1 1 1 1 1 0" ] \
   && echo "$IH_METRICS" | grep -Eq '^INDIRECTREQUESTEDHIST \[1(,[0-9]+){5}\] 1 INDIRECTANSWEREDHIST \[1(,[0-9]+){5}\] 1 INDIRECTUNANSWEREDHIST \[1(,[0-9]+){5}\] 1 INDIRECTRELAYLESSHIST \[0(,[0-9]+){5}\] 1 $' \
   && printf '%s\n' "$IH_PROM" | grep -q '^# TYPE pulse_indirect_requested histogram$' \
   && printf '%s\n' "$IH_PROM" | grep -q '^pulse_indirect_requested_bucket{le="0"} 1$' \
   && printf '%s\n' "$IH_PROM" | grep -q '^pulse_indirect_relayless_bucket{le="0"} 0$' \
   && printf '%s\n' "$IH_PROM" | grep -q '^pulse_indirect_relayless_count 1$'; then
    note ok "cluster indirect-probe-counts histograms count the relay-less target on all surfaces ($IH_METRICS)"
else
    note fail "cluster indirect-probe-counts histograms (json '$IH_JSON', metrics '$IH_METRICS')"
fi

echo "test_indirect_member: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
