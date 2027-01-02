#!/usr/bin/env bash
# Integration test for the adaptive phi threshold (1.1.0): a node
# started with --phi-adaptive judges each peer against the peer's
# own healthy phi envelope plus a 2.0 margin, instead of the flat
# --phi-threshold floor — so a peer whose heartbeat timing is
# jittery is not false-suspected for routine excursions past the
# floor, while a peer that actually dies is still suspected.
#
# Two separate 2-node clusters, so no gossip crosses between them:
#   Cluster A: observer A1 (--phi-adaptive, floor 0.3) + peer C1.
#   Cluster B: observer B1 (plain, floor 0.3) + peer C2.
# The peers run a jittery probe interval (250 ms +/-90%), so their
# heartbeat gaps to the observer routinely push phi past the 0.3
# floor while the peer is alive and answering — the exact false
# suspicion the adaptive threshold exists to prevent.
#  1. --phi-adaptive without --phi-accrual is a clean startup error.
#  2. Both clusters converge on alive=2; A1's START line reports
#     adaptive=on and B1's does not.
#  3. A1's JSON reports C1's effective threshold above the 0.3 floor
#     (the envelope was learned from C1's routine excursions), while
#     B1's JSON reports null for C2 (no adaptation, no field).
#  4. Over ~25 s of jittery operation B1 false-suspects C2 at least
#     once, while A1 never suspects C1.
#  5. Killing C1 outright is still detected by A1: SUSPECT (with a
#     phi) then DEAD within 10 s — adaptation delays a real
#     suspicion by a cycle or two at most, it never suppresses it.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
CTL="$ROOT/pulse-ctl"
TMP="$(mktemp -d "${TMPDIR:-$HOME/tmp}/pulse-phi-adaptive-test.XXXXXX")"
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

# wait_for <logfile> <pattern> <timeout-seconds>
wait_for() {
    local log="$1" pat="$2" timeout="$3" i
    for i in $(seq 1 $((timeout * 5))); do
        if grep -q "$pat" "$log" 2>/dev/null; then return 0; fi
        sleep 0.2
    done
    return 1
}

# ctl <control-port> <command...>: run pulse-ctl against a node.
ctl() {
    local port="$1"; shift
    "$CTL" "127.0.0.1:$port" "$@"
}

# eff_threshold <control-port>: the peer's phi_threshold_effective
# from the node's JSON reply. Prints nothing when the field is null
# or absent (a non-adaptive node, or self).
eff_threshold() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json,sys
d=json.load(sys.stdin)
for m in d['members']:
    v=m.get('phi_threshold_effective')
    if v is not None: print(v)
"
}

# 0. --phi-adaptive without --phi-accrual is a clean startup error,
# not a silently ignored flag.
if "$BIN" --port 17999 --phi-adaptive --data-dir "$TMP" 2> "$TMP/err.log"; then
    note fail "--phi-adaptive without --phi-accrual exits non-zero"
else
    if grep -q "requires --phi-accrual" "$TMP/err.log"; then
        note ok "--phi-adaptive without --phi-accrual is a clean startup error"
    else
        note fail "--phi-adaptive without --phi-accrual is a clean startup error"
        cat "$TMP/err.log"
    fi
fi

mkdir -p "$TMP/a1" "$TMP/c1" "$TMP/b1" "$TMP/c2"

# Ports 17331-17334 (gossip) and 18331/18333 (control) so this test
# never clashes with the other suites. The peers run a jittery probe
# interval: 250 ms +/-90% (25-475 ms cycles), so their heartbeat
# gaps to the observer routinely push phi past the 0.3 floor while
# the peer is alive — the false suspicion the adaptive threshold
# exists to prevent.
(cd "$TMP/a1" && exec "$BIN" --port 17331 --phi-accrual --phi-threshold 0.3 --phi-adaptive --control-port 18331 > "$TMP/a1.log" 2>&1 & echo $! > "$TMP/a1.pid")
(cd "$TMP/c1" && exec "$BIN" --port 17332 --seed 127.0.0.1:17331 --phi-accrual --phi-threshold 0.3 --probe-interval-ms 250 --probe-jitter-frac 0.9 > "$TMP/c1.log" 2>&1 & echo $! > "$TMP/c1.pid")
(cd "$TMP/b1" && exec "$BIN" --port 17333 --phi-accrual --phi-threshold 0.3 --control-port 18333 > "$TMP/b1.log" 2>&1 & echo $! > "$TMP/b1.pid")
(cd "$TMP/c2" && exec "$BIN" --port 17334 --seed 127.0.0.1:17333 --phi-accrual --phi-threshold 0.3 --probe-interval-ms 250 --probe-jitter-frac 0.9 > "$TMP/c2.log" 2>&1 & echo $! > "$TMP/c2.pid")

# 1. Both clusters converge on alive=2.
if wait_for "$TMP/a1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/c1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/b1.log" "STATUS alive=2" 10 \
   && wait_for "$TMP/c2.log" "STATUS alive=2" 10; then
    note ok "both clusters converge on alive=2 (phi mode, floor 0.3)"
else
    note fail "both clusters converge on alive=2 (phi mode, floor 0.3)"
    for f in a1 c1 b1 c2; do echo "--- $f.log"; tail -5 "$TMP/$f.log"; done
fi

# 2. The START lines say which node adapts.
if grep -q "START .* phi=on threshold=0.3.* adaptive=on" "$TMP/a1.log" \
   && ! grep -q "adaptive=on" "$TMP/b1.log"; then
    note ok "adaptive node reports adaptive=on in START, plain node does not"
else
    note fail "adaptive node reports adaptive=on in START, plain node does not"
    grep "START" "$TMP/a1.log" "$TMP/b1.log" | head -4
fi

# 3. Learning: after ~8 s of jittery operation A1's JSON reports
# C1's effective threshold above the 0.3 floor — the envelope was
# learned from C1's routine excursions — while B1's JSON reports
# null for C2 (no adaptation, no field).
sleep 8
EFF="$(eff_threshold 18331)"
if [ -n "$EFF" ] && python3 -c "import sys; sys.exit(0 if float('$EFF') > 0.5 else 1)"; then
    note ok "adaptive JSON reports C1's effective threshold above 0.5 ($EFF, floor 0.3)"
else
    note fail "adaptive JSON reports C1's effective threshold above the floor (got '$EFF')"
    ctl 18331 JSON | sed -n '1p'
fi

EFF_B="$(eff_threshold 18333)"
if [ -z "$EFF_B" ]; then
    note ok "plain JSON reports no effective threshold for C2 (null)"
else
    note fail "plain JSON reports no effective threshold for C2 (got '$EFF_B')"
fi

# 4. Protection: observe until ~25 s of operation. The plain node
# must false-suspect its jittery peer at least once (the floor is
# 0.3 and the peer's gaps routinely push phi past it), while the
# adaptive node — whose threshold learned the peer's envelope —
# must never suspect its peer.
sleep 17
B_COUNT="$(grep -c 'SUSPECT 127.0.0.1:17334' "$TMP/b1.log")"
A_COUNT="$(grep -c 'SUSPECT 127.0.0.1:17332' "$TMP/a1.log")"
if [ "$B_COUNT" -ge 1 ]; then
    note ok "plain node false-suspects its jittery peer ($B_COUNT times)"
else
    note fail "plain node false-suspects its jittery peer (0 times in ~25 s)"
    echo "--- b1.log"; tail -10 "$TMP/b1.log"
fi
if [ "$A_COUNT" -eq 0 ]; then
    note ok "adaptive node never suspects its jittery peer"
else
    note fail "adaptive node never suspects its jittery peer ($A_COUNT times)"
    grep 'SUSPECT 127.0.0.1:17332' "$TMP/a1.log" | head -3
fi

# 3b. WATCH parity (1.73.0): A1's SNAPSHOT for C1 trails the
# live effective threshold (above the 0.3 floor, like JSON),
# while B1's SNAPSHOT for C2 carries none -- a non-adaptive
# node never fabricates the field. timeout bounds each
# stream; the snapshot arrives before END.
timeout 2 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18331" WATCH > "$TMP/watch-a.out" 2>&1
timeout 2 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18333" WATCH > "$TMP/watch-b.out" 2>&1
EFF_W="$(sed -n 's/.*SNAPSHOT 127\.0\.0\.1:17332 .*phi_threshold_effective=\([0-9.]*\).*/\1/p' "$TMP/watch-a.out" | head -1)"
if [ -n "$EFF_W" ] && python3 -c "import sys; sys.exit(0 if float('$EFF_W') > 0.5 else 1)"; then
    note ok "adaptive SNAPSHOT trails C1's effective threshold ($EFF_W)"
else
    note fail "adaptive SNAPSHOT trails C1's effective threshold (got '$EFF_W')"
    cat "$TMP/watch-a.out"
fi
if grep -q "phi_threshold_effective" "$TMP/watch-b.out"; then
    note fail "plain SNAPSHOT carries no effective threshold"
    cat "$TMP/watch-b.out"
else
    note ok "plain SNAPSHOT carries no effective threshold"
fi

# 3c. METRICS parity (1.74.0): A1's METRICS carries a
# PHITHRESHOLDEFFECTIVE line for C1 above the 0.3 floor
# (the learned bar, like JSON/WATCH), while B1's METRICS
# carries none -- a non-adaptive node never fabricates it.
EFF_M="$(ctl 18331 METRICS | sed -n 's/^PHITHRESHOLDEFFECTIVE 127\.0\.0\.1:17332 \([0-9.]*\)$/\1/p' | head -1)"
if [ -n "$EFF_M" ] && python3 -c "import sys; sys.exit(0 if float('$EFF_M') > 0.5 else 1)"; then
    note ok "adaptive METRICS reports C1's effective threshold ($EFF_M)"
else
    note fail "adaptive METRICS reports C1's effective threshold (got '$EFF_M')"
    ctl 18331 METRICS | grep -i phi || true
fi
if ctl 18333 METRICS | grep -q "^PHITHRESHOLDEFFECTIVE "; then
    note fail "plain METRICS carries no effective threshold"
else
    note ok "plain METRICS carries no effective threshold"
fi

# 3d. PROMETHEUS parity (1.75.0): A1's scrape carries
# pulse_member_phi_threshold_effective for C1 above the 0.3
# floor (the learned bar, like JSON/WATCH/METRICS), while
# B1's scrape carries no such series -- a non-adaptive node
# never fabricates it.
EFF_P="$(ctl 18331 PROMETHEUS | sed -n 's/^pulse_member_phi_threshold_effective{member="127\.0\.0\.1:17332"} \([0-9.]*\)$/\1/p' | head -1)"
if [ -n "$EFF_P" ] && python3 -c "import sys; sys.exit(0 if float('$EFF_P') > 0.5 else 1)"; then
    note ok "adaptive PROMETHEUS reports C1's effective threshold ($EFF_P)"
else
    note fail "adaptive PROMETHEUS reports C1's effective threshold (got '$EFF_P')"
    ctl 18331 PROMETHEUS | grep -i phi || true
fi
if ctl 18333 PROMETHEUS | grep -q "pulse_member_phi_threshold_effective"; then
    note fail "plain PROMETHEUS carries no effective threshold"
else
    note ok "plain PROMETHEUS carries no effective threshold"
fi

# 3e. Cluster effective-threshold histogram (1.76.0) and
# cluster envelope-headroom histogram (1.77.0): A1's one
# bar / headroom buckets on all three surfaces (METRICS
# raw hist, JSON metrics.phi_threshold_effective /
# phi_envelope_headroom, PROMETHEUS cumulative count),
# while B1 carries the always-present zero shape.
if python3 - "$CTL" <<'PYEOF'
import json, re, subprocess, sys
ctl = sys.argv[1]
def run(port, cmd):
    return subprocess.check_output([ctl, f"127.0.0.1:{port}", cmd],
                                   text=True)
m = re.search(r"^PHITHRESHOLDEFFECTIVEHIST \[([0-9,]+)\] (\d+)$",
              run(18331, "METRICS"), re.M)
assert m and int(m.group(2)) == 1, m
assert sum(int(x) for x in m.group(1).split(",")) == 1
d = json.loads(run(18331, "JSON").splitlines()[0])
h = d["metrics"]["phi_threshold_effective"]
assert h["members"] == 1 and sum(h["hist"]) == 1, h
p = run(18331, "PROMETHEUS")
assert "pulse_phi_threshold_effective_count 1\n" in p
assert 'pulse_phi_threshold_effective_bucket{le="+Inf"} 1' in p
m = re.search(r"^PHITHRESHOLDEFFECTIVEHIST \[([0-9,]+)\] (\d+)$",
              run(18333, "METRICS"), re.M)
assert m and m.group(1) == "0,0,0,0,0,0" and m.group(2) == "0", m
d = json.loads(run(18333, "JSON").splitlines()[0])
h = d["metrics"]["phi_threshold_effective"]
assert h == {"members": 0, "hist": [0, 0, 0, 0, 0, 0]}, h
assert "pulse_phi_threshold_effective_count 0\n" in run(18333, "PROMETHEUS")
m = re.search(r"^PHIENVELOPEHEADROOMHIST \[([0-9,]+)\] (\d+)$",
              run(18331, "METRICS"), re.M)
assert m and int(m.group(2)) == 1, m
assert sum(int(x) for x in m.group(1).split(",")) == 1
d = json.loads(run(18331, "JSON").splitlines()[0])
h = d["metrics"]["phi_envelope_headroom"]
assert h["members"] == 1 and sum(h["hist"]) == 1, h
p = run(18331, "PROMETHEUS")
assert "pulse_phi_envelope_headroom_count 1\n" in p
assert 'pulse_phi_envelope_headroom_bucket{le="+Inf"} 1' in p
m = re.search(r"^PHIENVELOPEHEADROOMHIST \[([0-9,]+)\] (\d+)$",
              run(18333, "METRICS"), re.M)
assert m and m.group(1) == "0,0,0,0,0,0" and m.group(2) == "0", m
d = json.loads(run(18333, "JSON").splitlines()[0])
h = d["metrics"]["phi_envelope_headroom"]
assert h == {"members": 0, "hist": [0, 0, 0, 0, 0, 0]}, h
assert "pulse_phi_envelope_headroom_count 0\n" in run(18333, "PROMETHEUS")
PYEOF
then
    note ok "cluster effective-threshold + envelope-headroom histograms on METRICS/JSON/PROMETHEUS (adaptive 1 member, plain zero)"
else
    note fail "cluster effective-threshold + envelope-headroom histograms on METRICS/JSON/PROMETHEUS"
    ctl 18331 METRICS | grep -i phi || true
    ctl 18333 METRICS | grep -i phi || true
fi

# 3f. Effective-threshold history (1.78.0) and envelope-
# headroom history (1.82.0): A1's JSON carries C1's sampled
# bars as [[age_ms, bar], ...] -- at most 16, ages
# increasing, latest above the 0.3 floor like the live bar
# -- and the headrooms sampled beside them at the same
# ages (same length, same ages, each the spare that bar
# was judged with: above 0 and at most the 2.0 margin at
# this floor) -- while B1's JSON reports null for C2 and
# A1's self member null (no adaptation / no bar, no
# histories).
if python3 - "$CTL" <<'HISTEOF'
import json, subprocess, sys
ctl = sys.argv[1]
def members(port):
    out = subprocess.check_output([ctl, f"127.0.0.1:{port}", "JSON"],
                                  text=True)
    return json.loads(out.splitlines()[0])["members"]
a = members(18331)
peer = [m for m in a if m["phi_threshold_effective"] is not None]
assert len(peer) == 1, a
hist = peer[0]["phi_threshold_effective_history"]
assert isinstance(hist, list) and 1 <= len(hist) <= 16, hist
assert all(hist[i][0] < hist[i + 1][0] for i in range(len(hist) - 1)), hist
assert hist[-1][1] > 0.5, hist
assert all(v >= 0.3 for _, v in hist), hist
head = peer[0]["phi_envelope_headroom_history"]
assert isinstance(head, list) and len(head) == len(hist), head
assert [age for age, _ in head] == [age for age, _ in hist], head
assert all(0 < v <= 2.0 for _, v in head), head
# Time at margin (1.86.0): count/share over the sampled
# window beside the history, exact-margin samples only.
msamp = peer[0]["phi_envelope_headroom_margin_samples"]
mshare = peer[0]["phi_envelope_headroom_margin_share"]
assert msamp == sum(1 for _, v in head if v == 2.0), (msamp, head)
assert abs(mshare - msamp / len(head)) < 0.0001, (mshare, head)
self_m = [m for m in a if m["phi_threshold_effective"] is None]
assert self_m and all(
    m["phi_threshold_effective_history"] is None for m in self_m), a
assert all(
    m["phi_envelope_headroom_history"] is None for m in self_m), a
assert all(
    m["phi_envelope_headroom_margin_samples"] is None and
    m["phi_envelope_headroom_margin_share"] is None
    for m in self_m), a
b = members(18333)
assert all(m["phi_threshold_effective_history"] is None for m in b), b
assert all(m["phi_envelope_headroom_history"] is None for m in b), b
assert all(m["phi_envelope_headroom_margin_samples"] is None and
           m["phi_envelope_headroom_margin_share"] is None
           for m in b), b
HISTEOF
then
    note ok "adaptive JSON carries C1's effective-threshold and envelope-headroom histories, plain/self null"
else
    note fail "adaptive JSON carries C1's effective-threshold and envelope-headroom histories, plain/self null"
    ctl 18331 JSON | sed -n '1p'
    ctl 18333 JSON | sed -n '1p'
fi

# 3g. Effective-threshold (1.79.0) and envelope-headroom
# (1.83.0) history summaries: A1's
# METRICS summarises C1's sampled bars (latest/max/samples
# + raw buckets summing to samples) and its PROMETHEUS
# carries the latest/max/samples gauges plus the cumulative
# histogram (count == samples, +Inf == count), while B1
# carries neither -- a non-adaptive node never fabricates
# the summary.
if python3 - "$CTL" <<'SUMEOF'
import re, subprocess, sys
ctl = sys.argv[1]
def run(port, cmd):
    return subprocess.check_output([ctl, f"127.0.0.1:{port}", cmd],
                                   text=True)
m = re.search(r"^PHITHRESHOLDEFFECTIVEHISTORY 127\.0\.0\.1:17332 "
              r"([0-9.]+) ([0-9.]+) (\d+) \[([0-9,]+)\]$",
              run(18331, "METRICS"), re.M)
assert m, "no summary line"
latest, mx, n = float(m.group(1)), float(m.group(2)), int(m.group(3))
assert latest > 0.5 and mx >= latest and 1 <= n <= 16, m.groups()
assert sum(int(x) for x in m.group(4).split(",")) == n, m.groups()
assert "PHITHRESHOLDEFFECTIVEHISTORY" not in run(18333, "METRICS")
p = run(18331, "PROMETHEUS")
for suffix in ("latest", "max", "samples"):
    assert re.search(
        r"^pulse_member_phi_threshold_effective_history_" + suffix +
        r'\{member="127\.0\.0\.1:17332"\} [0-9.]+$', p, re.M), suffix
samples = int(re.search(
    r'^pulse_member_phi_threshold_effective_history_samples'
    r'\{member="127\.0\.0\.1:17332"\} (\d+)$', p, re.M).group(1))
count = int(re.search(
    r'^pulse_member_phi_threshold_effective_history_count'
    r'\{member="127\.0\.0\.1:17332"\} (\d+)$', p, re.M).group(1))
inf = int(re.search(
    r'^pulse_member_phi_threshold_effective_history_bucket'
    r'\{member="127\.0\.0\.1:17332",le="\+Inf"\} (\d+)$',
    p, re.M).group(1))
assert 1 <= samples <= 16 and count == samples and inf == count
assert "pulse_member_phi_threshold_effective_history" not in \
    run(18333, "PROMETHEUS")
# Envelope-headroom history summary (1.83.0): same shape,
# latest/min (headroom fails downward), raw buckets
# summing to samples; plain node carries neither.
m = re.search(r"^PHIENVELOPEHEADROOMHISTORY 127\.0\.0\.1:17332 "
              r"([0-9.]+) ([0-9.]+) (\d+) \[([0-9,]+)\]$",
              run(18331, "METRICS"), re.M)
assert m, "no headroom summary line"
latest, mn, n = float(m.group(1)), float(m.group(2)), int(m.group(3))
assert latest > 0 and 0 < mn <= latest and 1 <= n <= 16, m.groups()
assert sum(int(x) for x in m.group(4).split(",")) == n, m.groups()
assert "PHIENVELOPEHEADROOMHISTORY" not in run(18333, "METRICS")
for suffix in ("latest", "min", "samples"):
    assert re.search(
        r"^pulse_member_phi_envelope_headroom_history_" + suffix +
        r'\{member="127\.0\.0\.1:17332"\} [0-9.]+$', p, re.M), suffix
samples = int(re.search(
    r'^pulse_member_phi_envelope_headroom_history_samples'
    r'\{member="127\.0\.0\.1:17332"\} (\d+)$', p, re.M).group(1))
count = int(re.search(
    r'^pulse_member_phi_envelope_headroom_history_count'
    r'\{member="127\.0\.0\.1:17332"\} (\d+)$', p, re.M).group(1))
inf = int(re.search(
    r'^pulse_member_phi_envelope_headroom_history_bucket'
    r'\{member="127\.0\.0\.1:17332",le="\+Inf"\} (\d+)$',
    p, re.M).group(1))
assert 1 <= samples <= 16 and count == samples and inf == count
assert "pulse_member_phi_envelope_headroom_history" not in \
    run(18333, "PROMETHEUS")
# Time at margin (1.87.0): METRICS line shape and the
# PROMETHEUS gauges agreeing with the history samples in
# the same scrape (share == margin / samples); plain
# node carries neither.
m = re.search(r"^PHIENVELOPEHEADROOMMARGIN 127\.0\.0\.1:17332 "
              r"(\d+) ([0-9.]+)$", run(18331, "METRICS"), re.M)
assert m, "no margin line"
assert 0 <= int(m.group(1)) <= 16 and 0 <= float(m.group(2)) <= 1, \
    m.groups()
assert not re.search(r"^PHIENVELOPEHEADROOMMARGIN ",
                     run(18333, "METRICS"), re.M)
msamp = int(re.search(
    r'^pulse_member_phi_envelope_headroom_margin_samples'
    r'\{member="127\.0\.0\.1:17332"\} (\d+)$', p, re.M).group(1))
mshare = float(re.search(
    r'^pulse_member_phi_envelope_headroom_margin_share'
    r'\{member="127\.0\.0\.1:17332"\} ([0-9.]+)$', p, re.M).group(1))
assert 0 <= msamp <= samples, (msamp, samples)
assert abs(mshare - msamp / samples) < 0.0001, (mshare, msamp, samples)
assert "pulse_member_phi_envelope_headroom_margin" not in \
    run(18333, "PROMETHEUS")
# Cluster time at margin (1.89.0): A1's one sampled
# window aggregated on all three surfaces (members 1,
# share == margin / samples within each read); B1
# carries the always-present all-zero shape.
m = re.search(r"^PHIENVELOPEHEADROOMMARGINHIST (\d+) (\d+) "
              r"(\d+) ([0-9.]+)$", run(18331, "METRICS"), re.M)
assert m, "no cluster margin line"
cmem, cmargin, csamp, cshare = (int(m.group(1)), int(m.group(2)),
                                int(m.group(3)), float(m.group(4)))
assert cmem == 1 and 1 <= csamp <= 16 and cmargin <= csamp, m.groups()
assert abs(cshare - cmargin / csamp) < 0.0001, m.groups()
m = re.search(r"^PHIENVELOPEHEADROOMMARGINHIST (\d+) (\d+) "
              r"(\d+) ([0-9.]+)$", run(18333, "METRICS"), re.M)
assert m and m.groups() == ("0", "0", "0", "0.0000"), m
import json
agg = json.loads(run(18331, "JSON").splitlines()[0])["metrics"][
    "phi_envelope_headroom_margin"]
assert agg["members"] == 1 and 1 <= agg["samples"] <= 16, agg
assert agg["margin_samples"] <= agg["samples"], agg
assert abs(agg["share"] - agg["margin_samples"] / agg["samples"]) < 0.0001, agg
agg = json.loads(run(18333, "JSON").splitlines()[0])["metrics"][
    "phi_envelope_headroom_margin"]
assert agg == {"members": 0, "margin_samples": 0,
               "samples": 0, "share": 0.0}, agg
cmem = int(re.search(r"^pulse_phi_envelope_headroom_margin_members "
                     r"(\d+)$", p, re.M).group(1))
cmargin = int(re.search(r"^pulse_phi_envelope_headroom_margin_samples "
                        r"(\d+)$", p, re.M).group(1))
csamp = int(re.search(
    r"^pulse_phi_envelope_headroom_margin_total_samples "
    r"(\d+)$", p, re.M).group(1))
cshare = float(re.search(r"^pulse_phi_envelope_headroom_margin_share "
                         r"([0-9.]+)$", p, re.M).group(1))
assert cmem == 1 and csamp == samples and cmargin == msamp, \
    (cmem, cmargin, csamp, msamp, samples)
assert abs(cshare - cmargin / csamp) < 0.0001, (cshare, cmargin, csamp)
plain_p = run(18333, "PROMETHEUS")
assert "pulse_phi_envelope_headroom_margin_members 0\n" in plain_p
assert "pulse_phi_envelope_headroom_margin_samples 0\n" in plain_p
assert "pulse_phi_envelope_headroom_margin_total_samples 0\n" in plain_p
assert "pulse_phi_envelope_headroom_margin_share 0.0000\n" in plain_p
SUMEOF
then
    note ok "adaptive METRICS/PROMETHEUS summarise C1's threshold/headroom histories, plain carries none"
else
    note fail "adaptive METRICS/PROMETHEUS summarise C1's threshold/headroom histories"
    ctl 18331 METRICS | grep -i phi || true
    ctl 18331 PROMETHEUS | grep -i phi || true
fi

# 3h. Threshold-history summary and list (1.80.0/1.81.0),
# headroom-history summary and list (1.84.0/1.85.0) and
# time at margin (1.88.0) and cluster time at margin
# (1.90.0) on WATCH: A1's
# SNAPSHOT for C1 trails phi_threshold_effective_hist
# (latest above the 0.3 floor, max >= latest, buckets
# summing to samples) after the live bar, while B1's
# SNAPSHOT carries none (the 3b grep already covers the
# prefix; check the summary field explicitly).
if python3 - "$TMP/watch-a.out" "$TMP/watch-b.out" <<'WATCHEOF'
import re, sys
a = open(sys.argv[1]).read()
b = open(sys.argv[2]).read()
m = re.search(r"SNAPSHOT 127\.0\.0\.1:17332 .*"
              r"phi_threshold_effective=([0-9.]+) "
              r"phi_threshold_effective_hist=([0-9.]+) ([0-9.]+) (\d+) "
              r"phi_threshold_effective_hist_buckets=\[([0-9,]+)\] "
              r"phi_threshold_effective_hist_list=\["
              r"((?:\[\d+,[0-9.]+\],?)+)\] "
              r"phi_envelope_headroom_hist=([0-9.]+) ([0-9.]+) (\d+) "
              r"phi_envelope_headroom_hist_buckets=\[([0-9,]+)\] "
              r"phi_envelope_headroom_hist_list=\["
              r"((?:\[\d+,[0-9.]+\],?)+)\] "
              r"phi_envelope_headroom_margin=(\d+) ([0-9.]+)", a)
assert m, a
latest, mx, n = float(m.group(2)), float(m.group(3)), int(m.group(4))
assert latest > 0.5 and mx >= latest and 1 <= n <= 16, m.groups()
assert sum(int(x) for x in m.group(5).split(",")) == n, m.groups()
pairs = [(int(x), float(y)) for x, y in
         re.findall(r"\[(\d+),([0-9.]+)\]", m.group(6))]
assert len(pairs) == n, pairs
assert pairs[-1][1] == latest and max(y for _, y in pairs) == mx, pairs
assert all(pairs[i][0] < pairs[i + 1][0]
           for i in range(len(pairs) - 1)), pairs
# Headroom summary: same sample count as the bar ring
# (sampled at the same instant), min <= latest, never
# below the 2.0 margin, buckets summing to samples.
hlatest, hmin, hn = float(m.group(7)), float(m.group(8)), int(m.group(9))
assert hn == n and 2.0 <= hmin <= hlatest, m.groups()
assert sum(int(x) for x in m.group(10).split(",")) == hn, m.groups()
# Headroom list: same pairs count/ages as the bar list
# (sampled at the same instant), latest/min matching
# the summary, never below the margin.
hpairs = [(int(x), float(y)) for x, y in
          re.findall(r"\[(\d+),([0-9.]+)\]", m.group(11))]
assert len(hpairs) == hn, hpairs
assert [x for x, _ in hpairs] == [x for x, _ in pairs], hpairs
assert hpairs[-1][1] == hlatest and min(y for _, y in hpairs) == hmin, hpairs
# Time at margin: exact-margin samples in the list, share
# of the sampled window.
msamp, mshare = int(m.group(12)), float(m.group(13))
assert msamp == sum(1 for _, y in hpairs if y == 2.0), (msamp, hpairs)
assert abs(mshare - msamp / hn) < 0.0001, (mshare, msamp, hn)
assert "phi_threshold_effective_hist=" not in b, b
assert "phi_threshold_effective_hist_list=" not in b, b
assert "phi_envelope_headroom_hist=" not in b, b
assert "phi_envelope_headroom_hist_list=" not in b, b
assert "phi_envelope_headroom_margin=" not in b, b
# Cluster time at margin on WATCH (1.90.0): the header
# trails the aggregate after seed_rejoin_pending -- A1's
# one sampled window, so it agrees with the SNAPSHOT
# margin above -- and the snapshot END reads it fresh;
# those two bracket lines carry it (1.91.0: an EVENT
# arriving during the capture may freeze it too, but
# never a SNAPSHOT line), plain B1 none.
cm = re.findall(r"^(?:OK watching|END) seed_rejoin_pending=\d+ "
                r"phi_envelope_headroom_margin_cluster="
                r"(\d+) (\d+) (\d+) ([0-9.]+)$", a, re.M)
assert len(cm) == 2, a
assert all("phi_envelope_headroom_margin_cluster=" not in l
           for l in a.splitlines() if l.startswith("SNAPSHOT")), a
assert a.count("phi_envelope_headroom_margin_cluster=") == \
    2 + sum(1 for l in a.splitlines()
            if l.startswith("EVENT ")
            and "phi_envelope_headroom_margin_cluster=" in l), a
hmem, hmargin, hsamp, hshare = (int(cm[0][0]), int(cm[0][1]),
                                int(cm[0][2]), float(cm[0][3]))
assert (hmem, hmargin, hsamp) == (1, msamp, hn), cm
assert abs(hshare - hmargin / hsamp) < 0.0001, cm
emem, emargin, esamp, eshare = (int(cm[1][0]), int(cm[1][1]),
                                int(cm[1][2]), float(cm[1][3]))
assert emem == 1 and 1 <= esamp <= 16 and emargin <= esamp, cm
assert abs(eshare - emargin / esamp) < 0.0001, cm
assert "phi_envelope_headroom_margin_cluster=" not in b, b
WATCHEOF
then
    note ok "adaptive SNAPSHOT trails C1's threshold/headroom history summaries, lists and time at margin, header/END trail the cluster aggregate, plain carries none"
else
    note fail "adaptive SNAPSHOT trails C1's threshold/headroom history summaries, lists and time at margin"
    cat "$TMP/watch-a.out"
fi

# 4b. Cluster time at margin on HEARTBEAT (1.92.0): an idle
# WATCH on A1 heartbeats after 5 s with nothing sent (the
# DEAD filter keeps A1's REFUTED chatter from resetting
# the idle clock; the heartbeat ignores the filter), and
# the line trails the aggregate after seed_rejoin_pending,
# read fresh -- C1's sampled window is in it, so members
# >= 1 and the share agrees with the counts. B1's watch
# runs alongside: no HEARTBEAT line there carries the
# field (not adapting, absent never a fabricated zero).
# (The GAP line shares the formatter; its adaptive shape
# is covered by the unit tests, a live GAP needing an
# evicted resume point this cluster never reaches.)
timeout 9 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18331" WATCH DEAD > "$TMP/watch-hb-a.out" 2>&1 &
HB_A=$!
timeout 8 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18333" WATCH DEAD > "$TMP/watch-hb-b.out" 2>&1 &
HB_B=$!
wait "$HB_A" "$HB_B" 2>/dev/null
if python3 - "$TMP/watch-hb-a.out" "$TMP/watch-hb-b.out" <<'HBEOF'
import re, sys
a = open(sys.argv[1]).read()
b = open(sys.argv[2]).read()
hb = [l for l in a.splitlines() if l.startswith("HEARTBEAT ")]
assert hb, a
m = re.match(r"HEARTBEAT \d+ seed_rejoin_pending=\d+ "
             r"phi_envelope_headroom_margin_cluster="
             r"(\d+) (\d+) (\d+) ([0-9.]+)$", hb[0])
assert m, hb[0]
mem, margin, samp, share = (int(m.group(1)), int(m.group(2)),
                            int(m.group(3)), float(m.group(4)))
assert mem >= 1 and 1 <= samp and margin <= samp, m.groups()
assert abs(share - margin / samp) < 0.0001, m.groups()
assert all("phi_envelope_headroom_margin_cluster=" not in l
           for l in b.splitlines()
           if l.startswith("HEARTBEAT ")), b
HBEOF
then
    note ok "idle adaptive HEARTBEAT trails the cluster time at margin, plain carries none"
else
    note fail "idle adaptive HEARTBEAT trails the cluster time at margin"
    grep '^HEARTBEAT' "$TMP/watch-hb-a.out" "$TMP/watch-hb-b.out" || true
fi

# 4c. Cluster time at margin on the OK paused/resumed
# replies (1.93.0): open a WATCH on each observer, find its
# session in JSON, and pause/resume it from a separate
# connection -- A1's replies trail the aggregate after
# seed_rejoin_pending, read fresh (C1's sampled window is
# in it, so members >= 1 and the share agrees with the
# counts), B1's carry no field (not adapting, absent never
# a fabricated zero). (The ERR gap line shares the fresh
# formatter; its adaptive shape is covered by the unit
# tests, a live ERR gap needing a resume point scrolled
# past the ring, and its plain shape by
# tests/test_watch_backpressure.sh.)
timeout 15 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18331" WATCH DEAD > "$TMP/watch-pause-a.out" 2>&1 &
PAUSE_A=$!
timeout 15 stdbuf -o0 -e0 "$CTL" "127.0.0.1:18333" WATCH DEAD > "$TMP/watch-pause-b.out" 2>&1 &
PAUSE_B=$!
session_of() {
    ctl "$1" JSON | sed -n '1p' | python3 -c "
import json,sys
d=json.load(sys.stdin)
ss=[s['session'] for s in d['watch']['streams']]
print(max(ss) if ss else '')
"
}
SA=""
SB=""
for i in $(seq 1 25); do
    SA="$(session_of 18331)"
    SB="$(session_of 18333)"
    [ -n "$SA" ] && [ -n "$SB" ] && break
    sleep 0.2
done
PAUSED_A="$(ctl 18331 WATCH PAUSE "$SA")"
RESUMED_A="$(ctl 18331 WATCH RESUME "$SA")"
PAUSED_B="$(ctl 18333 WATCH PAUSE "$SB")"
RESUMED_B="$(ctl 18333 WATCH RESUME "$SB")"
kill "$PAUSE_A" "$PAUSE_B" 2>/dev/null
wait "$PAUSE_A" "$PAUSE_B" 2>/dev/null
if python3 - "$SA" "$PAUSED_A" "$RESUMED_A" "$SB" "$PAUSED_B" "$RESUMED_B" <<'PAUSEEOF'
import re, sys
sa, paused_a, resumed_a, sb, paused_b, resumed_b = sys.argv[1:7]
for verb, line in (("paused", paused_a), ("resumed", resumed_a)):
    m = re.match(r"OK %s %s seed_rejoin_pending=\d+ "
                 r"phi_envelope_headroom_margin_cluster="
                 r"(\d+) (\d+) (\d+) ([0-9.]+)$" % (verb, sa), line)
    assert m, line
    mem, margin, samp, share = (int(m.group(1)), int(m.group(2)),
                                int(m.group(3)), float(m.group(4)))
    assert mem >= 1 and 1 <= samp and margin <= samp, m.groups()
    assert abs(share - margin / samp) < 0.0001, m.groups()
assert re.match(r"OK paused %s seed_rejoin_pending=\d+$" % sb,
                paused_b), paused_b
assert re.match(r"OK resumed %s seed_rejoin_pending=\d+$" % sb,
                resumed_b), resumed_b
PAUSEEOF
then
    note ok "adaptive OK paused/resumed trail the cluster time at margin, plain carry none"
else
    note fail "adaptive OK paused/resumed trail the cluster time at margin"
    echo "A($SA): $PAUSED_A / $RESUMED_A"
    echo "B($SB): $PAUSED_B / $RESUMED_B"
fi

# 4d. Cluster time at margin on the OK LEAVE/META/RELOAD
# replies (1.94.0): META is the one of the three this
# cluster can drive live without disturbing it (LEAVE
# would drop C1/C2, neither observer has a peer file to
# RELOAD; all three share send_ok and their adaptive
# shapes are covered by the unit tests) -- A1's reply
# trails the aggregate after seed_rejoin_pending, read
# fresh (C1's sampled window is in it, so members >= 1
# and the share agrees with the counts), B1's carries no
# field (not adapting, absent never a fabricated zero).
META_A="$(ctl 18331 META margin=probe)"
META_B="$(ctl 18333 META margin=probe)"
if python3 - "$META_A" "$META_B" <<'METAEOF'
import re, sys
meta_a, meta_b = sys.argv[1:3]
m = re.match(r"OK margin=probe seed_rejoin_pending=\d+ "
             r"phi_envelope_headroom_margin_cluster="
             r"(\d+) (\d+) (\d+) ([0-9.]+)$", meta_a)
assert m, meta_a
mem, margin, samp, share = (int(m.group(1)), int(m.group(2)),
                            int(m.group(3)), float(m.group(4)))
assert mem >= 1 and 1 <= samp and margin <= samp, m.groups()
assert abs(share - margin / samp) < 0.0001, m.groups()
assert re.match(r"OK margin=probe seed_rejoin_pending=\d+$",
                meta_b), meta_b
METAEOF
then
    note ok "adaptive OK META trails the cluster time at margin, plain carries none"
else
    note fail "adaptive OK META trails the cluster time at margin"
    echo "A: $META_A / B: $META_B"
fi

# 4e. Cluster time at margin on the ERR replies (1.95.0):
# an unknown command is the refusal this cluster can drive
# live on both observers (every ERR family shares send_err
# and their adaptive shapes are covered by the unit tests;
# the ERR gap line keeps its own formatter, 1.93.0) -- A1's
# reply trails the aggregate after seed_rejoin_pending,
# read fresh (C1's sampled window is in it, so members
# >= 1 and the share agrees with the counts), B1's carries
# no field (not adapting, absent never a fabricated zero).
ERR_A="$(ctl 18331 BOGUS)"
ERR_B="$(ctl 18333 BOGUS)"
if python3 - "$ERR_A" "$ERR_B" <<'ERREOF'
import re, sys
err_a, err_b = sys.argv[1:3]
m = re.match(r"ERR unknown command seed_rejoin_pending=\d+ "
             r"phi_envelope_headroom_margin_cluster="
             r"(\d+) (\d+) (\d+) ([0-9.]+)$", err_a)
assert m, err_a
mem, margin, samp, share = (int(m.group(1)), int(m.group(2)),
                            int(m.group(3)), float(m.group(4)))
assert mem >= 1 and 1 <= samp and margin <= samp, m.groups()
assert abs(share - margin / samp) < 0.0001, m.groups()
assert re.match(r"ERR unknown command seed_rejoin_pending=\d+$",
                err_b), err_b
ERREOF
then
    note ok "adaptive ERR trails the cluster time at margin, plain carries none"
else
    note fail "adaptive ERR trails the cluster time at margin"
    echo "A: $ERR_A / B: $ERR_B"
fi

# 4f. Cluster time at margin on the one-shot END lines
# (1.96.0): MEMBERS is the listing this cluster can drive
# live on both observers (every one-shot END shares
# send_end and their adaptive shapes are covered by the
# unit tests; the WATCH snapshot END keeps its single
# aggregate, 1.90.0) -- A1's reply closes with the
# aggregate after seed_rejoin_pending, read fresh (C1's
# sampled window is in it, so members >= 1 and the share
# agrees with the counts, exactly once in the reply),
# B1's END carries no field (not adapting, absent never
# a fabricated zero).
END_A="$(ctl 18331 MEMBERS)"
END_B="$(ctl 18333 MEMBERS)"
if python3 - "$END_A" "$END_B" <<'ENDEOF'
import re, sys
end_a, end_b = sys.argv[1:3]
assert end_a.count("phi_envelope_headroom_margin_cluster=") == 1, end_a
m = re.match(r"END seed_rejoin_pending=\d+ "
             r"phi_envelope_headroom_margin_cluster="
             r"(\d+) (\d+) (\d+) ([0-9.]+)$",
             end_a.splitlines()[-1])
assert m, end_a
mem, margin, samp, share = (int(m.group(1)), int(m.group(2)),
                            int(m.group(3)), float(m.group(4)))
assert mem >= 1 and 1 <= samp and margin <= samp, m.groups()
assert abs(share - margin / samp) < 0.0001, m.groups()
assert re.match(r"END seed_rejoin_pending=\d+$",
                end_b.splitlines()[-1]), end_b
ENDEOF
then
    note ok "adaptive MEMBERS END trails the cluster time at margin, plain carries none"
else
    note fail "adaptive MEMBERS END trails the cluster time at margin"
    echo "A: $END_A / B: $END_B"
fi

# 4g. Cluster time at margin on the STATUS body line
# (1.97.0): A1's first line trails the aggregate after
# seed_rejoin_pending (C1's sampled window is in it, so
# members >= 1 and the share agrees with the counts), so
# a first-line-only health-check consumer need not read
# to the terminator, which keeps its own copy (1.96.0,
# exactly twice in the reply); B1's STATUS line carries
# no field (not adapting, absent never a fabricated
# zero).
STATUS_A="$(ctl 18331 STATUS)"
STATUS_B="$(ctl 18333 STATUS)"
if python3 - "$STATUS_A" "$STATUS_B" <<'STATUSEOF'
import re, sys
status_a, status_b = sys.argv[1:3]
assert status_a.count("phi_envelope_headroom_margin_cluster=") == 2, status_a
m = re.match(r"STATUS id=\S+ uptime=\d+ alive=\d+ suspect=\d+ "
             r"dead=\d+ total=\d+ seed_rejoin_pending=\d+ "
             r"phi_envelope_headroom_margin_cluster="
             r"(\d+) (\d+) (\d+) ([0-9.]+)$",
             status_a.splitlines()[0])
assert m, status_a
mem, margin, samp, share = (int(m.group(1)), int(m.group(2)),
                            int(m.group(3)), float(m.group(4)))
assert mem >= 1 and 1 <= samp and margin <= samp, m.groups()
assert abs(share - margin / samp) < 0.0001, m.groups()
assert "phi_envelope_headroom_margin_cluster=" not in status_b, status_b
assert re.match(r"STATUS id=\S+ uptime=\d+ alive=\d+ suspect=\d+ "
                r"dead=\d+ total=\d+ seed_rejoin_pending=\d+$",
                status_b.splitlines()[0]), status_b
STATUSEOF
then
    note ok "adaptive STATUS line trails the cluster time at margin, plain carries none"
else
    note fail "adaptive STATUS line trails the cluster time at margin"
    echo "A: $STATUS_A / B: $STATUS_B"
fi

# 4h. Cluster time at margin at the JSON top level
# (1.98.0): A1's header carries the aggregate as an object
# after seed_rejoin_pending, before members (C1's sampled
# window is in it, so members >= 1 and the share agrees
# with the counts), agreeing with the metrics-object copy
# (1.89.0), so a header-only consumer need not dig into
# metrics; B1's top level is null (not adapting, never a
# fabricated zero object) while its metrics copy stays
# all zeros.
JSON_A="$(ctl 18331 JSON)"
JSON_B="$(ctl 18333 JSON)"
if python3 - "$JSON_A" "$JSON_B" <<'JSONEOF'
import json, sys
raw_a, raw_b = sys.argv[1:3]
line_a, line_b = raw_a.splitlines()[0], raw_b.splitlines()[0]
a, b = json.loads(line_a), json.loads(line_b)
assert line_a.index('"seed_rejoin_pending"') < \
    line_a.index('"phi_envelope_headroom_margin_cluster"') < \
    line_a.index('"members"'), line_a[:200]
top = a["phi_envelope_headroom_margin_cluster"]
assert top["members"] >= 1 and 1 <= top["samples"], top
assert top["margin_samples"] <= top["samples"], top
assert abs(top["share"] - top["margin_samples"] / top["samples"]) < 0.0001, top
assert top == a["metrics"]["phi_envelope_headroom_margin"], (top, a["metrics"])
assert b["phi_envelope_headroom_margin_cluster"] is None, b
assert b["metrics"]["phi_envelope_headroom_margin"] == {
    "members": 0, "margin_samples": 0, "samples": 0, "share": 0.0}, b["metrics"]
JSONEOF
then
    note ok "adaptive JSON top level carries the cluster time at margin, plain is null"
else
    note fail "adaptive JSON top level carries the cluster time at margin"
    echo "A: $JSON_A / B: $JSON_B"
fi

# 4i. Cluster time at margin on the periodic log STATUS
# line (1.99.0): A1's own log line -- the one an operator
# tailing the log without a control connection reads --
# trails the aggregate after seed_rejoin_pending (C1's
# sampled window is in it, so members >= 1 and the share
# agrees with the counts); B1's log STATUS lines carry no
# field (not adapting, absent never a fabricated zero).
if python3 - "$TMP/a1.log" "$TMP/b1.log" <<'LOGEOF'
import re, sys
def status_lines(path):
    return [l for l in open(path).read().splitlines()
            if "] STATUS alive=" in l]
a_lines, b_lines = status_lines(sys.argv[1]), status_lines(sys.argv[2])
assert a_lines and b_lines, (a_lines, b_lines)
m = re.search(r"\] STATUS alive=\d+ suspect=\d+ dead=\d+ total=\d+ "
              r"seed_rejoin_pending=\d+ "
              r"phi_envelope_headroom_margin_cluster="
              r"(\d+) (\d+) (\d+) ([0-9.]+)$", a_lines[-1])
assert m, a_lines[-1]
mem, margin, samp, share = (int(m.group(1)), int(m.group(2)),
                            int(m.group(3)), float(m.group(4)))
assert mem >= 1 and 1 <= samp and margin <= samp, m.groups()
assert abs(share - margin / samp) < 0.0001, m.groups()
assert all("phi_envelope_headroom_margin_cluster=" not in l
           for l in b_lines), b_lines[-1]
assert re.search(r"\] STATUS alive=\d+ suspect=\d+ dead=\d+ "
                 r"total=\d+ seed_rejoin_pending=\d+$",
                 b_lines[-1]), b_lines[-1]
LOGEOF
then
    note ok "adaptive periodic log STATUS trails the cluster time at margin, plain carries none"
else
    note fail "adaptive periodic log STATUS trails the cluster time at margin"
    grep "] STATUS" "$TMP/a1.log" | tail -2
    grep "] STATUS" "$TMP/b1.log" | tail -2
fi

# 5. A real death is still detected by the adaptive node: SIGKILL
# C1 and A1 must SUSPECT it with a phi, then mark it DEAD, within
# 10 s — adaptation delays a real suspicion by a cycle or two at
# most, it never suppresses it.
kill -9 "$(cat "$TMP/c1.pid")"
if wait_for "$TMP/a1.log" "SUSPECT 127.0.0.1:17332 phi=" 10 \
   && wait_for "$TMP/a1.log" "DEAD 127.0.0.1:17332" 10; then
    note ok "adaptive node still detects a real death (SUSPECT with phi, then DEAD)"
else
    note fail "adaptive node still detects a real death (SUSPECT with phi, then DEAD)"
    echo "--- a1.log"; tail -10 "$TMP/a1.log"
fi

# 5b. The persisted SUSPECTED event freezes the threshold
# that fired it (1.73.0): phi_threshold_effective on the
# event line in <data-dir>/events, above the 0.3 floor --
# not the floor the envelope reset left behind.
EFF_E="$(sed -n 's/.*SUSPECTED 127\.0\.0\.1:17332 .*phi_threshold_effective=\([0-9.]*\).*/\1/p' "$TMP/a1/events" 2>/dev/null | head -1)"
if [ -n "$EFF_E" ] && python3 -c "import sys; sys.exit(0 if float('$EFF_E') > 0.5 else 1)"; then
    note ok "persisted SUSPECTED freezes the firing threshold ($EFF_E)"
else
    note fail "persisted SUSPECTED freezes the firing threshold (got '$EFF_E')"
    grep "SUSPECTED" "$TMP/a1/events" 2>/dev/null | tail -3
fi

# 5c. The persisted SUSPECTED event freezes the
# threshold-history summary and list (1.80.0/1.81.0)
# the headroom-history summary and list
# (1.84.0/1.85.0), the time at margin (1.88.0) and
# the cluster time at margin (1.91.0) too:
# latest above
# the 0.3 floor, buckets summing to samples, after the
# firing threshold -- sampling froze at suspicion, so
# the climb that led to it is still in the ring.
if python3 - "$TMP/a1/events" <<'EVEOF'
import re, sys
lines = open(sys.argv[1]).read().splitlines()
sus = [l for l in lines if "SUSPECTED 127.0.0.1:17332" in l]
assert sus, lines
m = re.search(r"phi_threshold_effective=([0-9.]+) "
              r"phi_threshold_effective_hist=([0-9.]+) ([0-9.]+) (\d+) "
              r"phi_threshold_effective_hist_buckets=\[([0-9,]+)\] "
              r"phi_threshold_effective_hist_list=\["
              r"((?:\[\d+,[0-9.]+\],?)+)\] "
              r"phi_envelope_headroom_hist=([0-9.]+) ([0-9.]+) (\d+) "
              r"phi_envelope_headroom_hist_buckets=\[([0-9,]+)\] "
              r"phi_envelope_headroom_hist_list=\["
              r"((?:\[\d+,[0-9.]+\],?)+)\] "
              r"phi_envelope_headroom_margin=(\d+) ([0-9.]+) "
              r"phi_envelope_headroom_margin_cluster="
              r"(\d+) (\d+) (\d+) ([0-9.]+) "
              r"seed_rejoin_pending=\d+",
              sus[0])
assert m, sus[0]
latest, mx, n = float(m.group(2)), float(m.group(3)), int(m.group(4))
assert latest > 0.5 and mx >= latest and 1 <= n <= 16, m.groups()
assert sum(int(x) for x in m.group(5).split(",")) == n, m.groups()
pairs = [(int(x), float(y)) for x, y in
         re.findall(r"\[(\d+),([0-9.]+)\]", m.group(6))]
assert len(pairs) == n, pairs
assert pairs[-1][1] == latest and max(y for _, y in pairs) == mx, pairs
hlatest, hmin, hn = float(m.group(7)), float(m.group(8)), int(m.group(9))
assert hn == n and 2.0 <= hmin <= hlatest, m.groups()
assert sum(int(x) for x in m.group(10).split(",")) == hn, m.groups()
hpairs = [(int(x), float(y)) for x, y in
          re.findall(r"\[(\d+),([0-9.]+)\]", m.group(11))]
assert len(hpairs) == hn, hpairs
assert [x for x, _ in hpairs] == [x for x, _ in pairs], hpairs
assert hpairs[-1][1] == hlatest and min(y for _, y in hpairs) == hmin, hpairs
msamp, mshare = int(m.group(12)), float(m.group(13))
assert msamp == sum(1 for _, y in hpairs if y == 2.0), (msamp, hpairs)
assert abs(mshare - msamp / hn) < 0.0001, (mshare, msamp, hn)
cmem, cmargin, csamp, cshare = (int(m.group(14)), int(m.group(15)),
                                int(m.group(16)), float(m.group(17)))
# Cluster aggregate frozen at the event: C1's window is in
# it, so it covers at least C1's samples/margin samples.
assert 1 <= cmem <= 2 and csamp >= hn and cmargin >= msamp, m.groups()
assert cmargin <= csamp and abs(cshare - cmargin / csamp) < 0.0001, m.groups()
EVEOF
then
    note ok "persisted SUSPECTED freezes the threshold/headroom history summaries, lists, time at margin and cluster aggregate"
else
    note fail "persisted SUSPECTED freezes the threshold/headroom history summaries, lists, time at margin and cluster aggregate"
    grep "SUSPECTED" "$TMP/a1/events" 2>/dev/null | tail -3
fi

echo "test_phi_adaptive: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
