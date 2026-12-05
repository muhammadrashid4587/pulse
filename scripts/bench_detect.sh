#!/usr/bin/env bash
# Benchmark: crash-to-DEAD detection latency vs cluster size.
#   scripts/bench_detect.sh [3] [5] [9]
# For each size N it starts a real N-node cluster on loopback with the
# default timings, waits for convergence, SIGKILLs the last node, and
# measures how long each survivor takes to log SUSPECT and then DEAD
# for the victim — the operator-visible detection latency, whether the
# survivor detected the crash itself or learned it from gossip.
# Prints one line per size plus a summary table, and exits non-zero
# if any survivor fails to mark the victim DEAD within 5 s.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="$ROOT/pulse-node"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/pulse-bench.XXXXXX")"
SIZES="${*:-3 5 9}"
DEADLINE_S=5
BASE=$((19000 + ($$ % 400)))

FAIL=0

cleanup_size() {
    for f in "$TMP"/n*.pid; do
        [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null
    done
    sleep 0.3
    rm -f "$TMP"/n*.pid
}
trap 'cleanup_size; rm -rf "$TMP"' EXIT

# wait_for <logfile> <pattern> <timeout-seconds>
wait_for() {
    local log="$1" pat="$2" timeout="$3" i
    for i in $(seq 1 $((timeout * 5))); do
        if grep -q "$pat" "$log" 2>/dev/null; then return 0; fi
        sleep 0.2
    done
    return 1
}

# first_ts <logfile> <pattern> — seconds-since-start of the first match.
first_ts() {
    grep -m1 "$2" "$1" 2>/dev/null | sed -n 's/^\[\s*\([0-9.]*\)\].*/\1/p'
}

printf '%-6s %-14s %-14s %s\n' "nodes" "crash->SUSPECT" "crash->DEAD" "per-survivor DEAD (ms)"
for N in $SIZES; do
    case "$N" in ''|*[!0-9]*) echo "bench_detect: bad size '$N'" >&2; FAIL=1; continue;; esac
    [ "$N" -lt 2 ] && { echo "bench_detect: size must be at least 2" >&2; FAIL=1; continue; }

    victim_port=$((BASE + N))
    victim="127.0.0.1:$victim_port"
    declare -a START_WALL=()
    for i in $(seq 1 "$N"); do
        port=$((BASE + i))
        mkdir -p "$TMP/s$N-n$i"
        START_WALL[$i]=$(date +%s.%N)
        if [ "$i" -eq 1 ]; then
            (cd "$TMP/s$N-n$i" && exec "$BIN" --port "$port" --data-dir . > "$TMP/s$N-n$i.log" 2>&1 & echo $! > "$TMP/n$i.pid")
        else
            (cd "$TMP/s$N-n$i" && exec "$BIN" --port "$port" --seed "127.0.0.1:$((BASE + 1))" --data-dir . > "$TMP/s$N-n$i.log" 2>&1 & echo $! > "$TMP/n$i.pid")
        fi
    done

    converged=1
    for i in $(seq 1 "$N"); do
        wait_for "$TMP/s$N-n$i.log" "STATUS alive=$N suspect=0 dead=0 total=$N" 10 || converged=0
    done
    if [ "$converged" -eq 0 ]; then
        echo "bench_detect: $N nodes did not converge" >&2
        FAIL=1
        cleanup_size
        continue
    fi

    kill_time=$(date +%s.%N)
    kill -9 "$(cat "$TMP/n$N.pid")"

    worst_suspect_ms=-1
    worst_dead_ms=-1
    dead_list=""
    for i in $(seq 1 $((N - 1))); do
        log="$TMP/s$N-n$i.log"
        if ! wait_for "$log" "DEAD $victim" "$DEADLINE_S"; then
            echo "bench_detect: node $i did not mark $victim DEAD within ${DEADLINE_S}s" >&2
            FAIL=1
            continue
        fi
        suspect_ms=$(awk -v s="${START_WALL[$i]}" -v k="$kill_time" -v t="$(first_ts "$log" "SUSPECT $victim")" 'BEGIN { printf "%.0f", (s + t - k) * 1000 }')
        dead_ms=$(awk -v s="${START_WALL[$i]}" -v k="$kill_time" -v t="$(first_ts "$log" "DEAD $victim")" 'BEGIN { printf "%.0f", (s + t - k) * 1000 }')
        [ "$suspect_ms" -gt "$worst_suspect_ms" ] && worst_suspect_ms=$suspect_ms
        [ "$dead_ms" -gt "$worst_dead_ms" ] && worst_dead_ms=$dead_ms
        dead_list="$dead_list $dead_ms"
    done

    if [ "$worst_dead_ms" -ge 0 ]; then
        printf '%-6s %-14s %-14s%s\n' "$N" "${worst_suspect_ms} ms" "${worst_dead_ms} ms" "$dead_list"
    else
        printf '%-6s %-14s %-14s %s\n' "$N" "-" "-" "(no survivor saw DEAD)"
    fi
    cleanup_size
done

[ "$FAIL" -eq 0 ] && echo "bench_detect: all sizes detected within ${DEADLINE_S}s"
exit "$FAIL"
