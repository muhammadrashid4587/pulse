/* Unit tests for the TCP control plane dispatch (RELOAD, 0.25.0;
 * PEERS, 0.27.0; peer-file state in METRICS/JSON, 0.28.0; WATCH,
 * 0.29.0):
 * fake hooks serve canned state, and the test drives the real
 * control_listen / control_serve over loopback, checking the exact
 * reply lines for RELOAD success, no peer file, an unreadable file,
 * and a node with no reload hook — plus PEERS lines (id, state,
 * last-seen, source) for a canned table, and MEMBERS on an empty
 * table and an unknown command, so the dispatch around RELOAD is
 * covered too. METRICS and JSON (0.28.0) are covered the same way:
 * the peer-file path, last reload time / last mtime, and the counts
 * from the last load ride in the METRICS line and as a "peer_file"
 * object in JSON, each member carries its "source" in JSON, and a
 * node with no peer file (or no peer-file hook) reports "-" / null
 * instead. The node-level merge itself is covered by the
 * integration test (tests/test_reload.sh) and the SIGHUP reload
 * tests; PEERS provenance end to end is covered by
 * tests/test_peers.sh, and the METRICS/JSON exposure end to end by
 * tests/test_peerfile_metrics.sh. WATCH (0.29.0) is covered two
 * ways: the event log itself (record / wait order, timeout, wakeup
 * on record, and the gap when the ring overflows), and the stream
 * over the control plane (OK, a SNAPSHOT of the canned table, then
 * live EVENT lines for events recorded after connecting, with
 * one-shot commands still answering while the stream is open, and
 * a clean ERR with no watch hooks). The WATCH events end to end —
 * a join, a suspect and a revival, a death, a LEAVE drop — are
 * covered by tests/test_watch.sh. WATCH filtering (0.30.0) is
 * covered here too: a filtered stream's snapshot holds only the
 * filtered peer, only matching events arrive, and a bad filter is
 * refused up front; the filter end to end is covered by
 * tests/test_watch_filter.sh. WATCH state filtering (0.39.0) is
 * covered here too: a STATE SUSPECT,DEAD stream snapshots only
 * the canned DEAD member and carries only SUSPECTED and DEAD
 * events — JOINED, DROPPED and REVIVED are filtered out —
 * while a STATE ALIVE stream snapshots the three ALIVE members
 * and not the dead one, and a bad STATE is refused up front; the
 * state filter end to end is covered by
 * tests/test_watch_state_filter.sh. WATCH replay / resume (0.31.0) is
 * covered here too: FROM <seq> replays the buffered events from
 * that seq after the snapshot and END, before live events; a FROM
 * below the oldest buffered event replays from the oldest instead,
 * after a GAP line; FROM 0 replays from the oldest; a FROM past
 * the latest starts live; and a bad FROM is refused up front; the
 * replay end to end is covered by tests/test_watch_replay.sh. WATCH
 * heartbeat (0.32.0) is covered here too: a live WATCH on a quiet
 * stream sends a HEARTBEAT line with the current unix time once 5 s
 * pass with nothing sent, and a second one about 5 s later, with no
 * EVENT line in between; the heartbeat end to end is covered by
 * tests/test_watch_heartbeat.sh. WATCH subscriber count (0.33.0) is
 * covered here too: METRICS and JSON report the number of WATCH
 * streams connected right now and the sessions served since startup,
 * rising as watchers connect and falling as they go away; the count
 * end to end is covered by tests/test_watch_subscribers.sh. WATCH
 * delivery / drop counts (0.34.0) are covered here too: each stream
 * counts the EVENT lines it sent, the events its filter skipped,
 * and the events it lost to a gap in the event ring, and METRICS
 * and JSON report the totals plus a per-stream breakdown keyed by
 * session number; the counts end to end are covered by
 * tests/test_watch_delivery.sh. WATCH backpressure / pause
 * (0.37.0) is covered here too: a stream paused with "WATCH PAUSE
 * <session>" stops consuming events — one recorded while it is
 * paused never reaches it — and METRICS / JSON report it paused,
 * and "WATCH RESUME <session>" resumes it with the held event
 * replayed from the ring; pausing an already-paused stream and
 * resuming a running one answer OK again, and a bad pause /
 * resume (unknown session, non-numeric session, missing session)
 * is refused up front. The pause end to end — including the gap
 * when a paused stream's resume point scrolls out of a small ring
 * — is covered by tests/test_watch_backpressure.sh. Prometheus exposition format
 * (0.35.0) is covered here too: the same values as counters,
 * gauges, a real detection-latency histogram and one
 * pulse_member_info gauge per member, with the peer-file gauges
 * present only when the node runs with --peer-file, and zero
 * samples meaning 0 means/maxima and an all-zero histogram; the
 * exposition end to end is covered by tests/test_prometheus.sh.
 * Per-member probe RTT (0.40.0) is covered here too: the last and
 * mean direct-probe RTT ride as pulse_member_rtt_ms and
 * pulse_member_rtt_mean_ms gauges, one line per member that
 * answered a probe, with self and a never-heard-from peer absent
 * entirely; the RTT end to end is covered by
 * tests/test_prometheus.sh. Per-member phi in METRICS (0.44.0)
 * is covered here too: with phi mode on, a "PHI <id> <value>"
 * line rides after the METRICS line for the peer with canned
 * phi history, and no PHI line at all for self, a peer with no
 * history, or a never-heard-from peer — and with phi mode off
 * there is no PHI line for anyone. Per-member phi history in
 * METRICS (0.86.0) is covered here too: with phi mode on, a
 * "PHIHIST <id> <latest> <max> <samples>" line rides after the
 * PHI lines for the peer with canned phi history — the canned
 * 17901 ([0.08, 0.30, 0.80]) reads latest 0.80, max 0.80, 3
 * samples — and no PHIHIST line at all for self, a peer with no
 * history, or a never-heard-from peer — and with phi mode off
 * there is no PHIHIST line for anyone. The phi suspicion threshold
 * in METRICS (0.45.0) is covered here too: the METRICS line
 * carries phi_threshold from the hook (5.50 in this harness),
 * and with no hook it reports the default 8.00. The same
 * threshold in JSON (0.46.0) is covered here too: the JSON
 * object carries a top-level "phi_threshold" number from the
 * hook, and with no hook it reports the default 8.00. Per-member
 * probe RTT in METRICS (0.63.0) is covered here too: one "RTT
 * <id> <last> <mean> <max>" line rides after the LASTSEEN lines
 * for each member that answered a probe — the canned 17901 (last
 * 3, mean 2, max 7) and 17903 (last 0, mean 0, max 0) — with self
 * and the never-heard-from peer absent; the RTT end to end is
 * covered by tests/test_rtt_metrics.sh. Per-member probe-RTT
 * histogram in METRICS (0.85.0) is covered here too: one
 * "RTTHIST <id> [a,b,c,d,e]" line rides after the RTT lines for
 * each member that answered a probe — the canned 17901
 * ([2,1,1,0,0]) and 17903 ([1,0,0,0,0]) — with self and the
 * never-heard-from peer absent; the histogram end to end is
 * covered by tests/test_rtt_hist_member.sh. Per-member worst probe
 * RTT (0.64.0) is covered here too: each member carries
 * "rtt_max_ms" in JSON (7 for the canned 17901, 0 for 17903,
 * null for self and the never-heard-from peer) and a
 * pulse_member_rtt_max_ms gauge in PROMETHEUS under the same rule
 * as the last and mean gauges; the worst RTT end to end is covered
 * by tests/test_prometheus.sh. Worst probe RTT in METRICS
 * (0.65.0) is the same max as the fourth RTT field, covered by
 * the exact canned lines above. Per-member probe counts (0.66.0)
 * are covered here too: each member carries "probes_sent" /
 * "probes_answered" in JSON (5 / 4 for the canned 17901, 2 / 1
 * for 17903, 0 / 0 for self and the never-heard-from peer), one
 * "PROBES <id> <sent> <answered>" line per probed member rides
 * after the RTTHIST lines in METRICS, and
 * pulse_member_probes_sent_total / pulse_member_probes_answered_total
 * counters ride in PROMETHEUS under the same rule; the counts end
 * to end are covered by tests/test_probe_counts.sh. Per-member
 * probe-rate history in METRICS and PROMETHEUS (0.74.0) is covered
 * here too: one "RATEHIST <id> <latest> <min> <samples>" line rides
 * after the LOWRATE lines in METRICS for each member with at least
 * one sample — the canned 17901 ([1.00, 0.80]), 17903 ([0.20,
 * 0.20]) and the DEAD 17902 ([0.00], frozen) — with self absent,
 * and the same histories ride in PROMETHEUS as latest / min /
 * samples gauges plus a real histogram per member (cumulative
 * buckets at le 0.5, 0.75, 0.9, 0.95, 1.0 and +Inf, with _sum and
 * _count); the history end to end is covered by
 * tests/test_prometheus.sh. The flap counter (0.75.0) is covered
 * here too: each member carries "flap_count" / "flaps_10m" in
 * JSON (2 / 2 for the canned 17901, 1 / 1 for the DEAD 17902, 0 /
 * 0 for self and the never-flapped 17903), one "FLAP <id>
 * <count> <recent>" line rides after the RATEHIST lines in
 * METRICS for each member with at least one flap, and
 * pulse_member_flap_count_total / pulse_member_flaps_10m ride in
 * PROMETHEUS under the same rule; the counter end to end is
 * covered by tests/test_flap_counter.sh. The flap-rate warning
 * (0.76.0) is covered here too: each member carries a
 * "flap_rate" flag in JSON (true for the canned 17901 with the
 * threshold at 2, false for the DEAD 17902, self and the
 * never-flapped 17903), a "flap_rate_peers" count rides in the
 * metrics object, one "FLAPRATE <id> <flaps>" line rides after
 * the FLAP lines in METRICS for each member that counts as
 * flap-rate, and pulse_flap_rate_peers rides in PROMETHEUS; the
 * warning end to end is covered by tests/test_flaprate.sh. Per-member
 * detection latency (0.81.0) is covered here too: each member carries
 * "detect_ms" / "detect_mean_ms" / "detect_max_ms" / "detect_samples"
 * and "suspect_dead_ms" / "suspect_dead_mean_ms" / "suspect_dead_max_ms"
 * / "suspect_dead_samples" in JSON (203 / 225 / 300 / 2 and 301 / 301 /
 * 302 / 2 for the canned 17901; nulls and 0 samples for the detect half
 * of the never-heard-from DEAD 17902, but 1000 / 1000 / 1000 / 1 for
 * its suspect-dead half; nulls and 0 on both halves for self and the
 * never-suspected 17903), one "DETECT <id> <last> <mean> <max>
 * <samples>" line rides after the FLAP lines in METRICS for each member
 * with at least one locally measured suspicion and one "SUSPECTDEAD
 * <id> <last> <mean> <max> <samples>" line after it for each member
 * with at least one locally swept death, and the same eight values ride
 * in PROMETHEUS as pulse_member_detect_ms / _mean_ms / _max_ms /
 * _samples and pulse_member_suspect_dead_ms / _mean_ms / _max_ms /
 * _samples gauges under the same rule; the latency end to end is
 * covered by tests/test_detect_latency.sh. */
#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "control.h"
#include "events.h"
#include "member.h"
#include "metrics.h"

static int checks = 0, failures = 0;

#define CHECK(cond) do { \
    checks++; \
    if (!(cond)) { \
        failures++; \
        printf("FAIL line %d: %s\n", __LINE__, #cond); \
    } \
} while (0)

/* What the fake reload hook reports. 0 = success, 1 = no peer file,
 * 2 = unreadable file. */
static int g_reload_mode = 0;

/* What the fake peer-file-state hook reports (0.28.0). 0 = a peer
 * file with a last load, 1 = no peer file. */
static int g_peerfile_mode = 0;

static void peer_file_state_hook(void *ctx, pulse_peer_file_state_t *out) {
    (void)ctx;
    memset(out, 0, sizeof *out);
    if (g_peerfile_mode == 0) {
        out->have_file = 1;
        snprintf(out->path, sizeof out->path, "/tmp/peers");
        out->last_reload_unix = 1700000000;
        out->last_mtime_unix = 1699999000;
        out->peers = 3;
        out->added = 1;
        out->dropped = 0;
        out->kept = 1;
        out->bad = 0;
    }
}

/* Canned membership for PEERS: self, a --seed peer (heard from
 * recently), a --peer-file peer (heard from recently), and a
 * discovered peer never heard from (last_seen_ms 0). g_peers_empty
 * makes the snapshot return an empty table instead. */
static int g_peers_empty = 0;

/* Full table for the PROMETHEUS growth test (0.82.0): 64 members,
 * self plus 63 peers, every peer fully instrumented — the same
 * canned values the 17901 peer carries, on every peer — so the
 * reply is over 200 KB, past the old 64 KB fixed buffer that
 * used to overflow and send nothing. Set directly, like the
 * canned 17901 above: the real transitions are covered in
 * test_member.c and end to end in the integration tests. */
static int g_full_table = 0;

/* Suspect peer for the SNAPSHOT suspect_ms check (1.19.0): the
 * canned table has no SUSPECT member, so this flips the
 * peer-file peer to SUSPECT, suspected 2500 ms ago. */
static int g_suspect_mode = 0;

static void snapshot_full_table(member_table_t *out) {
    int64_t now = pulse_now_ms();
    struct sockaddr_storage addr;
    memset(&addr, 0, sizeof addr);
    member_t *m;
    m = member_add(out, "127.0.0.1:17999", &addr, 1);
    if (m) m->last_seen_ms = now;
    for (int i = 0; i < PULSE_MAX_MEMBERS - 1; i++) {
        char id[PULSE_ID_LEN];
        snprintf(id, sizeof id, "127.0.0.1:%d", 18000 + i);
        m = member_add(out, id, &addr, 1);
        if (!m) break;
        m->last_seen_ms = now;
        /* Time since last gossip per member (0.90.0): every peer
         * was heard gossiping from just now, like it was heard
         * from — so the growth test's 64th member renders in the
         * new gauge family too. */
        m->last_gossip_ms = now;
        m->flap_count = 2;
        m->flap_hist_ms[0] = now - 3000;
        m->flap_hist_ms[1] = now - 1000;
        m->flap_hist_count = 2;
        m->flap_hist_head = 2;
        m->detect_last_ms = 203;
        m->detect_sum_ms = 450;
        m->detect_samples = 2;
        m->detect_max_ms = 300;
        m->detect_hist[1] = 1; /* 150 */
        m->detect_hist[2] = 1; /* 300 */
        m->suspect_dead_last_ms = 301;
        m->suspect_dead_sum_ms = 602;
        m->suspect_dead_samples = 2;
        m->suspect_dead_max_ms = 302;
        m->suspect_dead_hist[2] = 2; /* 301, 302 */
        m->refute_last_ms = 120;
        m->refute_sum_ms = 420;
        m->refute_samples = 2;
        m->refute_max_ms = 300;
        m->refute_hist[1] = 1;
        m->refute_hist[2] = 1;
        int base = 1000 + i * 10;
        for (int j = 0; j < 4; j++)
            member_note_probe_sent(out, id, base + j);
        for (int j = 0; j < 4; j++)
            member_note_probe_answered(out, id, base + j);
        member_sample_probe_rate(m, now - 200);
        member_note_probe_sent(out, id, base + 4);
        member_sample_probe_rate(m, now - 100);
        m->rtt_ms = 3;
        m->rtt_sum_ms = 10;
        m->rtt_samples = 4;
        m->rtt_max_ms = 7;
        /* Per-member probe-RTT histogram (0.83.0): the four
         * canned samples (3, 7, 0, 0) bucket as [2,1,1,0,0] —
         * two sub-millisecond, one in 1-4, one in 5-9 — so the
         * cumulative buckets read 2, 3, 4, 4, 4 with sum 10
         * over 4 samples. Set directly, like the canned RTT
         * above: the real bucketing is covered in test_member.c. */
        m->rtt_hist[0] = 2;
        m->rtt_hist[1] = 1;
        m->rtt_hist[2] = 1;
        m->probes_sent = 5;
        m->probes_answered = 4;
        phi_heartbeat(&m->phi, now - 10000);
        phi_heartbeat(&m->phi, now - 9900);
        phi_heartbeat(&m->phi, now - 9800);
        phi_sample(&m->phi, now - 9800);
        phi_sample(&m->phi, now - 9700);
        phi_sample(&m->phi, now - 9600);
        for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
            m->traffic_sent[k] = 10 + k;
            m->traffic_recv[k] = 9 + k;
        }
    }
}

static void snapshot_hook(void *ctx, member_table_t *out) {
    (void)ctx;
    member_table_init(out);
    if (g_peers_empty) return;
    if (g_full_table) { snapshot_full_table(out); return; }
    int64_t now = pulse_now_ms();
    struct sockaddr_storage addr;
    memset(&addr, 0, sizeof addr);
    member_t *m;
    m = member_add(out, "127.0.0.1:17999", &addr, 1);
    if (m) m->last_seen_ms = now;
    m = member_add(out, "127.0.0.1:17901", &addr, 1);
    if (m) {
        m->last_seen_ms = now;
        /* Time since last gossip per member (0.90.0): heard
         * gossiping from just now, like it was heard from — so
         * METRICS carries a LASTGOSSIP line and PROMETHEUS a
         * pulse_member_last_gossip_ms sample for this peer. */
        m->last_gossip_ms = now;
        /* Flap counter (0.75.0): two completed ALIVE -> SUSPECT
         * -> ALIVE cycles, both inside the 10-minute window —
         * so the canned peer reads flap_count 2, flaps_10m 2.
         * Set directly, like the canned RTT and probe counts
         * below: driving the cycles through member_mark_alive
         * would add heartbeats that move the canned phi
         * history, and the real transitions are covered in
         * test_member.c. */
        m->flap_count = 2;
        m->flap_hist_ms[0] = now - 3000;
        m->flap_hist_ms[1] = now - 1000;
        m->flap_hist_count = 2;
        m->flap_hist_head = 2;
        /* Per-member detection latency (0.81.0): two locally
         * measured suspicions — last 203, sum 450 over 2
         * samples (mean 225), worst 300 — and two locally
         * swept deaths — last 301, sum 602 over 2 (mean 301),
         * worst 302. Set directly, like the canned RTT and
         * probe counts above: the real transitions are covered
         * in test_member.c and end to end in
         * tests/test_detect_latency.sh. */
        m->detect_last_ms = 203;
        m->detect_sum_ms = 450;
        m->detect_samples = 2;
        m->detect_max_ms = 300;
        m->detect_hist[1] = 1; /* 150 */
        m->detect_hist[2] = 1; /* 300 */
        m->suspect_dead_last_ms = 301;
        m->suspect_dead_sum_ms = 602;
        m->suspect_dead_samples = 2;
        m->suspect_dead_max_ms = 302;
        m->suspect_dead_hist[2] = 2; /* 301, 302 */
        m->refute_last_ms = 120;
        m->refute_sum_ms = 420;
        m->refute_samples = 2;
        m->refute_max_ms = 300;
        m->refute_hist[1] = 1;
        m->refute_hist[2] = 1;
        /* Probe RTT (0.40.0): answered probes, last 3 ms, mean 2
         * over 4 samples — so PROMETHEUS has a real rtt gauge to
         * check for this peer. Worst RTT (0.64.0): 7 ms, the
         * largest of the four samples (3, 7, 0, 0 sum to 10).
         * Probe counts (0.66.0): 5 sent, 4 answered — one probe
         * went unanswered, so the success rate is 4/5, not 1.
         * Recent-probe window (0.68.0): the same 5 sent / 4
         * answered in the window — rate 0.80, healthy at a 0.5
         * threshold — recorded through the real send/answer
         * functions first, then the lifetime counts are set to
         * the canned values (the window and the lifetime counts
         * are independent measurements of the same probes). */
        member_note_probe_sent(out, "127.0.0.1:17901", 301);
        member_note_probe_sent(out, "127.0.0.1:17901", 302);
        member_note_probe_sent(out, "127.0.0.1:17901", 303);
        member_note_probe_sent(out, "127.0.0.1:17901", 304);
        member_note_probe_answered(out, "127.0.0.1:17901", 301);
        member_note_probe_answered(out, "127.0.0.1:17901", 302);
        member_note_probe_answered(out, "127.0.0.1:17901", 303);
        member_note_probe_answered(out, "127.0.0.1:17901", 304);
        /* Probe-rate history (0.74.0): sample the rate at 1.00
         * (4 sent / 4 answered) before the fifth probe goes out
         * unanswered, then at 0.80 — so the history is [1.00,
         * 0.80]: latest 0.80, min 0.80, 2 samples. */
        member_sample_probe_rate(m, now - 200);
        member_note_probe_sent(out, "127.0.0.1:17901", 305);
        member_sample_probe_rate(m, now - 100);
        m->rtt_ms = 3;
        m->rtt_sum_ms = 10;
        m->rtt_samples = 4;
        m->rtt_max_ms = 7;
        /* Per-member probe-RTT histogram (0.83.0): the four
         * canned samples (3, 7, 0, 0) bucket as [2,1,1,0,0] —
         * two sub-millisecond, one in 1-4, one in 5-9 — so the
         * cumulative buckets read 2, 3, 4, 4, 4 with sum 10
         * over 4 samples. Set directly, like the canned RTT
         * above: the real bucketing is covered in test_member.c. */
        m->rtt_hist[0] = 2;
        m->rtt_hist[1] = 1;
        m->rtt_hist[2] = 1;
        m->probes_sent = 5;
        m->probes_answered = 4;
        /* Per-member indirect counters (1.10.0): 6 PING_REQs sent
         * for this peer (two relays each for three escalations),
         * 2 answered after escalation, 1 expired unanswered with
         * a relay, none relay-less. Set directly, like the probe
         * counts; the real counting is covered in test_member.c
         * and end to end in tests/test_indirect_member.sh. */
        m->indirect_requested = 6;
        m->indirect_answered = 2;
        m->indirect_unanswered = 1;
        m->indirect_relayless = 0;
        /* Per-member relay counters (1.12.0): 4 relayed probes
         * about this peer forwarded, 1 expired, 2 dropped with
         * the relay table full. Set directly, like the indirect
         * counts; the real counting is covered in test_member.c
         * and end to end in tests/test_indirect_relay_member.sh. */
        m->relay_forwarded = 4;
        m->relay_expired = 1;
        m->relay_dropped = 2;
        /* Gossip traffic (0.80.0): per-kind counts summing to
         * 120 sent / 118 received — so the SNAPSHOT line
         * (1.18.0) carries the totals and the kind arrays in
         * PING/ACK/PING_REQ/JOIN/GOSSIP/SYNC order. Set
         * directly, like the probe counts; the real counting
         * is covered in test_member.c and end to end in
         * tests/test_traffic_counters.sh. */
        {
            static const int64_t sent_kinds[PULSE_TRAFFIC_KINDS] =
                {40, 30, 2, 1, 25, 22};
            static const int64_t recv_kinds[PULSE_TRAFFIC_KINDS] =
                {38, 28, 1, 1, 24, 26};
            for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
                m->traffic_sent[k] = sent_kinds[k];
                m->traffic_recv[k] = recv_kinds[k];
            }
        }
        /* Member metadata (1.21.0): two annotations, so the
         * SNAPSHOT line carries meta=role=worker,zone=us-east-1
         * after the per-kind traffic and before the indirect
         * counters, in EVENT-log position; the peer-file peer
         * and self carry none, the DEAD peer below keeps its
         * one annotation until GC. */
        member_meta_set(m, "role", "worker");
        member_meta_set(m, "zone", "us-east-1");
        /* Phi history (0.42.0): two 100 ms intervals, last
         * heartbeat ~9.8 s ago — so the live phi at scrape time
         * is pinned at the 30.00 cap (the gap is ~97 floored
         * spreads, erfc underflows to 0) and PROMETHEUS has a
         * real phi gauge to check for this peer. The peer-file
         * peer below gets no phi history, so it has no gauge. */
        phi_heartbeat(&m->phi, now - 10000);
        phi_heartbeat(&m->phi, now - 9900);
        phi_heartbeat(&m->phi, now - 9800);
        /* Phi history samples (0.51.0): three samples as the peer
         * went quiet — 0.08, 0.30, 0.80 — so PROMETHEUS has real
         * history gauges to check for this peer. */
        phi_sample(&m->phi, now - 9800);
        phi_sample(&m->phi, now - 9700);
        phi_sample(&m->phi, now - 9600);
        /* Effective-threshold history (1.78.0, headroom
         * 1.82.0): two sampled
         * bars at the 5.50 floor the hooks report — 5.50
         * before any envelope, then 7.50 with the envelope
         * canned at 5.50 (plus the 2.0 margin) — and the
         * envelope reset to 0 after, so the live bar every
         * other check reads stays the 5.50 floor. */
        member_sample_phi_threshold_effective(m, 5.5, now - 200);
        /* Envelope-headroom history (1.82.0) beside it:
         * 5.50 before any envelope (the floor), then 2.00
         * with the envelope canned at 5.50 (bar 7.50, the
         * margin exactly). */
        member_sample_phi_envelope_headroom(m, 5.5, now - 200);
        m->phi.healthy_max = 5.5;
        member_sample_phi_threshold_effective(m, 5.5, now - 100);
        member_sample_phi_envelope_headroom(m, 5.5, now - 100);
        m->phi.healthy_max = 0.0;
    }
    m = member_add(out, "127.0.0.1:17903", &addr, 2);
    if (m) {
        m->last_seen_ms = now;
        /* Time since last gossip per member (0.90.0): heard
         * gossiping from just now, like the seed peer — so the
         * peer-file peer carries a LASTGOSSIP line and a
         * pulse_member_last_gossip_ms sample too. */
        m->last_gossip_ms = now;
        /* A sub-millisecond probe: last and mean both 0, which is
         * a real value, not a missing one — and the worst is 0
         * too (0.64.0), a real worst case, not a missing one.
         * Probe counts (0.66.0): 2 sent, 1 answered — half its
         * probes went unanswered, so the rate is 1/2.
         * Recent-probe window (0.68.0): 5 sent / 1 answered in
         * the window — rate 0.20, low at a 0.5 threshold — so
         * this is the canned low-rate peer; the window is its
         * own recent history, independent of the 2 / 1 lifetime
         * counts above. */
        member_note_probe_sent(out, "127.0.0.1:17903", 401);
        member_note_probe_sent(out, "127.0.0.1:17903", 402);
        member_note_probe_sent(out, "127.0.0.1:17903", 403);
        member_note_probe_sent(out, "127.0.0.1:17903", 404);
        member_note_probe_sent(out, "127.0.0.1:17903", 405);
        member_note_probe_answered(out, "127.0.0.1:17903", 401);
        /* Probe-rate history (0.74.0): two samples at the same
         * 0.20 rate — latest 0.20, min 0.20, 2 samples — so the
         * low-rate peer's history shows the dip, not just its
         * live rate. */
        member_sample_probe_rate(m, now - 200);
        member_sample_probe_rate(m, now - 100);
        m->rtt_ms = 0;
        m->rtt_sum_ms = 0;
        m->rtt_samples = 1;
        m->rtt_max_ms = 0;
        /* Per-member probe-RTT histogram (0.83.0): the single
         * canned 0 ms sample buckets as [1,0,0,0,0], so every
         * cumulative bucket reads 1 with sum 0 over 1 sample.
         * Set directly, like the canned RTT above. */
        m->rtt_hist[0] = 1;
        m->probes_sent = 2;
        m->probes_answered = 1;
        /* Per-member indirect counters (1.10.0): relay-less only —
         * 3 escalations expired with no relay to ask, so this
         * member still gets an INDIRECT line and Prometheus
         * samples with requested 0. */
        m->indirect_relayless = 3;
        /* Per-member relay counters (1.12.0): dropped only — 5
         * PING_REQs about this peer shed with the relay table
         * full, so this member still gets a RELAY line and
         * Prometheus samples with forwarded 0. */
        m->relay_dropped = 5;
        if (g_suspect_mode) {
            m->state = MEMBER_SUSPECT;
            m->state_since_ms = now - 2500;
        }
    }
    m = member_add(out, "127.0.0.1:17902", &addr, 1);
    if (m) {
        /* Flap counter (0.75.0): one completed ALIVE -> SUSPECT
         * -> DEAD cycle, inside the window — the DEAD peer keeps
         * its flap count until GC, like its frozen probe-rate
         * history. */
        member_mark_suspect(out, "127.0.0.1:17902", now - 5000);
        member_mark_dead(out, "127.0.0.1:17902", now - 4000);
        m->state = MEMBER_DEAD;
        m->last_seen_ms = 0; /* never heard from */
        /* Per-member detection latency (0.81.0): no detect
         * sample — the peer was never heard from, so it has no
         * heartbeat gap to measure — but one suspect-dead
         * sample: it sat SUSPECT for 1000 ms (now - 5000 to now
         * - 4000) before the sweep declared it DEAD, so the
         * DEAD peer keeps its duration until GC, like its flap
         * count. Set directly, like the canned 17901 above. */
        m->suspect_dead_last_ms = 1000;
        m->suspect_dead_sum_ms = 1000;
        m->suspect_dead_samples = 1;
        m->suspect_dead_max_ms = 1000;
        m->suspect_dead_hist[4] = 1; /* 1000 boundary */
        /* No probe ever answered: rtt_ms stays -1, so PROMETHEUS
         * has no rtt gauge for this peer (0.40.0). Recent-probe
         * window (0.68.0): 5 sent / 0 answered — rate 0.00, a
         * real measurement of a peer that never answered — but
         * the peer is DEAD, so it never counts as low-probe-rate:
         * the flag is only for a peer still ALIVE. The lifetime
         * counts stay 0 / 0 here, so the canned PROBES and
         * probe-counter expectations below still hold: the window
         * is its own recent history, independent of them. */
        member_note_probe_sent(out, "127.0.0.1:17902", 501);
        member_note_probe_sent(out, "127.0.0.1:17902", 502);
        member_note_probe_sent(out, "127.0.0.1:17902", 503);
        member_note_probe_sent(out, "127.0.0.1:17902", 504);
        member_note_probe_sent(out, "127.0.0.1:17902", 505);
        /* Probe-rate history (0.74.0): one sample at 0.00 — the
         * DEAD peer keeps its frozen history, latest 0.00, min
         * 0.00, 1 sample, like its frozen phi history. */
        member_sample_probe_rate(m, now - 100);
        m->probes_sent = 0;
        m->probes_answered = 0;
        /* Member metadata (1.21.0): the DEAD peer keeps its
         * annotation on the snapshot until GC, like its flap
         * count and frozen histories. */
        member_meta_set(m, "role", "api");
    }
}

static const char *peer_source_hook(void *ctx, const char *id) {
    (void)ctx;
    if (strcmp(id, "127.0.0.1:17999") == 0) return "self";
    if (strcmp(id, "127.0.0.1:17901") == 0) return "seed";
    if (strcmp(id, "127.0.0.1:17903") == 0) return "peer-file";
    return "discovered";
}

/* What the fake metrics hook reports (PROMETHEUS, 0.35.0). 0 = all
 * zeros (the METRICS exact-line test depends on it); 1 = nonzero
 * counts and latency samples, so the Prometheus counters, gauges
 * and histogram buckets have real values to check. */
static int g_metrics_mode = 0;

static void metrics_hook(void *ctx, pulse_metrics_t *out) {
    (void)ctx;
    memset(out, 0, sizeof *out);
    if (g_metrics_mode == 2) {
        /* Snapshot seed-rejoin failures (1.47.0), backoff
         * (1.48.0) and last-rejoin time (1.49.0): only the
         * canned seed peer (17901) is a re-joined seed,
         * count 3 with a live streak of 2, a 20 s wait
         * before the next re-JOIN and a last attempt at
         * 1700000100000 unix ms, so its SNAPSHOT line — and
         * no other — carries all four trailing fields. */
        out->seed_rejoins = 3;
        out->seed_rejoin_seed_count = 1;
        snprintf(out->seed_rejoins_by_seed[0].id, PULSE_ID_LEN,
                 "127.0.0.1:17901");
        out->seed_rejoins_by_seed[0].count = 3;
        out->seed_rejoins_by_seed[0].failures = 2;
        out->seed_rejoins_by_seed[0].next_delay_ms = 20000;
        out->seed_rejoins_by_seed[0].last_rejoin_unix_ms =
            1700000100000LL;
    }
    if (g_metrics_mode == 1) {
        out->suspected = 2;
        out->dead = 1;
        out->refutes = 1;
        out->joins = 3;
        out->seed_rejoins = 2;
        /* Per-seed breakdown (0.54.0): the 2 rejoins split across
         * two seeds, one each, so the labelled counter has two
         * samples that sum to the total. */
        out->seed_rejoin_seed_count = 2;
        snprintf(out->seed_rejoins_by_seed[0].id, PULSE_ID_LEN,
                 "127.0.0.1:17101");
        out->seed_rejoins_by_seed[0].count = 1;
        /* Per-seed last rejoin (0.55.0): the wall-clock time of
         * each seed's most recent re-JOIN, as unix ms — distinct
         * values, so the checks prove each seed carries its own
         * timestamp, not a shared one. */
        out->seed_rejoins_by_seed[0].last_rejoin_unix_ms = 1700000100000LL;
        /* Per-seed rejoin backoff (0.56.0): the delay in ms before
         * the next re-JOIN to each seed — 17101 is mid-backoff at
         * 10 s after one failure, 17103 came back so its backoff
         * reset to 0, so the checks prove each seed carries its
         * own delay, not a shared one, and that 0 means healthy
         * rather than missing. */
        out->seed_rejoins_by_seed[0].failures = 1;
        out->seed_rejoins_by_seed[0].next_delay_ms = 10000;
        out->seed_rejoins_by_seed[0].next_due_ms = 60000;
        out->seed_rejoins_by_seed[1].failures = 0;
        out->seed_rejoins_by_seed[1].next_delay_ms = 0;
        out->seed_rejoins_by_seed[1].next_due_ms = 0;
        snprintf(out->seed_rejoins_by_seed[1].id, PULSE_ID_LEN,
                 "127.0.0.1:17103");
        out->seed_rejoins_by_seed[1].count = 1;
        out->seed_rejoins_by_seed[1].last_rejoin_unix_ms = 1700000200000LL;
        out->adaptive_fast_cycles = 5;
        out->suspect_refuted = 1;
        /* Relayed indirect probes expired (1.3.0): three unanswered
         * relays swept, so the PROMETHEUS gauge below reads 3. */
        out->indirect_expired = 3;
        /* Dropped indirect probes (1.4.0): four PING_REQs arrived
         * while the relay table was full, so the PROMETHEUS gauge
         * below reads 4. */
        out->indirect_dropped = 4;
        /* Forwarded indirect probes (1.5.0): five relayed probes
         * whose target answered, so the ACK was forwarded back to
         * the requester and the PROMETHEUS gauge below reads 5. */
        out->indirect_forwarded = 5;
        /* Requested indirect probes (1.6.0): six PING_REQs this
         * node sent as a requester, so the PROMETHEUS gauge
         * below reads 6. */
        out->indirect_requested = 6;
        /* Answered indirect probes (1.7.0): seven direct probes
         * answered after this node escalated them, so the
         * PROMETHEUS gauge below reads 7. */
        out->indirect_answered = 7;
        /* Unanswered indirect probes (1.8.0): eight direct probes
         * never answered after this node escalated them, so the
         * peer was suspected and the PROMETHEUS gauge below
         * reads 8. */
        out->indirect_unanswered = 8;
        /* Relay-less indirect probes (1.9.0): nine direct probes
         * escalated with no relay available to ask, so no
         * PING_REQ went out and the PROMETHEUS gauge below
         * reads 9. */
        out->indirect_relayless = 9;
        /* Two detection samples, 150 and 300 ms: mean 225, max 300,
         * one in the 100-249 bucket and one in the 250-499 bucket. */
        out->detect_samples = 2;
        out->detect_sum_ms = 450;
        out->detect_max_ms = 300;
        out->detect_hist[1] = 1;
        out->detect_hist[2] = 1;
        out->suspect_dead_samples = 1;
        out->suspect_dead_sum_ms = 301;
        out->suspect_dead_max_ms = 301;
        out->suspect_dead_hist[2] = 1; /* 301 in 250-499 (1.25.0) */
        out->refute_samples = 1;
        out->refute_sum_ms = 120;
        out->refute_max_ms = 120;
        out->refute_hist[1] = 1; /* 120 in 100-249 (1.26.0) */
        /* Five probe-RTT samples, one per bucket (0.48.0): 0, 2, 7,
         * 25 and 80 ms — mean 22, max 80, hist [1,1,1,1,1]. */
        out->rtt_samples = 5;
        out->rtt_sum_ms = 114;
        out->rtt_max_ms = 80;
        out->rtt_hist[0] = 1;
        out->rtt_hist[1] = 1;
        out->rtt_hist[2] = 1;
        out->rtt_hist[3] = 1;
        out->rtt_hist[4] = 1;
    }
}

/* LEAVE outcome for the fake hooks: 0 = unknown member (the
 * default every refusal check uses), 1 = removed. */
static int g_leave_mode = 0;

static int force_leave_hook(void *ctx, const char *id) {
    (void)ctx;
    (void)id;
    return g_leave_mode;
}

/* META success hook, installed only for the OK-reply check
 * (1.67.0); the default NULL hook keeps the not-supported
 * refusal checks honest. */
static int set_meta_hook(void *ctx, const char *key,
                         const char *value) {
    (void)ctx;
    (void)key;
    (void)value;
    return 0;
}

/* Phi mode for the fake hooks (0.42.0): 0 = fixed-timeout path, so
 * MEMBERS / JSON report no phi and PROMETHEUS has no phi gauge;
 * 1 = phi-accrual on, so the seed peer's canned history produces
 * a real phi gauge. */
static int g_phi_mode = 0;

static int phi_enabled_hook(void *ctx) {
    (void)ctx;
    return g_phi_mode;
}

/* Phi suspicion threshold (0.43.0): a non-default 5.5, so the
 * PROMETHEUS gauge proves it comes from the hook, not the
 * default. */
static double phi_threshold_hook(void *ctx) {
    (void)ctx;
    return 5.5;
}

/* Adaptive phi (1.73.0 WATCH checks): off by default, so JSON
 * reports a null effective threshold; the WATCH stream test
 * turns it on so SNAPSHOT lines carry the live bar. */
static int g_phi_adaptive = 0;

static int phi_adaptive_hook(void *ctx) {
    (void)ctx;
    return g_phi_adaptive;
}

static void reload_hook(void *ctx, pulse_reload_result_t *out) {
    (void)ctx;
    memset(out, 0, sizeof *out);
    if (g_reload_mode == 0) {
        out->have_file = 1;
        out->read_ok = 1;
        out->peers = 3;
        out->added = 1;
        out->dropped = 0;
        out->kept = 0;
        out->bad = 0;
    } else if (g_reload_mode == 1) {
        out->have_file = 0;
    } else {
        out->have_file = 1;
        out->read_ok = 0;
        snprintf(out->error, sizeof out->error,
                 "cannot read peer file /tmp/nope: No such file or directory");
    }
}

static control_hooks_t g_hooks;

/* WATCH (0.29.0): the fake watch hooks are backed by a real event
 * log, so the stream test records events after connecting and
 * reads them off the wire. */
static pulse_event_log_t g_watch_log;

static int watch_next_hook(void *ctx, uint64_t last_seq,
                           pulse_event_t *out, int timeout_ms) {
    (void)ctx;
    return pulse_event_wait(&g_watch_log, last_seq, out, timeout_ms);
}

static uint64_t watch_latest_seq_hook(void *ctx) {
    (void)ctx;
    return pulse_event_latest_seq(&g_watch_log);
}

static uint64_t watch_oldest_seq_hook(void *ctx) {
    (void)ctx;
    return pulse_event_oldest_seq(&g_watch_log);
}

static void *serve_thread(void *arg) {
    int fd = *(int *)arg;
    control_serve(fd, &g_hooks);
    return NULL;
}

/* Send one command line to the control port and read the reply until
 * the server closes the connection. Returns the reply length. */
static int send_cmd(int port, const char *cmd, char *out, size_t cap) {
    char addrbuf[64];
    snprintf(addrbuf, sizeof addrbuf, "127.0.0.1:%d", port);
    struct sockaddr_storage dst;
    if (member_parse_addr(addrbuf, &dst) != 0) return -1;
    int fd = socket(dst.ss_family, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    if (connect(fd, (struct sockaddr *)&dst, pulse_addr_len(&dst)) < 0) {
        close(fd);
        return -1;
    }
    size_t len = strlen(cmd);
    if (send(fd, cmd, len, 0) != (ssize_t)len) {
        close(fd);
        return -1;
    }
    size_t n = 0;
    for (;;) {
        ssize_t r = recv(fd, out + n, cap - n - 1, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (r == 0) break;
        n += (size_t)r;
        if (n + 1 >= cap) break;
    }
    out[n] = '\0';
    close(fd);
    return (int)n;
}

/* Connect to the control port without sending anything: the
 * caller drives the conversation (a WATCH stream stays open). */
static int watch_connect(int port) {
    char addrbuf[64];
    snprintf(addrbuf, sizeof addrbuf, "127.0.0.1:%d", port);
    struct sockaddr_storage dst;
    if (member_parse_addr(addrbuf, &dst) != 0) return -1;
    int fd = socket(dst.ss_family, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    if (connect(fd, (struct sockaddr *)&dst, pulse_addr_len(&dst)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* Read from a WATCH connection until buf holds needle (or the
 * timeout elapses). Returns 1 when found. The socket has a
 * receive timeout, so a stuck stream fails the test instead of
 * hanging it. buf is NUL-terminated on entry and after each read. */
static int watch_read_until(int fd, char *buf, size_t cap, size_t *len,
                            const char *needle, int timeout_ms) {
    struct timeval tv;
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (long)(timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    for (;;) {
        if (strstr(buf, needle) != NULL) return 1;
        if (*len + 1 >= cap) return 0;
        ssize_t r = recv(fd, buf + *len, cap - *len - 1, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return 0; /* timeout or error */
        }
        if (r == 0) return 0; /* server closed */
        *len += (size_t)r;
        buf[*len] = '\0';
    }
}

/* Read until buf holds a complete line starting with prefix (or the
 * timeout elapses). watch_read_until returns as soon as the prefix
 * is present, which can be a partial line when the send arrived in
 * pieces; this one waits for the newline that ends the line. */
static int watch_read_line_with_prefix(int fd, char *buf, size_t cap,
                                       size_t *len, const char *prefix,
                                       int timeout_ms) {
    struct timeval tv;
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (long)(timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    for (;;) {
        const char *p = strstr(buf, prefix);
        if (p != NULL && strchr(p, '\n') != NULL) return 1;
        if (*len + 1 >= cap) return 0;
        ssize_t r = recv(fd, buf + *len, cap - *len - 1, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return 0; /* timeout or error */
        }
        if (r == 0) return 0; /* server closed */
        *len += (size_t)r;
        buf[*len] = '\0';
    }
}

/* Poll METRICS until its line contains needle (or the timeout
 * elapses). A WATCH thread notices a closed client only on its next
 * 1 s wait timeout, so the subscriber count lags a close by up to
 * a second and an exact read right after closing is racy — the
 * poll waits for the count to settle instead. Returns 1 when
 * found. */
static int metrics_wait_contains(int port, const char *needle,
                                 int timeout_ms) {
    char reply[4096];
    int64_t deadline = pulse_now_ms() + timeout_ms;
    for (;;) {
        if (send_cmd(port, "METRICS\n", reply, sizeof reply) > 0 &&
            strstr(reply, needle) != NULL)
            return 1;
        if (pulse_now_ms() >= deadline) return 0;
        struct timespec ts = {0, 100 * 1000000L};
        nanosleep(&ts, NULL);
    }
}

/* Poll JSON until its object contains needle (or the timeout
 * elapses). A WATCH thread consumes events on its own schedule, so
 * a per-stream count in JSON lags the record by up to a wait cycle
 * — the poll waits for the stream to have consumed instead of
 * racing a single read. Returns 1 when found. */
static int json_wait_contains(int port, const char *needle,
                              int timeout_ms) {
    /* 16 KB, not 4: the reply holds every member object whole —
     * each with its phi history, probe-rate history and traffic —
     * plus the metrics and the watch streams at the end, and the
     * needles here live in that trailing watch object. A per-member
     * field (1.1.0 added "phi_threshold_effective", ~30 bytes a
     * member) pushed the reply past 4 KB, so send_cmd stopped
     * reading before the watch object and these polls timed out
     * looking for sessions that were there all along; the cluster
     * effective-threshold histogram (1.76.0) then pushed it past
     * 8 KB the same way. */
    char reply[16384];
    int64_t deadline = pulse_now_ms() + timeout_ms;
    for (;;) {
        if (send_cmd(port, "JSON\n", reply, sizeof reply) > 0 &&
            strstr(reply, needle) != NULL)
            return 1;
        if (pulse_now_ms() >= deadline) return 0;
        struct timespec ts = {0, 100 * 1000000L};
        nanosleep(&ts, NULL);
    }
}

/* Records one event into the log after a short sleep, so the
 * wakeup path of pulse_event_wait is exercised from another
 * thread instead of only the already-buffered path. */
static void *record_later_thread(void *arg) {
    pulse_event_log_t *log = arg;
    struct timespec ts = {0, 50 * 1000000L};
    nanosleep(&ts, NULL);
    pulse_event_record(log, PULSE_EVENT_REVIVED, "127.0.0.1:17901", 2,
                       1700000003);
    return NULL;
}

/* The event log itself (0.29.0): record / wait order, timeout,
 * cross-thread wakeup, and the gap when the ring overflows. */
static void test_event_log(void) {
    pulse_event_log_t log;
    pulse_event_log_init(&log, PULSE_EVENT_LOG_CAP);

    /* Type names are the words on the wire. */
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_JOINED), "JOINED") == 0);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_SUSPECTED), "SUSPECTED") == 0);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_DEAD), "DEAD") == 0);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_REVIVED), "REVIVED") == 0);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_DROPPED), "DROPPED") == 0);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_REFUTED), "REFUTED") == 0);

    /* Empty log: no latest seq, and a short wait times out. */
    pulse_event_t ev;
    CHECK(pulse_event_latest_seq(&log) == 0);
    CHECK(pulse_event_wait(&log, 0, &ev, 20) == 0);

    /* Recorded events come back in order, with 1-based seqs. */
    pulse_event_record(&log, PULSE_EVENT_JOINED, "127.0.0.1:17901", 1,
                       1700000000);
    pulse_event_record(&log, PULSE_EVENT_SUSPECTED, "127.0.0.1:17901", 1,
                       1700000001);
    pulse_event_record(&log, PULSE_EVENT_DEAD, "127.0.0.1:17901", 1,
                       1700000002);
    CHECK(pulse_event_latest_seq(&log) == 3);
    CHECK(pulse_event_wait(&log, 0, &ev, 20) == 1);
    CHECK(ev.seq == 1 && ev.type == PULSE_EVENT_JOINED &&
          strcmp(ev.id, "127.0.0.1:17901") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000000);
    /* A plain record carries no phi (0.60.0): only a phi-mode
     * threshold crossing does. It carries no last-contact age
     * either (0.61.0): only an event recorded by the node for a
     * member it heard from does. */
    CHECK(ev.phi == -1);
    CHECK(ev.last_seen_ms == -1);
    /* A plain record carries no suspicion duration either
     * (0.70.0): only a REVIVED for a peer that was SUSPECT does. */
    CHECK(ev.suspect_ms == -1);
    CHECK(pulse_event_wait(&log, 1, &ev, 20) == 1);
    CHECK(ev.seq == 2 && ev.type == PULSE_EVENT_SUSPECTED);
    CHECK(pulse_event_wait(&log, 2, &ev, 20) == 1);
    CHECK(ev.seq == 3 && ev.type == PULSE_EVENT_DEAD);
    /* Caught up: a short wait times out instead of repeating. */
    CHECK(pulse_event_wait(&log, 3, &ev, 20) == 0);

    /* A wait for a future seq wakes when the event is recorded on
     * another thread. */
    pthread_t th;
    CHECK(pthread_create(&th, NULL, record_later_thread, &log) == 0);
    CHECK(pulse_event_wait(&log, 3, &ev, 2000) == 1);
    CHECK(ev.seq == 4 && ev.type == PULSE_EVENT_REVIVED &&
          ev.incarnation == 2 && ev.unix_ts == 1700000003);
    pthread_join(th, NULL);

    /* Overflow: past the ring capacity the oldest events scroll
     * out, and a wait for one of them reports the gap instead of
     * returning a stale event. Seqs 1-4 are already recorded, so
     * after CAP+5 more the next seq is CAP+10 and the oldest held
     * is 10: seqs below 10 are gone. */
    for (int i = 0; i < PULSE_EVENT_LOG_CAP + 5; i++)
        pulse_event_record(&log, PULSE_EVENT_JOINED, "127.0.0.1:17902",
                           1, 1700000100 + i);
    CHECK(pulse_event_latest_seq(&log) ==
          (uint64_t)(PULSE_EVENT_LOG_CAP + 9));
    CHECK(pulse_event_wait(&log, 8, &ev, 20) == -1);
    /* The oldest surviving event is still readable. */
    CHECK(pulse_event_wait(&log, 9, &ev, 20) == 1);
    CHECK(ev.seq == 10 && ev.type == PULSE_EVENT_JOINED &&
          strcmp(ev.id, "127.0.0.1:17902") == 0);
    pulse_event_log_free(&log);

    /* Configurable cap (0.36.0): a log initialised with a small
     * cap holds exactly that many events, and the same gap rules
     * apply at the smaller size — a replay point below the oldest
     * held event is a gap, and the oldest surviving event is
     * still readable. The cap is reported back, and a cap of 0
     * means the default. */
    pulse_event_log_t small;
    pulse_event_log_init(&small, 4);
    CHECK(pulse_event_log_cap(&small) == 4);
    for (int i = 0; i < 6; i++)
        pulse_event_record(&small, PULSE_EVENT_JOINED,
                           "127.0.0.1:17903", 1, 1700000200 + i);
    CHECK(pulse_event_latest_seq(&small) == 6);
    CHECK(pulse_event_oldest_seq(&small) == 3);
    CHECK(pulse_event_wait(&small, 1, &ev, 20) == -1);
    CHECK(pulse_event_wait(&small, 2, &ev, 20) == 1);
    CHECK(ev.seq == 3 && strcmp(ev.id, "127.0.0.1:17903") == 0);
    pulse_event_log_free(&small);

    pulse_event_log_t def;
    pulse_event_log_init(&def, 0);
    CHECK(pulse_event_log_cap(&def) == PULSE_EVENT_LOG_CAP);
    pulse_event_log_free(&def);

    /* Event-log persistence (0.38.0): save the ring to a file and
     * load it back into a fresh log — the events come back with
     * their original sequence numbers, and the next record
     * continues the sequence instead of restarting at 1. */
    const char *ev_path = "/tmp/pulse-event-log-test.txt";
    pulse_event_log_t saved;
    pulse_event_log_init(&saved, 16);
    pulse_event_record(&saved, PULSE_EVENT_JOINED, "127.0.0.1:17904", 1,
                       1700000300);
    pulse_event_record(&saved, PULSE_EVENT_SUSPECTED, "127.0.0.1:17904",
                       1, 1700000301);
    pulse_event_record(&saved, PULSE_EVENT_DEAD, "127.0.0.1:17904", 1,
                       1700000302);
    /* Phi at threshold crossing (0.60.0): a SUSPECTED event
     * recorded with a phi round-trips through the file with it,
     * so a restart restores the crossing value, not just the
     * suspicion. Last-contact age (0.61.0): the same event
     * recorded with an age — 512 ms since the node last heard
     * from the member when it was suspected — round-trips with
     * it too, so a restart restores how quiet the peer was when
     * the transition happened. Probe counts (0.67.0): the same
     * event recorded with 47 probes sent and 45 answered
     * round-trips with them too, so a restart restores how many
     * probes went unanswered before the suspicion fired. */
    pulse_event_record_probes(&saved, PULSE_EVENT_SUSPECTED,
                              "127.0.0.1:17904", 1, 1700000303, 8.42,
                              512, 47, 45);
    /* Quiet-peer warning (0.62.0): a QUIET event recorded with a
     * last-contact age — 305 ms since the node last heard from
     * the member when the quiet threshold was crossed — and no
     * phi round-trips with it, so a restart restores the
     * warning, not just the suspicion. */
    pulse_event_record_full(&saved, PULSE_EVENT_QUIET,
                            "127.0.0.1:17904", 1, 1700000304, -1,
                            305);
    /* Low-probe-rate warning (0.68.0): a LOWRATE event recorded
     * with a rate — 0.20 over its recent window, 24 probes sent
     * and 6 answered, 640 ms since the node last heard from the
     * member when the threshold was crossed — round-trips with
     * all of it, so a restart restores how low the rate was, not
     * just that it was low. */
    pulse_event_record_rate(&saved, PULSE_EVENT_LOWRATE,
                            "127.0.0.1:17904", 1, 1700000305, -1,
                            640, 24, 6, 0.20);
    /* Low-probe-rate recovery (0.69.0): a RATEOK event recorded
     * with a rate — 0.80 over its recent window, 20 probes sent
     * and 16 answered, 120 ms since the node last heard from the
     * member when the rate recovered — round-trips with all of
     * it, so a restart restores how far the rate had come back,
     * not just that the episode ended. */
    pulse_event_record_rate(&saved, PULSE_EVENT_RATEOK,
                            "127.0.0.1:17904", 1, 1700000306, -1,
                            120, 20, 16, 0.80);
    /* Suspicion duration (0.70.0): a REVIVED event recorded with
     * how long the peer sat SUSPECT — 412 ms before it came back
     * ALIVE, 20 probes sent and 19 answered, 95 ms since the
     * node last heard from the member when it revived —
     * round-trips with all of it, so a restart restores how long
     * the false suspicion lasted, not just that the peer came
     * back. */
    pulse_event_record_suspect_ms(&saved, PULSE_EVENT_REVIVED,
                                  "127.0.0.1:17904", 1, 1700000307,
                                  -1, 95, 20, 19, -1, 412);
    /* Quiet-peer recovery (0.72.0): a QUIETOK event recorded with
     * a last-contact age — 88 ms since the node last heard from
     * the member when it was heard from again — and the probe
     * counts at the recovery, 21 sent and 20 answered,
     * round-trips with all of it, so a restart restores how
     * quickly the peer came back, not just that the episode
     * ended. */
    pulse_event_record_probes(&saved, PULSE_EVENT_QUIETOK,
                              "127.0.0.1:17904", 1, 1700000308, -1,
                              88, 21, 20);
    /* Slow-peer warning (0.73.0): a SLOW event recorded with the
     * mean RTT at the crossing — 12 ms against a 5 ms threshold —
     * and the probe counts at the crossing, 31 sent and 30
     * answered, round-trips with all of it, so a restart restores
     * how slow the peer was, not just that it was slow. */
    pulse_event_record_rtt_mean_ms(&saved, PULSE_EVENT_SLOW,
                                   "127.0.0.1:17904", 1, 1700000309, -1,
                                   2, 31, 30, -1, -1, 12);
    /* Slow-peer recovery (0.73.0): a SLOWOK event recorded with
     * the mean RTT at the recovery — 4 ms, back at or below the
     * 5 ms threshold — and the probe counts at the recovery, 41
     * sent and 40 answered, round-trips with all of it, so a
     * restart restores how far the mean had come back, not just
     * that the episode ended. */
    pulse_event_record_rtt_mean_ms(&saved, PULSE_EVENT_SLOWOK,
                                   "127.0.0.1:17904", 1, 1700000310, -1,
                                   1, 41, 40, -1, -1, 4);
    /* Flap-rate warning (0.76.0): a FLAPRATE event recorded with
     * the flap count at the crossing — 3 flaps in the last 10
     * minutes against a threshold of 3 — and the probe counts at
     * the crossing, 51 sent and 44 answered, round-trips with
     * all of it, so a restart restores how fast the peer was
     * flapping, not just that it was flapping too fast. */
    pulse_event_record_flap_rate(&saved, PULSE_EVENT_FLAPRATE,
                                 "127.0.0.1:17904", 1, 1700000311, -1,
                                 3, 51, 44, -1, -1, -1, 3);
    /* Flap-rate recovery (0.76.0): a FLAPOK event recorded with
     * the flap count at the recovery — 2 flaps, back below the
     * threshold of 3 — and the probe counts at the recovery, 61
     * sent and 58 answered, round-trips with all of it, so a
     * restart restores how far the count had fallen, not just
     * that the episode ended. */
    pulse_event_record_flap_rate(&saved, PULSE_EVENT_FLAPOK,
                                 "127.0.0.1:17904", 1, 1700000312, -1,
                                 4, 61, 58, -1, -1, -1, 2);
    /* Flap completion (0.79.0): a FLAP event recorded with the
     * lifetime count at the completion — the third flap in
     * total, 2 of them inside the recent window — and the probe
     * counts at the completion, 71 sent and 68 answered,
     * round-trips with all of it, so a restart restores which
     * flap this was, not just that one happened. The traffic
     * totals at the completion (0.87.0) — 120 messages sent to
     * the peer, 118 received from it, all kinds summed —
     * round-trip with it too, so a restart restores how much
     * traffic the pair had exchanged when the cycle completed.
     * The RTT histogram buckets at the completion (0.88.0) —
     * 60 sub-millisecond, 5 in 1-4 ms, 2 in 5-9 ms, 1 in
     * 10-49 ms, none at 50 ms or over, summing to the 68
     * answered probes — and the probe-rate history summary at
     * the completion — latest 0.96, minimum 0.80 over 6
     * samples — round-trip with it too, so a restart restores
     * whether the peer's tail was slow and how low its rate
     * had ever been when the cycle completed. The last-gossip
     * age at the completion (0.91.0) — 875 ms since gossip
     * arrived from the member — round-trips with it too: a
     * FLAP is no longer a STALL-only carrier, every event for
     * a heard-gossiping-from member freezes the age. The last,
     * mean and worst probe RTT at the completion (0.92.0) —
     * last 1 ms, mean 0 ms, worst 4 ms over the 68 answered
     * probes — round-trip with it too: every event for a
     * peer that answered a probe freezes its RTTs, not just a
     * SLOW or SLOWOK. The last detection latency and the last
     * suspect-to-dead duration at the completion (0.94.0) —
     * 203 ms from the peer's last contact to the suspicion,
     * 301 ms sitting SUSPECT before the sweep declared it
     * DEAD — round-trip with it too: every event for a peer
     * this node measured freezes its latencies, so a restart
     * restores how long detection took and how long the
     * suspicion lasted, not just that the peer died. The
     * phi-history summary at the completion (0.95.0) — latest
     * sampled phi 7.42, maximum 8.10 over 9 samples —
     * round-trips with it too: every event for a peer with a
     * sampled phi history freezes the summary, so a restart
     * restores how far the peer's phi had climbed, not just
     * that it crossed. The per-kind gossip traffic counts at
     * the completion (0.96.0) — sent [40,30,2,1,25,22] and
     * received [38,28,1,1,24,26], summing to the 120 sent and
     * 118 received the totals already carry — round-trip with
     * it too: every event for a peer this node exchanged
     * traffic with freezes which kinds it exchanged, so a
     * restart restores the mix, not just the totals. The full
     * phi history at the completion (0.97.0) — 9 samples, ages
     * 800-1600 ms since the node started, phis 0.10 up to a
     * maximum of 8.10 and latest 7.42, matching the summary —
     * round-trips with it too: every event for a peer with a
     * sampled phi history freezes the climb sample by sample,
     * so a restart restores how phi rose, not just how far it
     * climbed. The detection-latency aggregates at the
     * completion (0.98.0) — mean 225 ms, worst 300 ms over 2
     * suspicions, and mean 301 ms, worst 302 ms over 2 swept
     * deaths, matching the canned member's sums — round-trip
     * with it too: every event for a peer this node measured
     * freezes the aggregates, so a restart restores how long
     * detection usually takes for this peer and how long
     * suspicions usually last, not just how long this one
     * suspicion took and this one death lasted. The member's
     * source and metadata at the completion (0.99.0) — learned
     * from a seed, tagged role=api and zone=us-east-1 —
     * round-trip with it too: every event for a peer still in
     * the table freezes where this node found it and what it was
     * tagged with, so a restart restores the provenance, not
     * just the measurements. The indirect counters at the
     * completion (1.11.0) — 8 PING_REQs sent for the peer, 1
     * escalation answered, 2 unanswered, 1 relay-less —
     * round-trip with it too, after the meta, so a restart
     * restores how the indirect leg had resolved for this peer,
     * and the meta still parses whole with the counters
     * behind it. The relay counters at the completion
     * (1.13.0) — 5 PING_REQs forwarded for the peer, 2 expired,
     * 1 dropped — round-trip with it too, after the indirect
     * counters, so a restart restores how the relay leg had
     * resolved for this peer as well. */
    {
        int64_t hist[5] = {60, 5, 2, 1, 0};
        int64_t sent_kinds[6] = {40, 30, 2, 1, 25, 22};
        int64_t recv_kinds[6] = {38, 28, 1, 1, 24, 26};
        int64_t list_ms[9] = {800, 900, 1000, 1100, 1200, 1300,
                              1400, 1500, 1600};
        double list_phi[9] = {0.10, 0.25, 0.40, 1.10, 2.30, 4.50,
                              8.10, 6.20, 7.42};
        meta_kv_t sm_meta[2] = {{"role", "api"},
                                {"zone", "us-east-1"}};
        int64_t rate_ms[6] = {700, 800, 900, 1000, 1100, 1200};
        double rate_vals[6] = {0.80, 0.85, 0.90, 0.92, 0.94, 0.96};
        int64_t ref_hist[5] = {0, 1, 1, 0, 0};
        int64_t det_hist[5] = {0, 1, 1, 0, 0};
        int64_t sd_hist[5] = {0, 0, 2, 0, 0};
        /* Buckets for list_phi: 3 <=0.5, 0, 1, 1, 3 in (4,8], 1 >8. */
        int64_t phi_buckets[6] = {3, 0, 1, 1, 3, 1};
        /* Buckets for rate_vals: 0.80/0.85/0.90 in (0.75,0.9]
         * (0.90 on the bound), 0.92/0.94 in (0.9,0.95], 0.96 in
         * (0.95,1]. */
        int64_t rate_buckets[6] = {0, 0, 3, 2, 1, 0};
        /* Buckets for sampled bars 9.10/10.10: one in
         * (8,10], one >10. */
        int64_t pteh_buckets[6] = {0, 0, 0, 0, 1, 1};
        int64_t pteh_list_ms[2] = {3000, 4000};
        double pteh_list_bar[2] = {9.10, 10.10};
        /* Headrooms for bars 9.10/10.10 over envelopes
         * 7.10/8.10: exactly the 2.0 margin both times,
         * both in the <=2 bucket. */
        int64_t pehh_buckets[6] = {2, 0, 0, 0, 0, 0};
        int64_t pehh_list_ms[2] = {3000, 4000};
        double pehh_list_hr[2] = {2.00, 2.00};
        pulse_event_record_phi_envelope_headroom_margin_cluster(
                                       &saved, PULSE_EVENT_FLAP,
                                       "127.0.0.1:17904", 1,
                                       1700000313, -1, 5, 71, 68,
                                       -1, -1, 0, 2, 3, 120, 118,
                                       hist, 0.96, 0.80, 6, 875, 1,
                                       4, 203, 301, 7.42, 8.10, 9,
                                       sent_kinds, recv_kinds,
                                       list_ms, list_phi, 9,
                                       225, 300, 2, 301, 302, 2,
                                       "seed", sm_meta, 2,
                                       8, 1, 2, 1, 5, 2, 1, 7,
                                       rate_ms, rate_vals, 6,
                                       120, 210, 300, 2, ref_hist,
                                       det_hist, sd_hist, phi_buckets,
                                       rate_buckets, 3, 20000,
                                       1700000200000LL, 113000,
                                       1700000220000LL, 7000,
                                       10.10, 10.10, 10.10, 2,
                                       pteh_buckets,
                                       pteh_list_ms, pteh_list_bar,
                                       2, 2.00, 2.00, 2,
                                       pehh_buckets,
                                       pehh_list_ms, pehh_list_hr,
                                       2, 2, 1.0, 2, 3, 4, 0.75, 2);
    }
    /* Gossip-stall warning (0.89.0): a STALL event recorded with
     * the last-gossip age at the crossing — 1250 ms since gossip
     * arrived from the member, against a 1000 ms threshold — and
     * the probe counts at the crossing, 81 sent and 80 answered,
     * round-trips with all of it, so a restart restores how long
     * the peer had been silent, not just that it had stalled. */
    pulse_event_record_last_gossip(&saved, PULSE_EVENT_STALL,
                                   "127.0.0.1:17904", 1, 1700000314,
                                   -1, 6, 81, 80, -1, -1, -1, -1, -1,
                                   -1, -1, NULL, -1, -1, -1, 1250);
    /* Gossip-stall recovery (0.89.0): a STALLOK event recorded
     * with the last-gossip age at the recovery — 12 ms, gossip
     * just resumed — and the probe counts at the recovery, 91
     * sent and 90 answered, round-trips with all of it, so a
     * restart restores how recently gossip had resumed, not just
     * that the episode ended. */
    pulse_event_record_last_gossip(&saved, PULSE_EVENT_STALLOK,
                                   "127.0.0.1:17904", 1, 1700000315,
                                   -1, 7, 91, 90, -1, -1, -1, -1, -1,
                                   -1, -1, NULL, -1, -1, -1, 12);
    CHECK(pulse_event_log_save(&saved, ev_path) == 16);
    pulse_event_log_free(&saved);

    pulse_event_log_t restored;
    pulse_event_log_init(&restored, 16);
    CHECK(pulse_event_log_load(&restored, ev_path) == 16);
    CHECK(pulse_event_latest_seq(&restored) == 16);
    CHECK(pulse_event_oldest_seq(&restored) == 1);
    CHECK(pulse_event_wait(&restored, 0, &ev, 20) == 1);
    CHECK(ev.seq == 1 && ev.type == PULSE_EVENT_JOINED &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000300);
    /* The JOINED event was recorded with the plain five fields,
     * before 0.91.0 froze the age onto every event, so it loads
     * with no last-gossip age: a line without the field carries
     * none, never a fabricated zero. */
    CHECK(ev.last_gossip_ms == -1);
    /* Recorded through the plain entry point, like a
     * pre-1.73.0 line: no effective threshold, never a
     * fabricated zero. */
    CHECK(ev.phi_threshold_effective == -1);
    /* Likewise no threshold-history summary (1.80.0). */
    CHECK(ev.phi_threshold_effective_hist_samples == -1);
    CHECK(ev.phi_threshold_effective_hist_buckets[0] == -1);
    /* Likewise no threshold-history list (1.81.0). */
    CHECK(ev.phi_threshold_effective_hist_list_count == -1);
    CHECK(ev.phi_threshold_effective_hist_list_ms[0] == -1);
    /* Likewise no headroom-history summary (1.84.0). */
    CHECK(ev.phi_envelope_headroom_hist_samples == -1);
    CHECK(ev.phi_envelope_headroom_hist_buckets[0] == -1);
    /* Likewise no headroom-history list (1.85.0). */
    CHECK(ev.phi_envelope_headroom_hist_list_count == -1);
    CHECK(ev.phi_envelope_headroom_hist_list_ms[0] == -1);
    /* Likewise no time at margin (1.88.0). */
    CHECK(ev.phi_envelope_headroom_margin_samples == -1);
    CHECK(ev.phi_envelope_headroom_margin_share == -1);
    /* Likewise no cluster time at margin (1.91.0). */
    CHECK(ev.phi_envelope_headroom_margin_cluster_members == -1);
    CHECK(ev.phi_envelope_headroom_margin_cluster_margin_samples ==
          -1);
    CHECK(ev.phi_envelope_headroom_margin_cluster_samples == -1);
    CHECK(ev.phi_envelope_headroom_margin_cluster_share == -1);
    CHECK(ev.rtt_ms == -1);
    CHECK(ev.rtt_mean_ms == -1);
    CHECK(ev.rtt_max_ms == -1);
    CHECK(pulse_event_wait(&restored, 1, &ev, 20) == 1);
    CHECK(ev.seq == 2 && ev.type == PULSE_EVENT_SUSPECTED);
    CHECK(pulse_event_wait(&restored, 2, &ev, 20) == 1);
    CHECK(ev.seq == 3 && ev.type == PULSE_EVENT_DEAD);
    CHECK(pulse_event_wait(&restored, 3, &ev, 20) == 1);
    CHECK(ev.seq == 4 && ev.type == PULSE_EVENT_SUSPECTED &&
          ev.phi == 8.42);
    /* The last-contact age recorded with the crossing comes back
     * with it (0.61.0). */
    CHECK(ev.last_seen_ms == 512);
    /* The probe counts recorded with the crossing come back with
     * it too (0.67.0): 47 sent, 45 answered. */
    CHECK(ev.probes_sent == 47);
    CHECK(ev.probes_answered == 45);
    /* The QUIET event recorded after it comes back with its age
     * and no phi (0.62.0): the warning survives the restart too. */
    CHECK(pulse_event_wait(&restored, 4, &ev, 20) == 1);
    CHECK(ev.seq == 5 && ev.type == PULSE_EVENT_QUIET &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000304);
    CHECK(ev.last_seen_ms == 305);
    CHECK(ev.phi == -1);
    /* The QUIET event was recorded with no probe counts, so it
     * loads with none (0.67.0): an old-format line, or an event
     * whose member was never probed, carries no counts. */
    CHECK(ev.probes_sent == -1);
    CHECK(ev.probes_answered == -1);
    /* The LOWRATE event recorded after it comes back with its
     * rate and counts (0.68.0): the warning survives the restart
     * with the number that fired it, not just the fact that it
     * fired. */
    CHECK(pulse_event_wait(&restored, 5, &ev, 20) == 1);
    CHECK(ev.seq == 6 && ev.type == PULSE_EVENT_LOWRATE &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000305);
    CHECK(ev.last_seen_ms == 640);
    CHECK(ev.probes_sent == 24);
    CHECK(ev.probes_answered == 6);
    CHECK(ev.probe_rate == 0.20);
    CHECK(ev.phi == -1);
    /* The RATEOK event recorded after it comes back with its
     * rate and counts (0.69.0): the recovery survives the restart
     * with the number that ended the episode, not just the fact
     * that it ended. */
    CHECK(pulse_event_wait(&restored, 6, &ev, 20) == 1);
    CHECK(ev.seq == 7 && ev.type == PULSE_EVENT_RATEOK &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000306);
    CHECK(ev.last_seen_ms == 120);
    CHECK(ev.probes_sent == 20);
    CHECK(ev.probes_answered == 16);
    CHECK(ev.probe_rate == 0.80);
    CHECK(ev.phi == -1);
    /* A RATEOK event carries no suspicion duration (0.70.0):
     * only a REVIVED for a peer that was SUSPECT does. */
    CHECK(ev.suspect_ms == -1);
    /* The REVIVED event recorded after it comes back with how
     * long the peer sat SUSPECT (0.70.0): the false suspicion
     * lasted 412 ms, and the counts and age come back with it. */
    CHECK(pulse_event_wait(&restored, 7, &ev, 20) == 1);
    CHECK(ev.seq == 8 && ev.type == PULSE_EVENT_REVIVED &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000307);
    CHECK(ev.last_seen_ms == 95);
    CHECK(ev.probes_sent == 20);
    CHECK(ev.probes_answered == 19);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == 412);
    /* The QUIETOK event recorded after it comes back with the
     * age at the recovery and the probe counts (0.72.0): the
     * recovery survives the restart with how quickly the peer
     * came back, not just the fact that it did. */
    CHECK(pulse_event_wait(&restored, 8, &ev, 20) == 1);
    CHECK(ev.seq == 9 && ev.type == PULSE_EVENT_QUIETOK &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000308);
    CHECK(ev.last_seen_ms == 88);
    CHECK(ev.probes_sent == 21);
    CHECK(ev.probes_answered == 20);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* The SLOW event recorded after it comes back with the mean
     * at the crossing and the probe counts (0.73.0): the warning
     * survives the restart with the number that fired it, not
     * just the fact that it fired. */
    CHECK(pulse_event_wait(&restored, 9, &ev, 20) == 1);
    CHECK(ev.seq == 10 && ev.type == PULSE_EVENT_SLOW &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000309);
    CHECK(ev.last_seen_ms == 2);
    CHECK(ev.probes_sent == 31);
    CHECK(ev.probes_answered == 30);
    CHECK(ev.rtt_mean_ms == 12);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* The SLOWOK event recorded after it comes back with the mean
     * at the recovery and the probe counts (0.73.0): the recovery
     * survives the restart with how far the mean had come back,
     * not just that the episode ended. */
    CHECK(pulse_event_wait(&restored, 10, &ev, 20) == 1);
    CHECK(ev.seq == 11 && ev.type == PULSE_EVENT_SLOWOK &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000310);
    CHECK(ev.last_seen_ms == 1);
    CHECK(ev.probes_sent == 41);
    CHECK(ev.probes_answered == 40);
    CHECK(ev.rtt_mean_ms == 4);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* The FLAPRATE event recorded after it comes back with the
     * count at the crossing and the probe counts (0.76.0): the
     * warning survives the restart with the number that fired
     * it, not just the fact that it fired. */
    CHECK(pulse_event_wait(&restored, 11, &ev, 20) == 1);
    CHECK(ev.seq == 12 && ev.type == PULSE_EVENT_FLAPRATE &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000311);
    CHECK(ev.last_seen_ms == 3);
    CHECK(ev.probes_sent == 51);
    CHECK(ev.probes_answered == 44);
    CHECK(ev.flaps_10m == 3);
    CHECK(ev.rtt_mean_ms == -1);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* The FLAPOK event recorded after it comes back with the
     * count at the recovery and the probe counts (0.76.0): the
     * recovery survives the restart with how far the count had
     * fallen, not just that the episode ended. */
    CHECK(pulse_event_wait(&restored, 12, &ev, 20) == 1);
    CHECK(ev.seq == 13 && ev.type == PULSE_EVENT_FLAPOK &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000312);
    CHECK(ev.last_seen_ms == 4);
    CHECK(ev.probes_sent == 61);
    CHECK(ev.probes_answered == 58);
    CHECK(ev.flaps_10m == 2);
    CHECK(ev.rtt_mean_ms == -1);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* A FLAP event carries no lifetime count before 0.79.0, so
     * the FLAPOK above loads with none (0.79.0): the two flap
     * fields are independent. */
    CHECK(ev.flap_count == -1);
    /* The FLAP event recorded after it comes back with the
     * lifetime count at the completion and the recent count
     * (0.79.0): the restart restores which flap this was, not
     * just that one happened. */
    CHECK(pulse_event_wait(&restored, 13, &ev, 20) == 1);
    CHECK(ev.seq == 14 && ev.type == PULSE_EVENT_FLAP &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000313);
    CHECK(ev.last_seen_ms == 5);
    CHECK(ev.probes_sent == 71);
    CHECK(ev.probes_answered == 68);
    CHECK(ev.flaps_10m == 2);
    CHECK(ev.flap_count == 3);
    /* The traffic totals recorded with the completion come back
     * with it (0.87.0): 120 sent, 118 received. */
    CHECK(ev.traffic_sent == 120);
    CHECK(ev.traffic_recv == 118);
    /* The RTT histogram buckets recorded with the completion
     * come back with it (0.88.0): 60, 5, 2, 1, 0, summing to
     * the 68 answered probes. */
    CHECK(ev.rtt_hist[0] == 60);
    CHECK(ev.rtt_hist[1] == 5);
    CHECK(ev.rtt_hist[2] == 2);
    CHECK(ev.rtt_hist[3] == 1);
    CHECK(ev.rtt_hist[4] == 0);
    /* The probe-rate history summary recorded with the
     * completion comes back with it (0.88.0): latest 0.96,
     * minimum 0.80, 6 samples. */
    CHECK(ev.probe_rate_hist_latest == 0.96);
    CHECK(ev.probe_rate_hist_min == 0.80);
    CHECK(ev.probe_rate_hist_samples == 6);
    /* Raw probe-rate buckets (1.30.0) round-trip, summing to 6. */
    CHECK(ev.probe_rate_hist_buckets[0] == 0 &&
          ev.probe_rate_hist_buckets[1] == 0);
    CHECK(ev.probe_rate_hist_buckets[2] == 3 &&
          ev.probe_rate_hist_buckets[3] == 2);
    CHECK(ev.probe_rate_hist_buckets[4] == 1 &&
          ev.probe_rate_hist_buckets[5] == 0);
    /* The FLAP event recorded after it comes back with the
     * last-gossip age at the completion (0.91.0): a FLAP for a
     * heard-gossiping-from member freezes the age like every
     * other event now does — 875 ms since gossip arrived —
     * not just a STALL or STALLOK. */
    CHECK(ev.last_gossip_ms == 875);
    /* The last, mean and worst probe RTT recorded with
     * the completion come back with it (0.92.0): last 1 ms,
     * mean 0 ms, worst 4 ms over the 68 answered probes. */
    CHECK(ev.rtt_ms == 1);
    CHECK(ev.rtt_mean_ms == 0);
    CHECK(ev.rtt_max_ms == 4);
    /* The last detection latency and the last suspect-to-dead
     * duration recorded with the completion come back with it
     * (0.94.0): 203 ms to suspect, 301 ms sitting SUSPECT
     * before the death. */
    CHECK(ev.detect_ms == 203);
    CHECK(ev.suspect_dead_ms == 301);
    /* The detection-latency aggregates recorded with the
     * completion come back with it (0.98.0): mean 225 ms, worst
     * 300 ms over 2 suspicions, and mean 301 ms, worst 302 ms
     * over 2 swept deaths — the mean differs from the last, so
     * the aggregates are really the aggregates, not the last
     * value copied twice. */
    CHECK(ev.detect_mean_ms == 225);
    CHECK(ev.detect_max_ms == 300);
    CHECK(ev.detect_samples == 2);
    CHECK(ev.suspect_dead_mean_ms == 301);
    CHECK(ev.suspect_dead_max_ms == 302);
    CHECK(ev.suspect_dead_samples == 2);
    CHECK(ev.refute_ms == 120 && ev.refute_mean_ms == 210);
    CHECK(ev.refute_max_ms == 300 && ev.refute_samples == 2);
    CHECK(ev.refute_hist[0]==0 && ev.refute_hist[1]==1);
    CHECK(ev.refute_hist[2]==1 && ev.refute_hist[4]==0);
    CHECK(ev.detect_hist[0]==0 && ev.detect_hist[1]==1);
    CHECK(ev.detect_hist[2]==1 && ev.detect_hist[4]==0);
    CHECK(ev.suspect_dead_hist[2]==2 && ev.suspect_dead_hist[4]==0);
    /* The phi-history summary recorded with the completion
     * comes back with it (0.95.0): latest sampled phi 7.42,
     * maximum 8.10, 9 samples in the window. */
    CHECK(ev.phi_hist_latest == 7.42);
    CHECK(ev.phi_hist_max == 8.10);
    CHECK(ev.phi_hist_samples == 9);
    /* Raw phi buckets (1.29.0) round-trip, summing to 9. */
    CHECK(ev.phi_hist_buckets[0] == 3 && ev.phi_hist_buckets[1] == 0);
    CHECK(ev.phi_hist_buckets[2] == 1 && ev.phi_hist_buckets[3] == 1);
    CHECK(ev.phi_hist_buckets[4] == 3 && ev.phi_hist_buckets[5] == 1);
    /* The per-kind traffic counts recorded with the completion
     * come back with it (0.96.0): sent [40,30,2,1,25,22] and
     * received [38,28,1,1,24,26], summing to the totals. */
    CHECK(ev.traffic_sent_kinds[0] == 40);
    CHECK(ev.traffic_sent_kinds[1] == 30);
    CHECK(ev.traffic_sent_kinds[2] == 2);
    CHECK(ev.traffic_sent_kinds[3] == 1);
    CHECK(ev.traffic_sent_kinds[4] == 25);
    CHECK(ev.traffic_sent_kinds[5] == 22);
    CHECK(ev.traffic_recv_kinds[0] == 38);
    CHECK(ev.traffic_recv_kinds[1] == 28);
    CHECK(ev.traffic_recv_kinds[2] == 1);
    CHECK(ev.traffic_recv_kinds[3] == 1);
    CHECK(ev.traffic_recv_kinds[4] == 24);
    CHECK(ev.traffic_recv_kinds[5] == 26);
    /* The full phi history recorded with the completion comes
     * back with it (0.97.0): 9 samples, oldest first — the
     * first at 800 ms with phi 0.10, the climb peaking at
     * 1400 ms with phi 8.10, the latest at 1600 ms with phi
     * 7.42 — matching the summary's latest, maximum and count. */
    CHECK(ev.phi_hist_list_count == 9);
    CHECK(ev.phi_hist_list_ms[0] == 800);
    CHECK(ev.phi_hist_list_phi[0] == 0.10);
    CHECK(ev.phi_hist_list_ms[6] == 1400);
    CHECK(ev.phi_hist_list_phi[6] == 8.10);
    CHECK(ev.phi_hist_list_ms[8] == 1600);
    CHECK(ev.phi_hist_list_phi[8] == 7.42);
    /* Full probe-rate history (1.24.0) round-trips matching
     * summary latest/min/samples, oldest first. */
    CHECK(ev.probe_rate_hist_list_count == 6);
    CHECK(ev.probe_rate_hist_list_ms[0] == 700);
    CHECK(ev.probe_rate_hist_list_rate[0] == 0.80);
    CHECK(ev.probe_rate_hist_list_ms[5] == 1200);
    CHECK(ev.probe_rate_hist_list_rate[5] == 0.96);
    /* The source and metadata recorded with the completion come
     * back with it (0.99.0): learned from a seed, tagged
     * role=api and zone=us-east-1, in the order recorded. */
    CHECK(strcmp(ev.source, "seed") == 0);
    CHECK(ev.meta_count == 2);
    CHECK(strcmp(ev.meta[0].key, "role") == 0);
    CHECK(strcmp(ev.meta[0].value, "api") == 0);
    CHECK(strcmp(ev.meta[1].key, "zone") == 0);
    CHECK(strcmp(ev.meta[1].value, "us-east-1") == 0);
    /* The indirect counters recorded with the completion come
     * back with it (1.11.0): 8 requested, 1 answered, 2
     * unanswered, 1 relay-less. */
    CHECK(ev.indirect_requested == 8);
    CHECK(ev.indirect_answered == 1);
    CHECK(ev.indirect_unanswered == 2);
    CHECK(ev.indirect_relayless == 1);
    /* The relay counters recorded with the completion come
     * back with it (1.13.0): 5 forwarded, 2 expired, 1
     * dropped. */
    CHECK(ev.relay_forwarded == 5);
    CHECK(ev.relay_expired == 2);
    CHECK(ev.relay_dropped == 1);
    /* The seed-rejoin count recorded with the completion
     * comes back with it (1.14.0): 7 re-JOINs sent to the
     * seed by the time the flap completed. */
    CHECK(ev.seed_rejoins == 7);
    /* The seed-rejoin failure streak recorded with the
     * completion comes back with it (1.47.0): 3 consecutive
     * unanswered re-JOINs, distinct from the lifetime count
     * 7, so the streak is really the streak. */
    CHECK(ev.seed_rejoin_failures == 3);
    /* The seed-rejoin backoff recorded with the completion
     * comes back with it (1.48.0): a 20 s wait before the
     * next re-JOIN, distinct from the count 7 and the
     * streak 3, so the delay is really the delay. */
    CHECK(ev.seed_rejoin_backoff_ms == 20000);
    /* The seed last-rejoin time recorded with the
     * completion comes back with it (1.49.0): the most
     * recent re-JOIN at 1700000200000 unix ms, distinct
     * from the count, streak and backoff, so the time is
     * really the time. */
    CHECK(ev.seed_last_rejoin_ms == 1700000200000LL);
    /* The seed last-rejoin age recorded with the
     * completion comes back with it (1.52.0): the most
     * recent re-JOIN was already 113000 ms old at the
     * event, distinct from the count, streak, backoff and
     * timestamp, so the age is really the age. */
    CHECK(ev.seed_last_rejoin_age_ms == 113000);
    /* The seed-rejoin next-due time recorded with the
     * completion comes back with it (1.54.0): the next
     * re-JOIN due at 1700000220000 unix ms (last attempt
     * plus the 20 s wait), distinct from the count,
     * streak, backoff, timestamp and age, so the deadline
     * is really the deadline. */
    CHECK(ev.seed_rejoin_next_due_ms == 1700000220000LL);
    /* The seed-rejoin next-due-in countdown recorded
     * with the completion comes back with it (1.72.0):
     * 7000 ms remained until the next re-JOIN at the
     * event (due 1700000220000 minus last attempt
     * 1700000200000 plus its 113000 ms age), distinct
     * from the deadline, backoff and age, so the
     * countdown is really the countdown. */
    CHECK(ev.seed_rejoin_next_due_in_ms == 7000);
    /* The pending seed-retry count recorded with the
     * completion comes back with it (1.71.0): two seeds
     * had a retry pending cluster-wide at the event,
     * distinct from the per-seed count 7 and streak 3,
     * so the cluster count is really the cluster count. */
    CHECK(ev.seed_rejoin_pending == 2);
    /* The effective phi threshold recorded with the
     * completion comes back with it (1.73.0): 10.10, the
     * 8.10 healthy-envelope peak plus the 2.0 margin,
     * distinct from the phi summary's 7.42/8.10, so the
     * bar is really the bar; the meta ahead of it still
     * parsed whole (checked above). */
    CHECK(ev.phi_threshold_effective > 10.09 &&
          ev.phi_threshold_effective < 10.11);
    /* The threshold-history summary recorded with the
     * completion comes back with it (1.80.0): latest and
     * max 10.10 over 2 samples, buckets [0,0,0,0,1,1]
     * summing to samples; the meta ahead of it still
     * parsed whole (checked above). */
    CHECK(ev.phi_threshold_effective_hist_latest > 10.09 &&
          ev.phi_threshold_effective_hist_latest < 10.11);
    CHECK(ev.phi_threshold_effective_hist_max > 10.09 &&
          ev.phi_threshold_effective_hist_max < 10.11);
    CHECK(ev.phi_threshold_effective_hist_samples == 2);
    CHECK(ev.phi_threshold_effective_hist_buckets[0] == 0 &&
          ev.phi_threshold_effective_hist_buckets[4] == 1 &&
          ev.phi_threshold_effective_hist_buckets[5] == 1);
    /* The threshold-history list recorded with it comes
     * back too (1.81.0): [[3000,9.10],[4000,10.10]]. */
    CHECK(ev.phi_threshold_effective_hist_list_count == 2);
    CHECK(ev.phi_threshold_effective_hist_list_ms[0] == 3000 &&
          ev.phi_threshold_effective_hist_list_ms[1] == 4000);
    CHECK(ev.phi_threshold_effective_hist_list_bar[0] > 9.09 &&
          ev.phi_threshold_effective_hist_list_bar[0] < 9.11 &&
          ev.phi_threshold_effective_hist_list_bar[1] > 10.09 &&
          ev.phi_threshold_effective_hist_list_bar[1] < 10.11);
    /* The headroom-history summary recorded with it
     * comes back too (1.84.0): latest and min exactly
     * the 2.0 margin over 2 samples, buckets
     * [2,0,0,0,0,0] summing to samples. */
    CHECK(ev.phi_envelope_headroom_hist_latest > 1.99 &&
          ev.phi_envelope_headroom_hist_latest < 2.01);
    CHECK(ev.phi_envelope_headroom_hist_min > 1.99 &&
          ev.phi_envelope_headroom_hist_min < 2.01);
    CHECK(ev.phi_envelope_headroom_hist_samples == 2);
    CHECK(ev.phi_envelope_headroom_hist_buckets[0] == 2 &&
          ev.phi_envelope_headroom_hist_buckets[1] == 0 &&
          ev.phi_envelope_headroom_hist_buckets[5] == 0);
    /* The headroom-history list recorded with it comes
     * back too (1.85.0): both pairs at the margin. */
    CHECK(ev.phi_envelope_headroom_hist_list_count == 2);
    CHECK(ev.phi_envelope_headroom_hist_list_ms[0] == 3000 &&
          ev.phi_envelope_headroom_hist_list_ms[1] == 4000);
    CHECK(ev.phi_envelope_headroom_hist_list_headroom[0] > 1.99 &&
          ev.phi_envelope_headroom_hist_list_headroom[0] < 2.01 &&
          ev.phi_envelope_headroom_hist_list_headroom[1] > 1.99 &&
          ev.phi_envelope_headroom_hist_list_headroom[1] < 2.01);
    /* The time at margin recorded with it comes back
     * too (1.88.0): both samples at the margin, share
     * 1.0000, before the pending count. */
    CHECK(ev.phi_envelope_headroom_margin_samples == 2);
    CHECK(ev.phi_envelope_headroom_margin_share > 0.9999 &&
          ev.phi_envelope_headroom_margin_share < 1.0001);
    /* The cluster time at margin recorded with it
     * comes back too (1.91.0): 2 sampled members, 3 of
     * 4 samples at the margin, share 0.7500, after the
     * per-member field and before the pending count --
     * distinct from the member's own 2/1.0000, so the
     * aggregate is really the aggregate. */
    CHECK(ev.phi_envelope_headroom_margin_cluster_members == 2);
    CHECK(ev.phi_envelope_headroom_margin_cluster_margin_samples ==
          3);
    CHECK(ev.phi_envelope_headroom_margin_cluster_samples == 4);
    CHECK(ev.phi_envelope_headroom_margin_cluster_share > 0.7499 &&
          ev.phi_envelope_headroom_margin_cluster_share < 0.7501);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* The STALL event recorded after it comes back with the
     * last-gossip age at the crossing (0.89.0): the warning
     * survives the restart with how long the peer had been
     * silent, not just that it had stalled. */
    CHECK(pulse_event_wait(&restored, 14, &ev, 20) == 1);
    CHECK(ev.seq == 15 && ev.type == PULSE_EVENT_STALL &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000314);
    CHECK(ev.last_seen_ms == 6);
    CHECK(ev.probes_sent == 81);
    CHECK(ev.probes_answered == 80);
    CHECK(ev.last_gossip_ms == 1250);
    CHECK(ev.rtt_mean_ms == -1);
    CHECK(ev.rtt_ms == -1);
    CHECK(ev.rtt_max_ms == -1);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* The STALLOK event recorded after it comes back with the
     * last-gossip age at the recovery (0.89.0): the recovery
     * survives the restart with how recently gossip had resumed,
     * not just that the episode ended. */
    CHECK(pulse_event_wait(&restored, 15, &ev, 20) == 1);
    CHECK(ev.seq == 16 && ev.type == PULSE_EVENT_STALLOK &&
          strcmp(ev.id, "127.0.0.1:17904") == 0 &&
          ev.incarnation == 1 && ev.unix_ts == 1700000315);
    CHECK(ev.last_seen_ms == 7);
    CHECK(ev.probes_sent == 91);
    CHECK(ev.probes_answered == 90);
    CHECK(ev.last_gossip_ms == 12);
    CHECK(ev.rtt_mean_ms == -1);
    CHECK(ev.rtt_ms == -1);
    CHECK(ev.rtt_max_ms == -1);
    CHECK(ev.probe_rate == -1);
    CHECK(ev.phi == -1);
    CHECK(ev.suspect_ms == -1);
    /* The next record continues the sequence, not restarts it. */
    pulse_event_record(&restored, PULSE_EVENT_REVIVED, "127.0.0.1:17904",
                       2, 1700000316);
    CHECK(pulse_event_latest_seq(&restored) == 17);
    pulse_event_log_free(&restored);

    /* The QUIET word (0.62.0) parses back to the QUIET type, so a
     * WATCH filter can subscribe to it by name, and it lands on
     * ALIVE for the state filter — the peer is still alive, it
     * has just gone quiet. */
    pulse_event_type_t qtype;
    CHECK(pulse_event_type_parse("QUIET", &qtype) == 0);
    CHECK(qtype == PULSE_EVENT_QUIET);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_QUIET), "QUIET") == 0);
    member_state_t qstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_QUIET, &qstate) == 1);
    CHECK(qstate == MEMBER_ALIVE);

    /* The STALL word (0.89.0) parses back to the STALL type, so a
     * WATCH filter can subscribe to it by name, and it lands on
     * ALIVE for the state filter — the peer is still alive, it
     * has just stopped gossiping. */
    pulse_event_type_t stalltype;
    CHECK(pulse_event_type_parse("STALL", &stalltype) == 0);
    CHECK(stalltype == PULSE_EVENT_STALL);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_STALL), "STALL") == 0);
    member_state_t stallstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_STALL, &stallstate) == 1);
    CHECK(stallstate == MEMBER_ALIVE);

    /* The STALLOK word (0.89.0) parses back to the STALLOK type,
     * so a WATCH filter can subscribe to it by name, and it lands
     * on ALIVE for the state filter — the peer is still alive,
     * it has just started gossiping again after a stall. */
    pulse_event_type_t soktype;
    CHECK(pulse_event_type_parse("STALLOK", &soktype) == 0);
    CHECK(soktype == PULSE_EVENT_STALLOK);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_STALLOK), "STALLOK") == 0);
    member_state_t sokstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_STALLOK, &sokstate) == 1);
    CHECK(sokstate == MEMBER_ALIVE);

    /* The LOWRATE word (0.68.0) parses back to the LOWRATE type,
     * so a WATCH filter can subscribe to it by name, and it lands
     * on ALIVE for the state filter — the peer is still alive,
     * it has just started answering too few of its probes. */
    pulse_event_type_t ltype;
    CHECK(pulse_event_type_parse("LOWRATE", &ltype) == 0);
    CHECK(ltype == PULSE_EVENT_LOWRATE);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_LOWRATE), "LOWRATE") == 0);
    member_state_t lstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_LOWRATE, &lstate) == 1);
    CHECK(lstate == MEMBER_ALIVE);

    /* The RATEOK word (0.69.0) parses back to the RATEOK type,
     * so a WATCH filter can subscribe to it by name, and it lands
     * on ALIVE for the state filter — the peer is still alive,
     * it has just recovered to answering enough of its probes. */
    pulse_event_type_t rtype;
    CHECK(pulse_event_type_parse("RATEOK", &rtype) == 0);
    CHECK(rtype == PULSE_EVENT_RATEOK);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_RATEOK), "RATEOK") == 0);
    member_state_t rstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_RATEOK, &rstate) == 1);
    CHECK(rstate == MEMBER_ALIVE);

    /* The QUIETOK word (0.72.0) parses back to the QUIETOK type,
     * so a WATCH filter can subscribe to it by name, and it lands
     * on ALIVE for the state filter — the peer is still alive,
     * it has just been heard from again after going quiet. */
    pulse_event_type_t ktype;
    CHECK(pulse_event_type_parse("QUIETOK", &ktype) == 0);
    CHECK(ktype == PULSE_EVENT_QUIETOK);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_QUIETOK), "QUIETOK") == 0);
    member_state_t kstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_QUIETOK, &kstate) == 1);
    CHECK(kstate == MEMBER_ALIVE);

    /* The SLOW word (0.73.0) parses back to the SLOW type,
     * so a WATCH filter can subscribe to it by name, and it lands
     * on ALIVE for the state filter — the peer is still alive,
     * it has just started answering its probes slowly. */
    pulse_event_type_t stype;
    CHECK(pulse_event_type_parse("SLOW", &stype) == 0);
    CHECK(stype == PULSE_EVENT_SLOW);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_SLOW), "SLOW") == 0);
    member_state_t sstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_SLOW, &sstate) == 1);
    CHECK(sstate == MEMBER_ALIVE);

    /* The SLOWOK word (0.73.0) parses back to the SLOWOK type,
     * so a WATCH filter can subscribe to it by name, and it lands
     * on ALIVE for the state filter — the peer is still alive,
     * it is answering fast enough again. */
    pulse_event_type_t otype;
    CHECK(pulse_event_type_parse("SLOWOK", &otype) == 0);
    CHECK(otype == PULSE_EVENT_SLOWOK);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_SLOWOK), "SLOWOK") == 0);
    member_state_t ostate;
    CHECK(pulse_event_result_state(PULSE_EVENT_SLOWOK, &ostate) == 1);
    CHECK(ostate == MEMBER_ALIVE);

    /* The FLAPRATE word (0.76.0) parses back to the FLAPRATE
     * type, so a WATCH filter can subscribe to it by name, and
     * it lands on ALIVE for the state filter — the peer is still
     * alive, it has just started flapping too fast. */
    pulse_event_type_t ftype;
    CHECK(pulse_event_type_parse("FLAPRATE", &ftype) == 0);
    CHECK(ftype == PULSE_EVENT_FLAPRATE);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_FLAPRATE), "FLAPRATE") == 0);
    member_state_t fstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_FLAPRATE, &fstate) == 1);
    CHECK(fstate == MEMBER_ALIVE);

    /* The FLAPOK word (0.76.0) parses back to the FLAPOK type,
     * so a WATCH filter can subscribe to it by name, and it lands
     * on ALIVE for the state filter — the peer is still alive,
     * it has stopped flapping fast enough to warn about. */
    pulse_event_type_t k2type;
    CHECK(pulse_event_type_parse("FLAPOK", &k2type) == 0);
    CHECK(k2type == PULSE_EVENT_FLAPOK);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_FLAPOK), "FLAPOK") == 0);
    member_state_t k2state;
    CHECK(pulse_event_result_state(PULSE_EVENT_FLAPOK, &k2state) == 1);
    CHECK(k2state == MEMBER_ALIVE);

    /* The FLAP word (0.79.0) parses back to the FLAP type, so a
     * WATCH filter can subscribe to it by name, and it lands on
     * no state for the state filter — a flap completes at the
     * same transition as a REVIVED or DEAD event, which already
     * carry the landing state, so the state filter sees the
     * outcome through those. */
    pulse_event_type_t fltype;
    CHECK(pulse_event_type_parse("FLAP", &fltype) == 0);
    CHECK(fltype == PULSE_EVENT_FLAP);
    CHECK(strcmp(pulse_event_type_name(PULSE_EVENT_FLAP), "FLAP") == 0);
    member_state_t flstate;
    CHECK(pulse_event_result_state(PULSE_EVENT_FLAP, &flstate) == 0);

    /* A missing file loads zero events, and a malformed line is
     * skipped while the good lines around it still load. */
    /* Eleven events load into a cap-10 ring (0.79.0), so the
     * oldest one scrolls out — seq 7 is gone, seqs 8-17 survive
     * — including the plain pre-0.60.0 DEAD line. */
    pulse_event_log_init(&restored, 10);
    CHECK(pulse_event_log_load(&restored,
                               "/tmp/pulse-event-log-no-such-file.txt") == 0);
    CHECK(pulse_event_latest_seq(&restored) == 0);
    FILE *mf = fopen(ev_path, "w");
    CHECK(mf != NULL);
    if (mf) {
        fprintf(mf, "not an event line\n");
        fprintf(mf, "7 REVIVED 127.0.0.1:17905 2 1700000400\n");
        fprintf(mf, "8 DEAD 127.0.0.1:17905 2 1700000401\n");
        /* An event with only a last-contact age — no phi — loads
         * with the age and phi -1 (0.61.0): the two trailing
         * fields are independent. */
        fprintf(mf,
                "9 JOINED 127.0.0.1:17905 2 1700000402 "
                "last_seen_ms=437\n");
        /* A QUIET event line (0.62.0) loads as QUIET with its
         * age and no phi. */
        fprintf(mf,
                "10 QUIET 127.0.0.1:17905 2 1700000403 "
                "last_seen_ms=305\n");
        /* A LOWRATE event line (0.68.0) loads as LOWRATE with
         * its rate and probe counts and no phi. */
        fprintf(mf,
                "11 LOWRATE 127.0.0.1:17905 2 1700000404 "
                "last_seen_ms=640 probes_sent=24 probes_answered=6 "
                "probe_rate=0.20\n");
        /* A RATEOK event line (0.69.0) loads as RATEOK with its
         * rate and probe counts and no phi. */
        fprintf(mf,
                "12 RATEOK 127.0.0.1:17905 2 1700000405 "
                "last_seen_ms=120 probes_sent=20 probes_answered=16 "
                "probe_rate=0.80\n");
        /* A QUIETOK event line (0.72.0) loads as QUIETOK with
         * its age and probe counts and no phi. */
        fprintf(mf,
                "13 QUIETOK 127.0.0.1:17905 2 1700000406 "
                "last_seen_ms=88 probes_sent=21 probes_answered=20\n");
        /* A SLOW event line (0.73.0) loads as SLOW with its mean
         * RTT and probe counts and no phi. */
        fprintf(mf,
                "14 SLOW 127.0.0.1:17905 2 1700000407 "
                "last_seen_ms=2 probes_sent=31 probes_answered=30 "
                "rtt_mean_ms=12\n");
        /* A SLOWOK event line (0.73.0) loads as SLOWOK with its
         * mean RTT and probe counts and no phi. */
        fprintf(mf,
                "15 SLOWOK 127.0.0.1:17905 2 1700000408 "
                "last_seen_ms=1 probes_sent=41 probes_answered=40 "
                "rtt_mean_ms=4\n");
        /* A FLAPRATE event line (0.76.0) loads as FLAPRATE with
         * its flap count and probe counts and no phi — and since
         * 0.93.0 it carries the lifetime count too, like every
         * event for a member that has flapped. */
        fprintf(mf,
                "16 FLAPRATE 127.0.0.1:17905 2 1700000409 "
                "last_seen_ms=3 probes_sent=51 probes_answered=44 "
                "flaps_10m=5 flap_count=7\n");
        /* A FLAP event line (0.79.0) loads as FLAP with its
         * lifetime and recent flap counts and probe counts and
         * no phi. */
        fprintf(mf,
                "17 FLAP 127.0.0.1:17905 2 1700000410 "
                "last_seen_ms=5 probes_sent=71 probes_answered=68 "
                "flaps_10m=2 flap_count=3\n");
        fclose(mf);
    }
    CHECK(pulse_event_log_load(&restored, ev_path) == 11);
    CHECK(pulse_event_latest_seq(&restored) == 17);
    CHECK(pulse_event_oldest_seq(&restored) == 8);
    CHECK(pulse_event_wait(&restored, 7, &ev, 20) == 1);
    CHECK(ev.seq == 8 && ev.type == PULSE_EVENT_DEAD);
    /* A line without the trailing phi field — the pre-0.60.0
     * format — loads with phi -1, so an old log still loads. */
    CHECK(ev.phi == -1);
    /* ...and without a last_seen_ms field either — the
     * pre-0.61.0 format — it loads with last_seen_ms -1. */
    CHECK(ev.last_seen_ms == -1);
    CHECK(pulse_event_wait(&restored, 8, &ev, 20) == 1);
    CHECK(ev.seq == 9 && ev.type == PULSE_EVENT_JOINED &&
          ev.last_seen_ms == 437);
    CHECK(ev.phi == -1);
    CHECK(pulse_event_wait(&restored, 9, &ev, 20) == 1);
    CHECK(ev.seq == 10 && ev.type == PULSE_EVENT_QUIET &&
          ev.last_seen_ms == 305);
    CHECK(ev.phi == -1);
    CHECK(pulse_event_wait(&restored, 10, &ev, 20) == 1);
    CHECK(ev.seq == 11 && ev.type == PULSE_EVENT_LOWRATE &&
          ev.last_seen_ms == 640);
    CHECK(ev.phi == -1);
    CHECK(ev.probes_sent == 24);
    CHECK(ev.probes_answered == 6);
    CHECK(ev.probe_rate == 0.20);
    /* The RATEOK event recorded after it comes back with its
     * rate and counts (0.69.0): the recovery survives the load
     * with the number that ended the episode. */
    CHECK(pulse_event_wait(&restored, 11, &ev, 20) == 1);
    CHECK(ev.seq == 12 && ev.type == PULSE_EVENT_RATEOK &&
          ev.last_seen_ms == 120);
    CHECK(ev.phi == -1);
    CHECK(ev.probes_sent == 20);
    CHECK(ev.probes_answered == 16);
    CHECK(ev.probe_rate == 0.80);
    /* The QUIETOK event recorded after it comes back with the
     * age at the recovery and the probe counts (0.72.0): the
     * recovery survives the load with how quickly the peer came
     * back. */
    CHECK(pulse_event_wait(&restored, 12, &ev, 20) == 1);
    CHECK(ev.seq == 13 && ev.type == PULSE_EVENT_QUIETOK &&
          ev.last_seen_ms == 88);
    CHECK(ev.phi == -1);
    CHECK(ev.probes_sent == 21);
    CHECK(ev.probes_answered == 20);
    CHECK(ev.probe_rate == -1);
    /* The SLOW event recorded after it comes back with the mean
     * at the crossing and the probe counts (0.73.0): the warning
     * survives the load with the number that fired it. */
    CHECK(pulse_event_wait(&restored, 13, &ev, 20) == 1);
    CHECK(ev.seq == 14 && ev.type == PULSE_EVENT_SLOW &&
          ev.last_seen_ms == 2);
    CHECK(ev.phi == -1);
    CHECK(ev.probes_sent == 31);
    CHECK(ev.probes_answered == 30);
    CHECK(ev.rtt_mean_ms == 12);
    /* The SLOWOK event recorded after it comes back with the mean
     * at the recovery and the probe counts (0.73.0): the recovery
     * survives the load with how far the mean had come back. */
    CHECK(pulse_event_wait(&restored, 14, &ev, 20) == 1);
    CHECK(ev.seq == 15 && ev.type == PULSE_EVENT_SLOWOK &&
          ev.last_seen_ms == 1);
    CHECK(ev.phi == -1);
    CHECK(ev.probes_sent == 41);
    CHECK(ev.probes_answered == 40);
    CHECK(ev.rtt_mean_ms == 4);
    /* The FLAPRATE event recorded after it comes back with the
     * count at the crossing and the probe counts (0.76.0): the
     * warning survives the load with the number that fired it. */
    CHECK(pulse_event_wait(&restored, 15, &ev, 20) == 1);
    CHECK(ev.seq == 16 && ev.type == PULSE_EVENT_FLAPRATE &&
          ev.last_seen_ms == 3);
    CHECK(ev.phi == -1);
    CHECK(ev.probes_sent == 51);
    CHECK(ev.probes_answered == 44);
    CHECK(ev.flaps_10m == 5);
    CHECK(ev.rtt_mean_ms == -1);
    /* Since 0.93.0 a FLAPRATE event carries the lifetime count
     * too: every event for a member that has flapped does, not
     * just a FLAP event. */
    CHECK(ev.flap_count == 7);
    /* The FLAP event recorded after it comes back with the
     * lifetime and recent counts at the completion and the probe
     * counts (0.79.0): the completion survives the load with
     * which flap it was. */
    CHECK(pulse_event_wait(&restored, 16, &ev, 20) == 1);
    CHECK(ev.seq == 17 && ev.type == PULSE_EVENT_FLAP &&
          ev.last_seen_ms == 5);
    CHECK(ev.phi == -1);
    CHECK(ev.probes_sent == 71);
    CHECK(ev.probes_answered == 68);
    CHECK(ev.flaps_10m == 2);
    CHECK(ev.flap_count == 3);
    CHECK(ev.rtt_mean_ms == -1);
    /* A line without the detection-latency fields — the
     * pre-0.94.0 format — loads with both -1, so an old log
     * still loads. */
    CHECK(ev.detect_ms == -1);
    CHECK(ev.suspect_dead_ms == -1);
    /* A line without the phi-history summary — the pre-0.95.0
     * format — loads with latest, maximum and samples all -1,
     * so an old log still loads. */
    CHECK(ev.phi_hist_latest == -1);
    CHECK(ev.phi_hist_max == -1);
    CHECK(ev.phi_hist_samples == -1);
    /* Pre-1.29.0 line: phi buckets absent, all -1. */
    CHECK(ev.phi_hist_buckets[0] == -1 && ev.phi_hist_buckets[5] == -1);
    /* Pre-1.30.0 line: probe-rate buckets absent, all -1. */
    CHECK(ev.probe_rate_hist_buckets[0] == -1 &&
          ev.probe_rate_hist_buckets[5] == -1);
    /* A line without the per-kind traffic counts — the
     * pre-0.96.0 format — loads with all twelve counts -1, so
     * an old log still loads. */
    CHECK(ev.traffic_sent_kinds[0] == -1);
    CHECK(ev.traffic_sent_kinds[1] == -1);
    CHECK(ev.traffic_sent_kinds[2] == -1);
    CHECK(ev.traffic_sent_kinds[3] == -1);
    CHECK(ev.traffic_sent_kinds[4] == -1);
    CHECK(ev.traffic_sent_kinds[5] == -1);
    CHECK(ev.traffic_recv_kinds[0] == -1);
    CHECK(ev.traffic_recv_kinds[1] == -1);
    CHECK(ev.traffic_recv_kinds[2] == -1);
    CHECK(ev.traffic_recv_kinds[3] == -1);
    CHECK(ev.traffic_recv_kinds[4] == -1);
    CHECK(ev.traffic_recv_kinds[5] == -1);
    /* A line without the full phi history — the pre-0.97.0
     * format — loads with the count -1 and every slot -1, so
     * an old log still loads. */
    CHECK(ev.phi_hist_list_count == -1);
    CHECK(ev.phi_hist_list_ms[0] == -1);
    CHECK(ev.phi_hist_list_phi[0] == -1);
    CHECK(ev.phi_hist_list_ms[8] == -1);
    CHECK(ev.phi_hist_list_phi[8] == -1);
    /* Pre-1.24.0 line: probe-rate list absent, count/slots -1. */
    CHECK(ev.probe_rate_hist_list_count == -1);
    CHECK(ev.probe_rate_hist_list_ms[0] == -1);
    CHECK(ev.probe_rate_hist_list_rate[0] == -1);
    /* A line without the detection-latency aggregates — the
     * pre-0.98.0 format — loads with mean, maximum and samples
     * all -1 for both triples, so an old log still loads. */
    CHECK(ev.detect_mean_ms == -1);
    CHECK(ev.detect_max_ms == -1);
    CHECK(ev.refute_ms == -1 && ev.refute_samples == -1);
    CHECK(ev.refute_hist[0] == -1);
    CHECK(ev.detect_hist[0] == -1 && ev.suspect_dead_hist[0] == -1);
    CHECK(ev.detect_samples == -1);
    CHECK(ev.suspect_dead_mean_ms == -1);
    CHECK(ev.suspect_dead_max_ms == -1);
    CHECK(ev.suspect_dead_samples == -1);
    /* A line without the source and metadata — the pre-0.99.0
     * format — loads with an empty source and meta_count -1, so
     * an old log still loads. */
    CHECK(ev.source[0] == '\0');
    CHECK(ev.meta_count == -1);
    /* A line without the indirect counters — the pre-1.11.0
     * format — loads with all four -1, so an old log still
     * loads. */
    CHECK(ev.indirect_requested == -1);
    CHECK(ev.indirect_answered == -1);
    CHECK(ev.indirect_unanswered == -1);
    CHECK(ev.indirect_relayless == -1);
    /* A line without the relay counters — the pre-1.13.0
     * format — loads with all three -1, so an old log still
     * loads. */
    CHECK(ev.relay_forwarded == -1);
    CHECK(ev.relay_expired == -1);
    CHECK(ev.relay_dropped == -1);
    /* A line without the seed-rejoin count — the pre-1.14.0
     * format — loads with it -1, so an old log still loads. */
    CHECK(ev.seed_rejoins == -1);
    /* A line without the seed-rejoin failure streak — the
     * pre-1.47.0 format — loads with it -1 too. */
    CHECK(ev.seed_rejoin_failures == -1);
    /* A line without the seed-rejoin backoff — the
     * pre-1.48.0 format — loads with it -1 too. */
    CHECK(ev.seed_rejoin_backoff_ms == -1);
    /* A line without the seed last-rejoin time — the
     * pre-1.49.0 format — loads with it -1 too. */
    CHECK(ev.seed_last_rejoin_ms == -1);
    /* A line without the seed last-rejoin age — the
     * pre-1.52.0 format — loads with it -1 too. */
    CHECK(ev.seed_last_rejoin_age_ms == -1);
    /* A line without the seed-rejoin next-due time — the
     * pre-1.54.0 format — loads with it -1 too. */
    CHECK(ev.seed_rejoin_next_due_ms == -1);
    /* A line without the pending seed-retry count — the
     * pre-1.71.0 format — loads with it -1 too. */
    CHECK(ev.seed_rejoin_pending == -1);
    /* A line without the traffic fields — the pre-0.87.0 format
     * — loads with both totals -1, so an old log still loads. */
    CHECK(ev.traffic_sent == -1);
    CHECK(ev.traffic_recv == -1);
    /* A line without the histogram buckets or the rate-history
     * summary — the pre-0.88.0 format — loads with all five
     * buckets -1 and the summary -1, so an old log still
     * loads. */
    CHECK(ev.rtt_hist[0] == -1);
    CHECK(ev.rtt_hist[1] == -1);
    CHECK(ev.rtt_hist[2] == -1);
    CHECK(ev.rtt_hist[3] == -1);
    CHECK(ev.rtt_hist[4] == -1);
    CHECK(ev.probe_rate_hist_latest == -1);
    CHECK(ev.probe_rate_hist_min == -1);
    CHECK(ev.probe_rate_hist_samples == -1);
    pulse_event_log_free(&restored);
    unlink(ev_path);
}

int main(void) {
    test_event_log();

    g_hooks.ctx = NULL;
    g_hooks.snapshot = snapshot_hook;
    g_hooks.metrics = metrics_hook;
    g_hooks.force_leave = force_leave_hook;
    g_hooks.reload_peer_file = reload_hook;
    g_hooks.peer_file_state = peer_file_state_hook;
    g_hooks.set_meta = NULL;
    g_hooks.phi_enabled = phi_enabled_hook;
    g_hooks.phi_threshold = phi_threshold_hook;
    g_hooks.phi_adaptive = phi_adaptive_hook;
    g_hooks.peer_source = peer_source_hook;
    g_hooks.slow_rtt_threshold_ms = 0;
    g_hooks.quiet_threshold_ms = 0;
    g_hooks.low_probe_rate_frac = 0;
    g_hooks.flap_rate_threshold = 0;
    g_hooks.self_id = "127.0.0.1:17999";
    g_hooks.start_ms = pulse_now_ms();

    /* Port 18991: no other suite uses it. */
    int fd = control_listen(18991, AF_INET);
    CHECK(fd >= 0);
    if (fd < 0) {
        printf("test_control: %d passed, %d failed\n", checks - failures,
               failures);
        return 1;
    }
    pthread_t server;
    CHECK(pthread_create(&server, NULL, serve_thread, &fd) == 0);

    /* 16 KB, not 8 KB: the replies grow a field at a time
     * (0.62.0's per-member "quiet" flag and "quiet_peers" pushed
     * the JSON reply past 4 KB with the canned table, and
     * 0.76.0's "pulse_flap_rate_peers" family pushed the
     * PROMETHEUS reply past 8 KB, cutting off the tail lines),
     * and a truncated reply drops the watch "streams" array at
     * the end. */
    char reply[65536]; /* PROMETHEUS outgrew 32 KB (1.41.0) */

    /* RELOAD success: the exact outcome line, no END trailer (like
     * LEAVE/META, a single-line reply). */
    g_reload_mode = 0;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "OK peers=3 added=1 dropped=0 kept=0 bad=0"
                 " seed_rejoin_pending=0\n") == 0);

    /* RELOAD with no --peer-file. */
    g_reload_mode = 1;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR no peer file seed_rejoin_pending=0\n") == 0);

    /* RELOAD with an unreadable file: the reason rides in the ERR. */
    g_reload_mode = 2;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR cannot read peer file /tmp/nope: No such file or directory seed_rejoin_pending=0\n") == 0);

    /* MEMBERS on an empty table is just the END line trailing
     * the pending count (1.68.0); an unknown command is
     * still a clean ERR, so the dispatch around RELOAD is intact. */
    g_peers_empty = 1;
    CHECK(send_cmd(18991, "MEMBERS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "END seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "BOGUS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR unknown command seed_rejoin_pending=0\n") == 0);

    /* Pending seed retries on every remaining ERR reply
     * (1.66.0): with the canned seed mid-retry (metrics mode 2,
     * one seed with a live failure streak), each refusal family
     * trails seed_rejoin_pending=1 read fresh -- unknown/empty
     * commands, LEAVE, META, RELOAD and WATCH pause/resume
     * refusals (the filter refusal is checked canned-1 where
     * it is exercised below) -- the existing ERR text keeping its
     * position as the prefix. The =0 forms are checked where
     * each family is exercised below. */
    g_metrics_mode = 2;
    CHECK(send_cmd(18991, "BOGUS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR unknown command seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR empty command seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "LEAVE\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR usage: LEAVE <member-id> seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "LEAVE 127.0.0.1:17942\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR unknown member 127.0.0.1:17942"
                 " seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "META\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR usage: META <key=value> seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "META k=v\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR meta not supported seed_rejoin_pending=1\n") == 0);
    g_reload_mode = 1;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR no peer file seed_rejoin_pending=1\n") == 0);
    g_reload_mode = 2;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR cannot read peer file /tmp/nope: No such file"
                 " or directory seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "WATCH PAUSE 99\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR unknown watch session 99 seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "WATCH PAUSE xyz\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch session xyz seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "WATCH PAUSE\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR usage: WATCH PAUSE <session>"
                 " seed_rejoin_pending=1\n") == 0);

    /* Pending seed retries on the OK LEAVE/META/RELOAD replies
     * (1.67.0): the same canned seed mid-retry, so each success
     * line trails seed_rejoin_pending=1 read fresh, existing OK
     * text keeping its position as the prefix. The =0 RELOAD
     * form is checked above; healthy =0 LEAVE/META forms ride
     * the integration suites. */
    g_leave_mode = 1;
    CHECK(send_cmd(18991, "LEAVE 127.0.0.1:17942\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "OK 127.0.0.1:17942 seed_rejoin_pending=1\n") == 0);
    g_leave_mode = 0;
    g_hooks.set_meta = set_meta_hook;
    CHECK(send_cmd(18991, "META k=v\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "OK k=v seed_rejoin_pending=1\n") == 0);
    g_hooks.set_meta = NULL;
    g_reload_mode = 0;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "OK peers=3 added=1 dropped=0 kept=0 bad=0"
                 " seed_rejoin_pending=1\n") == 0);

    /* Cluster time at margin on the OK LEAVE/META/RELOAD
     * replies (1.94.0): adaptive on with the canned table
     * back, so each success line also trails the one sampled
     * canned window aggregated (1 member, 1 of 2 at the
     * margin) after the pending count, read fresh at reply
     * time, like the OK paused/resumed replies (1.93.0).
     * The plain, not-adapting forms are the three checks
     * just above (absent, never a fabricated zero). Table
     * emptied again and modes restored after, so the END
     * checks below keep reading the empty table. */
    g_peers_empty = 0;
    g_phi_mode = 1;
    g_phi_adaptive = 1;
    g_leave_mode = 1;
    CHECK(send_cmd(18991, "LEAVE 127.0.0.1:17942\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "OK 127.0.0.1:17942 seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);
    g_leave_mode = 0;
    g_hooks.set_meta = set_meta_hook;
    CHECK(send_cmd(18991, "META k=v\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "OK k=v seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);
    g_hooks.set_meta = NULL;
    g_reload_mode = 0;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "OK peers=3 added=1 dropped=0 kept=0 bad=0"
                 " seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);

    /* Cluster time at margin on the ERR replies (1.95.0):
     * still adaptive with the canned table, so each refusal
     * family through send_err -- unknown/empty commands,
     * LEAVE/META/RELOAD errors, WATCH pause refusal --
     * also trails the same canned aggregate after the
     * pending count, read fresh at reply time, like the OK
     * replies above. The plain, not-adapting forms are the
     * 1.66.0 checks above (absent, never a fabricated
     * zero); the ERR gap line keeps its own formatter and
     * its single aggregate (1.93.0, checked below). */
    CHECK(send_cmd(18991, "BOGUS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR unknown command seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);
    CHECK(send_cmd(18991, "\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR empty command seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);
    CHECK(send_cmd(18991, "LEAVE 127.0.0.1:17942\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR unknown member 127.0.0.1:17942"
                 " seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);
    CHECK(send_cmd(18991, "META k=v\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR meta not supported seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);
    g_reload_mode = 1;
    CHECK(send_cmd(18991, "RELOAD\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR no peer file seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);
    g_reload_mode = 0;
    CHECK(send_cmd(18991, "WATCH PAUSE 99\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR unknown watch session 99"
                 " seed_rejoin_pending=1"
                 " phi_envelope_headroom_margin_cluster="
                 "1 1 2 0.5000\n") == 0);

    /* Cluster time at margin on the one-shot END lines
     * (1.96.0): still adaptive with the canned table, so
     * every one-shot listing -- MEMBERS/PEERS (1.68.0) and
     * STATUS/METRICS/JSON/PROMETHEUS (1.70.0) -- closes
     * with the same canned aggregate after the pending
     * count, read fresh at reply close, exactly once on
     * the END line (the WATCH snapshot END keeps its
     * single aggregate, 1.90.0, checked below; STATUS
     * carries a second copy on its body line since
     * 1.97.0, checked just below). The plain,
     * not-adapting forms are the END checks just below
     * (absent, never a fabricated zero). */
    {
        static const char *cmds[6] = {"MEMBERS\n", "PEERS\n",
                                      "STATUS\n", "METRICS\n",
                                      "JSON\n", "PROMETHEUS\n"};
        const char *tail =
            "END seed_rejoin_pending=1"
            " phi_envelope_headroom_margin_cluster="
            "1 1 2 0.5000\n";
        size_t tlen = strlen(tail);
        for (int i = 0; i < 6; i++) {
            CHECK(send_cmd(18991, cmds[i], reply, sizeof reply) > 0);
            size_t rlen = strlen(reply);
            CHECK(rlen >= tlen &&
                  strcmp(reply + rlen - tlen, tail) == 0);
            const char *once =
                strstr(reply, " phi_envelope_headroom_margin_cluster=");
            CHECK(once != NULL);
            if (once != NULL) {
                const char *twice = strstr(
                    once + 1,
                    " phi_envelope_headroom_margin_cluster=");
                if (i == 2) {
                    /* STATUS (1.97.0): body copy plus END
                     * copy, never a third. */
                    CHECK(twice != NULL &&
                          strstr(twice + 1,
                                 " phi_envelope_headroom_"
                                 "margin_cluster=") == NULL);
                } else {
                    CHECK(twice == NULL);
                }
            }
        }
        /* Cluster time at margin on the STATUS body line
         * (1.97.0): still adaptive with the canned table,
         * so the first line itself trails the same canned
         * aggregate after seed_rejoin_pending -- a
         * first-line-only health-check consumer need not
         * read to the END terminator, which keeps its own
         * copy (1.96.0). The plain form is the 1.60.0
         * STATUS check below (absent, never a fabricated
         * zero). Uptime is timing-dependent, so the body
         * is matched by its exact tail. */
        CHECK(send_cmd(18991, "STATUS\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply,
                     " total=4 seed_rejoin_pending=1"
                     " phi_envelope_headroom_margin_cluster="
                     "1 1 2 0.5000\n"
                     "END seed_rejoin_pending=1"
                     " phi_envelope_headroom_margin_cluster="
                     "1 1 2 0.5000\n") != NULL);
        /* Cluster time at margin at the JSON top level
         * (1.98.0): still adaptive, so the header carries
         * the same canned aggregate as an object right
         * after seed_rejoin_pending, before members --
         * mirroring STATUS (1.97.0) -- and the
         * metrics-object copy (1.89.0) agrees with it.
         * The plain form is null, checked below. */
        CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply,
                     "\"seed_rejoin_pending\":1,"
                     "\"phi_envelope_headroom_margin_cluster\":"
                     "{\"members\":1,\"margin_samples\":1,"
                     "\"samples\":2,\"share\":0.5000},"
                     "\"members\":[") != NULL);
        CHECK(strstr(reply,
                     "\"phi_envelope_headroom_margin\":"
                     "{\"members\":1,\"margin_samples\":1,"
                     "\"samples\":2,\"share\":0.5000}") != NULL);
    }
    g_phi_mode = 0;
    g_phi_adaptive = 0;
    g_peers_empty = 1;

    /* Pending seed retries on the MEMBERS/PEERS END lines
     * (1.68.0): the same canned seed mid-retry, table still
     * empty, so each listing is exactly its END line trailing
     * seed_rejoin_pending=1 read fresh, END keeping its
     * position as the prefix. The =0 forms are checked on the
     * empty MEMBERS above and the empty/canned PEERS below. */
    CHECK(send_cmd(18991, "MEMBERS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "END seed_rejoin_pending=1\n") == 0);
    CHECK(send_cmd(18991, "PEERS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "END seed_rejoin_pending=1\n") == 0);

    /* Pending seed retries on the STATUS/METRICS/JSON/
     * PROMETHEUS END lines (1.70.0): the same canned seed
     * mid-retry, so each one-shot summary reply closes
     * END seed_rejoin_pending=1 read fresh, END keeping
     * its position as the prefix. The =0 forms are checked
     * where each reply is exercised below. */
    {
        static const char *cmds[4] = {"STATUS\n", "METRICS\n",
                                      "JSON\n", "PROMETHEUS\n"};
        const char *tail = "END seed_rejoin_pending=1\n";
        size_t tlen = strlen(tail);
        for (int i = 0; i < 4; i++) {
            CHECK(send_cmd(18991, cmds[i], reply, sizeof reply) > 0);
            size_t rlen = strlen(reply);
            CHECK(rlen >= tlen &&
                  strcmp(reply + rlen - tlen, tail) == 0);
        }
    }
    g_metrics_mode = 0;

    /* PEERS on an empty table is just the END line too,
     * trailing the pending count (1.68.0). */
    CHECK(send_cmd(18991, "PEERS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "END seed_rejoin_pending=0\n") == 0);
    g_peers_empty = 0;

    /* PEERS on the canned table: one line per member, then END.
     * Last-seen is timing-dependent (0 or 1 ms for a peer heard from
     * just now), so it is checked as "-" or all digits, never an
     * exact number; id, incarnation, state and source are exact. */
    CHECK(send_cmd(18991, "PEERS\n", reply, sizeof reply) > 0);
    {
        const char *want_id[4] = {"127.0.0.1:17999", "127.0.0.1:17901",
                                  "127.0.0.1:17903", "127.0.0.1:17902"};
        unsigned want_inc[4] = {1, 1, 2, 1};
        const char *want_state[4] = {"ALIVE", "ALIVE", "ALIVE", "DEAD"};
        const char *want_seen[4] = {"-", "digits", "digits", "-"};
        const char *want_src[4] = {"self", "seed", "peer-file",
                                   "discovered"};
        int nlines = 0;
        char *save = NULL;
        char *line = strtok_r(reply, "\n", &save);
        while (line) {
            if (strncmp(line, "END", 3) == 0) break;
            CHECK(nlines < 4);
            if (nlines < 4) {
                char id[64], state[16], seen[32], src[16];
                unsigned inc = 0;
                CHECK(sscanf(line, "PEER %63s %u %15s %31s %15s", id,
                             &inc, state, seen, src) == 5);
                CHECK(strcmp(id, want_id[nlines]) == 0);
                CHECK(inc == want_inc[nlines]);
                CHECK(strcmp(state, want_state[nlines]) == 0);
                if (strcmp(want_seen[nlines], "-") == 0) {
                    CHECK(strcmp(seen, "-") == 0);
                } else {
                    int all_digits = seen[0] != '\0';
                    for (int i = 0; seen[i]; i++)
                        if (!isdigit((unsigned char)seen[i]))
                            all_digits = 0;
                    CHECK(all_digits);
                }
                CHECK(strcmp(src, want_src[nlines]) == 0);
            }
            nlines++;
            line = strtok_r(NULL, "\n", &save);
        }
        CHECK(nlines == 4);
        CHECK(line != NULL &&
              strcmp(line, "END seed_rejoin_pending=0") == 0);
    }

    /* A node with no peer_source hook: PEERS still answers, with
     * every non-self member as "discovered" and self as "self". */
    g_hooks.peer_source = NULL;
    CHECK(send_cmd(18991, "PEERS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "PEER 127.0.0.1:17999 1 ALIVE - self\n") != NULL);
    CHECK(strstr(reply, "PEER 127.0.0.1:17901 1 ALIVE ") != NULL);
    CHECK(strstr(reply, " discovered\n") != NULL);
    CHECK(strstr(reply, " seed\n") == NULL);
    CHECK(strstr(reply, " peer-file\n") == NULL);
    g_hooks.peer_source = peer_source_hook;

    /* METRICS (0.28.0): the peer-file state rides at the end of the
     * line — path, last reload time / last mtime as unix seconds,
     * and the counts from the last load. Exact first line: the
     * canned metrics are all zero, so every other field is known
     * too. Time since last contact (0.59.0) rides after it as one
     * "LASTSEEN <id> <ms>" line per member heard from — the canned
     * table's two heard-from peers, 17901 and 17903, in table
     * order, with timing-dependent values checked as all digits
     * like PEERS does; self (17999) and the never-heard-from peer
     * (17902) have no line. Time since last gossip (0.90.0)
     * rides after the LASTSEEN lines as one "LASTGOSSIP <id>
     * <ms>" line per member heard gossiping from — the same two
     * canned peers, 17901 and 17903, in table order, values
     * checked as all digits; self and the never-heard-gossiping
     * peer (17902, last_gossip_ms 0) have no line. Per-member probe RTT (0.63.0) rides
     * after the LASTGOSSIP lines as one "RTT <id> <last> <mean>
     * <max>" line per member that answered a probe — the canned
     * table's 17901 (last 3, mean 2, max 7 over 4 samples) and
     * 17903 (last 0, mean 0, max 0, a real sub-millisecond probe)
     * in table order, exact values since they are canned; self
     * and the never-heard-from peer (17902, rtt_ms -1) have no
     * line — then the RTTHIST lines (0.85.0), one "RTTHIST <id>
     * [a,b,c,d,e]" line per member that answered a probe, after
     * the RTT lines — the canned 17901 ([2,1,1,0,0]) and 17903
     * ([1,0,0,0,0]), exact values since they are canned; self
     * and the never-heard-from peer (17902, rtt_ms -1) have no
     * line — then the PROBES lines (0.66.0), one "PROBES <id>
     * <sent> <answered>" line per member that has been probed,
     * after the RTTHIST lines — the canned 17901 (5 sent, 4
     * answered) and 17903 (2 sent, 1 answered), exact values;
     * self (never probes itself) and the never-heard-from peer
     * (17902, never probed) have no line — then END. */
    g_peerfile_mode = 0;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    {
        static const char metrics_line[] =
            "METRICS suspected=0 dead=0 refutes=0 joins=0 "
            "seed_rejoins=0 seed_rejoins_by_seed=- "
            "seed_last_rejoin_ms_by_seed=- "
            "seed_rejoin_backoff_ms_by_seed=- "
            "seed_rejoin_failures_by_seed=- "
            "seed_last_rejoin_age_ms_by_seed=- "
            "seed_rejoin_next_due_ms_by_seed=- "
            "seed_rejoin_next_due_in_ms_by_seed=- seed_rejoin_pending=0 "
            "adaptive_fast_cycles=0 suspect_refuted=0 "
            "indirect_expired=0 indirect_dropped=0 "
            "indirect_forwarded=0 indirect_requested=0 "
            "indirect_answered=0 indirect_unanswered=0 "
            "indirect_relayless=0 "
            "detect_latency_ms mean=- max=- samples=0 "
            "hist=[0,0,0,0,0] suspect_to_dead_ms mean=- max=- "
            "samples=0 hist=[0,0,0,0,0] refute_latency_ms mean=- max=- "
            "samples=0 hist=[0,0,0,0,0] "
            "probe_rtt_ms mean=- max=- samples=0 "
            "hist=[0,0,0,0,0] slow_peers=0 quiet_peers=0 "
            "gossip_stall_peers=0 "
            "low_probe_rate_peers=0 flap_rate_peers=0 "
            "peer_file=/tmp/peers "
            "last_reload=1700000000 last_mtime=1699999000 "
            "pf_peers=3 pf_added=1 pf_dropped=0 pf_kept=1 "
            "pf_bad=0 watch_subscribers=0 watch_sessions=0 "
            "watch_delivered=0 watch_filtered=0 watch_dropped=0 "
            "watch_paused=0 watch_event_log_cap=128 "
            "gossip_digest_size=16 phi_threshold=5.50\n";
        CHECK(strncmp(reply, metrics_line, sizeof metrics_line - 1) == 0);
        const char *want_seen_id[2] = {"127.0.0.1:17901",
                                       "127.0.0.1:17903"};
        const char *want_rtt[2] = {"RTT 127.0.0.1:17901 3 2 7",
                                   "RTT 127.0.0.1:17903 0 0 0"};
        const char *want_rtthist[2] = {
            "RTTHIST 127.0.0.1:17901 [2,1,1,0,0]",
            "RTTHIST 127.0.0.1:17903 [1,0,0,0,0]"};
        const char *want_probes[2] = {"PROBES 127.0.0.1:17901 5 4",
                                      "PROBES 127.0.0.1:17903 2 1"};
        /* Probe-rate history in METRICS (0.74.0): the RATEHIST
         * lines ride after the PROBES lines, in table order —
         * the 17901 history [1.00, 0.80], the 17903 history
         * [0.20, 0.20], and the DEAD 17902's frozen [0.00] — and
         * self, which never probes itself, has none. */
        const char *want_ratehist[3] = {
            "RATEHIST 127.0.0.1:17901 0.80 0.80 2 [0,0,1,0,1,0]",
            "RATEHIST 127.0.0.1:17903 0.20 0.20 2 [2,0,0,0,0,0]",
            "RATEHIST 127.0.0.1:17902 0.00 0.00 1 [1,0,0,0,0,0]"};
        /* Flap counter in METRICS (0.75.0): the FLAP lines ride
         * after the RATEHIST lines, in table order — the 17901
         * peer (2 flaps, both recent) and the DEAD 17902 (1
         * flap) — and the never-flapped 17903 and self have
         * none. */
        const char *want_flap[2] = {"FLAP 127.0.0.1:17901 2 2",
                                    "FLAP 127.0.0.1:17902 1 1"};
        /* Gossip traffic in METRICS (0.80.0): the TRAFFIC line
         * rides after the FLAP lines — only the 17901 peer has
         * exchanged a datagram in the canned table. */
        const char *want_traffic[1] = {
            "TRAFFIC 127.0.0.1:17901 "
            "sent=ping:40,ack:30,ping_req:2,join:1,gossip:25,sync:22 "
            "recv=ping:38,ack:28,ping_req:1,join:1,gossip:24,sync:26"};
        /* Per-member detection latency in METRICS (0.81.0): the
         * DETECT lines ride after the TRAFFIC lines, in table order
         * — the 17901 peer (last 203, mean 225, max 300, 2
         * samples) — and the SUSPECTDEAD lines ride after them —
         * the 17901 peer (last 301, mean 301, max 302, 2
         * samples) and the DEAD 17902 (1000 / 1000 / 1000 / 1,
         * kept until GC). The never-suspected 17903 and self
         * have no line of either kind, and the never-heard-from
         * 17902 has no DETECT line: it has no heartbeat gap to
         * measure. */
        const char *want_detect[1] = {
            "DETECT 127.0.0.1:17901 203 225 300 2 [0,1,1,0,0]"};
        const char *want_suspectdead[2] = {
            "SUSPECTDEAD 127.0.0.1:17901 301 301 302 2 [0,0,2,0,0]",
            "SUSPECTDEAD 127.0.0.1:17902 1000 1000 1000 1 [0,0,0,0,1]"};
        /* Per-member indirect counters in METRICS (1.10.0): the
         * INDIRECT lines ride after the SUSPECTDEAD lines, in
         * table order — 17901 (6 requested, 2 answered, 1
         * unanswered, 0 relay-less) and the relay-less-only
         * 17903 (0 / 0 / 0 / 3); self and the never-escalated
         * 17902 have none. */
        const char *want_refute[1] = {
            "REFUTE 127.0.0.1:17901 120 210 300 2 [0,1,1,0,0]"};
        const char *want_indirect[2] = {
            "INDIRECT 127.0.0.1:17901 6 2 1 0",
            "INDIRECT 127.0.0.1:17903 0 0 0 3"};
        /* Per-member relay counters in METRICS (1.12.0): the
         * RELAY lines ride after the INDIRECT lines, in table
         * order — 17901 (4 forwarded, 1 expired, 2 dropped) and
         * the dropped-only 17903 (0 / 0 / 5); self and the
         * never-relayed-about 17902 have none. */
        const char *want_relay[2] = {
            "RELAY 127.0.0.1:17901 4 1 2",
            "RELAY 127.0.0.1:17903 0 0 5"};
        int neffhist = 0, nheadhist = 0, ncphihist = 0, nmarginhist = 0, nsushist = 0, nprhist = 0, nseen = 0, nseenhist = 0, ngossip = 0, ngossiphist = 0, nrtt = 0, nrttmean = 0, nrtthist = 0, nprobes = 0, nprobehist = 0, nratehist = 0, nflap = 0;
        int ntraffic = 0, ndetect = 0, nsuspectdead = 0, nrefute = 0, nindirect = 0, nindirecthist = 0, nrelay = 0, nrelayhist = 0, nseedhist = 0, nseedbackoffhist = 0, nseedfailureshist = 0, nseedagehist = 0, nseeddueinhist = 0, nflaphist = 0, nflaps10mhist = 0, ntraffichist = 0;
        char *save = NULL;
        char *line = strtok_r(reply + sizeof metrics_line - 1, "\n",
                              &save);
        while (line) {
            if (strcmp(line, "END seed_rejoin_pending=0") == 0) break;
            if (neffhist < 1) {
                /* Cluster effective-threshold histogram
                 * (1.76.0): one PHITHRESHOLDEFFECTIVEHIST line
                 * before CLUSTERPHIHIST, all zeros / 0 members
                 * -- not adapting in this canned reply, always
                 * present like the other cluster histograms. */
                CHECK(strcmp(line,
                             "PHITHRESHOLDEFFECTIVEHIST "
                             "[0,0,0,0,0,0] 0") == 0);
                neffhist++;
            } else if (nheadhist < 1) {
                /* Cluster envelope-headroom histogram
                 * (1.77.0): one PHIENVELOPEHEADROOMHIST line
                 * after PHITHRESHOLDEFFECTIVEHIST, all zeros
                 * / 0 members -- not adapting in this canned
                 * reply, always present like the other
                 * cluster histograms. */
                CHECK(strcmp(line,
                             "PHIENVELOPEHEADROOMHIST "
                             "[0,0,0,0,0,0] 0") == 0);
                nheadhist++;
            } else if (ncphihist < 1) {
                /* Cluster phi histogram (1.35.0): one
                 * CLUSTERPHIHIST line after the (absent, phi
                 * mode off) PHI lines, all zeros / 0 members --
                 * always present, like the other cluster
                 * histograms. */
                CHECK(strcmp(line,
                             "CLUSTERPHIHIST [0,0,0,0,0,0] 0") == 0);
                ncphihist++;
            } else if (nmarginhist < 1) {
                /* Cluster time at margin (1.89.0): one
                 * PHIENVELOPEHEADROOMMARGINHIST line after
                 * the (absent, not adapting) per-member
                 * margin lines, all zeros -- always present
                 * like the other cluster aggregates. */
                CHECK(strcmp(line,
                             "PHIENVELOPEHEADROOMMARGINHIST "
                             "0 0 0 0.0000") == 0);
                nmarginhist++;
            } else if (nsushist < 1) {
                /* Cluster suspect-age histogram (1.33.0): one
                 * SUSPECTHIST line after the (absent) SUSPECT
                 * lines, all zeros / 0 members -- nobody in the
                 * canned table is SUSPECT. */
                CHECK(strcmp(line, "SUSPECTHIST [0,0,0,0,0,0] 0") == 0);
                nsushist++;
            } else if (nseen < 2) {
                char id[64], ms[32];
                CHECK(sscanf(line, "LASTSEEN %63s %31s", id, ms) == 2);
                CHECK(strcmp(id, want_seen_id[nseen]) == 0);
                int all_digits = ms[0] != '\0';
                for (int i = 0; ms[i]; i++)
                    if (!isdigit((unsigned char)ms[i])) all_digits = 0;
                CHECK(all_digits);
                nseen++;
            } else if (nseenhist < 1) {
                /* Cluster last-seen-age histogram (1.32.0): one
                 * LASTSEENHIST line after the LASTSEEN lines,
                 * buckets summing to the 2 heard-from peers
                 * (exact bucket is timing-dependent). */
                long long b0,b1,b2,b3,b4,b5; int members;
                CHECK(sscanf(line, "LASTSEENHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                             &b0,&b1,&b2,&b3,&b4,&b5,&members) == 7);
                CHECK(members == 2);
                CHECK(b0+b1+b2+b3+b4+b5 == 2);
                nseenhist++;
            } else if (ngossip < 2) {
                char id[64], ms[32];
                CHECK(sscanf(line, "LASTGOSSIP %63s %31s", id, ms) == 2);
                CHECK(strcmp(id, want_seen_id[ngossip]) == 0);
                int all_digits = ms[0] != '\0';
                for (int i = 0; ms[i]; i++)
                    if (!isdigit((unsigned char)ms[i])) all_digits = 0;
                CHECK(all_digits);
                ngossip++;
            } else if (ngossiphist < 1) {
                /* Cluster last-gossip-age histogram (1.31.0): one
                 * LASTGOSSIPHIST line after the LASTGOSSIP lines,
                 * buckets summing to the 2 heard-gossiping peers
                 * (exact bucket is timing-dependent). */
                long long b0,b1,b2,b3,b4,b5; int members;
                CHECK(sscanf(line, "LASTGOSSIPHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                             &b0,&b1,&b2,&b3,&b4,&b5,&members) == 7);
                CHECK(members == 2);
                CHECK(b0+b1+b2+b3+b4+b5 == 2);
                ngossiphist++;
            } else if (nrtt < 2) {
                CHECK(strcmp(line, want_rtt[nrtt]) == 0);
                nrtt++;
            } else if (nrttmean < 1) {
                /* Cluster RTT-mean histogram (1.36.0): one
                 * RTTMEANHIST line after the RTT lines --
                 * canned means 2 / 0 bucket [1,1,0,0,0,0]. */
                CHECK(strcmp(line,
                             "RTTMEANHIST [1,1,0,0,0,0] 2") == 0);
                nrttmean++;
            } else if (nrtthist < 2) {
                CHECK(strcmp(line, want_rtthist[nrtthist]) == 0);
                nrtthist++;
            } else if (nprobes < 2) {
                CHECK(strcmp(line, want_probes[nprobes]) == 0);
                nprobes++;
            } else if (nprobehist < 2) {
                /* Cluster probe-counts histograms (1.40.0):
                 * PROBESSENTHIST / PROBESANSWEREDHIST after
                 * the PROBES lines -- canned counts 5 sent /
                 * 4 answered and 2 / 1, DEAD peer 0 / 0,
                 * bucket [1,2,0,0,0,0] in both directions,
                 * self excluded. */
                static const char *want_ph[2] = {
                    "PROBESSENTHIST [1,2,0,0,0,0] 3",
                    "PROBESANSWEREDHIST [1,2,0,0,0,0] 3"};
                CHECK(strcmp(line, want_ph[nprobehist]) == 0);
                nprobehist++;
            } else if (nprhist < 1) {
                /* Cluster probe-rate histogram (1.34.0): one
                 * PROBERATEHIST line after the (absent) LOWRATE
                 * lines -- live rates 0.80 / 0.20 / DEAD 0.00. */
                CHECK(strcmp(line,
                             "PROBERATEHIST [2,0,1,0,0,0] 3") == 0);
                nprhist++;
            } else if (nratehist < 3) {
                CHECK(strcmp(line, want_ratehist[nratehist]) == 0);
                nratehist++;
            } else if (nflap < 2) {
                CHECK(strcmp(line, want_flap[nflap]) == 0);
                nflap++;
            } else if (nflaphist < 1) {
                /* Cluster flap-count histogram (1.37.0): one
                 * FLAPHIST line after the FLAP lines -- canned
                 * counts 2 / DEAD 1 / never-flapped 0 bucket
                 * [1,1,1,0,0,0], self excluded. */
                CHECK(strcmp(line,
                             "FLAPHIST [1,1,1,0,0,0] 3") == 0);
                nflaphist++;
            } else if (nflaps10mhist < 1) {
                /* Cluster flaps-10m histogram (1.38.0): one
                 * FLAPS10MHIST line after FLAPHIST -- canned
                 * recent counts 2 / DEAD 1 / quiet 0 bucket
                 * [1,1,1,0,0,0], self excluded. */
                CHECK(strcmp(line,
                             "FLAPS10MHIST [1,1,1,0,0,0] 3") == 0);
                nflaps10mhist++;
            } else if (ntraffic < 1) {
                CHECK(strcmp(line, want_traffic[ntraffic]) == 0);
                ntraffic++;
            } else if (ntraffichist < 2) {
                /* Cluster traffic-totals histograms (1.39.0):
                 * TRAFFICSENTHIST / TRAFFICRECVHIST after the
                 * TRAFFIC lines -- canned totals 120 sent /
                 * 118 received for 17901, 0 / 0 for the other
                 * two non-self members, bucket [2,0,0,1,0,0]
                 * in both directions, self excluded. */
                static const char *want_th[2] = {
                    "TRAFFICSENTHIST [2,0,0,1,0,0] 3",
                    "TRAFFICRECVHIST [2,0,0,1,0,0] 3"};
                CHECK(strcmp(line, want_th[ntraffichist]) == 0);
                ntraffichist++;
            } else if (ndetect < 1) {
                CHECK(strcmp(line, want_detect[ndetect]) == 0);
                ndetect++;
            } else if (nsuspectdead < 2) {
                CHECK(strcmp(line,
                             want_suspectdead[nsuspectdead]) == 0);
                nsuspectdead++;
            } else if (nrefute < 1) {
                CHECK(strcmp(line, want_refute[nrefute]) == 0);
                nrefute++;
            } else if (nindirect < 2) {
                CHECK(strcmp(line, want_indirect[nindirect]) == 0);
                nindirect++;
            } else if (nindirecthist < 4) {
                /* Cluster indirect-probe-counts histograms
                 * (1.41.0): INDIRECT*HIST after the INDIRECT
                 * lines -- canned 17901 (6/2/1/0), 17903
                 * (0/0/0/3), DEAD 17902 all zero, so every
                 * shape buckets [2,1,0,0,0,0], self excluded. */
                static const char *want_ih[4] = {
                    "INDIRECTREQUESTEDHIST [2,1,0,0,0,0] 3",
                    "INDIRECTANSWEREDHIST [2,1,0,0,0,0] 3",
                    "INDIRECTUNANSWEREDHIST [2,1,0,0,0,0] 3",
                    "INDIRECTRELAYLESSHIST [2,1,0,0,0,0] 3"};
                CHECK(strcmp(line, want_ih[nindirecthist]) == 0);
                nindirecthist++;
            } else if (nrelay < 2) {
                CHECK(strcmp(line, want_relay[nrelay]) == 0);
                nrelay++;
            } else if (nrelayhist < 3) {
                /* Cluster relay-counts histograms (1.42.0):
                 * RELAY*HIST after the RELAY lines -- canned
                 * 17901 (4/1/2), 17903 (0/0/5), DEAD 17902
                 * all zero, so forwarded/expired bucket
                 * [2,1,0,0,0,0] and dropped [1,2,0,0,0,0],
                 * self excluded. */
                static const char *want_rh[3] = {
                    "RELAYFORWARDEDHIST [2,1,0,0,0,0] 3",
                    "RELAYEXPIREDHIST [2,1,0,0,0,0] 3",
                    "RELAYDROPPEDHIST [1,2,0,0,0,0] 3"};
                CHECK(strcmp(line, want_rh[nrelayhist]) == 0);
                nrelayhist++;
            } else if (nseedhist < 1) {
                /* Cluster seed-rejoin-count histogram
                 * (1.43.0): SEEDREJOINHIST after the
                 * RELAY*HIST lines -- canned metrics mode 0
                 * has no per-seed entries, so all three
                 * non-self members sit at <=0. */
                CHECK(strcmp(line,
                             "SEEDREJOINHIST [3,0,0,0,0,0] 3") == 0);
                nseedhist++;
            } else if (nseedbackoffhist < 1) {
                /* Cluster seed-rejoin-backoff histogram
                 * (1.44.0): SEEDREJOINBACKOFFHIST after the
                 * SEEDREJOINHIST line -- canned metrics mode
                 * 0 has no per-seed entries, so all three
                 * non-self members sit at <=0 (no backoff
                 * pending). */
                CHECK(strcmp(line,
                             "SEEDREJOINBACKOFFHIST [3,0,0,0,0,0] 3") == 0);
                nseedbackoffhist++;
            } else if (nseedfailureshist < 1) {
                /* Cluster seed-rejoin-failures histogram
                 * (1.45.0): SEEDREJOINFAILURESHIST after
                 * the SEEDREJOINBACKOFFHIST line -- canned
                 * metrics mode 0 has no per-seed entries,
                 * so all three non-self members sit at
                 * <=0 (no streak). */
                CHECK(strcmp(line,
                             "SEEDREJOINFAILURESHIST [3,0,0,0,0,0] 3") == 0);
                nseedfailureshist++;
            } else if (nseedagehist < 1) {
                /* Cluster seed-last-rejoin-age histogram
                 * (1.50.0): SEEDLASTREJOINAGEHIST after
                 * the SEEDREJOINFAILURESHIST line --
                 * canned metrics mode 0 has no per-seed
                 * entries, so no member has a last
                 * attempt to age: all zeros, 0 members
                 * (excluded, never age 0). */
                CHECK(strcmp(line,
                             "SEEDLASTREJOINAGEHIST [0,0,0,0,0,0] 0") == 0);
                nseedagehist++;
            } else if (nseeddueinhist < 1) {
                /* Cluster seed-rejoin next-due-in histogram
                 * (1.56.0): SEEDREJOINNEXTDUEINHIST after
                 * the SEEDLASTREJOINAGEHIST line -- canned
                 * metrics mode 0 has no per-seed entries,
                 * so no member awaits a retry: all zeros,
                 * 0 members (excluded, never due-now 0). */
                CHECK(strcmp(line,
                             "SEEDREJOINNEXTDUEINHIST [0,0,0,0,0,0] 0") == 0);
                nseeddueinhist++;
            } else {
                CHECK(0);
            }
            line = strtok_r(NULL, "\n", &save);
        }
        CHECK(ncphihist == 1);
        CHECK(nseen == 2);
        CHECK(nseenhist == 1);
        CHECK(ngossip == 2);
        CHECK(ngossiphist == 1);
        CHECK(nrtt == 2);
        CHECK(nrttmean == 1);
        CHECK(nrtthist == 2);
        CHECK(nprobes == 2);
        CHECK(nprobehist == 2);
        CHECK(nprhist == 1);
        CHECK(nratehist == 3);
        CHECK(nflap == 2);
        CHECK(nflaphist == 1);
        CHECK(nflaps10mhist == 1);
        CHECK(ntraffic == 1);
        CHECK(ntraffichist == 2);
        CHECK(ndetect == 1);
        CHECK(nsuspectdead == 2);
        CHECK(nrefute == 1);
        CHECK(nindirect == 2);
        CHECK(nindirecthist == 4);
        CHECK(nrelay == 2);
        CHECK(nrelayhist == 3);
        CHECK(nseedhist == 1);
        CHECK(nseedbackoffhist == 1);
        CHECK(nseedfailureshist == 1);
        CHECK(nseedagehist == 1);
        CHECK(nseeddueinhist == 1);
        CHECK(line != NULL &&
              strcmp(line, "END seed_rejoin_pending=0") == 0);
    }

    /* Phi suspicion threshold in METRICS (0.45.0): the fake hook
     * reports 5.50, so the exact line above proves the value
     * comes from the hook, not the default — and with no hook
     * the line reports the default 8.00 instead of crashing on
     * a NULL hook. */
    {
        double (*saved)(void *) = g_hooks.phi_threshold;
        g_hooks.phi_threshold = NULL;
        CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply, "phi_threshold=8.00\n") != NULL);
        g_hooks.phi_threshold = saved;
    }

    /* JSON (0.28.0): the same state as a "peer_file" object, and
     * each member carries its "source" — the peer-file peer is
     * distinguishable from the discovered one. */
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply,
                 "\"peer_file\":{\"path\":\"/tmp/peers\","
                 "\"last_reload\":1700000000,\"last_mtime\":1699999000,"
                 "\"peers\":3,\"added\":1,\"dropped\":0,\"kept\":1,"
                 "\"bad\":0}") != NULL);
    CHECK(strstr(reply, "\"source\":\"self\"") != NULL);
    CHECK(strstr(reply, "\"source\":\"seed\"") != NULL);
    CHECK(strstr(reply, "\"source\":\"peer-file\"") != NULL);
    CHECK(strstr(reply, "\"source\":\"discovered\"") != NULL);
    /* Seed-rejoin count (0.53.0): the metrics object carries
     * "seed_rejoins" right after "joins" — 0 here, since the
     * canned metrics are all zeros — and the per-seed breakdown
     * (0.54.0) rides right after it as "seed_rejoins_by_seed",
     * {} when no seed has been re-joined yet. */
    CHECK(strstr(reply, "\"joins\":0,\"seed_rejoins\":0") != NULL);
    CHECK(strstr(reply, "\"seed_rejoins_by_seed\":{}") != NULL);
    /* Per-seed last rejoin (0.55.0): the same shape as the
     * breakdown, but unix-ms timestamps — {} here, since the
     * canned metrics are all zeros. */
    CHECK(strstr(reply, "\"seed_last_rejoin_ms\":{}") != NULL);
    /* Per-seed rejoin backoff (0.56.0): the same shape again,
     * but the delay in ms before the next re-JOIN to each seed
     * — {} here, since the canned metrics are all zeros. */
    CHECK(strstr(reply, "\"seed_rejoin_backoff_ms\":{}") != NULL);
    /* Per-seed rejoin failures (1.46.0): same shape, the exact
     * streak -- {} here, canned metrics all zeros. */
    CHECK(strstr(reply, "\"seed_rejoin_failures\":{}") != NULL);
    /* Per-seed last-rejoin ages (1.51.0): same shape, each
     * seed's most recent re-JOIN aged against now -- {}
     * here, canned metrics all zeros. */
    CHECK(strstr(reply, "\"seed_last_rejoin_age_ms\":{}") != NULL);
    /* Per-seed next-rejoin due times (1.53.0): same shape,
     * when the next re-JOIN is due -- {} here, canned
     * metrics all zeros. */
    CHECK(strstr(reply, "\"seed_rejoin_next_due_ms\":{}") != NULL);
    /* Per-seed next-rejoin countdowns (1.57.0): same
     * shape, time remaining until each pending seed's
     * next re-JOIN -- {} here, canned metrics all zero. */
    CHECK(strstr(reply, "\"seed_rejoin_next_due_in_ms\":{}") != NULL);
    /* Pending seed retries (1.59.0): the count behind the
     * countdown map -- 0 here, canned metrics all zero,
     * right after the countdown object. */
    CHECK(strstr(reply,
                 "\"seed_rejoin_next_due_in_ms\":{},"
                 "\"seed_rejoin_pending\":0,") != NULL);
    /* Pending seed retries at the JSON top level (1.61.0):
     * the header mirrors STATUS, so the same canned 0
     * rides right after "total", before "members" -- a
     * header-only consumer need not dig into metrics. */
    CHECK(strstr(reply,
                 "\"total\":4,\"seed_rejoin_pending\":0,"
                 "\"phi_envelope_headroom_margin_cluster\":null,"
                 "\"members\":[") != NULL);
    /* Pending seed retries on STATUS (1.60.0): trailing the
     * member counts, 0 here with canned metrics all zero --
     * a real nothing-pending reading, not dropped. */
    {
        char sreply[512];
        CHECK(send_cmd(18991, "STATUS\n", sreply, sizeof sreply) > 0);
        CHECK(strstr(sreply, " total=") != NULL);
        CHECK(strstr(sreply, " seed_rejoin_pending=0\nEND seed_rejoin_pending=0\n") != NULL);
    }
    /* Per-member seed fields in JSON (1.55.0, countdown
     * 1.58.0): with canned metrics all zero, every member
     * object carries all seven as null after
     * "phi_threshold_effective" -- never a fabricated
     * zero. */
    CHECK(strstr(reply,
                 "\"seed_rejoins\":null,"
                 "\"seed_rejoin_failures\":null,"
                 "\"seed_rejoin_backoff_ms\":null,"
                 "\"seed_last_rejoin_ms\":null,"
                 "\"seed_last_rejoin_age_ms\":null,"
                 "\"seed_rejoin_next_due_ms\":null,"
                 "\"seed_rejoin_next_due_in_ms\":null}")
          != NULL);
    /* Forwarded indirect probes (1.5.0): the metrics object
     * carries "indirect_forwarded" right after
     * "indirect_dropped" — both 0 here, since the canned
     * metrics are all zeros in this mode. */
    CHECK(strstr(reply,
                 "\"indirect_dropped\":0,\"indirect_forwarded\":0") != NULL);
    /* Requested indirect probes (1.6.0): the metrics object
     * carries "indirect_requested" right after
     * "indirect_forwarded" — both 0 here, since the canned
     * metrics are all zeros in this mode. */
    CHECK(strstr(reply,
                 "\"indirect_forwarded\":0,\"indirect_requested\":0") != NULL);
    /* Answered indirect probes (1.7.0): the metrics object
     * carries "indirect_answered" right after
     * "indirect_requested" — both 0 here, since the canned
     * metrics are all zeros in this mode. */
    CHECK(strstr(reply,
                 "\"indirect_requested\":0,\"indirect_answered\":0") != NULL);
    /* Unanswered indirect probes (1.8.0): the metrics object
     * carries "indirect_unanswered" right after
     * "indirect_answered" — both 0 here, since the canned
     * metrics are all zeros in this mode. */
    CHECK(strstr(reply,
                 "\"indirect_answered\":0,\"indirect_unanswered\":0") != NULL);
    /* Relay-less indirect probes (1.9.0): the metrics object
     * carries "indirect_relayless" right after
     * "indirect_unanswered" — both 0 here, since the canned
     * metrics are all zeros in this mode. */
    CHECK(strstr(reply,
                 "\"indirect_unanswered\":0,\"indirect_relayless\":0") != NULL);
    /* The event ring capacity (0.36.0) rides in the "watch"
     * object: no hook is set in this harness, so it reports the
     * default 128. */
    CHECK(strstr(reply, "\"event_log_cap\":128") != NULL);
    /* The gossip digest size (0.41.0) rides top-level: no hook is
     * set in this harness, so it reports the default 16. */
    CHECK(strstr(reply, "\"gossip_digest_size\":16") != NULL);
    /* Phi suspicion threshold (0.46.0): the same threshold rides
     * top-level in JSON as a number — the fake hook reports 5.50,
     * so the value proves it comes from the hook, not the
     * default — and with no hook it falls back to 8.00 instead
     * of crashing on a NULL hook. */
    CHECK(strstr(reply, "\"phi_threshold\":5.50") != NULL);
    {
        double (*saved)(void *) = g_hooks.phi_threshold;
        g_hooks.phi_threshold = NULL;
        CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply, "\"phi_threshold\":8.00") != NULL);
        g_hooks.phi_threshold = saved;
    }
    /* Probe-RTT histogram (0.48.0): the same mean/max/samples/
     * hist shape as detect_latency_ms, over answered direct
     * probes — here the canned metrics are all zero, so the mean
     * is null and the histogram is empty. */
    CHECK(strstr(reply,
                 "\"probe_rtt_ms\":{\"mean\":null,\"max\":0,"
                 "\"samples\":0,\"hist\":[0,0,0,0,0]}") != NULL);
    /* SUSPECT -> DEAD histogram (1.25.0): same shape, empty here. */
    CHECK(strstr(reply,
                 "\"suspect_to_dead_ms\":{\"mean\":null,\"max\":0,"
                 "\"samples\":0,\"hist\":[0,0,0,0,0]}") != NULL);
    /* Refute-latency histogram (1.26.0): same shape, empty here. */
    CHECK(strstr(reply,
                 "\"refute_latency_ms\":{\"mean\":null,\"max\":0,"
                 "\"samples\":0,\"hist\":[0,0,0,0,0]}") != NULL);
    /* Time since last contact (0.59.0): each member carries
     * "last_seen_ms" — a number for a peer heard from, null for
     * self and for a peer never heard from. The values are
     * timing-dependent, so check the field exists and the
     * never-heard-from peer's entry carries null. */
    CHECK(strstr(reply, "\"last_seen_ms\":") != NULL);
    {
        const char *never = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        const char *seen_null =
            never ? strstr(never, "\"last_seen_ms\":null") : NULL;
        const char *next_id =
            never ? strstr(never + 1, "\"id\":") : NULL;
        CHECK(never != NULL && seen_null != NULL &&
              (next_id == NULL || seen_null < next_id));
    }
    /* Worst probe RTT (0.64.0): each member carries "rtt_max_ms"
     * in JSON — a number for a peer that answered a probe, null
     * for self and for a peer never heard from. Check the canned
     * 17901 carries 7 (its worst sample) and the never-heard-from
     * 17902 carries null, each inside its own member object. */
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *max7 =
            peer ? strstr(peer, "\"rtt_max_ms\":7") : NULL;
        const char *next_id =
            peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && max7 != NULL &&
              (next_id == NULL || max7 < next_id));
        const char *never = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        const char *max_null =
            never ? strstr(never, "\"rtt_max_ms\":null") : NULL;
        next_id = never ? strstr(never + 1, "\"id\":") : NULL;
        CHECK(never != NULL && max_null != NULL &&
              (next_id == NULL || max_null < next_id));
    }
    /* Per-member probe-RTT histogram in JSON (0.84.0): each member
     * carries "rtt_hist" — the raw bucket counts behind the
     * PROMETHEUS histogram, [a,b,c,d,e] over the same five
     * buckets as the global probe_rtt_ms hist — a list for a peer
     * that answered a probe, null for self and for a peer never
     * heard from. Check the canned 17901 carries [2,1,1,0,0]
     * (its four samples 3, 7, 0, 0), the sub-millisecond 17903
     * carries [1,0,0,0,0], and the never-heard-from 17902 carries
     * null, each inside its own member object. */
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *hist =
            peer ? strstr(peer, "\"rtt_hist\":[2,1,1,0,0]") : NULL;
        const char *next_id =
            peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && hist != NULL &&
              (next_id == NULL || hist < next_id));
        const char *sub = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        const char *hist0 =
            sub ? strstr(sub, "\"rtt_hist\":[1,0,0,0,0]") : NULL;
        next_id = sub ? strstr(sub + 1, "\"id\":") : NULL;
        CHECK(sub != NULL && hist0 != NULL &&
              (next_id == NULL || hist0 < next_id));
        const char *never = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        const char *hist_null =
            never ? strstr(never, "\"rtt_hist\":null") : NULL;
        next_id = never ? strstr(never + 1, "\"id\":") : NULL;
        CHECK(never != NULL && hist_null != NULL &&
              (next_id == NULL || hist_null < next_id));
    }
    /* Per-member probe counts (0.66.0): each member carries
     * "probes_sent" / "probes_answered" — always numbers, never
     * null: 5 / 4 for the canned 17901 (one probe went
     * unanswered), 2 / 1 for 17903, and 0 / 0 for self (it never
     * probes itself) and for the never-heard-from 17902 (never
     * probed), each checked inside its own member object. */
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *counts =
            peer ? strstr(peer, "\"probes_sent\":5,\"probes_answered\":4")
                 : NULL;
        const char *next_id =
            peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        counts = peer
                     ? strstr(peer, "\"probes_sent\":2,\"probes_answered\":1")
                     : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
        /* Self (17999) is the first member, but its id also rides
         * top-level as the node's own "id" — so anchor the search
         * at the members array, not at the first "id" in the
         * reply, and bound it by the next member's id (17901). */
        peer = strstr(reply, "\"members\":[{\"id\":\"127.0.0.1:17999\"");
        counts = peer
                     ? strstr(peer, "\"probes_sent\":0,\"probes_answered\":0")
                     : NULL;
        next_id = peer ? strstr(peer, "\"id\":\"127.0.0.1:17901\"") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        counts = peer
                     ? strstr(peer, "\"probes_sent\":0,\"probes_answered\":0")
                     : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
    }
    /* Per-member indirect counters in JSON (1.10.0): each member
     * carries the four counts right after probes_answered —
     * always numbers, never null: 6 / 2 / 1 / 0 for the canned
     * 17901, 0 / 0 / 0 / 3 for the relay-less-only 17903, and
     * 0 / 0 / 0 / 0 for self and the never-escalated 17902, each
     * checked inside its own member object. */
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *counts = peer ? strstr(peer,
            "\"indirect_requested\":6,\"indirect_answered\":2,"
            "\"indirect_unanswered\":1,\"indirect_relayless\":0") : NULL;
        const char *next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        counts = peer ? strstr(peer,
            "\"indirect_requested\":0,\"indirect_answered\":0,"
            "\"indirect_unanswered\":0,\"indirect_relayless\":3") : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
        peer = strstr(reply, "\"members\":[{\"id\":\"127.0.0.1:17999\"");
        counts = peer ? strstr(peer,
            "\"indirect_requested\":0,\"indirect_answered\":0,"
            "\"indirect_unanswered\":0,\"indirect_relayless\":0") : NULL;
        next_id = peer ? strstr(peer, "\"id\":\"127.0.0.1:17901\"") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
    }
    /* Per-member relay counters in JSON (1.12.0): each member
     * carries the three relay counts right after
     * indirect_relayless — always numbers, never null: 4 / 1 / 2
     * for the canned 17901, 0 / 0 / 5 for the dropped-only
     * 17903, and 0 / 0 / 0 for self, each checked inside its own
     * member object. */
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *counts = peer ? strstr(peer,
            "\"indirect_relayless\":0,\"relay_forwarded\":4,"
            "\"relay_expired\":1,\"relay_dropped\":2") : NULL;
        const char *next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        counts = peer ? strstr(peer,
            "\"indirect_relayless\":3,\"relay_forwarded\":0,"
            "\"relay_expired\":0,\"relay_dropped\":5") : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
        peer = strstr(reply, "\"members\":[{\"id\":\"127.0.0.1:17999\"");
        counts = peer ? strstr(peer,
            "\"relay_forwarded\":0,\"relay_expired\":0,"
            "\"relay_dropped\":0") : NULL;
        next_id = peer ? strstr(peer, "\"id\":\"127.0.0.1:17901\"") : NULL;
        CHECK(peer != NULL && counts != NULL &&
              (next_id == NULL || counts < next_id));
    }
    /* Flap counter in JSON (0.75.0): each member carries
     * "flap_count" (lifetime completed ALIVE -> SUSPECT ->
     * ALIVE / DEAD cycles) and "flaps_10m" (flaps in the last 10
     * minutes) — always numbers, never null: 2 / 2 for the
     * canned 17901, 1 / 1 for the DEAD 17902, and 0 / 0 for self
     * (it never suspects itself) and for the never-flapped
     * 17903, each checked inside its own member object. */
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *flaps =
            peer ? strstr(peer, "\"flap_count\":2,\"flaps_10m\":2") : NULL;
        const char *next_id =
            peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flaps != NULL &&
              (next_id == NULL || flaps < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        flaps = peer ? strstr(peer, "\"flap_count\":1,\"flaps_10m\":1")
                     : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flaps != NULL &&
              (next_id == NULL || flaps < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        flaps = peer ? strstr(peer, "\"flap_count\":0,\"flaps_10m\":0")
                     : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flaps != NULL &&
              (next_id == NULL || flaps < next_id));
        /* Self is the first member, so anchor at the members
         * array like the probe-counts check above does. */
        peer = strstr(reply, "\"members\":[{\"id\":\"127.0.0.1:17999\"");
        flaps = peer ? strstr(peer, "\"flap_count\":0,\"flaps_10m\":0")
                     : NULL;
        next_id = peer ? strstr(peer, "\"id\":\"127.0.0.1:17901\"") : NULL;
        CHECK(peer != NULL && flaps != NULL &&
              (next_id == NULL || flaps < next_id));
    }
    /* Per-member detection latency in JSON (0.81.0): each member
     * carries "detect_ms" / "detect_mean_ms" / "detect_max_ms" /
     * "detect_samples" and "suspect_dead_ms" /
     * "suspect_dead_mean_ms" / "suspect_dead_max_ms" /
     * "suspect_dead_samples" — the last, mean and worst locally
     * measured last-contact -> SUSPECT latency and SUSPECT ->
     * DEAD duration, and how many samples each mean is over:
     * 203 / 225 / 300 / 2 and 301 / 301 / 302 / 2 for the canned
     * 17901; the DEAD 17902 carries nulls and 0 samples for the
     * detect half — it was never heard from, so it has no
     * heartbeat gap to measure — but 1000 / 1000 / 1000 / 1 for
     * the suspect-dead half, kept until GC; the never-suspected
     * 17903 and self carry nulls and 0 samples on both halves,
     * each checked inside its own member object. */
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *detect =
            peer ? strstr(peer,
                          "\"detect_ms\":203,\"detect_mean_ms\":225,"
                          "\"detect_max_ms\":300,\"detect_samples\":2,"
                          "\"detect_hist\":[0,1,1,0,0],"
                          "\"suspect_dead_ms\":301,"
                          "\"suspect_dead_mean_ms\":301,"
                          "\"suspect_dead_max_ms\":302,"
                          "\"suspect_dead_samples\":2,"
                          "\"suspect_dead_hist\":[0,0,2,0,0],"
                          "\"refute_ms\":120,\"refute_mean_ms\":210,"
                          "\"refute_max_ms\":300,\"refute_samples\":2,"
                          "\"refute_hist\":[0,1,1,0,0]")
                 : NULL;
        const char *next_id =
            peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && detect != NULL &&
              (next_id == NULL || detect < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        detect = peer ? strstr(peer,
                               "\"detect_ms\":null,"
                               "\"detect_mean_ms\":null,"
                               "\"detect_max_ms\":null,"
                               "\"detect_samples\":0,"
                               "\"detect_hist\":null,"
                               "\"suspect_dead_ms\":1000,"
                               "\"suspect_dead_mean_ms\":1000,"
                               "\"suspect_dead_max_ms\":1000,"
                               "\"suspect_dead_samples\":1,"
                               "\"suspect_dead_hist\":[0,0,0,0,1]")
                      : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && detect != NULL &&
              (next_id == NULL || detect < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        detect = peer ? strstr(peer,
                               "\"detect_ms\":null,"
                               "\"detect_mean_ms\":null,"
                               "\"detect_max_ms\":null,"
                               "\"detect_samples\":0,"
                               "\"detect_hist\":null,"
                               "\"suspect_dead_ms\":null,"
                               "\"suspect_dead_mean_ms\":null,"
                               "\"suspect_dead_max_ms\":null,"
                               "\"suspect_dead_samples\":0,"
                               "\"suspect_dead_hist\":null")
                      : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && detect != NULL &&
              (next_id == NULL || detect < next_id));
        /* Self is the first member, so anchor at the members
         * array like the probe-counts check above does. */
        peer = strstr(reply, "\"members\":[{\"id\":\"127.0.0.1:17999\"");
        detect = peer ? strstr(peer,
                               "\"detect_ms\":null,"
                               "\"detect_mean_ms\":null,"
                               "\"detect_max_ms\":null,"
                               "\"detect_samples\":0,"
                               "\"detect_hist\":null,"
                               "\"suspect_dead_ms\":null,"
                               "\"suspect_dead_mean_ms\":null,"
                               "\"suspect_dead_max_ms\":null,"
                               "\"suspect_dead_samples\":0,"
                               "\"suspect_dead_hist\":null")
                      : NULL;
        next_id = peer ? strstr(peer, "\"id\":\"127.0.0.1:17901\"") : NULL;
        CHECK(peer != NULL && detect != NULL &&
              (next_id == NULL || detect < next_id));
    }
    /* Low-probe-rate warning (0.68.0): with the threshold hook
     * at 0.5, the canned 17903 (window 5 sent / 1 answered,
     * rate 0.20) counts as low, the canned 17901 (5 / 4, rate
     * 0.80) does not, self (no window) never does, and the DEAD
     * 17902 (window 5 / 0, rate 0.00) does not either — the flag
     * is only for a peer still ALIVE, while the rate itself is
     * still reported for a dead member, like its RTT. */
    g_hooks.low_probe_rate_frac = 0.5;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "low_probe_rate_peers=1") != NULL);
    {
        const char *low = strstr(reply, "LOWRATE 127.0.0.1:17903 0.20\n");
        CHECK(low != NULL);
        CHECK(strstr(reply, "LOWRATE 127.0.0.1:17901") == NULL);
        CHECK(strstr(reply, "LOWRATE 127.0.0.1:17902") == NULL);
        CHECK(strstr(reply, "LOWRATE 127.0.0.1:17999") == NULL);
        /* The LOWRATE line rides after the PROBES lines, like
         * every other per-member line rides after the one it
         * follows. */
        const char *probes = strstr(reply, "PROBES 127.0.0.1:17903 2 1");
        CHECK(probes != NULL && low != NULL && low > probes);
        /* Probe-rate history in METRICS (0.74.0): one "RATEHIST
         * <id> <latest> <min> <samples>" line per member with at
         * least one sample, after the LOWRATE lines — the canned
         * 17901 (history [1.00, 0.80]) reads latest 0.80, min
         * 0.80, 2 samples; the canned 17903 ([0.20, 0.20]) reads
         * 0.20 / 0.20 / 2; the DEAD 17902 ([0.00]) keeps its
         * frozen history, 0.00 / 0.00 / 1; self, which never
         * probes itself, has no line. */
        const char *rhist = strstr(reply, "RATEHIST 127.0.0.1:17901 0.80 0.80 2 [0,0,1,0,1,0]\n");
        CHECK(rhist != NULL);
        CHECK(strstr(reply, "RATEHIST 127.0.0.1:17903 0.20 0.20 2 [2,0,0,0,0,0]\n") != NULL);
        CHECK(strstr(reply, "RATEHIST 127.0.0.1:17902 0.00 0.00 1 [1,0,0,0,0,0]\n") != NULL);
        CHECK(strstr(reply, "RATEHIST 127.0.0.1:17999") == NULL);
        CHECK(rhist != NULL && low != NULL && rhist > low);
        /* Flap counter in METRICS (0.75.0): one "FLAP <id>
         * <count> <recent>" line per member with at least one
         * flap, after the RATEHIST lines — the canned 17901 (2
         * flaps, both recent) and the DEAD 17902 (1 flap); the
         * never-flapped 17903 and self have no line. */
        const char *flap = strstr(reply, "FLAP 127.0.0.1:17901 2 2\n");
        CHECK(flap != NULL);
        CHECK(strstr(reply, "FLAP 127.0.0.1:17902 1 1\n") != NULL);
        CHECK(strstr(reply, "FLAP 127.0.0.1:17903") == NULL);
        CHECK(strstr(reply, "FLAP 127.0.0.1:17999") == NULL);
        CHECK(flap != NULL && rhist != NULL && flap > rhist);
        /* Per-member detection latency in METRICS (0.81.0): one
         * "DETECT <id> <last> <mean> <max> <samples>" line per
         * member with at least one locally measured suspicion,
         * after the FLAP lines — the canned 17901 (203 / 225 /
         * 300 / 2) — and one "SUSPECTDEAD <id> <last> <mean>
         * <max> <samples>" line per member with at least one
         * locally swept death, after the DETECT lines — the
         * canned 17901 (301 / 301 / 302 / 2) and the DEAD 17902
         * (1000 / 1000 / 1000 / 1). The never-suspected 17903
         * and self have no line of either kind, and the
         * never-heard-from 17902 has no DETECT line. */
        const char *detect = strstr(reply, "DETECT 127.0.0.1:17901 203 225 300 2 [0,1,1,0,0]\n");
        CHECK(detect != NULL);
        CHECK(strstr(reply, "DETECT 127.0.0.1:17902") == NULL);
        CHECK(strstr(reply, "DETECT 127.0.0.1:17903") == NULL);
        CHECK(strstr(reply, "DETECT 127.0.0.1:17999") == NULL);
        CHECK(detect != NULL && flap != NULL && detect > flap);
        const char *sdead = strstr(reply, "SUSPECTDEAD 127.0.0.1:17901 301 301 302 2 [0,0,2,0,0]\n");
        CHECK(sdead != NULL);
        CHECK(strstr(reply, "SUSPECTDEAD 127.0.0.1:17902 1000 1000 1000 1 [0,0,0,0,1]\n") != NULL);
        CHECK(strstr(reply, "SUSPECTDEAD 127.0.0.1:17903") == NULL);
        CHECK(strstr(reply, "SUSPECTDEAD 127.0.0.1:17999") == NULL);
        CHECK(sdead != NULL && detect != NULL && sdead > detect);
    }
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"low_probe_rate_peers\":1") != NULL);
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        const char *flag =
            peer ? strstr(peer, "\"low_probe_rate\":true") : NULL;
        const char *rate =
            peer ? strstr(peer, "\"probe_rate\":0.20") : NULL;
        const char *next_id =
            peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
        CHECK(peer != NULL && rate != NULL &&
              (next_id == NULL || rate < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        flag = peer ? strstr(peer, "\"low_probe_rate\":false") : NULL;
        rate = peer ? strstr(peer, "\"probe_rate\":0.80") : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
        CHECK(peer != NULL && rate != NULL &&
              (next_id == NULL || rate < next_id));
        /* Self is the first member, so anchor at the members
         * array like the probe-counts check above does. */
        peer = strstr(reply, "\"members\":[{\"id\":\"127.0.0.1:17999\"");
        flag = peer ? strstr(peer, "\"low_probe_rate\":false") : NULL;
        rate = peer ? strstr(peer, "\"probe_rate\":null") : NULL;
        next_id = peer ? strstr(peer, "\"id\":\"127.0.0.1:17901\"") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
        CHECK(peer != NULL && rate != NULL &&
              (next_id == NULL || rate < next_id));
        /* The DEAD peer keeps its rate but never the flag. */
        peer = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        flag = peer ? strstr(peer, "\"low_probe_rate\":false") : NULL;
        rate = peer ? strstr(peer, "\"probe_rate\":0.00") : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
        CHECK(peer != NULL && rate != NULL &&
              (next_id == NULL || rate < next_id));
    }
    CHECK(send_cmd(18991, "PROMETHEUS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "pulse_low_probe_rate_peers 1\n") != NULL);
    CHECK(strstr(reply,
                 "# TYPE pulse_member_probe_rate gauge\n") != NULL);
    CHECK(strstr(reply,
                 "pulse_member_probe_rate{member=\"127.0.0.1:17903\"} "
                 "0.20\n") != NULL);
    CHECK(strstr(reply,
                 "pulse_member_probe_rate{member=\"127.0.0.1:17901\"} "
                 "0.80\n") != NULL);
    CHECK(strstr(reply,
                 "pulse_member_probe_rate{member=\"127.0.0.1:17902\"} "
                 "0.00\n") != NULL);
    CHECK(strstr(reply,
                 "pulse_member_probe_rate{member=\"127.0.0.1:17999\"}") ==
          NULL);
    /* With the warning disabled again the count is 0 and no
     * LOWRATE line rides anywhere. */
    g_hooks.low_probe_rate_frac = 0;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "low_probe_rate_peers=0") != NULL);
    CHECK(strstr(reply, "LOWRATE ") == NULL);
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"low_probe_rate_peers\":0") != NULL);
    CHECK(strstr(reply, "\"low_probe_rate\":true") == NULL);
    /* Flap-rate warning (0.76.0): with the threshold at 2, the
     * canned 17901 (2 flaps in the last 10 minutes) counts as
     * flap-rate, the DEAD 17902 (1 flap) does not — the flag is
     * only for a peer still ALIVE — and self (never flaps) and
     * the never-flapped 17903 never do. */
    g_hooks.flap_rate_threshold = 2;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "flap_rate_peers=1") != NULL);
    {
        const char *fr = strstr(reply, "FLAPRATE 127.0.0.1:17901 2\n");
        CHECK(fr != NULL);
        CHECK(strstr(reply, "FLAPRATE 127.0.0.1:17902") == NULL);
        CHECK(strstr(reply, "FLAPRATE 127.0.0.1:17903") == NULL);
        CHECK(strstr(reply, "FLAPRATE 127.0.0.1:17999") == NULL);
        /* The FLAPRATE line rides after the FLAP lines, like
         * every other per-member line rides after the one it
         * follows. */
        const char *flap = strstr(reply, "FLAP 127.0.0.1:17902 1 1");
        CHECK(flap != NULL && fr != NULL && fr > flap);
    }
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"flap_rate_peers\":1") != NULL);
    {
        const char *peer = strstr(reply, "\"id\":\"127.0.0.1:17901\"");
        const char *flag =
            peer ? strstr(peer, "\"flap_rate\":true") : NULL;
        const char *next_id =
            peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
        peer = strstr(reply, "\"id\":\"127.0.0.1:17903\"");
        flag = peer ? strstr(peer, "\"flap_rate\":false") : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
        /* The DEAD peer keeps its count but never the flag. */
        peer = strstr(reply, "\"id\":\"127.0.0.1:17902\"");
        flag = peer ? strstr(peer, "\"flap_rate\":false") : NULL;
        next_id = peer ? strstr(peer + 1, "\"id\":") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
        /* Self is the first member, so anchor at the members
         * array like the probe-counts check above does. */
        peer = strstr(reply, "\"members\":[{\"id\":\"127.0.0.1:17999\"");
        flag = peer ? strstr(peer, "\"flap_rate\":false") : NULL;
        next_id = peer ? strstr(peer, "\"id\":\"127.0.0.1:17901\"") : NULL;
        CHECK(peer != NULL && flag != NULL &&
              (next_id == NULL || flag < next_id));
    }
    CHECK(send_cmd(18991, "PROMETHEUS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "pulse_flap_rate_peers 1\n") != NULL);
    /* With the warning disabled again the count is 0 and no
     * FLAPRATE line rides anywhere. */
    g_hooks.flap_rate_threshold = 0;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "flap_rate_peers=0") != NULL);
    CHECK(strstr(reply, "FLAPRATE ") == NULL);
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"flap_rate_peers\":0") != NULL);
    CHECK(strstr(reply, "\"flap_rate\":true") == NULL);
    /* The peer_file object sits at the top level, after metrics. */
    {
        const char *metrics = strstr(reply, "\"metrics\":{");
        const char *pf = strstr(reply, "\"peer_file\":{");
        CHECK(metrics != NULL && pf != NULL && pf > metrics);
    }

    /* No peer file: METRICS reports "-" for every peer-file field,
     * and JSON reports "peer_file":null. */
    g_peerfile_mode = 1;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply,
                 "peer_file=- last_reload=- last_mtime=- pf_peers=- "
                 "pf_added=- pf_dropped=- pf_kept=- pf_bad=-") != NULL);
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"peer_file\":null") != NULL);
    CHECK(strstr(reply, "\"peer_file\":{") == NULL);

    /* A node with no peer-file-state hook at all reports no peer
     * file instead of crashing on a NULL hook. */
    g_hooks.peer_file_state = NULL;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "peer_file=- last_reload=-") != NULL);
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"peer_file\":null") != NULL);
    g_hooks.peer_file_state = peer_file_state_hook;
    g_peerfile_mode = 0;

    /* PROMETHEUS (0.35.0): the same values METRICS and JSON report,
     * as Prometheus text format — HELP/TYPE lines, counters for the
     * lifetime totals, gauges for the current counts and latency
     * mean/max/samples, a real histogram for the detection latency
     * (cumulative buckets, _sum, _count), one pulse_member_info
     * gauge per member labelled by member/state/source, and the
     * peer-file gauges — then END. The reply is longer than the
     * 4 KB buffer the other tests use, so it gets its own. */
    g_metrics_mode = 1;
    /* Per-seed last rejoin in JSON (0.55.0): the canned
     * timestamps ride as an object keyed by seed, right after
     * the breakdown — each seed carries its own time. */
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply,
                 "\"seed_last_rejoin_ms\":{\"127.0.0.1:17101\":"
                 "1700000100000,\"127.0.0.1:17103\":1700000200000}") != NULL);
    /* Per-seed rejoin backoff in JSON (0.56.0): the canned
     * delays ride as an object keyed by seed, right after the
     * last-rejoin timestamps — 17101 is mid-backoff at 10 s,
     * 17103 reset to 0 when it came back. */
    CHECK(strstr(reply,
                 "\"seed_rejoin_backoff_ms\":{\"127.0.0.1:17101\":"
                 "10000,\"127.0.0.1:17103\":0}") != NULL);
    /* Per-seed rejoin failures in JSON (1.46.0): canned streaks
     * keyed by seed, right after the backoff object -- 17101
     * missed once, 17103 reset to 0 when it came back. */
    CHECK(strstr(reply,
                 "\"seed_rejoin_failures\":{\"127.0.0.1:17101\":1,"
                 "\"127.0.0.1:17103\":0}") != NULL);
    /* Per-seed last-rejoin ages in JSON (1.51.0): canned
     * timestamps aged against wall-clock now, right after
     * the failures object -- the values move with the
     * clock, but both ages share one now, so 17101's age
     * exceeds 17103's by exactly the 100000 ms between
     * their canned timestamps. */
    {
        long long age1 = -1, age3 = -1;
        const char *ages = strstr(reply, "\"seed_last_rejoin_age_ms\":{");
        CHECK(ages != NULL);
        if (ages) {
            CHECK(sscanf(ages,
                         "\"seed_last_rejoin_age_ms\":"
                         "{\"127.0.0.1:17101\":%lld,"
                         "\"127.0.0.1:17103\":%lld}",
                         &age1, &age3) == 2);
        }
        CHECK(age1 > 0 && age3 > 0 && age1 - age3 == 100000LL);
    }
    /* Per-seed next-rejoin due times in JSON (1.53.0):
     * canned last attempt plus scheduled wait, right after
     * the ages object -- 17101 due 10000 after
     * 1700000100000, 17103 reset to 0 when it came back. */
    CHECK(strstr(reply,
                 "\"seed_rejoin_next_due_ms\":{\"127.0.0.1:17101\":"
                 "1700000110000,\"127.0.0.1:17103\":0}") != NULL);
    /* Per-seed next-rejoin countdowns in JSON (1.57.0):
     * right after the due-times object -- pending 17101's
     * canned deadline is long past, so it clamps to 0
     * (due now), and healed 17103 drops out entirely
     * instead of reading a due-now 0. Pending count
     * (1.59.0) right after: one seed still backing off. */
    CHECK(strstr(reply,
                 "\"seed_rejoin_next_due_in_ms\":"
                 "{\"127.0.0.1:17101\":0},"
                 "\"seed_rejoin_pending\":1,"
                 "\"adaptive_fast_cycles\"") != NULL);
    /* Top level (1.61.0): the same canned 1 after "total",
     * before "members", agreeing with metrics and STATUS.
     * Cluster margin at the top level (1.98.0): not
     * adapting here, so null between the count and
     * "members" -- never a fabricated zero object; the
     * metrics-object copy stays all zeros. */
    CHECK(strstr(reply,
                 "\"seed_rejoin_pending\":1,"
                 "\"phi_envelope_headroom_margin_cluster\":null,"
                 "\"members\":[")
          != NULL);
    {
        /* 64 KB, not 32 KB: the reply grows a family at a time
         * (0.55.0's pulse_seed_last_rejoin_ms pushed it past 8 KB
         * with the canned table), and a truncated reply drops
         * the peer-file gauges at the end. The eight per-member
         * detection-latency families (0.81.0) pushed it past
         * 16 KB the same way, and the four cluster
         * indirect-probe-counts histograms (1.41.0) past
         * 32 KB. */
        char preply[65536];
        CHECK(send_cmd(18991, "PROMETHEUS\n", preply, sizeof preply) > 0);
        /* HELP/TYPE pairs and the value lines for the counters. */
        CHECK(strstr(preply, "# HELP pulse_suspected_total ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_suspected_total counter\n") != NULL);
        CHECK(strstr(preply, "pulse_suspected_total 2\n") != NULL);
        CHECK(strstr(preply, "pulse_dead_total 1\n") != NULL);
        CHECK(strstr(preply, "pulse_refutes_total 1\n") != NULL);
        CHECK(strstr(preply, "pulse_joins_total 3\n") != NULL);
        /* Seed-rejoin count (0.53.0, per-seed 0.54.0): the canned
         * 2 rejoins ride as one labelled sample per seed, right
         * after joins — one each for the two seeds, summing to
         * the total. */
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_total{seed=\"127.0.0.1:17101\"} 1\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_total{seed=\"127.0.0.1:17103\"} 1\n") != NULL);
        /* Per-seed last rejoin (0.55.0): the canned timestamps
         * ride as one labelled gauge sample per seed, right after
         * the counter — each seed carries its own time. */
        CHECK(strstr(preply,
                     "pulse_seed_last_rejoin_ms{seed=\"127.0.0.1:17101\"} "
                     "1700000100000\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_last_rejoin_ms{seed=\"127.0.0.1:17103\"} "
                     "1700000200000\n") != NULL);
        /* Per-seed rejoin backoff (0.56.0): the canned delays
         * ride as one labelled gauge sample per seed, right after
         * the last-rejoin gauge — 17101 is mid-backoff at 10 s,
         * 17103 reset to 0 when it came back. */
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_backoff_ms{seed=\"127.0.0.1:17101\"} "
                     "10000\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_backoff_ms{seed=\"127.0.0.1:17103\"} "
                     "0\n") != NULL);
        /* Per-seed rejoin failures (1.46.0): canned streaks as a
         * labelled gauge, right after the backoff gauge -- 17101
         * at 1, 17103 reset to 0. HELP/TYPE pair too. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoin_failures ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoin_failures gauge\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_failures{seed=\"127.0.0.1:17101\"} "
                     "1\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_failures{seed=\"127.0.0.1:17103\"} "
                     "0\n") != NULL);
        /* Per-seed last-rejoin ages (1.51.0): canned
         * timestamps aged against wall-clock now as a
         * labelled gauge, right after the failures gauge --
         * one shared now, so the ages differ by exactly the
         * 100000 ms between the canned timestamps.
         * HELP/TYPE pair too. */
        CHECK(strstr(preply, "# HELP pulse_seed_last_rejoin_age_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_last_rejoin_age_ms gauge\n") != NULL);
        {
            long long age1 = -1, age3 = -1;
            const char *a1 = strstr(preply,
                "pulse_seed_last_rejoin_age_ms{seed=\"127.0.0.1:17101\"} ");
            const char *a3 = strstr(preply,
                "pulse_seed_last_rejoin_age_ms{seed=\"127.0.0.1:17103\"} ");
            CHECK(a1 != NULL && a3 != NULL && a3 > a1);
            if (a1) CHECK(sscanf(a1, "%*[^}]%*c %lld", &age1) == 1);
            if (a3) CHECK(sscanf(a3, "%*[^}]%*c %lld", &age3) == 1);
            CHECK(age1 > 0 && age3 > 0 && age1 - age3 == 100000LL);
        }
        /* Per-seed next-rejoin due times (1.53.0): canned
         * deadlines as a labelled gauge, right after the
         * age gauge -- 17101 due 1700000110000, 17103
         * reset to 0. HELP/TYPE pair too. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoin_next_due_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoin_next_due_ms gauge\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_next_due_ms{seed=\"127.0.0.1:17101\"} "
                     "1700000110000\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_next_due_ms{seed=\"127.0.0.1:17103\"} "
                     "0\n") != NULL);
        /* Per-seed next-rejoin countdowns (1.57.0): a
         * labelled gauge right after the due-time gauge --
         * pending 17101 clamps to 0 past its canned
         * deadline, healed 17103 has no line at all.
         * HELP/TYPE pair too. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoin_next_due_in_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoin_next_due_in_ms gauge\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_next_due_in_ms{seed=\"127.0.0.1:17101\"} "
                     "0\n") != NULL);
        CHECK(strstr(preply,
                     "pulse_seed_rejoin_next_due_in_ms{seed=\"127.0.0.1:17103\"}")
              == NULL);
        /* Pending seed retries (1.59.0): one of the two
         * canned seeds is still backing off, so the count
         * gauge reads 1 -- the alertable total behind the
         * labelled countdown samples. HELP/TYPE pair too. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoin_pending ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoin_pending gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_pending 1\n") != NULL);
        /* Pending seed retries on STATUS (1.60.0): the same
         * canned 1 trails the member counts, so the one-line
         * health check agrees with the gauge above. */
        {
            char sreply[512];
            CHECK(send_cmd(18991, "STATUS\n", sreply,
                           sizeof sreply) > 0);
            CHECK(strstr(sreply,
                         " seed_rejoin_pending=1\nEND seed_rejoin_pending=1\n") != NULL);
        }
        CHECK(strstr(preply, "pulse_adaptive_fast_cycles_total 5\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_refuted_total 1\n") != NULL);
        /* Relayed indirect probes expired (1.3.0): the canned 3
         * expiries ride as the counter gauge. */
        CHECK(strstr(preply, "pulse_indirect_expired_total 3\n") != NULL);
        /* Dropped indirect probes (1.4.0): the canned 4 drops
         * ride as the counter gauge. */
        CHECK(strstr(preply, "pulse_indirect_dropped_total 4\n") != NULL);
        /* Forwarded indirect probes (1.5.0): the canned 5
         * forwards ride as the counter gauge. */
        CHECK(strstr(preply, "pulse_indirect_forwarded_total 5\n") != NULL);
        /* Requested indirect probes (1.6.0): the canned 6
         * requests ride as the counter gauge. */
        CHECK(strstr(preply, "pulse_indirect_requested_total 6\n") != NULL);
        /* Answered indirect probes (1.7.0): the canned 7
         * answers ride as the counter gauge. */
        CHECK(strstr(preply, "pulse_indirect_answered_total 7\n") != NULL);
        /* Unanswered indirect probes (1.8.0): the canned 8
         * unanswered escalations ride as the counter gauge. */
        CHECK(strstr(preply, "pulse_indirect_unanswered_total 8\n") != NULL);
        /* Relay-less indirect probes (1.9.0): the canned 9
         * relay-less escalations ride as the counter gauge. */
        CHECK(strstr(preply, "pulse_indirect_relayless_total 9\n") != NULL);
        /* Membership gauges from the canned table: 3 alive, 1 dead. */
        CHECK(strstr(preply, "# TYPE pulse_members_alive gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_members_alive 3\n") != NULL);
        CHECK(strstr(preply, "pulse_members_suspect 0\n") != NULL);
        CHECK(strstr(preply, "pulse_members_dead 1\n") != NULL);
        CHECK(strstr(preply, "pulse_members_total 4\n") != NULL);
        CHECK(strstr(preply, "pulse_slow_peers 0\n") != NULL);
        /* Gossip-stall peers (0.89.0): none stalled in the canned
         * table, so the gauge reads 0. */
        CHECK(strstr(preply, "pulse_gossip_stall_peers 0\n") != NULL);
        /* Uptime is timing-dependent: a number, nothing more.
         * The leading newline keeps strstr off the HELP line,
         * which names the metric too. */
        {
            const char *u = strstr(preply, "\npulse_uptime_seconds ");
            CHECK(u != NULL);
            if (u) {
                u += strlen("\npulse_uptime_seconds ");
                CHECK(*u >= '0' && *u <= '9');
            }
        }
        /* Latency gauges: mean/max/samples for all three groups. */
        CHECK(strstr(preply, "pulse_detect_latency_ms_mean 225\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_max 300\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_samples 2\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_mean 301\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_max 301\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_samples 1\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_mean 120\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_max 120\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_samples 1\n") != NULL);
        /* Detection-latency histogram: cumulative buckets, _sum,
         * _count — one sample in 100-249, one in 250-499. */
        CHECK(strstr(preply, "# TYPE pulse_detect_latency_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_bucket{le=\"100\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_bucket{le=\"250\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_bucket{le=\"500\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_bucket{le=\"1000\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_bucket{le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_sum 450\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_count 2\n") != NULL);
        /* SUSPECT -> DEAD histogram (1.25.0): the one canned
         * 301 ms sample lands in 250-499, cumulative 0,0,1,1,1. */
        CHECK(strstr(preply, "# TYPE pulse_suspect_to_dead_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_bucket{le=\"100\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_bucket{le=\"250\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_bucket{le=\"500\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_bucket{le=\"1000\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_bucket{le=\"+Inf\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_sum 301\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_count 1\n") != NULL);
        /* Refute-latency histogram (1.26.0): the one canned
         * 120 ms sample lands in 100-249, cumulative 0,1,1,1,1. */
        CHECK(strstr(preply, "# TYPE pulse_refute_latency_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_bucket{le=\"100\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_bucket{le=\"250\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_bucket{le=\"500\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_bucket{le=\"1000\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_bucket{le=\"+Inf\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_sum 120\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_count 1\n") != NULL);
        /* Probe-RTT histogram (0.48.0): the same shape as the
         * detection histogram — mean/max/samples gauges plus a
         * real histogram with cumulative buckets — over the five
         * canned samples 0, 2, 7, 25, 80 ms: mean 22, max 80,
         * one per bucket, so every cumulative bucket steps by 1. */
        CHECK(strstr(preply, "# TYPE pulse_probe_rtt_ms_mean gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_mean 22\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_max 80\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_samples 5\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_probe_rtt_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_bucket{le=\"1\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_bucket{le=\"5\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_bucket{le=\"50\"} 4\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_bucket{le=\"+Inf\"} 5\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_sum 114\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_count 5\n") != NULL);
        /* Watch counts: no watcher has connected yet, all zero. */
        CHECK(strstr(preply, "pulse_watch_subscribers 0\n") != NULL);
        CHECK(strstr(preply, "pulse_watch_sessions_total 0\n") != NULL);
        CHECK(strstr(preply, "pulse_watch_delivered_total 0\n") != NULL);
        CHECK(strstr(preply, "pulse_watch_filtered_total 0\n") != NULL);
        CHECK(strstr(preply, "pulse_watch_dropped_total 0\n") != NULL);
        /* Gossip digest size (0.41.0): no hook is set in this
         * harness, so it reports the default 16. */
        CHECK(strstr(preply, "# TYPE pulse_gossip_digest_size gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_gossip_digest_size 16\n") != NULL);
        /* Phi suspicion threshold (0.43.0): the fake hook reports
         * a non-default 5.5, so the gauge proves it comes from
         * the hook — and with no hook it falls back to the
         * default 8.0. */
        CHECK(strstr(preply, "# TYPE pulse_phi_threshold gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold 5.50\n") != NULL);
        {
            double (*saved)(void *) = g_hooks.phi_threshold;
            g_hooks.phi_threshold = NULL;
            /* No fresh 8 KB buffer here: the full PROMETHEUS
             * reply is past 16 KB, so an 8 KB fetch truncates
             * before the phi gauge at the end — the 1.9.0
             * relay-less family pushed it past that cliff.
             * Reuse the outer 32 KB preply, which holds the
             * whole reply. */
            CHECK(send_cmd(18991, "PROMETHEUS\n", preply, sizeof preply) > 0);
            CHECK(strstr(preply, "pulse_phi_threshold 8.00\n") != NULL);
            g_hooks.phi_threshold = saved;
        }
        /* One pulse_member_info gauge per member, with state and
         * source labels. */
        CHECK(strstr(preply, "pulse_member_info{member=\"127.0.0.1:17999\",state=\"ALIVE\",source=\"self\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_info{member=\"127.0.0.1:17901\",state=\"ALIVE\",source=\"seed\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_info{member=\"127.0.0.1:17903\",state=\"ALIVE\",source=\"peer-file\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_info{member=\"127.0.0.1:17902\",state=\"DEAD\",source=\"discovered\"} 1\n") != NULL);
        /* Probe RTT per member (0.40.0): last and mean RTT as
         * gauges, one line per member that answered a probe —
         * the seed peer at 3 / mean 2, the peer-file peer at a
         * real sub-millisecond 0 / 0 — while self, which never
         * probes itself, and the never-heard-from dead peer have
         * no rtt gauge at all. */
        CHECK(strstr(preply, "# TYPE pulse_member_rtt_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_ms{member=\"127.0.0.1:17901\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_ms{member=\"127.0.0.1:17903\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_ms{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_rtt_ms{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_rtt_mean_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_mean_ms{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_mean_ms{member=\"127.0.0.1:17903\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_mean_ms{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_rtt_mean_ms{member=\"127.0.0.1:17902\"}") == NULL);
        /* Worst probe RTT (0.64.0): the same rule as the last and
         * mean gauges — 7 for 17901 (its worst sample), 0 for
         * 17903 (a real worst case, not a missing one), and no
         * line at all for self or the never-heard-from peer. */
        CHECK(strstr(preply, "# TYPE pulse_member_rtt_max_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_max_ms{member=\"127.0.0.1:17901\"} 7\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_max_ms{member=\"127.0.0.1:17903\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_rtt_max_ms{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_rtt_max_ms{member=\"127.0.0.1:17902\"}") == NULL);
        /* Per-member probe-RTT histogram (0.83.0): the same five
         * buckets as the global histogram, per peer — the seed
         * peer's four canned samples (3, 7, 0, 0) read cumulative
         * 2, 3, 4, 4, 4 with sum 10 over 4 samples, the
         * peer-file peer's single 0 ms sample reads 1 in every
         * bucket with sum 0 over 1 — while self, which never
         * probes itself, and the never-heard-from dead peer have
         * no histogram at all. */
        CHECK(strstr(preply, "# TYPE pulse_member_probe_rtt_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17901\",le=\"1\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17901\",le=\"5\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17901\",le=\"10\"} 4\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17901\",le=\"50\"} 4\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17901\",le=\"+Inf\"} 4\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_sum{member=\"127.0.0.1:17901\"} 10\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_count{member=\"127.0.0.1:17901\"} 4\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17903\",le=\"1\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17903\",le=\"+Inf\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_sum{member=\"127.0.0.1:17903\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_count{member=\"127.0.0.1:17903\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:17902\"}") == NULL);
        /* Per-member probe counts (0.66.0): sent and answered as
         * counters, one labelled sample per member that has been
         * probed — 5 sent / 4 answered for 17901 (one probe went
         * unanswered), 2 / 1 for 17903 (half went unanswered) —
         * while self, which never probes itself, and the
         * never-heard-from peer, which was never probed, have no
         * sample at all. */
        CHECK(strstr(preply, "# TYPE pulse_member_probes_sent_total counter\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probes_sent_total{member=\"127.0.0.1:17901\"} 5\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probes_sent_total{member=\"127.0.0.1:17903\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probes_sent_total{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_probes_sent_total{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_probes_answered_total counter\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probes_answered_total{member=\"127.0.0.1:17901\"} 4\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probes_answered_total{member=\"127.0.0.1:17903\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probes_answered_total{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_probes_answered_total{member=\"127.0.0.1:17902\"}") == NULL);
        /* Per-member indirect counters (1.10.0): four labelled
         * counters, one sample per member with any indirect
         * count — 17901 reads 6 / 2 / 1 / 0, the relay-less-only
         * 17903 reads 0 / 0 / 0 / 3, and self and the
         * never-escalated 17902 have no sample on any of them. */
        CHECK(strstr(preply, "# TYPE pulse_member_indirect_requested_total counter\n") != NULL);
        CHECK(strstr(preply, "pulse_member_indirect_requested_total{member=\"127.0.0.1:17901\"} 6\n") != NULL);
        CHECK(strstr(preply, "pulse_member_indirect_requested_total{member=\"127.0.0.1:17903\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_indirect_answered_total{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_indirect_unanswered_total{member=\"127.0.0.1:17901\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_indirect_relayless_total{member=\"127.0.0.1:17901\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_indirect_relayless_total{member=\"127.0.0.1:17903\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_member_indirect_requested_total{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_indirect_relayless_total{member=\"127.0.0.1:17902\"}") == NULL);
        /* Per-member relay counters (1.12.0): three labelled
         * counters, one sample per member with any relay count —
         * 17901 reads 4 / 1 / 2, the dropped-only 17903 reads
         * 0 / 0 / 5, and self and the never-relayed-about 17902
         * have no sample on any of them. */
        CHECK(strstr(preply, "# TYPE pulse_member_relay_forwarded_total counter\n") != NULL);
        CHECK(strstr(preply, "pulse_member_relay_forwarded_total{member=\"127.0.0.1:17901\"} 4\n") != NULL);
        CHECK(strstr(preply, "pulse_member_relay_forwarded_total{member=\"127.0.0.1:17903\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_relay_expired_total{member=\"127.0.0.1:17901\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_relay_dropped_total{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_relay_dropped_total{member=\"127.0.0.1:17903\"} 5\n") != NULL);
        CHECK(strstr(preply, "pulse_member_relay_forwarded_total{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_relay_dropped_total{member=\"127.0.0.1:17902\"}") == NULL);
        /* Probe-rate history in PROMETHEUS (0.74.0): the last 16
         * sampled rates ride as latest / min / samples gauges —
         * the canned 17901 (history [1.00, 0.80]) reads latest
         * 0.80, min 0.80, 2 samples; the canned 17903 ([0.20,
         * 0.20]) reads 0.20 / 0.20 / 2; the DEAD 17902 ([0.00])
         * keeps its frozen history, 0.00 / 0.00 / 1; self, which
         * never probes itself, has no gauge at all — and as a
         * real histogram per member, cumulative buckets at le
         * 0.5, 0.75, 0.9, 0.95 and 1.0, plus _sum and _count:
         * 17901's two samples sum to 1.80 with one under le 0.9
         * and both under le 1.0, 17903's sum to 0.40 with both
         * under le 0.5, and the +Inf bucket always equals the
         * samples gauge for the same member. */
        CHECK(strstr(preply, "# TYPE pulse_member_probe_rate_history_latest gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_latest{member=\"127.0.0.1:17901\"} 0.80\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_latest{member=\"127.0.0.1:17903\"} 0.20\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_latest{member=\"127.0.0.1:17902\"} 0.00\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_latest{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_probe_rate_history_min gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_min{member=\"127.0.0.1:17901\"} 0.80\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_min{member=\"127.0.0.1:17903\"} 0.20\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_min{member=\"127.0.0.1:17902\"} 0.00\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_probe_rate_history_samples gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_samples{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_samples{member=\"127.0.0.1:17903\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_samples{member=\"127.0.0.1:17902\"} 1\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_probe_rate_history histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17901\",le=\"0.5\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17901\",le=\"0.75\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17901\",le=\"0.9\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17901\",le=\"0.95\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17901\",le=\"1\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17901\",le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_sum{member=\"127.0.0.1:17901\"} 1.80\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_count{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17903\",le=\"0.5\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17903\",le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_sum{member=\"127.0.0.1:17903\"} 0.40\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_count{member=\"127.0.0.1:17903\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17902\",le=\"0.5\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_sum{member=\"127.0.0.1:17902\"} 0.00\n") != NULL);
        CHECK(strstr(preply, "pulse_member_probe_rate_history_bucket{member=\"127.0.0.1:17999\"}") == NULL);
        /* Flap counter in PROMETHEUS (0.75.0): the lifetime
         * count rides as a counter and the 10-minute count as a
         * gauge — one labelled sample per member with at least
         * one flap: the canned 17901 (2 flaps) and the DEAD
         * 17902 (1 flap, kept until GC); the never-flapped 17903
         * and self have no sample at all. */
        CHECK(strstr(preply, "# TYPE pulse_member_flap_count_total counter\n") != NULL);
        CHECK(strstr(preply, "pulse_member_flap_count_total{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_flap_count_total{member=\"127.0.0.1:17902\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_flap_count_total{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_flap_count_total{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_flaps_10m gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_flaps_10m{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_flaps_10m{member=\"127.0.0.1:17902\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_flaps_10m{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_flaps_10m{member=\"127.0.0.1:17999\"}") == NULL);
        /* Cluster flap-count histogram (1.37.0): cumulative
         * over the canned counts 2 / 1 / 0 -- le 0 holds one,
         * le 1 two, le 3 all three, sum 3. */
        CHECK(strstr(preply, "# HELP pulse_flap_count ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_flap_count histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_flap_count_bucket{le=\"0\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_flap_count_bucket{le=\"1\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_flap_count_bucket{le=\"3\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flap_count_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flap_count_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flap_count_sum 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flap_count_count 3\n") != NULL);
        /* Cluster flaps-10m histogram (1.38.0): cumulative
         * over the canned recent counts 2 / 1 / 0 -- le 0
         * holds one, le 1 two, le 3 all three, sum 3. The
         * trailing space in the HELP check keeps it apart
         * from pulse_member_flaps_10m. */
        CHECK(strstr(preply, "# HELP pulse_flaps_10m ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_flaps_10m histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_flaps_10m_bucket{le=\"0\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_flaps_10m_bucket{le=\"1\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_flaps_10m_bucket{le=\"3\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flaps_10m_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flaps_10m_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flaps_10m_sum 3\n") != NULL);
        CHECK(strstr(preply, "pulse_flaps_10m_count 3\n") != NULL);
        /* Cluster traffic-totals histograms (1.39.0):
         * cumulative over the canned totals 120 sent / 118
         * received plus two members at 0 / 0 -- le 0 holds
         * two in both directions, le 1000 all three, sums
         * 120 / 118. The trailing space in the HELP checks
         * keeps them apart from pulse_member_traffic_*. */
        CHECK(strstr(preply, "# HELP pulse_traffic_sent ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_traffic_sent histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_sent_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_sent_bucket{le=\"100\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_sent_bucket{le=\"1000\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_sent_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_sent_sum 120\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_sent_count 3\n") != NULL);
        CHECK(strstr(preply, "# HELP pulse_traffic_recv ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_traffic_recv histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_recv_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_recv_bucket{le=\"100\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_recv_bucket{le=\"1000\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_recv_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_recv_sum 118\n") != NULL);
        CHECK(strstr(preply, "pulse_traffic_recv_count 3\n") != NULL);
        /* Cluster probe-counts histograms (1.40.0): canned
         * counts 5/4, 2/1, DEAD 0/0 -- cumulative le=0:1,
         * le=10..+Inf:3, sums 7 sent / 5 answered. */
        CHECK(strstr(preply, "# HELP pulse_probes_sent ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_probes_sent histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_sent_bucket{le=\"0\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_sent_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_sent_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_sent_sum 7\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_sent_count 3\n") != NULL);
        CHECK(strstr(preply, "# HELP pulse_probes_answered ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_probes_answered histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_answered_bucket{le=\"0\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_answered_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_answered_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_answered_sum 5\n") != NULL);
        CHECK(strstr(preply, "pulse_probes_answered_count 3\n") != NULL);
        /* Cluster indirect-probe-counts histograms (1.41.0):
         * canned 17901 (6/2/1/0), 17903 (0/0/0/3), DEAD 17902
         * all zero -- cumulative le=0:2, le=10..+Inf:3 in
         * every shape, sums 6/2/1/3. The trailing space in
         * the HELP checks keeps them apart from the
         * pulse_indirect_*_total scalar counters. */
        CHECK(strstr(preply, "# HELP pulse_indirect_requested ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_indirect_requested histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_requested_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_requested_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_requested_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_requested_sum 6\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_requested_count 3\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_indirect_answered histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_answered_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_answered_sum 2\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_answered_count 3\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_indirect_unanswered histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_unanswered_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_unanswered_sum 1\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_unanswered_count 3\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_indirect_relayless histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_relayless_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_relayless_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_relayless_sum 3\n") != NULL);
        CHECK(strstr(preply, "pulse_indirect_relayless_count 3\n") != NULL);
        /* Cluster relay-counts histograms (1.42.0): canned
         * 17901 (4/1/2), 17903 (0/0/5), DEAD 17902 all zero --
         * cumulative le=0:2 forwarded/expired, 1 dropped,
         * le=10..+Inf:3 in every shape, sums 4/1/7. The
         * trailing space in the HELP check keeps it apart
         * from the pulse_member_relay_*_total counters. */
        CHECK(strstr(preply, "# HELP pulse_relay_forwarded ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_relay_forwarded histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_forwarded_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_forwarded_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_forwarded_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_forwarded_sum 4\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_forwarded_count 3\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_relay_expired histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_expired_bucket{le=\"0\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_expired_sum 1\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_expired_count 3\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_relay_dropped histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_dropped_bucket{le=\"0\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_dropped_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_dropped_sum 7\n") != NULL);
        CHECK(strstr(preply, "pulse_relay_dropped_count 3\n") != NULL);
        /* Cluster seed-rejoin-count histogram (1.43.0): the
         * canned per-seed entries (17101/17103, count 1 each)
         * name seeds that are not in the canned table, so no
         * member carries a count -- cumulative le=0..+Inf all
         * 3, _sum 0 (below the pulse_seed_rejoin_total sum,
         * the GC'd/not-joined-seed case), _count 3. The
         * trailing space in the HELP check keeps it apart
         * from pulse_seed_rejoin_total. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoins ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoins histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoins_bucket{le=\"0\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoins_bucket{le=\"10000\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoins_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoins_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoins_count 3\n") != NULL);
        /* Cluster seed-rejoin-backoff histogram (1.44.0): the
         * canned per-seed entries (17101 mid-backoff at
         * 10000, 17103 reset to 0) name seeds that are not
         * in the canned table, so no member carries a delay
         * -- cumulative le=0..+Inf all 3, _sum 0 (below the
         * pulse_seed_rejoin_backoff_ms gauge sum, the
         * GC'd/not-joined-seed case), _count 3. The _hist
         * suffix keeps the family apart from that gauge. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoin_backoff_ms_hist ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoin_backoff_ms_hist histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_backoff_ms_hist_bucket{le=\"0\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_backoff_ms_hist_bucket{le=\"30000\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_backoff_ms_hist_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_backoff_ms_hist_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_backoff_ms_hist_count 3\n") != NULL);
        /* Cluster seed-rejoin-failures histogram (1.45.0):
         * the canned per-seed entries name seeds that are
         * not in the canned table, so no member carries a
         * streak -- cumulative le=0..+Inf all 3, _sum 0
         * (below the per-seed entries' streaks, the
         * GC'd/not-joined-seed case), _count 3. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoin_failures_hist ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoin_failures_hist histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_failures_hist_bucket{le=\"0\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_failures_hist_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_failures_hist_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_failures_hist_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_failures_hist_count 3\n") != NULL);
        /* Cluster seed-last-rejoin-age histogram (1.50.0):
         * the canned per-seed entries name seeds that are
         * not in the canned table, so no member has a
         * last attempt to age -- cumulative le=5000..+Inf
         * all 0, _sum 0, _count 0 (excluded, never age
         * 0). The _age_ms_hist suffix keeps the family
         * apart from the pulse_seed_last_rejoin_ms gauge. */
        CHECK(strstr(preply, "# HELP pulse_seed_last_rejoin_age_ms_hist ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_last_rejoin_age_ms_hist histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_last_rejoin_age_ms_hist_bucket{le=\"5000\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_last_rejoin_age_ms_hist_bucket{le=\"60000\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_last_rejoin_age_ms_hist_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_last_rejoin_age_ms_hist_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_last_rejoin_age_ms_hist_count 0\n") != NULL);
        /* Cluster seed-rejoin next-due-in histogram
         * (1.56.0): the canned per-seed entries name seeds
         * that are not in the canned table, so no member
         * awaits a retry -- cumulative le=0..+Inf all 0,
         * _sum 0, _count 0 (excluded, never due-now 0).
         * The _in_ms_hist suffix keeps the family apart
         * from the pulse_seed_rejoin_next_due_ms gauge. */
        CHECK(strstr(preply, "# HELP pulse_seed_rejoin_next_due_in_ms_hist ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_seed_rejoin_next_due_in_ms_hist histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_next_due_in_ms_hist_bucket{le=\"0\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_next_due_in_ms_hist_bucket{le=\"30000\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_next_due_in_ms_hist_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_next_due_in_ms_hist_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_seed_rejoin_next_due_in_ms_hist_count 0\n") != NULL);
        /* Per-member detection latency in PROMETHEUS (0.81.0):
         * the last, mean and worst locally measured
         * last-contact -> SUSPECT latency ride as gauges, one
         * labelled sample per member with at least one locally
         * measured suspicion — the canned 17901 (203 / 225 /
         * 300, 2 samples) — while the never-heard-from 17902,
         * the never-suspected 17903 and self have no series at
         * all; and the last, mean and worst SUSPECT -> DEAD
         * duration ride the same way, one sample per member
         * with at least one locally swept death — the canned
         * 17901 (301 / 301 / 302, 2 samples) and the DEAD 17902
         * (1000 / 1000 / 1000, 1 sample, kept until GC) — while
         * the never-declared-DEAD 17903 and self have none. */
        CHECK(strstr(preply, "# TYPE pulse_member_detect_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_ms{member=\"127.0.0.1:17901\"} 203\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_ms{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_detect_ms{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_detect_ms{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_detect_mean_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_mean_ms{member=\"127.0.0.1:17901\"} 225\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_mean_ms{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_detect_max_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_max_ms{member=\"127.0.0.1:17901\"} 300\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_max_ms{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_detect_samples gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_samples{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_samples{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_suspect_dead_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_ms{member=\"127.0.0.1:17901\"} 301\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_ms{member=\"127.0.0.1:17902\"} 1000\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_ms{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_ms{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_suspect_dead_mean_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_mean_ms{member=\"127.0.0.1:17901\"} 301\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_mean_ms{member=\"127.0.0.1:17902\"} 1000\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_suspect_dead_max_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_max_ms{member=\"127.0.0.1:17901\"} 302\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_max_ms{member=\"127.0.0.1:17902\"} 1000\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_suspect_dead_samples gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_samples{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_samples{member=\"127.0.0.1:17902\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_samples{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_refute_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_ms{member=\"127.0.0.1:17901\"} 120\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_mean_ms{member=\"127.0.0.1:17901\"} 210\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_max_ms{member=\"127.0.0.1:17901\"} 300\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_samples{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_ms{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_refute_latency_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"100\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"250\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_latency_ms_sum{member=\"127.0.0.1:17901\"} 420\n") != NULL);
        CHECK(strstr(preply, "pulse_member_refute_latency_ms_count{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_detect_latency_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"100\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"250\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_latency_ms_sum{member=\"127.0.0.1:17901\"} 450\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_latency_ms_count{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_detect_latency_ms_bucket{member=\"127.0.0.1:17902\"") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_suspect_dead_latency_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"250\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_latency_ms_bucket{member=\"127.0.0.1:17901\",le=\"500\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_latency_ms_sum{member=\"127.0.0.1:17901\"} 602\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_latency_ms_count{member=\"127.0.0.1:17902\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_suspect_dead_latency_ms_bucket{member=\"127.0.0.1:17903\"") == NULL);
        /* Time since last contact per member (0.59.0): one
         * pulse_member_last_seen_ms gauge sample per member heard
         * from — the seed peer and the peer-file peer, both heard
         * from just now — while self and the never-heard-from
         * dead peer have no sample at all. The values are
         * timing-dependent, so check the HELP/TYPE lines and the
         * sample prefixes, not the numbers. */
        CHECK(strstr(preply, "# HELP pulse_member_last_seen_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_last_seen_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_last_seen_ms{member=\"127.0.0.1:17901\"} ") != NULL);
        CHECK(strstr(preply, "pulse_member_last_seen_ms{member=\"127.0.0.1:17903\"} ") != NULL);
        CHECK(strstr(preply, "pulse_member_last_seen_ms{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_last_seen_ms{member=\"127.0.0.1:17902\"}") == NULL);
        /* Cluster last-seen-age histogram (1.32.0): cumulative
         * over the same two peers -- +Inf and count read 2, the
         * 30000 bucket already holds both (ages are ~0). */
        CHECK(strstr(preply, "# HELP pulse_last_seen_age_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_last_seen_age_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_last_seen_age_ms_bucket{le=\"30000\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_last_seen_age_ms_bucket{le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_last_seen_age_ms_count 2\n") != NULL);
        /* Cluster probe-rate histogram (1.34.0): cumulative
         * over live rates 0.80 / 0.20 / DEAD 0.00. */
        CHECK(strstr(preply, "# HELP pulse_probe_rate ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_probe_rate histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rate_bucket{le=\"0.5\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rate_bucket{le=\"0.75\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rate_bucket{le=\"0.9\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rate_bucket{le=\"1\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rate_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rate_sum 1.00\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rate_count 3\n") != NULL);
        /* Cluster suspect-age histogram (1.33.0): always
         * emitted, all zeros / count 0 -- nobody SUSPECT. */
        CHECK(strstr(preply, "# HELP pulse_suspect_age_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_suspect_age_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_age_ms_bucket{le=\"300\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_age_ms_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_age_ms_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_age_ms_count 0\n") != NULL);
        /* Time since last gossip per member (0.90.0): one
         * pulse_member_last_gossip_ms gauge sample per member
         * heard gossiping from — the seed peer and the
         * peer-file peer, both heard gossiping from just now —
         * while self and the never-heard-gossiping-from dead
         * peer have no sample at all. The values are
         * timing-dependent, so check the HELP/TYPE lines and the
         * sample prefixes, not the numbers. */
        CHECK(strstr(preply, "# HELP pulse_member_last_gossip_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_last_gossip_ms gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_last_gossip_ms{member=\"127.0.0.1:17901\"} ") != NULL);
        CHECK(strstr(preply, "pulse_member_last_gossip_ms{member=\"127.0.0.1:17903\"} ") != NULL);
        CHECK(strstr(preply, "pulse_member_last_gossip_ms{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_last_gossip_ms{member=\"127.0.0.1:17902\"}") == NULL);
        /* Cluster last-gossip-age histogram (1.31.0): cumulative
         * over the same two peers -- +Inf and count read 2, the
         * 30000 bucket already holds both (ages are ~0). */
        CHECK(strstr(preply, "# HELP pulse_last_gossip_age_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_last_gossip_age_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_last_gossip_age_ms_bucket{le=\"30000\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_last_gossip_age_ms_bucket{le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_last_gossip_age_ms_count 2\n") != NULL);
        /* Phi per member (0.42.0): phi mode is off in this
         * harness, so no pulse_member_phi line at all — the
         * canned phi history on the seed peer produces no gauge
         * without --phi-accrual. */
        CHECK(strstr(preply, "pulse_member_phi{member=") == NULL);
        /* Cluster phi histogram (1.35.0): always emitted, all
         * zeros / count 0 with phi mode off. */
        CHECK(strstr(preply, "# HELP pulse_phi ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_phi histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_bucket{le=\"8\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_sum 0.00\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_count 0\n") != NULL);
        /* Cluster RTT-mean histogram (1.36.0): cumulative over
         * the canned means 2 / 0 -- le 1 holds one, le 5 both. */
        CHECK(strstr(preply, "# HELP pulse_rtt_mean_ms ") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_rtt_mean_ms histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_rtt_mean_ms_bucket{le=\"1\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_rtt_mean_ms_bucket{le=\"5\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_rtt_mean_ms_bucket{le=\"100\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_rtt_mean_ms_bucket{le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_rtt_mean_ms_sum 2\n") != NULL);
        CHECK(strstr(preply, "pulse_rtt_mean_ms_count 2\n") != NULL);
        /* Phi history gauges (0.51.0) need phi mode too: the
         * canned samples produce no gauge without --phi-accrual
         * either — the HELP/TYPE lines are still there, so the
         * check is on the member lines, not the family name. */
        CHECK(strstr(preply, "pulse_member_phi_history_latest{member=") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_max{member=") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_samples{member=") == NULL);
        /* Peer-file gauges from the canned load. */
        CHECK(strstr(preply, "pulse_peer_file_peers 3\n") != NULL);
        CHECK(strstr(preply, "pulse_peer_file_added 1\n") != NULL);
        CHECK(strstr(preply, "pulse_peer_file_dropped 0\n") != NULL);
        CHECK(strstr(preply, "pulse_peer_file_kept 1\n") != NULL);
        CHECK(strstr(preply, "pulse_peer_file_bad 0\n") != NULL);
        CHECK(strstr(preply, "pulse_peer_file_last_reload_seconds 1700000000\n") != NULL);
        CHECK(strstr(preply, "pulse_peer_file_last_mtime_seconds 1699999000\n") != NULL);
        /* The reply ends with END trailing the pending
         * count (1.70.0), like every other one-shot. */
        size_t plen = strlen(preply);
        const char *ptail = "END seed_rejoin_pending=1\n";
        CHECK(plen >= strlen(ptail) &&
              strcmp(preply + plen - strlen(ptail), ptail) == 0);
    }
    /* Full 64-member table in PROMETHEUS (0.82.0): the reply is
     * built in a buffer that grows as needed, so 64
     * fully-instrumented members — every per-member family
     * emitting every line — render completely instead of
     * overflowing the old 64 KB fixed buffer and sending
     * nothing. The reply is over 200 KB, so it gets a 512 KB
     * receive buffer; the checks prove the last member (the
     * 64th) is present in every per-member family, the reply is
     * longer than the old buffer, and it still ends with END. */
    g_phi_mode = 1;
    g_full_table = 1;
    {
        static char bigreply[512 * 1024];
        CHECK(send_cmd(18991, "PROMETHEUS\n", bigreply, sizeof bigreply) > 0);
        CHECK(strstr(bigreply, "pulse_members_total 64\n") != NULL);
        /* Longer than the old 64 KB buffer: the old handler
         * would have sent nothing at all for this table. */
        CHECK(strlen(bigreply) > 65536);
        /* The 64th member renders in every per-member family:
         * the last member is the one an overflow would have
         * cut, so its presence proves the whole table did. */
        CHECK(strstr(bigreply, "pulse_member_info{member=\"127.0.0.1:18062\",state=\"ALIVE\",source=\"discovered\"} 1\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_rtt_ms{member=\"127.0.0.1:18062\"} 3\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_probes_sent_total{member=\"127.0.0.1:18062\"} 5\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_traffic_sent_total{member=\"127.0.0.1:18062\",kind=\"sync\"} 15\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_traffic_recv_total{member=\"127.0.0.1:18062\",kind=\"sync\"} 14\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_detect_ms{member=\"127.0.0.1:18062\"} 203\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_suspect_dead_ms{member=\"127.0.0.1:18062\"} 301\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_probe_rate{member=\"127.0.0.1:18062\"} 0.80\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_last_seen_ms{member=\"127.0.0.1:18062\"} ") != NULL);
        CHECK(strstr(bigreply, "pulse_member_last_gossip_ms{member=\"127.0.0.1:18062\"} ") != NULL);
        CHECK(strstr(bigreply, "pulse_member_phi{member=\"127.0.0.1:18062\"} 30.00\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_phi_history_samples{member=\"127.0.0.1:18062\"} 3\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_probe_rate_history_samples{member=\"127.0.0.1:18062\"} 2\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_flap_count_total{member=\"127.0.0.1:18062\"} 2\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_probe_rtt_ms_bucket{member=\"127.0.0.1:18062\",le=\"+Inf\"} 4\n") != NULL);
        CHECK(strstr(bigreply, "pulse_member_probe_rtt_ms_count{member=\"127.0.0.1:18062\"} 4\n") != NULL);
        /* Every fully-instrumented member carries a detect
         * gauge: 63 of them, so no member in the middle was
         * dropped either. */
        {
            int n = 0;
            const char *p = bigreply;
            while ((p = strstr(p, "pulse_member_detect_ms{member=\"127.0.0.1:18")) != NULL) {
                n++;
                p++;
            }
            CHECK(n == 63);
        }
        /* The reply ends with END trailing the pending
         * count (1.70.0), like every other one-shot. */
        size_t blen = strlen(bigreply);
        const char *btail = "END seed_rejoin_pending=1\n";
        CHECK(blen >= strlen(btail) &&
              strcmp(bigreply + blen - strlen(btail), btail) == 0);
    }
    g_full_table = 0;
    g_phi_mode = 0;
    /* Phi per member (0.42.0), phi mode on: the seed peer's canned
     * history produces a phi gauge at the 30.00 cap, while self
     * (no phi history), the peer-file peer (no phi history) and
     * the never-heard-from dead peer have no phi gauge at all. */
    g_phi_mode = 1;
    {
        /* 64 KB, not 32 KB: the phi-mode reply carries the phi and
         * phi-history families on top of the rest, and 1.26.0's
         * pulse_refute_latency_ms histogram pushed it past 16 KB
         * (0.62.0's pulse_quiet_peers had pushed it past 8 KB) and
         * 1.41.0's cluster indirect-probe-counts histograms past
         * 32 KB — a truncated reply drops the phi-history samples
         * gauges at the end. */
        char preply[65536];
        CHECK(send_cmd(18991, "PROMETHEUS\n", preply, sizeof preply) > 0);
        CHECK(strstr(preply, "# TYPE pulse_member_phi gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi{member=\"127.0.0.1:17901\"} 30.00\n") != NULL);
        /* Cluster phi histogram (1.35.0): cumulative over the
         * one live phi (30.00, past the 8 bound). */
        CHECK(strstr(preply, "# TYPE pulse_phi histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_bucket{le=\"0.5\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_bucket{le=\"8\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_bucket{le=\"+Inf\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_sum 30.00\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_count 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi{member=\"127.0.0.1:17902\"}") == NULL);
        /* Phi history in PROMETHEUS (0.51.0): the seed peer's
         * three canned samples ride as latest / max / samples
         * gauges — latest 0.80, max 0.80, 3 samples — while self
         * (no phi history), the peer-file peer (no phi history)
         * and the never-heard-from dead peer have no history
         * gauge at all. */
        CHECK(strstr(preply, "# TYPE pulse_member_phi_history_latest gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_latest{member=\"127.0.0.1:17901\"} 0.80\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_phi_history_max gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_max{member=\"127.0.0.1:17901\"} 0.80\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_phi_history_samples gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_samples{member=\"127.0.0.1:17901\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_latest{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_latest{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_history_latest{member=\"127.0.0.1:17902\"}") == NULL);
        /* Effective phi threshold gauge (1.75.0): absent --
         * HELP/TYPE included -- while not adapting (preply
         * above); with adaptive on, every non-self member
         * carries the 5.50 floor -- the seed peer, the
         * peer-file peer (no heartbeat history, unlike
         * pulse_member_phi) and the DEAD peer (last bar
         * until GC) -- self carries none, after
         * pulse_member_phi and before the pulse_phi
         * histogram. Phi mode off: absent again. */
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective") == NULL);
        /* Effective-threshold history summary (1.79.0):
         * absent -- HELP/TYPE included -- while not adapting. */
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history") == NULL);
        /* Envelope-headroom history summary (1.83.0):
         * absent -- HELP/TYPE included -- while not
         * adapting (the cluster histogram below is the
         * always-present pulse_phi_envelope_headroom). */
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history") == NULL);
        /* Time-at-margin gauges (1.87.0): absent -- HELP/TYPE
         * included -- while not adapting. */
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_margin") == NULL);
        /* Cluster time-at-margin gauges (1.89.0): always
         * present, all zeros while not adapting. */
        CHECK(strstr(preply, "# TYPE pulse_phi_envelope_headroom_margin_members gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_members 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_samples 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_total_samples 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_share 0.0000\n") != NULL);
        /* Cluster effective-threshold histogram (1.76.0):
         * always present like pulse_phi, all zeros / count 0
         * while not adapting. */
        CHECK(strstr(preply, "# TYPE pulse_phi_threshold_effective histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_sum 0.00\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_count 0\n") != NULL);
        /* Cluster envelope-headroom histogram (1.77.0):
         * always present like the line above, all zeros /
         * count 0 while not adapting. */
        CHECK(strstr(preply, "# TYPE pulse_phi_envelope_headroom histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_sum 0.00\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_count 0\n") != NULL);
        g_phi_adaptive = 1;
        CHECK(send_cmd(18991, "PROMETHEUS\n", preply, sizeof preply) > 0);
        CHECK(strstr(preply, "# TYPE pulse_member_phi_threshold_effective gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective{member=\"127.0.0.1:17901\"} 5.50\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective{member=\"127.0.0.1:17903\"} 5.50\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective{member=\"127.0.0.1:17902\"} 5.50\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective{member=\"127.0.0.1:17999\"}") == NULL);
        {
            const char *phi = strstr(preply, "pulse_member_phi{member=");
            const char *eff = strstr(preply, "pulse_member_phi_threshold_effective{member=");
            const char *hist = strstr(preply, "# TYPE pulse_phi histogram\n");
            CHECK(phi != NULL && eff != NULL && hist != NULL &&
                  eff > phi && hist > eff);
        }
        /* Cluster effective-threshold histogram (1.76.0):
         * three bars at the 5.50 floor, in (4,6] -- cumulative
         * 0/0/3/3/3/3, sum 16.50, count 3 -- after the
         * per-member gauge and before pulse_phi. */
        CHECK(strstr(preply, "pulse_phi_threshold_effective_bucket{le=\"2\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_bucket{le=\"4\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_bucket{le=\"6\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_bucket{le=\"8\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_bucket{le=\"10\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_sum 16.50\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_count 3\n") != NULL);
        {
            const char *eff = strstr(preply, "pulse_member_phi_threshold_effective{member=");
            const char *ehist = strstr(preply, "# TYPE pulse_phi_threshold_effective histogram\n");
            const char *hist = strstr(preply, "# TYPE pulse_phi histogram\n");
            CHECK(eff != NULL && ehist != NULL && hist != NULL &&
                  ehist > eff && hist > ehist);
        }
        /* Cluster envelope-headroom histogram (1.77.0):
         * three envelopes at 0 under the 5.50 floor, so
         * headroom 5.50 each in (4,6] -- cumulative
         * 0/0/0/3/3/3, sum 16.50, count 3 -- after
         * pulse_phi_threshold_effective, before pulse_phi. */
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_bucket{le=\"2\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_bucket{le=\"3\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_bucket{le=\"4\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_bucket{le=\"6\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_bucket{le=\"8\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_bucket{le=\"+Inf\"} 3\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_sum 16.50\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_count 3\n") != NULL);
        {
            const char *ehist = strstr(preply, "# TYPE pulse_phi_threshold_effective histogram\n");
            const char *hhist = strstr(preply, "# TYPE pulse_phi_envelope_headroom histogram\n");
            const char *hist = strstr(preply, "# TYPE pulse_phi histogram\n");
            CHECK(ehist != NULL && hhist != NULL && hist != NULL &&
                  hhist > ehist && hist > hhist);
        }
        /* Effective-threshold history summary (1.79.0): the
         * seed peer's canned samples [5.50, 7.50] ride as
         * latest/max/samples gauges plus a cumulative
         * histogram on the cluster bounds -- cum 0/0/1/2/2/2,
         * sum 13.00, count 2 -- after pulse_member_phi_history;
         * unsampled peers and self carry none. */
        CHECK(strstr(preply, "# TYPE pulse_member_phi_threshold_effective_history_latest gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_latest{member=\"127.0.0.1:17901\"} 7.50\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_max{member=\"127.0.0.1:17901\"} 7.50\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_samples{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_latest{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_latest{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_latest{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_phi_threshold_effective_history histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_bucket{member=\"127.0.0.1:17901\",le=\"2\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_bucket{member=\"127.0.0.1:17901\",le=\"6\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_bucket{member=\"127.0.0.1:17901\",le=\"8\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_bucket{member=\"127.0.0.1:17901\",le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_sum{member=\"127.0.0.1:17901\"} 13.00\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history_count{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        {
            const char *ph = strstr(preply, "# TYPE pulse_member_phi_history histogram\n");
            const char *eh = strstr(preply, "# TYPE pulse_member_phi_threshold_effective_history_latest gauge\n");
            CHECK(ph != NULL && eh != NULL && eh > ph);
        }
        /* Envelope-headroom history summary (1.83.0): the
         * seed peer's canned [5.50, 2.00] ride as
         * latest/min/samples gauges plus cumulative
         * histogram on the cluster headroom bounds -- cum
         * 1/1/1/2/2/2, sum 7.50, count 2 -- after the
         * threshold-history summary; unsampled/self none. */
        CHECK(strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_history_latest gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_latest{member=\"127.0.0.1:17901\"} 2.00\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_min{member=\"127.0.0.1:17901\"} 2.00\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_samples{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_latest{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_latest{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_latest{member=\"127.0.0.1:17999\"}") == NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_history histogram\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_bucket{member=\"127.0.0.1:17901\",le=\"2\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_bucket{member=\"127.0.0.1:17901\",le=\"4\"} 1\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_bucket{member=\"127.0.0.1:17901\",le=\"6\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_bucket{member=\"127.0.0.1:17901\",le=\"+Inf\"} 2\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_sum{member=\"127.0.0.1:17901\"} 7.50\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history_count{member=\"127.0.0.1:17901\"} 2\n") != NULL);
        {
            const char *th = strstr(preply, "# TYPE pulse_member_phi_threshold_effective_history_latest gauge\n");
            const char *hh = strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_history_latest gauge\n");
            CHECK(th != NULL && hh != NULL && hh > th);
        }
        /* Time-at-margin gauges (1.87.0): canned [5.50, 2.00]
         * is 1 margin sample, share 0.5000, after the
         * headroom-history histogram; unsampled/self none. */
        CHECK(strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_margin_samples gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_margin_samples{member=\"127.0.0.1:17901\"} 1\n") != NULL);
        CHECK(strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_margin_share gauge\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_margin_share{member=\"127.0.0.1:17901\"} 0.5000\n") != NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_margin_samples{member=\"127.0.0.1:17903\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_margin_samples{member=\"127.0.0.1:17902\"}") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_margin_samples{member=\"127.0.0.1:17999\"}") == NULL);
        {
            const char *hh = strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_history histogram\n");
            const char *mg = strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_margin_samples gauge\n");
            CHECK(hh != NULL && mg != NULL && mg > hh);
        }
        /* Cluster time-at-margin gauges (1.89.0): the one
         * sampled window [5.50, 2.00] aggregated -- 1
         * member, 1 margin sample of 2, share 0.5000 --
         * after the per-member margin gauges. */
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_members 1\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_samples 1\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_total_samples 2\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_share 0.5000\n") != NULL);
        {
            const char *mg = strstr(preply, "# TYPE pulse_member_phi_envelope_headroom_margin_samples gauge\n");
            const char *cm = strstr(preply, "# TYPE pulse_phi_envelope_headroom_margin_members gauge\n");
            CHECK(mg != NULL && cm != NULL && cm > mg);
        }
        g_phi_mode = 0;
        CHECK(send_cmd(18991, "PROMETHEUS\n", preply, sizeof preply) > 0);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_threshold_effective_history") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_history") == NULL);
        CHECK(strstr(preply, "pulse_member_phi_envelope_headroom_margin") == NULL);
        CHECK(strstr(preply, "pulse_phi_threshold_effective_count 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_count 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_members 0\n") != NULL);
        CHECK(strstr(preply, "pulse_phi_envelope_headroom_margin_share 0.0000\n") != NULL);
        g_phi_mode = 1;
        g_phi_adaptive = 0;
    }
    g_phi_mode = 0;
    /* Per-member phi in METRICS (0.44.0): phi mode on, the seed
     * peer's canned history produces a PHI line at the 30.00 cap
     * after the METRICS line and before END, while self (no phi
     * history), the peer-file peer (no phi history) and the
     * never-heard-from dead peer have no PHI line at all — and
     * with phi mode off there is no PHI line for anyone. */
    g_phi_mode = 1;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\nPHI 127.0.0.1:17901 30.00\n") != NULL);
    CHECK(strstr(reply, "PHI 127.0.0.1:17999") == NULL);
    CHECK(strstr(reply, "PHI 127.0.0.1:17903") == NULL);
    CHECK(strstr(reply, "PHI 127.0.0.1:17902") == NULL);
    {
        const char *metrics = strstr(reply, "METRICS ");
        const char *phi = strstr(reply, "\nPHI 127.0.0.1:17901 30.00\n");
        const char *end = strstr(reply, "\nEND seed_rejoin_pending=1\n");
        CHECK(metrics != NULL && phi != NULL && end != NULL &&
              phi > metrics && end > phi);
    }
    /* Per-member phi history in METRICS (0.86.0): phi mode on,
     * the seed peer's canned history ([0.08, 0.30, 0.80])
     * produces a PHIHIST line after the PHI line — latest 0.80,
     * max 0.80, 3 samples — while self (no phi history), the
     * peer-file peer (no phi history) and the never-heard-from
     * dead peer have no PHIHIST line at all — and with phi
     * mode off there is no PHIHIST line for anyone. */
    CHECK(strstr(reply, "\nPHIHIST 127.0.0.1:17901 0.80 0.80 3 [2,1,0,0,0,0]\n") != NULL);
    CHECK(strstr(reply, "PHIHIST 127.0.0.1:17999") == NULL);
    CHECK(strstr(reply, "PHIHIST 127.0.0.1:17903") == NULL);
    CHECK(strstr(reply, "PHIHIST 127.0.0.1:17902") == NULL);
    {
        const char *phi = strstr(reply, "\nPHI 127.0.0.1:17901 30.00\n");
        const char *phihist =
            strstr(reply, "\nPHIHIST 127.0.0.1:17901 0.80 0.80 3 [2,1,0,0,0,0]\n");
        const char *end = strstr(reply, "\nEND seed_rejoin_pending=1\n");
        CHECK(phi != NULL && phihist != NULL && end != NULL &&
              phihist > phi && end > phihist);
    }
    /* Cluster phi histogram (1.35.0): live phi 30.00 in the >8
     * bucket, after the PHI line and before PHIHIST; JSON
     * metrics.phi mirrors it before probe_rate. */
    CHECK(strstr(reply, "\nCLUSTERPHIHIST [0,0,0,0,0,1] 1\n") != NULL);
    {
        const char *phi = strstr(reply, "\nPHI 127.0.0.1:17901 30.00\n");
        const char *cphi = strstr(reply, "\nCLUSTERPHIHIST ");
        const char *phihist = strstr(reply, "\nPHIHIST ");
        CHECK(phi != NULL && cphi != NULL && phihist != NULL &&
              cphi > phi && phihist > cphi);
    }
    /* Per-member effective phi threshold in METRICS
     * (1.74.0): absent while not adapting (reply above);
     * with adaptive on, every non-self member carries the
     * 5.50 floor -- the seed peer (no envelope above the
     * floor learned), the peer-file peer (no heartbeat
     * history at all, unlike PHI) and the DEAD peer (last
     * bar kept until GC) -- self carries none, and the
     * lines sit after PHI and before CLUSTERPHIHIST.
     * Phi mode off with adaptive still on: absent again. */
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVE ") == NULL);
    /* Effective-threshold history summary (1.79.0): absent
     * while not adapting (reply above). */
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVEHISTORY ") == NULL);
    /* Envelope-headroom history summary (1.83.0): absent
     * while not adapting (reply above). */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMHISTORY ") == NULL);
    /* Time-at-margin line (1.87.0): absent while not
     * adapting (reply above). */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMMARGIN ") == NULL);
    /* Cluster time-at-margin line (1.89.0): always
     * present, all zeros while not adapting. */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMMARGINHIST 0 0 0 0.0000\n") != NULL);
    /* Cluster effective-threshold histogram (1.76.0): always
     * present, all zeros / 0 members while not adapting. */
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVEHIST [0,0,0,0,0,0] 0\n") != NULL);
    /* Cluster envelope-headroom histogram (1.77.0): always
     * present, all zeros / 0 members while not adapting. */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMHIST [0,0,0,0,0,0] 0\n") != NULL);
    g_phi_adaptive = 1;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVE 127.0.0.1:17901 5.50\n") != NULL);
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVE 127.0.0.1:17903 5.50\n") != NULL);
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVE 127.0.0.1:17902 5.50\n") != NULL);
    CHECK(strstr(reply, "PHITHRESHOLDEFFECTIVE 127.0.0.1:17999") == NULL);
    {
        const char *phi = strstr(reply, "\nPHI 127.0.0.1:17901 30.00\n");
        const char *eff = strstr(reply, "\nPHITHRESHOLDEFFECTIVE ");
        const char *cphi = strstr(reply, "\nCLUSTERPHIHIST ");
        CHECK(phi != NULL && eff != NULL && cphi != NULL &&
              eff > phi && cphi > eff);
    }
    /* Cluster effective-threshold histogram (1.76.0): three
     * bars at the 5.50 floor in (4,6], after the per-member
     * lines and before CLUSTERPHIHIST; JSON mirrors it after
     * metrics.phi, before probe_rate. */
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVEHIST [0,0,3,0,0,0] 3\n") != NULL);
    {
        const char *eff = strstr(reply, "\nPHITHRESHOLDEFFECTIVE ");
        const char *ehist = strstr(reply, "\nPHITHRESHOLDEFFECTIVEHIST ");
        const char *cphi = strstr(reply, "\nCLUSTERPHIHIST ");
        CHECK(eff != NULL && ehist != NULL && cphi != NULL &&
              ehist > eff && cphi > ehist);
    }
    /* Cluster envelope-headroom histogram (1.77.0): three
     * envelopes at 0 under the 5.50 floor, headroom 5.50
     * each in (4,6], after PHITHRESHOLDEFFECTIVEHIST and
     * before CLUSTERPHIHIST; JSON mirrors it after
     * phi_threshold_effective, before probe_rate. */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMHIST [0,0,0,3,0,0] 3\n") != NULL);
    {
        const char *ehist = strstr(reply, "\nPHITHRESHOLDEFFECTIVEHIST ");
        const char *hhist = strstr(reply, "\nPHIENVELOPEHEADROOMHIST ");
        const char *cphi = strstr(reply, "\nCLUSTERPHIHIST ");
        CHECK(ehist != NULL && hhist != NULL && cphi != NULL &&
              hhist > ehist && cphi > hhist);
    }
    /* Effective-threshold history summary (1.79.0): the
     * seed peer's canned [5.50, 7.50] summarised after
     * PHIHIST -- latest/max 7.50, 2 samples, raw buckets
     * [0,0,1,1,0,0] on the cluster bounds; unsampled peers
     * and self carry no line. */
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVEHISTORY 127.0.0.1:17901 7.50 7.50 2 [0,0,1,1,0,0]\n") != NULL);
    CHECK(strstr(reply, "PHITHRESHOLDEFFECTIVEHISTORY 127.0.0.1:17903") == NULL);
    CHECK(strstr(reply, "PHITHRESHOLDEFFECTIVEHISTORY 127.0.0.1:17902") == NULL);
    CHECK(strstr(reply, "PHITHRESHOLDEFFECTIVEHISTORY 127.0.0.1:17999") == NULL);
    {
        const char *ph = strstr(reply, "\nPHIHIST ");
        const char *eh = strstr(reply, "\nPHITHRESHOLDEFFECTIVEHISTORY ");
        CHECK(ph != NULL && eh != NULL && eh > ph);
    }
    /* Envelope-headroom history summary (1.83.0): canned
     * [5.50, 2.00] after PHITHRESHOLDEFFECTIVEHISTORY --
     * latest/min 2.00, 2 samples, raw [1,0,0,1,0,0];
     * unsampled peers and self carry no line. */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMHISTORY 127.0.0.1:17901 2.00 2.00 2 [1,0,0,1,0,0]\n") != NULL);
    CHECK(strstr(reply, "PHIENVELOPEHEADROOMHISTORY 127.0.0.1:17903") == NULL);
    CHECK(strstr(reply, "PHIENVELOPEHEADROOMHISTORY 127.0.0.1:17902") == NULL);
    CHECK(strstr(reply, "PHIENVELOPEHEADROOMHISTORY 127.0.0.1:17999") == NULL);
    {
        const char *eh = strstr(reply, "\nPHITHRESHOLDEFFECTIVEHISTORY ");
        const char *hh = strstr(reply, "\nPHIENVELOPEHEADROOMHISTORY ");
        CHECK(eh != NULL && hh != NULL && hh > eh);
    }
    /* Time-at-margin line (1.87.0): canned [5.50, 2.00]
     * after PHIENVELOPEHEADROOMHISTORY -- 1 margin sample,
     * share 0.5000; unsampled peers and self carry none. */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMMARGIN 127.0.0.1:17901 1 0.5000\n") != NULL);
    CHECK(strstr(reply, "PHIENVELOPEHEADROOMMARGIN 127.0.0.1:17903") == NULL);
    CHECK(strstr(reply, "PHIENVELOPEHEADROOMMARGIN 127.0.0.1:17902") == NULL);
    CHECK(strstr(reply, "PHIENVELOPEHEADROOMMARGIN 127.0.0.1:17999") == NULL);
    {
        const char *hh = strstr(reply, "\nPHIENVELOPEHEADROOMHISTORY ");
        const char *mg = strstr(reply, "\nPHIENVELOPEHEADROOMMARGIN ");
        CHECK(hh != NULL && mg != NULL && mg > hh);
    }
    /* Cluster time-at-margin line (1.89.0): the one
     * sampled window [5.50, 2.00] aggregated -- 1 member,
     * 1 margin sample of 2, share 0.5000 -- after the
     * per-member margin lines. */
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMMARGINHIST 1 1 2 0.5000\n") != NULL);
    {
        const char *mg = strstr(reply, "\nPHIENVELOPEHEADROOMMARGIN ");
        const char *cm = strstr(reply, "\nPHIENVELOPEHEADROOMMARGINHIST ");
        CHECK(mg != NULL && cm != NULL && cm > mg);
    }
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"phi_threshold_effective\":{\"members\":3,\"hist\":[0,0,3,0,0,0]},\"phi_envelope_headroom\":{\"members\":3,\"hist\":[0,0,0,3,0,0]},\"phi_envelope_headroom_margin\":{\"members\":1,\"margin_samples\":1,\"samples\":2,\"share\":0.5000},\"probe_rate\"") != NULL);
    /* Effective-threshold history in JSON (1.78.0): the
     * canned 17901 carries its two sampled bars after the
     * live 5.50, oldest first; the envelope-headroom
     * history (1.82.0) follows it before seed_rejoins --
     * 5.50 (floor, no envelope) then 2.00 (the margin);
     * the unsampled peers carry "[]" for both and self
     * null for both, same gate as the live bar. */
    CHECK(strstr(reply, "\"phi_threshold_effective\":5.50,\"phi_threshold_effective_history\":[[") != NULL);
    CHECK(strstr(reply, ",5.50],[") != NULL);
    CHECK(strstr(reply, ",7.50]],\"phi_envelope_headroom_history\":[[") != NULL);
    CHECK(strstr(reply, ",5.50],[") != NULL);
    /* Time at margin (1.86.0): canned [5.50, 2.00] is 1
     * margin sample, share 0.5000, after the history;
     * unsampled peers and self null/null. */
    CHECK(strstr(reply, ",2.00]],\"phi_envelope_headroom_margin_samples\":1,\"phi_envelope_headroom_margin_share\":0.5000,\"seed_rejoins\"") != NULL);
    CHECK(strstr(reply, "\"phi_threshold_effective_history\":[],\"phi_envelope_headroom_history\":[],\"phi_envelope_headroom_margin_samples\":null,\"phi_envelope_headroom_margin_share\":null,\"seed_rejoins\"") != NULL);
    CHECK(strstr(reply, "\"phi_threshold_effective\":null,\"phi_threshold_effective_history\":null,\"phi_envelope_headroom_history\":null,\"phi_envelope_headroom_margin_samples\":null,\"phi_envelope_headroom_margin_share\":null,\"seed_rejoins\"") != NULL);
    g_phi_mode = 0;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVE ") == NULL);
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVEHISTORY ") == NULL);
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMHISTORY ") == NULL);
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMMARGIN ") == NULL);
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMMARGINHIST 0 0 0 0.0000\n") != NULL);
    CHECK(strstr(reply, "\nPHITHRESHOLDEFFECTIVEHIST [0,0,0,0,0,0] 0\n") != NULL);
    CHECK(strstr(reply, "\nPHIENVELOPEHEADROOMHIST [0,0,0,0,0,0] 0\n") != NULL);
    g_phi_mode = 1;
    g_phi_adaptive = 0;
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"phi\":{\"members\":1,\"hist\":[0,0,0,0,0,1]},\"phi_threshold_effective\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"phi_envelope_headroom\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"phi_envelope_headroom_margin\":{\"members\":0,\"margin_samples\":0,\"samples\":0,\"share\":0.0000},\"probe_rate\"") != NULL);
    /* Not adapting: both histories are null for every
     * member, never a fabricated empty history
     * (1.78.0/1.82.0). */
    CHECK(strstr(reply, "\"phi_threshold_effective_history\":[[") == NULL);
    CHECK(strstr(reply, "\"phi_envelope_headroom_history\":[[") == NULL);
    CHECK(strstr(reply, "\"phi_threshold_effective\":null,\"phi_threshold_effective_history\":null,\"phi_envelope_headroom_history\":null,\"phi_envelope_headroom_margin_samples\":null,\"phi_envelope_headroom_margin_share\":null,\"seed_rejoins\"") != NULL);
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    /* JSON phi buckets (1.29.0): canned [0.08,0.30,0.80] ->
     * [2,1,0,0,0,0] after phi_history; self/no-history null. */
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"phi_hist_buckets\":[2,1,0,0,0,0],\"meta\"") != NULL);
    CHECK(strstr(reply, "\"phi_hist_buckets\":null,\"meta\"") != NULL);
    g_phi_mode = 0;
    CHECK(send_cmd(18991, "METRICS\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\nPHI ") == NULL);
    CHECK(strstr(reply, "\nPHIHIST ") == NULL);
    CHECK(strstr(reply, "\nCLUSTERPHIHIST [0,0,0,0,0,0] 0\n") != NULL);
    CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
    CHECK(strstr(reply, "\"phi_hist_buckets\":[") == NULL);
    CHECK(strstr(reply, "\"phi_hist_buckets\":null") != NULL);
    /* JSON probe-rate buckets (1.30.0): canned [1.00,0.80] ->
     * [0,0,1,0,1,0] after probe_rate_history; self null. */
    CHECK(strstr(reply, "\"probe_rate_hist_buckets\":[0,0,1,0,1,0],\"flap_count\"") != NULL);
    CHECK(strstr(reply, "\"probe_rate_history\":null,\"probe_rate_hist_buckets\":null,") != NULL);
    /* JSON cluster phi histogram (1.35.0): phi mode off, so
     * members 0 / all-zero hist, before probe_rate; METRICS
     * above likewise carried the zero CLUSTERPHIHIST line. */
    CHECK(strstr(reply, "\"phi\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"phi_threshold_effective\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"phi_envelope_headroom\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"phi_envelope_headroom_margin\":{\"members\":0,\"margin_samples\":0,\"samples\":0,\"share\":0.0000},\"probe_rate\"") != NULL);
    /* JSON cluster flap-count histogram (1.37.0): members 3
     * (canned counts 2 / DEAD 1 / never-flapped 0; self
     * excluded), raw hist, before rtt_mean_ms. */
    CHECK(strstr(reply, "\"flap_count\":{\"members\":3,\"hist\":[1,1,1,0,0,0]},\"flaps_10m\"") != NULL);
    /* JSON cluster flaps-10m histogram (1.38.0): members 3
     * (canned recent counts 2 / DEAD 1 / quiet 0; self
     * excluded), raw hist, before rtt_mean_ms. */
    CHECK(strstr(reply, "\"flaps_10m\":{\"members\":3,\"hist\":[1,1,1,0,0,0]},\"traffic_sent\"") != NULL);
    /* JSON cluster traffic-totals histograms (1.39.0):
     * members 3 (canned totals 120 sent / 118 received plus
     * two members at 0 / 0; self excluded), raw hists,
     * before rtt_mean_ms. */
    CHECK(strstr(reply, "\"traffic_sent\":{\"members\":3,\"hist\":[2,0,0,1,0,0]},\"traffic_recv\":{\"members\":3,\"hist\":[2,0,0,1,0,0]},\"probes_sent\"") != NULL);
    /* JSON cluster probe-counts histograms (1.40.0):
     * members 3 (canned counts 5 sent / 4 answered, 2 / 1,
     * DEAD peer 0 / 0; self excluded), raw hists,
     * before rtt_mean_ms. */
    CHECK(strstr(reply, "\"probes_sent\":{\"members\":3,\"hist\":[1,2,0,0,0,0]},\"probes_answered\":{\"members\":3,\"hist\":[1,2,0,0,0,0]},\"indirect_requested_hist\"") != NULL);
    /* JSON cluster indirect-probe-counts histograms
     * (1.41.0): members 3 (canned 17901 6/2/1/0, 17903
     * 0/0/0/3, DEAD 17902 all zero; self excluded), every
     * raw hist [2,1,0,0,0,0], _hist keys because the plain
     * indirect_* keys are the global scalars, before
     * rtt_mean_ms. */
    CHECK(strstr(reply, "\"indirect_requested_hist\":{\"members\":3,\"hist\":[2,1,0,0,0,0]},\"indirect_answered_hist\":{\"members\":3,\"hist\":[2,1,0,0,0,0]},\"indirect_unanswered_hist\":{\"members\":3,\"hist\":[2,1,0,0,0,0]},\"indirect_relayless_hist\":{\"members\":3,\"hist\":[2,1,0,0,0,0]},\"relay_forwarded_hist\"") != NULL);
    /* JSON cluster relay-counts histograms (1.42.0):
     * members 3 (canned 17901 4/1/2, 17903 0/0/5, DEAD
     * 17902 all zero; self excluded), forwarded/expired raw
     * hists [2,1,0,0,0,0], dropped [1,2,0,0,0,0], _hist
     * keys matching the indirect_*_hist shape, before
     * rtt_mean_ms. */
    CHECK(strstr(reply, "\"relay_forwarded_hist\":{\"members\":3,\"hist\":[2,1,0,0,0,0]},\"relay_expired_hist\":{\"members\":3,\"hist\":[2,1,0,0,0,0]},\"relay_dropped_hist\":{\"members\":3,\"hist\":[1,2,0,0,0,0]},\"seed_rejoins_hist\"") != NULL);
    /* JSON cluster seed-rejoin-count histogram (1.43.0):
     * members 3 (canned table, self excluded), no per-seed
     * entries in this mode so raw hist [3,0,0,0,0,0], _hist
     * key because plain seed_rejoins is the global scalar,
     * before rtt_mean_ms. */
    CHECK(strstr(reply, "\"seed_rejoins_hist\":{\"members\":3,\"hist\":[3,0,0,0,0,0]},\"seed_rejoin_backoff_ms_hist\"") != NULL);
    /* JSON cluster seed-rejoin-backoff histogram (1.44.0):
     * members 3 (canned table, self excluded), no per-seed
     * entries in this mode so raw hist [3,0,0,0,0,0] (no
     * backoff pending anywhere), _hist key because plain
     * seed_rejoin_backoff_ms is the per-seed object, before
     * rtt_mean_ms. */
    CHECK(strstr(reply, "\"seed_rejoin_backoff_ms_hist\":{\"members\":3,\"hist\":[3,0,0,0,0,0]},\"seed_rejoin_failures_hist\"") != NULL);
    /* JSON cluster seed-rejoin-failures histogram
     * (1.45.0): members 3 (canned table, self excluded),
     * no per-seed entries in this mode so raw hist
     * [3,0,0,0,0,0] (no streak anywhere), _hist key
     * matching the backoff sibling, before
     * seed_last_rejoin_age_ms_hist. */
    CHECK(strstr(reply, "\"seed_rejoin_failures_hist\":{\"members\":3,\"hist\":[3,0,0,0,0,0]},\"seed_last_rejoin_age_ms_hist\"") != NULL);
    /* JSON cluster seed-last-rejoin-age histogram
     * (1.50.0): no per-seed entries in this mode, so no
     * member has a last attempt to age -- members 0,
     * all-zero hist (excluded, never age 0), _age_ms_hist
     * key because plain seed_last_rejoin_ms is the
     * per-seed object, before
     * seed_rejoin_next_due_in_ms_hist. */
    CHECK(strstr(reply, "\"seed_last_rejoin_age_ms_hist\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"seed_rejoin_next_due_in_ms_hist\"") != NULL);
    /* JSON cluster seed-rejoin next-due-in histogram
     * (1.56.0): no per-seed entries in this mode, so no
     * member awaits a retry -- members 0, all-zero hist
     * (excluded, never due-now 0), _in_ms_hist key
     * because plain seed_rejoin_next_due_ms is the
     * per-seed object, before rtt_mean_ms. */
    CHECK(strstr(reply, "\"seed_rejoin_next_due_in_ms_hist\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"rtt_mean_ms\"") != NULL);
    /* JSON cluster RTT-mean histogram (1.36.0): members 2
     * (canned means 2 / 0; self/never-answered excluded), raw
     * hist, before phi. */
    CHECK(strstr(reply, "\"rtt_mean_ms\":{\"members\":2,\"hist\":[1,1,0,0,0,0]},\"phi\"") != NULL);
    /* JSON cluster probe-rate histogram (1.34.0): members 3
     * (live 0.80 / 0.20, DEAD 0.00; self excluded), raw hist,
     * before suspect_age_ms. */
    CHECK(strstr(reply, "\"probe_rate\":{\"members\":3,\"hist\":[2,0,1,0,0,0]},\"suspect_age_ms\"") != NULL);
    /* JSON cluster suspect-age histogram (1.33.0): members 0,
     * all-zero hist, before last_seen_age_ms. */
    CHECK(strstr(reply, "\"suspect_age_ms\":{\"members\":0,\"hist\":[0,0,0,0,0,0]},\"last_seen_age_ms\"") != NULL);
    /* JSON cluster last-seen-age histogram (1.32.0): members 2
     * (self/never-heard excluded), buckets summing to 2, before
     * last_gossip_age_ms. */
    {
        const char *ls = strstr(reply, "\"last_seen_age_ms\":{\"members\":2,\"hist\":[");
        CHECK(ls != NULL);
        long long b0,b1,b2,b3,b4,b5;
        CHECK(ls && sscanf(strchr(ls, '['), "[%lld,%lld,%lld,%lld,%lld,%lld]",
                           &b0,&b1,&b2,&b3,&b4,&b5) == 6);
        CHECK(b0+b1+b2+b3+b4+b5 == 2);
    }
    /* JSON cluster last-gossip-age histogram (1.31.0): members 2
     * (self/never-heard excluded), buckets summing to 2. */
    {
        const char *lg = strstr(reply, "\"last_gossip_age_ms\":{\"members\":2,\"hist\":[");
        CHECK(lg != NULL);
        long long b0,b1,b2,b3,b4,b5;
        CHECK(lg && sscanf(strchr(lg, '['), "[%lld,%lld,%lld,%lld,%lld,%lld]",
                           &b0,&b1,&b2,&b3,&b4,&b5) == 6);
        CHECK(b0+b1+b2+b3+b4+b5 == 2);
    }
    /* No peer file: the peer-file gauges are absent entirely, not
     * zero — an absent metric is how Prometheus says "not
     * applicable" — while the rest of the exposition is unchanged. */
    g_peerfile_mode = 1;
    {
        char preply[16384]; /* 1.57.0 gauge pushed exposition past 8 KB */
        CHECK(send_cmd(18991, "PROMETHEUS\n", preply, sizeof preply) > 0);
        CHECK(strstr(preply, "pulse_peer_file_") == NULL);
        CHECK(strstr(preply, "pulse_suspected_total 2\n") != NULL);
        CHECK(strstr(preply, "pulse_members_total 4\n") != NULL);
    }
    g_peerfile_mode = 0;
    /* With no samples at all the latency means and maxima are 0
     * and the histogram is all zeros with _sum 0 and _count 0. */
    g_metrics_mode = 0;
    {
        char preply[16384]; /* 1.57.0 gauge pushed exposition past 8 KB */
        CHECK(send_cmd(18991, "PROMETHEUS\n", preply, sizeof preply) > 0);
        CHECK(strstr(preply, "pulse_detect_latency_ms_mean 0\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_max 0\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_samples 0\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_detect_latency_ms_count 0\n") != NULL);
        /* Probe-RTT histogram (0.48.0): no probe answered yet, so
         * the gauges are 0 and the histogram is all zeros. */
        CHECK(strstr(preply, "pulse_probe_rtt_ms_mean 0\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_max 0\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_samples 0\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_probe_rtt_ms_count 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspect_to_dead_ms_count 0\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_bucket{le=\"+Inf\"} 0\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_sum 0\n") != NULL);
        CHECK(strstr(preply, "pulse_refute_latency_ms_count 0\n") != NULL);
        CHECK(strstr(preply, "pulse_suspected_total 0\n") != NULL);
    }

    /* WATCH (0.29.0): the stream starts with OK, a SNAPSHOT of the
     * canned table in the PEERS shape, and END — then live events
     * recorded after connecting arrive as EVENT lines, in order,
     * with 1-based sequence numbers. While the WATCH is open, a
     * one-shot command on another connection still answers: the
     * stream does not starve the control plane. */
    pulse_event_log_init(&g_watch_log, PULSE_EVENT_LOG_CAP);
    /* Snapshot phi (1.17.0): phi mode on for this first stream, so
     * the canned seed peer (heartbeat history, phi capped) carries
     * phi= and the peer-file peer (no history) does not. */
    g_phi_mode = 1;
    /* Adaptive on for this stream (1.73.0): every non-self
     * SNAPSHOT line trails its live effective threshold --
     * the 5.50 floor, since no canned peer learned an
     * envelope above it (the peer-file peer has no history
     * at all and still carries the floor, like JSON) --
     * and self carries none. */
    g_phi_adaptive = 1;
    g_metrics_mode = 2;
    g_hooks.watch_next = watch_next_hook;
    g_hooks.watch_latest_seq = watch_latest_seq_hook;
    g_hooks.watch_oldest_seq = watch_oldest_seq_hook;
    int wfd = watch_connect(18991);
    CHECK(wfd >= 0);
    if (wfd >= 0) {
        const char *wcmd = "WATCH\n";
        CHECK(send(wfd, wcmd, strlen(wcmd), 0) == (ssize_t)strlen(wcmd));
        char wbuf[4096];
        size_t wlen = 0;
        wbuf[0] = '\0';
        CHECK(watch_read_until(wfd, wbuf, sizeof wbuf, &wlen,
                               "END seed_rejoin_pending=1"
                               " phi_envelope_headroom_margin_cluster="
                               "1 1 2 0.5000\n",
                               3000));
        /* Pending seed retries on the WATCH header (1.62.0):
         * canned metrics mode 2 has one seed backing off, so
         * the header trails the same 1 STATUS/JSON carry,
         * before the SNAPSHOT lines. Cluster time at margin
         * (1.90.0) trails the count on the header and read
         * fresh on the snapshot END (the needle above): the
         * one sampled canned window (1 of 2 at the margin)
         * aggregated -- exactly twice in the bracket, never
         * on a SNAPSHOT line. */
        CHECK(strncmp(wbuf, "OK watching seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n",
                      84) == 0);
        {
            int ncluster = 0;
            const char *scan = wbuf;
            while ((scan = strstr(
                        scan,
                        " phi_envelope_headroom_margin_cluster="))
                   != NULL) {
                ncluster++;
                scan++;
            }
            CHECK(ncluster == 2);
        }
        /* Snapshot END trailer (1.69.0): the bracket closes
         * with the same canned 1, read fresh -- the needle
         * above already waited for the whole line. */
        CHECK(strstr(wbuf, "SNAPSHOT 127.0.0.1:17999 1 ALIVE - self\n") != NULL);
        CHECK(strstr(wbuf, "SNAPSHOT 127.0.0.1:17901 1 ALIVE ") != NULL);
        /* Snapshot counters (1.15.0, RTT/detect 1.16.0,
         * phi/probe-rate 1.17.0, per-kind traffic 1.18.0,
         * suspect-age/histories 1.19.0, last-gossip age
         * 1.20.0, member metadata 1.21.0): the
         * canned seed peer carries its live phi (capped 30.00),
         * probe counts, window probe_rate 0.80, mean-RTT, flap,
         * traffic totals, RTT histogram, probe-rate history
         * (latest/min/samples), last-gossip age, last/worst RTT,
         * detection-latency and suspect-to-dead (last and
         * mean/max/samples), phi history (latest/max/samples),
         * per-kind traffic arrays, indirect
         * and relay counts after the source, in EVENT-log order;
         * the peer-file peer carries probes, its zero RTT (a real
         * answered sub-millisecond probe, not a fabricated zero)
         * plus its relay-less/dropped-only groups, and no traffic
         * or detect fields (never exchanged a datagram or been
         * suspected here); self (checked above) and groups with
         * nothing to report (seed_rejoins) carry none. */
        CHECK(strstr(wbuf, " seed phi=30.00"
                           " probes_sent=5 probes_answered=4"
                           " probe_rate=0.80 rtt_mean_ms=2"
                           " flaps_10m=2 flap_count=2"
                           " traffic_sent=120 traffic_recv=118"
                           " rtt_hist=[2,1,1,0,0]"
                           " probe_rate_hist=0.80 0.80 2"
                           " probe_rate_hist_buckets=[0,0,1,0,1,0]"
                           " last_gossip_ms=") != NULL);
        /* Last-gossip age (1.20.0): the canned seed and peer-file
         * peers were heard gossiping from just now, so each
         * carries a small live age after probe_rate_hist and
         * before rtt_ms; self and the never-heard DEAD member
         * carry none — exactly two in the snapshot. The age is
         * parsed, not exact-matched, since it moves with time. */
        {
            const char *g1 = strstr(wbuf, " probe_rate_hist=0.80 0.80 2"
                                          " probe_rate_hist_buckets=[0,0,1,0,1,0]"
                                          " last_gossip_ms=");
            CHECK(g1 != NULL);
            if (g1) {
                const char *num = g1 + strlen(" probe_rate_hist=0.80"
                                              " 0.80 2"
                                              " probe_rate_hist_buckets=[0,0,1,0,1,0]"
                                              " last_gossip_ms=");
                char *end = NULL;
                long age = strtol(num, &end, 10);
                CHECK(end != num && age >= 0 && age < 10000);
                CHECK(end && strncmp(end, " rtt_ms=3 rtt_max_ms=7"
                                          " detect_ms=203", 36) == 0);
            }
            const char *g2 = strstr(wbuf, " probe_rate_hist=0.20 0.20 2"
                                          " probe_rate_hist_buckets=[2,0,0,0,0,0]"
                                          " last_gossip_ms=");
            CHECK(g2 != NULL);
            if (g2) {
                const char *num = g2 + strlen(" probe_rate_hist=0.20"
                                              " 0.20 2"
                                              " probe_rate_hist_buckets=[2,0,0,0,0,0]"
                                              " last_gossip_ms=");
                char *end = NULL;
                long age = strtol(num, &end, 10);
                CHECK(end != num && age >= 0 && age < 10000);
                CHECK(end && strncmp(end, " rtt_ms=0 rtt_max_ms=0",
                                     22) == 0);
            }
            int ngossip = 0;
            const char *scan = wbuf;
            while ((scan = strstr(scan, " last_gossip_ms=")) != NULL) {
                ngossip++;
                scan++;
            }
            CHECK(ngossip == 2);
        }
        CHECK(strstr(wbuf, " rtt_ms=3 rtt_max_ms=7"
                           " detect_ms=203 suspect_dead_ms=301"
                           " detect_mean_ms=225 detect_max_ms=300"
                           " detect_samples=2"
                           " detect_hist=[0,1,1,0,0]"
                           " suspect_dead_mean_ms=301"
                           " suspect_dead_max_ms=302"
                           " suspect_dead_samples=2"
                           " suspect_dead_hist=[0,0,2,0,0]"
                           " refute_ms=120 refute_mean_ms=210"
                           " refute_max_ms=300 refute_samples=2"
                           " refute_hist=[0,1,1,0,0]"
                           " phi_hist=0.80 0.80 3"
                           " phi_hist_buckets=[2,1,0,0,0,0]"
                           " traffic_sent_kinds=[40,30,2,1,25,22]"
                           " traffic_recv_kinds=[38,28,1,1,24,26]"
                           " phi_hist_list=[[") != NULL);
        /* Phi-history list (1.22.0): exactly one in the
         * snapshot — the seed peer's three samples ending
         * at the 0.80 latest,
         * oldest first, between the traffic kinds and the
         * probe-rate-history list; the peer-file peer (no
         * heartbeat history), the DEAD peer and self carry
         * none. */
        {
            int nlist = 0;
            const char *scan = wbuf;
            while ((scan = strstr(scan, " phi_hist_list=")) != NULL) {
                nlist++;
                scan++;
            }
            CHECK(nlist == 1);
            const char *lp = strstr(wbuf, " phi_hist_list=[[");
            CHECK(lp != NULL);
            if (lp) {
                const char *close = strstr(lp, "]] probe_rate_hist_list=[[");
                CHECK(close != NULL);
                int npairs = close ? 1 : 0;
                for (const char *q = lp; close && q < close; q++)
                    if (strncmp(q, "],[", 3) == 0) npairs++;
                CHECK(npairs == 3);
                CHECK(close && close >= lp + 6 &&
                      strncmp(close - 5, ",0.80", 5) == 0);
            }
        }
        /* Probe-rate-history list (1.23.0): exactly three in
         * the snapshot — the seed peer's two 0.80 samples
         * between its phi-history list and its metadata, the
         * peer-file peer's two 0.20 samples, and the DEAD
         * peer's one frozen 0.00 sample before its metadata;
         * self carries none. */
        {
            int nlist = 0;
            const char *scan = wbuf;
            while ((scan = strstr(scan, " probe_rate_hist_list=")) != NULL) {
                nlist++;
                scan++;
            }
            CHECK(nlist == 3);
            const char *lp = strstr(wbuf, " probe_rate_hist_list=[[");
            CHECK(lp != NULL);
            if (lp) {
                const char *close = strstr(lp, "]] meta=role=worker,"
                                               "zone=us-east-1");
                CHECK(close != NULL);
                int npairs = close ? 1 : 0;
                for (const char *q = lp; close && q < close; q++)
                    if (strncmp(q, "],[", 3) == 0) npairs++;
                CHECK(npairs == 2);
                CHECK(close && close >= lp + 6 &&
                      strncmp(close - 5, ",0.80", 5) == 0);
            }
            CHECK(strstr(wbuf, ",0.20]] indirect_requested=0") != NULL);
            CHECK(strstr(wbuf, ",0.00]] meta=role=api"
                               " phi_threshold_effective=5.50\n")
                  != NULL);
        }
        CHECK(strstr(wbuf, " meta=role=worker,zone=us-east-1"
                           " indirect_requested=6 indirect_answered=2"
                           " indirect_unanswered=1 indirect_relayless=0"
                           " relay_forwarded=4 relay_expired=1"
                           " relay_dropped=2"
                           " seed_rejoins=3"
                           " seed_rejoin_failures=2"
                           " seed_rejoin_backoff_ms=20000"
                           " seed_last_rejoin_ms=1700000100000"
                           " seed_last_rejoin_age_ms=")
               != NULL);
        /* Next-due (1.54.0) right after the age: canned
         * last attempt 1700000100000 plus the 20000 wait,
         * then the live countdown (1.58.0) after it: the
         * canned deadline is in 2023, long past, so the
         * pending retry's countdown clamps to exactly 0
         * -- due now, not absent. */
        /* Threshold-history summary (1.80.0) trails the
         * live bar on the sampled seed peer: bars 5.50
         * then 7.50, latest/max 7.50 over 2 samples,
         * buckets [0,0,1,1,0,0]; exactly one snapshot
         * line carries it (peer-file/DEAD unsampled,
         * self none). */
        {
            const char *snap_hist = strstr(
                wbuf, " seed_rejoin_next_due_ms=1700000120000"
                      " seed_rejoin_next_due_in_ms=0"
                      " phi_threshold_effective=5.50"
                      " phi_threshold_effective_hist=7.50 7.50 2"
                      " phi_threshold_effective_hist_buckets="
                      "[0,0,1,1,0,0]"
                      " phi_threshold_effective_hist_list=[[");
            CHECK(snap_hist != NULL);
            /* Pairs oldest first (1.81.0): 5.50 then 7.50;
             * ages are start-relative. Headroom-history
             * summary (1.84.0) trails the list: headrooms
             * 5.50 then 2.00, latest and min 2.00 over 2
             * samples, buckets [1,0,0,1,0,0]; the
             * headroom list (1.85.0) trails the summary
             * buckets, pairs oldest first; the time at
             * margin (1.88.0) trails the list and closes
             * the line: 1 of 2 samples at the margin,
             * share 0.5000. */
            CHECK(snap_hist &&
                  strstr(snap_hist, ",5.50],[") != NULL &&
                  strstr(snap_hist, ",7.50]]"
                         " phi_envelope_headroom_hist=2.00 2.00 2"
                         " phi_envelope_headroom_hist_buckets="
                         "[1,0,0,1,0,0]"
                         " phi_envelope_headroom_hist_list=[[")
                      != NULL);
            CHECK(snap_hist &&
                  strstr(snap_hist, ",5.50],[") != NULL &&
                  strstr(snap_hist,
                         ",2.00]]"
                         " phi_envelope_headroom_margin=1 0.5000\n")
                      != NULL);
            {
                int nhhist = 0;
                const char *hscan = wbuf;
                while ((hscan = strstr(hscan,
                           " phi_envelope_headroom_hist="))
                       != NULL) {
                    nhhist++;
                    hscan++;
                }
                /* Only the sampled seed peer; peer-file/DEAD
                 * unsampled, self none. */
                CHECK(nhhist == 1);
                int nhlist = 0;
                const char *hlscan = wbuf;
                while ((hlscan = strstr(hlscan,
                           " phi_envelope_headroom_hist_list="))
                       != NULL) {
                    nhlist++;
                    hlscan++;
                }
                CHECK(nhlist == 1);
                int nmargin = 0;
                const char *mscan = wbuf;
                while ((mscan = strstr(mscan,
                           " phi_envelope_headroom_margin="))
                       != NULL) {
                    nmargin++;
                    mscan++;
                }
                CHECK(nmargin == 1);
            }
            int nlist = 0;
            const char *scan = wbuf;
            while ((scan = strstr(
                        scan,
                        " phi_threshold_effective_hist_list=["))
                   != NULL) {
                nlist++;
                scan++;
            }
            CHECK(nlist == 1);
        }
        {
            int nhist = 0;
            const char *scan = wbuf;
            while ((scan = strstr(scan,
                       " phi_threshold_effective_hist=")) != NULL) {
                nhist++;
                scan++;
            }
            CHECK(nhist == 1);
        }
        {
            int neff = 0;
            const char *scan = wbuf;
            while ((scan = strstr(scan,
                       " phi_threshold_effective=")) != NULL) {
                neff++;
                scan++;
            }
            /* Seed, peer-file and DEAD peers; not self. */
            CHECK(neff == 3);
        }
        CHECK(strstr(wbuf, "SNAPSHOT 127.0.0.1:17903 2 ALIVE ") != NULL);
        /* No phi history, so no phi= despite phi mode on; its
         * window rate is the canned low 0.20. */
        CHECK(strstr(wbuf, " peer-file probes_sent=2 probes_answered=1"
                           " probe_rate=0.20"
                           " rtt_mean_ms=0 rtt_hist=[1,0,0,0,0]"
                           " probe_rate_hist=0.20 0.20 2"
                           " probe_rate_hist_buckets=[2,0,0,0,0,0]"
                           " last_gossip_ms=") != NULL);
        CHECK(strstr(wbuf, " indirect_requested=0 indirect_answered=0"
                           " indirect_unanswered=0 indirect_relayless=3"
                           " relay_forwarded=0 relay_expired=0"
                           " relay_dropped=5"
                           " phi_threshold_effective=5.50\n")
               != NULL);
        /* The peer-file peer exchanged no datagram, so exactly
         * one member (the seed peer) carries traffic fields. */
        CHECK(strstr(wbuf, "traffic_sent_kinds=[40,30,2,1,25,22]")
              != NULL);
        /* Seed-rejoin failures (1.47.0), backoff (1.48.0),
         * last-rejoin time (1.49.0), last-rejoin age
         * (1.52.0), next-due time (1.54.0) and countdown
         * (1.58.0): exactly one snapshot line (the
         * re-joined seed peer) carries the streak, the
         * wait, the time, the live age, the due time and
         * the countdown, right after its count; self, the
         * peer-file peer and the DEAD peer carry none of
         * the seven fields. The canned timestamp is in
         * 2023, so the live age is large and positive,
         * never a fabricated zero. */
        {
            int nfail = 0, nback = 0, nlast = 0, nage = 0, ndue = 0,
                nuntil = 0;
            const char *scan = wbuf;
            while ((scan = strstr(scan,
                                  " seed_rejoin_failures=")) != NULL) {
                nfail++;
                scan++;
            }
            scan = wbuf;
            while ((scan = strstr(scan,
                                  " seed_rejoin_backoff_ms=")) != NULL) {
                nback++;
                scan++;
            }
            scan = wbuf;
            while ((scan = strstr(scan,
                                  " seed_last_rejoin_ms=")) != NULL) {
                nlast++;
                scan++;
            }
            scan = wbuf;
            while ((scan = strstr(scan,
                                  " seed_last_rejoin_age_ms="))
                   != NULL) {
                nage++;
                scan++;
            }
            scan = wbuf;
            while ((scan = strstr(scan,
                                  " seed_rejoin_next_due_ms="))
                   != NULL) {
                ndue++;
                scan++;
            }
            scan = wbuf;
            while ((scan = strstr(scan,
                                  " seed_rejoin_next_due_in_ms="))
                   != NULL) {
                nuntil++;
                scan++;
            }
            CHECK(nfail == 1);
            CHECK(nback == 1);
            CHECK(nlast == 1);
            CHECK(nage == 1);
            CHECK(ndue == 1);
            CHECK(nuntil == 1);
            {
                const char *age_at =
                    strstr(wbuf, " seed_last_rejoin_age_ms=");
                long long age = -1;
                CHECK(age_at != NULL &&
                      sscanf(age_at + 25, "%lld", &age) == 1 &&
                      age > 0);
            }
        }
        /* Member metadata (1.21.0): exactly the seed peer and
         * the DEAD peer carry meta= in the snapshot; self and
         * the peer-file peer, with no annotations, carry none
         * — never a fabricated empty field. */
        {
            int nmeta = 0;
            const char *scan = wbuf;
            while ((scan = strstr(scan, " meta=")) != NULL) {
                nmeta++;
                scan++;
            }
            CHECK(nmeta == 2);
            CHECK(strstr(wbuf, " meta=role=api"
                               " phi_threshold_effective=5.50\n")
                  != NULL);
        }
        /* Per-member seed fields in JSON (1.55.0, countdown
         * 1.58.0): mode 2's canned re-joined seed (17901)
         * carries numbers on its member object -- count 3,
         * streak 2, wait 20000, last attempt, a large live
         * age, due 1700000120000 and a countdown clamped
         * to 0, the canned deadline long past -- and the
         * other three members (self, peer-file, DEAD)
         * carry all seven as null. */
        CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
        {
            const char *seed_at = strstr(reply,
                "\"seed_rejoins\":3,"
                "\"seed_rejoin_failures\":2,"
                "\"seed_rejoin_backoff_ms\":20000,"
                "\"seed_last_rejoin_ms\":1700000100000,"
                "\"seed_last_rejoin_age_ms\":");
            CHECK(seed_at != NULL);
            if (seed_at) {
                long long seed_age = -1;
                const char *num = strstr(seed_at,
                    "\"seed_last_rejoin_age_ms\":");
                CHECK(num != NULL &&
                      sscanf(num + 26, "%lld", &seed_age) == 1 &&
                      seed_age > 0);
                CHECK(strstr(seed_at,
                    ",\"seed_rejoin_next_due_ms\":"
                    "1700000120000,"
                    "\"seed_rejoin_next_due_in_ms\":0}")
                      != NULL);
            }
            int nnull = 0;
            const char *scan = reply;
            while ((scan = strstr(scan,
                       "\"seed_rejoins\":null,")) != NULL) {
                nnull++;
                scan++;
            }
            CHECK(nnull == 3);
        }
        /* MEMBERS still answers while the WATCH is open. */
        CHECK(send_cmd(18991, "MEMBERS\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply, "MEMBER 127.0.0.1:17999 1 ALIVE") != NULL);
        /* Events recorded after the snapshot stream live. */
        pulse_event_record_phi_envelope_headroom_margin_cluster(
            &g_watch_log, PULSE_EVENT_JOINED, "127.0.0.1:17901",
            1, 1700000000, -1, -1, -1, -1, -1, -1, -1, -1, -1,
            -1, -1, NULL, -1, -1, -1, -1, -1, -1, -1, -1, -1,
            -1, -1, NULL, NULL, NULL, NULL, -1, -1, -1, -1,
            -1, -1, -1, NULL, NULL, 0, -1, -1, -1, -1, -1,
            -1, -1, 3, NULL, NULL, -1, -1, -1, -1, -1, NULL,
            NULL, NULL, NULL, NULL, 2, 15000,
            1700000300000LL, 40000, 1700000315000LL, 5000,
            7.25, 7.25, 7.25, 2,
            (int64_t[]){0, 0, 1, 1, 0, 0},
            (int64_t[]){1000, 2000}, (double[]){5.50, 7.25},
            2, 2.00, 2.00, 2, (int64_t[]){1, 0, 0, 1, 0, 0},
            (int64_t[]){1000, 2000}, (double[]){5.50, 2.00},
            2, 1, 0.5, 1, 1, 2, 0.5, 1);
        pulse_event_record(&g_watch_log, PULSE_EVENT_SUSPECTED,
                           "127.0.0.1:17903", 2, 1700000001);
        CHECK(watch_read_until(wfd, wbuf, sizeof wbuf, &wlen,
                               "EVENT 1 JOINED 127.0.0.1:17901 1 1700000000"
                               " seed_rejoins=3"
                               " seed_rejoin_failures=2"
                               " seed_rejoin_backoff_ms=15000"
                               " seed_last_rejoin_ms=1700000300000"
                               " seed_last_rejoin_age_ms=40000"
                               " seed_rejoin_next_due_ms=1700000315000"
                               " seed_rejoin_next_due_in_ms=5000"
                               " phi_threshold_effective=7.25"
                               " phi_threshold_effective_hist=7.25 7.25 2"
                               " phi_threshold_effective_hist_buckets="
                               "[0,0,1,1,0,0]"
                               " phi_threshold_effective_hist_list="
                               "[[1000,5.50],[2000,7.25]]"
                               " phi_envelope_headroom_hist=2.00 2.00 2"
                               " phi_envelope_headroom_hist_buckets="
                               "[1,0,0,1,0,0]"
                               " phi_envelope_headroom_hist_list="
                               "[[1000,5.50],[2000,2.00]]"
                               " phi_envelope_headroom_margin=1 0.5000"
                               " phi_envelope_headroom_margin_cluster="
                               "1 1 2 0.5000"
                               " seed_rejoin_pending=1\n",
                               3000));
        CHECK(watch_read_until(wfd, wbuf, sizeof wbuf, &wlen,
                               "EVENT 2 SUSPECTED 127.0.0.1:17903 2 1700000001\n",
                               3000));
        close(wfd);
        g_phi_mode = 0;
        g_phi_adaptive = 0;
        g_metrics_mode = 0;
    }

    /* WATCH subscriber count (0.33.0): METRICS and JSON report how
     * many WATCH streams are connected right now and how many
     * sessions the node has served since startup. The wfd stream
     * above was session 1; this one is session 2, so the counts
     * are subscribers=1 sessions=2 while it is open — the poll
     * waits for the closed wfd thread to drop out of the count
     * first (up to a second after its client closed). A second
     * stream takes it to subscribers=2 sessions=3, closing the
     * second drops it back to 1, and closing the first leaves 0
     * with the session count still at 3: sessions only ever grow.
     * A WATCH refused up front (bad filter, checked below) never
     * becomes a session, so it counts in neither number. */
    int sfd = watch_connect(18991);
    CHECK(sfd >= 0);
    if (sfd >= 0) {
        const char *scmd = "WATCH\n";
        CHECK(send(sfd, scmd, strlen(scmd), 0) == (ssize_t)strlen(scmd));
        char sbuf[4096];
        size_t slen = 0;
        sbuf[0] = '\0';
        CHECK(watch_read_until(sfd, sbuf, sizeof sbuf, &slen, "END seed_rejoin_pending=0\n",
                               3000));
        /* Header pending count (1.62.0), empty metrics: a real
         * 0, always present, not dropped; the snapshot END
         * trailer (1.69.0) carries the same 0 (needle above). */
        CHECK(strncmp(sbuf, "OK watching seed_rejoin_pending=0\n",
                      34) == 0);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=1 watch_sessions=2", 5000));
        CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply,
                     "\"watch\":{\"subscribers\":1,\"sessions\":2,"
                     "\"delivered\":2,\"filtered\":0,\"dropped\":0,"
                     "\"paused\":0,\"event_log_cap\":128,"
                     "\"streams\":[{\"session\":2,\"delivered\":0,"
                     "\"filtered\":0,\"dropped\":0,"
                     "\"paused\":false}]}") != NULL);
        int tfd = watch_connect(18991);
        CHECK(tfd >= 0);
        if (tfd >= 0) {
            const char *tcmd = "WATCH\n";
            CHECK(send(tfd, tcmd, strlen(tcmd), 0) ==
                  (ssize_t)strlen(tcmd));
            char tbuf[4096];
            size_t tlen = 0;
            tbuf[0] = '\0';
            CHECK(watch_read_until(tfd, tbuf, sizeof tbuf, &tlen,
                                   "END seed_rejoin_pending=0\n", 3000));
            CHECK(metrics_wait_contains(
                18991, "watch_subscribers=2 watch_sessions=3", 5000));
            close(tfd);
            CHECK(metrics_wait_contains(
                18991, "watch_subscribers=1 watch_sessions=3", 5000));
        }
        close(sfd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=3", 5000));
        CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply,
                     "\"watch\":{\"subscribers\":0,\"sessions\":3,"
                     "\"delivered\":2,\"filtered\":0,\"dropped\":0,"
                     "\"paused\":0,\"event_log_cap\":128,"
                     "\"streams\":[]}") != NULL);
    }

    /* WATCH filter (0.30.0): a type list, an id list, or both narrows
     * the stream server-side, and the snapshot is narrowed by the id
     * list too. A filtered-out event still consumes its sequence
     * number, so the numbers the client sees jump. The log already
     * holds seqs 1-2, so the events below are 3-6. */
    int ffd = watch_connect(18991);
    CHECK(ffd >= 0);
    if (ffd >= 0) {
        const char *fcmd = "WATCH JOINED 127.0.0.1:17901\n";
        CHECK(send(ffd, fcmd, strlen(fcmd), 0) == (ssize_t)strlen(fcmd));
        char fbuf[4096];
        size_t flen = 0;
        fbuf[0] = '\0';
        CHECK(watch_read_until(ffd, fbuf, sizeof fbuf, &flen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(fbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        /* The snapshot holds only the filtered peer. */
        CHECK(strstr(fbuf, "SNAPSHOT 127.0.0.1:17901 1 ALIVE ") != NULL);
        CHECK(strstr(fbuf, "SNAPSHOT 127.0.0.1:17903") == NULL);
        CHECK(strstr(fbuf, "SNAPSHOT 127.0.0.1:17999") == NULL);
        /* Only JOINED for 17901 arrives: SUSPECTED for 17901 fails
         * the type filter, JOINED for 17903 fails the id filter,
         * and DEAD for 17901 fails the type filter. */
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17901", 1, 1700000010);
        pulse_event_record(&g_watch_log, PULSE_EVENT_SUSPECTED,
                           "127.0.0.1:17901", 1, 1700000011);
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17903", 2, 1700000012);
        pulse_event_record(&g_watch_log, PULSE_EVENT_DEAD,
                           "127.0.0.1:17901", 1, 1700000013);
        CHECK(watch_read_until(ffd, fbuf, sizeof fbuf, &flen,
                               "EVENT 3 JOINED 127.0.0.1:17901 1 1700000010\n",
                               3000));
        /* Drain anything else the stream would send: the buffered
         * events are processed at once, so a 1.5 s read for a line
         * that never arrives leaves the buffer settled. */
        CHECK(watch_read_until(ffd, fbuf, sizeof fbuf, &flen,
                               "EVENT 999", 1500) == 0);
        CHECK(strstr(fbuf, "EVENT 4 SUSPECTED") == NULL);
        CHECK(strstr(fbuf, "EVENT 5 JOINED 127.0.0.1:17903") == NULL);
        CHECK(strstr(fbuf, "EVENT 6 DEAD") == NULL);
        close(ffd);
    }

    /* WATCH replay / resume (0.31.0): FROM <seq> replays the
     * buffered events from that seq, in order, after the snapshot
     * and END — and live events recorded after the replay keep
     * streaming on the same connection. The log is NOT
     * re-initialised here: the wfd/ffd blocks above already left
     * seqs 1-6 in it, so three more events are recorded (seqs
     * 7-9) and a FROM 8 replays seqs 8-9 but not 7. Re-initialising
     * the log would be wrong: the earlier WATCH threads may still
     * be inside pulse_event_wait on it (they exit within a second
     * of their client closing, and nothing waits for them), so
     * resetting its mutex/condvar under them is undefined
     * behaviour that wedges a waiter and strands the log lock. */
    pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                       "127.0.0.1:17901", 1, 1700000100);
    pulse_event_record(&g_watch_log, PULSE_EVENT_SUSPECTED,
                       "127.0.0.1:17903", 2, 1700000101);
    pulse_event_record(&g_watch_log, PULSE_EVENT_DEAD,
                       "127.0.0.1:17901", 1, 1700000102);
    int rfd = watch_connect(18991);
    CHECK(rfd >= 0);
    if (rfd >= 0) {
        const char *rcmd = "WATCH FROM 8\n";
        CHECK(send(rfd, rcmd, strlen(rcmd), 0) == (ssize_t)strlen(rcmd));
        char rbuf[4096];
        size_t rlen = 0;
        rbuf[0] = '\0';
        CHECK(watch_read_until(rfd, rbuf, sizeof rbuf, &rlen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(rbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(watch_read_until(rfd, rbuf, sizeof rbuf, &rlen,
                               "EVENT 8 SUSPECTED 127.0.0.1:17903 2 1700000101\n",
                               3000));
        CHECK(watch_read_until(rfd, rbuf, sizeof rbuf, &rlen,
                               "EVENT 9 DEAD 127.0.0.1:17901 1 1700000102\n",
                               3000));
        CHECK(strstr(rbuf, "EVENT 7 ") == NULL);
        /* Live events after the replay keep streaming. */
        pulse_event_record(&g_watch_log, PULSE_EVENT_REVIVED,
                           "127.0.0.1:17901", 1, 1700000103);
        CHECK(watch_read_until(rfd, rbuf, sizeof rbuf, &rlen,
                               "EVENT 10 REVIVED 127.0.0.1:17901 1 1700000103\n",
                               3000));
        close(rfd);
    }

    /* FROM with a filter: the replay is filtered exactly like the
     * live stream — only JOINED for 17901 arrives, and the
     * filtered-out seqs are still consumed, so the numbers jump. */
    int pfd = watch_connect(18991);
    CHECK(pfd >= 0);
    if (pfd >= 0) {
        const char *pcmd = "WATCH FROM 7 JOINED 127.0.0.1:17901\n";
        CHECK(send(pfd, pcmd, strlen(pcmd), 0) == (ssize_t)strlen(pcmd));
        char pbuf[4096];
        size_t plen = 0;
        pbuf[0] = '\0';
        CHECK(watch_read_until(pfd, pbuf, sizeof pbuf, &plen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(pbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(watch_read_until(pfd, pbuf, sizeof pbuf, &plen,
                               "EVENT 7 JOINED 127.0.0.1:17901 1 1700000100\n",
                               3000));
        CHECK(watch_read_until(pfd, pbuf, sizeof pbuf, &plen,
                               "EVENT 999", 1500) == 0);
        CHECK(strstr(pbuf, "EVENT 8 SUSPECTED") == NULL);
        CHECK(strstr(pbuf, "EVENT 9 DEAD") == NULL);
        CHECK(strstr(pbuf, "EVENT 10 REVIVED") == NULL);
        close(pfd);
    }

    /* The gap (0.31.0): 130 more events push the oldest held seq
     * from 1 to 13 (10 + 130 = 140 recorded, the ring holds the
     * last 128), so a FROM 2 has been evicted — the stream signals
     * "GAP 2 13" and replays from seq 13 instead of dropping the
     * connection. FROM 0 replays from the oldest with no GAP
     * line, and a FROM past the latest (9999) starts live: the
     * next recorded event arrives as seq 141 and nothing is
     * replayed. Pending seed retries on the GAP line (1.64.0):
     * canned metrics mode 2 has one seed backing off, so the
     * header and the GAP line both trail seed_rejoin_pending=1,
     * read fresh at GAP time. Cluster time at margin on the
     * GAP line (1.92.0): adaptive on for this stream, so the
     * header, the snapshot END and the GAP line all trail the
     * one sampled canned window aggregated (1 member, 1 of 2
     * at the margin), the GAP reading read fresh at GAP time
     * after the pending count. Modes restored after. */
    for (int i = 0; i < 130; i++)
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17901", 1, 1700000200 + i);
    g_phi_mode = 1;
    g_phi_adaptive = 1;
    g_metrics_mode = 2;
    int gfd = watch_connect(18991);
    CHECK(gfd >= 0);
    if (gfd >= 0) {
        const char *gcmd = "WATCH FROM 2\n";
        CHECK(send(gfd, gcmd, strlen(gcmd), 0) == (ssize_t)strlen(gcmd));
        char gbuf[8192];
        size_t glen = 0;
        gbuf[0] = '\0';
        CHECK(watch_read_until(gfd, gbuf, sizeof gbuf, &glen,
                               "END seed_rejoin_pending=1"
                               " phi_envelope_headroom_margin_cluster="
                               "1 1 2 0.5000\n",
                               3000));
        CHECK(strncmp(gbuf, "OK watching seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n",
                      84) == 0);
        CHECK(watch_read_until(gfd, gbuf, sizeof gbuf, &glen,
                               "GAP 2 13 seed_rejoin_pending=1"
                               " phi_envelope_headroom_margin_cluster="
                               "1 1 2 0.5000\n",
                               3000));
        CHECK(watch_read_until(gfd, gbuf, sizeof gbuf, &glen,
                               "EVENT 13 JOINED 127.0.0.1:17901 1 1700000202\n",
                               3000));
        CHECK(strstr(gbuf, "EVENT 2 ") == NULL);
        CHECK(strstr(gbuf, "EVENT 12 ") == NULL);
        close(gfd);
    }
    g_phi_mode = 0;
    g_phi_adaptive = 0;
    g_metrics_mode = 0;
    int zfd = watch_connect(18991);
    CHECK(zfd >= 0);
    if (zfd >= 0) {
        const char *zcmd = "WATCH FROM 0\n";
        CHECK(send(zfd, zcmd, strlen(zcmd), 0) == (ssize_t)strlen(zcmd));
        char zbuf[8192];
        size_t zlen = 0;
        zbuf[0] = '\0';
        CHECK(watch_read_until(zfd, zbuf, sizeof zbuf, &zlen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(zbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(strstr(zbuf, "GAP ") == NULL);
        /* Not adapting: no cluster time at margin on the
         * header/END either (1.90.0/1.92.0 gate). */
        CHECK(strstr(zbuf,
                     "phi_envelope_headroom_margin_cluster=")
              == NULL);
        CHECK(watch_read_until(zfd, zbuf, sizeof zbuf, &zlen,
                               "EVENT 13 JOINED 127.0.0.1:17901 1 1700000202\n",
                               3000));
        close(zfd);
    }
    int ufd = watch_connect(18991);
    CHECK(ufd >= 0);
    if (ufd >= 0) {
        const char *ucmd = "WATCH FROM 9999\n";
        CHECK(send(ufd, ucmd, strlen(ucmd), 0) == (ssize_t)strlen(ucmd));
        char ubuf[4096];
        size_t ulen = 0;
        ubuf[0] = '\0';
        CHECK(watch_read_until(ufd, ubuf, sizeof ubuf, &ulen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(ubuf, "OK watching seed_rejoin_pending=", 32) == 0);
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17903", 2, 1700000300);
        CHECK(watch_read_until(ufd, ubuf, sizeof ubuf, &ulen,
                               "EVENT 141 JOINED 127.0.0.1:17903 2 1700000300\n",
                               3000));
        CHECK(strstr(ubuf, "EVENT 13 ") == NULL);
        close(ufd);
    }

    /* WATCH heartbeat (0.32.0): a plain live WATCH on a quiet
     * stream — the log holds seqs 1-141 and nothing is recorded
     * after this one opens — sends a HEARTBEAT line with the
     * current unix time once 5 s pass with nothing sent, and no
     * EVENT line: the stream is alive, the cluster is just quiet.
     * The heartbeat carries no sequence number, so it never shows
     * up as an EVENT, and a second wait finds a second heartbeat
     * about 5 s later, proving it repeats instead of firing once.
     * (The 8 s read timeouts give the 5 s interval a wide margin
     * for a slow scheduler; the heartbeat lands within a second
     * of the mark because the wait times out every second.)
     * Pending seed retries on the heartbeat (1.63.0): canned
     * metrics mode 2 has one seed backing off, so the header
     * and both heartbeats trail seed_rejoin_pending=1, read
     * fresh at heartbeat time. Cluster time at margin on the
     * heartbeat (1.92.0): adaptive on for this stream, so
     * both heartbeats also trail the one sampled canned
     * window aggregated (1 member, 1 of 2 at the margin)
     * after the pending count, read fresh each time. Modes
     * restored after. */
    g_phi_mode = 1;
    g_phi_adaptive = 1;
    g_metrics_mode = 2;
    int hfd = watch_connect(18991);
    CHECK(hfd >= 0);
    if (hfd >= 0) {
        const char *hcmd = "WATCH\n";
        CHECK(send(hfd, hcmd, strlen(hcmd), 0) == (ssize_t)strlen(hcmd));
        char hbuf[4096];
        size_t hlen = 0;
        hbuf[0] = '\0';
        CHECK(watch_read_until(hfd, hbuf, sizeof hbuf, &hlen,
                               "END seed_rejoin_pending=1"
                               " phi_envelope_headroom_margin_cluster="
                               "1 1 2 0.5000\n",
                               3000));
        CHECK(strncmp(hbuf, "OK watching seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n",
                      84) == 0);
        /* The read waits for the whole HEARTBEAT line, not just
         * its prefix: a partial line would parse as a truncated
         * timestamp. */
        CHECK(watch_read_line_with_prefix(hfd, hbuf, sizeof hbuf, &hlen,
                                          "HEARTBEAT ", 8000));
        /* The heartbeat is the only line after END: no EVENT on a
         * quiet stream, and its timestamp is a plausible unix
         * time — all digits, after 2023, not in the future. */
        CHECK(strstr(hbuf, "EVENT ") == NULL);
        const char *hb = strstr(hbuf, "HEARTBEAT ");
        CHECK(hb != NULL);
        if (hb != NULL) {
            long long ts = 0;
            int pending = -1;
            int cmembers = -1, cmargin = -1, csamples = -1;
            double cshare = -1;
            int n = 0;
            CHECK(sscanf(hb,
                         "HEARTBEAT %lld seed_rejoin_pending=%d"
                         " phi_envelope_headroom_margin_cluster="
                         "%d %d %d %lf%n",
                         &ts, &pending, &cmembers, &cmargin,
                         &csamples, &cshare, &n) == 6);
            CHECK(ts > 1700000000LL);
            CHECK(ts <= (long long)time(NULL) + 60);
            CHECK(pending == 1);
            CHECK(cmembers == 1 && cmargin == 1 &&
                  csamples == 2 && cshare == 0.5);
            CHECK(hb[n] == '\n');
        }
        /* A second heartbeat follows about 5 s later: the buffer
         * is reset first, so the read below can only be satisfied
         * by a new HEARTBEAT line, not the one already counted. */
        hlen = 0;
        hbuf[0] = '\0';
        CHECK(watch_read_line_with_prefix(hfd, hbuf, sizeof hbuf, &hlen,
                                          "HEARTBEAT ", 8000));
        CHECK(strstr(hbuf, "EVENT ") == NULL);
        CHECK(strstr(hbuf, "HEARTBEAT ") != NULL);
        CHECK(strstr(hbuf,
                     " seed_rejoin_pending=1"
                     " phi_envelope_headroom_margin_cluster="
                     "1 1 2 0.5000\n") != NULL);
        close(hfd);
    }
    g_phi_mode = 0;
    g_phi_adaptive = 0;
    g_metrics_mode = 0;

    /* WATCH delivery / drop counts (0.34.0): each stream counts
     * the EVENT lines it sent (delivered), the events it consumed
     * but skipped because its type/id filter excluded them
     * (filtered), and the events it lost because they had already
     * scrolled out of the bounded event ring before the stream
     * could consume them (dropped). METRICS reports the three as
     * lifetime totals; JSON carries the same three totals in the
     * "watch" object plus a "streams" array with the same three
     * counts per currently-connected stream, keyed by its session
     * number. The log holds seqs 1-141 here and sessions 1-10 are
     * done, so the streams below are sessions 11-13. A plain
     * WATCH that receives two live events reports delivered=2; a
     * WATCH DEAD that sees two non-DEAD events reports filtered=2
     * and delivered=0; and a WATCH FROM 2 against a ring whose
     * oldest held seq is 18 reports dropped=16 and replays the
     * 128 buffered events as delivered=128. The lifetime totals in
     * METRICS are not asserted exactly: a just-closed stream's
     * thread lingers up to a second before it notices the close,
     * and if events are recorded in that window the lingering
     * thread consumes them — delivering some to a dead socket,
     * filtering some, or hitting a gap when the ring scrolls past
     * it — so the totals depend on thread-exit timing. The
     * per-stream counts are exact, and the totals path itself
     * (all three zero before any WATCH connects) is covered by
     * the exact METRICS line above. */
    CHECK(metrics_wait_contains(
        18991, "watch_subscribers=0 watch_sessions=10", 5000));
    int cfd = watch_connect(18991);
    CHECK(cfd >= 0);
    if (cfd >= 0) {
        const char *ccmd = "WATCH\n";
        CHECK(send(cfd, ccmd, strlen(ccmd), 0) == (ssize_t)strlen(ccmd));
        char cbuf[4096];
        size_t clen = 0;
        cbuf[0] = '\0';
        CHECK(watch_read_until(cfd, cbuf, sizeof cbuf, &clen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(cbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=1 watch_sessions=11", 5000));
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17901", 1, 1700000400);
        pulse_event_record(&g_watch_log, PULSE_EVENT_SUSPECTED,
                           "127.0.0.1:17903", 2, 1700000401);
        CHECK(watch_read_until(cfd, cbuf, sizeof cbuf, &clen,
                               "EVENT 142 JOINED 127.0.0.1:17901 1 1700000400\n",
                               3000));
        CHECK(watch_read_until(cfd, cbuf, sizeof cbuf, &clen,
                               "EVENT 143 SUSPECTED 127.0.0.1:17903 2 1700000401\n",
                               3000));
        /* The per-stream counts ride in JSON: session 11
         * delivered both events, filtered and dropped nothing.
         * The poll waits for the stream thread to have counted
         * both deliveries — a single JSON read right after the
         * client sees the second EVENT would race it: the count
         * moves after the send, so the bytes can arrive before
         * the increment lands, and under load the read wins. */
        CHECK(json_wait_contains(
            18991,
            "\"session\":11,\"delivered\":2,\"filtered\":0,\"dropped\":0",
            5000));
        close(cfd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=11", 5000));
    }
    int dfd = watch_connect(18991);
    CHECK(dfd >= 0);
    if (dfd >= 0) {
        const char *dcmd = "WATCH DEAD\n";
        CHECK(send(dfd, dcmd, strlen(dcmd), 0) == (ssize_t)strlen(dcmd));
        char dbuf[4096];
        size_t dlen = 0;
        dbuf[0] = '\0';
        CHECK(watch_read_until(dfd, dbuf, sizeof dbuf, &dlen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(dbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=1 watch_sessions=12", 5000));
        /* Two non-DEAD events: both are consumed and skipped by
         * the filter, so filtered grows by two and delivered
         * stays at zero. The poll waits for the stream thread to
         * have consumed them — a single JSON read right after
         * recording would race it. */
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17901", 1, 1700000402);
        pulse_event_record(&g_watch_log, PULSE_EVENT_SUSPECTED,
                           "127.0.0.1:17903", 2, 1700000403);
        /* The poll waits for the stream thread to have consumed
         * both events — a single JSON read right after recording
         * would race it. */
        CHECK(json_wait_contains(
            18991,
            "\"session\":12,\"delivered\":0,\"filtered\":2,\"dropped\":0",
            5000));
        CHECK(send_cmd(18991, "JSON\n", reply, sizeof reply) > 0);
        CHECK(strstr(reply,
                     "\"session\":12,\"delivered\":0,\"filtered\":2,"
                     "\"dropped\":0") != NULL);
        CHECK(strstr(dbuf, "EVENT 144 ") == NULL);
        CHECK(strstr(dbuf, "EVENT 145 ") == NULL);
        close(dfd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=12", 5000));
    }
    /* A WATCH FROM 2 against a ring whose oldest held seq is 18
     * (seqs 1-145 recorded, the ring holds the last 128): the
     * stream signals GAP 2 18, counts the 16 lost events as
     * dropped, and replays the 128 buffered events as delivered.
     * The buffer is 16 KB: 128 EVENT lines plus the snapshot run
     * to about 7 KB. */
    int qfd = watch_connect(18991);
    CHECK(qfd >= 0);
    if (qfd >= 0) {
        const char *qcmd = "WATCH FROM 2\n";
        CHECK(send(qfd, qcmd, strlen(qcmd), 0) == (ssize_t)strlen(qcmd));
        char qbuf[16384];
        size_t qlen = 0;
        qbuf[0] = '\0';
        CHECK(watch_read_until(qfd, qbuf, sizeof qbuf, &qlen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(qbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=1 watch_sessions=13", 5000));
        CHECK(watch_read_until(qfd, qbuf, sizeof qbuf, &qlen,
                               "GAP 2 18 seed_rejoin_pending=0\n",
                               3000));
        CHECK(watch_read_until(qfd, qbuf, sizeof qbuf, &qlen,
                               "EVENT 145 SUSPECTED 127.0.0.1:17903 2 1700000403\n",
                               3000));
        CHECK(strstr(qbuf, "EVENT 17 ") == NULL);
        /* The poll waits for the stream thread to have counted
         * all 128 replayed deliveries — a single JSON read right
         * after the client sees the last EVENT would race it,
         * the same race as the session 11 check above. */
        CHECK(json_wait_contains(
            18991,
            "\"session\":13,\"delivered\":128,\"filtered\":0,"
            "\"dropped\":16",
            5000));
        close(qfd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=13", 5000));
    }

    /* WATCH pause / resume (0.37.0): a stream paused with
     * "WATCH PAUSE <session>" stops consuming events — one
     * recorded while it is paused never reaches it — and METRICS
     * / JSON report it paused (watch_paused=1, and the stream's
     * "paused":true); "WATCH RESUME <session>" resumes it and
     * the held event arrives, replayed from the ring, in order.
     * The log holds seqs 1-145 here and sessions 1-13 are done,
     * so this stream is session 14 and the recorded event is seq
     * 146. Pausing an already-paused stream (and resuming a
     * running one) answers OK again: the state is observable in
     * METRICS / JSON, so the reply does not need to say whether
     * anything changed. */
    int wpfd = watch_connect(18991);
    CHECK(wpfd >= 0);
    if (wpfd >= 0) {
        const char *wpcmd = "WATCH\n";
        CHECK(send(wpfd, wpcmd, strlen(wpcmd), 0) == (ssize_t)strlen(wpcmd));
        char wpbuf[4096];
        size_t wplen = 0;
        wpbuf[0] = '\0';
        CHECK(watch_read_until(wpfd, wpbuf, sizeof wpbuf, &wplen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(wpbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=1 watch_sessions=14", 5000));
        /* Pending seed retries on the OK paused/resumed replies
         * (1.65.0): canned metrics mode 2 has one seed backing
         * off, so every pause/resume reply below (idempotent
         * ones included) trails seed_rejoin_pending=1, read
         * fresh at reply time. Mode 2 is set only around each
         * pause/resume command, so the METRICS/JSON waits
         * between them keep reading the mode-0 ledger.
         * Cluster time at margin on the OK replies (1.93.0):
         * adaptive on around each command too, so every reply
         * also trails the one sampled canned window aggregated
         * (1 member, 1 of 2 at the margin) after the pending
         * count, read fresh at reply time; the plain resume
         * after the idempotent one carries no field (not
         * adapting, absent never a fabricated zero). */
        /* Pause it: the one-shot command answers OK, and the
         * paused state shows in METRICS and in the per-stream
         * JSON entry. */
        g_phi_mode = 1;
        g_phi_adaptive = 1;
        g_metrics_mode = 2;
        CHECK(send_cmd(18991, "WATCH PAUSE 14\n", reply,
                       sizeof reply) > 0);
        CHECK(strcmp(reply, "OK paused 14 seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n") == 0);
        g_phi_mode = 0;
        g_phi_adaptive = 0;
        g_metrics_mode = 0;
        CHECK(metrics_wait_contains(18991, "watch_paused=1", 5000));
        CHECK(json_wait_contains(
            18991,
            "\"session\":14,\"delivered\":0,\"filtered\":0,"
            "\"dropped\":0,\"paused\":true",
            5000));
        /* Pausing again is idempotent: OK again, still paused. */
        g_phi_mode = 1;
        g_phi_adaptive = 1;
        g_metrics_mode = 2;
        CHECK(send_cmd(18991, "WATCH PAUSE 14\n", reply,
                       sizeof reply) > 0);
        CHECK(strcmp(reply, "OK paused 14 seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n") == 0);
        g_phi_mode = 0;
        g_phi_adaptive = 0;
        g_metrics_mode = 0;
        /* An event recorded while paused never reaches the
         * stream: a 1.5 s read for it times out, and the buffer
         * holds no EVENT line past the snapshot. The read
         * timeout is set by watch_read_until itself, and the
         * stream is far short of its 5 s heartbeat, so nothing
         * else arrives in the window either. */
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17901", 1, 1700000500);
        CHECK(watch_read_until(wpfd, wpbuf, sizeof wpbuf, &wplen,
                               "EVENT 146 ", 1500) == 0);
        CHECK(strstr(wpbuf, "EVENT 146 ") == NULL);
        /* Resume it: the held event arrives, replayed from the
         * ring, and the stream is unpaused. */
        g_phi_mode = 1;
        g_phi_adaptive = 1;
        g_metrics_mode = 2;
        CHECK(send_cmd(18991, "WATCH RESUME 14\n", reply,
                       sizeof reply) > 0);
        CHECK(strcmp(reply, "OK resumed 14 seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n") == 0);
        g_phi_mode = 0;
        g_phi_adaptive = 0;
        g_metrics_mode = 0;
        CHECK(watch_read_until(wpfd, wpbuf, sizeof wpbuf, &wplen,
                               "EVENT 146 JOINED 127.0.0.1:17901 1 1700000500\n",
                               3000));
        CHECK(metrics_wait_contains(18991, "watch_paused=0", 5000));
        CHECK(json_wait_contains(
            18991,
            "\"session\":14,\"delivered\":1,\"filtered\":0,"
            "\"dropped\":0,\"paused\":false",
            5000));
        /* Resuming a running stream is idempotent too. */
        g_phi_mode = 1;
        g_phi_adaptive = 1;
        g_metrics_mode = 2;
        CHECK(send_cmd(18991, "WATCH RESUME 14\n", reply,
                       sizeof reply) > 0);
        CHECK(strcmp(reply, "OK resumed 14 seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n") == 0);
        g_phi_mode = 0;
        g_phi_adaptive = 0;
        g_metrics_mode = 0;
        /* Not adapting: the same idempotent resume trails the
         * pending count only, no cluster field (1.93.0 gate). */
        g_metrics_mode = 2;
        CHECK(send_cmd(18991, "WATCH RESUME 14\n", reply,
                       sizeof reply) > 0);
        CHECK(strcmp(reply, "OK resumed 14 seed_rejoin_pending=1\n") == 0);
        g_metrics_mode = 0;
        close(wpfd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=14", 5000));
    }

    /* Bad pause / resume commands are refused up front: a
     * session that is not a live stream, a session that is not
     * a number, and a missing session. */
    CHECK(send_cmd(18991, "WATCH PAUSE 99\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR unknown watch session 99 seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "WATCH RESUME 99\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR unknown watch session 99 seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "WATCH PAUSE xyz\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR invalid watch session xyz seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "WATCH PAUSE\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR usage: WATCH PAUSE <session> seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "WATCH RESUME\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply, "ERR usage: WATCH RESUME <session> seed_rejoin_pending=0\n") == 0);

    /* A bad filter is refused up front, and the connection closes.
     * Canned pending=1 here (1.66.0): the filter refusal trails
     * the fresh count like every other ERR reply. */
    g_metrics_mode = 2;
    CHECK(send_cmd(18991, "WATCH BOGUS\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter unknown event type BOGUS seed_rejoin_pending=1\n") == 0);
    g_metrics_mode = 0;
    CHECK(send_cmd(18991, "WATCH 127.0.0.1:notaport\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter invalid peer id "
                 "127.0.0.1:notaport seed_rejoin_pending=0\n") == 0);

    /* A bad FROM is refused up front too (0.31.0): a missing
     * sequence number, a non-numeric one, and a duplicate FROM. */
    CHECK(send_cmd(18991, "WATCH FROM\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter FROM requires a sequence "
                 "number seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "WATCH FROM abc\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter invalid FROM seq abc seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "WATCH FROM 1 FROM 2\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter duplicate FROM seed_rejoin_pending=0\n") == 0);

    /* WATCH state filter (0.39.0): "WATCH STATE <list>" narrows
     * the stream to events that leave their member in one of the
     * listed states — JOINED, REVIVED and REFUTED land on ALIVE,
     * SUSPECTED on SUSPECT, DEAD on DEAD — and narrows the
     * snapshot by the member's current state too. DROPPED lands
     * on no state, so it never matches a state filter. The log
     * holds seqs 1-146 here. Sessions 1-14 are streams, and the
     * five refused WATCHes just above (two bad filters, three bad
     * FROMs) each counted as a session too — start_watch counts
     * the session before the thread parses the filter — so this
     * stream is session 20 and the events below are 147-151. */
    {
        member_state_t st;
        CHECK(pulse_event_result_state(PULSE_EVENT_JOINED, &st) == 1
              && st == MEMBER_ALIVE);
        CHECK(pulse_event_result_state(PULSE_EVENT_SUSPECTED, &st) == 1
              && st == MEMBER_SUSPECT);
        CHECK(pulse_event_result_state(PULSE_EVENT_DEAD, &st) == 1
              && st == MEMBER_DEAD);
        CHECK(pulse_event_result_state(PULSE_EVENT_REVIVED, &st) == 1
              && st == MEMBER_ALIVE);
        CHECK(pulse_event_result_state(PULSE_EVENT_REFUTED, &st) == 1
              && st == MEMBER_ALIVE);
        CHECK(pulse_event_result_state(PULSE_EVENT_DROPPED, &st) == 0);
    }
    int vfd = watch_connect(18991);
    CHECK(vfd >= 0);
    if (vfd >= 0) {
        const char *vcmd = "WATCH STATE SUSPECT,DEAD\n";
        CHECK(send(vfd, vcmd, strlen(vcmd), 0) == (ssize_t)strlen(vcmd));
        char vbuf[4096];
        size_t vlen = 0;
        vbuf[0] = '\0';
        CHECK(watch_read_until(vfd, vbuf, sizeof vbuf, &vlen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(vbuf, "OK watching seed_rejoin_pending=", 32) == 0);
        /* The snapshot holds only the canned DEAD member: the
         * other three are ALIVE, and the state filter narrows
         * the snapshot by current state. The dead member was
         * never heard from, so its last-seen is '-'. */
        /* Its one completed flap cycle rides too (1.15.0), and
         * its suspect-to-dead duration with aggregates (1.16.0);
         * its frozen window probe_rate=0.00 rides too (1.17.0,
         * before the flaps, in EVENT-log order) even though its
         * lifetime probe counts are 0, and its frozen
         * probe_rate_hist (1.19.0) rides after the flaps with
         * no rtt_hist before it (no probe ever answered); it
         * was never locally
         * suspected, so no probe counts, RTT or detect counters
         * — the suspect_dead group rides independently. */
        CHECK(strstr(vbuf, "SNAPSHOT 127.0.0.1:17902 1 DEAD - discovered"
                           " probe_rate=0.00"
                           " flaps_10m=1 flap_count=1"
                           " probe_rate_hist=0.00 0.00 1"
                           " probe_rate_hist_buckets=[1,0,0,0,0,0]"
                           " suspect_dead_ms=1000"
                           " suspect_dead_mean_ms=1000"
                           " suspect_dead_max_ms=1000"
                           " suspect_dead_samples=1"
                           " suspect_dead_hist=[0,0,0,0,1]"
                           " probe_rate_hist_list=[[") != NULL);
        /* Its frozen probe-rate list (1.23.0) ends at the
         * 0.00 sample, before its metadata. */
        CHECK(strstr(vbuf, ",0.00]] meta=role=api\n") != NULL);
        CHECK(strstr(vbuf, "SNAPSHOT 127.0.0.1:17901") == NULL);
        CHECK(strstr(vbuf, "SNAPSHOT 127.0.0.1:17903") == NULL);
        CHECK(strstr(vbuf, "SNAPSHOT 127.0.0.1:17999") == NULL);
        /* Only SUSPECTED and DEAD arrive: JOINED lands on ALIVE,
         * DROPPED lands on no state at all, and REVIVED lands on
         * ALIVE — all three are filtered out, but still consume
         * their sequence numbers, so the numbers jump. */
        pulse_event_record(&g_watch_log, PULSE_EVENT_SUSPECTED,
                           "127.0.0.1:17903", 2, 1700000600);
        pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                           "127.0.0.1:17901", 1, 1700000601);
        pulse_event_record(&g_watch_log, PULSE_EVENT_DEAD,
                           "127.0.0.1:17903", 2, 1700000602);
        pulse_event_record(&g_watch_log, PULSE_EVENT_DROPPED,
                           "127.0.0.1:17901", 1, 1700000603);
        pulse_event_record(&g_watch_log, PULSE_EVENT_REVIVED,
                           "127.0.0.1:17903", 2, 1700000604);
        CHECK(watch_read_until(vfd, vbuf, sizeof vbuf, &vlen,
                               "EVENT 147 SUSPECTED 127.0.0.1:17903 2 1700000600\n",
                               3000));
        CHECK(watch_read_until(vfd, vbuf, sizeof vbuf, &vlen,
                               "EVENT 149 DEAD 127.0.0.1:17903 2 1700000602\n",
                               3000));
        CHECK(watch_read_until(vfd, vbuf, sizeof vbuf, &vlen,
                               "EVENT 999", 1500) == 0);
        CHECK(strstr(vbuf, "EVENT 148 JOINED") == NULL);
        CHECK(strstr(vbuf, "EVENT 150 DROPPED") == NULL);
        CHECK(strstr(vbuf, "EVENT 151 REVIVED") == NULL);
        close(vfd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=20", 5000));
    }
    /* A STATE ALIVE stream snapshots the three ALIVE members of
     * the canned table — and not the dead one — and a bad STATE
     * is refused up front: an unknown state, a missing list, and
     * a duplicate STATE, exactly like a duplicate FROM. */
    int afd = watch_connect(18991);
    CHECK(afd >= 0);
    if (afd >= 0) {
        const char *acmd = "WATCH STATE ALIVE\n";
        CHECK(send(afd, acmd, strlen(acmd), 0) == (ssize_t)strlen(acmd));
        char abuf[4096];
        size_t alen = 0;
        abuf[0] = '\0';
        CHECK(watch_read_until(afd, abuf, sizeof abuf, &alen, "END seed_rejoin_pending=0\n",
                               3000));
        CHECK(strncmp(abuf, "OK watching seed_rejoin_pending=", 32) == 0);
        CHECK(strstr(abuf, "SNAPSHOT 127.0.0.1:17999 1 ALIVE - self\n") != NULL);
        CHECK(strstr(abuf, "SNAPSHOT 127.0.0.1:17901 1 ALIVE ") != NULL);
        CHECK(strstr(abuf, "SNAPSHOT 127.0.0.1:17903 2 ALIVE ") != NULL);
        CHECK(strstr(abuf, "SNAPSHOT 127.0.0.1:17902") == NULL);
        close(afd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=21", 5000));
    }
    CHECK(send_cmd(18991, "WATCH STATE BOGUS\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter unknown member state BOGUS seed_rejoin_pending=0\n")
          == 0);
    CHECK(send_cmd(18991, "WATCH STATE\n", reply, sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter STATE requires a state "
                 "list seed_rejoin_pending=0\n") == 0);
    CHECK(send_cmd(18991, "WATCH STATE ALIVE STATE DEAD\n", reply,
                   sizeof reply) > 0);
    CHECK(strcmp(reply,
                 "ERR invalid watch filter duplicate STATE seed_rejoin_pending=0\n") == 0);

    /* Cluster time at margin on the ERR gap line (1.93.0):
     * adaptive on, so a stream paused past the ring ends with
     * the aggregate trailing the pending count, read fresh
     * at gap time -- the one sampled canned window aggregated
     * (1 member, 1 of 2 at the margin), like the OK
     * paused/resumed replies above. Sessions 1-21 are streams
     * and the three refused STATE filters above counted as
     * sessions 22-24, so this stream is session 25; 130 more
     * events recorded while it is paused scroll the ring
     * (128) past its resume point, so the resume ends it
     * with ERR gap instead of replaying. Modes restored
     * after. (The plain, not-adapting ERR gap shape is the
     * exact line tests/test_watch_backpressure.sh asserts.) */
    g_phi_mode = 1;
    g_phi_adaptive = 1;
    g_metrics_mode = 2;
    int egfd = watch_connect(18991);
    CHECK(egfd >= 0);
    if (egfd >= 0) {
        const char *egcmd = "WATCH\n";
        CHECK(send(egfd, egcmd, strlen(egcmd), 0) ==
              (ssize_t)strlen(egcmd));
        char egbuf[16384];
        size_t eglen = 0;
        egbuf[0] = '\0';
        CHECK(watch_read_until(egfd, egbuf, sizeof egbuf, &eglen,
                               "END seed_rejoin_pending=1"
                               " phi_envelope_headroom_margin_cluster="
                               "1 1 2 0.5000\n",
                               3000));
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=1 watch_sessions=25", 5000));
        CHECK(send_cmd(18991, "WATCH PAUSE 25\n", reply,
                       sizeof reply) > 0);
        CHECK(strcmp(reply, "OK paused 25 seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n") == 0);
        /* Let the stream thread settle into the pause wait
         * (its watch_next wait times out after 1 s): recording
         * the burst while it is still inside that wait could
         * hand it the gap before the resume, ending the
         * stream early instead of on resume. */
        {
            struct timespec ts = {1, 200 * 1000000L};
            nanosleep(&ts, NULL);
        }
        for (int i = 0; i < 130; i++)
            pulse_event_record(&g_watch_log, PULSE_EVENT_JOINED,
                               "127.0.0.1:17901", 1, 1700000700 + i);
        CHECK(send_cmd(18991, "WATCH RESUME 25\n", reply,
                       sizeof reply) > 0);
        CHECK(strcmp(reply, "OK resumed 25 seed_rejoin_pending=1"
                            " phi_envelope_headroom_margin_cluster="
                            "1 1 2 0.5000\n") == 0);
        CHECK(watch_read_until(egfd, egbuf, sizeof egbuf, &eglen,
                               "ERR gap: events lost, reconnect"
                               " seed_rejoin_pending=1"
                               " phi_envelope_headroom_margin_cluster="
                               "1 1 2 0.5000\n",
                               3000));
        close(egfd);
        CHECK(metrics_wait_contains(
            18991, "watch_subscribers=0 watch_sessions=25", 5000));
    }
    g_phi_mode = 0;
    g_phi_adaptive = 0;
    g_metrics_mode = 0;

    /* SNAPSHOT suspect_ms (1.19.0): with the peer-file peer
     * flipped SUSPECT 2500 ms ago, its snapshot line carries
     * the live suspicion age after probe_rate, in EVENT-log
     * order; the ALIVE seed peer and the DEAD member carry
     * none — exactly one suspect_ms in the whole snapshot. */
    g_suspect_mode = 1;
    int susfd = watch_connect(18991);
    CHECK(susfd >= 0);
    if (susfd >= 0) {
        const char *suscmd = "WATCH\n";
        CHECK(send(susfd, suscmd, strlen(suscmd), 0) == (ssize_t)strlen(suscmd));
        char susbuf[4096];
        size_t suslen = 0;
        susbuf[0] = '\0';
        CHECK(watch_read_until(susfd, susbuf, sizeof susbuf, &suslen, "END seed_rejoin_pending=0\n",
                               3000));
        const char *sus = strstr(susbuf, "SNAPSHOT 127.0.0.1:17903 2 "
                                       "SUSPECT ");
        CHECK(sus != NULL);
        const char *age = sus ? strstr(sus, " probe_rate=0.20"
                                            " suspect_ms=") : NULL;
        CHECK(age != NULL);
        if (age) {
            long ms = strtol(age + strlen(" probe_rate=0.20"
                                          " suspect_ms="), NULL, 10);
            CHECK(ms >= 2500 && ms < 10000);
        }
        CHECK(strstr(susbuf, "suspect_ms=") ==
              (age ? age + strlen(" probe_rate=0.20 ") : NULL));
        close(susfd);
    }
    g_suspect_mode = 0;

    shutdown(fd, SHUT_RDWR);
    close(fd);
    pthread_join(server, NULL);

    /* A node with no reload hook at all: RELOAD is refused cleanly
     * instead of crashing on a NULL hook. */
    g_hooks.reload_peer_file = NULL;
    fd = control_listen(18992, AF_INET);
    CHECK(fd >= 0);
    if (fd >= 0) {
        CHECK(pthread_create(&server, NULL, serve_thread, &fd) == 0);
        CHECK(send_cmd(18992, "RELOAD\n", reply, sizeof reply) > 0);
        CHECK(strcmp(reply, "ERR reload not supported seed_rejoin_pending=0\n") == 0);
        /* A node with no watch hooks at all: WATCH is refused
         * cleanly instead of crashing on a NULL hook. */
        g_hooks.watch_next = NULL;
        g_hooks.watch_latest_seq = NULL;
        g_hooks.watch_oldest_seq = NULL;
        CHECK(send_cmd(18992, "WATCH\n", reply, sizeof reply) > 0);
        CHECK(strcmp(reply, "ERR watch not supported seed_rejoin_pending=0\n") == 0);
        shutdown(fd, SHUT_RDWR);
        close(fd);
        pthread_join(server, NULL);
    }

    printf("test_control: %d passed, %d failed\n", checks - failures,
           failures);
    return failures ? 1 : 0;
}
