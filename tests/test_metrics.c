/* Unit tests for failure-detector metrics (no networking). */
#include <stdio.h>
#include <string.h>

#include "metrics.h"

static int checks = 0, failures = 0;

#define CHECK(cond) do { \
    checks++; \
    if (!(cond)) { \
        failures++; \
        printf("FAIL line %d: %s\n", __LINE__, #cond); \
    } \
} while (0)

int main(void) {
    /* A fresh metrics struct is all zeros, and formats with "-" for
     * the latency groups that have no samples yet. */
    pulse_metrics_t m;
    metrics_init(&m);
    /* 1 KB, not 512: the METRICS line grows a per-seed field at a
     * time (0.56.0's backoff breakdown pushed the two-seed line
     * past 512), and a truncated line drops the latency groups at
     * the end. */
    char buf[2048];
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(m.suspected == 0 && m.dead == 0 && m.refutes == 0 && m.joins == 0);
    CHECK(m.seed_rejoins == 0);
    CHECK(strstr(buf, "suspected=0 dead=0 refutes=0 joins=0") != NULL);
    CHECK(strstr(buf, "joins=0 seed_rejoins=0") != NULL);
    CHECK(strstr(buf, "detect_latency_ms mean=- max=- samples=0") != NULL);
    CHECK(strstr(buf, "suspect_to_dead_ms mean=- max=- samples=0 "
                      "hist=[0,0,0,0,0]") != NULL);
    CHECK(strstr(buf, "probe_rtt_ms mean=- max=- samples=0 "
                      "hist=[0,0,0,0,0]") != NULL);
    CHECK(m.rtt_samples == 0 && m.rtt_hist[0] == 0 &&
          m.rtt_hist[4] == 0);
    char hbuf[64];
    metrics_detect_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "0,0,0,0,0") == 0);
    metrics_rtt_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "0,0,0,0,0") == 0);
    metrics_suspect_dead_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "0,0,0,0,0") == 0);
    metrics_refute_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "0,0,0,0,0") == 0);
    CHECK(strstr(buf, "refute_latency_ms mean=- max=- samples=0 "
                      "hist=[0,0,0,0,0]") != NULL);

    /* Locally detected suspicions feed the latency stats: mean is the
     * integer mean, max is the largest sample. */
    metrics_note_suspect(&m, 100);
    metrics_note_suspect(&m, 200);
    CHECK(m.suspected == 2);
    CHECK(m.detect_samples == 2);
    CHECK(m.detect_sum_ms == 300);
    CHECK(m.detect_max_ms == 200);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "detect_latency_ms mean=150 max=200 samples=2") != NULL);

    /* The histogram buckets each sample: 50 -> <100, 100 -> 100-249,
     * 250 -> 250-499, 500 -> 500-999, 1000 -> >=1000. Boundaries land
     * in the higher bucket, so a sample exactly at a bound is never
     * counted as faster than it was. */
    metrics_note_suspect(&m, 50);
    metrics_note_suspect(&m, 100);
    metrics_note_suspect(&m, 250);
    metrics_note_suspect(&m, 500);
    metrics_note_suspect(&m, 1000);
    metrics_note_suspect(&m, 5000);
    CHECK(m.detect_hist[0] == 1);
    CHECK(m.detect_hist[1] == 3); /* 100, 100, 200 */
    CHECK(m.detect_hist[2] == 1); /* 250 */
    CHECK(m.detect_hist[3] == 1); /* 500 */
    CHECK(m.detect_hist[4] == 2); /* 1000, 5000 */
    CHECK(m.detect_hist[0] + m.detect_hist[1] + m.detect_hist[2] +
          m.detect_hist[3] + m.detect_hist[4] == m.detect_samples);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "hist=[1,3,1,1,2]") != NULL);
    metrics_detect_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "1,3,1,1,2") == 0);

    /* Probe-RTT histogram (0.48.0): every answered probe adds one
     * sample to the mean/max and one count to its bucket. Buckets
     * are <1, 1-4, 5-9, 10-49, >=50 ms; a sample exactly at a bound
     * lands in the higher bucket, like the detection histogram. */
    metrics_note_rtt(&m, 0);
    metrics_note_rtt(&m, 1);
    metrics_note_rtt(&m, 4);
    metrics_note_rtt(&m, 5);
    metrics_note_rtt(&m, 9);
    metrics_note_rtt(&m, 10);
    metrics_note_rtt(&m, 49);
    metrics_note_rtt(&m, 50);
    metrics_note_rtt(&m, 500);
    CHECK(m.rtt_samples == 9);
    CHECK(m.rtt_sum_ms == 628);
    CHECK(m.rtt_max_ms == 500);
    CHECK(m.rtt_hist[0] == 1); /* 0 */
    CHECK(m.rtt_hist[1] == 2); /* 1, 4 */
    CHECK(m.rtt_hist[2] == 2); /* 5, 9 */
    CHECK(m.rtt_hist[3] == 2); /* 10, 49 */
    CHECK(m.rtt_hist[4] == 2); /* 50, 500 */
    CHECK(m.rtt_hist[0] + m.rtt_hist[1] + m.rtt_hist[2] +
          m.rtt_hist[3] + m.rtt_hist[4] == m.rtt_samples);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "probe_rtt_ms mean=69 max=500 samples=9 "
                      "hist=[1,2,2,2,2]") != NULL);
    metrics_rtt_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "1,2,2,2,2") == 0);

    /* A probe never answered adds nothing: -1 is not a sample. */
    metrics_note_rtt(&m, -1);
    CHECK(m.rtt_samples == 9);
    CHECK(m.rtt_sum_ms == 628);

    /* A suspicion learned from gossip bumps the count but adds no
     * latency sample: there is no local heartbeat to measure. */
    metrics_note_suspect(&m, -1);
    CHECK(m.suspected == 9);
    CHECK(m.detect_samples == 8);
    CHECK(m.detect_hist[0] + m.detect_hist[1] + m.detect_hist[2] +
          m.detect_hist[3] + m.detect_hist[4] == m.detect_samples);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "suspected=9") != NULL);
    CHECK(strstr(buf, "hist=[1,3,1,1,2]") != NULL);

    /* Same split for SUSPECT -> DEAD: a locally swept dead member
     * records how long it sat suspect; a gossiped one does not. */
    metrics_note_dead(&m, 300);
    CHECK(m.dead == 1);
    CHECK(m.suspect_dead_samples == 1);
    CHECK(m.suspect_dead_max_ms == 300);
    metrics_note_dead(&m, -1);
    CHECK(m.dead == 2);
    CHECK(m.suspect_dead_samples == 1);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "suspect_to_dead_ms mean=300 max=300 samples=1 "
                      "hist=[0,0,1,0,0]") != NULL);
    /* SUSPECT -> DEAD histogram (1.25.0): same buckets and
     * boundary rule as detection — 50 -> <100, 100 -> 100-249,
     * 250 -> 250-499, 500 -> 500-999, 1000 -> >=1000 — and the
     * buckets sum to suspect_dead_samples; the gossiped death
     * above (-1) bucketed nothing. */
    metrics_note_dead(&m, 50);
    metrics_note_dead(&m, 100);
    metrics_note_dead(&m, 250);
    metrics_note_dead(&m, 500);
    metrics_note_dead(&m, 1000);
    CHECK(m.suspect_dead_hist[0] == 1);
    CHECK(m.suspect_dead_hist[1] == 1);
    CHECK(m.suspect_dead_hist[2] == 2); /* 300, 250 */
    CHECK(m.suspect_dead_hist[3] == 1);
    CHECK(m.suspect_dead_hist[4] == 1);
    CHECK(m.suspect_dead_hist[0] + m.suspect_dead_hist[1] +
          m.suspect_dead_hist[2] + m.suspect_dead_hist[3] +
          m.suspect_dead_hist[4] == m.suspect_dead_samples);
    metrics_suspect_dead_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "1,1,2,1,1") == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "suspect_to_dead_ms mean=366 max=1000 samples=6 "
                      "hist=[1,1,2,1,1]") != NULL);

    /* Refutes and joins are plain counters. */
    metrics_note_refute(&m);
    metrics_note_refute(&m);
    metrics_note_join(&m);
    CHECK(m.refutes == 2);
    CHECK(m.joins == 1);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "refutes=2 joins=1") != NULL);

    /* Seed rejoins (0.53.0) are a plain counter too: one per re-JOIN
     * sent to a seed that was not ALIVE. The per-seed breakdown
     * (0.54.0) records the same count per seed id, in first-rejoin
     * order, and always sums to the total. The per-seed last
     * rejoin (0.55.0) records when each seed was last retried, as
     * unix milliseconds — a later re-JOIN to the same seed moves
     * only its timestamp, and a seed that was never re-joined has
     * no entry in either. */
    CHECK(m.seed_rejoins == 0);
    CHECK(m.seed_rejoin_seed_count == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "seed_rejoins_by_seed=-") != NULL);
    CHECK(strstr(buf, "seed_last_rejoin_ms_by_seed=-") != NULL);
    CHECK(strstr(buf, "seed_rejoin_backoff_ms_by_seed=-") != NULL);
    CHECK(strstr(buf, "seed_rejoin_failures_by_seed=-") != NULL);
    CHECK(strstr(buf, "seed_last_rejoin_age_ms_by_seed=-") != NULL);
    CHECK(strstr(buf, "seed_rejoin_next_due_ms_by_seed=-") != NULL);
    CHECK(strstr(buf, "seed_rejoin_next_due_in_ms_by_seed=-") != NULL);
    /* Pending count (1.59.0): nothing re-joined, nothing pending. */
    CHECK(metrics_seed_rejoin_pending_count(&m) == 0);
    CHECK(metrics_seed_rejoin_pending_count(NULL) == 0);
    CHECK(strstr(buf, "seed_rejoin_pending=0") != NULL);
    CHECK(metrics_seed_rejoin_entry(&m, "127.0.0.1:17101") == NULL);
    {
        char sbuf[128];
        metrics_seed_rejoins_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{}") == 0);
        metrics_seed_last_rejoin_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{}") == 0);
        metrics_seed_rejoin_backoff_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{}") == 0);
        metrics_seed_rejoin_backoff_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "-") == 0);
        metrics_seed_rejoin_failures_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{}") == 0);
        metrics_seed_rejoin_failures_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "-") == 0);
        metrics_seed_last_rejoin_age_json(&m, 1700000260000LL,
                                          sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{}") == 0);
        metrics_seed_last_rejoin_age_text(&m, 1700000260000LL,
                                          sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "-") == 0);
        metrics_seed_rejoin_next_due_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{}") == 0);
        metrics_seed_rejoin_next_due_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "-") == 0);
        CHECK(metrics_seed_rejoin_next_due_ms(NULL) == 0);
        metrics_seed_rejoin_next_due_in_json(&m, 1700000260000LL,
                                             sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{}") == 0);
        metrics_seed_rejoin_next_due_in_text(&m, 1700000260000LL,
                                             sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "-") == 0);
        CHECK(metrics_seed_rejoin_next_due_in_ms(
                  NULL, 1700000260000LL) == -1);
    }
    /* The delay/due args are the backoff (0.56.0) the caller
     * scheduled for the next retry: the first attempt leaves one
     * consecutive failure behind and a 10 s wait, the second two
     * failures and a 20 s wait. The due times are monotonic ms,
     * opaque here — the test only checks they are recorded. */
    metrics_note_seed_rejoin(&m, "127.0.0.1:17101", 1700000100000LL,
                             10000, 15000);
    metrics_note_seed_rejoin(&m, "127.0.0.1:17101", 1700000200000LL,
                             20000, 35000);
    metrics_note_seed_rejoin(&m, "127.0.0.1:17103", 1700000150000LL,
                             10000, 12000);
    CHECK(m.seed_rejoins == 3);
    CHECK(m.seed_rejoin_seed_count == 2);
    CHECK(m.seed_rejoins_by_seed[0].count == 2);
    CHECK(strcmp(m.seed_rejoins_by_seed[0].id, "127.0.0.1:17101") == 0);
    CHECK(m.seed_rejoins_by_seed[0].last_rejoin_unix_ms == 1700000200000LL);
    CHECK(m.seed_rejoins_by_seed[0].failures == 2);
    CHECK(m.seed_rejoins_by_seed[0].next_delay_ms == 20000);
    CHECK(m.seed_rejoins_by_seed[0].next_due_ms == 35000);
    CHECK(m.seed_rejoins_by_seed[1].count == 1);
    CHECK(strcmp(m.seed_rejoins_by_seed[1].id, "127.0.0.1:17103") == 0);
    CHECK(m.seed_rejoins_by_seed[1].last_rejoin_unix_ms == 1700000150000LL);
    CHECK(m.seed_rejoins_by_seed[1].failures == 1);
    CHECK(m.seed_rejoins_by_seed[1].next_delay_ms == 10000);
    CHECK(m.seed_rejoins_by_seed[1].next_due_ms == 12000);
    /* The lookup finds an entry by id and misses a seed that was
     * never re-joined — it never creates one. */
    CHECK(metrics_seed_rejoin_entry(&m, "127.0.0.1:17101") ==
          &m.seed_rejoins_by_seed[0]);
    CHECK(metrics_seed_rejoin_entry(&m, "127.0.0.1:17103") ==
          &m.seed_rejoins_by_seed[1]);
    CHECK(metrics_seed_rejoin_entry(&m, "127.0.0.1:17109") == NULL);
    CHECK(metrics_seed_rejoin_entry(&m, NULL) == NULL);
    CHECK(m.seed_rejoin_seed_count == 2);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "joins=1 seed_rejoins=3") != NULL);
    CHECK(strstr(buf, "seed_rejoins_by_seed=127.0.0.1:17101=2,"
                      "127.0.0.1:17103=1") != NULL);
    CHECK(strstr(buf, "seed_last_rejoin_ms_by_seed=127.0.0.1:17101="
                      "1700000200000,127.0.0.1:17103=1700000150000") != NULL);
    CHECK(strstr(buf, "seed_rejoin_backoff_ms_by_seed=127.0.0.1:17101="
                      "20000,127.0.0.1:17103=10000") != NULL);
    /* Per-seed failures (1.46.0): the exact streaks behind the
     * delays above -- 17101 missed twice, 17103 once. */
    CHECK(strstr(buf, "seed_rejoin_failures_by_seed=127.0.0.1:17101=2,"
                      "127.0.0.1:17103=1") != NULL);
    /* Per-seed last-rejoin ages (1.51.0): aged against the
     * fixed now metrics_format was handed (1700000260000) --
     * 17101 last retried 60000 ms ago, 17103 110000 ms ago,
     * first-rejoin order like the other per-seed fields. */
    CHECK(strstr(buf, "seed_last_rejoin_age_ms_by_seed=127.0.0.1:17101="
                      "60000,127.0.0.1:17103=110000") != NULL);
    /* Per-seed next-rejoin due times (1.53.0): last attempt
     * plus the scheduled wait -- 17101 due 20000 after
     * 1700000200000, 17103 due 10000 after 1700000150000. */
    CHECK(strstr(buf, "seed_rejoin_next_due_ms_by_seed=127.0.0.1:17101="
                      "1700000220000,127.0.0.1:17103=1700000160000") != NULL);
    CHECK(metrics_seed_rejoin_next_due_ms(&m.seed_rejoins_by_seed[0]) ==
          1700000220000LL);
    CHECK(metrics_seed_rejoin_next_due_ms(&m.seed_rejoins_by_seed[1]) ==
          1700000160000LL);
    /* Per-seed next-rejoin countdowns (1.57.0): due minus
     * the fixed now metrics_format was handed
     * (1700000260000) -- both deadlines already passed, so
     * both clamp to 0 (due now), never negative, naming
     * the seeds the cluster histogram (1.56.0) buckets. */
    CHECK(strstr(buf, "seed_rejoin_next_due_in_ms_by_seed="
                      "127.0.0.1:17101=0,127.0.0.1:17103=0") != NULL);
    CHECK(metrics_seed_rejoin_next_due_in_ms(
              &m.seed_rejoins_by_seed[0], 1700000210000LL) == 10000);
    CHECK(metrics_seed_rejoin_next_due_in_ms(
              &m.seed_rejoins_by_seed[1], 1700000210000LL) == 0);
    /* Pending count (1.59.0): both seeds backing off, even
     * with deadlines already passed (due now still pending
     * until the retry fires or the seed recovers). */
    CHECK(metrics_seed_rejoin_pending_count(&m) == 2);
    CHECK(strstr(buf, "seed_rejoin_pending=2") != NULL);
    {
        char sbuf[128];
        metrics_seed_rejoins_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf,
                     "{\"127.0.0.1:17101\":2,\"127.0.0.1:17103\":1}") == 0);
        metrics_seed_rejoins_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=2,127.0.0.1:17103=1") == 0);
        metrics_seed_last_rejoin_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":1700000200000,"
                           "\"127.0.0.1:17103\":1700000150000}") == 0);
        metrics_seed_last_rejoin_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=1700000200000,"
                           "127.0.0.1:17103=1700000150000") == 0);
        metrics_seed_rejoin_backoff_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":20000,"
                           "\"127.0.0.1:17103\":10000}") == 0);
        metrics_seed_rejoin_backoff_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=20000,127.0.0.1:17103=10000") == 0);
        metrics_seed_rejoin_failures_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":2,"
                           "\"127.0.0.1:17103\":1}") == 0);
        metrics_seed_rejoin_failures_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=2,127.0.0.1:17103=1") == 0);
        metrics_seed_last_rejoin_age_json(&m, 1700000260000LL,
                                          sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":60000,"
                           "\"127.0.0.1:17103\":110000}") == 0);
        metrics_seed_last_rejoin_age_text(&m, 1700000260000LL,
                                          sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=60000,"
                           "127.0.0.1:17103=110000") == 0);
        /* A now before both timestamps (wall clock stepped
         * back) clamps every age to 0, never negative. */
        metrics_seed_last_rejoin_age_text(&m, 1700000000000LL,
                                          sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=0,127.0.0.1:17103=0") == 0);
        metrics_seed_last_rejoin_age_json(&m, 1700000000000LL,
                                          sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":0,"
                           "\"127.0.0.1:17103\":0}") == 0);
        metrics_seed_rejoin_next_due_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":1700000220000,"
                           "\"127.0.0.1:17103\":1700000160000}") == 0);
        metrics_seed_rejoin_next_due_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=1700000220000,"
                           "127.0.0.1:17103=1700000160000") == 0);
        /* Countdowns at 1700000210000: 17101 still has
         * 10000 of its wait left, 17103's deadline passed
         * and clamps to 0. */
        metrics_seed_rejoin_next_due_in_text(&m, 1700000210000LL,
                                             sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=10000,"
                           "127.0.0.1:17103=0") == 0);
        metrics_seed_rejoin_next_due_in_json(&m, 1700000210000LL,
                                             sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":10000,"
                           "\"127.0.0.1:17103\":0}") == 0);
    }
    /* A NULL seed id counts only the total: the breakdown keeps
     * agreeing with it (the total can run ahead if a caller ever
     * has no id to give, but the node always passes one). */
    metrics_note_seed_rejoin(&m, NULL, 1700000300000LL, 0, 0);
    CHECK(m.seed_rejoins == 4);
    CHECK(m.seed_rejoin_seed_count == 2);
    /* Backoff reset (0.56.0): the seed is ALIVE again, so its
     * consecutive failures, scheduled delay and due time all go
     * to 0 — the next outage starts again at the base interval —
     * while the lifetime count and last-rejoin timestamp are
     * untouched. A reset for a seed with no entry is a no-op
     * and never creates one. */
    metrics_reset_seed_backoff(&m, "127.0.0.1:17101");
    CHECK(m.seed_rejoins_by_seed[0].failures == 0);
    CHECK(m.seed_rejoins_by_seed[0].next_delay_ms == 0);
    CHECK(m.seed_rejoins_by_seed[0].next_due_ms == 0);
    CHECK(m.seed_rejoins_by_seed[0].count == 2);
    CHECK(m.seed_rejoins_by_seed[0].last_rejoin_unix_ms == 1700000200000LL);
    CHECK(m.seed_rejoins_by_seed[1].failures == 1);
    CHECK(m.seed_rejoins_by_seed[1].next_delay_ms == 10000);
    metrics_reset_seed_backoff(&m, "127.0.0.1:17109");
    CHECK(m.seed_rejoin_seed_count == 2);
    metrics_reset_seed_backoff(&m, NULL);
    CHECK(m.seed_rejoin_seed_count == 2);
    /* Next-due (1.53.0) follows the reset: 17101 ALIVE again
     * reads due 0 (no retry pending, entry intact), 17103
     * still backing off keeps its deadline. */
    CHECK(metrics_seed_rejoin_next_due_ms(&m.seed_rejoins_by_seed[0]) == 0);
    CHECK(metrics_seed_rejoin_next_due_ms(&m.seed_rejoins_by_seed[1]) ==
          1700000160000LL);
    {
        char sbuf[128];
        metrics_seed_rejoin_next_due_text(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17101=0,"
                           "127.0.0.1:17103=1700000160000") == 0);
        metrics_seed_rejoin_next_due_json(&m, sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17101\":0,"
                           "\"127.0.0.1:17103\":1700000160000}") == 0);
        /* Countdown (1.57.0) follows the reset the other
         * way: healed 17101 drops out entirely (no
         * time-until-next, never a due-now 0 -- the
         * histogram's exclusion rule), leaving only
         * pending 17103, 10000 left at 1700000150000. */
        CHECK(metrics_seed_rejoin_next_due_in_ms(
                  &m.seed_rejoins_by_seed[0], 1700000150000LL) == -1);
        metrics_seed_rejoin_next_due_in_text(&m, 1700000150000LL,
                                             sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "127.0.0.1:17103=10000") == 0);
        metrics_seed_rejoin_next_due_in_json(&m, 1700000150000LL,
                                             sbuf, sizeof sbuf);
        CHECK(strcmp(sbuf, "{\"127.0.0.1:17103\":10000}") == 0);
    }
    /* Pending count (1.59.0) follows the reset too: healed
     * 17101 no longer counts, pending 17103 still does --
     * the count behind the one-entry countdown map above. */
    CHECK(metrics_seed_rejoin_pending_count(&m) == 1);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "seed_rejoin_pending=1") != NULL);
    /* Cluster seed-rejoin-count histogram (1.43.0): lifetime
     * per-seed counts read against the member table, bucketed
     * on the decade 0/10/100/1000/10000 scale. Members with
     * counts (no entry)/10/100/1000/10000/10001/5 give
     * [1,2,1,1,1,1] (bound in its own bucket, never-re-joined
     * counted at 0); self (even with a huge entry) excluded,
     * SUSPECT and DEAD members keep theirs, and an entry for
     * a seed no longer in the table (GC'd) contributes no
     * sample, so the summed counts can sit below the
     * seed_rejoins total. Table built by hand: the helper
     * reads ids and states only. */
    {
        pulse_metrics_t hm;
        metrics_init(&hm);
        static const int64_t counts[] =
            {10, 100, 1000, 10000, 10001, 5};
        member_table_t ht;
        memset(&ht, 0, sizeof ht);
        snprintf(ht.members[0].id, PULSE_ID_LEN, "127.0.0.1:17880");
        ht.count = 1;
        for (int i = 0; i < 7; i++) {
            snprintf(ht.members[ht.count].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17890 + i);
            if (i == 5) ht.members[ht.count].state = MEMBER_SUSPECT;
            if (i == 6) ht.members[ht.count].state = MEMBER_DEAD;
            ht.count++;
        }
        /* Entries: self huge, members 17891..17896 the counts
         * above (17890 has none), plus a GC'd seed. */
        snprintf(hm.seed_rejoins_by_seed[0].id, PULSE_ID_LEN,
                 "127.0.0.1:17880");
        hm.seed_rejoins_by_seed[0].count = 999999;
        for (int i = 0; i < 6; i++) {
            snprintf(hm.seed_rejoins_by_seed[1 + i].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17891 + i);
            hm.seed_rejoins_by_seed[1 + i].count = counts[i];
        }
        snprintf(hm.seed_rejoins_by_seed[7].id, PULSE_ID_LEN,
                 "127.0.0.1:17999");
        hm.seed_rejoins_by_seed[7].count = 777;
        hm.seed_rejoin_seed_count = 8;
        int64_t raw[PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS];
        int64_t sum = -1;
        int n = metrics_seed_rejoin_count_hist(
            &hm, &ht, "127.0.0.1:17880", raw, &sum);
        CHECK(n == 7);
        CHECK(raw[0] == 1 && raw[1] == 2 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 21116);
        CHECK(metrics_seed_rejoin_count_hist(
                  &hm, &ht, "127.0.0.1:17880", raw, NULL) == 7);
        /* NULL metrics: every member counts at 0. */
        CHECK(metrics_seed_rejoin_count_hist(
                  NULL, &ht, "127.0.0.1:17880", raw, &sum) == 7);
        CHECK(raw[0] == 7 && raw[1] == 0 && sum == 0);
        sum = -1;
        CHECK(metrics_seed_rejoin_count_hist(&hm, NULL, NULL,
                                             raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }
    /* Cluster seed-rejoin-backoff histogram (1.44.0): current
     * per-seed next_delay_ms values read against the member
     * table, bucketed on the schedule's own 0/5000/10000/
     * 20000/30000 steps. Members with delays (no
     * entry)/5000/10000/20000/30000/30001/4500 give
     * [1,2,1,1,1,1] (bound in its own bucket, a jittered-up
     * cap above 30000 in the last, never-re-joined counted
     * at 0); self (even with a huge entry) excluded,
     * SUSPECT and DEAD members keep theirs, and an entry
     * for a seed no longer in the table (GC'd) contributes
     * no sample. Resetting a seed that came back collapses
     * it to <=0 without touching the others. Table built by
     * hand: the helper reads ids and states only. */
    {
        pulse_metrics_t hm;
        metrics_init(&hm);
        static const int64_t delays[] =
            {5000, 10000, 20000, 30000, 30001, 4500};
        member_table_t ht;
        memset(&ht, 0, sizeof ht);
        snprintf(ht.members[0].id, PULSE_ID_LEN, "127.0.0.1:17880");
        ht.count = 1;
        for (int i = 0; i < 7; i++) {
            snprintf(ht.members[ht.count].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17890 + i);
            if (i == 5) ht.members[ht.count].state = MEMBER_SUSPECT;
            if (i == 6) ht.members[ht.count].state = MEMBER_DEAD;
            ht.count++;
        }
        /* Entries: self huge, members 17891..17896 the delays
         * above (17890 has none), plus a GC'd seed. */
        snprintf(hm.seed_rejoins_by_seed[0].id, PULSE_ID_LEN,
                 "127.0.0.1:17880");
        hm.seed_rejoins_by_seed[0].next_delay_ms = 999999;
        for (int i = 0; i < 6; i++) {
            snprintf(hm.seed_rejoins_by_seed[1 + i].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17891 + i);
            hm.seed_rejoins_by_seed[1 + i].next_delay_ms = delays[i];
        }
        snprintf(hm.seed_rejoins_by_seed[7].id, PULSE_ID_LEN,
                 "127.0.0.1:17999");
        hm.seed_rejoins_by_seed[7].next_delay_ms = 7777;
        hm.seed_rejoin_seed_count = 8;
        int64_t raw[PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS];
        int64_t sum = -1;
        int n = metrics_seed_rejoin_backoff_hist(
            &hm, &ht, "127.0.0.1:17880", raw, &sum);
        CHECK(n == 7);
        CHECK(raw[0] == 1 && raw[1] == 2 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 99501);
        /* The 5000 ms seed came back: its reset delay reads
         * as no backoff pending, in <=0 with the quiet
         * member, and the sum drops by exactly its delay. */
        metrics_reset_seed_backoff(&hm, "127.0.0.1:17891");
        CHECK(metrics_seed_rejoin_backoff_hist(
                  &hm, &ht, "127.0.0.1:17880", raw, &sum) == 7);
        CHECK(raw[0] == 2 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 94501);
        CHECK(metrics_seed_rejoin_backoff_hist(
                  &hm, &ht, "127.0.0.1:17880", raw, NULL) == 7);
        /* NULL metrics: every member counts at 0. */
        CHECK(metrics_seed_rejoin_backoff_hist(
                  NULL, &ht, "127.0.0.1:17880", raw, &sum) == 7);
        CHECK(raw[0] == 7 && raw[1] == 0 && sum == 0);
        sum = -1;
        CHECK(metrics_seed_rejoin_backoff_hist(&hm, NULL, NULL,
                                               raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }
    /* Cluster seed-rejoin-failures histogram (1.45.0):
     * current per-seed failures streaks read against the
     * member table, bucketed on the schedule's own 0/1/2/
     * 3/10 attempt stages. Members with streaks (no
     * entry)/1/2/3/10/11/2 give [1,1,2,1,1,1] (bound in
     * its own bucket, past 10 in the last, never-re-joined
     * counted at 0); self (even with a huge entry)
     * excluded, SUSPECT and DEAD members keep theirs, and
     * an entry for a seed no longer in the table (GC'd)
     * contributes no sample. Resetting a seed that came
     * back collapses it to <=0 without touching the
     * others. Table built by hand: the helper reads ids
     * and states only. */
    {
        pulse_metrics_t hm;
        metrics_init(&hm);
        static const int64_t streaks[] = {1, 2, 3, 10, 11, 2};
        member_table_t ht;
        memset(&ht, 0, sizeof ht);
        snprintf(ht.members[0].id, PULSE_ID_LEN, "127.0.0.1:17880");
        ht.count = 1;
        for (int i = 0; i < 7; i++) {
            snprintf(ht.members[ht.count].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17890 + i);
            if (i == 5) ht.members[ht.count].state = MEMBER_SUSPECT;
            if (i == 6) ht.members[ht.count].state = MEMBER_DEAD;
            ht.count++;
        }
        /* Entries: self huge, members 17891..17896 the
         * streaks above (17890 has none), plus a GC'd
         * seed. */
        snprintf(hm.seed_rejoins_by_seed[0].id, PULSE_ID_LEN,
                 "127.0.0.1:17880");
        hm.seed_rejoins_by_seed[0].failures = 999;
        for (int i = 0; i < 6; i++) {
            snprintf(hm.seed_rejoins_by_seed[1 + i].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17891 + i);
            hm.seed_rejoins_by_seed[1 + i].failures = streaks[i];
        }
        snprintf(hm.seed_rejoins_by_seed[7].id, PULSE_ID_LEN,
                 "127.0.0.1:17999");
        hm.seed_rejoins_by_seed[7].failures = 7;
        hm.seed_rejoin_seed_count = 8;
        int64_t raw[PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS];
        int64_t sum = -1;
        int n = metrics_seed_rejoin_failures_hist(
            &hm, &ht, "127.0.0.1:17880", raw, &sum);
        CHECK(n == 7);
        CHECK(raw[0] == 1 && raw[1] == 1 && raw[2] == 2 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 29);
        /* The 1-streak seed came back: its reset streak
         * reads as no streak, in <=0 with the quiet
         * member, and the sum drops by exactly 1. */
        metrics_reset_seed_backoff(&hm, "127.0.0.1:17891");
        CHECK(metrics_seed_rejoin_failures_hist(
                  &hm, &ht, "127.0.0.1:17880", raw, &sum) == 7);
        CHECK(raw[0] == 2 && raw[1] == 0 && raw[2] == 2 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 28);
        CHECK(metrics_seed_rejoin_failures_hist(
                  &hm, &ht, "127.0.0.1:17880", raw, NULL) == 7);
        /* NULL metrics: every member counts at 0. */
        CHECK(metrics_seed_rejoin_failures_hist(
                  NULL, &ht, "127.0.0.1:17880", raw, &sum) == 7);
        CHECK(raw[0] == 7 && raw[1] == 0 && sum == 0);
        sum = -1;
        CHECK(metrics_seed_rejoin_failures_hist(&hm, NULL, NULL,
                                                raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }
    /* Cluster seed-last-rejoin-age histogram (1.50.0):
     * current per-seed last-rejoin ages (now minus the
     * stored timestamp) read against the member table,
     * bucketed on the schedule's own 5/10/20/30/60 s
     * steps. Members with ages (no entry)/5000/10000/
     * 20000/60000/60001/5001 give [1,2,1,0,1,1] over 6
     * members (bound in its own bucket, past a minute in
     * the last, never-re-joined excluded -- no last
     * attempt to age, never age 0); self (even with a
     * fresh entry) excluded, SUSPECT and DEAD members
     * keep theirs, an entry for a seed no longer in the
     * table (GC'd) contributes no sample, and a future
     * timestamp (wall clock stepped back) clamps to age
     * 0 in the first bucket. Resetting a seed that came
     * back does not touch its timestamp, so its age
     * keeps counting -- unlike the streak and the wait.
     * Table built by hand: the helper reads ids and
     * states only. */
    {
        pulse_metrics_t hm;
        metrics_init(&hm);
        const int64_t now = 1700000100000LL;
        static const int64_t ages[] = {5000, 10000, 20000,
                                       60000, 60001, 5001};
        member_table_t ht;
        memset(&ht, 0, sizeof ht);
        snprintf(ht.members[0].id, PULSE_ID_LEN, "127.0.0.1:17880");
        ht.count = 1;
        for (int i = 0; i < 7; i++) {
            snprintf(ht.members[ht.count].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17890 + i);
            if (i == 5) ht.members[ht.count].state = MEMBER_SUSPECT;
            if (i == 6) ht.members[ht.count].state = MEMBER_DEAD;
            ht.count++;
        }
        /* Entries: self fresh, members 17891..17896 the
         * ages above (17890 has none), plus a GC'd seed. */
        snprintf(hm.seed_rejoins_by_seed[0].id, PULSE_ID_LEN,
                 "127.0.0.1:17880");
        hm.seed_rejoins_by_seed[0].last_rejoin_unix_ms = now;
        for (int i = 0; i < 6; i++) {
            snprintf(hm.seed_rejoins_by_seed[1 + i].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17891 + i);
            hm.seed_rejoins_by_seed[1 + i].last_rejoin_unix_ms =
                now - ages[i];
        }
        snprintf(hm.seed_rejoins_by_seed[7].id, PULSE_ID_LEN,
                 "127.0.0.1:17999");
        hm.seed_rejoins_by_seed[7].last_rejoin_unix_ms = now - 1;
        hm.seed_rejoin_seed_count = 8;
        int64_t raw[PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS];
        int64_t sum = -1;
        int n = metrics_seed_last_rejoin_age_hist(
            &hm, &ht, "127.0.0.1:17880", now, raw, &sum);
        CHECK(n == 6);
        CHECK(raw[0] == 1 && raw[1] == 2 && raw[2] == 1 &&
              raw[3] == 0 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 160002);
        /* The freshest seed came back: resetting its
         * backoff leaves the timestamp (and so the age
         * shape) untouched. */
        metrics_reset_seed_backoff(&hm, "127.0.0.1:17891");
        CHECK(metrics_seed_last_rejoin_age_hist(
                  &hm, &ht, "127.0.0.1:17880", now, raw,
                  &sum) == 6);
        CHECK(raw[0] == 1 && sum == 160002);
        /* A future timestamp clamps to age 0: still the
         * first bucket, sum drops by that seed's age. */
        hm.seed_rejoins_by_seed[1].last_rejoin_unix_ms =
            now + 60000;
        CHECK(metrics_seed_last_rejoin_age_hist(
                  &hm, &ht, "127.0.0.1:17880", now, raw,
                  &sum) == 6);
        CHECK(raw[0] == 1 && raw[1] == 2 && sum == 155002);
        CHECK(metrics_seed_last_rejoin_age_hist(
                  &hm, &ht, "127.0.0.1:17880", now, raw,
                  NULL) == 6);
        /* NULL metrics: no entries, so no samples -- not
         * every member at 0 like the count/backoff/
         * failures histograms. */
        CHECK(metrics_seed_last_rejoin_age_hist(
                  NULL, &ht, "127.0.0.1:17880", now, raw,
                  &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
        sum = -1;
        CHECK(metrics_seed_last_rejoin_age_hist(
                  &hm, NULL, NULL, now, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }
    /* Cluster seed-rejoin next-due-in histogram (1.56.0):
     * current per-seed times until the next re-JOIN fires
     * (due = last attempt + scheduled wait, minus now)
     * read against the member table, bucketed on the
     * backoff histogram's own 0/5/10/20/30 s bounds.
     * Members with remaining waits (no entry)/-500/5000/
     * 10000/20000/30000/30001 give [1,1,1,1,1,1] over 6
     * members (bound in its own bucket, past the cap in
     * the last, never-re-joined excluded -- no pending
     * retry, never due-now 0 -- and the overdue -500
     * clamped to 0 in the first bucket); self (even with
     * a pending entry) excluded, SUSPECT and DEAD members
     * keep theirs, and an entry for a seed no longer in
     * the table (GC'd) contributes no sample. Resetting a
     * seed that came back drops it out entirely (due 0,
     * no time-until-next) -- unlike the age shape, where
     * it keeps ageing. Table built by hand: the helper
     * reads ids and states only. */
    {
        pulse_metrics_t hm;
        metrics_init(&hm);
        const int64_t now = 1700000100000LL;
        static const int64_t untils[] = {-500, 5000, 10000,
                                         20000, 30000, 30001};
        member_table_t ht;
        memset(&ht, 0, sizeof ht);
        snprintf(ht.members[0].id, PULSE_ID_LEN, "127.0.0.1:17880");
        ht.count = 1;
        for (int i = 0; i < 7; i++) {
            snprintf(ht.members[ht.count].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17890 + i);
            if (i == 5) ht.members[ht.count].state = MEMBER_SUSPECT;
            if (i == 6) ht.members[ht.count].state = MEMBER_DEAD;
            ht.count++;
        }
        /* Entries: self pending, members 17891..17896 the
         * remaining waits above (17890 has none; each last
         * attempt 1 s ago, wait = 1000 + until), plus a
         * GC'd seed still awaiting a retry. */
        snprintf(hm.seed_rejoins_by_seed[0].id, PULSE_ID_LEN,
                 "127.0.0.1:17880");
        hm.seed_rejoins_by_seed[0].last_rejoin_unix_ms = now;
        hm.seed_rejoins_by_seed[0].next_delay_ms = 30000;
        for (int i = 0; i < 6; i++) {
            snprintf(hm.seed_rejoins_by_seed[1 + i].id, PULSE_ID_LEN,
                     "127.0.0.1:%d", 17891 + i);
            hm.seed_rejoins_by_seed[1 + i].last_rejoin_unix_ms =
                now - 1000;
            hm.seed_rejoins_by_seed[1 + i].next_delay_ms =
                1000 + untils[i];
        }
        snprintf(hm.seed_rejoins_by_seed[7].id, PULSE_ID_LEN,
                 "127.0.0.1:17999");
        hm.seed_rejoins_by_seed[7].last_rejoin_unix_ms = now;
        hm.seed_rejoins_by_seed[7].next_delay_ms = 5000;
        hm.seed_rejoin_seed_count = 8;
        int64_t raw[PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS];
        int64_t sum = -1;
        int n = metrics_seed_rejoin_next_due_in_hist(
            &hm, &ht, "127.0.0.1:17880", now, raw, &sum);
        CHECK(n == 6);
        CHECK(raw[0] == 1 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 95001);
        /* The 5000-remaining seed came back: resetting its
         * backoff clears the due time, so it drops out of
         * the shape and the sum falls by exactly 5000. */
        metrics_reset_seed_backoff(&hm, "127.0.0.1:17892");
        CHECK(metrics_seed_rejoin_next_due_in_hist(
                  &hm, &ht, "127.0.0.1:17880", now, raw,
                  &sum) == 5);
        CHECK(raw[0] == 1 && raw[1] == 0 && raw[5] == 1);
        CHECK(sum == 90001);
        CHECK(metrics_seed_rejoin_next_due_in_hist(
                  &hm, &ht, "127.0.0.1:17880", now, raw,
                  NULL) == 5);
        /* NULL metrics: no entries, so no pending retries
         * -- not every member at 0 like the count/backoff/
         * failures histograms. */
        CHECK(metrics_seed_rejoin_next_due_in_hist(
                  NULL, &ht, "127.0.0.1:17880", now, raw,
                  &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
        sum = -1;
        CHECK(metrics_seed_rejoin_next_due_in_hist(
                  &hm, NULL, NULL, now, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "seed_rejoin_backoff_ms_by_seed=127.0.0.1:17101=0,"
                      "127.0.0.1:17103=10000") != NULL);
    /* After the reset above, 17101's streak reads 0 (healthy,
     * entry intact) while 17103 still carries its 1. */
    CHECK(strstr(buf, "seed_rejoin_failures_by_seed=127.0.0.1:17101=0,"
                      "127.0.0.1:17103=1") != NULL);

    /* A refuted suspicion: a peer that sat SUSPECT came back ALIVE.
     * Locally revived peers record how long the suspicion lasted;
     * a refutation learned from gossip counts but adds no sample. */
    CHECK(m.suspect_refuted == 0);
    CHECK(m.refute_samples == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "suspect_refuted=0") != NULL);
    CHECK(strstr(buf, "refute_latency_ms mean=- max=- samples=0 "
                      "hist=[0,0,0,0,0]") != NULL);
    metrics_note_suspect_refuted(&m, 120);
    metrics_note_suspect_refuted(&m, 300);
    CHECK(m.suspect_refuted == 2);
    CHECK(m.refute_samples == 2);
    CHECK(m.refute_sum_ms == 420);
    CHECK(m.refute_max_ms == 300);
    metrics_note_suspect_refuted(&m, -1);
    CHECK(m.suspect_refuted == 3);
    CHECK(m.refute_samples == 2);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "suspect_refuted=3") != NULL);
    CHECK(strstr(buf, "refute_latency_ms mean=210 max=300 samples=2 "
                      "hist=[0,1,1,0,0]") != NULL);
    /* Refute-latency histogram (1.26.0): same buckets and
     * boundary rule as detection — 50 -> <100, 100 -> 100-249,
     * 250 -> 250-499, 500 -> 500-999, 1000 -> >=1000 — on top
     * of the 120/300 above, buckets summing to refute_samples;
     * the gossiped refutation above (-1) bucketed nothing. */
    metrics_note_suspect_refuted(&m, 50);
    metrics_note_suspect_refuted(&m, 100);
    metrics_note_suspect_refuted(&m, 250);
    metrics_note_suspect_refuted(&m, 500);
    metrics_note_suspect_refuted(&m, 1000);
    CHECK(m.refute_hist[0] == 1);
    CHECK(m.refute_hist[1] == 2); /* 120, 100 */
    CHECK(m.refute_hist[2] == 2); /* 300, 250 */
    CHECK(m.refute_hist[3] == 1);
    CHECK(m.refute_hist[4] == 1);
    CHECK(m.refute_hist[0] + m.refute_hist[1] + m.refute_hist[2] +
          m.refute_hist[3] + m.refute_hist[4] == m.refute_samples);
    metrics_refute_hist_json(&m, hbuf, sizeof hbuf);
    CHECK(strcmp(hbuf, "1,2,2,1,1") == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "refute_latency_ms mean=331 max=1000 samples=7 "
                      "hist=[1,2,2,1,1]") != NULL);

    /* Relayed indirect probes expired (1.3.0): a PING_REQ this node
     * took on as a relay whose target never answered, swept after
     * 2 x the ack timeout. The counter starts at 0 and rides the
     * METRICS line next to suspect_refuted. */
    CHECK(m.indirect_expired == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_expired=0") != NULL);
    metrics_note_indirect_expired(&m);
    metrics_note_indirect_expired(&m);
    CHECK(m.indirect_expired == 2);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_expired=2") != NULL);

    /* Dropped indirect probes (1.4.0): a PING_REQ that arrived
     * while the 32-slot relay table was full, so the node could
     * not take it on and dropped it. The counter starts at 0 and
     * rides the METRICS line next to indirect_expired. */
    CHECK(m.indirect_dropped == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_dropped=0") != NULL);
    metrics_note_indirect_dropped(&m);
    metrics_note_indirect_dropped(&m);
    metrics_note_indirect_dropped(&m);
    CHECK(m.indirect_dropped == 3);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_dropped=3") != NULL);

    /* Forwarded indirect probes (1.5.0): a PING_REQ this node
     * took on as a relay whose target answered, so the ACK was
     * forwarded back to the requester. The counter starts at 0
     * and rides the METRICS line next to indirect_dropped. */
    CHECK(m.indirect_forwarded == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_forwarded=0") != NULL);
    metrics_note_indirect_forwarded(&m);
    metrics_note_indirect_forwarded(&m);
    CHECK(m.indirect_forwarded == 2);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_forwarded=2") != NULL);

    /* Requested indirect probes (1.6.0): a PING_REQ this node
     * sent as a requester because a direct probe went
     * unanswered. The counter starts at 0 and rides the METRICS
     * line next to indirect_forwarded, one count per PING_REQ
     * datagram — an escalation to two relays counts two. */
    CHECK(m.indirect_requested == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_requested=0") != NULL);
    metrics_note_indirect_requested(&m);
    metrics_note_indirect_requested(&m);
    metrics_note_indirect_requested(&m);
    CHECK(m.indirect_requested == 3);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_requested=3") != NULL);

    /* Answered indirect probes (1.7.0): a direct probe this node
     * escalated to indirect probes was answered before the
     * suspect timeout, so the peer was not suspected. The
     * counter starts at 0 and rides the METRICS line next to
     * indirect_requested, one count per answered escalation. */
    CHECK(m.indirect_answered == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_answered=0") != NULL);
    metrics_note_indirect_answered(&m);
    metrics_note_indirect_answered(&m);
    CHECK(m.indirect_answered == 2);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_answered=2") != NULL);

    /* Unanswered indirect probes (1.8.0): a direct probe this node
     * escalated to indirect probes was never answered before the
     * suspect timeout, so the peer was suspected. The counter
     * starts at 0 and rides the METRICS line next to
     * indirect_answered, one count per unanswered escalation. */
    CHECK(m.indirect_unanswered == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_unanswered=0") != NULL);
    metrics_note_indirect_unanswered(&m);
    metrics_note_indirect_unanswered(&m);
    metrics_note_indirect_unanswered(&m);
    CHECK(m.indirect_unanswered == 3);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_unanswered=3") != NULL);

    /* Relay-less indirect probes (1.9.0): a direct probe this
     * node escalated but no relay was available to ask, so no
     * PING_REQ went out and the probe expired unanswered. The
     * counter starts at 0 and rides the METRICS line next to
     * indirect_unanswered, one count per relay-less escalation. */
    CHECK(m.indirect_relayless == 0);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_relayless=0") != NULL);
    metrics_note_indirect_relayless(&m);
    metrics_note_indirect_relayless(&m);
    metrics_note_indirect_relayless(&m);
    metrics_note_indirect_relayless(&m);
    CHECK(m.indirect_relayless == 4);
    metrics_format(&m, 1700000260000LL, buf, sizeof buf);
    CHECK(strstr(buf, "indirect_relayless=4") != NULL);

    printf("test_metrics: %d checks, %d failures\n", checks, failures);
    return failures ? 1 : 0;
}
