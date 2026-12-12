/* Unit tests for phi-accrual failure detection (no networking).
 * Intervals are in milliseconds; the stddev floor is 100 ms (see
 * phi.c), so with a 100 ms mean a phi of 8 needs a gap of roughly
 * mean + 5.6 * 100 ms. */
#include <stdio.h>
#include <string.h>

#include "member.h"
#include "phi.h"

static int checks = 0, failures = 0;

#define CHECK(cond) do { \
    checks++; \
    if (!(cond)) { \
        failures++; \
        printf("FAIL line %d: %s\n", __LINE__, #cond); \
    } \
} while (0)

static void feed_regular(phi_accrual_t *p, int64_t start, int n, int64_t step) {
    for (int i = 0; i < n; i++)
        phi_heartbeat(p, start + (int64_t)i * step);
}

int main(void) {
    /* No history at all: phi is 0, never suspicious. */
    phi_accrual_t p;
    phi_init(&p);
    CHECK(phi_value(&p, 1000) == 0.0);
    phi_heartbeat(&p, 1000);
    CHECK(phi_value(&p, 10000) == 0.0); /* one arrival: no intervals yet */
    phi_heartbeat(&p, 1100);
    CHECK(phi_value(&p, 10000) == 0.0); /* one interval: still too few */

    /* Regular 100 ms heartbeats: phi stays low while the peer is on
     * time, rises as it goes quiet, and crosses 8 well after the gap
     * passes the mean by several spread units. */
    phi_accrual_t q;
    phi_init(&q);
    feed_regular(&q, 1000, 21, 100); /* 20 intervals of 100 ms, last at 3000 */
    double phi_50 = phi_value(&q, 3050);  /* 50 ms after last beat */
    double phi_100 = phi_value(&q, 3100); /* one mean after last beat */
    double phi_300 = phi_value(&q, 3300);
    double phi_1000 = phi_value(&q, 4000);
    CHECK(phi_50 < 1.0);
    CHECK(phi_100 < 1.0);
    CHECK(phi_300 < 2.0);
    CHECK(phi_100 < phi_300);
    CHECK(phi_300 < phi_1000);
    CHECK(phi_1000 > 8.0);
    /* phi is monotone in silence: later is never less suspicious. */
    double prev = -1.0;
    for (int64_t t = 3000; t <= 5000; t += 100) {
        double v = phi_value(&q, t);
        CHECK(v >= prev);
        prev = v;
    }

    /* Jittery arrivals (80/120 ms alternating, mean 100): the same
     * shape — low while on time, high after a long silence. */
    phi_accrual_t r;
    phi_init(&r);
    int64_t t = 1000;
    phi_heartbeat(&r, t);
    for (int i = 0; i < 20; i++) {
        t += (i % 2 == 0) ? 80 : 120;
        phi_heartbeat(&r, t);
    }
    CHECK(phi_value(&r, t + 100) < 2.0);
    CHECK(phi_value(&r, t + 1000) > 8.0);

    /* Zero-length gaps (same-ms arrivals) are skipped, not recorded
     * as 0 ms intervals: the window keeps its real samples. */
    phi_accrual_t s;
    phi_init(&s);
    feed_regular(&s, 1000, 11, 100);
    phi_heartbeat(&s, 2000); /* same instant as the last arrival */
    phi_heartbeat(&s, 2000);
    CHECK(phi_value(&s, 2100) < 1.0);

    /* Old samples age out of the window: after a long run of 200 ms
     * intervals the mean follows the new cadence, not the old one. */
    phi_accrual_t w;
    phi_init(&w);
    feed_regular(&w, 1000, 21, 100);  /* 20 x 100 ms */
    feed_regular(&w, 3100, 101, 200); /* 100 x 200 ms, window is 100 */
    /* Last arrival at 3100 + 100*200 = 23100; one mean later phi is low. */
    CHECK(phi_value(&w, 23300) < 1.0);
    CHECK(phi_value(&w, 25000) > 8.0);

    /* Wiring through the membership table: mark_alive is a heartbeat.
     * A peer contacted every 100 ms has low phi right after contact
     * and high phi after a long silence. */
    member_table_t tab;
    member_table_init(&tab);
    struct sockaddr_storage a;
    member_parse_addr("127.0.0.1:17101", &a);
    member_add(&tab, "127.0.0.1:17101", &a, 1);
    struct sockaddr_storage b;
    member_parse_addr("127.0.0.1:17102", &b);
    member_add(&tab, "127.0.0.1:17102", &b, 1);
    for (int i = 0; i < 11; i++)
        member_mark_alive(&tab, "127.0.0.1:17102", &b, 1, 1000 + i * 100);
    member_t *m = member_find(&tab, "127.0.0.1:17102");
    CHECK(m != NULL);
    CHECK(phi_value(&m->phi, 2050) < 1.0);
    CHECK(phi_value(&m->phi, 3000) > 8.0);
    /* A peer never contacted has no phi at all, whatever the time. */
    member_t *quiet = member_find(&tab, "127.0.0.1:17101");
    CHECK(phi_value(&quiet->phi, 100000) == 0.0);

    /* Phi history (0.47.0): phi_sample records the live phi with its
     * timestamp, oldest first, bounded at 16 samples. */
    phi_accrual_t h;
    phi_init(&h);
    char hj[1024];
    CHECK(phi_history_json(&h, 1000, hj, sizeof hj) == 2);
    CHECK(strcmp(hj, "[]") == 0); /* no sample yet */
    feed_regular(&h, 1000, 11, 100); /* 10 intervals, last at 2000 */
    phi_sample(&h, 2100); /* 100 ms after last beat: phi near 0 */
    phi_sample(&h, 2600); /* 600 ms after: phi climbing */
    phi_sample(&h, 3000); /* 1000 ms after: phi past 8 */
    CHECK(h.hist_count == 3);
    CHECK(phi_history_json(&h, 1000, hj, sizeof hj) > 0);
    /* Oldest first: ages 1100, 1600, 2000 ms since start, and the
     * values rise with the silence. */
    CHECK(strncmp(hj, "[[1100,0.", 9) == 0);
    CHECK(strstr(hj, ",[1600,") != NULL);
    CHECK(strstr(hj, ",[2000,") != NULL);
    /* Same-millisecond re-sample is skipped, not duplicated. */
    phi_sample(&h, 3000);
    CHECK(h.hist_count == 3);
    /* The ring is bounded: 20 more samples keep only the last 16,
     * still oldest first, and the newest is the latest sample. */
    for (int i = 0; i < 20; i++)
        phi_sample(&h, 3100 + i * 100);
    CHECK(h.hist_count == 16);
    CHECK(phi_history_json(&h, 1000, hj, sizeof hj) > 0);
    CHECK(strncmp(hj, "[[2500,", 7) == 0); /* 3100+400-1000, oldest kept */
    CHECK(strstr(hj, "[4000,") != NULL);   /* newest: 5000-1000 age */
    /* A buffer too small for the history reports -1. */
    char tiny[4];
    CHECK(phi_history_json(&h, 1000, tiny, sizeof tiny) == -1);

    /* Phi history stats (0.51.0): latest and max over the sampled
     * history, and how many samples the ring holds. */
    phi_accrual_t hs;
    phi_init(&hs);
    double latest = 0.0, mx = 0.0;
    int n = -1;
    phi_history_stats(&hs, &latest, &mx, &n);
    CHECK(n == 0); /* no sample yet: latest and max are both 0 */
    CHECK(latest == 0.0);
    CHECK(mx == 0.0);
    feed_regular(&hs, 1000, 11, 100); /* 10 intervals, last at 2000 */
    phi_sample(&hs, 2100); /* 100 ms after last beat: phi near 0 */
    phi_sample(&hs, 2600); /* 600 ms after: phi climbing */
    phi_sample(&hs, 3000); /* 1000 ms after: phi past 8 */
    phi_history_stats(&hs, &latest, &mx, &n);
    CHECK(n == 3);
    CHECK(latest > 8.0);
    CHECK(mx == latest); /* rising through the silence: max is the latest */
    /* Heartbeats resume: phi falls, so the latest drops below the max. */
    phi_heartbeat(&hs, 3100);
    phi_heartbeat(&hs, 3200);
    phi_sample(&hs, 3250);
    phi_history_stats(&hs, &latest, &mx, &n);
    CHECK(n == 4);
    CHECK(latest < 1.0);
    CHECK(mx > 8.0);
    /* The wrapped ring from above: 16 samples, still rising, so the
     * latest is the max — and both are pinned at the 30.00 cap. */
    phi_history_stats(&h, &latest, &mx, &n);
    CHECK(n == 16);
    CHECK(latest == 30.0);
    CHECK(mx == 30.0);

    /* Phi history histogram (0.52.0): cumulative bucket counts
     * over the sampled history, plus the sum of the samples. */
    phi_accrual_t hh;
    phi_init(&hh);
    static const double bounds[] = PULSE_PHI_HIST_BOUNDS;
    int counts[PULSE_PHI_HIST_NBOUNDS + 1];
    double sum = -1.0;
    int hn = -1;
    phi_history_hist(&hh, bounds, PULSE_PHI_HIST_NBOUNDS, counts, &sum,
                     &hn);
    CHECK(hn == 0); /* no sample yet: every bucket is 0, sum is 0 */
    CHECK(sum == 0.0);
    for (int b = 0; b <= PULSE_PHI_HIST_NBOUNDS; b++)
        CHECK(counts[b] == 0);
    feed_regular(&hh, 1000, 11, 100); /* 10 intervals, last at 2000 */
    phi_sample(&hh, 2100); /* 100 ms after last beat: phi near 0 */
    phi_sample(&hh, 2600); /* 600 ms after: phi climbing */
    phi_sample(&hh, 3000); /* 1000 ms after: phi past 8 */
    phi_history_hist(&hh, bounds, PULSE_PHI_HIST_NBOUNDS, counts, &sum,
                     &hn);
    CHECK(hn == 3);
    CHECK(counts[0] == 1); /* only the near-0 sample is <= 0.5 */
    CHECK(counts[1] == 1); /* the climbing sample is past 1 */
    CHECK(counts[2] == 1); /* ... and past 2 */
    CHECK(counts[3] == 1); /* ... and past 4 */
    CHECK(counts[4] == 2); /* the near-0 sample and the climbing
                              one (about 6.8) are <= 8; the past-8
                              sample is not */
    CHECK(counts[5] == 3); /* +Inf holds every sample */
    CHECK(sum > 8.0);      /* sum of the three sampled values */
    /* A sample exactly at a bound lands in that bucket: seed the
     * ring directly with a 1.0 value — the bucket rule is <=, so
     * it counts in the 1.0 bucket and in every higher one. */
    phi_accrual_t hb;
    phi_init(&hb);
    hb.hist_phi[0] = 1.0;
    hb.hist_ms[0] = 2100;
    hb.hist_count = 1;
    hb.hist_head = 1;
    phi_history_hist(&hb, bounds, PULSE_PHI_HIST_NBOUNDS, counts, &sum,
                     &hn);
    CHECK(hn == 1);
    CHECK(counts[0] == 0); /* 1.0 is above the 0.5 bucket */
    CHECK(counts[1] == 1); /* exactly at the 1.0 bound: in it */
    CHECK(counts[2] == 1);
    CHECK(counts[5] == 1);
    CHECK(sum == 1.0);

    /* Raw phi buckets (1.29.0): same window/bounds, raw counts
     * summing to samples; boundary sample in its bound's bucket. */
    int64_t raw[PULSE_PHI_HIST_BUCKETS];
    phi_accrual_t he;
    phi_init(&he);
    CHECK(phi_history_buckets(&he, raw) == 0);
    for (int b = 0; b < PULSE_PHI_HIST_BUCKETS; b++)
        CHECK(raw[b] == 0);
    CHECK(phi_history_buckets(&hh, raw) == 3);
    CHECK(raw[0] == 1 && raw[1] == 0 && raw[2] == 0);
    CHECK(raw[3] == 0 && raw[4] == 1 && raw[5] == 1);
    CHECK(phi_history_buckets(&hb, raw) == 1);
    CHECK(raw[0] == 0 && raw[1] == 1 && raw[5] == 0);
    /* Seed exact bounds 0.5 / 8.0 and just past 8: <= rule. */
    phi_accrual_t hbound;
    phi_init(&hbound);
    hbound.hist_phi[0] = 0.5;
    hbound.hist_phi[1] = 8.0;
    hbound.hist_phi[2] = 8.01;
    hbound.hist_count = 3;
    hbound.hist_head = 3;
    CHECK(phi_history_buckets(&hbound, raw) == 3);
    CHECK(raw[0] == 1 && raw[4] == 1 && raw[5] == 1);
    CHECK(raw[1] == 0 && raw[2] == 0 && raw[3] == 0);

    /* Adaptive phi threshold (1.1.0): the effective threshold is
     * the configured floor, or the peer's healthy envelope plus
     * the 2.0 margin, whichever is higher — a peer that never
     * peaks keeps the floor exactly. */
    CHECK(phi_adaptive_threshold(8.0, 0.0) == 8.0);
    CHECK(phi_adaptive_threshold(8.0, 5.0) == 8.0);
    CHECK(phi_adaptive_threshold(8.0, 6.0) == 8.0);
    CHECK(phi_adaptive_threshold(8.0, 6.5) == 8.5);
    CHECK(phi_adaptive_threshold(2.0, 0.0) == 2.0);
    CHECK(phi_adaptive_threshold(2.0, 1.5) == 3.5);
    CHECK(phi_adaptive_threshold(0.5, 0.6) == 2.6);

    /* Healthy-envelope learning: samples below the floor fold
     * into the envelope (the max wins), samples at or above the
     * floor are the climb toward a suspicion and are ignored,
     * and the envelope decays one step per call so a one-off
     * excursion washes out instead of raising the bar forever. */
    phi_accrual_t ad;
    phi_init(&ad);
    CHECK(ad.healthy_max == 0.0); /* phi_init starts the envelope empty */
    phi_note_healthy(&ad, 1.5, 8.0);
    CHECK(ad.healthy_max == 1.5);
    phi_note_healthy(&ad, 1.0, 8.0);
    CHECK(ad.healthy_max > 1.0 && ad.healthy_max < 1.5); /* decayed, not replaced */
    phi_note_healthy(&ad, 3.0, 8.0);
    CHECK(ad.healthy_max == 3.0); /* a higher healthy peak raises it */
    phi_note_healthy(&ad, 8.0, 8.0);
    CHECK(ad.healthy_max == 3.0); /* at the floor: not evidence of health */
    phi_note_healthy(&ad, 30.0, 8.0);
    CHECK(ad.healthy_max == 3.0); /* above the floor: ignored too */
    /* Decay: a hundred quiet cycles at phi 1.0 pull a 3.0 envelope
     * most of the way down toward 1.0 (0.99^100 ~= 0.37). */
    for (int i = 0; i < 100; i++) phi_note_healthy(&ad, 1.0, 8.0);
    CHECK(ad.healthy_max > 1.0 && ad.healthy_max < 1.5);
    /* A suspicion forgets the envelope outright: the climb that
     * preceded it must not inflate the next threshold. */
    phi_note_healthy(&ad, 2.5, 8.0);
    CHECK(ad.healthy_max == 2.5);
    phi_healthy_reset(&ad);
    CHECK(ad.healthy_max == 0.0);
    CHECK(phi_adaptive_threshold(8.0, ad.healthy_max) == 8.0);

    printf("test_phi: %d checks, %d failures\n", checks, failures);
    return failures ? 1 : 0;
}
