#include "metrics.h"

#include <stdio.h>
#include <string.h>

void metrics_init(pulse_metrics_t *m) {
    memset(m, 0, sizeof *m);
}

void metrics_note_suspect(pulse_metrics_t *m, int64_t latency_ms) {
    m->suspected++;
    if (latency_ms >= 0) {
        m->detect_samples++;
        m->detect_sum_ms += latency_ms;
        if (latency_ms > m->detect_max_ms) m->detect_max_ms = latency_ms;
        /* Bucket 0 is < 100 ms, bucket 1 is 100-249, bucket 2 is
         * 250-499, bucket 3 is 500-999, bucket 4 is >= 1000. */
        static const int64_t bounds[] = PULSE_DETECT_HIST_BOUNDS;
        int bucket = 0;
        while (bucket < PULSE_DETECT_HIST_BUCKETS - 1 &&
               latency_ms >= bounds[bucket])
            bucket++;
        m->detect_hist[bucket]++;
    }
}

void metrics_note_dead(pulse_metrics_t *m, int64_t duration_ms) {
    m->dead++;
    if (duration_ms >= 0) {
        m->suspect_dead_samples++;
        m->suspect_dead_sum_ms += duration_ms;
        if (duration_ms > m->suspect_dead_max_ms)
            m->suspect_dead_max_ms = duration_ms;
        /* Bucket 0 is < 100 ms, bucket 1 is 100-249, bucket 2 is
         * 250-499, bucket 3 is 500-999, bucket 4 is >= 1000 —
         * the detection histogram's bounds and boundary rule
         * (1.25.0). */
        static const int64_t bounds[] = PULSE_SUSPECT_DEAD_HIST_BOUNDS;
        int bucket = 0;
        while (bucket < PULSE_SUSPECT_DEAD_HIST_BUCKETS - 1 &&
               duration_ms >= bounds[bucket])
            bucket++;
        m->suspect_dead_hist[bucket]++;
    }
}

void metrics_note_refute(pulse_metrics_t *m) { m->refutes++; }

void metrics_note_suspect_refuted(pulse_metrics_t *m, int64_t duration_ms) {
    m->suspect_refuted++;
    if (duration_ms >= 0) {
        m->refute_samples++;
        m->refute_sum_ms += duration_ms;
        if (duration_ms > m->refute_max_ms) m->refute_max_ms = duration_ms;
        /* Bucket 0 is < 100 ms, bucket 1 is 100-249, bucket 2 is
         * 250-499, bucket 3 is 500-999, bucket 4 is >= 1000 —
         * the detection histogram's bounds and boundary rule
         * (1.26.0). */
        static const int64_t bounds[] = PULSE_REFUTE_HIST_BOUNDS;
        int bucket = 0;
        while (bucket < PULSE_REFUTE_HIST_BUCKETS - 1 &&
               duration_ms >= bounds[bucket])
            bucket++;
        m->refute_hist[bucket]++;
    }
}

void metrics_note_join(pulse_metrics_t *m) { m->joins++; }

void metrics_note_seed_rejoin(pulse_metrics_t *m, const char *seed_id,
                              int64_t now_unix_ms, int64_t next_delay_ms,
                              int64_t next_due_ms) {
    m->seed_rejoins++;
    if (seed_id == NULL) return;
    /* Per-seed breakdown (0.54.0, last rejoin 0.55.0): find the
     * seed's entry, or append one in first-rejoin order. The seed
     * list holds at most 16 entries, so the table can never
     * overflow; if it somehow did, the total still counts and the
     * breakdown just misses one. Either way the entry records
     * when this attempt happened, so the breakdown also says
     * when each seed was last retried. Backoff (0.56.0): the
     * attempt is one more consecutive failure, and the caller
     * passes the delay it scheduled for the next retry (already
     * jittered) and when it is due, so the entry also says how
     * long the node will wait before trying this seed again. */
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        if (strcmp(m->seed_rejoins_by_seed[i].id, seed_id) == 0) {
            m->seed_rejoins_by_seed[i].count++;
            m->seed_rejoins_by_seed[i].last_rejoin_unix_ms = now_unix_ms;
            m->seed_rejoins_by_seed[i].failures++;
            m->seed_rejoins_by_seed[i].next_delay_ms = next_delay_ms;
            m->seed_rejoins_by_seed[i].next_due_ms = next_due_ms;
            return;
        }
    }
    if (m->seed_rejoin_seed_count < PULSE_MAX_SEED_REJOINS) {
        pulse_seed_rejoin_entry_t *e =
            &m->seed_rejoins_by_seed[m->seed_rejoin_seed_count++];
        snprintf(e->id, sizeof e->id, "%s", seed_id);
        e->count = 1;
        e->last_rejoin_unix_ms = now_unix_ms;
        e->failures = 1;
        e->next_delay_ms = next_delay_ms;
        e->next_due_ms = next_due_ms;
    }
}

const pulse_seed_rejoin_entry_t *metrics_seed_rejoin_entry(
    const pulse_metrics_t *m, const char *seed_id) {
    if (seed_id == NULL) return NULL;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        if (strcmp(m->seed_rejoins_by_seed[i].id, seed_id) == 0)
            return &m->seed_rejoins_by_seed[i];
    }
    return NULL;
}

int metrics_seed_rejoin_count_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id,
    int64_t raw[PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS],
    int64_t *sum) {
    static const int64_t bounds[] =
        PULSE_SEED_REJOIN_COUNT_HIST_BOUNDS;
    for (int b = 0; b < PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS; b++)
        raw[b] = 0;
    if (sum) *sum = 0;
    if (!t) return 0;
    int n = 0;
    for (int i = 0; i < t->count; i++) {
        const member_t *mem = &t->members[i];
        if (self_id && strcmp(mem->id, self_id) == 0) continue;
        const pulse_seed_rejoin_entry_t *e =
            m ? metrics_seed_rejoin_entry(m, mem->id) : NULL;
        int64_t count = e ? e->count : 0;
        int b = 0;
        while (b < PULSE_SEED_REJOIN_COUNT_HIST_NBOUNDS &&
               count > bounds[b])
            b++;
        raw[b]++;
        if (sum) *sum += count;
        n++;
    }
    return n;
}

int metrics_seed_rejoin_backoff_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id,
    int64_t raw[PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS],
    int64_t *sum) {
    static const int64_t bounds[] =
        PULSE_SEED_REJOIN_BACKOFF_HIST_BOUNDS;
    for (int b = 0; b < PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS; b++)
        raw[b] = 0;
    if (sum) *sum = 0;
    if (!t) return 0;
    int n = 0;
    for (int i = 0; i < t->count; i++) {
        const member_t *mem = &t->members[i];
        if (self_id && strcmp(mem->id, self_id) == 0) continue;
        const pulse_seed_rejoin_entry_t *e =
            m ? metrics_seed_rejoin_entry(m, mem->id) : NULL;
        int64_t delay = e ? e->next_delay_ms : 0;
        int b = 0;
        while (b < PULSE_SEED_REJOIN_BACKOFF_HIST_NBOUNDS &&
               delay > bounds[b])
            b++;
        raw[b]++;
        if (sum) *sum += delay;
        n++;
    }
    return n;
}

int metrics_seed_rejoin_failures_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id,
    int64_t raw[PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS],
    int64_t *sum) {
    static const int64_t bounds[] =
        PULSE_SEED_REJOIN_FAILURES_HIST_BOUNDS;
    for (int b = 0; b < PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS; b++)
        raw[b] = 0;
    if (sum) *sum = 0;
    if (!t) return 0;
    int n = 0;
    for (int i = 0; i < t->count; i++) {
        const member_t *mem = &t->members[i];
        if (self_id && strcmp(mem->id, self_id) == 0) continue;
        const pulse_seed_rejoin_entry_t *e =
            m ? metrics_seed_rejoin_entry(m, mem->id) : NULL;
        int64_t failures = e ? e->failures : 0;
        int b = 0;
        while (b < PULSE_SEED_REJOIN_FAILURES_HIST_NBOUNDS &&
               failures > bounds[b])
            b++;
        raw[b]++;
        if (sum) *sum += failures;
        n++;
    }
    return n;
}

int metrics_seed_last_rejoin_age_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id, int64_t now_unix_ms,
    int64_t raw[PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS],
    int64_t *sum) {
    static const int64_t bounds[] =
        PULSE_SEED_LAST_REJOIN_AGE_HIST_BOUNDS;
    for (int b = 0; b < PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS; b++)
        raw[b] = 0;
    if (sum) *sum = 0;
    if (!t || !m) return 0;
    int n = 0;
    for (int i = 0; i < t->count; i++) {
        const member_t *mem = &t->members[i];
        if (self_id && strcmp(mem->id, self_id) == 0) continue;
        const pulse_seed_rejoin_entry_t *e =
            metrics_seed_rejoin_entry(m, mem->id);
        /* No entry (never re-joined, or not a seed) or no
         * timestamp: no last attempt to age, so no sample
         * -- never a fabricated age 0. */
        if (!e || e->last_rejoin_unix_ms <= 0) continue;
        int64_t age = now_unix_ms - e->last_rejoin_unix_ms;
        if (age < 0) age = 0; /* wall clock stepped back */
        int b = 0;
        while (b < PULSE_SEED_LAST_REJOIN_AGE_HIST_NBOUNDS &&
               age > bounds[b])
            b++;
        raw[b]++;
        if (sum) *sum += age;
        n++;
    }
    return n;
}

int metrics_seed_rejoin_next_due_in_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id, int64_t now_unix_ms,
    int64_t raw[PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS],
    int64_t *sum) {
    static const int64_t bounds[] =
        PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BOUNDS;
    for (int b = 0; b < PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS; b++)
        raw[b] = 0;
    if (sum) *sum = 0;
    if (!t || !m) return 0;
    int n = 0;
    for (int i = 0; i < t->count; i++) {
        const member_t *mem = &t->members[i];
        if (self_id && strcmp(mem->id, self_id) == 0) continue;
        const pulse_seed_rejoin_entry_t *e =
            metrics_seed_rejoin_entry(m, mem->id);
        /* No entry (never re-joined, or not a seed) or no
         * retry pending (recovered, due 0): no
         * time-until-next, so no sample -- never a
         * fabricated due-now 0. */
        int64_t until =
            metrics_seed_rejoin_next_due_in_ms(e, now_unix_ms);
        if (until < 0) continue;
        int b = 0;
        while (b < PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_NBOUNDS &&
               until > bounds[b])
            b++;
        raw[b]++;
        if (sum) *sum += until;
        n++;
    }
    return n;
}

void metrics_reset_seed_backoff(pulse_metrics_t *m, const char *seed_id) {
    if (seed_id == NULL) return;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        if (strcmp(m->seed_rejoins_by_seed[i].id, seed_id) == 0) {
            m->seed_rejoins_by_seed[i].failures = 0;
            m->seed_rejoins_by_seed[i].next_delay_ms = 0;
            m->seed_rejoins_by_seed[i].next_due_ms = 0;
            return;
        }
    }
}

void metrics_note_adaptive_fast(pulse_metrics_t *m) {
    m->adaptive_fast_cycles++;
}

void metrics_note_indirect_expired(pulse_metrics_t *m) {
    m->indirect_expired++;
}

void metrics_note_indirect_dropped(pulse_metrics_t *m) {
    m->indirect_dropped++;
}

void metrics_note_indirect_forwarded(pulse_metrics_t *m) {
    m->indirect_forwarded++;
}

void metrics_note_indirect_requested(pulse_metrics_t *m) {
    m->indirect_requested++;
}

void metrics_note_indirect_answered(pulse_metrics_t *m) {
    m->indirect_answered++;
}

void metrics_note_indirect_unanswered(pulse_metrics_t *m) {
    m->indirect_unanswered++;
}

void metrics_note_indirect_relayless(pulse_metrics_t *m) {
    m->indirect_relayless++;
}

void metrics_note_rtt(pulse_metrics_t *m, int64_t rtt_ms) {
    if (rtt_ms < 0) return;
    m->rtt_samples++;
    m->rtt_sum_ms += rtt_ms;
    if (rtt_ms > m->rtt_max_ms) m->rtt_max_ms = rtt_ms;
    /* Bucket 0 is < 1 ms, bucket 1 is 1-4, bucket 2 is 5-9,
     * bucket 3 is 10-49, bucket 4 is >= 50 — the same boundary
     * rule as the detection histogram: a sample exactly at a
     * bound lands in the higher bucket. */
    static const int64_t bounds[] = PULSE_RTT_HIST_BOUNDS;
    int bucket = 0;
    while (bucket < PULSE_RTT_HIST_BUCKETS - 1 &&
           rtt_ms >= bounds[bucket])
        bucket++;
    m->rtt_hist[bucket]++;
}

/* One latency group as "mean=X max=Y samples=N", with "-" for mean/max
 * when there are no samples yet. */
static void format_group(char *buf, size_t len, int64_t samples,
                         int64_t sum_ms, int64_t max_ms) {
    if (samples <= 0) {
        snprintf(buf, len, "mean=- max=- samples=0");
    } else {
        snprintf(buf, len, "mean=%lld max=%lld samples=%lld",
                 (long long)(sum_ms / samples), (long long)max_ms,
                 (long long)samples);
    }
}

void metrics_detect_hist_json(const pulse_metrics_t *m, char *buf,
                              size_t len) {
    snprintf(buf, len, "%lld,%lld,%lld,%lld,%lld",
             (long long)m->detect_hist[0], (long long)m->detect_hist[1],
             (long long)m->detect_hist[2], (long long)m->detect_hist[3],
             (long long)m->detect_hist[4]);
}

void metrics_suspect_dead_hist_json(const pulse_metrics_t *m, char *buf,
                                    size_t len) {
    snprintf(buf, len, "%lld,%lld,%lld,%lld,%lld",
             (long long)m->suspect_dead_hist[0],
             (long long)m->suspect_dead_hist[1],
             (long long)m->suspect_dead_hist[2],
             (long long)m->suspect_dead_hist[3],
             (long long)m->suspect_dead_hist[4]);
}

void metrics_refute_hist_json(const pulse_metrics_t *m, char *buf,
                              size_t len) {
    snprintf(buf, len, "%lld,%lld,%lld,%lld,%lld",
             (long long)m->refute_hist[0],
             (long long)m->refute_hist[1],
             (long long)m->refute_hist[2],
             (long long)m->refute_hist[3],
             (long long)m->refute_hist[4]);
}

void metrics_rtt_hist_json(const pulse_metrics_t *m, char *buf,
                           size_t len) {
    snprintf(buf, len, "%lld,%lld,%lld,%lld,%lld",
             (long long)m->rtt_hist[0], (long long)m->rtt_hist[1],
             (long long)m->rtt_hist[2], (long long)m->rtt_hist[3],
             (long long)m->rtt_hist[4]);
}

void metrics_seed_rejoins_text(const pulse_metrics_t *m, char *buf,
                               size_t len) {
    if (m->seed_rejoin_seed_count <= 0) {
        snprintf(buf, len, "-");
        return;
    }
    size_t used = 0;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int w = snprintf(buf + used, len - used, "%s%s=%lld",
                         i == 0 ? "" : ",",
                         m->seed_rejoins_by_seed[i].id,
                         (long long)m->seed_rejoins_by_seed[i].count);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
}

void metrics_seed_rejoins_json(const pulse_metrics_t *m, char *buf,
                              size_t len) {
    size_t used = 0;
    int w = snprintf(buf, len, "{");
    if (w < 0 || (size_t)w >= len) return;
    used += (size_t)w;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        w = snprintf(buf + used, len - used, "%s\"%s\":%lld",
                     i == 0 ? "" : ",",
                     m->seed_rejoins_by_seed[i].id,
                     (long long)m->seed_rejoins_by_seed[i].count);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
    snprintf(buf + used, len - used, "}");
}

void metrics_seed_last_rejoin_text(const pulse_metrics_t *m, char *buf,
                                   size_t len) {
    if (m->seed_rejoin_seed_count <= 0) {
        snprintf(buf, len, "-");
        return;
    }
    size_t used = 0;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int w = snprintf(buf + used, len - used, "%s%s=%lld",
                         i == 0 ? "" : ",",
                         m->seed_rejoins_by_seed[i].id,
                         (long long)m->seed_rejoins_by_seed[i]
                             .last_rejoin_unix_ms);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
}

void metrics_seed_last_rejoin_json(const pulse_metrics_t *m, char *buf,
                                   size_t len) {
    size_t used = 0;
    int w = snprintf(buf, len, "{");
    if (w < 0 || (size_t)w >= len) return;
    used += (size_t)w;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        w = snprintf(buf + used, len - used, "%s\"%s\":%lld",
                     i == 0 ? "" : ",",
                     m->seed_rejoins_by_seed[i].id,
                     (long long)m->seed_rejoins_by_seed[i]
                         .last_rejoin_unix_ms);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
    snprintf(buf + used, len - used, "}");
}

void metrics_seed_rejoin_backoff_text(const pulse_metrics_t *m, char *buf,
                                      size_t len) {
    if (m->seed_rejoin_seed_count <= 0) {
        snprintf(buf, len, "-");
        return;
    }
    size_t used = 0;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int w = snprintf(buf + used, len - used, "%s%s=%lld",
                         i == 0 ? "" : ",",
                         m->seed_rejoins_by_seed[i].id,
                         (long long)m->seed_rejoins_by_seed[i]
                             .next_delay_ms);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
}

void metrics_seed_rejoin_backoff_json(const pulse_metrics_t *m, char *buf,
                                      size_t len) {
    size_t used = 0;
    int w = snprintf(buf, len, "{");
    if (w < 0 || (size_t)w >= len) return;
    used += (size_t)w;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        w = snprintf(buf + used, len - used, "%s\"%s\":%lld",
                     i == 0 ? "" : ",",
                     m->seed_rejoins_by_seed[i].id,
                     (long long)m->seed_rejoins_by_seed[i]
                         .next_delay_ms);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
    snprintf(buf + used, len - used, "}");
}

void metrics_seed_rejoin_failures_text(const pulse_metrics_t *m, char *buf,
                                       size_t len) {
    if (m->seed_rejoin_seed_count <= 0) {
        snprintf(buf, len, "-");
        return;
    }
    size_t used = 0;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int w = snprintf(buf + used, len - used, "%s%s=%lld",
                         i == 0 ? "" : ",",
                         m->seed_rejoins_by_seed[i].id,
                         (long long)m->seed_rejoins_by_seed[i]
                             .failures);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
}

void metrics_seed_rejoin_failures_json(const pulse_metrics_t *m, char *buf,
                                       size_t len) {
    size_t used = 0;
    int w = snprintf(buf, len, "{");
    if (w < 0 || (size_t)w >= len) return;
    used += (size_t)w;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        w = snprintf(buf + used, len - used, "%s\"%s\":%lld",
                     i == 0 ? "" : ",",
                     m->seed_rejoins_by_seed[i].id,
                     (long long)m->seed_rejoins_by_seed[i]
                         .failures);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
    snprintf(buf + used, len - used, "}");
}

/* Current age in ms of one entry's most recent re-JOIN
 * (1.51.0), or -1 when the entry carries no timestamp to
 * age. A future timestamp (wall clock stepped back after
 * the attempt) clamps to age 0, like the cluster age
 * histogram (1.50.0). */
static int64_t seed_last_rejoin_age_ms(
    const pulse_seed_rejoin_entry_t *e, int64_t now_unix_ms) {
    if (e->last_rejoin_unix_ms <= 0) return -1;
    int64_t age = now_unix_ms - e->last_rejoin_unix_ms;
    return age < 0 ? 0 : age;
}

void metrics_seed_last_rejoin_age_text(const pulse_metrics_t *m,
                                       int64_t now_unix_ms,
                                       char *buf, size_t len) {
    size_t used = 0;
    int emitted = 0;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int64_t age = seed_last_rejoin_age_ms(
            &m->seed_rejoins_by_seed[i], now_unix_ms);
        if (age < 0) continue;
        int w = snprintf(buf + used, len - used, "%s%s=%lld",
                         emitted == 0 ? "" : ",",
                         m->seed_rejoins_by_seed[i].id,
                         (long long)age);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
        emitted++;
    }
    if (emitted == 0) snprintf(buf, len, "-");
}

void metrics_seed_last_rejoin_age_json(const pulse_metrics_t *m,
                                       int64_t now_unix_ms,
                                       char *buf, size_t len) {
    size_t used = 0;
    int emitted = 0;
    int w = snprintf(buf, len, "{");
    if (w < 0 || (size_t)w >= len) return;
    used += (size_t)w;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int64_t age = seed_last_rejoin_age_ms(
            &m->seed_rejoins_by_seed[i], now_unix_ms);
        if (age < 0) continue;
        w = snprintf(buf + used, len - used, "%s\"%s\":%lld",
                     emitted == 0 ? "" : ",",
                     m->seed_rejoins_by_seed[i].id,
                     (long long)age);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
        emitted++;
    }
    snprintf(buf + used, len - used, "}");
}

int64_t metrics_seed_rejoin_next_due_ms(
    const pulse_seed_rejoin_entry_t *e) {
    if (!e || e->last_rejoin_unix_ms <= 0 || e->next_delay_ms <= 0)
        return 0;
    return e->last_rejoin_unix_ms + e->next_delay_ms;
}

void metrics_seed_rejoin_next_due_text(const pulse_metrics_t *m,
                                       char *buf, size_t len) {
    size_t used = 0;
    if (m->seed_rejoin_seed_count <= 0) {
        snprintf(buf, len, "-");
        return;
    }
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int w = snprintf(buf + used, len - used, "%s%s=%lld",
                         i == 0 ? "" : ",",
                         m->seed_rejoins_by_seed[i].id,
                         (long long)metrics_seed_rejoin_next_due_ms(
                             &m->seed_rejoins_by_seed[i]));
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
}

void metrics_seed_rejoin_next_due_json(const pulse_metrics_t *m,
                                       char *buf, size_t len) {
    size_t used = 0;
    int w = snprintf(buf, len, "{");
    if (w < 0 || (size_t)w >= len) return;
    used += (size_t)w;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        w = snprintf(buf + used, len - used, "%s\"%s\":%lld",
                     i == 0 ? "" : ",",
                     m->seed_rejoins_by_seed[i].id,
                     (long long)metrics_seed_rejoin_next_due_ms(
                         &m->seed_rejoins_by_seed[i]));
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
    }
    snprintf(buf + used, len - used, "}");
}

int64_t metrics_seed_rejoin_next_due_in_ms(
    const pulse_seed_rejoin_entry_t *e, int64_t now_unix_ms) {
    int64_t due = metrics_seed_rejoin_next_due_ms(e);
    if (due <= 0) return -1; /* no retry pending */
    int64_t until = due - now_unix_ms;
    return until < 0 ? 0 : until; /* deadline passed: imminent */
}

void metrics_seed_rejoin_next_due_in_text(const pulse_metrics_t *m,
                                          int64_t now_unix_ms,
                                          char *buf, size_t len) {
    size_t used = 0;
    int emitted = 0;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int64_t until = metrics_seed_rejoin_next_due_in_ms(
            &m->seed_rejoins_by_seed[i], now_unix_ms);
        if (until < 0) continue; /* recovered: no countdown */
        int w = snprintf(buf + used, len - used, "%s%s=%lld",
                         emitted == 0 ? "" : ",",
                         m->seed_rejoins_by_seed[i].id,
                         (long long)until);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
        emitted++;
    }
    if (emitted == 0) snprintf(buf, len, "-");
}

void metrics_seed_rejoin_next_due_in_json(const pulse_metrics_t *m,
                                          int64_t now_unix_ms,
                                          char *buf, size_t len) {
    size_t used = 0;
    int emitted = 0;
    int w = snprintf(buf, len, "{");
    if (w < 0 || (size_t)w >= len) return;
    used += (size_t)w;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++) {
        int64_t until = metrics_seed_rejoin_next_due_in_ms(
            &m->seed_rejoins_by_seed[i], now_unix_ms);
        if (until < 0) continue; /* recovered: no countdown */
        w = snprintf(buf + used, len - used, "%s\"%s\":%lld",
                     emitted == 0 ? "" : ",",
                     m->seed_rejoins_by_seed[i].id,
                     (long long)until);
        if (w < 0 || (size_t)w >= len - used) return;
        used += (size_t)w;
        emitted++;
    }
    snprintf(buf + used, len - used, "}");
}

int metrics_seed_rejoin_pending_count(const pulse_metrics_t *m) {
    if (!m) return 0;
    int pending = 0;
    for (int i = 0; i < m->seed_rejoin_seed_count; i++)
        if (metrics_seed_rejoin_next_due_ms(
                &m->seed_rejoins_by_seed[i]) > 0)
            pending++;
    return pending;
}

void metrics_format(const pulse_metrics_t *m, int64_t now_unix_ms,
                    char *buf, size_t len) {
    char detect[96], suspect_dead[96], refute[96], rtt[96];
    char hist[64], sdhist[64], rfhist[64], rtthist[64];
    /* Per-seed breakdown: 16 seeds at most, each "host:port=N" —
     * a 64-char id plus a count — fits in ~1.2 KB worst case. */
    char by_seed[1408];
    /* Per-seed last rejoin (0.55.0): 16 seeds at most, each
     * "host:port=<13-digit unix ms>" — a 64-char id plus a
     * timestamp — fits in ~1.3 KB worst case, like by_seed. */
    char last_rejoin[1408];
    /* Per-seed rejoin backoff (0.56.0): 16 seeds at most, each
     * "host:port=<delay ms>" — the same shape and bound as the
     * last-rejoin field, so the same 1.4 KB buffer holds it. */
    char backoff[1408];
    /* Per-seed rejoin failures (1.46.0): same shape/bound. */
    char failures[1408];
    /* Per-seed last-rejoin ages (1.51.0): same shape/bound. */
    char last_rejoin_age[1408];
    /* Per-seed next-rejoin due times (1.53.0): same shape/bound. */
    char next_due[1408];
    /* Per-seed next-rejoin countdowns (1.57.0): same shape/bound. */
    char next_due_in[1408];
    format_group(detect, sizeof detect, m->detect_samples, m->detect_sum_ms,
                 m->detect_max_ms);
    format_group(suspect_dead, sizeof suspect_dead, m->suspect_dead_samples,
                 m->suspect_dead_sum_ms, m->suspect_dead_max_ms);
    format_group(refute, sizeof refute, m->refute_samples, m->refute_sum_ms,
                 m->refute_max_ms);
    format_group(rtt, sizeof rtt, m->rtt_samples, m->rtt_sum_ms,
                 m->rtt_max_ms);
    metrics_detect_hist_json(m, hist, sizeof hist);
    metrics_suspect_dead_hist_json(m, sdhist, sizeof sdhist);
    metrics_refute_hist_json(m, rfhist, sizeof rfhist);
    metrics_rtt_hist_json(m, rtthist, sizeof rtthist);
    metrics_seed_rejoins_text(m, by_seed, sizeof by_seed);
    metrics_seed_last_rejoin_text(m, last_rejoin, sizeof last_rejoin);
    metrics_seed_rejoin_backoff_text(m, backoff, sizeof backoff);
    metrics_seed_rejoin_failures_text(m, failures, sizeof failures);
    metrics_seed_last_rejoin_age_text(m, now_unix_ms,
                                      last_rejoin_age,
                                      sizeof last_rejoin_age);
    metrics_seed_rejoin_next_due_text(m, next_due, sizeof next_due);
    metrics_seed_rejoin_next_due_in_text(m, now_unix_ms,
                                         next_due_in,
                                         sizeof next_due_in);
    snprintf(buf, len,
             "METRICS suspected=%lld dead=%lld refutes=%lld joins=%lld "
             "seed_rejoins=%lld seed_rejoins_by_seed=%s "
             "seed_last_rejoin_ms_by_seed=%s "
             "seed_rejoin_backoff_ms_by_seed=%s "
             "seed_rejoin_failures_by_seed=%s "
             "seed_last_rejoin_age_ms_by_seed=%s "
             "seed_rejoin_next_due_ms_by_seed=%s "
             "seed_rejoin_next_due_in_ms_by_seed=%s seed_rejoin_pending=%d "
             "adaptive_fast_cycles=%lld suspect_refuted=%lld "
             "indirect_expired=%lld indirect_dropped=%lld "
             "indirect_forwarded=%lld indirect_requested=%lld "
             "indirect_answered=%lld indirect_unanswered=%lld "
             "indirect_relayless=%lld "
             "detect_latency_ms %s hist=[%s] suspect_to_dead_ms %s "
             "hist=[%s] refute_latency_ms %s hist=[%s] "
             "probe_rtt_ms %s hist=[%s]",
             (long long)m->suspected, (long long)m->dead,
             (long long)m->refutes, (long long)m->joins,
             (long long)m->seed_rejoins, by_seed, last_rejoin, backoff,
             failures, last_rejoin_age, next_due, next_due_in,
             metrics_seed_rejoin_pending_count(m),
             (long long)m->adaptive_fast_cycles,
             (long long)m->suspect_refuted,
             (long long)m->indirect_expired,
             (long long)m->indirect_dropped,
             (long long)m->indirect_forwarded,
             (long long)m->indirect_requested,
             (long long)m->indirect_answered,
             (long long)m->indirect_unanswered,
             (long long)m->indirect_relayless, detect, hist,
             suspect_dead, sdhist, refute, rfhist, rtt, rtthist);
}
