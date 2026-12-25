#define _POSIX_C_SOURCE 200809L
#include "events.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

void pulse_event_log_init(pulse_event_log_t *log, int cap) {
    memset(log, 0, sizeof *log);
    if (cap <= 0) cap = PULSE_EVENT_LOG_CAP;
    log->cap = cap;
    /* The ring is heap-allocated so the cap is a runtime choice
     * (--event-log-cap), not a compile-time one. A node never
     * frees its log, so an allocation failure here is fatal
     * rather than a degraded start with a 0-capacity ring. */
    log->events = calloc((size_t)cap, sizeof *log->events);
    if (!log->events) {
        fprintf(stderr, "pulse: cannot allocate event log (%d events)\n",
                cap);
        exit(1);
    }
    pthread_mutex_init(&log->lock, NULL);
    pthread_cond_init(&log->cond, NULL);
    log->next_seq = 1;
}

void pulse_event_log_free(pulse_event_log_t *log) {
    free(log->events);
    log->events = NULL;
    log->cap = 0;
    pthread_mutex_destroy(&log->lock);
    pthread_cond_destroy(&log->cond);
}

int pulse_event_log_cap(pulse_event_log_t *log) {
    pthread_mutex_lock(&log->lock);
    int cap = log->cap;
    pthread_mutex_unlock(&log->lock);
    return cap;
}

const char *pulse_event_type_name(pulse_event_type_t type) {
    switch (type) {
        case PULSE_EVENT_JOINED:
            return "JOINED";
        case PULSE_EVENT_SUSPECTED:
            return "SUSPECTED";
        case PULSE_EVENT_DEAD:
            return "DEAD";
        case PULSE_EVENT_REVIVED:
            return "REVIVED";
        case PULSE_EVENT_DROPPED:
            return "DROPPED";
        case PULSE_EVENT_REFUTED:
            return "REFUTED";
        case PULSE_EVENT_QUIET:
            return "QUIET";
        case PULSE_EVENT_LOWRATE:
            return "LOWRATE";
        case PULSE_EVENT_RATEOK:
            return "RATEOK";
        case PULSE_EVENT_QUIETOK:
            return "QUIETOK";
        case PULSE_EVENT_SLOW:
            return "SLOW";
        case PULSE_EVENT_SLOWOK:
            return "SLOWOK";
        case PULSE_EVENT_FLAPRATE:
            return "FLAPRATE";
        case PULSE_EVENT_FLAPOK:
            return "FLAPOK";
        case PULSE_EVENT_FLAP:
            return "FLAP";
        case PULSE_EVENT_STALL:
            return "STALL";
        case PULSE_EVENT_STALLOK:
            return "STALLOK";
        default:
            return "UNKNOWN";
    }
}

int pulse_event_type_parse(const char *name, pulse_event_type_t *out) {
    static const char *names[] = {"JOINED",   "SUSPECTED", "DEAD",
                                  "REVIVED",  "DROPPED",   "REFUTED",
                                  "QUIET",    "LOWRATE",   "RATEOK",
                                  "QUIETOK",  "SLOW",      "SLOWOK",
                                  "FLAPRATE", "FLAPOK",    "FLAP",
                                  "STALL",    "STALLOK"};
    for (int i = 0; i < 17; i++) {
        if (strcmp(name, names[i]) == 0) {
            *out = (pulse_event_type_t)i;
            return 0;
        }
    }
    return -1;
}

/* The member state an event leaves its member in (0.39.0): JOINED,
 * REVIVED and REFUTED all land on ALIVE — a join is a live peer
 * appearing, a revival is a SUSPECT/DEAD peer answering again, a
 * refutation is this node bumping its incarnation to answer a
 * verdict about itself — SUSPECTED lands on SUSPECT and DEAD on
 * DEAD. DROPPED has no state to land on: the member left the
 * table, so it never matches a state filter — a watcher that wants
 * removals subscribes to the DROPPED type instead. FLAP (0.79.0)
 * has none either: a flap completes at the same transition as a
 * REVIVED or DEAD event, which already carry the landing state,
 * so the state filter sees the outcome through those — a watcher
 * that wants flap completions subscribes to the FLAP type
 * instead. Returns 1 with
 * *out filled, or 0 for DROPPED and FLAP. */
int pulse_event_result_state(pulse_event_type_t type, member_state_t *out) {
    switch (type) {
        case PULSE_EVENT_JOINED:
        case PULSE_EVENT_REVIVED:
        case PULSE_EVENT_REFUTED:
        case PULSE_EVENT_QUIET:
        case PULSE_EVENT_LOWRATE:
        case PULSE_EVENT_RATEOK:
        case PULSE_EVENT_QUIETOK:
        case PULSE_EVENT_SLOW:
        case PULSE_EVENT_SLOWOK:
        case PULSE_EVENT_FLAPRATE:
        case PULSE_EVENT_FLAPOK:
        case PULSE_EVENT_STALL:
        case PULSE_EVENT_STALLOK:
            *out = MEMBER_ALIVE;
            return 1;
        case PULSE_EVENT_SUSPECTED:
            *out = MEMBER_SUSPECT;
            return 1;
        case PULSE_EVENT_DEAD:
            *out = MEMBER_DEAD;
            return 1;
        case PULSE_EVENT_DROPPED:
        case PULSE_EVENT_FLAP:
            return 0;
        default:
            return 0;
    }
}

/* Insert one event into the ring at the given sequence number.
 * Caller holds the lock. The ring keeps the last <cap> events:
 * inserting past the capacity scrolls the oldest out, exactly as
 * a fresh record does. */
static void log_insert(pulse_event_log_t *log, uint64_t seq,
                       pulse_event_type_t type, const char *id,
                       uint32_t incarnation, int64_t unix_ts, double phi,
                       int64_t last_seen_ms, int64_t probes_sent,
                       int64_t probes_answered, double probe_rate,
                       int64_t suspect_ms, int64_t rtt_mean_ms,
                       int64_t flaps_10m, int64_t flap_count,
                       int64_t traffic_sent, int64_t traffic_recv,
                       const int64_t *rtt_hist,
                       double probe_rate_hist_latest,
                       double probe_rate_hist_min,
                       int64_t probe_rate_hist_samples,
                       int64_t last_gossip_ms, int64_t rtt_ms,
                       int64_t rtt_max_ms, int64_t detect_ms,
                       int64_t suspect_dead_ms,
                       int64_t detect_mean_ms, int64_t detect_max_ms,
                       int64_t detect_samples,
                       int64_t suspect_dead_mean_ms,
                       int64_t suspect_dead_max_ms,
                       int64_t suspect_dead_samples,
                       double phi_hist_latest, double phi_hist_max,
                       int64_t phi_hist_samples,
                       const int64_t *traffic_sent_kinds,
                       const int64_t *traffic_recv_kinds,
                       const int64_t *phi_hist_list_ms,
                       const double *phi_hist_list_phi,
                       int64_t phi_hist_list_count,
                       const char *source,
                       const meta_kv_t *meta, int meta_count,
                       int64_t indirect_requested,
                       int64_t indirect_answered,
                       int64_t indirect_unanswered,
                       int64_t indirect_relayless,
                       int64_t relay_forwarded,
                       int64_t relay_expired,
                       int64_t relay_dropped,
                       int64_t seed_rejoins,
                       const int64_t *probe_rate_hist_list_ms,
                       const double *probe_rate_hist_list_rate,
                       int64_t probe_rate_hist_list_count,
                       int64_t refute_ms, int64_t refute_mean_ms,
                       int64_t refute_max_ms, int64_t refute_samples,
                       const int64_t *refute_hist,
                       const int64_t *detect_hist,
                       const int64_t *suspect_dead_hist,
                       const int64_t *phi_hist_buckets,
                       const int64_t *probe_rate_hist_buckets,
                       int64_t seed_rejoin_failures,
                       int64_t seed_rejoin_backoff_ms,
                       int64_t seed_last_rejoin_ms,
                       int64_t seed_last_rejoin_age_ms,
                       int64_t seed_rejoin_next_due_ms,
                       int64_t seed_rejoin_next_due_in_ms,
                       double phi_threshold_effective,
                       double phi_threshold_effective_hist_latest,
                       double phi_threshold_effective_hist_max,
                       int64_t phi_threshold_effective_hist_samples,
                       const int64_t
                           *phi_threshold_effective_hist_buckets,
                       const int64_t
                           *phi_threshold_effective_hist_list_ms,
                       const double
                           *phi_threshold_effective_hist_list_bar,
                       int64_t
                           phi_threshold_effective_hist_list_count,
                       double phi_envelope_headroom_hist_latest,
                       double phi_envelope_headroom_hist_min,
                       int64_t phi_envelope_headroom_hist_samples,
                       const int64_t
                           *phi_envelope_headroom_hist_buckets,
                       const int64_t
                           *phi_envelope_headroom_hist_list_ms,
                       const double
                           *phi_envelope_headroom_hist_list_headroom,
                       int64_t
                           phi_envelope_headroom_hist_list_count,
                       int64_t
                           phi_envelope_headroom_margin_samples,
                       double phi_envelope_headroom_margin_share,
                       int64_t
                           phi_envelope_headroom_margin_cluster_members,
                       int64_t
                           phi_envelope_headroom_margin_cluster_margin_samples,
                       int64_t
                           phi_envelope_headroom_margin_cluster_samples,
                       double
                           phi_envelope_headroom_margin_cluster_share,
                       int64_t seed_rejoin_pending) {
    pulse_event_t *slot = &log->events[log->head];
    slot->seq = seq;
    slot->type = type;
    snprintf(slot->id, sizeof slot->id, "%s", id);
    slot->incarnation = incarnation;
    slot->unix_ts = unix_ts;
    slot->phi = phi;
    slot->last_seen_ms = last_seen_ms;
    slot->probes_sent = probes_sent;
    slot->probes_answered = probes_answered;
    slot->probe_rate = probe_rate;
    slot->suspect_ms = suspect_ms;
    slot->rtt_mean_ms = rtt_mean_ms;
    slot->flaps_10m = flaps_10m;
    slot->flap_count = flap_count;
    slot->traffic_sent = traffic_sent;
    slot->traffic_recv = traffic_recv;
    /* A NULL histogram is no histogram: every bucket reads -1,
     * the same sentinel the other absent fields use. */
    for (int b = 0; b < PULSE_MEMBER_RTT_HIST_BUCKETS; b++)
        slot->rtt_hist[b] = rtt_hist ? rtt_hist[b] : -1;
    slot->probe_rate_hist_latest = probe_rate_hist_latest;
    slot->probe_rate_hist_min = probe_rate_hist_min;
    slot->probe_rate_hist_samples = probe_rate_hist_samples;
    for (int b = 0; b < PULSE_PROBE_RATE_HIST_BUCKETS; b++)
        slot->probe_rate_hist_buckets[b] =
            probe_rate_hist_buckets ? probe_rate_hist_buckets[b] : -1;
    slot->last_gossip_ms = last_gossip_ms;
    slot->rtt_ms = rtt_ms;
    slot->rtt_max_ms = rtt_max_ms;
    slot->detect_ms = detect_ms;
    slot->suspect_dead_ms = suspect_dead_ms;
    slot->detect_mean_ms = detect_mean_ms;
    slot->detect_max_ms = detect_max_ms;
    slot->detect_samples = detect_samples;
    slot->suspect_dead_mean_ms = suspect_dead_mean_ms;
    slot->suspect_dead_max_ms = suspect_dead_max_ms;
    slot->suspect_dead_samples = suspect_dead_samples;
    slot->refute_ms = refute_ms;
    slot->refute_mean_ms = refute_mean_ms;
    slot->refute_max_ms = refute_max_ms;
    slot->refute_samples = refute_samples;
    for (int b = 0; b < PULSE_MEMBER_REFUTE_HIST_BUCKETS; b++)
        slot->refute_hist[b] = refute_hist ? refute_hist[b] : -1;
    for (int b = 0; b < PULSE_MEMBER_DETECT_HIST_BUCKETS; b++)
        slot->detect_hist[b] = detect_hist ? detect_hist[b] : -1;
    for (int b = 0; b < PULSE_MEMBER_SUSPECT_DEAD_HIST_BUCKETS; b++)
        slot->suspect_dead_hist[b] =
            suspect_dead_hist ? suspect_dead_hist[b] : -1;
    slot->phi_hist_latest = phi_hist_latest;
    slot->phi_hist_max = phi_hist_max;
    slot->phi_hist_samples = phi_hist_samples;
    for (int b = 0; b < PULSE_PHI_HIST_BUCKETS; b++)
        slot->phi_hist_buckets[b] =
            phi_hist_buckets ? phi_hist_buckets[b] : -1;
    /* NULL kind arrays are no traffic: every count reads -1,
     * the same sentinel the other absent fields use. */
    for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
        slot->traffic_sent_kinds[k] =
            traffic_sent_kinds ? traffic_sent_kinds[k] : -1;
        slot->traffic_recv_kinds[k] =
            traffic_recv_kinds ? traffic_recv_kinds[k] : -1;
    }
    /* NULL history arrays are no history: the count reads -1
     * and every slot reads -1, the same sentinel the other
     * absent fields use. The count is the authority: a -1
     * count means no history even when the caller passed
     * arrays, so no stale or uninitialised slot ever survives
     * into the ring. */
    slot->phi_hist_list_count =
        (phi_hist_list_ms && phi_hist_list_phi) ? phi_hist_list_count
                                                : -1;
    for (int s = 0; s < PULSE_PHI_HISTORY; s++) {
        slot->phi_hist_list_ms[s] =
            slot->phi_hist_list_count >= 0 ? phi_hist_list_ms[s] : -1;
        slot->phi_hist_list_phi[s] =
            slot->phi_hist_list_count >= 0 ? phi_hist_list_phi[s] : -1;
    }
    /* A NULL source is no source: the slot reads "", the same
     * sentinel the other absent fields use, so a consumer can
     * tell a recorded event for a member already gone from the
     * table from one that knows where the member came from. */
    snprintf(slot->source, sizeof slot->source, "%s",
             source ? source : "");
    /* NULL metadata, or a count of 0 or below, is no metadata:
     * the count reads -1, the same sentinel the other absent
     * fields use. A count past the table's maximum is clamped,
     * so no stale or uninitialised pair ever survives into the
     * ring. */
    int mc = (meta && meta_count > 0) ? meta_count : -1;
    if (mc > PULSE_MAX_META) mc = PULSE_MAX_META;
    slot->meta_count = mc;
    for (int i = 0; i < PULSE_MAX_META; i++) {
        if (i < mc) {
            slot->meta[i] = meta[i];
        } else {
            slot->meta[i].key[0] = '\0';
            slot->meta[i].value[0] = '\0';
        }
    }
    slot->indirect_requested = indirect_requested;
    slot->indirect_answered = indirect_answered;
    slot->indirect_unanswered = indirect_unanswered;
    slot->indirect_relayless = indirect_relayless;
    slot->relay_forwarded = relay_forwarded;
    slot->relay_expired = relay_expired;
    slot->relay_dropped = relay_dropped;
    slot->seed_rejoins = seed_rejoins;
    slot->seed_rejoin_failures = seed_rejoin_failures;
    slot->seed_rejoin_backoff_ms = seed_rejoin_backoff_ms;
    slot->seed_last_rejoin_ms = seed_last_rejoin_ms;
    slot->seed_last_rejoin_age_ms = seed_last_rejoin_age_ms;
    slot->seed_rejoin_next_due_ms = seed_rejoin_next_due_ms;
    slot->seed_rejoin_next_due_in_ms =
        seed_rejoin_next_due_in_ms;
    slot->phi_threshold_effective = phi_threshold_effective;
    slot->phi_threshold_effective_hist_latest =
        phi_threshold_effective_hist_latest;
    slot->phi_threshold_effective_hist_max =
        phi_threshold_effective_hist_max;
    slot->phi_threshold_effective_hist_samples =
        phi_threshold_effective_hist_samples;
    for (int b = 0;
         b < PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS; b++)
        slot->phi_threshold_effective_hist_buckets[b] =
            phi_threshold_effective_hist_buckets
                ? phi_threshold_effective_hist_buckets[b] : -1;
    /* NULL list arrays are no list: count and slots -1,
     * like phi_hist_list; the count is the authority. */
    slot->phi_threshold_effective_hist_list_count =
        (phi_threshold_effective_hist_list_ms &&
         phi_threshold_effective_hist_list_bar)
            ? phi_threshold_effective_hist_list_count : -1;
    for (int s = 0;
         s < PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY; s++) {
        slot->phi_threshold_effective_hist_list_ms[s] =
            slot->phi_threshold_effective_hist_list_count >= 0
                ? phi_threshold_effective_hist_list_ms[s] : -1;
        slot->phi_threshold_effective_hist_list_bar[s] =
            slot->phi_threshold_effective_hist_list_count >= 0
                ? phi_threshold_effective_hist_list_bar[s] : -1;
    }
    slot->phi_envelope_headroom_hist_latest =
        phi_envelope_headroom_hist_latest;
    slot->phi_envelope_headroom_hist_min =
        phi_envelope_headroom_hist_min;
    slot->phi_envelope_headroom_hist_samples =
        phi_envelope_headroom_hist_samples;
    for (int b = 0;
         b < PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS; b++)
        slot->phi_envelope_headroom_hist_buckets[b] =
            phi_envelope_headroom_hist_buckets
                ? phi_envelope_headroom_hist_buckets[b] : -1;
    /* NULL list arrays are no list: count and slots -1,
     * like phi_threshold_effective_hist_list; the count
     * is the authority. */
    slot->phi_envelope_headroom_hist_list_count =
        (phi_envelope_headroom_hist_list_ms &&
         phi_envelope_headroom_hist_list_headroom)
            ? phi_envelope_headroom_hist_list_count : -1;
    for (int s = 0;
         s < PULSE_PHI_ENVELOPE_HEADROOM_HISTORY; s++) {
        slot->phi_envelope_headroom_hist_list_ms[s] =
            slot->phi_envelope_headroom_hist_list_count >= 0
                ? phi_envelope_headroom_hist_list_ms[s] : -1;
        slot->phi_envelope_headroom_hist_list_headroom[s] =
            slot->phi_envelope_headroom_hist_list_count >= 0
                ? phi_envelope_headroom_hist_list_headroom[s]
                : -1;
    }
    slot->phi_envelope_headroom_margin_samples =
        phi_envelope_headroom_margin_samples;
    slot->phi_envelope_headroom_margin_share =
        phi_envelope_headroom_margin_share;
    slot->phi_envelope_headroom_margin_cluster_members =
        phi_envelope_headroom_margin_cluster_members;
    slot->phi_envelope_headroom_margin_cluster_margin_samples =
        phi_envelope_headroom_margin_cluster_margin_samples;
    slot->phi_envelope_headroom_margin_cluster_samples =
        phi_envelope_headroom_margin_cluster_samples;
    slot->phi_envelope_headroom_margin_cluster_share =
        phi_envelope_headroom_margin_cluster_share;
    slot->seed_rejoin_pending = seed_rejoin_pending;
    slot->probe_rate_hist_list_count =
        (probe_rate_hist_list_ms && probe_rate_hist_list_rate)
            ? probe_rate_hist_list_count : -1;
    for (int s = 0; s < PULSE_PROBE_RATE_HISTORY; s++) {
        slot->probe_rate_hist_list_ms[s] =
            slot->probe_rate_hist_list_count >= 0
                ? probe_rate_hist_list_ms[s] : -1;
        slot->probe_rate_hist_list_rate[s] =
            slot->probe_rate_hist_list_count >= 0
                ? probe_rate_hist_list_rate[s] : -1;
    }
    log->head = (log->head + 1) % log->cap;
    if (log->count < log->cap) log->count++;
}

uint64_t pulse_event_record(pulse_event_log_t *log, pulse_event_type_t type,
                            const char *id, uint32_t incarnation,
                            int64_t unix_ts) {
    return pulse_event_record_phi(log, type, id, incarnation, unix_ts,
                                  -1);
}

uint64_t pulse_event_record_phi(pulse_event_log_t *log,
                                pulse_event_type_t type, const char *id,
                                uint32_t incarnation, int64_t unix_ts,
                                double phi) {
    return pulse_event_record_full(log, type, id, incarnation, unix_ts,
                                   phi, -1);
}

uint64_t pulse_event_record_full(pulse_event_log_t *log,
                                 pulse_event_type_t type, const char *id,
                                 uint32_t incarnation, int64_t unix_ts,
                                 double phi, int64_t last_seen_ms) {
    return pulse_event_record_probes(log, type, id, incarnation,
                                     unix_ts, phi, last_seen_ms, -1,
                                     -1);
}

uint64_t pulse_event_record_probes(pulse_event_log_t *log,
                                   pulse_event_type_t type, const char *id,
                                   uint32_t incarnation, int64_t unix_ts,
                                   double phi, int64_t last_seen_ms,
                                   int64_t probes_sent,
                                   int64_t probes_answered) {
    return pulse_event_record_rate(log, type, id, incarnation,
                                   unix_ts, phi, last_seen_ms,
                                   probes_sent, probes_answered, -1);
}

uint64_t pulse_event_record_rate(pulse_event_log_t *log,
                                 pulse_event_type_t type, const char *id,
                                 uint32_t incarnation, int64_t unix_ts,
                                 double phi, int64_t last_seen_ms,
                                 int64_t probes_sent,
                                 int64_t probes_answered,
                                 double probe_rate) {
    return pulse_event_record_suspect_ms(log, type, id, incarnation,
                                         unix_ts, phi, last_seen_ms,
                                         probes_sent, probes_answered,
                                         probe_rate, -1);
}

uint64_t pulse_event_record_suspect_ms(pulse_event_log_t *log,
                                       pulse_event_type_t type,
                                       const char *id,
                                       uint32_t incarnation,
                                       int64_t unix_ts, double phi,
                                       int64_t last_seen_ms,
                                       int64_t probes_sent,
                                       int64_t probes_answered,
                                       double probe_rate,
                                       int64_t suspect_ms) {
    return pulse_event_record_rtt_mean_ms(log, type, id, incarnation,
                                          unix_ts, phi, last_seen_ms,
                                          probes_sent, probes_answered,
                                          probe_rate, suspect_ms, -1);
}

uint64_t pulse_event_record_rtt_mean_ms(pulse_event_log_t *log,
                                       pulse_event_type_t type,
                                       const char *id,
                                       uint32_t incarnation,
                                       int64_t unix_ts, double phi,
                                       int64_t last_seen_ms,
                                       int64_t probes_sent,
                                       int64_t probes_answered,
                                       double probe_rate,
                                       int64_t suspect_ms,
                                       int64_t rtt_mean_ms) {
    return pulse_event_record_flap_rate(log, type, id, incarnation,
                                        unix_ts, phi, last_seen_ms,
                                        probes_sent, probes_answered,
                                        probe_rate, suspect_ms,
                                        rtt_mean_ms, -1);
}

uint64_t pulse_event_record_flap_rate(pulse_event_log_t *log,
                                      pulse_event_type_t type,
                                      const char *id,
                                      uint32_t incarnation,
                                      int64_t unix_ts, double phi,
                                      int64_t last_seen_ms,
                                      int64_t probes_sent,
                                      int64_t probes_answered,
                                      double probe_rate,
                                      int64_t suspect_ms,
                                      int64_t rtt_mean_ms,
                                      int64_t flaps_10m) {
    return pulse_event_record_flap_count(log, type, id, incarnation,
                                         unix_ts, phi, last_seen_ms,
                                         probes_sent, probes_answered,
                                         probe_rate, suspect_ms,
                                         rtt_mean_ms, flaps_10m, -1);
}

uint64_t pulse_event_record_flap_count(pulse_event_log_t *log,
                                       pulse_event_type_t type,
                                       const char *id,
                                       uint32_t incarnation,
                                       int64_t unix_ts, double phi,
                                       int64_t last_seen_ms,
                                       int64_t probes_sent,
                                       int64_t probes_answered,
                                       double probe_rate,
                                       int64_t suspect_ms,
                                       int64_t rtt_mean_ms,
                                       int64_t flaps_10m,
                                       int64_t flap_count) {
    return pulse_event_record_traffic(log, type, id, incarnation,
                                      unix_ts, phi, last_seen_ms,
                                      probes_sent, probes_answered,
                                      probe_rate, suspect_ms,
                                      rtt_mean_ms, flaps_10m,
                                      flap_count, -1, -1);
}

uint64_t pulse_event_record_traffic(pulse_event_log_t *log,
                                    pulse_event_type_t type,
                                    const char *id,
                                    uint32_t incarnation,
                                    int64_t unix_ts, double phi,
                                    int64_t last_seen_ms,
                                    int64_t probes_sent,
                                    int64_t probes_answered,
                                    double probe_rate,
                                    int64_t suspect_ms,
                                    int64_t rtt_mean_ms,
                                    int64_t flaps_10m,
                                    int64_t flap_count,
                                    int64_t traffic_sent,
                                    int64_t traffic_recv) {
    return pulse_event_record_rtt_hist(log, type, id, incarnation,
                                       unix_ts, phi, last_seen_ms,
                                       probes_sent, probes_answered,
                                       probe_rate, suspect_ms,
                                       rtt_mean_ms, flaps_10m,
                                       flap_count, traffic_sent,
                                       traffic_recv, NULL, -1, -1,
                                       -1);
}

uint64_t pulse_event_record_rtt_hist(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples) {
    return pulse_event_record_last_gossip(log, type, id, incarnation,
                                          unix_ts, phi, last_seen_ms,
                                          probes_sent, probes_answered,
                                          probe_rate, suspect_ms,
                                          rtt_mean_ms, flaps_10m,
                                          flap_count, traffic_sent,
                                          traffic_recv, rtt_hist,
                                          probe_rate_hist_latest,
                                          probe_rate_hist_min,
                                          probe_rate_hist_samples,
                                          -1);
}

uint64_t pulse_event_record_last_gossip(pulse_event_log_t *log,
                                        pulse_event_type_t type,
                                        const char *id,
                                        uint32_t incarnation,
                                        int64_t unix_ts, double phi,
                                        int64_t last_seen_ms,
                                        int64_t probes_sent,
                                        int64_t probes_answered,
                                        double probe_rate,
                                        int64_t suspect_ms,
                                        int64_t rtt_mean_ms,
                                        int64_t flaps_10m,
                                        int64_t flap_count,
                                        int64_t traffic_sent,
                                        int64_t traffic_recv,
                                        const int64_t *rtt_hist,
                                        double probe_rate_hist_latest,
                                        double probe_rate_hist_min,
                                        int64_t probe_rate_hist_samples,
                                        int64_t last_gossip_ms) {
    return pulse_event_record_rtt(log, type, id, incarnation,
                                  unix_ts, phi, last_seen_ms,
                                  probes_sent, probes_answered,
                                  probe_rate, suspect_ms,
                                  rtt_mean_ms, flaps_10m,
                                  flap_count, traffic_sent,
                                  traffic_recv, rtt_hist,
                                  probe_rate_hist_latest,
                                  probe_rate_hist_min,
                                  probe_rate_hist_samples,
                                  last_gossip_ms, -1, -1);
}

uint64_t pulse_event_record_rtt(pulse_event_log_t *log,
                                pulse_event_type_t type,
                                const char *id,
                                uint32_t incarnation,
                                int64_t unix_ts, double phi,
                                int64_t last_seen_ms,
                                int64_t probes_sent,
                                int64_t probes_answered,
                                double probe_rate,
                                int64_t suspect_ms,
                                int64_t rtt_mean_ms,
                                int64_t flaps_10m,
                                int64_t flap_count,
                                int64_t traffic_sent,
                                int64_t traffic_recv,
                                const int64_t *rtt_hist,
                                double probe_rate_hist_latest,
                                double probe_rate_hist_min,
                                int64_t probe_rate_hist_samples,
                                int64_t last_gossip_ms,
                                int64_t rtt_ms,
                                int64_t rtt_max_ms) {
    return pulse_event_record_detect(log, type, id, incarnation,
                                     unix_ts, phi, last_seen_ms,
                                     probes_sent, probes_answered,
                                     probe_rate, suspect_ms,
                                     rtt_mean_ms, flaps_10m,
                                     flap_count, traffic_sent,
                                     traffic_recv, rtt_hist,
                                     probe_rate_hist_latest,
                                     probe_rate_hist_min,
                                     probe_rate_hist_samples,
                                     last_gossip_ms, rtt_ms,
                                     rtt_max_ms, -1, -1);
}

uint64_t pulse_event_record_detect(pulse_event_log_t *log,
                                   pulse_event_type_t type,
                                   const char *id,
                                   uint32_t incarnation,
                                   int64_t unix_ts, double phi,
                                   int64_t last_seen_ms,
                                   int64_t probes_sent,
                                   int64_t probes_answered,
                                   double probe_rate,
                                   int64_t suspect_ms,
                                   int64_t rtt_mean_ms,
                                   int64_t flaps_10m,
                                   int64_t flap_count,
                                   int64_t traffic_sent,
                                   int64_t traffic_recv,
                                   const int64_t *rtt_hist,
                                   double probe_rate_hist_latest,
                                   double probe_rate_hist_min,
                                   int64_t probe_rate_hist_samples,
                                   int64_t last_gossip_ms,
                                   int64_t rtt_ms,
                                   int64_t rtt_max_ms,
                                   int64_t detect_ms,
                                   int64_t suspect_dead_ms) {
    return pulse_event_record_phi_hist(log, type, id, incarnation,
                                       unix_ts, phi, last_seen_ms,
                                       probes_sent, probes_answered,
                                       probe_rate, suspect_ms,
                                       rtt_mean_ms, flaps_10m,
                                       flap_count, traffic_sent,
                                       traffic_recv, rtt_hist,
                                       probe_rate_hist_latest,
                                       probe_rate_hist_min,
                                       probe_rate_hist_samples,
                                       last_gossip_ms, rtt_ms,
                                       rtt_max_ms, detect_ms,
                                       suspect_dead_ms, -1, -1, -1);
}

uint64_t pulse_event_record_phi_hist(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples) {
    return pulse_event_record_traffic_kinds(log, type, id,
                                            incarnation, unix_ts,
                                            phi, last_seen_ms,
                                            probes_sent,
                                            probes_answered,
                                            probe_rate, suspect_ms,
                                            rtt_mean_ms, flaps_10m,
                                            flap_count, traffic_sent,
                                            traffic_recv, rtt_hist,
                                            probe_rate_hist_latest,
                                            probe_rate_hist_min,
                                            probe_rate_hist_samples,
                                            last_gossip_ms, rtt_ms,
                                            rtt_max_ms, detect_ms,
                                            suspect_dead_ms,
                                            phi_hist_latest,
                                            phi_hist_max,
                                            phi_hist_samples, NULL,
                                            NULL);
}

uint64_t pulse_event_record_traffic_kinds(pulse_event_log_t *log,
                                          pulse_event_type_t type,
                                          const char *id,
                                          uint32_t incarnation,
                                          int64_t unix_ts, double phi,
                                          int64_t last_seen_ms,
                                          int64_t probes_sent,
                                          int64_t probes_answered,
                                          double probe_rate,
                                          int64_t suspect_ms,
                                          int64_t rtt_mean_ms,
                                          int64_t flaps_10m,
                                          int64_t flap_count,
                                          int64_t traffic_sent,
                                          int64_t traffic_recv,
                                          const int64_t *rtt_hist,
                                          double probe_rate_hist_latest,
                                          double probe_rate_hist_min,
                                          int64_t probe_rate_hist_samples,
                                          int64_t last_gossip_ms,
                                          int64_t rtt_ms,
                                          int64_t rtt_max_ms,
                                          int64_t detect_ms,
                                          int64_t suspect_dead_ms,
                                          double phi_hist_latest,
                                          double phi_hist_max,
                                          int64_t phi_hist_samples,
                                          const int64_t *traffic_sent_kinds,
                                          const int64_t *traffic_recv_kinds) {
    return pulse_event_record_phi_hist_list(log, type, id,
                                            incarnation, unix_ts,
                                            phi, last_seen_ms,
                                            probes_sent,
                                            probes_answered,
                                            probe_rate, suspect_ms,
                                            rtt_mean_ms, flaps_10m,
                                            flap_count, traffic_sent,
                                            traffic_recv, rtt_hist,
                                            probe_rate_hist_latest,
                                            probe_rate_hist_min,
                                            probe_rate_hist_samples,
                                            last_gossip_ms, rtt_ms,
                                            rtt_max_ms, detect_ms,
                                            suspect_dead_ms,
                                            phi_hist_latest,
                                            phi_hist_max,
                                            phi_hist_samples,
                                            traffic_sent_kinds,
                                            traffic_recv_kinds, NULL,
                                            NULL, -1);
}

uint64_t pulse_event_record_phi_hist_list(pulse_event_log_t *log,
                                          pulse_event_type_t type,
                                          const char *id,
                                          uint32_t incarnation,
                                          int64_t unix_ts, double phi,
                                          int64_t last_seen_ms,
                                          int64_t probes_sent,
                                          int64_t probes_answered,
                                          double probe_rate,
                                          int64_t suspect_ms,
                                          int64_t rtt_mean_ms,
                                          int64_t flaps_10m,
                                          int64_t flap_count,
                                          int64_t traffic_sent,
                                          int64_t traffic_recv,
                                          const int64_t *rtt_hist,
                                          double probe_rate_hist_latest,
                                          double probe_rate_hist_min,
                                          int64_t probe_rate_hist_samples,
                                          int64_t last_gossip_ms,
                                          int64_t rtt_ms,
                                          int64_t rtt_max_ms,
                                          int64_t detect_ms,
                                          int64_t suspect_dead_ms,
                                          double phi_hist_latest,
                                          double phi_hist_max,
                                          int64_t phi_hist_samples,
                                          const int64_t *traffic_sent_kinds,
                                          const int64_t *traffic_recv_kinds,
                                          const int64_t *phi_hist_list_ms,
                                          const double *phi_hist_list_phi,
                                          int64_t phi_hist_list_count) {
    return pulse_event_record_detect_stats(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms,
        probes_sent, probes_answered, probe_rate, suspect_ms,
        rtt_mean_ms, flaps_10m, flap_count, traffic_sent,
        traffic_recv, rtt_hist, probe_rate_hist_latest,
        probe_rate_hist_min, probe_rate_hist_samples,
        last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms,
        suspect_dead_ms, phi_hist_latest, phi_hist_max,
        phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds,
        phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count,
        -1, -1, -1, -1, -1, -1);
}

uint64_t pulse_event_record_detect_stats(pulse_event_log_t *log,
                                         pulse_event_type_t type,
                                         const char *id,
                                         uint32_t incarnation,
                                         int64_t unix_ts, double phi,
                                         int64_t last_seen_ms,
                                         int64_t probes_sent,
                                         int64_t probes_answered,
                                         double probe_rate,
                                         int64_t suspect_ms,
                                         int64_t rtt_mean_ms,
                                         int64_t flaps_10m,
                                         int64_t flap_count,
                                         int64_t traffic_sent,
                                         int64_t traffic_recv,
                                         const int64_t *rtt_hist,
                                         double probe_rate_hist_latest,
                                         double probe_rate_hist_min,
                                         int64_t probe_rate_hist_samples,
                                         int64_t last_gossip_ms,
                                         int64_t rtt_ms,
                                         int64_t rtt_max_ms,
                                         int64_t detect_ms,
                                         int64_t suspect_dead_ms,
                                         double phi_hist_latest,
                                         double phi_hist_max,
                                         int64_t phi_hist_samples,
                                         const int64_t *traffic_sent_kinds,
                                         const int64_t *traffic_recv_kinds,
                                         const int64_t *phi_hist_list_ms,
                                         const double *phi_hist_list_phi,
                                         int64_t phi_hist_list_count,
                                         int64_t detect_mean_ms,
                                         int64_t detect_max_ms,
                                         int64_t detect_samples,
                                         int64_t suspect_dead_mean_ms,
                                         int64_t suspect_dead_max_ms,
                                         int64_t suspect_dead_samples) {
    return pulse_event_record_source_meta(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms,
        probes_sent, probes_answered, probe_rate, suspect_ms,
        rtt_mean_ms, flaps_10m, flap_count, traffic_sent,
        traffic_recv, rtt_hist, probe_rate_hist_latest,
        probe_rate_hist_min, probe_rate_hist_samples,
        last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms,
        suspect_dead_ms, phi_hist_latest, phi_hist_max,
        phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds,
        phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count,
        detect_mean_ms, detect_max_ms, detect_samples,
        suspect_dead_mean_ms, suspect_dead_max_ms,
        suspect_dead_samples, NULL, NULL, -1);
}

uint64_t pulse_event_record_source_meta(pulse_event_log_t *log,
                                        pulse_event_type_t type,
                                        const char *id,
                                        uint32_t incarnation,
                                        int64_t unix_ts, double phi,
                                        int64_t last_seen_ms,
                                        int64_t probes_sent,
                                        int64_t probes_answered,
                                        double probe_rate,
                                        int64_t suspect_ms,
                                        int64_t rtt_mean_ms,
                                        int64_t flaps_10m,
                                        int64_t flap_count,
                                        int64_t traffic_sent,
                                        int64_t traffic_recv,
                                        const int64_t *rtt_hist,
                                        double probe_rate_hist_latest,
                                        double probe_rate_hist_min,
                                        int64_t probe_rate_hist_samples,
                                        int64_t last_gossip_ms,
                                        int64_t rtt_ms,
                                        int64_t rtt_max_ms,
                                        int64_t detect_ms,
                                        int64_t suspect_dead_ms,
                                        double phi_hist_latest,
                                        double phi_hist_max,
                                        int64_t phi_hist_samples,
                                        const int64_t *traffic_sent_kinds,
                                        const int64_t *traffic_recv_kinds,
                                        const int64_t *phi_hist_list_ms,
                                        const double *phi_hist_list_phi,
                                        int64_t phi_hist_list_count,
                                        int64_t detect_mean_ms,
                                        int64_t detect_max_ms,
                                        int64_t detect_samples,
                                        int64_t suspect_dead_mean_ms,
                                        int64_t suspect_dead_max_ms,
                                        int64_t suspect_dead_samples,
                                        const char *source,
                                        const meta_kv_t *meta,
                                        int meta_count) {
    return pulse_event_record_indirect(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms,
        probes_sent, probes_answered, probe_rate, suspect_ms,
        rtt_mean_ms, flaps_10m, flap_count, traffic_sent,
        traffic_recv, rtt_hist, probe_rate_hist_latest,
        probe_rate_hist_min, probe_rate_hist_samples,
        last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms,
        suspect_dead_ms, phi_hist_latest, phi_hist_max,
        phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds,
        phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count,
        detect_mean_ms, detect_max_ms, detect_samples,
        suspect_dead_mean_ms, suspect_dead_max_ms,
        suspect_dead_samples, source, meta, meta_count,
        -1, -1, -1, -1);
}

uint64_t pulse_event_record_indirect(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless) {
    return pulse_event_record_relay(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms,
        probes_sent, probes_answered, probe_rate, suspect_ms,
        rtt_mean_ms, flaps_10m, flap_count, traffic_sent,
        traffic_recv, rtt_hist, probe_rate_hist_latest,
        probe_rate_hist_min, probe_rate_hist_samples,
        last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms,
        suspect_dead_ms, phi_hist_latest, phi_hist_max,
        phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds,
        phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count,
        detect_mean_ms, detect_max_ms, detect_samples,
        suspect_dead_mean_ms, suspect_dead_max_ms,
        suspect_dead_samples, source, meta, meta_count,
        indirect_requested, indirect_answered,
        indirect_unanswered, indirect_relayless, -1, -1, -1);
}

uint64_t pulse_event_record_relay(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped) {
    return pulse_event_record_seed_rejoin(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms,
        probes_sent, probes_answered, probe_rate, suspect_ms,
        rtt_mean_ms, flaps_10m, flap_count, traffic_sent,
        traffic_recv, rtt_hist, probe_rate_hist_latest,
        probe_rate_hist_min, probe_rate_hist_samples,
        last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms,
        suspect_dead_ms, phi_hist_latest, phi_hist_max,
        phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds,
        phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count,
        detect_mean_ms, detect_max_ms, detect_samples,
        suspect_dead_mean_ms, suspect_dead_max_ms,
        suspect_dead_samples, source, meta, meta_count,
        indirect_requested, indirect_answered,
        indirect_unanswered, indirect_relayless,
        relay_forwarded, relay_expired, relay_dropped, -1);
}

uint64_t pulse_event_record_seed_rejoin(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins) {
    return pulse_event_record_probe_rate_hist_list(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms,
        probes_sent, probes_answered, probe_rate, suspect_ms,
        rtt_mean_ms, flaps_10m, flap_count, traffic_sent,
        traffic_recv, rtt_hist, probe_rate_hist_latest,
        probe_rate_hist_min, probe_rate_hist_samples,
        last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms,
        suspect_dead_ms, phi_hist_latest, phi_hist_max,
        phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds,
        phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count,
        detect_mean_ms, detect_max_ms, detect_samples,
        suspect_dead_mean_ms, suspect_dead_max_ms,
        suspect_dead_samples, source, meta, meta_count,
        indirect_requested, indirect_answered,
        indirect_unanswered, indirect_relayless, relay_forwarded,
        relay_expired, relay_dropped, seed_rejoins, NULL, NULL, -1);
}

uint64_t pulse_event_record_probe_rate_hist_list(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count) {
    return pulse_event_record_refute(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms,
        probes_sent, probes_answered, probe_rate, suspect_ms,
        rtt_mean_ms, flaps_10m, flap_count, traffic_sent,
        traffic_recv, rtt_hist, probe_rate_hist_latest,
        probe_rate_hist_min, probe_rate_hist_samples,
        last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms,
        suspect_dead_ms, phi_hist_latest, phi_hist_max,
        phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds,
        phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count,
        detect_mean_ms, detect_max_ms, detect_samples,
        suspect_dead_mean_ms, suspect_dead_max_ms,
        suspect_dead_samples, source, meta, meta_count,
        indirect_requested, indirect_answered,
        indirect_unanswered, indirect_relayless, relay_forwarded,
        relay_expired, relay_dropped, seed_rejoins,
        probe_rate_hist_list_ms, probe_rate_hist_list_rate,
        probe_rate_hist_list_count, -1, -1, -1, -1, NULL);
}

uint64_t pulse_event_record_refute(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist) {
    return pulse_event_record_latency_hist(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, NULL, NULL);
}

uint64_t pulse_event_record_latency_hist(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist) {
    return pulse_event_record_phi_buckets(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, NULL);
}

uint64_t pulse_event_record_phi_buckets(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets)  {
    return pulse_event_record_probe_rate_buckets(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, NULL);
}

uint64_t pulse_event_record_probe_rate_buckets(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets) {
    return pulse_event_record_seed_rejoin_failures(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, -1);
}

uint64_t pulse_event_record_seed_rejoin_failures(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures) {
    return pulse_event_record_seed_rejoin_backoff_ms(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, seed_rejoin_failures, -1);
}

uint64_t pulse_event_record_seed_rejoin_backoff_ms(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms) {
    return pulse_event_record_seed_last_rejoin_ms(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, seed_rejoin_failures, seed_rejoin_backoff_ms, -1);
}

uint64_t pulse_event_record_seed_last_rejoin_ms(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms) {
    return pulse_event_record_seed_last_rejoin_age_ms(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, seed_rejoin_failures, seed_rejoin_backoff_ms, seed_last_rejoin_ms, -1);
}

uint64_t pulse_event_record_seed_last_rejoin_age_ms(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms) {
    return pulse_event_record_seed_rejoin_next_due_ms(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, seed_rejoin_failures, seed_rejoin_backoff_ms, seed_last_rejoin_ms, seed_last_rejoin_age_ms, -1);
}

uint64_t pulse_event_record_seed_rejoin_next_due_ms(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms) {
    return pulse_event_record_seed_rejoin_pending(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, seed_rejoin_failures, seed_rejoin_backoff_ms, seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms, -1);
}

uint64_t pulse_event_record_seed_rejoin_pending(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_pending) {
    return pulse_event_record_seed_rejoin_next_due_in_ms(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, seed_rejoin_failures, seed_rejoin_backoff_ms, seed_last_rejoin_ms, seed_last_rejoin_age_ms, seed_rejoin_next_due_ms, -1, seed_rejoin_pending);
}

uint64_t pulse_event_record_seed_rejoin_next_due_in_ms(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     int64_t seed_rejoin_pending) {
    return pulse_event_record_phi_threshold_effective(
        log, type, id, incarnation, unix_ts, phi, last_seen_ms, probes_sent, probes_answered, probe_rate, suspect_ms, rtt_mean_ms, flaps_10m, flap_count, traffic_sent, traffic_recv, rtt_hist, probe_rate_hist_latest, probe_rate_hist_min, probe_rate_hist_samples, last_gossip_ms, rtt_ms, rtt_max_ms, detect_ms, suspect_dead_ms, phi_hist_latest, phi_hist_max, phi_hist_samples, traffic_sent_kinds, traffic_recv_kinds, phi_hist_list_ms, phi_hist_list_phi, phi_hist_list_count, detect_mean_ms, detect_max_ms, detect_samples, suspect_dead_mean_ms, suspect_dead_max_ms, suspect_dead_samples, source, meta, meta_count, indirect_requested, indirect_answered, indirect_unanswered, indirect_relayless, relay_forwarded, relay_expired, relay_dropped, seed_rejoins, probe_rate_hist_list_ms, probe_rate_hist_list_rate, probe_rate_hist_list_count, refute_ms, refute_mean_ms, refute_max_ms, refute_samples, refute_hist, detect_hist, suspect_dead_hist, phi_hist_buckets, probe_rate_hist_buckets, seed_rejoin_failures, seed_rejoin_backoff_ms, seed_last_rejoin_ms, seed_last_rejoin_age_ms, seed_rejoin_next_due_ms, seed_rejoin_next_due_in_ms, -1, seed_rejoin_pending);
}

uint64_t pulse_event_record_phi_threshold_effective(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     double phi_threshold_effective,
                                     int64_t seed_rejoin_pending) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq++;
    log_insert(log, seq, type, id, incarnation, unix_ts, phi,
               last_seen_ms, probes_sent, probes_answered, probe_rate,
               suspect_ms, rtt_mean_ms, flaps_10m, flap_count,
               traffic_sent, traffic_recv, rtt_hist,
               probe_rate_hist_latest, probe_rate_hist_min,
               probe_rate_hist_samples, last_gossip_ms, rtt_ms,
               rtt_max_ms, detect_ms, suspect_dead_ms,
               detect_mean_ms, detect_max_ms, detect_samples,
               suspect_dead_mean_ms, suspect_dead_max_ms,
               suspect_dead_samples,
               phi_hist_latest, phi_hist_max, phi_hist_samples,
               traffic_sent_kinds, traffic_recv_kinds,
               phi_hist_list_ms, phi_hist_list_phi,
               phi_hist_list_count, source, meta, meta_count,
               indirect_requested, indirect_answered,
               indirect_unanswered, indirect_relayless,
               relay_forwarded, relay_expired, relay_dropped,
               seed_rejoins, probe_rate_hist_list_ms,
               probe_rate_hist_list_rate,
               probe_rate_hist_list_count, refute_ms,
               refute_mean_ms, refute_max_ms, refute_samples,
               refute_hist, detect_hist, suspect_dead_hist,
               phi_hist_buckets, probe_rate_hist_buckets,
               seed_rejoin_failures, seed_rejoin_backoff_ms,
               seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms,
               seed_rejoin_next_due_in_ms,
               phi_threshold_effective, -1, -1, -1, NULL,
               NULL, NULL, -1, -1, -1, -1, NULL,
               NULL, NULL, -1, -1, -1, -1, -1, -1, -1,
               seed_rejoin_pending);
    pthread_cond_broadcast(&log->cond);
    pthread_mutex_unlock(&log->lock);
    return seq;
}

uint64_t pulse_event_record_phi_threshold_effective_hist(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     double phi_threshold_effective,
                                     double phi_threshold_effective_hist_latest,
                                     double phi_threshold_effective_hist_max,
                                     int64_t phi_threshold_effective_hist_samples,
                                     const int64_t *phi_threshold_effective_hist_buckets,
                                     int64_t seed_rejoin_pending) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq++;
    log_insert(log, seq, type, id, incarnation, unix_ts, phi,
               last_seen_ms, probes_sent, probes_answered, probe_rate,
               suspect_ms, rtt_mean_ms, flaps_10m, flap_count,
               traffic_sent, traffic_recv, rtt_hist,
               probe_rate_hist_latest, probe_rate_hist_min,
               probe_rate_hist_samples, last_gossip_ms, rtt_ms,
               rtt_max_ms, detect_ms, suspect_dead_ms,
               detect_mean_ms, detect_max_ms, detect_samples,
               suspect_dead_mean_ms, suspect_dead_max_ms,
               suspect_dead_samples,
               phi_hist_latest, phi_hist_max, phi_hist_samples,
               traffic_sent_kinds, traffic_recv_kinds,
               phi_hist_list_ms, phi_hist_list_phi,
               phi_hist_list_count, source, meta, meta_count,
               indirect_requested, indirect_answered,
               indirect_unanswered, indirect_relayless,
               relay_forwarded, relay_expired, relay_dropped,
               seed_rejoins, probe_rate_hist_list_ms,
               probe_rate_hist_list_rate,
               probe_rate_hist_list_count, refute_ms,
               refute_mean_ms, refute_max_ms, refute_samples,
               refute_hist, detect_hist, suspect_dead_hist,
               phi_hist_buckets, probe_rate_hist_buckets,
               seed_rejoin_failures, seed_rejoin_backoff_ms,
               seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms,
               seed_rejoin_next_due_in_ms,
               phi_threshold_effective,
               phi_threshold_effective_hist_latest,
               phi_threshold_effective_hist_max,
               phi_threshold_effective_hist_samples,
               phi_threshold_effective_hist_buckets,
               NULL, NULL, -1, -1, -1, -1, NULL,
               NULL, NULL, -1, -1, -1, -1, -1, -1, -1,
               seed_rejoin_pending);
    pthread_cond_broadcast(&log->cond);
    pthread_mutex_unlock(&log->lock);
    return seq;
}

uint64_t pulse_event_record_phi_threshold_effective_hist_list(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     double phi_threshold_effective,
                                     double phi_threshold_effective_hist_latest,
                                     double phi_threshold_effective_hist_max,
                                     int64_t phi_threshold_effective_hist_samples,
                                     const int64_t *phi_threshold_effective_hist_buckets,
                                     const int64_t *phi_threshold_effective_hist_list_ms,
                                     const double *phi_threshold_effective_hist_list_bar,
                                     int64_t phi_threshold_effective_hist_list_count,
                                     int64_t seed_rejoin_pending) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq++;
    log_insert(log, seq, type, id, incarnation, unix_ts, phi,
               last_seen_ms, probes_sent, probes_answered, probe_rate,
               suspect_ms, rtt_mean_ms, flaps_10m, flap_count,
               traffic_sent, traffic_recv, rtt_hist,
               probe_rate_hist_latest, probe_rate_hist_min,
               probe_rate_hist_samples, last_gossip_ms, rtt_ms,
               rtt_max_ms, detect_ms, suspect_dead_ms,
               detect_mean_ms, detect_max_ms, detect_samples,
               suspect_dead_mean_ms, suspect_dead_max_ms,
               suspect_dead_samples,
               phi_hist_latest, phi_hist_max, phi_hist_samples,
               traffic_sent_kinds, traffic_recv_kinds,
               phi_hist_list_ms, phi_hist_list_phi,
               phi_hist_list_count, source, meta, meta_count,
               indirect_requested, indirect_answered,
               indirect_unanswered, indirect_relayless,
               relay_forwarded, relay_expired, relay_dropped,
               seed_rejoins, probe_rate_hist_list_ms,
               probe_rate_hist_list_rate,
               probe_rate_hist_list_count, refute_ms,
               refute_mean_ms, refute_max_ms, refute_samples,
               refute_hist, detect_hist, suspect_dead_hist,
               phi_hist_buckets, probe_rate_hist_buckets,
               seed_rejoin_failures, seed_rejoin_backoff_ms,
               seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms,
               seed_rejoin_next_due_in_ms,
               phi_threshold_effective,
               phi_threshold_effective_hist_latest,
               phi_threshold_effective_hist_max,
               phi_threshold_effective_hist_samples,
               phi_threshold_effective_hist_buckets,
               phi_threshold_effective_hist_list_ms,
               phi_threshold_effective_hist_list_bar,
               phi_threshold_effective_hist_list_count,
               -1, -1, -1, NULL, NULL, NULL, -1, -1, -1,
               -1, -1, -1, -1, seed_rejoin_pending);
    pthread_cond_broadcast(&log->cond);
    pthread_mutex_unlock(&log->lock);
    return seq;
}

uint64_t pulse_event_record_phi_envelope_headroom_hist(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     double phi_threshold_effective,
                                     double phi_threshold_effective_hist_latest,
                                     double phi_threshold_effective_hist_max,
                                     int64_t phi_threshold_effective_hist_samples,
                                     const int64_t *phi_threshold_effective_hist_buckets,
                                     const int64_t *phi_threshold_effective_hist_list_ms,
                                     const double *phi_threshold_effective_hist_list_bar,
                                     int64_t phi_threshold_effective_hist_list_count,
                                     double phi_envelope_headroom_hist_latest,
                                     double phi_envelope_headroom_hist_min,
                                     int64_t phi_envelope_headroom_hist_samples,
                                     const int64_t *phi_envelope_headroom_hist_buckets,
                                     int64_t seed_rejoin_pending) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq++;
    log_insert(log, seq, type, id, incarnation, unix_ts, phi,
               last_seen_ms, probes_sent, probes_answered, probe_rate,
               suspect_ms, rtt_mean_ms, flaps_10m, flap_count,
               traffic_sent, traffic_recv, rtt_hist,
               probe_rate_hist_latest, probe_rate_hist_min,
               probe_rate_hist_samples, last_gossip_ms, rtt_ms,
               rtt_max_ms, detect_ms, suspect_dead_ms,
               detect_mean_ms, detect_max_ms, detect_samples,
               suspect_dead_mean_ms, suspect_dead_max_ms,
               suspect_dead_samples,
               phi_hist_latest, phi_hist_max, phi_hist_samples,
               traffic_sent_kinds, traffic_recv_kinds,
               phi_hist_list_ms, phi_hist_list_phi,
               phi_hist_list_count, source, meta, meta_count,
               indirect_requested, indirect_answered,
               indirect_unanswered, indirect_relayless,
               relay_forwarded, relay_expired, relay_dropped,
               seed_rejoins, probe_rate_hist_list_ms,
               probe_rate_hist_list_rate,
               probe_rate_hist_list_count, refute_ms,
               refute_mean_ms, refute_max_ms, refute_samples,
               refute_hist, detect_hist, suspect_dead_hist,
               phi_hist_buckets, probe_rate_hist_buckets,
               seed_rejoin_failures, seed_rejoin_backoff_ms,
               seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms,
               seed_rejoin_next_due_in_ms,
               phi_threshold_effective,
               phi_threshold_effective_hist_latest,
               phi_threshold_effective_hist_max,
               phi_threshold_effective_hist_samples,
               phi_threshold_effective_hist_buckets,
               phi_threshold_effective_hist_list_ms,
               phi_threshold_effective_hist_list_bar,
               phi_threshold_effective_hist_list_count,
               phi_envelope_headroom_hist_latest,
               phi_envelope_headroom_hist_min,
               phi_envelope_headroom_hist_samples,
               phi_envelope_headroom_hist_buckets,
               NULL, NULL, -1, -1, -1, -1, -1, -1, -1,
               seed_rejoin_pending);
    pthread_cond_broadcast(&log->cond);
    pthread_mutex_unlock(&log->lock);
    return seq;
}

uint64_t pulse_event_record_phi_envelope_headroom_hist_list(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     double phi_threshold_effective,
                                     double phi_threshold_effective_hist_latest,
                                     double phi_threshold_effective_hist_max,
                                     int64_t phi_threshold_effective_hist_samples,
                                     const int64_t *phi_threshold_effective_hist_buckets,
                                     const int64_t *phi_threshold_effective_hist_list_ms,
                                     const double *phi_threshold_effective_hist_list_bar,
                                     int64_t phi_threshold_effective_hist_list_count,
                                     double phi_envelope_headroom_hist_latest,
                                     double phi_envelope_headroom_hist_min,
                                     int64_t phi_envelope_headroom_hist_samples,
                                     const int64_t *phi_envelope_headroom_hist_buckets,
                                     const int64_t *phi_envelope_headroom_hist_list_ms,
                                     const double *phi_envelope_headroom_hist_list_headroom,
                                     int64_t phi_envelope_headroom_hist_list_count,
                                     int64_t seed_rejoin_pending) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq++;
    log_insert(log, seq, type, id, incarnation, unix_ts, phi,
               last_seen_ms, probes_sent, probes_answered, probe_rate,
               suspect_ms, rtt_mean_ms, flaps_10m, flap_count,
               traffic_sent, traffic_recv, rtt_hist,
               probe_rate_hist_latest, probe_rate_hist_min,
               probe_rate_hist_samples, last_gossip_ms, rtt_ms,
               rtt_max_ms, detect_ms, suspect_dead_ms,
               detect_mean_ms, detect_max_ms, detect_samples,
               suspect_dead_mean_ms, suspect_dead_max_ms,
               suspect_dead_samples,
               phi_hist_latest, phi_hist_max, phi_hist_samples,
               traffic_sent_kinds, traffic_recv_kinds,
               phi_hist_list_ms, phi_hist_list_phi,
               phi_hist_list_count, source, meta, meta_count,
               indirect_requested, indirect_answered,
               indirect_unanswered, indirect_relayless,
               relay_forwarded, relay_expired, relay_dropped,
               seed_rejoins, probe_rate_hist_list_ms,
               probe_rate_hist_list_rate,
               probe_rate_hist_list_count, refute_ms,
               refute_mean_ms, refute_max_ms, refute_samples,
               refute_hist, detect_hist, suspect_dead_hist,
               phi_hist_buckets, probe_rate_hist_buckets,
               seed_rejoin_failures, seed_rejoin_backoff_ms,
               seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms,
               seed_rejoin_next_due_in_ms,
               phi_threshold_effective,
               phi_threshold_effective_hist_latest,
               phi_threshold_effective_hist_max,
               phi_threshold_effective_hist_samples,
               phi_threshold_effective_hist_buckets,
               phi_threshold_effective_hist_list_ms,
               phi_threshold_effective_hist_list_bar,
               phi_threshold_effective_hist_list_count,
               phi_envelope_headroom_hist_latest,
               phi_envelope_headroom_hist_min,
               phi_envelope_headroom_hist_samples,
               phi_envelope_headroom_hist_buckets,
               phi_envelope_headroom_hist_list_ms,
               phi_envelope_headroom_hist_list_headroom,
               phi_envelope_headroom_hist_list_count,
               -1, -1, -1, -1, -1, -1, seed_rejoin_pending);
    pthread_cond_broadcast(&log->cond);
    pthread_mutex_unlock(&log->lock);
    return seq;
}

uint64_t pulse_event_record_phi_envelope_headroom_margin(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     double phi_threshold_effective,
                                     double phi_threshold_effective_hist_latest,
                                     double phi_threshold_effective_hist_max,
                                     int64_t phi_threshold_effective_hist_samples,
                                     const int64_t *phi_threshold_effective_hist_buckets,
                                     const int64_t *phi_threshold_effective_hist_list_ms,
                                     const double *phi_threshold_effective_hist_list_bar,
                                     int64_t phi_threshold_effective_hist_list_count,
                                     double phi_envelope_headroom_hist_latest,
                                     double phi_envelope_headroom_hist_min,
                                     int64_t phi_envelope_headroom_hist_samples,
                                     const int64_t *phi_envelope_headroom_hist_buckets,
                                     const int64_t *phi_envelope_headroom_hist_list_ms,
                                     const double *phi_envelope_headroom_hist_list_headroom,
                                     int64_t phi_envelope_headroom_hist_list_count,
                                     int64_t phi_envelope_headroom_margin_samples,
                                     double phi_envelope_headroom_margin_share,
                                     int64_t seed_rejoin_pending) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq++;
    log_insert(log, seq, type, id, incarnation, unix_ts, phi,
               last_seen_ms, probes_sent, probes_answered, probe_rate,
               suspect_ms, rtt_mean_ms, flaps_10m, flap_count,
               traffic_sent, traffic_recv, rtt_hist,
               probe_rate_hist_latest, probe_rate_hist_min,
               probe_rate_hist_samples, last_gossip_ms, rtt_ms,
               rtt_max_ms, detect_ms, suspect_dead_ms,
               detect_mean_ms, detect_max_ms, detect_samples,
               suspect_dead_mean_ms, suspect_dead_max_ms,
               suspect_dead_samples,
               phi_hist_latest, phi_hist_max, phi_hist_samples,
               traffic_sent_kinds, traffic_recv_kinds,
               phi_hist_list_ms, phi_hist_list_phi,
               phi_hist_list_count, source, meta, meta_count,
               indirect_requested, indirect_answered,
               indirect_unanswered, indirect_relayless,
               relay_forwarded, relay_expired, relay_dropped,
               seed_rejoins, probe_rate_hist_list_ms,
               probe_rate_hist_list_rate,
               probe_rate_hist_list_count, refute_ms,
               refute_mean_ms, refute_max_ms, refute_samples,
               refute_hist, detect_hist, suspect_dead_hist,
               phi_hist_buckets, probe_rate_hist_buckets,
               seed_rejoin_failures, seed_rejoin_backoff_ms,
               seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms,
               seed_rejoin_next_due_in_ms,
               phi_threshold_effective,
               phi_threshold_effective_hist_latest,
               phi_threshold_effective_hist_max,
               phi_threshold_effective_hist_samples,
               phi_threshold_effective_hist_buckets,
               phi_threshold_effective_hist_list_ms,
               phi_threshold_effective_hist_list_bar,
               phi_threshold_effective_hist_list_count,
               phi_envelope_headroom_hist_latest,
               phi_envelope_headroom_hist_min,
               phi_envelope_headroom_hist_samples,
               phi_envelope_headroom_hist_buckets,
               phi_envelope_headroom_hist_list_ms,
               phi_envelope_headroom_hist_list_headroom,
               phi_envelope_headroom_hist_list_count,
               phi_envelope_headroom_margin_samples,
               phi_envelope_headroom_margin_share,
               -1, -1, -1, -1, seed_rejoin_pending);
    pthread_cond_broadcast(&log->cond);
    pthread_mutex_unlock(&log->lock);
    return seq;
}

uint64_t pulse_event_record_phi_envelope_headroom_margin_cluster(pulse_event_log_t *log,
                                     pulse_event_type_t type,
                                     const char *id,
                                     uint32_t incarnation,
                                     int64_t unix_ts, double phi,
                                     int64_t last_seen_ms,
                                     int64_t probes_sent,
                                     int64_t probes_answered,
                                     double probe_rate,
                                     int64_t suspect_ms,
                                     int64_t rtt_mean_ms,
                                     int64_t flaps_10m,
                                     int64_t flap_count,
                                     int64_t traffic_sent,
                                     int64_t traffic_recv,
                                     const int64_t *rtt_hist,
                                     double probe_rate_hist_latest,
                                     double probe_rate_hist_min,
                                     int64_t probe_rate_hist_samples,
                                     int64_t last_gossip_ms,
                                     int64_t rtt_ms,
                                     int64_t rtt_max_ms,
                                     int64_t detect_ms,
                                     int64_t suspect_dead_ms,
                                     double phi_hist_latest,
                                     double phi_hist_max,
                                     int64_t phi_hist_samples,
                                     const int64_t *traffic_sent_kinds,
                                     const int64_t *traffic_recv_kinds,
                                     const int64_t *phi_hist_list_ms,
                                     const double *phi_hist_list_phi,
                                     int64_t phi_hist_list_count,
                                     int64_t detect_mean_ms,
                                     int64_t detect_max_ms,
                                     int64_t detect_samples,
                                     int64_t suspect_dead_mean_ms,
                                     int64_t suspect_dead_max_ms,
                                     int64_t suspect_dead_samples,
                                     const char *source,
                                     const meta_kv_t *meta,
                                     int meta_count,
                                     int64_t indirect_requested,
                                     int64_t indirect_answered,
                                     int64_t indirect_unanswered,
                                     int64_t indirect_relayless,
                                     int64_t relay_forwarded,
                                     int64_t relay_expired,
                                     int64_t relay_dropped,
                                     int64_t seed_rejoins,
                                     const int64_t *probe_rate_hist_list_ms,
                                     const double *probe_rate_hist_list_rate,
                                     int64_t probe_rate_hist_list_count,
                                     int64_t refute_ms,
                                     int64_t refute_mean_ms,
                                     int64_t refute_max_ms,
                                     int64_t refute_samples,
                                     const int64_t *refute_hist,
                                     const int64_t *detect_hist,
                                     const int64_t *suspect_dead_hist,
                                     const int64_t *phi_hist_buckets,
                                     const int64_t *probe_rate_hist_buckets,
                                     int64_t seed_rejoin_failures,
                                     int64_t seed_rejoin_backoff_ms,
                                     int64_t seed_last_rejoin_ms,
                                     int64_t seed_last_rejoin_age_ms,
                                     int64_t seed_rejoin_next_due_ms,
                                     int64_t seed_rejoin_next_due_in_ms,
                                     double phi_threshold_effective,
                                     double phi_threshold_effective_hist_latest,
                                     double phi_threshold_effective_hist_max,
                                     int64_t phi_threshold_effective_hist_samples,
                                     const int64_t *phi_threshold_effective_hist_buckets,
                                     const int64_t *phi_threshold_effective_hist_list_ms,
                                     const double *phi_threshold_effective_hist_list_bar,
                                     int64_t phi_threshold_effective_hist_list_count,
                                     double phi_envelope_headroom_hist_latest,
                                     double phi_envelope_headroom_hist_min,
                                     int64_t phi_envelope_headroom_hist_samples,
                                     const int64_t *phi_envelope_headroom_hist_buckets,
                                     const int64_t *phi_envelope_headroom_hist_list_ms,
                                     const double *phi_envelope_headroom_hist_list_headroom,
                                     int64_t phi_envelope_headroom_hist_list_count,
                                     int64_t phi_envelope_headroom_margin_samples,
                                     double phi_envelope_headroom_margin_share,
                                     int64_t phi_envelope_headroom_margin_cluster_members,
                                     int64_t phi_envelope_headroom_margin_cluster_margin_samples,
                                     int64_t phi_envelope_headroom_margin_cluster_samples,
                                     double phi_envelope_headroom_margin_cluster_share,
                                     int64_t seed_rejoin_pending) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq++;
    log_insert(log, seq, type, id, incarnation, unix_ts, phi,
               last_seen_ms, probes_sent, probes_answered, probe_rate,
               suspect_ms, rtt_mean_ms, flaps_10m, flap_count,
               traffic_sent, traffic_recv, rtt_hist,
               probe_rate_hist_latest, probe_rate_hist_min,
               probe_rate_hist_samples, last_gossip_ms, rtt_ms,
               rtt_max_ms, detect_ms, suspect_dead_ms,
               detect_mean_ms, detect_max_ms, detect_samples,
               suspect_dead_mean_ms, suspect_dead_max_ms,
               suspect_dead_samples,
               phi_hist_latest, phi_hist_max, phi_hist_samples,
               traffic_sent_kinds, traffic_recv_kinds,
               phi_hist_list_ms, phi_hist_list_phi,
               phi_hist_list_count, source, meta, meta_count,
               indirect_requested, indirect_answered,
               indirect_unanswered, indirect_relayless,
               relay_forwarded, relay_expired, relay_dropped,
               seed_rejoins, probe_rate_hist_list_ms,
               probe_rate_hist_list_rate,
               probe_rate_hist_list_count, refute_ms,
               refute_mean_ms, refute_max_ms, refute_samples,
               refute_hist, detect_hist, suspect_dead_hist,
               phi_hist_buckets, probe_rate_hist_buckets,
               seed_rejoin_failures, seed_rejoin_backoff_ms,
               seed_last_rejoin_ms, seed_last_rejoin_age_ms,
               seed_rejoin_next_due_ms,
               seed_rejoin_next_due_in_ms,
               phi_threshold_effective,
               phi_threshold_effective_hist_latest,
               phi_threshold_effective_hist_max,
               phi_threshold_effective_hist_samples,
               phi_threshold_effective_hist_buckets,
               phi_threshold_effective_hist_list_ms,
               phi_threshold_effective_hist_list_bar,
               phi_threshold_effective_hist_list_count,
               phi_envelope_headroom_hist_latest,
               phi_envelope_headroom_hist_min,
               phi_envelope_headroom_hist_samples,
               phi_envelope_headroom_hist_buckets,
               phi_envelope_headroom_hist_list_ms,
               phi_envelope_headroom_hist_list_headroom,
               phi_envelope_headroom_hist_list_count,
               phi_envelope_headroom_margin_samples,
               phi_envelope_headroom_margin_share,
               phi_envelope_headroom_margin_cluster_members,
               phi_envelope_headroom_margin_cluster_margin_samples,
               phi_envelope_headroom_margin_cluster_samples,
               phi_envelope_headroom_margin_cluster_share,
               seed_rejoin_pending);
    pthread_cond_broadcast(&log->cond);
    pthread_mutex_unlock(&log->lock);
    return seq;
}

/* One line per event in the persisted log (0.38.0):
 * "<seq> <TYPE> <id> <incarnation> <unix_ts>". Ids carry no spaces
 * (host:port, bracketed for IPv6), so a plain %s round-trips. A
 * phi-mode SUSPECTED event (0.60.0) carries a trailing
 * " phi=<value>" — two decimals, the phi at the threshold
 * crossing — and an event whose member was heard from (0.61.0)
 * carries a trailing " last_seen_ms=<ms>" — the ms since this
 * node last heard from the member when the event was recorded —
 * after the phi field when both are present, and an event whose
 * member was probed (0.67.0) carries a trailing
 * " probes_sent=<n> probes_answered=<n>" — how many direct probes
 * this node had sent the member and how many were answered when
 * the event was recorded — after the last_seen_ms field when it is
 * present, and a LOWRATE event (0.68.0) — or a RATEOK event
 * (0.69.0) — carries a trailing
 * " probe_rate=<value>" — two decimals, the recent probe success
 * rate when the threshold was crossed, or when the rate recovered
 * to it — after the probe counts
 * when they are present; and a REVIVED event for a peer that was
 * SUSPECT (0.70.0) carries a trailing " suspect_ms=<ms>" — how
 * long the peer sat SUSPECT before it came back ALIVE — after
 * the probe rate when it is present; and a SLOW event (0.73.0)
 * — or a SLOWOK event — carries a trailing " rtt_mean_ms=<ms>"
 * — the peer's mean probe RTT when the threshold was crossed,
 * or when the mean recovered to it — after the suspicion
 * duration when it is present; and an event whose member had
 * flapped at least once (0.93.0) carries trailing
 * " flaps_10m=<n> flap_count=<n>" — how many of the peer's flap
 * cycles fall inside the recent window and how many it has
 * completed in total when the event was recorded — after the mean
 * probe RTT when it is present: a FLAPRATE event (0.76.0) — or a
 * FLAPOK event — carried only the recent count, and a FLAP event
 * (0.79.0) carried both, before 0.93.0, when the counts joined
 * every event whose member has flapped; and an event whose member had
 * exchanged gossip traffic with this node (0.87.0) carries a
 * trailing " traffic_sent=<n> traffic_recv=<n>" — how many
 * gossip-protocol messages this node had sent the member and
 * how many it had received from it, all kinds summed, when the
 * event was recorded — after the flap_count when it is present;
 * and an event whose member had answered a probe (0.88.0)
 * carries a trailing " rtt_hist=[a,b,c,d,e]" — the five raw
 * per-member RTT histogram bucket counts when the event was
 * recorded — after the traffic totals when they are present;
 * and an event whose member had at least one sampled probe
 * rate (0.88.0) carries a trailing
 * " probe_rate_hist=<latest> <min> <samples>" — the latest and
 * minimum sampled windowed probe success rates and how many
 * samples the window holds, when the event was recorded —
 * after the rtt_hist when it is present; and an event whose
 * member was heard gossiping from (0.89.0 for a STALL or
 * STALLOK event, every event since 0.91.0) carries a trailing
 * " last_gossip_ms=<ms>" — the ms since this node last received
 * gossip from the member when the event was recorded — after
 * the probe_rate_hist when it is present; and an event whose
 * member had answered a probe (0.92.0) carries trailing
 * " rtt_ms=<ms> rtt_max_ms=<ms>" — the last and worst probe
 * RTT when the event was recorded — after the last_gossip_ms
 * when it is present; and an event whose member has a locally
 * measured detection latency or a locally swept death (0.94.0)
 * carries trailing " detect_ms=<ms> suspect_dead_ms=<ms>" —
 * the last detection latency and the last suspect-to-dead
 * duration when the event was recorded — after the rtt_max_ms
 * when it is present; and an event whose member has a sampled
 * phi history (0.95.0) carries a trailing
 * " phi_hist=<latest> <max> <samples>" — the latest and
 * maximum sampled phi and how many samples the window holds
 * when the event was recorded — after the suspect_dead_ms
 * when it is present; and an event whose member had exchanged
 * gossip traffic with this node (0.96.0) carries trailing
 * " traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]"
 * — how many messages of each kind this node had sent the
 * member and how many it had received from it when the event
 * was recorded — after the phi_hist when it is present; and an
 * event whose member has a sampled phi history (0.97.0)
 * carries a trailing
 * " phi_hist_list=[[age,phi],[age,phi],...]" — the member's
 * whole 16-sample phi history when the event was recorded,
 * the same [age_ms, phi] pairs JSON reports as
 * "phi_history", oldest first — after the
 * traffic_recv_kinds when it is present; and an event whose
 * member has at least one locally measured suspicion (0.98.0)
 * carries trailing
 * " detect_mean_ms=<ms> detect_max_ms=<ms> detect_samples=<n>"
 * — the mean and worst detection latency and how many
 * suspicions the mean is over when the event was recorded,
 * the same values JSON reports as "detect_mean_ms" /
 * "detect_max_ms" / "detect_samples" — after the
 * suspect_dead_ms when it is present; and an event whose
 * member has at least one locally swept death (0.98.0)
 * carries trailing
 * " suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
 * suspect_dead_samples=<n>" — the mean and worst
 * suspect-to-dead duration and how many deaths the mean is
 * over when the event was recorded, the same values JSON
 * reports as "suspect_dead_mean_ms" /
 * "suspect_dead_max_ms" / "suspect_dead_samples" — after the
 * detect_samples when it is present; and an event whose
 * member is still in the table when the event is recorded
 * (0.99.0) carries a trailing " source=<word>" — where this
 * node learned the member from ("self", "seed", "peer-file"
 * or "discovered"), the same provenance JSON reports as
 * "source" — after the phi_hist_list when it is present; and
 * an event whose member carries at least one annotation
 * (0.99.0) carries a trailing " meta=<k=v,k=v>" — the
 * member's annotations, the same pairs JSON reports as the
 * "meta" object — after the source when it is present; the
 * loader accepts lines with any of the trailing fields, or
 * none of them. An event with none writes the plain five
 * fields, so existing consumers see byte-identical lines. */

int pulse_event_log_save(pulse_event_log_t *log, const char *path) {
    /* Snapshot the held events in sequence order under the lock,
     * then write outside it: the ring must not stall recorders
     * while the file is being written. */
    pthread_mutex_lock(&log->lock);
    int count = log->count;
    pulse_event_t *held = NULL;
    if (count > 0) {
        held = malloc((size_t)count * sizeof *held);
        if (!held) {
            pthread_mutex_unlock(&log->lock);
            return -1;
        }
        for (int i = 0; i < count; i++) {
            int idx = (log->head - count + i) % log->cap;
            if (idx < 0) idx += log->cap;
            held[i] = log->events[idx];
        }
    }
    pthread_mutex_unlock(&log->lock);

    char tmp[1024];
    if (snprintf(tmp, sizeof tmp, "%s.tmp", path) >= (int)sizeof tmp) {
        free(held);
        return -1;
    }
    FILE *f = fopen(tmp, "w");
    if (!f) {
        free(held);
        return -1;
    }
    for (int i = 0; i < count; i++) {
        /* The base five fields, then each trailing field that is
         * present: phi first, then the last-contact age, then the
         * probe counts, then the probe rate, then the suspicion
         * duration, then the mean probe RTT, then the flap
         * counts, then the traffic totals, then the RTT histogram
         * buckets, then the probe-rate history summary, then the
         * last-gossip age, then the last and worst probe RTT,
         * then the last detection latency and the last
         * suspect-to-dead duration, then the detection-latency
         * aggregates and the suspect-to-dead aggregates, then
         * the phi-history summary, then the per-kind traffic
         * counts, then the full phi-history list, then the
         * member source and metadata — the same order the WATCH
         * stream writes them. */
        fprintf(f, "%llu %s %s %u %lld",
                (unsigned long long)held[i].seq,
                pulse_event_type_name(held[i].type), held[i].id,
                held[i].incarnation, (long long)held[i].unix_ts);
        if (held[i].phi >= 0) fprintf(f, " phi=%.2f", held[i].phi);
        if (held[i].last_seen_ms >= 0)
            fprintf(f, " last_seen_ms=%lld",
                    (long long)held[i].last_seen_ms);
        if (held[i].probes_sent >= 0)
            fprintf(f, " probes_sent=%lld probes_answered=%lld",
                    (long long)held[i].probes_sent,
                    (long long)held[i].probes_answered);
        if (held[i].probe_rate >= 0)
            fprintf(f, " probe_rate=%.2f", held[i].probe_rate);
        if (held[i].suspect_ms >= 0)
            fprintf(f, " suspect_ms=%lld",
                    (long long)held[i].suspect_ms);
        if (held[i].rtt_mean_ms >= 0)
            fprintf(f, " rtt_mean_ms=%lld",
                    (long long)held[i].rtt_mean_ms);
        if (held[i].flaps_10m >= 0)
            fprintf(f, " flaps_10m=%lld",
                    (long long)held[i].flaps_10m);
        if (held[i].flap_count >= 0)
            fprintf(f, " flap_count=%lld",
                    (long long)held[i].flap_count);
        if (held[i].traffic_sent >= 0)
            fprintf(f, " traffic_sent=%lld traffic_recv=%lld",
                    (long long)held[i].traffic_sent,
                    (long long)held[i].traffic_recv);
        if (held[i].rtt_hist[0] >= 0)
            fprintf(f, " rtt_hist=[%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].rtt_hist[0],
                    (long long)held[i].rtt_hist[1],
                    (long long)held[i].rtt_hist[2],
                    (long long)held[i].rtt_hist[3],
                    (long long)held[i].rtt_hist[4]);
        if (held[i].probe_rate_hist_samples >= 0)
            fprintf(f, " probe_rate_hist=%.2f %.2f %lld",
                    held[i].probe_rate_hist_latest,
                    held[i].probe_rate_hist_min,
                    (long long)held[i].probe_rate_hist_samples);
        if (held[i].probe_rate_hist_buckets[0] >= 0)
            fprintf(f, " probe_rate_hist_buckets=[%lld,%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].probe_rate_hist_buckets[0],
                    (long long)held[i].probe_rate_hist_buckets[1],
                    (long long)held[i].probe_rate_hist_buckets[2],
                    (long long)held[i].probe_rate_hist_buckets[3],
                    (long long)held[i].probe_rate_hist_buckets[4],
                    (long long)held[i].probe_rate_hist_buckets[5]);
        if (held[i].last_gossip_ms >= 0)
            fprintf(f, " last_gossip_ms=%lld",
                    (long long)held[i].last_gossip_ms);
        if (held[i].rtt_ms >= 0)
            fprintf(f, " rtt_ms=%lld rtt_max_ms=%lld",
                    (long long)held[i].rtt_ms,
                    (long long)held[i].rtt_max_ms);
        if (held[i].detect_ms >= 0)
            fprintf(f, " detect_ms=%lld",
                    (long long)held[i].detect_ms);
        if (held[i].suspect_dead_ms >= 0)
            fprintf(f, " suspect_dead_ms=%lld",
                    (long long)held[i].suspect_dead_ms);
        if (held[i].detect_samples >= 0)
            fprintf(f, " detect_mean_ms=%lld detect_max_ms=%lld "
                       "detect_samples=%lld",
                    (long long)held[i].detect_mean_ms,
                    (long long)held[i].detect_max_ms,
                    (long long)held[i].detect_samples);
        if (held[i].detect_hist[0] >= 0)
            fprintf(f, " detect_hist=[%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].detect_hist[0],
                    (long long)held[i].detect_hist[1],
                    (long long)held[i].detect_hist[2],
                    (long long)held[i].detect_hist[3],
                    (long long)held[i].detect_hist[4]);
        if (held[i].suspect_dead_samples >= 0)
            fprintf(f, " suspect_dead_mean_ms=%lld "
                       "suspect_dead_max_ms=%lld "
                       "suspect_dead_samples=%lld",
                    (long long)held[i].suspect_dead_mean_ms,
                    (long long)held[i].suspect_dead_max_ms,
                    (long long)held[i].suspect_dead_samples);
        if (held[i].suspect_dead_hist[0] >= 0)
            fprintf(f, " suspect_dead_hist=[%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].suspect_dead_hist[0],
                    (long long)held[i].suspect_dead_hist[1],
                    (long long)held[i].suspect_dead_hist[2],
                    (long long)held[i].suspect_dead_hist[3],
                    (long long)held[i].suspect_dead_hist[4]);
        if (held[i].refute_samples >= 0)
            fprintf(f, " refute_ms=%lld refute_mean_ms=%lld "
                       "refute_max_ms=%lld refute_samples=%lld "
                       "refute_hist=[%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].refute_ms,
                    (long long)held[i].refute_mean_ms,
                    (long long)held[i].refute_max_ms,
                    (long long)held[i].refute_samples,
                    (long long)held[i].refute_hist[0],
                    (long long)held[i].refute_hist[1],
                    (long long)held[i].refute_hist[2],
                    (long long)held[i].refute_hist[3],
                    (long long)held[i].refute_hist[4]);
        if (held[i].phi_hist_samples >= 0)
            fprintf(f, " phi_hist=%.2f %.2f %lld",
                    held[i].phi_hist_latest,
                    held[i].phi_hist_max,
                    (long long)held[i].phi_hist_samples);
        if (held[i].phi_hist_buckets[0] >= 0)
            fprintf(f, " phi_hist_buckets=[%lld,%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].phi_hist_buckets[0],
                    (long long)held[i].phi_hist_buckets[1],
                    (long long)held[i].phi_hist_buckets[2],
                    (long long)held[i].phi_hist_buckets[3],
                    (long long)held[i].phi_hist_buckets[4],
                    (long long)held[i].phi_hist_buckets[5]);
        if (held[i].traffic_sent_kinds[0] >= 0) {
            fprintf(f, " traffic_sent_kinds=[%lld,%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].traffic_sent_kinds[0],
                    (long long)held[i].traffic_sent_kinds[1],
                    (long long)held[i].traffic_sent_kinds[2],
                    (long long)held[i].traffic_sent_kinds[3],
                    (long long)held[i].traffic_sent_kinds[4],
                    (long long)held[i].traffic_sent_kinds[5]);
            fprintf(f, " traffic_recv_kinds=[%lld,%lld,%lld,%lld,%lld,%lld]",
                    (long long)held[i].traffic_recv_kinds[0],
                    (long long)held[i].traffic_recv_kinds[1],
                    (long long)held[i].traffic_recv_kinds[2],
                    (long long)held[i].traffic_recv_kinds[3],
                    (long long)held[i].traffic_recv_kinds[4],
                    (long long)held[i].traffic_recv_kinds[5]);
        }
        if (held[i].phi_hist_list_count >= 0) {
            fprintf(f, " phi_hist_list=[");
            for (int s = 0; s < held[i].phi_hist_list_count; s++)
                fprintf(f, "%s[%lld,%.2f]", s == 0 ? "" : ",",
                        (long long)held[i].phi_hist_list_ms[s],
                        held[i].phi_hist_list_phi[s]);
            fputc(']', f);
        }
        if (held[i].probe_rate_hist_list_count >= 0) {
            fprintf(f, " probe_rate_hist_list=[");
            for (int s = 0; s < held[i].probe_rate_hist_list_count; s++)
                fprintf(f, "%s[%lld,%.2f]", s == 0 ? "" : ",",
                        (long long)held[i].probe_rate_hist_list_ms[s],
                        held[i].probe_rate_hist_list_rate[s]);
            fputc(']', f);
        }
        if (held[i].source[0] != '\0')
            fprintf(f, " source=%s", held[i].source);
        if (held[i].meta_count > 0) {
            char meta_buf[PULSE_MAX_META * (PULSE_META_MAX_LEN + 1)];
            if (member_meta_format_list(held[i].meta,
                                        held[i].meta_count, meta_buf,
                                        sizeof meta_buf) >= 0)
                fprintf(f, " meta=%s", meta_buf);
        }
        if (held[i].indirect_requested >= 0)
            fprintf(f, " indirect_requested=%lld"
                       " indirect_answered=%lld"
                       " indirect_unanswered=%lld"
                       " indirect_relayless=%lld",
                    (long long)held[i].indirect_requested,
                    (long long)held[i].indirect_answered,
                    (long long)held[i].indirect_unanswered,
                    (long long)held[i].indirect_relayless);
        if (held[i].relay_forwarded >= 0)
            fprintf(f, " relay_forwarded=%lld"
                       " relay_expired=%lld"
                       " relay_dropped=%lld",
                    (long long)held[i].relay_forwarded,
                    (long long)held[i].relay_expired,
                    (long long)held[i].relay_dropped);
        if (held[i].seed_rejoins >= 0)
            fprintf(f, " seed_rejoins=%lld",
                    (long long)held[i].seed_rejoins);
        if (held[i].seed_rejoin_failures >= 0)
            fprintf(f, " seed_rejoin_failures=%lld",
                    (long long)held[i].seed_rejoin_failures);
        if (held[i].seed_rejoin_backoff_ms >= 0)
            fprintf(f, " seed_rejoin_backoff_ms=%lld",
                    (long long)held[i].seed_rejoin_backoff_ms);
        if (held[i].seed_last_rejoin_ms >= 0)
            fprintf(f, " seed_last_rejoin_ms=%lld",
                    (long long)held[i].seed_last_rejoin_ms);
        if (held[i].seed_last_rejoin_age_ms >= 0)
            fprintf(f, " seed_last_rejoin_age_ms=%lld",
                    (long long)held[i].seed_last_rejoin_age_ms);
        if (held[i].seed_rejoin_next_due_ms >= 0)
            fprintf(f, " seed_rejoin_next_due_ms=%lld",
                    (long long)held[i].seed_rejoin_next_due_ms);
        if (held[i].seed_rejoin_next_due_in_ms >= 0)
            fprintf(f, " seed_rejoin_next_due_in_ms=%lld",
                    (long long)held[i].seed_rejoin_next_due_in_ms);
        if (held[i].phi_threshold_effective >= 0)
            fprintf(f, " phi_threshold_effective=%.2f",
                    held[i].phi_threshold_effective);
        if (held[i].phi_threshold_effective_hist_samples >= 0)
            fprintf(f, " phi_threshold_effective_hist=%.2f %.2f %lld"
                       " phi_threshold_effective_hist_buckets="
                       "[%lld,%lld,%lld,%lld,%lld,%lld]",
                    held[i].phi_threshold_effective_hist_latest,
                    held[i].phi_threshold_effective_hist_max,
                    (long long)
                        held[i].phi_threshold_effective_hist_samples,
                    (long long)
                        held[i].phi_threshold_effective_hist_buckets[0],
                    (long long)
                        held[i].phi_threshold_effective_hist_buckets[1],
                    (long long)
                        held[i].phi_threshold_effective_hist_buckets[2],
                    (long long)
                        held[i].phi_threshold_effective_hist_buckets[3],
                    (long long)
                        held[i].phi_threshold_effective_hist_buckets[4],
                    (long long)
                        held[i].phi_threshold_effective_hist_buckets[5]);
        if (held[i].phi_threshold_effective_hist_list_count >= 0) {
            fprintf(f, " phi_threshold_effective_hist_list=[");
            for (int s = 0;
                 s < held[i].phi_threshold_effective_hist_list_count;
                 s++)
                fprintf(f, "%s[%lld,%.2f]", s == 0 ? "" : ",",
                        (long long)held[i]
                            .phi_threshold_effective_hist_list_ms[s],
                        held[i]
                            .phi_threshold_effective_hist_list_bar[s]);
            fputc(']', f);
        }
        if (held[i].phi_envelope_headroom_hist_samples >= 0)
            fprintf(f, " phi_envelope_headroom_hist=%.2f %.2f %lld"
                       " phi_envelope_headroom_hist_buckets="
                       "[%lld,%lld,%lld,%lld,%lld,%lld]",
                    held[i].phi_envelope_headroom_hist_latest,
                    held[i].phi_envelope_headroom_hist_min,
                    (long long)
                        held[i].phi_envelope_headroom_hist_samples,
                    (long long)
                        held[i].phi_envelope_headroom_hist_buckets[0],
                    (long long)
                        held[i].phi_envelope_headroom_hist_buckets[1],
                    (long long)
                        held[i].phi_envelope_headroom_hist_buckets[2],
                    (long long)
                        held[i].phi_envelope_headroom_hist_buckets[3],
                    (long long)
                        held[i].phi_envelope_headroom_hist_buckets[4],
                    (long long)
                        held[i].phi_envelope_headroom_hist_buckets[5]);
        if (held[i].phi_envelope_headroom_hist_list_count >= 0) {
            fprintf(f, " phi_envelope_headroom_hist_list=[");
            for (int s = 0;
                 s < held[i].phi_envelope_headroom_hist_list_count;
                 s++)
                fprintf(f, "%s[%lld,%.2f]", s == 0 ? "" : ",",
                        (long long)held[i]
                            .phi_envelope_headroom_hist_list_ms[s],
                        held[i]
                            .phi_envelope_headroom_hist_list_headroom[s]);
            fputc(']', f);
        }
        if (held[i].phi_envelope_headroom_margin_samples >= 0)
            fprintf(f, " phi_envelope_headroom_margin=%lld %.4f",
                    (long long)held[i]
                        .phi_envelope_headroom_margin_samples,
                    held[i].phi_envelope_headroom_margin_share);
        if (held[i].phi_envelope_headroom_margin_cluster_members >= 0)
            fprintf(f,
                    " phi_envelope_headroom_margin_cluster="
                    "%lld %lld %lld %.4f",
                    (long long)held[i]
                        .phi_envelope_headroom_margin_cluster_members,
                    (long long)held[i]
                        .phi_envelope_headroom_margin_cluster_margin_samples,
                    (long long)held[i]
                        .phi_envelope_headroom_margin_cluster_samples,
                    held[i]
                        .phi_envelope_headroom_margin_cluster_share);
        if (held[i].seed_rejoin_pending >= 0)
            fprintf(f, " seed_rejoin_pending=%lld",
                    (long long)held[i].seed_rejoin_pending);
        fputc('\n', f);
    }
    free(held);
    if (fclose(f) != 0) return -1;
    if (rename(tmp, path) != 0) return -1;
    return count;
}

int pulse_event_log_load(pulse_event_log_t *log, const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) return errno == ENOENT ? 0 : -1;
    /* 4096 bytes (1.11.0, 2048 since 0.97.0): a persisted line
     * is as long as the
     * WATCH line it mirrors, and the longest — a FLAP for a peer
     * that answered probes, with every trailing field frozen —
     * runs past 1024 bytes now that the full 16-sample phi
     * history rides at the end; a shorter buffer would split the
     * line and lose the fields past the cut. The source and
     * metadata (0.99.0) add at most ~530 more bytes — eight
     * annotations at their widest — and the indirect counters
     * (1.11.0) ~110 more, so 4096 covers the longest line with
     * room instead of splitting it mid-field. 8192 since
     * 1.81.0: the 16-pair threshold-history list trails
     * the summary, and the fields added since 1.11.0
     * together no longer leave that room. */
    char line[8192];
    int loaded = 0;
    while (fgets(line, sizeof line, f)) {
        unsigned long long seq;
        char type_name[16];
        char id[PULSE_ID_LEN + 16];
        unsigned inc;
        long long ts;
        int n = sscanf(line, "%llu %15s %79s %u %lld", &seq,
                       type_name, id, &inc, &ts);
        if (n != 5) continue;
        /* A phi-mode SUSPECTED event carries a trailing
         * " phi=<value>" (0.60.0), an event whose member was
         * heard from carries a trailing " last_seen_ms=<ms>"
         * (0.61.0), after the phi when both are present, and an
         * event whose member was probed carries a trailing
         * " probes_sent=<n> probes_answered=<n>" (0.67.0),
         * after the last_seen_ms when it is present, and a
         * LOWRATE event carries a trailing " probe_rate=<value>"
         * (0.68.0) — or a RATEOK event (0.69.0) — after the probe
         * counts when they are present, and a REVIVED event for
         * a peer that was SUSPECT carries a trailing
         * " suspect_ms=<ms>" (0.70.0) — after the probe rate
         * when it is present, and a SLOW event carries a
         * trailing " rtt_mean_ms=<ms>" (0.73.0) — or a SLOWOK
         * event — after the suspicion duration when it is
         * present, and an event whose member had flapped at
         * least once carries trailing
         * " flaps_10m=<n> flap_count=<n>" (0.76.0 for a FLAPRATE
         * event, 0.79.0 for a FLAP event, every event since
         * 0.93.0) — after the mean probe RTT when it is present,
         * and an event whose member had exchanged gossip traffic
         * with this node carries a trailing
         * " traffic_sent=<n> traffic_recv=<n>" (0.87.0) —
         * after the flap_count when it is present, and an event
         * whose member had answered a probe carries a trailing
         * " rtt_hist=[a,b,c,d,e]" (0.88.0) — after the traffic
         * totals when they are present, and an event whose
         * member had at least one sampled probe rate carries a
         * trailing " probe_rate_hist=<latest> <min> <samples>"
         * (0.88.0) — after the rtt_hist when it is present, and
         * an event whose member was heard gossiping from
         * carries a trailing " last_gossip_ms=<ms>"
         * (0.89.0 for a STALL or STALLOK event, every event
         * since 0.91.0) — after the probe-rate history summary
         * when it is present, and an event whose member had
         * answered a probe carries trailing
         * " rtt_ms=<ms> rtt_max_ms=<ms>" (0.92.0) — after the
         * last-gossip age when it is present.
         * The fields are parsed independently — any of them may
         * be present without the others — so a line without one,
         * or without all five (written before 0.60.0/0.61.0/
         * 0.67.0/0.68.0/0.70.0/0.73.0/0.76.0/0.79.0/0.87.0/
         * 0.88.0/0.89.0/0.91.0/0.92.0/0.93.0/0.94.0/0.95.0/
         * 0.96.0/0.97.0/0.98.0/0.99.0, or an event with nothing measured),
         * loads with -1 for the missing ones. Ids carry no
         * spaces, so the strstr cannot match inside an id. */
        double phi = -1;
        int64_t last_seen_ms = -1;
        int64_t probes_sent = -1;
        int64_t probes_answered = -1;
        double probe_rate = -1;
        int64_t suspect_ms = -1;
        int64_t rtt_mean_ms = -1;
        int64_t flaps_10m = -1;
        int64_t flap_count = -1;
        int64_t traffic_sent = -1;
        int64_t traffic_recv = -1;
        int64_t rtt_hist[PULSE_MEMBER_RTT_HIST_BUCKETS];
        for (int b = 0; b < PULSE_MEMBER_RTT_HIST_BUCKETS; b++)
            rtt_hist[b] = -1;
        double probe_rate_hist_latest = -1;
        double probe_rate_hist_min = -1;
        int64_t probe_rate_hist_samples = -1;
        const char *phi_at = strstr(line, " phi=");
        if (phi_at) sscanf(phi_at + 5, "%lf", &phi);
        const char *seen_at = strstr(line, " last_seen_ms=");
        if (seen_at) {
            long long v;
            if (sscanf(seen_at + 14, "%lld", &v) == 1)
                last_seen_ms = (int64_t)v;
        }
        const char *sent_at = strstr(line, " probes_sent=");
        if (sent_at) {
            long long v;
            if (sscanf(sent_at + 13, "%lld", &v) == 1)
                probes_sent = (int64_t)v;
        }
        const char *ans_at = strstr(line, " probes_answered=");
        if (ans_at) {
            long long v;
            if (sscanf(ans_at + 17, "%lld", &v) == 1)
                probes_answered = (int64_t)v;
        }
        const char *rate_at = strstr(line, " probe_rate=");
        if (rate_at) sscanf(rate_at + 12, "%lf", &probe_rate);
        const char *suspect_at = strstr(line, " suspect_ms=");
        if (suspect_at) {
            long long v;
            if (sscanf(suspect_at + 12, "%lld", &v) == 1)
                suspect_ms = (int64_t)v;
        }
        const char *rtt_mean_at = strstr(line, " rtt_mean_ms=");
        if (rtt_mean_at) {
            long long v;
            if (sscanf(rtt_mean_at + 13, "%lld", &v) == 1)
                rtt_mean_ms = (int64_t)v;
        }
        const char *flaps_at = strstr(line, " flaps_10m=");
        if (flaps_at) {
            long long v;
            if (sscanf(flaps_at + 11, "%lld", &v) == 1)
                flaps_10m = (int64_t)v;
        }
        const char *flap_count_at = strstr(line, " flap_count=");
        if (flap_count_at) {
            long long v;
            if (sscanf(flap_count_at + 12, "%lld", &v) == 1)
                flap_count = (int64_t)v;
        }
        const char *traffic_sent_at = strstr(line, " traffic_sent=");
        if (traffic_sent_at) {
            long long v;
            if (sscanf(traffic_sent_at + 14, "%lld", &v) == 1)
                traffic_sent = (int64_t)v;
        }
        const char *traffic_recv_at = strstr(line, " traffic_recv=");
        if (traffic_recv_at) {
            long long v;
            if (sscanf(traffic_recv_at + 14, "%lld", &v) == 1)
                traffic_recv = (int64_t)v;
        }
        const char *rtt_hist_at = strstr(line, " rtt_hist=[");
        if (rtt_hist_at) {
            long long a, b, c, d, e;
            if (sscanf(rtt_hist_at + 10,
                       "[%lld,%lld,%lld,%lld,%lld]", &a, &b, &c,
                       &d, &e) == 5) {
                rtt_hist[0] = (int64_t)a;
                rtt_hist[1] = (int64_t)b;
                rtt_hist[2] = (int64_t)c;
                rtt_hist[3] = (int64_t)d;
                rtt_hist[4] = (int64_t)e;
            }
        }
        const char *rate_hist_at = strstr(line, " probe_rate_hist=");
        if (rate_hist_at) {
            double latest, mn;
            long long n;
            if (sscanf(rate_hist_at + 17, "%lf %lf %lld", &latest,
                       &mn, &n) == 3) {
                probe_rate_hist_latest = latest;
                probe_rate_hist_min = mn;
                probe_rate_hist_samples = (int64_t)n;
            }
        }
        /* An event whose member was heard gossiping from
         * carries a trailing " last_gossip_ms=<ms>" (0.89.0
         * for a STALL or STALLOK event, every event since
         * 0.91.0) — after the probe-rate history summary when
         * it is present: the ms since this node last received
         * gossip from the member when the event was recorded.
         * Parsed independently like the other trailing fields,
         * so a line without one — written before 0.89.0, or
         * before 0.91.0 for an event that is not a STALL or
         * STALLOK event, or any event whose member was never
         * heard gossiping from — loads with last_gossip_ms -1. */
        int64_t last_gossip_ms = -1;
        const char *gossip_at = strstr(line, " last_gossip_ms=");
        if (gossip_at) {
            long long v;
            if (sscanf(gossip_at + 16, "%lld", &v) == 1)
                last_gossip_ms = (int64_t)v;
        }
        /* An event whose member had answered a probe carries
         * trailing " rtt_ms=<ms> rtt_max_ms=<ms>" (0.92.0) —
         * after the last-gossip age when it is present: the
         * last and worst probe RTT when the event was recorded.
         * Parsed independently like the other trailing fields,
         * so a line without them — written before 0.92.0, or
         * any event whose member never answered a probe —
         * loads with both -1. */
        int64_t rtt_ms = -1;
        int64_t rtt_max_ms = -1;
        const char *rtt_at = strstr(line, " rtt_ms=");
        if (rtt_at) {
            long long v;
            if (sscanf(rtt_at + 8, "%lld", &v) == 1)
                rtt_ms = (int64_t)v;
        }
        const char *rtt_max_at = strstr(line, " rtt_max_ms=");
        if (rtt_max_at) {
            long long v;
            if (sscanf(rtt_max_at + 12, "%lld", &v) == 1)
                rtt_max_ms = (int64_t)v;
        }
        /* An event whose member has a locally measured
         * detection latency or a locally swept death carries
         * trailing " detect_ms=<ms> suspect_dead_ms=<ms>"
         * (0.94.0) — after the last and worst probe RTT when
         * they are present: the last detection latency and the
         * last suspect-to-dead duration when the event was
         * recorded. Parsed independently like the other
         * trailing fields, so a line without them — written
         * before 0.94.0, or any event whose member has no
         * locally measured suspicion or swept death — loads
         * with both -1, and a line may carry one without the
         * other: a peer suspected but not yet swept dead has
         * a detect_ms and no suspect_dead_ms. */
        int64_t detect_ms = -1;
        int64_t suspect_dead_ms = -1;
        const char *detect_at = strstr(line, " detect_ms=");
        if (detect_at) {
            long long v;
            if (sscanf(detect_at + 11, "%lld", &v) == 1)
                detect_ms = (int64_t)v;
        }
        const char *suspect_dead_at = strstr(line, " suspect_dead_ms=");
        if (suspect_dead_at) {
            long long v;
            if (sscanf(suspect_dead_at + 17, "%lld", &v) == 1)
                suspect_dead_ms = (int64_t)v;
        }
        /* An event whose member has at least one locally
         * measured suspicion carries trailing
         * " detect_mean_ms=<ms> detect_max_ms=<ms>
         * detect_samples=<n>" (0.98.0) — after the last
         * suspect-to-dead duration when it is present: the mean
         * and worst detection latency and how many suspicions
         * the mean is over when the event was recorded — and an
         * event whose member has at least one locally swept
         * death carries trailing
         * " suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
         * suspect_dead_samples=<n>" (0.98.0) — after the detect
         * sample count when it is present: the mean and worst
         * suspect-to-dead duration and how many deaths the mean
         * is over when the event was recorded. Parsed
         * independently like the other trailing fields, so a
         * line without them — written before 0.98.0, or any
         * event whose member has no locally measured suspicion
         * or swept death — loads with mean, maximum and samples
         * all -1, and a line may carry one triple without the
         * other: a peer suspected but not yet swept dead has a
         * detect triple and no suspect-dead triple. */
        int64_t detect_mean_ms = -1;
        int64_t detect_max_ms = -1;
        int64_t detect_samples = -1;
        int64_t suspect_dead_mean_ms = -1;
        int64_t suspect_dead_max_ms = -1;
        int64_t suspect_dead_samples = -1;
        const char *detect_mean_at = strstr(line, " detect_mean_ms=");
        if (detect_mean_at) {
            long long v;
            if (sscanf(detect_mean_at + 16, "%lld", &v) == 1)
                detect_mean_ms = (int64_t)v;
        }
        const char *detect_max_at = strstr(line, " detect_max_ms=");
        if (detect_max_at) {
            long long v;
            if (sscanf(detect_max_at + 15, "%lld", &v) == 1)
                detect_max_ms = (int64_t)v;
        }
        const char *detect_samples_at =
            strstr(line, " detect_samples=");
        if (detect_samples_at) {
            long long v;
            if (sscanf(detect_samples_at + 16, "%lld", &v) == 1)
                detect_samples = (int64_t)v;
        }
        const char *suspect_dead_mean_at =
            strstr(line, " suspect_dead_mean_ms=");
        if (suspect_dead_mean_at) {
            long long v;
            if (sscanf(suspect_dead_mean_at + 22, "%lld", &v) == 1)
                suspect_dead_mean_ms = (int64_t)v;
        }
        const char *suspect_dead_max_at =
            strstr(line, " suspect_dead_max_ms=");
        if (suspect_dead_max_at) {
            long long v;
            if (sscanf(suspect_dead_max_at + 21, "%lld", &v) == 1)
                suspect_dead_max_ms = (int64_t)v;
        }
        const char *suspect_dead_samples_at =
            strstr(line, " suspect_dead_samples=");
        if (suspect_dead_samples_at) {
            long long v;
            if (sscanf(suspect_dead_samples_at + 22, "%lld",
                       &v) == 1)
                suspect_dead_samples = (int64_t)v;
        }
        /* Per-member detect/suspect-dead histograms (1.28.0),
         * parsed independently; old lines load all -1. */
        int64_t detect_hist[PULSE_MEMBER_DETECT_HIST_BUCKETS];
        int64_t suspect_dead_hist[PULSE_MEMBER_SUSPECT_DEAD_HIST_BUCKETS];
        for (int b = 0; b < PULSE_MEMBER_DETECT_HIST_BUCKETS; b++) {
            detect_hist[b] = -1;
            suspect_dead_hist[b] = -1;
        }
        {
            const char *at;
            long long a,b2,c,d,e;
            if ((at = strstr(line, " detect_hist=[")) &&
                sscanf(at + 13, "[%lld,%lld,%lld,%lld,%lld]",
                       &a,&b2,&c,&d,&e) == 5) {
                detect_hist[0]=a; detect_hist[1]=b2;
                detect_hist[2]=c; detect_hist[3]=d; detect_hist[4]=e;
            }
            if ((at = strstr(line, " suspect_dead_hist=[")) &&
                sscanf(at + 19, "[%lld,%lld,%lld,%lld,%lld]",
                       &a,&b2,&c,&d,&e) == 5) {
                suspect_dead_hist[0]=a; suspect_dead_hist[1]=b2;
                suspect_dead_hist[2]=c; suspect_dead_hist[3]=d;
                suspect_dead_hist[4]=e;
            }
        }
        /* Raw phi histogram buckets (1.29.0), parsed
         * independently; old lines load all -1. Note the search
         * string includes "_buckets=[" so it cannot match the
         * phi_hist= summary or phi_hist_list=[. */
        int64_t phi_hist_buckets[PULSE_PHI_HIST_BUCKETS];
        for (int b = 0; b < PULSE_PHI_HIST_BUCKETS; b++)
            phi_hist_buckets[b] = -1;
        {
            const char *at;
            long long a,b2,c,d,e,g;
            if ((at = strstr(line, " phi_hist_buckets=[")) &&
                sscanf(at + 18, "[%lld,%lld,%lld,%lld,%lld,%lld]",
                       &a,&b2,&c,&d,&e,&g) == 6) {
                phi_hist_buckets[0]=a; phi_hist_buckets[1]=b2;
                phi_hist_buckets[2]=c; phi_hist_buckets[3]=d;
                phi_hist_buckets[4]=e; phi_hist_buckets[5]=g;
            }
        }
        /* Raw probe-rate histogram buckets (1.30.0), parsed
         * independently; old lines load all -1. The search string
         * includes "_buckets=[" so it cannot match the
         * probe_rate_hist= summary or probe_rate_hist_list=[. */
        int64_t probe_rate_hist_buckets[PULSE_PROBE_RATE_HIST_BUCKETS];
        for (int b = 0; b < PULSE_PROBE_RATE_HIST_BUCKETS; b++)
            probe_rate_hist_buckets[b] = -1;
        {
            const char *at;
            long long a,b2,c,d,e,g;
            if ((at = strstr(line, " probe_rate_hist_buckets=[")) &&
                sscanf(at + 25, "[%lld,%lld,%lld,%lld,%lld,%lld]",
                       &a,&b2,&c,&d,&e,&g) == 6) {
                probe_rate_hist_buckets[0]=a;
                probe_rate_hist_buckets[1]=b2;
                probe_rate_hist_buckets[2]=c;
                probe_rate_hist_buckets[3]=d;
                probe_rate_hist_buckets[4]=e;
                probe_rate_hist_buckets[5]=g;
            }
        }
        /* Per-member refute latency (1.27.0), parsed independently;
         * old lines load -1s. */
        int64_t refute_ms = -1, refute_mean_ms = -1;
        int64_t refute_max_ms = -1, refute_samples = -1;
        int64_t refute_hist[PULSE_MEMBER_REFUTE_HIST_BUCKETS];
        for (int b = 0; b < PULSE_MEMBER_REFUTE_HIST_BUCKETS; b++)
            refute_hist[b] = -1;
        {
            const char *at;
            long long v;
            if ((at = strstr(line, " refute_ms=")) &&
                sscanf(at + 11, "%lld", &v) == 1) refute_ms = v;
            if ((at = strstr(line, " refute_mean_ms=")) &&
                sscanf(at + 16, "%lld", &v) == 1) refute_mean_ms = v;
            if ((at = strstr(line, " refute_max_ms=")) &&
                sscanf(at + 15, "%lld", &v) == 1) refute_max_ms = v;
            if ((at = strstr(line, " refute_samples=")) &&
                sscanf(at + 16, "%lld", &v) == 1) refute_samples = v;
            if ((at = strstr(line, " refute_hist=["))) {
                long long a,b2,c,d,e;
                if (sscanf(at + 13, "[%lld,%lld,%lld,%lld,%lld]",
                           &a,&b2,&c,&d,&e) == 5) {
                    refute_hist[0]=a; refute_hist[1]=b2;
                    refute_hist[2]=c; refute_hist[3]=d;
                    refute_hist[4]=e;
                }
            }
        }
        /* An event whose member has a sampled phi history
         * carries a trailing
         * " phi_hist=<latest> <max> <samples>" (0.95.0) —
         * after the suspect-to-dead duration when it is
         * present: the latest and maximum sampled phi and how
         * many samples the window holds when the event was
         * recorded. Parsed independently like the other
         * trailing fields, so a line without it — written
         * before 0.95.0, or any event whose member has no
         * sampled phi history — loads with latest, maximum
         * and samples all -1. */
        double phi_hist_latest = -1;
        double phi_hist_max = -1;
        int64_t phi_hist_samples = -1;
        const char *phi_hist_at = strstr(line, " phi_hist=");
        if (phi_hist_at) {
            double latest, mx;
            long long n;
            if (sscanf(phi_hist_at + 10, "%lf %lf %lld", &latest,
                       &mx, &n) == 3) {
                phi_hist_latest = latest;
                phi_hist_max = mx;
                phi_hist_samples = (int64_t)n;
            }
        }
        /* An event whose member had exchanged gossip traffic
         * with this node carries trailing
         * " traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]"
         * (0.96.0) — after the phi-history summary when it is
         * present: how many messages of each kind this node had
         * sent the member and how many it had received from it
         * when the event was recorded. Parsed independently
         * like the other trailing fields, so a line without
         * them — written before 0.96.0, or any event whose
         * member never exchanged gossip traffic with this node
         * — loads with all twelve counts -1, and a line may
         * carry one list without the other. */
        int64_t traffic_sent_kinds[PULSE_TRAFFIC_KINDS];
        int64_t traffic_recv_kinds[PULSE_TRAFFIC_KINDS];
        for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
            traffic_sent_kinds[k] = -1;
            traffic_recv_kinds[k] = -1;
        }
        const char *sent_kinds_at = strstr(line, " traffic_sent_kinds=[");
        if (sent_kinds_at) {
            long long a, b, c, d, e, f;
            if (sscanf(sent_kinds_at + 20,
                       "[%lld,%lld,%lld,%lld,%lld,%lld]", &a, &b,
                       &c, &d, &e, &f) == 6) {
                traffic_sent_kinds[0] = (int64_t)a;
                traffic_sent_kinds[1] = (int64_t)b;
                traffic_sent_kinds[2] = (int64_t)c;
                traffic_sent_kinds[3] = (int64_t)d;
                traffic_sent_kinds[4] = (int64_t)e;
                traffic_sent_kinds[5] = (int64_t)f;
            }
        }
        const char *recv_kinds_at = strstr(line, " traffic_recv_kinds=[");
        if (recv_kinds_at) {
            long long a, b, c, d, e, f;
            if (sscanf(recv_kinds_at + 20,
                       "[%lld,%lld,%lld,%lld,%lld,%lld]", &a, &b,
                       &c, &d, &e, &f) == 6) {
                traffic_recv_kinds[0] = (int64_t)a;
                traffic_recv_kinds[1] = (int64_t)b;
                traffic_recv_kinds[2] = (int64_t)c;
                traffic_recv_kinds[3] = (int64_t)d;
                traffic_recv_kinds[4] = (int64_t)e;
                traffic_recv_kinds[5] = (int64_t)f;
            }
        }
        /* An event whose member has a sampled phi history
         * carries a trailing
         * " phi_hist_list=[[age,phi],[age,phi],...]" (0.97.0)
         * — after the per-kind traffic counts when they are
         * present: the member's whole 16-sample phi history
         * when the event was recorded, the same [age_ms, phi]
         * pairs JSON reports as "phi_history", oldest first.
         * Parsed independently like the other trailing fields,
         * so a line without it — written before 0.97.0, or any
         * event whose member has no sampled phi history —
         * loads with the count -1 and every slot -1. A list
         * that does not parse cleanly — a truncated line, a
         * hand-edited one — loads the same way: a half-parsed
         * history is worse than none, so the whole field is
         * dropped, never partially kept. */
        int64_t phi_hist_list_ms[PULSE_PHI_HISTORY];
        double phi_hist_list_phi[PULSE_PHI_HISTORY];
        int64_t phi_hist_list_count = -1;
        const char *list_at = strstr(line, " phi_hist_list=[");
        if (list_at) {
            const char *p = list_at + 16;
            int64_t ms[PULSE_PHI_HISTORY];
            double ph[PULSE_PHI_HISTORY];
            int n = 0;
            int ok = 1;
            if (*p == ']') {
                p++;
            } else {
                for (;;) {
                    char *end = NULL;
                    long long age;
                    double v;
                    if (*p != '[') { ok = 0; break; }
                    age = strtoll(p + 1, &end, 10);
                    if (end == p + 1 || *end != ',') {
                        ok = 0;
                        break;
                    }
                    {
                        char *phi_start = end + 1;
                        v = strtod(phi_start, &end);
                        if (end == phi_start || *end != ']') {
                            ok = 0;
                            break;
                        }
                    }
                    if (n >= PULSE_PHI_HISTORY) {
                        ok = 0;
                        break;
                    }
                    ms[n] = (int64_t)age;
                    ph[n] = v;
                    n++;
                    p = end + 1;
                    if (*p == ',') { p++; continue; }
                    if (*p == ']') { p++; break; }
                    ok = 0;
                    break;
                }
            }
            if (ok) {
                for (int s = 0; s < n; s++) {
                    phi_hist_list_ms[s] = ms[s];
                    phi_hist_list_phi[s] = ph[s];
                }
                phi_hist_list_count = n;
            }
        }

        /* Full probe-rate history (1.24.0), after phi_hist_list:
         * parsed independently; absent/malformed drops whole. */
        int64_t probe_rate_hist_list_ms[PULSE_PROBE_RATE_HISTORY];
        double probe_rate_hist_list_rate[PULSE_PROBE_RATE_HISTORY];
        int64_t probe_rate_hist_list_count = -1;
        const char *rate_list_at =
            strstr(line, " probe_rate_hist_list=[");
        if (rate_list_at) {
            const char *p = rate_list_at + 23;
            int64_t ms[PULSE_PROBE_RATE_HISTORY];
            double rates[PULSE_PROBE_RATE_HISTORY];
            int n = 0, ok = 1;
            if (*p == ']') {
                p++;
            } else {
                for (;;) {
                    char *end = NULL;
                    if (*p != '[') { ok = 0; break; }
                    long long age = strtoll(p + 1, &end, 10);
                    if (end == p + 1 || *end != ',') { ok = 0; break; }
                    char *rate_start = end + 1;
                    double v = strtod(rate_start, &end);
                    if (end == rate_start || *end != ']') {
                        ok = 0; break;
                    }
                    if (n >= PULSE_PROBE_RATE_HISTORY) {
                        ok = 0; break;
                    }
                    ms[n] = (int64_t)age; rates[n] = v; n++;
                    p = end + 1;
                    if (*p == ',') { p++; continue; }
                    if (*p == ']') { p++; break; }
                    ok = 0; break;
                }
            }
            if (ok) {
                for (int s = 0; s < n; s++) {
                    probe_rate_hist_list_ms[s] = ms[s];
                    probe_rate_hist_list_rate[s] = rates[s];
                }
                probe_rate_hist_list_count = n;
            }
        }
        /* An event whose member is still in the table when the
         * event is recorded carries a trailing
         * " source=<word>" (0.99.0) — after the full phi history
         * when it is present: where this node learned the member
         * from, the same provenance JSON reports as "source" —
         * and an event whose member carries at least one
         * annotation carries a trailing " meta=<k=v,k=v>"
         * (0.99.0) — after the source when it is present: the
         * member's annotations, the same pairs JSON reports as
         * the "meta" object. Parsed independently like the
         * other trailing fields, so a line without them —
         * written before 0.99.0, or an event whose member had
         * already left the table or carries no annotations —
         * loads with an empty source and meta_count -1, and a
         * line may carry a source with no meta. A source word
         * outside the four the node knows is dropped, never
         * kept as a value a consumer cannot interpret, and a
         * meta list that does not parse cleanly — a truncated
         * line, a hand-edited one — is dropped whole, like the
         * phi-history list above: a half-parsed set of
         * annotations is worse than none. The meta value runs
         * to the end of the line, so the trailing newline is
         * stripped before parsing — it is not a token
         * character. */
        char event_source[16] = "";
        const char *source_at = strstr(line, " source=");
        if (source_at) {
            char word[16];
            if (sscanf(source_at + 8, "%15s", word) == 1 &&
                (strcmp(word, "self") == 0 ||
                 strcmp(word, "seed") == 0 ||
                 strcmp(word, "peer-file") == 0 ||
                 strcmp(word, "discovered") == 0))
                snprintf(event_source, sizeof event_source, "%s",
                         word);
        }
        meta_kv_t event_meta[PULSE_MAX_META];
        int event_meta_count = -1;
        const char *meta_at = strstr(line, " meta=");
        if (meta_at) {
            char tmp[PULSE_MAX_META * (PULSE_META_MAX_LEN + 1)];
            size_t vlen = strlen(meta_at + 6);
            /* The indirect counters (1.11.0) ride after the meta,
             * so the meta value stops before them instead of
             * running to the end of the line as it did when meta
             * was the last field. */
            const char *ind_at =
                strstr(meta_at + 6, " indirect_requested=");
            if (ind_at &&
                (size_t)(ind_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(ind_at - (meta_at + 6));
            /* The relay counters (1.13.0) ride after the meta
             * too — after the indirect counters when present,
             * directly after the meta when they are not — so
             * the meta value stops before them as well. */
            const char *rel_at =
                strstr(meta_at + 6, " relay_forwarded=");
            if (rel_at &&
                (size_t)(rel_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(rel_at - (meta_at + 6));
            /* The seed-rejoin count (1.14.0) rides after the
             * meta too — after the relay counters when present,
             * directly after the meta when they are not — so
             * the meta value stops before it as well. */
            const char *sr_at =
                strstr(meta_at + 6, " seed_rejoins=");
            if (sr_at &&
                (size_t)(sr_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(sr_at - (meta_at + 6));
            /* The seed-rejoin failure streak (1.47.0) rides
             * after the meta too — after seed_rejoins when
             * present, directly after the meta when it is
             * not — so the meta value stops before it as
             * well. */
            const char *srf_at =
                strstr(meta_at + 6, " seed_rejoin_failures=");
            if (srf_at &&
                (size_t)(srf_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(srf_at - (meta_at + 6));
            /* The seed-rejoin backoff (1.48.0) rides after
             * the meta too — after seed_rejoin_failures when
             * present, directly after the meta when it is
             * not — so the meta value stops before it as
             * well. */
            const char *srb_at =
                strstr(meta_at + 6, " seed_rejoin_backoff_ms=");
            if (srb_at &&
                (size_t)(srb_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(srb_at - (meta_at + 6));
            /* The seed last-rejoin time (1.49.0) rides after
             * the meta too — after seed_rejoin_backoff_ms
             * when present, directly after the meta when it
             * is not — so the meta value stops before it as
             * well. */
            const char *slr_at =
                strstr(meta_at + 6, " seed_last_rejoin_ms=");
            if (slr_at &&
                (size_t)(slr_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(slr_at - (meta_at + 6));
            /* The seed last-rejoin age (1.52.0) rides after
             * the meta too — after seed_last_rejoin_ms when
             * present, directly after the meta when it is
             * not — so the meta value stops before it as
             * well. */
            const char *slra_at =
                strstr(meta_at + 6, " seed_last_rejoin_age_ms=");
            if (slra_at &&
                (size_t)(slra_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(slra_at - (meta_at + 6));
            /* The seed-rejoin next-due time (1.54.0) rides
             * after the meta too — after
             * seed_last_rejoin_age_ms when present, directly
             * after the meta when it is not — so the meta
             * value stops before it as well. */
            const char *srnd_at =
                strstr(meta_at + 6, " seed_rejoin_next_due_ms=");
            if (srnd_at &&
                (size_t)(srnd_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(srnd_at - (meta_at + 6));
            /* The seed-rejoin next-due-in countdown
             * (1.72.0) rides after the meta too — after
             * seed_rejoin_next_due_ms when present,
             * directly after the meta when it is not —
             * so the meta value stops before it as
             * well. */
            const char *srndi_at =
                strstr(meta_at + 6,
                       " seed_rejoin_next_due_in_ms=");
            if (srndi_at &&
                (size_t)(srndi_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(srndi_at - (meta_at + 6));
            /* The pending seed-retry count (1.71.0) rides
             * after the meta too — after
             * seed_rejoin_next_due_ms when present, directly
             * after the meta when it is not (cluster-level,
             * so it rides even when no per-seed field does)
             * — so the meta value stops before it as
             * well. */
            /* The effective phi threshold (1.73.0) rides
             * after the meta too -- after the seed fields
             * when present, directly after the meta when
             * they are not -- so the meta value stops
             * before it as well. */
            const char *pte_at =
                strstr(meta_at + 6,
                       " phi_threshold_effective=");
            if (pte_at &&
                (size_t)(pte_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(pte_at - (meta_at + 6));
            /* The effective-threshold history summary
             * (1.80.0) rides after the meta too -- after
             * phi_threshold_effective when present -- so
             * the meta value stops before it as well. */
            const char *pteh_at =
                strstr(meta_at + 6,
                       " phi_threshold_effective_hist=");
            if (pteh_at &&
                (size_t)(pteh_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(pteh_at - (meta_at + 6));
            const char *srp_at =
                strstr(meta_at + 6, " seed_rejoin_pending=");
            if (srp_at &&
                (size_t)(srp_at - (meta_at + 6)) < vlen)
                vlen = (size_t)(srp_at - (meta_at + 6));
            while (vlen > 0 &&
                   (meta_at[6 + vlen - 1] == '\n' ||
                    meta_at[6 + vlen - 1] == '\r' ||
                    meta_at[6 + vlen - 1] == ' '))
                vlen--;
            if (vlen < sizeof tmp) {
                memcpy(tmp, meta_at + 6, vlen);
                tmp[vlen] = '\0';
                meta_kv_t parsed[PULSE_MAX_META];
                int n = 0;
                if (member_meta_parse_list(tmp, parsed,
                                           PULSE_MAX_META,
                                           &n) == 0 && n > 0) {
                    for (int i = 0; i < n; i++)
                        event_meta[i] = parsed[i];
                    event_meta_count = n;
                }
            }
        }
        /* An event whose member has any indirect-probe count
         * carries trailing indirect counters (1.11.0) — after
         * the meta when it is present. Parsed independently
         * like the other trailing fields, so a line without
         * them — written before 1.11.0, or any event whose
         * member was never escalated about — loads with all
         * four -1. */
        int64_t indirect_requested = -1;
        int64_t indirect_answered = -1;
        int64_t indirect_unanswered = -1;
        int64_t indirect_relayless = -1;
        const char *ind_req_at = strstr(line, " indirect_requested=");
        if (ind_req_at) {
            long long v;
            if (sscanf(ind_req_at + 20, "%lld", &v) == 1)
                indirect_requested = (int64_t)v;
        }
        const char *ind_ans_at = strstr(line, " indirect_answered=");
        if (ind_ans_at) {
            long long v;
            if (sscanf(ind_ans_at + 19, "%lld", &v) == 1)
                indirect_answered = (int64_t)v;
        }
        const char *ind_unans_at =
            strstr(line, " indirect_unanswered=");
        if (ind_unans_at) {
            long long v;
            if (sscanf(ind_unans_at + 21, "%lld", &v) == 1)
                indirect_unanswered = (int64_t)v;
        }
        const char *ind_rel_at = strstr(line, " indirect_relayless=");
        if (ind_rel_at) {
            long long v;
            if (sscanf(ind_rel_at + 20, "%lld", &v) == 1)
                indirect_relayless = (int64_t)v;
        }
        /* An event whose member has any relay count carries
         * trailing relay counters (1.13.0) — after the indirect
         * counters when they are present. Parsed independently
         * like the other trailing fields, so a line without
         * them — written before 1.13.0, or any event whose
         * member nobody asked this node to relay about —
         * loads with all three -1. */
        int64_t relay_forwarded = -1;
        int64_t relay_expired = -1;
        int64_t relay_dropped = -1;
        const char *rel_fwd_at = strstr(line, " relay_forwarded=");
        if (rel_fwd_at) {
            long long v;
            if (sscanf(rel_fwd_at + 17, "%lld", &v) == 1)
                relay_forwarded = (int64_t)v;
        }
        const char *rel_exp_at = strstr(line, " relay_expired=");
        if (rel_exp_at) {
            long long v;
            if (sscanf(rel_exp_at + 15, "%lld", &v) == 1)
                relay_expired = (int64_t)v;
        }
        const char *rel_drop_at = strstr(line, " relay_dropped=");
        if (rel_drop_at) {
            long long v;
            if (sscanf(rel_drop_at + 15, "%lld", &v) == 1)
                relay_dropped = (int64_t)v;
        }
        /* An event whose member is a seed this node has
         * re-joined carries a trailing seed-rejoin count
         * (1.14.0) — after the relay counters when they are
         * present. Parsed independently like the other
         * trailing fields, so a line without it — written
         * before 1.14.0, or any event whose member is not a
         * re-joined seed — loads with it -1. */
        int64_t seed_rejoins = -1;
        const char *sr_at2 = strstr(line, " seed_rejoins=");
        if (sr_at2) {
            long long v;
            if (sscanf(sr_at2 + 14, "%lld", &v) == 1)
                seed_rejoins = (int64_t)v;
        }
        /* An event whose member is a seed this node has
         * re-joined carries a trailing seed-rejoin failure
         * streak (1.47.0) — after seed_rejoins when it is
         * present. Parsed independently like the other
         * trailing fields, so a line without it — written
         * before 1.47.0, or any event whose member is not a
         * re-joined seed — loads with it -1. */
        int64_t seed_rejoin_failures = -1;
        const char *srf_at2 =
            strstr(line, " seed_rejoin_failures=");
        if (srf_at2) {
            long long v;
            if (sscanf(srf_at2 + 22, "%lld", &v) == 1)
                seed_rejoin_failures = (int64_t)v;
        }
        /* An event whose member is a seed this node has
         * re-joined carries a trailing seed-rejoin backoff
         * (1.48.0) — after seed_rejoin_failures when it is
         * present. Parsed independently like the other
         * trailing fields, so a line without it — written
         * before 1.48.0, or any event whose member is not a
         * re-joined seed — loads with it -1. */
        int64_t seed_rejoin_backoff_ms = -1;
        const char *srb_at2 =
            strstr(line, " seed_rejoin_backoff_ms=");
        if (srb_at2) {
            long long v;
            if (sscanf(srb_at2 + 24, "%lld", &v) == 1)
                seed_rejoin_backoff_ms = (int64_t)v;
        }
        /* An event whose member is a seed this node has
         * re-joined carries a trailing seed last-rejoin time
         * (1.49.0) — after seed_rejoin_backoff_ms when it is
         * present. Parsed independently like the other
         * trailing fields, so a line without it — written
         * before 1.49.0, or any event whose member is not a
         * re-joined seed — loads with it -1. */
        int64_t seed_last_rejoin_ms = -1;
        const char *slr_at2 =
            strstr(line, " seed_last_rejoin_ms=");
        if (slr_at2) {
            long long v;
            if (sscanf(slr_at2 + 21, "%lld", &v) == 1)
                seed_last_rejoin_ms = (int64_t)v;
        }
        /* An event whose member is a seed this node has
         * re-joined carries a trailing seed last-rejoin age
         * (1.52.0) — after seed_last_rejoin_ms when it is
         * present. Parsed independently like the other
         * trailing fields, so a line without it — written
         * before 1.52.0, or any event whose member is not a
         * re-joined seed — loads with it -1. */
        int64_t seed_last_rejoin_age_ms = -1;
        const char *slra_at2 =
            strstr(line, " seed_last_rejoin_age_ms=");
        if (slra_at2) {
            long long v;
            if (sscanf(slra_at2 + 25, "%lld", &v) == 1)
                seed_last_rejoin_age_ms = (int64_t)v;
        }
        /* An event whose member is a seed this node has
         * re-joined carries a trailing seed-rejoin
         * next-due time (1.54.0) — after
         * seed_last_rejoin_age_ms when it is present.
         * Parsed independently like the other trailing
         * fields, so a line without it — written before
         * 1.54.0, or any event whose member is not a
         * re-joined seed — loads with it -1. */
        int64_t seed_rejoin_next_due_ms = -1;
        const char *srnd_at2 =
            strstr(line, " seed_rejoin_next_due_ms=");
        if (srnd_at2) {
            long long v;
            if (sscanf(srnd_at2 + 25, "%lld", &v) == 1)
                seed_rejoin_next_due_ms = (int64_t)v;
        }
        /* An event whose member seed had a re-JOIN retry
         * pending carries a trailing seed-rejoin
         * next-due-in countdown (1.72.0) — after
         * seed_rejoin_next_due_ms when it is present.
         * Parsed independently like the other trailing
         * fields, so a line without it — written before
         * 1.72.0, a healed seed with no retry pending,
         * or any event whose member is not a re-joined
         * seed — loads with it -1. */
        int64_t seed_rejoin_next_due_in_ms = -1;
        const char *srndi_at2 =
            strstr(line, " seed_rejoin_next_due_in_ms=");
        if (srndi_at2) {
            long long v;
            if (sscanf(srndi_at2 + 28, "%lld", &v) == 1)
                seed_rejoin_next_due_in_ms = (int64_t)v;
        }
        /* Every event the node records carries a trailing
         * pending seed-retry count (1.71.0) — after
         * seed_rejoin_next_due_in_ms /
         * seed_rejoin_next_due_ms when present,
         * cluster-level so self carries it too. Parsed
         * independently like the other trailing fields, so
         * a line without it — written before 1.71.0 —
         * loads with it -1. */
        /* An event recorded while --phi-adaptive was on
         * carries a trailing effective phi threshold
         * (1.73.0) -- after seed_rejoin_next_due_in_ms
         * when it is present, before seed_rejoin_pending.
         * Parsed independently like the other trailing
         * fields, so a line without it -- written before
         * 1.73.0, a non-adaptive node, or self -- loads
         * with it -1. */
        double phi_threshold_effective = -1;
        const char *pte_at2 =
            strstr(line, " phi_threshold_effective=");
        if (pte_at2) {
            double v;
            if (sscanf(pte_at2 + 25, "%lf", &v) == 1)
                phi_threshold_effective = v;
        }
        /* An event recorded while --phi-adaptive was on
         * for a sampled member carries a trailing
         * effective-threshold history summary (1.80.0)
         * -- after phi_threshold_effective, before
         * seed_rejoin_pending. Parsed independently like
         * the other trailing fields, so a line without
         * it -- written before 1.80.0, a non-adaptive
         * node, unsampled, or self -- loads with it -1.
         * The buckets only count with the summary, like
         * phi_hist_buckets. */
        double phi_threshold_effective_hist_latest = -1;
        double phi_threshold_effective_hist_max = -1;
        int64_t phi_threshold_effective_hist_samples = -1;
        int64_t phi_threshold_effective_hist_buckets
            [PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
        for (int b = 0;
             b < PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS; b++)
            phi_threshold_effective_hist_buckets[b] = -1;
        const char *pteh_at2 =
            strstr(line, " phi_threshold_effective_hist=");
        if (pteh_at2) {
            double latest, mx;
            long long n;
            if (sscanf(pteh_at2 + 30, "%lf %lf %lld", &latest,
                       &mx, &n) == 3) {
                phi_threshold_effective_hist_latest = latest;
                phi_threshold_effective_hist_max = mx;
                phi_threshold_effective_hist_samples = (int64_t)n;
                const char *b_at = strstr(
                    line, " phi_threshold_effective_hist_buckets=[");
                if (b_at) {
                    long long a, b2, c, d, e, g;
                    if (sscanf(b_at + 39,
                               "%lld,%lld,%lld,%lld,%lld,%lld]",
                               &a, &b2, &c, &d, &e, &g) == 6) {
                        phi_threshold_effective_hist_buckets[0] = a;
                        phi_threshold_effective_hist_buckets[1] = b2;
                        phi_threshold_effective_hist_buckets[2] = c;
                        phi_threshold_effective_hist_buckets[3] = d;
                        phi_threshold_effective_hist_buckets[4] = e;
                        phi_threshold_effective_hist_buckets[5] = g;
                    }
                }
            }
        }
        /* An event recorded while --phi-adaptive was on
         * for a sampled member carries a trailing
         * effective-threshold history list (1.81.0) --
         * after the summary buckets, before
         * seed_rejoin_pending: the whole sampled ring as
         * [age_ms, bar] pairs, oldest first. Parsed
         * independently like phi_hist_list, so a line
         * without it -- written before 1.81.0, a
         * non-adaptive node, unsampled, or self -- loads
         * with count -1, and a list that does not parse
         * cleanly is dropped whole, never partially
         * kept. */
        int64_t phi_threshold_effective_hist_list_ms
            [PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
        double phi_threshold_effective_hist_list_bar
            [PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
        int64_t phi_threshold_effective_hist_list_count = -1;
        const char *ptehl_at2 = strstr(
            line, " phi_threshold_effective_hist_list=[");
        if (ptehl_at2) {
            const char *p = ptehl_at2 + 36;
            int64_t ms[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
            double bars[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
            int n = 0, ok = 1;
            if (*p == ']') {
                p++;
            } else {
                for (;;) {
                    char *end = NULL;
                    if (*p != '[') { ok = 0; break; }
                    long long age = strtoll(p + 1, &end, 10);
                    if (end == p + 1 || *end != ',') {
                        ok = 0; break;
                    }
                    char *bar_start = end + 1;
                    double v = strtod(bar_start, &end);
                    if (end == bar_start || *end != ']') {
                        ok = 0; break;
                    }
                    if (n >=
                        PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY) {
                        ok = 0; break;
                    }
                    ms[n] = (int64_t)age; bars[n] = v; n++;
                    p = end + 1;
                    if (*p == ',') { p++; continue; }
                    if (*p == ']') { p++; break; }
                    ok = 0; break;
                }
            }
            if (ok) {
                for (int s2 = 0; s2 < n; s2++) {
                    phi_threshold_effective_hist_list_ms[s2] =
                        ms[s2];
                    phi_threshold_effective_hist_list_bar[s2] =
                        bars[s2];
                }
                phi_threshold_effective_hist_list_count = n;
            }
        }
        /* An event recorded while --phi-adaptive was on
         * for a sampled member carries a trailing
         * envelope-headroom history summary (1.84.0)
         * -- after phi_threshold_effective_hist_list,
         * before seed_rejoin_pending. Parsed
         * independently like the other trailing fields,
         * so a line without it -- written before
         * 1.84.0, a non-adaptive node, unsampled, or
         * self -- loads with it -1. The buckets only
         * count with the summary, like
         * phi_hist_buckets. */
        double phi_envelope_headroom_hist_latest = -1;
        double phi_envelope_headroom_hist_min = -1;
        int64_t phi_envelope_headroom_hist_samples = -1;
        int64_t phi_envelope_headroom_hist_buckets
            [PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
        for (int b = 0;
             b < PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS; b++)
            phi_envelope_headroom_hist_buckets[b] = -1;
        const char *pehh_at2 =
            strstr(line, " phi_envelope_headroom_hist=");
        if (pehh_at2) {
            double latest, mn;
            long long n;
            if (sscanf(pehh_at2 + 28, "%lf %lf %lld", &latest,
                       &mn, &n) == 3) {
                phi_envelope_headroom_hist_latest = latest;
                phi_envelope_headroom_hist_min = mn;
                phi_envelope_headroom_hist_samples = (int64_t)n;
                const char *b_at = strstr(
                    line, " phi_envelope_headroom_hist_buckets=[");
                if (b_at) {
                    long long a, b2, c, d, e, g;
                    if (sscanf(b_at + 37,
                               "%lld,%lld,%lld,%lld,%lld,%lld]",
                               &a, &b2, &c, &d, &e, &g) == 6) {
                        phi_envelope_headroom_hist_buckets[0] = a;
                        phi_envelope_headroom_hist_buckets[1] = b2;
                        phi_envelope_headroom_hist_buckets[2] = c;
                        phi_envelope_headroom_hist_buckets[3] = d;
                        phi_envelope_headroom_hist_buckets[4] = e;
                        phi_envelope_headroom_hist_buckets[5] = g;
                    }
                }
            }
        }
        /* An event recorded while --phi-adaptive was on
         * for a sampled member carries a trailing
         * envelope-headroom history list (1.85.0) --
         * after the summary buckets, before
         * seed_rejoin_pending: the whole sampled ring as
         * [age_ms, headroom] pairs, oldest first. Parsed
         * independently like the threshold-history list,
         * so a line without it -- written before 1.85.0,
         * a non-adaptive node, unsampled, or self --
         * loads with count -1, and a list that does not
         * parse cleanly is dropped whole, never
         * partially kept. */
        int64_t phi_envelope_headroom_hist_list_ms
            [PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
        double phi_envelope_headroom_hist_list_headroom
            [PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
        int64_t phi_envelope_headroom_hist_list_count = -1;
        const char *pehhl_at2 = strstr(
            line, " phi_envelope_headroom_hist_list=[");
        if (pehhl_at2) {
            const char *p = pehhl_at2 + 34;
            int64_t ms[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
            double hrs[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
            int n = 0, ok = 1;
            if (*p == ']') {
                p++;
            } else {
                for (;;) {
                    char *end = NULL;
                    if (*p != '[') { ok = 0; break; }
                    long long age = strtoll(p + 1, &end, 10);
                    if (end == p + 1 || *end != ',') {
                        ok = 0; break;
                    }
                    char *hr_start = end + 1;
                    double v = strtod(hr_start, &end);
                    if (end == hr_start || *end != ']') {
                        ok = 0; break;
                    }
                    if (n >=
                        PULSE_PHI_ENVELOPE_HEADROOM_HISTORY) {
                        ok = 0; break;
                    }
                    ms[n] = (int64_t)age; hrs[n] = v; n++;
                    p = end + 1;
                    if (*p == ',') { p++; continue; }
                    if (*p == ']') { p++; break; }
                    ok = 0; break;
                }
            }
            if (ok) {
                for (int s2 = 0; s2 < n; s2++) {
                    phi_envelope_headroom_hist_list_ms[s2] =
                        ms[s2];
                    phi_envelope_headroom_hist_list_headroom[s2] =
                        hrs[s2];
                }
                phi_envelope_headroom_hist_list_count = n;
            }
        }
        /* An event recorded while --phi-adaptive was on
         * for a sampled member carries a trailing time
         * at margin (1.88.0) -- after
         * phi_envelope_headroom_hist_list, before
         * seed_rejoin_pending. Parsed independently like
         * the other trailing fields, so a line without
         * it -- written before 1.88.0, a non-adaptive
         * node, unsampled, or self -- loads with it -1. */
        int64_t phi_envelope_headroom_margin_samples = -1;
        double phi_envelope_headroom_margin_share = -1;
        const char *pehm_at2 =
            strstr(line, " phi_envelope_headroom_margin=");
        if (pehm_at2) {
            long long ms;
            double share;
            if (sscanf(pehm_at2 + 30, "%lld %lf", &ms,
                       &share) == 2) {
                phi_envelope_headroom_margin_samples =
                    (int64_t)ms;
                phi_envelope_headroom_margin_share = share;
            }
        }
        /* An event recorded while --phi-adaptive was on
         * carries the cluster time at margin (1.91.0) --
         * after the per-member margin field, before
         * seed_rejoin_pending, on every event while
         * adapting. Parsed independently like the other
         * trailing fields, so a line without it --
         * written before 1.91.0 or by a non-adaptive
         * node -- loads with it -1. */
        int64_t phi_envelope_headroom_margin_cluster_members = -1;
        int64_t phi_envelope_headroom_margin_cluster_margin_samples =
            -1;
        int64_t phi_envelope_headroom_margin_cluster_samples = -1;
        double phi_envelope_headroom_margin_cluster_share = -1;
        const char *pehmc_at =
            strstr(line, " phi_envelope_headroom_margin_cluster=");
        if (pehmc_at) {
            long long members, margin_samples, samples;
            double share;
            if (sscanf(pehmc_at + 38, "%lld %lld %lld %lf",
                       &members, &margin_samples, &samples,
                       &share) == 4) {
                phi_envelope_headroom_margin_cluster_members =
                    (int64_t)members;
                phi_envelope_headroom_margin_cluster_margin_samples =
                    (int64_t)margin_samples;
                phi_envelope_headroom_margin_cluster_samples =
                    (int64_t)samples;
                phi_envelope_headroom_margin_cluster_share = share;
            }
        }
        int64_t seed_rejoin_pending = -1;
        const char *srp_at2 =
            strstr(line, " seed_rejoin_pending=");
        if (srp_at2) {
            long long v;
            if (sscanf(srp_at2 + 21, "%lld", &v) == 1)
                seed_rejoin_pending = (int64_t)v;
        }
        if (seq == 0) continue;
        pulse_event_type_t type;
        if (pulse_event_type_parse(type_name, &type) != 0) continue;
        pthread_mutex_lock(&log->lock);
        /* The file is written in sequence order, so each line's
         * seq is past the last: only advance next_seq forward, in
         * case a hand-edited file ever repeats a sequence. */
        if (seq >= log->next_seq) {
            log_insert(log, seq, type, id, inc, (int64_t)ts, phi,
                       last_seen_ms, probes_sent, probes_answered,
                       probe_rate, suspect_ms, rtt_mean_ms, flaps_10m,
                       flap_count, traffic_sent, traffic_recv,
                       rtt_hist, probe_rate_hist_latest,
                       probe_rate_hist_min, probe_rate_hist_samples,
                       last_gossip_ms, rtt_ms, rtt_max_ms,
                       detect_ms, suspect_dead_ms,
                       detect_mean_ms, detect_max_ms, detect_samples,
                       suspect_dead_mean_ms, suspect_dead_max_ms,
                       suspect_dead_samples,
                       phi_hist_latest, phi_hist_max,
                       phi_hist_samples,
                       traffic_sent_kinds, traffic_recv_kinds,
                       phi_hist_list_ms, phi_hist_list_phi,
                       phi_hist_list_count, event_source,
                       event_meta_count >= 0 ? event_meta : NULL,
                       event_meta_count, indirect_requested,
                       indirect_answered, indirect_unanswered,
                       indirect_relayless, relay_forwarded,
                       relay_expired, relay_dropped, seed_rejoins,
                       probe_rate_hist_list_ms,
                       probe_rate_hist_list_rate,
                       probe_rate_hist_list_count, refute_ms,
                       refute_mean_ms, refute_max_ms,
                       refute_samples,
                       refute_samples >= 0 ? refute_hist : NULL,
                       detect_hist[0] >= 0 ? detect_hist : NULL,
                       suspect_dead_hist[0] >= 0 ? suspect_dead_hist
                                                  : NULL,
                       phi_hist_buckets[0] >= 0 ? phi_hist_buckets
                                                : NULL,
                       probe_rate_hist_buckets[0] >= 0
                           ? probe_rate_hist_buckets
                           : NULL,
                       seed_rejoin_failures,
                       seed_rejoin_backoff_ms,
                       seed_last_rejoin_ms,
                       seed_last_rejoin_age_ms,
                       seed_rejoin_next_due_ms,
                       seed_rejoin_next_due_in_ms,
                       phi_threshold_effective,
                       phi_threshold_effective_hist_latest,
                       phi_threshold_effective_hist_max,
                       phi_threshold_effective_hist_samples,
                       phi_threshold_effective_hist_samples >= 0
                           ? phi_threshold_effective_hist_buckets
                           : NULL,
                       phi_threshold_effective_hist_list_count >= 0
                           ? phi_threshold_effective_hist_list_ms
                           : NULL,
                       phi_threshold_effective_hist_list_count >= 0
                           ? phi_threshold_effective_hist_list_bar
                           : NULL,
                       phi_threshold_effective_hist_list_count,
                       phi_envelope_headroom_hist_latest,
                       phi_envelope_headroom_hist_min,
                       phi_envelope_headroom_hist_samples,
                       phi_envelope_headroom_hist_samples >= 0
                           ? phi_envelope_headroom_hist_buckets
                           : NULL,
                       phi_envelope_headroom_hist_list_count >= 0
                           ? phi_envelope_headroom_hist_list_ms
                           : NULL,
                       phi_envelope_headroom_hist_list_count >= 0
                           ? phi_envelope_headroom_hist_list_headroom
                           : NULL,
                       phi_envelope_headroom_hist_list_count,
                       phi_envelope_headroom_margin_samples,
                       phi_envelope_headroom_margin_share,
                       phi_envelope_headroom_margin_cluster_members,
                       phi_envelope_headroom_margin_cluster_margin_samples,
                       phi_envelope_headroom_margin_cluster_samples,
                       phi_envelope_headroom_margin_cluster_share,
                       seed_rejoin_pending);
            log->next_seq = seq + 1;
            loaded++;
        }
        pthread_mutex_unlock(&log->lock);
    }
    int err = ferror(f) ? -1 : loaded;
    fclose(f);
    return err;
}

uint64_t pulse_event_latest_seq(pulse_event_log_t *log) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->next_seq - 1;
    pthread_mutex_unlock(&log->lock);
    return seq;
}

uint64_t pulse_event_oldest_seq(pulse_event_log_t *log) {
    pthread_mutex_lock(&log->lock);
    uint64_t seq = log->count > 0 ? log->next_seq - (uint64_t)log->count : 0;
    pthread_mutex_unlock(&log->lock);
    return seq;
}

int pulse_event_wait(pulse_event_log_t *log, uint64_t after_seq,
                     pulse_event_t *out, int timeout_ms) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += timeout_ms / 1000;
    deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) {
        deadline.tv_sec += 1;
        deadline.tv_nsec -= 1000000000L;
    }
    pthread_mutex_lock(&log->lock);
    for (;;) {
        uint64_t wanted = after_seq + 1;
        uint64_t oldest = log->next_seq - (uint64_t)log->count;
        if (log->count > 0 && wanted < oldest) {
            /* The event the caller wants next has scrolled out of
             * the ring: it fell too far behind to catch up from
             * the buffer, so it must resync instead. */
            pthread_mutex_unlock(&log->lock);
            return -1;
        }
        if (wanted < log->next_seq) {
            /* Buffered: the wanted event sits (wanted - oldest)
             * slots past the oldest held event. The index math
             * stays in range: head - count + offset is at worst
             * -(CAP - 1), so one add of CAP fixes a negative. */
            int idx = (log->head - log->count +
                       (int)(wanted - oldest)) %
                      log->cap;
            if (idx < 0) idx += log->cap;
            *out = log->events[idx];
            pthread_mutex_unlock(&log->lock);
            return 1;
        }
        /* Caught up: wait for the next record, or time out so the
         * caller can check the client is still there. A spurious
         * wakeup just re-checks the same conditions. */
        int r = pthread_cond_timedwait(&log->cond, &log->lock,
                                       &deadline);
        if (r == ETIMEDOUT) {
            pthread_mutex_unlock(&log->lock);
            return 0;
        }
    }
}
