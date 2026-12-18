#ifndef PULSE_METRICS_H
#define PULSE_METRICS_H

#include <stddef.h>
#include <stdint.h>

#include "member.h" /* PULSE_ID_LEN: seed ids are "host:port" */

/* Failure-detector metrics: counts of membership transitions this node
 * has seen, plus the two latencies that say how fast detection actually
 * was. Latencies are only measured for transitions this node detects
 * itself (its own probe cycle): a SUSPECT learned from gossip has no
 * local last-heartbeat to measure against, so it bumps the count but
 * adds no latency sample.
 *
 *   detect latency: last direct contact with the peer -> SUSPECT.
 *   suspect-to-dead: SUSPECT -> DEAD, i.e. how long a suspect sat
 *     before the sweep declared it dead (should track
 *     --suspect-timeout-ms).
 *
 * The struct is plain data: the node updates it while holding its
 * table lock, and the control plane reads a copy through the same
 * lock. No locking inside this module. */
/* Detection-latency histogram: 5 buckets over the locally measured
 * detect latencies, so the mean/max cannot hide a slow tail. A
 * detection that usually lands in ~200 ms but sometimes takes over a
 * second looks fine as a mean and is exactly what the ward-device
 * use case needs to see. Bucket upper bounds (ms): 100, 250, 500,
 * 1000; the last bucket holds everything >= 1000. Only locally
 * measured latencies are bucketed, like the mean/max: a suspicion
 * learned from gossip adds no sample. */
#define PULSE_DETECT_HIST_BUCKETS 5
#define PULSE_DETECT_HIST_BOUNDS { 100, 250, 500, 1000 }

/* SUSPECT -> DEAD histogram (1.25.0): the same five buckets over
 * the locally swept suspect-to-dead durations, so that group's
 * mean/max cannot hide a slow tail either — detect_latency_ms
 * and probe_rtt_ms already carried histograms, suspect_to_dead_ms
 * was the summary-only sibling. Same bounds as detection
 * (100/250/500/1000) so the two halves of crash-to-DEAD read on
 * one scale: a healthy sweep lands near the 300 ms suspect
 * timeout (250-499), a stalled sweep shows up at >= 1000. Only
 * locally swept deaths are bucketed, like the mean/max: a death
 * learned from gossip adds no sample. */
#define PULSE_SUSPECT_DEAD_HIST_BUCKETS 5
#define PULSE_SUSPECT_DEAD_HIST_BOUNDS { 100, 250, 500, 1000 }

/* Refute-latency histogram (1.26.0): the same five buckets over
 * the locally measured refute latencies (how long a false
 * suspicion sat SUSPECT before the peer came back ALIVE), so
 * that group's mean/max cannot hide a slow tail either — after
 * 1.25.0 refute_latency_ms was the last summary-only latency
 * group. Same bounds as detection/suspect-to-dead
 * (100/250/500/1000) so all three halves of a suspicion's life
 * read on one scale: a quick all-clear lands < 250, a peer that
 * only just beat the suspect timeout lands at 250-499 or
 * beyond. Only locally revived peers are bucketed, like the
 * mean/max: a refutation learned from gossip adds no sample. */
#define PULSE_REFUTE_HIST_BUCKETS 5
#define PULSE_REFUTE_HIST_BOUNDS { 100, 250, 500, 1000 }

/* Probe-RTT histogram (0.48.0): 5 buckets over the direct-probe
 * round-trip times, so the mean RTT cannot hide a slow tail — a
 * peer that usually answers in under a millisecond but sometimes
 * takes 60 ms looks fine as a mean and is exactly what the ward
 * use case needs to see before the peer is suspected. Bucket upper
 * bounds (ms): 1, 5, 10, 50; the last bucket holds everything
 * >= 50. RTTs are measured in whole milliseconds, so bucket 0 is
 * the sub-millisecond loopback case (rtt_ms == 0). Every answered
 * direct probe adds one sample, including one that arrived via an
 * indirect probe (its sample is an upper bound on the direct RTT,
 * like the per-peer mean it feeds). */
#define PULSE_RTT_HIST_BUCKETS 5
#define PULSE_RTT_HIST_BOUNDS { 1, 5, 10, 50 }

/* Per-seed seed-rejoin breakdown (0.54.0, last rejoin 0.55.0): the
 * seed_rejoins total above says how many re-JOINs the retry sent,
 * but not to which seed — a node with three seeds and a climbing
 * total cannot tell which one is still down. One entry per seed
 * that has been re-joined, in first-rejoin order; at most
 * PULSE_MAX_SEED_REJOINS entries, which is the seed list's own
 * cap, so the table can never overflow. A seed that was never
 * re-joined has no entry (its count is implicitly 0), and the
 * table is local measurement like the total: never gossiped,
 * never persisted, reset on restart. */
#define PULSE_MAX_SEED_REJOINS 16

/* Cluster seed-rejoin-count histogram (1.43.0): bucket bounds
 * for the distribution of current per-member lifetime
 * seed-rejoin counts (the per-seed breakdown above, read
 * against the member table) -- same decade bounds as the
 * relay counts, so rejoin volume and relay load read on one
 * scale: <=0 (never re-joined, or not a seed at all), (0,10],
 * (10,100], (100,1000], (1000,10000], >10000. 0 is a real
 * value here (a member with no per-seed entry has count 0),
 * so quiet members are counted, not excluded; a seed climbing
 * right alone is the one that keeps going down, while the
 * rest of the cluster sits at <=0. Bounds duplicated here
 * rather than shared with member.h's relay bounds because the
 * counts live in metrics, not on the member. */
#define PULSE_SEED_REJOIN_COUNT_HIST_BOUNDS { 0, 10, 100, 1000, 10000 }
#define PULSE_SEED_REJOIN_COUNT_HIST_NBOUNDS 5
#define PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS 6

/* Cluster seed-rejoin-backoff histogram (1.44.0): bucket bounds
 * for the distribution of current per-member seed-rejoin
 * backoff delays (the per-seed next_delay_ms above, read
 * against the member table) -- the backoff schedule's own
 * steps, so each bucket is one stage of an outage: <=0 (no
 * backoff pending: never re-joined, not a seed, or ALIVE
 * again and reset), (0,5000] (at or under the 5 s base),
 * (5000,10000], (10000,20000], (20000,30000] (up to the
 * 30 s cap), >30000. The scheduled delay is jittered
 * (+/-10% by default), so a stage can land either side of
 * its bound -- a jittered-up cap reads >30000 -- and the
 * buckets show the real waits, not the unjittered policy.
 * 0 is a real value here, so quiet members are counted, not
 * excluded; seeds climbing right together are an outage
 * ageing, one seed alone at the cap is a seed that is gone
 * while the rest recovered. */
#define PULSE_SEED_REJOIN_BACKOFF_HIST_BOUNDS { 0, 5000, 10000, 20000, 30000 }
#define PULSE_SEED_REJOIN_BACKOFF_HIST_NBOUNDS 5
#define PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS 6

/* Cluster seed-rejoin-failures histogram (1.45.0): bucket
 * bounds for the distribution of current per-member
 * consecutive unanswered re-JOINs (the per-seed failures
 * count, read against the member table) -- the backoff
 * schedule's own stages in attempts rather than ms, so it
 * diffs against the backoff-delay histogram (1.44.0)
 * without the jitter: <=0 (no streak: never re-joined,
 * not a seed, or ALIVE again and reset), (0,1] (first
 * miss, 10 s wait), (1,2] (20 s), (2,3] (third miss, the
 * 30 s cap reached), (3,10] (at the cap for minutes),
 * >10 (a seed gone for a long stretch). 0 is a real value
 * here, so quiet members are counted, not excluded; seeds
 * climbing right together are an outage deepening, one
 * seed alone past 10 is a seed that is gone while the
 * rest recovered. Unlike the delay, the streak is exact
 * policy state, never jittered. */
#define PULSE_SEED_REJOIN_FAILURES_HIST_BOUNDS { 0, 1, 2, 3, 10 }
#define PULSE_SEED_REJOIN_FAILURES_HIST_NBOUNDS 5
#define PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS 6

/* Cluster seed-last-rejoin-age histogram (1.50.0): bucket
 * bounds for the distribution of current per-member ages
 * of the most recent re-JOIN (now minus the per-seed
 * last_rejoin_unix_ms, read against the member table) --
 * the backoff schedule's own steps again, so each bucket
 * is one stage of an outage read backwards from the last
 * attempt: <=5000 (retried within the 5 s base interval:
 * the retry is firing, or just merged), (5000,10000],
 * (10000,20000], (20000,30000] (a wait at the 30 s cap
 * still running), (30000,60000] (past the cap: recovered,
 * or the retry has stalled), >60000 (last retried over a
 * minute ago: long recovered, the timestamp is history).
 * Unlike the count/backoff/failures histograms there is
 * no 0 reading to count: a member never re-joined (or
 * not a seed) has no last attempt, so it is excluded,
 * like the last-seen-age histogram's never-heard members
 * -- counting it at age 0 would claim a retry just
 * fired. The stored timestamp is wall-clock unix ms at
 * one-second granularity, so ages carry up to a second
 * of truncation and sub-second bounds would be noise. */
#define PULSE_SEED_LAST_REJOIN_AGE_HIST_BOUNDS { 5000, 10000, 20000, 30000, 60000 }
#define PULSE_SEED_LAST_REJOIN_AGE_HIST_NBOUNDS 5
#define PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS 6

/* Cluster seed-rejoin next-due-in histogram (1.56.0): bucket
 * bounds for the distribution of current per-member times
 * until the next re-JOIN fires (the per-seed next-due time,
 * last_rejoin_unix_ms + next_delay_ms, minus now, read
 * against the member table) -- the backoff histogram's own
 * bounds (1.44.0), so the scheduled wait and the wait still
 * remaining read on one scale and a seed's remaining bucket
 * never sits right of its scheduled bucket: <=0 (due now or
 * overdue: the deadline passed and the retry is imminent,
 * or the second-truncated timestamp reads the due time up
 * to a second early), (0,5000] (fires within the 5 s base
 * interval), (5000,10000], (10000,20000], (20000,30000]
 * (a wait at the 30 s cap just scheduled), >30000 (only a
 * jittered-up cap, +10% at most, just scheduled). Unlike
 * the count/backoff/failures histograms there is no 0
 * reading for a quiet member: only a seed with a retry
 * actually pending has a time-until-next, so never
 * re-joined, not a seed, and recovered-and-reset (due 0)
 * members are excluded, like the last-rejoin-age
 * histogram's members with no last attempt -- counting
 * them at 0 would claim a retry is due now. */
#define PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BOUNDS { 0, 5000, 10000, 20000, 30000 }
#define PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_NBOUNDS 5
#define PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS 6

typedef struct {
    char id[PULSE_ID_LEN]; /* seed id, "host:port", IPv6 bracketed */
    int64_t count;         /* re-JOINs sent to this seed */
    /* Per-seed last rejoin (0.55.0): wall-clock time of the most
     * recent re-JOIN sent to this seed, as unix milliseconds —
     * the same clock as the peer-file last_reload, but in ms, so
     * an operator can tell when each seed was last retried (and,
     * against the log, whether the retry is still firing). 0
     * while the entry exists is impossible: the entry is created
     * by the first re-JOIN, which sets this to that attempt's
     * time. */
    int64_t last_rejoin_unix_ms;
    /* Seed-rejoin backoff (0.56.0): consecutive unanswered
     * re-JOINs to this seed, the delay (ms) the node will wait
     * before the next re-JOIN, and the monotonic-clock time that
     * next retry is due (pulse_now_ms clock). The delay is the
     * jittered value actually scheduled, so the operator sees
     * the real wait, not the unjittered policy value. failures
     * and next_delay_ms are 0 while the seed is ALIVE (the
     * backoff is reset, not pending); next_due_ms is 0 then too.
     * next_due_ms is scheduling state only — it is never
     * printed, since a monotonic timestamp means nothing
     * outside this process; the wall-clock due time
     * operators see (1.53.0) is derived instead, see
     * metrics_seed_rejoin_next_due_ms. */
    int64_t failures;
    int64_t next_delay_ms;
    int64_t next_due_ms;
} pulse_seed_rejoin_entry_t;

typedef struct {
    int64_t suspected; /* ALIVE -> SUSPECT transitions seen */
    int64_t dead;      /* SUSPECT -> DEAD transitions seen */
    int64_t refutes;   /* times this node refuted gossip about itself */
    int64_t joins;     /* first sightings of a member */
    /* Seed-rejoin count (0.53.0): re-JOINs sent to a seed that was not
     * ALIVE — the ~5 s retry while the seed is down, SUSPECT/DEAD in
     * the table, or already GC'd. Zero on a node whose seeds were up
     * at startup; it is the only trace that the rejoin retry ever
     * fired, since a seed that never answers leaves no member behind
     * to count. Local measurement, never gossiped, never persisted. */
    int64_t seed_rejoins;
    /* Per-seed breakdown of seed_rejoins (0.54.0): one entry per
     * seed that has been re-joined, in first-rejoin order; the
     * counts sum to seed_rejoins. seed_rejoin_seed_count is how
     * many entries are in use. */
    pulse_seed_rejoin_entry_t seed_rejoins_by_seed[PULSE_MAX_SEED_REJOINS];
    int seed_rejoin_seed_count;
    int64_t detect_samples; /* suspicions with a measured latency */
    int64_t detect_sum_ms;
    int64_t detect_max_ms;
    int64_t detect_hist[PULSE_DETECT_HIST_BUCKETS];
    int64_t suspect_dead_samples;
    int64_t suspect_dead_sum_ms;
    int64_t suspect_dead_max_ms;
    int64_t suspect_dead_hist[PULSE_SUSPECT_DEAD_HIST_BUCKETS];
    /* Suspicion-refutation window (0.19.0): SUSPECT -> ALIVE
     * transitions, i.e. suspicions that turned out wrong — the peer
     * was alive after all (a slow peer, a dropped probe, a transient
     * partition). refute latency is how long the peer sat SUSPECT
     * before coming back: the window a false suspicion stays visible
     * to the cluster. A DEAD peer coming back is a restart, not a
     * refutation, and is not counted here. Like the other latencies,
     * only locally revived peers (direct contact) add a sample; a
     * refutation learned from gossip bumps the count only. */
    int64_t suspect_refuted;
    int64_t refute_samples;
    int64_t refute_sum_ms;
    int64_t refute_max_ms;
    int64_t refute_hist[PULSE_REFUTE_HIST_BUCKETS];
    /* Adaptive probe interval (0.18.0): probe cycles that ran at the
     * fast interval because at least one peer was SUSPECT. Zero on a
     * cluster that never had a suspect; it is the only trace that the
     * prober ever sped up, since the current interval itself is not
     * stored. */
    int64_t adaptive_fast_cycles;
    /* Relayed indirect probes expired (1.3.0): PING_REQ relays this
     * node took on whose target never answered, so the pending
     * relay entry was swept after 2 x the ack timeout instead of
     * sitting in the 32-slot relay table forever. Zero on a cluster
     * whose relays always answer; it is the only trace that the
     * relay table ever filled and drained, since a relay that stops
     * relaying leaves no member behind to count. Local
     * measurement, never gossiped, never persisted. */
    int64_t indirect_expired;
    /* Indirect probes dropped for a full relay table (1.4.0): a
     * PING_REQ arrived while all 32 relay slots were taken, so
     * this node could not take it on and silently dropped it —
     * the target got no indirect probe at all. Zero on a cluster
     * whose relays never fill; a climbing counter is the only
     * trace that the indirect leg is shedding load, since a
     * dropped request leaves no member behind to count. Local
     * measurement, never gossiped, never persisted. */
    int64_t indirect_dropped;
    /* Indirect probes forwarded (1.5.0): a PING_REQ this node
     * took on as a relay whose target answered, so this node
     * forwarded the target's ACK back to the requester — the
     * indirect leg doing its job. Zero on a cluster whose
     * indirect probes never get an answer; a climbing counter
     * against flat indirect_expired is the only trace that the
     * relay is actually saving peers from false suspicion,
     * since a forwarded ACK leaves no member behind to count.
     * Local measurement, never gossiped, never persisted. */
    int64_t indirect_forwarded;
    /* Indirect probes requested (1.6.0): PING_REQs this node
     * sent as a requester — one count per PING_REQ datagram,
     * so one escalation to two relays counts two. Zero on a
     * cluster whose direct probes are always answered; a
     * climbing counter is the only trace that the requester
     * side of the indirect leg fires at all, since the relay
     * side (expired/dropped/forwarded) only ever sees what
     * other nodes asked this node to relay, never what this
     * node asked of others. Local measurement, never gossiped,
     * never persisted. */
    int64_t indirect_requested;
    /* Indirect probes answered after escalation (1.7.0): a
     * direct probe this node escalated to indirect probes —
     * its ack timeout fired and the PING_REQs went out — was
     * answered before the suspect timeout, so the peer was not
     * suspected. One count per answered escalation. Zero on a
     * cluster whose probes are always answered before the ack
     * timeout; a climbing counter against flat suspicions is
     * the trace that escalations end in answers instead of
     * deaths. The ACK may have arrived direct (a late direct
     * answer) or via a relay — the ACK wire format carries no
     * marker, so the counter records that the probe was
     * answered after escalation, not which path the ACK took.
     * Phi-accrual mode never escalates, so it stays 0 there.
     * Local measurement, never gossiped, never persisted. */
    int64_t indirect_answered;
    /* Indirect probes unanswered after escalation (1.8.0): a
     * direct probe this node escalated to indirect probes —
     * its ack timeout fired and the PING_REQs went out — was
     * never answered before the suspect timeout, so the peer
     * was suspected. One count per unanswered escalation, the
     * mirror of indirect_answered: answered plus unanswered
     * is every escalation that resolved, so requested against
     * the two is the whole requester-side ledger for the
     * indirect leg. A climbing counter against flat
     * indirect_answered is the trace that escalations keep
     * ending in suspicion instead of answers. Phi-accrual
     * mode never escalates, so it stays 0 there. Local
     * measurement, never gossiped, never persisted. */
    int64_t indirect_unanswered;
    /* Indirect probes relay-less after escalation (1.9.0): a
     * direct probe this node escalated — its ack timeout fired
     * and the escalation was attempted — but the relay pick
     * found no peer to ask, so no PING_REQ ever went out for
     * it, and the probe expired unanswered at twice the ack
     * timeout. One count per relay-less escalation, the
     * complement of indirect_unanswered: answered plus
     * unanswered plus relay-less is every escalation that
     * resolved, so a climbing counter against flat
     * indirect_requested is the trace that escalations keep
     * firing into a cluster with nobody left to relay them.
     * A lone node escalating against its only peer is the
     * common case — the target is never its own relay — as is
     * a cluster whose every other peer is already DEAD.
     * Phi-accrual mode never escalates, so it stays 0 there.
     * Local measurement, never gossiped, never persisted. */
    int64_t indirect_relayless;
    /* Probe-RTT histogram (0.48.0): the round-trip time of every
     * answered direct probe, bucketed alongside the mean/max — the
     * same shape as the detection-latency histogram, but over probe
     * RTTs instead of suspicion latencies. A sample is added for
     * every probe answer (rtt_ms >= 0); a probe never answered adds
     * nothing, so samples can be smaller than the number of probes
     * sent. Like the per-peer RTT, this is local measurement, never
     * gossiped and never persisted. */
    int64_t rtt_samples;
    int64_t rtt_sum_ms;
    int64_t rtt_max_ms;
    int64_t rtt_hist[PULSE_RTT_HIST_BUCKETS];
} pulse_metrics_t;

void metrics_init(pulse_metrics_t *m);
/* A peer was suspected. latency_ms is the time from its last direct
 * contact to the suspicion, or -1 when it was learned from gossip
 * and there is nothing local to measure. */
void metrics_note_suspect(pulse_metrics_t *m, int64_t latency_ms);
/* A peer was declared dead. duration_ms is how long it sat SUSPECT,
 * or -1 when learned from gossip. */
void metrics_note_dead(pulse_metrics_t *m, int64_t duration_ms);
void metrics_note_refute(pulse_metrics_t *m);
void metrics_note_join(pulse_metrics_t *m);
/* A re-JOIN was sent to the seed seed_id, which was not ALIVE (the
 * ~5 s seed rejoin retry, backing off per 0.56.0). Counted once per
 * re-JOIN sent, whether the seed was SUSPECT/DEAD in the table or
 * already GC'd — and in the per-seed breakdown too, so the total and
 * the breakdown always agree. seed_id must be a seed id
 * ("host:port"); a NULL id counts only the total. now_unix_ms is
 * the wall-clock time of this attempt, as unix milliseconds; it
 * becomes the seed's last_rejoin_unix_ms (0.55.0), so the breakdown
 * also says when each seed was last retried. next_delay_ms is the
 * delay (ms) the node will wait before the next re-JOIN to this
 * seed — the backoff for the consecutive-failure count this attempt
 * leaves behind, jittered by the caller — and next_due_ms is the
 * monotonic-clock time that next retry is due (pulse_now_ms clock);
 * both are recorded on the seed's entry, so the current backoff
 * state is visible in METRICS / JSON / PROMETHEUS. */
void metrics_note_seed_rejoin(pulse_metrics_t *m, const char *seed_id,
                              int64_t now_unix_ms, int64_t next_delay_ms,
                              int64_t next_due_ms);
/* Find a seed's per-seed rejoin entry, or NULL when the seed was
 * never re-joined (no entry is created by looking). The caller
 * holds the metrics lock while it uses the pointer. */
const pulse_seed_rejoin_entry_t *metrics_seed_rejoin_entry(
    const pulse_metrics_t *m, const char *seed_id);
/* Cluster seed-rejoin-count histogram (1.43.0): the
 * distribution of the current per-member lifetime seed-rejoin
 * counts across the table -- one sample per non-self member,
 * its value the per-seed entry's count when the member is a
 * seed this node has re-joined, 0 when it has no entry (never
 * re-joined, or not a seed at all; the count is always a
 * number, so 0 is a real reading and quiet members are
 * counted, not excluded; a seed climbing right alone is the
 * one that keeps going down; SUSPECT and DEAD members keep
 * their counts until GC, like the seed_rejoins_by_seed
 * breakdown; self excluded, since a node never re-joins
 * itself) -- as raw counts in
 * PULSE_SEED_REJOIN_COUNT_HIST_BOUNDS buckets (<=0, (0,10],
 * (10,100], (100,1000], (1000,10000], >10000), a count
 * exactly at a bound in that bound's bucket (the Prometheus
 * le rule). Snapshot of the lifetime counts: the shape only
 * walks right until a member is GC'd or a new one joins at
 * the left -- so a re-joined seed that has been GC'd (or has
 * not joined yet) contributes no sample, and the summed
 * counts can sit below the seed_rejoins total, which counts
 * every re-JOIN ever sent. The buckets sum to the returned
 * member count, and sum (when non-NULL) holds the counts
 * summed across those members for the PROMETHEUS _sum. 0 and
 * all-zero raw for a NULL table; a NULL metrics counts every
 * member at 0. */
int metrics_seed_rejoin_count_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id,
    int64_t raw[PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS],
    int64_t *sum);
/* Cluster seed-rejoin-backoff histogram (1.44.0): the
 * distribution of the current per-member seed-rejoin backoff
 * delays across the table -- one sample per non-self member,
 * its value the per-seed entry's next_delay_ms when the
 * member is a seed this node has re-joined, 0 when it has no
 * entry (never re-joined, or not a seed at all) or its
 * backoff was reset because the seed is ALIVE again -- the
 * delay is always a number, so 0 is a real reading (no
 * backoff pending) and quiet members are counted, not
 * excluded; seeds climbing right together are an outage
 * ageing through the 5/10/20/30 s schedule, one seed alone
 * at the cap is a seed that is gone while the rest
 * recovered; SUSPECT and DEAD members keep their delays
 * until GC, like the seed_rejoin_backoff_ms breakdown; self
 * excluded, since a node never re-joins itself -- as raw
 * counts in PULSE_SEED_REJOIN_BACKOFF_HIST_BOUNDS buckets
 * (<=0, (0,5000], (5000,10000], (10000,20000],
 * (20000,30000], >30000), a delay exactly at a bound in
 * that bound's bucket (the Prometheus le rule). The delay
 * is the jittered value actually scheduled, so a stage can
 * land either side of its bound. Snapshot of the current
 * delays, not a lifetime counter: the shape walks right as
 * an outage ages and collapses back to <=0 as seeds recover
 * -- and a seed still backing off that has been GC'd (or
 * has not joined yet) contributes no sample, so the summed
 * delays can sit below the per-seed breakdown's. The
 * buckets sum to the returned member count, and sum (when
 * non-NULL) holds the delays summed across those members
 * for the PROMETHEUS _sum. 0 and all-zero raw for a NULL
 * table; a NULL metrics counts every member at 0. */
int metrics_seed_rejoin_backoff_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id,
    int64_t raw[PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS],
    int64_t *sum);
/* Cluster seed-rejoin-failures histogram (1.45.0): the
 * distribution of the current per-member consecutive
 * unanswered re-JOIN counts across the table -- one
 * sample per non-self member, its value the per-seed
 * entry's failures when the member is a seed this node
 * has re-joined, 0 when it has no entry (never re-joined,
 * or not a seed at all) or its streak was reset because
 * the seed is ALIVE again -- the count is always a
 * number, so 0 is a real reading (no streak) and quiet
 * members are counted, not excluded; seeds climbing
 * right together are an outage deepening through the
 * schedule, one seed alone past 10 is a seed that is
 * gone while the rest recovered; SUSPECT and DEAD
 * members keep their streaks until GC; self excluded,
 * since a node never re-joins itself -- as raw counts in
 * PULSE_SEED_REJOIN_FAILURES_HIST_BOUNDS buckets (<=0,
 * (0,1], (1,2], (2,3], (3,10], >10), a streak exactly at
 * a bound in that bound's bucket (the Prometheus le
 * rule). The streak is exact, never jittered, so this
 * shape pins the schedule stage the jittered backoff
 * delays (1.44.0) only approximate. Snapshot of the
 * current streaks, not a lifetime counter: the shape
 * walks right as an outage deepens and collapses back
 * to <=0 as seeds recover -- and a seed mid-streak that
 * has been GC'd (or has not joined yet) contributes no
 * sample, so the summed streaks can sit below the
 * per-seed entries'. The buckets sum to the returned
 * member count, and sum (when non-NULL) holds the
 * streaks summed across those members for the
 * PROMETHEUS _sum. 0 and all-zero raw for a NULL table;
 * a NULL metrics counts every member at 0. */
int metrics_seed_rejoin_failures_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id,
    int64_t raw[PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS],
    int64_t *sum);
/* Cluster seed-last-rejoin-age histogram (1.50.0): the
 * distribution of the current per-member ages of the
 * most recent re-JOIN across the table -- one sample per
 * non-self member that is a seed this node has re-joined
 * (a per-seed entry with a last-rejoin timestamp), its
 * value now_unix_ms minus that timestamp; a member with
 * no entry (never re-joined, or not a seed) has no last
 * attempt and is excluded, never counted at age 0, like
 * the last-seen-age histogram's never-heard members --
 * so members counted is re-joined seeds still in the
 * table, not every non-self member, and a seed that
 * came back ALIVE keeps ageing right (its timestamp is
 * kept, unlike the streak and the wait, which reset):
 * ages piling at <=5000 are retries firing now, one
 * seed alone past 60000 beside fresh ages is a seed
 * that recovered long ago while another is still down;
 * SUSPECT and DEAD members keep their ages until GC;
 * self excluded, since a node never re-joins itself --
 * as raw counts in
 * PULSE_SEED_LAST_REJOIN_AGE_HIST_BOUNDS buckets
 * (<=5000, (5000,10000], (10000,20000], (20000,30000],
 * (30000,60000], >60000), an age exactly at a bound in
 * that bound's bucket (the Prometheus le rule). A
 * timestamp in the future (the wall clock stepped back
 * after the attempt) clamps to age 0 rather than
 * bucketing negative. Snapshot of the current ages,
 * not a lifetime counter: every age walks right with
 * the clock until the next re-JOIN resets that seed to
 * the left -- and a re-joined seed that has been GC'd
 * (or has not joined yet) contributes no sample, so
 * the summed ages can sit below the per-seed entries'.
 * The buckets sum to the returned member count, and sum
 * (when non-NULL) holds the ages summed across those
 * members for the PROMETHEUS _sum. 0 and all-zero raw
 * for a NULL table or NULL metrics (no entries, so no
 * samples -- unlike the count/backoff/failures
 * histograms, where NULL metrics counts every member
 * at 0). */
int metrics_seed_last_rejoin_age_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id, int64_t now_unix_ms,
    int64_t raw[PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS],
    int64_t *sum);
/* Cluster seed-rejoin next-due-in histogram (1.56.0): the
 * distribution of the current per-member times until the
 * next re-JOIN fires across the table -- one sample per
 * non-self member that is a seed with a retry pending (a
 * per-seed entry whose metrics_seed_rejoin_next_due_ms is
 * nonzero), its value that due time minus now_unix_ms,
 * clamped to 0 when the deadline has passed (the retry is
 * imminent, or the second-truncated last-attempt timestamp
 * reads the due time up to a second before the monotonic
 * deadline actually fires); a member with no pending retry
 * -- never re-joined, not a seed, or recovered and reset
 * (due 0) -- has no time-until-next and is excluded, never
 * counted at 0, like the last-rejoin-age histogram's
 * members with no last attempt -- so members counted is
 * seeds still in the table awaiting a retry, not every
 * non-self member, and unlike the age shape a recovered
 * seed drops out instead of ageing on: samples piling at
 * <=0 are retries firing now, one seed alone past 20000
 * beside them just scheduled a cap-length wait while the
 * rest are about to fire; SUSPECT and DEAD members keep
 * their remaining waits until GC; self excluded, since a
 * node never re-joins itself -- as raw counts in
 * PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BOUNDS buckets (<=0,
 * (0,5000], (5000,10000], (10000,20000], (20000,30000],
 * >30000), a remaining wait exactly at a bound in that
 * bound's bucket (the Prometheus le rule), the same bounds
 * as the backoff histogram (1.44.0) so scheduled and
 * remaining waits read on one scale. Snapshot of the
 * current remaining waits, not a lifetime counter: every
 * wait walks left with the clock until the re-JOIN fires
 * and either schedules a longer wait (jumping right) or
 * merges and drops the seed out -- and a seed awaiting a
 * retry that has been GC'd (or has not joined yet)
 * contributes no sample, so the summed waits can sit
 * below the per-seed entries'. The buckets sum to the
 * returned member count, and sum (when non-NULL) holds
 * the remaining waits summed across those members for
 * the PROMETHEUS _sum. 0 and all-zero raw for a NULL
 * table or NULL metrics (no entries, so no pending
 * retries -- unlike the count/backoff/failures
 * histograms, where NULL metrics counts every member
 * at 0). */
int metrics_seed_rejoin_next_due_in_hist(
    const pulse_metrics_t *m, const member_table_t *t,
    const char *self_id, int64_t now_unix_ms,
    int64_t raw[PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS],
    int64_t *sum);
/* The seed is ALIVE again: its backoff resets — failures,
 * next_delay_ms and next_due_ms all go to 0, so the next outage
 * starts again at the base interval instead of resuming at the
 * cap. The count and last-rejoin timestamp are lifetime totals
 * and are untouched. A seed with no entry is a no-op: the reset
 * never creates one. */
void metrics_reset_seed_backoff(pulse_metrics_t *m, const char *seed_id);
/* A suspicion was refuted: a peer marked SUSPECT came back ALIVE.
 * duration_ms is how long it sat SUSPECT, or -1 when it was learned
 * from gossip and there is nothing local to measure. */
void metrics_note_suspect_refuted(pulse_metrics_t *m, int64_t duration_ms);
/* One probe cycle ran at the fast interval (a peer was SUSPECT). */
void metrics_note_adaptive_fast(pulse_metrics_t *m);
/* A relayed indirect probe expired unanswered: this node was asked
 * to relay a PING_REQ, the target never answered, and the pending
 * relay entry was swept after 2 x the ack timeout. */
void metrics_note_indirect_expired(pulse_metrics_t *m);
/* A PING_REQ arrived while the 32-slot relay table was full, so
 * this node could not take it on as a relay and dropped it — the
 * target got no indirect probe from this node. */
void metrics_note_indirect_dropped(pulse_metrics_t *m);
/* A relayed indirect probe was answered: the target's ACK matched
 * a pending relay entry, so this node forwarded the ACK back to
 * the requester that asked it to probe. */
void metrics_note_indirect_forwarded(pulse_metrics_t *m);

/* An indirect probe was requested: this node sent a PING_REQ to a
 * relay because a direct probe went unanswered (see "Requested
 * indirect probes"). One count per PING_REQ datagram sent. */
void metrics_note_indirect_requested(pulse_metrics_t *m);
/* A direct probe answered after escalation: the probe's ack timeout
 * fired and the PING_REQs went out, but the ACK arrived before the
 * suspect timeout, so the peer was not suspected (see "Indirect
 * probes answered after escalation"). One count per answered
 * escalation; a stale or duplicate ACK matches no pending probe
 * and adds nothing. */
void metrics_note_indirect_answered(pulse_metrics_t *m);
/* A direct probe unanswered after escalation: the probe's ack
 * timeout fired and the PING_REQs went out, but no ACK arrived
 * before the suspect timeout, so the peer was suspected (see
 * "Indirect probes unanswered after escalation"). One count per
 * unanswered escalation; a pending probe that was never escalated
 * adds nothing, and neither does one answered late inside the
 * window — that one counts as answered instead. */
void metrics_note_indirect_unanswered(pulse_metrics_t *m);
/* A direct probe relay-less after escalation: the probe's ack
 * timeout fired and the escalation was attempted, but the relay
 * pick found no peer to ask, so no PING_REQ went out and no ACK
 * arrived before the suspect timeout, so the peer was suspected
 * (see "Indirect probes with no relay"). One count per relay-less
 * escalation; a pending probe that was never escalated adds
 * nothing, and neither does one that had at least one relay —
 * that one counts as unanswered instead. */
void metrics_note_indirect_relayless(pulse_metrics_t *m);
/* A direct probe was answered. rtt_ms is the PING-to-ACK round-trip
 * in ms (>= 0); every answer adds one sample to the mean/max and
 * one count to the RTT histogram bucket it falls in. */
void metrics_note_rtt(pulse_metrics_t *m, int64_t rtt_ms);

/* Format one METRICS line (no trailing newline) into buf:
 *   METRICS suspected=N dead=N refutes=N joins=N seed_rejoins=N
 *           seed_rejoins_by_seed=<id>=N,<id>=N|->
 *           seed_last_rejoin_ms_by_seed=<id>=N,<id>=N|->
 *           seed_rejoin_backoff_ms_by_seed=<id>=N,<id>=N|->
 *           seed_rejoin_failures_by_seed=<id>=N,<id>=N|->
 *           seed_last_rejoin_age_ms_by_seed=<id>=N,<id>=N|->
 *           seed_rejoin_next_due_ms_by_seed=<id>=N,<id>=N|->
 *           seed_rejoin_next_due_in_ms_by_seed=<id>=N,<id>=N|->
 *           adaptive_fast_cycles=N suspect_refuted=N
 *           indirect_expired=N indirect_dropped=N indirect_forwarded=N
 *           indirect_requested=N indirect_answered=N
 *           indirect_unanswered=N indirect_relayless=N
 *           detect_latency_ms mean=X max=Y samples=N hist=[a,b,c,d,e]
 *           suspect_to_dead_ms mean=X max=Y samples=N hist=[a,b,c,d,e]
 *           refute_latency_ms mean=X max=Y samples=N hist=[a,b,c,d,e]
 *           probe_rtt_ms mean=X max=Y samples=N hist=[a,b,c,d,e]
 * mean/max are "-" when there are no samples. The histograms are
 * always present (all zeros before any sample). The per-seed
 * breakdown is "-" when no seed has been re-joined yet, and the
 * per-seed last-rejoin timestamps are "-" under the same rule —
 * a seed that was never re-joined has no entry in either.
 * now_unix_ms is the wall-clock now the per-seed
 * last-rejoin ages (1.51.0) are measured against, on the
 * same clock as the stored timestamps. */
void metrics_format(const pulse_metrics_t *m, int64_t now_unix_ms,
                    char *buf, size_t len);

/* Format the per-seed seed-rejoin breakdown as a bare comma list
 * "id=N,id=N" (no spaces) for the METRICS line, or "-" when no
 * seed has been re-joined yet. */
void metrics_seed_rejoins_text(const pulse_metrics_t *m, char *buf,
                               size_t len);

/* Format the per-seed last-rejoin timestamps as a bare comma list
 * "id=N,id=N" (no spaces) for the METRICS line, or "-" when no
 * seed has been re-joined yet. N is the wall-clock time of the
 * seed's most recent re-JOIN, as unix milliseconds. */
void metrics_seed_last_rejoin_text(const pulse_metrics_t *m, char *buf,
                                   size_t len);

/* Format the per-seed seed-rejoin breakdown as a JSON object
 * "{\"id\":N,...}" for embedding in the JSON metrics object, or
 * "{}" when no seed has been re-joined yet. Member ids are
 * host:port (IPv6 bracketed), so they carry no quote or backslash
 * and need no JSON escaping. */
void metrics_seed_rejoins_json(const pulse_metrics_t *m, char *buf,
                               size_t len);

/* Format the per-seed last-rejoin timestamps as a JSON object
 * "{\"id\":N,...}" for embedding in the JSON metrics object, or
 * "{}" when no seed has been re-joined yet. N is the wall-clock
 * time of the seed's most recent re-JOIN, as unix milliseconds. */
void metrics_seed_last_rejoin_json(const pulse_metrics_t *m, char *buf,
                                   size_t len);

/* Format the per-seed seed-rejoin backoff as a bare comma list
 * "id=N,id=N" (no spaces) for the METRICS line, or "-" when no
 * seed has been re-joined yet. N is the delay (ms) the node will
 * wait before the next re-JOIN to that seed — the current backoff
 * (0.56.0): 0 while the seed is ALIVE (no backoff pending), the
 * scheduled delay while it is down and being backed off. */
void metrics_seed_rejoin_backoff_text(const pulse_metrics_t *m, char *buf,
                                      size_t len);

/* Format the per-seed seed-rejoin backoff as a JSON object
 * "{\"id\":N,...}" for embedding in the JSON metrics object, or
 * "{}" when no seed has been re-joined yet. N is the same delay
 * in ms as the text form. */
void metrics_seed_rejoin_backoff_json(const pulse_metrics_t *m, char *buf,
                                      size_t len);

/* Format the per-seed seed-rejoin failures (1.46.0) as a bare
 * comma list "id=N,id=N" (no spaces) for the METRICS line, or
 * "-" when no seed has been re-joined yet. N is the seed's
 * current consecutive unanswered re-JOIN streak -- the exact
 * policy state behind the jittered backoff delay: 0 while the
 * seed is ALIVE (streak reset), climbing by one per unanswered
 * attempt while it is down. */
void metrics_seed_rejoin_failures_text(const pulse_metrics_t *m, char *buf,
                                       size_t len);

/* Format the per-seed seed-rejoin failures (1.46.0) as a JSON
 * object "{\"id\":N,...}" for embedding in the JSON metrics
 * object, or "{}" when no seed has been re-joined yet. N is
 * the same streak as the text form. */
void metrics_seed_rejoin_failures_json(const pulse_metrics_t *m, char *buf,
                                       size_t len);

/* Format the per-seed last-rejoin ages (1.51.0) as a bare
 * comma list "id=N,id=N" (no spaces) for the METRICS line,
 * or "-" when no seed has been re-joined yet. N is the
 * current age in ms of the seed's most recent re-JOIN --
 * now_unix_ms minus its last_rejoin_unix_ms, clamped to 0
 * when a wall-clock step back puts the timestamp in the
 * future -- so a consumer reads "retried 3 s ago" directly
 * instead of ageing the raw timestamp (0.55.0) itself, and
 * can name the seed the cluster age histogram (1.50.0)
 * only buckets. Every re-joined seed rides, even one GC'd
 * out of the member table (unlike the histogram, which
 * samples the table), and a recovered seed keeps ageing:
 * its timestamp is kept while streak and wait reset. An
 * entry with no timestamp (impossible via
 * metrics_note_seed_rejoin, which stamps the entry it
 * creates) is skipped, never aged from 0. */
void metrics_seed_last_rejoin_age_text(const pulse_metrics_t *m,
                                       int64_t now_unix_ms,
                                       char *buf, size_t len);

/* Format the per-seed last-rejoin ages (1.51.0) as a JSON
 * object "{\"id\":N,...}" for embedding in the JSON metrics
 * object, or "{}" when no seed has been re-joined yet. N
 * is the same age in ms as the text form. */
void metrics_seed_last_rejoin_age_json(const pulse_metrics_t *m,
                                       int64_t now_unix_ms,
                                       char *buf, size_t len);

/* Wall-clock unix-ms time the next re-JOIN to one seed is due
 * (1.53.0): last_rejoin_unix_ms + next_delay_ms while a retry
 * is pending, 0 when none is (seed ALIVE again, streak/wait
 * reset) or the entry carries no timestamp. Derived, never
 * stored: the monotonic next_due_ms is scheduling state that
 * means nothing outside this process, so the due time is
 * rebuilt on the wall clock from the two fields that already
 * ride every surface. The stored timestamp is truncated to
 * whole seconds at record time, so the result can read up
 * to a second before the monotonic deadline actually fires. */
int64_t metrics_seed_rejoin_next_due_ms(
    const pulse_seed_rejoin_entry_t *e);

/* Format the per-seed next-rejoin due times (1.53.0) as a
 * bare comma list "id=N,id=N" (no spaces) for the METRICS
 * line, or "-" when no seed has been re-joined yet. N is
 * metrics_seed_rejoin_next_due_ms above: a future unix-ms
 * deadline while the seed is down and backing off, 0 once
 * it is ALIVE and no retry is pending -- so a consumer
 * reads when the next attempt fires directly instead of
 * adding the wait (0.56.0) to the last attempt (0.55.0)
 * itself. Every re-joined seed rides, even one GC'd out of
 * the member table; a seed never re-joined has no entry. */
void metrics_seed_rejoin_next_due_text(const pulse_metrics_t *m,
                                       char *buf, size_t len);

/* Format the per-seed next-rejoin due times (1.53.0) as a
 * JSON object "{\"id\":N,...}" for embedding in the JSON
 * metrics object, or "{}" when no seed has been re-joined
 * yet. N is the same due time as the text form. */
void metrics_seed_rejoin_next_due_json(const pulse_metrics_t *m,
                                       char *buf, size_t len);

/* Time in ms until one seed's next re-JOIN is due (1.57.0):
 * metrics_seed_rejoin_next_due_ms minus now_unix_ms, clamped
 * to 0 when the deadline has passed (due now or overdue, or
 * the second-truncated timestamp reads it up to a second
 * early) -- the per-seed countdown behind the cluster
 * next-due-in histogram (1.56.0), so a consumer names the
 * seed a bucket only counts without subtracting now from
 * the due time itself. -1 when no retry is pending (seed
 * ALIVE again, streak/wait reset, or no timestamp): a
 * recovered seed has no time-until-next, and 0 would claim
 * a retry is due now, the histogram's own exclusion rule. */
int64_t metrics_seed_rejoin_next_due_in_ms(
    const pulse_seed_rejoin_entry_t *e, int64_t now_unix_ms);

/* Format the per-seed next-rejoin countdowns (1.57.0) as a
 * bare comma list "id=N,id=N" (no spaces) for the METRICS
 * line, or "-" when no seed has a retry pending. Only
 * pending seeds ride, in first-rejoin order, even one GC'd
 * out of the member table (unlike the histogram, which
 * samples the table); a recovered seed drops out instead
 * of reading 0, and a passed deadline clamps to 0. */
void metrics_seed_rejoin_next_due_in_text(const pulse_metrics_t *m,
                                          int64_t now_unix_ms,
                                          char *buf, size_t len);

/* Format the per-seed next-rejoin countdowns (1.57.0) as a
 * JSON object "{\"id\":N,...}" for embedding in the JSON
 * metrics object, or "{}" when no seed has a retry
 * pending. N is the same countdown as the text form. */
void metrics_seed_rejoin_next_due_in_json(const pulse_metrics_t *m,
                                          int64_t now_unix_ms,
                                          char *buf, size_t len);

/* How many seeds currently have a re-JOIN retry pending
 * (1.59.0): per-seed entries whose next due time is nonzero
 * -- the same pending gate the countdown maps (1.57.0) ride,
 * so the count always equals the number of entries in
 * seed_rejoin_next_due_in_ms_by_seed / the JSON countdown
 * object, GC'd seeds included (unlike the next-due-in
 * histogram, which samples the table). A recovered seed
 * (reset, due 0) and a seed never re-joined (no entry) do
 * not count, so 0 is a real "nothing pending" reading an
 * operator can alert on directly instead of counting map
 * entries. NULL metrics reads 0. */
int metrics_seed_rejoin_pending_count(const pulse_metrics_t *m);

/* Format the detection-latency histogram as a bare comma list
 * "a,b,c,d,e" (no brackets) for embedding in a JSON array. */
void metrics_detect_hist_json(const pulse_metrics_t *m, char *buf,
                              size_t len);

/* Format the SUSPECT -> DEAD histogram (1.25.0) the same way,
 * for the JSON suspect_to_dead_ms.hist array. */
void metrics_suspect_dead_hist_json(const pulse_metrics_t *m, char *buf,
                                    size_t len);

/* Format the refute-latency histogram (1.26.0) the same way,
 * for the JSON refute_latency_ms.hist array. */
void metrics_refute_hist_json(const pulse_metrics_t *m, char *buf,
                              size_t len);

/* Format the probe-RTT histogram the same way, for the JSON
 * probe_rtt_ms.hist array. */
void metrics_rtt_hist_json(const pulse_metrics_t *m, char *buf,
                           size_t len);

#endif
