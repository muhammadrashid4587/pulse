#ifndef PULSE_PHI_H
#define PULSE_PHI_H

#include <stddef.h>
#include <stdint.h>

/* Phi-accrual failure detection (Hayashibara et al., "The phi Accrual
 * Failure Detector").
 *
 * Each peer keeps a sliding window of recent heartbeat inter-arrival
 * intervals. phi(t) = -log10(P(X > t)) for X ~ Normal(mean, stddev) of
 * those intervals, where t is the time since the last heartbeat. A
 * healthy peer's phi stays near 0; a silent peer's phi grows without
 * bound, and the peer is suspected once phi crosses the threshold.
 *
 * The normal model is an approximation: real arrival intervals on a
 * LAN are closer to exponential, so phi here is conservative — it
 * rises a little faster than the "true" probability would suggest.
 * The spread is also floored (see phi.c): with perfectly regular
 * arrivals the variance is ~0 and any tiny scheduling delay would
 * look infinitely suspicious, so at least 100 ms of spread is assumed.
 */

#define PULSE_PHI_WINDOW 100
#define PULSE_PHI_MIN_SAMPLES 2
#define PULSE_PHI_MAX 30.0 /* cap: erfc underflows to 0 for large z */
#define PULSE_PHI_THRESHOLD_DEFAULT 8.0 /* --phi-threshold default */
/* Adaptive phi threshold (1.1.0): how far above a peer's own healthy
 * phi envelope the suspicion threshold sits. The effective threshold
 * for a peer is max(configured threshold, healthy_max + margin), so
 * a peer whose phi routinely peaks at 3 while answering is suspected
 * at 5, not at the configured 2 — while a peer that never peaks
 * above 0.5 keeps the configured threshold exactly. Two phi units
 * is 100x less likely than the peak itself, so the headroom is
 * generous against routine jitter and small against a real death:
 * phi is steep in the gap, so a dead peer crosses the extra 2.0
 * within a probe cycle or two of crossing the configured threshold.
 * See phi_adaptive_threshold. */
#define PULSE_PHI_ADAPTIVE_MARGIN 2.0
/* Healthy-envelope decay (1.1.0): per probe cycle, the remembered
 * healthy maximum is multiplied by this before the current phi is
 * folded in, so a one-off excursion washes out — half-life ~69
 * cycles, ~7 s at the default 100 ms probe interval — while a
 * peer that keeps peaking re-establishes its envelope within
 * seconds. A suspicion resets the envelope outright (see
 * phi_healthy_reset): the climb that precedes a suspicion must
 * not inflate the envelope the next suspicion is judged against. */
#define PULSE_PHI_HEALTHY_DECAY 0.99
/* Phi history (0.47.0): how many recent phi samples each peer keeps,
 * so JSON can show how suspicion evolved instead of only the live
 * value. One sample per probe cycle (~100 ms by default), so 16
 * samples cover ~1.6 s — enough to watch phi climb from ~0 to the
 * 8.0 threshold while a peer goes quiet, and bounded so a 64-member
 * table costs at most 64 x 16 samples. */
#define PULSE_PHI_HISTORY 16

typedef struct {
    double intervals[PULSE_PHI_WINDOW];
    int count;  /* samples in the window (<= PULSE_PHI_WINDOW) */
    int head;   /* next slot to overwrite */
    double sum;
    double sumsq;
    int64_t last_ms; /* last heartbeat arrival, monotonic ms */
    int have_last;
    /* Recent phi samples: the phi value at each probe cycle, oldest
     * first in ring order. hist_ms is monotonic ms (same clock as
     * last_ms); JSON reports each sample's age in ms since the node
     * started, so the timestamps are comparable across members. */
    double hist_phi[PULSE_PHI_HISTORY];
    int64_t hist_ms[PULSE_PHI_HISTORY];
    int hist_count; /* samples in the history (<= PULSE_PHI_HISTORY) */
    int hist_head;  /* next slot to overwrite */
    /* Healthy phi envelope (1.1.0, --phi-adaptive): the highest live
     * phi observed while this peer was answering, decayed per probe
     * cycle (see PULSE_PHI_HEALTHY_DECAY) — the peer's own normal
     * operating range, against which the adaptive suspicion
     * threshold is set. 0.0 until the peer has shown any phi at all,
     * and reset to 0.0 when the peer is suspected. Only maintained
     * when the node runs with --phi-adaptive; otherwise stays 0. */
    double healthy_max;
} phi_accrual_t;

void phi_init(phi_accrual_t *p);
/* Record a heartbeat arrival at now_ms. */
void phi_heartbeat(phi_accrual_t *p, int64_t now_ms);
/* phi for this peer at now_ms. 0.0 when there is not enough history
 * to judge (fewer than PULSE_PHI_MIN_SAMPLES intervals). */
double phi_value(const phi_accrual_t *p, int64_t now_ms);
/* Sample the live phi at now_ms into the bounded history: one entry
 * per probe cycle, oldest dropped when the ring is full. A second
 * sample in the same millisecond is skipped, so a burst of calls
 * cannot fill the ring with duplicates. */
void phi_sample(phi_accrual_t *p, int64_t now_ms);
/* The effective suspicion threshold for a peer under --phi-adaptive:
 * the configured floor, or the peer's healthy envelope plus the
 * adaptive margin, whichever is higher. A peer that never peaks
 * keeps the floor exactly; a jittery peer is judged against its
 * own history instead of the floor. Pure function of its inputs,
 * so the threshold a suspicion fired at is reproducible from the
 * floor and the envelope at that moment. */
double phi_adaptive_threshold(double floor_threshold, double healthy_max);
/* Fold one live phi sample into the peer's healthy envelope: only
 * samples below the configured floor count — a sample at or above
 * the floor is the climb toward a suspicion, not evidence of
 * health, and letting it raise the envelope would let the
 * threshold chase phi upward and delay a real suspicion. The
 * remembered maximum decays one step per call, so the envelope
 * tracks the peer's recent behaviour instead of its worst moment
 * ever. Call once per probe cycle, for ALIVE peers only: a SUSPECT
 * peer's phi is climbing by definition. */
void phi_note_healthy(phi_accrual_t *p, double phi_now,
                      double floor_threshold);
/* Forget the healthy envelope: call when the peer is suspected, so
 * the climb that preceded this suspicion does not inflate the
 * threshold the next suspicion is judged against — the peer
 * re-learns its envelope from scratch after it comes back. */
void phi_healthy_reset(phi_accrual_t *p);
/* Write the history as a JSON array of [age_ms, phi] pairs, oldest
 * first — age_ms is ms since start_ms (the node's start, monotonic
 * ms), phi to two decimals like the live value. "[]" when no sample
 * has been taken yet. Returns the length written, or -1 when the
 * buffer is too small. */
int phi_history_json(const phi_accrual_t *p, int64_t start_ms, char *buf,
                     size_t len);
/* Latest and max of the sampled phi history, and how many samples
 * the ring holds (0 when no probe cycle has sampled it yet, with
 * latest and max both 0.0 then). The latest is the most recent
 * probe-cycle sample — not the live phi recomputed at read time —
 * and the max is over the whole bounded window, so a reader can
 * see both where phi is now and how far it climbed while the peer
 * went quiet. */
void phi_history_stats(const phi_accrual_t *p, double *latest, double *max,
                       int *count);
/* Copy the whole sampled phi history out (0.97.0): the [age_ms,
 * phi] pairs phi_history_json writes, oldest first — age_ms is
 * ms since start_ms (the node's start, monotonic ms) — into the
 * caller's ages_ms and phis arrays, which must hold at least
 * PULSE_PHI_HISTORY entries each. Returns how many samples the
 * ring holds (0 when no probe cycle has sampled it yet). The
 * event log freezes this list on every event line, so a replay
 * still shows how phi climbed sample by sample instead of only
 * the latest and maximum the summary carries. */
int phi_history_copy(const phi_accrual_t *p, int64_t start_ms,
                     int64_t *ages_ms, double *phis);
/* Phi-history histogram (0.52.0): bucket bounds for the per-member
 * phi-history histogram in PROMETHEUS — a healthy peer sits near
 * 0 and suspicion fires at the 8.0 threshold, so the buckets split
 * the climb: under 0.5, 1, 2, 4, then the threshold itself. The
 * last bucket is +Inf, so the total bucket count is NBOUNDS + 1. */
#define PULSE_PHI_HIST_BOUNDS { 0.5, 1.0, 2.0, 4.0, 8.0 }
#define PULSE_PHI_HIST_NBOUNDS 5
/* Cumulative bucket counts over the sampled phi history:
 * counts[b] is how many samples are <= bounds[b] (the last entry,
 * counts[n_bounds], is the +Inf bucket — every sample), *sum is
 * the sum of the sampled phi values, and *count is how many
 * samples the ring holds (0 when no probe cycle has sampled it
 * yet). A sample exactly at a bound lands in that bucket, like
 * the detection-latency and probe-RTT histograms. */
void phi_history_hist(const phi_accrual_t *p, const double *bounds,
                      int n_bounds, int *counts, double *sum, int *count);
/* Raw per-member phi histogram (1.29.0): the same sampled-history
 * window and bounds as the PROMETHEUS cumulative histogram, as raw
 * counts in six buckets — <=0.5, (0.5,1], (1,2], (2,4], (4,8],
 * >8 — so a sample exactly at a bound lands in that bound's bucket
 * (the <= rule above, unlike the latency histograms), buckets sum
 * to the returned sample count (<= PULSE_PHI_HISTORY; this is the
 * 16-sample window, not a lifetime counter), and raw[b] is the
 * difference of successive PROMETHEUS cumulative counts. */
#define PULSE_PHI_HIST_BUCKETS (PULSE_PHI_HIST_NBOUNDS + 1)
int phi_history_buckets(const phi_accrual_t *p, int64_t *raw);

#endif
