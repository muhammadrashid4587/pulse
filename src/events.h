#ifndef PULSE_EVENTS_H
#define PULSE_EVENTS_H

#include <pthread.h>
#include <stdint.h>

#include "member.h"

/* Membership event log (0.29.0): the control plane's WATCH command
 * streams these. The node records one event per membership
 * transition — a peer joining the table, being suspected, declared
 * dead, coming back alive, being dropped from the table, or the
 * node itself refuting a verdict about itself — and a WATCH client
 * reads them in sequence-number order as they happen, after a
 * snapshot of the current table (see control.h).
 *
 * The log is a bounded ring: the last <cap> events are kept, older
 * ones scroll out. A consumer that falls more than a ring behind
 * is told so (pulse_event_wait returns -1) instead of the log
 * growing without bound: WATCH then drops the connection with an
 * ERR line and the client reconnects and re-reads the snapshot.
 * Sequence numbers are 1-based and monotonic for the node's life,
 * so a client that sees a jump in them knows it missed events
 * even when the gap is smaller than the ring.
 *
 * The log is persisted (0.38.0): the node appends each event to
 * <data-dir>/events as it records it, and on startup loads the
 * file back into the ring, so sequence numbers continue across a
 * restart instead of resetting to 1 and a WATCH FROM <seq> issued
 * after a restart can still replay what happened before it. The
 * file is compacted to the last <cap> events on startup and on
 * clean shutdown, so it never grows past one run's worth of events
 * plus the ring; a missing file loads zero events (first start),
 * malformed lines are skipped, and a load failure never stops the
 * node from starting — it just starts at sequence 1.
 *
 * The cap is set at init time, not compile time: a node takes
 * --event-log-cap (0.36.0) so an operator watching a busy cluster
 * can hold more history for replay, or a small node can hold less.
 * The default is PULSE_EVENT_LOG_CAP (128). */

#define PULSE_EVENT_LOG_CAP 128 /* default ring capacity */

typedef enum {
    PULSE_EVENT_JOINED = 0,    /* a peer appeared in the table */
    PULSE_EVENT_SUSPECTED,     /* a peer went ALIVE -> SUSPECT */
    PULSE_EVENT_DEAD,          /* a peer went SUSPECT -> DEAD */
    PULSE_EVENT_REVIVED,       /* a SUSPECT/DEAD peer came back ALIVE */
    PULSE_EVENT_DROPPED,       /* a peer left the table (GC, LEAVE,
                                  or a peer-file reload drop) */
    PULSE_EVENT_REFUTED,       /* this node heard itself SUSPECT/DEAD
                                  and bumped its incarnation */
    PULSE_EVENT_QUIET,         /* an ALIVE peer's last-contact age
                                  crossed the quiet-peer threshold
                                  (0.62.0) */
    PULSE_EVENT_LOWRATE,       /* an ALIVE peer's recent probe
                                  success rate fell below the
                                  low-probe-rate threshold
                                  (0.68.0) */
    PULSE_EVENT_RATEOK,        /* an ALIVE peer's recent probe
                                  success rate recovered to the
                                  low-probe-rate threshold or
                                  above after a LOWRATE episode
                                  (0.69.0) */
    PULSE_EVENT_QUIETOK,       /* an ALIVE peer's last-contact age
                                  dropped back to the quiet-peer
                                  threshold or below after a QUIET
                                  episode (0.72.0) */
    PULSE_EVENT_SLOW,          /* an ALIVE peer's mean probe RTT
                                  crossed the slow-peer threshold
                                  (0.73.0) */
    PULSE_EVENT_SLOWOK,        /* an ALIVE peer's mean probe RTT
                                  recovered to the slow-peer
                                  threshold or below after a SLOW
                                  episode (0.73.0) */
    PULSE_EVENT_FLAPRATE,      /* an ALIVE peer's flap count in the
                                  last 10 minutes reached the
                                  flap-rate threshold (0.76.0) */
    PULSE_EVENT_FLAPOK,        /* an ALIVE peer's flap count in the
                                  last 10 minutes fell back below
                                  the flap-rate threshold after a
                                  FLAPRATE episode (0.76.0) */
    PULSE_EVENT_FLAP,          /* a member completed one flap cycle
                                  — ALIVE -> SUSPECT -> ALIVE or
                                  ALIVE -> SUSPECT -> DEAD
                                  (0.79.0) */
    PULSE_EVENT_STALL,         /* an ALIVE peer's last-gossip age
                                  crossed the gossip-stall
                                  threshold (0.89.0) */
    PULSE_EVENT_STALLOK,       /* an ALIVE peer's last-gossip age
                                  dropped back to the gossip-stall
                                  threshold or below after a STALL
                                  episode (0.89.0) */
} pulse_event_type_t;

typedef struct {
    uint64_t seq; /* 1-based, monotonic across the node's life */
    pulse_event_type_t type;
    char id[PULSE_ID_LEN];
    uint32_t incarnation;
    int64_t unix_ts; /* wall-clock seconds when the event was recorded */
    /* Phi at threshold crossing (0.60.0): the phi value that crossed
     * the suspect threshold, carried only on a SUSPECTED event this
     * node raised itself in phi-accrual mode — the phi the probe
     * cycle measured when it marked the peer SUSPECT. -1 on every
     * other event: a fixed-timeout suspicion has no phi, and a
     * suspicion learned from gossip was measured on another node,
     * so this node must not claim a value it never saw. A WATCH
     * consumer reads it as a trailing " phi=<value>" on the EVENT
     * line, and the persisted log carries the same trailing field,
     * so the crossing survives a restart and a replay. */
    double phi;
    /* Last-contact age at record time (0.61.0): the ms since this
     * node last heard from the member when the event was recorded
     * — the same value JSON reports as "last_seen_ms" and METRICS
     * as a LASTSEEN line, frozen at the event instead of recomputed
     * at replay time, so a replayed SUSPECTED event still shows
     * how quiet the peer was when it was suspected, and a DEAD
     * event shows a larger age than the SUSPECTED event before
     * it. -1 when the member was never heard from (last_seen_ms
     * 0), for self (its last_seen is just startup time, so the
     * age would be uptime), or when the member had already left
     * the table when the event was recorded: an absent value,
     * never a fabricated zero. A WATCH consumer reads it as a
     * trailing " last_seen_ms=<ms>" on the EVENT line, after the
     * phi field when both are present, and the persisted log
     * carries the same trailing field. */
    int64_t last_seen_ms;
    /* Probe counts at record time (0.67.0): how many direct probes
     * this node had sent the member and how many were answered
     * when the event was recorded — the same values JSON reports
     * as "probes_sent" / "probes_answered" and METRICS as a
     * PROBES line, frozen at the event instead of recomputed at
     * replay time, so a replayed SUSPECTED event still shows how
     * many probes went unanswered before the suspicion fired, and
     * a DEAD event shows a sent count that kept climbing while
     * the answered count stayed frozen. -1 when the member was
     * never probed (probes_sent 0), for self (it never probes
     * itself), or when the member had already left the table when
     * the event was recorded: an absent value, never a fabricated
     * zero. A WATCH consumer reads them as trailing
     * " probes_sent=<n> probes_answered=<n>" on the EVENT line,
     * after the last_seen_ms field when it is present, and the
     * persisted log carries the same trailing fields. */
    int64_t probes_sent;
    int64_t probes_answered;
    /* Recent probe success rate at record time (0.68.0): the
     * answered / sent ratio over the last PULSE_PROBE_WINDOW
     * direct probes to the member when the event was recorded —
     * the same value JSON reports as "probe_rate", frozen at the
     * event instead of recomputed at replay time, so a replayed
     * LOWRATE event still shows how low the rate was when the
     * threshold was crossed, and a replayed RATEOK event (0.69.0)
     * still shows how far the rate had recovered when the
     * episode ended. Carried only on a LOWRATE or RATEOK event:
     * every other event has no rate to report. -1 when the
     * member was never probed, for self (it never probes
     * itself), or when the member had already left the table
     * when the event was recorded: an absent value, never a
     * fabricated zero. A WATCH consumer reads it as a trailing
     * " probe_rate=<value>" on the EVENT line, after the probe
     * counts when they are present, and the persisted log
     * carries the same trailing field. */
    double probe_rate;
    /* Suspicion duration at record time (0.70.0): how long the
     * member sat SUSPECT before it came back ALIVE — the refute
     * latency for this one recovery, the same value the
     * refute-latency group in METRICS and JSON aggregates as a
     * mean/max/samples, frozen at the event instead of recomputed
     * at replay time, so a replayed REVIVED event still shows how
     * long the false suspicion lasted instead of only that the
     * peer came back. Carried only on a REVIVED event for a peer
     * that was SUSPECT: a DEAD peer coming back is a restart, not
     * a refutation, so it carries none, and every other event has
     * no suspicion to time. -1 when the member was never SUSPECT
     * (a restart), for self (it never suspects itself), or when
     * the member had already left the table when the event was
     * recorded: an absent value, never a fabricated zero. A WATCH
     * consumer reads it as a trailing " suspect_ms=<ms>" on the
     * EVENT line, after the probe rate when it is present, and
     * the persisted log carries the same trailing field. */
    int64_t suspect_ms;
    /* Mean probe RTT at record time (0.73.0): the peer's mean
     * direct-probe round-trip time in ms when the event was
     * recorded — the same value JSON reports as "rtt_mean_ms"
     * and METRICS as the mean on an RTT line, frozen at the
     * event instead of recomputed at replay time, so a replayed
     * Carried on a SLOW or SLOWOK event before 0.92.0 — only the
     * slow episode had a mean to report — and on every event
     * whose member answered a probe since 0.92.0: a SUSPECTED
     * now shows how slow the peer was before it went quiet, and
     * a DEAD shows the same mean frozen at the death. -1 when
     * the member never answered a probe, for self (it never
     * probes itself), or when the member had already left the
     * table when the event was recorded: an absent value, never
     * a fabricated zero. A WATCH consumer reads it as a trailing
     * " rtt_mean_ms=<ms>" on the EVENT line, after the suspicion
     * duration when it is present, and the persisted log carries
     * the same trailing field. */
    int64_t rtt_mean_ms;
    /* Flap count at record time (0.76.0, every event since
     * 0.93.0): how many of the member's completed flap cycles
     * fall inside the recent window when the event was recorded
     * — the same value JSON reports as "flaps_10m" and METRICS
     * as the recent number on a FLAP line, frozen at the event
     * instead of recomputed at replay time, so a replayed
     * FLAPRATE event still shows how fast the peer was flapping
     * when the threshold was crossed, a replayed FLAPOK event
     * still shows how far the count had fallen when the episode
     * ended, and a replayed SUSPECTED, DEAD or REVIVED still
     * shows how often the peer had flapped when the transition
     * happened. Carried on every event whose member has flapped
     * at least once: only a FLAPRATE or FLAPOK event carried
     * one before 0.93.0. -1 when the member never flapped, for
     * self (it never suspects itself), or when the member had
     * already left the table when the event was recorded: an
     * absent value, never a fabricated zero. A WATCH consumer
     * reads it as a trailing " flaps_10m=<n>" on the EVENT line,
     * after the mean probe RTT when it is present, and the
     * persisted log carries the same trailing field. */
    int64_t flaps_10m;
    /* Lifetime flap count at record time (0.79.0, every event
     * since 0.93.0): how many flap cycles the member has
     * completed in total when the event was recorded — the same
     * value JSON reports as "flap_count" and METRICS as the
     * lifetime number on a FLAP line, frozen at the event
     * instead of recomputed at replay time, so a replayed FLAP
     * event still shows which flap this was — the first, the
     * third — instead of only that one happened, and a replayed
     * SUSPECTED, DEAD or REVIVED still shows how many flaps the
     * peer had completed when the transition happened. Carried
     * on every event whose member has flapped at least once,
     * next to the recent count above: only a FLAP event
     * carried one before 0.93.0. -1 when the member never
     * flapped, for self (it never suspects itself), or when the
     * member had already left the table when the event was
     * recorded: an absent value, never a fabricated zero. A
     * WATCH consumer reads it as a trailing " flap_count=<n>"
     * on the EVENT line, after the flaps_10m field when it is
     * present, and the persisted log carries the same trailing
     * field. */
    int64_t flap_count;
    /* Gossip traffic totals at record time (0.87.0): how many
     * gossip-protocol messages this node had sent the member and
     * how many it had received from it, all kinds summed, when
     * the event was recorded — the totals behind the per-kind
     * counts JSON reports as the "traffic" object and METRICS
     * as a TRAFFIC line, frozen at the event instead of
     * recomputed at replay time, so a replayed SUSPECTED event
     * still shows how much traffic the pair had exchanged before
     * the peer went quiet, and a DEAD event shows totals that
     * kept climbing while the peer sat SUSPECT. -1 when the
     * member never exchanged any traffic with this node, for
     * self (its traffic with itself is only its own JOIN and
     * SYNC reply, not a conversation), or when the member had
     * already left the table when the event was recorded: an
     * absent value, never a fabricated zero. A WATCH consumer
     * reads them as trailing
     * " traffic_sent=<n> traffic_recv=<n>" on the EVENT line,
     * after the flap_count field when it is present, and the
     * persisted log carries the same trailing fields. */
    int64_t traffic_sent;
    int64_t traffic_recv;
    /* Per-member probe-RTT histogram at record time (0.88.0):
     * the answered direct probes per peer bucketed into the
     * same five buckets as JSON's "rtt_hist" and METRICS as an
     * RTTHIST line (<1, 1-4, 5-9, 10-49, >=50 ms), raw counts,
     * frozen at the event instead of recomputed at replay time,
     * so a replayed SUSPECTED event still shows whether the
     * peer's tail was slow before it went quiet, and a DEAD
     * event shows the same buckets frozen at the death. All -1
     * when the member never answered a probe, for self (it
     * never probes itself), or when the member had already left
     * the table when the event was recorded: an absent value,
     * never a fabricated zero. A WATCH consumer reads them as
     * a trailing " rtt_hist=[a,b,c,d,e]" on the EVENT line,
     * after the traffic totals when they are present, and the
     * persisted log carries the same trailing field. */
    int64_t rtt_hist[PULSE_MEMBER_RTT_HIST_BUCKETS];
    /* Probe-rate history at record time (0.88.0): the summary
     * of the member's sampled windowed probe success rates —
     * the same latest / minimum / samples METRICS reports as a
     * RATEHIST line — frozen at the event instead of
     * recomputed at replay time, so a replayed LOWRATE event
     * still shows how low the rate had ever been when the
     * threshold was crossed, and a replayed SUSPECTED event
     * still shows whether the peer's rate had been falling
     * before it went quiet. All -1 when the member was never
     * probed, for self (it never probes itself), or when the
     * member had already left the table when the event was
     * recorded: an absent value, never a fabricated zero. A
     * WATCH consumer reads them as a trailing
     * " probe_rate_hist=<latest> <min> <samples>" on the EVENT
     * line, after the rtt_hist field when it is present, and
     * the persisted log carries the same trailing field. The
     * full 16-sample history stays in JSON as
     * "probe_rate_history": the event log freezes only the
     * summary, so the line stays short. */
    double probe_rate_hist_latest;
    double probe_rate_hist_min;
    int64_t probe_rate_hist_samples;
    /* Last-gossip age at record time (0.89.0, every event
     * since 0.91.0): the ms since this node last received a
     * GOSSIP, SYNC or JOIN datagram from the member when the
     * event was recorded — the same value JSON reports as
     * "last_gossip_ms", frozen at the event instead of
     * recomputed at replay time, so a replayed SUSPECTED event
     * still shows how long the peer had been gossip-quiet when
     * it was suspected, a replayed STALL event still shows how
     * long the peer had been silent before the threshold was
     * crossed, and a replayed STALLOK event still shows how
     * recently gossip had resumed when the episode ended.
     * Carried on every event whose member was heard gossiping
     * from; a STALL or STALLOK was the only carrier before
     * 0.91.0. -1 when the member was never heard gossiping
     * from, for self (it never gossips to itself), or when the
     * member had already left the table when the event was
     * recorded: an absent value, never a fabricated zero. A
     * WATCH consumer reads it as a trailing
     * " last_gossip_ms=<ms>" on the EVENT line, after the
     * probe_rate_hist field when it is present, and the
     * persisted log carries the same trailing field. */
    int64_t last_gossip_ms;
    /* Last probe RTT at record time (0.92.0): the round-trip
     * time of the member's most recent answered direct probe
     * in ms when the event was recorded — the same value JSON
     * reports as "rtt_ms", frozen at the event instead of
     * recomputed at replay time, so a replayed SUSPECTED event
     * still shows how slow the peer's last answer was before
     * it went quiet, and a DEAD event shows the same last RTT
     * frozen at the death. Carried on every event whose member
     * answered a probe. -1 when the member never answered a
     * probe, for self (it never probes itself), or when the
     * member had already left the table when the event was
     * recorded: an absent value, never a fabricated zero. A
     * WATCH consumer reads it as a trailing " rtt_ms=<ms>" on
     * the EVENT line, after the last_gossip_ms field when it is
     * present, and the persisted log carries the same trailing
     * field. */
    int64_t rtt_ms;
    /* Worst probe RTT at record time (0.92.0): the largest
     * single direct-probe round trip for the member over all
     * answered probes when the event was recorded — the same
     * value JSON reports as "rtt_max_ms", frozen at the event
     * instead of recomputed at replay time, so a replayed
     * SUSPECTED event still shows the worst probe the peer
     * ever answered before it went quiet — the one slow probe
     * the mean hides — and a DEAD event shows the same worst
     * RTT frozen at the death. Carried on every event whose
     * member answered a probe, next to the last RTT above. -1
     * when the member never answered a probe, for self (it
     * never probes itself), or when the member had already
     * left the table when the event was recorded: an absent
     * value, never a fabricated zero. A WATCH consumer reads
     * it as a trailing " rtt_max_ms=<ms>" on the EVENT line,
     * after the rtt_ms field when it is present, and the
     * persisted log carries the same trailing field. */
    int64_t rtt_max_ms;
    /* Last detection latency at record time (0.94.0): how long
     * detection took for the member the last time this node
     * suspected it — the time from the peer's last direct
     * contact to the suspicion this node raised itself, the
     * same value JSON reports as "detect_ms" — frozen at the
     * event instead of recomputed at replay time, so a
     * replayed SUSPECTED event still shows how long the peer
     * had been quiet before this suspicion fired, and a DEAD
     * event shows the same latency frozen at the death.
     * Carried on every event whose member has at least one
     * locally measured suspicion. -1 when the member was never
     * suspected by this node (a suspicion learned from gossip
     * has no local heartbeat to measure against), for self (it
     * never suspects itself), or when the member had already
     * left the table when the event was recorded: an absent
     * value, never a fabricated zero. A WATCH consumer reads
     * it as a trailing " detect_ms=<ms>" on the EVENT line,
     * after the rtt_max_ms field when it is present, and the
     * persisted log carries the same trailing field. */
    int64_t detect_ms;
    /* Last suspect-to-dead duration at record time (0.94.0):
     * how long the member sat SUSPECT the last time the local
     * sweep declared it DEAD — the same value JSON reports as
     * "suspect_dead_ms" — frozen at the event instead of
     * recomputed at replay time, so a replayed DEAD event still
     * shows how long the suspicion lasted before the death,
     * and a later SUSPECTED for the same peer still shows the
     * duration of the previous death. Carried on every event
     * whose member has at least one locally swept death. -1
     * when the member was never swept DEAD by this node (a
     * death learned from gossip directly adds no sample), for
     * self (it never suspects itself), or when the member had
     * already left the table when the event was recorded: an
     * absent value, never a fabricated zero. A WATCH consumer
     * reads it as a trailing " suspect_dead_ms=<ms>" on the
     * EVENT line, after the detect_ms field when it is present,
     * and the persisted log carries the same trailing field. */
    int64_t suspect_dead_ms;
    /* Detection-latency aggregates at record time (0.98.0): the
     * mean and worst locally measured detection latency and how
     * many suspicions the mean is over — the same values JSON
     * reports as "detect_mean_ms" / "detect_max_ms" /
     * "detect_samples" and METRICS as a DETECT line — frozen at
     * the event instead of recomputed at replay time, so a
     * replayed SUSPECTED event still shows not only how long
     * this suspicion took but how long detection usually takes
     * for this peer, and a DEAD event shows the same aggregates
     * frozen at the death. Carried on every event whose member
     * has at least one locally measured suspicion — the same
     * gate as the last latency above, so the two always ride
     * together. -1 for all three when the member was never
     * suspected by this node, for self (it never suspects
     * itself), or when the member had already left the table
     * when the event was recorded: an absent value, never a
     * fabricated zero. A WATCH consumer reads them as trailing
     * " detect_mean_ms=<ms> detect_max_ms=<ms>
     * detect_samples=<n>" on the EVENT line, after the
     * suspect_dead_ms field when it is present, and the
     * persisted log carries the same trailing fields. */
    int64_t detect_mean_ms;
    int64_t detect_max_ms;
    int64_t detect_samples;
    /* Suspect-to-dead aggregates at record time (0.98.0): the
     * mean and worst locally swept SUSPECT-to-DEAD duration and
     * how many deaths the mean is over — the same values JSON
     * reports as "suspect_dead_mean_ms" /
     * "suspect_dead_max_ms" / "suspect_dead_samples" and
     * METRICS as a SUSPECTDEAD line — frozen at the event
     * instead of recomputed at replay time, so a replayed DEAD
     * event still shows not only how long this suspicion lasted
     * but how long suspicions usually last for this peer, and a
     * later SUSPECTED for the same peer still shows the
     * aggregates of the previous deaths. Carried on every event
     * whose member has at least one locally swept death — the
     * same gate as the last duration above, so the two always
     * ride together. -1 for all three when the member was never
     * swept DEAD by this node, for self (it never suspects
     * itself), or when the member had already left the table
     * when the event was recorded: an absent value, never a
     * fabricated zero. A WATCH consumer reads them as trailing
     * " suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
     * suspect_dead_samples=<n>" on the EVENT line, after the
     * detect_samples field when it is present, and the
     * persisted log carries the same trailing fields. */
    int64_t suspect_dead_mean_ms;
    int64_t suspect_dead_max_ms;
    int64_t suspect_dead_samples;
    /* Per-member detect / suspect-dead raw histograms at record
     * time (1.28.0), frozen after the matching aggregates and
     * before refute; all -1 when unsampled/self/gone or loaded
     * from a pre-1.28.0 line. */
    int64_t detect_hist[PULSE_MEMBER_DETECT_HIST_BUCKETS];
    int64_t suspect_dead_hist[PULSE_MEMBER_SUSPECT_DEAD_HIST_BUCKETS];
    /* Per-member refute latency at record time (1.27.0): last/mean/
     * worst/samples and raw hist, frozen on every event whose member
     * has a locally measured refutation, after suspect-dead aggregates
     * and before phi_hist. -1/all -1 when unsampled, self, or gone;
     * old lines load without it. */
    int64_t refute_ms;
    int64_t refute_mean_ms;
    int64_t refute_max_ms;
    int64_t refute_samples;
    int64_t refute_hist[PULSE_MEMBER_REFUTE_HIST_BUCKETS];
    /* Phi-history summary at record time (0.95.0): the latest
     * and maximum sampled phi in the member's 16-sample phi
     * history and how many samples the window holds when the
     * event was recorded — the same summary METRICS reports as
     * a PHIHIST line and PROMETHEUS as the
     * pulse_member_phi_history_latest / _max / _samples gauges
     * (the full history stays in JSON as "phi_history"), frozen
     * at the event instead of recomputed at replay time, so a
     * replayed SUSPECTED event still shows how far the peer's
     * phi had climbed before the suspicion fired, and a DEAD
     * event shows the same summary frozen at the death.
     * Carried on every event whose member has a sampled phi
     * history: phi-accrual mode on, heartbeat history with at
     * least PULSE_PHI_MIN_SAMPLES intervals, at least one
     * sample taken — the same rule as the PHIHIST line, so a
     * node without --phi-accrual carries none. -1 when the
     * member has no sampled history, for self (it never
     * samples a phi for itself), or when the member had
     * already left the table when the event was recorded: an
     * absent value, never a fabricated zero. A WATCH consumer
     * reads it as a trailing
     * " phi_hist=<latest> <max> <samples>" on the EVENT line,
     * after the suspect_dead_ms field when it is present, and
     * the persisted log carries the same trailing field. */
    double phi_hist_latest;
    double phi_hist_max;
    int64_t phi_hist_samples;
    /* Raw phi histogram buckets at record time (1.29.0): six
     * counts (<=0.5, (0.5,1], (1,2], (2,4], (4,8], >8) over the
     * same sampled window as phi_hist, summing to
     * phi_hist_samples, frozen after phi_hist and before the
     * traffic kinds as " phi_hist_buckets=[a,b,c,d,e,f]".
     * All -1 when no sampled history/self/gone or loaded from a
     * pre-1.29.0 line. */
    int64_t phi_hist_buckets[PULSE_PHI_HIST_BUCKETS];
    /* Raw probe-rate histogram buckets at record time (1.30.0):
     * six counts (<=0.5, (0.5,0.75], (0.75,0.9], (0.9,0.95],
     * (0.95,1], >1) over the same sampled window as
     * probe_rate_hist, summing to probe_rate_hist_samples,
     * frozen after probe_rate_hist and before last_gossip_ms as
     * " probe_rate_hist_buckets=[a,b,c,d,e,f]". All -1 when no
     * sampled history/self/gone or loaded from a pre-1.30.0
     * line. */
    int64_t probe_rate_hist_buckets[PULSE_PROBE_RATE_HIST_BUCKETS];
    /* Per-kind gossip traffic counts at record time (0.96.0):
     * how many messages of each kind — PING, ACK, PING_REQ,
     * JOIN, GOSSIP, SYNC, in PULSE_TRAFFIC_KINDS order — this
     * node had sent the member and how many it had received
     * from it when the event was recorded — the same per-kind
     * counts JSON reports as the "traffic" object and METRICS
     * as a TRAFFIC line, frozen at the event instead of
     * recomputed at replay time, so a replayed SUSPECTED event
     * still shows which kinds of traffic the pair had
     * exchanged before the peer went quiet, and a DEAD event
     * shows the kinds that kept climbing while the peer sat
     * SUSPECT. Carried on every event whose member had
     * exchanged any gossip traffic with this node — the same
     * gate as the traffic totals, so the two always ride
     * together. -1 in every slot when the member never
     * exchanged any traffic, for self (its traffic with
     * itself is only its own JOIN and SYNC reply, not a
     * conversation), or when the member had already left the
     * table when the event was recorded: an absent value,
     * never a fabricated zero. A WATCH consumer reads them
     * as trailing
     * " traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]"
     * on the EVENT line, after the phi_hist field when it is
     * present, and the persisted log carries the same
     * trailing fields. */
    int64_t traffic_sent_kinds[PULSE_TRAFFIC_KINDS];
    int64_t traffic_recv_kinds[PULSE_TRAFFIC_KINDS];
    /* Full phi history at record time (0.97.0): the member's
     * whole 16-sample phi history — the same [age_ms, phi]
     * pairs JSON reports as "phi_history", oldest first, ages
     * in ms since the node started — frozen at the event
     * instead of recomputed at replay time, so a replayed
     * SUSPECTED event still shows how phi climbed sample by
     * sample before the suspicion fired, and a DEAD event
     * shows the climb frozen at the death. Carried on every
     * event whose member has a sampled phi history — the same
     * gate as the phi_hist summary, so the two always ride
     * together. phi_hist_list_count -1, with every slot -1,
     * when the member has no sampled history, for self (it
     * never samples a phi for itself), or when the member had
     * already left the table when the event was recorded: an
     * absent value, never a fabricated zero. A WATCH consumer
     * reads it as a trailing
     * " phi_hist_list=[[age,phi],[age,phi],...]" on the EVENT
     * line, after the traffic_recv_kinds field when it is
     * present, and the persisted log carries the same trailing
     * field. */
    int64_t phi_hist_list_ms[PULSE_PHI_HISTORY];
    double phi_hist_list_phi[PULSE_PHI_HISTORY];
    int64_t phi_hist_list_count;
    /* Full probe-rate history at record time (1.24.0): whole
     * 16-sample [age_ms, rate] pairs JSON reports as
     * "probe_rate_history", oldest first, frozen at event.
     * Same gate as probe_rate_hist summary; count -1/slots -1
     * when unsampled, self, or member gone. EVENT/persisted
     * trailing " probe_rate_hist_list=[[age,rate],...]" after
     * phi_hist_list when present, before source/meta. */
    int64_t probe_rate_hist_list_ms[PULSE_PROBE_RATE_HISTORY];
    double probe_rate_hist_list_rate[PULSE_PROBE_RATE_HISTORY];
    int64_t probe_rate_hist_list_count;
    /* Member source and metadata at record time (0.99.0): where
     * this node learned the member from — "self", "seed",
     * "peer-file" or "discovered", the same provenance JSON
     * reports as "source" and PEERS prints — and the member's
     * annotations as "k=v,k=v" pairs, the same pairs JSON reports
     * as the "meta" object — frozen at the event instead of
     * recomputed at replay time, so a replayed SUSPECTED event
     * still shows how this node found the peer and what it was
     * tagged with when the suspicion fired, and a DEAD event
     * shows the same provenance frozen at the death. Carried on
     * every event whose member is still in the table when the
     * event is recorded: source is always known for a member in
     * the table, so it rides on every such event, while meta
     * rides only when the member carries at least one annotation
     * — a member with none carries no meta field. "" for source
     * and meta_count -1 when the member had already left the
     * table when the event was recorded (a GC'd DROPPED, a
     * LEAVE): an absent value, never a fabricated one. A WATCH
     * consumer reads them as trailing " source=<word>" and
     * " meta=<k=v,k=v>" on the EVENT line, after the
     * phi_hist_list field when it is present, and the persisted
     * log carries the same trailing fields. */
    char source[16];
    meta_kv_t meta[PULSE_MAX_META];
    int meta_count;
    /* Per-member indirect-probe counters at record time
     * (1.11.0): how many PING_REQs this node had sent for the
     * member (one per relay asked) and how its escalations had
     * resolved — answered after escalation, unanswered, or
     * relay-less — when the event was recorded, the same four
     * counts JSON reports per member as "indirect_requested" /
     * "indirect_answered" / "indirect_unanswered" /
     * "indirect_relayless" (1.10.0) and METRICS as an INDIRECT
     * line, frozen at the event instead of recomputed at replay
     * time, so a replayed SUSPECTED event still shows how many
     * escalations about the peer had already failed before the
     * suspicion fired, and a DEAD event shows counts that kept
     * climbing while the peer sat SUSPECT. Carried on every
     * event whose member has any indirect count — a
     * relay-less-only member carries requested 0, the
     * interesting case. -1 for all four when the member was
     * never escalated about, for self (it never escalates about
     * itself), or when the member had already left the table
     * when the event was recorded: an absent value, never a
     * fabricated zero. A WATCH consumer reads them as trailing
     * " indirect_requested=<n> indirect_answered=<n>
     * indirect_unanswered=<n> indirect_relayless=<n>" on the
     * EVENT line, after the meta field when it is present, and
     * the persisted log carries the same trailing fields. */
    int64_t indirect_requested;
    int64_t indirect_answered;
    int64_t indirect_unanswered;
    int64_t indirect_relayless;
    /* Per-member relay counters at record time (1.13.0): how
     * PING_REQs this node was asked to relay about the member
     * had resolved — forwarded to it, expired unanswered, or
     * dropped because the relay table was full — when the event
     * was recorded, the same three counts JSON reports per
     * member as "relay_forwarded" / "relay_expired" /
     * "relay_dropped" (1.12.0) and METRICS as a RELAY line,
     * frozen at the event instead of recomputed at replay time,
     * so a replayed DEAD event still shows how much relay load
     * the peer's silence had already shed here. Carried on
     * every event whose member has any relay count — a
     * dropped-only member carries forwarded 0, the shed-load
     * case. -1 for all three when nobody asked this node to
     * relay about the member, for self, or when the member had
     * already left the table when the event was recorded: an
     * absent value, never a fabricated zero. A WATCH consumer
     * reads them as trailing " relay_forwarded=<n>
     * relay_expired=<n> relay_dropped=<n>" on the EVENT line,
     * after the indirect counters when they are present, and
     * the persisted log carries the same trailing fields. */
    int64_t relay_forwarded;
    int64_t relay_expired;
    int64_t relay_dropped;
    /* Seed-rejoin count at record time (1.14.0): how many
     * re-JOINs this node had sent the member when the event was
     * recorded, when the member is a seed this node has
     * re-joined at least once — the same per-seed count
     * METRICS/JSON report in seed_rejoins_by_seed (0.54.0),
     * frozen at the event instead of recomputed at replay
     * time, so a replayed JOINED/REVIVED for a late seed still
     * shows how many retries it took to merge, and a DEAD for
     * a seed that died again shows the retries already spent
     * on it. The count lives in the metrics ledger, not the
     * member table, so it rides even on an event recorded
     * after the seed was GC'd from the table. -1 for self, a
     * member that is not a re-joined seed, or a seed never
     * re-joined: an absent value, never a fabricated zero. A
     * WATCH consumer reads it as trailing " seed_rejoins=<n>"
     * on the EVENT line, after the relay counters when they
     * are present, and the persisted log carries the same
     * trailing field. */
    int64_t seed_rejoins;
    /* Seed-rejoin failure streak at record time (1.47.0): the
     * member seed's current consecutive unanswered re-JOIN
     * streak when the event was recorded, under the same gate
     * as seed_rejoins above — the same streak METRICS/JSON/
     * PROMETHEUS report per seed (1.46.0), frozen at the event
     * instead of recomputed at replay time, so a replayed
     * JOINED/REVIVED for a late seed shows the streak the
     * merge reset (0 once it answered) and a DEAD for a seed
     * that died again shows how deep into the backoff schedule
     * it already was. -1 for self, a member that is not a
     * re-joined seed, or a seed never re-joined: an absent
     * value, never a fabricated zero (0 itself is real: the
     * seed answered and the streak reset). A WATCH consumer
     * reads it as trailing " seed_rejoin_failures=<n>" on the
     * EVENT line, after seed_rejoins, and the persisted log
     * carries the same trailing field. */
    int64_t seed_rejoin_failures;
    /* Seed-rejoin backoff at record time (1.48.0): the delay
     * in ms this node would wait before the next re-JOIN to
     * the member seed when the event was recorded, under the
     * same gate as seed_rejoins above — the same jittered
     * delay METRICS/JSON/PROMETHEUS report per seed (0.56.0),
     * frozen at the event instead of recomputed at replay
     * time, so a replayed JOINED/REVIVED for a late seed
     * shows the wait the merge cancelled (0 once it answered)
     * and a DEAD for a seed that died again shows the actual
     * scheduled wait, not just the streak behind it. -1 for
     * self, a member that is not a re-joined seed, or a seed
     * never re-joined: an absent value, never a fabricated
     * zero (0 itself is real: the seed answered and the
     * backoff reset). A WATCH consumer reads it as trailing
     * " seed_rejoin_backoff_ms=<n>" on the EVENT line, after
     * seed_rejoin_failures, and the persisted log carries the
     * same trailing field. */
    int64_t seed_rejoin_backoff_ms;
    /* Seed last-rejoin time at record time (1.49.0): the
     * wall-clock unix-ms time of the most recent re-JOIN this
     * node had sent the member seed when the event was
     * recorded, under the same gate as seed_rejoins above —
     * the same time METRICS/JSON/PROMETHEUS report per seed
     * (0.55.0), frozen at the event instead of recomputed at
     * replay time, so a replayed JOINED/REVIVED for a late
     * seed shows when the retry that merged was sent and a
     * DEAD for a seed that died again shows when it was last
     * retried, not just how many retries were spent. Unlike
     * the streak and the backoff it does not reset once the
     * seed answers: it stays the time of that last attempt.
     * -1 for self, a member that is not a re-joined seed, or
     * a seed never re-joined: an absent value, never a
     * fabricated zero. A WATCH consumer reads it as trailing
     * " seed_last_rejoin_ms=<n>" on the EVENT line, after
     * seed_rejoin_backoff_ms, and the persisted log carries
     * the same trailing field. */
    int64_t seed_last_rejoin_ms;
    /* Seed last-rejoin age at record time (1.52.0): how old
     * that most recent re-JOIN already was when the event was
     * recorded — wall-clock now minus seed_last_rejoin_ms,
     * clamped to 0 after a wall-clock step back — under the
     * same gate as seed_rejoins above, the same age
     * METRICS/JSON/PROMETHEUS report per seed (1.51.0),
     * frozen at the event instead of recomputed at replay
     * time, so a replayed JOINED/REVIVED for a late seed
     * shows the retry that merged was fresh and a DEAD for a
     * seed that died again shows how stale its last retry
     * already was, without ageing the timestamp client-side.
     * Like the timestamp it does not reset once the seed
     * answers; it is the age at this event, so later events
     * for the same seed carry larger ages until the next
     * re-JOIN. -1 for self, a member that is not a re-joined
     * seed, or a seed never re-joined: an absent value,
     * never a fabricated zero (0 itself is real: the retry
     * had just fired, or the clock stepped back). A WATCH
     * consumer reads it as trailing
     * " seed_last_rejoin_age_ms=<n>" on the EVENT line, after
     * seed_last_rejoin_ms, and the persisted log carries the
     * same trailing field. */
    int64_t seed_last_rejoin_age_ms;
    /* Seed-rejoin next-due time at record time (1.54.0):
     * when the next re-JOIN to the member seed was due —
     * seed_last_rejoin_ms plus the scheduled wait, the same
     * wall-clock unix-ms deadline METRICS/JSON/PROMETHEUS
     * report per seed (1.53.0) — under the same gate as
     * seed_rejoins above, frozen at the event instead of
     * recomputed at replay time, so a replayed JOINED/
     * REVIVED for a late seed shows the deadline the merge
     * cancelled (0 once it answered, no retry pending) and
     * a DEAD for a seed that died again shows when its
     * next retry fires, without adding the wait to the
     * last attempt client-side. -1 for self, a member
     * that is not a re-joined seed, or a seed never
     * re-joined: an absent value, never a fabricated zero
     * (0 itself is real: the seed answered and no retry is
     * pending). A WATCH consumer reads it as trailing
     * " seed_rejoin_next_due_ms=<n>" on the EVENT line,
     * after seed_last_rejoin_age_ms, and the persisted log
     * carries the same trailing field. */
    int64_t seed_rejoin_next_due_ms;
    /* Seed-rejoin next-due-in countdown at record time
     * (1.72.0): how long remained until the member
     * seed's next re-JOIN when the event was recorded --
     * seed_rejoin_next_due_ms minus wall-clock now,
     * clamped to 0 past the deadline, the same countdown
     * METRICS/JSON/PROMETHEUS report per seed (1.57.0)
     * and SNAPSHOT carries live (1.58.0) -- frozen at
     * the event instead of recomputed at replay time, so
     * a replayed SUSPECTED/DEAD for a down seed still
     * shows how soon its next retry was due to fire
     * when the transition happened, without subtracting
     * the event time from the deadline client-side.
     * Narrower gate than the per-seed fields above,
     * matching SNAPSHOT: a value only while a retry was
     * pending; -1 for a healed seed (no retry pending,
     * never a fabricated due-now 0), self, a member
     * that is not a re-joined seed, a seed never
     * re-joined, an event recorded through an older
     * entry point, or a persisted line written before
     * 1.72.0 (0 itself is real: the deadline had passed
     * and the retry was imminent). A WATCH consumer
     * reads it as trailing
     * " seed_rejoin_next_due_in_ms=<n>" on the EVENT
     * line, after seed_rejoin_next_due_ms and before
     * seed_rejoin_pending, and the persisted log carries
     * the same trailing field. */
    int64_t seed_rejoin_next_due_in_ms;
    /* Effective phi threshold at record time (1.73.0): the
     * bar this member was actually judged against when
     * --phi-adaptive was on -- the configured floor, or
     * its healthy phi envelope plus the 2.0 margin,
     * whichever was higher, the same value JSON reports
     * per member as "phi_threshold_effective" (1.1.0) and
     * SNAPSHOT now carries live -- frozen at the event
     * instead of recomputed at replay time, so a replayed
     * SUSPECTED shows the threshold its phi crossed (the
     * envelope resets on suspicion, so a later read would
     * show only the floor) and a JOINED/REVIVED shows the
     * bar in force then. A peer with no heartbeat history
     * yet carries the floor, like JSON. -1 when the node
     * was not adapting, for self, for a member already
     * gone from the table, for an event recorded through
     * an older entry point, or on a persisted line written
     * before 1.73.0: an absent value, never a fabricated
     * zero. A WATCH consumer reads it as trailing
     * " phi_threshold_effective=<value>" on the EVENT
     * line, after seed_rejoin_next_due_in_ms when present
     * and before seed_rejoin_pending, and the persisted
     * log carries the same trailing field. */
    double phi_threshold_effective;
    /* Effective-threshold history summary at record time
     * (1.80.0): latest and maximum of the member's sampled
     * adaptive bars, how many samples the ring held, and
     * their raw buckets on the cluster bounds (<=2, (2,4],
     * (4,6], (6,8], (8,10], >10, summing to samples) --
     * the summary METRICS/PROMETHEUS report per member
     * (1.79.0) for the bars JSON lists as
     * "phi_threshold_effective_history" (1.78.0), frozen
     * at the event like phi_hist (0.95.0) so a replayed
     * SUSPECTED shows how the bar that fired it had
     * climbed, not just its final value. Same gate as the
     * live bar plus at least one sample: --phi-adaptive,
     * non-self, still in the table; no heartbeat history
     * needed (floor samples count). -1 in every field
     * when not adapting, unsampled, self, gone, recorded
     * through an older entry point, or on a persisted
     * line written before 1.80.0: absent, never a
     * fabricated zero. A WATCH consumer reads it as
     * trailing " phi_threshold_effective_hist=<latest>
     * <max> <samples>" plus
     * " phi_threshold_effective_hist_buckets=[a,b,c,d,e,f]"
     * on the EVENT line, after phi_threshold_effective
     * and before seed_rejoin_pending, and the persisted
     * log carries the same trailing fields. */
    double phi_threshold_effective_hist_latest;
    double phi_threshold_effective_hist_max;
    int64_t phi_threshold_effective_hist_samples;
    int64_t phi_threshold_effective_hist_buckets
        [PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
    /* Effective-threshold history list at record time
     * (1.81.0): the member's whole sampled adaptive-bar
     * ring, oldest first, as [age_ms, bar] pairs -- the
     * pairs JSON reports as
     * "phi_threshold_effective_history" (1.78.0), frozen
     * at the event like phi_hist_list (0.97.0) so a
     * replayed SUSPECTED shows when each lift landed and
     * how fast the bar decayed, not just the summary
     * above. Same gate as the summary: --phi-adaptive,
     * non-self, still in the table, at least one sample.
     * Count -1, every slot -1, when not adapting,
     * unsampled, self, gone, recorded through an older
     * entry point, or on a persisted line written before
     * 1.81.0: absent, never a fabricated empty list. A
     * WATCH consumer reads it as trailing
     * " phi_threshold_effective_hist_list=[[age,bar],...]"
     * on the EVENT line, after
     * phi_threshold_effective_hist_buckets and before
     * seed_rejoin_pending, and the persisted log carries
     * the same trailing field. */
    int64_t phi_threshold_effective_hist_list_ms
        [PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
    double phi_threshold_effective_hist_list_bar
        [PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
    int64_t phi_threshold_effective_hist_list_count;
    /* Envelope-headroom history summary at record time
     * (1.84.0): latest and minimum of the member's sampled
     * envelope headrooms, how many samples the ring held,
     * and their raw buckets on the cluster headroom bounds
     * (<=2, (2,3], (3,4], (4,6], (6,8], >8, summing to
     * samples) -- the summary METRICS/PROMETHEUS report per
     * member (1.83.0) for the headrooms JSON lists as
     * "phi_envelope_headroom_history" (1.82.0), frozen at
     * the event like the threshold-history summary
     * (1.80.0) so a replayed SUSPECTED shows how much spare
     * the peer was judged with before the suspicion, not
     * just the bar that fired it. Minimum instead of
     * maximum: headroom fails downward, so the minimum is
     * the tightest spare in the window (exactly 2.00, the
     * adaptive margin itself). Same gate as the threshold
     * summary: --phi-adaptive, non-self, still in the
     * table, at least one sample. -1 in every field when
     * not adapting, unsampled, self, gone, recorded
     * through an older entry point, or on a persisted
     * line written before 1.84.0: absent, never a
     * fabricated zero. A WATCH consumer reads it as
     * trailing " phi_envelope_headroom_hist=<latest>
     * <min> <samples>" plus
     * " phi_envelope_headroom_hist_buckets=[a,b,c,d,e,f]"
     * on the EVENT line, after
     * phi_threshold_effective_hist_list and before
     * seed_rejoin_pending, and the persisted log carries
     * the same trailing fields. */
    double phi_envelope_headroom_hist_latest;
    double phi_envelope_headroom_hist_min;
    int64_t phi_envelope_headroom_hist_samples;
    int64_t phi_envelope_headroom_hist_buckets
        [PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
    /* Envelope-headroom history list at record time
     * (1.85.0): the member's whole sampled headroom
     * ring, oldest first, as [age_ms, headroom] pairs --
     * the pairs JSON reports as
     * "phi_envelope_headroom_history" (1.82.0), frozen
     * at the event like the threshold-history list
     * (1.81.0) so a replayed SUSPECTED shows when the
     * spare tightened to the margin and how fast it
     * recovered, not just the summary above. Same gate
     * as the summary: --phi-adaptive, non-self, still
     * in the table, at least one sample. Count -1,
     * every slot -1, when not adapting, unsampled,
     * self, gone, recorded through an older entry
     * point, or on a persisted line written before
     * 1.85.0: absent, never a fabricated empty list. A
     * WATCH consumer reads it as trailing
     * " phi_envelope_headroom_hist_list=[[age,headroom],...]"
     * on the EVENT line, after
     * phi_envelope_headroom_hist_buckets and before
     * seed_rejoin_pending, and the persisted log carries
     * the same trailing field. */
    int64_t phi_envelope_headroom_hist_list_ms
        [PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
    double phi_envelope_headroom_hist_list_headroom
        [PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
    int64_t phi_envelope_headroom_hist_list_count;
    /* Time at margin at record time (1.88.0): how many
     * of the member's sampled envelope headrooms sat at
     * the 2.0 adaptive margin itself, and their share
     * of the sampled window (four decimals on the wire,
     * exact for the 16-sample ring) -- the count/share
     * JSON (1.86.0) and METRICS/PROMETHEUS (1.87.0)
     * report per member, frozen at the event like the
     * headroom summary/list above so a replayed
     * SUSPECTED shows how long the peer had been judged
     * at its margin before the suspicion, not just the
     * pairs it could be counted from. Same gate as the
     * summary: --phi-adaptive, non-self, still in the
     * table, at least one sample. -1 in both fields
     * when not adapting, unsampled, self, gone,
     * recorded through an older entry point, or on a
     * persisted line written before 1.88.0: absent,
     * never a fabricated zero. A WATCH consumer reads
     * it as trailing
     * " phi_envelope_headroom_margin=<samples> <share>"
     * on the EVENT line, after
     * phi_envelope_headroom_hist_list and before
     * seed_rejoin_pending, and the persisted log
     * carries the same trailing field. */
    int64_t phi_envelope_headroom_margin_samples;
    double phi_envelope_headroom_margin_share;
    /* Cluster time at margin at record time (1.91.0):
     * the sampled windows above aggregated cluster-wide
     * -- sampled members, exact-margin samples summed
     * over their windows, every sampled headroom summed,
     * and the margin share -- the aggregate JSON/
     * METRICS/PROMETHEUS report (1.89.0) and the WATCH
     * header/END trail at connect time (1.90.0), frozen
     * at the event like the pending seed-retry count
     * below (1.71.0) so a replayed SUSPECTED/DEAD shows
     * how much of the cluster was judged at its margin
     * when the transition happened, not just the event
     * member's own window. Cluster-level, so while
     * --phi-adaptive is on it rides every event whoever
     * its member is, self and gone included, all-zero
     * before any sample lands (a real reading, like
     * the header); sampled members only, SUSPECT/DEAD
     * frozen until GC, self excluded from the sums.
     * -1 in every field when not adapting, recorded
     * through an older entry point, or on a persisted
     * line written before 1.91.0: absent, never a
     * fabricated zero. A WATCH consumer reads it as
     * trailing " phi_envelope_headroom_margin_cluster=
     * <members> <margin_samples> <samples> <share>" on
     * the EVENT line, after the per-member margin field
     * when present and before seed_rejoin_pending, and
     * the persisted log carries the same field. */
    int64_t phi_envelope_headroom_margin_cluster_members;
    int64_t phi_envelope_headroom_margin_cluster_margin_samples;
    int64_t phi_envelope_headroom_margin_cluster_samples;
    double phi_envelope_headroom_margin_cluster_share;
    /* Pending seed-retry count at record time (1.71.0): how
     * many seeds had a re-JOIN retry pending cluster-wide
     * when the event was recorded -- the same count
     * STATUS/METRICS/JSON/PROMETHEUS report as
     * seed_rejoin_pending (1.59.0), frozen at the event
     * instead of read fresh at delivery, so a replayed
     * SUSPECTED/DEAD still shows whether any seed was
     * unreachable when the transition happened, and a
     * JOINED/REVIVED shows the count the merge left
     * behind. Cluster-level, so unlike the per-seed fields
     * above it rides on every event the node records,
     * self included: 0 is a real nothing-pending reading,
     * never an absent field. -1 only for an event recorded
     * through an older record entry point or loaded from
     * a persisted line written before 1.71.0. A WATCH
     * consumer reads it as trailing
     * " seed_rejoin_pending=<n>" on the EVENT line, after
     * seed_rejoin_next_due_in_ms / seed_rejoin_next_due_ms
     * when present, and
     * the persisted log carries the same trailing field. */
    int64_t seed_rejoin_pending;
} pulse_event_t;

typedef struct {
    pthread_mutex_t lock;
    pthread_cond_t cond;
    pulse_event_t *events; /* heap ring, cap entries */
    int cap;       /* ring capacity, set at init (default 128) */
    int head;      /* index of the next slot to write */
    int count;     /* events held, at most cap */
    uint64_t next_seq; /* seq the next recorded event gets */
} pulse_event_log_t;

/* Allocate the ring with room for cap events (cap <= 0 means the
 * default PULSE_EVENT_LOG_CAP). Call pulse_event_log_free when the
 * log is no longer needed; a node that runs for its whole process
 * lifetime never needs to. */
void pulse_event_log_init(pulse_event_log_t *log, int cap);
void pulse_event_log_free(pulse_event_log_t *log);

/* The ring capacity this log was initialised with. */
int pulse_event_log_cap(pulse_event_log_t *log);

/* "JOINED", "SUSPECTED", "DEAD", "REVIVED", "DROPPED", "REFUTED",
 * "QUIET", "LOWRATE", "RATEOK", "QUIETOK", "SLOW", "SLOWOK",
 * "FLAPRATE", "FLAPOK", "FLAP", "STALL", "STALLOK": the word that
 * rides in the EVENT line for a type. */
const char *pulse_event_type_name(pulse_event_type_t type);

/* The reverse: the type for a wire word ("JOINED" -> JOINED), or -1
 * when the word names no event type. Used by the WATCH filter
 * (0.30.0), which takes the same words on the command line. */
int pulse_event_type_parse(const char *name, pulse_event_type_t *out);

/* The member state an event leaves its member in (0.39.0): JOINED,
 * REVIVED and REFUTED land on ALIVE, SUSPECTED on SUSPECT, DEAD on
 * DEAD. DROPPED leaves no state — the member left the table — so
 * it returns 0 and never matches a state filter. QUIET (0.62.0),
 * LOWRATE (0.68.0), RATEOK (0.69.0) and QUIETOK (0.72.0) land on ALIVE: the peer is still alive,
 * it has just gone quiet, or just started answering too few of
 * its probes, or just recovered to answering enough of them, or
 * just been heard from again after going quiet. SLOW and SLOWOK
 * (0.73.0) land on ALIVE too: the peer is still alive, its mean
 * probe RTT has just crossed the slow-peer threshold, or just
 * recovered to it or below after a SLOW episode. FLAPRATE and
 * FLAPOK (0.76.0) land on ALIVE too: the peer is still alive,
 * its flap count in the last 10 minutes has just reached the
 * flap-rate threshold, or just fallen back below it after a
 * FLAPRATE episode. STALL and STALLOK (0.89.0) land on ALIVE
 * too: the peer is still alive, it has just stopped gossiping,
 * or just started again. FLAP (0.79.0) lands on no state at all, like
 * DROPPED: a flap completes at the same transition as a REVIVED
 * or DEAD event — ALIVE -> SUSPECT -> ALIVE ends ALIVE,
 * ALIVE -> SUSPECT -> DEAD ends DEAD — so no single state is
 * right for the type, and the state filter sees the outcome
 * through the REVIVED or DEAD event that rides just before it;
 * a watcher that wants flap completions subscribes to the FLAP
 * type instead.
 * Used by the WATCH state filter (0.39.0), which subscribes
 * to events by the state they land on. */
int pulse_event_result_state(pulse_event_type_t type, member_state_t *out);

/* Append one event (assigning it the next sequence number) and wake
 * any waiter. Thread-safe; never blocks. Returns the sequence
 * number assigned, so the caller can append the same event to the
 * persisted log (0.38.0). The phi is -1: no phi was measured for
 * this event. The last-contact age is -1: the member was never
 * heard from, is self, or had already left the table. */
uint64_t pulse_event_record(pulse_event_log_t *log, pulse_event_type_t type,
                            const char *id, uint32_t incarnation,
                            int64_t unix_ts);

/* The same, carrying the phi at a threshold crossing (0.60.0):
 * the caller passes the phi the probe cycle measured when it
 * suspected the peer, or -1 when no phi was measured. The
 * last-contact age is -1, as in pulse_event_record. */
uint64_t pulse_event_record_phi(pulse_event_log_t *log,
                                pulse_event_type_t type, const char *id,
                                uint32_t incarnation, int64_t unix_ts,
                                double phi);

/* The same, carrying both the phi at a threshold crossing and the
 * last-contact age at record time (0.61.0): the caller passes the
 * ms since this node last heard from the member when the event was
 * recorded, or -1 when the member was never heard from, is self,
 * or had already left the table. The age is frozen at the event:
 * a replayed event shows how quiet the peer was when the
 * transition happened, not how quiet it is now. The probe counts
 * are -1: the member was never probed, is self, or had already
 * left the table. */
uint64_t pulse_event_record_full(pulse_event_log_t *log,
                                 pulse_event_type_t type, const char *id,
                                 uint32_t incarnation, int64_t unix_ts,
                                 double phi, int64_t last_seen_ms);

/* The same, carrying the phi at a threshold crossing, the
 * last-contact age at record time, and the probe counts at record
 * time (0.67.0): the caller passes how many direct probes this
 * node had sent the member and how many were answered when the
 * event was recorded, or -1 for both when the member was never
 * probed, is self, or had already left the table. The counts are
 * frozen at the event: a replayed SUSPECTED event still shows how
 * many probes went unanswered before the suspicion fired, and a
 * DEAD event shows a sent count that kept climbing while the
 * answered count stayed frozen. The probe rate is -1: no rate
 * was measured for this event. */
uint64_t pulse_event_record_probes(pulse_event_log_t *log,
                                   pulse_event_type_t type, const char *id,
                                   uint32_t incarnation, int64_t unix_ts,
                                   double phi, int64_t last_seen_ms,
                                   int64_t probes_sent,
                                   int64_t probes_answered);

/* The same, carrying the phi at a threshold crossing, the
 * last-contact age at record time, the probe counts at record
 * time, and the recent probe success rate at record time
 * (0.68.0): the caller passes the answered / sent ratio over the
 * last PULSE_PROBE_WINDOW direct probes to the member when the
 * event was recorded, or -1 when the member was never probed,
 * is self, or had already left the table — or when the event is
 * not a LOWRATE or RATEOK event (0.69.0), which are the only
 * events a rate is measured for. The rate is frozen at the event: a replayed
 * LOWRATE event still shows how low the rate was when the
 * threshold was crossed, and a replayed RATEOK event still
 * shows how far it had recovered when the episode ended. */
uint64_t pulse_event_record_rate(pulse_event_log_t *log,
                                 pulse_event_type_t type, const char *id,
                                 uint32_t incarnation, int64_t unix_ts,
                                 double phi, int64_t last_seen_ms,
                                 int64_t probes_sent,
                                 int64_t probes_answered,
                                 double probe_rate);

/* The same, carrying the phi at a threshold crossing, the
 * last-contact age at record time, the probe counts at record
 * time, the recent probe success rate at record time, and the
 * suspicion duration at record time (0.70.0): the caller passes
 * how long the member sat SUSPECT before it came back ALIVE, in
 * ms — the refute latency for this one recovery — or -1 when the
 * event is not a REVIVED for a peer that was SUSPECT (a DEAD peer
 * coming back is a restart, not a refutation, and every other
 * event has no suspicion to time). The duration is frozen at the
 * event: a replayed REVIVED event still shows how long the false
 * suspicion lasted, and a restart's REVIVED carries no field. */
uint64_t pulse_event_record_suspect_ms(pulse_event_log_t *log,
                                       pulse_event_type_t type,
                                       const char *id,
                                       uint32_t incarnation,
                                       int64_t unix_ts, double phi,
                                       int64_t last_seen_ms,
                                       int64_t probes_sent,
                                       int64_t probes_answered,
                                       double probe_rate,
                                       int64_t suspect_ms);

/* The same, carrying the phi at a threshold crossing, the
 * last-contact age at record time, the probe counts at record
 * time, the recent probe success rate at record time, the
 * suspicion duration at record time, and the mean probe RTT at
 * record time (0.73.0): the caller passes the peer's mean
 * direct-probe round-trip time in ms when the event was recorded
 * — the same value JSON reports as "rtt_mean_ms" — or -1 when
 * the event is not a SLOW or SLOWOK event before 0.92.0 (which
 * were the only events a mean was measured for), or when the
 * member never answered a probe. Since 0.92.0 the mean is
 * measured for every event whose member answered a probe — see
 * pulse_event_record_rtt — and this older entry point stays for
 * callers that only carry a mean. The mean is frozen at the
 * event: a replayed SLOW event still shows how slow the peer
 * was when the threshold was crossed, and a replayed SLOWOK
 * event still shows how far the mean had recovered when the
 * episode ended. */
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
                                       int64_t rtt_mean_ms);

/* The same, carrying the phi at a threshold crossing, the
 * last-contact age at record time, the probe counts at record
 * time, the recent probe success rate at record time, the
 * suspicion duration at record time, the mean probe RTT at
 * record time, and the flap count in the recent window at
 * record time (0.76.0): the caller passes how many of the
 * member's completed flap cycles fall inside the last 10
 * minutes when the event was recorded — the same value JSON
 * reports as "flaps_10m" — or -1 when the member never
 * flapped, is self, or had already left the table when the
 * event was recorded. Since 0.93.0 the count is measured for
 * every event whose member has flapped at least once, not just
 * for a FLAPRATE or FLAPOK event — a SUSPECTED, DEAD or REVIVED
 * for a peer that has flapped carries it too. The count is
 * frozen at the event: a replayed FLAPRATE event still shows
 * how fast the peer was flapping when the threshold was
 * crossed, and a replayed FLAPOK event still shows how far the
 * count had fallen when the episode ended. The lifetime flap
 * count is -1: no lifetime count was measured for this event. */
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
                                      int64_t flaps_10m);

/* The same, carrying the phi at a threshold crossing, the
 * last-contact age at record time, the probe counts at record
 * time, the recent probe success rate at record time, the
 * suspicion duration at record time, the mean probe RTT at
 * record time, the flap count in the recent window at record
 * time, the lifetime flap count at record time, and the gossip
 * traffic totals at record time (0.87.0): the caller passes how
 * many gossip-protocol messages this node had sent the member
 * and how many it had received from it, all kinds summed, when
 * the event was recorded — the totals behind the per-kind counts
 * JSON reports as the "traffic" object and METRICS as a TRAFFIC
 * line — or -1 for both when the member never exchanged any
 * traffic with this node, is self, or had already left the table
 * when the event was recorded. The totals are frozen at the
 * event: a replayed SUSPECTED event still shows how much traffic
 * the pair had exchanged before the peer went quiet, and a DEAD
 * event shows totals that kept climbing while the peer sat
 * SUSPECT. (The flap counts this function also carries ride on
 * every event whose member has flapped at least once since
 * 0.93.0, not just on a FLAPRATE, FLAPOK or FLAP event — see
 * pulse_event_record_flap_rate.) */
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
                                    int64_t traffic_recv);

/* The same, carrying the phi at a threshold crossing, the
 * last-contact age at record time, the probe counts at record
 * time, the recent probe success rate at record time, the
 * suspicion duration at record time, the mean probe RTT at
 * record time, the flap count in the recent window at record
 * time, the lifetime flap count at record time, the gossip
 * traffic totals at record time, the per-member probe-RTT
 * histogram buckets at record time, and the probe-rate history
 * summary at record time (0.88.0): the caller passes the
 * member's five raw RTT histogram bucket counts — the same
 * buckets JSON reports as "rtt_hist" and METRICS as an RTTHIST
 * line — or NULL when the member never answered a probe, is
 * self, or had already left the table when the event was
 * recorded, and the latest, minimum and sample count of the
 * member's sampled windowed probe success rates — the same
 * summary METRICS reports as a RATEHIST line — or -1 for all
 * three when the member was never probed, is self, or had
 * already left the table. Both are frozen at the event: a
 * replayed SUSPECTED event still shows whether the peer's tail
 * was slow and whether its rate had been falling before it went
 * quiet, and a DEAD event shows the same buckets and the same
 * summary frozen at the death. */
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
                                     int64_t probe_rate_hist_samples);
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
                                       int64_t flap_count);

/* The same, carrying the last-gossip age at record time
 * (0.89.0) in addition to everything pulse_event_record_rtt_hist
 * carries: the caller passes the ms since this node last
 * received a GOSSIP, SYNC or JOIN datagram from the member — the
 * same value JSON reports as "last_gossip_ms" — or -1 when the
 * member was never heard gossiping from, is self, or had already
 * left the table when the event was recorded. It is frozen at
 * the event: a replayed SUSPECTED event still shows how long
 * the peer had been gossip-quiet when it was suspected, a
 * replayed STALL event still shows how long the peer had been
 * silent when the threshold was crossed, and a replayed STALLOK
 * event still shows how recently gossip had resumed when the
 * episode ended. Before 0.91.0 only a STALL or STALLOK event
 * carried one. */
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
                                        int64_t last_gossip_ms);

/* The same, carrying the last and worst probe RTT at record time
 * (0.92.0) in addition to everything pulse_event_record_last_gossip
 * carries: the caller passes the round-trip time of the member's
 * most recent answered direct probe in ms — the same value JSON
 * reports as "rtt_ms" — and the largest single direct-probe round
 * trip over all answered probes — the same value JSON reports as
 * "rtt_max_ms" — or -1 for both when the member never answered a
 * probe, is self, or had already left the table when the event was
 * recorded. Both are frozen at the event: a replayed SUSPECTED
 * event still shows how slow the peer's last answer was and the
 * worst probe it ever answered before it went quiet, and a DEAD
 * event shows the same values frozen at the death. The mean probe
 * RTT this function also carries has been on every event since
 * 0.92.0, not just on a SLOW or SLOWOK event. */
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
                                int64_t rtt_max_ms);

/* The same, carrying the last detection latency and the last
 * suspect-to-dead duration at record time (0.94.0) in addition
 * to everything pulse_event_record_rtt carries: the caller
 * passes how long detection took for the member the last time
 * this node suspected it — the same value JSON reports as
 * "detect_ms" — and how long the member sat SUSPECT the last
 * time the local sweep declared it DEAD — the same value JSON
 * reports as "suspect_dead_ms" — or -1 for each when the
 * member has no such sample, is self, or had already left the
 * table when the event was recorded. Both are frozen at the
 * event: a replayed SUSPECTED event still shows how long the
 * peer had been quiet before this suspicion fired, and a
 * replayed DEAD event still shows how long the suspicion
 * lasted before the death. */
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
                                   int64_t suspect_dead_ms);

/* The same, carrying the phi-history summary at record time
 * (0.95.0) in addition to everything pulse_event_record_detect
 * carries: the caller passes the latest and maximum sampled phi
 * in the member's phi history and how many samples the window
 * holds — the same summary METRICS reports as a PHIHIST line —
 * or -1 for all three when the member has no sampled history
 * (phi-accrual off, fewer than PULSE_PHI_MIN_SAMPLES heartbeat
 * intervals, or no sample taken yet), is self, or had already
 * left the table when the event was recorded. The summary is
 * frozen at the event: a replayed SUSPECTED event still shows
 * how far the peer's phi had climbed before the suspicion
 * fired, and a DEAD event shows the same summary frozen at the
 * death. */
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
                                     int64_t phi_hist_samples);

/* The same, carrying the per-kind gossip traffic counts at
 * record time (0.96.0) in addition to everything
 * pulse_event_record_phi_hist carries: the caller passes how
 * many messages of each kind — PING, ACK, PING_REQ, JOIN,
 * GOSSIP, SYNC, in PULSE_TRAFFIC_KINDS order — this node had
 * sent the member and how many it had received from it, or
 * NULL for both arrays when the member never exchanged any
 * gossip traffic with this node, is self, or had already left
 * the table when the event was recorded. The counts are frozen
 * at the event: a replayed SUSPECTED event still shows which
 * kinds of traffic the pair had exchanged before the peer went
 * quiet, and a DEAD event shows the kinds that kept climbing
 * while the peer sat SUSPECT. */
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
                                          const int64_t *traffic_recv_kinds);

/* The same, carrying the full phi history at record time
 * (0.97.0) in addition to everything
 * pulse_event_record_traffic_kinds carries: the caller passes
 * the member's whole 16-sample phi history — the [age_ms, phi]
 * pairs phi_history_copy writes, oldest first, ages in ms
 * since the node started — and how many samples the window
 * holds, or NULL for both arrays and -1 for the count when the
 * member has no sampled history (phi-accrual off, fewer than
 * PULSE_PHI_MIN_SAMPLES heartbeat intervals, or no sample
 * taken yet), is self, or had already left the table when the
 * event was recorded. The list is frozen at the event: a
 * replayed SUSPECTED event still shows how phi climbed sample
 * by sample before the suspicion fired, and a DEAD event shows
 * the climb frozen at the death — the summary the 0.95.0
 * function carries says only how far it climbed. */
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
                                          int64_t phi_hist_list_count);

/* The same, carrying the detection-latency aggregates at record
 * time (0.98.0) in addition to everything
 * pulse_event_record_phi_hist_list carries: the caller passes
 * the member's mean and worst locally measured detection
 * latency and how many suspicions the mean is over, and the
 * mean and worst locally swept SUSPECT-to-DEAD duration and how
 * many deaths the mean is over — the same values JSON reports
 * as "detect_mean_ms" / "detect_max_ms" / "detect_samples" and
 * "suspect_dead_mean_ms" / "suspect_dead_max_ms" /
 * "suspect_dead_samples" — or -1 for each triple when the
 * member has no locally measured suspicion or no locally swept
 * death (never suspected or swept by this node), is self, or
 * had already left the table when the event was recorded. The
 * two triples are independent: a peer suspected but not yet
 * swept dead carries a detect triple and no suspect-dead
 * triple, like the last values the 0.94.0 function carries.
 * The aggregates are frozen at the event: a replayed SUSPECTED
 * event still shows how long detection usually takes for this
 * peer, and a DEAD event shows the same aggregates frozen at
 * the death — the last values alone say only how long this one
 * suspicion took. */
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
                                         int64_t suspect_dead_samples);

/* The same, carrying the member's source and metadata at record
 * time (0.99.0) in addition to everything
 * pulse_event_record_detect_stats carries: the caller passes
 * where this node learned the member from — "self", "seed",
 * "peer-file" or "discovered", the same provenance JSON reports
 * as "source" — or NULL when the member had already left the
 * table when the event was recorded, and the member's
 * annotations as meta_kv_t pairs with their count, or NULL and
 * -1 when the member carries none or had already left the
 * table. The two are independent: a member in the table always
 * carries a source, with or without annotations, so a peer with
 * no meta still freezes its source. Source and meta are frozen
 * at the event: a replayed SUSPECTED event still shows how this
 * node found the peer and what it was tagged with when the
 * suspicion fired, and a DEAD event shows the same provenance
 * frozen at the death — the live table only says where the peer
 * came from now, which for a dead peer is nothing at all. */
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
                                        int meta_count);

/* The same, carrying the member's indirect-probe counters at
 * record time (1.11.0) in addition to everything
 * pulse_event_record_source_meta carries: the caller passes how
 * many PING_REQs it had sent for the member and how its
 * escalations had resolved — answered, unanswered, relay-less —
 * the same four counts JSON reports per member (1.10.0), or -1
 * for all four when the member was never escalated about, is
 * self, or had already left the table when the event was
 * recorded. The counters are frozen at the event: a replayed
 * SUSPECTED event still shows how many escalations about the
 * peer had already failed before the suspicion fired, and a
 * DEAD event shows the counts frozen at the death — the live
 * table only says what they are now, which for a GC'd peer is
 * nothing at all. */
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
                                     int64_t indirect_relayless);

/* The same, carrying the member's relay counters at record
 * time (1.13.0) in addition to everything
 * pulse_event_record_indirect carries: the caller passes how
 * PING_REQs it was asked to relay about the member had
 * resolved — forwarded, expired, dropped — the same three
 * counts JSON reports per member (1.12.0), or -1 for all
 * three when nobody asked it to relay about the member, it
 * is self, or it had already left the table when the event
 * was recorded. The counters are frozen at the event: a
 * replayed DEAD event still shows how much relay load the
 * peer's silence had shed here by the death — the live table
 * only says what they are now, which for a GC'd peer is
 * nothing at all. */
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
                                  int64_t relay_dropped);

/* The same, carrying the seed-rejoin count at record time
 * (1.14.0) in addition to everything pulse_event_record_relay
 * carries: the caller passes how many re-JOINs it had sent the
 * member — a seed it has re-joined at least once, the same
 * per-seed count METRICS/JSON report in seed_rejoins_by_seed
 * (0.54.0) — or -1 for self, a member that is not a re-joined
 * seed, or a seed never re-joined. The count is frozen at the
 * event: a replayed JOINED for a late seed still shows how
 * many retries the merge took. */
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
                                  int64_t seed_rejoins);

/* Same as seed_rejoin plus full probe-rate history (1.24.0):
 * caller passes sampled [age_ms,rate] pairs oldest first, or
 * NULL/NULL/-1 when unsampled/self/gone. Frozen on EVENT and
 * persisted lines after phi_hist_list, before source/meta. */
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
                                  int64_t probe_rate_hist_list_count);

/* Same plus per-member refute latency (1.27.0), or -1s/NULL. */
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
                                  const int64_t *refute_hist);

/* Same plus per-member detect/suspect-dead histograms (1.28.0),
 * or NULLs. */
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
                                  const int64_t *suspect_dead_hist);

/* Same plus raw per-member phi histogram buckets (1.29.0), or NULL. */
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
                                  const int64_t *phi_hist_buckets);

/* Same plus raw per-member probe-rate histogram buckets
 * (1.30.0), or NULL. */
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
                                  const int64_t *probe_rate_hist_buckets);

/* Same plus the seed-rejoin failure streak (1.47.0), or -1
 * when the member is not a re-joined seed. */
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
                                  int64_t seed_rejoin_failures);

/* Same plus the seed-rejoin backoff delay (1.48.0), or -1
 * when the member is not a re-joined seed. */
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
                                  int64_t seed_rejoin_backoff_ms);

/* Same plus the seed last-rejoin time (1.49.0), unix ms, or -1
 * when the member is not a re-joined seed. */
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
                                  int64_t seed_last_rejoin_ms);

/* Same plus the seed last-rejoin age (1.52.0), ms at record
 * time, or -1 when the member is not a re-joined seed. */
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
                                  int64_t seed_last_rejoin_age_ms);

/* Same plus the seed-rejoin next-due time (1.54.0), wall-clock
 * unix ms at record time (0 when no retry is pending), or -1
 * when the member is not a re-joined seed. */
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
                                  int64_t seed_rejoin_next_due_ms);

/* Same plus the pending seed-retry count (1.71.0), the
 * cluster-wide count at record time (0 when nothing is
 * pending), or -1 when the caller has no count to freeze. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the seed-rejoin next-due-in countdown
 * (1.72.0), ms remaining until the member seed's next
 * re-JOIN at record time (clamped to 0 past the
 * deadline), or -1 when no retry was pending / the
 * caller has no countdown to freeze; the pending
 * count (1.71.0) still rides last. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the effective phi threshold (1.73.0), the
 * adaptive bar the member was judged against at record
 * time, or -1 when not adapting / self / gone; the
 * pending count (1.71.0) still rides last. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the effective-threshold history summary
 * (1.80.0): latest/max/samples of the sampled adaptive
 * bars and their raw buckets, or -1/-1/-1/NULL when not
 * adapting / unsampled / self / gone; the pending count
 * (1.71.0) still rides last. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the effective-threshold history list
 * (1.81.0): the sampled [age_ms, bar] pairs oldest
 * first, or NULL/NULL/-1 when not adapting / unsampled /
 * self / gone; the pending count (1.71.0) still rides
 * last. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the envelope-headroom history summary
 * (1.84.0): latest/min/samples of the sampled envelope
 * headrooms and their raw buckets, or -1/-1/-1/NULL when
 * not adapting / unsampled / self / gone; the pending
 * count (1.71.0) still rides last. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the envelope-headroom history list
 * (1.85.0): the sampled [age_ms, headroom] pairs oldest
 * first, or NULL/NULL/-1 when not adapting / unsampled /
 * self / gone; the pending count (1.71.0) still rides
 * last. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the time at margin (1.88.0): margin
 * samples and their share of the sampled window, or
 * -1/-1 when not adapting / unsampled / self / gone;
 * the pending count (1.71.0) still rides last. */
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
                                  int64_t seed_rejoin_pending);

/* Same plus the cluster time at margin (1.91.0):
 * sampled members, margin samples, samples and share
 * aggregated cluster-wide, or -1 in every field when
 * not adapting; rides every event while adapting
 * (all-zero before any sample), the pending count
 * (1.71.0) still last. */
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
                                  int64_t seed_rejoin_pending);


/* Write every event the ring currently holds, in sequence order,
 * to path (one "<seq> <TYPE> <id> <incarnation> <unix_ts>" line per
 * event, with a trailing " phi=<value>" on a phi-mode SUSPECTED
 * event — 0.60.0 — and a trailing " last_seen_ms=<ms>" on an event
 * whose member was heard from — 0.61.0, after the phi field when
 * both are present — and a trailing
 * " probes_sent=<n> probes_answered=<n>" on an event whose member
 * was probed — 0.67.0, after the last_seen_ms field when it is
 * present — and a trailing " probe_rate=<value>" on a LOWRATE
 * event — 0.68.0, or a RATEOK event — 0.69.0, after the probe counts
 * when they are present — and a trailing " suspect_ms=<ms>" on a
 * REVIVED event for a peer that was SUSPECT — 0.70.0, after the
 * probe rate when it is present — and a trailing
 * " rtt_mean_ms=<ms>" on a SLOW event — 0.73.0, or a SLOWOK event,
 * after the suspicion duration when it is present — and a trailing
 * " flaps_10m=<n> flap_count=<n>" on an event whose member had
 * flapped at least once — 0.76.0 for a FLAPRATE event, 0.79.0
 * for a FLAP event, every event since 0.93.0, after the mean
 * probe RTT when it is present — and a trailing
 * " traffic_sent=<n> traffic_recv=<n>" on an event whose member
 * had exchanged gossip traffic with this node — 0.87.0, after
 * the flap_count when it is present — and a trailing
 * " rtt_hist=[a,b,c,d,e]" on an event whose member had answered
 * a probe — 0.88.0, after the traffic totals when they are
 * present — and a trailing
 * " probe_rate_hist=<latest> <min> <samples>" on an event whose
 * member had at least one sampled probe rate — 0.88.0, after
 * the rtt_hist when it is present — and a trailing
 * " last_gossip_ms=<ms>" on an event whose member was heard
 * gossiping from — 0.89.0 for a STALL or STALLOK event, every
 * event since 0.91.0, after the probe_rate_hist when it is
 * present — and a trailing " rtt_ms=<ms> rtt_max_ms=<ms>" on
 * an event whose member answered a probe — 0.92.0, after the
 * last_gossip_ms when it is present: the last and worst probe
 * RTT at record time, the same values JSON reports as
 * "rtt_ms" / "rtt_max_ms" — and a trailing
 * " detect_ms=<ms> suspect_dead_ms=<ms>" on an event whose
 * member has a locally measured detection latency or a locally
 * swept death — 0.94.0, after the rtt_max_ms when it is
 * present: the last detection latency and the last
 * suspect-to-dead duration at record time, the same values
 * JSON reports as "detect_ms" / "suspect_dead_ms" — and a
 * trailing " phi_hist=<latest> <max> <samples>" on an event
 * whose member has a sampled phi history — 0.95.0, after the
 * suspect_dead_ms when it is present: the latest and maximum
 * sampled phi and how many samples the window holds at record
 * time, the same summary METRICS reports as a PHIHIST line —
 * and trailing
 * " traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]"
 * on an event whose member had exchanged gossip traffic with
 * this node — 0.96.0, after the phi_hist when it is present:
 * how many messages of each kind this node had sent the member
 * and how many it had received from it at record time, the same
 * per-kind counts JSON reports as the "traffic" object — and a
 * trailing " phi_hist_list=[[age,phi],[age,phi],...]" on an
 * event whose member has a sampled phi history — 0.97.0, after
 * the traffic_recv_kinds when it is present: the member's whole
 * 16-sample phi history at record time, the same [age_ms, phi]
 * pairs JSON reports as "phi_history", oldest first),
 * and trailing
 * " detect_mean_ms=<ms> detect_max_ms=<ms> detect_samples=<n>"
 * on an event whose member has at least one locally measured
 * suspicion — 0.98.0, after the suspect_dead_ms when it is
 * present: the mean and worst detection latency and how many
 * suspicions the mean is over at record time, the same values
 * JSON reports as "detect_mean_ms" / "detect_max_ms" /
 * "detect_samples" — and trailing
 * " suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
 * suspect_dead_samples=<n>" on an event whose member has at
 * least one locally swept death — 0.98.0, after the
 * detect_samples when it is present: the mean and worst
 * suspect-to-dead duration and how many deaths the mean is
 * over at record time, the same values JSON reports as
 * "suspect_dead_mean_ms" / "suspect_dead_max_ms" /
 * "suspect_dead_samples" — and trailing " source=<word>" on an
 * event whose member is still in the table when the event is
 * recorded — 0.99.0, after the phi_hist_list when it is
 * present: where this node learned the member from ("self",
 * "seed", "peer-file" or "discovered"), the same provenance
 * JSON reports as "source" — and trailing
 * " meta=<k=v,k=v>" on an event whose member carries at least
 * one annotation — 0.99.0, after the source when it is present:
 * the member's annotations, the same pairs JSON reports as the
 * "meta" object — and trailing
 * " indirect_requested=<n> indirect_answered=<n>
 * indirect_unanswered=<n> indirect_relayless=<n>" on an event
 * whose member has any indirect-probe count — 1.11.0, after the
 * meta when it is present: the per-member indirect counters at
 * record time, the same four counts JSON reports per member —
 * and trailing " relay_forwarded=<n> relay_expired=<n>
 * relay_dropped=<n>" on an event whose member has any relay
 * count — 1.13.0, after the indirect counters when they are
 * present: the per-member relay counters at record time, the
 * same three counts JSON reports per member — and trailing
 * " seed_rejoins=<n>" on an event whose member is a seed this
 * node has re-joined — 1.14.0, after the relay counters when
 * they are present: the per-seed re-JOIN count at record
 * time, the same count seed_rejoins_by_seed reports — and
 * trailing " seed_rejoin_failures=<n>" under the same gate —
 * 1.47.0, after seed_rejoins: the seed's consecutive
 * unanswered re-JOIN streak at record time, the same streak
 * the per-seed failures breakdown reports (0 once the seed
 * answered) — and trailing " seed_rejoin_backoff_ms=<n>"
 * under the same gate — 1.48.0, after seed_rejoin_failures:
 * the delay in ms before the next re-JOIN to the seed at
 * record time, the same jittered delay the per-seed backoff
 * breakdown reports (0 once the seed answered) — and
 * trailing " seed_last_rejoin_ms=<n>" under the same gate —
 * 1.49.0, after seed_rejoin_backoff_ms: the wall-clock
 * unix-ms time of the most recent re-JOIN to the seed at
 * record time, the same time the per-seed last-rejoin
 * breakdown reports (kept, not reset, once the seed
 * answered) — and trailing " seed_last_rejoin_age_ms=<n>"
 * under the same gate — 1.52.0, after seed_last_rejoin_ms:
 * the age in ms of that most recent re-JOIN at record
 * time, the same age the per-seed age breakdown reports
 * (kept ageing, not reset, once the seed answered) —
 * and trailing " seed_rejoin_next_due_ms=<n>" under the
 * same gate — 1.54.0, after seed_last_rejoin_age_ms:
 * when the next re-JOIN was due (0 once the seed
 * answered) — and trailing
 * " seed_rejoin_next_due_in_ms=<n>" only while a retry
 * was pending — 1.72.0, after seed_rejoin_next_due_ms:
 * how long remained until that deadline at record time,
 * clamped to 0 past it, absent for a healed seed —
 * and trailing " seed_rejoin_pending=<n>" on every event
 * the node recorded — 1.71.0, after
 * seed_rejoin_next_due_in_ms / seed_rejoin_next_due_ms
 * when present: the
 * cluster-wide pending seed-retry count at record time,
 * the same count seed_rejoin_pending reports (0 when
 * nothing was pending, self included),
 * atomically via a tmp file + rename, so a crash
 * mid-write never leaves a half-written file. Returns the number
 * of events written, or -1 if the file could not be written. Used
 * to compact the persisted log on startup and on clean shutdown
 * (0.38.0). */
int pulse_event_log_save(pulse_event_log_t *log, const char *path);

/* Load events from path into the ring, in file order, restoring
 * their sequence numbers: a restarted node continues from the last
 * recorded sequence instead of starting at 1. Only the last <cap>
 * events survive (the ring drops older ones as usual), and the
 * next sequence is one past the last loaded event. Returns the
 * number of events loaded, 0 when there is no file, or -1 if the
 * file exists but could not be read at all. Malformed lines are
 * skipped, never fatal (0.38.0). A line without the trailing
 * " phi=<value>" — written before 0.60.0, or any event with no phi
 * measured — loads with phi -1, so an old log still loads, and a
 * line without the trailing " last_seen_ms=<ms>" — written before
 * 0.61.0, or any event whose member was never heard from — loads
 * with last_seen_ms -1; a line without the trailing
 * " probes_sent=<n> probes_answered=<n>" — written before 0.67.0,
 * or any event whose member was never probed — loads with both
 * counts -1; a line without the trailing " probe_rate=<value>"
 * — written before 0.68.0, or any event that is not a LOWRATE
 * or RATEOK event — loads with probe_rate -1; a line without the
 * trailing " suspect_ms=<ms>" — written before 0.70.0, or any
 * event that is not a REVIVED for a peer that was SUSPECT —
 * loads with suspect_ms -1; a line without the trailing
 * " rtt_mean_ms=<ms>" — written before 0.73.0, or before
 * 0.92.0 for an event that is not a SLOW or SLOWOK event, or
 * any event whose member never answered a probe — loads with
 * rtt_mean_ms -1; a line without the trailing " flaps_10m=<n>"
 * or " flap_count=<n>" — written before 0.76.0, or before
 * 0.93.0 for an event that is not a FLAPRATE, FLAPOK or FLAP
 * event, or any event whose member never flapped — loads with
 * both -1; a line without
 * the trailing " traffic_sent=<n> traffic_recv=<n>" — written
 * before 0.87.0, or any event whose member never exchanged
 * gossip traffic with this node — loads with both totals -1; a
 * line without the trailing " rtt_hist=[a,b,c,d,e]" — written
 * before 0.88.0, or any event whose member never answered a
 * probe — loads with all five buckets -1; a line without the
 * trailing " probe_rate_hist=<latest> <min> <samples>" —
 * written before 0.88.0, or any event whose member was never
 * probed — loads with latest, minimum and samples all -1; a line
 * without the trailing " last_gossip_ms=<ms>" — written before
 * 0.89.0, or before 0.91.0 for an event that is not a STALL or
 * STALLOK event, or any event whose member was never heard
 * gossiping from — loads with last_gossip_ms -1; a line without
 * the trailing " rtt_ms=<ms> rtt_max_ms=<ms>" — written before
 * 0.92.0, or any event whose member never answered a probe —
 * loads with both -1; the
 * trailing fields are
 * parsed independently, so any of them may be present without
 * the others. A line without the trailing
 * " detect_ms=<ms> suspect_dead_ms=<ms>" — written before
 * 0.94.0, or any event whose member has no locally measured
 * detection latency or locally swept death — loads with both
 * -1; the two are parsed independently too, so a line may
 * carry a detect_ms with no suspect_dead_ms (a peer suspected
 * but not yet swept dead) or the reverse. A line without the
 * trailing " phi_hist=<latest> <max> <samples>" — written
 * before 0.95.0, or any event whose member has no sampled phi
 * history — loads with latest, maximum and samples all -1. A
 * line without the trailing
 * " traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]"
 * — written before 0.96.0, or any event whose member never
 * exchanged gossip traffic with this node — loads with all
 * twelve counts -1. A line without the trailing
 * " phi_hist_list=[[age,phi],[age,phi],...]" — written before
 * 0.97.0, or any event whose member has no sampled phi history
 * — loads with the count -1 and every slot -1. A line without
 * the trailing
 * " detect_mean_ms=<ms> detect_max_ms=<ms> detect_samples=<n>"
 * — written before 0.98.0, or any event whose member has no
 * locally measured suspicion — loads with mean, maximum and
 * samples all -1; a line without the trailing
 * " suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
 * suspect_dead_samples=<n>" — written before 0.98.0, or any
 * event whose member has no locally swept death — loads with
 * mean, maximum and samples all -1; the two triples are parsed
 * independently, so a line may carry a detect triple with no
 * suspect-dead triple, like the last values. A line without the
 * trailing " source=<word>" — written before 0.99.0, or any
 * event whose member had already left the table when the event
 * was recorded — loads with an empty source, and a line without
 * the trailing " meta=<k=v,k=v>" — written before 0.99.0, or
 * any event whose member carries no annotations — loads with
 * meta_count -1; the two are parsed independently, so a line
 * may carry a source with no meta, and a source word outside
 * the four the node knows ("self", "seed", "peer-file",
 * "discovered") loads as no source at all, never a value a
 * consumer cannot interpret. A line without the trailing
 * indirect counters — written before 1.11.0, or any event whose
 * member was never escalated about — loads with all four -1;
 * the meta value stops before them, so a line carrying both
 * still parses its annotations whole. A line without the
 * trailing relay counters — written before 1.13.0, or any
 * event whose member nobody asked this node to relay about —
 * loads with all three -1; the meta value stops before them
 * too, so a line carrying meta and relay counters with no
 * indirect quad still parses its annotations whole. A line
 * without the trailing seed-rejoin count — written before
 * 1.14.0, or any event whose member is not a re-joined seed —
 * loads with it -1; the meta value stops before it too. A line
 * without the trailing seed-rejoin failure streak — written
 * before 1.47.0, or any event whose member is not a re-joined
 * seed — loads with it -1; the meta value stops before it
 * too. A line without the trailing seed-rejoin backoff —
 * written before 1.48.0, or any event whose member is not a
 * re-joined seed — loads with it -1; the meta value stops
 * before it too. A line without the trailing seed
 * last-rejoin time — written before 1.49.0, or any event
 * whose member is not a re-joined seed — loads with it
 * -1; the meta value stops before it too. A line without
 * the trailing seed last-rejoin age — written before
 * 1.52.0, or any event whose member is not a re-joined
 * seed — loads with it -1; the meta value stops before
 * it too. */
int pulse_event_log_load(pulse_event_log_t *log, const char *path);

/* The latest sequence number recorded so far (0 when the log is
 * empty): a WATCH with no argument starts live from here. */
uint64_t pulse_event_latest_seq(pulse_event_log_t *log);

/* The oldest sequence number still held in the ring (0 when the log
 * is empty): a WATCH FROM <seq> below this one has been evicted and
 * can only replay from here, with a gap signalled. */
uint64_t pulse_event_oldest_seq(pulse_event_log_t *log);

/* The earliest event with seq > after_seq. Returns 1 with *out
 * filled, 0 when no such event arrived within timeout_ms, and -1
 * when the event after after_seq has already scrolled out of the
 * ring — the caller fell too far behind and must resync (re-read
 * the snapshot) instead of trusting the stream. A future after_seq
 * (nothing recorded that far yet) just waits for the next event. */
int pulse_event_wait(pulse_event_log_t *log, uint64_t after_seq,
                     pulse_event_t *out, int timeout_ms);

#endif
