#ifndef PULSE_MEMBER_H
#define PULSE_MEMBER_H

#include <netinet/in.h>
#include <stdint.h>

#include "phi.h"

#define PULSE_MAX_MEMBERS 64
#define PULSE_ID_LEN 64
#define PULSE_MAX_TOMBSTONES 16

/* Recent-probe window (0.68.0): how many of the last direct
 * probes to a peer make up its recent success rate, and how many
 * of them must be in the window before the rate is judged at all.
 * Five is enough to separate "one probe missed" from "answering
 * one in five" without waiting for the whole window to fill. */
#define PULSE_PROBE_WINDOW 20
#define PULSE_PROBE_WINDOW_MIN 5

/* Per-member probe-rate history (0.71.0): how many of the last
 * sampled windowed probe success rates to keep per peer — the
 * same 16-sample ring phi_history uses, so a JSON consumer can
 * see a peer's rate fall over time instead of only its live
 * value. */

#define PULSE_PROBE_RATE_HISTORY 16

/* Per-member effective-threshold history (1.78.0): how many of
 * the last sampled adaptive bars (phi_threshold_effective) to
 * keep per peer — the same 16-sample ring phi_history and the
 * probe-rate history use, so a JSON consumer can see a peer's
 * bar climb as its healthy envelope is learned and decay back
 * toward the floor, instead of only its live value. */
#define PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY 16

/* Per-member envelope-headroom history (1.82.0): how many of
 * the last sampled envelope headrooms (effective bar minus
 * healthy envelope) to keep per peer — the same 16-sample
 * ring the effective-threshold history uses, sampled beside
 * the bar, so a JSON consumer can see how much spare each
 * sampled bar was judged with (the envelope itself rides on
 * no surface, so it cannot be derived from the bar list). */
#define PULSE_PHI_ENVELOPE_HEADROOM_HISTORY 16

/* Per-member probe-RTT histogram (0.83.0): bucket bounds for the
 * per-member probe-RTT histogram in PROMETHEUS — the same five
 * buckets as the global probe-RTT histogram: <1, 1-4, 5-9, 10-49,
 * >=50 ms, so the per-member shape reads against the same scale
 * as the node-wide one. The bounds match PULSE_RTT_HIST_BOUNDS
 * in metrics.h; they live here too because member.h cannot
 * include metrics.h (metrics.h includes member.h). The last
 * bucket is +Inf, so the total bucket count is NBOUNDS + 1. */
#define PULSE_MEMBER_RTT_HIST_BOUNDS { 1, 5, 10, 50 }
#define PULSE_MEMBER_RTT_HIST_NBOUNDS 4
#define PULSE_MEMBER_RTT_HIST_BUCKETS 5

/* Cluster RTT-mean histogram (1.36.0): bucket bounds for the
 * distribution of current per-member mean RTTs. The first four
 * bounds match the probe-RTT sample scale above, with a 100 ms
 * bound added -- the default ack timeout, so a mean past it is
 * averaging answers that arrive too late for the direct probe --
 * giving six buckets: <=1, (1,5], (5,10], (10,50], (50,100],
 * >100 ms. Unlike the sample histogram (a 1 ms sample lands in
 * 1-4), a mean exactly at a bound lands in that bound's bucket,
 * the Prometheus le rule the other cluster histograms use. */
#define PULSE_RTT_MEAN_HIST_BOUNDS { 1, 5, 10, 50, 100 }
#define PULSE_RTT_MEAN_HIST_NBOUNDS 5
#define PULSE_RTT_MEAN_HIST_BUCKETS 6

/* Cluster effective-threshold histogram (1.76.0): bucket bounds
 * for the distribution of current per-member adaptive bars
 * (phi_threshold_effective). Six buckets: <=2, (2,4], (4,6],
 * (6,8], (8,10], >10 -- 8 is the default configured floor, so
 * an unadapted peer at the default lands in (6,8], a peer whose
 * healthy envelope lifted its bar (envelope below the floor,
 * plus the 2.0 margin) lands in (8,10], and >10 means a floor
 * configured above the default; the 2/4/6 bounds split the
 * low floors a LAN deployment might configure. A bar exactly
 * at a bound lands in that bound's bucket, the Prometheus le
 * rule the other cluster histograms use. */
#define PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BOUNDS { 2.0, 4.0, 6.0, 8.0, 10.0 }
#define PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS 5
#define PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS 6

/* Cluster envelope-headroom histogram (1.77.0): bucket bounds
 * for the distribution of current per-member envelope headroom
 * (phi_threshold_effective minus the healthy envelope). The
 * headroom is never below the 2.0 adaptive margin -- a peer
 * whose envelope lifted its bar sits at exactly 2.0 -- so the
 * first bucket is that margin itself: <=2 (envelope-driven,
 * judged at the margin above its own peak), (2,3], (3,4],
 * (4,6], (6,8], >8 (floor-driven with the envelope far
 * below the floor; a peer with no envelope yet reads the
 * floor itself, 8 at the default, in (6,8], and >8 needs a
 * floor configured above the default). A headroom exactly at
 * a bound lands in that bound's bucket, the Prometheus le
 * rule the other cluster histograms use. */
#define PULSE_PHI_ENVELOPE_HEADROOM_HIST_BOUNDS { 2.0, 3.0, 4.0, 6.0, 8.0 }
#define PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS 5
#define PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS 6

/* Cluster flap-count histogram (1.37.0): bucket bounds for the
 * distribution of current per-member lifetime flap counts.
 * Six buckets: <=0 (never flapped), (0,1] (once), (1,3],
 * (3,5], (5,10], >10 (chronic) -- a count exactly at a bound
 * lands in that bound's bucket, the Prometheus le rule the
 * other cluster histograms use. Unlike the sampled/age
 * histograms, 0 is a real value here (flap_count is always a
 * number, never null), so never-flapped members are counted,
 * not excluded. */
#define PULSE_FLAP_COUNT_HIST_BOUNDS { 0, 1, 3, 5, 10 }
#define PULSE_FLAP_COUNT_HIST_NBOUNDS 5
#define PULSE_FLAP_COUNT_HIST_BUCKETS 6

/* Cluster flaps-10m histogram (1.38.0): bucket bounds for the
 * distribution of current per-member recent flap counts
 * (flaps completed in the last 10 minutes). Same bounds as
 * the lifetime flap-count histogram above, so the two shapes
 * read on one scale and a member's recent bucket never sits
 * right of its lifetime bucket: <=0 (quiet right now), (0,1],
 * (1,3], (3,5], (5,10], >10 (the recent count saturates at
 * the 16-slot ring, so >10 is reachable but capped). 0 is a
 * real value here too (flaps_10m is always a number), so
 * quiet members are counted, not excluded. */
#define PULSE_FLAPS_10M_HIST_BOUNDS { 0, 1, 3, 5, 10 }
#define PULSE_FLAPS_10M_HIST_NBOUNDS 5
#define PULSE_FLAPS_10M_HIST_BUCKETS 6

/* Cluster traffic-totals histograms (1.39.0): bucket bounds
 * for the distributions of current per-member lifetime gossip
 * traffic totals, sent and received separately on one scale.
 * Lifetime message counts span orders of magnitude -- a peer
 * never exchanged with, one just joined, an established peer,
 * a long-lived one -- so the bounds are decades: <=0 (never
 * exchanged in that direction), (0,10], (10,100], (100,1000],
 * (1000,10000], >10000. 0 is a real value here (the totals are
 * always numbers), so silent members are counted, not
 * excluded; reading sent against received is the point -- a
 * peer climbing the sent shape while sitting at <=0 received
 * is being talked to and never answering. */
#define PULSE_TRAFFIC_HIST_BOUNDS { 0, 10, 100, 1000, 10000 }
#define PULSE_TRAFFIC_HIST_NBOUNDS 5
#define PULSE_TRAFFIC_HIST_BUCKETS 6

/* Cluster probe-counts histograms (1.40.0): bucket bounds for
 * the distributions of current per-member lifetime direct-probe
 * counts, sent and answered separately on one scale. Same decade
 * bounds as the traffic totals above, so probe volume and gossip
 * volume read on one scale: <=0 (never probed / never answered),
 * (0,10], (10,100], (100,1000], (1000,10000], >10000. 0 is a
 * real value here (the counts are always numbers), so silent
 * members are counted, not excluded; reading sent against
 * answered is the point -- a peer climbing the sent shape while
 * sitting at <=0 answered is being probed and never answering,
 * and answered never sits right of sent for the same member. */
#define PULSE_PROBE_COUNT_HIST_BOUNDS { 0, 10, 100, 1000, 10000 }
#define PULSE_PROBE_COUNT_HIST_NBOUNDS 5
#define PULSE_PROBE_COUNT_HIST_BUCKETS 6

/* Cluster indirect-probe-counts histograms (1.41.0): bucket
 * bounds for the distributions of current per-member lifetime
 * indirect-probe counts -- requested, answered, unanswered and
 * relayless (the 1.10.0 requester-side ledger) separately on
 * one scale. Same decade bounds as the probe counts above, so
 * direct-probe volume and escalation volume read on one scale:
 * <=0 (never escalated about / never resolved that way),
 * (0,10], (10,100], (100,1000], (1000,10000], >10000. 0 is a
 * real value here (the counts are always numbers), so quiet
 * members are counted, not excluded; reading the four shapes
 * against each other is the point -- a peer climbing the
 * requested shape while sitting at <=0 answered is being
 * escalated about and never coming back, and one climbing
 * relayless alone is expiring with nobody to ask. Requested
 * counts PING_REQs sent (one per relay asked) while the other
 * three count resolved escalations, so requested can sit
 * right of the other three for the same member. */
#define PULSE_INDIRECT_COUNT_HIST_BOUNDS { 0, 10, 100, 1000, 10000 }
#define PULSE_INDIRECT_COUNT_HIST_NBOUNDS 5
#define PULSE_INDIRECT_COUNT_HIST_BUCKETS 6
#define PULSE_INDIRECT_COUNT_HIST_KINDS 4

/* Cluster relay-counts histograms (1.42.0): bucket bounds for
 * the distributions of current per-member lifetime relay
 * counts -- forwarded, expired and dropped (the 1.12.0
 * relay-side ledger) separately on one scale. Same decade
 * bounds as the indirect counts above, so requester-side
 * escalation volume and relay-side load read on one scale:
 * <=0 (nobody asked this node to relay about the peer / none
 * resolved that way), (0,10], (10,100], (100,1000],
 * (1000,10000], >10000. 0 is a real value here (the counts
 * are always numbers), so quiet members are counted, not
 * excluded; reading the three shapes against each other is
 * the point -- a peer climbing dropped while sitting at <=0
 * forwarded is the shed-load case, and one climbing expired
 * alone is a target that never answers its relayed probes.
 * Forwarded plus expired plus dropped is every PING_REQ
 * about the peer that resolved here. */
#define PULSE_RELAY_COUNT_HIST_BOUNDS { 0, 10, 100, 1000, 10000 }
#define PULSE_RELAY_COUNT_HIST_NBOUNDS 5
#define PULSE_RELAY_COUNT_HIST_BUCKETS 6
#define PULSE_RELAY_COUNT_HIST_KINDS 3

/* Per-member refute-latency histogram (1.27.0): same five buckets
 * as global refute_latency_ms (1.26.0), 100/250/500/1000 ms.
 * Bounds duplicated here because member.h cannot include metrics.h. */
#define PULSE_MEMBER_REFUTE_HIST_BOUNDS { 100, 250, 500, 1000 }
#define PULSE_MEMBER_REFUTE_HIST_NBOUNDS 4
#define PULSE_MEMBER_REFUTE_HIST_BUCKETS 5

/* Per-member detect / suspect-dead histograms (1.28.0): same five
 * buckets as the global detect_latency_ms / suspect_to_dead_ms and
 * per-member refute histograms, 100/250/500/1000 ms, so all three
 * per-member latency shapes read on one scale. */
#define PULSE_MEMBER_DETECT_HIST_BOUNDS { 100, 250, 500, 1000 }
#define PULSE_MEMBER_DETECT_HIST_NBOUNDS 4
#define PULSE_MEMBER_DETECT_HIST_BUCKETS 5
#define PULSE_MEMBER_SUSPECT_DEAD_HIST_BOUNDS { 100, 250, 500, 1000 }
#define PULSE_MEMBER_SUSPECT_DEAD_HIST_NBOUNDS 4
#define PULSE_MEMBER_SUSPECT_DEAD_HIST_BUCKETS 5

/* Flap counter (0.75.0): how many completed flap cycles to keep
 * timestamps for per peer — the same 16-slot ring the histories
 * use — and how far back the recent-flap count looks. A flap is
 * one completed ALIVE -> SUSPECT -> ALIVE cycle (a refuted
 * suspicion) or ALIVE -> SUSPECT -> DEAD (the peer died after
 * being suspected). Ten minutes is the recent window: long
 * enough to catch a peer flapping every minute or two, short
 * enough that a flap from an hour ago stops counting as "right
 * now". The ring caps the recent count at 16: a peer flapping
 * more than 16 times in 10 minutes still reads 16 recent, while
 * the lifetime count keeps growing. */

#define PULSE_FLAP_HISTORY 16
#define PULSE_FLAP_WINDOW_MS (10 * 60 * 1000)

/* Gossip traffic counters (0.80.0): the message kinds counted
 * per member, in wire order — the same order as gmsg_type_t in
 * gossip.h minus GMSG_UNKNOWN, so node.c maps a parsed message
 * to its kind with a switch, not by assuming the orders stay in
 * step. */
#define PULSE_TRAFFIC_KINDS 6
/* Per-member indirect-probe counters (1.10.0): the four
 * requester-side indirect counters (1.6.0-1.9.0) broken down by
 * the target member the escalation was about, in ledger order —
 * PING_REQs sent for it, escalations answered after escalation,
 * escalations that expired unanswered with a relay, and
 * escalations that expired with no relay to ask. */
typedef enum {
    PULSE_INDIRECT_REQUESTED = 0,
    PULSE_INDIRECT_ANSWERED = 1,
    PULSE_INDIRECT_UNANSWERED = 2,
    PULSE_INDIRECT_RELAYLESS = 3,
    /* Relay-side kinds (1.12.0): this node as the relay, split
     * by the target member the relayed probe was about. */
    PULSE_RELAY_FORWARDED = 4,
    PULSE_RELAY_EXPIRED = 5,
    PULSE_RELAY_DROPPED = 6
} pulse_indirect_kind_t;

typedef enum {
    PULSE_TRAFFIC_PING = 0,
    PULSE_TRAFFIC_ACK = 1,
    PULSE_TRAFFIC_PING_REQ = 2,
    PULSE_TRAFFIC_JOIN = 3,
    PULSE_TRAFFIC_GOSSIP = 4,
    PULSE_TRAFFIC_SYNC = 5
} pulse_traffic_kind_t;

/* Member metadata/annotations (0.20.0): a small set of key=value pairs
 * a node carries about itself — role=worker, zone=us-east-1,
 * version=1.2.3 — gossiped with its membership entry, shown in the
 * control plane, and persisted across restarts. At most
 * PULSE_MAX_META annotations per member, each "key=value" at most
 * PULSE_META_MAX_LEN chars long. Keys and values use only
 * [A-Za-z0-9._-]: no spaces, commas, semicolons, colons or '=' inside
 * a key or value, so an annotation survives the wire format (entries
 * are space-separated, meta pairs comma-separated after a ';') and
 * needs no escaping in JSON. */
#define PULSE_MAX_META 8
#define PULSE_META_KEY_LEN 32
#define PULSE_META_VAL_LEN 32
#define PULSE_META_MAX_LEN 64 /* "key=value" at most this long */

typedef struct {
    char key[PULSE_META_KEY_LEN + 1];
    char value[PULSE_META_VAL_LEN + 1];
} meta_kv_t;

typedef enum {
    MEMBER_ALIVE = 0,
    MEMBER_SUSPECT = 1,
    MEMBER_DEAD = 2
} member_state_t;

typedef struct {
    char id[PULSE_ID_LEN]; /* "host:port" */
    uint32_t incarnation;  /* incarnation the member had when removed */
    int64_t removed_ms;    /* monotonic ms when the tombstone was recorded */
    /* Table version at which this tombstone was recorded: a digest to a
     * peer that already knows everything up to version V only carries
     * tombstones with changed_version > V. See member_table_t.version. */
    uint64_t changed_version;
} tombstone_t;

typedef struct {
    char id[PULSE_ID_LEN]; /* "host:port", IPv6 hosts bracketed: "[::1]:port" */
    struct sockaddr_storage addr;
    uint32_t incarnation;
    member_state_t state;
    int64_t last_seen_ms;   /* monotonic ms of last direct contact */
    /* Monotonic ms of the last GOSSIP, SYNC or JOIN datagram
     * received from this peer (0.89.0): the last time this node
     * heard the peer gossip, as opposed to last_seen_ms, which
     * moves on any direct contact — a probe ACK included. A peer
     * that answers probes but stops gossiping keeps a fresh
     * last_seen_ms and a stale last_gossip_ms, which is exactly
     * what the gossip-stall warning watches. 0 until the first
     * such datagram arrives: a peer never heard gossiping from
     * has no gossip age, never a fabricated zero. Local
     * measurement only — never gossiped, never persisted, and
     * not a table-version change, like last_seen_ms. */
    int64_t last_gossip_ms;
    int64_t state_since_ms; /* when the current state started */
    /* Table version at which this entry last changed (added, or a new
     * incarnation or state): a digest to a peer that already knows
     * everything up to version V only carries entries with
     * changed_version > V. See member_table_t.version. */
    uint64_t changed_version;
    /* Phi-accrual history for this peer: fed by every direct contact
     * (member_mark_alive). Gossip about a peer is not a heartbeat —
     * only a packet from the peer itself proves it is alive. */
    phi_accrual_t phi;
    /* Probe round-trip time for this peer (0.21.0): the last measured
     * direct-probe PING->ACK round trip in ms, and the running mean
     * over all answered probes. Local measurement only — never
     * gossiped, never persisted, and not a table-version change (like
     * last_seen_ms, it is not gossip content). rtt_ms is -1 until a
     * probe has been answered; self never probes itself, so self
     * stays -1. A peer answered only via an indirect probe still gets
     * a sample: the clock runs from our PING send to the ACK's
     * arrival, including the indirect leg, so it is an upper bound
     * on the direct RTT, not a direct measurement. */
    int64_t rtt_ms;
    int64_t rtt_sum_ms;
    int64_t rtt_samples;
    /* Worst probe round-trip time for this peer (0.64.0): the
     * largest single direct-probe PING->ACK round trip in ms over
     * all answered probes — the mean can hide one 60 ms probe
     * among sub-millisecond ones, the max cannot. -1 until a probe
     * has been answered, like rtt_ms. Local measurement only —
     * never gossiped, never persisted. */
    int64_t rtt_max_ms;
    /* Per-member probe-RTT histogram (0.83.0): the same five
     * buckets the global probe-RTT histogram uses (0.48.0) —
     * <1, 1-4, 5-9, 10-49, >=50 ms — but per peer, so a scraper
     * can see the shape of one peer's RTTs instead of only the
     * node-wide shape: the mean can hide one 60 ms probe among
     * sub-millisecond ones, and the max can hide that it was
     * the only slow one. Every answered probe buckets one
     * sample in member_note_rtt, with the same boundary rule as
     * the global histogram: a sample exactly at a bound lands
     * in the higher bucket. Local measurement only — never
     * gossiped, never persisted, and not a table-version change,
     * like the RTT itself. */
    int64_t rtt_hist[PULSE_MEMBER_RTT_HIST_BUCKETS];
    /* Per-member probe counts (0.66.0): how many direct probes
     * this node sent to the peer (probes_sent) and how many of
     * them were answered (probes_answered) — the probe success
     * rate, answered / sent. Sent counts only direct PINGs from
     * the probe cycle, the same probes the RTT samples come from;
     * an indirect probe (a PING this node sends because another
     * node asked it to with PING_REQ) is not counted — its ACK
     * goes back to the requester and adds no RTT sample here
     * either, so counting it as sent would drag the rate down
     * for a probe this node never judged. Answered increments
     * with the RTT sample, in member_note_rtt, so it always
     * equals rtt_samples: a probe that was never answered adds
     * to sent and to nothing else. A peer that never answers —
     * a seed that never came up — shows sent climbing with
     * answered stuck at 0, which is the point: the rate says
     * "probed, never answered" instead of "never probed". Local
     * measurement only — never gossiped, never persisted, and
     * not a table-version change, like the RTT itself. */
    int64_t probes_sent;
    int64_t probes_answered;
    /* Per-member indirect-probe counters (1.10.0): the global
     * requester-side ledger split by target — how many PING_REQs
     * this node sent asking relays to probe this peer
     * (indirect_requested, one per relay asked, so one escalation
     * to two relays counts two), how many escalations about this
     * peer were answered after escalation (indirect_answered),
     * how many expired unanswered with at least one relay picked
     * (indirect_unanswered), and how many expired with no relay
     * available to ask (indirect_relayless). Answered plus
     * unanswered plus relay-less is every resolved escalation
     * about this peer, and the four sum across members to the
     * global counters of the same names. A peer never escalated
     * about reads 0 on all four; self is never a target. Local
     * measurement only — never gossiped, never persisted, and not
     * a table-version change, like the probe counts. */
    int64_t indirect_requested;
    int64_t indirect_answered;
    int64_t indirect_unanswered;
    int64_t indirect_relayless;
    /* Per-member relay counters (1.12.0): the relay-side ledger
     * (indirect_forwarded 1.5.0, indirect_expired 1.3.0,
     * indirect_dropped 1.4.0) split by the target member the
     * relayed probe was about — how many relayed probes about
     * this peer this node forwarded an ACK for, how many expired
     * unanswered in its relay table, and how many PING_REQs about
     * it were dropped because all 32 relay slots were taken.
     * Forwarded plus expired plus dropped is every PING_REQ about
     * this peer that resolved here; the three sum across members
     * to the global counters of the corresponding names, modulo a
     * target GC'd (or never in the table) before its count landed.
     * A peer nobody asked this node to relay about reads 0 on all
     * three; self is never a relay target. Local measurement
     * only — never gossiped, never persisted, and not a
     * table-version change, like the indirect counters. */
    int64_t relay_forwarded;
    int64_t relay_expired;
    int64_t relay_dropped;
    /* Gossip traffic counters (0.80.0): how many messages of
     * each kind this node sent to the peer and received from it
     * — PING, ACK, PING_REQ, JOIN, GOSSIP, SYNC — the whole
     * gossip-protocol traffic with that peer, not just the direct
     * probes probes_sent/probes_answered count. Sent counts on
     * the attempt, like probes_sent: a failed send still went out
     * as far as this node knows. Received counts only messages
     * that passed the secret gate and parsed: a dropped or
     * malformed datagram is not traffic with the peer, it is
     * noise. A member that was never a peer here has no entry to
     * count against — a PING_REQ from a stranger this node never
     * heard of is the only message that can arrive from an
     * unknown sender, since PING/ACK/JOIN/GOSSIP/SYNC all add
     * the sender first — so that one recv is missed, not
     * invented. Local measurement only — never gossiped, never
     * persisted, and not a table-version change, like the probe
     * counts. */
    int64_t traffic_sent[PULSE_TRAFFIC_KINDS];
    int64_t traffic_recv[PULSE_TRAFFIC_KINDS];
    /* Per-member detection latency (0.81.0): how long detection
     * took for this peer, measured locally — the last, mean and
     * worst last-direct-contact -> SUSPECT latency (detect_*)
     * and SUSPECT -> DEAD duration (suspect_dead_*), with how
     * many samples each mean is over. The two halves are the
     * per-member split of the global detect_latency_ms and
     * suspect_to_dead_ms: detect is the time from the peer's
     * last direct contact to the suspicion this node raised
     * itself, suspect-dead is how long the peer then sat SUSPECT
     * before the sweep declared it DEAD. detect_* only ever
     * moves for a peer this node actually heard from — a peer
     * never heard from has no heartbeat gap to measure, so it
     * carries no detect sample, never a fabricated one, even
     * though the global detect_latency_ms counts that case with
     * the node's uptime as the latency. suspect_dead_* moves
     * whenever the local sweep declares the peer DEAD, including
     * a suspicion first learned from gossip: the sweep measures
     * from when this node marked it SUSPECT, the same rule the
     * global suspect_to_dead_ms uses. A suspicion or death
     * learned from gossip directly (the merge setting DEAD at
     * once) adds no sample to either, like the global latencies.
     * detect_last_ms / detect_max_ms and suspect_dead_last_ms /
     * suspect_dead_max_ms are -1 until the first sample lands,
     * like rtt_ms / rtt_max_ms; the sums and sample counts start
     * at 0. A DEAD member keeps its values until GC, like its
     * RTT and probe counts, so how long detection took stays
     * visible after the peer is gone. Local measurement only —
     * never gossiped, never persisted, and not a table-version
     * change, like the RTT itself. */
    int64_t detect_last_ms;
    int64_t detect_sum_ms;
    int64_t detect_samples;
    int64_t detect_max_ms;
    int64_t suspect_dead_last_ms;
    int64_t suspect_dead_sum_ms;
    int64_t suspect_dead_samples;
    int64_t suspect_dead_max_ms;
    /* Raw histogram buckets (1.28.0), summing to the matching
     * sample count; boundary samples land in the higher bucket. */
    int64_t detect_hist[PULSE_MEMBER_DETECT_HIST_BUCKETS];
    int64_t suspect_dead_hist[PULSE_MEMBER_SUSPECT_DEAD_HIST_BUCKETS];
    /* Per-member refute latency (1.27.0): last/mean/worst time this
     * peer sat SUSPECT before locally reviving, samples, and raw
     * histogram buckets — per-member split of global
     * refute_latency_ms. Only locally revived peers add a sample;
     * a refutation learned from gossip adds none, like the global.
     * last/max -1 until first sample. Local only, never gossiped
     * or persisted, not a table-version change. */
    int64_t refute_last_ms;
    int64_t refute_sum_ms;
    int64_t refute_samples;
    int64_t refute_max_ms;
    int64_t refute_hist[PULSE_MEMBER_REFUTE_HIST_BUCKETS];
    /* Recent-probe window (0.68.0): the outcomes of the last
     * PULSE_PROBE_WINDOW direct probes to this peer — the recent
     * probe success rate, answered / sent over the window,
     * instead of the lifetime rate probes_sent/probes_answered
     * gives. Each slot holds one probe's sequence number and
     * whether it was answered; a slot starts unanswered when
     * its probe goes out (member_note_probe_sent) and flips
     * when its ACK arrives (member_note_probe_answered, matched
     * by sequence number — probes to one peer overlap, so the
     * most recent unanswered slot would be the wrong one). A
     * probe whose ACK arrives after its slot slid out of the
     * window flips nothing: a very late ACK is not recent
     * evidence. The window is a ring: probe_window_head is the
     * next slot to write, probe_window_count how many slots are
     * filled (at most PULSE_PROBE_WINDOW). Local measurement
     * only — never gossiped, never persisted, and not a
     * table-version change, like the lifetime counts. */
    uint32_t probe_window_seq[PULSE_PROBE_WINDOW];
    int probe_window_answered[PULSE_PROBE_WINDOW];
    int probe_window_head;
    int probe_window_count;
    /* Probe-rate history (0.71.0): the last
     * PULSE_PROBE_RATE_HISTORY sampled windowed probe success
     * rates for this peer — the recent rate (answered / sent
     * over the last PULSE_PROBE_WINDOW direct probes) as it
     * stood at each probe cycle — as [[age_ms, rate], ...]
     * pairs in JSON, oldest first, age_ms the ms since this
     * node started. The ring mirrors phi's history: the
     * prober thread samples once per probe cycle, never a
     * control-plane read, so polling JSON never moves the
     * history it is reading. A sample is only taken while the
     * peer has at least one probe in its window — a peer never
     * probed has no rate to sample — and a DEAD peer's history
     * is frozen at the value it reached at suspicion, like
     * its phi history. Local measurement only — never
     * gossiped, never persisted, and not a table-version
     * change, like the window it samples. */
    double probe_rate_hist[PULSE_PROBE_RATE_HISTORY];
    int64_t probe_rate_hist_ms[PULSE_PROBE_RATE_HISTORY];
    int probe_rate_hist_count;
    int probe_rate_hist_head;
    /* Effective-threshold history (1.78.0): the last
     * PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY sampled adaptive
     * bars for this peer — phi_adaptive_threshold(floor,
     * healthy_max) as it stood at each probe cycle while the
     * peer was ALIVE — as [[age_ms, bar], ...] pairs in JSON,
     * oldest first, age_ms the ms since this node started.
     * The ring mirrors phi's history: the prober thread
     * samples once per probe cycle, never a control-plane
     * read, so polling JSON never moves the history it is
     * reading. Only sampled under --phi-adaptive (the bar
     * does not exist otherwise) and only while ALIVE: a
     * suspicion resets the envelope, so sampling SUSPECT or
     * DEAD would push the interesting lifted bar out of the
     * bounded ring with floor samples — the history freezes
     * at the bar the peer was last judged against while
     * alive, like its phi history freezes at suspicion.
     * Local measurement only — never gossiped, never
     * persisted, and not a table-version change, like the
     * envelope it samples. */
    double phi_threshold_effective_hist[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
    int64_t phi_threshold_effective_hist_ms[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
    int phi_threshold_effective_hist_count;
    int phi_threshold_effective_hist_head;
    /* Envelope-headroom history (1.82.0): the last
     * PULSE_PHI_ENVELOPE_HEADROOM_HISTORY sampled headrooms
     * for this peer — phi_adaptive_threshold(floor,
     * healthy_max) minus healthy_max as it stood at each
     * probe cycle while the peer was ALIVE, sampled beside
     * the bar above at the same instant — as
     * [[age_ms, headroom], ...] pairs in JSON, oldest
     * first. A sample at the 2.0 adaptive margin is an
     * envelope-driven bar; a sample reading the floor is a
     * peer with no envelope yet; between them the spare
     * shrinks as the envelope climbs toward the floor.
     * Same rules as the bar ring: prober-sampled once per
     * cycle under --phi-adaptive while ALIVE only, frozen
     * for SUSPECT/DEAD until GC (a suspicion resets the
     * envelope, so sampling on would push the interesting
     * margin samples out with floor readings), local
     * measurement only — never gossiped, never persisted,
     * and not a table-version change. */
    double phi_envelope_headroom_hist[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
    int64_t phi_envelope_headroom_hist_ms[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
    int phi_envelope_headroom_hist_count;
    int phi_envelope_headroom_hist_head;
    /* Flap counter (0.75.0): how many completed flap cycles
     * this peer has had — ALIVE -> SUSPECT -> ALIVE (a refuted
     * suspicion, the peer came back) or ALIVE -> SUSPECT -> DEAD
     * (the peer died after being suspected) — and when the last
     * 16 of them completed, as monotonic ms, so the recent count
     * can be read off the ring. flap_armed is 1 while a cycle is
     * in progress: the member entered SUSPECT from ALIVE on this
     * node. A member that arrives SUSPECT from gossip — never
     * ALIVE here — is never armed, so a later revival is not
     * counted: the cycle has to start on this node. A direct
     * ALIVE -> DEAD with no suspicion in between is not a flap
     * either: there was no cycle to complete. Local measurement
     * only — never gossiped, never persisted, and not a
     * table-version change, like the probe counts. */
    int64_t flap_count;
    int64_t flap_hist_ms[PULSE_FLAP_HISTORY];
    int flap_hist_count;
    int flap_hist_head;
    int flap_armed;
    /* Flap-rate warning (0.76.0): whether a FLAPRATE log line
     * and event have already been emitted for the current
     * flap-rate episode — an ALIVE peer whose flap count in
     * the last 10 minutes reached the configured threshold.
     * Set when the count first reaches the threshold, cleared
     * when it falls back below it, so a persistently flapping
     * peer warns once per episode instead of once per probe
     * cycle, and a peer that recovers and flaps again warns
     * again. Clearing the flag is the recovery: the probe
     * cycle logs a FLAPOK line and records a FLAPOK event for
     * the peer, so the episode ends in the log and on the WATCH
     * stream instead of silently. Like quiet_warned it is
     * NOT cleared on direct contact: the count only falls as
     * flaps age out of the 10-minute window, so clearing on
     * contact would re-fire almost at once for a peer still
     * flapping. A peer that goes SUSPECT while warned keeps
     * its flag until it revives to ALIVE, so its FLAPOK fires
     * only once the recovery stuck — the same rule as
     * quiet_warned. */
    int flap_rate_warned;
    /* Low-probe-rate warning (0.68.0): whether a LOWRATE log
     * line and event have already been emitted for the current
     * low-rate episode — an ALIVE peer whose windowed probe
     * success rate fell below the configured threshold. Set
     * when the rate first crosses below the threshold, cleared
     * when the rate recovers to the threshold or above, so a
     * persistently low peer warns once per episode instead of
     * once per probe cycle, and a peer that recovers and drops
     * again warns again. Clearing the flag is the recovery:
     * the probe cycle logs a RATEOK line and records a RATEOK
     * event for the peer (0.69.0), so the episode ends in the
     * log and on the WATCH stream instead of silently. Like
     * quiet_warned since 0.72.0 it is NOT cleared
     * on direct contact: one answered probe barely moves a
     * 20-probe window, so clearing on contact would re-fire
     * almost at once for a peer answering one probe in ten. */
    int low_rate_warned;
    /* Slow-peer warning (0.22.0): whether a SLOW log line has already
     * been emitted for the current slow episode — a peer whose mean
     * RTT is above the configured threshold. Set when the mean first
     * crosses the threshold, cleared when it drops back below, so a
     * persistently slow peer logs once per episode instead of once
     * per probe, and a peer that recovers and slows again warns
     * again. */
    int rtt_slow_warned;
    /* Quiet-peer warning (0.62.0): whether a QUIET log line and
     * event have already been emitted for the current quiet
     * episode — an ALIVE peer whose last-contact age crossed the
     * configured threshold. Set when the age first crosses the
     * threshold, cleared by the probe cycle when the peer is
     * heard from again — its age back at or below the threshold
     * (see node.c) — so a persistently quiet peer warns once
     * per episode instead of once per probe cycle, and a peer
     * that answers again and goes quiet again warns again.
     * Clearing the flag is the recovery: the probe cycle logs a
     * QUIETOK line and records a QUIETOK event for the peer
     * (0.72.0), so the episode ends in the log and on the WATCH
     * stream instead of silently — the mirror of RATEOK for the
     * low-probe-rate warning. Unlike low_rate_warned it is
     * cleared on contact age, not on a windowed rate: one
     * answered probe drops the age at once, so the recovery
     * fires on the next probe cycle after the peer answers. A
     * peer that goes SUSPECT while quiet keeps its flag until
     * it revives to ALIVE, so its QUIETOK fires only once the
     * recovery stuck. */
    int quiet_warned;
    /* Gossip-stall warning (0.89.0): whether a STALL log line
     * and event have already been emitted for the current
     * gossip-stall episode — an ALIVE peer whose last-gossip
     * age crossed the configured threshold. Set when the age
     * first crosses the threshold, cleared by the probe cycle
     * when gossip from the peer arrives again — its age back at
     * or below the threshold (see node.c) — so a persistently
     * stalled peer warns once per episode instead of once per
     * probe cycle, and a peer that gossips again and goes
     * silent again warns again. Clearing the flag is the
     * recovery: the probe cycle logs a STALLOK line and records
     * a STALLOK event for the peer, so the episode ends in the
     * log and on the WATCH stream instead of silently — the
     * mirror of QUIETOK for the quiet-peer warning. Like
     * quiet_warned it is cleared on contact age, not on a
     * windowed rate: one gossip datagram drops the age at
     * once, so the recovery fires on the next probe cycle
     * after the peer gossips again. A peer that goes SUSPECT
     * while stalled keeps its flag until it revives to ALIVE,
     * so its STALLOK fires only once the recovery stuck. */
    int gossip_stall_warned;
    /* Metadata the member carries about itself (role, zone, version,
     * ...): set at startup with --meta, changeable at runtime with
     * the control plane's META command, gossiped with the membership
     * entry, and persisted across restarts. meta_count 0 means the
     * member carries no annotations — which is also what an entry
     * learned from a node that predates annotations looks like, so a
     * merge never wipes stored annotations on the strength of an
     * entry that carries none (see member_merge_meta). */
    meta_kv_t meta[PULSE_MAX_META];
    int meta_count;
} member_t;

typedef struct {
    member_t members[PULSE_MAX_MEMBERS];
    int count;
    /* Membership-table version: bumped on every change to what gossip
     * would send (a member added, removed, or changing incarnation or
     * state; a tombstone recorded). Each entry records the version at
     * which it last changed, so a digest to a peer can carry only the
     * entries that changed since the version that peer last saw
     * (delta encoding, 0.16.0) instead of the whole table every round.
     * The version is local and monotonic; it is never sent on the wire
     * and never persists — a restarted node starts at 0 and its peers
     * fall back to a full SYNC, exactly as for a peer never seen. */
    uint64_t version;
    /* Tombstones: members garbage-collected while DEAD. Gossip about a
     * tombstoned id at an incarnation <= the recorded one is ignored, so
     * a peer that still holds the DEAD entry cannot resurrect it here.
     * A higher incarnation clears the tombstone (the member rejoined).
     * Tombstones expire after their retention so the table stays bounded;
     * by then every peer has had time to GC the entry itself. */
    tombstone_t tombstones[PULSE_MAX_TOMBSTONES];
    int tombstone_count;
} member_table_t;

int64_t pulse_now_ms(void);
void member_table_init(member_table_t *t);
/* Mark one entry as changed at the current table version: the entry's
 * gossip content changed outside the member_* mutation functions (the
 * refutation path in node.c bumps our own incarnation directly, and
 * the graceful-leave announcement marks our own entry DEAD on a
 * throwaway copy). Bumps the table version and stamps the entry. */
void member_note_changed(member_table_t *t, member_t *m);
/* How many entries (members plus tombstones) changed after
 * since_version: the size of the delta a digest to a peer at that
 * version would carry. The caller uses it to decide between a delta
 * digest and a full SYNC. */
int member_changed_count(const member_table_t *t, uint64_t since_version);
member_t *member_find(member_table_t *t, const char *id);
member_t *member_add(member_table_t *t, const char *id,
                     const struct sockaddr_storage *addr,
                     uint32_t incarnation);

/* Parse a "host:port" id into a sockaddr_storage. IPv4 ids are bare
 * ("127.0.0.1:17101"); IPv6 ids are bracketed ("[::1]:17101"). A bare
 * IPv6 literal ("::1:17101") also parses: the port is the part after
 * the last colon. Returns 0 on success. */
int member_parse_addr(const char *id, struct sockaddr_storage *addr);
/* Parse a bare host literal (no port) into a sockaddr_storage: an IPv4
 * or IPv6 address, port left 0. Returns 0 on success. */
int member_parse_host(const char *host, struct sockaddr_storage *addr);
/* Format an address back to an id: "127.0.0.1:17101" or "[::1]:17101". */
void member_format_id(const struct sockaddr_storage *addr, char *id,
                      size_t len);
/* sizeof(struct sockaddr_in) or sizeof(struct sockaddr_in6) for the
 * address's family; 0 for an unknown family. Use as the length argument
 * to sendto/connect/bind. */
socklen_t pulse_addr_len(const struct sockaddr_storage *addr);
/* 1 when two addresses are the same family, port and address bytes. */
int pulse_addr_equal(const struct sockaddr_storage *a,
                     const struct sockaddr_storage *b);

/* Merge results (bit flags). */
#define MERGE_NONE 0
#define MERGE_NEW 1
#define MERGE_CHANGED 2
#define MERGE_SELF_SUSPECTED 4

/* Merge one remote membership entry into the table, SWIM-style:
 * higher incarnation wins; at equal incarnation DEAD > SUSPECT > ALIVE.
 * Entries about self are never applied; if one claims self is SUSPECT or
 * DEAD at an incarnation >= our own, MERGE_SELF_SUSPECTED is returned so
 * the caller can refute by bumping its incarnation. */
int member_merge(member_table_t *t, const char *self_id, const char *id,
                 const struct sockaddr_storage *addr, uint32_t incarnation,
                 member_state_t state, int64_t now);
/* Merge metadata learned from gossip into an existing entry: when the
 * incoming annotations (meta_count > 0) differ from the stored ones,
 * replace them and stamp the entry changed, so the change re-gossips
 * onward; returns 1 when anything changed, 0 otherwise. An entry
 * that carries no annotations never wipes stored ones — a peer that
 * predates annotations, or one relaying an entry it learned without
 * them, simply has nothing to say about them — so a node that drops
 * all its annotations cannot propagate the removal; it can only
 * replace them. Entries about self are ignored: our own annotations
 * are ours to set. The caller passes the entry's id, not self's. */
int member_merge_meta(member_table_t *t, const char *self_id, const char *id,
                      const meta_kv_t *meta, int meta_count);

/* Metadata helpers. member_meta_parse splits "key=value" into the two
 * buffers and validates both (1..PULSE_META_KEY_LEN / VAL_LEN chars,
 * [A-Za-z0-9._-] only, "key=value" at most PULSE_META_MAX_LEN chars);
 * returns 0 on success, -1 on bad input. member_meta_set adds or
 * updates one pair on an entry: 0 ok, -1 invalid, -2 full (already
 * PULSE_MAX_META distinct keys). member_meta_format writes the
 * comma-separated "k=v,k=v" list ("" when there are none) and returns
 * the length, or -1 when the buffer is too small. member_meta_format_list
 * is the same write from an explicit array instead of an entry — the
 * event log formats a frozen copy of a member's annotations, which is
 * no longer attached to an entry. member_meta_parse_list
 * parses such a list into out (at most max pairs): 0 ok, -1 on any bad
 * item. member_meta_equal is 1 when two entries carry the same set of
 * pairs, regardless of order. member_meta_json writes the JSON object
 * {"k":"v",...} ({} when there are none) — keys and values are
 * restricted to JSON-safe characters, so no escaping is needed. */
int member_meta_parse(const char *s, char *key, size_t klen, char *value,
                      size_t vlen);
int member_meta_set(member_t *m, const char *key, const char *value);
int member_meta_format(const member_t *m, char *buf, size_t len);
int member_meta_format_list(const meta_kv_t *meta, int meta_count,
                            char *buf, size_t len);
int member_meta_parse_list(const char *s, meta_kv_t *out, int max,
                           int *out_count);
int member_meta_equal(const member_t *a, const member_t *b);
void member_meta_json(const member_t *m, char *buf, size_t len);

int member_mark_suspect(member_table_t *t, const char *id, int64_t now);
int member_mark_dead(member_table_t *t, const char *id, int64_t now);
/* Direct contact: the member is alive. Returns 1 if the member was new or
 * its state changed, 0 if it was already ALIVE. */
int member_mark_alive(member_table_t *t, const char *id,
                      const struct sockaddr_storage *addr,
                      uint32_t incarnation, int64_t now);

/* Record that a direct probe was sent to a peer (0.66.0): the
 * probe cycle's PING — the same probe an answered ACK later
 * turns into an RTT sample. Returns 1 when the member exists
 * and the count was bumped, 0 otherwise. Does not bump the
 * table version: probe counts are local measurement, not gossip
 * content. The probe's sequence number (0.68.0) is recorded in
 * the recent-probe window as an unanswered slot, so the ACK can
 * flip exactly this probe's outcome when it arrives. */
void member_note_probe_sent(member_table_t *t, const char *id,
                            uint32_t seq);
/* Record that a direct probe was answered (0.68.0): the ACK for
 * the probe with this sequence number arrived, so its slot in
 * the recent-probe window flips to answered. A sequence with no
 * slot — the probe never went out through this node, or its slot
 * already slid out of the window — is ignored: a very late ACK
 * is not recent evidence. Unknown ids are ignored too. */
void member_note_probe_answered(member_table_t *t, const char *id,
                                uint32_t seq);
/* The short name of a traffic kind (0.80.0): "ping", "ack",
 * "ping_req", "join", "gossip" or "sync" — the wire verb in
 * lowercase, for the METRICS TRAFFIC line, the JSON traffic
 * object and the Prometheus kind label. An out-of-range kind
 * returns "unknown", never NULL. */
const char *pulse_traffic_kind_name(int kind);
/* Record one gossip-protocol message exchanged with a peer
 * (0.80.0): is_sent counts a message this node sent to the
 * peer, otherwise one it received from the peer. Unknown ids
 * and out-of-range kinds are ignored: a message from a sender
 * with no table entry has nowhere to count. Does not bump the
 * table version: traffic is local measurement, not gossip
 * content. */
void member_note_traffic(member_table_t *t, const char *id, int kind,
                         int is_sent);
/* Record one indirect-probe count against its target member:
 * requester-side kinds (1.10.0) or relay-side kinds (1.12.0);
 * kind is a pulse_indirect_kind_t.
 * Unknown ids and out-of-range kinds are ignored. Does not bump
 * the table version: the counters are local measurement, not
 * gossip content. */
void member_note_indirect(member_table_t *t, const char *id, int kind);
/* How many gossip-protocol messages this node has exchanged with
 * the member in total — sent plus received, all kinds — 0 for a
 * member never exchanged with. The control plane uses it to
 * decide whether the member gets a TRAFFIC line at all. */
int64_t member_traffic_total(const member_t *m);
/* How many gossip-protocol messages this node has sent the member
 * in total, all kinds — 0 for a member never sent to — and how
 * many it has received from the member. The event log freezes
 * these two totals on every event (0.87.0), so a replayed event
 * shows how much traffic the pair had exchanged when the
 * transition happened. */
int64_t member_traffic_sent_total(const member_t *m);
int64_t member_traffic_recv_total(const member_t *m);
/* Record one locally measured detection latency for a peer
 * (0.81.0): the ms from its last direct contact to the
 * suspicion this node raised itself — the per-member split of
 * the global detect_latency_ms sample. Unknown ids and negative
 * latencies are ignored, and the caller only passes a latency
 * when the peer was actually heard from (last_seen_ms > 0): a
 * peer never heard from has no heartbeat gap to measure, so it
 * gets no sample here, even though the global latency counts
 * that case. Updates the last, the running sum and the worst,
 * like member_note_rtt does for probe RTT. Does not bump the
 * table version: detection latency is local measurement, not
 * gossip content. */
void member_note_detect(member_table_t *t, const char *id,
                        int64_t latency_ms);
/* Record one locally measured SUSPECT -> DEAD duration for a
 * peer (0.81.0): the ms the peer sat SUSPECT before the local
 * sweep declared it DEAD — the per-member split of the global
 * suspect_to_dead_ms sample. Unknown ids and negative durations
 * are ignored. The caller passes the duration whenever the sweep
 * marks the peer DEAD, including a suspicion first learned from
 * gossip: the sweep measures from when this node marked it
 * SUSPECT. A death learned from gossip directly adds no sample,
 * like the global latency. Updates the last, the running sum
 * and the worst, like member_note_detect. Does not bump the
 * table version. */
void member_note_suspect_dead(member_table_t *t, const char *id,
                              int64_t duration_ms);
/* Mean locally measured detection latency in ms over all
 * suspicions this node raised itself for the peer, or -1 when
 * none was ever measured — a peer never suspected, or never
 * heard from before it was suspected, has no mean to report. */
int64_t member_detect_mean_ms(const member_t *m);
/* Mean locally measured SUSPECT -> DEAD duration in ms over all
 * deaths the local sweep declared for the peer, or -1 when none
 * was ever measured — a peer never declared DEAD by the sweep
 * has no mean to report. */
int64_t member_suspect_dead_mean_ms(const member_t *m);
/* Cumulative detect / suspect-dead histogram counts (NBOUNDS+1),
 * sum and count, mirroring member_refute_hist; zero for NULL. */
void member_detect_hist(const member_t *m, int *counts, int64_t *sum,
                        int *count);
void member_suspect_dead_hist(const member_t *m, int *counts,
                              int64_t *sum, int *count);
/* Record one locally measured refute latency (1.27.0): ms peer sat
 * SUSPECT before direct contact revived it. Unknown/negative ignored. */
void member_note_refute(member_table_t *t, const char *id,
                        int64_t duration_ms);
/* Mean refute latency, or -1 when no local sample. */
int64_t member_refute_mean_ms(const member_t *m);
/* Cumulative refute histogram counts (NBOUNDS+1), sum and count,
 * mirroring member_rtt_hist; all zero for NULL/unsampled. */
void member_refute_hist(const member_t *m, int *counts, int64_t *sum,
                        int *count);
/* The recent probe success rate (0.68.0): answered / sent over
 * the last PULSE_PROBE_WINDOW direct probes to this peer, or -1
 * when no probe to the peer is in the window yet — an absent
 * value, never a fabricated zero: a peer never probed has no
 * rate to report. The window counts only direct probes, like
 * probes_sent / probes_answered: an indirect probe's ACK goes
 * to the requester and adds no sample here either. */
double member_probe_rate(const member_t *m);
/* Sample the peer's current windowed probe success rate into
 * its probe-rate history (0.71.0): one sample per probe cycle,
 * taken by the prober thread. Nothing is recorded when the peer
 * has no probe in its window yet (member_probe_rate < 0) — a
 * peer never probed has no rate to sample — and a second sample
 * in the same millisecond is skipped, so the ring holds
 * distinct times, not duplicates (the same guard phi_sample
 * uses). */
void member_sample_probe_rate(member_t *m, int64_t now);
/* The probe-rate history as JSON (0.71.0): the last
 * PULSE_PROBE_RATE_HISTORY sampled rates as [[age_ms, rate],
 * ...] pairs, oldest first, age_ms the ms since this node
 * started, rates to two decimals like probe_rate itself.
 * Returns the bytes written, or -1 when the buffer is too
 * small. An empty history writes "[]": the peer has been
 * probed but no probe cycle has sampled it yet. */
int member_probe_rate_history_json(const member_t *m, int64_t start_ms,
                                   char *buf, size_t len);
/* Sample the peer's current adaptive bar into its
 * effective-threshold history (1.78.0): one sample per probe
 * cycle, taken by the prober thread under --phi-adaptive
 * while the peer is ALIVE, after phi_note_healthy folds the
 * cycle's phi into the envelope — so the latest sample is
 * the bar that cycle was judged against. The bar is
 * phi_adaptive_threshold(floor_threshold, healthy_max): the
 * configured floor before any envelope is learned, the
 * envelope plus the margin above it. A second sample in the
 * same millisecond is skipped, so the ring holds distinct
 * times, not duplicates (the same guard phi_sample uses). */
void member_sample_phi_threshold_effective(member_t *m,
                                           double floor_threshold,
                                           int64_t now);
/* The effective-threshold history as JSON (1.78.0): the last
 * PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY sampled bars as
 * [[age_ms, bar], ...] pairs, oldest first, age_ms the ms
 * since this node started, bars to two decimals like
 * phi_threshold_effective itself. Returns the bytes
 * written, or -1 when the buffer is too small (or for a
 * NULL member). An empty history writes "[]": the peer is
 * judged adaptively but no probe cycle has sampled it yet. */
int member_phi_threshold_effective_history_json(const member_t *m,
                                                int64_t start_ms,
                                                char *buf, size_t len);
/* Sample the peer's current envelope headroom into its
 * envelope-headroom history (1.82.0): one sample per probe
 * cycle, taken by the prober thread beside the bar sample
 * under --phi-adaptive while the peer is ALIVE, after
 * phi_note_healthy folds the cycle's phi into the envelope
 * — so each headroom sample pairs with the bar sample at
 * the same age. The headroom is
 * phi_adaptive_threshold(floor_threshold, healthy_max)
 * minus healthy_max: the floor itself before any envelope
 * is learned, exactly the 2.0 margin once the envelope
 * lifts the bar. A second sample in the same millisecond
 * is skipped, like the bar ring. */
void member_sample_phi_envelope_headroom(member_t *m,
                                         double floor_threshold,
                                         int64_t now);
/* The envelope-headroom history as JSON (1.82.0): the last
 * PULSE_PHI_ENVELOPE_HEADROOM_HISTORY sampled headrooms as
 * [[age_ms, headroom], ...] pairs, oldest first, age_ms
 * the ms since this node started, headrooms to two
 * decimals like the bar history. Returns the bytes
 * written, or -1 when the buffer is too small (or for a
 * NULL member). An empty history writes "[]": the peer is
 * judged adaptively but no probe cycle has sampled it
 * yet. */
int member_phi_envelope_headroom_history_json(const member_t *m,
                                              int64_t start_ms,
                                              char *buf, size_t len);
/* Latest and maximum of the sampled effective-threshold
 * history, and how many samples the ring holds (1.79.0) --
 * the same shape as phi_history_stats: the bar fails upward
 * (a lifted bar is the interesting extreme), so the maximum
 * is the highest bar the peer was judged against in the
 * window and the latest is the most recent probe-cycle
 * sample, not the live bar recomputed at read time. All
 * three are 0 / 0 / 0 when no probe cycle has sampled the
 * peer yet (or for a NULL member). */
void member_phi_threshold_effective_history_stats(const member_t *m,
                                                  double *latest,
                                                  double *max,
                                                  int *count);
/* Cumulative bucket counts over the sampled
 * effective-threshold history (1.79.0): counts[b] is how
 * many samples are <= bounds[b] (the last entry,
 * counts[n_bounds], is the +Inf bucket -- every sample),
 * *sum is the sum of the sampled bars, and *count is how
 * many samples the ring holds (0 when unsampled). A sample
 * exactly at a bound lands in that bucket. All outputs are
 * 0 for a NULL member. */
void member_phi_threshold_effective_history_hist(const member_t *m,
                                                 const double *bounds,
                                                 int n_bounds,
                                                 int *counts,
                                                 double *sum,
                                                 int *count);
/* Raw per-member effective-threshold-history buckets
 * (1.79.0): the same sampled window in the cluster
 * histogram's six buckets (<=2, (2,4], (4,6], (6,8],
 * (8,10], >10), so sampled bars and current bars read on
 * one scale; buckets sum to the returned sample count
 * (<= PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY) and raw[b] is
 * the difference of successive PROMETHEUS cumulative
 * counts. 0 and all-zero raw for a NULL/unsampled member. */
int member_phi_threshold_effective_history_buckets(const member_t *m,
                                                   int64_t *raw);
/* Copy the effective-threshold history pairs (1.81.0)
 * oldest first into caller arrays of
 * PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY entries: ages in ms
 * since start_ms and sampled bars. Returns sample count
 * (0 for NULL / unsampled), mirroring
 * member_probe_rate_history_copy for WATCH SNAPSHOT/EVENT
 * freeze. */
int member_phi_threshold_effective_history_copy(const member_t *m,
                                                int64_t start_ms,
                                                int64_t *ages_ms,
                                                double *bars);
/* Latest and minimum of the sampled envelope-headroom
 * history, and how many samples the ring holds (1.83.0) --
 * the threshold-history shape with minimum instead of
 * maximum: headroom fails downward, so the minimum is the
 * tightest spare the peer was judged with in the window
 * (exactly the 2.0 margin once envelope-driven) and the
 * latest is the most recent probe-cycle sample. All three
 * are 0 / 0 / 0 when unsampled (or for a NULL member). */
void member_phi_envelope_headroom_history_stats(const member_t *m,
                                                double *latest,
                                                double *min,
                                                int *count);
/* Cumulative bucket counts over the sampled
 * envelope-headroom history (1.83.0): counts[b] is how
 * many samples are <= bounds[b] (last entry +Inf, every
 * sample), *sum the sampled headrooms, *count the ring
 * size. Bound-exact samples land in that bucket. All
 * outputs 0 for a NULL member. */
void member_phi_envelope_headroom_history_hist(const member_t *m,
                                               const double *bounds,
                                               int n_bounds,
                                               int *counts,
                                               double *sum,
                                               int *count);
/* Raw per-member envelope-headroom-history buckets
 * (1.83.0): the sampled window in the cluster headroom
 * histogram's six buckets (<=2, (2,3], (3,4], (4,6],
 * (6,8], >8), summing to the returned sample count.
 * 0 and all-zero raw for a NULL/unsampled member. */
int member_phi_envelope_headroom_history_buckets(const member_t *m,
                                                 int64_t *raw);
/* Copy the envelope-headroom history pairs (1.85.0)
 * oldest first into caller arrays of
 * PULSE_PHI_ENVELOPE_HEADROOM_HISTORY entries: ages in ms
 * since start_ms and sampled headrooms. Returns sample
 * count (0 for NULL / unsampled), mirroring
 * member_phi_threshold_effective_history_copy for WATCH
 * SNAPSHOT/EVENT freeze. */
int member_phi_envelope_headroom_history_copy(const member_t *m,
                                              int64_t start_ms,
                                              int64_t *ages_ms,
                                              double *headrooms);
/* Time at margin over the sampled envelope-headroom
 * history (1.86.0): *margin_samples is how many sampled
 * headrooms sit at the 2.0 adaptive margin itself (within
 * 1e-9, the float subtraction noise; headroom never
 * falls below the margin, so this is also the <=2
 * histogram bucket's count), *count
 * the sampled window size, and *share margin_samples /
 * count (0.0 when unsampled). All zero for NULL. */
void member_phi_envelope_headroom_time_at_margin(
    const member_t *m, int *margin_samples, int *count,
    double *share);
/* Cluster time at margin (1.89.0): the per-member sampled
 * windows above aggregated cluster-wide -- returns how many
 * non-self members have at least one sampled headroom,
 * *margin_samples the exact-margin samples summed over
 * those windows, *samples every sampled headroom summed,
 * and *share margin_samples / samples (0.0 when no member
 * is sampled). Sampled members only (an unsampled peer has
 * no window to weigh), SUSPECT/DEAD keep their frozen
 * window until GC, self excluded. The adaptive/phi-mode
 * gate is the caller's, like the cluster histograms. All
 * zero for a NULL table. */
int member_phi_envelope_headroom_margin_cluster(
    const member_table_t *t, const char *self_id,
    int *margin_samples, int *samples, double *share);
/* Copy the probe-rate history pairs (1.24.0) oldest first into
 * caller arrays of PULSE_PROBE_RATE_HISTORY entries: ages in ms
 * since start_ms and sampled rates. Returns sample count (0 for
 * NULL / unsampled), mirroring phi_history_copy for EVENT freeze. */
int member_probe_rate_history_copy(const member_t *m, int64_t start_ms,
                                   int64_t *ages_ms, double *rates);
/* Latest and minimum of the sampled probe-rate history, and how
 * many samples the ring holds (0.74.0) — the same shape as
 * phi_history_stats, but the minimum instead of the maximum: a
 * probe rate fails downward, so the worst sample is the lowest
 * one, not the highest. The latest is the most recent
 * probe-cycle sample — not the live rate recomputed at read
 * time — and the minimum is over the whole bounded window, so a
 * reader can see both where the rate is now and how far it fell
 * while the peer went quiet. All three are 0 / 0 / 0 when no
 * probe cycle has sampled the peer yet (or for a NULL member). */
void member_probe_rate_history_stats(const member_t *m, double *latest,
                                     double *min, int *count);
/* Cumulative bucket counts over the member's answered probes:
 * counts has PULSE_MEMBER_RTT_HIST_NBOUNDS + 1 entries:
 * counts[b] is how many samples are <=
 * PULSE_MEMBER_RTT_HIST_BOUNDS[b] for b below NBOUNDS, and the
 * last entry is the +Inf bucket — every sample. *sum is the sum
 * of the sampled RTTs (the same rtt_sum_ms the mean divides),
 * and *count is how many samples were bucketed — always
 * rtt_samples, since every answered probe buckets exactly one
 * sample in member_note_rtt. A sample exactly at a bound lands
 * in that bucket, like the global probe-RTT histogram. All
 * outputs are 0 for a NULL member or one with no answered
 * probe. */
void member_rtt_hist(const member_t *m, int *counts, int64_t *sum,
                     int *count);
/* Probe-rate-history histogram (0.74.0): bucket bounds for the
 * per-member probe-rate-history histogram in PROMETHEUS — a
 * healthy peer sits at 1.00 and the low-probe-rate warning fires
 * below --low-probe-rate-frac, so the buckets split the fall:
 * under 0.5, 0.75, 0.9, 0.95, then 1.00 itself. The last bucket
 * is +Inf, so the total bucket count is NBOUNDS + 1. */
#define PULSE_PROBE_RATE_HIST_BOUNDS { 0.5, 0.75, 0.9, 0.95, 1.0 }
#define PULSE_PROBE_RATE_HIST_NBOUNDS 5
/* Cumulative bucket counts over the sampled probe-rate history:
 * counts[b] is how many samples are <= bounds[b] (the last
 * entry, counts[n_bounds], is the +Inf bucket — every sample),
 * *sum is the sum of the sampled rates, and *count is how many
 * samples the ring holds (0 when no probe cycle has sampled it
 * yet). A sample exactly at a bound lands in that bucket, like
 * the detection-latency and probe-RTT histograms. All outputs
 * are 0 for a NULL member. */
void member_probe_rate_history_hist(const member_t *m, const double *bounds,
                                    int n_bounds, int *counts, double *sum,
                                    int *count);
/* Raw per-member probe-rate histogram (1.30.0): the same sampled
 * window and bounds as the PROMETHEUS cumulative histogram, as raw
 * counts in six buckets -- <=0.5, (0.5,0.75], (0.75,0.9],
 * (0.9,0.95], (0.95,1], >1 -- so a sample exactly at a bound lands
 * in that bound's bucket (the <= rule above), buckets sum to the
 * returned sample count (<= PULSE_PROBE_RATE_HISTORY; the window,
 * not a lifetime counter), and raw[b] is the difference of
 * successive PROMETHEUS cumulative counts. The >1 bucket is
 * structurally 0 (a rate never exceeds 1); it rides so the raw
 * form diffs exactly against the cumulative +Inf bucket. 0 and
 * all-zero raw for a NULL member or an unsampled one. */
#define PULSE_PROBE_RATE_HIST_BUCKETS (PULSE_PROBE_RATE_HIST_NBOUNDS + 1)
int member_probe_rate_history_buckets(const member_t *m, int64_t *raw);
/* Cluster probe-rate histogram (1.34.0): the distribution of the
 * current (live windowed) probe success rates across the table --
 * one sample per non-self member with at least one direct probe
 * in its window (member_probe_rate >= 0, the JSON/PROMETHEUS
 * per-member gate; SUSPECT and DEAD members keep their last
 * window rate until GC, like the pulse_member_probe_rate gauge;
 * self and never-probed members excluded, never a fabricated
 * zero) -- as raw counts in the same six buckets as the
 * per-member sampled-history histogram above: <=0.5, (0.5,0.75],
 * (0.75,0.9], (0.9,0.95], (0.95,1], >1, so current rates and
 * sampled rates read on one scale and a rate exactly at a bound
 * lands in that bound's bucket (the Prometheus le rule). The >1
 * bucket is structurally 0 (a rate never exceeds 1); it rides so
 * the raw form diffs exactly against the cumulative +Inf bucket.
 * Snapshot of current rates, not a lifetime counter and not the
 * sampled history: buckets sum to the returned member count, and
 * *sum (when non-NULL) is the sum of those rates for the
 * PROMETHEUS _sum. 0 and all-zero raw for a NULL table. */
int member_probe_rate_hist(const member_table_t *t,
                           const char *self_id, int64_t *raw,
                           double *sum);
/* Cluster phi histogram (1.35.0): the distribution of the current
 * (live) phi values across the table -- one sample per non-self
 * member with heartbeat history (have_last and at least
 * PULSE_PHI_MIN_SAMPLES intervals, the JSON/PROMETHEUS per-member
 * phi gate minus the phi-mode flag, which the caller applies;
 * SUSPECT and DEAD members keep their phi growing from the last
 * heartbeat until GC, like the pulse_member_phi gauge; self and
 * never-heard-from members excluded, never a fabricated zero) --
 * as raw counts in the same six buckets as the per-member
 * sampled-history histogram: <=0.5, (0.5,1], (1,2], (2,4], (4,8],
 * >8, so current phi and sampled phi read on one scale and a phi
 * exactly at a bound lands in that bound's bucket (the Prometheus
 * le rule). Snapshot of current phi at now, not a lifetime counter
 * and not the sampled history: buckets sum to the returned member
 * count, and *sum (when non-NULL) is the sum of those phi values
 * for the PROMETHEUS _sum. 0 and all-zero raw for a NULL table. */
int member_phi_hist(const member_table_t *t, const char *self_id,
                    int64_t now, int64_t *raw, double *sum);
/* Cluster effective-threshold histogram (1.76.0): the
 * distribution of the current per-member adaptive bars
 * (phi_adaptive_threshold(floor_threshold, healthy_max), the
 * JSON/WATCH/METRICS/PROMETHEUS per-member value) across the
 * table -- one sample per non-self member, no heartbeat
 * history needed (a peer with none yet carries the configured
 * floor, the threshold that would fire, exactly as the
 * per-member value reports it; SUSPECT and DEAD members keep
 * their last bar until GC; self excluded) -- as raw counts in
 * PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BOUNDS buckets (<=2,
 * (2,4], (4,6], (6,8], (8,10], >10), a bar exactly at a bound
 * in that bound's bucket (the Prometheus le rule). The
 * adaptive/phi-mode gate is the caller's, like member_phi_hist
 * leaves the phi-mode flag to its caller. Snapshot of current
 * bars, not a lifetime counter: buckets sum to the returned
 * member count, and *sum (when non-NULL) is the sum of those
 * bars for the PROMETHEUS _sum. 0 and all-zero raw for a NULL
 * table. */
int member_phi_threshold_effective_hist(const member_table_t *t,
                                        const char *self_id,
                                        double floor_threshold,
                                        int64_t *raw, double *sum);
/* Cluster envelope-headroom histogram (1.77.0): the
 * distribution of the current per-member envelope headroom
 * (phi_adaptive_threshold(floor_threshold, healthy_max)
 * minus healthy_max -- how far above its own healthy peak a
 * peer is judged) across the table -- one sample per
 * non-self member, no heartbeat history needed (a peer with
 * none yet has envelope 0, so its headroom reads the floor,
 * exactly the spare the floor gives a peer that never
 * peaked; SUSPECT and DEAD members keep their last envelope
 * until GC, a reset envelope reading the floor again; self
 * excluded) -- as raw counts in
 * PULSE_PHI_ENVELOPE_HEADROOM_HIST_BOUNDS buckets (<=2,
 * (2,3], (3,4], (4,6], (6,8], >8; <=2 is the 2.0 margin
 * itself, an envelope-driven bar), a headroom exactly at a
 * bound in that bound's bucket (the Prometheus le rule).
 * The adaptive/phi-mode gate is the caller's, like
 * member_phi_threshold_effective_hist. Snapshot of current
 * headroom, not a lifetime counter: buckets sum to the
 * returned member count, and *sum (when non-NULL) is the
 * sum of those headrooms for the PROMETHEUS _sum. 0 and
 * all-zero raw for a NULL table. */
int member_phi_envelope_headroom_hist(const member_table_t *t,
                                      const char *self_id,
                                      double floor_threshold,
                                      int64_t *raw, double *sum);
/* Cluster RTT-mean histogram (1.36.0): the distribution of the
 * current per-member mean probe RTTs across the table -- one
 * sample per non-self member that has answered at least one
 * probe (member_rtt_mean_ms >= 0, the JSON/PROMETHEUS per-member
 * gate; SUSPECT and DEAD members keep their last mean until GC,
 * like the pulse_member_rtt_mean_ms gauge; self and
 * never-answered members excluded, never a fabricated zero) --
 * as raw counts in PULSE_RTT_MEAN_HIST_BOUNDS buckets (<=1,
 * (1,5], (5,10], (10,50], (50,100], >100 ms), a mean exactly at
 * a bound in that bound's bucket (the Prometheus le rule).
 * Snapshot of current means, not the lifetime probe-RTT sample
 * histogram: buckets sum to the returned member count, and *sum
 * (when non-NULL) is the sum of those means for the PROMETHEUS
 * _sum. 0 and all-zero raw for a NULL table. */
int member_rtt_mean_hist(const member_table_t *t,
                         const char *self_id, int64_t *raw,
                         int64_t *sum);
/* Cluster flap-count histogram (1.37.0): the distribution of
 * the current per-member lifetime flap counts across the
 * table -- one sample per non-self member, never-flapped
 * members included at 0 (flap_count is always a number, so 0
 * is a real reading, unlike the undefined ages/rates the
 * other cluster histograms exclude; SUSPECT and DEAD members
 * keep their count until GC, like the FLAP line and the
 * pulse_member_flap_count_total counter; self excluded, since
 * a node never suspects itself and would only inflate the
 * never-flapped bucket) -- as raw counts in
 * PULSE_FLAP_COUNT_HIST_BOUNDS buckets (<=0, (0,1], (1,3],
 * (3,5], (5,10], >10), a count exactly at a bound in that
 * bound's bucket (the Prometheus le rule). Snapshot of the
 * current lifetime counts, not the recent flaps_10m window:
 * buckets sum to the returned member count, and *sum (when
 * non-NULL) is the lifetime flaps summed across those members
 * for the PROMETHEUS _sum. 0 and all-zero raw for a NULL
 * table. */
int member_flap_count_hist(const member_table_t *t,
                           const char *self_id, int64_t *raw,
                           int64_t *sum);
/* Cluster flaps-10m histogram (1.38.0): the distribution of
 * the current per-member recent flap counts (member_flaps_recent
 * at now -- cycles completed inside the 10-minute window)
 * across the table -- one sample per non-self member, quiet
 * members included at 0 (flaps_10m is always a number, so 0
 * is a real reading; a member whose flaps all aged out of
 * the window reads 0 here while its lifetime flap_count
 * stays right in member_flap_count_hist; SUSPECT and DEAD
 * members keep their recent count until GC or until the
 * window slides past it, like the FLAP line and the
 * pulse_member_flaps_10m gauge; self excluded, since a node
 * never suspects itself) -- as raw counts in
 * PULSE_FLAPS_10M_HIST_BOUNDS buckets (<=0, (0,1], (1,3],
 * (3,5], (5,10], >10), a count exactly at a bound in that
 * bound's bucket (the Prometheus le rule). Snapshot of the
 * recent window at now, not the lifetime counts: buckets
 * sum to the returned member count, and *sum (when non-NULL)
 * is the recent flaps summed across those members for the
 * PROMETHEUS _sum. 0 and all-zero raw for a NULL table. */
int member_flaps_10m_hist(const member_table_t *t,
                          const char *self_id, int64_t now,
                          int64_t *raw, int64_t *sum);
/* Cluster traffic-totals histograms (1.39.0): the distributions
 * of the current per-member lifetime gossip traffic totals
 * (member_traffic_sent_total / member_traffic_recv_total, all
 * kinds) across the table -- one sample per non-self member in
 * each direction, members never exchanged with included at 0
 * (the totals are always numbers, so 0 is a real reading; a
 * peer probed but never heard from sits at <=0 received while
 * its sent total climbs, which is exactly the asymmetry the
 * pair exists to show; SUSPECT and DEAD members keep their
 * totals until GC, like the TRAFFIC line and the
 * pulse_member_traffic_*_total counters; self excluded, since
 * its only traffic is its own startup JOIN/SYNC when it lists
 * itself as a seed) -- as raw counts in
 * PULSE_TRAFFIC_HIST_BOUNDS buckets (<=0, (0,10], (10,100],
 * (100,1000], (1000,10000], >10000), a total exactly at a
 * bound in that bound's bucket (the Prometheus le rule).
 * Snapshot of the lifetime totals: each shape only walks
 * right until a member is GC'd or a new one joins at the
 * left. Both bucket arrays sum to the returned member count,
 * and *sent_sum / *recv_sum (when non-NULL) are the totals
 * summed across those members for the PROMETHEUS _sums. 0 and
 * all-zero raw for a NULL table. */
int member_traffic_hist(const member_table_t *t,
                        const char *self_id, int64_t *sent_raw,
                        int64_t *recv_raw, int64_t *sent_sum,
                        int64_t *recv_sum);
/* Cluster probe-counts histograms (1.40.0): the distributions
 * of the current per-member lifetime direct-probe counts
 * (probes_sent / probes_answered) across the table -- one
 * sample per non-self member in each direction, members never
 * probed included at 0 (the counts are always numbers, so 0 is
 * a real reading; a peer probed but never answering sits at
 * <=0 answered while its sent count climbs, which is exactly
 * the asymmetry the pair exists to show; SUSPECT and DEAD
 * members keep their counts until GC, like the PROBES line and
 * the pulse_member_probes_*_total counters; self excluded,
 * since a node never probes itself) -- as raw counts in
 * PULSE_PROBE_COUNT_HIST_BOUNDS buckets (<=0, (0,10], (10,100],
 * (100,1000], (1000,10000], >10000), a count exactly at a
 * bound in that bound's bucket (the Prometheus le rule).
 * Snapshot of the lifetime counts: each shape only walks right
 * until a member is GC'd or a new one joins at the left. Both
 * bucket arrays sum to the returned member count, and
 * *sent_sum / *answered_sum (when non-NULL) are the counts
 * summed across those members for the PROMETHEUS _sums. 0 and
 * all-zero raw for a NULL table. */
int member_probe_count_hist(const member_table_t *t,
                            const char *self_id, int64_t *sent_raw,
                            int64_t *answered_raw,
                            int64_t *sent_sum,
                            int64_t *answered_sum);
/* Cluster indirect-probe-counts histograms (1.41.0): the
 * distributions of the current per-member lifetime
 * indirect-probe counts (indirect_requested /
 * indirect_answered / indirect_unanswered /
 * indirect_relayless, in that ledger order in raw/sums)
 * across the table -- one sample per non-self member in each
 * of the four shapes, members never escalated about included
 * at 0 (the counts are always numbers, so 0 is a real
 * reading; a peer escalated about but never answering sits
 * at <=0 answered while its requested count climbs, and a
 * relay-less-only peer climbs relayless alone, which is
 * exactly the asymmetry the four shapes exist to show;
 * SUSPECT and DEAD members keep their counts until GC, like
 * the INDIRECT line and the pulse_member_indirect_*_total
 * counters; self excluded, since a node never escalates
 * about itself) -- as raw counts in
 * PULSE_INDIRECT_COUNT_HIST_BOUNDS buckets (<=0, (0,10],
 * (10,100], (100,1000], (1000,10000], >10000), a count
 * exactly at a bound in that bound's bucket (the Prometheus
 * le rule). Snapshot of the lifetime counts: each shape only
 * walks right until a member is GC'd or a new one joins at
 * the left. Every bucket array sums to the returned member
 * count, and sums (when non-NULL) holds the counts summed
 * across those members per kind for the PROMETHEUS _sums.
 * 0 and all-zero raw for a NULL table. */
int member_indirect_count_hist(
    const member_table_t *t, const char *self_id,
    int64_t raw[PULSE_INDIRECT_COUNT_HIST_KINDS]
               [PULSE_INDIRECT_COUNT_HIST_BUCKETS],
    int64_t *sums);
/* Cluster relay-counts histograms (1.42.0): the distributions
 * of the current per-member lifetime relay counts
 * (relay_forwarded / relay_expired / relay_dropped, in that
 * ledger order in raw/sums) across the table -- one sample
 * per non-self member in each of the three shapes, members
 * nobody asked this node to relay about included at 0 (the
 * counts are always numbers, so 0 is a real reading; a peer
 * climbing dropped while at <=0 forwarded is shedding relay
 * load, and one climbing expired alone never answers its
 * relayed probes, which is exactly the asymmetry the three
 * shapes exist to show; SUSPECT and DEAD members keep their
 * counts until GC, like the RELAY line and the
 * pulse_member_relay_*_total counters; self excluded, since
 * a node is never asked to relay about itself) -- as raw
 * counts in PULSE_RELAY_COUNT_HIST_BOUNDS buckets (<=0,
 * (0,10], (10,100], (100,1000], (1000,10000], >10000), a
 * count exactly at a bound in that bound's bucket (the
 * Prometheus le rule). Snapshot of the lifetime counts: each
 * shape only walks right until a member is GC'd or a new one
 * joins at the left. Every bucket array sums to the returned
 * member count, and sums (when non-NULL) holds the counts
 * summed across those members per kind for the PROMETHEUS
 * _sums. 0 and all-zero raw for a NULL table. */
int member_relay_count_hist(
    const member_table_t *t, const char *self_id,
    int64_t raw[PULSE_RELAY_COUNT_HIST_KINDS]
               [PULSE_RELAY_COUNT_HIST_BUCKETS],
    int64_t *sums);
/* How many of the member's completed flap cycles fall inside
 * the recent window (0.75.0): flap times within
 * PULSE_FLAP_WINDOW_MS of now, at most PULSE_FLAP_HISTORY —
 * the ring only holds the last 16 times, so a peer flapping
 * more than 16 times in the window reads 16 here while its
 * lifetime flap_count keeps growing. 0 for a NULL member, and
 * for a member that never flapped. */
int member_flaps_recent(const member_t *m, int64_t now);
/* 1 when the peer counts as flap-rate (0.76.0): the
 * flap-rate warning is enabled (threshold > 0), the peer
 * is ALIVE, and at least threshold of its completed flap
 * cycles fall inside the recent window — member_flaps_recent
 * at or above the threshold. The threshold is a count, not
 * a rate: a peer that completed 3 flap cycles in the last 10
 * minutes counts with a threshold of 3, and one that
 * completed 2 does not. Self never suspects itself, so self
 * has no flaps and is never flap-rate; a peer never flapped
 * has none either. SUSPECT and DEAD peers are not flap-rate
 * either — a suspicion already says the peer is silent, and a
 * DEAD peer is already gone, so the warning is only for a
 * peer still counted ALIVE. */
int member_is_flap_rate(const member_t *m, int64_t threshold,
                        int64_t now);
/* How many members in the table currently count as flap-rate
 * (see member_is_flap_rate), excluding self (self_id): self
 * never suspects itself, so it has no flaps to judge. */
int member_count_flap_rate(const member_table_t *t,
                           const char *self_id, int64_t threshold,
                           int64_t now);
/* 1 when the peer counts as low-probe-rate (0.68.0): the
 * low-probe-rate warning is enabled (threshold > 0), the peer
 * is ALIVE, at least PULSE_PROBE_WINDOW_MIN probes are in its
 * window, and its recent success rate is below the threshold.
 * The threshold is a strict less-than: a rate exactly at the
 * threshold is not low. Self never probes itself, so self has
 * no window and is never low; a peer never probed has no rate
 * and is never low. SUSPECT and DEAD peers are not low either
 * — a suspicion already says the peer is silent, so the warning
 * is only for a peer still counted ALIVE. */
int member_is_low_probe_rate(const member_t *m, double threshold_frac);
/* How many members in the table currently count as low-probe-rate
 * (see member_is_low_probe_rate), excluding self (self_id): self
 * never probes itself, so it has no window to judge. */
int member_count_low_probe_rate(const member_table_t *t,
                                const char *self_id,
                                double threshold_frac);
/* Record a probe round-trip time for a peer: the ms between sending a
 * PING (direct, or via PING_REQ) and receiving its ACK. Updates the
 * last RTT, the running mean and the worst RTT (0.64.0). slow_threshold_ms is the slow-peer
 * threshold in ms (0 = disabled): when the peer's mean RTT first
 * crosses above it, returns 2 so the caller can warn once for the
 * episode (see rtt_slow_warned); the warning clears when the mean
 * drops back to or below the threshold, so a recovery followed by a
 * new crossing warns again — the sample that clears a warned episode
 * returns 3, so the caller can log the recovery once too (0.73.0).
 * Returns 1 when the member exists and the sample was recorded
 * without a new crossing or a recovery, 0 otherwise. Does not
 * bump the table version: RTT is local measurement, not gossip
 * content. A negative sample is ignored. */
int member_note_rtt(member_table_t *t, const char *id, int64_t rtt_ms,
                    int64_t slow_threshold_ms);
/* Mean probe RTT in ms over all answered probes, or -1 when the peer
 * has answered none. */
int64_t member_rtt_mean_ms(const member_t *m);
/* Worst probe RTT in ms over all answered probes (0.64.0), or -1
 * when the peer has answered none. */
int64_t member_rtt_max_ms(const member_t *m);
/* 1 when the peer counts as slow: the slow-peer warning is enabled
 * (threshold > 0), the peer has answered at least one probe, and its
 * mean RTT is above the threshold. Self never probes itself, so self
 * is never slow. */
int member_is_slow(const member_t *m, int64_t slow_threshold_ms);
/* How many members in the table currently count as slow (see
 * member_is_slow). */
int member_count_slow(const member_table_t *t, int64_t slow_threshold_ms);
/* 1 when the peer counts as quiet (0.62.0): the quiet-peer warning
 * is enabled (threshold > 0), the peer is ALIVE, and its
 * last-contact age is above the threshold — this node has not heard
 * from it directly for longer than the configured quiet window. A
 * peer never heard from has no age (-1), so it is never quiet: a
 * seed that never answered is a different problem, and a zero would
 * claim nothing. SUSPECT and DEAD peers are not quiet either — a
 * suspicion already says the peer is silent, so the warning is
 * only for a peer still counted ALIVE. Self is excluded by the
 * caller: self's last_seen is startup time, so its age would be
 * the node's uptime, not a contact age (see member_last_seen_age_ms). */
int member_is_quiet(const member_t *m, int64_t quiet_threshold_ms,
                    int64_t now);
/* How many members in the table currently count as quiet (see
 * member_is_quiet), excluding self (self_id): self's last-contact
 * age is the node's uptime, so counting it would report a quiet
 * peer on every node that has been up longer than the threshold. */
int member_count_quiet(const member_table_t *t, const char *self_id,
                       int64_t quiet_threshold_ms, int64_t now);
/* 1 when the peer counts as gossip-stalled (0.89.0): the
 * gossip-stall warning is enabled (threshold > 0), the peer is
 * ALIVE, and its last-gossip age is above the threshold — this
 * node has received no GOSSIP, SYNC or JOIN from it for longer
 * than the configured stall window, even though it may still be
 * answering probes. A peer never heard gossiping from has no
 * age (-1), so it is never stalled: a seed that never gossiped
 * is a different problem, and a zero would claim nothing.
 * SUSPECT and DEAD peers are not stalled either — a suspicion
 * already says the peer is silent, so the warning is only for
 * a peer still counted ALIVE. Self is excluded by the caller:
 * self never gossips to itself, so its age would be the node's
 * uptime, not a gossip age (see member_last_gossip_age_ms). */
int member_is_gossip_stall(const member_t *m,
                           int64_t gossip_stall_threshold_ms,
                           int64_t now);
/* How many members in the table currently count as
 * gossip-stalled (see member_is_gossip_stall), excluding self
 * (self_id): self's last-gossip age is the node's uptime, so
 * counting it would report a stalled peer on every node that
 * has been up longer than the threshold. */
int member_count_gossip_stall(const member_table_t *t,
                              const char *self_id,
                              int64_t gossip_stall_threshold_ms,
                              int64_t now);
/* How long since this node last received gossip from a member,
 * in ms (0.89.0): now minus the member's last_gossip_ms — the
 * last GOSSIP, SYNC or JOIN datagram from the peer. -1 when the
 * member was never heard gossiping from (last_gossip_ms 0): an
 * absent value, not a zero — a zero would claim gossip just
 * now. Self is excluded by the caller: self never gossips to
 * itself, so its last_gossip is just startup time and the age
 * would be the node's uptime, not a gossip age. A DEAD member
 * keeps its last gossip time until GC, so its age keeps
 * growing — how long it has been silent, which is the point. */
int64_t member_last_gossip_age_ms(const member_t *m, int64_t now);
/* Cluster last-gossip-age histogram (1.31.0): the distribution of
 * the current last-gossip ages across the table -- one sample per
 * non-self member heard gossiping from (DEAD included until GC,
 * like the LASTGOSSIP line; never-heard members and self excluded,
 * never a fabricated zero) -- as raw counts in six buckets:
 * <=100, (100,500], (500,1000], (1000,5000], (5000,30000],
 * >30000 ms. The bounds span the probe interval (100 ms), the
 * suspect timeout scale, and the 10 s anti-entropy sync, so a
 * healthy cluster piles into the first buckets and a gossip stall
 * walks right; an age exactly at a bound lands in that bound's
 * bucket (the Prometheus le rule, like phi/probe-rate 1.29/1.30).
 * It is a snapshot of current ages, not a lifetime counter:
 * buckets sum to the returned member count, and *sum_ms (when
 * non-NULL) is the sum of those ages, for the PROMETHEUS _sum.
 * 0 and all-zero raw for a NULL table. */
#define PULSE_LAST_GOSSIP_HIST_NBOUNDS 5
#define PULSE_LAST_GOSSIP_HIST_BOUNDS {100, 500, 1000, 5000, 30000}
#define PULSE_LAST_GOSSIP_HIST_BUCKETS (PULSE_LAST_GOSSIP_HIST_NBOUNDS + 1)
int member_last_gossip_age_hist(const member_table_t *t,
                                const char *self_id, int64_t now,
                                int64_t *raw, int64_t *sum_ms);
/* Record that a GOSSIP, SYNC or JOIN datagram arrived from a
 * member (0.89.0): stamp its last_gossip_ms with now. The
 * caller holds the table lock, like member_note_traffic: the
 * stamp is local measurement, never gossip content, so it does
 * not bump the table version. Unknown ids are ignored. */
void member_note_gossip(member_table_t *t, const char *id,
                        int64_t now);
/* How long a member has been SUSPECT, in ms (0.58.0): now minus the
 * time its current state started. -1 when the member is not
 * SUSPECT — an ALIVE member has no suspicion to age, and a DEAD
 * member's suspicion is over, so its age is not a suspicion age.
 * The value is local measurement: for a suspicion learned from
 * gossip it is the time since this node learned of it, not since
 * the detecting node suspected it. */
int64_t member_suspect_age_ms(const member_t *m, int64_t now);
/* Cluster suspect-age histogram (1.33.0): the distribution of the
 * current suspicion ages across the table -- one sample per
 * non-self SUSPECT member (ALIVE/DEAD excluded, like the SUSPECT
 * line; self excluded even if somehow SUSPECT, never a fabricated
 * zero) -- as raw counts in six buckets: <=50, (50,100], (100,200],
 * (200,300], (300,1000], >1000 ms. The bounds are finer than the
 * last-seen/last-gossip histograms because a suspicion normally
 * lives under the 300 ms default suspect timeout: they show how
 * many suspicions are fresh, how many are nearing that timeout,
 * and how many have outlived it (a longer configured timeout, or
 * phi mode); an age exactly at a bound lands in that bound's
 * bucket (the Prometheus le rule). Snapshot of current ages, not
 * a lifetime counter: buckets sum to the returned member count,
 * *sum_ms (when non-NULL) is the sum of those ages for the
 * PROMETHEUS _sum. 0 and all-zero raw for a NULL table. */
#define PULSE_SUSPECT_HIST_NBOUNDS 5
#define PULSE_SUSPECT_HIST_BOUNDS {50, 100, 200, 300, 1000}
#define PULSE_SUSPECT_HIST_BUCKETS (PULSE_SUSPECT_HIST_NBOUNDS + 1)
int member_suspect_age_hist(const member_table_t *t,
                            const char *self_id, int64_t now,
                            int64_t *raw, int64_t *sum_ms);
/* How long since this node last heard from a member, in ms
 * (0.59.0): now minus the member's last_seen_ms — the last direct
 * contact (a probe ACK or a gossip message carrying the member).
 * -1 when the member was never heard from (last_seen_ms 0): an
 * absent value, not a zero — a zero would claim contact just now.
 * Self is excluded by the caller: self never probes itself, so
 * its last_seen is just startup time and the age would be the
 * node's uptime, not a contact age. A DEAD member keeps its last
 * contact time until GC, so its age keeps growing — how long it
 * has been silent, which is the point. */
int64_t member_last_seen_age_ms(const member_t *m, int64_t now);
/* Cluster last-seen-age histogram (1.32.0): the distribution of
 * the current last-contact ages across the table -- one sample per
 * non-self member heard from (DEAD included until GC, like the
 * LASTSEEN line; never-heard members and self excluded, never a
 * fabricated zero) -- as raw counts in six buckets: <=100,
 * (100,500], (500,1000], (1000,5000], (5000,30000], >30000 ms,
 * the same bounds as the cluster last-gossip-age histogram
 * (1.31.0) so contact silence and gossip silence read on one
 * scale: the bounds span the probe interval (100 ms), the
 * suspect timeout scale, and the 10 s anti-entropy sync, so a
 * healthy cluster piles into the first buckets and a partition
 * walks right; an age exactly at a bound lands in that bound's
 * bucket (the Prometheus le rule). It is a snapshot of current
 * ages, not a lifetime counter: buckets sum to the returned
 * member count, and *sum_ms (when non-NULL) is the sum of those
 * ages, for the PROMETHEUS _sum. 0 and all-zero raw for a NULL
 * table. */
#define PULSE_LAST_SEEN_HIST_NBOUNDS 5
#define PULSE_LAST_SEEN_HIST_BOUNDS {100, 500, 1000, 5000, 30000}
#define PULSE_LAST_SEEN_HIST_BUCKETS (PULSE_LAST_SEEN_HIST_NBOUNDS + 1)
int member_last_seen_age_hist(const member_table_t *t,
                              const char *self_id, int64_t now,
                              int64_t *raw, int64_t *sum_ms);

int member_count_state(const member_table_t *t, member_state_t state);
/* Force-remove a member (operator action, e.g. the control plane's
 * LEAVE): drop the entry from the table and record a tombstone so
 * gossip cannot resurrect it at the recorded incarnation or below.
 * A live member that hears about its own removal refutes by bumping
 * its incarnation and comes back; a dead one stays gone. Returns 1
 * if the member was present, 0 if unknown. */
int member_force_remove(member_table_t *t, const char *id, int64_t now);
/* Garbage-collect DEAD members whose state is older than
 * dead_retention_ms. Each removal records a tombstone so gossip cannot
 * resurrect the entry, and tombstones older than
 * tombstone_retention_ms are dropped. Removed ids are written into
 * `removed` (up to max_removed); returns the number removed. */
int member_gc(member_table_t *t, int64_t now, int64_t dead_retention_ms,
              int64_t tombstone_retention_ms,
              char removed[][PULSE_ID_LEN], int max_removed);
/* Random ALIVE or SUSPECT peer other than self, or NULL if there is none.
 * The returned pointer is only valid while the caller holds the table lock. */
member_t *member_random_peer(member_table_t *t, const char *self_id);
/* Indirect-probe relays (1.2.0): pick up to n distinct peers to relay a
 * PING_REQ for target_id — ALIVE peers first, SUSPECT peers only to
 * fill slots no ALIVE peer could, never DEAD, never self, never the
 * target. The pointers are only valid while the caller holds the
 * table lock. Returns how many relays were picked. */
int member_pick_relays(member_table_t *t, const char *self_id,
                       const char *target_id, member_t **out, int n);
/* Gossip fanout for a cluster with peer_count gossipable peers
 * (other members, excluding self and DEAD entries): 1 + floor(log2(n)),
 * capped at 4. See member.c for the reasoning. */
int member_gossip_fanout(int peer_count);

const char *member_state_name(member_state_t s);
char member_state_code(member_state_t s);
member_state_t member_state_from_code(char c);

#endif
