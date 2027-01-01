#ifndef PULSE_CONTROL_H
#define PULSE_CONTROL_H

#include <stdint.h>

#include "events.h"
#include "member.h"
#include "metrics.h"

/* TCP control plane for pulse-node: a tiny line-based protocol on a
 * separate TCP port, one command per connection, plain text in and out
 * (netcat-friendly). Every ERR reply trails
 * " seed_rejoin_pending=N" (1.66.0, the ERR gap line since
 * 1.65.0; 1.95.0 trails the cluster time-at-margin
 * aggregate after the count as
 * phi_envelope_headroom_margin_cluster=<members>
 * <margin_samples> <samples> <share>, read fresh at reply
 * time, --phi-adaptive only, sampled members only,
 * SUSPECT/DEAD frozen until GC, self excluded, all-zero
 * while adapting before any sample, absent when not
 * adapting -- the ERR gap line already trails it since
 * 1.93.0 and does not gain it twice), so do the OK
 * LEAVE/META/RELOAD replies
 * (1.67.0; 1.94.0 trails the cluster time-at-margin
 * aggregate after the count as
 * phi_envelope_headroom_margin_cluster=<members>
 * <margin_samples> <samples> <share>, read fresh at reply
 * time, --phi-adaptive only, sampled members only,
 * SUSPECT/DEAD frozen until GC, self excluded, all-zero
 * while adapting before any sample, absent when not
 * adapting), and so do the MEMBERS/PEERS END lines
 * (1.68.0), the WATCH snapshot END line (1.69.0) and the
 * STATUS/METRICS/JSON/PROMETHEUS END lines (1.70.0;
 * 1.96.0 trails the cluster time-at-margin aggregate
 * after the count on those one-shot END lines, read
 * fresh at reply close, --phi-adaptive only, sampled
 * members only, SUSPECT/DEAD frozen until GC, self
 * excluded, all-zero while adapting before any sample,
 * absent when not adapting -- the WATCH snapshot END
 * already trails it since 1.90.0 and does not gain it
 * twice):
 * seeds with a re-JOIN retry pending, read fresh at
 * reply time, same gate as STATUS, always present, 0 a real
 * nothing-pending reading; WATCH EVENT lines trail it too
 * (1.71.0), frozen at record time instead of read fresh,
 * self included, and the persisted events file carries
 * it; an EVENT for a seed with a retry pending also
 * freezes " seed_rejoin_next_due_in_ms=N" (1.72.0) after
 * seed_rejoin_next_due_ms and before the pending count,
 * the countdown SNAPSHOT carries live (1.58.0), absent
 * for a healed seed; the existing reply text keeps its
 * position as the line's prefix. Commands:
 *
 *   MEMBERS
 *       One line per member, then END seed_rejoin_pending=N
 *       (pending count 1.68.0, read fresh; 1.96.0 trails
 *       the cluster time-at-margin aggregate after the
 *       count, read fresh at reply close, --phi-adaptive
 *       only, absent when not adapting):
 *       MEMBER <id> <incarnation> <ALIVE|SUSPECT|DEAD> <phi|'-'>
 *           <annotations|'-'>
 *       phi is the peer's current phi value (two decimals) when
 *       phi-accrual is on and the peer has heartbeat history, '-'
 *       otherwise (including self, which has no phi history).
 *       Annotations are the member's comma-separated "k=v,k=v" list,
 *       '-' when it carries none.
 *   PEERS
 *       One line per member, then END seed_rejoin_pending=N
 *       (pending count 1.68.0, read fresh; 1.96.0 trails
 *       the cluster time-at-margin aggregate after the
 *       count, read fresh at reply close, --phi-adaptive
 *       only, absent when not adapting):
 *       PEER <id> <incarnation> <ALIVE|SUSPECT|DEAD> <last-seen-ms|'-'>
 *           <seed|peer-file|discovered|self>
 *       last-seen-ms is how many ms since this node last heard
 *       directly from the peer; '-' for self (it never probes
 *       itself) and for a peer never heard from (a seed that never
 *       answered). The source says where the peer came from: a
 *       --seed flag, the --peer-file roster, a peer removed from
 *       the file but kept because it was still ALIVE, or gossip /
 *       a JOIN from a peer the node was never told about
 *       (discovered). A peer named with both --seed and --peer-file
 *       reports as seed: the flag outranks the file.
 *   META <key=value>
 *       Set one annotation on this node itself (at most 8): OK
 *       <key=value> seed_rejoin_pending=N (pending count
 *       1.67.0, read fresh; 1.94.0 trails the cluster
 *       time-at-margin aggregate after the count, read fresh,
 *       --phi-adaptive only, absent when not adapting). The change is gossiped to the cluster with the
 *       next digest and persisted to the data dir, so it survives a
 *       restart. Bad syntax: ERR invalid meta <arg>; a ninth distinct
 *       key: ERR meta full (max 8); missing argument:
 *       ERR usage: META <key=value>.
 *   RELOAD
 *       Re-read --peer-file and merge it into the seed list — the
 *       same reload SIGHUP triggers, for an operator who cannot send
 *       the node a signal: OK peers=N added=A dropped=D kept=K
 *       bad=B seed_rejoin_pending=P (pending count 1.67.0,
 *       read fresh; 1.94.0 trails the cluster time-at-margin
 *       aggregate after the count, read fresh,
 *       --phi-adaptive only, absent when not adapting). peers is how many peers the file lists; added/dropped/
 *       kept are the merge outcome (a still-ALIVE peer removed from
 *       the file is kept, never dropped on the strength of a file
 *       edit alone); bad is how many lines were skipped as malformed.
 *       No --peer-file: ERR no peer file. Unreadable file:
 *       ERR cannot read peer file <path>: <reason>, and the old list
 *       is kept. See "Live peer-file reload".
 *   STATUS
 *       STATUS id=<self-id> uptime=<seconds> alive=N suspect=N dead=N
 *       total=N seed_rejoin_pending=N (1.97.0 trails the
 *       cluster time-at-margin aggregate after the count
 *       as phi_envelope_headroom_margin_cluster=<members>
 *       <margin_samples> <samples> <share>, read from the
 *       same snapshot as the counts, --phi-adaptive only,
 *       sampled members only, SUSPECT/DEAD frozen until
 *       GC, self excluded, all-zero while adapting before
 *       any sample, absent when not adapting), then
 *       END seed_rejoin_pending=N (pending count 1.70.0, read
 *       fresh; 1.96.0 trails the cluster time-at-margin
 *       aggregate after the count, read fresh at reply
 *       close, --phi-adaptive only, absent when not
 *       adapting). The trailing
 *       pending count (1.60.0) is the 1.59.0 seed-retry count:
 *       seeds with a re-JOIN retry pending, GC'd included, 0 a
 *       real nothing-pending reading.
 *   LEAVE <member-id>
 *       Force-remove a member from the table: OK <id>
 *       seed_rejoin_pending=N (pending count 1.67.0, read
 *       fresh; 1.94.0 trails the cluster time-at-margin
 *       aggregate after the count, read fresh,
 *       --phi-adaptive only, absent when not adapting). The removal is
 *       recorded as a tombstone and gossiped as DEAD, so peers mark the
 *       member DEAD and GC it on their own retention timer; a live
 *       member refutes by bumping its incarnation and comes back.
 *       Unknown member: ERR unknown member <id>. Self: ERR cannot
 *       leave self. Missing id: ERR usage: LEAVE <member-id>.
 *   METRICS
 *       One line of failure-detector metrics, then
 *       END seed_rejoin_pending=N (pending count 1.70.0, read
 *       fresh; 1.96.0 trails the cluster time-at-margin
 *       aggregate after the count, read fresh at reply
 *       close, --phi-adaptive only, absent when not
 *       adapting):
 *       METRICS suspected=N dead=N refutes=N joins=N
 *           adaptive_fast_cycles=N
 *           detect_latency_ms mean=X max=Y samples=N
 *           suspect_to_dead_ms mean=X max=Y samples=N hist=[a,b,c,d,e]
 *           slow_peers=N quiet_peers=N low_probe_rate_peers=N
 *           peer_file=<path|'-'> last_reload=<unix|'-'>
 *           last_mtime=<unix|'-'> pf_peers=<N|'-'> pf_added=<N|'-'>
 *           pf_dropped=<N|'-'> pf_kept=<N|'-'> pf_bad=<N|'-'>
 *           watch_subscribers=<N> watch_sessions=<N>
 *           watch_delivered=<N> watch_filtered=<N> watch_dropped=<N>
 *           watch_event_log_cap=<N> gossip_digest_size=<N>
 *           phi_threshold=<N.NN>
 *       detect_latency_ms is last-direct-contact -> SUSPECT for
 *       suspicions this node detected itself (mean/max in ms, "-" when
 *       there are no samples); suspect_to_dead_ms is SUSPECT -> DEAD.
 *       adaptive_fast_cycles counts probe cycles that ran at the fast
 *       interval because a peer was SUSPECT (see "Adaptive probe
 *       interval").
 *       indirect_expired (1.3.0) counts relayed indirect probes whose
 *       target never answered, so the pending relay entry was swept
 *       after 2 x the ack timeout instead of sitting in the relay
 *       table forever (see "Relayed indirect probes expire"). JSON
 *       carries the same count as "indirect_expired" in the metrics
 *       object, and PROMETHEUS as pulse_indirect_expired_total.
 *       indirect_dropped (1.4.0) counts PING_REQs this node could
 *       not take on as a relay because all 32 relay slots were
 *       taken — each one dropped with no indirect probe sent to
 *       its target (see "Dropped indirect probes"). JSON carries
 *       the same count as "indirect_dropped" in the metrics
 *       object, and PROMETHEUS as pulse_indirect_dropped_total.
 *       indirect_forwarded (1.5.0) counts relayed indirect probes
 *       whose target answered, so this node forwarded the ACK
 *       back to the requester (see "Forwarded indirect probes").
 *       JSON carries the same count as "indirect_forwarded" in
 *       the metrics object, and PROMETHEUS as
 *       pulse_indirect_forwarded_total.
 *       indirect_requested (1.6.0) counts PING_REQs this node
 *       sent as a requester — one per PING_REQ datagram, so one
 *       escalation to two relays counts two — because a direct
 *       probe went unanswered (see "Requested indirect probes").
 *       JSON carries the same count as "indirect_requested" in
 *       the metrics object, and PROMETHEUS as
 *       pulse_indirect_requested_total.
 *       indirect_answered (1.7.0) counts direct probes answered
 *       after this node escalated them to indirect probes — the
 *       ack timeout fired and the PING_REQs went out, but the
 *       ACK arrived before the suspect timeout, so the peer was
 *       not suspected (see "Indirect probes answered after
 *       escalation"). JSON carries the same count as
 *       "indirect_answered" in the metrics object, and
 *       PROMETHEUS as pulse_indirect_answered_total.
 *       indirect_unanswered (1.8.0) counts direct probes never
 *       answered after this node escalated them to indirect
 *       probes — the ack timeout fired and the PING_REQs went
 *       out, but no ACK arrived before the suspect timeout, so
 *       the peer was suspected (see "Indirect probes unanswered
 *       after escalation"). JSON carries the same count as
 *       "indirect_unanswered" in the metrics object, and
 *       PROMETHEUS as pulse_indirect_unanswered_total.
 *       indirect_relayless (1.9.0) counts direct probes escalated
 *       with no relay available to ask — the ack timeout fired
 *       and the escalation was attempted, but the relay pick
 *       found no peer, so no PING_REQ went out and the probe
 *       expired unanswered at twice the ack timeout (see
 *       "Indirect probes with no relay"). JSON carries the same
 *       count as "indirect_relayless" in the metrics object,
 *       and PROMETHEUS as pulse_indirect_relayless_total.
 *       Per-member indirect counters (1.10.0): the same four
 *       requester-side counts split by target member — one
 *       "INDIRECT <id> <requested> <answered> <unanswered>
 *       <relayless>" line per member with any indirect count
 *       after the SUSPECTDEAD lines in METRICS, the four fields
 *       per member in JSON right after probes_answered (always
 *       numbers, 0 for self and a peer never escalated about),
 *       and labelled pulse_member_indirect_*_total counters in
 *       PROMETHEUS under the same any-count rule (see
 *       "Per-member indirect counters"). Per-member relay
 *       counters (1.12.0): the relay-side counts
 *       (indirect_forwarded / indirect_expired /
 *       indirect_dropped) split by the target member the
 *       relayed probe was about — one "RELAY <id> <forwarded>
 *       <expired> <dropped>" line per member with any relay
 *       count after the INDIRECT lines in METRICS, the three
 *       relay_* fields per member in JSON right after
 *       indirect_relayless (always numbers, 0 for self and a
 *       peer nobody asked this node to relay about), and
 *       labelled pulse_member_relay_*_total counters in
 *       PROMETHEUS under the same any-count rule (see
 *       "Per-member relay counters").
 *       Transitions learned from gossip bump the counts but add no
 *       latency sample, so samples can be smaller than the counts.
 *       slow_peers is how many members currently count as slow: mean
 *       probe RTT above --slow-peer-rtt-ms (0 when the warning is
 *       disabled; see "Slow-peer warning").
 *       quiet_peers (0.62.0) is how many members currently count as
 *       quiet: ALIVE with a last-contact age above --quiet-peer-ms
 *       (0 when the warning is disabled; see "Quiet-peer early
 *       warning"). low_probe_rate_peers (0.68.0) is how many
 *       members currently count as low-probe-rate: ALIVE with a
 *       recent probe success rate below --low-probe-rate-frac (0
 *       when the warning is disabled; see "Low-probe-rate
 *       alert"). flap_rate_peers (0.76.0) is how many members
 *       currently count as flap-rate: ALIVE with at least
 *       --flap-rate-threshold completed flap cycles in the last
 *       10 minutes (0 when the warning is disabled; see
 *       "Flap-rate alert").
 *       The peer-file fields (0.28.0) are the --peer-file state: the
 *       path, the wall-clock time of the last successful load or
 *       reload, the file's mtime at that load, and the counts from
 *       that load (the same numbers as the PEERFILE RELOAD log line).
 *       All of them are "-" when the node runs without --peer-file.
 *       watch_subscribers (0.33.0) is how many WATCH streams are
 *       connected right now, and watch_sessions is how many WATCH
 *       sessions the node has served since startup — so an operator
 *       can see how many consumers are attached to the event
 *       stream, and whether any ever were. A client that went away
 *       drops out of the current count within about a second; the
 *       session count only ever grows.
 *       Delivery / drop counts (0.34.0): watch_delivered is how
 *       many EVENT lines WATCH streams have sent in total,
 *       watch_filtered is how many events streams consumed but
 *       skipped because their type/id filter excluded them, and
 *       watch_dropped is how many events streams lost because
 *       they had already scrolled out of the bounded event ring
 *       before the stream could consume them — a replay GAP, or a
 *       mid-stream gap that ends the stream with an ERR. All three
 *       are lifetime totals, including what live streams have
 *       done so far; JSON also carries the same three counts per
 *       currently-connected stream, so an operator can tell which
 *       consumer is falling behind instead of only that some
 *       consumer is. A stream that filters heavily is not a
 *       stream in trouble: filtered events were excluded on
 *       purpose, while a growing dropped count means a consumer
 *       is not keeping up with the cluster.
 *       watch_paused (0.37.0) is how many WATCH streams are
 *       paused right now: a paused stream is still connected and
 *       still counts as a subscriber, it just is not consuming
 *       events — see "WATCH PAUSE / WATCH RESUME" below.
 *       watch_event_log_cap (0.36.0) is how many events the WATCH
 *       event ring holds — the --event-log-cap the node started
 *       with, 128 by default — so an operator can see how far
 *       back a replay can reach before a GAP, and whether the
 *       node is running a bigger or smaller ring than the
 *       default. JSON carries the same cap, and PROMETHEUS as
 *       pulse_watch_event_log_cap.
 *       gossip_digest_size (0.41.0) is how many members one gossip
 *       round's digest covers — the --gossip-digest-size the node
 *       started with, 16 by default — so an operator can see
 *       whether the node is trading convergence speed for
 *       bandwidth. JSON carries the same size as a top-level
 *       "gossip_digest_size", and PROMETHEUS as
 *       pulse_gossip_digest_size.
 *       phi_threshold (0.45.0) is the phi value at which a peer is
 *       suspected — the --phi-threshold the node started with,
 *       8.0 by default, two decimals like PROMETHEUS's
 *       pulse_phi_threshold gauge — so a text-protocol consumer
 *       can judge a rising PHI line against the threshold that
 *       actually fires the suspicion instead of hard-coding 8.0.
 *       It is emitted always, like the other config gauges,
 *       whether or not --phi-accrual is on.
 *       Per-seed seed-rejoin breakdown (0.54.0): the seed_rejoins
 *       total rides with "seed_rejoins_by_seed=<id>=N,<id>=N"
 *       right after it — one entry per seed that has been
 *       re-joined, in first-rejoin order, "-" when no seed has
 *       been re-joined yet — so an operator polling the text
 *       protocol can see which seed a node keeps rejoining
 *       instead of only how often the retry fires; the counts
 *       sum to seed_rejoins. Per-seed last rejoin (0.55.0):
 *       "seed_last_rejoin_ms_by_seed=<id>=N,<id>=N" rides right
 *       after the breakdown — the wall-clock time of each seed's
 *       most recent re-JOIN, as unix milliseconds, "-" under the
 *       same rule — so an operator can also tell when each seed
 *       was last retried; a seed that was never re-joined has no
 *       entry in either, never a fabricated zero. Per-seed
 *       rejoin backoff (0.56.0):
 *       "seed_rejoin_backoff_ms_by_seed=<id>=N,<id>=N" rides
 *       right after the last-rejoin timestamps — the delay in ms
 *       the node will wait before the next re-JOIN to each seed,
 *       "-" under the same rule; 0 while the seed is ALIVE (no
 *       backoff pending), the scheduled delay while it is down
 *       and being backed off. Per-seed rejoin failures
 *       (1.46.0): "seed_rejoin_failures_by_seed=<id>=N,<id>=N"
 *       rides right after the backoff delays -- each seed's
 *       current consecutive unanswered re-JOIN streak, the
 *       exact policy state behind the jittered delay, "-" under
 *       the same rule; 0 while the seed is ALIVE (streak
 *       reset), climbing by one per unanswered attempt.
 *       Per-seed last-rejoin ages (1.51.0):
 *       "seed_last_rejoin_age_ms_by_seed=<id>=N,<id>=N"
 *       rides right after the failure streaks -- each
 *       seed's most recent re-JOIN aged against wall-clock
 *       now, in ms, "-" under the same rule; a recovered
 *       seed keeps ageing (its timestamp is kept while
 *       streak and wait reset), and every re-joined seed
 *       rides even after GC, unlike the cluster age
 *       histogram (1.50.0), which samples the table.
 *       Per-seed next-rejoin due times (1.53.0):
 *       "seed_rejoin_next_due_ms_by_seed=<id>=N,<id>=N"
 *       rides right after the last-rejoin ages -- when
 *       each seed's next re-JOIN is due as wall-clock
 *       unix ms (last attempt plus the scheduled wait,
 *       derived; the monotonic deadline is never
 *       printed), "-" under the same rule; 0 while the
 *       seed is ALIVE and no retry is pending, and up to
 *       a second early from the stored timestamp's
 *       whole-second truncation. Per-seed next-rejoin
 *       countdowns (1.57.0):
 *       "seed_rejoin_next_due_in_ms_by_seed=<id>=N,<id>=N"
 *       rides right after the due times -- the time in
 *       ms still remaining until each pending seed's
 *       next re-JOIN (due minus now, clamped to 0 past
 *       the deadline), naming the seed the cluster
 *       next-due-in histogram (1.56.0) only buckets;
 *       only seeds with a retry pending ride, "-" when
 *       none is (a recovered seed drops out instead of
 *       reading a due-now 0), every pending seed even
 *       after GC. Pending seed retries (1.59.0):
 *       "seed_rejoin_pending=N" rides right after the
 *       countdowns -- how many seeds have a re-JOIN retry
 *       pending, the count behind the countdown map
 *       (GC'd seeds included), 0 a real nothing-pending
 *       reading to alert on without counting map entries.
 *       Per-member phi (0.44.0): after the METRICS line, one
 *       "PHI <id> <value>" line per member that has a phi — phi
 *       mode on, not self, heartbeat history with at least
 *       PULSE_PHI_MIN_SAMPLES intervals — the live phi at reply
 *       time, two decimals like JSON's "phi" and PROMETHEUS's
 *       pulse_member_phi, so the phi trio is complete: an
 *       operator polling the text protocol can watch a peer's
 *       phi rise without parsing JSON or scraping Prometheus.
 *       A node without --phi-accrual emits no PHI line at all,
 *       and a peer never heard from has none either; a dead
 *       member keeps its last-known phi until GC.
 *       Per-member effective phi threshold in METRICS
 *       (1.74.0): after the PHI lines, one
 *       "PHITHRESHOLDEFFECTIVE <id> <value>" line per
 *       non-self member -- the adaptive bar that member is
 *       judged against, two decimals, the same value and
 *       gate JSON reports as "phi_threshold_effective"
 *       (1.1.0) and WATCH SNAPSHOT trails live (1.73.0):
 *       --phi-adaptive and phi mode on, non-self. Unlike
 *       PHI it needs no heartbeat history -- a peer with
 *       none yet carries the configured floor, the
 *       threshold that would fire -- and a DEAD member
 *       keeps its last bar until GC. Absent entirely when
 *       not adapting, never a fabricated zero, so a
 *       text-protocol consumer can judge a PHI line
 *       against the bar that actually fires.
 *       Per-member phi history in METRICS (0.86.0): after the
 *       PHI lines, one "PHIHIST <id> <latest> <max> <samples>
 *       [a,b,c,d,e,f]" line per member with at least one
 *       sampled phi value (raw phi buckets trailing since
 *       1.29.0: <=0.5, (0.5,1], (1,2], (2,4], (4,8], >8,
 *       summing to samples) —
 *       the latest probe-cycle sample, the maximum over the
 *       window, and how many of the 16 slots are filled, the
 *       same values JSON reports as "phi_history" and
 *       PROMETHEUS as pulse_member_phi_history_latest / _max /
 *       _samples, so a text-protocol consumer can see how far
 *       a peer's phi climbed instead of only its live value.
 *       The rule is the same as the history gauges: phi mode
 *       on, not self, heartbeat history with at least
 *       PULSE_PHI_MIN_SAMPLES intervals, and at least one
 *       sample taken; a DEAD member keeps its frozen history
 *       until GC.
 *       Per-member effective-threshold history summary in
 *       METRICS (1.79.0): after the PHIHIST lines, one
 *       "PHITHRESHOLDEFFECTIVEHISTORY <id> <latest> <max>
 *       <samples> [a,b,c,d,e,f]" line per sampled member --
 *       the bars JSON reports as
 *       "phi_threshold_effective_history" (1.78.0)
 *       summarised like PHIHIST, raw buckets on the cluster
 *       bounds (<=2, (2,4], (4,6], (6,8], (8,10], >10)
 *       summing to samples, PROMETHEUS as
 *       pulse_member_phi_threshold_effective_history_latest /
 *       _max / _samples plus the cumulative
 *       pulse_member_phi_threshold_effective_history
 *       histogram. Same gate as the live bar: --phi-adaptive
 *       and phi mode on, non-self, at least one sample, no
 *       heartbeat history needed; SUSPECT/DEAD keep the
 *       frozen summary until GC; absent entirely (HELP/TYPE
 *       included in PROMETHEUS) when not adapting.
 *       Per-member envelope-headroom history summary in
 *       METRICS (1.83.0): after the
 *       PHITHRESHOLDEFFECTIVEHISTORY lines, one
 *       "PHIENVELOPEHEADROOMHISTORY <id> <latest> <min>
 *       <samples> [a,b,c,d,e,f]" line per sampled member --
 *       the headrooms JSON reports as
 *       "phi_envelope_headroom_history" (1.82.0) summarised
 *       like the bar history but with minimum (headroom
 *       fails downward), raw buckets on the cluster
 *       headroom bounds (<=2, (2,3], (3,4], (4,6], (6,8],
 *       >8) summing to samples, PROMETHEUS as
 *       pulse_member_phi_envelope_headroom_history_latest /
 *       _min / _samples plus the cumulative
 *       pulse_member_phi_envelope_headroom_history
 *       histogram. Same gate: --phi-adaptive and phi mode
 *       on, non-self, at least one sample; SUSPECT/DEAD
 *       frozen until GC; absent entirely (HELP/TYPE
 *       included) when not adapting.
 *       Per-member time-at-margin in METRICS (1.87.0):
 *       after the PHIENVELOPEHEADROOMHISTORY lines, one
 *       "PHIENVELOPEHEADROOMMARGIN <id> <margin_samples>
 *       <share>" line per sampled member -- the count/share
 *       JSON reports as
 *       "phi_envelope_headroom_margin_samples" / "_share"
 *       (1.86.0), share to four decimals, PROMETHEUS as
 *       pulse_member_phi_envelope_headroom_margin_samples /
 *       _share gauges. Same gate: --phi-adaptive and phi
 *       mode on, non-self, at least one sample;
 *       SUSPECT/DEAD frozen until GC; absent entirely
 *       (HELP/TYPE included) when not adapting.
 *       Cluster time at margin (1.89.0): the per-member
 *       sampled windows aggregated cluster-wide -- sampled
 *       non-self members, exact-margin samples and every
 *       sampled headroom summed over their windows, and the
 *       margin share to four decimals (SUSPECT/DEAD frozen
 *       until GC, self/unsampled excluded) -- as a
 *       "PHIENVELOPEHEADROOMMARGINHIST <members>
 *       <margin_samples> <samples> <share>" line after the
 *       PHIENVELOPEHEADROOMMARGIN lines in METRICS,
 *       "phi_envelope_headroom_margin":{"members":N,
 *       "margin_samples":M,"samples":S,"share":X} in the
 *       JSON metrics object (after phi_envelope_headroom,
 *       before probe_rate), and
 *       pulse_phi_envelope_headroom_margin_members /
 *       _margin_samples / _total_samples / _share gauges in
 *       PROMETHEUS after the per-member margin gauges.
 *       Always present, all zeros when not adapting (the
 *       per-member lines/gauges are absent then), like the
 *       cluster histograms. Cluster-level, so no per-member
 *       SNAPSHOT/EVENT field.
 *       Suspicion age per member (0.58.0): after the PHIHIST lines,
 *       one "SUSPECT <id> <ms>" line per SUSPECT member — how
 *       long the member has been suspected, in ms, the same
 *       value JSON reports as "suspect_ms" and PROMETHEUS as
 *       pulse_member_suspect_ms. The age grows while the member
 *       sits SUSPECT and the member drops off the list the
 *       moment it revives or goes DEAD; ALIVE and DEAD members
 *       have no line, so an absent line says "not suspected".
 *       Time since last contact per member (0.59.0): after the
 *       SUSPECT lines, one "LASTSEEN <id> <ms>" line per member
 *       heard from — how long since this node last heard from
 *       the member, in ms, the same value JSON reports as
 *       "last_seen_ms" and PROMETHEUS as
 *       pulse_member_last_seen_ms. Self has no line (its
 *       last_seen is just startup time) and a peer never heard
 *       from has none either; a DEAD member keeps its line
 *       until GC, the age growing — how long it has been silent.
 *       Per-member probe RTT (0.63.0): after the LASTSEEN
 *       lines, one "RTT <id> <last_ms> <mean_ms>" line per
 *       member that has answered a probe — the last and mean
 *       direct-probe round-trip time in ms, the same values
 *       JSON reports as "rtt_ms" / "rtt_mean_ms" and
 *       PROMETHEUS as pulse_member_rtt_ms /
 *       pulse_member_rtt_mean_ms, so the RTT trio is complete:
 *       an operator polling the text protocol can watch a
 *       peer's RTT climb without parsing JSON or scraping
 *       Prometheus. Self and a peer never heard from have no
 *       line (rtt_ms is -1 until a probe is answered); a 0 is
 *       a real sub-millisecond probe, not a missing one; a
 *       DEAD member keeps its last RTT until GC.
 *       Per-member probe-RTT histogram in METRICS (0.85.0):
 *       after the RTT lines, one "RTTHIST <id> [a,b,c,d,e]"
 *       line per member that has answered a probe — the raw
 *       bucket counts behind the per-member PROMETHEUS histogram
 *       and JSON's "rtt_hist", over the same five buckets as the
 *       global probe_rtt_ms hist, raw counts like that hist
 *       rather than cumulative like PROMETHEUS, so the five
 *       buckets sum to probes_answered for the same member.
 *       Self and a peer never heard from have no line, under the
 *       same rule as the RTT line; a DEAD member keeps its frozen
 *       histogram until GC.
 *       Per-member probe counts (0.66.0): after the RTTHIST lines,
 *       one "PROBES <id> <sent> <answered>" line per member
 *       that has been probed — how many direct probes this node
 *       sent to the peer and how many were answered, the probe
 *       success rate, the same values JSON reports as
 *       "probes_sent" / "probes_answered" and PROMETHEUS as
 *       pulse_member_probes_sent_total /
 *       pulse_member_probes_answered_total. A peer probed but
 *       never answered still has a line (sent climbing,
 *       answered 0); self and a peer never probed have none;
 *       a DEAD member keeps its counts until GC.
 *       Low-probe-rate warning (0.68.0): after the PROBES lines,
 *       one "LOWRATE <id> <rate>" line per member that counts
 *       as low-probe-rate — ALIVE, at least
 *       PULSE_PROBE_WINDOW_MIN direct probes in its window, and
 *       a recent success rate below --low-probe-rate-frac — the
 *       rate itself, two decimals, the same value JSON reports
 *       as "probe_rate" and PROMETHEUS as
 *       pulse_member_probe_rate. A peer whose rate is at or
 *       above the threshold, a peer never probed, and a SUSPECT
 *       or DEAD peer have no line; self never probes itself and
 *       has none either.
 *       Flap-rate warning (0.76.0): after the FLAP lines, one
 *       "FLAPRATE <id> <flaps>" line per member that counts as
 *       flap-rate — ALIVE, with at least --flap-rate-threshold
 *       completed flap cycles in the last 10 minutes — the
 *       recent count itself, the same value JSON reports as
 *       "flaps_10m" and PROMETHEUS as pulse_member_flaps_10m.
 *       A peer below the threshold, a peer that never flapped,
 *       and a SUSPECT or DEAD peer have no line; self never
 *       suspects itself and has none either.
 *       Gossip traffic counters (0.80.0): after the FLAPRATE
 *       lines, one "TRAFFIC <id>
 *       sent=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N
 *       recv=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N"
 *       line per member with any traffic at all — how many
 *       messages of each kind this node sent to the peer and
 *       received from it, the same values JSON reports as the
 *       "traffic" object and PROMETHEUS as
 *       pulse_member_traffic_sent_total /
 *       pulse_member_traffic_recv_total. All six kinds ride on
 *       every line, even at 0, so the line is a fixed schema;
 *       self exchanges nothing with itself except a startup
 *       JOIN and its SYNC reply, when it lists itself as a
 *       seed — so self's line, when present, carries only join
 *       and sync; a peer never exchanged with has none; a DEAD
 *       member keeps its counts until GC.
 *       Per-member detection latency (0.81.0): after the TRAFFIC
 *       lines, one "DETECT <id> <last_ms> <mean_ms> <max_ms>
 *       <samples>" line per member with at least one locally
 *       measured suspicion — the last, mean and worst
 *       last-direct-contact -> SUSPECT latency, and how many
 *       suspicions the mean is over — and one "SUSPECTDEAD <id>
 *       <last_ms> <mean_ms> <max_ms> <samples>" line per member
 *       with at least one locally swept death — the last, mean
 *       and worst SUSPECT -> DEAD duration, and how many deaths
 *       the mean is over — the same values JSON reports as
 *       "detect_ms" / "detect_mean_ms" / "detect_max_ms" /
 *       "detect_samples" and "suspect_dead_ms" /
 *       "suspect_dead_mean_ms" / "suspect_dead_max_ms" /
 *       "suspect_dead_samples", and PROMETHEUS as
 *       pulse_member_detect_ms / pulse_member_detect_mean_ms /
 *       pulse_member_detect_max_ms / pulse_member_detect_samples
 *       and pulse_member_suspect_dead_ms /
 *       pulse_member_suspect_dead_mean_ms /
 *       pulse_member_suspect_dead_max_ms /
 *       pulse_member_suspect_dead_samples. A peer never heard
 *       from before it was suspected has no DETECT line: it has
 *       no heartbeat gap to measure, never a fabricated value —
 *       though it can still carry a SUSPECTDEAD line, since the
 *       sweep measures from when this node marked it SUSPECT; a
 *       death learned from gossip directly adds no sample to
 *       either, like the global latencies. Self never suspects
 *       itself and has no line; a DEAD member keeps its values
 *       until GC. Per-member refute latency (1.27.0): after the
 *       SUSPECTDEAD lines, one "REFUTE <id> <last> <mean> <max>
 *       <samples> [hist]" line per locally refuted member; JSON
 *       refute_ms/mean/max/samples/hist, PROMETHEUS
 *       pulse_member_refute_* gauges + histogram, SNAPSHOT/EVENT
 *       frozen refute_* fields. Gossiped refutations add no sample.
 *       Per-member detect/suspect-dead histograms (1.28.0): DETECT/
 *       SUSPECTDEAD lines trail raw [hist], JSON detect_hist/
 *       suspect_dead_hist (null unsampled), PROMETHEUS cumulative
 *       pulse_member_detect_latency_ms / pulse_member_suspect_dead_
 *       latency_ms, SNAPSHOT/EVENT frozen detect_hist=/
 *       suspect_dead_hist= after the matching aggregates.
 *       Per-member phi histogram (1.29.0): JSON phi_hist_buckets
 *       (raw six buckets, null gated/unsampled), PHIHIST trails
 *       [a,b,c,d,e,f], SNAPSHOT/EVENT frozen phi_hist_buckets=
 *       after phi_hist; PROMETHEUS cumulative histogram already
 *       existed (pulse_member_phi_history).
 *       Per-member probe-rate histogram (1.30.0): JSON
 *       probe_rate_hist_buckets (raw six buckets <=0.5,
 *       (0.5,0.75], (0.75,0.9], (0.9,0.95], (0.95,1], >1, null
 *       self/unsampled), RATEHIST trails [a,b,c,d,e,f],
 *       SNAPSHOT/EVENT frozen probe_rate_hist_buckets= after
 *       probe_rate_hist; PROMETHEUS cumulative histogram already
 *       existed (pulse_member_probe_rate_history).
 *       Cluster last-gossip-age histogram (1.31.0): the current
 *       per-member last-gossip ages as one distribution -- raw
 *       six buckets (<=100, (100,500], (500,1000], (1000,5000],
 *       (5000,30000], >30000 ms, bound in its own bucket) summing
 *       to the non-self members heard gossiping from (DEAD until
 *       GC, never-heard excluded) -- as a "LASTGOSSIPHIST
 *       [a,b,c,d,e,f] <members>" line after the LASTGOSSIP lines
 *       in METRICS, "last_gossip_age_ms":{"members":N,"hist":[...]}
 *       in the JSON metrics object, and the cumulative
 *       pulse_last_gossip_age_ms histogram (_sum/_count) in
 *       PROMETHEUS. Always present, all zeros / 0 members before
 *       any gossip arrives. A snapshot of current ages, not a
 *       lifetime counter; cluster-level, so no per-member
 *       SNAPSHOT/EVENT field.
 *       Cluster last-seen-age histogram (1.32.0): the current
 *       per-member last-contact ages as one distribution -- raw
 *       six buckets (<=100, (100,500], (500,1000], (1000,5000],
 *       (5000,30000], >30000 ms, same bounds as the last-gossip
 *       histogram, bound in its own bucket) summing to the
 *       non-self members heard from (DEAD until GC, never-heard
 *       excluded) -- as a "LASTSEENHIST [a,b,c,d,e,f] <members>"
 *       line after the LASTSEEN lines in METRICS,
 *       "last_seen_age_ms":{"members":N,"hist":[...]} in the JSON
 *       metrics object, and the cumulative pulse_last_seen_age_ms
 *       histogram (_sum/_count) in PROMETHEUS. Always present,
 *       all zeros / 0 members before any contact. A snapshot of
 *       current ages, not a lifetime counter; cluster-level, so
 *       no per-member SNAPSHOT/EVENT field.
 *       Cluster suspect-age histogram (1.33.0): the current
 *       per-member suspicion ages as one distribution -- raw
 *       six buckets (<=50, (50,100], (100,200], (200,300],
 *       (300,1000], >1000 ms, bound in its own bucket; finer
 *       than the last-seen bounds because a suspicion normally
 *       lives under the 300 ms default suspect timeout) summing
 *       to the non-self SUSPECT members (ALIVE/DEAD excluded) --
 *       as a "SUSPECTHIST [a,b,c,d,e,f] <members>" line after
 *       the SUSPECT lines in METRICS,
 *       "suspect_age_ms":{"members":N,"hist":[...]} in the JSON
 *       metrics object (before last_seen_age_ms), and the
 *       cumulative pulse_suspect_age_ms histogram (_sum/_count)
 *       in PROMETHEUS. Always present, all zeros / 0 members
 *       when nobody is suspected. Snapshot, not lifetime;
 *       cluster-level, no per-member SNAPSHOT/EVENT field.
 *       Cluster probe-rate histogram (1.34.0): the current
 *       per-member live windowed probe success rates as one
 *       distribution -- raw six buckets (<=0.5, (0.5,0.75],
 *       (0.75,0.9], (0.9,0.95], (0.95,1], >1 structurally 0,
 *       same bounds as the per-member sampled-history histogram,
 *       bound in its own bucket) summing to the non-self members
 *       with a probe in their window (SUSPECT/DEAD keep their
 *       last rate until GC; self/never-probed excluded) -- as a
 *       "PROBERATEHIST [a,b,c,d,e,f] <members>" line after the
 *       LOWRATE lines in METRICS,
 *       "probe_rate":{"members":N,"hist":[...]} in the JSON
 *       metrics object (before suspect_age_ms), and the
 *       cumulative pulse_probe_rate histogram (_sum/_count) in
 *       PROMETHEUS. Always present, all zeros / 0 members before
 *       any probe. Snapshot of current rates, not the sampled
 *       history and not a lifetime counter; cluster-level, no
 *       per-member SNAPSHOT/EVENT field.
 *       Cluster phi histogram (1.35.0): the current per-member
 *       live phi values as one distribution -- raw six buckets
 *       (<=0.5, (0.5,1], (1,2], (2,4], (4,8], >8, same bounds
 *       as the per-member sampled-history histogram, bound in
 *       its own bucket) summing to the non-self members with
 *       heartbeat history (SUSPECT/DEAD phi keeps growing until
 *       GC; self/never-heard excluded) -- as a
 *       "CLUSTERPHIHIST [a,b,c,d,e,f] <members>" line after the
 *       PHI lines in METRICS, "phi":{"members":N,"hist":[...]}
 *       in the JSON metrics object (before probe_rate), and the
 *       cumulative pulse_phi histogram (_sum/_count) in
 *       PROMETHEUS. Always present, all zeros / 0 members with
 *       phi mode off or before any heartbeat history. Snapshot
 *       of current phi, not the sampled history and not a
 *       lifetime counter; cluster-level, no per-member
 *       SNAPSHOT/EVENT field.
 *       Cluster effective-threshold histogram (1.76.0): the
 *       current per-member adaptive bars
 *       (phi_threshold_effective) as one distribution -- raw
 *       six buckets (<=2, (2,4], (4,6], (6,8], (8,10], >10;
 *       8 the default floor, (8,10] a lifted bar, >10 a floor
 *       above the default, bound in its own bucket) summing
 *       to every non-self member (no heartbeat history
 *       needed, the floor before any envelope is learned;
 *       SUSPECT/DEAD keep their last bar until GC; self
 *       excluded) -- as a "PHITHRESHOLDEFFECTIVEHIST
 *       [a,b,c,d,e,f] <members>" line after the
 *       PHITHRESHOLDEFFECTIVE lines in METRICS,
 *       "phi_threshold_effective":{"members":N,"hist":[...]}
 *       in the JSON metrics object (after phi, before
 *       probe_rate), and the cumulative
 *       pulse_phi_threshold_effective histogram (_sum/_count)
 *       in PROMETHEUS after the per-member gauge. Always
 *       present, all zeros / 0 members when not adapting
 *       (the per-member lines/gauge are absent then).
 *       Snapshot of current bars, not a lifetime counter;
 *       cluster-level, no per-member SNAPSHOT/EVENT field.
 *       Cluster envelope-headroom histogram (1.77.0): the
 *       current per-member envelope headroom (effective bar
 *       minus healthy envelope) as one distribution -- raw
 *       six buckets (<=2, (2,3], (3,4], (4,6], (6,8], >8;
 *       <=2 is the 2.0 adaptive margin itself, an
 *       envelope-driven bar, >8 a floor above the default,
 *       bound in its own bucket) summing to every non-self
 *       member (no heartbeat history needed, envelope 0
 *       reading the floor; SUSPECT/DEAD keep their last
 *       envelope until GC; self excluded) -- as a
 *       "PHIENVELOPEHEADROOMHIST [a,b,c,d,e,f] <members>"
 *       line after the PHITHRESHOLDEFFECTIVEHIST line in
 *       METRICS, "phi_envelope_headroom":{"members":N,
 *       "hist":[...]} in the JSON metrics object (after
 *       phi_threshold_effective, before probe_rate), and
 *       the cumulative pulse_phi_envelope_headroom
 *       histogram (_sum/_count) in PROMETHEUS after
 *       pulse_phi_threshold_effective. Always present, all
 *       zeros / 0 members when not adapting. Snapshot of
 *       current headroom, not a lifetime counter;
 *       cluster-level, no per-member SNAPSHOT/EVENT field.
 *       Cluster RTT-mean histogram (1.36.0): the current
 *       per-member mean probe RTTs as one distribution -- raw
 *       six buckets (<=1, (1,5], (5,10], (10,50], (50,100],
 *       >100 ms, bound in its own bucket; first four bounds on
 *       the probe-RTT sample scale, 100 the default ack
 *       timeout) summing to the non-self members that have
 *       answered a probe (SUSPECT/DEAD keep their last mean
 *       until GC; self/never-answered excluded) -- as a
 *       "RTTMEANHIST [a,b,c,d,e,f] <members>" line after the
 *       RTT lines in METRICS,
 *       "rtt_mean_ms":{"members":N,"hist":[...]} in the JSON
 *       metrics object (before phi), and the cumulative
 *       pulse_rtt_mean_ms histogram (_sum/_count) in
 *       PROMETHEUS. Always present, all zeros / 0 members
 *       before any probe is answered. Snapshot of current
 *       means, not the lifetime sample histogram; cluster-
 *       level, no per-member SNAPSHOT/EVENT field.
 *       Cluster flap-count histogram (1.37.0): the current
 *       per-member lifetime flap counts as one distribution
 *       -- raw six buckets (<=0, (0,1], (1,3], (3,5],
 *       (5,10], >10, bound in its own bucket) summing to
 *       every non-self member (never-flapped counted at 0,
 *       since flap_count is always a number; SUSPECT/DEAD
 *       keep their count until GC; self excluded) -- as a
 *       "FLAPHIST [a,b,c,d,e,f] <members>" line after the
 *       FLAP lines in METRICS,
 *       "flap_count":{"members":N,"hist":[...]} in the JSON
 *       metrics object (before rtt_mean_ms), and the
 *       cumulative pulse_flap_count histogram (_sum/_count)
 *       in PROMETHEUS. Always present, all zeros / 0 members
 *       when the table holds only self. Snapshot of the
 *       lifetime counts, not the recent flaps_10m window;
 *       cluster-level, no per-member SNAPSHOT/EVENT field.
 *       Cluster flaps-10m histogram (1.38.0): the current
 *       per-member recent flap counts (cycles completed in
 *       the last 10 minutes) as one distribution -- raw six
 *       buckets (<=0, (0,1], (1,3], (3,5], (5,10], >10,
 *       bound in its own bucket, same bounds as the
 *       flap-count histogram so the two shapes read on one
 *       scale) summing to every non-self member (quiet
 *       counted at 0, since flaps_10m is always a number,
 *       and flaps aged out of the window back at 0;
 *       SUSPECT/DEAD keep their recent count until GC or
 *       the window slides past; self excluded) -- as a
 *       "FLAPS10MHIST [a,b,c,d,e,f] <members>" line after
 *       the FLAPHIST line in METRICS,
 *       "flaps_10m":{"members":N,"hist":[...]} in the JSON
 *       metrics object (after flap_count, before
 *       rtt_mean_ms), and the cumulative pulse_flaps_10m
 *       histogram (_sum/_count) in PROMETHEUS. Always
 *       present, all zeros / 0 members when the table holds
 *       only self. Snapshot of the recent window, not the
 *       lifetime counts; cluster-level, no per-member
 *       SNAPSHOT/EVENT field.
 *       Cluster traffic-totals histograms (1.39.0): the
 *       current per-member lifetime gossip traffic totals,
 *       sent and received separately on one scale, as two
 *       distributions -- raw six buckets (<=0, (0,10],
 *       (10,100], (100,1000], (1000,10000], >10000, bound
 *       in its own bucket) each summing to every non-self
 *       member (never exchanged counted at 0, since the
 *       totals are always numbers; a peer probed but never
 *       heard from climbs the sent shape while sitting at
 *       <=0 received; SUSPECT/DEAD keep their totals until
 *       GC; self excluded) -- as "TRAFFICSENTHIST
 *       [a,b,c,d,e,f] <members>" and "TRAFFICRECVHIST
 *       [a,b,c,d,e,f] <members>" lines after the TRAFFIC
 *       lines in METRICS, "traffic_sent" / "traffic_recv"
 *       {"members":N,"hist":[...]} in the JSON metrics
 *       object (after flaps_10m, before rtt_mean_ms), and
 *       the cumulative pulse_traffic_sent /
 *       pulse_traffic_recv histograms (_sum/_count) in
 *       PROMETHEUS. Always present, all zeros / 0 members
 *       when the table holds only self. Snapshot of the
 *       lifetime totals; cluster-level, no per-member
 *       SNAPSHOT/EVENT field.
 *       Cluster seed-rejoin-backoff histogram (1.44.0): the
 *       current per-member seed-rejoin backoff delays (every
 *       non-self member; never re-joined / not a seed /
 *       recovered-and-reset at 0, SUSPECT/DEAD until GC,
 *       self excluded) bucketed raw on the schedule's own
 *       steps (<=0, (0,5000], (5000,10000], (10000,20000],
 *       (20000,30000], >30000 ms, bound in its own bucket)
 *       summing to <members> -- as a "SEEDREJOINBACKOFFHIST
 *       [a,b,c,d,e,f] <members>" line after the
 *       SEEDREJOINHIST line in METRICS,
 *       "seed_rejoin_backoff_ms_hist" {"members":N,
 *       "hist":[...]} in the JSON metrics object (after
 *       seed_rejoins_hist, before rtt_mean_ms), and the
 *       cumulative pulse_seed_rejoin_backoff_ms_hist
 *       histogram (_sum/_count) in PROMETHEUS. Always
 *       present, all zeros / 0 members when the table holds
 *       only self. Snapshot of the current (jittered)
 *       delays; cluster-level, no per-member SNAPSHOT/EVENT
 *       field.
 *       Cluster seed-rejoin-failures histogram (1.45.0):
 *       the current per-member consecutive unanswered
 *       re-JOIN counts (every non-self member; never
 *       re-joined / not a seed / recovered-and-reset at 0,
 *       SUSPECT/DEAD until GC, self excluded) bucketed raw
 *       on the schedule's own stages in attempts (<=0,
 *       (0,1], (1,2], (2,3], (3,10], >10, bound in its own
 *       bucket) summing to <members> -- as a
 *       "SEEDREJOINFAILURESHIST [a,b,c,d,e,f] <members>"
 *       line after the SEEDREJOINBACKOFFHIST line in
 *       METRICS, "seed_rejoin_failures_hist"
 *       {"members":N,"hist":[...]} in the JSON metrics
 *       object (after seed_rejoin_backoff_ms_hist, before
 *       rtt_mean_ms), and the cumulative
 *       pulse_seed_rejoin_failures_hist histogram
 *       (_sum/_count) in PROMETHEUS. Always present, all
 *       zeros / 0 members when the table holds only self.
 *       Snapshot of the current (exact, never jittered)
 *       streaks; cluster-level, no per-member
 *       SNAPSHOT/EVENT field.
 *       Cluster seed-last-rejoin-age histogram (1.50.0):
 *       the current per-member ages of the most recent
 *       re-JOIN (now minus the per-seed last-rejoin
 *       timestamp; only re-joined seeds still in the table
 *       counted -- never re-joined / not a seed has no
 *       last attempt and is excluded, never at age 0,
 *       recovered seeds keep ageing right, SUSPECT/DEAD
 *       until GC, self excluded) bucketed raw on the
 *       schedule's own steps plus a minute (<=5000,
 *       (5000,10000], (10000,20000], (20000,30000],
 *       (30000,60000], >60000 ms, bound in its own
 *       bucket) summing to <members> -- as a
 *       "SEEDLASTREJOINAGEHIST [a,b,c,d,e,f] <members>"
 *       line after the SEEDREJOINFAILURESHIST line in
 *       METRICS, "seed_last_rejoin_age_ms_hist"
 *       {"members":N,"hist":[...]} in the JSON metrics
 *       object (after seed_rejoin_failures_hist, before
 *       rtt_mean_ms), and the cumulative
 *       pulse_seed_last_rejoin_age_ms_hist histogram
 *       (_sum/_count) in PROMETHEUS. Always present, all
 *       zeros / 0 members when no re-joined seed is in
 *       the table. Snapshot of the current ages;
 *       cluster-level, no per-member SNAPSHOT/EVENT
 *       field.
 *       Cluster seed-rejoin next-due-in histogram (1.56.0):
 *       the current per-member times until the next re-JOIN
 *       fires (the per-seed next-due time minus now; only
 *       seeds still in the table with a retry pending
 *       counted -- never re-joined / not a seed / recovered-
 *       and-reset has no time-until-next and is excluded,
 *       never at 0, a passed deadline clamped to 0,
 *       SUSPECT/DEAD until GC, self excluded) bucketed raw
 *       on the backoff histogram's own bounds (<=0,
 *       (0,5000], (5000,10000], (10000,20000],
 *       (20000,30000], >30000 ms, bound in its own bucket)
 *       summing to <members> -- as a
 *       "SEEDREJOINNEXTDUEINHIST [a,b,c,d,e,f] <members>"
 *       line after the SEEDLASTREJOINAGEHIST line in
 *       METRICS, "seed_rejoin_next_due_in_ms_hist"
 *       {"members":N,"hist":[...]} in the JSON metrics
 *       object (after seed_last_rejoin_age_ms_hist, before
 *       rtt_mean_ms), and the cumulative
 *       pulse_seed_rejoin_next_due_in_ms_hist histogram
 *       (_sum/_count) in PROMETHEUS. Always present, all
 *       zeros / 0 members when no seed in the table awaits
 *       a retry. Snapshot of the current remaining waits;
 *       cluster-level, no per-member SNAPSHOT/EVENT
 *       field.
 *   JSON
 *       STATUS, MEMBERS and METRICS combined into one machine-readable
 *       JSON object on a single line, then
 *       END seed_rejoin_pending=N (pending count 1.70.0, read
 *       fresh; 1.96.0 trails the cluster time-at-margin
 *       aggregate after the count, read fresh at reply
 *       close, --phi-adaptive only, absent when not
 *       adapting). Member phi is a number
 *       when phi-accrual is on and the peer has heartbeat history,
 *       null otherwise (including self). Latency means are null when
 *       there are no samples; max is 0 then. Each member also carries
 *       "meta": its annotations as a JSON object ({} when it has
 *       none), "rtt_ms" / "rtt_mean_ms" (null until a probe has been
 *       answered), "rtt_max_ms" (0.64.0: the worst single probe,
 *       null under the same rule) and "rtt_hist" (0.84.0: the raw
 *       bucket counts behind the per-member PROMETHEUS histogram
 *       — [a,b,c,d,e] over the same five buckets as the global
 *       probe_rtt_ms hist, null until a probe has been answered,
 *       like rtt_ms — so a JSON consumer can see the tail per
 *       peer without scraping Prometheus), "slow" (true when the peer's mean probe RTT is
 *       above --slow-peer-rtt-ms, false otherwise), "suspect_ms"
 *       (0.58.0: how long the member has been SUSPECT, in ms — null
 *       unless the member is SUSPECT — so a consumer can judge how
 *       close it is to the suspect timeout), "last_seen_ms"
 *       (0.59.0: how long since this node last heard from the
 *       member, in ms — null for self and for a peer never heard
 *       from — so a consumer can see a peer going quiet before
 *       the suspicion fires, and how long a DEAD member has been
 *       silent), "source" (where
 *       the peer came from: "seed", "peer-file", "discovered" or
 *       "self" — the same provenance PEERS reports, so a peer-file
 *       peer is distinguishable from a discovered one),
 *       "probes_sent" / "probes_answered" (0.66.0: how many
 *       direct probes this node sent to the peer and how many
 *       were answered — the probe success rate — always numbers,
 *       never null: 0 sent for self and for a peer never probed,
 *       sent climbing with answered 0 for a peer probed but
 *       never answered; answered always equals the number of
 *       RTT samples), "low_probe_rate" (0.68.0: true when the
 *       peer is ALIVE and its recent probe success rate is
 *       below --low-probe-rate-frac, false otherwise — self and
 *       a peer never probed are always false) and "probe_rate"
 *       (0.68.0: the recent success rate itself, answered /
 *       sent over the last PULSE_PROBE_WINDOW direct probes,
 *       two decimals — null until the first probe to the peer
 *       goes out, and always null for self — so a consumer can
 *       see how far below the threshold a flagged peer sits,
 *       and a DEAD member keeps its last window rate until GC),
 *       and "traffic" (0.80.0: how many messages of each kind
 *       this node sent to the peer and received from it, as
 *       {"sent":{"ping":N,"ack":N,"ping_req":N,"join":N,
 *       "gossip":N,"sync":N},"recv":{...}} — always present,
 *       always numbers, never null: 0 for a peer never exchanged
 *       with; self's ping, ack, ping_req and gossip are 0 — it
 *       never probes or gossips with itself — but it can carry
 *       join and sync when it lists itself as a seed; a DEAD
 *       member keeps its counts until GC), and "detect_ms" /
 *       "detect_mean_ms" / "detect_max_ms" / "detect_samples"
 *       (0.81.0: the last, mean and worst locally measured
 *       last-direct-contact -> SUSPECT latency, and how many
 *       suspicions the mean is over — the per-member split of
 *       the global detect_latency_ms, so a consumer can see
 *       which peer is slow to detect; the last / mean / max are
 *       null until the first sample lands, like rtt_ms, and the
 *       sample count is always a number, 0 for self and for a
 *       peer never suspected — a peer never heard from before
 *       it was suspected has no detect sample, never a
 *       fabricated value, since it has no heartbeat gap to
 *       measure) and "suspect_dead_ms" /
 *       "suspect_dead_mean_ms" / "suspect_dead_max_ms" /
 *       "suspect_dead_samples" (0.81.0: the last, mean and worst
 *       locally measured SUSPECT -> DEAD duration, and how many
 *       deaths the mean is over — the per-member split of the
 *       global suspect_to_dead_ms; null / 0 under the same rule,
 *       and a peer never heard from can still carry a sample
 *       here, since the sweep measures from when this node
 *       marked it SUSPECT; a DEAD member keeps its values until
 *       GC), and the
 *       metrics object carries "slow_peers" (how many members are
 *       slow) and "quiet_peers" (0.62.0: how many members are
 *       quiet) and "low_probe_rate_peers" (0.68.0: how many
 *       members count as low-probe-rate) and "flap_rate_peers"
 *       (0.76.0: how many members count as flap-rate). Each
 *       member also carries "flap_rate" (0.76.0: true when the
 *       peer is ALIVE and its completed flap cycles in the last
 *       10 minutes reach --flap-rate-threshold, false
 *       otherwise — self and a peer that never flapped are
 *       always false).
 *       (0.54.0): the per-seed breakdown of "seed_rejoins" as an
 *       object — {"127.0.0.1:17101":2} — or {} when no seed has
 *       been re-joined yet, so a JSON consumer can see which seed
 *       a node keeps rejoining. The metrics object also carries
 *       "seed_last_rejoin_ms" (0.55.0): the same shape, but the
 *       wall-clock time of each seed's most recent re-JOIN as unix
 *       milliseconds — {"127.0.0.1:17101":1700000100000} — or {}
 *       when no seed has been re-joined yet, so a JSON consumer
 *       can tell when each seed was last retried; a seed that was
 *       never re-joined has no key in either. The metrics object
 *       also carries "seed_rejoin_backoff_ms" (0.56.0): the same
 *       shape, but the delay in ms the node will wait before the
 *       next re-JOIN to each seed — {"127.0.0.1:17101":10000} —
 *       or {} when no seed has been re-joined yet; 0 while the
 *       seed is ALIVE, the scheduled delay while it is down.
 *       The metrics object also carries
 *       "seed_last_rejoin_age_ms" (1.51.0): the same shape,
 *       but each seed's most recent re-JOIN aged against
 *       wall-clock now, in ms —
 *       {"127.0.0.1:17101":3000} — or {} when no seed has
 *       been re-joined yet, right after
 *       "seed_rejoin_failures"; a recovered seed keeps
 *       ageing, and every re-joined seed rides even after
 *       GC, unlike the cluster age histogram (1.50.0). The
 *       metrics object also carries
 *       "seed_rejoin_next_due_ms" (1.53.0): the same
 *       shape, but when each seed's next re-JOIN is due
 *       as wall-clock unix ms -- last attempt plus the
 *       scheduled wait, derived -- {"127.0.0.1:17101":
 *       1700000110000} -- or {} when no seed has been
 *       re-joined yet, right after
 *       "seed_last_rejoin_age_ms"; 0 while the seed is
 *       ALIVE and no retry is pending, up to a second
 *       early from whole-second truncation. The metrics
 *       object also carries "seed_rejoin_next_due_in_ms"
 *       (1.57.0): the same shape, but the time in ms
 *       still remaining until each pending seed's next
 *       re-JOIN -- due minus now, clamped to 0 past the
 *       deadline -- {"127.0.0.1:17101":7000} -- right
 *       after "seed_rejoin_next_due_ms"; only seeds with
 *       a retry pending ride, {} when none is, naming
 *       the seed the cluster next-due-in histogram
 *       (1.56.0) only buckets. The metrics object also
 *       carries "seed_rejoin_pending" (1.59.0): how many
 *       seeds have a re-JOIN retry pending, right after
 *       the countdown object -- the count behind it,
 *       GC'd seeds included, 0 when nothing is pending.
 *       The same count also rides at the top level
 *       (1.61.0), right after "total" and before
 *       "members", mirroring the STATUS fields the header
 *       already carries (seed_rejoin_pending trailing
 *       STATUS since 1.60.0), so a header-only consumer
 *       need not dig into the metrics object; same gate,
 *       0 always present. The cluster time-at-margin
 *       aggregate also rides at the top level (1.98.0)
 *       as "phi_envelope_headroom_margin_cluster":
 *       {"members":N,"margin_samples":N,"samples":N,
 *       "share":X} right after "seed_rejoin_pending",
 *       before "members", mirroring the STATUS body
 *       reading (1.97.0) -- sampled members only,
 *       SUSPECT/DEAD frozen until GC, self excluded,
 *       all-zero while adapting before any sample,
 *       null when not adapting; computed once from the
 *       reply snapshot and reused for the metrics-object
 *       copy ("phi_envelope_headroom_margin", 1.89.0,
 *       kept, always present all zeros when not
 *       adapting), so the two always agree.
 *       A top-level "peer_file" object carries the --peer-file
 *       state (path, last_reload / last_mtime as unix seconds, and
 *       the counts from the last load), or null when the node runs
 *       without --peer-file. A top-level "watch" object (0.33.0)
 *       carries "subscribers" (how many WATCH streams are connected
 *       right now) and "sessions" (how many WATCH sessions the node
 *       has served since startup), plus the delivery / drop counts
 *       (0.34.0): "delivered" (EVENT lines sent in total),
 *       "filtered" (events skipped by a stream's filter) and
 *       "dropped" (events lost to a gap in the event ring), and
 *       "paused" (0.37.0, how many WATCH streams are paused right
 *       now — a paused stream is still connected, it just is not
 *       consuming events), and
 *       "event_log_cap" (0.36.0, how many events the WATCH ring
 *       holds — the --event-log-cap the node started with, 128 by
 *       default), and a "streams" array with the same three
 *       counts per currently-connected stream, keyed by its
 *       "session" number, plus "paused" per stream. A top-level
 *       "gossip_digest_size" (0.41.0) carries how many members
 *       one gossip round's digest covers — the
 *       --gossip-digest-size the node started with, 16 by
 *       default. A top-level "phi_threshold" (0.46.0) carries
 *       the phi value at which a peer is suspected — the
 *       --phi-threshold the node started with, 8.0 by default,
 *       two decimals like METRICS and PROMETHEUS — emitted
 *       always, whether or not --phi-accrual is on, so a JSON
 *       consumer can judge a rising per-member "phi" against
 *       the threshold that actually fires the suspicion. Each member
 *       also carries "phi_threshold_effective_history"
 *       (1.78.0) after "phi_threshold_effective" -- the
 *       last 16 sampled adaptive bars as [[age_ms, bar],
 *       ...] pairs, oldest first, the phi_history shape,
 *       sampled by the prober once per cycle while the
 *       peer is ALIVE under --phi-adaptive, so the bar's
 *       climb and decay ride beside its live value; null
 *       under the live bar's gate (not adapting, phi mode
 *       off, self), "[]" before the first sample lands,
 *       frozen for a SUSPECT/DEAD member until GC. Each
 *       member also carries "phi_envelope_headroom_history"
 *       (1.82.0) after "phi_threshold_effective_history" --
 *       the last 16 sampled headrooms (bar minus healthy
 *       envelope) as [[age_ms, headroom], ...] pairs,
 *       oldest first, sampled beside the bar at the same
 *       instant each cycle, so each sampled bar pairs with
 *       the spare it was judged with (the envelope itself
 *       rides on no surface); same gate and freezing as
 *       the bar history. Each member also carries
 *       "phi_envelope_headroom_margin_samples" and
 *       "phi_envelope_headroom_margin_share" (1.86.0)
 *       after the headroom history -- how many sampled
 *       headrooms sit at the 2.0 adaptive margin itself
 *       (headroom never falls below the margin) and
 *       their share of the sampled window to four
 *       decimals; same gate, null before the first sample
 *       (no window, no share), frozen with the ring. Each
 *       member also carries the
 *       seed-rejoin fields (1.55.0, countdown 1.58.0)
 *       after the margin fields --
 *       "seed_rejoins", "seed_rejoin_failures",
 *       "seed_rejoin_backoff_ms", "seed_last_rejoin_ms",
 *       "seed_last_rejoin_age_ms", "seed_rejoin_next_due_ms"
 *       and "seed_rejoin_next_due_in_ms", the WATCH SNAPSHOT
 *       values on the member object itself, so no join
 *       against the metrics object's per-seed maps is
 *       needed; all seven are null for self, a non-seed and
 *       a seed never re-joined, numbers for a re-joined seed
 *       still in the table (streak, wait and due 0 while
 *       ALIVE, timestamp kept, age ageing), except the
 *       countdown, which is a number only while a retry is
 *       pending (due minus now, clamped to 0 past the
 *       deadline) and null once healed, and a GC'd seed
 *       rides only in the per-seed maps.
 *   PROMETHEUS
 *       The same values METRICS and JSON report, as Prometheus text
 *       exposition format, then END seed_rejoin_pending=N
 *       (pending count 1.70.0, read fresh; 1.96.0 trails
 *       the cluster time-at-margin aggregate after the
 *       count, read fresh at reply close, --phi-adaptive
 *       only, absent when not adapting). Each metric family
 *       carries a
 *       "# HELP" and "# TYPE" line: membership counts, slow peers,
 *       uptime and current watch subscribers as gauges; the
 *       lifetime transition totals (suspected, dead, refutes,
 *       joins, adaptive fast cycles, suspect refuted, watch
 *       sessions and the watch delivery / drop counts) as counters;
 *       the seed-rejoin counter (0.53.0, per-seed 0.54.0) rides
 *       as "pulse_seed_rejoin_total" with one labelled sample per
 *       seed that has been re-joined
 *       ("pulse_seed_rejoin_total{seed=\"<id>\"} N") — a seed never
 *       re-joined has no line, and a node that re-joined nothing
 *       emits the HELP/TYPE pair with no samples — so a scraper
 *       can alert on a single seed that keeps being rejoined;
 *       the wall-clock time of each seed's most recent re-JOIN
 *       rides as "pulse_seed_last_rejoin_ms" (0.55.0), one
 *       labelled gauge sample per re-joined seed, as unix
 *       milliseconds — a seed never re-joined has no line, never
 *       a fabricated zero — so a scraper can tell a retry that is
 *       still firing from one that stopped when the cluster
 *       merged; the delay before the next re-JOIN to each seed
 *       rides as "pulse_seed_rejoin_backoff_ms" (0.56.0), one
 *       labelled gauge sample per re-joined seed, in ms — 0
 *       while the seed is ALIVE, the scheduled delay while it is
 *       down — so a scraper can tell a seed still at the 5 s base
 *       from one backed off to the 30 s cap; the age of
 *       each seed's most recent re-JOIN rides as
 *       "pulse_seed_last_rejoin_age_ms" (1.51.0), one
 *       labelled gauge sample per re-joined seed, in ms —
 *       a seed never re-joined has no line, never a
 *       fabricated zero, and a recovered seed keeps
 *       ageing — so a scraper can tell a retry firing now
 *       from a timestamp that is history without ageing
 *       the raw timestamp itself; when each seed's next
 *       re-JOIN is due rides as
 *       "pulse_seed_rejoin_next_due_ms" (1.53.0), one
 *       labelled gauge sample per re-joined seed, as
 *       wall-clock unix milliseconds (last attempt plus
 *       the scheduled wait, derived; 0 while ALIVE with
 *       no retry pending, never-re-joined no line, up to
 *       a second early) — so a scraper can alert on a
 *       deadline already past; the time still remaining
 *       until each pending seed's next re-JOIN rides as
 *       "pulse_seed_rejoin_next_due_in_ms" (1.57.0), one
 *       labelled gauge sample per seed with a retry
 *       pending, in ms (due minus now, clamped to 0
 *       past the deadline; a recovered seed has no line
 *       instead of a due-now 0) — so a scraper can name
 *       the seed about to fire; how many seeds have a
 *       retry pending rides as "pulse_seed_rejoin_pending"
 *       (1.59.0), an unlabelled gauge always emitted (0
 *       included) -- so a scraper alerts on any seed still
 *       unreachable without counting labelled series; the
 *       event ring capacity (pulse_watch_event_log_cap, 0.36.0)
 *       as a gauge; the paused-stream count (pulse_watch_paused,
 *       0.37.0) as a gauge; the gossip digest size
 *       (pulse_gossip_digest_size, 0.41.0) as a gauge; the phi
 *       suspicion threshold (pulse_phi_threshold, 0.43.0) as a
 *       gauge — the --phi-threshold the node started with, 8.0
 *       by default, so a scraper can alert on a rising
 *       pulse_member_phi against the threshold that actually
 *       fires the suspicion; the three
 *       latency groups as mean/max/samples
 *       and max are 0 with no samples — Prometheus has no null —
 *       and the samples gauge says whether the mean is real); the
 *       detection latency also as a real histogram (the same five
 *       buckets METRICS reports as hist, cumulative, with _sum and
 *       _count), and since 1.25.0 the SUSPECT -> DEAD duration
 *       the same way (pulse_suspect_to_dead_ms histogram, same
 *       bounds, _sum and _count), and since 1.26.0 the refute
 *       latency the same way (pulse_refute_latency_ms histogram,
 *       same bounds, _sum and _count). Each member rides as a
 *       "pulse_member_info" gauge
 *       (1, labelled by member, state and source). The last and
 *       mean probe RTT per member ride as "pulse_member_rtt_ms"
 *       and "pulse_member_rtt_mean_ms" gauges (0.40.0), one line
 *       per member that has answered a probe. How many direct
 *       probes each member was sent and answered rides as
 *       "pulse_member_probes_sent_total" and
 *       "pulse_member_probes_answered_total" counters (0.66.0),
 *       one labelled sample per member that has been probed — a
 *       peer probed but never answered still has a sample (sent
 *       climbing, answered 0); self and a peer never probed have
 *       none; a DEAD member keeps its counters until GC. How many
 *       messages of each kind this node sent to each member and
 *       received from it rides as
 *       "pulse_member_traffic_sent_total" and
 *       "pulse_member_traffic_recv_total" counters (0.80.0),
 *       labelled by member and kind — one sample per member and
 *       kind with a count above 0; a kind never exchanged has no
 *       series, self has series only for join and sync, when it
 *       lists itself as a seed, and a DEAD member keeps its series
 *       until GC. How long detection took for each peer rides as
 *       "pulse_member_detect_ms" / "pulse_member_detect_mean_ms" /
 *       "pulse_member_detect_max_ms" / "pulse_member_detect_samples"
 *       gauges (0.81.0) — the last, mean and worst locally
 *       measured last-direct-contact -> SUSPECT latency, and how
 *       many suspicions the mean is over — one line per member
 *       with at least one locally measured suspicion; a peer
 *       never heard from before it was suspected has no series,
 *       self never suspects itself and has none, and a DEAD
 *       member keeps its gauges until GC. How long each peer sat
 *       SUSPECT before the sweep declared it DEAD rides as
 *       "pulse_member_suspect_dead_ms" /
 *       "pulse_member_suspect_dead_mean_ms" /
 *       "pulse_member_suspect_dead_max_ms" /
 *       "pulse_member_suspect_dead_samples" gauges (0.81.0) —
 *       the last, mean and worst locally measured SUSPECT ->
 *       DEAD duration, and how many deaths the mean is over —
 *       one line per member with at least one locally swept
 *       death, under the same rule: a suspicion first learned
 *       from gossip still gets a series once the sweep declares
 *       it DEAD, a death learned from gossip directly adds no
 *       sample, self has none, and a DEAD member keeps its
 *       gauges until GC. How long each
 *       SUSPECT member has been suspected rides as a
 *       "pulse_member_suspect_ms" gauge (0.58.0), one line per
 *       SUSPECT member — the same value JSON reports as
 *       "suspect_ms" and METRICS as a SUSPECT line — so a scraper
 *       can alert on a suspicion nearing the suspect timeout
 *       instead of only on the DEAD transition; ALIVE and DEAD
 *       members have no line. How long since this node last heard
 *       from each member rides as a "pulse_member_last_seen_ms"
 *       gauge (0.59.0), one line per member heard from — the same
 *       value JSON reports as "last_seen_ms" and METRICS as a
 *       LASTSEEN line — so a scraper can alert on a peer going
 *       quiet before the suspicion fires; self and a peer never
 *       heard from have no line, and a DEAD member keeps its
 *       gauge until GC, the value growing. How many members
 *       count as low-probe-rate rides as a "pulse_low_probe_rate_peers"
 *       gauge (0.68.0) — ALIVE members whose recent probe success
 *       rate is below --low-probe-rate-frac, 0 when the warning
 *       is disabled — and the rate itself rides as a
 *       "pulse_member_probe_rate" gauge, one line per member with
 *       at least one direct probe in its window, two decimals
 *       like JSON's "probe_rate" — so a scraper can alert on a
 *       peer answering one probe in ten instead of only on the
 *       count; self and a peer never probed have no line, and a
 *       DEAD member keeps its last window rate until GC. How many
 *       members count as flap-rate rides as a
 *       "pulse_flap_rate_peers" gauge (0.76.0) — ALIVE members
 *       whose completed flap cycles in the last 10 minutes reach
 *       --flap-rate-threshold, 0 when the warning is disabled —
 *       so a scraper can alert on a member flapping right now
 *       instead of only on the per-member flap counts; the
 *       per-member count itself already rides as
 *       pulse_member_flaps_10m. The phi
 *       failure-detector value per member rides as a
 *       "pulse_member_phi" gauge (0.42.0), one line per member
 *       that has a phi — phi mode on, not self, heartbeat history
 *       with at least PULSE_PHI_MIN_SAMPLES intervals — two
 *       decimals like JSON; a node without --phi-accrual emits no
 *       such line. The adaptive bar that member is judged against
 *       rides as a "pulse_member_phi_threshold_effective" gauge
 *       (1.75.0), one line per non-self member -- the same value
 *       and gate JSON reports as "phi_threshold_effective"
 *       (1.1.0), WATCH SNAPSHOT trails live (1.73.0) and METRICS
 *       carries as PHITHRESHOLDEFFECTIVE (1.74.0): --phi-adaptive
 *       and phi mode on. Unlike pulse_member_phi it needs no
 *       heartbeat history -- a peer with none yet carries the
 *       configured floor -- and a DEAD member keeps its last bar
 *       until GC. Absent entirely, HELP/TYPE included, when not
 *       adapting, never a fabricated zero. The peer-file
 *       gauges (peers / added / dropped / kept / bad from the last
 *       load, last_reload / last_mtime as unix seconds) are only
 *       emitted when the node runs with --peer-file: an absent
 *       metric is how Prometheus says "not applicable". This is
 *       the exposition format, not an HTTP endpoint — scrape it
 *       with pulse-ctl, or point a scraper at a tiny exporter
 *       that forwards the command.
 *   WATCH [types] [ids] [FROM <seq>]
 *       A long-lived stream of membership events, for tooling that
 *       watches a cluster instead of polling MEMBERS or JSON once a
 *       second. The reply starts with "OK watching
 *       seed_rejoin_pending=N" (pending count 1.62.0: seeds
 *       with a re-JOIN retry pending at connect time, the
 *       STATUS/JSON-header count, always present, 0 a real
 *       nothing-pending reading; 1.90.0 trails the cluster
 *       time-at-margin aggregate JSON/METRICS/PROMETHEUS
 *       carry, 1.89.0, as
 *       phi_envelope_headroom_margin_cluster=<members>
 *       <margin_samples> <samples> <share> after the count
 *       -- cluster state once on the header, not per
 *       SNAPSHOT/EVENT line, --phi-adaptive only, sampled
 *       members only, SUSPECT/DEAD frozen until GC, self
 *       excluded, all-zero while adapting before any
 *       sample, absent when not adapting), then one
 *       SNAPSHOT line per member — id, incarnation, state,
 *       last-seen-ms (or '-') and source, the PEERS shape, plus
 *       the member's live counters as trailing key=value fields
 *       (1.15.0: probes_sent/probes_answered, flaps_10m/
 *       flap_count, traffic_sent/traffic_recv totals,
 *       indirect_*, relay_* and seed_rejoins; 1.16.0 adds
 *       rtt_mean_ms, rtt_hist, rtt_ms/rtt_max_ms, detect_ms/
 *       suspect_dead_ms and their mean/max/samples aggregates;
 *       1.17.0 adds phi (phi-accrual mode with heartbeat history
 *       only, the live value) before the probe counts and
 *       probe_rate (once a probe is in the recent window) after
 *       them; 1.18.0 adds traffic_sent_kinds/traffic_recv_kinds
 *       (six counts each, PING/ACK/PING_REQ/JOIN/GOSSIP/SYNC
 *       order, only after any datagram) after the suspect-dead
 *       aggregates; 1.19.0 adds suspect_ms (live suspicion
 *       age, SUSPECT members only) after probe_rate,
 *       probe_rate_hist (latest/min/samples, after a sampled
 *       probe cycle) after rtt_hist, and phi_hist
 *       (latest/max/samples, the phi gate plus a sample)
 *       after the suspect-dead aggregates; 1.20.0 adds
 *       last_gossip_ms (live age since gossip last arrived
 *       from the member, only when heard gossiping from)
 *       after probe_rate_hist; 1.21.0 adds
 *       meta=<k=v,k=v> (the member's annotations, after the
 *       per-kind traffic and before the indirect counters,
 *       only when it carries at least one — self included,
 *       the one field self does carry); 1.22.0 adds
 *       phi_hist_list=[[age_ms,phi],...] (every sampled pair,
 *       oldest first, the phi_hist gate) after the per-kind
 *       traffic and before the metadata; 1.23.0 adds
 *       probe_rate_hist_list=[[age_ms,rate],...] (every
 *       sampled pair, oldest first, the probe_rate_hist gate)
 *       after the phi-history list and before the metadata;
 *       1.47.0 adds seed_rejoin_failures (the live consecutive
 *       unanswered re-JOIN streak, 0 while ALIVE) right after
 *       seed_rejoins, under the same re-joined-seed gate, and
 *       the same field frozen on EVENT lines after
 *       seed_rejoins; 1.48.0 adds seed_rejoin_backoff_ms (the
 *       live jittered delay before the next re-JOIN, 0 while
 *       ALIVE) right after seed_rejoin_failures, under the
 *       same gate, and the same field frozen on EVENT lines
 *       after seed_rejoin_failures; 1.49.0 adds
 *       seed_last_rejoin_ms (the wall-clock unix-ms time of
 *       the most recent re-JOIN, kept while ALIVE) right
 *       after seed_rejoin_backoff_ms, under the same gate,
 *       and the same field frozen on EVENT lines after
 *       seed_rejoin_backoff_ms; 1.52.0 adds
 *       seed_last_rejoin_age_ms (the age of that most
 *       recent re-JOIN, kept ageing while ALIVE) right
 *       after seed_last_rejoin_ms, under the same gate,
 *       and the same field frozen on EVENT lines after
 *       seed_last_rejoin_ms; 1.54.0 adds
 *       seed_rejoin_next_due_ms (when the next re-JOIN
 *       is due, 0 while ALIVE with no retry pending)
 *       right after seed_last_rejoin_age_ms, under the
 *       same gate, and the same field frozen on EVENT
 *       lines after seed_last_rejoin_age_ms; 1.58.0 adds
 *       seed_rejoin_next_due_in_ms (the live countdown
 *       to that due time, clamped to 0 past the
 *       deadline) right after seed_rejoin_next_due_ms
 *       on SNAPSHOT only, and only while a retry is
 *       pending -- a recovered seed carries no countdown
 *       rather than a due-now 0 (frozen on EVENT lines
 *       since 1.72.0); 1.73.0 adds
 *       phi_threshold_effective (the adaptive bar the
 *       member is judged against, --phi-adaptive only,
 *       the floor before any envelope is learned) trailing
 *       the SNAPSHOT line after the seed fields, and the
 *       same field frozen on EVENT lines before
 *       seed_rejoin_pending -- a locally raised SUSPECTED
 *       freezes the threshold that fired it, not the
 *       floor the envelope reset leaves behind; 1.80.0
 *       adds phi_threshold_effective_hist=<latest> <max>
 *       <samples> plus phi_threshold_effective_hist_buckets
 *       (the sampled-bar summary METRICS/PROMETHEUS carry,
 *       1.79.0, raw cluster-bound buckets summing to
 *       samples) trailing the live bar on SNAPSHOT and
 *       frozen after it on EVENT lines before
 *       seed_rejoin_pending, --phi-adaptive only and
 *       sampled-only, absent when not adapting/unsampled
 *       or on pre-1.80.0 persisted lines; 1.81.0 adds
 *       phi_threshold_effective_hist_list=[[age_ms,bar],
 *       ...] (the sampled pairs JSON carries, 1.78.0,
 *       oldest first) trailing the summary on SNAPSHOT
 *       and frozen after it on EVENT lines before
 *       seed_rejoin_pending, same gate, absent on
 *       pre-1.81.0 persisted lines; 1.84.0 adds
 *       phi_envelope_headroom_hist=<latest> <min>
 *       <samples> plus phi_envelope_headroom_hist_buckets
 *       (the sampled-headroom summary METRICS/PROMETHEUS
 *       carry, 1.83.0, raw cluster-headroom-bound buckets
 *       summing to samples, minimum not maximum --
 *       headroom fails downward) trailing the
 *       threshold-history list on SNAPSHOT and frozen
 *       after it on EVENT lines before
 *       seed_rejoin_pending, --phi-adaptive only and
 *       sampled-only, absent when not adapting/unsampled
 *       or on pre-1.84.0 persisted lines; 1.85.0 adds
 *       phi_envelope_headroom_hist_list=[[age_ms,
 *       headroom],...] (the sampled pairs JSON carries,
 *       1.82.0, oldest first) trailing the summary on
 *       SNAPSHOT and frozen after it on EVENT lines
 *       before seed_rejoin_pending, same gate, absent
 *       on pre-1.85.0 persisted lines; 1.88.0 adds
 *       phi_envelope_headroom_margin=<margin_samples>
 *       <share> (the time-at-margin count/share JSON
 *       1.86.0 and METRICS/PROMETHEUS 1.87.0 carry,
 *       share four decimals) trailing the headroom
 *       list on SNAPSHOT and frozen after it on EVENT
 *       lines before seed_rejoin_pending, same gate,
 *       absent on pre-1.88.0 persisted lines,
 *       in EVENT-log
 *       order, each group only
 *       when it has something to report, never a fabricated
 *       zero, self carrying no counters — the same names and order the
 *       EVENT log freezes them in) — then
 *       END seed_rejoin_pending=N (pending count 1.69.0, read
 *       fresh at the snapshot bracket's close, like the
 *       MEMBERS/PEERS END lines, 1.68.0; 1.90.0 trails the
 *       same cluster time-at-margin aggregate after the
 *       count, read fresh at the close, same gate), then
 *       one EVENT line
 *       per membership event as it happens:
 *       EVENT <seq> <JOINED|SUSPECTED|DEAD|REVIVED|DROPPED|REFUTED|QUIET|LOWRATE|RATEOK|QUIETOK|SLOW|SLOWOK|FLAPRATE|FLAPOK|FLAP>
 *       <id> <incarnation> <unix-seconds>. JOINED is a peer
 *       appearing in the table, SUSPECTED is ALIVE -> SUSPECT, DEAD
 *       is SUSPECT -> DEAD, REVIVED is a SUSPECT/DEAD peer coming
 *       back ALIVE, DROPPED is a peer leaving the table (GC after
 *       its retention, a LEAVE, or a peer-file reload drop),
 *       REFUTED is this node hearing itself SUSPECT/DEAD and bumping
 *       its incarnation, QUIET (0.62.0) is an ALIVE peer whose
 *       last-contact age crossed the quiet-peer threshold — the
 *       peer is still alive, it has just gone quiet — and LOWRATE
 *       (0.68.0) is an ALIVE peer whose recent probe success rate
 *       fell below the low-probe-rate threshold — the peer is
 *       still alive, it has just started answering too few of its
 *       probes — and RATEOK (0.69.0) is an ALIVE peer whose recent
 *       probe success rate recovered to the low-probe-rate
 *       threshold or above after a LOWRATE episode — the peer is
 *       still alive, it is answering enough of its probes again —
 *       and QUIETOK (0.72.0) is an ALIVE peer whose last-contact
 *       age dropped back to the quiet-peer threshold or below
 *       after a QUIET episode — the peer is still alive, it has
 *       been heard from again — and SLOW (0.73.0) is an ALIVE
 *       peer whose mean probe RTT crossed the slow-peer
 *       threshold — the peer is still alive, it has just started
 *       answering its probes slowly — and SLOWOK (0.73.0) is an
 *       ALIVE peer whose mean probe RTT recovered to the
 *       slow-peer threshold or below after a SLOW episode — the
 *       peer is still alive, it is answering fast enough again —
 *       and FLAPRATE (0.76.0) is an ALIVE peer whose completed
 *       flap cycles in the last 10 minutes reached the
 *       flap-rate threshold — the peer is still alive, it has
 *       just started flapping too fast — and FLAPOK (0.76.0) is
 *       an ALIVE peer whose flap count in the last 10 minutes
 *       fell back below the flap-rate threshold after a FLAPRATE
 *       episode — the peer is still alive, it has stopped
 *       flapping fast enough to warn about — and FLAP (0.79.0)
 *       is a member completing one flap cycle, ALIVE -> SUSPECT
 *       -> ALIVE or ALIVE -> SUSPECT -> DEAD — the cycle is
 *       over, and the event rides right after the REVIVED or
 *       DEAD event for the same transition, carrying how many
 *       flap cycles the peer has completed in total and how
 *       many fall inside the last 10 minutes. Every EVENT
 *       line trails " seed_rejoin_pending=N" (1.71.0, after
 *       seed_rejoin_next_due_in_ms / seed_rejoin_next_due_ms
 *       when present): seeds with a
 *       re-JOIN retry pending when the event was recorded,
 *       frozen like every other EVENT field and carried in
 *       the persisted events file, cluster-level so self
 *       carries it too, 0 a real nothing-pending reading;
 *       absent only on a pre-1.71.0 persisted line.
 *       While --phi-adaptive is on, every EVENT line
 *       also freezes the cluster time-at-margin
 *       aggregate (1.91.0) as
 *       phi_envelope_headroom_margin_cluster=<members>
 *       <margin_samples> <samples> <share> after the
 *       per-member margin field when present and before
 *       seed_rejoin_pending -- sampled members only,
 *       SUSPECT/DEAD frozen until GC, self excluded,
 *       all-zero before any sample, absent when not
 *       adapting or on a pre-1.91.0 persisted line. An
 *       EVENT whose member seed had a re-JOIN retry
 *       pending also trails
 *       " seed_rejoin_next_due_in_ms=N" (1.72.0, after
 *       seed_rejoin_next_due_ms, before the pending
 *       count): ms remaining until that retry fired at
 *       record time, clamped to 0 past the deadline,
 *       frozen like every other EVENT field and carried
 *       in the persisted events file; absent for a healed
 *       seed (never a due-now 0), self, a non-seed, and
 *       on a pre-1.72.0 persisted line.
 *       The connection
 *       stays open until the client closes it (or falls too far
 *       behind: the event log is a bounded ring, so a slow consumer
 *       gets "ERR gap: events lost, reconnect
 *       seed_rejoin_pending=N" (pending count 1.65.0, read fresh;
 *       1.93.0 trails the cluster time-at-margin aggregate
 *       after the count as
 *       phi_envelope_headroom_margin_cluster=<members>
 *       <margin_samples> <samples> <share>, read fresh at gap
 *       time, --phi-adaptive only, sampled members only,
 *       SUSPECT/DEAD frozen until GC, self excluded, all-zero
 *       while adapting before any sample, absent when not
 *       adapting)
 *       and must re-read the
 *       snapshot). Sequence numbers
 *       are 1-based and monotonic for the node's life; a jump in
 *       them means events were missed. The snapshot is taken after
 *       the latest sequence is read, so no event is ever lost
 *       between the two — an event in that window may appear both
 *       in the snapshot and in the stream, and a client dedupes by
 *       sequence number. WATCH runs on its own thread, so other
 *       control-plane commands keep answering while a client
 *       watches. No watch hooks: ERR watch not supported
 *       seed_rejoin_pending=N.
 *       A SUSPECTED event this node raised in phi-accrual mode
 *       carries a trailing " phi=<value>" (0.60.0) — the phi that
 *       crossed the threshold, two decimals. An event whose member
 *       was heard from carries a trailing " last_seen_ms=<ms>"
 *       (0.61.0) — the ms since this node last heard from the
 *       member when the event was recorded, the same value JSON
 *       reports as "last_seen_ms", frozen at the event so a
 *       replay still shows how quiet the peer was when the
 *       transition happened — after the phi field when both are
 *       present. Self, a member never heard from, and a member
 *       already gone from the table when the event was recorded
 *       carry no field: an absent value, never a fabricated
 *       zero. An event whose member was probed carries trailing
 *       " probes_sent=<n> probes_answered=<n>" (0.67.0) — how
 *       many direct probes this node had sent the member and how
 *       many were answered when the event was recorded, the same
 *       values JSON reports as "probes_sent" / "probes_answered"
 *       and METRICS as a PROBES line, frozen at the event so a
 *       replay still shows how many probes went unanswered before
 *       a SUSPECTED fired — after the last_seen_ms field when it
 *       is present. Self, a member never probed, and a member
 *       already gone from the table when the event was recorded
 *       carry no probe fields, under the same rule. A LOWRATE
 *       event carries a trailing " probe_rate=<value>" (0.68.0)
 *       — the recent probe success rate when the threshold was
 *       crossed, two decimals, the same value JSON reports as
 *       "probe_rate", frozen at the event so a replay still shows
 *       how low the rate was — after the probe counts when they
 *       are present; a RATEOK event (0.69.0) carries the same
 *       trailing field — the rate when it recovered to the
 *       threshold or above, frozen at the event so a replay
 *       still shows how far the rate had come back — and no other
 *       event carries one. A REVIVED event for a peer that was
 *       SUSPECT carries a trailing " suspect_ms=<ms>" (0.70.0)
 *       — how long the peer sat SUSPECT before it came back
 *       ALIVE, the refute latency for this one recovery, frozen
 *       at the event so a replay still shows how long the false
 *       suspicion lasted — after the probe rate when it is
 *       present; a REVIVED for a DEAD peer (a restart) and every
 *       other event carry no field. A SLOW event carries a
 *       trailing " rtt_mean_ms=<ms>" (0.73.0) — the peer's mean
 *       probe RTT when the threshold was crossed, the same value
 *       JSON reports as "rtt_mean_ms", frozen at the event so a
 *       replay still shows how slow the peer was — after the
 *       suspicion duration when it is present; a SLOWOK event
 *       carries the same trailing field — the mean when it
 *       recovered to the threshold or below, frozen at the event
 *       so a replay still shows how far the mean had come back —
 *       and no other event carries one. A FLAPRATE event carries
 *       a trailing " flaps_10m=<n>" (0.76.0) — how many of the
 *       peer's flap cycles fall inside the recent window when
 *       the threshold was crossed, the same value JSON reports
 *       as "flaps_10m", frozen at the event so a replay still
 *       shows how fast the peer was flapping — after the mean
 *       probe RTT when it is present; a FLAPOK event carries the
 *       same trailing field — the count when it fell back below
 *       the threshold, frozen at the event so a replay still
 *       shows how far the count had fallen — and no other event
 *       carries one. A FLAP event carries trailing
 *       " flaps_10m=<n> flap_count=<n>" (0.79.0) — how many of
 *       the peer's flap cycles fall inside the recent window and
 *       how many it has completed in total when the cycle
 *       completed, the same values JSON reports as "flaps_10m"
 *       and "flap_count", frozen at the event so a replay still
 *       shows which flap this was — after the mean probe RTT
 *       when it is present; no other event carries the lifetime
 *       field. An event with
 *       no trailing field writes the plain five fields, so
 *       existing consumers see byte-identical lines.
 *       A filter (0.30.0) narrows the stream server-side: an
 *       optional type list, an id list, or both, in any order —
 *       "WATCH JOINED,DEAD" (only those event types),
 *       "WATCH 127.0.0.1:17102" (only that peer), or
 *       "WATCH JOINED,DEAD 127.0.0.1:17102" (both). A token with a
 *       ':' is an id list (comma-separated host:port, IPv6
 *       bracketed); a token without one is a type list
 *       (comma-separated EVENT words). The snapshot is narrowed by
 *       the id list too, so a watcher subscribed to one peer sees
 *       only that peer; a type filter does not narrow the snapshot,
 *       which has no event type. A filtered-out event still
 *       consumes its sequence number, so a filtered stream's
 *       numbers jump by design — a jump means filtered-out events,
 *       not lost ones. A bad filter is refused up front:
 *       ERR invalid watch filter <reason>.
 *       A state filter (0.39.0) narrows the stream by the member
 *       state an event leaves its member in: "WATCH STATE
 *       SUSPECT,DEAD" carries only events that land on SUSPECT
 *       or DEAD. JOINED, REVIVED, REFUTED, QUIET, QUIETOK,
 *       LOWRATE, RATEOK, SLOW, SLOWOK, FLAPRATE and FLAPOK land
 *       on ALIVE,
 *       SUSPECTED on SUSPECT, DEAD on DEAD, and DROPPED lands on
 *       no state — the member left the table — so it never
 *       matches a state filter; a watcher that wants removals
 *       subscribes to the DROPPED type instead. FLAP (0.79.0)
 *       lands on no state either: a flap completes at the same
 *       transition as a REVIVED or DEAD event, which already
 *       carry the landing state, so the state filter sees the
 *       outcome through those — a watcher that wants flap
 *       completions subscribes to the FLAP type instead. The state filter
 *       narrows the snapshot too, by the member's current state,
 *       and composes with the type/id filters and FROM, in any
 *       order. A second STATE is refused, like a second FROM,
 *       and a bad state is refused up front with "ERR invalid
 *       watch filter unknown member state <name>
 *       seed_rejoin_pending=N".
 *       Replay / resume (0.31.0): "WATCH FROM <seq>" replays the
 *       buffered events from that sequence number — in order,
 *       after the snapshot and its END seed_rejoin_pending=N
 *       line (1.69.0), before live events — so a
 *       client that reconnects can catch up instead of starting
 *       from now. FROM 0 replays from the oldest buffered event.
 *       A FROM past the latest sequence starts live (nothing to
 *       replay yet). A FROM below the oldest buffered event — the
 *       requested event has been evicted from the event ring
 *       (whose capacity is --event-log-cap, 128 by default)
 *       — replays from the oldest buffered event instead, after
 *       a "GAP <requested> <oldest> seed_rejoin_pending=N" line
 *       (pending count 1.64.0: seeds with a re-JOIN retry pending
 *       at GAP time, read fresh — the header/heartbeat count,
 *       1.62.0/1.63.0 — same gate, always present, 0 a real
 *       nothing-pending reading; the first-wait GAP carries it
 *       too; 1.92.0 trails the cluster time-at-margin
 *       aggregate after the count as
 *       phi_envelope_headroom_margin_cluster=<members>
 *       <margin_samples> <samples> <share>, read fresh at GAP
 *       time, --phi-adaptive only, sampled members only,
 *       SUSPECT/DEAD frozen until GC, self excluded, all-zero
 *       while adapting before any sample, absent when not
 *       adapting) that says how much was lost. FROM composes with the type/id filters, in any
 *       order ("WATCH FROM 5 JOINED,DEAD"); a bad FROM is refused
 *       up front: ERR invalid watch filter <reason>.
 *       Heartbeat (0.32.0): a stream that has sent nothing for 5 s
 *       sends "HEARTBEAT <unix-seconds> seed_rejoin_pending=N"
 *       (pending count 1.63.0: seeds with a re-JOIN retry pending
 *       at heartbeat time, read fresh — the header count, 1.62.0,
 *       is connect time — same gate, always present, 0 a real
 *       nothing-pending reading; 1.92.0 trails the cluster
 *       time-at-margin aggregate after the count as
 *       phi_envelope_headroom_margin_cluster=<members>
 *       <margin_samples> <samples> <share>, read fresh at
 *       heartbeat time, --phi-adaptive only, sampled members
 *       only, SUSPECT/DEAD frozen until GC, self excluded,
 *       all-zero while adapting before any sample, absent
 *       when not adapting, paused streams included), so a
 *       client on a quiet cluster
 *       can tell "nothing happened" from "the connection died
 *       silently" and whether any seed is still unreachable. The
 *       heartbeat carries no sequence number and is sent
 *       regardless of the filter; any line sent — EVENT, GAP, or
 *       HEARTBEAT — resets the 5 s clock, so a busy cluster never
 *       sees one.
 *       Backpressure / pause (0.37.0): a slow consumer can stop
 *       the flow without closing the connection — "WATCH PAUSE
 *       <session>" on a separate connection pauses the stream
 *       with that session number (the number JSON reports per
 *       stream), and "WATCH RESUME <session>" resumes it. A
 *       paused stream stops consuming events: its thread waits
 *       instead of reading the ring, so the node keeps recording
 *       into the same bounded ring and never grows memory for a
 *       stream that is not reading. On resume the stream picks
 *       up from the last sequence it consumed, replaying what
 *       the ring still holds, in order; when the ring has
 *       scrolled past the resume point the same gap signal
 *       covers it — the stream ends with "ERR gap: events lost,
 *       reconnect seed_rejoin_pending=N" (pending count 1.65.0,
 *       read fresh — the GAP-line count, 1.64.0, on the final
 *       line before reconnect; 1.93.0 trails the cluster
 *       time-at-margin aggregate after the count, read fresh,
 *       --phi-adaptive only, sampled members only, SUSPECT/DEAD
 *       frozen until GC, self excluded, all-zero while
 *       adapting before any sample, absent when not adapting)
 *       and the lost events count as
 *       dropped. Both commands are idempotent (pausing an
 *       already-paused stream answers OK again) and answer
 *       "OK paused <session> seed_rejoin_pending=N" /
 *       "OK resumed <session> seed_rejoin_pending=N" (pending
 *       count 1.65.0, read fresh at reply time, always present,
 *       0 a real nothing-pending reading; 1.93.0 trails the
 *       cluster time-at-margin aggregate after the count as
 *       phi_envelope_headroom_margin_cluster=<members>
 *       <margin_samples> <samples> <share>, read fresh at reply
 *       time, same adaptive gate as the ERR gap line); a
 *       session that is not a live stream answers "ERR unknown
 *       watch session <n>", a session that is not a number
 *       answers "ERR invalid watch session <arg>", and a missing
 *       session answers "ERR usage: WATCH PAUSE <session>".
 *       Those three ERR replies trail seed_rejoin_pending=N
 *       too (1.66.0), like every ERR reply.
 *       A paused stream still sends its HEARTBEAT when 5 s pass
 *       with nothing sent — the stream is alive, it is just not
 *       consuming — and a paused stream whose client goes away
 *       ends instead of lingering. METRICS reports how many
 *       streams are paused ("watch_paused"), JSON carries the
 *       count in the "watch" object ("paused") and per stream
 *       ("paused":true/false), and PROMETHEUS carries
 *       "pulse_watch_paused" as a gauge.
 *       Subscriber count (0.33.0): METRICS and JSON report how many
 *       WATCH streams are connected right now ("watch_subscribers"
 *       / "watch"."subscribers") and how many sessions the node has
 *       served since startup ("watch_sessions" / "watch"."sessions"),
 *       so an operator can see how many consumers are attached to
 *       the event stream without counting connections by hand.
 *       Delivery / drop counts (0.34.0): each stream counts the
 *       EVENT lines it sent ("delivered"), the events it consumed
 *       but skipped because its type/id filter excluded them
 *       ("filtered"), and the events it lost because they had
 *       already scrolled out of the bounded event ring before the
 *       stream could consume them ("dropped" — a replay GAP at
 *       stream start, a replay GAP on the first wait, or a
 *       mid-stream gap that ends the stream with an ERR). METRICS
 *       reports the three as lifetime totals
 *       ("watch_delivered" / "watch_filtered" / "watch_dropped",
 *       including what live streams have done so far); JSON
 *       carries the same three totals in the "watch" object, plus
 *       a "streams" array with the same three counts per
 *       currently-connected stream, keyed by its "session"
 *       number. A send that fails ends the stream and is counted
 *       neither way. At most 64 concurrent streams are listed
 *       per-stream in JSON; a further stream still runs and still
 *       feeds the totals, it just has no slot to list.
 *   anything else
 *       ERR unknown command seed_rejoin_pending=N
 *       (an empty command: ERR empty command
 *       seed_rejoin_pending=N)
 *
 * The server is deliberately dumb: it knows nothing about the node's
 * threads or locks. All state access goes through the hooks, which the
 * node implements (snapshot copies the table under the node's lock;
 * force_leave removes under the lock). One-shot commands are served
 * one connection at a time; the server is a control interface, not
 * a data path. WATCH is the exception: it is a long-lived stream,
 * so it runs on its own thread and the accept loop keeps serving
 * other commands while a client watches.
 */

/* RELOAD control-plane command (0.25.0): the outcome of re-reading
 * --peer-file, filled in by the node's reload hook. have_file is 0
 * when the node was started without --peer-file; read_ok is 0 when
 * the file could not be read, and error then holds the reason
 * ("cannot read peer file <path>: <strerror>"). peers is how many
 * peers the file lists; added/dropped/kept are the merge outcome
 * (the same numbers as the PEERFILE RELOAD log line); bad is how many
 * lines were skipped as malformed. */
typedef struct {
    int have_file;
    int read_ok;
    int peers;
    int added;
    int dropped;
    int kept;
    int bad;
    char error[640];
} pulse_reload_result_t;

/* Peer-file state (0.28.0): what --peer-file the node is using and
 * what the last successful load or reload of it did, for METRICS
 * and JSON. have_file is 0 when the node was started without
 * --peer-file; last_reload_unix is the wall-clock time (seconds
 * since the epoch) of the last successful load or reload — the
 * initial load at startup counts as the first one, with added =
 * the peers the file contributed to the seed list — and
 * last_mtime_unix is the file's mtime (seconds) at that load.
 * peers / added / dropped / kept / bad are the counts from that
 * load: the same numbers as the PEERFILE RELOAD log line (kept =
 * peers still held in the kept list after the reload). A reload
 * that cannot read the file leaves the state at the last successful
 * load, so the numbers always describe a roster the node actually
 * holds. */
typedef struct {
    int have_file;
    char path[512];
    int64_t last_reload_unix; /* 0 = never loaded */
    int64_t last_mtime_unix;  /* 0 = unknown */
    int peers;
    int added;
    int dropped;
    int kept;
    int bad;
} pulse_peer_file_state_t;

typedef struct {
    void *ctx;
    /* Copy the membership table into out (hook locks as needed). */
    void (*snapshot)(void *ctx, member_table_t *out);
    /* Force-remove a member. Returns 1 if removed, 0 if the member is
     * unknown, -1 if the id is this node itself. */
    int (*force_leave)(void *ctx, const char *id);
    /* Re-read --peer-file and merge it into the seed list — the same
     * reload SIGHUP triggers — filling out with the outcome. NULL
     * when the node does not support it: RELOAD then replies ERR. */
    void (*reload_peer_file)(void *ctx, pulse_reload_result_t *out);
    /* Copy the --peer-file state (path, last reload time/mtime,
     * counts from the last successful load) into out. NULL when the
     * node does not track it: METRICS and JSON then report no peer
     * file. */
    void (*peer_file_state)(void *ctx, pulse_peer_file_state_t *out);
    /* Copy the failure-detector metrics into out (hook locks as needed). */
    void (*metrics)(void *ctx, pulse_metrics_t *out);
    /* Set one annotation on this node itself. Returns 0 on success,
     * -1 on invalid key/value, -2 when the node already carries the
     * maximum number of annotations. NULL when the node does not
     * support it: META then replies ERR. */
    int (*set_meta)(void *ctx, const char *key, const char *value);
    /* 1 when phi-accrual suspicion is on (phi values are meaningful). */
    int (*phi_enabled)(void *ctx);
    /* Where a member came from, for the PEERS command: "seed" (a
     * --seed flag), "peer-file" (the --peer-file roster, or a peer
     * removed from it but kept because it was still ALIVE),
     * "discovered" (learned from gossip or a JOIN, never seeded),
     * or "self". NULL when the node does not track provenance:
     * PEERS then reports every non-self member as "discovered". */
    const char *(*peer_source)(void *ctx, const char *id);
    /* Slow-peer RTT threshold in ms (0 = warning disabled): a peer
     * whose mean probe RTT is above this counts as slow, and is
     * reported as "slow" per member in JSON and as slow_peers in
     * METRICS and JSON. */
    int64_t slow_rtt_threshold_ms;
    /* Quiet-peer last-contact threshold in ms (0 = warning
     * disabled, 0.62.0): an ALIVE peer whose last-contact age is
     * above this counts as quiet, and is reported as "quiet" per
     * member in JSON and as quiet_peers in METRICS and JSON. */
    int64_t quiet_threshold_ms;
    /* Gossip-stall last-gossip threshold in ms (0 = warning
     * disabled, 0.89.0): an ALIVE peer whose last-gossip age is
     * above this counts as gossip-stalled, and is reported as
     * "gossip_stall" per member in JSON and as gossip_stall_peers
     * in METRICS and JSON. */
    int64_t gossip_stall_threshold_ms;
    /* Low-probe-rate threshold as a fraction (0 = warning
     * disabled, 0.68.0): an ALIVE peer whose recent probe success
     * rate — answered / sent over the last PULSE_PROBE_WINDOW
     * direct probes — is below this counts as low-probe-rate,
     * and is reported as "low_probe_rate" per member in JSON
     * and as low_probe_rate_peers in METRICS and JSON. */
    double low_probe_rate_frac;
    /* Flap-rate threshold as a count (0 = warning disabled,
     * 0.76.0): an ALIVE peer whose completed flap cycles in
     * the last 10 minutes reach this count counts as
     * flap-rate, and is reported as "flap_rate" per member in
     * JSON and as flap_rate_peers in METRICS and JSON. */
    int64_t flap_rate_threshold;
    /* Membership events for the WATCH command (0.29.0): the next
     * event after last_seq, or a wait for one. Returns 1 with *out
     * filled, 0 when no new event arrived within timeout_ms, -1
     * when the event after last_seq has already scrolled out of
     * the node's bounded event log (the consumer fell too far
     * behind and must reconnect and re-read the snapshot). NULL
     * when the node does not support watching: WATCH then replies
     * ERR watch not supported. */
    int (*watch_next)(void *ctx, uint64_t last_seq, pulse_event_t *out,
                      int timeout_ms);
    /* The latest event sequence number (0 when no event has been
     * recorded yet): a WATCH stream starts live from here, after
     * its snapshot. NULL when the node does not support watching. */
    uint64_t (*watch_latest_seq)(void *ctx);
    /* The oldest event sequence number still held in the log (0
     * when no event has been recorded yet): a WATCH FROM below
     * this one has been evicted, so the stream replays from here
     * after a GAP line. NULL when the node does not support
     * watching. */
    uint64_t (*watch_oldest_seq)(void *ctx);
    /* How many events the WATCH event ring holds (0.36.0): the
     * --event-log-cap the node started with, 128 by default.
     * METRICS / JSON / PROMETHEUS report it so an operator can
     * see how far back a replay can reach. NULL when the node
     * does not support watching. */
    int (*event_log_cap)(void *ctx);
    /* How many members one gossip round's digest covers (0.41.0):
     * the --gossip-digest-size the node started with, 16 by
     * default. METRICS / JSON / PROMETHEUS report it so an
     * operator can see whether the node is trading convergence
     * speed for bandwidth. NULL reports the default 16. */
    int (*gossip_digest_size)(void *ctx);
    /* The phi value at which a peer is suspected (0.43.0): the
     * --phi-threshold the node started with, 8.0 by default.
     * PROMETHEUS reports it so a scraper can alert on a rising
     * pulse_member_phi against the threshold that actually fires
     * the suspicion, instead of hard-coding 8.0. NULL reports
     * the default 8.0. */
    double (*phi_threshold)(void *ctx);
    /* 1 when the per-peer suspicion threshold adapts to the peer's
     * own healthy phi envelope (1.1.0, --phi-adaptive): JSON then
     * reports each member's effective threshold as
     * "phi_threshold_effective", so an operator can see the bar a
     * jittery peer is actually judged against instead of only the
     * configured floor. NULL (or 0) reports the threshold as
     * fixed: no per-member field is emitted. */
    int (*phi_adaptive)(void *ctx);
    const char *self_id;
    int64_t start_ms; /* monotonic ms when the node started */
} control_hooks_t;

/* Create, bind and listen on a TCP socket for the control plane, on the
 * loopback address of the given family (AF_INET or AF_INET6). The
 * control plane follows the node's family: a v6 node answers on ::1,
 * a v4 node on 127.0.0.1. Returns the listen fd, or -1 on error (with
 * errno set). */
int control_listen(int port, int family);

/* Serve connections on fd until accept() fails (e.g. the fd is shut
 * down from another thread). Returns when the server stops. */
void control_serve(int fd, const control_hooks_t *hooks);

#endif
