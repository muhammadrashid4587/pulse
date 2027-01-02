# pulse

A SWIM-style gossip failure detector in C. Nodes join a cluster over UDP,
gossip membership lists, probe each other directly, and mark a peer dead
within a configurable sub-second timeout when it stops responding.

Built for a concrete use case: fast failure detection between ward devices
in a hospital — a monitor, an infusion pump, and a bedside gateway that
need to notice within a second when one of them drops off the network, so
another device can take over alerting. It is a distributed-systems
building block, not a production service mesh.

## What it is

- C11, no dependencies beyond libc and pthreads.
- One binary, `pulse-node`: one process per cluster member.
- SWIM failure detection: direct PING/ACK probes, indirect probes
  (PING_REQ) through two random peers when a direct probe goes unanswered,
  SUSPECT then DEAD with incarnation numbers and refutation. A relayed
  probe whose target never answers expires after twice the ack timeout,
  so the relay table drains instead of filling up and going quiet —
  see "Relayed indirect probes expire" below.
- Gossip: every node periodically exchanges a digest of its membership
  table with a few random peers — the fanout grows with log2(cluster
  size), capped at 4 — so news of a dead node spreads in O(log n)
  rounds even as the cluster grows. Recently-changed SUSPECT/DEAD
  entries lead each digest, so failure news is never stuck behind
  the random window when the table is larger than the digest.
- Incarnation numbers persist in `<data-dir>/incarnation`, so a restarted
  node rejoins with a higher incarnation and can refute stale
  SUSPECT/DEAD gossip about itself.
- Garbage collection: DEAD entries are dropped after a configurable
  retention (default 60 s), with tombstones that stop gossip from
  resurrecting them until every peer has GC'd them too.
- Phi-accrual failure detection (opt-in, `--phi-accrual`): each peer
  keeps a window of heartbeat inter-arrival intervals, and a peer is
  suspected when its phi — -log10 of the probability of a gap this
  long — crosses a configurable threshold (default 8.0), instead of
  after a fixed ack timeout. The fixed-timeout path stays the default.
- Adaptive phi threshold (opt-in, `--phi-adaptive`, requires
  `--phi-accrual`): the suspicion threshold per peer rises above the
  configured floor to the peer's own healthy phi envelope — the
  highest phi it showed while answering — plus a 2.0 margin, so a
  jittery peer is judged against its own history instead of the flat
  floor, and is not false-suspected for routine excursions past it.
  The effective threshold rides per member as
  `phi_threshold_effective` in `JSON`. See "Adaptive phi threshold"
  below.
- TCP control plane (opt-in, `--control-port`): a line-based protocol
  for asking a running node for its membership (`MEMBERS`), its status
  (`STATUS`), its failure-detector metrics (`METRICS`), the whole
  picture as one machine-readable JSON object (`JSON`), each peer with
  its last-seen time and where it came from (`PEERS`), setting an
  annotation on the node (`META <key=value>`), triggering a live
  peer-file reload (`RELOAD`), force-removing a member
  (`LEAVE <id>`), or watching membership events as they happen
  (`WATCH`). See "Control plane" below. Query it with the bundled
  `pulse-ctl` client or plain netcat.
- Effective phi threshold on WATCH (1.73.0): the adaptive
  bar a member is judged against rode only per member in
  `JSON` (1.1.0), so a watcher saw a SUSPECTED event's phi
  with no threshold it crossed — and by replay time the
  envelope reset had lowered the live bar back to the
  floor. It now trails `WATCH` `SNAPSHOT` lines live as
  `phi_threshold_effective=<value>` (after the seed
  fields) and freezes on `EVENT` lines and the persisted
  events file (after `seed_rejoin_next_due_in_ms`, before
  `seed_rejoin_pending`), same gate as `JSON`:
  `--phi-adaptive` only, non-self, the configured floor
  for a peer with no heartbeat history yet, absent (never
  a fabricated zero) when not adapting or on pre-1.73.0
  persisted lines. A locally raised SUSPECTED freezes the
  threshold that actually fired it; other events freeze
  the bar in force at record time. Covered by unit tests
  in `tests/test_control.c` (snapshot/event/persisted
  round-trip) and integration in
  `tests/test_phi_adaptive.sh`.
- Effective phi threshold in METRICS (1.74.0): the
  adaptive bar rode per member in `JSON` (1.1.0) and on
  `WATCH` (1.73.0), but a text-protocol consumer polling
  `METRICS` saw each peer's `PHI` line against only the
  flat `phi_threshold=` floor on the header. `METRICS`
  now carries one `PHITHRESHOLDEFFECTIVE <id> <value>`
  line per non-self member after the `PHI` lines, same
  value and gate as `JSON`/`WATCH`: `--phi-adaptive`
  only, the configured floor for a peer with no
  heartbeat history yet (unlike `PHI`, which needs
  history), a DEAD member's last bar kept until GC,
  absent entirely (never a fabricated zero) when not
  adapting. Covered by unit tests in
  `tests/test_control.c` and integration in
  `tests/test_phi_adaptive.sh`.
- Effective phi threshold in PROMETHEUS (1.75.0): the
  adaptive bar rode per member in `JSON` (1.1.0), on
  `WATCH` (1.73.0) and in `METRICS` (1.74.0), but a
  scraper alerting on `pulse_member_phi` had only the
  flat `pulse_phi_threshold` floor to compare against.
  `PROMETHEUS` now carries a
  `pulse_member_phi_threshold_effective{member}` gauge
  per non-self member after `pulse_member_phi`, same
  value and gate as `JSON`/`WATCH`/`METRICS`:
  `--phi-adaptive` only, the configured floor for a peer
  with no heartbeat history yet (unlike
  `pulse_member_phi`, which needs history), a DEAD
  member's last bar kept until GC, absent entirely
  (HELP/TYPE included, never a fabricated zero) when
  not adapting. Covered by unit tests in
  `tests/test_control.c` and integration in
  `tests/test_phi_adaptive.sh`.
- Cluster effective-threshold histogram (1.76.0): the
  current per-member adaptive bars as one cluster
  distribution — raw six-bucket counts (<=2, (2,4], (4,6],
  (6,8], (8,10], >10; 8 the default floor, so an unadapted
  peer at the default lands in (6,8], a lifted bar in
  (8,10], and >10 a floor configured above the default; a
  bar exactly at a bound in that bound's bucket; buckets
  summing to every non-self member, no heartbeat history
  needed — the floor before any envelope is learned — DEAD
  keeping its last bar until GC, self excluded) as
  `metrics.phi_threshold_effective`
  (`{"members":N,"hist":[...]}`) in `JSON` (after `phi`,
  before `probe_rate`), one
  `PHITHRESHOLDEFFECTIVEHIST [a,b,c,d,e,f] <members>` line
  after the `PHITHRESHOLDEFFECTIVE` lines in `METRICS`,
  and the cumulative `pulse_phi_threshold_effective`
  histogram (`_sum`/`_count`) in `PROMETHEUS` after the
  per-member gauge. Always present (all zeros, 0 members,
  when not adapting — the per-member lines/gauge are
  absent then), a snapshot of current bars rather than a
  lifetime counter, so a cluster of jittery peers walks
  right of the floor bucket without bucketing every member
  series client-side. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. Covered by unit tests in
  `tests/test_member.c`/`tests/test_control.c` and
  integration in `tests/test_phi_adaptive.sh`. See
  "Cluster effective-threshold histogram" below.
- Cluster envelope-headroom histogram (1.77.0): how far
  above its own healthy envelope each peer is judged
  (effective bar minus envelope) as one cluster
  distribution — raw six-bucket counts (<=2, (2,3], (3,4],
  (4,6], (6,8], >8; <=2 is the 2.0 adaptive margin itself,
  an envelope-driven bar, a peer with no envelope yet
  reading the floor — 8 at the default, in (6,8] — and >8
  a floor configured above the default; a headroom exactly
  at a bound in that bound's bucket; buckets summing to
  every non-self member, no heartbeat history needed, DEAD
  keeping its last envelope until GC, self excluded) as
  `metrics.phi_envelope_headroom`
  (`{"members":N,"hist":[...]}`) in `JSON` (after
  `phi_threshold_effective`, before `probe_rate`), one
  `PHIENVELOPEHEADROOMHIST [a,b,c,d,e,f] <members>` line
  after the `PHITHRESHOLDEFFECTIVEHIST` line in `METRICS`,
  and the cumulative `pulse_phi_envelope_headroom`
  histogram (`_sum`/`_count`) in `PROMETHEUS` after
  `pulse_phi_threshold_effective`. Always present (all
  zeros, 0 members, when not adapting), a snapshot of
  current headroom rather than a lifetime counter, so a
  cluster piling into <=2 is judged by its own peaks while
  one sitting right is floor-driven with spare to burn,
  without subtracting envelope from bar per member
  client-side. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. Covered by unit tests in
  `tests/test_member.c`/`tests/test_control.c` and
  integration in `tests/test_phi_adaptive.sh`. See
  "Cluster envelope-headroom histogram" below.
- Per-member effective-threshold history (1.78.0): the
  adaptive bar rode live per member on every surface and
  froze on `EVENT` lines, but how a peer's bar climbed as
  its healthy envelope was learned and decayed back toward
  the floor was not kept, so a bar that only just lifted
  read the same as one lifted for a minute. The prober now
  samples the bar once per probe cycle while the peer is
  `ALIVE` under `--phi-adaptive` (after the envelope folds
  that cycle's phi in, so the latest sample is the bar
  that cycle was judged against) into the same 16-sample
  ring `phi_history` uses, and `JSON` carries it per
  member as `phi_threshold_effective_history`
  (`[[age_ms, bar], ...]`, oldest first, after
  `phi_threshold_effective`), same gate as the live bar:
  `--phi-adaptive` only, non-self, the configured floor in
  the samples before any envelope is learned, `[]` before
  the first sample lands, null (never a fabricated empty
  history) when not adapting, and frozen for a
  `SUSPECT`/`DEAD` member until GC — a suspicion resets
  the envelope, so sampling on would push the lifted bar
  out of the ring with floor samples. Covered by unit
  tests in `tests/test_member.c`/`tests/test_control.c`
  and integration in `tests/test_phi_adaptive.sh`. See
  "Per-member effective-threshold history" below.
- Per-member effective-threshold history summary
  (1.79.0): the sampled bars rode as a list in `JSON`
  (1.78.0), but a text/scraper consumer could not alert on
  a bar that lifted without parsing the list. `METRICS`
  now carries one `PHITHRESHOLDEFFECTIVEHISTORY <id>
  <latest> <max> <samples> [a,b,c,d,e,f]` line per sampled
  member after the `PHIHIST` lines (raw buckets on the
  cluster bounds <=2, (2,4], (4,6], (6,8], (8,10], >10,
  summing to samples) and `PROMETHEUS` the
  `pulse_member_phi_threshold_effective_history_latest` /
  `_max` / `_samples` gauges plus the cumulative
  `pulse_member_phi_threshold_effective_history` histogram
  (`le` 2/4/6/8/10/+Inf, `_sum`/`_count`) after
  `pulse_member_phi_history` — the `phi_history` summary
  treatment for the adaptive bar. Same gate as the live
  bar: `--phi-adaptive` only, non-self, at least one
  sample (no heartbeat history needed, floor samples
  included), frozen for `SUSPECT`/`DEAD` until GC, absent
  entirely (HELP/TYPE included) when not adapting.
  Covered by unit tests in
  `tests/test_member.c`/`tests/test_control.c` and
  integration in `tests/test_phi_adaptive.sh`. See
  "Per-member effective-threshold history" below.
- Per-member effective-threshold history summary on
  `WATCH` (1.80.0): the sampled bars rode in `JSON`
  (1.78.0) and summarised in `METRICS`/`PROMETHEUS`
  (1.79.0), but a watcher saw only the live/frozen bar
  on `SNAPSHOT`/`EVENT` lines, so how the bar climbed
  before a suspicion was invisible on the stream. It
  now trails `WATCH` `SNAPSHOT` lines live as
  `phi_threshold_effective_hist=<latest> <max> <samples>`
  plus `phi_threshold_effective_hist_buckets=[a,b,c,d,e,f]`
  (after the live `phi_threshold_effective`, raw buckets
  on the cluster bounds <=2, (2,4], (4,6], (6,8],
  (8,10], >10, summing to samples — the `phi_hist`
  treatment) and freezes on `EVENT` lines and the
  persisted events file (after `phi_threshold_effective`,
  before `seed_rejoin_pending`), same gate as the
  summary: `--phi-adaptive` only, non-self, at least one
  sample (no heartbeat history needed, floor samples
  included), frozen for `SUSPECT`/`DEAD` until GC,
  absent (never a fabricated zero) when not adapting,
  unsampled, or on pre-1.80.0 persisted lines. Covered
  by unit tests in `tests/test_control.c`
  (snapshot/event/persisted round-trip) and integration
  in `tests/test_phi_adaptive.sh`. See
  "Per-member effective-threshold history" below.
- Per-member effective-threshold history list on
  `WATCH` (1.81.0): the summary rode `SNAPSHOT`/`EVENT`
  (1.80.0) but the sampled pairs themselves rode only in
  `JSON` (1.78.0), so a watcher could not see when each
  lift landed or how fast the bar decayed, the way
  `phi_hist_list` (0.97.0) shows for phi. It now trails
  `SNAPSHOT` live as
  `phi_threshold_effective_hist_list=[[age_ms,bar],...]`
  (oldest first, after the summary buckets) and freezes
  on `EVENT` lines and the persisted events file (after
  the summary buckets, before `seed_rejoin_pending`),
  same gate as the summary: `--phi-adaptive` only,
  non-self, at least one sample, frozen for
  `SUSPECT`/`DEAD` until GC, absent (never a fabricated
  empty list) when not adapting, unsampled, or on
  pre-1.81.0 persisted lines; a malformed persisted list
  is dropped whole. The `WATCH`/persisted line buffers
  grow to 8192 bytes for the 16-pair list. Covered by
  unit tests in `tests/test_member.c` (history copy) and
  `tests/test_control.c`
  (snapshot/event/persisted round-trip) and integration
  in `tests/test_phi_adaptive.sh`. See
  "Per-member effective-threshold history" below.
- Per-member envelope-headroom history (1.82.0):
  headroom rode only as a cluster histogram (1.77.0) and
  the sampled bar history (1.78.0-1.81.0) could not show
  how much spare each sample was judged with, since the
  envelope itself rides on no surface. The prober now
  samples the headroom (effective bar minus healthy
  envelope) beside the bar at the same instant once per
  probe cycle while the peer is `ALIVE` under
  `--phi-adaptive`, into the same 16-sample ring shape,
  and `JSON` carries it per member as
  `phi_envelope_headroom_history`
  (`[[age_ms, headroom], ...]`, oldest first, after
  `phi_threshold_effective_history`, ages pairing sample
  for sample with the bar list), same gate as the bar
  history: `--phi-adaptive` only, non-self, the floor in
  the samples before any envelope is learned, exactly
  the 2.0 margin once the envelope lifts the bar, `[]`
  before the first sample lands, null (never a
  fabricated empty history) when not adapting, and
  frozen for a `SUSPECT`/`DEAD` member until GC. Covered
  by unit tests in `tests/test_member.c`/
  `tests/test_control.c` and integration in
  `tests/test_phi_adaptive.sh` (the exact-shape JSON
  checks in `tests/test_control.sh`, `tests/test_meta.sh`
  and `tests/test_rejoin.sh` widened for both histories).
  See "Per-member envelope-headroom history" below.
- Per-member envelope-headroom history summary
  (1.83.0): the sampled headrooms rode as a list in
  `JSON` (1.82.0), but a text/scraper consumer could not
  alert on a peer judged at its margin without parsing
  the list. `METRICS` now carries one
  `PHIENVELOPEHEADROOMHISTORY <id> <latest> <min>
  <samples> [a,b,c,d,e,f]` line per sampled member after
  the `PHITHRESHOLDEFFECTIVEHISTORY` lines (raw buckets
  on the cluster headroom bounds <=2, (2,3], (3,4],
  (4,6], (6,8], >8, summing to samples) and
  `PROMETHEUS` the
  `pulse_member_phi_envelope_headroom_history_latest` /
  `_min` / `_samples` gauges plus the cumulative
  `pulse_member_phi_envelope_headroom_history` histogram
  (`le` 2/3/4/6/8/+Inf, `_sum`/`_count`) after
  `pulse_member_phi_threshold_effective_history` — the
  threshold-history summary treatment (1.79.0) with
  minimum instead of maximum, since headroom fails
  downward (a min of exactly 2.00 is a peer judged at
  its margin). Same gate as the bar summary:
  `--phi-adaptive` only, non-self, at least one sample,
  frozen for `SUSPECT`/`DEAD` until GC, absent entirely
  (HELP/TYPE included) when not adapting. Covered by
  unit tests in `tests/test_member.c`/
  `tests/test_control.c` and integration in
  `tests/test_phi_adaptive.sh`. See "Per-member
  envelope-headroom history" below.
- Per-member envelope-headroom history summary on
  `WATCH` (1.84.0): the sampled headrooms rode in `JSON`
  (1.82.0) and summarised in `METRICS`/`PROMETHEUS`
  (1.83.0), but a watcher saw only the live/frozen bar
  and its history on `SNAPSHOT`/`EVENT` lines, so how
  much spare the peer was judged with before a suspicion
  was invisible on the stream. It now trails `WATCH`
  `SNAPSHOT` lines live as
  `phi_envelope_headroom_hist=<latest> <min> <samples>`
  plus `phi_envelope_headroom_hist_buckets=[a,b,c,d,e,f]`
  (after the threshold-history list, raw buckets on the
  cluster headroom bounds <=2, (2,3], (3,4], (4,6],
  (6,8], >8, summing to samples — the threshold-history
  summary treatment, 1.80.0, with minimum instead of
  maximum, since headroom fails downward) and freezes on
  `EVENT` lines and the persisted events file (after the
  threshold-history list, before `seed_rejoin_pending`),
  same gate as the summary: `--phi-adaptive` only,
  non-self, at least one sample, frozen for
  `SUSPECT`/`DEAD` until GC, absent (never a fabricated
  zero) when not adapting, unsampled, or on pre-1.84.0
  persisted lines. Covered by unit tests in
  `tests/test_control.c`
  (snapshot/event/persisted round-trip) and integration
  in `tests/test_phi_adaptive.sh`. See "Per-member
  envelope-headroom history" below.
- Per-member envelope-headroom history list on
  `WATCH` (1.85.0): the summary rode `SNAPSHOT`/`EVENT`
  (1.84.0) but the sampled pairs themselves rode only in
  `JSON` (1.82.0), so a watcher could not see when the
  spare tightened to the margin or how fast it
  recovered, the way `phi_threshold_effective_hist_list`
  (1.81.0) shows for the bar. It now trails `SNAPSHOT`
  live as
  `phi_envelope_headroom_hist_list=[[age_ms,headroom],...]`
  (oldest first, after the summary buckets, ages pairing
  sample for sample with the bar list) and freezes on
  `EVENT` lines and the persisted events file (after
  the summary buckets, before `seed_rejoin_pending`),
  same gate as the summary: `--phi-adaptive` only,
  non-self, at least one sample, frozen for
  `SUSPECT`/`DEAD` until GC, absent (never a fabricated
  empty list) when not adapting, unsampled, or on
  pre-1.85.0 persisted lines; a malformed persisted list
  is dropped whole. Covered by unit tests in
  `tests/test_member.c` (history copy) and
  `tests/test_control.c`
  (snapshot/event/persisted round-trip) and integration
  in `tests/test_phi_adaptive.sh`. See "Per-member
  envelope-headroom history" below.
- Per-member time-at-margin in `JSON` (1.86.0): the
  headroom history rode every surface (1.82.0-1.85.0)
  but how long a peer has been judged at its 2.0 margin
  was still a client-side count over the list. `JSON`
  now carries it per member after
  `phi_envelope_headroom_history` as
  `phi_envelope_headroom_margin_samples` (sampled
  headrooms sitting at the 2.0 margin itself, the
  <=2 histogram bucket's count) and
  `phi_envelope_headroom_margin_share`
  (their share of the sampled window, four decimals,
  exact for the 16-sample ring), same gate as the
  history: `--phi-adaptive` only, non-self, frozen for
  `SUSPECT`/`DEAD` until GC, null (never a fabricated
  zero) when not adapting or before the first sample
  lands. Covered by unit tests in
  `tests/test_member.c`/`tests/test_control.c` and
  integration in `tests/test_phi_adaptive.sh` (the
  exact-shape JSON checks in `tests/test_control.sh`,
  `tests/test_meta.sh` and `tests/test_rejoin.sh`
  widened). See "Per-member envelope-headroom history"
  below.
- Per-member time-at-margin in `METRICS`/`PROMETHEUS`
  (1.87.0): the count/share rode in `JSON` (1.86.0) but
  a text/scraper consumer could not alert on a peer
  living at its margin without parsing JSON. `METRICS`
  now carries one `PHIENVELOPEHEADROOMMARGIN <id>
  <margin_samples> <share>` line per sampled member
  after the `PHIENVELOPEHEADROOMHISTORY` lines (share
  four decimals, exact for the 16-sample ring) and
  `PROMETHEUS` the
  `pulse_member_phi_envelope_headroom_margin_samples` /
  `_share` gauges after
  `pulse_member_phi_envelope_headroom_history`, same
  gate as `JSON`: `--phi-adaptive` only, non-self, at
  least one sample, frozen for `SUSPECT`/`DEAD` until
  GC, absent entirely (HELP/TYPE included) when not
  adapting. Covered by unit tests in
  `tests/test_control.c` and integration in
  `tests/test_phi_adaptive.sh`. See "Per-member
  envelope-headroom history" below.
- Per-member time-at-margin on `WATCH` (1.88.0): the
  count/share rode in `JSON` (1.86.0) and
  `METRICS`/`PROMETHEUS` (1.87.0), but a watcher saw
  only the headroom summary/list on
  `SNAPSHOT`/`EVENT` lines, so how long the peer had
  been judged at its margin before a suspicion was
  invisible on the stream. It now trails `SNAPSHOT`
  live as `phi_envelope_headroom_margin=<samples>
  <share>` (share four decimals, after the headroom
  list) and freezes on `EVENT` lines and the
  persisted events file (after the headroom list,
  before `seed_rejoin_pending`), same gate as the
  summary: `--phi-adaptive` only, non-self, at least
  one sample, frozen for `SUSPECT`/`DEAD` until GC,
  absent (never a fabricated zero) when not
  adapting, unsampled, or on pre-1.88.0 persisted
  lines. Covered by unit tests in
  `tests/test_control.c`
  (snapshot/event/persisted round-trip) and
  integration in `tests/test_phi_adaptive.sh`. See
  "Per-member envelope-headroom history" below.
- Cluster time-at-margin (1.89.0): time at margin rode
  per member on every surface (1.86.0-1.88.0), but how
  much of the cluster is judged at its margin right now
  was still a client-side sum over members. The sampled
  windows now aggregate cluster-wide — sampled members,
  exact-margin samples and every sampled headroom summed
  over their windows, and the margin share (four
  decimals) — as `metrics.phi_envelope_headroom_margin`
  in `JSON` (after `phi_envelope_headroom`), one
  `PHIENVELOPEHEADROOMMARGINHIST <members>
  <margin_samples> <samples> <share>` line in `METRICS`
  after the per-member margin lines, and
  `pulse_phi_envelope_headroom_margin_members` /
  `_margin_samples` / `_total_samples` / `_share` gauges
  in `PROMETHEUS` after the per-member margin gauges,
  same gate: `--phi-adaptive` only, sampled members
  only, frozen for `SUSPECT`/`DEAD` until GC, self
  excluded, always present all-zero when not adapting
  like the cluster headroom histogram (1.77.0),
  cluster-level so no per-member `SNAPSHOT`/`EVENT`
  field. Covered by unit tests in `tests/test_member.c`
  / `tests/test_control.c` and integration in
  `tests/test_phi_adaptive.sh`. See "Per-member
  envelope-headroom history" below.
- Cluster time-at-margin on `WATCH` (1.90.0): the
  aggregate rode in `JSON`/`METRICS`/`PROMETHEUS`
  (1.89.0), but a watcher still summed the per-member
  margin fields itself. It now trails the `WATCH`
  header at connect time and the snapshot `END` line
  read fresh at the bracket's close as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>` after
  `seed_rejoin_pending` — cluster state once per
  bracket, not repeated on `SNAPSHOT`/`EVENT` lines,
  like the pending seed-retry count (1.62.0/1.69.0),
  same gate as the per-member `WATCH` margin field:
  `--phi-adaptive` only, sampled members only, frozen
  for `SUSPECT`/`DEAD` until GC, self excluded,
  all-zero while adapting before any sample lands,
  absent (never a fabricated zero) when not adapting,
  unlike the always-present aggregate on the polled
  surfaces. Covered by unit tests in
  `tests/test_control.c` and integration in
  `tests/test_phi_adaptive.sh`. See "Per-member
  envelope-headroom history" below.
- Cluster time-at-margin on `EVENT` (1.91.0): the
  aggregate trailed the `WATCH` header/`END` at connect
  time (1.90.0), but a replayed `SUSPECTED`/`DEAD`
  still could not show how much of the cluster was
  judged at its margin when the transition happened.
  It now freezes on every `EVENT`/persisted line while
  adapting as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>` after the
  per-member margin field and before
  `seed_rejoin_pending` — cluster-level, so self/gone
  events carry it too, all-zero before any sample,
  sampled members only, frozen for `SUSPECT`/`DEAD`
  until GC, self excluded from the sums, absent
  (never a fabricated zero) when not adapting or on
  pre-1.91.0 persisted lines, like the pending
  seed-retry count frozen on `EVENT` (1.71.0).
  Covered by unit tests in `tests/test_control.c` and
  integration in `tests/test_phi_adaptive.sh`. See
  "Per-member envelope-headroom history" below.
- Cluster time-at-margin on `HEARTBEAT`/`GAP` (1.92.0):
  the aggregate trailed the `WATCH` header/`END` (1.90.0)
  and froze on `EVENT` lines (1.91.0), but an idle watcher
  between events still could not tell whether the cluster
  had drifted to its margin without polling or
  reconnecting, and a reconnecting watcher whose resume
  point was evicted learned nothing about it from the
  `GAP` line. It now trails both stream-control lines
  after `seed_rejoin_pending` as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>`, read fresh at
  heartbeat/GAP time (both `GAP` sites, paused streams'
  heartbeat included), same gate as the header field:
  `--phi-adaptive` only, sampled members only, frozen for
  `SUSPECT`/`DEAD` until GC, self excluded, all-zero
  while adapting before any sample lands, absent (never
  a fabricated zero) when not adapting, like the pending
  seed-retry count on those lines (1.63.0/1.64.0).
  Covered by unit tests in `tests/test_control.c`
  (canned aggregate on the `GAP` line and both
  heartbeats, absent on a plain stream) and integration
  in `tests/test_phi_adaptive.sh` (live idle heartbeat;
  the `GAP` line shares the formatter). See "Per-member
  envelope-headroom history" below.
- Cluster time-at-margin on the `ERR gap` / `OK`
  paused-resumed lines (1.93.0): the aggregate trailed
  the `WATCH` header/`END` (1.90.0), froze on `EVENT`
  lines (1.91.0) and trailed `HEARTBEAT`/`GAP` read
  fresh (1.92.0), but the remaining stream-control lines
  said nothing about it — the final `ERR gap` line a
  dropped or resumed-past-the-ring consumer reads before
  reconnecting, and the one-shot `OK paused`/`resumed`
  replies to an operator on a separate connection. It
  now trails both after `seed_rejoin_pending` as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>`, read fresh at
  gap/reply time (both `ERR gap` sites, idempotent
  pause/resume replies included), same gate as the
  header field: `--phi-adaptive` only, sampled members
  only, frozen for `SUSPECT`/`DEAD` until GC, self
  excluded, all-zero while adapting before any sample
  lands, absent (never a fabricated zero) when not
  adapting, like the pending seed-retry count on those
  lines (1.65.0). Covered by unit tests in
  `tests/test_control.c` (canned aggregate on all four
  pause/resume replies and on a paused-past-the-ring
  `ERR gap`, absent on a plain resume) and integration
  in `tests/test_phi_adaptive.sh` (live pause/resume
  replies; the `ERR gap` line shares the fresh
  formatter, its plain shape asserted in
  `tests/test_watch_backpressure.sh`). See "Per-member
  envelope-headroom history" below.
- Cluster time-at-margin on the `OK` `LEAVE`/`META`/
  `RELOAD` replies (1.94.0): the aggregate trailed every
  `WATCH` stream-control line (1.90.0-1.93.0), but the
  one-shot success replies an operator driving the
  cluster mid-incident reads — `OK <id>`,
  `OK <key=value>`, `OK peers=N ...` — said nothing
  about how much of the cluster is judged at its margin.
  It now trails all three after `seed_rejoin_pending` as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>`, read fresh at
  reply time, same gate as the `WATCH` header field:
  `--phi-adaptive` only, sampled members only, frozen
  for `SUSPECT`/`DEAD` until GC, self excluded, all-zero
  while adapting before any sample lands, absent (never
  a fabricated zero) when not adapting, like the pending
  seed-retry count on those replies (1.67.0); a refused
  `LEAVE`/`META`/`RELOAD` trails it too since 1.95.0.
  Covered by unit tests in `tests/test_control.c`
  (canned aggregate on all three replies, absent on the
  plain forms) and integration in
  `tests/test_phi_adaptive.sh` (live `OK META` replies,
  adaptive vs plain; `LEAVE`/`RELOAD` share the
  formatter). See "Per-member envelope-headroom
  history" below.
- Cluster time-at-margin on the `ERR` replies (1.95.0):
  the aggregate trailed the `WATCH` stream-control lines
  (1.90.0-1.93.0) and the `OK` `LEAVE`/`META`/`RELOAD`
  replies (1.94.0), but every other refusal —
  unknown/empty commands, `LEAVE`/`META`/`RELOAD`
  errors, `WATCH` pause/resume and filter refusals,
  watch-not-supported — said nothing about how much of
  the cluster is judged at its margin, and the operator
  who just mistyped a command mid-incident is exactly
  who needs it without a second poll. It now trails
  every `ERR` reply after `seed_rejoin_pending` as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>`, read fresh at
  reply time, same gate as the `WATCH` header field:
  `--phi-adaptive` only, sampled members only, frozen
  for `SUSPECT`/`DEAD` until GC, self excluded, all-zero
  while adapting before any sample lands, absent (never
  a fabricated zero) when not adapting, like the pending
  seed-retry count on those replies (1.66.0); the
  `ERR gap` line already trails it (1.93.0) through its
  own formatter and does not gain it twice. Covered by
  unit tests in `tests/test_control.c` (canned aggregate
  on unknown/empty, `LEAVE`/`META`/`RELOAD` and pause
  refusals, absent on the plain forms) and integration
  in `tests/test_phi_adaptive.sh` (live unknown-command
  `ERR` replies, adaptive vs plain; the other families
  share `send_err`). See "Per-member
  envelope-headroom history" below.
- Cluster time-at-margin on the one-shot `END` lines
  (1.96.0): the aggregate trailed the `WATCH`
  stream-control lines (1.90.0-1.93.0), the `OK`
  `LEAVE`/`META`/`RELOAD` replies (1.94.0) and every
  `ERR` reply (1.95.0), but the one-shot listings still
  closed with a plain `END seed_rejoin_pending=<n>` —
  `MEMBERS`/`PEERS` (1.68.0) and
  `STATUS`/`METRICS`/`JSON`/`PROMETHEUS` (1.70.0) — so a
  consumer keying off the terminator rather than the
  body got no margin reading at the reply's close, and
  `MEMBERS`/`PEERS`/`STATUS` carry no aggregate in
  their bodies at all. It now trails those `END` lines
  after `seed_rejoin_pending` as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>`, read fresh at
  reply close, same gate as the `WATCH` header field:
  `--phi-adaptive` only, sampled members only, frozen
  for `SUSPECT`/`DEAD` until GC, self excluded, all-zero
  while adapting before any sample lands, absent (never
  a fabricated zero) when not adapting, like the pending
  seed-retry count on those lines (1.68.0/1.70.0); the
  `WATCH` snapshot `END` already trails it (1.90.0)
  through the same formatter and does not gain it
  twice. Covered by unit tests in
  `tests/test_control.c` (canned aggregate exactly once
  on all six one-shot `END` lines, absent on the plain
  forms) and integration in
  `tests/test_phi_adaptive.sh` (live `MEMBERS` replies,
  adaptive vs plain; the other listings share
  `send_end`). See "Per-member envelope-headroom
  history" below.
- Cluster time-at-margin on the `STATUS` body line
  (1.97.0): the aggregate trails every one-shot `END`
  line (1.96.0), but the `STATUS` line itself — the one
  line a health-check consumer parses, which already
  carries `seed_rejoin_pending` in its body (1.60.0) —
  still said nothing about how much of the cluster is
  judged at its margin, so a first-line-only consumer
  had to read to the terminator. It now trails the
  `STATUS` line after `seed_rejoin_pending` as
  `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>`, read from the
  same snapshot as the member counts, same gate as the
  `END` line: `--phi-adaptive` only, sampled members
  only, frozen for `SUSPECT`/`DEAD` until GC, self
  excluded, all-zero while adapting before any sample
  lands, absent (never a fabricated zero) when not
  adapting, like the pending seed-retry count on that
  line (1.60.0); the `END` line keeps its own copy
  (1.96.0), read fresh at reply close. Covered by unit
  tests in `tests/test_control.c` (canned aggregate on
  the `STATUS` body and its `END`, exactly twice in
  the reply, absent on the plain form) and integration
  in `tests/test_phi_adaptive.sh` (live `STATUS`
  replies, adaptive vs plain). See "Per-member
  envelope-headroom history" below.
- Cluster time-at-margin at the `JSON` top level
  (1.98.0): the aggregate trails the `STATUS` body
  line (1.97.0) and the `JSON` header mirrors the
  `STATUS` fields with `seed_rejoin_pending` at the
  top level (1.61.0), but in `JSON` it lived only
  inside the metrics object (1.89.0), so a header-only
  consumer had to dig into metrics. It now rides at
  the top level after `seed_rejoin_pending`, before
  `members`, as `phi_envelope_headroom_margin_cluster`
  (`{"members":N,"margin_samples":N,"samples":N,
  "share":X}`, the metrics-object shape), computed
  once from the reply snapshot and reused for the
  metrics copy so the two always agree: sampled
  members only, frozen for `SUSPECT`/`DEAD` until GC,
  self excluded, all-zero while adapting before any
  sample lands, null (never a fabricated zero object)
  when not adapting; the metrics-object copy is kept,
  always present, all zeros when not adapting.
  Covered by unit tests in `tests/test_control.c`
  (canned aggregate at the top level agreeing with
  metrics, null on the plain form) and integration in
  `tests/test_phi_adaptive.sh` (live `JSON` replies,
  adaptive vs plain). See "Per-member
  envelope-headroom history" below.
- Cluster time-at-margin on the periodic log `STATUS`
  line (1.99.0): the aggregate rides the `JSON` top
  level (1.98.0) and trails the control `STATUS` body
  line (1.97.0), but the node's own periodic log line
  -- the one an operator tailing the log without a
  control connection reads, which already trails
  `seed_rejoin_pending` -- still said nothing about
  how much of the cluster is judged at its margin. It
  now trails that log line after `seed_rejoin_pending`
  as `phi_envelope_headroom_margin_cluster=<members>
  <margin_samples> <samples> <share>`, read from the
  same table snapshot as the counts: `--phi-adaptive`
  only, sampled members only, frozen for
  `SUSPECT`/`DEAD` until GC, self excluded, all-zero
  while adapting before any sample lands, absent
  (never a fabricated zero) when not adapting, like
  the pending seed-retry count on that line. Covered
  by integration in `tests/test_phi_adaptive.sh`
  (live periodic log lines, adaptive vs plain). See
  "Per-member envelope-headroom history" below.
- Snapshot counters (1.15.0, RTT/detect 1.16.0,
  phi/probe-rate 1.17.0, per-kind traffic 1.18.0,
  suspect-age/histories 1.19.0, last-gossip age 1.20.0,
  member metadata 1.21.0, phi-history list 1.22.0,
  probe-rate-history list 1.23.0):
  each `WATCH`
  `SNAPSHOT` line carries the member's live counters as trailing
  `key=value` fields after the source — `phi` (phi-accrual mode
  with heartbeat history only, the live value),
  `probes_sent`/`probes_answered`, `probe_rate`, `rtt_mean_ms`,
  `flaps_10m`/`flap_count`, `traffic_sent`/`traffic_recv` totals,
  `rtt_hist`, `rtt_ms`/`rtt_max_ms`, `detect_ms`/`suspect_dead_ms`
  with their mean/max/samples aggregates,
  `traffic_sent_kinds`/`traffic_recv_kinds` (six counts each,
  PING/ACK/PING_REQ/JOIN/GOSSIP/SYNC order, summing to the
  totals), `suspect_ms` (live suspicion age, SUSPECT members
  only), `probe_rate_hist`/`phi_hist` (latest, extreme and
  sample count of the sampled histories), `last_gossip_ms`
  (live age since gossip last arrived from the member, only
  when heard gossiping from),
  `phi_hist_list=[[age_ms,phi],...]` (every sampled phi pair,
  oldest first, phi mode with history only),
  `probe_rate_hist_list=[[age_ms,rate],...]` (every sampled
  probe-rate pair, oldest first, after a sampled probe cycle),
  `meta=<k=v,k=v>`
  (the member's
  annotations, only when it carries at least one — self
  included, the one field self does carry), the `indirect_*` and
  `relay_*` counts, `seed_rejoins`, (1.47.0) its
  live `seed_rejoin_failures` streak, (1.48.0) its
  live `seed_rejoin_backoff_ms` wait and (1.49.0) its
  live `seed_last_rejoin_ms` last-attempt time, (1.52.0)
  its live `seed_last_rejoin_age_ms` age and (1.54.0) its
  live `seed_rejoin_next_due_ms` next-retry deadline and
  (1.58.0) its live `seed_rejoin_next_due_in_ms`
  countdown while a retry is pending — in
  the same names and order the `EVENT` log freezes them in, each
  group only when it has something to report, never a fabricated
  zero, self carrying no counters. A watcher connecting mid-incident
  sees the counts behind the current table without a second
  `METRICS`/`JSON` poll whose values have already moved on;
  `PEERS` keeps the plain shape. See "Snapshot counters" below.
- Event probe-rate-history list (1.24.0): every `WATCH EVENT`
  line for a member with sampled probe rates also freezes
  `probe_rate_hist_list=[[age_ms,rate],...]` after
  `phi_hist_list` and before `source`/`meta` — same pairs
  `JSON` reports as `probe_rate_history`, oldest first, same
  gate as `probe_rate_hist` summary, absent (never empty) when
  unsampled/self/gone. Persisted `<data-dir>/events` lines carry
  it too and reload/replay restore it; pre-1.24.0 lines load
  with no list. Parity with the 1.23.0 SNAPSHOT list.
- SUSPECT-to-DEAD histogram (1.25.0): the global
  `suspect_to_dead_ms` group was the summary-only sibling —
  `detect_latency_ms` and `probe_rtt_ms` carried histograms,
  it carried only mean/max/samples, so a usually-300 ms sweep
  with a slow tail read as a healthy mean. It now also carries
  `hist=[a,b,c,d,e]` in `METRICS`, `"hist":[...]` in `JSON`,
  and a real `pulse_suspect_to_dead_ms` histogram (cumulative
  buckets, `_sum`, `_count`) in `PROMETHEUS` — same five
  bounds as detection (<100, 100-249, 250-499, 500-999,
  >=1000 ms) so both halves of crash-to-DEAD read on one
  scale, boundary samples in the higher bucket, buckets
  summing to `samples`, always present (all zeros before the
  first locally swept death; a gossiped death adds no sample).
- Refute-latency histogram (1.26.0): `refute_latency_ms` was
  then the last summary-only latency group — how long a false
  suspicion sat SUSPECT before the peer came back carried only
  mean/max/samples, so mostly-quick all-clears with a few that
  only just beat the suspect timeout read as a healthy mean.
  It now also carries `hist=[a,b,c,d,e]` in `METRICS`,
  `"hist":[...]` in `JSON`, and a real `pulse_refute_latency_ms`
  histogram (cumulative buckets, `_sum`, `_count`) in
  `PROMETHEUS` — same five bounds as detection/suspect-to-dead
  (<100, 100-249, 250-499, 500-999, >=1000 ms) so all three
  halves of a suspicion's life read on one scale, boundary
  samples in the higher bucket, buckets summing to `samples`,
  always present (all zeros before the first locally revived
  peer; a refutation learned from gossip adds no sample).
- Per-member refute latency (1.27.0): the global
  `refute_latency_ms` split per peer — last/mean/worst time that
  peer sat SUSPECT before locally reviving, sample count and raw
  histogram (same 100/250/500/1000 bounds) — as
  `refute_ms`/`refute_mean_ms`/`refute_max_ms`/`refute_samples`/
  `refute_hist` in `JSON`, one `REFUTE <id> <last> <mean> <max>
  <samples> [hist]` line in `METRICS` after `SUSPECTDEAD`,
  `pulse_member_refute_*` gauges plus a cumulative
  `pulse_member_refute_latency_ms` histogram in `PROMETHEUS`, and
  frozen `refute_ms=... refute_hist=[...]` on `WATCH` `SNAPSHOT`/
  `EVENT` lines and the persisted events file (after the
  suspect-dead aggregates). Only locally revived peers add a
  sample; a refutation learned from gossip adds none, like the
  global. Unsampled/self carry nulls/0/no line or series; old
  event lines load without the fields. See "Per-member refute
  latency" below.
- Per-member detect / suspect-dead histograms (1.28.0): the
  per-member detect and suspect-dead splits carried only
  last/mean/worst/samples, so which peer's detections or sweeps
  had a slow tail hid behind its mean even though the globals
  and per-member refute (1.27.0) carried histograms. Each now
  also carries a raw five-bucket histogram (same 100/250/500/
  1000 bounds, boundary samples in the higher bucket, buckets
  summing to samples) as `detect_hist` / `suspect_dead_hist`
  in `JSON` (null unsampled), trailing `[a,b,c,d,e]` on the
  `METRICS` `DETECT` / `SUSPECTDEAD` lines, cumulative
  `pulse_member_detect_latency_ms` /
  `pulse_member_suspect_dead_latency_ms` histograms in
  `PROMETHEUS`, and frozen `detect_hist=[...]` /
  `suspect_dead_hist=[...]` after the matching aggregates on
  `WATCH` `SNAPSHOT`/`EVENT` lines and the persisted events
  file. Sampling rules unchanged: detect only for a locally
  raised suspicion of a heard-from peer, suspect-dead only for
  a locally swept death; gossip-learned transitions add none.
  Unsampled/self carry null/no series; old event lines load
  without the fields. See "Per-member detect / suspect-dead
  histograms" below.
- Per-member phi histogram (1.29.0): the sampled phi window
  already bucketed cumulatively in `PROMETHEUS`
  (`pulse_member_phi_history`, bounds 0.5/1/2/4/8) now also
  rides as raw six-bucket counts (<=0.5, (0.5,1], (1,2],
  (2,4], (4,8], >8 — a sample exactly at a bound in that
  bound's bucket, the Prometheus `le` rule; buckets summing
  to the window's sample count, at most 16, not a lifetime
  counter) as `phi_hist_buckets` in `JSON` after
  `phi_history` (null under the phi gate or before the first
  sample), trailing `[a,b,c,d,e,f]` on the `METRICS`
  `PHIHIST` line, and frozen `phi_hist_buckets=[...]` after
  `phi_hist` on `WATCH` `SNAPSHOT`/`EVENT` lines and the
  persisted events file (pre-1.29.0 lines load without it).
  Same gate as `phi_hist` everywhere: phi mode, heartbeat
  history, at least one sample; self/unsampled carry
  null/no field. See "Per-member phi histogram" below.
- Per-member probe-rate histogram (1.30.0): the sampled
  probe-rate window already bucketed cumulatively in
  `PROMETHEUS` (`pulse_member_probe_rate_history`, bounds
  0.5/0.75/0.9/0.95/1) now also rides as raw six-bucket counts
  (<=0.5, (0.5,0.75], (0.75,0.9], (0.9,0.95], (0.95,1], >1 — a
  sample exactly at a bound in that bound's bucket, the
  Prometheus `le` rule; buckets summing to the window's sample
  count, at most 16, not a lifetime counter; the >1 bucket is
  structurally 0 since a rate never exceeds 1, kept so the raw
  form diffs exactly against the cumulative counts) as
  `probe_rate_hist_buckets` in `JSON` after
  `probe_rate_history` (null for self or before the first
  sample), trailing `[a,b,c,d,e,f]` on the `METRICS`
  `RATEHIST` line, and frozen `probe_rate_hist_buckets=[...]`
  after `probe_rate_hist` on `WATCH` `SNAPSHOT`/`EVENT` lines
  and the persisted events file (pre-1.30.0 lines load without
  it). Same gate as `probe_rate_hist` everywhere: at least one
  sampled rate; self/unsampled carry null/no field. Suspect
  durations already had this treatment (suspect-dead 1.28.0,
  refute 1.27.0); the sampled rate window was the remaining
  summary-only shape. See "Per-member probe-rate histogram"
  below.
- Cluster last-gossip-age histogram (1.31.0): the current
  per-member `last_gossip_ms` ages as one cluster distribution
  — raw six-bucket counts (<=100, (100,500], (500,1000],
  (1000,5000], (5000,30000], >30000 ms, an age exactly at a
  bound in that bound's bucket, the Prometheus `le` rule;
  buckets summing to the non-self members heard gossiping
  from, DEAD included until GC, never-heard excluded) as
  `metrics.last_gossip_age_ms` (`{"members":N,"hist":[...]}`)
  in `JSON`, one `LASTGOSSIPHIST [a,b,c,d,e,f] <members>` line
  after the `LASTGOSSIP` lines in `METRICS`, and the cumulative
  `pulse_last_gossip_age_ms` histogram (`_sum`/`_count`) in
  `PROMETHEUS`. Always present (all zeros, 0 members, before
  any gossip arrives), a snapshot of current ages rather than
  a lifetime counter, so a healthy cluster piles into the
  first buckets and a gossip stall walks right without
  bucketing every member series client-side. Cluster-level,
  so no per-member `SNAPSHOT`/`EVENT` field. See "Cluster
  last-gossip-age histogram" below.
- Cluster last-seen-age histogram (1.32.0): the current
  per-member `last_seen_ms` ages as one cluster distribution
  — raw six-bucket counts (<=100, (100,500], (500,1000],
  (1000,5000], (5000,30000], >30000 ms, same bounds as the
  last-gossip-age histogram so contact silence and gossip
  silence read on one scale, an age exactly at a bound in
  that bound's bucket, the Prometheus `le` rule; buckets
  summing to the non-self members heard from, DEAD included
  until GC, never-heard excluded) as
  `metrics.last_seen_age_ms` (`{"members":N,"hist":[...]}`)
  in `JSON`, one `LASTSEENHIST [a,b,c,d,e,f] <members>` line
  after the `LASTSEEN` lines in `METRICS`, and the cumulative
  `pulse_last_seen_age_ms` histogram (`_sum`/`_count`) in
  `PROMETHEUS`. Always present (all zeros, 0 members, before
  any contact), a snapshot of current ages rather than a
  lifetime counter, so a healthy cluster piles into the
  first buckets and a partition walks right without bucketing
  every member series client-side. Cluster-level, so no
  per-member `SNAPSHOT`/`EVENT` field. See "Cluster
  last-seen-age histogram" below.
- Cluster suspect-age histogram (1.33.0): the current
  per-member `suspect_ms` ages as one cluster distribution
  — raw six-bucket counts (<=50, (50,100], (100,200],
  (200,300], (300,1000], >1000 ms, finer than the
  last-seen/last-gossip bounds because a suspicion normally
  lives under the 300 ms default suspect timeout, so the
  buckets show fresh vs nearing vs past-timeout suspicions;
  an age exactly at a bound in that bound's bucket, the
  Prometheus `le` rule; buckets summing to the non-self
  SUSPECT members, ALIVE/DEAD excluded) as
  `metrics.suspect_age_ms` (`{"members":N,"hist":[...]}`)
  in `JSON` (before `last_seen_age_ms`), one
  `SUSPECTHIST [a,b,c,d,e,f] <members>` line after the
  `SUSPECT` lines in `METRICS`, and the cumulative
  `pulse_suspect_age_ms` histogram (`_sum`/`_count`) in
  `PROMETHEUS`. Always present (all zeros, 0 members, when
  nobody is suspected), a snapshot of current ages rather
  than a lifetime counter. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. See "Cluster suspect-age
  histogram" below.
- Cluster probe-rate histogram (1.34.0): the current per-member
  live windowed `probe_rate` values as one cluster distribution
  — raw six-bucket counts (<=0.5, (0.5,0.75], (0.75,0.9],
  (0.9,0.95], (0.95,1], >1 structurally 0, the same bounds as
  the per-member sampled-history histogram (1.30.0) so current
  and sampled rates read on one scale, a rate exactly at a
  bound in that bound's bucket, the Prometheus `le` rule;
  buckets summing to the non-self members with at least one
  direct probe in their window, SUSPECT/DEAD keeping their last
  rate until GC, self/never-probed excluded) as
  `metrics.probe_rate` (`{"members":N,"hist":[...]}`) in `JSON`
  (before `suspect_age_ms`), one
  `PROBERATEHIST [a,b,c,d,e,f] <members>` line after the
  `LOWRATE` lines in `METRICS`, and the cumulative
  `pulse_probe_rate` histogram (`_sum`/`_count`) in
  `PROMETHEUS`. Always present (all zeros, 0 members, before
  any probe), a snapshot of current rates rather than the
  sampled history or a lifetime counter, so a healthy cluster
  piles into (0.95,1] and a lossy link walks left without
  bucketing every member series client-side. Cluster-level, so
  no per-member `SNAPSHOT`/`EVENT` field. See "Cluster
  probe-rate histogram" below.
- Cluster phi histogram (1.35.0): the current per-member live
  `phi` values as one cluster distribution — raw six-bucket
  counts (<=0.5, (0.5,1], (1,2], (2,4], (4,8], >8, the same
  bounds as the per-member sampled-history histogram (1.29.0)
  so current and sampled phi read on one scale, a phi exactly
  at a bound in that bound's bucket, the Prometheus `le` rule;
  buckets summing to the non-self members with heartbeat
  history, SUSPECT/DEAD phi keeping growing until GC,
  self/never-heard excluded) as `metrics.phi`
  (`{"members":N,"hist":[...]}`) in `JSON` (before
  `probe_rate`), one `CLUSTERPHIHIST [a,b,c,d,e,f] <members>`
  line after the `PHI` lines in `METRICS`, and the cumulative
  `pulse_phi` histogram (`_sum`/`_count`) in `PROMETHEUS`.
  Always present (all zeros, 0 members, with phi mode off or
  before any heartbeat history), a snapshot of current phi
  rather than the sampled history or a lifetime counter, so a
  healthy cluster piles into <=0.5 and a failing peer walks
  right without bucketing every member series client-side.
  Cluster-level, so no per-member `SNAPSHOT`/`EVENT` field.
  See "Cluster phi histogram" below.
- Cluster RTT-mean histogram (1.36.0): the current per-member
  mean probe RTTs as one cluster distribution — raw
  six-bucket counts (<=1, (1,5], (5,10], (10,50], (50,100],
  >100 ms, the first four bounds on the probe-RTT sample
  scale and 100 the default ack timeout, so a mean past it
  averages answers too late for the direct probe; a mean
  exactly at a bound in that bound's bucket, the Prometheus
  `le` rule; buckets summing to the non-self members that
  have answered a probe, SUSPECT/DEAD keeping their last
  mean until GC, self/never-answered excluded) as
  `metrics.rtt_mean_ms` (`{"members":N,"hist":[...]}`) in
  `JSON` (before `phi`), one
  `RTTMEANHIST [a,b,c,d,e,f] <members>` line after the `RTT`
  lines in `METRICS`, and the cumulative `pulse_rtt_mean_ms`
  histogram (`_sum`/`_count`) in `PROMETHEUS`. Always
  present (all zeros, 0 members, before any probe is
  answered), a snapshot of current means rather than the
  lifetime probe-RTT sample histogram, so a healthy cluster
  piles into <=1 and a slow link walks right without
  bucketing every member series client-side. Cluster-level,
  so no per-member `SNAPSHOT`/`EVENT` field. See "Cluster
  RTT-mean histogram" below.
- Cluster flap-count histogram (1.37.0): the current
  per-member lifetime flap counts as one cluster
  distribution — raw six-bucket counts (<=0, (0,1], (1,3],
  (3,5], (5,10], >10, so never-flapped, once, a few,
  several, many and chronic read apart; a count exactly at
  a bound in that bound's bucket, the Prometheus `le` rule;
  buckets summing to every non-self member, never-flapped
  counted at 0 since `flap_count` is always a number —
  unlike the age/rate histograms, which exclude undefined
  values — SUSPECT/DEAD keeping their count until GC, self
  excluded) as `metrics.flap_count`
  (`{"members":N,"hist":[...]}`) in `JSON` (before
  `rtt_mean_ms`), one `FLAPHIST [a,b,c,d,e,f] <members>`
  line after the `FLAP` lines in `METRICS`, and the
  cumulative `pulse_flap_count` histogram (`_sum`/`_count`)
  in `PROMETHEUS`. Always present (all zeros, 0 members,
  when the table holds only self), a snapshot of the
  lifetime counts rather than the recent `flaps_10m`
  window, so a healthy cluster piles into <=0 and chronic
  flappers walk right without bucketing every member
  series client-side. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. See "Cluster flap-count
  histogram" below.
- Cluster flaps-10m histogram (1.38.0): the current
  per-member recent flap counts (cycles completed in the
  last 10 minutes) as one cluster distribution — raw
  six-bucket counts (<=0, (0,1], (1,3], (3,5], (5,10],
  >10, the same bounds as the lifetime flap-count
  histogram so the two shapes read on one scale and a
  member's recent bucket never sits right of its lifetime
  bucket; a count exactly at a bound in that bound's
  bucket; buckets summing to every non-self member, quiet
  counted at 0 since `flaps_10m` is always a number, and
  flaps aged out of the window back at 0; SUSPECT/DEAD
  keeping their recent count until GC or the window slides
  past, self excluded) as `metrics.flaps_10m`
  (`{"members":N,"hist":[...]}`) in `JSON` (after
  `flap_count`, before `rtt_mean_ms`), one
  `FLAPS10MHIST [a,b,c,d,e,f] <members>` line after the
  `FLAPHIST` line in `METRICS`, and the cumulative
  `pulse_flaps_10m` histogram (`_sum`/`_count`) in
  `PROMETHEUS`. Always present (all zeros, 0 members,
  when the table holds only self), a snapshot of the
  recent window rather than the lifetime counts, so a
  cluster flapping right now walks right and settles back
  left as the window slides without bucketing every member
  series client-side. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. See "Cluster flaps-10m
  histogram" below.
- Cluster traffic-totals histograms (1.39.0): the current
  per-member lifetime gossip traffic totals, sent and
  received separately on one decade scale, as two cluster
  distributions — raw six-bucket counts (<=0, (0,10],
  (10,100], (100,1000], (1000,10000], >10000, decades
  because lifetime message counts span orders of magnitude
  from never-exchanged to long-lived; a total exactly at a
  bound in that bound's bucket; each shape summing to every
  non-self member, never-exchanged counted at 0 since the
  totals are always numbers, so a peer probed but never
  heard from climbs the sent shape while sitting at <=0
  received; SUSPECT/DEAD keeping their totals until GC,
  self excluded) as `metrics.traffic_sent` /
  `metrics.traffic_recv` (`{"members":N,"hist":[...]}`) in
  `JSON` (after `flaps_10m`, before `rtt_mean_ms`), one
  `TRAFFICSENTHIST [a,b,c,d,e,f] <members>` and one
  `TRAFFICRECVHIST [a,b,c,d,e,f] <members>` line after the
  `TRAFFIC` lines in `METRICS`, and the cumulative
  `pulse_traffic_sent` / `pulse_traffic_recv` histograms
  (`_sum`/`_count`) in `PROMETHEUS`. Always present (all
  zeros, 0 members, when the table holds only self), a
  snapshot of the lifetime totals, so each shape only walks
  right until a member is GC'd or a new one joins at the
  left. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. See "Cluster traffic-totals
  histograms" below.
- Cluster probe-counts histograms (1.40.0): the current
  per-member lifetime direct-probe counts, sent and
  answered separately on one decade scale, as two cluster
  distributions — raw six-bucket counts (<=0, (0,10],
  (10,100], (100,1000], (1000,10000], >10000, the same
  bounds as the traffic-totals histograms so probe volume
  and gossip volume read on one scale; a count exactly at a
  bound in that bound's bucket; each shape summing to every
  non-self member, never-probed counted at 0 since the
  counts are always numbers, so a peer probed but never
  answering climbs the sent shape while sitting at <=0
  answered, and answered never sits right of sent for the
  same member; SUSPECT/DEAD keeping their counts until GC,
  self excluded) as `metrics.probes_sent` /
  `metrics.probes_answered` (`{"members":N,"hist":[...]}`) in
  `JSON` (after `traffic_recv`, before `rtt_mean_ms`), one
  `PROBESSENTHIST [a,b,c,d,e,f] <members>` and one
  `PROBESANSWEREDHIST [a,b,c,d,e,f] <members>` line after the
  `PROBES` lines in `METRICS`, and the cumulative
  `pulse_probes_sent` / `pulse_probes_answered` histograms
  (`_sum`/`_count`) in `PROMETHEUS`. Always present (all
  zeros, 0 members, when the table holds only self), a
  snapshot of the lifetime counts, so each shape only walks
  right until a member is GC'd or a new one joins at the
  left. Cluster-level, so no per-member `SNAPSHOT`/`EVENT`
  field. See "Cluster probe-counts histograms" below.
- Cluster indirect-probe-counts histograms (1.41.0): the
  current per-member lifetime indirect-probe counts,
  requested / answered / unanswered / relayless separately
  on one decade scale, as four cluster distributions — raw
  six-bucket counts (<=0, (0,10], (10,100], (100,1000],
  (1000,10000], >10000, the same bounds as the probe-counts
  histograms so direct-probe volume and escalation volume
  read on one scale; a count exactly at a bound in that
  bound's bucket; each shape summing to every non-self
  member, never-escalated-about counted at 0 since the
  counts are always numbers, so a peer escalated about but
  never answering climbs the requested shape while sitting
  at <=0 answered, and a relay-less-only peer climbs
  relayless alone; requested counts PING_REQs sent, one per
  relay asked, while the other three count resolved
  escalations; SUSPECT/DEAD keeping their counts until GC,
  self excluded) as `metrics.indirect_requested_hist` /
  `indirect_answered_hist` / `indirect_unanswered_hist` /
  `indirect_relayless_hist` (`{"members":N,"hist":[...]}`,
  `_hist` keys because the plain `indirect_*` keys are the
  global scalar totals) in `JSON` (after `probes_answered`,
  before `rtt_mean_ms`), one `INDIRECTREQUESTEDHIST
  [a,b,c,d,e,f] <members>` line and its `ANSWERED` /
  `UNANSWERED` / `RELAYLESS` siblings after the `INDIRECT`
  lines in `METRICS`, and the cumulative
  `pulse_indirect_requested` / `pulse_indirect_answered` /
  `pulse_indirect_unanswered` / `pulse_indirect_relayless`
  histograms (`_sum`/`_count`, no `_total` — that suffix is
  the global scalar counters) in `PROMETHEUS`. Always
  present (all zeros, 0 members, when the table holds only
  self), a snapshot of the lifetime counts, so each shape
  only walks right until a member is GC'd or a new one
  joins at the left. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. See "Cluster
  indirect-probe-counts histograms" below.
- Cluster relay-counts histograms (1.42.0): the current
  per-member lifetime relay counts, forwarded / expired /
  dropped separately on one decade scale, as three cluster
  distributions — raw six-bucket counts (<=0, (0,10],
  (10,100], (100,1000], (1000,10000], >10000, the same
  bounds as the indirect-counts histograms so requester-side
  escalation volume and relay-side load read on one scale; a
  count exactly at a bound in that bound's bucket; each shape
  summing to every non-self member, never-relayed-about
  counted at 0 since the counts are always numbers, so a
  peer climbing dropped while sitting at <=0 forwarded is
  shedding relay load, and one climbing expired alone never
  answers its relayed probes; forwarded plus expired plus
  dropped is every PING_REQ about the peer that resolved
  here; SUSPECT/DEAD keeping their counts until GC, self
  excluded) as `metrics.relay_forwarded_hist` /
  `relay_expired_hist` / `relay_dropped_hist`
  (`{"members":N,"hist":[...]}`, `_hist` keys matching the
  `indirect_*_hist` shape) in `JSON` (after
  `indirect_relayless_hist`, before `rtt_mean_ms`), one
  `RELAYFORWARDEDHIST [a,b,c,d,e,f] <members>` line and its
  `EXPIRED` / `DROPPED` siblings after the `RELAY` lines in
  `METRICS`, and the cumulative `pulse_relay_forwarded` /
  `pulse_relay_expired` / `pulse_relay_dropped` histograms
  (`_sum`/`_count`, no `_total` — that suffix is the
  per-member and global scalar counters) in `PROMETHEUS`.
  Always present (all zeros, 0 members, when the table holds
  only self), a snapshot of the lifetime counts, so each
  shape only walks right until a member is GC'd or a new one
  joins at the left. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. See "Cluster relay-counts
  histograms" below.
- Cluster seed-rejoin-count histogram (1.43.0): the current
  per-member lifetime seed-rejoin counts as one cluster
  distribution — raw six-bucket counts (<=0, (0,10],
  (10,100], (100,1000], (1000,10000], >10000, the same
  bounds as the relay-counts histograms so rejoin volume
  and relay load read on one scale; a count exactly at a
  bound in that bound's bucket; summing to every non-self
  member, never-re-joined and non-seed members counted at
  0 since the count is always a number, so a seed climbing
  right alone is the one that keeps going down while the
  rest of the cluster sits at <=0; SUSPECT/DEAD keeping
  their counts until GC, self excluded, and a re-joined
  seed GC'd or not yet joined contributing no sample, so
  the summed counts can sit below the `seed_rejoins`
  total) as `metrics.seed_rejoins_hist`
  (`{"members":N,"hist":[...]}`, the `_hist` key because
  plain `seed_rejoins` is the global scalar) in `JSON`
  (after `relay_dropped_hist`, before `rtt_mean_ms`), one
  `SEEDREJOINHIST [a,b,c,d,e,f] <members>` line after the
  `RELAY*HIST` lines in `METRICS`, and the cumulative
  `pulse_seed_rejoins` histogram (`_sum`/`_count`, no
  `_total` — that suffix is the labelled per-seed counter)
  in `PROMETHEUS`. Always present (all zeros, 0 members,
  when the table holds only self), a snapshot of the
  lifetime counts, so the shape only walks right until a
  member is GC'd or a new one joins at the left.
  Cluster-level, so no per-member `SNAPSHOT`/`EVENT`
  field. See "Cluster seed-rejoin-count histogram" below.
- Cluster seed-rejoin-backoff histogram (1.44.0): the current
  per-member seed-rejoin backoff delays as one cluster
  distribution — raw six-bucket counts (<=0, (0,5000],
  (5000,10000], (10000,20000], (20000,30000], >30000 ms,
  the backoff schedule's own 5/10/20/30 s steps so each
  bucket is one stage of an outage; a delay exactly at a
  bound in that bound's bucket; summing to every non-self
  member, never-re-joined, non-seed and recovered-and-reset
  members counted at 0 since the delay is always a number,
  so seeds climbing right together are an outage ageing
  and one seed alone at the cap is a seed that is gone
  while the rest recovered; SUSPECT/DEAD keeping their
  delays until GC, self excluded, and a seed still backing
  off that was GC'd or has not joined yet contributing no
  sample, so the summed delays can sit below the per-seed
  breakdown's; the delay is the jittered value actually
  scheduled, so a stage can land either side of its bound
  and a jittered-up cap reads >30000) as
  `metrics.seed_rejoin_backoff_ms_hist`
  (`{"members":N,"hist":[...]}`, the `_hist` key because
  plain `seed_rejoin_backoff_ms` is the per-seed object) in
  `JSON` (after `seed_rejoins_hist`, before `rtt_mean_ms`),
  one `SEEDREJOINBACKOFFHIST [a,b,c,d,e,f] <members>` line
  after the `SEEDREJOINHIST` line in `METRICS`, and the
  cumulative `pulse_seed_rejoin_backoff_ms_hist` histogram
  (`_sum`/`_count`, the `_hist` suffix because the plain
  name is the labelled per-seed gauge) in `PROMETHEUS`.
  Always present (all zeros, 0 members, when the table
  holds only self), a snapshot of the current delays, so
  the shape walks right as an outage ages and collapses
  back to <=0 as seeds recover. Cluster-level, so no
  per-member `SNAPSHOT`/`EVENT` field. See "Cluster
  seed-rejoin-backoff histogram" below.
- Cluster seed-rejoin-failures histogram (1.45.0): the current
  per-member consecutive unanswered re-JOIN counts as one
  cluster distribution — raw six-bucket counts (<=0, (0,1],
  (1,2], (2,3], (3,10], >10, the backoff schedule's own
  stages in attempts — first miss, second, third reaching
  the 30 s cap, then at the cap — so it diffs against the
  backoff-delay histogram (1.44.0) without the jitter; a
  streak exactly at a bound in that bound's bucket;
  summing to every non-self member, never-re-joined,
  non-seed and recovered-and-reset members counted at 0
  since the streak is always a number, so seeds climbing
  right together are an outage deepening and one seed
  alone past 10 is a seed that is gone while the rest
  recovered; SUSPECT/DEAD keeping their streaks until GC,
  self excluded, and a seed mid-streak that was GC'd or
  has not joined yet contributing no sample, so the
  summed streaks can sit below the per-seed entries'; the
  streak is exact policy state, never jittered) as
  `metrics.seed_rejoin_failures_hist`
  (`{"members":N,"hist":[...]}`, the `_hist` key matching
  the backoff sibling, leaving the plain name for a
  per-seed failures breakdown) in `JSON` (after
  `seed_rejoin_backoff_ms_hist`, before `rtt_mean_ms`),
  one `SEEDREJOINFAILURESHIST [a,b,c,d,e,f] <members>`
  line after the `SEEDREJOINBACKOFFHIST` line in
  `METRICS`, and the cumulative
  `pulse_seed_rejoin_failures_hist` histogram
  (`_sum`/`_count`) in `PROMETHEUS`. Always present (all
  zeros, 0 members, when the table holds only self), a
  snapshot of the current streaks, so the shape walks
  right as an outage deepens and collapses back to <=0
  as seeds recover. Cluster-level, so no per-member
  `SNAPSHOT`/`EVENT` field. See "Cluster
  seed-rejoin-failures histogram" below.
- Per-seed seed-rejoin failures breakdown (1.46.0): each
  re-joined seed's current consecutive unanswered re-JOIN
  streak — the exact policy state behind the jittered
  backoff delay (0.56.0), until now visible only bucketed
  cluster-wide in the failures histogram (1.45.0), which
  cannot name which seed is gone — as
  `seed_rejoin_failures_by_seed=<id>=N,<id>=N` in `METRICS`
  (right after the backoff delays, `-` when no seed has
  been re-joined yet), `"seed_rejoin_failures":{"<id>":N}`
  in the `JSON` metrics object (right after
  `seed_rejoin_backoff_ms`, `{}` when empty; the plain name
  the 1.45.0 histogram left free), and one labelled
  `pulse_seed_rejoin_failures{seed="<id>"} N` gauge sample
  per re-joined seed in `PROMETHEUS` (HELP/TYPE with no
  samples when nothing was re-joined). First-rejoin order
  like the other per-seed fields; 0 while the seed is
  ALIVE (streak reset, entry intact), climbing by one per
  unanswered attempt — 1 at the 10 s stage, 2 at 20 s, 3
  reaching the 30 s cap, past 10 a seed gone for a long
  stretch; a seed never re-joined has no entry anywhere,
  never a fabricated zero. See "Per-seed seed-rejoin
  failures" below.
- Seed-rejoin failures on WATCH (1.47.0): the same streak
  now rides the watcher surfaces too, parity with the
  per-seed breakdown (1.46.0) — live as trailing
  `seed_rejoin_failures=<n>` right after `seed_rejoins` on
  a `WATCH` `SNAPSHOT` line for a re-joined seed (0 while
  ALIVE, the real reset streak), and frozen at record time
  as the same trailing field after `seed_rejoins` on every
  `EVENT` line for such a seed and in the persisted
  `<data-dir>/events` file, so a replayed `JOINED` shows
  the streak the merge reset and a `DEAD` shows how deep
  into the backoff schedule the seed already was. Same
  gate as the count: self, non-seeds and never-re-joined
  seeds carry neither field, never a fabricated zero;
  pre-1.47.0 persisted lines load with no streak. See
  "Per-seed seed-rejoin failures" below.
- Seed-rejoin backoff on WATCH (1.48.0): the jittered delay
  before the next re-JOIN now rides the watcher surfaces
  too, parity with the per-seed breakdown (0.56.0) — live
  as trailing `seed_rejoin_backoff_ms=<n>` right after
  `seed_rejoin_failures` on a `WATCH` `SNAPSHOT` line for
  a re-joined seed (0 while ALIVE, no wait pending), and
  frozen at record time as the same trailing field after
  `seed_rejoin_failures` on every `EVENT` line for such a
  seed and in the persisted `<data-dir>/events` file, so a
  replayed `JOINED` shows the wait the merge cancelled and
  a `DEAD` shows the actual scheduled wait, not just the
  streak behind it. Same gate as the count: self,
  non-seeds and never-re-joined seeds carry none of the
  three fields, never a fabricated zero; pre-1.48.0
  persisted lines load with no backoff. See "Per-seed
  seed-rejoin failures" below.
- Seed last-rejoin time on WATCH (1.49.0): the wall-clock
  unix-ms time of the most recent re-JOIN now rides the
  watcher surfaces too, parity with the per-seed breakdown
  (0.55.0) — live as trailing `seed_last_rejoin_ms=<n>`
  right after `seed_rejoin_backoff_ms` on a `WATCH`
  `SNAPSHOT` line for a re-joined seed (kept while ALIVE,
  unlike the streak and the wait, which reset), and frozen
  at record time as the same trailing field after
  `seed_rejoin_backoff_ms` on every `EVENT` line for such
  a seed and in the persisted `<data-dir>/events` file, so
  a replayed `JOINED` shows when the retry that merged was
  sent and a `DEAD` shows when the seed was last retried,
  not just how many retries were spent. Same gate as the
  count: self, non-seeds and never-re-joined seeds carry
  none of the four fields, never a fabricated zero;
  pre-1.49.0 persisted lines load with no last-rejoin
  time. See "Per-seed seed-rejoin failures" below.
- Cluster seed-last-rejoin-age histogram (1.50.0): the
  current per-member ages of the most recent re-JOIN
  (now minus the per-seed last-rejoin timestamp) as one
  cluster distribution — raw six-bucket counts (<=5000,
  (5000,10000], (10000,20000], (20000,30000],
  (30000,60000], >60000 ms, the backoff schedule's own
  5/10/20/30 s steps plus a minute, so each bucket is
  one stage of an outage read backwards from the last
  attempt; an age exactly at a bound in that bound's
  bucket; summing to the re-joined seeds still in the
  table — never-re-joined and non-seed members excluded,
  never at age 0, since they have no last attempt to
  age, unlike the count/backoff/failures histograms
  where 0 is a real reading; a recovered seed keeps
  ageing right, its timestamp kept while its streak and
  wait reset, so ages at <=5000 are retries firing now
  and one seed past 60000 beside them recovered long
  ago; SUSPECT/DEAD keeping their ages until GC, self
  excluded, and a re-joined seed GC'd or not yet joined
  contributing no sample, so the summed ages can sit
  below the per-seed entries'; a future timestamp after
  a wall-clock step back clamps to age 0) as
  `metrics.seed_last_rejoin_age_ms_hist`
  (`{"members":N,"hist":[...]}`, the `_age_ms_hist` key
  because plain `seed_last_rejoin_ms` is the per-seed
  object of timestamps this ages) in `JSON` (after
  `seed_rejoin_failures_hist`, before `rtt_mean_ms`),
  one `SEEDLASTREJOINAGEHIST [a,b,c,d,e,f] <members>`
  line after the `SEEDREJOINFAILURESHIST` line in
  `METRICS`, and the cumulative
  `pulse_seed_last_rejoin_age_ms_hist` histogram
  (`_sum`/`_count`) in `PROMETHEUS`. Always present
  (all zeros, 0 members, when no re-joined seed is in
  the table), a snapshot of the current ages, so every
  age walks right with the clock until the next re-JOIN
  resets that seed to the left. Cluster-level, so no
  per-member `SNAPSHOT`/`EVENT` field. See "Cluster
  seed-last-rejoin-age histogram" below.
- Per-seed seed-last-rejoin-age breakdown (1.51.0): each
  re-joined seed's most recent re-JOIN aged against
  wall-clock now — until now visible only as the raw
  timestamp (0.55.0) a consumer had to age itself, or
  bucketed cluster-wide in the age histogram (1.50.0),
  which cannot name which seed was retried when — as
  `seed_last_rejoin_age_ms_by_seed=<id>=N,<id>=N` in
  `METRICS` (right after the failure streaks, `-` when no
  seed has been re-joined yet),
  `"seed_last_rejoin_age_ms":{"<id>":N}` in the `JSON`
  metrics object (right after `seed_rejoin_failures`,
  `{}` when empty; the plain name the 1.50.0 histogram
  left free), and one labelled
  `pulse_seed_last_rejoin_age_ms{seed="<id>"} N` gauge
  sample per re-joined seed in `PROMETHEUS` (HELP/TYPE
  with no samples when nothing was re-joined).
  First-rejoin order like the other per-seed fields; a
  small age is a retry firing now (or one that just
  merged), and a recovered seed keeps ageing — its
  timestamp is kept while streak and wait reset — so a
  large age beside failures 0 is history. Every
  re-joined seed rides, even one GC'd out of the table
  the histogram samples; a seed never re-joined has no
  entry anywhere, never a fabricated zero, and a future
  timestamp after a wall-clock step back clamps to 0.
  See "Per-seed seed-last-rejoin age" below.
- Seed last-rejoin age on WATCH (1.52.0): the age of the
  most recent re-JOIN now rides the watcher surfaces too,
  parity with the per-seed breakdown (1.51.0) — live as
  trailing `seed_last_rejoin_age_ms=<n>` right after
  `seed_last_rejoin_ms` on a `WATCH` `SNAPSHOT` line for a
  re-joined seed (kept ageing while ALIVE, unlike the
  streak and the wait, which reset), and frozen at record
  time as the same trailing field after
  `seed_last_rejoin_ms` on every `EVENT` line for such a
  seed and in the persisted `<data-dir>/events` file, so
  a replayed `JOINED` shows the retry that merged was
  fresh and a `DEAD` shows how stale the last retry
  already was, without ageing the timestamp client-side.
  Same gate as the count: self, non-seeds and
  never-re-joined seeds carry none of the five fields,
  never a fabricated zero; a future timestamp after a
  wall-clock step back clamps to age 0, and pre-1.52.0
  persisted lines load with no last-rejoin age. See
  "Per-seed seed-last-rejoin age" below.
- Per-seed seed-rejoin next-due time (1.53.0): when each
  re-joined seed's next re-JOIN is due — until now a
  consumer had to add the scheduled wait (0.56.0) to the
  last attempt (0.55.0) itself, and the monotonic
  deadline the scheduler actually uses is never printed
  because it means nothing outside the process — as
  `seed_rejoin_next_due_ms_by_seed=<id>=N,<id>=N` in
  `METRICS` (right after the last-rejoin ages, `-` when
  no seed has been re-joined yet),
  `"seed_rejoin_next_due_ms":{"<id>":N}` in the `JSON`
  metrics object (right after `seed_last_rejoin_age_ms`,
  `{}` when empty), and one labelled
  `pulse_seed_rejoin_next_due_ms{seed="<id>"} N` gauge
  sample per re-joined seed in `PROMETHEUS` (HELP/TYPE
  with no samples when nothing was re-joined). N is
  wall-clock unix ms, derived as last attempt plus the
  scheduled wait while a retry is pending, and 0 while
  the seed is ALIVE and no retry is pending (entry
  intact, like the streak and wait reset); a seed never
  re-joined has no entry anywhere, never a fabricated
  zero, and every re-joined seed rides even after GC.
  The stored last attempt is truncated to whole
  seconds, so the due time can read up to a second
  before the monotonic deadline actually fires. See
  "Per-seed seed-rejoin next-due time" below.
- Seed-rejoin next-due time on WATCH (1.54.0): when the
  next re-JOIN is due now rides the watcher surfaces too,
  parity with the per-seed breakdown (1.53.0) — live as
  trailing `seed_rejoin_next_due_ms=<n>` right after
  `seed_last_rejoin_age_ms` on a `WATCH` `SNAPSHOT` line
  for a re-joined seed (0 while ALIVE, no retry pending),
  and frozen at record time as the same trailing field
  after `seed_last_rejoin_age_ms` on every `EVENT` line
  for such a seed and in the persisted
  `<data-dir>/events` file, so a replayed `JOINED` shows
  the deadline the merge cancelled and a `DEAD` shows
  when the next retry fires, without adding the wait to
  the last attempt client-side. Same gate as the count:
  self, non-seeds and never-re-joined seeds carry none
  of the six fields, never a fabricated zero;
  pre-1.54.0 persisted lines load with no next-due time.
  See "Per-seed seed-rejoin next-due time" below.
- Per-member seed fields in JSON (1.55.0): the six
  seed-rejoin values a `WATCH` `SNAPSHOT` line carries
  trailing for a re-joined seed — count, failure streak,
  scheduled wait, last attempt, its live age and next
  due — now ride on the `JSON` member object itself as
  `"seed_rejoins"`, `"seed_rejoin_failures"`,
  `"seed_rejoin_backoff_ms"`, `"seed_last_rejoin_ms"`,
  `"seed_last_rejoin_age_ms"` and
  `"seed_rejoin_next_due_ms"` after
  `"phi_threshold_effective"`, so a consumer reads a
  seed's retry state beside its state and RTT without
  joining the metrics object's per-seed maps by id.
  Same gate, JSON style: all six are `null` for self, a
  non-seed and a seed never re-joined, never a
  fabricated zero; a healed seed keeps numbers (streak,
  wait and due reset to 0, timestamp kept, age ageing),
  and a GC'd seed has no member object, so it rides
  only in the per-seed maps. See "Per-seed seed-rejoin
  next-due time" below.
- Cluster seed-rejoin next-due-in histogram (1.56.0):
  the current per-member times until the next re-JOIN
  fires (the per-seed next-due time minus now) as one
  cluster distribution — raw six-bucket counts (<=0,
  (0,5000], (5000,10000], (10000,20000], (20000,30000],
  >30000 ms, the backoff histogram's own bounds (1.44.0)
  so the scheduled wait and the wait still remaining read
  on one scale and a seed's remaining bucket never sits
  right of its scheduled bucket; a remaining wait exactly
  at a bound in that bound's bucket; summing to the seeds
  still in the table with a retry pending —
  never-re-joined, non-seed and recovered-and-reset
  members excluded, never at 0, since they have no
  time-until-next and 0 would claim a retry is due now,
  unlike the count/backoff/failures histograms where 0
  is a real reading and unlike the age histogram, where
  a recovered seed keeps ageing instead of dropping out;
  a passed deadline clamps to 0, due now or overdue, the
  second-truncated timestamp reading the due time up to
  a second early; SUSPECT/DEAD keeping their remaining
  waits until GC, self excluded, and a seed awaiting a
  retry GC'd or not yet joined contributing no sample,
  so the summed waits can sit below the per-seed
  entries') as `metrics.seed_rejoin_next_due_in_ms_hist`
  (`{"members":N,"hist":[...]}`, the `_in_ms_hist` key
  because plain `seed_rejoin_next_due_ms` is the per-seed
  object of due times this counts down from) in `JSON`
  (after `seed_last_rejoin_age_ms_hist`, before
  `rtt_mean_ms`), one
  `SEEDREJOINNEXTDUEINHIST [a,b,c,d,e,f] <members>` line
  after the `SEEDLASTREJOINAGEHIST` line in `METRICS`,
  and the cumulative
  `pulse_seed_rejoin_next_due_in_ms_hist` histogram
  (`_sum`/`_count`) in `PROMETHEUS`. Always present
  (all zeros, 0 members, when no seed in the table
  awaits a retry), a snapshot of the current remaining
  waits, so every wait walks left with the clock until
  the re-JOIN fires and jumps right or drops out.
  Cluster-level, so no per-member `SNAPSHOT`/`EVENT`
  field. See "Cluster seed-rejoin next-due-in
  histogram" below.
- Per-seed seed-rejoin next-due-in breakdown (1.57.0):
  the time still remaining until each pending seed's
  next re-JOIN — its next-due time (1.53.0) minus now,
  clamped to 0 past the deadline — naming the seed the
  cluster next-due-in histogram (1.56.0) only buckets,
  without counting down every due time client-side, as
  `seed_rejoin_next_due_in_ms_by_seed=<id>=N,<id>=N` in
  `METRICS` (after the due times, `-` when nothing is
  pending), `"seed_rejoin_next_due_in_ms":{"<id>":N}`
  in the `JSON` metrics object (after
  `seed_rejoin_next_due_ms`, `{}` when nothing is
  pending), and one labelled
  `pulse_seed_rejoin_next_due_in_ms{seed="<id>"} N`
  gauge sample per pending seed in `PROMETHEUS`
  (HELP/TYPE with no samples when nothing is pending).
  Only seeds with a retry pending ride, in
  first-rejoin order, every one even after GC (unlike
  the histogram, which samples the table): a recovered
  seed drops out instead of reading 0, which would
  claim a retry is due now, and a seed never re-joined
  has no entry. See "Per-seed seed-rejoin next-due-in
  breakdown" below.
- Per-member / SNAPSHOT seed-rejoin countdown (1.58.0):
  the same remaining wait now rides beside the member
  itself, not only in the per-seed maps — as
  `"seed_rejoin_next_due_in_ms"` on the `JSON` member
  object after `"seed_rejoin_next_due_ms"`, and live as
  trailing `seed_rejoin_next_due_in_ms=<n>` after
  `seed_rejoin_next_due_ms` on a `WATCH` `SNAPSHOT`
  line, so a consumer filtering `members[]` or watching
  the table reads "fires in N ms" without joining the
  metrics maps by id or counting a due time down
  itself. Pending-only gate, unlike the six fields
  before it: a number (due minus now, clamped to 0
  past the deadline) only while a retry is pending;
  `null` in `JSON` and absent on `SNAPSHOT` for a
  healed seed, self, a non-seed and a seed never
  re-joined, never a fabricated due-now 0. `EVENT`
  lines freeze it since 1.72.0 (below). See
  "Per-seed seed-rejoin
  next-due-in breakdown" below.
- Pending seed-retry count (1.59.0): how many seeds have
  a re-JOIN retry pending right now, as
  `seed_rejoin_pending=<n>` in `METRICS` (after the
  countdown map), `"seed_rejoin_pending":<n>` in the
  `JSON` metrics object (after the countdown object),
  and the unlabelled `pulse_seed_rejoin_pending` gauge
  in `PROMETHEUS` — the count behind the countdown maps,
  GC'd seeds included, so an operator alerts on "any
  seed still unreachable" without counting map entries
  or labelled series. Always present; 0 is a real
  nothing-pending reading (healed and never-re-joined
  seeds do not count), unlike the countdown map, which
  drops a healed seed entirely. See "Per-seed
  seed-rejoin next-due-in breakdown" below.
- Pending seed-retry count on STATUS (1.60.0): the same
  count now trails both one-line health checks as
  `seed_rejoin_pending=<n>` — after `total=` on the
  control-plane `STATUS` reply and on the periodic
  `STATUS alive=... total=...` log line — so the check an
  operator already polls or greps also answers "is any
  seed still unreachable" without a second `METRICS`
  poll. Same gate and reading as 1.59.0 (GC'd seeds
  included, healed/never-re-joined not counting, 0 a
  real nothing-pending reading, always present). See
  "Per-seed seed-rejoin next-due-in breakdown" below.
- Pending seed-retry count at the JSON top level
  (1.61.0): the `JSON` header mirrors the `STATUS`
  fields (`id`/`uptime`/`alive`/`suspect`/`dead`/
  `total`), and since 1.60.0 `STATUS` also trails
  `seed_rejoin_pending` — so the same count now rides
  at the top level right after `"total"`, before
  `"members"`, and a consumer reading only the header
  (`jq .seed_rejoin_pending`, a streaming parse that
  stops before the metrics object) gets the same
  seed-unreachable answer without digging into
  `metrics.seed_rejoin_pending` (1.59.0, kept). Same
  gate and reading (GC'd seeds included,
  healed/never-re-joined not counting, 0 always
  present). See "Per-seed seed-rejoin next-due-in
  breakdown" below.
- Pending seed-retry count on the WATCH header
  (1.62.0): the count trails `STATUS` (1.60.0) and
  rides the `JSON` header (1.61.0), but a watcher
  connecting mid-incident still needed a second poll
  to learn whether any seed was unreachable — the
  per-member `SNAPSHOT` seed fields name each seed,
  not the cluster total. The same count now trails
  the `OK watching` header line as
  `seed_rejoin_pending=<n>`, before the `SNAPSHOT`
  lines (cluster state, so once on the header, not
  repeated per `SNAPSHOT`/`EVENT` line), read from
  the same ledger as the snapshot. Same gate and
  reading (GC'd seeds included, healed/never-re-joined
  not counting, 0 always present), a connect-time
  snapshot like the `SNAPSHOT` lines themselves. See
  "Per-seed seed-rejoin next-due-in breakdown" below.
- Pending seed-retry count on the WATCH heartbeat
  (1.63.0): the header count (1.62.0) is a connect-time
  snapshot, so a watcher already connected when a seed
  became unreachable — or healed — still needed a
  reconnect or a second poll. The idle heartbeat now
  trails the same count, read fresh at heartbeat time:
  `HEARTBEAT <unix-seconds> seed_rejoin_pending=<n>`
  (paused streams included, since their heartbeat is
  the same line). Same gate and reading (GC'd seeds
  included, healed/never-re-joined not counting, 0
  always present); still no sequence number, still
  sent regardless of filter. See "Per-seed seed-rejoin
  next-due-in breakdown" below.
- Pending seed-retry count on the WATCH GAP line
  (1.64.0): the `GAP` line is the other stream-control
  line beside the header (1.62.0) and the heartbeat
  (1.63.0), and a reconnecting watcher whose resume
  point was evicted is catching up mid-incident. Both
  GAP lines — the replay gap at stream start and the
  first-wait gap — now trail the same count, read
  fresh at GAP time:
  `GAP <requested> <oldest> seed_rejoin_pending=<n>`.
  The two seq fields keep their positions. Same gate
  and reading (GC'd seeds included, healed/
  never-re-joined not counting, 0 always present).
  See "Per-seed seed-rejoin next-due-in breakdown"
  below.
- Pending seed-retry count on the WATCH ERR gap and
  OK paused/resumed lines (1.65.0): the remaining
  stream-control lines. A stream dropped mid-flight
  (or resumed past the ring) ends with
  `ERR gap: events lost, reconnect
  seed_rejoin_pending=<n>`, and the one-shot pause /
  resume replies read `OK paused <session>
  seed_rejoin_pending=<n>` / `OK resumed <session>
  seed_rejoin_pending=<n>` — both read fresh when the
  line fires, existing text/session field keeping
  their positions. Same gate and reading (GC'd seeds
  included, healed/never-re-joined not counting, 0
  always present). See "Per-seed seed-rejoin
  next-due-in breakdown" below.
- Pending seed-retry count on every remaining ERR reply
  (1.66.0): the ERR gap line got the count in 1.65.0, but
  every other refusal — LEAVE/META/RELOAD errors, WATCH
  pause/resume and filter refusals, watch-not-supported,
  empty and unknown commands — said nothing about seed
  health. Every ERR reply now trails the same count, read
  fresh at reply time: `ERR <reason>
  seed_rejoin_pending=<n>`, the existing ERR text keeping
  its position as the line's prefix. Same gate and reading
  (GC'd seeds included, healed/never-re-joined not
  counting, 0 always present). See "Per-seed seed-rejoin
  next-due-in breakdown" below.
- Pending seed-retry count on the OK LEAVE/META/RELOAD
  replies (1.67.0): every ERR reply got the count in
  1.66.0 and the OK watching/paused/resumed lines in
  1.62.0/1.65.0, but a successful `LEAVE`, `META` or
  `RELOAD` — the replies an operator driving the cluster
  mid-incident actually reads — still said nothing about
  seed health. Those three OK replies now trail the same
  count, read fresh at reply time: `OK <id>
  seed_rejoin_pending=<n>`, `OK <key=value>
  seed_rejoin_pending=<n>`, `OK peers=N added=A dropped=D
  kept=K bad=B seed_rejoin_pending=<n>`, the existing OK
  text keeping its position as the line's prefix. Same
  gate and reading (GC'd seeds included,
  healed/never-re-joined not counting, 0 always present).
  See "Per-seed seed-rejoin next-due-in breakdown" below.
- Pending seed-retry count on the MEMBERS/PEERS END lines
  (1.68.0): the OK LEAVE/META/RELOAD replies got the count
  in 1.67.0 and every ERR reply in 1.66.0, but the two
  plain listing replies still ended in a bare `END`, so an
  operator listing the table mid-incident needed a second
  `STATUS` poll to learn whether a seed was unreachable.
  Both listings now end `END seed_rejoin_pending=<n>`,
  read fresh at reply time, `END` keeping its position as
  the line's prefix. Same gate and reading (GC'd seeds
  included, healed/never-re-joined not counting, 0 always
  present). See "Per-seed seed-rejoin next-due-in
  breakdown" below.
- Pending seed-retry count on the WATCH snapshot END line
  (1.69.0): the MEMBERS/PEERS END lines got the count in
  1.68.0, but the WATCH snapshot still closed with a bare
  `END`, so a consumer keying off the snapshot terminator
  rather than retaining the header count (1.62.0) got no
  seed-health reading at the bracket's close. The snapshot
  now ends `END seed_rejoin_pending=<n>`, read fresh at
  the close (so it can differ from the connect-time header
  only if a retry started or healed while the snapshot was
  being sent), `END` keeping its position as the line's
  prefix. Same gate and reading (GC'd seeds included,
  healed/never-re-joined not counting, 0 always present).
  See "Per-seed seed-rejoin next-due-in breakdown" below.
- Pending seed-retry count on the STATUS/METRICS/JSON/
  PROMETHEUS END lines (1.70.0): the MEMBERS/PEERS END
  lines got the count in 1.68.0 and the WATCH snapshot
  END line in 1.69.0, but the four one-shot summary
  replies still closed with a bare `END`, so a consumer
  keying off their terminator rather than the count each
  body already carries got no seed-health reading at the
  reply's close. All four now end
  `END seed_rejoin_pending=<n>`, read fresh at reply
  time, `END` keeping its position as the line's prefix.
  Same gate and reading (GC'd seeds included,
  healed/never-re-joined not counting, 0 always
  present). See "Per-seed seed-rejoin next-due-in
  breakdown" below.
- Pending seed-retry count on WATCH EVENT lines
  (1.71.0): the count trails the header (1.62.0), the
  heartbeat (1.63.0), the GAP/ERR/OK lines
  (1.64.0-1.67.0) and every END line (1.68.0-1.70.0),
  but the EVENT lines themselves — the lines a watcher
  actually consumes — said nothing about seed health
  at the transition. Every EVENT line now trails
  `seed_rejoin_pending=<n>`, after
  `seed_rejoin_next_due_ms` when that is present.
  Unlike the stream-control lines, which read the
  count fresh when they fire, the EVENT count is
  frozen at record time like every other EVENT field,
  and the persisted events file carries it too, so a
  replayed SUSPECTED/DEAD still shows whether any seed
  was unreachable when it happened and a JOINED/REVIVED
  shows the count the merge left behind. Cluster-level,
  so it rides on every event, self included. Same gate
  and reading (GC'd seeds included,
  healed/never-re-joined not counting, 0 always
  present); absent only on a persisted line written
  before 1.71.0, which loads with it -1. See "Per-seed
  seed-rejoin next-due-in breakdown" below.
- Seed-rejoin next-due-in countdown on WATCH EVENT
  lines (1.72.0): the countdown rides the per-seed
  maps (1.57.0), the `JSON` member object and live
  `SNAPSHOT` lines (1.58.0), and the pending count
  froze on EVENT lines in 1.71.0, but an EVENT for a
  down seed still carried only the next-due deadline
  (1.54.0), so a replay consumer had to subtract the
  event time from it to learn how soon the retry was
  due to fire at the transition. An EVENT whose
  member seed had a retry pending now trails
  `seed_rejoin_next_due_in_ms=<n>` after
  `seed_rejoin_next_due_ms` and before
  `seed_rejoin_pending`, frozen at record time (due
  minus wall-clock now, clamped to 0 past the
  deadline), and the persisted events file carries
  it too, so a replayed SUSPECTED/DEAD still shows
  the remaining wait it froze. Pending-only gate,
  matching `SNAPSHOT`: absent for a healed seed
  (never a fabricated due-now 0, while its
  `seed_rejoin_next_due_ms=0` stays), self, a
  non-seed and a seed never re-joined; absent only
  otherwise on a persisted line written before
  1.72.0, which loads with it -1. See "Per-seed
  seed-rejoin next-due-in breakdown" below.
- Optional shared secret (`--secret`): nodes started with the same
  secret only accept traffic from peers presenting it, so two clusters
  on the same network cannot accidentally merge. See "Shared secret"
  below. Nodes without a secret behave exactly as before.
- IPv6 (`--ipv6`): a node can run entirely over IPv6, with bracketed
  member ids (`[::1]:17101`), the control plane on `::1`, and
  `pulse-ctl` accepting `[::1]:port`. See "IPv6" below. IPv4 remains
  the default and is unchanged.
- Seed rejoin: a node that starts while its seed is down re-sends
  `JOIN` to the seed (logged as `REJOIN`) until the seed
  answers, so a late-starting seed still merges the cluster instead
  of leaving the node isolated forever. The first retry fires on
  the ~5 s tick, then the retry backs off (0.56.0) — each
  consecutive unanswered re-JOIN doubles the wait, up to a 30 s
  cap. The retry is counted as
  `seed_rejoins` in `METRICS` and `JSON` and as
  `pulse_seed_rejoin_total` in `PROMETHEUS` (0.53.0), broken down
  per seed as `seed_rejoins_by_seed` in `METRICS` and `JSON` and
  with a `seed` label on the Prometheus counter (0.54.0), so an
  operator can see which seed a node keeps rejoining, and with the
  wall-clock time of each seed's most recent re-JOIN as
  `seed_last_rejoin_ms_by_seed` in `METRICS`,
  `"seed_last_rejoin_ms"` in `JSON`, and a labelled
  `pulse_seed_last_rejoin_ms` gauge in `PROMETHEUS` (0.55.0), so
  an operator can see when each seed was last retried — a seed
  that was never re-joined has no entry anywhere, never a
  fabricated zero. The retry backs off (0.56.0): each consecutive
  unanswered re-JOIN doubles the wait — 10 s, 20 s, capped at
  30 s, jittered — so a permanently dead seed is probed less and
  less often, and the current wait rides per seed as
  `seed_rejoin_backoff_ms_by_seed` in `METRICS`,
  `"seed_rejoin_backoff_ms"` in `JSON`, and a labelled
  `pulse_seed_rejoin_backoff_ms` gauge in `PROMETHEUS`, 0 while
  the seed is ALIVE, and the exact streak behind that delay
  rides per seed as `seed_rejoin_failures_by_seed` in
  `METRICS`, `"seed_rejoin_failures"` in `JSON`, and a
  labelled `pulse_seed_rejoin_failures` gauge in
  `PROMETHEUS` (1.46.0), 0 while the seed is ALIVE, and
  the age of each seed's most recent re-JOIN rides per
  seed as `seed_last_rejoin_age_ms_by_seed` in
  `METRICS`, `"seed_last_rejoin_age_ms"` in `JSON`, and a
  labelled `pulse_seed_last_rejoin_age_ms` gauge in
  `PROMETHEUS` (1.51.0), keeping ageing after the seed
  recovers, and on the `WATCH` surfaces as trailing
  `seed_last_rejoin_age_ms=<n>` after the timestamp —
  live on `SNAPSHOT`, frozen at record time on `EVENT`
  and in the persisted events file (1.52.0), and when the
  next re-JOIN is due rides per seed as
  `seed_rejoin_next_due_ms_by_seed` in `METRICS`,
  `"seed_rejoin_next_due_ms"` in `JSON`, and a labelled
  `pulse_seed_rejoin_next_due_ms` gauge in `PROMETHEUS`
  (1.53.0), 0 while ALIVE with no retry pending, and on
  the `WATCH` surfaces as trailing
  `seed_rejoin_next_due_ms=<n>` after the age — live on
  `SNAPSHOT`, frozen at record time on `EVENT` and in
  the persisted events file (1.54.0), and all six values
  ride on the `JSON` member object itself after
  `"phi_threshold_effective"` (`null` for self, non-seeds
  and never-re-joined seeds) (1.55.0). A failed `JOIN` send is retried once,
  immediately (0.56.0) — the send socket is `connect()`ed to the
  first seed, so a stale ICMP port-unreachable from a dead seed
  can fail a send that would have gone out fine a moment later —
  and the same one-retry send covers the startup `JOIN` and a
  peer-file reload's `JOIN`s too (0.57.0), so a one-shot merge
  message is never lost to that stale error. See "Seed rejoin"
  below.
- Membership persistence: a node saves the peers it knows to
  `<data-dir>/members` every ~5 s and on clean shutdown, and reloads
  them on startup, so a restarted node re-discovers its old peers
  even with no `--seed` — and re-probes every restored entry instead
  of trusting it. See "Membership persistence" below.
- Graceful leave: a node that stops cleanly (SIGINT/SIGTERM)
  announces its departure to its peers before exiting, so they mark
  it DEAD at once instead of waiting ~500 ms for the probe timeout
  to suspect it. A crash sends nothing, so the probe path still
  covers unclean deaths. See "Graceful leave" below.
- Anti-entropy: every ~10 s a node exchanges its whole membership
  table with a random peer (`SYNC`), and the peer answers with its own
  full table when the exchange taught it something new, so a node that
  missed many incremental digests converges in one exchange instead of
  waiting for the random window to rotate the missing entries through.
  A `SYNC` that changes nothing gets no reply: an unconditional answer
  would ping-pong forever, each `SYNC` answered by a `SYNC` at network
  speed. See "Anti-entropy" below. A `JOIN` is answered with a `SYNC`
  for the same reason: a joiner gets the seed's whole table at once
  instead of waiting for gossip rounds to rotate the missing members
  through.
- Gossip delta encoding: every membership-table change bumps a table
  version, and each entry records the version at which it last changed,
  so a digest to a peer carries only the entries that changed since the
  version that peer last saw — oldest change first — instead of the
  whole digest window every round. A converged cluster sends no
  gossip bytes at all until something actually changes. A peer with no
  recorded version, or one more than a digest's worth of changes
  behind, gets a full `SYNC` instead of a delta. Delivery is UDP, so a
  lost delta can leave a peer behind its recorded version; the periodic
  anti-entropy `SYNC` heals that within one interval, and failure
  detection never depends on gossip (each node probes its peers
  directly). See "Gossip delta encoding" below.
- Adaptive probe interval: while any peer is SUSPECT the cluster is
  mid-incident, so the probe cycle shortens from the base interval to
  a fast interval (default half the base, `--probe-interval-fast-ms`
  to set it, never below 25 ms) — direct probes, indirect PING_REQ,
  the suspect-to-dead sweep and gossip rounds all run faster until
  the table is suspect-free again, then the interval returns to base.
  The speedup is counted as `adaptive_fast_cycles` in `METRICS` and
  `JSON`, and each switch is logged as an `ADAPTIVE` line. See
  "Adaptive probe interval" below.
- Probe-interval jitter: every probe cycle sleeps the adaptive
  interval times (1 + u) with u uniform in [-j, +j] (default j = 0.1,
  `--probe-jitter-frac` to set it), so nodes that start together
  drift out of lockstep within a few cycles instead of probing,
  gossiping, and syncing in bursts — each node's mean interval stays
  the base, and failure detection semantics are untouched (suspicion
  still comes from the fixed ack timeout or from phi alone). See
  "Probe-interval jitter" below.
- Suspicion age per member: each member in `JSON` carries
  `suspect_ms` — how long it has been SUSPECT, in ms, `null`
  unless it is SUSPECT — and the same value rides as one
  `SUSPECT <id> <ms>` line per SUSPECT member in `METRICS` and
  as one `pulse_member_suspect_ms` gauge sample per SUSPECT
  member in `PROMETHEUS`, so an operator can see how close a
  suspicion is to the suspect timeout instead of only learning
  about it when the member goes DEAD. See "Suspicion age per
  member" below.
- Time since last contact per member: each member in `JSON`
  carries `last_seen_ms` — how long since this node last heard
  from the member, in ms, `null` for self and for a peer never
  heard from — and the same value rides as one `LASTSEEN <id>
  <ms>` line per member heard from in `METRICS` and as one
  `pulse_member_last_seen_ms` gauge sample per member heard from
  in `PROMETHEUS`, so an operator can see a peer going quiet
  before the suspicion even fires, and how long a DEAD member
  has been silent. See "Time since last contact per member"
  below.
- Time since last gossip per member: each member in `JSON`
  carries `last_gossip_ms` — how long since this node last
  received a GOSSIP, SYNC or JOIN datagram from the member, in
  ms, `null` for self and for a peer never heard gossiping from
  — and the same value rides as one `LASTGOSSIP <id> <ms>` line
  per member heard gossiping from in `METRICS` and as one
  `pulse_member_last_gossip_ms` gauge sample per member heard
  gossiping from in `PROMETHEUS`, so an operator can see a peer
  that stopped gossiping while it still answers probes — before
  the STALL warning even fires — and how long a DEAD member has
  been silent on the gossip channel. See "Time since last
  gossip per member" below.
- Phi threshold crossing in the event log: a SUSPECTED event this
  node raises itself in phi-accrual mode carries the phi that
  crossed the threshold — a trailing ` phi=<value>` on the
  `WATCH` `EVENT` line and in the persisted `<data-dir>/events`
  file — so the record of a suspicion says why it fired, not
  only that it did. Only a real crossing carries a phi. See "Phi
  threshold crossing in the event log" below.
- Last-contact age in the event log: every `WATCH` `EVENT` line
  for a member this node heard from carries a trailing
  ` last_seen_ms=<ms>` — how long since this node last heard from
  the member when the event was recorded, the same value `JSON`
  reports as `last_seen_ms`, frozen at the event instead of
  recomputed at replay time — so a replayed SUSPECTED event still
  shows how quiet the peer was when it was suspected, and a DEAD
  event shows a larger age than the SUSPECTED event before it.
  Self, a member never heard from, and a member already gone from
  the table carry no field. See "Last-contact age in the event
  log" below.
- Suspicion-refutation window: when a peer marked SUSPECT comes back
  ALIVE — a slow peer, a dropped probe, a transient partition — the
  suspicion is counted as refuted, and the time the peer sat SUSPECT
  is recorded as a refute latency (mean/max/samples) in `METRICS`
  and `JSON` as `suspect_refuted` / `refute_latency_ms`, so an
  operator can see how long false suspicions stay visible to the
  cluster. A DEAD peer coming back is a restart, not a refutation,
  and is not counted. The `REVIVED` event for that one recovery
  (0.70.0) also carries how long the peer sat SUSPECT, as a trailing
  ` suspect_ms=<ms>` on the `WATCH` `EVENT` line and in the
  persisted `<data-dir>/events` file, and the `ALIVE` log line
  carries the same value — so a replayed revival still shows how
  long the false suspicion lasted instead of only that the peer
  came back. See "Suspicion-refutation window" below.
- Member metadata: each node carries a small set of `key=value`
  annotations about itself (`role=worker`, `zone=us-east-1`,
  `version=1.2.3`), set with `--meta` or the control plane's `META`
  command, gossiped with its membership entry, visible in `MEMBERS`
  and `JSON`, and persisted across restarts. See "Member metadata"
  below.
- Probe RTT: each node measures the round-trip time of its direct
  probes (PING to ACK) per peer — the last RTT and the mean over all
  answered probes — and reports them per member in `JSON` as
  `rtt_ms` / `rtt_mean_ms`, so an operator can see which peers are
  slow before they ever get suspected. See "Probe RTT" below.
- Probe RTT histogram: every answered direct probe is also bucketed
  into a global RTT histogram (<1, 1–4, 5–9, 10–49, ≥50 ms) with
  mean/max/samples, exposed as `probe_rtt_ms` in `METRICS` and
  `JSON` and as a real histogram in `PROMETHEUS`, so the mean RTT
  cannot hide a slow tail — a peer that usually answers in under a
  millisecond but sometimes takes 60 ms. See "Probe RTT histogram"
  below.
- Per-member probe RTT in `METRICS`: the last, mean and worst
  direct-probe RTT `JSON` reports as `rtt_ms` / `rtt_mean_ms` /
  `rtt_max_ms` and `PROMETHEUS` as `pulse_member_rtt_ms` /
  `pulse_member_rtt_mean_ms` / `pulse_member_rtt_max_ms` now also
  ride as one `RTT <id> <last_ms> <mean_ms> <max_ms>` line per
  member that has answered a probe in the `METRICS` reply, after
  the `LASTSEEN` lines, so a text-protocol consumer can watch a
  peer's RTT climb — and spot the one slow probe the mean hides —
  without parsing `JSON` or scraping Prometheus. The worst RTT
  (0.65.0) is appended as a fourth field: a consumer reading the
  first three fields by position still gets the same last and
  mean, but a strict parser expecting exactly three numbers sees
  a format change. See "Per-member probe RTT in METRICS" below.
- Worst probe RTT per member: the largest single direct-probe
  round trip over all answered probes per peer rides as
  `rtt_max_ms` in `JSON` and as a `pulse_member_rtt_max_ms`
  gauge in `PROMETHEUS`, so the mean cannot hide one 60 ms probe
  among sub-millisecond ones — a peer that usually answers fast
  but occasionally stalls is visible while it is still ALIVE.
  See "Worst probe RTT per member" below.
- Per-member probe-RTT histogram: the answered direct probes per
  peer are also bucketed into the same five buckets as the global
  histogram (<1, 1–4, 5–9, 10–49, ≥50 ms) and ride as a real
  histogram per member, `pulse_member_probe_rtt_ms`, in
  `PROMETHEUS`, as `rtt_hist` in `JSON` (0.84.0), and as an
  `RTTHIST <id> [a,b,c,d,e]` line in `METRICS` (0.85.0), so a
  scraper can compute quantiles of one peer's RTTs instead of
  trusting its mean and max alone. See
  "Per-member probe-RTT histogram" below.
- Per-member phi history in `METRICS`: the last 16 sampled phi
  values `JSON` reports as `phi_history` and `PROMETHEUS` as
  latest/max/samples gauges now also ride as one `PHIHIST <id>
  <latest> <max> <samples>` line per member with at least one
  sample in `METRICS` (0.86.0), so a text-protocol consumer can
  see how far a peer's phi climbed instead of only its live
  value. See "Phi history in METRICS" below.
- Per-member probe counts: each node counts, per peer, how many
  direct probes it sent and how many were answered — the probe
  success rate — as `probes_sent` / `probes_answered` in `JSON`,
  one `PROBES <id> <sent> <answered>` line per probed member in
  `METRICS`, and `pulse_member_probes_sent_total` /
  `pulse_member_probes_answered_total` counters in `PROMETHEUS`,
  so a peer that is probed but never answers (sent climbing,
  answered 0) is distinguishable from a peer never probed at
  all. See "Per-member probe counts" below.
- Gossip traffic counters: each node counts, per peer, how many
  messages of each kind it sent and received — PING, ACK,
  PING_REQ, JOIN, GOSSIP, SYNC — as a `traffic` object per member
  in `JSON`, one `TRAFFIC <id> sent=... recv=...` line per member
  with any traffic in `METRICS`, and
  `pulse_member_traffic_sent_total` /
  `pulse_member_traffic_recv_total` counters labelled by member
  and kind in `PROMETHEUS`, so an operator can see whether a peer
  is quiet because it is dead or because this node stopped talking
  to it, and which kind of traffic dominates the wire. See "Gossip
  traffic counters" below.
- Per-member detection latency: each node splits the global
  detection latencies per peer — how long detection took for that
  peer, the last, mean and worst last-contact to SUSPECT latency
  and SUSPECT to DEAD duration, with how many samples each mean
  is over — as `detect_ms` / `detect_mean_ms` / `detect_max_ms` /
  `detect_samples` and `suspect_dead_ms` / `suspect_dead_mean_ms`
  / `suspect_dead_max_ms` / `suspect_dead_samples` per member in
  `JSON`, one `DETECT <id> <last> <mean> <max> <samples>` line per
  member with at least one locally measured suspicion and one
  `SUSPECTDEAD <id> <last> <mean> <max> <samples>` line per member
  with at least one locally swept death in `METRICS`, and
  `pulse_member_detect_ms` / `_mean_ms` / `_max_ms` / `_samples`
  and `pulse_member_suspect_dead_ms` / `_mean_ms` / `_max_ms` /
  `_samples` gauges in `PROMETHEUS`, so an operator can see which
  peer is slow to detect instead of only the node-wide mean. See
  "Per-member detection latency" below.
- Probe counts in the event log: every `WATCH` `EVENT` line for a
  member this node has probed carries trailing
  ` probes_sent=<n> probes_answered=<n>` — how many direct probes
  this node had sent the member and how many were answered when
  the event was recorded, the same values `JSON` reports as
  `probes_sent` / `probes_answered`, frozen at the event instead
  of recomputed at replay time — so a replayed SUSPECTED event
  still shows how many probes went unanswered before the
  suspicion fired, and a DEAD event shows a sent count that kept
  climbing while the answered count stayed frozen. Self, a member
  never probed, and a member already gone from the table carry
  no fields. See "Probe counts in the event log" below.
- Traffic totals in the event log: every `WATCH` `EVENT` line for a
  member this node has exchanged gossip traffic with carries
  trailing ` traffic_sent=<n> traffic_recv=<n>` — how many
  gossip-protocol messages this node had sent the member and how
  many it had received from it, all kinds summed, when the event
  was recorded, the totals behind the per-kind counts `JSON`
  reports as the `traffic` object, frozen at the event instead of
  recomputed at replay time — so a replayed SUSPECTED event still
  shows how much traffic the pair had exchanged before the peer
  went quiet, and a DEAD event shows totals that kept climbing
  while the peer sat SUSPECT. Self, a member never exchanged with,
  and a member already gone from the table carry no fields. See
  "Traffic totals in the event log" below.
- RTT histogram and probe-rate history in the event log: every
  `WATCH` `EVENT` line for a member this node has probed carries
  trailing ` rtt_hist=[a,b,c,d,e]` — the five raw per-member probe
  RTT bucket counts when the event was recorded, the same buckets
  `JSON` reports as `rtt_hist` and `METRICS` as an `RTTHIST` line —
  and trailing ` probe_rate_hist=<latest> <min> <samples>` — the
  latest, minimum and sample count of the member's sampled
  windowed probe success rates, the same summary `METRICS` reports
  as a `RATEHIST` line — both frozen at the event instead of
  recomputed at replay time, so a replayed SUSPECTED event still
  shows whether the peer's tail was slow and whether its rate had
  been falling before it went quiet. A member that never answered
  a probe carries no `rtt_hist`, a member never probed carries no
  `probe_rate_hist`, and self carries neither. See "RTT histogram
  and probe-rate history in the event log" below.
- Probe RTT in the event log: every `WATCH` `EVENT` line for a
  member this node has probed carries trailing ` rtt_ms=<ms>
  rtt_max_ms=<ms>` — the last and worst direct-probe round-trip
  time when the event was recorded, the same values `JSON` reports
  as `rtt_ms` / `rtt_max_ms` — after the ` last_gossip_ms` field
  when it is present, and the mean probe RTT that rode only on
  `SLOW`/`SLOWOK` events since 0.73.0 now rides on every event
  whose member answered a probe, as ` rtt_mean_ms=<ms>` after the
  suspicion duration when it is present — all three frozen at the
  event instead of recomputed at replay time, so a replayed
  SUSPECTED event still shows how slow the peer's last answer was
  and the worst probe it ever answered before it went quiet — the
  one slow probe the mean hides. A member that never answered a
  probe carries none of the three, and self carries none. See
  "Probe RTT in the event log" below.
- Slow-peer warning: when a peer's mean probe RTT rises above a
  configurable threshold (`--slow-peer-rtt-ms`), the node logs a
  `SLOW` line once per episode, records a `SLOW` event on the
  `WATCH` stream, and reports the peer as `"slow":true`
  in `JSON` (with a `slow_peers` count in `METRICS` and `JSON`), so
  a congested link or a struggling device is visible while the peer
  is still ALIVE, instead of only after it is suspected. When the
  mean recovers to the threshold or below, the node logs a `SLOWOK`
  line once per episode and records a `SLOWOK` event carrying the
  recovered mean (0.73.0), so the recovery is visible too instead
  of the flag silently clearing. See
  "Slow-peer warning" below.
- Quiet-peer early warning: when an ALIVE peer's last-contact age
  rises above a configurable threshold (`--quiet-peer-ms`), the
  node logs a `QUIET` line once per episode, records a `QUIET`
  event on the `WATCH` stream, and reports the peer as
  `"quiet":true` in `JSON` (with a `quiet_peers` count in `METRICS`
  and `JSON` and a `pulse_quiet_peers` gauge in `PROMETHEUS`), so
  a peer going quiet is visible before the suspicion even fires,
  instead of only when it is suspected. When the peer is heard
  from again, the node logs a `QUIETOK` line once per episode and
  records a `QUIETOK` event carrying the age when it was heard
  from again (0.72.0), so the recovery is visible too instead of
  the flag silently clearing. See "Quiet-peer early warning"
  below.
- Gossip-stall alert: when an ALIVE peer's last-gossip age —
  how long since this node last received a GOSSIP, SYNC or JOIN
  datagram from it — rises above a configurable threshold
  (`--gossip-stall-ms`), the node logs a `STALL` line once per
  episode, records a `STALL` event on the `WATCH` stream, and
  reports the peer as `"gossip_stall":true` in `JSON` (with a
  `gossip_stall_peers` count in `METRICS` and `JSON` and a
  `pulse_gossip_stall_peers` gauge in `PROMETHEUS`), so a peer
  that answers probes but stopped gossiping is visible while it
  is still ALIVE — it would never be suspected, so without this
  warning its silence is invisible. Each member also carries
  `"last_gossip_ms"` in `JSON` — how long since gossip arrived
  from it, `null` for self and for a peer never heard gossiping
  from. When gossip from the peer arrives again, the node logs
  a `STALLOK` line once per episode and records a `STALLOK`
  event carrying the age when gossip resumed (0.89.0), so the
  recovery is visible too instead of the flag silently
  clearing. See "Gossip-stall alert" below.
- Low-probe-rate alert: when an ALIVE peer's recent probe success
  rate — answered / sent over its last 20 direct probes — falls
  below a configurable fraction (`--low-probe-rate-frac`), the
  node logs a `LOWRATE` line once per episode, records a `LOWRATE`
  event on the `WATCH` stream, and reports the peer as
  `"low_probe_rate":true` with its `"probe_rate"` in `JSON` (with
  a `low_probe_rate_peers` count in `METRICS` and `JSON`, a
  `LOWRATE` line in `METRICS`, and a `pulse_low_probe_rate_peers`
  gauge plus a `pulse_member_probe_rate` gauge in `PROMETHEUS`),
  so a peer answering one probe in ten is visible while it is
  still ALIVE, instead of only when it is suspected. When the
  rate recovers to the threshold or above, the node logs a
  `RATEOK` line once per episode and records a `RATEOK` event
  carrying the recovered rate (0.69.0), so the recovery is visible
  too instead of the flag silently clearing. See
  "Low-probe-rate alert" below.
- Per-member probe-rate history: each member in `JSON` also
  carries `"probe_rate_history"` (0.71.0) — the last 16 sampled
  windowed probe success rates as `[[age_ms, rate], ...]` pairs,
  oldest first, the same shape as `"phi_history"` — so a JSON
  consumer can see a peer's rate fall over time (1.00, 0.95,
  0.80, ...) instead of only its live `"probe_rate"`. See
  "Per-member probe-rate history in JSON" below.
- Flap counter: each member carries how many times it has
  flipped ALIVE -> SUSPECT -> ALIVE or ALIVE -> SUSPECT -> DEAD
  (0.75.0) — `"flap_count"` in `JSON` for the lifetime total and
  `"flaps_10m"` for the flaps in the last 10 minutes, with a
  `FLAP <id> <count> <recent>` line in `METRICS` and
  `pulse_member_flap_count_total` / `pulse_member_flaps_10m` in
  `PROMETHEUS` — so a peer that keeps flapping is visible as a
  count instead of only in the log. See "Flap counter" below.
- Flap-rate alert: when an ALIVE peer's completed flap cycles in
  the last 10 minutes reach a configurable threshold
  (`--flap-rate-threshold`), the node logs a `FLAPRATE` line once
  per episode, records a `FLAPRATE` event on the `WATCH` stream
  carrying the count frozen as `flaps_10m`, and reports the peer
  as `"flap_rate":true` in `JSON` (with a `flap_rate_peers` count
  in `METRICS` and `JSON`, a `FLAPRATE` line in `METRICS`, and a
  `pulse_flap_rate_peers` gauge in `PROMETHEUS`), so a peer dying
  and coming back over and over is visible while it is still
  ALIVE, instead of only after its next death. When the count
  falls back below the threshold as flaps age out of the window,
  the node logs a `FLAPOK` line once per episode and records a
  `FLAPOK` event carrying the fallen count (0.76.0), so the
  recovery is visible too instead of the flag silently clearing.
  See "Flap-rate alert" below.
- Flap event on the `WATCH` stream: every time a member completes
  one flap cycle — ALIVE -> SUSPECT -> ALIVE or ALIVE -> SUSPECT
  -> DEAD — the node records a `FLAP` event on the `WATCH` stream
  right after the `REVIVED` or `DEAD` event for the same
  transition, carrying the lifetime flap count frozen as
  `flap_count` and the recent count frozen as `flaps_10m`, so a
  consumer watching the stream sees each flap as it happens
  instead of only polling the counts. See "Flap event on the
  WATCH stream" below.
- Flap counts in the event log: every `WATCH` `EVENT` line for a
  member that has flapped at least once carries trailing
  ` flaps_10m=<n> flap_count=<n>` — how many flap cycles the peer
  has completed in the last 10 minutes and in total when the event
  was recorded, the same values `JSON` reports as `flaps_10m` /
  `flap_count` — frozen at the event instead of recomputed at
  replay time, so a replayed `SUSPECTED` still shows how often the
  peer had flapped before it went quiet, a `DEAD` shows which flap
  the death completed, and a `REVIVED` shows which flap the revival
  completed. Self, a member that never flapped, and a member
  already gone from the table carry no fields. See "Flap counts in
  the event log" below.
- Detection latency in the event log: every `WATCH` `EVENT` line for a
  member this node has locally measured carries trailing
  ` detect_ms=<ms> suspect_dead_ms=<ms>` — how long detection took
  for the peer the last time this node suspected it, and how long
  the peer then sat SUSPECT before the local sweep declared it
  DEAD, the same values `JSON` reports as `detect_ms` /
  `suspect_dead_ms` — frozen at the event instead of recomputed at
  replay time, so a replayed `SUSPECTED` still shows how long the
  peer had been quiet before this suspicion fired, and a `DEAD`
  shows how long the suspicion lasted before the death. Self, a
  member never suspected by this node, and a member already gone
  from the table carry no fields; the two are independent, so a
  peer suspected but not yet swept dead carries a `detect_ms` and
  no `suspect_dead_ms`. See "Detection latency in the event log"
  below.
- Detection-latency aggregates in the event log: every `WATCH`
  `EVENT` line for a member this node has locally measured also
  carries trailing
  ` detect_mean_ms=<ms> detect_max_ms=<ms> detect_samples=<n>`
  and, when the member has a locally swept death,
  ` suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
  suspect_dead_samples=<n>` — the mean and worst detection
  latency and how many suspicions the mean is over, and the mean
  and worst suspect-to-dead duration and how many deaths the
  mean is over, the same values `JSON` reports as
  `detect_mean_ms` / `detect_max_ms` / `detect_samples` and
  `suspect_dead_mean_ms` / `suspect_dead_max_ms` /
  `suspect_dead_samples` — frozen at the event instead of
  recomputed at replay time, so a replayed `SUSPECTED` still
  shows how long detection usually takes for this peer, not only
  how long this one suspicion took. Self, a member never
  suspected or swept dead by this node, and a member already
  gone from the table carry no fields; the two triples are
  independent, like the last values. See "Detection-latency
  aggregates in the event log" below.
- Member source and metadata in the event log: every `WATCH`
  `EVENT` line for a member still in the table also carries
  trailing ` source=<word>` — "self", "seed", "peer-file" or
  "discovered", the same provenance `JSON` reports as `source` —
  and, when the member carries at least one annotation,
  ` meta=<k=v,k=v>` — the same pairs `JSON` reports as the
  `meta` object — frozen at the event instead of recomputed at
  replay time, so a replayed `SUSPECTED` still shows how this
  node found the peer and what it was tagged with when the
  suspicion fired. A member already gone from the table carries
  neither field, and a member with no annotations carries no
  `meta` field. See "Member source and metadata in the event
  log" below.
- Indirect counters in the event log: every `WATCH` `EVENT`
  line for a member with any indirect-probe count carries
  trailing ` indirect_requested=<n> indirect_answered=<n>
  indirect_unanswered=<n> indirect_relayless=<n>` — the four
  per-member counts `JSON` reports (1.10.0), frozen at the
  event instead of recomputed at replay time, after the
  ` meta` field when it is present — so a replayed `SUSPECTED`
  still shows how many escalations about the peer had already
  failed before the suspicion fired, and a `DEAD` shows counts
  that kept climbing while the peer sat SUSPECT. Self, a
  member never escalated about, and a member already gone from
  the table carry no fields. See "Indirect counters in the
  event log" below.
- Per-member relay counters: the relay-side ledger —
  `indirect_forwarded`, `indirect_expired` and
  `indirect_dropped` — split by the target member the relayed
  probe was about, as one `RELAY <id> <forwarded> <expired>
  <dropped>` line per member with any relay count in `METRICS`
  (after the `INDIRECT` lines), the three `relay_*` fields per
  member in `JSON`, and labelled `pulse_member_relay_*_total`
  counters in `PROMETHEUS`, so a relay shedding load for one
  dead target is distinguishable from one shedding it for every
  peer. See "Per-member relay counters" below.
- Phi history in the event log: every `WATCH` `EVENT` line for a
  member with a sampled phi history carries trailing
  ` phi_hist=<latest> <max> <samples>` — the latest and maximum
  sampled phi in the member's 16-sample phi history and how many
  samples the window holds when the event was recorded, the same
  summary `METRICS` reports as a `PHIHIST` line — frozen at the
  event instead of recomputed at replay time, so a replayed
  `SUSPECTED` still shows how far the peer's phi had climbed
  before the suspicion fired, and a `DEAD` shows the same summary
  frozen at the death. Phi history is only sampled in
  `--phi-accrual` mode, so a node without it carries no field;
  self and a member already gone from the table carry none
  either, never a fabricated zero. See "Phi history in the event
  log" below.
- Per-kind gossip traffic counts in the event log: every `WATCH`
  `EVENT` line for a member this node has exchanged gossip
  traffic with carries trailing
  ` traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]`
  — how many messages of each kind (PING, ACK, PING_REQ, JOIN,
  GOSSIP, SYNC) this node had sent the member and how many it
  had received from it when the event was recorded, the same
  per-kind counts `JSON` reports as the `traffic` object —
  frozen at the event instead of recomputed at replay time, so a
  replayed `SUSPECTED` still shows which kinds of traffic the
  pair had exchanged before the peer went quiet, and a `DEAD`
  shows the kinds that kept climbing while the peer sat SUSPECT.
  Self, a member that never exchanged any traffic, and a member
  already gone from the table carry no fields, never a fabricated
  zero. See "Per-kind gossip traffic counts in the event log"
  below.
- Full phi history in the event log: every `WATCH` `EVENT` line
  for a member with a sampled phi history carries trailing
  ` phi_hist_list=[[age,phi],[age,phi],...]` — the member's whole
  16-sample phi history when the event was recorded, the same
  `[age_ms, phi]` pairs `JSON` reports as `phi_history`, oldest
  first — frozen at the event instead of recomputed at replay
  time, so a replayed `SUSPECTED` event still shows how phi
  climbed sample by sample before the suspicion fired, and a
  `DEAD` event shows the climb frozen at the death. Phi history
  is only sampled in `--phi-accrual` mode, so a node without it
  carries no field; self and a member already gone from the table
  carry none either, never a fabricated zero. See "Full phi
  history in the event log" below.
- Seedless bootstrap: a node reads its initial peers from a file
  (`--peer-file`, one `host:port` per line, comments and blank lines
  ignored) and joins the cluster without a `--seed` flag — bad lines
  are logged and skipped, a missing file is a clean startup error.
  See "Seedless bootstrap" below.
- Live peer-file reload: while a `--peer-file` is in use, SIGHUP
  re-reads the file — newly listed peers join the cluster, peers
  removed from the file are dropped once they stop answering, and a
  peer that is still ALIVE is never dropped on the strength of a
  file edit alone — or the control plane's `RELOAD` command does the
  same reload over TCP. The node also watches the file itself: once
  a second it checks the file's mtime, and an edit re-runs the same
  merge with no signal and no control-plane call. See "Live
  peer-file reload" below. The last load is visible without reading
  the log: `METRICS` and `JSON` report the peer-file path, the last
  reload time and the file's mtime at that load, and the counts from
  that load, and each member in `JSON` carries where it came from
  (`source`), so a peer-file peer is distinguishable from a
  discovered one. See "Peer-file state in METRICS and JSON" below.
- Prometheus exposition format: the control plane's `PROMETHEUS`
  command answers the same values `METRICS` and `JSON` report as
  Prometheus text format — membership counts as gauges, lifetime
  transition totals as counters, the detection latency as a real
  histogram, one `pulse_member_info` gauge per member labelled by
  member, state and source, the last, mean and worst probe RTT per member
  as gauges, the probe counts per member as counters, the phi failure-detector value per member as a gauge,
  the latest and max of each member's sampled phi history as
  gauges, and each member's phi history as a real histogram
  (0.52.0), and the peer-file gauges when the node runs with
  `--peer-file` — so a scraper can watch the cluster
  without parsing the text protocol. See "Prometheus exposition
  format (PROMETHEUS)" below.
- Detection-latency benchmark: `scripts/bench_detect.sh` starts
  real clusters of 3, 5 and 9 nodes on loopback with the default
  timings, SIGKILLs one node, and measures crash to SUSPECT and
  crash to DEAD as seen by the survivors — the worst survivor, not
  the fastest — so the sub-second detection claim is a measured
  number instead of a design note. See "Detection-latency
  benchmark" below.
- Indirect probes prefer live relays: when a direct probe goes
  unanswered and the node asks two peers to probe the target for
  it (`PING_REQ`), the relays are picked from ALIVE peers first —
  a SUSPECT peer fills a slot only when no ALIVE peer can, and a
  DEAD peer is never a relay — so the indirect leg is not wasted
  on a peer this node already believes is unresponsive, and a
  target that is alive but briefly unreachable still gets its
  chance to refute through a peer that answers. See "Indirect
  probes prefer live relays" below.

## What it is not

- Not a service mesh, not a consensus protocol, not encrypted. Without
  a shared secret, any process on the network can join and any member
  can claim another is dead. It detects crashes on a trusted LAN; it
  does not defend against a malicious network. With a secret, only
  peers presenting the secret are accepted — but that is a join gate
  against accidental cross-talk, not authentication (see "Shared
  secret").
- Not a replacement for Raft or Paxos. It answers one question — "is that
  node still there?" — and leaves agreement to something else.
- Dead members are garbage-collected after a retention period (default
  60 s, `--dead-retention`): the entry is dropped, a tombstone stops
  gossip from resurrecting it, and a rejoining node comes back at a
  higher incarnation. Tombstones ride along in gossip digests as DEAD
  entries, so a removal spreads to peers (which mark the member DEAD
  and GC it on their own retention timer) instead of waiting for each
  peer to notice the crash itself. A live member that hears itself
  DEAD refutes by bumping its incarnation.

## Protocol

Messages are one text line per UDP datagram:

```
PING <seq> <from-id> <from-inc>
ACK <seq> <from-id> <from-inc>
PING_REQ <seq> <target-id> <from-id>
JOIN <from-id> <from-inc>
GOSSIP <from-id> <from-inc> <count> <id:inc:state> ...
SYNC <from-id> <from-inc> <count> <id:inc:state> ...
```

State codes in gossip entries: `A` alive, `S` suspect, `D` dead.
Member ids are `host:port`, so a gossip entry is self-contained.
IPv6 ids are bracketed (`[::1]:17101`), which keeps the `id:inc:state`
entries unambiguous even though the address itself contains colons.

When a shared secret is configured, every message carries a trailing
` <tag>` token: the first 8 bytes of HMAC-SHA256(secret, message),
hex-encoded (16 chars). A receiver with a secret drops any datagram
whose tag is missing or wrong, before it touches the membership
table; a receiver without a secret ignores the trailing token. The
tag needs no protocol change: the parser ignores the extra token.

Failure detection, per node, every probe interval (default 100 ms):

1. Pick a random peer, send PING, wait for ACK.
2. No ACK within the ack timeout (100 ms): send PING_REQ to two random
   ALIVE peers, asking them to probe the target for you — a SUSPECT
   peer fills a relay slot only when no ALIVE peer can, and a DEAD
   peer is never a relay (see "Indirect probes prefer live relays").
3. Still no ACK after a second ack timeout: mark the target SUSPECT and
   gossip that.
4. A SUSPECT older than the suspect timeout (300 ms) becomes DEAD.
   Default path from crash to DEAD is roughly 500 ms.

Merge rule for gossip, per entry: higher incarnation wins; at equal
incarnation, DEAD beats SUSPECT beats ALIVE. A node that hears gossip
calling itself SUSPECT or DEAD bumps its incarnation and gossips ALIVE
again — that is the refutation. SYNC entries merge by exactly the same
rule; the only difference from GOSSIP is how many entries arrive.

### Phi-accrual mode (`--phi-accrual`)

With `--phi-accrual`, suspicion is driven by phi instead of the fixed
ack timeout: every direct contact with a peer (PING, ACK, gossip,
JOIN) is a heartbeat, and each peer keeps the last 100 inter-arrival
intervals. phi is -log10 of the probability, under a normal model of
those intervals, of a gap as long as the one since the peer's last
heartbeat. A healthy peer's phi stays near 0; a silent peer's phi
grows without bound, and the peer is suspected at the threshold
(default 8.0, `--phi-threshold`). The suspect-to-dead sweep and
gossip are unchanged, and suspicion is logged as
`SUSPECT <id> phi=8.42`.

Two honest caveats. The normal model is an approximation — real
arrival intervals are closer to exponential — so phi is conservative
here (it rises a little faster than the "true" probability would
suggest). And the spread is floored at 100 ms (or 5% of the mean):
with perfectly regular arrivals the variance is ~0 and any tiny
scheduling delay would look infinitely suspicious. Detection latency
scales with cluster size, because arrivals come from random probing:
on a 3-node cluster a dead peer is suspected roughly 0.7 s after it
stops answering. A peer with no heartbeat history at all (a seed that
never answers) is suspected after 20 probe intervals of silence, since
it cannot produce a phi. In phi mode there are no indirect probes:
phi is the judgement.

## Quickstart

```sh
make
# Terminal 1: first node, no seeds
./pulse-node --port 17101 --data-dir /tmp/p1
# Terminal 2: join via the first node
./pulse-node --port 17102 --seed 127.0.0.1:17101 --data-dir /tmp/p2
# Terminal 3
./pulse-node --port 17103 --seed 127.0.0.1:17101 --data-dir /tmp/p3
```

Kill one node and watch the others log `SUSPECT` then `DEAD` within
about half a second. Restart it and watch `ALIVE` come back.

Or run the scripted version:

```sh
scripts/demo.sh
```

## Configuration

| Flag | Default | Meaning |
| ---- | ------- | ------- |
| `--port` | — (required) | UDP port to listen on |
| `--id` | `127.0.0.1:<port>` | Member id; set it to a reachable address on multi-host clusters |
| `--seed` | — (repeatable) | `host:port` of a known member to join through |
| `--peer-file` | — | File of initial peers, one `host:port` per line (see "Seedless bootstrap") |
| `--data-dir` | `.` | Directory holding the `incarnation` and `members` state files |
| `--probe-interval-ms` | 100 | How often to probe a random peer |
| `--probe-interval-fast-ms` | half of `--probe-interval-ms` | Probe interval while any peer is SUSPECT (adaptive probe interval; floored at 25 ms, never slower than the base) |
| `--probe-jitter-frac` | 0.1 | ±fraction of jitter on the probe interval each cycle (see "Probe-interval jitter"); 0 disables it, clamped to 0.9 |
| `--ack-timeout-ms` | 100 | How long to wait for an ACK before an indirect probe |
| `--slow-peer-rtt-ms` | 0 (disabled) | Warn when a peer's mean probe RTT is above this many ms (see "Slow-peer warning") |
| `--quiet-peer-ms` | 0 (disabled) | Warn when an ALIVE peer's last-contact age is above this many ms (see "Quiet-peer early warning") |
| `--gossip-stall-ms` | 0 (disabled) | Warn when an ALIVE peer's last-gossip age is above this many ms (see "Gossip-stall alert") |
| `--low-probe-rate-frac` | 0 (disabled) | Warn when an ALIVE peer's recent probe success rate is below this fraction (see "Low-probe-rate alert") |
| `--flap-rate-threshold` | 0 (disabled) | Warn when an ALIVE peer has completed at least this many flap cycles in the last 10 minutes (see "Flap-rate alert") |
| `--suspect-timeout-ms` | 300 | How long a SUSPECT lasts before becoming DEAD |
| `--dead-retention` | 60 | Seconds a DEAD entry stays in the table before GC |
| `--phi-accrual` | off | Suspect on phi instead of the fixed ack timeout |
| `--phi-threshold` | 8.0 | Phi value at which a peer is suspected (phi mode only) |
| `--phi-adaptive` | off | Judge each peer against its own healthy phi envelope plus a 2.0 margin instead of the flat `--phi-threshold` (phi mode only; requires `--phi-accrual`) |
| `--sync-interval-ms` | 10000 | How often to exchange full tables (anti-entropy SYNC) with a random peer |
| `--control-port` | — (disabled) | TCP port for the control plane (`MEMBERS`, `STATUS`, `PEERS`, `LEAVE`, `RELOAD`, `WATCH`) |
| `--event-log-cap` | 128 | How many membership events the `WATCH` event ring holds for replay (see "Control-plane event stream (WATCH)") |
| `--gossip-digest-size` | 16 | How many members one gossip round's digest covers (see "Configurable gossip digest size") |
| `--secret` / `--shared-secret` | — (none) | Shared secret for joins: only peers presenting the same secret are accepted |
| `--meta KEY=VALUE` | — (none) | An annotation this node carries about itself (repeatable, at most 8): gossiped with its membership entry, shown in `MEMBERS`/`JSON`, persisted across restarts |
| `--ipv6` | off | Run over IPv6: bind `::`, ids are `[::1]:port`, control plane on `::1` |
| `--bind HOST` | — (wildcard) | Bind address override, a literal IP: decides the family and the default id host (`--bind ::1` is IPv6, `--bind 127.0.0.1` is IPv4) |

Each node logs timestamped events to stdout: `JOIN`, `SUSPECT`, `DEAD`,
`GC` (a DEAD entry removed after its retention expired), `ALIVE`
(with a trailing ` suspect_ms=<ms>` when the peer was SUSPECT —
how long it sat SUSPECT before coming back, 0.70.0; a DEAD peer
coming back is a restart, so it carries none),
`REFUTE`, `LEAVE` (this node announced its clean shutdown to its
peers), `PEERS <n> from <file>` (initial peers loaded from a peer
list file — see "Seedless bootstrap"), `PEERFILE RELOAD <file>
peers=<n> added=<a> dropped=<d> kept=<k>` (a SIGHUP re-read the peer
file — see "Live peer-file reload"), `PEERFILE <file> changed on
disk, auto-reloading` (the 1 s mtime watch saw the file change and
re-ran the same merge with no signal — see "Live peer-file
reload"), `PEERFILE ADD <id>` /
`PEERFILE DROP <id>` / `PEERFILE KEEP <id> (still ALIVE)` (one line per
peer the reload added, dropped, or kept), `SLOW <id> mean=Nms threshold=Mms` (a peer's mean probe RTT
rose above `--slow-peer-rtt-ms`, once per slow episode — see
"Slow-peer warning"), `SLOWOK <id> mean=Nms threshold=Mms` (the same peer's
mean probe RTT recovered to the threshold or below — it was answering
fast enough again — once per episode, the mirror of `SLOW`, 0.73.0), `QUIET <id> age=Nms threshold=Mms` (an ALIVE
peer's last-contact age rose above `--quiet-peer-ms`, once per quiet
episode — see "Quiet-peer early warning"), `QUIETOK <id> age=Nms threshold=Mms` (the same peer's
last-contact age dropped back to the threshold or below — it was heard from again — once per
episode, the mirror of `QUIET`, 0.72.0), `STALL <id> age=Nms threshold=Mms` (an ALIVE
peer's last-gossip age rose above `--gossip-stall-ms`, once per stall
episode — see "Gossip-stall alert"), `STALLOK <id> age=Nms threshold=Mms` (the same peer
gossiped again — its last-gossip age back at or below the threshold — once per
episode, the mirror of `STALL`, 0.89.0), `LOWRATE <id> rate=0.40 threshold=0.50` (an ALIVE
peer's recent probe success rate fell below `--low-probe-rate-frac`, once per low-rate
episode — see "Low-probe-rate alert"), `RATEOK <id> rate=0.80 threshold=0.50` (the same peer's
rate recovered to the threshold or above, once per episode — the mirror of `LOWRATE`, 0.69.0), `FLAPRATE <id> flaps=3 threshold=3` (an ALIVE
peer's completed flap cycles in the last 10 minutes reached `--flap-rate-threshold`, once per flap-rate
episode — see "Flap-rate alert"), `FLAPOK <id> flaps=2 threshold=3` (the same peer's
recent flap count fell back below the threshold as flaps aged out of the window, once per episode — the mirror of `FLAPRATE`, 0.76.0), `SYNC <id>` (a periodic full-table exchange was sent to that
peer), `ADAPTIVE fast probe=Nms suspects=N` when the probe interval
shortens while a peer is SUSPECT and `ADAPTIVE probe=Nms stable`
when it returns to base, and a `STATUS alive=N suspect=N dead=N total=N seed_rejoin_pending=N`
line every second (pending count 1.60.0).

Note on sending: `pulse-node` sends on a dedicated socket that is
`connect()`ed once at startup. Some sandboxed environments refuse
`sendto()` on a UDP socket that has never been `connect()`ed; the one-time
connect keeps gossip flowing there and is a no-op on a normal host. The
receiving socket stays unconnected so it keeps accepting datagrams from
any peer.

## Control plane

Start a node with `--control-port` and it listens on a TCP socket on
localhost for one line-based command per connection, replying in plain
text and closing the connection. No authentication — it is a local
debugging and operations interface, not a public API; do not expose
the port beyond localhost.

```sh
./pulse-node --port 17101 --peer-file peers --control-port 18401 --data-dir /tmp/p1

./pulse-ctl 127.0.0.1:18401 MEMBERS
# MEMBER 127.0.0.1:17101 1 ALIVE - role=worker,zone=us-east-1
# MEMBER 127.0.0.1:17102 1 ALIVE 0.42 -
# END seed_rejoin_pending=0

./pulse-ctl 127.0.0.1:18401 META version=1.2.3
# OK version=1.2.3 seed_rejoin_pending=0

./pulse-ctl 127.0.0.1:18401 STATUS
# STATUS id=127.0.0.1:17101 uptime=42 alive=2 suspect=0 dead=0 total=2 seed_rejoin_pending=0
# END

./pulse-ctl 127.0.0.1:18401 LEAVE 127.0.0.1:17102
# OK 127.0.0.1:17102 seed_rejoin_pending=0

./pulse-ctl 127.0.0.1:18401 RELOAD
# OK peers=3 added=1 dropped=0 kept=0 bad=0 seed_rejoin_pending=0

./pulse-ctl 127.0.0.1:18401 PEERS
# PEER 127.0.0.1:17101 1 ALIVE - self
# PEER 127.0.0.1:17102 1 ALIVE 12 peer-file
# PEER 127.0.0.1:17103 1 ALIVE 8 discovered
# END seed_rejoin_pending=0

./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS suspected=1 dead=1 refutes=0 joins=2 seed_rejoins=0 seed_rejoins_by_seed=- adaptive_fast_cycles=3 suspect_refuted=0 detect_latency_ms mean=203 max=203 samples=1 hist=[0,0,1,0,0] suspect_to_dead_ms mean=301 max=301 samples=1 hist=[0,0,1,0,0] refute_latency_ms mean=- max=- samples=0 hist=[0,0,0,0,0] slow_peers=0 quiet_peers=0 peer_file=peers last_reload=1795450000 last_mtime=1795449900 pf_peers=3 pf_added=1 pf_dropped=0 pf_kept=0 pf_bad=0 watch_subscribers=0 watch_sessions=0 watch_delivered=0 watch_filtered=0 watch_dropped=0 watch_paused=0
# END

./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101","uptime":42,"alive":2,"suspect":0,"dead":0,"total":2,"seed_rejoin_pending":0,"members":[{"id":"127.0.0.1:17101","incarnation":1,"state":"ALIVE","phi":null,"phi_history":null,"phi_hist_buckets":null,"meta":{"role":"worker","zone":"us-east-1"},"rtt_ms":null,"rtt_mean_ms":null,"slow":false,"quiet":false,"suspect_ms":null,"last_seen_ms":null,"source":"self"},{"id":"127.0.0.1:17102","incarnation":1,"state":"ALIVE","phi":0.42,"phi_history":[[1200,0.18],[1300,0.21],[1400,0.42]],"phi_hist_buckets":[3,0,0,0,0,0],"meta":{},"rtt_ms":1,"rtt_mean_ms":0,"rtt_max_ms":1,"slow":false,"quiet":false,"suspect_ms":null,"last_seen_ms":12,"source":"peer-file"}],"metrics":{"suspected":1,"dead":1,"refutes":0,"joins":2,"seed_rejoins":0,"seed_rejoins_by_seed":{},"adaptive_fast_cycles":3,"suspect_refuted":0,"slow_peers":0,"quiet_peers":0,"detect_latency_ms":{"mean":203,"max":203,"samples":1,"hist":[0,0,1,0,0]},"suspect_to_dead_ms":{"mean":301,"max":301,"samples":1,"hist":[0,0,1,0,0]},"refute_latency_ms":{"mean":null,"max":0,"samples":0},"probe_rtt_ms":{"mean":0,"max":1,"samples":11,"hist":[10,1,0,0,0]}},"peer_file":{"path":"peers","last_reload":1795450000,"last_mtime":1795449900,"peers":3,"added":1,"dropped":0,"kept":0,"bad":0},"watch":{"subscribers":0,"sessions":0,"delivered":0,"filtered":0,"dropped":0,"paused":0,"streams":[]}}
# END
./pulse-ctl 127.0.0.1:18401 WATCH
# OK watching seed_rejoin_pending=0
# SNAPSHOT 127.0.0.1:17101 1 ALIVE - self
# SNAPSHOT 127.0.0.1:17102 1 ALIVE 12 peer-file
# END seed_rejoin_pending=0
# EVENT 1 JOINED 127.0.0.1:17102 1 1795450000
# EVENT 2 SUSPECTED 127.0.0.1:17103 1 1795450001
```

Or with netcat, if it is installed:

```sh
printf 'MEMBERS\n' | nc 127.0.0.1 18401
```

Commands:

| Command | Reply |
| ------- | ----- |
| `MEMBERS` | One `MEMBER <id> <incarnation> <ALIVE\|SUSPECT\|DEAD> <phi\|-> <annotations\|->` line per member, then `END seed_rejoin_pending=N` (pending count 1.68.0, read fresh; 1.96.0 trails the cluster time-at-margin aggregate after the count, read fresh at reply close, `--phi-adaptive` only, absent when not adapting). Phi is the peer's current phi (two decimals) when phi-accrual is on and the peer has heartbeat history; `-` otherwise, including self. Annotations are the member's comma-separated `key=value` list, `-` when it carries none. |
| `PEERS` | One `PEER <id> <incarnation> <ALIVE\|SUSPECT\|DEAD> <last-seen-ms\|-> <seed\|peer-file\|discovered\|self>` line per member, then `END seed_rejoin_pending=N` (pending count 1.68.0, read fresh; 1.96.0 trails the cluster time-at-margin aggregate after the count, read fresh at reply close, `--phi-adaptive` only, absent when not adapting). Last-seen is the ms since this node last heard directly from the peer (`-` for self and for a peer never heard from, e.g. a seed that never answered); the source says where the peer came from — a `--seed` flag, the `--peer-file` roster (or a peer removed from it but kept because it was still ALIVE), or gossip/a JOIN from a peer the node was never told about. A peer named with both `--seed` and `--peer-file` reports as `seed`: the flag outranks the file. See "Peer provenance" below. |
| `STATUS` | One `STATUS id=<self> uptime=<seconds> alive=N suspect=N dead=N total=N seed_rejoin_pending=N` line (pending count 1.60.0; 1.97.0 trails the cluster time-at-margin aggregate after the count, read from the same snapshot as the counts, `--phi-adaptive` only, absent when not adapting), then `END seed_rejoin_pending=N` (pending count 1.70.0, read fresh; 1.96.0 trails the cluster time-at-margin aggregate after the count, read fresh at reply close, `--phi-adaptive` only, absent when not adapting). |
| `META <key=value>` | Set one annotation on this node itself: `OK <key=value> seed_rejoin_pending=N` (pending count 1.67.0, read fresh; 1.94.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting). The change is gossiped with the next digest and persisted to the data dir, so it survives a restart. Bad syntax: `ERR invalid meta <arg>`; a ninth distinct key: `ERR meta full (max 8)`; missing argument: `ERR usage: META <key=value>`. |
| `LEAVE <member-id>` | `OK <id> seed_rejoin_pending=N` (pending count 1.67.0, read fresh; 1.94.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting): the member is dropped from the table and a tombstone is recorded, which is gossiped as DEAD so peers mark it DEAD and GC it on their own retention. A live member comes back — direct contact is proof of life, and gossip refutation bumps its incarnation — so `LEAVE` cannot declare a healthy node dead. Unknown member: `ERR unknown member <id>`; self: `ERR cannot leave self`; missing id: `ERR usage: LEAVE <member-id>`. |
| `RELOAD` | Re-read `--peer-file` and merge it into the seed list — the same reload SIGHUP triggers, for an operator who cannot send the node a signal: `OK peers=N added=A dropped=D kept=K bad=B seed_rejoin_pending=P` (pending count 1.67.0, read fresh; 1.94.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting). `peers` is how many peers the file lists; `added`/`dropped`/`kept` are the merge outcome (a still-ALIVE peer removed from the file is kept, never dropped on a file edit alone); `bad` is how many lines were skipped as malformed. No `--peer-file`: `ERR no peer file`. Unreadable file: `ERR cannot read peer file <path>: <reason>`, and the old list is kept. |
| `METRICS` | One `METRICS suspected=N dead=N refutes=N joins=N seed_rejoins=N seed_rejoins_by_seed=<id>=N,...|-> seed_last_rejoin_ms_by_seed=<id>=N,...|-> seed_rejoin_backoff_ms_by_seed=<id>=N,...|-> seed_rejoin_failures_by_seed=<id>=N,...|-> seed_last_rejoin_age_ms_by_seed=<id>=N,...|-> adaptive_fast_cycles=N suspect_refuted=N detect_latency_ms mean=X max=Y samples=N hist=[a,b,c,d,e] suspect_to_dead_ms mean=X max=Y samples=N hist=[a,b,c,d,e] refute_latency_ms mean=X max=Y samples=N hist=[a,b,c,d,e] probe_rtt_ms mean=X max=Y samples=N hist=[a,b,c,d,e] slow_peers=N peer_file=<path\|-> last_reload=<unix\|-> last_mtime=<unix\|-> pf_peers=<N\|-> pf_added=<N\|-> pf_dropped=<N\|-> pf_kept=<N\|-> pf_bad=<N\|-> watch_subscribers=<N> watch_sessions=<N> watch_delivered=<N> watch_filtered=<N> watch_dropped=<N> watch_event_log_cap=<N> gossip_digest_size=<N> phi_threshold=<N.NN>` line, then `END seed_rejoin_pending=N` (pending count 1.70.0, read fresh; 1.96.0 trails the cluster time-at-margin aggregate after the count, read fresh at reply close, `--phi-adaptive` only, absent when not adapting). `detect_latency_ms` is last-direct-contact to SUSPECT for suspicions this node detected itself; `suspect_to_dead_ms` is SUSPECT to DEAD. Mean/max are `-` when there are no samples. `hist` after `detect_latency_ms` is the detection-latency histogram and `hist` after `suspect_to_dead_ms` (1.25.0) the SUSPECT-to-DEAD histogram: counts of locally measured latencies/durations in the buckets <100 ms, 100–249, 250–499, 500–999, ≥1000 ms, so neither mean can hide a slow tail. Transitions learned from gossip bump the counts but add no latency sample, so samples can be smaller than the counts. `suspect_refuted` is SUSPECT to ALIVE transitions — suspicions that turned out wrong — and `refute_latency_ms` is how long those peers sat SUSPECT before coming back (mean/max/samples, `-` with no samples); a refutation learned from gossip bumps the count without a sample, and a DEAD peer coming back is a restart, not a refutation. `seed_rejoins` (0.53.0) is how many re-JOINs this node has sent to seeds that were not ALIVE — the ~5 s retry while a seed is down, SUSPECT/DEAD in the table, or already GC'd; see "Seed-rejoin count" below. `seed_rejoins_by_seed` (0.54.0) is the same count broken down per seed — `127.0.0.1:17101=2,127.0.0.1:17103=1`, in first-rejoin order, `-` when no seed has been re-joined yet — so an operator can see which seed a node keeps rejoining instead of only how often the retry fires; the counts sum to `seed_rejoins`. `seed_last_rejoin_ms_by_seed` (0.55.0) is the wall-clock time of each seed's most recent re-JOIN, as unix milliseconds, in the same per-seed shape and order — `127.0.0.1:17101=1700000100000`, `-` when no seed has been re-joined yet — so an operator can tell when each seed was last retried, and whether a climbing count is still firing or stopped when the cluster merged; a seed that was never re-joined has no entry in either field, never a fabricated zero. `seed_rejoin_backoff_ms_by_seed` (0.56.0) is the delay in ms the node will wait before the next re-JOIN to each seed, in the same per-seed shape and order — `127.0.0.1:17101=10000`, `-` when no seed has been re-joined yet — so an operator can tell a seed still at the 5 s base from one whose retry has backed off to the 30 s cap; 0 while the seed is ALIVE (no backoff pending, the retry resets when the seed comes back), the scheduled delay while it is down and being backed off. `seed_rejoin_failures_by_seed` (1.46.0) is each seed's current consecutive unanswered re-JOIN streak, in the same per-seed shape and order — `127.0.0.1:17401=2`, `-` when no seed has been re-joined yet — the exact policy state behind the jittered delay, so an operator can pin the schedule stage and name the seed the cluster failures histogram only buckets; 0 while the seed is ALIVE (streak reset), climbing by one per unanswered attempt. `seed_last_rejoin_age_ms_by_seed` (1.51.0) is each seed's most recent re-JOIN aged against wall-clock now, in the same per-seed shape and order — `127.0.0.1:17401=3000`, `-` when no seed has been re-joined yet — so an operator can tell a retry firing now from a timestamp that is history without ageing it themselves, and name the seed the cluster age histogram only buckets; a recovered seed keeps ageing, and every re-joined seed rides even after GC. `probe_rtt_ms` (0.48.0) is the round-trip time of every answered direct probe — mean/max/samples plus `hist`, counts in the buckets <1 ms, 1–4, 5–9, 10–49, ≥50 ms — so the mean cannot hide a slow tail; a probe never answered adds no sample, like the per-peer RTT it feeds; see "Probe RTT histogram" below. `slow_peers` is how many members currently count as slow — mean probe RTT above `--slow-peer-rtt-ms` (see "Slow-peer warning"); 0 when the warning is disabled. `quiet_peers` (0.62.0) is how many members currently count as quiet — ALIVE with a last-contact age above `--quiet-peer-ms` (see "Quiet-peer early warning"); 0 when the warning is disabled, and self is never counted: self's last-contact age is the node's uptime, not a contact age. `gossip_stall_peers` (0.89.0) is how many members currently count as gossip-stalled — ALIVE with a last-gossip age above `--gossip-stall-ms` (see "Gossip-stall alert"); 0 when the warning is disabled, and self is never counted: self never gossips to itself, so its last-gossip age is the node's uptime, not a gossip age. `low_probe_rate_peers` (0.68.0) is how many members currently count as low-probe-rate — ALIVE with a recent probe success rate below `--low-probe-rate-frac` (see "Low-probe-rate alert"); 0 when the warning is disabled, and self is never counted: self never probes itself, so it has no window to judge. `flap_rate_peers` (0.76.0) is how many members currently count as flap-rate — ALIVE with at least `--flap-rate-threshold` completed flap cycles in the last 10 minutes (see "Flap-rate alert"); 0 when the warning is disabled, and self is never counted: self never suspects itself, so it has no flaps to judge. The peer-file fields (0.28.0) are the `--peer-file` state — the path, the wall-clock time of the last successful load or reload, the file's mtime at that load, and the counts from that load (the same numbers as the `PEERFILE RELOAD` log line) — and are all `-` when the node runs without `--peer-file`; see "Peer-file state in METRICS and JSON". `watch_subscribers` / `watch_sessions` (0.33.0) are how many `WATCH` streams are connected right now and how many sessions the node has served since startup; see "WATCH subscriber count in METRICS and JSON". `watch_delivered` / `watch_filtered` / `watch_dropped` (0.34.0) are the lifetime totals of EVENT lines streams sent, events streams consumed but skipped because their filter excluded them, and events streams lost to a gap in the bounded event ring; see "WATCH drop and delivery counts in METRICS and JSON". `watch_paused` (0.37.0) is how many `WATCH` streams are paused right now — a paused stream is still connected and still counts as a subscriber, it just is not consuming events; see "WATCH backpressure: pausing a stream". `watch_event_log_cap` (0.36.0) is how many events the `WATCH` event ring holds — the `--event-log-cap` the node started with, 128 by default — so an operator can see how far back a replay can reach. `gossip_digest_size` (0.41.0) is how many members one gossip round's digest covers — the `--gossip-digest-size` the node started with, 16 by default — so an operator can see whether the node is trading convergence speed for bandwidth. Per-member phi (0.44.0): after the `METRICS` line, one `PHI <id> <value>` line per member that has a phi — phi mode on, not self, heartbeat history with at least two intervals — the live phi at reply time, two decimals like `JSON` and `PROMETHEUS`, so the phi trio is complete; a node without `--phi-accrual` emits no `PHI` line at all, and a peer never heard from has none. Per-member phi history in METRICS (0.86.0): after the `PHI` lines, one `PHIHIST <id> <latest> <max> <samples>` line per member with at least one sampled phi value — the latest probe-cycle sample, the maximum over the window, and how many of the 16 slots are filled, two decimals like `JSON` and `PROMETHEUS` — the same values `JSON` reports as `phi_history` and `PROMETHEUS` as `pulse_member_phi_history_latest` / `_max` / `_samples` — so a text-protocol consumer can see how far a peer's phi climbed instead of only its live value; a node without `--phi-accrual` emits no `PHIHIST` line at all, a peer with history but no sample yet has none, and a DEAD member keeps its frozen history until GC; see \"Phi history in METRICS\" below. `phi_threshold` (0.45.0) is the phi value at which a peer is suspected — the `--phi-threshold` the node started with, 8.0 by default, two decimals like `PROMETHEUS` — emitted always, whether or not `--phi-accrual` is on, so a text-protocol consumer can judge a rising `PHI` line against the threshold that actually fires the suspicion; see \"Phi suspicion threshold in METRICS\". Suspicion age per member (0.58.0): after the `METRICS` line, one `SUSPECT <id> <ms>` line per SUSPECT member — how long the member has been suspected, in ms, the same value `JSON` reports as `suspect_ms` and `PROMETHEUS` as `pulse_member_suspect_ms` — so a text-protocol consumer can see how close a suspicion is to the suspect timeout; the age grows while the member sits SUSPECT and the member drops off the list the moment it revives or goes DEAD, and ALIVE and DEAD members have no line. Time since last contact per member (0.59.0): after the `SUSPECT` lines, one `LASTSEEN <id> <ms>` line per member heard from — how long since this node last heard from the member, in ms, the same value `JSON` reports as `last_seen_ms` and `PROMETHEUS` as `pulse_member_last_seen_ms` — so a text-protocol consumer can see a peer going quiet before the suspicion fires; self has no line and a peer never heard from has none, and a DEAD member keeps its line until GC, the age growing. Time since last gossip per member (0.90.0): after the `LASTSEEN` lines, one `LASTGOSSIP <id> <ms>` line per member heard gossiping from — how long since this node last received a GOSSIP, SYNC or JOIN datagram from the member, in ms, the same value `JSON` reports as `last_gossip_ms` and `PROMETHEUS` as `pulse_member_last_gossip_ms` — so a text-protocol consumer can see a peer that stopped gossiping while it still answers probes, before the STALL warning fires; self has no line and a peer never heard gossiping from has none, and a DEAD member keeps its line until GC, the age growing. Per-member probe RTT (0.63.0): after the `LASTGOSSIP` lines, one `RTT <id> <last_ms> <mean_ms> <max_ms>` line per member that has answered a probe — the last, mean and worst direct-probe round-trip time in ms, the same values `JSON` reports as `rtt_ms` / `rtt_mean_ms` / `rtt_max_ms` and `PROMETHEUS` as `pulse_member_rtt_ms` / `pulse_member_rtt_mean_ms` / `pulse_member_rtt_max_ms` — so a text-protocol consumer can watch a peer's RTT climb without parsing `JSON` or scraping Prometheus; self and a peer never heard from have no line, a 0 is a real sub-millisecond probe rather than a missing one, and a DEAD member keeps its last RTT until GC. The worst RTT is the fourth field (0.65.0), appended after the last and mean: a consumer reading the first three fields by position still gets the same last and mean, but a strict parser expecting exactly three numbers sees a format change. Per-member probe-RTT histogram in METRICS (0.85.0): after the `RTT` lines, one `RTTHIST <id> [a,b,c,d,e]` line per member that has answered a probe — the raw bucket counts behind the per-member `PROMETHEUS` histogram and `JSON`'s `rtt_hist`, over the same five buckets as the global `probe_rtt_ms` hist, raw counts like that hist rather than cumulative like `PROMETHEUS`, so the five buckets sum to `probes_answered` for the same member — so a text-protocol consumer can see the tail per peer without parsing `JSON` or scraping Prometheus; self and a peer never heard from have no line, and a DEAD member keeps its frozen histogram until GC. Per-member probe counts (0.66.0): after the `RTTHIST` lines, one `PROBES <id> <sent> <answered>` line per member that has been probed — how many direct probes this node sent the peer and how many were answered, the probe success rate, the same values `JSON` reports as `probes_sent` / `probes_answered` and `PROMETHEUS` as `pulse_member_probes_sent_total` / `pulse_member_probes_answered_total` — so a text-protocol consumer can tell a peer that is probed but never answers (sent climbing, answered 0) from one never probed at all; self and a peer never probed have no line, and a DEAD member keeps its counts until GC. Low-probe-rate alert (0.68.0): after the `PROBES` lines, one `LOWRATE <id> <rate>` line per member that counts as low-probe-rate — ALIVE, at least 5 direct probes in its window, and a recent success rate below `--low-probe-rate-frac` — the rate itself, two decimals, the same value `JSON` reports as `probe_rate` and `PROMETHEUS` as `pulse_member_probe_rate` — so a text-protocol consumer can see how far below the threshold a flagged peer sits; a peer at or above the threshold, a peer never probed, and a SUSPECT or DEAD peer have no line, and self never probes itself so it has none. Per-member probe-rate history (0.74.0): after the `LOWRATE` lines, one `RATEHIST <id> <latest> <min> <samples>` line per member with at least one sample — the latest sampled windowed rate, the minimum over the window, and how many of the 16 slots are filled, two decimals like `JSON` and `PROMETHEUS` — the same values `JSON` reports as `probe_rate_history` and `PROMETHEUS` as `pulse_member_probe_rate_history_latest` / `_min` / `_samples` — so a text-protocol consumer can see how far a peer's rate fell, not just where it sits now; self has no line, a peer no probe cycle has sampled yet has none, and a DEAD member keeps its frozen history until GC. Flap counter (0.75.0): after the `RATEHIST` lines, one `FLAP <id> <count> <recent>` line per member with at least one completed ALIVE -> SUSPECT -> ALIVE / DEAD cycle — the lifetime count and how many flaps completed in the last 10 minutes, the same values `JSON` reports as `flap_count` / `flaps_10m` and `PROMETHEUS` as `pulse_member_flap_count_total` / `pulse_member_flaps_10m` — so a text-protocol consumer can spot an unstable member; self never suspects itself and so has no line, a peer that never flapped has none, and a DEAD member keeps its count until GC. Flap-rate alert (0.76.0): after the `FLAP` lines, one `FLAPRATE <id> <flaps>` line per member that counts as flap-rate — ALIVE, with at least `--flap-rate-threshold` completed flap cycles in the last 10 minutes — the recent count itself, the same value `JSON` reports as `flaps_10m` and `PROMETHEUS` as `pulse_member_flaps_10m` — so a text-protocol consumer can see how fast a flagged peer is flapping; a peer below the threshold, a peer that never flapped, and a SUSPECT or DEAD peer have no line, and self never suspects itself so it has none. Gossip traffic counters (0.80.0): after the `FLAPRATE` lines, one `TRAFFIC <id> sent=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N recv=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N` line per member with any traffic at all — how many messages of each kind this node sent the peer and received from it, the same values `JSON` reports as the `traffic` object and `PROMETHEUS` as `pulse_member_traffic_sent_total` / `pulse_member_traffic_recv_total` — so a text-protocol consumer can see the traffic mix without parsing `JSON` or scraping Prometheus; all six kinds ride on every line, even at 0, so the line is a fixed schema, and self's line, when present, carries only join and sync — the startup JOIN to itself and its SYNC reply, when it lists itself as a seed — while a peer never exchanged with has none, and a DEAD member keeps its counts until GC. Per-member detection latency (0.81.0): after the `TRAFFIC` lines, one `DETECT <id> <last_ms> <mean_ms> <max_ms> <samples>` line per member with at least one locally measured suspicion — the last, mean and worst last-direct-contact -> SUSPECT latency, and how many suspicions the mean is over — and one `SUSPECTDEAD <id> <last_ms> <mean_ms> <max_ms> <samples>` line per member with at least one locally swept death — the last, mean and worst SUSPECT -> DEAD duration, and how many deaths the mean is over — the same values `JSON` reports as `detect_ms` / `detect_mean_ms` / `detect_max_ms` / `detect_samples` and `suspect_dead_ms` / `suspect_dead_mean_ms` / `suspect_dead_max_ms` / `suspect_dead_samples` and `PROMETHEUS` as `pulse_member_detect_ms` / `pulse_member_detect_mean_ms` / `pulse_member_detect_max_ms` / `pulse_member_detect_samples` and `pulse_member_suspect_dead_ms` / `pulse_member_suspect_dead_mean_ms` / `pulse_member_suspect_dead_max_ms` / `pulse_member_suspect_dead_samples` — so a text-protocol consumer can see which peer is slow to detect instead of only the node-wide mean; a peer never heard from before it was suspected has no `DETECT` line, never a fabricated value, though it can still carry a `SUSPECTDEAD` line, since the sweep measures from when this node marked it SUSPECT; a death learned from gossip directly adds no sample to either, like the global latencies; self never suspects itself and has no line, and a DEAD member keeps its values until GC. |
| `JSON` | `STATUS`, `MEMBERS`, and `METRICS` combined into one machine-readable JSON object on a single line, then `END seed_rejoin_pending=N` (pending count 1.70.0, read fresh; 1.96.0 trails the cluster time-at-margin aggregate after the count, read fresh at reply close, `--phi-adaptive` only, absent when not adapting). Member phi is a number when phi-accrual is on and the peer has heartbeat history, `null` otherwise (including self). Each member also carries a `phi_history` (0.47.0) — the last 16 sampled phi values as `[[age_ms, phi], ...]` pairs, oldest first, `age_ms` the ms since this node started, `null` under the same rule as `phi` itself (`[]` when the peer has history but no probe cycle has sampled it yet), so a JSON consumer can see how a peer's suspicion evolved instead of only its live phi; a DEAD peer's history is frozen at the value it reached at suspicion. Latency means are `null` when there are no samples; max is `0` then. The detection-latency histogram is `detect_latency_ms.hist`, an array of the same five bucket counts. The probe-RTT histogram (0.48.0) is `probe_rtt_ms` in the metrics object — `{"mean":...,"max":...,"samples":...,"hist":[...]}` over the buckets <1, 1–4, 5–9, 10–49, ≥50 ms, mean `null` with no samples; see "Probe RTT histogram" below. Each member also carries a `meta` object with its annotations (`{}` when it has none), and `rtt_ms` / `rtt_mean_ms` / `rtt_max_ms` with its probe round-trip times (see "Probe RTT" below and "Worst probe RTT per member" below; all three `null` until a probe has been answered, and always `null` for self), and `probes_sent` / `probes_answered` with how many direct probes this node sent the peer and how many were answered (see "Per-member probe counts" below; always numbers, never `null` — 0 sent for self and for a peer never probed, sent climbing with answered 0 for a peer probed but never answered), plus `slow` — `true` when the peer's mean RTT is above `--slow-peer-rtt-ms`, `false` otherwise (see "Slow-peer warning") — plus `quiet` (0.62.0) — `true` when the peer is ALIVE and its last-contact age is above `--quiet-peer-ms`, `false` otherwise (see "Quiet-peer early warning"; self is always `false`) — plus `gossip_stall` (0.89.0) — `true` when the peer is ALIVE and its last-gossip age is above `--gossip-stall-ms`, `false` otherwise (see "Gossip-stall alert"; self is always `false`) — plus `low_probe_rate` (0.68.0) — `true` when the peer is ALIVE and its recent probe success rate is below `--low-probe-rate-frac`, `false` otherwise (see "Low-probe-rate alert"; self is always `false`) — plus `probe_rate` (0.68.0) — the rate itself, answered / sent over the last 20 direct probes, two decimals, `null` until the first probe to the peer goes out and always `null` for self — plus `probe_rate_history` (0.71.0) — the last 16 sampled windowed rates as `[[age_ms, rate], ...]` pairs, oldest first, the same shape as `phi_history`, `null` for self and `[]` until the first sample lands, so a JSON consumer can see the rate fall over time instead of only its live value (see "Per-member probe-rate history in JSON" below) — and `suspect_ms` (0.58.0) — how long the member has been SUSPECT, in ms, `null` unless it is SUSPECT (see "Suspicion age per member") — and `last_seen_ms` (0.59.0) — how long since this node last heard from the member, in ms, `null` for self and for a peer never heard from (see "Time since last contact per member") — and `last_gossip_ms` (0.89.0) — how long since this node last received gossip from the member, in ms, `null` for self and for a peer never heard gossiping from (see "Gossip-stall alert") — and `flap_rate` (0.76.0) — `true` when the peer is ALIVE and its completed flap cycles in the last 10 minutes reach `--flap-rate-threshold`, `false` otherwise (see "Flap-rate alert"; self is always `false`) — and `source`, where the peer came from (`seed`, `peer-file`, `discovered`, or `self`, the same provenance `PEERS` reports). The metrics object also carries `slow_peers`, the count of currently slow members, and `quiet_peers` (0.62.0), the count of currently quiet members, and `gossip_stall_peers` (0.89.0), the count of currently gossip-stalled members, and `low_probe_rate_peers` (0.68.0), the count of currently low-probe-rate members, and `flap_rate_peers` (0.76.0), the count of currently flap-rate members. The metrics object also carries `seed_rejoins` (0.53.0), how many re-JOINs this node has sent to seeds that were not ALIVE — the ~5 s seed-rejoin retry; see "Seed-rejoin count" below. The metrics object also carries `seed_rejoins_by_seed` (0.54.0), the same count broken down per seed as an object — `{"127.0.0.1:17101":2}` — or `{}` when no seed has been re-joined yet, so a JSON consumer can see which seed a node keeps rejoining; the values sum to `seed_rejoins`. The metrics object also carries `seed_last_rejoin_ms` (0.55.0), the same shape but the wall-clock time of each seed's most recent re-JOIN as unix milliseconds — `{"127.0.0.1:17101":1700000100000}` — or `{}` when no seed has been re-joined yet, so a JSON consumer can tell when each seed was last retried; a seed that was never re-joined has no key in either object. The metrics object also carries `seed_rejoin_backoff_ms` (0.56.0), the same shape but the delay in ms the node will wait before the next re-JOIN to each seed — `{"127.0.0.1:17101":10000}` — or `{}` when no seed has been re-joined yet, so a JSON consumer can tell a seed still at the 5 s base from one backed off to the 30 s cap; 0 while the seed is ALIVE (no backoff pending), the scheduled delay while it is down. A top-level `peer_file` object carries the `--peer-file` state (path, `last_reload` / `last_mtime` as unix seconds, and the counts from the last load), or `null` when the node runs without `--peer-file` (0.28.0). A top-level `watch` object carries `subscribers` (how many `WATCH` streams are connected right now) and `sessions` (how many `WATCH` sessions the node has served since startup) (0.33.0), plus the delivery / drop counts (0.34.0): `delivered` (EVENT lines sent in total), `filtered` (events skipped by a stream's filter), `dropped` (events lost to a gap in the event ring), `paused` (0.37.0, how many `WATCH` streams are paused right now), `event_log_cap` (0.36.0, how many events the `WATCH` ring holds — the `--event-log-cap` the node started with, 128 by default), and a `streams` array with the same three counts per currently-connected stream, keyed by its `session` number, plus `paused` per stream. A top-level `gossip_digest_size` (0.41.0) carries how many members one gossip round's digest covers — the `--gossip-digest-size` the node started with, 16 by default. A top-level `phi_threshold` (0.46.0) carries the phi value at which a peer is suspected — the `--phi-threshold` the node started with, 8.0 by default, two decimals like `METRICS` and `PROMETHEUS` — emitted always, whether or not `--phi-accrual` is on, so a JSON consumer can judge a rising per-member `phi` against the threshold that actually fires the suspicion; see "Phi suspicion threshold in JSON". See "WATCH subscriber count in METRICS and JSON", "WATCH drop and delivery counts in METRICS and JSON", and "WATCH backpressure: pausing a stream". Built for tooling that polls cluster state without scraping the text protocol. |
| `PROMETHEUS` | The same values `METRICS` and `JSON` report, as Prometheus text exposition format, then `END seed_rejoin_pending=N` (pending count 1.70.0, read fresh; 1.96.0 trails the cluster time-at-margin aggregate after the count, read fresh at reply close, `--phi-adaptive` only, absent when not adapting). Each metric family carries a `# HELP` and a `# TYPE` line: membership counts (`pulse_members_alive`, `pulse_members_suspect`, `pulse_members_dead`, `pulse_members_total`), `pulse_slow_peers`, `pulse_quiet_peers` (0.62.0), `pulse_gossip_stall_peers` (0.89.0), `pulse_low_probe_rate_peers` (0.68.0), `pulse_uptime_seconds` and `pulse_watch_subscribers` as gauges; the lifetime transition totals (`pulse_suspected_total`, `pulse_dead_total`, `pulse_refutes_total`, `pulse_joins_total`, `pulse_seed_rejoin_total` — one labelled sample per seed that has been re-joined, `pulse_seed_rejoin_total{seed="<id>"} N` (0.54.0), a seed never re-joined has no line and a node that re-joined nothing emits the HELP/TYPE pair with no samples — and the wall-clock time of each seed's most recent re-JOIN as a labelled gauge, `pulse_seed_last_rejoin_ms{seed="<id>"} <unix ms>` (0.55.0), under the same rule — a seed never re-joined has no line, never a fabricated zero, and a node that re-joined nothing emits the HELP/TYPE pair with no samples — so a scraper can alert on a seed whose last retry is getting stale, or tell a retry that is still firing from one that stopped when the cluster merged — and the delay before the next re-JOIN to each seed as a labelled gauge, `pulse_seed_rejoin_backoff_ms{seed="<id>"} <ms>` (0.56.0), under the same rule, 0 while the seed is ALIVE — so a scraper can tell a seed still at the 5 s base from one backed off to the 30 s cap — and each seed's current consecutive unanswered re-JOIN streak as a labelled gauge, `pulse_seed_rejoin_failures{seed="<id>"} N` (1.46.0), under the same rule, 0 while the seed is ALIVE — the exact stage behind the jittered delay, so a scraper can alert on a streak past 10 and name the seed — `pulse_adaptive_fast_cycles_total`, `pulse_suspect_refuted_total`, `pulse_watch_sessions_total`, `pulse_watch_delivered_total`, `pulse_watch_filtered_total`, `pulse_watch_dropped_total`) as counters; the event ring capacity (`pulse_watch_event_log_cap`, 0.36.0) and the paused-stream count (`pulse_watch_paused`, 0.37.0) as gauges; the gossip digest size (`pulse_gossip_digest_size`, 0.41.0) as a gauge; the four latency groups as `mean` / `max` / `samples` gauges (`pulse_detect_latency_ms_mean`, `pulse_suspect_to_dead_ms_mean`, `pulse_refute_latency_ms_mean`, `pulse_probe_rtt_ms_mean`, and the matching `max` and `samples` — mean and max are 0 with no samples, since Prometheus has no null, and the `samples` gauge says whether the mean is real); the detection latency also as a real histogram (`pulse_detect_latency_ms_bucket{le="100"|"250"|"500"|"1000"|"+Inf"}`, plus `_sum` and `_count`, the same five buckets `METRICS` reports as `hist`), and the probe RTT also as a real histogram (`pulse_probe_rtt_ms_bucket{le="1"|"5"|"10"|"50"|"+Inf"}`, plus `_sum` and `_count`, the same five buckets `METRICS` reports as `probe_rtt_ms hist`) (0.48.0). Each member rides as a `pulse_member_info{member="<id>",state="<ALIVE\|SUSPECT\|DEAD>",source="<seed\|peer-file\|discovered\|self>"} 1` gauge, so a scraper can alert on a member's state without polling `JSON`. The last and mean direct-probe round-trip time per member ride as `pulse_member_rtt_ms{member="<id>"}` and `pulse_member_rtt_mean_ms{member="<id>"}` gauges (0.40.0), one line per member that has answered a probe — self and a never-heard-from peer have no line, and a dead member keeps its last RTT. The worst single direct-probe round-trip time per member rides as a `pulse_member_rtt_max_ms{member="<id>"}` gauge (0.64.0), under the same rule — one line per member that has answered a probe, a value of 0 a real worst case of sub-millisecond probes rather than a missing one, and a dead member keeps its worst RTT until GC — so a scraper can alert on a peer that usually answers fast but occasionally stalls, instead of trusting the mean alone. The answered direct probes per member also ride as a real histogram, `pulse_member_probe_rtt_ms` (0.83.0) — cumulative buckets at `le=\"1\"`, `\"5\"`, `\"10\"`, `\"50\"` and `\"+Inf\"`, plus `_sum` and `_count`, the same five buckets as the global `pulse_probe_rtt_ms` histogram — under the same rule as the last/mean/max gauges, one histogram per member that has answered a probe, so a scraper can compute quantiles of a peer's RTTs instead of trusting its mean and max alone, and a dead member keeps its frozen histogram until GC. How many direct probes each member was sent and answered rides as `pulse_member_probes_sent_total` / `pulse_member_probes_answered_total` counters (0.66.0), one labelled sample per member that has been probed — a peer probed but never answered still has a sample (sent climbing, answered 0); self and a peer never probed have none; a DEAD member keeps its counters until GC. The recent probe success rate per member rides as a `pulse_member_probe_rate{member="<id>"}` gauge (0.68.0), one line per member with at least one direct probe in its window — two decimals, the same value `JSON` reports as `probe_rate` — so a scraper can alert on a peer answering one probe in ten instead of only on the lifetime rate; self and a peer never probed have no line, and a DEAD member keeps its last window rate until GC. How long each SUSPECT member has been suspected rides as a `pulse_member_suspect_ms{member="<id>"}` gauge (0.58.0), one line per SUSPECT member — the same value `JSON` reports as `suspect_ms` and `METRICS` as a `SUSPECT` line — so a scraper can alert on a suspicion nearing the suspect timeout instead of only on the DEAD transition; ALIVE and DEAD members have no line. How long since this node last heard from each member rides as a `pulse_member_last_seen_ms{member="<id>"}` gauge (0.59.0), one line per member heard from — the same value `JSON` reports as `last_seen_ms` and `METRICS` as a `LASTSEEN` line — so a scraper can alert on a peer going quiet before the suspicion fires; self and a peer never heard from have no line, and a DEAD member keeps its gauge until GC, the value growing. How long since this node last received gossip from each member rides as a `pulse_member_last_gossip_ms{member=\"<id>\"}` gauge (0.90.0), one line per member heard gossiping from — the same value `JSON` reports as `last_gossip_ms` and `METRICS` as a `LASTGOSSIP` line — so a scraper can alert on a peer that stopped gossiping while it still answers probes, before the STALL warning fires; self and a peer never heard gossiping from have no line, and a DEAD member keeps its gauge until GC, the value growing. The phi failure-detector value per member rides as a `pulse_member_phi{member=\"<id>\"}` gauge (0.42.0), one line per member that has a phi — phi mode on, not self, heartbeat history with at least two intervals — two decimals like `JSON`, so a scraper can alert on a rising phi before the threshold suspicion fires; a node without `--phi-accrual` emits no such line, and a dead member keeps its last-known phi until GC. The last 16 sampled phi values `JSON` reports as `phi_history` ride as `pulse_member_phi_history_latest{member=\"<id>\"}`, `pulse_member_phi_history_max{member=\"<id>\"}` and `pulse_member_phi_history_samples{member=\"<id>\"}` gauges (0.51.0), one line per member that has a phi — the latest is the most recent probe-cycle sample, not the live value recomputed at scrape time, the max is over the whole window, and the samples gauge says how many of the 16 slots are filled; a node without `--phi-accrual` emits no such lines, and a dead member keeps its frozen history gauges until GC. The same 16 sampled values also ride as a real histogram per member, `pulse_member_phi_history` (0.52.0) — cumulative buckets at `le="0.5"`, `"1"`, `"2"`, `"4"`, `"8"` and `"+Inf"`, plus `_sum` and `_count` — under the same rule as the gauges, so a scraper can compute quantiles of a peer's phi history instead of trusting the latest and max alone, and a dead member keeps its frozen histogram until GC. The last 16 sampled windowed probe success rates `JSON` reports as `probe_rate_history` ride as `pulse_member_probe_rate_history_latest{member=\"<id>\"}`, `pulse_member_probe_rate_history_min{member=\"<id>\"}` and `pulse_member_probe_rate_history_samples{member=\"<id>\"}` gauges (0.74.0), one line per member with at least one sample — the latest is the most recent probe-cycle sample, not the live value recomputed at scrape time, the minimum is the worst sample in the window (the rate fails downward, so the minimum is the interesting extreme), and the samples gauge says how many of the 16 slots are filled; the history exists whether phi-accrual is on or not, so there is no phi-mode gate, and a dead member keeps its frozen history gauges until GC. The same 16 sampled rates also ride as a real histogram per member, `pulse_member_probe_rate_history` (0.74.0) — cumulative buckets at `le=\"0.5\"`, `\"0.75\"`, `\"0.9\"`, `\"0.95\"`, `\"1\"` and `\"+Inf\"`, plus `_sum` and `_count` — under the same rule as the gauges, so a scraper can compute quantiles of a peer's rate history instead of trusting the latest and minimum alone, and a dead member keeps its frozen histogram until GC. How many completed ALIVE -> SUSPECT -> ALIVE / DEAD cycles each member has had rides as a `pulse_member_flap_count_total{member=\"<id>\"}` counter (0.75.0), one labelled sample per member with at least one flap — a peer that never flapped (self, which never suspects itself) has none — plus how many of those completed in the last 10 minutes as a `pulse_member_flaps_10m{member=\"<id>\"}` gauge under the same rule, so a scraper can alert on a member flapping right now instead of only on a lifetime count that never falls; a dead member keeps its count and gauge until GC, and the gauge saturates at 16, since the ring only holds the last 16 flap times. How many members count as flap-rate rides as a `pulse_flap_rate_peers` gauge (0.76.0) — ALIVE members whose completed flap cycles in the last 10 minutes reach `--flap-rate-threshold`, 0 when the warning is disabled — so a scraper can alert on a member flapping right now instead of only on the per-member flap counts; the per-member count itself already rides as `pulse_member_flaps_10m`. The suspicion threshold itself rides as a `pulse_phi_threshold` gauge (0.43.0) — the `--phi-threshold` the node started with, 8.0 by default — emitted always, so a scraper can alert on a rising phi against the threshold that actually fires the suspicion instead of hard-coding 8.0. The peer-file gauges (`pulse_peer_file_peers`, `pulse_peer_file_added`, `pulse_peer_file_dropped`, `pulse_peer_file_kept`, `pulse_peer_file_bad`, `pulse_peer_file_last_reload_seconds`, `pulse_peer_file_last_mtime_seconds`) are only emitted when the node runs with `--peer-file`: an absent metric is how Prometheus says "not applicable". This is the exposition format, not an HTTP endpoint — scrape it with `pulse-ctl`, or point a scraper at a tiny exporter that forwards the command. See "Prometheus exposition format (PROMETHEUS)" below. |
| `WATCH [types] [ids] [STATE <list>] [FROM <seq>]` | A long-lived stream: `OK watching seed_rejoin_pending=N` (pending count 1.62.0, at connect time, always present), then one `SNAPSHOT <id> <incarnation> <ALIVE\|SUSPECT\|DEAD> <last-seen-ms\|-> <seed\|peer-file\|discovered\|self>` line per member (the `PEERS` shape plus, since 1.15.0, the member's live counters as trailing `key=value` fields — `probes_sent`/`probes_answered`, `flaps_10m`/`flap_count`, `traffic_sent`/`traffic_recv`, `indirect_*`, `relay_*`, `seed_rejoins`, since 1.16.0 `rtt_mean_ms`, `rtt_hist`, `rtt_ms`/`rtt_max_ms`, `detect_ms`/`suspect_dead_ms` with their mean/max/samples aggregates, since 1.17.0 live `phi` (phi-accrual mode with heartbeat history only) before the probe counts and `probe_rate` after them, since 1.18.0 `traffic_sent_kinds`/`traffic_recv_kinds` after the suspect-dead aggregates, since 1.19.0 `suspect_ms` (live suspicion age, SUSPECT only) after `probe_rate`, `probe_rate_hist` (latest/min/samples) after `rtt_hist`, and `phi_hist` (latest/max/samples, phi mode with history only) before the kind arrays, since 1.20.0 `last_gossip_ms` (live age since gossip last arrived from the member, only when heard gossiping from) after `probe_rate_hist`, since 1.21.0 `meta=<k=v,k=v>` (the member's annotations, only when it carries at least one, self included) after the per-kind traffic and before the indirect counters, since 1.22.0 `phi_hist_list=[[age_ms,phi],...]` (every sampled phi pair, oldest first, the `phi_hist` gate) after the per-kind traffic and before the metadata, and since 1.23.0 `probe_rate_hist_list=[[age_ms,rate],...]` (every sampled probe-rate pair, oldest first, the `probe_rate_hist` gate) after the phi-history list and before the metadata, in EVENT-log order, each group only when it has something to report, self carrying no counters, then `END seed_rejoin_pending=N` (pending count 1.69.0, read fresh at the snapshot bracket's close, like the `MEMBERS`/`PEERS` END lines, 1.68.0), then one `EVENT <seq> <JOINED\|SUSPECTED\|DEAD\|REVIVED\|DROPPED\|REFUTED\|QUIET\|LOWRATE\|RATEOK\|QUIETOK\|SLOW\|SLOWOK\|FLAPRATE\|FLAPOK\|FLAP> <id> <incarnation> <unix-seconds>` line per membership event as it happens, each trailing `seed_rejoin_pending=N` (pending count 1.71.0, frozen at record time, always present, self included, and in the persisted events file), and an EVENT for a seed with a retry pending also trails `seed_rejoin_next_due_in_ms=N` (countdown 1.72.0, frozen at record time, after `seed_rejoin_next_due_ms` and before the pending count, absent for a healed seed, in the persisted events file too), until the client closes the connection. A `QUIET` event (0.62.0) is an ALIVE peer whose last-contact age crossed `--quiet-peer-ms` — the peer is still alive, it has just gone quiet — and it carries the age as a trailing ` last_seen_ms=<ms>`, like every other event for a member heard from. A `QUIETOK` event (0.72.0) is the same peer's age dropping back to the threshold or below after a `QUIET` episode — the peer is still alive, it has been heard from again — and it carries the age when it was heard from again as the same trailing field, frozen at the recovery. A `SLOW` event (0.73.0) is an ALIVE peer whose mean probe RTT crossed `--slow-peer-rtt-ms` — the peer is still alive, it has just started answering its probes slowly — and it carries the mean as a trailing ` rtt_mean_ms=<ms>`, frozen at the crossing. A `SLOWOK` event (0.73.0) is the same peer's mean recovering to the threshold or below after a `SLOW` episode — the peer is still alive, it is answering fast enough again — and it carries the recovered mean as the same trailing field, frozen at the recovery. A `LOWRATE` event (0.68.0) is an ALIVE peer whose recent probe success rate fell below `--low-probe-rate-frac` — the peer is still alive, it has just started answering too few of its probes — and it carries the rate as a trailing ` probe_rate=<value>`, frozen at the crossing. A `RATEOK` event (0.69.0) is the same peer's rate recovering to the threshold or above after a `LOWRATE` episode — the peer is still alive, it is answering enough of its probes again — and it carries the recovered rate as the same trailing field, frozen at the recovery. A `FLAPRATE` event (0.76.0) is an ALIVE peer whose completed flap cycles in the last 10 minutes reached `--flap-rate-threshold` — the peer is still alive, it has just started flapping too fast — and it carries the count as a trailing ` flaps_10m=<n>`, frozen at the crossing. A `FLAPOK` event (0.76.0) is the same peer's flap count in the last 10 minutes falling back below the threshold after a `FLAPRATE` episode — the peer is still alive, it has stopped flapping fast enough to warn about — and it carries the fallen count as the same trailing field, frozen at the recovery. A `FLAP` event (0.79.0) is a member completing one flap cycle, ALIVE -> SUSPECT -> ALIVE or ALIVE -> SUSPECT -> DEAD — the cycle is over, and the event rides right after the REVIVED or DEAD event for the same transition — and it carries the lifetime and recent counts as trailing ` flaps_10m=<n> flap_count=<n>`, frozen at the completion. A `REVIVED` event for a peer that was SUSPECT (0.70.0) carries a trailing ` suspect_ms=<ms>` — how long the peer sat SUSPECT before it came back ALIVE, the refute latency for this one recovery, frozen at the event so a replay still shows how long the false suspicion lasted — after the probe rate when it is present; a `REVIVED` for a DEAD peer (a restart) carries no field. A `SLOW` event (0.73.0) carries a trailing ` rtt_mean_ms=<ms>` — the peer's mean probe RTT when the threshold was crossed, the same value `JSON` reports as `rtt_mean_ms`, frozen at the event so a replay still shows how slow the peer was — after the suspicion duration when it is present; a `SLOWOK` event carries the same trailing field — the mean when it recovered to the threshold or below, frozen at the event so a replay still shows how far the mean had come back — and no other event carries one. A `FLAPRATE` event (0.76.0) carries a trailing ` flaps_10m=<n>` — how many of the peer's flap cycles fall inside the recent window when the threshold was crossed, the same value `JSON` reports as `flaps_10m`, frozen at the event so a replay still shows how fast the peer was flapping — after the mean probe RTT when it is present; a `FLAPOK` event carries the same trailing field — the count when it fell back below the threshold, frozen at the event so a replay still shows how far the count had fallen — and no other event carries one. A `FLAP` event (0.79.0) carries trailing ` flaps_10m=<n> flap_count=<n>` — how many of the peer's flap cycles fall inside the recent window and how many it has completed in total when the cycle completed, the same values `JSON` reports as `flaps_10m` and `flap_count`, frozen at the event so a replay still shows which flap this was — after the mean probe RTT when it is present; no other event carries the lifetime field. A SUSPECTED event this node raised in phi-accrual mode carries a trailing ` phi=<value>` (0.60.0) — the phi that crossed the threshold, two decimals like the `SUSPECT ... phi=` log line; every other event has no trailing field. An event whose member was heard from carries a trailing ` last_seen_ms=<ms>` (0.61.0) — the ms since this node last heard from the member when the event was recorded, the same value `JSON` reports as `last_seen_ms`, frozen at the event so a replay still shows how quiet the peer was when the transition happened — after the phi field when both are present; self, a member never heard from, and a member already gone from the table carry no field, and an event with neither trailing field writes the plain five fields. See "Phi threshold crossing in the event log" and "Last-contact age in the event log" below. Sequence numbers are 1-based and monotonic for the node's life; a slow consumer that falls more than the event log holds gets `ERR gap: events lost, reconnect seed_rejoin_pending=N` (pending count 1.65.0, read fresh; 1.93.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting) and must reconnect and re-read the snapshot. Runs on its own thread, so other commands keep answering while a client watches. An optional filter (0.30.0) narrows the stream server-side: a comma-separated type list (`WATCH JOINED,DEAD`), a comma-separated peer-id list (`WATCH 127.0.0.1:17102`), or both, in any order — the snapshot is narrowed by the id list too, a filtered-out event still consumes its sequence number so a filtered stream's numbers jump by design, and a bad filter is refused up front with `ERR invalid watch filter <reason>`. A state filter (0.39.0) narrows the stream by the member state an event leaves its member in (`WATCH STATE SUSPECT,DEAD`): JOINED, REVIVED, REFUTED, QUIET, QUIETOK, LOWRATE, RATEOK, SLOW, SLOWOK, FLAPRATE and FLAPOK land on ALIVE, SUSPECTED on SUSPECT, DEAD on DEAD, and DROPPED lands on no state at all so it never matches a state filter — the snapshot is narrowed by the member's current state too, and `STATE` composes with the type/id filters and `FROM`, in any order; FLAP (0.79.0) lands on no state either, since a flap completes at the same transition as a REVIVED or DEAD event, which already carry the landing state — a watcher that wants flap completions subscribes to the FLAP type instead. A bad state is refused up front with `ERR invalid watch filter unknown member state <name>`. Replay / resume (0.31.0): `WATCH FROM <seq>` replays the buffered events from that seq, in order, after the snapshot and its `END seed_rejoin_pending=N` line (1.69.0) and before live events, so a reconnecting client catches up instead of starting from now — `FROM 0` replays from the oldest buffered event, a `FROM` past the latest starts live, and a `FROM` below the oldest buffered event replays from the oldest instead, after a `GAP <requested> <oldest> seed_rejoin_pending=N` line (pending count 1.64.0, read fresh at GAP time, always present; 1.92.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting); `FROM` composes with the type/id filters, in any order, and a bad `FROM` is refused up front. Heartbeat (0.32.0): a stream that has sent nothing for 5 s sends `HEARTBEAT <unix-seconds> seed_rejoin_pending=N` (pending count 1.63.0, read fresh at heartbeat time, always present; 1.92.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting), so a client on a quiet cluster can tell "nothing happened" from "the connection died silently" — it carries no sequence number and is sent regardless of the filter, and any line sent resets the 5 s clock. Backpressure / pause (0.37.0): a slow consumer can stop the flow without closing the connection — `WATCH PAUSE <session>` on a separate connection pauses the stream with that session number (the number `JSON` reports per stream), and `WATCH RESUME <session>` resumes it; a paused stream stops consuming events, and on resume it replays what the ring still holds, or ends with `ERR gap: events lost, reconnect seed_rejoin_pending=N` (1.65.0; 1.93.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting) when the ring has scrolled past the resume point. Both are idempotent and answer `OK paused <session> seed_rejoin_pending=N` / `OK resumed <session> seed_rejoin_pending=N` (pending count 1.65.0, read fresh; 1.93.0 trails the cluster time-at-margin aggregate after the count, read fresh, `--phi-adaptive` only, absent when not adapting); a session that is not a live stream answers `ERR unknown watch session <n>`. Event-log persistence (0.38.0): the event log is saved to `<data-dir>/events` as events are recorded and loaded back on startup, so sequence numbers continue across a restart instead of resetting to 1 and a `WATCH FROM <seq>` after a restart can still replay pre-restart events. See "WATCH backpressure: pausing a stream" and "Event-log persistence across restarts" below. |
| anything else | `ERR unknown command seed_rejoin_pending=N` (pending count 1.66.0, read fresh — like every ERR reply; 1.95.0 trails the cluster time-at-margin aggregate after the count on every ERR reply, read fresh, `--phi-adaptive` only, absent when not adapting, the `ERR gap` line already trailing it since 1.93.0; an empty command answers `ERR empty command seed_rejoin_pending=N`) |

## Shared secret

Start every node in a cluster with the same `--secret` (or
`--shared-secret`) value and each node tags every UDP message it sends
with HMAC-SHA256(secret, message), truncated to 8 bytes, and drops any
incoming datagram whose tag is missing or wrong. A node without a
secret sends untagged messages and accepts anything, exactly as
before, so existing single-cluster setups need no change.

```sh
./pulse-node --port 17101 --secret ward-alpha --data-dir /tmp/p1
./pulse-node --port 17102 --secret ward-alpha --seed 127.0.0.1:17101 --data-dir /tmp/p2
```

What it is and is not:

- It is a join gate against accidental cross-talk: two wards, or a
  test rig and a production cluster on the same LAN, cannot merge into
  one membership table. A node with a different secret is simply
  ignored — it never appears in `MEMBERS` — and a node with no secret
  is ignored by secret nodes the same way.
- It is not authentication, not encryption, and not replay protection.
  The secret is passed on the command line (visible in `ps`), the
  messages are still plaintext, the tag is only 8 bytes, and a
  captured datagram can be replayed while its content is still valid.
  Do not use it to keep an attacker out; use it to keep two friendly
  clusters apart. The `START` line reports `secret=on` when a secret
  is configured; the secret value itself is never logged.
- Mixed clusters do not merge, but not symmetrically: a plain node
  accepts anything, so it *hears* a secret node's tagged traffic and
  adds it to its table, then suspects and GCs it when no untagged
  reply ever comes. The secret node never acknowledges the plain node
  at all. The result in both directions is two separate clusters, not
  one working one.

## IPv6

Start a node with `--ipv6` and it runs entirely over IPv6: the UDP
socket binds `::` (v6-only), the default id is `[::1]:<port>`, seeds
are bracketed (`--seed '[::1]:17101'`), and the control plane listens
on `::1` (`pulse-ctl '[::1]:18401' MEMBERS`). `--bind HOST` pins the
bind address to a literal IP instead of the wildcard — `--bind ::1`
for v6 loopback, `--bind 127.0.0.1` for v4 loopback — and the bind
address decides the family and the default id host. IPv4 stays the
default: a node with neither flag behaves exactly as before.

```sh
./pulse-node --ipv6 --port 17101 --data-dir /tmp/p1
./pulse-node --ipv6 --port 17102 --seed '[::1]:17101' --data-dir /tmp/p2
```

What it is and is not:

- A node is one family or the other. There is no dual-stack mode: a
  v6 node sets `IPV6_V6ONLY` on both its sockets, so it neither
  receives nor sends IPv4 traffic. A v4 node and a v6 node therefore
  cannot merge — a seed of the other family is simply unanswerable,
  and goes SUSPECT, DEAD, then GC'd like any seed that never answers.
  (The V6ONLY flag on the *send* socket matters: without it Linux
  maps an IPv4 destination to `::ffff:a.b.c.d` and a v6 node can
  still reach a v4 peer, so the v4 side would hear the v6 node while
  the v6 side could never hear it back — a half-merge. The test
  suite caught that and the flag is set on both sockets.)
- Member ids are `host:port` with IPv6 hosts bracketed, so `[::1]:17101`
  is the id and `::1:17101` also parses (the port is after the last
  colon) but always formats back bracketed. The wire protocol is
  unchanged: gossip entries split `id:inc:state` from the right, so
  bracketed ids need no escaping.
- The control plane follows the node's family. A v6 node's control
  port is on `::1` only, same as the v4 one is on `127.0.0.1` only.
- A v6 node bound to `::` listens on all IPv6 interfaces, like the
  v4 node bound to `0.0.0.0` listens on all IPv4 interfaces. It
  still advertises `[::1]` by default — pass `--id` with a reachable
  address for a multi-host cluster, as with IPv4.

## Seed rejoin

A node sends `JOIN` to each `--seed` once at startup. If the seed is
down at that moment, the node would otherwise stay isolated forever:
it probes the seed, suspects it, marks it DEAD, garbage-collects it,
and the seed — once it comes up — has no reason to contact the node
at all. Two 1-node clusters, permanently.

So the node re-sends `JOIN` to each seed that is not currently
ALIVE in its membership table (logged as `REJOIN <id>` when the
seed had already been garbage-collected). The first retry fires on
the ~5 s tick, as before — then the retry backs off (0.56.0): each
consecutive unanswered re-JOIN doubles the wait — 10 s, 20 s —
up to a 30 s cap, jittered ±10% with the probe jitter, so a
permanently dead seed is probed less and less often instead of
every 5 s forever, while a seed that comes back is still re-joined
within 30 s at worst, and within ~5 s when the outage is fresh:
the backoff resets the moment the seed is ALIVE again, so the next
outage starts again at the base interval instead of resuming at
the cap. A failed re-JOIN send is retried once, immediately
(0.56.0): the send socket is `connect()`ed to the first seed, so
when that seed is down the kernel reports the ICMP
port-unreachable as `ECONNREFUSED` on the next `sendto`, and the
call fails even though the datagram would have gone out fine a
moment later — the error is consumed by the failed call, so the
immediate retry succeeds. Without the retry, a re-JOIN lost to
that stale error would leave the cluster unmerged until the next
retry, which the backoff may have pushed seconds away. The same
one-retry send covers the other two one-shot `JOIN`s (0.57.0):
the startup `JOIN` to each seed — the socket is already
`connect()`ed to the first seed when the loop runs, so when that
seed is down its ICMP is pending by the time the loop reaches
the second seed, and the second seed's `JOIN` would be lost to
the stale error (the first seed's own `JOIN` cannot fail that
way: no send has happened yet, so no ICMP is pending) — and a
peer-file reload's `JOIN` to each newly listed peer, where the
hazard is worse: the node has been running and sending for a
while, so with a dead first seed a stale error is pending about
half the time, and a lost reload `JOIN` would leave the new peer
to the rejoin retry, which the backoff may have pushed up to
30 s away. The retry is one shared send now, not three copies
of the pattern: a `JOIN` still goes out exactly once on the
happy path — the retry only runs when the first send failed —
and a lost probe or gossip message is still just a lost probe,
retried by the next round instead of a second syscall. When the
seed comes up it answers the `JOIN` with a
full-table SYNC, both sides learn about each other, and the
cluster merges. The seed is deliberately not re-added to the
table by the retry itself: it comes back through the normal path
(direct contact re-adds it), so a seed that never answers — wrong
secret, wrong family, genuinely dead — stays garbage-collected
instead of cycling back into the table. A seed that never comes
up costs one UDP datagram per retry interval and nothing else; a
seed of the other address family is skipped, and a seed that is
already ALIVE is never re-joined.

Every re-JOIN the retry sends is counted as `seed_rejoins` in
`METRICS` and `JSON` and as `pulse_seed_rejoin_total` in `PROMETHEUS`
(0.53.0) — one count per re-JOIN, whether the seed was SUSPECT/DEAD
in the table or already garbage-collected — and broken down per
seed as `seed_rejoins_by_seed` in `METRICS` and `JSON` and with a
`seed` label on the Prometheus counter (0.54.0), so an operator can
see which seed a node keeps rejoining. Each seed also carries the
wall-clock time of its most recent re-JOIN, as unix milliseconds
(0.55.0) — `seed_last_rejoin_ms_by_seed` in `METRICS`,
`"seed_last_rejoin_ms"` in the `JSON` metrics object, and a
labelled `pulse_seed_last_rejoin_ms` gauge in `PROMETHEUS` — so
an operator can tell when each seed was last retried, and whether
a climbing count is still firing or stopped when the cluster
merged; a seed that was never re-joined has no entry anywhere,
never a fabricated zero. Each seed also carries the delay the node
will wait before its next re-JOIN, in milliseconds (0.56.0) —
`seed_rejoin_backoff_ms_by_seed` in `METRICS`,
`"seed_rejoin_backoff_ms"` in the `JSON` metrics object, and a
labelled `pulse_seed_rejoin_backoff_ms` gauge in `PROMETHEUS` —
so an operator can tell a seed still at the 5 s base from one
whose retry has backed off to the 30 s cap, and a seed that came
back (0, no backoff pending) from one still being retried. A node
whose seeds were up at startup reports 0, exactly like a node
with no seeds at all. See "Seed-rejoin count" below.

```sh
# Terminal 1: start node 2 first — its seed is not up yet
./pulse-node --port 17102 --seed 127.0.0.1:17101 --data-dir /tmp/p2
# Terminal 2: start node 1 a few seconds later
./pulse-node --port 17101 --data-dir /tmp/p1
# Node 2 logs REJOIN, node 1 logs JOIN, both report alive=2.
```

## Seedless bootstrap

A `--seed` flag names one peer to join through, which makes the
seed special: it has to be up first (or the rejoin retry has to
wait for it), and every node's command line has to name it. A
`--peer-file` file replaces that with a plain list — one
`host:port` per line, blank lines and `#` comment lines ignored —
that every node in the cluster can share:

```
# ward cluster peers
127.0.0.1:17101
127.0.0.1:17102
127.0.0.1:17103
```

```sh
./pulse-node --port 17101 --peer-file peers --data-dir /tmp/p1
./pulse-node --port 17102 --peer-file peers --data-dir /tmp/p2
./pulse-node --port 17103 --peer-file peers --data-dir /tmp/p3
# All three converge on alive=3, in any start order, with no --seed.
```

Each entry behaves exactly like a `--seed` flag: the node sends it
a `JOIN` at startup, probes it, and re-sends `JOIN` while it is
not ALIVE — first on the ~5 s tick, then backing off to 30 s
(0.56.0) — so a peer that starts late still merges.
The file can list every member including the node itself — joining
yourself is harmless — and a node can combine `--seed` flags with a
peer file; both feed the same seed list (at most 16 entries total).
The node logs `PEERS <n> from <file>` at startup.

Two deliberate strictnesses. A malformed line is logged
(`peer file <file> line <n>: skipping bad peer '<line>'`) and
skipped, never fatal: a hand-edited file with one typo must not
stop the node from joining through its good peers. But a missing
or unreadable file is a clean startup error — the node prints
`cannot read peer file <file>: <reason>` and exits nonzero before
starting — because silently starting alone would hide a typo'd
path and leave the node isolated with no sign anything was wrong.
An empty file is not an error: a node with an empty peer file
starts alone, exactly like one with no seeds.

## Live peer-file reload

The peer file is the cluster's roster, and rosters change: a ward
device is added, one is retired, one is renumbered. Restarting a
node to pick up the new roster would drop it out of the cluster and
force a rejoin, so while a `--peer-file` is in use the node re-reads
the file on SIGHUP — `kill -HUP <pid>` — and merges the new list
into its seed list without restarting:

```sh
# Terminal 1: 3-node cluster from one shared peer file
./pulse-node --port 17101 --peer-file peers --data-dir /tmp/p1
# Edit peers: remove 127.0.0.1:17103, add 127.0.0.1:17104
kill -HUP $(pgrep -f 'pulse-node --port 17101')
# Node 1 logs PEERFILE ADD 127.0.0.1:17104 once node 4 starts, and
# PEERFILE KEEP 127.0.0.1:17103 (still ALIVE) for the removed peer.
```

A peer newly listed in the file gets exactly the `--seed` treatment:
it joins the seed list (so the seed-rejoin retry covers it while it
is down), is added to the membership table, and gets a `JOIN` at
once, so it merges as soon as it starts answering. That `JOIN`
goes through the same one-retry send as a re-JOIN (0.57.0): the
node has been running and sending for a while, so a stale ICMP
port-unreachable from a dead first seed can be pending on the
send socket and fail the first attempt even though the datagram
would go out fine a moment later — the immediate retry succeeds,
so the new peer is not left to the rejoin retry, which the
backoff may have pushed seconds away.

A peer removed from the file is dropped from the seed list — but
from the membership table only if it is currently unreachable. A
peer that is still ALIVE stays a member: the file says who to seed
from, the cluster says who is alive, and a file edit alone must
never evict a live peer. It stays in the table until the normal
failure path suspects, deads and GCs it, and it gets no more rejoin
retries in the meantime — but the node remembers it in a kept list,
so a later SIGHUP drops it the moment it stops answering instead of
forgetting it the moment the file edit lands. A peer that is SUSPECT,
DEAD, or absent from the table is force-removed at once, with a
tombstone so gossip cannot resurrect it, and the drop is logged as
`PEERFILE DROP <id>`; a kept peer is logged as `PEERFILE KEEP <id>
(still ALIVE)`. Every reload ends with a summary line,
`PEERFILE RELOAD <file> peers=<n> added=<a> dropped=<d> kept=<k>`,
where `kept` is how many removed-but-live peers are still held.

Three deliberate strictnesses. A peer also named with a `--seed`
flag is never added or dropped by a reload: the flag outranks the
file, so a flag peer stays a seed whatever the file says. Self is
never dropped: a node that removes its own line from the file stays
a member of its own cluster. And a reload that cannot read the file
— deleted, permissions, a typo'd edit — keeps the old list and logs
`PEERFILE reload <file>: cannot read: <reason>`, instead of dropping
the node to a solo start; bad lines are logged and skipped, exactly
as at startup. SIGHUP on a node with no `--peer-file` is a no-op:
the node keeps running, logs nothing, and never restarts — SIGHUP
never restarts a node, with or without a peer file.

The reload runs on the prober thread, on its next cycle (within one
probe interval): the SIGHUP handler itself only sets a flag, so no
file I/O happens inside a signal handler. The handler is installed
with `sigaction`, not `signal`: with this program's strict POSIX
feature macros, `signal` has System V semantics and the handler
would reset to the default after the first delivery, so the second
SIGHUP would kill the node.

The same reload is available over the control plane as `RELOAD`
(0.25.0): `./pulse-ctl 127.0.0.1:18401 RELOAD` re-reads the file from
the control thread and answers `OK peers=N added=A dropped=D kept=K
bad=B` — the same numbers as the `PEERFILE RELOAD` log line — so an
operator who cannot signal the process (a container, a supervised
service) can still trigger a reload. A node with no `--peer-file`
answers `ERR no peer file`, and an unreadable file answers `ERR
cannot read peer file <path>: <reason>` while the old list is kept.
SIGHUP and RELOAD run the same code, serialized on one lock, so the
two triggers can never interleave their seed-list edits and JOIN
sends.

And since 0.26.0 the node watches the file itself: once a second the
prober thread stats `--peer-file`, and when its mtime moved since
the last load or reload it re-runs the same merge — no signal, no
control-plane call, no restart. The reload logs `PEERFILE <file>
changed on disk, auto-reloading` first, then the usual `PEERFILE
RELOAD` summary and `ADD`/`DROP`/`KEEP` lines, so an auto-reload is
visible in the log exactly like a manual one. A SIGHUP or RELOAD
reload refreshes the watch's baseline, so a manual reload never
leaves the watch thinking the file changed and re-running the merge
right after. The check is wall-clock (once a second), so it is
unaffected by the adaptive probe interval, and it costs one `stat`
per second and nothing else while the file is untouched.

Three honest caveats. The watch sees the mtime, not the content: an
edit that preserves the mtime (say, `cp -p`) is invisible to it, and
SIGHUP or `RELOAD` is still the way to force a reload then. A kept
peer — removed from the file while still ALIVE — that dies afterwards
is only dropped at the next file change, when the merge re-examines
it: the watch cannot know a peer died without a file edit to
trigger on, so until the next edit the peer leaves the table the
slow way, through the normal suspect-to-dead-to-GC path. And a
deleted file is skipped quietly (a manual reload still reports it);
when the file reappears with a new mtime the watch picks it up on
the next check.

## Peer-file state in METRICS and JSON

A reload is logged, but an operator polling the cluster should not
have to scrape the log to answer "which roster is this node running
from, and when did it last pick it up?" — so since 0.28.0 the
peer-file state is exposed on the control plane, in both forms:

```sh
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... slow_peers=0 peer_file=peers last_reload=1795450000 last_mtime=1795449900 pf_peers=3 pf_added=1 pf_dropped=0 pf_kept=0 pf_bad=0

./pulse-ctl 127.0.0.1:18401 JSON
# {...,"peer_file":{"path":"peers","last_reload":1795450000,"last_mtime":1795449900,"peers":3,"added":1,"dropped":0,"kept":0,"bad":0}}
```

`peer_file` is the `--peer-file` path as given on the command line,
`last_reload` is the wall-clock time (unix seconds) of the last
successful load or reload, and `last_mtime` is the file's mtime
(unix seconds) at that load — so a `last_mtime` older than the
file's current mtime means the node has not picked up the latest
edit yet, and a `last_reload` that never advances after an edit
means the reloads are not reaching the node at all. The counts are
the same numbers as the `PEERFILE RELOAD` log line for that load:
`peers` listed in the file, `added` / `dropped` / `kept` from the
merge, `bad` lines skipped as malformed. The initial load at
startup counts as the first reload, with `added` the peers the file
contributed to the seed list, so the fields are populated from the
moment the node starts — there is no "no reload yet" state to
special-case. A reload that cannot read the file leaves the state
at the last successful load instead of blanking it, so the numbers
always describe a roster the node actually holds; the failure is
still in the log (`PEERFILE reload ... cannot read`).

Each member in `JSON` also carries a `source` field — `seed`,
`peer-file`, `discovered`, or `self` — the same provenance `PEERS`
reports, so a peer-file peer is distinguishable from a discovered
one in the machine-readable view too, including a kept peer
(removed from the file but still ALIVE), which still reports
`peer-file` until a later reload drops it.

A node without `--peer-file` reports `-` for every peer-file field
in `METRICS` and `"peer_file":null` in `JSON`; the per-member
`source` still works there, since seeds and gossip exist without a
file. One honest caveat: the `METRICS` line is space-separated, so
a peer-file path containing a space breaks its field parsing —
`JSON` is the machine-readable form, and its path is escaped.

## Prometheus exposition format (`PROMETHEUS`)

`METRICS` is one line a human can read and `JSON` is one object a
program can parse, but neither is what a monitoring stack scrapes:
Prometheus wants `# HELP` / `# TYPE` lines and `name value` pairs,
with counters for things that only grow and gauges for current
state. Since 0.35.0 the control plane answers that directly:

```sh
./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# # HELP pulse_members_alive Members currently ALIVE.
# # TYPE pulse_members_alive gauge
# pulse_members_alive 2
# # HELP pulse_suspected_total ALIVE to SUSPECT transitions seen.
# # TYPE pulse_suspected_total counter
# pulse_suspected_total 1
# # HELP pulse_detect_latency_ms Detection latency in ms, last direct contact to SUSPECT.
# # TYPE pulse_detect_latency_ms histogram
# pulse_detect_latency_ms_bucket{le="100"} 0
# pulse_detect_latency_ms_bucket{le="250"} 1
# pulse_detect_latency_ms_bucket{le="500"} 1
# pulse_detect_latency_ms_bucket{le="1000"} 1
# pulse_detect_latency_ms_bucket{le="+Inf"} 1
# pulse_detect_latency_ms_sum 203
# pulse_detect_latency_ms_count 1
# pulse_member_info{member="127.0.0.1:17101",state="ALIVE",source="self"} 1
# pulse_member_info{member="127.0.0.1:17102",state="ALIVE",source="peer-file"} 1
# pulse_member_rtt_ms{member="127.0.0.1:17102"} 1
# pulse_member_rtt_mean_ms{member="127.0.0.1:17102"} 0
# pulse_member_rtt_max_ms{member="127.0.0.1:17102"} 1
# pulse_peer_file_peers 3
# END
```

The mapping from `METRICS` / `JSON` is one-to-one, so nothing new
is measured — it is the same values in a scrapable shape. The
lifetime totals are counters (`_total`): suspected, dead, refutes,
joins, adaptive fast cycles, suspect refuted, watch sessions, and
the watch delivery / drop counts. Current state is gauges:
membership counts, slow peers, uptime, current watch subscribers,
and current paused watch streams (`pulse_watch_paused`, 0.37.0).
The three latency groups are `mean` / `max` / `samples` gauges;
mean and max are 0 with no samples, because Prometheus has no null
— the `samples` gauge is what says whether the mean is real, the
same way `JSON` uses `null`. The detection latency also rides as
a real histogram: the same five buckets `METRICS` reports as
`hist` (<100, 100–249, 250–499, 500–999, ≥1000 ms), cumulative,
with `_sum` and `_count`, so a scraper can compute quantiles
instead of trusting the mean; since 1.25.0 the SUSPECT -> DEAD
duration rides the same way (`pulse_suspect_to_dead_ms`
histogram, same bounds, `_sum` and `_count`), and since 1.26.0
the refute latency rides the same way
(`pulse_refute_latency_ms` histogram, same bounds, `_sum` and
`_count`). Each member is one
`pulse_member_info` gauge (always 1), labelled by member, state
and source — the Prometheus way of exposing per-member state
without a separate metric per peer — and the peer-file gauges
carry the last load's counts and times, emitted only when the node
runs with `--peer-file`. Since 0.82.0 the reply is built in a
buffer that grows as needed, so a full 64-member table renders
completely: the old 64 KB fixed buffer overflowed at 64
fully-instrumented members — every per-member family emitting
every line is over 200 KB — and the handler then sent nothing at
all, not even `END`, because a truncated piece failed and the
handler bailed.

Probe RTT per member (0.40.0): the last and mean direct-probe
round-trip time `JSON` already reports as `rtt_ms` /
`rtt_mean_ms` ride as `pulse_member_rtt_ms{member="<id>"}` and
`pulse_member_rtt_mean_ms{member="<id>"}` gauges, one line per
member that has answered a probe, so a scraper can alert on a
slow peer without polling `JSON` — the same threshold logic as
the slow-peer warning, but as a number instead of a boolean.
Self has no line — it never probes itself — and neither does a
peer never heard from: an absent series is how Prometheus says
"not applicable", the same as the peer-file gauges. A value of 0
is a real sub-millisecond probe, not a missing one. A member
that goes DEAD keeps its last RTT, the same as `JSON`, so the
gauge is the last-known RTT, not a live one, for a dead member.

Phi per member (0.42.0): the phi failure-detector value `JSON`
already reports as `phi` rides as
`pulse_member_phi{member="<id>"}` — one line per member that has
a phi, under the same rule as `JSON`: phi mode on, not self,
heartbeat history with at least two intervals — two decimals
like `JSON`, so a scraper can alert on a rising phi well before
the threshold suspicion fires, instead of only after the peer
is already SUSPECT. A node without `--phi-accrual` emits no
`pulse_member_phi` line at all, and a peer never heard from has
none either: an absent series is how Prometheus says "not
applicable", the same as the RTT gauges. A member that goes DEAD
keeps its last heartbeat, so its phi keeps growing until GC, the
same as `JSON` reports it — the gauge is the last-known phi, not
a live one, for a dead member.

Phi suspicion threshold (0.43.0): the threshold the per-member phi
is judged against rides as a `pulse_phi_threshold` gauge — the
`--phi-threshold` the node started with, 8.0 by default, two
decimals like the phi gauges — so a scraper can alert on a rising
phi against the threshold that actually fires the suspicion,
instead of hard-coding 8.0 and silently disagreeing with a node
started with `--phi-threshold 5.5`. It is emitted always, like
the other config gauges (`pulse_gossip_digest_size`,
`pulse_watch_event_log_cap`): the threshold is the node's
configured value whether or not `--phi-accrual` is on, so a
scraper watching a fixed-timeout node still sees the threshold
its phi mode would use.

Per-member phi in METRICS (0.44.0): the phi failure-detector
value `JSON` reports as `phi` per member and `PROMETHEUS` rides
as a `pulse_member_phi` gauge now also rides in the text
protocol — one `PHI <id> <value>` line after the `METRICS` line
for each member that has a phi, under the same rule as the other
two: phi mode on, not self, heartbeat history with at least two
intervals — two decimals like `JSON`, the live phi at reply
time, so it rises as a peer goes quiet. That completes the phi
trio: an operator polling the text protocol can watch a peer's
phi rise without parsing `JSON` or scraping Prometheus, and a
`pulse-ctl` one-liner shows the same number the other two views
show. A node without `--phi-accrual` emits no `PHI` line at all,
and a peer never heard from has none either; a member that goes
DEAD keeps its last-known phi until GC, the same as `JSON`
reports it. The lines ride after the `METRICS` line and before
the usual `END` trailer, so a parser that reads only the first
line sees exactly the `METRICS` line it always saw.

Phi suspicion threshold in METRICS (0.45.0): the threshold the
per-member phi is judged against now also rides on the
`METRICS` line itself — `phi_threshold=<N.NN>` at the end of the
line, after `gossip_digest_size` — the `--phi-threshold` the
node started with, 8.0 by default, two decimals like the
`pulse_phi_threshold` gauge. It is emitted always, like the
other config gauges, whether or not `--phi-accrual` is on, so a
text-protocol consumer can judge a rising `PHI` line against
the threshold that actually fires the suspicion instead of
hard-coding 8.0 — and a `pulse-ctl` one-liner shows the same
number `PROMETHEUS` reports, with no scraping at all.

Phi suspicion threshold in JSON (0.46.0): the same threshold
now also rides in `JSON` as a top-level `"phi_threshold":N.NN`
number, after `"gossip_digest_size"` — the `--phi-threshold`
the node started with, 8.0 by default, two decimals like the
other two views. It is emitted always, like the other config
fields, whether or not `--phi-accrual` is on, so a JSON
consumer polling cluster state can judge a rising per-member
`"phi"` against the threshold that actually fires the
suspicion instead of hard-coding 8.0 — and a `pulse-ctl`
one-liner shows the same number `METRICS` and `PROMETHEUS`
report, with no text parsing or scraping at all.

Phi history in JSON (0.47.0): the live per-member `"phi"` says
how suspicious a peer is right now, but not how it got there —
was it a slow climb over a second, or a sudden jump? Each member
in `JSON` now also carries `"phi_history"`: the last 16 phi
values sampled for that peer, as `[[age_ms, phi], ...]` pairs
oldest first — `age_ms` is the ms since this node started, `phi`
to two decimals like the live value — so a JSON consumer can see
the suspicion evolve: near 0 while the peer answers, climbing
past the `"phi_threshold"` as it goes quiet, frozen at the value
it reached when the peer went DEAD. The samples are taken once
per probe cycle (~100 ms by default, so 16 samples cover ~1.6 s),
for ALIVE and SUSPECT peers only: a DEAD peer's history is frozen
at suspicion, since its phi no longer changes, and sampling it
would only push the interesting rise out of the bounded ring.
The field follows the same rule as `"phi"` itself: `null` when
phi-accrual is off, for self, or for a peer with no heartbeat
history, and `[]` when the peer has history but no probe cycle
has sampled it yet. Polling `JSON` never moves the history it
reads — the samples come from the prober thread, not from a
control-plane read — and the full time series stays in `JSON`: a
history is a time series, and a gauge is a point in time. Since
0.51.0 `PROMETHEUS` also carries the history as summary gauges —
latest, max and sample count per member — so a scraper can alert
on the shape of the rise without polling `JSON`; see "Phi history
in PROMETHEUS" below.

Phi history in PROMETHEUS (0.51.0): the live phi gauge says how
suspicious a peer is right now, but a peer that climbed to 7.9
and fell back looks the same as one that never climbed at all —
the history is what tells them apart, and a scraper should not
have to poll `JSON` to see it. Each member that has a phi now
also carries three gauges over its last 16 sampled values:
`pulse_member_phi_history_latest{member="<id>"}` is the most
recent probe-cycle sample (not the live value recomputed at
scrape time, so it agrees with the last entry of `JSON`'s
`phi_history`), `pulse_member_phi_history_max{member="<id>"}`
is the largest sample in the window, and
`pulse_member_phi_history_samples{member="<id>"}` is how many
of the 16 slots are filled — the samples gauge says whether the
latest and max are real, the same convention as the latency
groups' `samples` gauges. The rule is the same as the live phi
gauge: phi mode on, not self, heartbeat history with at least
two intervals, and at least one sample taken — a peer with
history but no sample yet has no lines, and a node without
`--phi-accrual` emits none at all. A member that goes DEAD keeps
its frozen history gauges until GC, like the live phi gauge, so
a scraper can still see how far phi climbed at suspicion after
the peer is gone. The full time series — every sample with its
age — stays in `JSON` only: three gauges summarise a history,
they do not replace it.

Phi history histogram in PROMETHEUS (0.52.0): the latest and max
gauges say where a peer's phi is now and how far it climbed, but
not how it spent its window — a peer that sat near 0 with one
spike to 7.9 looks the same as one that climbed steadily past 4.
The same 16 sampled values now also ride as a real histogram per
member, `pulse_member_phi_history`: cumulative buckets at
`le="0.5"`, `"1"`, `"2"`, `"4"`, `"8"` and `"+Inf"`, plus
`pulse_member_phi_history_sum{member="<id>"}` (the sum of the
sampled values, two decimals like the gauges) and
`pulse_member_phi_history_count{member="<id>"}` (how many of the
16 slots are filled — always equal to the `+Inf` bucket and to
the `pulse_member_phi_history_samples` gauge for the same
member). The buckets split the climb a peer makes as it goes
quiet: under 0.5 while it answers, past 1 and 2 as suspicion
builds, past 4 as it nears the threshold, and the 8.0 bucket is
the threshold itself — a sample exactly at a bound lands in that
bucket, like the detection-latency and probe-RTT histograms. The
rule is the same as the history gauges: phi mode on, not self,
heartbeat history with at least two intervals, and at least one
sample taken — a peer with history but no sample yet has no
lines, and a node without `--phi-accrual` emits none at all. A
member that goes DEAD keeps its frozen histogram until GC, like
its gauges, so the shape of the rise at suspicion stays visible
after the peer is gone.

Phi history in METRICS (0.86.0): the latest and max gauges say
where a peer's phi is now and how far it climbed, but a
text-protocol consumer polling `METRICS` could not see them at
all — only the live `PHI` line rode there. The same 16 sampled
values now also ride as one `PHIHIST <id> <latest> <max>
<samples>` line per member with at least one sample, after the
`PHI` lines — the latest is the most recent probe-cycle sample
(not the live value recomputed at reply time, so it agrees with
the last entry of `JSON`'s `phi_history`), the max is the
largest sample in the window, and the samples count says how
many of the 16 slots are filled, two decimals like `JSON` and
`PROMETHEUS`. The rule is the same as the history gauges: phi
mode on, not self, heartbeat history with at least two
intervals, and at least one sample taken — a peer with history
but no sample yet has no line, and a node without
`--phi-accrual` emits none at all. A member that goes DEAD keeps
its frozen history line until GC, like its `PHI` line, so the
shape of the rise at suspicion stays visible after the peer is
gone. The full time series — every sample with its age — stays
in `JSON` only: three numbers summarise a history, they do not
replace it.

Probe RTT histogram (0.48.0): the same five-bucket shape as the
detection-latency histogram, but over answered direct probes —
`pulse_probe_rtt_ms` as a real histogram with cumulative buckets
at `le="1"`, `"5"`, `"10"`, `"50"` and `"+Inf"`, plus `_sum` and
`_count`, and `pulse_probe_rtt_ms_mean` / `max` / `samples` as
gauges alongside it. The buckets are <1, 1–4, 5–9, 10–49, ≥50 ms
(the loopback case is nearly all bucket 0), a sample exactly at a
bound lands in the higher bucket like the detection histogram, and
the gauges are 0 with no samples yet — a mean of 0 with 0 samples
means "no probe answered", the same convention as the other
latency groups. A scraper can compute RTT quantiles from the
histogram instead of trusting the mean, and can alert on the tail
— a peer that usually answers in under a millisecond but
sometimes takes 60 ms — before the peer is ever suspected.

Two honest caveats. This is the exposition *format*, not an HTTP
endpoint: the control plane is a line-based TCP protocol, so the
reply ends with the usual `END` trailer, which a Prometheus
scraper would not understand — scrape it with `pulse-ctl`, or
point a scraper at a tiny exporter that forwards the command and
strips the trailer. And the uptime gauge is seconds since this
node started, not since the process was built: a restarted node
resets it, which is exactly what an uptime gauge should do.

## Peer provenance

A membership table answers "who is in the cluster", but not "how did
this node hear about them" — and when a cluster is misbehaving that is
the first question an operator asks: is that peer here because the
roster says so, because a `--seed` flag named it, or because gossip
spread it from somewhere else? The control plane's `PEERS` command
(0.27.0) answers it, one line per member:

```sh
./pulse-ctl 127.0.0.1:18401 PEERS
# PEER 127.0.0.1:17101 1 ALIVE - self
# PEER 127.0.0.1:17102 1 ALIVE 12 peer-file
# PEER 127.0.0.1:17103 1 ALIVE 8 discovered
```

Each line carries the member id, its incarnation, its state, the ms
since this node last heard directly from it, and its source. The
last-seen is `-` for self — it never probes itself, so its stored
time is just startup — and for a peer never heard from, a seed that
never answered: no contact, no number. For a live peer it is the gap
since the last PING, ACK, gossip, or JOIN from that peer, so a peer
whose last-seen keeps climbing toward the ack timeout is a peer about
to be suspected, and the number is a local measurement — it is never
gossiped, and it says nothing about what any other node last saw.

The source is where *this* node got the peer from, and a `--seed`
flag outranks the file, exactly as the reload does: a peer named with
both reports as `seed`. A peer removed from the file but kept because
it was still ALIVE still reports as `peer-file` — the file is where
it came from, even though the file no longer lists it — until a later
reload drops it, and then it is gone from the table entirely. A peer
restored from `<data-dir>/members` after a restart reports as
`discovered`: persistence remembers that the peer existed, not how
the node first heard of it, and the peer is re-probed from scratch
either way.

One honest caveat. The source is this node's view, not the cluster's:
a peer that is `peer-file` here may be `discovered` on a node whose
file never listed it, and a peer that is `seed` here may be `peer-file`
on a node that seeds from the roster. That is the point — `PEERS`
shows why *this* node knows each member, so a roster typo, a stale
seed flag, or a peer that only gossip ever mentioned can be told
apart at a glance.

## Control-plane event stream (`WATCH`)

Polling `MEMBERS` or `JSON` once a second tells an operator what the
cluster looks like, but not what just changed — and a failure that
comes and goes between two polls is invisible entirely. Since 0.29.0
the control plane streams membership events instead: one long-lived
TCP connection that pushes an `EVENT` line for every transition as
it happens, so a dashboard, an alerter, or a ward gateway can watch
the cluster live instead of polling it.

```sh
./pulse-ctl 127.0.0.1:18401 WATCH
# OK watching seed_rejoin_pending=0
# SNAPSHOT 127.0.0.1:17101 1 ALIVE - self
# SNAPSHOT 127.0.0.1:17102 1 ALIVE 12 peer-file
# END seed_rejoin_pending=0
# EVENT 1 JOINED 127.0.0.1:17102 1 1795450000
# EVENT 2 SUSPECTED 127.0.0.1:17103 1 1795450001
# EVENT 3 DEAD 127.0.0.1:17103 1 1795450002
# ... the connection stays open until the client closes it
```

The stream starts with a snapshot, not with history: `OK watching seed_rejoin_pending=N` (1.62.0),
then one `SNAPSHOT` line per member in the `PEERS` shape (id,
incarnation, state, ms since last direct contact, source), then
`END seed_rejoin_pending=N` (1.69.0, read fresh at the close). A late subscriber therefore sees the cluster as it is the
moment it connects, without having to ask `MEMBERS` first — and
without replaying everything that happened before it arrived. The
events after the snapshot are the changes:

| Event | Meaning |
| ----- | ------- |
| `JOINED` | A peer appeared in the table — first direct contact, a gossip entry about a peer never seen, or a peer added by a peer-file reload. |
| `SUSPECTED` | A peer went ALIVE to SUSPECT — this node stopped hearing from it, or gossip said so. |
| `DEAD` | A peer went SUSPECT to DEAD — its suspect window ran out, or gossip said so. |
| `REVIVED` | A SUSPECT or DEAD peer came back ALIVE — it answered again. A DEAD peer coming back is a restart, not a refutation, but it is still a revival to a watcher. |
| `DROPPED` | A peer left the table — garbage-collected after its retention expired, force-removed by `LEAVE`, or dropped by a peer-file reload. |
| `REFUTED` | This node heard gossip calling itself SUSPECT or DEAD and bumped its incarnation to refute it. |

Each `EVENT` line carries a sequence number (1-based, monotonic for
the node's life), the member id, its incarnation at the event, and
the wall-clock time in unix seconds. A client that sees a jump in
the sequence numbers knows it missed events. An event may also
carry trailing fields, in this order: a phi-mode SUSPECTED carries
` phi=<value>` (see "Phi threshold crossing in the event log"), an
event whose member was heard from carries
` last_seen_ms=<ms>` (see "Last-contact age in the event log"),
and an event whose member was probed carries
` probes_sent=<n> probes_answered=<n>` (see "Probe counts in the
event log") — all frozen at the event, so a replay shows the values
as they were when the transition happened, not as they are now.

A watcher that only cares about some of the cluster can narrow the
stream instead of filtering client-side (0.30.0): `WATCH` takes an
optional type list, an id list, or both, in any order —

```sh
./pulse-ctl 127.0.0.1:18401 WATCH JOINED,DEAD 127.0.0.1:17102
# OK watching seed_rejoin_pending=0
# SNAPSHOT 127.0.0.1:17102 1 ALIVE 12 peer-file
# END seed_rejoin_pending=0
# EVENT 4 JOINED 127.0.0.1:17102 1 1795450003
# EVENT 9 DEAD 127.0.0.1:17102 1 1795450008
```

A token with a `:` is a peer-id list (comma-separated `host:port`,
IPv6 bracketed); a token without one is an event-type list
(comma-separated `EVENT` words). The filter is applied server-side
before sending, so a filtered-out event never crosses the wire —
and the snapshot is narrowed by the id list too, so a watcher
subscribed to one peer sees only that peer (a type filter does not
narrow the snapshot, which has no event type). A filtered-out event
still consumes its sequence number, so a filtered stream's numbers
jump by design: a jump means filtered-out events, not lost ones,
and only an `ERR gap` line means the client fell behind. A bad
filter is refused up front — `WATCH BOGUS` answers `ERR invalid
watch filter unknown event type BOGUS` and the connection closes —
instead of opening a stream that silently drops everything.

A watcher that only cares about trouble can filter by the member
state instead of the event type (0.39.0): `WATCH STATE
SUSPECT,DEAD` carries only the events that leave their member
SUSPECT or DEAD, so a pager or an alerter never sees joins or
revivals at all —

```sh
./pulse-ctl 127.0.0.1:18401 WATCH STATE SUSPECT,DEAD
# OK watching seed_rejoin_pending=0
# END seed_rejoin_pending=0
# EVENT 4 SUSPECTED 127.0.0.1:17103 1 1795450018
# EVENT 5 DEAD 127.0.0.1:17103 1 1795450019
```

Each event type lands on exactly one state: JOINED, REVIVED and
REFUTED land on ALIVE, SUSPECTED on SUSPECT, DEAD on DEAD. That is
why a state filter and a type filter are not the same subscription:
`WATCH DEAD` and `WATCH STATE DEAD` carry the same events, but
`WATCH STATE ALIVE` carries JOINED *and* REVIVED *and* REFUTED —
every event that leaves a member alive — where a type list would
have to name all three. DROPPED lands on no state at all: the
member left the table, so there is no state to match, and a state
filter never carries it — a watcher that wants removals subscribes
to the DROPPED type instead. The state filter narrows the snapshot
too, by the member's current state, so the stream above opens with
no `SNAPSHOT` lines on an all-ALIVE cluster, and `WATCH STATE DEAD`
opened after a kill snapshots only the dead member. It composes
with the type/id filters and `FROM`, in any order (`WATCH STATE
DEAD FROM 5`, `WATCH JOINED,DEAD STATE SUSPECT,DEAD`), and the
filter applies to replayed events exactly as to live ones. A bad
state is refused up front — `WATCH STATE BOGUS` answers `ERR
invalid watch filter unknown member state BOGUS`, `WATCH STATE`
with no list answers `ERR invalid watch filter STATE requires a
state list`, and a second `STATE` answers `ERR invalid watch
filter duplicate STATE` — and the connection closes.

A watcher that disconnects and reconnects can also resume instead
of starting from now (0.31.0): `WATCH FROM <seq>` replays the
buffered events from that sequence number, in order, after the
snapshot and `END` and before live events —

```sh
./pulse-ctl 127.0.0.1:18401 WATCH FROM 4
# OK watching seed_rejoin_pending=0
# SNAPSHOT 127.0.0.1:17101 1 ALIVE - self
# SNAPSHOT 127.0.0.1:17102 1 ALIVE 12 peer-file
# END seed_rejoin_pending=0
# EVENT 4 JOINED 127.0.0.1:17102 1 1795450003
# EVENT 9 DEAD 127.0.0.1:17102 1 1795450008
# ... live events continue after the replay
```

The snapshot still goes first: it is the current table, the replay
is the transitions the client missed, and a client dedupes by
sequence number when an event appears in both (an event that lands
between the snapshot and the replay is in both, exactly as with the
plain live stream). `FROM 0` replays from the oldest buffered
event — the whole ring — and a `FROM` past the latest sequence
starts live, with nothing to replay yet: the next event to be
recorded is the first one the client sees. `FROM` composes with
the type/id filters, in any order (`WATCH FROM 5 JOINED,DEAD`,
`WATCH JOINED,DEAD FROM 5`), and the filter applies to replayed
events exactly as to live ones — a filtered-out replayed event
still consumes its sequence number, so the replayed numbers jump
by design.

The ring only holds the last `--event-log-cap` events (128 by
default), so a resume point older than that has been evicted:
instead of dropping the connection, the stream signals the loss
and replays from the oldest event it still holds —

```sh
./pulse-ctl 127.0.0.1:18401 WATCH FROM 2
# OK watching seed_rejoin_pending=0
# SNAPSHOT 127.0.0.1:17101 1 ALIVE - self
# END seed_rejoin_pending=0
# GAP 2 7 seed_rejoin_pending=0
# EVENT 7 JOINED 127.0.0.1:17102 1 1795450010
# ... the replay continues from seq 7, then live events
```

`GAP <requested> <oldest> seed_rejoin_pending=<n>` says the
requested seq is gone and the replay starts at `<oldest>`
instead, and since 1.64.0 trails the pending seed-retry count
read fresh at GAP time — the header (1.62.0) / heartbeat
(1.63.0) count on the line that tells a reconnecting watcher
how much it lost, so it learns whether any seed is still
unreachable without waiting for a heartbeat or polling (same
gate as 1.59.0, 0 always present; the first-wait GAP carries
it too). Since 1.92.0 it also trails the cluster
time-at-margin aggregate after the count, read fresh at GAP
time, `--phi-adaptive` only (absent when not adapting), so
the same line says how much of the cluster is judged at its
margin while the watcher catches up; the stream stays open,
unlike
a consumer that falls behind mid-stream, which still gets
`ERR gap: events lost, reconnect` and must reconnect. A bad `FROM`
is refused up front — `WATCH FROM` answers `ERR invalid watch
filter FROM requires a sequence number`, `WATCH FROM xyz` answers
`ERR invalid watch filter invalid FROM seq xyz`, and a second
`FROM` answers `ERR invalid watch filter duplicate FROM` — and
the connection closes.

A quiet cluster is a problem for a watcher: a stream that sends
nothing for minutes looks exactly like a connection that died
silently — a half-open TCP connection, a crashed gateway, a
firewall that dropped the state — and the client has no way to
tell the two apart. So since 0.32.0 a stream that has sent nothing
for 5 s sends a heartbeat of its own —

```sh
./pulse-ctl 127.0.0.1:18401 WATCH
# OK watching seed_rejoin_pending=0
# SNAPSHOT 127.0.0.1:17101 1 ALIVE - self
# END seed_rejoin_pending=0
# HEARTBEAT 1795450010 seed_rejoin_pending=0
# HEARTBEAT 1795450015 seed_rejoin_pending=0
# EVENT 4 JOINED 127.0.0.1:17102 1 1795450018
```

`HEARTBEAT <unix-seconds> seed_rejoin_pending=<n>` carries the
current wall-clock time and, since 1.63.0, the pending
seed-retry count read fresh at heartbeat time — unlike the
header count (1.62.0), a connect-time snapshot — so a watcher
already connected learns a seed became unreachable or healed
without reconnecting or polling (same gate as 1.59.0, 0 always
present; paused streams send the same line). Since 1.92.0 it
also trails the cluster time-at-margin aggregate after the
count, read fresh at heartbeat time, `--phi-adaptive` only
(absent when not adapting), so an idle watcher sees the
cluster drift to or away from its margin between events. It
carries no
sequence number: it is not an event, it does not consume one,
and it is sent regardless of the type/id filter — a watcher
subscribed to one peer still hears the stream itself is alive.
Any line sent — `EVENT`, `GAP`, or `HEARTBEAT` — resets the 5 s
clock, so a busy cluster never sees a heartbeat at all, and a
client that only understands `EVENT` lines ignores anything else,
so the heartbeat is safe to add to an existing watcher.

Three honest caveats. The event log is a bounded ring (the last
`--event-log-cap` events, 128 by default): a consumer that falls
more than a ring behind — a client that stops reading for a long
time — gets `ERR gap: events lost, reconnect` and the connection
closes, instead of the node buffering unboundedly for it; the
client reconnects and re-reads the snapshot.
The snapshot is taken just after the latest sequence number is read,
so no event is ever lost between the two — but an event that lands
in that tiny window may appear both in the snapshot and in the
stream, and a client dedupes by sequence number. And the log only
holds what this node recorded: members restored from
`<data-dir>/members` are pre-existing state, not events, so a
`WATCH` opened after a restart sees them in the snapshot and never
as `JOINED` lines — same for seed and peer-file entries that were
already in the table before the stream opened (a peer-file peer
that was dead before it ever answered comes back as `REVIVED`, not
`JOINED`). Since 0.38.0 the events themselves survive a restart
(see "Event-log persistence across restarts"), so a replay after a
restart can still reach events recorded before it — only the ring's
bound still applies.

`WATCH` runs on its own thread, so the rest of the control plane
keeps answering while a client watches — `MEMBERS`, `STATUS`,
`LEAVE` and the rest are unaffected by an open stream. `pulse-ctl`
already prints until the server closes the connection, so it streams
a `WATCH` until interrupted (Ctrl-C); with its stdout to a file,
run it under `stdbuf -o0` or the lines sit in the buffer. Like the
rest of the control plane, `WATCH` has no authentication — it is a
local debugging and operations interface, not a public API.

## Snapshot counters

Since 1.15.0 each `SNAPSHOT` line also carries the member's live
counters as trailing `key=value` fields after the source, in the
same names and order the `EVENT` log freezes them in:
`probes_sent`/`probes_answered` (only for a member this node has
probed), `flaps_10m`/`flap_count` (only after a completed flap
cycle), `traffic_sent`/`traffic_recv` totals (only after any
datagram), the four `indirect_*` counts and the three `relay_*`
counts (each group only when any of it is nonzero), and
`seed_rejoins` (only for a seed this node has re-joined, read off
the same metrics ledger as `seed_rejoins_by_seed`; since 1.47.0
its live consecutive unanswered streak rides right after it as
`seed_rejoin_failures`, 0 while the seed is ALIVE, and since
1.48.0 its live jittered wait before the next re-JOIN rides
right after that as `seed_rejoin_backoff_ms`, also 0 while
the seed is ALIVE, and since 1.49.0 the wall-clock unix-ms
time of its most recent re-JOIN rides right after that as
`seed_last_rejoin_ms`, kept while the seed is ALIVE).
Since 1.16.0
the RTT and detection-latency values ride too, in their
EVENT-log positions: `rtt_mean_ms` after the probe counts,
`rtt_hist=[a,b,c,d,e]` and `rtt_ms`/`rtt_max_ms` after the
traffic totals (all only after an answered probe — a real
sub-millisecond answer reads `rtt_ms=0`, which is a measurement,
not a fabricated zero), then `detect_ms` and `suspect_dead_ms`
followed by `detect_mean_ms`/`detect_max_ms`/`detect_samples`
and `suspect_dead_mean_ms`/`suspect_dead_max_ms`/
`suspect_dead_samples`. The detect group rides only after a
locally measured suspicion and the suspect-dead group only
after a locally swept death, independently, like the EVENT
log's: a peer suspected but not yet swept dead carries detect
fields and no suspect-dead fields, and a gossip-suspected peer
swept dead here carries the reverse. Since 1.17.0 the live
failure-detector values ride too, in their EVENT-log positions:
`phi=<value>` (two decimals) before the probe counts, only in
phi-accrual mode for a member with enough heartbeat history —
the same gate `JSON`/`MEMBERS` use, but the live value at stream
open, where an `EVENT` line's `phi` is the frozen threshold
crossing — and `probe_rate=<value>` (two decimals) after the
probe counts, only once a probe is in the recent window (the
`JSON` gate; a DEAD member keeps its frozen window rate, `0.00`
included, even when its lifetime probe counts have been reset).
Since 1.18.0 the per-kind traffic breakdown rides too, in its
EVENT-log position after the suspect-dead aggregates:
`traffic_sent_kinds=[a,b,c,d,e,f]` and
`traffic_recv_kinds=[a,b,c,d,e,f]`, six counts each in
PING/ACK/PING_REQ/JOIN/GOSSIP/SYNC order, summing to the
`traffic_sent`/`traffic_recv` totals earlier on the line, only
after any datagram — a kind never exchanged reads a real 0
inside the array, like the EVENT log, while a member with no
traffic carries neither group. A watcher can now tell a peer
that only ever gets PINGs from one exchanging GOSSIP/SYNC
without a second poll. Since 1.19.0 the suspicion age and the
sampled-history summaries ride too, in their EVENT-log
positions: `suspect_ms=<ms>` after `probe_rate`, only while
the member is SUSPECT — the live age `JSON` reports as
`suspect_ms` and `METRICS` as a `SUSPECT` line, where an
`EVENT` line's `suspect_ms` is the refute latency frozen at a
`REVIVED` — `probe_rate_hist=<latest> <min> <samples>` after
`rtt_hist`, only after a probe cycle sampled the rate (a DEAD
member keeps its frozen history, and the field rides even
with no `rtt_hist` before it when no probe ever answered),
and `phi_hist=<latest> <max> <samples>` after the
suspect-dead aggregates, under the same phi gate as `phi`
plus at least one sample. The extremes point the way each
signal fails: the rate's minimum, phi's maximum. Since
1.20.0 the last-gossip age rides too, in its EVENT-log
position: `last_gossip_ms=<ms>` after `probe_rate_hist`,
only for a member this node has heard gossiping from — the
live age `JSON` reports as `last_gossip_ms`, `METRICS` as a
`LASTGOSSIP` line and `PROMETHEUS` as
`pulse_member_last_gossip_ms`, where an `EVENT` line's field
is the age frozen at the event. A peer answering probes but
gone quiet on gossip now shows that split on the snapshot
itself: fresh last-seen, stale `last_gossip_ms`. Since
1.21.0 the member's annotations ride too, in their EVENT-log
position: `meta=<k=v,k=v>` after the per-kind traffic and
before the indirect counters, only for a member carrying at
least one annotation — the same pairs `JSON` reports as the
`meta` object, `MEMBERS` as its last field, and an `EVENT`
line freezes as `meta=`. This is the one snapshot field self
does carry: its own annotations are real data about the
member, not a counter it never measured, so a watcher learns
which member is the worker in which zone (self included)
without a second `MEMBERS`/`JSON` poll. A member with no
annotations carries no `meta=` field, never a fabricated
empty one, and a DEAD member keeps its annotations on the
snapshot until GC. Since 1.22.0 the full sampled phi history
rides too, in its EVENT-log position:
`phi_hist_list=[[age_ms,phi],...]` after the per-kind traffic
and before the metadata — every pair, oldest first, `age_ms`
since node start, the pairs `JSON` reports as `phi_history`
and an `EVENT` line freezes as `phi_hist_list=` — under the
same phi gate as `phi_hist` (phi-accrual mode, heartbeat
history, at least one sample), so a watcher sees how phi
climbed sample by sample at stream open, not only the
latest/max summary; a member outside the gate carries no
list, never a fabricated empty one. Since 1.23.0 the full
sampled probe-rate history rides too:
`probe_rate_hist_list=[[age_ms,rate],...]` after the
phi-history list and before the metadata — every pair,
oldest first, `age_ms` since node start, the pairs `JSON`
reports as `probe_rate_history` — only after a probe cycle
sampled the rate (the `probe_rate_hist` gate, a DEAD member
keeping its frozen history), so a watcher sees how the rate
fell and recovered sample by sample at stream open, not
only the latest/min summary; a member never sampled carries
no list, never a fabricated empty one. Self carries no counters, and no group is
ever a fabricated zero. The values are the
live counts at stream open — the snapshot's moment, not frozen
per event — so a watcher connecting mid-incident sees the counts
behind the current table without a second `METRICS`/`JSON` poll
whose values have already moved on. `PEERS` keeps the plain
shape; only the snapshot carries counters. A consumer reading
the first six fields by position is unaffected, but a strict
parser anchoring on the source at end-of-line sees a format
change.

## Configurable event-log ring size (`--event-log-cap`)

Since 0.36.0 the ring is not a fixed 128 events: a node started
with `--event-log-cap N` holds the last N membership events for
replay (1 to 100000, default 128). A busy cluster — many members
churning — wants a bigger ring, so a watcher that reconnects after
a minute can still catch up from its last sequence instead of
getting a `GAP` and re-reading the snapshot; a small node that
never replays can hold less. The cap is fixed at startup (the ring
is allocated once, when the node starts) and is reported on the
control plane so an operator can see it without reading the
command line: `METRICS` reports `watch_event_log_cap=N`, `JSON`
carries `"event_log_cap":N` in the `watch` object, and
`PROMETHEUS` carries `pulse_watch_event_log_cap N`. A bigger ring
costs memory — 88 bytes per event — and nothing else: the
ring is still bounded, a slow consumer still gets `ERR gap` when
it falls more than the ring behind, and replay still starts from
the oldest held event with a `GAP` line when the requested seq is
gone.

## Event-log persistence across restarts

The ring is bounded, but it used to be amnesiac too: a restarted
node started at sequence 1, so a watcher that reconnected after a
restart could not tell a replayed event from a new one — sequence 1
meant two different events before and after the restart — and a
`WATCH FROM <seq>` issued after a restart could only replay what
happened since the restart. Since 0.38.0 the node appends each
event to `<data-dir>/events` as it records it (one line per event:
`<seq> <TYPE> <id> <incarnation> <unix_ts>`), and on startup loads
the file back into the ring, so sequence numbers continue across a
restart and a replay after a restart reaches the events recorded
before it. The node logs `EVENTS <n> restored` when it loads any.

The file is compacted, not grown forever: on startup and on clean
shutdown it is rewritten with only the last `--event-log-cap`
events the ring holds, so it never holds more than one run's worth
of events past the ring. Between those compactions it grows by one
line per event — membership events are rare (one per transition),
so a long run adds little, and the next restart or clean shutdown
trims it back. A missing file loads zero events (the first-start
case), a malformed line is skipped, and a file that cannot be read
at all is a warning, never a failed start — the node just starts at
sequence 1. The append itself is best-effort for the same reason: a
data dir that cannot be written means the log does not survive the
restart, and a failed append never stops the node.

Two honest caveats. The persisted log is this node's view only: it
records what this node saw, so a watcher replaying after a restart
sees the events this node recorded, not the cluster's — a peer
another node suspected while this node was down never appears in
it. And restored members are still not events: a peer restored
from `<data-dir>/members` appears in the snapshot after a restart,
never as a replayed `JOINED`, so a replay that starts before a
restart still begins with the events, not with the restoration.

## WATCH subscriber count in METRICS and JSON

A `WATCH` stream is invisible to the rest of the control plane:
nothing in `MEMBERS` or `STATUS` says a dashboard, an alerter, or
a ward gateway is actually attached to the event stream — and a
watcher that went away silently leaves no trace either, until the
next event has nobody to deliver it to. Since 0.33.0 the node
counts its subscribers, in both forms:

```sh
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... watch_subscribers=2 watch_sessions=5

./pulse-ctl 127.0.0.1:18401 JSON
# {...,"watch":{"subscribers":2,"sessions":5}}
```

`watch_subscribers` is how many `WATCH` streams are connected
right now; `watch_sessions` is how many `WATCH` sessions the node
has served since startup. The two numbers answer different
questions: subscribers says whether anything is watching at this
moment (0 on a node nothing ever subscribed to), sessions says
whether anything ever watched at all — a node with 0 subscribers
and 5 sessions had watchers that all went away, a node with 0 and
0 never had one.

A session is counted when its stream thread starts, so a `WATCH`
refused up front — a bad filter, or a node built without watch
support — never becomes a session and counts in neither number.
The current count drops when the stream's thread ends, so a client
that went away is gone from it within about a second of the
disconnect being noticed (the stream's wait times out every second
and a closed socket is noticed on the next check). The session
count only ever grows: closing a stream never takes a session back.

Two honest caveats. The count is this node's view of its own
streams, not the cluster's: each node counts only the watchers
attached to it, so a dashboard connected to one node is invisible
on the others. And the count cannot tell a live watcher from a
half-open one that has not been noticed yet — the `HEARTBEAT` is
what proves a stream is alive, the count only proves it was
counted.

## WATCH drop and delivery counts in METRICS and JSON

Counting subscribers says how many consumers are attached, but
not whether they are keeping up: a watcher that falls behind the
event ring (128 events by default, `--event-log-cap` since 0.36.0)
is dropped with `ERR gap` and the events it missed are gone, and
nothing in `METRICS` said so — the subscriber count just fell by
one. Since 0.34.0 each stream counts what it does with every event
it consumes, in both forms:

```sh
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... watch_subscribers=2 watch_sessions=5 watch_delivered=41 watch_filtered=7 watch_dropped=3

./pulse-ctl 127.0.0.1:18401 JSON
# {...,"watch":{"subscribers":2,"sessions":5,"delivered":41,"filtered":7,"dropped":3,"streams":[{"session":4,"delivered":30,"filtered":0,"dropped":0},{"session":5,"delivered":11,"filtered":7,"dropped":3}]}}
```

Three counts per stream:

- `delivered` is how many `EVENT` lines the stream actually sent
  — live events and replayed ones alike. A send that fails ends
  the stream and is counted neither way: the client is gone, so
  there is no consumer left to report it to.
- `filtered` is how many events the stream consumed but skipped
  because its type/id filter excluded them. A stream that filters
  heavily is not a stream in trouble: those events were excluded
  on purpose, and they still consumed their sequence numbers by
  design.
- `dropped` is how many events the stream lost because they had
  already scrolled out of the bounded event ring before the
  stream could consume them: a replay `GAP` at stream start (the
  events between the requested seq and the oldest buffered one),
  a replay `GAP` on the first wait (a burst evicted the resume
  point between the snapshot and the wait), or a mid-stream gap
  (the events between the last consumed seq and the oldest
  buffered one, which ends the stream with `ERR gap`). A growing
  `dropped` count is the signal a consumer is not keeping up
  with the cluster — a dashboard that reconnects and replays
  from a stale seq every time, or a slow consumer on a busy
  cluster.

`METRICS` reports the three as lifetime totals — including what
live streams have done so far, not only what finished streams
did — so the totals only ever grow. `JSON` carries the same three
totals in the `watch` object, plus a `streams` array with the
same three counts per currently-connected stream, keyed by its
`session` number (the session count the stream was assigned when
it started), so an operator can tell which consumer is falling
behind instead of only that some consumer is. A stream that goes
away leaves the array; its counts stay in the totals.

Two honest caveats. At most 64 concurrent streams are listed
per-stream in `JSON`: a further stream still runs and still feeds
the totals, it just has no slot to list until one frees up — 64
is the same bound as the membership table, and a node with 64
concurrent watchers has stranger problems than the listing. And
the totals count what streams did, not what clients received: an
`EVENT` line the node sent successfully but the client's network
dropped afterwards still counts as delivered, because from the
node's side the send completed — the counts measure the stream,
not the wire.

## WATCH backpressure: pausing a stream

A slow consumer has two bad options with a plain `WATCH`: keep
reading and fall behind until the ring drops it with `ERR gap`,
or close the connection and lose the stream entirely. Since
0.37.0 it has a third — pause the stream, catch up, and resume:

```sh
./pulse-ctl 127.0.0.1:18401 WATCH
# (in another terminal, once the stream is open)
./pulse-ctl 127.0.0.1:18401 WATCH PAUSE 1
# OK paused 1 seed_rejoin_pending=0
./pulse-ctl 127.0.0.1:18401 WATCH RESUME 1
# OK resumed 1 seed_rejoin_pending=0
```

`WATCH PAUSE <session>` and `WATCH RESUME <session>` are
one-shot commands on a separate connection, addressed by the
session number — the number `JSON` reports per stream in the
`watch` object's `streams` array, assigned when the stream
opened. Pausing stops the stream consuming events: its thread
waits instead of reading the ring, so no `EVENT` line reaches
the client while it is paused, and the events it misses stay in
the bounded ring. On resume the stream picks up from the last
sequence it consumed and replays what the ring still holds, in
order, exactly as a live stream does — a paused stream is a
stream that stopped reading, not a stream that stopped existing,
so nothing about the replay rules changes.

When the ring has scrolled past the resume point — more events
happened while paused than the ring holds — the same gap signal
covers it: the stream ends with `ERR gap: events lost,
reconnect seed_rejoin_pending=<n>` (pending count 1.65.0, read
fresh — the last line before reconnect also says whether any
seed is still unreachable; since 1.93.0 it also trails the
cluster time-at-margin aggregate after the count, read fresh
at gap time, `--phi-adaptive` only, absent when not
adapting, so the same final line says how much of the
cluster is judged at its margin) and the lost events count as
`dropped`, exactly as
with a mid-stream gap on a stream that was never paused. Pausing
is backpressure, not a bigger buffer: the ring is still bounded
(`--event-log-cap`, 128 by default), the node still records into
it at the same rate, and a paused stream that waits too long
still loses events — it just gets to choose when to stop and
start, instead of being dropped the moment it falls behind.

The paused state is visible without reading the log: `METRICS`
reports `watch_paused=N` (how many streams are paused right
now), `JSON` carries `"paused":N` in the `watch` object and
`"paused":true/false` per stream, and `PROMETHEUS` carries
`pulse_watch_paused N` as a gauge. A paused stream is still
connected and still counts as a subscriber — pausing does not
hide a consumer, it says the consumer is there and not reading.
Both commands answer `OK paused <session>
seed_rejoin_pending=<n>` / `OK resumed <session>
seed_rejoin_pending=<n>` (1.65.0, count read fresh at reply
time; since 1.93.0 both also trail the cluster
time-at-margin aggregate after the count, read fresh at
reply time, `--phi-adaptive` only, absent when not
adapting, so the operator pausing or resuming a stream
mid-incident learns how much of the cluster is judged at
its margin from the reply itself). Both are idempotent: pausing an already-paused stream
(or resuming a running one) answers `OK` again, since the state
is observable in `METRICS` / `JSON` and the reply does not need
to say whether anything changed. A session that is not a live
stream answers `ERR unknown watch session <n>
seed_rejoin_pending=<n>`; a session that is not a number
answers `ERR invalid watch session <arg>
seed_rejoin_pending=<n>`; a missing session answers `ERR
usage: WATCH PAUSE <session> seed_rejoin_pending=<n>`
(pending count 1.66.0 on the ERR replies, read fresh).

Two honest caveats. A paused stream still sends its `HEARTBEAT`
when 5 s pass with nothing sent — the stream is alive, it is
just not consuming — so a paused consumer still sees one line
every 5 s on a quiet cluster, and nothing else. And an event
already being sent when the pause lands still arrives: the pause
stops the flow from the moment it takes effect, it does not
recall a line already on the wire — so a client that pauses and
then asserts "nothing arrived after the pause" should allow for
the one event that was in flight.

## Membership persistence

A node saves the peers it knows to `<data-dir>/members` every ~5 s
and once more on clean shutdown (SIGINT/SIGTERM), one line per
member — `id incarnation state age-seconds` — written atomically
(tmp file + rename), and reloads the file on startup, logging
`RESTORE <n> members`. A restarted node therefore re-discovers its
old peers by probing them directly, even when it starts with no
`--seed` at all.

Nothing in the file is trusted. Every restored entry is re-probed
through the normal failure-detection path, and a restored entry that
stays silent goes SUSPECT then DEAD again like any other peer:

- ALIVE entries come back ALIVE, with `last_seen` aged by the
  recorded age, so the prober picks them up immediately.
- SUSPECT and DEAD entries come back SUSPECT with a fresh clock, so
  they get a full suspect window of probing before the sweep can
  declare them DEAD. A peer that was DEAD when the node shut down
  may have restarted since, and a peer that was SUSPECT may be fine
  now — neither verdict survives the restart.
- Entries the node never actually heard from (a seed that never
  answered) are not saved: there is nothing to remember about them,
  and the seed-rejoin retry already covers seeds. Self is never
  saved either — self is re-added at startup with a higher
  incarnation. A save with no peers writes an empty file, so a stale
  file can never resurrect a shrunken cluster.
- Malformed lines are skipped, not fatal: a hand-edited or truncated
  file never stops a node from starting. A missing file loads zero
  members, which is the first-start case.

```sh
# Terminal 1: 3-node cluster, then stop node 3 cleanly (Ctrl-C)
./pulse-node --port 17103 --seed 127.0.0.1:17101 --data-dir /tmp/p3
# Terminal 1 again: restart node 3 with NO seed, same data dir
./pulse-node --port 17103 --data-dir /tmp/p3
# Node 3 logs RESTORE 2 members and the cluster is back to alive=3.
```

## Graceful leave

A node that stops cleanly (SIGINT/SIGTERM) tells its peers it is
leaving before it exits: it sends each ALIVE/SUSPECT peer a GOSSIP
digest of its table with its own entry marked DEAD at its current
incarnation, and logs `LEAVE <id>`. DEAD beats ALIVE at equal
incarnation, so the peers merge it immediately and log `DEAD` without
a `SUSPECT` first — a planned stop (a ward device taken down for
maintenance) clears out of the cluster at once instead of taking the
~500 ms probe-timeout path.

A crash sends nothing: SIGKILL, power loss, or a segfault leave no
chance to announce, so the probe path still covers unclean deaths.
And a restart is unaffected: the node rejoins at a higher incarnation
(the incarnation file bumps on every start), which refutes the DEAD
entry, so a gracefully-left node comes straight back to ALIVE.

## Anti-entropy

A digest carries at most 16 entries, so a node that was partitioned
away — or that joined while failure news was spreading — can miss
updates for a long time: the random window only rotates the missing
entries through by chance. Every `--sync-interval-ms` (default 10 s)
each node therefore sends its whole membership table to one random
ALIVE/SUSPECT peer as a `SYNC` message, and the peer answers with its
own full table, so one exchange converges both sides. Entries merge
by the same rule as gossip, and tombstones ride along as DEAD, so a
SYNC also spreads removals.

One datagram holds at most 1400 bytes, so a full 64-member table of
long IPv6 ids does not fit in a single SYNC. The entries then start
at a rotating offset that advances by the number sent, so successive
SYNCs walk the whole table and a stale peer still converges within a
couple of exchanges instead of re-receiving the same head of the
table forever. A table that fits — every IPv4 table, and small IPv6
ones — converges in exactly one exchange.

A `JOIN` is answered with a `SYNC` for the same reason. Before that,
the seed answered with the capped 16-entry digest, so a joiner
landing in a cluster larger than the digest had to wait for gossip
rounds to rotate the missing members through — the seed already held
the full picture and the joiner had no reason to wait for it. The
joiner merges the `SYNC` and answers with its own full table, so one
exchange converges both sides, exactly as in the periodic case.

A `SYNC` is answered only when the exchange taught the receiver
something new — a new or revived sender, a refuted verdict about
itself, or a merged entry that added or changed a member. A `SYNC`
that changes nothing gets no reply. That condition matters: 0.13.0
answered every `SYNC` unconditionally, so the first periodic exchange
started an endless reply loop, each `SYNC` answered by a `SYNC` at
network speed, and a converged pair burned a CPU core exchanging
identical tables. Answering only on new information keeps the
one-round-trip convergence — the reply always carries strictly newer
information — and lets the exchange go quiet once both sides agree.

## Gossip fanout

Every other probe cycle (every ~200 ms at the default 100 ms probe
interval) a node sends its membership digest to a few random peers
instead of just one. The fanout is `1 + floor(log2(peers))`, capped
at 4: 1 peer for a 2-node cluster, 2 for 2–3 peers, 3 for 4–7, 4
beyond that. One peer per round is enough while the cluster is tiny,
but gossip only keeps its O(log n) spread as the cluster grows if
each round reaches O(log n) peers; the cap bounds the extra traffic
on a large cluster. Only ALIVE and SUSPECT peers are gossip targets,
and each peer's digest is built from the same table snapshot, so the
change costs no extra snapshots — but the digest itself is per-peer,
a delta against what that peer is believed to already know (see
"Gossip delta encoding" below), so two targets in the same round can
receive different digests.

## Digest prioritization

A digest carries at most the configured digest size (16 entries by
default, `--gossip-digest-size` — see "Configurable gossip digest
size" below), but the table holds up to 64
members, so a purely random window can miss a fresh SUSPECT for
several rounds and delay exactly the news that matters most. The
first up-to-4 slots of every digest are therefore reserved for the
members that most recently turned SUSPECT or DEAD — most recently
changed first, DEAD before SUSPECT on a tie — and the remaining
slots are the usual random window, skipping entries already sent as
urgent, so the rest of the table still rotates through instead of
starving. Tombstones still ride along after the table entries.

## Gossip delta encoding

Before this, every gossip round sent the same 16-entry digest to each
target peer whether anything had changed or not — a converged cluster
burned a digest per peer every 200 ms just to say nothing new. Every
membership-table change now bumps a table version, and each entry
records the version at which it last changed (added, or a new
incarnation or state; a routine heartbeat that only moves
`last_seen_ms` is not a change). Each node remembers, per peer, the
highest version it believes that peer has already received, and a
digest to that peer carries only the entries that changed after that
version — oldest change first — and nothing at all when nothing
changed. A converged cluster is therefore quiet on the gossip channel
until something actually happens.

Two details keep the bookkeeping honest. First, the digest reports
the highest changed version it actually carried, and the peer's
recorded version advances only that far: when more entries changed
than the digest holds, the rest go out on the next digest instead of
being recorded as known. Members and tombstones share one
version-ordered list, so a tombstone can never be squeezed out below
the reported version. Second, a peer with no recorded version — never
sent to, or evicted from the per-peer table — or one more than a
digest's worth of changes behind gets a full `SYNC` instead of a
delta: a delta cannot carry that much, and the `SYNC` converges it in
one exchange.

Delta encoding changes nothing on the wire: a `GOSSIP` datagram has
the same verb and the same `id:inc:state` entries, only fewer of them,
so a node running an older version merges a delta exactly as it
merged a full digest. The one thing it does not guarantee is delivery:
UDP can drop a delta, leaving a peer behind the version recorded for
it. That is bounded by the periodic anti-entropy `SYNC`, which still
exchanges full tables every ~10 s and heals any missed change within
one interval — and failure detection itself never depends on gossip,
since each node probes its peers directly and suspects them on its
own timeouts.

## Configurable gossip digest size (`--gossip-digest-size`)

Since 0.41.0 the digest is not a fixed 16 entries: a node started
with `--gossip-digest-size N` covers N members per gossip round's
digest (1 to 64, default 16). A large cluster — say 60 ward devices —
can trade convergence speed for bandwidth by shrinking it: a
4-entry digest is a quarter of the gossip bytes per round, and the
table still rotates through in a few rounds, with the urgent
SUSPECT/DEAD entries still leading (clamped to the digest, so a
digest of 1 still leads with the single most urgent entry). A small
cluster can grow it to the whole table, so every round carries
everything. The size is fixed at startup and is reported on the
control plane so an operator can see it without reading the
command line: `METRICS` reports `gossip_digest_size=N`, `JSON`
carries `"gossip_digest_size":N` top-level, and `PROMETHEUS`
carries `pulse_gossip_digest_size N`. The delta rule follows the
size: a peer more than one digest's worth of changes behind gets a
full `SYNC` instead of a delta, so the threshold is N changes, not
16. A bad size is a clean startup error: `--gossip-digest-size 0`
and `--gossip-digest-size 65` both exit 2 with an error message.
One honest caveat: the digest size is per node, not per cluster —
a node with a 4-entry digest still understands a 16-entry digest
from a peer, since the wire format is unchanged, so a mixed-size
cluster converges, just at the pace of its smallest digest.

## Adaptive probe interval

A stable cluster has nothing to prove in a hurry: it probes at the
configured `--probe-interval-ms` (default 100 ms) and keeps CPU and
gossip traffic low. But while any peer is SUSPECT the cluster is
mid-incident — a node may be dying, or may be about to refute — and
every part of the probe cycle matters more: the direct probe, the
indirect PING_REQ, the suspect-to-dead sweep, and the gossip round
all run once per cycle. So while suspects exist the cycle shortens
to the fast interval, and it goes back to base the moment the table
is suspect-free again.

The fast interval defaults to half the base (`--probe-interval-fast-ms`
sets it explicitly) and is clamped to 25 ms at the low end — below
that the loop would spin fast enough to matter on a ward device's
CPU for no detection gain — and to the base interval at the high
end, so a misconfigured fast value can never make detection slower
than the base. A base already below 25 ms has nothing to speed up
and stays at base. The switch is logged only when the interval
changes (`ADAPTIVE fast probe=50ms suspects=1`, then `ADAPTIVE
probe=100ms stable`), so a stable cluster does not spam the log, and
the fast cycles are counted as `adaptive_fast_cycles` in the
`METRICS` text line and in `JSON` — the only trace that the prober
ever sped up, since the current interval itself is not stored.

The cycle-based cadences inside the probe cycle — the anti-entropy
SYNC, the gossip round every other cycle — are counted in cycles,
so they speed up in wall time along with the
loop while the cluster is unstable. That is the point: a node that
missed many digests heals faster, and a suspect is swept to DEAD
sooner, exactly when the cluster needs it. The timeouts themselves
do not change — `--ack-timeout-ms` and `--suspect-timeout-ms` are
still wall-clock durations — so the fast interval only makes the
checks that enforce them run more often, it never redefines them.

## Probe-interval jitter

Nodes in a cluster usually start together — same deploy, same
restart — and with the same base interval they probe in lockstep:
every node picks its random peer, sends its PING, and gossips on
roughly the same schedule, so the cluster's traffic comes in bursts
and a slow peer gets probed by everyone at once. Jitter breaks the
lockstep: each probe cycle sleeps the adaptive interval times
(1 + u), with u drawn uniform in [-j, +j] and j the configured
fraction (`--probe-jitter-frac`, default 0.1, so a 100 ms base sleeps
90–110 ms per cycle). Two nodes with the same base drift apart
within a few cycles, while each node's mean interval stays the base
— jitter spreads the load, it does not speed the cluster up or slow
it down.

The jitter applies after the adaptive choice, so the base and fast
intervals are both jittered, and the `ADAPTIVE` log lines and the
`adaptive_fast_cycles` count still see the unjittered interval: a
jittered cycle never looks like a switch, and a stable cluster still
logs nothing. The cycle-based cadences inside the probe cycle — the
anti-entropy SYNC, the gossip round every other cycle — are counted
in cycles, so they inherit the jitter too:
the whole cycle drifts, not just the sleep. The timeouts are
untouched — `--ack-timeout-ms` and `--suspect-timeout-ms` are still
wall-clock durations — and suspicion still comes from the fixed ack
timeout or from phi alone, so a jittered probe cycle can never make
a healthy peer look dead or a dead one look alive.

The fraction clamps to [0, 0.9]: 0 disables jitter entirely, and
beyond 0.9 a "probe interval" stops meaning anything. The jittered
sleep never drops below the 25 ms floor when the base is at or above
it — the same floor as the adaptive interval, so jitter cannot make
the loop spin — and a base already below the floor floors at 1 ms
instead. The randomness is an explicit xorshift32 state seeded once
per node from time, pid, and port (not `rand()`), so nodes that start
together still draw different sequences; the same code with a fixed
seed replays the same sequence, which is what the unit tests use.

## Suspicion-refutation window

Not every suspicion is a death. A peer can go quiet for a probe
cycle or two — a scheduling stall, a burst of dropped packets, a
ward device busy with a firmware write — and come straight back.
The detector already handles that correctly (direct contact is
proof of life), but until now it left no trace: `suspected` counted
the scare and nothing counted the all-clear.

So a SUSPECT that comes back ALIVE is now counted as a refuted
suspicion (`suspect_refuted` in `METRICS` and `JSON`), and the time
it spent SUSPECT is recorded as a refute latency — mean, max, and
sample count — alongside the detection latency and the
suspect-to-dead duration. The three latencies together describe the
whole life of a suspicion: how fast it was raised, how long a false
one stayed visible, and how long a true one took to confirm.

The same local-vs-gossip split applies as for the other latencies:
a peer revived by direct contact (it answered a probe, or sent a
message) adds a measured sample, because the local table knows
exactly when the suspicion started; a refutation learned from
gossip — the peer refuted the verdict at a higher incarnation and
another node spread the news — bumps the count without a sample.
And a DEAD peer coming back is a restart, not a refutation: it was
declared dead and rejoined, so it is not counted here. On a healthy
cluster the refute latency stays short (a few hundred milliseconds
at most); a refute latency that keeps approaching the suspect
timeout means the cluster is flapping on the edge of declaring live
peers dead, and the timeouts or the network deserve a look.

The aggregate says how long false suspicions last on average; it
says nothing about one particular scare. So the `REVIVED` event
for a peer that was SUSPECT (0.70.0) carries how long that peer
sat SUSPECT, as a trailing ` suspect_ms=<ms>` on the `WATCH`
`EVENT` line and in the persisted `<data-dir>/events` file — the
refute latency for this one recovery, frozen at the event instead
of recomputed at replay time — and the `ALIVE` log line carries
the same value, so the record of a revival says how long the
suspicion lasted instead of only that the peer came back. A
`REVIVED` for a DEAD peer (a restart) carries no field, and
neither does any other event: a restart has no suspicion to time.
For a revival by direct contact the value agrees with the
`refute_latency_ms` sample the same revival adds in `METRICS`
and `JSON`, since both measure the same window — the ms from when
this node marked the peer SUSPECT to when the peer answered again.
A refutation learned from gossip carries the same field too,
measured from when this node marked the peer SUSPECT (for a
suspicion learned from gossip, when this node learned of it),
even though the aggregate counts it without a sample: the event
freezes the local window, the aggregate only trusts a window this
node measured itself.

## Suspicion age per member

The refute latency tells an operator how long a false suspicion
lasted after the fact. It says nothing while the suspicion is still
open: a peer sitting SUSPECT is either about to come back or about
to be declared DEAD, and the only number on the control plane was
the suspect count — no sense of how far along the suspicion is.

So each member now carries its suspicion age: `suspect_ms` in
`JSON` — the milliseconds since the member went SUSPECT, `null`
unless it is SUSPECT — one `SUSPECT <id> <ms>` line per SUSPECT
member after the `PHI` lines in `METRICS`, and one
`pulse_member_suspect_ms{member="<id>"}` gauge sample per SUSPECT
member in `PROMETHEUS`. The age is measured from when the member's
current state started on this node, so for a suspicion learned from
gossip it is the time since this node learned of it, not since the
detecting node raised it — the honest local value, the same
convention as the refute latency. Judge it against the suspect
timeout (`--suspect-timeout-ms`, 300 ms by default): a peer at 280
ms of a 300 ms timeout is one probe cycle from DEAD, while a peer
at 20 ms has barely started. The age grows while the member sits
SUSPECT and disappears the moment it revives or goes DEAD — an
ALIVE member has no suspicion to age, and a DEAD member's
suspicion is over, so both report `null` and have no line or
gauge sample. In phi-accrual mode the same age applies: the
suspicion was raised on phi, but the clock from SUSPECT to DEAD
is still the suspect timeout.

## Time since last contact per member

The suspicion age tells an operator how far along an open
suspicion is. It says nothing about a peer that is still ALIVE
but going quiet: a peer whose gossip stopped arriving a second
ago looks exactly like one heard from a millisecond ago, until
the probe timeout finally suspects it — and a DEAD member's
silence has no number at all, only the state.

So each member now carries its last-contact age: `last_seen_ms`
in `JSON` — the milliseconds since this node last heard from the
member, `null` for self and for a peer never heard from — one
`LASTSEEN <id> <ms>` line per member heard from after the
`SUSPECT` lines in `METRICS`, and one
`pulse_member_last_seen_ms{member="<id>"}` gauge sample per
member heard from in `PROMETHEUS`. The age is now minus the
member's `last_seen_ms`, the last direct contact — a probe ACK
or a gossip message carrying the member — so it is the honest
local value, the same convention as the suspicion age. Self is
excluded everywhere: self never probes itself, so its
`last_seen` is just startup time and the age would be uptime,
not a contact age. A peer never heard from reports `null` and
has no line or gauge sample — an absent value, not a zero,
because a zero would claim contact just now. A live peer's age
stays under a few probe intervals; a dying peer's climbs toward
the suspect timeout, so the gauge is the early warning the
suspicion age cannot give. A DEAD member keeps its line and
gauge sample until GC, the age growing — how long it has been
silent — where the suspicion age disappears the moment the
member goes DEAD.

## Per-member probe RTT in METRICS

The per-peer RTT lived in two of the three surfaces: `JSON`
reports `rtt_ms` / `rtt_mean_ms` per member and `PROMETHEUS`
carries `pulse_member_rtt_ms` / `pulse_member_rtt_mean_ms`
gauges, but the text protocol only had the global
`probe_rtt_ms` histogram — an operator polling `METRICS` could
see the cluster-wide RTT tail but not which peer was slow.

So `METRICS` now carries one `RTT <id> <last_ms> <mean_ms> <max_ms>`
line per member that has answered a probe, after the `LASTGOSSIP`
lines — the same last, mean and worst values `JSON` and `PROMETHEUS`
report, under the same rule: `rtt_ms` is -1 until a probe has
been answered, so self (which never probes itself) and a peer
never heard from have no line, and a 0 is a real
sub-millisecond probe, not a missing one. The worst RTT (0.65.0)
is the largest single direct-probe round trip over all answered
probes for that peer, the same value `JSON` reports as
`rtt_max_ms` and `PROMETHEUS` as `pulse_member_rtt_max_ms` — it
only ever grows, so a peer that usually answers in under a
millisecond but once took 60 ms shows it on this line while it
is still ALIVE. It is appended as a fourth field, after the last
and mean: a consumer that reads the first three fields by
position still gets the same last and mean, but a strict parser
expecting exactly three numbers sees a format change, and this
is the first time the `RTT` line has changed shape since 0.63.0.
A DEAD member keeps its last RTT until GC, so the line is the
last measured RTT, not a live one, for a dead member — the number
that says how slow the peer was just before it died, where the
global histogram only says the cluster once saw a slow probe.

## Phi threshold crossing in the event log

The `SUSPECT` log line already prints the phi at a suspicion,
and `METRICS` / `JSON` / `PROMETHEUS` already report the live
phi — but all three are a snapshot at poll time. By the time an
operator reads them, the peer is already SUSPECT and its phi
has moved on, or the peer has gone DEAD and the value that
fired the suspicion is gone. The event log is the record of
what happened; it should say why it happened.

So a SUSPECTED event this node raises itself in phi-accrual
mode now carries the phi the probe cycle measured when it
crossed the threshold: the `WATCH` stream sends it as a
trailing ` phi=<value>` on the `EVENT` line — two decimals, the
same value the `SUSPECT ... phi=` log line printed — and the
persisted `<data-dir>/events` file carries the same trailing
field, so a `WATCH FROM <seq>` replay after a restart restores
the crossing value too. Only a real crossing carries a phi: a
peer suspected by the no-history guard (never answered, so its
phi is 0.00) or by the fixed timeout has no phi on its event,
and a suspicion learned from gossip carries none either, since
this node never measured it — a fabricated value would be
worse than an absent one. Every other event writes the plain
five fields, so existing consumers see byte-identical lines.

## Last-contact age in the event log

The phi on a SUSPECTED event says why a suspicion fired, but
only in phi-accrual mode, and only for suspicions this node
raised itself. Every other event — a JOINED, a REVIVED, a
fixed-timeout SUSPECTED, a DEAD — says when it happened and
nothing about how quiet the peer was when it did: a watcher
replaying the log cannot tell a peer that answered a
millisecond before it was suspected from one that had been
silent for the whole escalation, and by the time the watcher
polls `JSON` for `last_seen_ms`, the value has moved on.

So every event whose member was heard from now carries its
last-contact age at record time: the `WATCH` stream sends it
as a trailing ` last_seen_ms=<ms>` on the `EVENT` line — the
ms since this node last heard from the member when the event
was recorded, the same value `JSON` reports as `last_seen_ms`
— and the persisted `<data-dir>/events` file carries the same
trailing field, so a `WATCH FROM <seq>` replay after a restart
restores the age as it was, not as it is now. The age is frozen
at the event: a JOINED carries ~0 ms, the peer was just heard
from; a SUSPECTED carries at least one ack timeout of silence
in fixed-timeout mode, the whole escalation; a DEAD carries a
larger age than the SUSPECTED event before it, the silence
having grown across the suspect timeout. It rides after the
phi field when both are present — a phi-mode SUSPECTED carries
both, the crossing and the silence behind it. Self, a member
never heard from, and a member already gone from the table
when the event was recorded (a GC'd DROPPED, a LEAVE) carry
no field: an absent value, never a fabricated zero, under the
same rule as `JSON`'s `last_seen_ms`. An event with neither
trailing field writes the plain five fields, so existing
consumers see byte-identical lines.

## Probe counts in the event log

The last-contact age on an event says how quiet the peer was
when the transition happened, but not how hard this node was
trying to reach it: a watcher replaying the log cannot tell a
peer that was probed twice and answered neither from one that
was probed a hundred times and answered ninety-nine — and by
the time the watcher polls `METRICS` for the `PROBES` line, the
counts have moved on.

So every event whose member was probed now carries its probe
counts at record time: the `WATCH` stream sends them as
trailing ` probes_sent=<n> probes_answered=<n>` on the `EVENT`
line — how many direct probes this node had sent the member and
how many were answered when the event was recorded, the same
values `JSON` reports as `probes_sent` / `probes_answered` and
`METRICS` as a `PROBES` line — and the persisted
`<data-dir>/events` file carries the same trailing fields, so a
`WATCH FROM <seq>` replay after a restart restores the counts as
they were, not as they are now. The counts are frozen at the
event: a SUSPECTED carries sent at least answered, answered at
least 1 for a peer that used to answer; a DEAD carries a sent
count at least as large and an answered count frozen at the same
value, the peer having stopped answering; a SUSPECTED for a peer
that never answered carries sent at least 1 with answered 0 —
probed but never answered, distinguishable from never probed at
all. That is when this node probed the peer itself: a suspicion
learned from gossip about a peer this node never probed carries
no fields, like any never-probed member, so the two cases are
distinguishable in the log by whether the counts are present at
all. They ride after the last_seen_ms field when it is present —
a SUSPECTED carries both, the silence and the unanswered probes
behind it. Self, a member never probed, and a member already
gone from the table when the event was recorded (a GC'd DROPPED,
a LEAVE) carry no fields: an absent value, never a fabricated
zero, under the same rule as `JSON`'s probe counts. An event
with no trailing field writes the plain five fields, so existing
consumers see byte-identical lines.

## Traffic totals in the event log

The probe counts on an event say how hard this node tried to reach
the peer, but not how much the pair actually talked: a watcher
replaying the log cannot tell a peer that exchanged two messages
and then went quiet from one that had been gossiping steadily for
minutes — and by the time the watcher polls `METRICS` for the
`TRAFFIC` line, the totals have moved on.

So every event whose member had exchanged gossip traffic with this
node now carries its traffic totals at record time: the `WATCH`
stream sends them as trailing
` traffic_sent=<n> traffic_recv=<n>` on the `EVENT` line — how many
gossip-protocol messages this node had sent the member and how many
it had received from it, all kinds summed, when the event was
recorded, the totals behind the per-kind counts `JSON` reports as
the `traffic` object and `METRICS` as a `TRAFFIC` line — and the
persisted `<data-dir>/events` file carries the same trailing
fields, so a `WATCH FROM <seq>` replay after a restart restores
the totals as they were, not as they are now. The totals are frozen
at the event: a SUSPECTED carries sent and received at least 1 for
a peer that used to answer; a DEAD carries a sent total at least as
large and a received total frozen at the same value, the peer having
stopped answering; a SUSPECTED for a peer that never answered
carries sent at least 1 with received 0 — sent but never answered,
distinguishable from never exchanged at all. They ride after the
` flap_count=<n>` field when it is present — a SUSPECTED carries
them alongside the probe counts, the silence and the traffic behind
it. Self, a member that never exchanged any traffic with this node,
and a member already gone from the table when the event was recorded
(a GC'd DROPPED, a LEAVE) carry no fields: an absent value, never a
fabricated zero, under the same rule as `JSON`'s traffic totals.

One honest limit: these are totals, not the per-kind breakdown —
a replayed event says the pair exchanged 34 messages, not how many
were PINGs and how many were gossip digests. The breakdown stays
in `METRICS`, `JSON`, and `PROMETHEUS`, where it is live, not
frozen.

## RTT histogram and probe-rate history in the event log

The traffic totals on an event say how much the pair talked, but
not how well the probes were landing: a watcher replaying the log
cannot tell a peer whose probes answered in under a millisecond
until the end from one whose tail had been slow for minutes, or a
peer whose success rate had been falling from one that answered
every probe until it died — and by the time the watcher polls
`METRICS` for the `RTTHIST` or `RATEHIST` line, the values have
moved on.

So every event whose member had answered a probe now carries its
per-member RTT histogram buckets at record time: the `WATCH`
stream sends them as trailing ` rtt_hist=[a,b,c,d,e]` on the
`EVENT` line — the five raw bucket counts over the same buckets as
the global histogram (<1, 1–4, 5–9, 10–49, ≥50 ms), the same
buckets `JSON` reports as `rtt_hist` and `METRICS` as an `RTTHIST`
line — and the persisted `<data-dir>/events` file carries the same
trailing field, so a `WATCH FROM <seq>` replay after a restart
restores the buckets as they were, not as they are now. The five
buckets always sum to the `probes_answered` count on the same line:
every answered probe buckets exactly one sample. A SUSPECTED
carries the buckets as they stood when the suspicion fired; a DEAD
carries the same bucket sum, the peer having stopped answering, so
no new sample can land after the death.

And every event whose member had at least one sampled probe rate
carries its probe-rate history summary at record time: the `WATCH`
stream sends it as trailing
` probe_rate_hist=<latest> <min> <samples>` on the `EVENT` line —
the latest sampled windowed probe success rate, the minimum over
the window, and how many of the 16 slots are filled, the same
summary `METRICS` reports as a `RATEHIST` line — and the persisted
file carries the same trailing field. The summary is frozen at the
event: a LOWRATE event still shows how low the rate had ever been
when the threshold was crossed, and a SUSPECTED still shows whether
the peer's rate had been falling before it went quiet. A peer that
was probed but never answered carries a summary of `0.00 0.00`
with its sample count — probed but never answered, distinguishable
from never probed at all, which carries no field.

They ride after the ` traffic_sent=<n> traffic_recv=<n>` fields
when those are present — the histogram first, then the rate-history
summary. Self, a member that never answered a probe, and a member
already gone from the table when the event was recorded (a GC'd
DROPPED, a LEAVE) carry no `rtt_hist`; self, a member never
probed, and a member already gone carry no `probe_rate_hist`: an
absent value, never a fabricated zero, under the same rule as
`JSON`'s histogram and history.

Two honest limits. The event log freezes the rate-history summary,
not the full 16-sample array: a replayed event says the rate's
latest was 0.64 and its worst was 0.00 over 13 samples, not the
sample-by-sample fall. The full history stays in `JSON` as
`probe_rate_history`, where it is live, not frozen. And the minimum
is over a sliding 16-sample window, not the member's lifetime: an
old low sample ages out, so the minimum on a later event can be
higher than on an earlier one — the summary is frozen at each
event, but the window behind it keeps sliding.

## Member metadata

A node can carry a small set of `key=value` annotations about
itself — what it is for, where it runs, which build it is — so an
operator looking at the cluster can tell the members apart without
memorizing ports:

```sh
./pulse-node --port 17101 --meta role=worker --meta zone=us-east-1 \
    --meta version=1.2.3 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 MEMBERS
# MEMBER 127.0.0.1:17101 1 ALIVE - role=worker,zone=us-east-1,version=1.2.3
```

The rules are deliberately tight, because annotations ride in every
gossip entry and in the JSON output: at most 8 per node, each
`key=value` at most 64 chars, and keys and values use only
`[A-Za-z0-9._-]` — no spaces, commas, semicolons, colons, or `=`
inside a key or value, so an annotation survives the wire format and
needs no escaping in JSON. A repeated key updates the value instead
of adding a second pair.

Annotations travel with the membership entry: on the wire an entry is
`id:inc:state;k=v,k=v` (entries without the suffix — older nodes —
parse exactly as before), so a peer learns a member's annotations
from the same gossip that tells it the member exists, and a changed
annotation bumps the table version, so the next digest carries it as
a delta. The control plane shows them in `MEMBERS` (a `-` when a
member carries none), as a `meta` object per member in `JSON`
(`{}` when there are none), and since 1.21.0 as a trailing
`meta=<k=v,k=v>` on each `WATCH` `SNAPSHOT` line for a member
carrying at least one (self included), and `META key=value` sets one on a
running node — the change is gossiped and persisted at once.

Persistence has two halves. A node's own annotations are saved to
`<data-dir>/meta`, one `key=value` per line: a node started with
`--meta` flags saves those, and a node started without flags loads
the saved ones, so a restart keeps its annotations even when the
flags are forgotten. What a node knows about its *peers* is saved in
`<data-dir>/members` as an optional fifth field on each line, so a
restarted node restores its peers' annotations until gossip
refreshes them.

Two honest caveats. An entry that carries no annotations never wipes
stored ones: a peer that predates annotations, or one relaying an
entry it learned without them, simply has nothing to say about them.
So a node that drops *all* its annotations cannot propagate the
removal — it can only replace them. And annotations are not
authenticated: like the membership entries themselves, they are
whoever claims them. With a shared secret only trusted peers can
inject them; without one, any process on the network can already
claim to be a member.

## Probe RTT

Every direct probe already times its own round trip: the prober
records when a PING goes out and the ACK's arrival closes the loop.
That measurement is now kept per peer — the last RTT in ms, the
mean over every probe that peer has answered, and the worst single
probe (0.64.0) — and reported per
member in `JSON` as `rtt_ms` / `rtt_mean_ms` / `rtt_max_ms` — and,
since 0.84.0, the raw bucket counts behind the per-member
histogram as `rtt_hist`, `[a,b,c,d,e]` over the same five buckets
as the global `probe_rtt_ms` hist, `null` until a probe has been
answered like the rest of the trio — and, since 0.85.0, as an
`RTTHIST <id> [a,b,c,d,e]` line in `METRICS`:

```sh
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{"id":"127.0.0.1:17101",...,"rtt_ms":null,"rtt_mean_ms":null,"rtt_max_ms":null,"rtt_hist":null},{"id":"127.0.0.1:17102",...,"rtt_ms":1,"rtt_mean_ms":0,"rtt_max_ms":1,"rtt_hist":[10,1,0,0,0]}],...}
```

The point is early warning, not precision. A peer whose RTT is
climbing toward the ack timeout is a peer about to be suspected, and
on a ward network that climb is the first sign of a congested link
or a device struggling under load — visible here while the peer is
still ALIVE, instead of only in the detection-latency histogram
after it has already been suspected.

Three honest caveats. The clock has millisecond resolution, so on
loopback the RTT is usually 0 or 1 ms and the mean rounds down to 0;
the numbers only become interesting on a real network, or with a
slow peer. An ACK that arrives via an indirect probe still matches
the pending direct probe, so its sample runs from the PING send to
the forwarded ACK's arrival — an upper bound on the direct RTT,
not a direct measurement. And the RTT is local measurement, not
cluster state: it is never gossiped, never persisted, and does not
bump the table version, so a restarted node starts at `null` again
until its next probe is answered, and two nodes can legitimately
disagree about a third peer's RTT.

Since 0.49.0 this works in phi-accrual mode too: the phi-mode
probe records a pending entry marked `rtt_only`, so its ACK is
matched and timed exactly like a fixed-timeout probe's — see
"Probe RTT histogram" below.

## Probe RTT histogram

The per-peer mean RTT hides the tail: a peer that usually answers
in under a millisecond but sometimes takes 60 ms has a mean near 0
and is exactly the peer that is about to be suspected. So every
answered direct probe also adds one sample to a global RTT
histogram — mean, max and sample count, plus five buckets:

- <1 ms — the sub-millisecond loopback case (`rtt_ms == 0`)
- 1–4 ms
- 5–9 ms
- 10–49 ms
- ≥50 ms

```sh
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... refute_latency_ms mean=- max=- samples=0 hist=[0,0,0,0,0] probe_rtt_ms mean=0 max=1 samples=11 hist=[10,1,0,0,0] slow_peers=0 ...

./pulse-ctl 127.0.0.1:18401 JSON
# {...,"metrics":{...,"probe_rtt_ms":{"mean":0,"max":1,"samples":11,"hist":[10,1,0,0,0]},...}}

./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# # TYPE pulse_probe_rtt_ms histogram
# pulse_probe_rtt_ms_bucket{le="1"} 10
# pulse_probe_rtt_ms_bucket{le="5"} 11
# pulse_probe_rtt_ms_bucket{le="10"} 11
# pulse_probe_rtt_ms_bucket{le="50"} 11
# pulse_probe_rtt_ms_bucket{le="+Inf"} 11
# pulse_probe_rtt_ms_sum 1
# pulse_probe_rtt_ms_count 11
```

The three views carry the same numbers: `probe_rtt_ms mean=X
max=Y samples=N hist=[a,b,c,d,e]` at the end of the `METRICS`
line, a `probe_rtt_ms` object (`mean`/`max`/`samples`/`hist`)
in the `JSON` metrics object, and `pulse_probe_rtt_ms_mean` /
`max` / `samples` gauges plus a real `pulse_probe_rtt_ms`
histogram (cumulative buckets, `_sum`, `_count`) in
`PROMETHEUS`. A sample exactly at a bound lands in the higher
bucket, the same rule as the detection-latency histogram, so a
sample is never counted as faster than it was. Mean is `-` in
`METRICS` and `null` in `JSON` (0 in `PROMETHEUS`, where there is
no null) until a probe has been answered.

The same three caveats as the per-peer RTT apply: the clock has
millisecond resolution, so on loopback the histogram is nearly
all bucket 0; an ACK that arrives via an indirect probe adds a
sample that is an upper bound on the direct RTT, not a direct
measurement; and the histogram is local measurement — never
gossiped, never persisted, and it does not bump the table version
— so a restarted node starts at zero samples again. In
phi-accrual mode the histogram used to stay empty: the prober sent
the PING but created no pending entry (suspicion comes from phi,
not from a probe timeout, so there was nothing to escalate), so an
ACK matched no pending probe and no RTT sample was ever recorded
— the per-member `rtt_ms` was `null` there for the same reason.
Since 0.49.0 the phi-mode probe creates a pending entry marked
`rtt_only` — it exists only to match the ACK and measure the RTT,
never to escalate or suspect — so the histogram and the per-member
RTT are populated in phi mode exactly as in the fixed-timeout mode,
and suspicion still comes from phi alone. (In phi mode there are
no indirect probes, so the indirect-ACK caveat above never applies
there: every phi-mode sample is a direct measurement.)

## Worst probe RTT per member

The global histogram says the cluster has a slow tail, but not
which peer it belongs to — and the per-peer mean hides it: a peer
that usually answers in under a millisecond but sometimes takes
60 ms has a mean near 0. So each member also carries its worst
single probe round trip — the largest direct-probe RTT over all
answered probes — as `rtt_max_ms` in `JSON`, as a
`pulse_member_rtt_max_ms` gauge in `PROMETHEUS`, and (0.65.0) as
the fourth field of the `METRICS` `RTT` line:

```sh
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{"id":"127.0.0.1:17102",...,"rtt_ms":1,"rtt_mean_ms":0,"rtt_max_ms":60}],...}

./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# # TYPE pulse_member_rtt_max_ms gauge
# pulse_member_rtt_max_ms{member="127.0.0.1:17102"} 60

./pulse-ctl 127.0.0.1:18401 METRICS
# RTT 127.0.0.1:17102 1 0 60
```

The worst RTT only ever grows — a fast probe never erases the
worst one — and it is `null` in `JSON` (no gauge line in
`PROMETHEUS`) until the peer has answered a probe, always `null`
for self. A DEAD member keeps its worst RTT until GC, like its
last and mean, so the gauge is the last-known worst, not a live
one, for a dead member. It is local measurement like the rest of
the RTT: never gossiped, never persisted, and it does not bump
the table version.

## Per-member probe-RTT histogram

The worst RTT says a peer stalled once, but not whether it stalls
often — one 60 ms probe among a thousand sub-millisecond ones is
a different peer from one that sits at 10 ms all the time, and
the mean and the max together cannot tell them apart. So each
member also carries its answered probes as a histogram — the same
five buckets as the global probe-RTT histogram (<1, 1–4, 5–9,
10–49, ≥50 ms) — as a real histogram per member,
`pulse_member_probe_rtt_ms`, in `PROMETHEUS` (0.83.0):

```sh
./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# # TYPE pulse_member_probe_rtt_ms histogram
# pulse_member_probe_rtt_ms_bucket{member="127.0.0.1:17102",le="1"} 84
# pulse_member_probe_rtt_ms_bucket{member="127.0.0.1:17102",le="5"} 111
# pulse_member_probe_rtt_ms_bucket{member="127.0.0.1:17102",le="10"} 112
# pulse_member_probe_rtt_ms_bucket{member="127.0.0.1:17102",le="50"} 112
# pulse_member_probe_rtt_ms_bucket{member="127.0.0.1:17102",le="+Inf"} 113
# pulse_member_probe_rtt_ms_sum{member="127.0.0.1:17102"} 99
# pulse_member_probe_rtt_ms_count{member="127.0.0.1:17102"} 113
```

One histogram per member that has answered a probe, under the same
rule as the last/mean/max gauges: self never probes itself and a
peer never heard from has no series, a value of 0 is a real
sub-millisecond probe rather than a missing one, and a DEAD member
keeps its frozen histogram until GC, so the shape of the RTTs at
suspicion stays visible after the peer is gone. The buckets are
cumulative, a sample exactly at a bound lands in the higher bucket
like the global histogram, the `_sum` is the sum of the sampled
RTTs (the same sum the mean divides), and the `+Inf` bucket always
equals the `_count` and the `probes_answered` counter for the same
member. It is local measurement like the rest of the RTT: never
gossiped, never persisted, and it does not bump the table version.

The same histogram also rides as raw counts in the other two
surfaces: `JSON` carries it as `rtt_hist` on each member (0.84.0),
and `METRICS` as one `RTTHIST <id> [a,b,c,d,e]` line per member
that has answered a probe (0.85.0), after the `RTT` lines — raw
counts like `JSON`, not cumulative like `PROMETHEUS`, so the five
buckets sum to `probes_answered` for the same member:

```sh
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... probe_rtt_ms mean=0 max=1 samples=11 hist=[10,1,0,0,0] ...
# RTT 127.0.0.1:17102 1 0 1
# RTTHIST 127.0.0.1:17102 [10,1,0,0,0]
```

Self and a peer never heard from have no line, under the same rule
as the `RTT` line, and a DEAD member keeps its frozen histogram
until GC — the shape of the RTTs at suspicion, visible to a
text-protocol consumer without parsing `JSON` or scraping
Prometheus.

## Per-member probe counts

The RTT trio says how fast a peer answers, but not how often it
answers at all — a peer that answers one probe in ten has a fine
mean RTT and a terrible success rate, and a seed that never came
up looks identical to a peer this node never probed: both have
`rtt_ms` null and no `RTT` line. So each member also counts its
direct probes — how many this node sent, and how many were
answered — as `probes_sent` / `probes_answered` in `JSON`, one
`PROBES <id> <sent> <answered>` line per probed member after the
`RTT` lines in `METRICS`, and
`pulse_member_probes_sent_total` /
`pulse_member_probes_answered_total` counters in `PROMETHEUS`:

```sh
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{"id":"127.0.0.1:17102",...,"probes_sent":142,"probes_answered":139}],...}

./pulse-ctl 127.0.0.1:18401 METRICS
# PROBES 127.0.0.1:17102 142 139

./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# # TYPE pulse_member_probes_sent_total counter
# pulse_member_probes_sent_total{member="127.0.0.1:17102"} 142
# # TYPE pulse_member_probes_answered_total counter
# pulse_member_probes_answered_total{member="127.0.0.1:17102"} 139
```

Sent counts only direct PINGs from the probe cycle — the same
probes the RTT samples come from. An indirect probe (a PING this
node sends because another node asked it to with `PING_REQ`) is
not counted: its ACK goes back to the requester and adds no RTT
sample here either, so counting it as sent would drag the rate
down for a probe this node never judged. Answered increments
with the RTT sample, so it always equals the number of RTT
samples for the peer. In `JSON` both fields are always numbers,
never `null`: 0 sent for self (it never probes itself) and for a
peer never probed, and a peer probed but never answered — a seed
that never came up — shows sent climbing with answered 0, which
is the interesting case, not a missing value. In `METRICS` and
`PROMETHEUS` a member with 0 sent has no line or sample: an
absent line is how those surfaces say "never probed", the same
as the RTT line says "never answered". A DEAD member keeps its
counts until GC, like its RTT, so the counters are the
last-known counts, not live ones, for a dead member — how many
probes went unanswered just before it died. The counts are
local measurement like the RTT: never gossiped, never persisted,
and they do not bump the table version.

## Gossip traffic counters

The probe counts say how often a peer answers, but not what the
two nodes are actually saying to each other — a peer that never
answers still gets PINGs, JOINs, digests and SYNCs, and a peer
that answers everything still sends PING_REQs when a third peer
goes quiet. So each member also counts every gossip-protocol
message exchanged with it, by kind — PING, ACK, PING_REQ, JOIN,
GOSSIP, SYNC — sent and received separately, as a `traffic`
object per member in `JSON`, one
`TRAFFIC <id> sent=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N recv=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N`
line per member with any traffic after the `FLAPRATE` lines in
`METRICS`, and `pulse_member_traffic_sent_total` /
`pulse_member_traffic_recv_total` counters labelled by member and
kind in `PROMETHEUS`:

```sh
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{"id":"127.0.0.1:17102",...,"traffic":{"sent":{"ping":142,"ack":139,"ping_req":2,"join":1,"gossip":9,"sync":1},"recv":{"ping":139,"ack":142,"ping_req":1,"join":1,"gossip":8,"sync":1}}}],...}

./pulse-ctl 127.0.0.1:18401 METRICS
# TRAFFIC 127.0.0.1:17102 sent=ping:142,ack:139,ping_req:2,join:1,gossip:9,sync:1 recv=ping:139,ack:142,ping_req:1,join:1,gossip:8,sync:1

./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# # TYPE pulse_member_traffic_sent_total counter
# pulse_member_traffic_sent_total{member="127.0.0.1:17102",kind="ping"} 142
# pulse_member_traffic_sent_total{member="127.0.0.1:17102",kind="gossip"} 9
```

Sent counts on the attempt, like `probes_sent`: a failed send
still went out as far as this node knows, and the ACK that never
comes back is exactly what the success rate measures. Received
counts only messages that passed the shared-secret gate and
parsed: a dropped or malformed datagram is not traffic with the
peer, it is noise. The counts cover every place a message goes
out — the probe cycle's direct PING, the ACK answering a PING
and the ACK forwarded to a PING_REQ requester, the indirect PING
a PING_REQ triggers, the PING_REQs the probe cycle sends, the
startup, re-JOIN and peer-file-reload JOINs, the digest GOSSIP,
the full-table SYNC answering a JOIN or a digest, the periodic
anti-entropy SYNC, and the graceful-leave digest — so the
per-member totals and the node total (the sum over members, or
over kinds, in Prometheus) account for the whole wire.

In `JSON` the object is always present, always numbers, never
`null`: all six kinds ride on every member, even at 0, so a
consumer can read a kind without checking for its presence
first. Self never probes or gossips with itself, so its ping,
ack, ping_req and gossip are 0 — but it can carry join and sync
when it lists itself as a seed, since the startup JOIN goes to
every seed including itself and the JOIN handler answers with a
SYNC. In `METRICS` a member with no traffic at all has no line:
an absent line is how the text protocol says "never exchanged",
the same as the `PROBES` line says "never probed". In
`PROMETHEUS` a kind never exchanged has no series — one sample
per member and kind with a count above 0 — so a scraper sums
over kind for the per-member total, or over member for the node
total. A peer that was never heard from — a seed that never came
up — still has a line: sent ping climbing, every received count
0, which is the interesting case, not a missing value. A DEAD
member keeps its counts until GC, like its probe counts, so the
traffic that killed it stays visible after it is gone. The
counts are local measurement like the probe counts: never
gossiped, never persisted, and they do not bump the table
version. One edge: a PING_REQ from a sender this node never
heard of has no table entry to count against — PING, ACK, JOIN,
GOSSIP and SYNC all add the sender first, so that one recv is
missed, not invented.

## Per-member detection latency

The global latencies say how fast detection was on average — a
mean of ~200 ms across every suspicion this node ever raised —
but they cannot say which peer was slow to detect: one peer
usually suspected in 200 ms and another that once took over a
second look identical in the mean, and the ward-device use case
needs to know which device is the slow one. So each member also
carries its own detection latencies — the last, mean and worst
locally measured last-direct-contact -> SUSPECT latency
(`detect_ms` / `detect_mean_ms` / `detect_max_ms`, over
`detect_samples` suspicions) and SUSPECT -> DEAD duration
(`suspect_dead_ms` / `suspect_dead_mean_ms` /
`suspect_dead_max_ms`, over `suspect_dead_samples` deaths) — as
eight fields per member in `JSON`, one
`DETECT <id> <last_ms> <mean_ms> <max_ms> <samples>` line per
member with at least one locally measured suspicion and one
`SUSPECTDEAD <id> <last_ms> <mean_ms> <max_ms> <samples>` line
per member with at least one locally swept death, after the
`TRAFFIC` lines in `METRICS`, and
`pulse_member_detect_ms` / `pulse_member_detect_mean_ms` /
`pulse_member_detect_max_ms` / `pulse_member_detect_samples` and
`pulse_member_suspect_dead_ms` /
`pulse_member_suspect_dead_mean_ms` /
`pulse_member_suspect_dead_max_ms` /
`pulse_member_suspect_dead_samples` gauges in `PROMETHEUS`:

```sh
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{"id":"127.0.0.1:17102",...,"detect_ms":203,"detect_mean_ms":225,"detect_max_ms":300,"detect_samples":2,"suspect_dead_ms":301,"suspect_dead_mean_ms":301,"suspect_dead_max_ms":302,"suspect_dead_samples":2}],...}

./pulse-ctl 127.0.0.1:18401 METRICS
# DETECT 127.0.0.1:17102 203 225 300 2
# SUSPECTDEAD 127.0.0.1:17102 301 301 302 2

./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# # TYPE pulse_member_detect_ms gauge
# pulse_member_detect_ms{member="127.0.0.1:17102"} 203
# # TYPE pulse_member_suspect_dead_ms gauge
# pulse_member_suspect_dead_ms{member="127.0.0.1:17102"} 301
```

The two halves measure different things, and both are the
per-member split of the global latencies: the detect latency is
the time from the peer's last direct contact to the suspicion
this node raised itself — the same sample the global
`detect_latency_ms` counts — and the suspect-dead duration is
how long the peer then sat SUSPECT before the local sweep
declared it DEAD — the same sample the global
`suspect_to_dead_ms` counts, which should track
`--suspect-timeout-ms` (300 ms by default). A suspicion learned
from gossip adds a sample to neither half, like the global
latencies: there is no local last-contact to measure the detect
latency against, and a death learned from gossip directly never
reaches the sweep as SUSPECT. A suspicion first learned from
gossip still gets a suspect-dead sample once the sweep declares
it DEAD, since the sweep measures from when this node marked it
SUSPECT — the same rule the global `suspect_to_dead_ms` uses.

In `JSON` the last / mean / max are `null` until the first
sample lands, like `rtt_ms` / `rtt_mean_ms` / `rtt_max_ms`, and
the sample counts are always numbers, never `null`: 0 for self
(it never suspects itself) and for a peer never suspected or
never declared DEAD by the sweep. In `METRICS` a member with no
sample of a half has no line for that half: an absent line is
how the text protocol says "never measured", the same as the
`RTT` line says "never answered". In `PROMETHEUS` a member with
no sample has no series for that half. One asymmetry between
the halves: a peer never heard from before it was suspected has
no detect sample — it has no heartbeat gap to measure, never a
fabricated value — even though the global `detect_latency_ms`
counts that case with the node's uptime as the latency; but it
can still carry a suspect-dead sample, since the sweep measures
from when this node marked it SUSPECT. A DEAD member keeps its
values until GC, like its RTT and probe counts, so how long
detection took stays visible after the peer is gone. The values
are local measurement like the probe counts: never gossiped,
never persisted, and they do not bump the table version.

## Per-member refute latency

Since 1.27.0 each member carries its own split of the global
`refute_latency_ms` (1.26.0): how long that peer sat SUSPECT
before direct contact revived it — last, mean and worst over
its locally measured refutations, with the same five histogram
buckets (<100, 100-249, 250-499, 500-999, >=1000 ms; boundary
samples land in the higher bucket, buckets sum to samples).
`JSON` reports `refute_ms` / `refute_mean_ms` / `refute_max_ms`
(null until sampled), `refute_samples` (always a number) and
`refute_hist` (raw buckets or null); `METRICS` adds one
`REFUTE <id> <last> <mean> <max> <samples> [a,b,c,d,e]` line per
sampled member after the `SUSPECTDEAD` lines; `PROMETHEUS` adds
`pulse_member_refute_ms` / `_mean_ms` / `_max_ms` / `_samples`
gauges and a cumulative `pulse_member_refute_latency_ms`
histogram with `_sum`/`_count`, sampled members only. The same
values ride frozen on `WATCH` `SNAPSHOT` and `EVENT` lines and
in the persisted `<data-dir>/events` file as
`refute_ms=<ms> refute_mean_ms=<ms> refute_max_ms=<ms>
refute_samples=<n> refute_hist=[a,b,c,d,e]`, after the
suspect-dead aggregates and before `phi_hist`; replay restores
them and pre-1.27.0 lines load with none. A refutation learned
from gossip bumps the global `suspect_refuted` count but adds
no per-member (or global latency) sample, and a DEAD peer
coming back is a restart, not a refutation. Local measurement
only: never gossiped, never persisted in the member table, no
table-version bump; a DEAD member keeps its values until GC.

## Per-member detect / suspect-dead histograms

Since 1.28.0 each member's detection-latency and
suspect-to-dead splits carry the same five-bucket histogram
(<100, 100-249, 250-499, 500-999, >=1000 ms) as their globals
and the per-member refute split (1.27.0), so all three
per-member latency shapes read on one scale and a peer whose
detections are usually fast with a slow tail no longer reads
as its mean. `JSON` reports `detect_hist` /
`suspect_dead_hist` as raw buckets after the matching sample
count, null until sampled; `METRICS` appends `[a,b,c,d,e]` to
the `DETECT` / `SUSPECTDEAD` lines; `PROMETHEUS` adds
cumulative `pulse_member_detect_latency_ms` /
`pulse_member_suspect_dead_latency_ms` histograms with
`_sum`/`_count`, sampled members only. The raw buckets ride
frozen as `detect_hist=[a,b,c,d,e]` /
`suspect_dead_hist=[a,b,c,d,e]` after the matching aggregates
on `WATCH` `SNAPSHOT` and `EVENT` lines and in the persisted
`<data-dir>/events` file; replay restores them and
pre-1.28.0 lines load with none. Sampling is unchanged:
detect samples only a suspicion this node raised itself for a
peer it had heard from, suspect-dead only a death the local
sweep declared (including a gossip-learned suspicion), and a
transition learned from gossip directly adds no sample to
either. Local measurement only, never gossiped, no
table-version bump; a DEAD member keeps its histograms until
GC.

## Per-member phi histogram

Since 1.29.0 the per-member sampled phi window — the last 16
probe-cycle phi values `JSON` reports as `phi_history` — also
carries its shape as raw bucket counts on every surface, not
only as the cumulative `pulse_member_phi_history` histogram
`PROMETHEUS` has had since 0.52.0. The six buckets use the
same bounds (<=0.5, (0.5,1], (1,2], (2,4], (4,8], >8); a
sample exactly at a bound lands in that bound's bucket,
matching the Prometheus `le` semantics — unlike the latency
histograms above, where a boundary sample goes higher — and
the buckets sum to the window's sample count. This is a
window histogram, not a lifetime counter: as old samples
scroll out of the 16-slot ring the buckets move with them,
so it answers "how has phi been distributed lately", and
the raw count in a bucket is the difference of successive
Prometheus cumulative counts. `JSON` reports
`phi_hist_buckets` after `phi_history`, null when phi mode
is off, for self, without heartbeat history, or before the
first sample lands (never all zeros); `METRICS` appends
`[a,b,c,d,e,f]` to the `PHIHIST` line; the raw buckets ride
frozen as `phi_hist_buckets=[a,b,c,d,e,f]` after `phi_hist`
on `WATCH` `SNAPSHOT` and `EVENT` lines and in the persisted
`<data-dir>/events` file, so a replayed SUSPECTED shows how
many recent samples were already in the tail buckets when
the suspicion fired; replay restores them and pre-1.29.0
lines load with none. Sampling is unchanged — the prober
thread samples phi once per probe cycle in phi mode only —
and a DEAD member keeps its frozen buckets until GC, like
its phi history.

## Per-member probe-rate histogram

Since 1.30.0 the per-member sampled probe-rate window — the
last 16 windowed rates `JSON` reports as `probe_rate_history`
— also carries its shape as raw bucket counts on every
surface, not only as the cumulative
`pulse_member_probe_rate_history` histogram `PROMETHEUS` has
had since 0.74.0. The six buckets use the same bounds (<=0.5,
(0.5,0.75], (0.75,0.9], (0.9,0.95], (0.95,1], >1); a sample
exactly at a bound lands in that bound's bucket, matching the
Prometheus `le` semantics, and the buckets sum to the
window's sample count. The >1 bucket is always 0 — a success
rate cannot exceed 1 — and rides anyway so each raw count is
the difference of successive Prometheus cumulative counts,
the +Inf bucket included. This is a window histogram, not a
lifetime counter: as old samples scroll out of the 16-slot
ring the buckets move with them, so it answers "how has the
rate been distributed lately" — mostly pinned at 1.00, or
repeatedly dipping into the low buckets. `JSON` reports
`probe_rate_hist_buckets` after `probe_rate_history`, null
for self or before the first sample lands (never all zeros);
`METRICS` appends `[a,b,c,d,e,f]` to the `RATEHIST` line;
the raw buckets ride frozen as
`probe_rate_hist_buckets=[a,b,c,d,e,f]` after
`probe_rate_hist` on `WATCH` `SNAPSHOT` and `EVENT` lines and
in the persisted `<data-dir>/events` file, so a replayed
SUSPECTED shows how many recent samples were already in the
low buckets when the suspicion fired; replay restores them
and pre-1.30.0 lines load with none. Sampling is unchanged —
the prober thread samples the rate once per probe cycle for
ALIVE and SUSPECT peers — and a DEAD member keeps its frozen
buckets until GC, like its rate history. Completed suspect
durations already carried histograms (per-member
suspect-dead since 1.28.0, refute since 1.27.0); this closes
the same gap for the sampled rate window.

## Cluster last-gossip-age histogram

Since 1.31.0 the per-member last-gossip ages — `last_gossip_ms`
in `JSON`, `LASTGOSSIP` lines in `METRICS`,
`pulse_member_last_gossip_ms` gauges in `PROMETHEUS` — also
ride as one cluster-wide distribution, so "how much of the
cluster has stopped gossiping" is one read instead of
bucketing every member client-side. One sample per non-self
member heard gossiping from (a DEAD member counts until GC,
its age still growing, like its `LASTGOSSIP` line; a member
never heard gossiping from and self are excluded, never a
fabricated zero), in six buckets: <=100, (100,500],
(500,1000], (1000,5000], (5000,30000], >30000 ms. The bounds
span the 100 ms probe interval, the suspect-timeout scale and
the 10 s anti-entropy sync, so a healthy cluster piles into
the first buckets and a gossip stall walks right; an age
exactly at a bound lands in that bound's bucket, the
Prometheus `le` rule the phi/probe-rate histograms use.
`JSON` reports it in the metrics object as
`last_gossip_age_ms` (`{"members":N,"hist":[a,b,c,d,e,f]}`,
raw counts summing to `members`); `METRICS` carries one
`LASTGOSSIPHIST [a,b,c,d,e,f] <members>` line after the
`LASTGOSSIP` lines, same raw counts; `PROMETHEUS` carries the
cumulative `pulse_last_gossip_age_ms` histogram
(`le="100"` … `le="30000"`, `le="+Inf"`, `_sum` the ages
summed, `_count` the members counted), so each raw count is
the difference of successive cumulative counts. Always
present on all three — all zeros with 0 members before any
gossip arrives, like the global latency histograms. It is a
snapshot of current ages at read/scrape time, not a lifetime
counter: members move right as they go gossip-quiet and drop
back left when gossip resumes. Cluster-level, so it carries
no per-member `WATCH` `SNAPSHOT`/`EVENT` field — freezing the
whole distribution onto each member's event would duplicate
it; the per-member frozen `last_gossip_ms` already rides
there.

## Cluster last-seen-age histogram

Since 1.32.0 the per-member last-contact ages — `last_seen_ms`
in `JSON`, `LASTSEEN` lines in `METRICS`,
`pulse_member_last_seen_ms` gauges in `PROMETHEUS` — also
ride as one cluster-wide distribution, so "how much of the
cluster has gone quiet" is one read instead of bucketing
every member client-side. One sample per non-self member
heard from (a DEAD member counts until GC, its age still
growing, like its `LASTSEEN` line; a member never heard
from and self are excluded, never a fabricated zero), in
six buckets: <=100, (100,500], (500,1000], (1000,5000],
(5000,30000], >30000 ms — the same bounds as the cluster
last-gossip-age histogram (1.31.0), so contact silence and
gossip silence read on one scale and a peer in the right
buckets here but the left buckets there (or the reverse) is
visible at a glance. The bounds span the 100 ms probe
interval, the suspect-timeout scale and the 10 s
anti-entropy sync, so a healthy cluster piles into the
first buckets and a partition walks right; an age exactly
at a bound lands in that bound's bucket, the Prometheus
`le` rule. `JSON` reports it in the metrics object as
`last_seen_age_ms` (`{"members":N,"hist":[a,b,c,d,e,f]}`,
raw counts summing to `members`, before
`last_gossip_age_ms`); `METRICS` carries one
`LASTSEENHIST [a,b,c,d,e,f] <members>` line after the
`LASTSEEN` lines, same raw counts; `PROMETHEUS` carries
the cumulative `pulse_last_seen_age_ms` histogram
(`le="100"` … `le="30000"`, `le="+Inf"`, `_sum` the ages
summed, `_count` the members counted), so each raw count
is the difference of successive cumulative counts. Always
present on all three — all zeros with 0 members before
any contact, like the global latency histograms. It is a
snapshot of current ages at read/scrape time, not a
lifetime counter: members move right as they go quiet and
drop back left when contact resumes. Cluster-level, so it
carries no per-member `WATCH` `SNAPSHOT`/`EVENT` field —
freezing the whole distribution onto each member's event
would duplicate it; the per-member frozen `last_seen_ms`
already rides there.

## Cluster suspect-age histogram

Since 1.33.0 the per-member suspicion ages — `suspect_ms`
in `JSON`, `SUSPECT` lines in `METRICS`,
`pulse_member_suspect_ms` gauges in `PROMETHEUS` — also
ride as one cluster-wide distribution, so "how many
suspicions are about to time out" is one read instead of
bucketing every member client-side. One sample per
non-self `SUSPECT` member (`ALIVE`/`DEAD` excluded, like
the `SUSPECT` line; self excluded, never a fabricated
zero), in six buckets: <=50, (50,100], (100,200],
(200,300], (300,1000], >1000 ms — finer than the
last-seen/last-gossip histograms because a suspicion
normally lives under the 300 ms default
`--suspect-timeout-ms`, so the first buckets are fresh
suspicions, (200,300] is nearing that timeout, and past
300 ms means a longer configured timeout (or phi mode)
is keeping it `SUSPECT`; an age exactly at a bound lands
in that bound's bucket, the Prometheus `le` rule. `JSON`
reports it in the metrics object as `suspect_age_ms`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, before `last_seen_age_ms`); `METRICS`
carries one `SUSPECTHIST [a,b,c,d,e,f] <members>` line
after the `SUSPECT` lines, same raw counts; `PROMETHEUS`
carries the cumulative `pulse_suspect_age_ms` histogram
(`le="50"` … `le="1000"`, `le="+Inf"`, `_sum` the ages
summed, `_count` the members counted), so each raw count
is the difference of successive cumulative counts. Always
present on all three — all zeros with 0 members when
nobody is suspected, like the global latency histograms.
It is a snapshot of current ages at read/scrape time, not
a lifetime counter: a suspicion walks right until it
revives or goes `DEAD` and drops out. Cluster-level, so
it carries no per-member `WATCH` `SNAPSHOT`/`EVENT`
field — freezing the whole distribution onto each
member's event would duplicate it; the per-member frozen
`suspect_ms` already rides there.

## Cluster probe-rate histogram

Since 1.34.0 the per-member live windowed probe success rates
— `probe_rate` in `JSON`, `LOWRATE` lines in `METRICS`,
`pulse_member_probe_rate` gauges in `PROMETHEUS` — also ride
as one cluster-wide distribution, so "how much of the cluster
is answering badly right now" is one read instead of bucketing
every member client-side. One sample per non-self member with
at least one direct probe in its window (the per-member
`probe_rate` gate; `SUSPECT`/`DEAD` members keep their last
window rate until GC, like the gauge; self and never-probed
members excluded, never a fabricated zero), in six buckets:
<=0.5, (0.5,0.75], (0.75,0.9], (0.9,0.95], (0.95,1], >1 — the
same bounds as the per-member sampled-history histogram
(1.30.0), so the current shape and a member's sampled shape
read on one scale; a rate exactly at a bound lands in that
bound's bucket, the Prometheus `le` rule, and the >1 bucket is
structurally 0 since a rate never exceeds 1, kept so the raw
form diffs exactly against the cumulative counts. `JSON`
reports it in the metrics object as `probe_rate`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing to
`members`, before `suspect_age_ms`); `METRICS` carries one
`PROBERATEHIST [a,b,c,d,e,f] <members>` line after the
`LOWRATE` lines, same raw counts; `PROMETHEUS` carries the
cumulative `pulse_probe_rate` histogram (`le="0.5"` …
`le="1"`, `le="+Inf"`, `_sum` the rates summed to two
decimals, `_count` the members counted), so each raw count is
the difference of successive cumulative counts. Always present
on all three — all zeros with 0 members before any probe,
like the global latency histograms. It is a snapshot of
current rates at read/scrape time, not the sampled history
and not a lifetime counter: members walk left as a link turns
lossy and back right as it recovers. Cluster-level, so it
carries no per-member `WATCH` `SNAPSHOT`/`EVENT` field —
freezing the whole distribution onto each member's event would
duplicate it; the per-member frozen `probe_rate` already rides
there.

## Cluster phi histogram

Since 1.35.0 the per-member live phi values — `phi` in
`JSON`, `PHI` lines in `METRICS`, `pulse_member_phi` gauges
in `PROMETHEUS` — also ride as one cluster-wide
distribution, so "how much of the cluster is close to
suspicion right now" is one read instead of bucketing every
member client-side. One sample per non-self member with
heartbeat history (the per-member `phi` gate; `SUSPECT`/
`DEAD` members keep their phi growing from the last
heartbeat until GC, like the gauge; self and never-heard
members excluded, never a fabricated zero), in six
buckets: <=0.5, (0.5,1], (1,2], (2,4], (4,8], >8 — the same
bounds as the per-member sampled-history histogram
(1.29.0), so the current shape and a member's sampled shape
read on one scale; a phi exactly at a bound lands in that
bound's bucket, the Prometheus `le` rule. `JSON` reports it
in the metrics object as `phi`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, before `probe_rate`); `METRICS` carries one
`CLUSTERPHIHIST [a,b,c,d,e,f] <members>` line after the
`PHI` lines, same raw counts; `PROMETHEUS` carries the
cumulative `pulse_phi` histogram (`le="0.5"` … `le="8"`,
`le="+Inf"`, `_sum` the phi values summed to two decimals,
`_count` the members counted), so each raw count is the
difference of successive cumulative counts. Always present
on all three — all zeros with 0 members when phi mode is
off or before any heartbeat history, like the global
latency histograms. It is a snapshot of current phi at
read/scrape time, not the sampled history and not a
lifetime counter: members walk right as they go quiet and
back left as heartbeats resume. Cluster-level, so it
carries no per-member `WATCH` `SNAPSHOT`/`EVENT` field —
freezing the whole distribution onto each member's event
would duplicate it; the per-member frozen `phi` already
rides there.

## Cluster effective-threshold histogram

Since 1.76.0 the per-member adaptive bars —
`phi_threshold_effective` in `JSON`,
`PHITHRESHOLDEFFECTIVE` lines in `METRICS`,
`pulse_member_phi_threshold_effective` gauges in
`PROMETHEUS` — also ride as one cluster-wide distribution,
so "how much of the cluster is judged above the floor
right now" is one read instead of bucketing every member
client-side. One sample per non-self member, no heartbeat
history needed (a peer with none yet carries the
configured floor, the threshold that would fire, exactly
as the per-member value reports it; `SUSPECT`/`DEAD`
members keep their last bar until GC; self excluded), in
six buckets: <=2, (2,4], (4,6], (6,8], (8,10], >10 — 8 is
the default configured floor, so an unadapted peer at the
default lands in (6,8], a peer whose healthy envelope
lifted its bar (envelope below the floor, plus the 2.0
margin) lands in (8,10], and >10 means a floor configured
above the default; the 2/4/6 bounds split the low floors a
LAN deployment might configure. A bar exactly at a bound
lands in that bound's bucket, the Prometheus `le` rule.
`JSON` reports it in the metrics object as
`phi_threshold_effective`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, after `phi`, before `probe_rate`); `METRICS`
carries one `PHITHRESHOLDEFFECTIVEHIST [a,b,c,d,e,f]
<members>` line after the `PHITHRESHOLDEFFECTIVE` lines
and before `CLUSTERPHIHIST`, same raw counts;
`PROMETHEUS` carries the cumulative
`pulse_phi_threshold_effective` histogram (`le="2"` …
`le="10"`, `le="+Inf"`, `_sum` the bars summed to two
decimals, `_count` the members counted) after the
per-member gauge and before `pulse_phi`, so each raw
count is the difference of successive cumulative counts.
Always present on all three — all zeros with 0 members
when not adapting, like `pulse_phi` with phi mode off
(the per-member lines/gauge are absent then; the zero
histogram is how the cluster shape says the same). It is
a snapshot of current bars at read/scrape time, not a
lifetime counter: members walk right as their envelopes
lift their bars and back left as the envelope decays or
resets. Cluster-level, so it carries no per-member
`WATCH` `SNAPSHOT`/`EVENT` field — freezing the whole
distribution onto each member's event would duplicate it;
the per-member frozen `phi_threshold_effective` already
rides there (1.73.0).

## Cluster envelope-headroom histogram

Since 1.77.0 the spare each peer is judged with — its
effective bar (`phi_threshold_effective`, 1.76.0) minus
its healthy envelope, the highest phi it showed while
answering — also rides as one cluster-wide distribution,
so "how much of the cluster is judged at its own margin
right now, and how much is floor-driven with spare to
burn" is one read instead of subtracting envelope from
bar per member client-side (the envelope itself rides on
no surface, so the subtraction was not even possible
from outside). One sample per non-self member, no
heartbeat history needed (a peer with none yet has
envelope 0, so its headroom reads the floor — exactly
the spare the floor gives a peer that never peaked;
`SUSPECT`/`DEAD` members keep their last envelope until
GC, a reset envelope reading the floor again; self
excluded), in six buckets: <=2, (2,3], (3,4], (4,6],
(6,8], >8. The headroom is never below the 2.0 adaptive
margin, so <=2 is that margin itself — an
envelope-driven bar, a peer judged just above its own
peak — while a peer sitting right is floor-driven, its
envelope far below the floor; a peer with no envelope
yet reads the floor itself, 8 at the default in (6,8],
and >8 means a floor configured above the default. A
headroom exactly at a bound lands in that bound's
bucket, the Prometheus `le` rule. `JSON` reports it in
the metrics object as `phi_envelope_headroom`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts
summing to `members`, after `phi_threshold_effective`,
before `probe_rate`); `METRICS` carries one
`PHIENVELOPEHEADROOMHIST [a,b,c,d,e,f] <members>` line
after the `PHITHRESHOLDEFFECTIVEHIST` line and before
`CLUSTERPHIHIST`, same raw counts; `PROMETHEUS` carries
the cumulative `pulse_phi_envelope_headroom` histogram
(`le="2"` … `le="8"`, `le="+Inf"`, `_sum` the headrooms
summed to two decimals, `_count` the members counted)
after `pulse_phi_threshold_effective` and before
`pulse_phi`, so each raw count is the difference of
successive cumulative counts. Always present on all
three — all zeros with 0 members when not adapting,
like `phi_threshold_effective` beside it. It is a
snapshot of current headroom at read/scrape time, not a
lifetime counter: members walk left as their envelopes
climb toward the floor and back right as the envelope
decays or resets. Cluster-level, so it carries no
per-member `WATCH` `SNAPSHOT`/`EVENT` field.

## Per-member effective-threshold history

Since 1.78.0 the adaptive bar each peer is judged against
also rides as a sampled history, the treatment `phi`
(0.47.0) and probe rate (0.71.0) already had: the prober
samples `phi_adaptive_threshold(floor, healthy_max)` once
per probe cycle while the peer is `ALIVE` under
`--phi-adaptive`, after the envelope folds that cycle's
phi in — so the latest sample is the bar that cycle was
judged against — into a 16-sample ring, and `JSON` reports
it per member as `phi_threshold_effective_history`
(`[[age_ms, bar], ...]` pairs, oldest first, `age_ms` the
ms since the node started, bars to two decimals, after
`phi_threshold_effective`, before the seed-rejoin
fields). A bar that only just lifted now reads differently
from one lifted for a minute, and the decay back toward
the floor as the envelope washes out is visible sample by
sample instead of only in the live value. Same gate as the
live bar: null when the node does not adapt (or phi mode
is off) and for self, never a fabricated empty history;
`[]` for a peer no probe cycle has sampled yet; the
samples read the configured floor before any envelope is
learned, exactly as the live bar does. Sampling stops at
suspicion — the envelope resets there, so sampling
`SUSPECT`/`DEAD` would push the lifted bar out of the
bounded ring with floor samples — and a `SUSPECT`/`DEAD`
member keeps its frozen history until GC. The samples are
taken by the prober thread, never by a control-plane read:
polling `JSON` does not move the history it is reading.
Local measurement only — never gossiped, never persisted.

Since 1.79.0 the same sampled bars also ride as a summary
beside the other history summaries, so a text/scraper
consumer need not parse the list to alert on a lifted bar:
`METRICS` carries one `PHITHRESHOLDEFFECTIVEHISTORY <id>
<latest> <max> <samples> [a,b,c,d,e,f]` line per sampled
member after the `PHIHIST` lines — latest the most recent
probe-cycle sample, max the highest bar in the window (a
bar that lifted and decayed still shows), raw buckets on
the cluster histogram's bounds (<=2, (2,4], (4,6], (6,8],
(8,10], >10) summing to samples — and `PROMETHEUS` carries
`pulse_member_phi_threshold_effective_history_latest` /
`_max` / `_samples` gauges plus the cumulative
`pulse_member_phi_threshold_effective_history` histogram
(`le="2"` … `le="10"`, `le="+Inf"`, `_sum` the sampled
bars summed, `_count` the samples) after
`pulse_member_phi_history`, each raw count the difference
of successive cumulative counts. Same gate as the live
bar: `--phi-adaptive` and phi mode on, non-self, at least
one sample — no heartbeat history needed, so the floor
samples before any envelope is learned summarise too;
`SUSPECT`/`DEAD` members keep the frozen summary until
GC; absent entirely, HELP/TYPE included, when not
adapting, never a fabricated zero.

Since 1.80.0 the same summary also rides the `WATCH`
stream, so a watcher need not poll `METRICS` mid-incident
to see how a peer's bar climbed: `SNAPSHOT` lines trail
it live as `phi_threshold_effective_hist=<latest> <max>
<samples>` plus
`phi_threshold_effective_hist_buckets=[a,b,c,d,e,f]`
after the live `phi_threshold_effective`, and `EVENT`
lines (and the persisted events file, so replay after a
restart restores it) freeze it after
`phi_threshold_effective` and before
`seed_rejoin_pending` — a replayed `SUSPECTED` shows the
climb behind the threshold that fired it, not just that
threshold. Same gate as the `METRICS`/`PROMETHEUS`
summary: `--phi-adaptive` and phi mode on, non-self, at
least one sample, floor samples included; sampling
stops at suspicion, so the frozen ring still holds the
pre-suspicion climb; absent, never a fabricated zero,
when not adapting, unsampled, or on a persisted line
written before 1.80.0.

Since 1.81.0 the sampled pairs themselves also ride the
`WATCH` stream, so a watcher sees when each lift landed
and how fast the bar decayed, not only the summary:
`SNAPSHOT` lines trail
`phi_threshold_effective_hist_list=[[age_ms,bar],...]`
live (oldest first, `age_ms` the ms since the node
started, bars to two decimals, after the summary
buckets — the `phi_hist_list` treatment), and `EVENT`
lines (and the persisted events file, so replay after a
restart restores it) freeze it after the summary
buckets and before `seed_rejoin_pending` — a replayed
`SUSPECTED` shows the whole pre-suspicion climb sample
by sample. Same gate as the summary: `--phi-adaptive`
and phi mode on, non-self, at least one sample, floor
samples included; sampling stops at suspicion, so the
frozen ring still holds that climb; absent, never a
fabricated empty list, when not adapting, unsampled,
or on a persisted line written before 1.81.0, and a
malformed persisted list is dropped whole rather than
partially kept. The `WATCH` and persisted-line buffers
grow from 4096 to 8192 bytes so the 16-pair list cannot
truncate a fully frozen line mid-field.

## Per-member envelope-headroom history

Since 1.82.0 the spare each peer is judged with also
rides as a sampled history beside the bar history
(1.78.0): the prober samples the envelope headroom —
`phi_adaptive_threshold(floor, healthy_max)` minus
`healthy_max` — at the same instant as the bar, once per
probe cycle while the peer is `ALIVE` under
`--phi-adaptive`, after the envelope folds that cycle's
phi in, into a 16-sample ring, and `JSON` reports it per
member as `phi_envelope_headroom_history`
(`[[age_ms, headroom], ...]` pairs, oldest first,
`age_ms` the ms since the node started, headrooms to two
decimals, after `phi_threshold_effective_history`,
before the seed-rejoin fields). The ages pair sample for
sample with the bar list, so each sampled bar reads
against the spare it was judged with — which the bar
list alone cannot show, the envelope itself riding on no
surface. A sample reading the floor is a peer with no
envelope learned yet; a sample at exactly the 2.0
adaptive margin is an envelope-driven bar, judged just
above its own peak; between them the spare shrinks as
the envelope climbs toward the floor and grows back as
it decays. Same gate as the bar history: null when the
node does not adapt (or phi mode is off) and for self,
never a fabricated empty history; `[]` for a peer no
probe cycle has sampled yet. Sampling stops at
suspicion — the envelope resets there, so sampling
`SUSPECT`/`DEAD` would push the interesting margin
samples out of the bounded ring with floor readings —
and a `SUSPECT`/`DEAD` member keeps its frozen history
until GC. The samples are taken by the prober thread,
never by a control-plane read: polling `JSON` does not
move the history it is reading. Local measurement only
— never gossiped, never persisted.

Since 1.83.0 the same sampled headrooms are also
summarised for text/scraper consumers, the
threshold-history summary treatment (1.79.0) with
minimum instead of maximum — headroom fails downward,
so the minimum is the tightest spare in the window and
a min of exactly 2.00 means the peer was judged at its
margin at some sample. `METRICS` carries one
`PHIENVELOPEHEADROOMHISTORY <id> <latest> <min>
<samples> [a,b,c,d,e,f]` line per sampled member after
the `PHITHRESHOLDEFFECTIVEHISTORY` lines, raw buckets
on the cluster headroom bounds (<=2, (2,3], (3,4],
(4,6], (6,8], >8) summing to samples; `PROMETHEUS`
carries `pulse_member_phi_envelope_headroom_history_latest`
/ `_min` / `_samples` gauges plus the cumulative
`pulse_member_phi_envelope_headroom_history` histogram
(`le` 2/3/4/6/8/+Inf, `_sum`/`_count`, the `+Inf`
bucket equalling `_count` and `_samples`) after
`pulse_member_phi_threshold_effective_history`. Same
gate as the bar summary: `--phi-adaptive` only,
non-self, at least one sample (no heartbeat history
needed, floor samples included), frozen for
`SUSPECT`/`DEAD` until GC, and absent entirely —
HELP/TYPE included, never a fabricated zero — when the
node does not adapt.

Since 1.84.0 the same summary also rides the `WATCH`
stream, the threshold-history summary treatment
(1.80.0) with minimum instead of maximum: it trails
`SNAPSHOT` lines live as
`phi_envelope_headroom_hist=<latest> <min> <samples>`
plus `phi_envelope_headroom_hist_buckets=[a,b,c,d,e,f]`
after the threshold-history list, and freezes on
`EVENT` lines and the persisted events file after the
threshold-history list, before `seed_rejoin_pending`,
so a replayed `SUSPECTED` shows how much spare the
peer was judged with before the suspicion — a min of
exactly 2.00 means it was judged at its margin at some
sample — not just the bar that fired it. Same gate as
the summary: `--phi-adaptive` only, non-self, at least
one sample, frozen for `SUSPECT`/`DEAD` until GC, and
absent — never a fabricated zero — when not adapting,
unsampled, or on a persisted line written before
1.84.0.

Since 1.85.0 the sampled pairs themselves also ride
the `WATCH` stream, the threshold-history list
treatment (1.81.0): they trail `SNAPSHOT` lines live
as `phi_envelope_headroom_hist_list=[[age_ms,
headroom],...]` after the summary buckets, oldest
first with ages pairing sample for sample with the
bar list, and freeze on `EVENT` lines and the
persisted events file after the summary buckets,
before `seed_rejoin_pending`, so a replayed
`SUSPECTED` shows when the spare tightened to the
2.00 margin and how fast it recovered, not just its
latest/minimum. Same gate as the summary:
`--phi-adaptive` only, non-self, at least one
sample, frozen for `SUSPECT`/`DEAD` until GC, and
absent — never a fabricated empty list — when not
adapting, unsampled, or on a persisted line written
before 1.85.0; a malformed persisted list is dropped
whole, never partially kept.

Since 1.86.0 `JSON` also reports the time at margin
over that sampled window, so how long a peer has been
judged at its 2.0 margin is one read instead of a
client-side count over the pairs:
`phi_envelope_headroom_margin_samples` counts the
sampled headrooms sitting at the 2.0 adaptive margin
itself (within float subtraction noise; headroom
never falls below the margin, so this is also the
<=2 histogram bucket's count) and
`phi_envelope_headroom_margin_share` is their share
of the sampled window to four decimals, exact for the
16-sample ring, both after
`phi_envelope_headroom_history`, before the
seed-rejoin fields. Same gate as the history:
`--phi-adaptive` only, non-self, frozen for
`SUSPECT`/`DEAD` until GC with the ring they
summarise, and null — never a fabricated zero — when
not adapting and before the first sample lands (no
window, so no share).

Since 1.87.0 the same count/share also ride the text
and scraper surfaces, so alerting on a peer living at
its margin needs no JSON parse: `METRICS` carries one
`PHIENVELOPEHEADROOMMARGIN <id> <margin_samples>
<share>` line per sampled member after the
`PHIENVELOPEHEADROOMHISTORY` lines, and `PROMETHEUS`
the `pulse_member_phi_envelope_headroom_margin_samples`
and `_share` gauges after
`pulse_member_phi_envelope_headroom_history`, share
to four decimals like `JSON`. Same gate:
`--phi-adaptive` only, non-self, at least one sample,
frozen for `SUSPECT`/`DEAD` until GC, and absent
entirely — HELP/TYPE included — when not adapting.

Since 1.88.0 the same count/share also ride the
`WATCH` stream, the headroom summary/list treatment
(1.84.0/1.85.0): they trail `SNAPSHOT` lines live as
`phi_envelope_headroom_margin=<margin_samples>
<share>` after the headroom list, and freeze on
`EVENT` lines and the persisted events file after
the headroom list, before `seed_rejoin_pending`, so
a replayed `SUSPECTED` shows how long the peer had
been judged at its 2.0 margin before the suspicion,
not just the pairs it could be counted from. Same
gate as the summary: `--phi-adaptive` only,
non-self, at least one sample, frozen for
`SUSPECT`/`DEAD` until GC, and absent — never a
fabricated zero — when not adapting, unsampled, or
on a persisted line written before 1.88.0.

Since 1.89.0 the sampled windows also aggregate
cluster-wide, so how much of the cluster is judged at
its margin right now is one read instead of a
client-side sum over members: `JSON` reports it in the
metrics object as `phi_envelope_headroom_margin`
(`{"members":N,"margin_samples":M,"samples":S,
"share":X}`, after `phi_envelope_headroom`, before
`probe_rate`), `METRICS` carries one
`PHIENVELOPEHEADROOMMARGINHIST <members>
<margin_samples> <samples> <share>` line after the
per-member `PHIENVELOPEHEADROOMMARGIN` lines, and
`PROMETHEUS` the
`pulse_phi_envelope_headroom_margin_members` /
`_margin_samples` / `_total_samples` / `_share` gauges
after the per-member margin gauges — members the
sampled non-self members, margin_samples the
exact-margin samples summed over their windows, samples
every sampled headroom summed, share their ratio to
four decimals. Same gate: `--phi-adaptive` only,
sampled members only (an unsampled peer has no window
to weigh), frozen for `SUSPECT`/`DEAD` until GC, self
excluded, and always present all-zero when not
adapting, like the cluster headroom histogram
(1.77.0); cluster-level, so it carries no per-member
`WATCH` `SNAPSHOT`/`EVENT` field. A snapshot of the
sampled windows at read/scrape time, not a lifetime
counter: members walk in as their first sample lands
and out at GC.

Since 1.90.0 a watcher gets the same aggregate without
summing the per-member fields: it trails the `WATCH`
header at connect time and the snapshot `END` line read
fresh at the bracket's close, as
`phi_envelope_headroom_margin_cluster=<members>
<margin_samples> <samples> <share>` after
`seed_rejoin_pending` — cluster state once per bracket,
not repeated on `SNAPSHOT`/`EVENT` lines, like the
pending seed-retry count (1.62.0/1.69.0), so the header
and `END` readings can differ only if a sample lands
while the snapshot is being sent. Same gate as the
per-member `WATCH` margin field (1.88.0):
`--phi-adaptive` only, sampled members only, frozen
for `SUSPECT`/`DEAD` until GC, self excluded, all-zero
while adapting before any sample lands, and absent —
never a fabricated zero — when not adapting, unlike
the always-present aggregate on the polled surfaces
above.

Since 1.91.0 the aggregate is also frozen at every
event while adapting, as
`phi_envelope_headroom_margin_cluster=<members>
<margin_samples> <samples> <share>` on `EVENT` and
persisted lines after the per-member margin field and
before `seed_rejoin_pending`, like the pending
seed-retry count (1.71.0) — so a replayed
`SUSPECTED`/`DEAD` shows how much of the cluster was
judged at its margin when the transition happened,
not just the event member's own window or the
connect-time header reading. Cluster-level, so it
rides every event whoever its member is, self and
gone included, all-zero before any sample lands;
sampled members only, `SUSPECT`/`DEAD` frozen until
GC, self excluded from the sums, and absent — never
a fabricated zero — when not adapting or on a
persisted line written before 1.91.0.

Since 1.92.0/1.93.0 the aggregate also trails the
remaining stream-control lines after
`seed_rejoin_pending`, read fresh when each line fires:
the idle `HEARTBEAT` and the `GAP` line (1.92.0), and
the final `ERR gap` line and the one-shot `OK paused` /
`OK resumed` replies (1.93.0) — so an idle watcher, a
reconnecting watcher, a dropped consumer and an operator
pausing a stream on a separate connection all learn how
much of the cluster is judged at its margin from the
line already in front of them, without polling or
reconnecting. Same gate as the header field:
`--phi-adaptive` only, sampled members only, frozen for
`SUSPECT`/`DEAD` until GC, self excluded, all-zero
while adapting before any sample lands, and absent —
never a fabricated zero — when not adapting, like the
pending seed-retry count on those lines
(1.63.0-1.65.0).

Since 1.94.0 the aggregate also trails the one-shot
`OK` `LEAVE`/`META`/`RELOAD` replies after
`seed_rejoin_pending`, read fresh at reply time — so an
operator force-removing a member, annotating the node
or reloading the peer file mid-incident learns how much
of the cluster is judged at its margin from the reply
already in front of them, without a second poll. Same
gate as the header field: `--phi-adaptive` only,
sampled members only, frozen for `SUSPECT`/`DEAD`
until GC, self excluded, all-zero while adapting
before any sample lands, and absent — never a
fabricated zero — when not adapting, like the pending
seed-retry count on those replies (1.67.0); a refused
command trails it too since 1.95.0.

Since 1.95.0 the aggregate also trails every `ERR` reply
after `seed_rejoin_pending`, read fresh at reply time —
unknown/empty commands, `LEAVE`/`META`/`RELOAD` errors,
`WATCH` pause/resume and filter refusals and
watch-not-supported — so an operator who just mistyped a
command mid-incident learns how much of the cluster is
judged at its margin from the refusal already in front of
them, without a second poll. Same gate as the header
field: `--phi-adaptive` only, sampled members only,
frozen for `SUSPECT`/`DEAD` until GC, self excluded,
all-zero while adapting before any sample lands, and
absent — never a fabricated zero — when not adapting,
like the pending seed-retry count on those replies
(1.66.0); the `ERR gap` line already trails it (1.93.0)
through its own formatter and does not gain it twice.

Since 1.96.0 the aggregate also trails the one-shot
`END` lines after `seed_rejoin_pending`, read fresh at
reply close — `MEMBERS`/`PEERS` (1.68.0) and
`STATUS`/`METRICS`/`JSON`/`PROMETHEUS` (1.70.0) — so a
consumer keying off the terminator rather than the body
learns how much of the cluster is judged at its margin
at the reply's close, without a second poll; and
`MEMBERS`/`PEERS`/`STATUS` carry no aggregate in their
bodies at all. Same gate as the header field:
`--phi-adaptive` only, sampled members only, frozen for
`SUSPECT`/`DEAD` until GC, self excluded, all-zero
while adapting before any sample lands, and absent —
never a fabricated zero — when not adapting, like the
pending seed-retry count on those lines
(1.68.0/1.70.0); the `WATCH` snapshot `END` already
trails it (1.90.0) through the same formatter and does
not gain it twice.

Since 1.97.0 the aggregate also trails the `STATUS`
body line after `seed_rejoin_pending`, read from the
same snapshot as the member counts — so the one-line
health check an operator already polls, and any
first-line-only consumer, learns how much of the
cluster is judged at its margin without reading to
the `END` terminator, which keeps its own copy
(1.96.0) read fresh at reply close. Same gate as the
header field: `--phi-adaptive` only, sampled members
only, frozen for `SUSPECT`/`DEAD` until GC, self
excluded, all-zero while adapting before any sample
lands, and absent — never a fabricated zero — when
not adapting, like the pending seed-retry count on
that line (1.60.0).

Since 1.98.0 the aggregate also rides at the `JSON`
top level as `phi_envelope_headroom_margin_cluster`
(`{"members":N,"margin_samples":N,"samples":N,
"share":X}`) after `seed_rejoin_pending`, before
`members` — the header mirrors the `STATUS` fields
(1.61.0), so a header-only consumer gets the same
reading the `STATUS` body line gives (1.97.0) without
digging into the metrics object. It is computed once
from the reply snapshot and reused for the
metrics-object copy (1.89.0, kept), so the two always
agree. Same gate: `--phi-adaptive` only, sampled
members only, frozen for `SUSPECT`/`DEAD` until GC,
self excluded, all-zero while adapting before any
sample lands, and null — never a fabricated zero
object — when not adapting, while the metrics copy
stays always present, all zeros then.

Since 1.99.0 the aggregate also trails the node's own
periodic log `STATUS` line after `seed_rejoin_pending`
-- the line an operator tailing the log without a
control connection reads, which already trails the
pending seed-retry count -- so the log alone says how
much of the cluster is judged at its margin, matching
the control `STATUS` body line (1.97.0). It is read
from the same table snapshot as the alive/suspect/dead
counts. Same gate: `--phi-adaptive` only, sampled
members only, frozen for `SUSPECT`/`DEAD` until GC,
self excluded, all-zero while adapting before any
sample lands, and absent -- never a fabricated zero --
when not adapting, like the pending seed-retry count
on that line.

## Cluster RTT-mean histogram

Since 1.36.0 the per-member mean probe RTTs — `rtt_mean_ms`
per member in `JSON`, the mean field of the `RTT` lines in
`METRICS`, `pulse_member_rtt_mean_ms` gauges in
`PROMETHEUS` — also ride as one cluster-wide distribution,
so "how much of the cluster is answering slowly right now"
is one read instead of bucketing every member client-side.
One sample per non-self member that has answered at least
one probe (the per-member mean gate; `SUSPECT`/`DEAD`
members keep their last mean until GC, like the gauge; self
and never-answered members excluded, never a fabricated
zero), in six buckets: <=1, (1,5], (5,10], (10,50],
(50,100], >100 ms — the first four bounds on the probe-RTT
sample scale, plus 100 ms, the default ack timeout, so the
last bucket is means averaging answers too late for the
direct probe; a mean exactly at a bound lands in that
bound's bucket, the Prometheus `le` rule (unlike the sample
histogram, where a 1 ms sample lands in 1-4). `JSON`
reports it in the metrics object as `rtt_mean_ms`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, before `phi`); `METRICS` carries one
`RTTMEANHIST [a,b,c,d,e,f] <members>` line after the `RTT`
lines, same raw counts; `PROMETHEUS` carries the cumulative
`pulse_rtt_mean_ms` histogram (`le="1"` … `le="100"`,
`le="+Inf"`, `_sum` the means summed, `_count` the members
counted), so each raw count is the difference of successive
cumulative counts. Always present on all three — all zeros
with 0 members before any probe is answered, like the
global latency histograms. It is a snapshot of current
means at read/scrape time, not the lifetime probe-RTT
sample histogram (`probe_rtt_ms` / `pulse_probe_rtt_ms`,
which buckets every answered probe): members walk right as
their links slow and back left as they recover.
Cluster-level, so it carries no per-member `WATCH`
`SNAPSHOT`/`EVENT` field — freezing the whole distribution
onto each member's event would duplicate it; the per-member
frozen `rtt_mean_ms` already rides there.

## Cluster flap-count histogram

Since 1.37.0 the per-member lifetime flap counts —
`flap_count` per member in `JSON`, the count field of the
`FLAP` lines in `METRICS`, `pulse_member_flap_count_total`
counters in `PROMETHEUS` — also ride as one cluster-wide
distribution, so "how much of the cluster keeps flapping"
is one read instead of bucketing every member client-side.
One sample per non-self member, never-flapped members
included at 0: `flap_count` is always a number, never null,
so 0 is a real reading — unlike the age/rate/phi
histograms (1.31.0-1.36.0), which exclude members whose
value is undefined. `SUSPECT`/`DEAD` members keep their
count until GC, like the `FLAP` line; self is excluded,
since a node never suspects itself and would only inflate
the never-flapped bucket. Six buckets: <=0, (0,1], (1,3],
(3,5], (5,10], >10 — never, once, a few, several, many,
chronic; a count exactly at a bound lands in that bound's
bucket, the Prometheus `le` rule. `JSON` reports it in the
metrics object as `flap_count`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, before `rtt_mean_ms`); `METRICS` carries one
`FLAPHIST [a,b,c,d,e,f] <members>` line after the `FLAP`
lines, same raw counts; `PROMETHEUS` carries the cumulative
`pulse_flap_count` histogram (`le="0"` … `le="10"`,
`le="+Inf"`, `_sum` the lifetime flaps summed across the
counted members, `_count` the members counted), so each
raw count is the difference of successive cumulative
counts. Always present on all three — all zeros with 0
members when the table holds only self. It is a snapshot
of the lifetime counts at read/scrape time, not the recent
`flaps_10m` window: members only walk right as they flap,
and a member that flapped long ago stays right, which is
what separates chronic instability from a peer flapping
right now (that is `flaps_10m` / the flap-rate alert).
Cluster-level, so it carries no per-member `WATCH`
`SNAPSHOT`/`EVENT` field — freezing the whole distribution
onto each member's event would duplicate it; the per-member
frozen `flap_count` already rides there.

## Cluster flaps-10m histogram

Since 1.38.0 the per-member recent flap counts —
`flaps_10m` per member in `JSON`, the recent field of the
`FLAP` lines in `METRICS`, `pulse_member_flaps_10m` gauges
in `PROMETHEUS` — also ride as one cluster-wide
distribution, so "how much of the cluster is flapping
right now" is one read instead of bucketing every member
client-side. One sample per non-self member, quiet members
included at 0: `flaps_10m` is always a number, never null,
so 0 is a real reading, and a member whose flaps all aged
out of the 10-minute window reads 0 here while its
lifetime count stays right in the flap-count histogram —
that difference is exactly chronic instability versus
flapping right now. `SUSPECT`/`DEAD` members keep their
recent count until GC or until the window slides past it,
like the `FLAP` line; self is excluded, since a node never
suspects itself and would only inflate the quiet bucket.
Six buckets: <=0, (0,1], (1,3], (3,5], (5,10], >10 — the
same bounds as the lifetime flap-count histogram (1.37.0),
so the two shapes read on one scale; the recent count
saturates at the 16-slot ring, so >10 is reachable but
capped. A count exactly at a bound lands in that bound's
bucket, the Prometheus `le` rule. `JSON` reports it in the
metrics object as `flaps_10m`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, after `flap_count`, before `rtt_mean_ms`);
`METRICS` carries one `FLAPS10MHIST [a,b,c,d,e,f]
<members>` line after the `FLAPHIST` line, same raw
counts; `PROMETHEUS` carries the cumulative
`pulse_flaps_10m` histogram (`le="0"` … `le="10"`,
`le="+Inf"`, `_sum` the recent flaps summed across the
counted members, `_count` the members counted), so each
raw count is the difference of successive cumulative
counts. Always present on all three — all zeros with 0
members when the table holds only self. It is a snapshot
of the recent window at read/scrape time, not the lifetime
counts: members walk right as they flap and settle back
left as their flaps age out. Cluster-level, so it carries
no per-member `WATCH` `SNAPSHOT`/`EVENT` field — freezing
the whole distribution onto each member's event would
duplicate it; the per-member frozen `flaps_10m` already
rides there.

## Cluster traffic-totals histograms

Since 1.39.0 the per-member lifetime gossip traffic totals
— the `traffic` object per member in `JSON`, the `TRAFFIC`
lines in `METRICS`, the `pulse_member_traffic_sent_total` /
`pulse_member_traffic_recv_total` counters in `PROMETHEUS`
— also ride as two cluster-wide distributions, sent and
received separately on one scale, so "how much of the
cluster do we actually talk to, and how much of it never
answers" is one read instead of bucketing every member
client-side. One sample per non-self member in each
direction, members never exchanged with included at 0: the
totals are always numbers, never null, so 0 is a real
reading — and the pair is the point, since a peer probed
but never heard from climbs the sent shape while sitting
at <=0 received, which neither shape says alone.
`SUSPECT`/`DEAD` members keep their totals until GC, like
the `TRAFFIC` line; self is excluded, since its only
traffic is its own startup `JOIN`/`SYNC` when it lists
itself as a seed. Six buckets on a decade scale: <=0,
(0,10], (10,100], (100,1000], (1000,10000], >10000 —
lifetime message counts span orders of magnitude, from a
peer just joined to one talked to for the node's whole
life, so linear bounds would pile everyone into one end. A
total exactly at a bound lands in that bound's bucket, the
Prometheus `le` rule. `JSON` reports them in the metrics
object as `traffic_sent` / `traffic_recv`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts each
summing to `members`, after `flaps_10m`, before
`rtt_mean_ms`); `METRICS` carries one `TRAFFICSENTHIST
[a,b,c,d,e,f] <members>` and one `TRAFFICRECVHIST
[a,b,c,d,e,f] <members>` line after the `TRAFFIC` lines,
same raw counts; `PROMETHEUS` carries the cumulative
`pulse_traffic_sent` / `pulse_traffic_recv` histograms
(`le="0"` … `le="10000"`, `le="+Inf"`, `_sum` the totals
summed across the counted members, `_count` the members
counted), so each raw count is the difference of
successive cumulative counts. Always present on all three
— all zeros with 0 members when the table holds only
self. It is a snapshot of the lifetime totals at
read/scrape time: each shape only walks right as traffic
accumulates, until a member is GC'd or a new one joins at
the left. Cluster-level, so it carries no per-member
`WATCH` `SNAPSHOT`/`EVENT` field — freezing the whole
distribution onto each member's event would duplicate it;
the per-member frozen traffic totals already ride there.

## Cluster probe-counts histograms

Since 1.40.0 the per-member lifetime direct-probe counts
— `probes_sent` / `probes_answered` per member in `JSON`,
the `PROBES` lines in `METRICS`, the
`pulse_member_probes_sent_total` /
`pulse_member_probes_answered_total` counters in
`PROMETHEUS` — also ride as two cluster-wide
distributions, sent and answered separately on one scale,
so "how much of the cluster are we actually probing, and
how much of it never answers" is one read instead of
bucketing every member client-side. One sample per
non-self member in each direction, members never probed
included at 0: the counts are always numbers, never null,
so 0 is a real reading — and the pair is the point, since
a peer probed but never answering climbs the sent shape
while sitting at <=0 answered, which neither shape says
alone, and a member's answered bucket never sits right of
its sent bucket. `SUSPECT`/`DEAD` members keep their
counts until GC, like the `PROBES` line; self is
excluded, since a node never probes itself. Six buckets
on a decade scale: <=0, (0,10], (10,100], (100,1000],
(1000,10000], >10000 — the same bounds as the
traffic-totals histograms (1.39.0), so probe volume and
gossip volume read on one scale. A count exactly at a
bound lands in that bound's bucket, the Prometheus `le`
rule. `JSON` reports them in the metrics object as
`probes_sent` / `probes_answered`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts each
summing to `members`, after `traffic_recv`, before
`rtt_mean_ms`); `METRICS` carries one `PROBESSENTHIST
[a,b,c,d,e,f] <members>` and one `PROBESANSWEREDHIST
[a,b,c,d,e,f] <members>` line after the `PROBES` lines,
same raw counts; `PROMETHEUS` carries the cumulative
`pulse_probes_sent` / `pulse_probes_answered` histograms
(`le="0"` … `le="10000"`, `le="+Inf"`, `_sum` the counts
summed across the counted members, `_count` the members
counted), so each raw count is the difference of
successive cumulative counts. Always present on all three
— all zeros with 0 members when the table holds only
self. It is a snapshot of the lifetime counts at
read/scrape time: each shape only walks right as probes
accumulate, until a member is GC'd or a new one joins at
the left. Cluster-level, so it carries no per-member
`WATCH` `SNAPSHOT`/`EVENT` field — freezing the whole
distribution onto each member's event would duplicate it;
the per-member frozen probe counts already ride there.

## Cluster indirect-probe-counts histograms

Since 1.41.0 the per-member lifetime indirect-probe counts
— `indirect_requested` / `indirect_answered` /
`indirect_unanswered` / `indirect_relayless` per member in
`JSON`, the `INDIRECT` lines in `METRICS`, the
`pulse_member_indirect_*_total` counters in `PROMETHEUS` —
also ride as four cluster-wide distributions, one per
count on one scale, so "how much of the cluster keeps
needing relays, how much answers after escalation, and how
much only ever expires with nobody to ask" is one read
instead of bucketing every member client-side. One sample
per non-self member in each shape, members never escalated
about included at 0: the counts are always numbers, never
null, so 0 is a real reading — and reading the four shapes
against each other is the point, since a peer escalated
about but never answering climbs the requested shape while
sitting at <=0 answered, and a relay-less-only peer climbs
relayless alone, which no single shape says. Requested
counts `PING_REQ`s sent, one per relay asked, while the
other three count resolved escalations (answered +
unanswered + relayless is every resolved escalation), so
requested can sit right of the other three for the same
member. `SUSPECT`/`DEAD` members keep their counts until
GC, like the `INDIRECT` line; self is excluded, since a
node never escalates about itself. Six buckets on a decade
scale: <=0, (0,10], (10,100], (100,1000], (1000,10000],
>10000 — the same bounds as the probe-counts histograms
(1.40.0), so direct-probe volume and escalation volume
read on one scale. A count exactly at a bound lands in
that bound's bucket, the Prometheus `le` rule. `JSON`
reports them in the metrics object as
`indirect_requested_hist` / `indirect_answered_hist` /
`indirect_unanswered_hist` / `indirect_relayless_hist`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts each
summing to `members`, after `probes_answered`, before
`rtt_mean_ms`; the `_hist` suffix because the plain
`indirect_*` keys in the same object are the global scalar
totals); `METRICS` carries one `INDIRECTREQUESTEDHIST
[a,b,c,d,e,f] <members>` line and its `INDIRECTANSWEREDHIST`
/ `INDIRECTUNANSWEREDHIST` / `INDIRECTRELAYLESSHIST`
siblings after the `INDIRECT` lines, same raw counts;
`PROMETHEUS` carries the cumulative
`pulse_indirect_requested` / `pulse_indirect_answered` /
`pulse_indirect_unanswered` / `pulse_indirect_relayless`
histograms (`le="0"` … `le="10000"`, `le="+Inf"`, `_sum`
the counts summed across the counted members, `_count` the
members counted; no `_total` suffix, which stays the
global scalar counters), so each raw count is the
difference of successive cumulative counts. Always present
on all three — all zeros with 0 members when the table
holds only self. It is a snapshot of the lifetime counts
at read/scrape time: each shape only walks right as
escalations accumulate, until a member is GC'd or a new one
joins at the left. Cluster-level, so it carries no
per-member `WATCH` `SNAPSHOT`/`EVENT` field — freezing the
whole distribution onto each member's event would
duplicate it; the per-member frozen indirect counts
already ride there.

## Cluster relay-counts histograms

Since 1.42.0 the per-member lifetime relay counts —
`relay_forwarded` / `relay_expired` / `relay_dropped` per
member in `JSON`, the `RELAY` lines in `METRICS`, the
`pulse_member_relay_*_total` counters in `PROMETHEUS` — also
ride as three cluster-wide distributions, one per count on
one scale, so "how much of the cluster is shedding relay
load, and how much never answers its relayed probes" is one
read instead of bucketing every member client-side. One
sample per non-self member in each shape, members nobody
asked this node to relay about included at 0: the counts
are always numbers, never null, so 0 is a real reading —
and reading the three shapes against each other is the
point, since a peer climbing dropped while sitting at <=0
forwarded is the shed-load case, and one climbing expired
alone is a target that never answers, which no single shape
says. Forwarded plus expired plus dropped is every
`PING_REQ` about the peer that resolved here. `SUSPECT`/
`DEAD` members keep their counts until GC, like the `RELAY`
line; self is excluded, since a node is never asked to relay
about itself. Six buckets on a decade scale: <=0, (0,10],
(10,100], (100,1000], (1000,10000], >10000 — the same
bounds as the indirect-counts histograms (1.41.0), so
requester-side escalation volume and relay-side load read
on one scale. A count exactly at a bound lands in that
bound's bucket, the Prometheus `le` rule. `JSON` reports
them in the metrics object as `relay_forwarded_hist` /
`relay_expired_hist` / `relay_dropped_hist`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts each
summing to `members`, after `indirect_relayless_hist`,
before `rtt_mean_ms`); `METRICS` carries one
`RELAYFORWARDEDHIST [a,b,c,d,e,f] <members>` line and its
`RELAYEXPIREDHIST` / `RELAYDROPPEDHIST` siblings after the
`RELAY` lines, same raw counts; `PROMETHEUS` carries the
cumulative `pulse_relay_forwarded` / `pulse_relay_expired` /
`pulse_relay_dropped` histograms (`le="0"` … `le="10000"`,
`le="+Inf"`, `_sum` the counts summed across the counted
members, `_count` the members counted; no `_total` suffix,
which stays the scalar counters), so each raw count is the
difference of successive cumulative counts. Always present
on all three — all zeros with 0 members when the table
holds only self. It is a snapshot of the lifetime counts at
read/scrape time: each shape only walks right as relaying
accumulates, until a member is GC'd or a new one joins at
the left. Cluster-level, so it carries no per-member
`WATCH` `SNAPSHOT`/`EVENT` field — freezing the whole
distribution onto each member's event would duplicate it;
the per-member frozen relay counts already ride there.

## Cluster seed-rejoin-count histogram

Since 1.43.0 the per-member lifetime seed-rejoin counts —
the per-seed breakdown in `seed_rejoins_by_seed`, frozen as
`seed_rejoins` on `WATCH` `SNAPSHOT`/`EVENT` lines — also
ride as one cluster-wide distribution, so "is one seed
flapping while the rest of the cluster is quiet" is one
read instead of bucketing every member client-side. One
sample per non-self member, its value the per-seed entry's
count when the member is a seed this node has re-joined, 0
when it has no entry: never re-joined and non-seed members
are counted at 0, since the count is always a number, never
null — so a seed climbing right alone is the one that keeps
going down, which the `seed_rejoins` total alone cannot
say. `SUSPECT`/`DEAD` members keep their counts until GC,
like the breakdown; self is excluded, since a node never
re-joins itself. A re-joined seed that has been GC'd, or
has not joined yet, contributes no sample — it is not in
the table to count — so the summed counts can sit below
the `seed_rejoins` total, which counts every re-JOIN ever
sent. Six buckets on a decade scale: <=0, (0,10],
(10,100], (100,1000], (1000,10000], >10000 — the same
bounds as the relay-counts histograms (1.42.0), so rejoin
volume and relay load read on one scale. A count exactly
at a bound lands in that bound's bucket, the Prometheus
`le` rule. `JSON` reports it in the metrics object as
`seed_rejoins_hist` (`{"members":N,"hist":[a,b,c,d,e,f]}`,
raw counts summing to `members`, after
`relay_dropped_hist`, before `rtt_mean_ms`; the `_hist`
key because plain `seed_rejoins` is the global scalar);
`METRICS` carries one `SEEDREJOINHIST [a,b,c,d,e,f]
<members>` line after the `RELAY*HIST` lines, same raw
counts; `PROMETHEUS` carries the cumulative
`pulse_seed_rejoins` histogram (`le="0"` … `le="10000"`,
`le="+Inf"`, `_sum` the counts summed across the counted
members, `_count` the members counted; no `_total`
suffix, which stays the labelled per-seed counter), so
each raw count is the difference of successive cumulative
counts. Always present on all three — all zeros with 0
members when the table holds only self. It is a snapshot
of the lifetime counts at read/scrape time: the shape
only walks right as rejoins accumulate, until a member is
GC'd or a new one joins at the left. Cluster-level, so it
carries no per-member `WATCH` `SNAPSHOT`/`EVENT` field —
freezing the whole distribution onto each member's event
would duplicate it; the per-member frozen `seed_rejoins`
already rides there.

## Cluster seed-rejoin-backoff histogram

Since 1.44.0 the per-member current seed-rejoin backoff
delays — the per-seed breakdown in
`seed_rejoin_backoff_ms_by_seed` / `seed_rejoin_backoff_ms`
/ `pulse_seed_rejoin_backoff_ms{seed=...}` — also ride as
one cluster-wide distribution, so "are the seeds backing
off together, or is one seed gone while the rest
recovered" is one read instead of bucketing every per-seed
series client-side. One sample per non-self member, its
value the per-seed entry's scheduled delay when the member
is a seed this node has re-joined, 0 when it has no entry:
never-re-joined and non-seed members are counted at 0,
and so is a seed that came back ALIVE and had its backoff
reset, since the delay is always a number, never null —
0 means no backoff pending. `SUSPECT`/`DEAD` members keep
their delays until GC, like the breakdown; self is
excluded, since a node never re-joins itself. A seed still
backing off that has been GC'd, or has not joined yet,
contributes no sample — it is not in the table to count —
so the summed delays can sit below the per-seed
breakdown's. Six buckets on the backoff schedule's own
steps: <=0, (0,5000], (5000,10000], (10000,20000],
(20000,30000], >30000 ms — each bucket one stage of an
outage (no backoff pending, at or under the 5 s base, then
the 10 s and 20 s doublings, up to the 30 s cap). The
delay is the jittered value actually scheduled (±10% by
default), so a stage can land either side of its bound
and a jittered-up cap reads >30000; the buckets show the
real waits, not the unjittered policy. A delay exactly at
a bound lands in that bound's bucket, the Prometheus `le`
rule. `JSON` reports it in the metrics object as
`seed_rejoin_backoff_ms_hist`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, after `seed_rejoins_hist`, before
`rtt_mean_ms`; the `_hist` key because plain
`seed_rejoin_backoff_ms` is the per-seed object);
`METRICS` carries one `SEEDREJOINBACKOFFHIST [a,b,c,d,e,f]
<members>` line after the `SEEDREJOINHIST` line, same raw
counts; `PROMETHEUS` carries the cumulative
`pulse_seed_rejoin_backoff_ms_hist` histogram (`le="0"` …
`le="30000"`, `le="+Inf"`, `_sum` the delays summed across
the counted members, `_count` the members counted; the
`_hist` suffix because the plain name is the labelled
per-seed gauge), so each raw count is the difference of
successive cumulative counts. Always present on all
three — all zeros with 0 members when the table holds
only self. It is a snapshot of the current delays at
read/scrape time, not a lifetime counter: the shape walks
right as an outage ages through the schedule and collapses
back to <=0 as seeds recover. Cluster-level, so it
carries no per-member `WATCH` `SNAPSHOT`/`EVENT` field —
freezing the whole distribution onto each member's event
would duplicate it; the per-seed backoff already rides on
the surfaces above.

## Cluster seed-rejoin-failures histogram

Since 1.45.0 the per-member current consecutive
unanswered re-JOIN counts — the per-seed `failures`
streak behind the backoff, until now internal state
visible only through the jittered delay it schedules —
also ride as one cluster-wide distribution, so "are the
seeds missing together, or is one seed gone while the
rest recovered" is one read instead of bucketing every
per-seed entry client-side. One sample per non-self
member, its value the per-seed entry's streak when the
member is a seed this node has re-joined, 0 when it has
no entry: never-re-joined and non-seed members are
counted at 0, and so is a seed that came back ALIVE and
had its streak reset, since the count is always a
number, never null — 0 means no streak. `SUSPECT`/`DEAD`
members keep their streaks until GC; self is excluded,
since a node never re-joins itself. A seed mid-streak
that has been GC'd, or has not joined yet, contributes
no sample — it is not in the table to count — so the
summed streaks can sit below the per-seed entries'. Six
buckets on the backoff schedule's own stages in
attempts: <=0, (0,1], (1,2], (2,3], (3,10], >10 — no
streak, the first miss (10 s wait), the second (20 s),
the third reaching the 30 s cap, then at the cap for
minutes, then a seed gone for a long stretch. The
streak is exact policy state, never jittered, so this
shape pins the schedule stage the jittered backoff
delays (1.44.0) only approximate, and the two diff
bucket by bucket. A streak exactly at a bound lands in
that bound's bucket, the Prometheus `le` rule. `JSON`
reports it in the metrics object as
`seed_rejoin_failures_hist`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts summing
to `members`, after `seed_rejoin_backoff_ms_hist`,
before `rtt_mean_ms`; the `_hist` key matching the
backoff sibling, leaving the plain name for a per-seed
failures breakdown); `METRICS` carries one
`SEEDREJOINFAILURESHIST [a,b,c,d,e,f] <members>` line
after the `SEEDREJOINBACKOFFHIST` line, same raw counts;
`PROMETHEUS` carries the cumulative
`pulse_seed_rejoin_failures_hist` histogram (`le="0"` …
`le="10"`, `le="+Inf"`, `_sum` the streaks summed across
the counted members, `_count` the members counted), so
each raw count is the difference of successive
cumulative counts. Always present on all three — all
zeros with 0 members when the table holds only self.
It is a snapshot of the current streaks at read/scrape
time, not a lifetime counter: the shape walks right as
an outage deepens through the schedule and collapses
back to <=0 as seeds recover. Cluster-level, so it
carries no per-member `WATCH` `SNAPSHOT`/`EVENT` field —
freezing the whole distribution onto each member's event
would duplicate it.

## Per-seed seed-rejoin failures

Since 1.46.0 each re-joined seed's current consecutive
unanswered re-JOIN streak — the exact policy state behind
the jittered backoff delay (0.56.0), until now visible
only bucketed cluster-wide in the failures histogram
(1.45.0), which shows the shape but cannot name which
seed is gone — rides per seed on all three surfaces.
`METRICS` carries
`seed_rejoin_failures_by_seed=<id>=N,<id>=N` right after
the backoff delays (`-` when no seed has been re-joined
yet), `JSON` carries the same streaks as
`"seed_rejoin_failures":{"<id>":N}` in the metrics object,
right after `seed_rejoin_backoff_ms` (`{}` when empty —
the plain name the 1.45.0 histogram deliberately left
free, its own key carrying `_hist`), and `PROMETHEUS`
carries one labelled gauge sample per re-joined seed —
`pulse_seed_rejoin_failures{seed="<id>"} N`, HELP/TYPE
with no samples when nothing was re-joined, the plain
name free because the cluster histogram is
`pulse_seed_rejoin_failures_hist`. Entries appear in
first-rejoin order like the counts, timestamps and
delays. N is 0 while the seed is ALIVE: the streak resets
the moment the seed comes back, so a seed that merged
reads 0 with its entry, count and timestamp intact, and
a later outage starts again from the first miss. While
the seed is down N climbs by one per unanswered attempt
— 1 at the 10 s stage, 2 at 20 s, 3 reaching the 30 s
cap, past 10 a seed gone for a long stretch — never
jittered, so it pins the schedule stage the delay only
approximates and diffs against the cluster histogram
bucket by bucket. A seed that was never re-joined has
no entry anywhere, never a fabricated zero; the streak
is local measurement like the counts: never gossiped and
reset on restart. Covered by unit tests
in `tests/test_metrics.c` / `tests/test_control.c` and
integration in `tests/test_rejoin.sh` (healed seed reset
to 0, dead seed at 2 after its second miss, all three
surfaces).

Since 1.47.0 the streak also rides the `WATCH` surfaces,
parity with the count (1.14.0/1.15.0): live as trailing
`seed_rejoin_failures=<n>` right after `seed_rejoins` on
the `SNAPSHOT` line of a re-joined seed — 0 while ALIVE,
the real reset streak, climbing while it is down — and
frozen at record time as the same trailing field after
`seed_rejoins` on every `EVENT` line for such a seed and
in the persisted `<data-dir>/events` file, read off the
metrics ledger like the count, so it rides even after the
seed was garbage-collected and later attempts cannot
rewrite what an earlier event saw: a replayed `JOINED`
shows the streak the merge reset, a `DEAD` for a seed
that died again shows how deep into the backoff schedule
it already was. Same gate as the count — self, a member
that is not a re-joined seed, and a seed never re-joined
carry neither field, never a fabricated zero — and
pre-1.47.0 persisted lines load with no streak, the
`meta` value stopping before it like before the count.
Covered by unit tests in `tests/test_control.c` (canned
seed snapshot at count 3 / streak 2, live `EVENT` line,
save/load round-trip at count 7 / streak 3, old-format
absence) and integration in
`tests/test_seed_rejoin_event_log.sh` (replayed and
persisted `JOINED`/`REVIVED` carrying the streak,
snapshot back at 0 after the merge, self carrying
neither).

Since 1.48.0 the jittered delay before the next re-JOIN
also rides the `WATCH` surfaces, parity with the per-seed
backoff breakdown (0.56.0): live as trailing
`seed_rejoin_backoff_ms=<n>` right after
`seed_rejoin_failures` on the `SNAPSHOT` line of a
re-joined seed — 0 while ALIVE, no wait pending, the
scheduled delay while it is down — and frozen at record
time as the same trailing field after
`seed_rejoin_failures` on every `EVENT` line for such a
seed and in the persisted `<data-dir>/events` file, read
off the metrics ledger like the count and the streak, so
it rides even after the seed was garbage-collected and
later attempts cannot rewrite what an earlier event saw:
a replayed `JOINED` shows the wait the merge cancelled,
a `DEAD` for a seed that died again shows the actual
scheduled wait, not just the streak behind it. Same gate
as the count — self, a member that is not a re-joined
seed, and a seed never re-joined carry none of the three
fields, never a fabricated zero — and pre-1.48.0
persisted lines load with no backoff, the `meta` value
stopping before it like before the streak. Covered by
unit tests in `tests/test_control.c` (canned seed
snapshot at count 3 / streak 2 / backoff 20000, live
`EVENT` line frozen at 15000, save/load round-trip at
count 7 / streak 3 / backoff 20000, old-format absence)
and integration in `tests/test_seed_rejoin_event_log.sh`
(replayed and persisted `JOINED`/`REVIVED` carrying the
backoff, snapshot back at 0 after the merge, self
carrying none).

Since 1.49.0 the wall-clock unix-ms time of the most
recent re-JOIN also rides the `WATCH` surfaces, parity
with the per-seed last-rejoin breakdown (0.55.0): live as
trailing `seed_last_rejoin_ms=<n>` right after
`seed_rejoin_backoff_ms` on the `SNAPSHOT` line of a
re-joined seed — kept while ALIVE, unlike the streak and
the wait, which reset — and frozen at record time as the
same trailing field after `seed_rejoin_backoff_ms` on
every `EVENT` line for such a seed and in the persisted
`<data-dir>/events` file, read off the metrics ledger
like the count, the streak and the wait, so it rides even
after the seed was garbage-collected and later attempts
cannot rewrite what an earlier event saw: a replayed
`JOINED` shows when the retry that merged was sent, a
`DEAD` for a seed that died again shows when it was last
retried, not just how many retries were spent. Same gate
as the count — self, a member that is not a re-joined
seed, and a seed never re-joined carry none of the four
fields, never a fabricated zero — and pre-1.49.0
persisted lines load with no last-rejoin time, the `meta`
value stopping before it like before the backoff.
Covered by unit tests in `tests/test_control.c` (canned
seed snapshot at count 3 / streak 2 / backoff 20000 /
last-rejoin 1700000100000, live `EVENT` line frozen at
1700000300000, save/load round-trip at count 7 / streak 3
/ backoff 20000 / last-rejoin 1700000200000, old-format
absence) and integration in
`tests/test_seed_rejoin_event_log.sh` (replayed and
persisted `JOINED`/`REVIVED` carrying the last-rejoin
time, snapshot keeping it after the merge, self carrying
none).

```sh
./pulse-ctl 127.0.0.1:18402 METRICS
# ... seed_rejoin_backoff_ms_by_seed=127.0.0.1:17101=10000 seed_rejoin_failures_by_seed=127.0.0.1:17101=1 ...
./pulse-ctl 127.0.0.1:18402 JSON
# ..."seed_rejoin_backoff_ms":{"127.0.0.1:17101":10000},"seed_rejoin_failures":{"127.0.0.1:17101":1}...
./pulse-ctl 127.0.0.1:18402 PROMETHEUS
# pulse_seed_rejoin_failures{seed="127.0.0.1:17101"} 1
```

## Cluster seed-last-rejoin-age histogram

Since 1.50.0 the per-member ages of the most recent
re-JOIN — now minus each re-joined seed's
`last_rejoin_unix_ms` timestamp (0.55.0), until now
visible only as the raw per-seed timestamps a consumer
had to age and bucket itself — also ride as one
cluster-wide distribution, so "are the retries firing
now, or is that timestamp just history from a seed that
recovered long ago" is one read instead of ageing every
per-seed entry client-side. One sample per non-self
member that is a seed this node has re-joined, its
value the age of that seed's most recent attempt.
Unlike the count (1.43.0), backoff (1.44.0) and
failures (1.45.0) histograms, a member with no entry —
never re-joined, or not a seed — is excluded, never
counted at age 0: it has no last attempt to age, and
age 0 would claim a retry just fired, the same rule as
the last-seen-age histogram's never-heard members. A
seed that came back ALIVE keeps ageing right — its
timestamp is kept while its streak and wait reset — so
the shape separates a live outage from history.
`SUSPECT`/`DEAD` members keep their ages until GC;
self is excluded, since a node never re-joins itself.
A re-joined seed that has been GC'd, or has not joined
yet, contributes no sample — it is not in the table to
count — so the summed ages can sit below the per-seed
entries'. Six buckets on the backoff schedule's own
steps plus a minute: <=5000, (5000,10000],
(10000,20000], (20000,30000], (30000,60000], >60000
ms — retried within the 5 s base interval (the retry
is firing, or just merged), then one bucket per stage
of the wait still running, past the 30 s cap
(recovered, or the retry has stalled), then last
retried over a minute ago (long recovered). An age
exactly at a bound lands in that bound's bucket, the
Prometheus `le` rule. The stored timestamp is
wall-clock unix ms at one-second granularity, so ages
carry up to a second of truncation; a timestamp in the
future, after the wall clock stepped back, clamps to
age 0 rather than bucketing negative. `JSON` reports
it in the metrics object as
`seed_last_rejoin_age_ms_hist`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts
summing to `members`, after
`seed_rejoin_failures_hist`, before `rtt_mean_ms`; the
`_age_ms_hist` key because plain `seed_last_rejoin_ms`
is the per-seed object of timestamps this ages);
`METRICS` carries one
`SEEDLASTREJOINAGEHIST [a,b,c,d,e,f] <members>` line
after the `SEEDREJOINFAILURESHIST` line, same raw
counts; `PROMETHEUS` carries the cumulative
`pulse_seed_last_rejoin_age_ms_hist` histogram
(`le="5000"` … `le="60000"`, `le="+Inf"`, `_sum` the
ages summed across the counted members, `_count` the
members counted), so each raw count is the difference
of successive cumulative counts. Always present on all
three — all zeros with 0 members when no re-joined
seed is in the table. It is a snapshot of the current
ages at read/scrape time, not a lifetime counter:
every age walks right with the clock until the next
re-JOIN resets that seed to the left. Cluster-level,
so it carries no per-member `WATCH`
`SNAPSHOT`/`EVENT` field — freezing the whole
distribution onto each member's event would duplicate
it. Covered by unit tests in `tests/test_metrics.c` /
`tests/test_control.c` and integration in
`tests/test_rejoin.sh` (healed seed counted once, its
age in exactly one bucket, all three surfaces).

## Per-seed seed-last-rejoin age

Since 1.51.0 each re-joined seed's most recent re-JOIN,
aged against wall-clock now — until now visible only as
the raw per-seed timestamp (0.55.0) a consumer had to
age itself, or bucketed cluster-wide in the age
histogram (1.50.0), which shows the shape but cannot
name which seed was retried when — rides per seed on
all three surfaces. `METRICS` carries
`seed_last_rejoin_age_ms_by_seed=<id>=N,<id>=N` right
after the failure streaks (`-` when no seed has been
re-joined yet), `JSON` carries the same ages as
`"seed_last_rejoin_age_ms":{"<id>":N}` in the metrics
object, right after `seed_rejoin_failures` (`{}` when
empty — the plain name the 1.50.0 histogram deliberately
left free, its own key carrying `_hist`), and
`PROMETHEUS` carries one labelled gauge sample per
re-joined seed —
`pulse_seed_last_rejoin_age_ms{seed="<id>"} N`,
HELP/TYPE with no samples when nothing was re-joined,
the plain name free because the cluster histogram is
`pulse_seed_last_rejoin_age_ms_hist`. Entries appear in
first-rejoin order like the counts, timestamps, delays
and streaks, all aged against one shared now per read,
so the difference between two ages is exactly the
difference between their timestamps. N is a snapshot,
not a counter: it walks up with the clock until the
next re-JOIN resets that seed to near 0. A small age
beside a climbing streak is a retry firing now; a small
age beside streak 0 is a retry that just merged; and a
recovered seed keeps ageing — its timestamp is kept
while its streak and wait reset — so a large age beside
streak 0 is history, the seed long back. Every
re-joined seed rides, even one GC'd out of the member
table, unlike the cluster histogram, which samples the
table, so the per-seed ages can cover seeds the
histogram's members do not. A seed that was never
re-joined has no entry anywhere, never a fabricated
zero; a timestamp in the future, after the wall clock
stepped back, clamps to age 0, and the stored timestamp
is wall-clock unix ms at one-second granularity, so
ages carry up to a second of truncation. The age is
local measurement like the counts: never gossiped and
reset on restart. Covered by unit tests in
`tests/test_metrics.c` / `tests/test_control.c` (exact
ages at a fixed now, future-timestamp clamp, empty
`-`/`{}`, canned ages differing by exactly their
timestamps' difference) and integration in
`tests/test_rejoin.sh` (healed seed ageing on all three
surfaces, dead seed's age under its scheduled wait).

Since 1.52.0 the age also rides the `WATCH` surfaces,
parity with the per-seed breakdown: live as trailing
`seed_last_rejoin_age_ms=<n>` right after
`seed_last_rejoin_ms` on the `SNAPSHOT` line of a
re-joined seed — kept ageing while ALIVE, unlike the
streak and the wait, which reset — and frozen at record
time as the same trailing field after
`seed_last_rejoin_ms` on every `EVENT` line for such a
seed and in the persisted `<data-dir>/events` file, read
off the metrics ledger like the count, the streak, the
wait and the timestamp, so it rides even after the seed
was garbage-collected and later attempts cannot rewrite
what an earlier event saw: a replayed `JOINED` shows the
retry that merged was fresh, a `DEAD` for a seed that
died again shows how stale its last retry already was,
and later events for the same seed carry larger ages
until the next re-JOIN resets it. Same gate as the
count — self, a member that is not a re-joined seed, and
a seed never re-joined carry none of the five fields,
never a fabricated zero — a future timestamp clamps to
age 0, and pre-1.52.0 persisted lines load with no
last-rejoin age, the `meta` value stopping before it
like before the timestamp. Covered by unit tests in
`tests/test_control.c` (canned seed snapshot carrying
exactly one live age after its timestamp, live `EVENT`
line frozen at age 45000, save/load round-trip at age
113000, old-format absence) and integration in
`tests/test_seed_rejoin_event_log.sh` (replayed and
persisted `JOINED`/`REVIVED` carrying the age, snapshot
keeping it ageing after the merge, self carrying none).

```sh
./pulse-ctl 127.0.0.1:18402 METRICS
# ... seed_rejoin_failures_by_seed=127.0.0.1:17101=1 seed_last_rejoin_age_ms_by_seed=127.0.0.1:17101=3000 ...
./pulse-ctl 127.0.0.1:18402 JSON
# ..."seed_rejoin_failures":{"127.0.0.1:17101":1},"seed_last_rejoin_age_ms":{"127.0.0.1:17101":3000}...
./pulse-ctl 127.0.0.1:18402 PROMETHEUS
# pulse_seed_last_rejoin_age_ms{seed="127.0.0.1:17101"} 3000
```

## Per-seed seed-rejoin next-due time

Since 1.53.0 the per-seed surfaces also say when the next
re-JOIN is due, not just when the last one fired and how
long the wait is: `METRICS` carries
`seed_rejoin_next_due_ms_by_seed=<id>=N,<id>=N` right
after the last-rejoin ages (`-` when no seed has been
re-joined yet), `JSON` carries the same deadlines as
`"seed_rejoin_next_due_ms":{"<id>":N}` in the metrics
object, right after `seed_last_rejoin_age_ms` (`{}`
when empty), and `PROMETHEUS` carries one labelled gauge
sample per re-joined seed —
`pulse_seed_rejoin_next_due_ms{seed="<id>"} N`,
HELP/TYPE with no samples when nothing was re-joined.
N is wall-clock unix ms, derived at read time as the
seed's last attempt plus its scheduled wait — the
monotonic deadline the scheduler actually fires on is
never printed, since it means nothing outside the
process, so the wall-clock deadline is rebuilt from the
two fields that already ride every surface. While a
seed is down and backing off the due time sits one
wait ahead of its last attempt, so a deadline already
in the past beside a climbing streak is a retry that
should have fired; once the seed is ALIVE again the
streak and wait reset and the due time reads 0 — no
retry pending, entry intact — which is how a healed
seed differs from one never re-joined, which has no
entry anywhere, never a fabricated zero. Entries
appear in first-rejoin order like the other per-seed
fields, and every re-joined seed rides, even one GC'd
out of the member table. The stored last attempt is
wall-clock unix ms at one-second granularity, so the
derived due time can read up to a second before the
monotonic deadline actually fires. The due time is
local measurement like the counts: never gossiped and
reset on restart. Covered by unit tests in
`tests/test_metrics.c` / `tests/test_control.c` (exact
deadlines from canned last attempts and waits, reset
to 0, empty `-`/`{}`) and integration in
`tests/test_rejoin.sh` (healed seed cleared to 0 on
all three surfaces, dead seed's deadline in the near
future).

Since 1.54.0 the due time also rides the `WATCH`
surfaces, parity with the per-seed breakdown: live as
trailing `seed_rejoin_next_due_ms=<n>` right after
`seed_last_rejoin_age_ms` on the `SNAPSHOT` line of a
re-joined seed — 0 while ALIVE, no retry pending, like
the streak and the wait which reset, unlike the
timestamp and its age which are kept — and frozen at
record time as the same trailing field after
`seed_last_rejoin_age_ms` on every `EVENT` line for
such a seed and in the persisted `<data-dir>/events`
file, derived off the metrics ledger like the count,
the streak, the wait, the timestamp and the age, so it
rides even after the seed was garbage-collected and
later attempts cannot rewrite what an earlier event
saw: a replayed `JOINED` shows the deadline the merge
cancelled, and a `DEAD` for a seed that died again
shows when its next retry fires, without adding the
wait to the last attempt client-side. Same gate as the
count — self, a member that is not a re-joined seed,
and a seed never re-joined carry none of the six
fields, never a fabricated zero — and pre-1.54.0
persisted lines load with no next-due time, the `meta`
value stopping before it like before the age. Covered
by unit tests in `tests/test_control.c` (canned seed
snapshot carrying exactly one due time after its age,
live `EVENT` line frozen at the canned deadline,
save/load round-trip, old-format absence) and
integration in `tests/test_seed_rejoin_event_log.sh`
(replayed and persisted `JOINED`/`REVIVED` carrying
the deadline, snapshot cleared to 0 after the merge,
self carrying none).

Since 1.55.0 all six seed-rejoin values also ride on
the `JSON` member object itself, after
`"phi_threshold_effective"`: `"seed_rejoins"`,
`"seed_rejoin_failures"`, `"seed_rejoin_backoff_ms"`,
`"seed_last_rejoin_ms"`, `"seed_last_rejoin_age_ms"`
(live, clamped to 0 after a wall-clock step back) and
`"seed_rejoin_next_due_ms"`, in `WATCH` `SNAPSHOT`
order — so a consumer filtering `members[]` by state
sees a down seed's streak, wait and deadline beside
its RTT and phi without joining the metrics object's
per-seed maps by id. Same re-joined-seed gate, JSON
style: all six are `null` for self, a non-seed and a
seed never re-joined, never a fabricated zero; a
healed seed still in the table keeps numbers, with
streak, wait and due reset to 0 and the timestamp
kept ageing, which is how it differs from a member
that was never a re-joined seed. A GC'd seed has no
member object, so it rides only in the per-seed maps,
which keep every re-joined seed. Covered by unit
tests in `tests/test_control.c` (canned seed carrying
exact numbers, other members all `null`, empty-metrics
all `null`) and integration in `tests/test_rejoin.sh`
(healed seed's member object carrying count above 0
with streak/wait/due 0, self all `null`); the anchored
exact-`JSON` checks in `tests/test_control.sh` /
`tests/test_meta.sh` widened for the trailing fields.

```sh
./pulse-ctl 127.0.0.1:18402 METRICS
# ... seed_last_rejoin_age_ms_by_seed=127.0.0.1:17101=3000 seed_rejoin_next_due_ms_by_seed=127.0.0.1:17101=1700000110000 ...
./pulse-ctl 127.0.0.1:18402 JSON
# ..."seed_last_rejoin_age_ms":{"127.0.0.1:17101":3000},"seed_rejoin_next_due_ms":{"127.0.0.1:17101":1700000110000}...
./pulse-ctl 127.0.0.1:18402 PROMETHEUS
# pulse_seed_rejoin_next_due_ms{seed="127.0.0.1:17101"} 1700000110000
```

## Cluster seed-rejoin next-due-in histogram

Since 1.56.0 the per-member times until the next
re-JOIN fires — each pending seed's next-due time
(1.53.0, last attempt plus the scheduled wait) minus
now, until now visible only as the raw per-seed due
times a consumer had to count down and bucket itself —
also ride as one cluster-wide distribution, so "are the
retries about to fire, or did a seed just schedule a
cap-length wait" is one read instead of subtracting now
from every per-seed entry client-side. One sample per
non-self member that is a seed with a retry pending,
its value the wait still remaining. A member with no
pending retry — never re-joined, not a seed, or
recovered and reset (due 0) — is excluded, never
counted at 0: it has no time-until-next, and 0 would
claim a retry is due now, the same rule as the
last-rejoin-age histogram's members with no last
attempt — and unlike that shape, where a recovered
seed keeps ageing right, here it drops out entirely,
so the shape is only the live retry queue.
`SUSPECT`/`DEAD` members keep their remaining waits
until GC; self is excluded, since a node never
re-joins itself. A seed awaiting a retry that has been
GC'd, or has not joined yet, contributes no sample —
it is not in the table to count — so the summed waits
can sit below the per-seed entries'. Six buckets on
the backoff histogram's own bounds (1.44.0): <=0,
(0,5000], (5000,10000], (10000,20000], (20000,30000],
>30000 ms — due now or overdue, fires within the 5 s
base interval, then one bucket per stage of the wait
still running, then past the 30 s cap (only a
jittered-up cap just scheduled) — so the scheduled
wait and the remaining wait read on one scale and a
seed's remaining bucket never sits right of its
scheduled bucket. A remaining wait exactly at a bound
lands in that bound's bucket, the Prometheus `le`
rule. The due time derives from a last-attempt
timestamp truncated to whole seconds, so it can read
up to a second before the monotonic deadline actually
fires; a deadline already passed clamps to 0 rather
than bucketing negative. `JSON` reports it in the
metrics object as `seed_rejoin_next_due_in_ms_hist`
(`{"members":N,"hist":[a,b,c,d,e,f]}`, raw counts
summing to `members`, after
`seed_last_rejoin_age_ms_hist`, before `rtt_mean_ms`;
the `_in_ms_hist` key because plain
`seed_rejoin_next_due_ms` is the per-seed object of
due times this counts down from); `METRICS` carries
one `SEEDREJOINNEXTDUEINHIST [a,b,c,d,e,f] <members>`
line after the `SEEDLASTREJOINAGEHIST` line, same raw
counts; `PROMETHEUS` carries the cumulative
`pulse_seed_rejoin_next_due_in_ms_hist` histogram
(`le="0"` … `le="30000"`, `le="+Inf"`, `_sum` the
remaining waits summed across the counted members,
`_count` the members counted), so each raw count is
the difference of successive cumulative counts. Always
present on all three — all zeros with 0 members when
no seed in the table awaits a retry. It is a snapshot
of the current remaining waits at read/scrape time,
not a lifetime counter: every wait walks left with the
clock until the re-JOIN fires and either schedules a
longer wait, jumping right, or merges and drops the
seed out. Cluster-level, so it carries no per-member
`WATCH` `SNAPSHOT`/`EVENT` field — freezing the whole
distribution onto each member's event would duplicate
it. Covered by unit tests in `tests/test_metrics.c` /
`tests/test_control.c` and integration in
`tests/test_rejoin.sh` (healed seed excluded, all
zeros on all three surfaces, where the age histogram
still counts it).

## Per-seed seed-rejoin next-due-in breakdown

Since 1.57.0 the per-seed surfaces also count the
deadline down: `METRICS` carries
`seed_rejoin_next_due_in_ms_by_seed=<id>=N,<id>=N`
right after the due times (`-` when no seed has a
retry pending), `JSON` carries the same countdowns as
`"seed_rejoin_next_due_in_ms":{"<id>":N}` in the
metrics object, right after `seed_rejoin_next_due_ms`
(`{}` when nothing is pending), and `PROMETHEUS`
carries one labelled gauge sample per pending seed —
`pulse_seed_rejoin_next_due_in_ms{seed="<id>"} N`,
HELP/TYPE with no samples when nothing is pending. N
is the seed's next-due time (1.53.0, last attempt plus
the scheduled wait) minus wall-clock now, clamped to
0 once the deadline has passed — due now or overdue,
or the whole-second-truncated timestamp reading it up
to a second early — so a consumer names the seed the
cluster next-due-in histogram (1.56.0) only buckets
and reads "fires in 7 s" directly instead of
subtracting now from every due time itself. Only
seeds with a retry pending ride, in first-rejoin
order: a recovered seed drops out entirely instead of
reading 0, which would claim a retry is due now (the
histogram's exclusion rule; its due-time entry still
reads 0, so healed stays distinct from
never-re-joined, which has no entry anywhere), and
every pending seed rides even one GC'd out of the
member table the histogram samples, so the countdowns
can name a seed the summed waits miss. A snapshot at
read/scrape time: each value walks left with the
clock until the re-JOIN fires and either jumps right
with a longer wait or drops out on merge. Local
measurement like the due times: never gossiped, reset
on restart. Covered by unit tests in
`tests/test_metrics.c` / `tests/test_control.c`
(exact countdowns at a fixed now, overdue clamped to
0, healed seed excluded, empty `-`/`{}`) and
integration in `tests/test_rejoin.sh` (healed seed
dropped on all three surfaces, dead seed counting
down inside its ~20 s wait).

```sh
./pulse-ctl 127.0.0.1:18402 METRICS
# ... seed_rejoin_next_due_ms_by_seed=127.0.0.1:17101=1700000110000 seed_rejoin_next_due_in_ms_by_seed=127.0.0.1:17101=7000 ...
./pulse-ctl 127.0.0.1:18402 JSON
# ..."seed_rejoin_next_due_ms":{"127.0.0.1:17101":1700000110000},"seed_rejoin_next_due_in_ms":{"127.0.0.1:17101":7000}...
./pulse-ctl 127.0.0.1:18402 PROMETHEUS
# pulse_seed_rejoin_next_due_in_ms{seed="127.0.0.1:17101"} 7000
```

Since 1.58.0 the countdown also rides beside the
member itself: `"seed_rejoin_next_due_in_ms"` on the
`JSON` member object, right after
`"seed_rejoin_next_due_ms"` (the seventh per-member
seed field, after the six from 1.55.0), and live as
trailing `seed_rejoin_next_due_in_ms=<n>` right after
`seed_rejoin_next_due_ms` on a `WATCH` `SNAPSHOT`
line — so a consumer filtering `members[]` by state,
or a watcher connecting mid-incident, reads how long
until a down seed's next retry fires without joining
the metrics object's per-seed maps by id or counting
the due time down client-side. Its gate is narrower
than the six fields before it, matching the per-seed
breakdown: a number only while a retry is pending
(due minus wall-clock now, clamped to 0 once the
deadline has passed — due now or overdue, or the
whole-second-truncated timestamp reading it up to a
second early); a healed seed carries `null` in
`JSON` and no field on `SNAPSHOT`, instead of a 0
that would claim a retry is due now, while its other
six fields keep their reset numbers, and self, a
non-seed and a seed never re-joined carry `null` /
no field like the rest. A GC'd seed has no member
object or snapshot line, so it rides only in the
per-seed maps. `EVENT` lines and the persisted
events file freeze the countdown since 1.72.0
(below) — stale as a live reading the moment it was
recorded, but exact as a record of how soon the
retry was due to fire at the transition.
Covered by unit tests in `tests/test_control.c`
(canned pending seed clamped to exactly 0 on both
surfaces, other members `null`/absent, empty-metrics
all `null`) and integration in `tests/test_rejoin.sh`
(healed seed's member object `null`, self all
`null`); the anchored exact-`JSON` checks in
`tests/test_control.sh` / `tests/test_meta.sh`
widened for the trailing field.

Since 1.59.0 the pending retries also carry their
count: `seed_rejoin_pending=<n>` in `METRICS` right
after the countdown map, `"seed_rejoin_pending":<n>`
in the `JSON` metrics object right after the
countdown object, and the unlabelled
`pulse_seed_rejoin_pending` gauge in `PROMETHEUS`
(HELP/TYPE, always emitted). The count is the number
of entries in the countdown maps — seeds with a retry
pending, GC'd ones included, unlike the next-due-in
histogram's table sample — so `seed_rejoin_pending > 0`
is the one-line alert for "a seed is still
unreachable", where before it took counting map
entries or labelled series client-side. A healed seed
and a seed never re-joined do not count, and 0 is
emitted as a real nothing-pending reading rather
than dropped, the `slow_peers` rule. Covered by unit
tests in `tests/test_metrics.c` (0 empty, 2 backing
off, 1 after a reset) and `tests/test_control.c`
(canned 0 in `JSON`, canned 1 in `PROMETHEUS`, the
anchored exact-`METRICS` line widened) and
integration in `tests/test_rejoin.sh` (healed seed 0
and dead seed 1 on all three surfaces).

Since 1.60.0 the same count also trails both one-line
health checks as `seed_rejoin_pending=<n>`: after
`total=` on the control-plane `STATUS` reply and on
the periodic `STATUS alive=... total=...` log line,
so the check an operator already polls or greps
answers "is any seed still unreachable" without a
second `METRICS` poll. Same reading as above — GC'd
seeds included, a healed or never-re-joined seed not
counting, 0 emitted as a real nothing-pending
reading, always present. Covered by unit tests in
`tests/test_control.c` (canned 0 and canned 1 trailing
`STATUS`) and integration in `tests/test_rejoin.sh`
(healed seed 0 on `STATUS`, dead seed 1 on `STATUS`
and in the periodic log line).

Since 1.61.0 the same count also rides at the `JSON`
top level, right after `"total"` and before
`"members"`: the header already mirrors the `STATUS`
fields, and `STATUS` trails the count since 1.60.0,
so a consumer reading only the header
(`jq .seed_rejoin_pending`, or a streaming parse that
stops before the metrics object) now gets the same
answer without digging into
`metrics.seed_rejoin_pending` (kept, unchanged).
Same reading as above — GC'd seeds included, healed
and never-re-joined not counting, 0 always present.
Covered by unit tests in `tests/test_control.c`
(canned 0 and canned 1 anchored after `"total"`,
before `"members"`) and integration in
`tests/test_rejoin.sh` (healed seed 0 and dead seed
1 at the top level).

Since 1.62.0 the same count also trails the `WATCH`
header: `OK watching seed_rejoin_pending=<n>`,
before the `SNAPSHOT` lines, from the same metrics
ledger the snapshot counters read, so the header and
the snapshot agree. A watcher connecting mid-incident
now learns at connect time whether any seed is still
unreachable, without a second `STATUS`/`JSON` poll
whose values have already moved on, and without
counting pending entries across the per-member
`SNAPSHOT` seed fields. Cluster state, so it rides
once on the header rather than repeating on every
`SNAPSHOT`/`EVENT` line; a connect-time snapshot,
like the `SNAPSHOT` lines — later changes arrive as
events or on a fresh `WATCH`. Same reading as above
— GC'd seeds included, healed and never-re-joined
not counting, 0 always present. Covered by unit
tests in `tests/test_control.c` (canned 1 on the
first stream, canned 0 on an empty-metrics stream,
the other streams' headers widened) and integration
in `tests/test_rejoin.sh` (healed seed 0 and dead
seed 1 on the header) plus the anchored header
checks in the watch shell tests.

Since 1.63.0 the same count also trails the `WATCH`
heartbeat: `HEARTBEAT <unix-seconds>
seed_rejoin_pending=<n>`, read fresh from the metrics
ledger each time the heartbeat fires. The header count
(1.62.0) only says what was pending at connect time;
a watcher that connected before a seed went down — on
a stream quiet enough to heartbeat, where no `EVENT`
may mark the retry starting — now sees the count move
on the next heartbeat, and back to 0 when the seed
heals, without reconnecting or polling `STATUS`.
Paused streams send the same line (their heartbeat is
the only line they send). Same reading as above —
GC'd seeds included, healed and never-re-joined not
counting, 0 always present, no sequence number, sent
regardless of filter. Covered by unit tests in
`tests/test_control.c` (canned 1 on the header and
both heartbeats) and integration in
`tests/test_watch_heartbeat.sh` (healthy cluster
trails 0) and `tests/test_rejoin.sh` (dead seed's
first idle heartbeat trails 1).

Since 1.64.0 the same count also trails the `WATCH`
`GAP` line: `GAP <requested> <oldest>
seed_rejoin_pending=<n>`, read fresh from the metrics
ledger when the GAP fires. The header (1.62.0) says
what was pending at connect time and the heartbeat
(1.63.0) repeats it on an idle stream, but the GAP
line — the one that tells a reconnecting watcher its
resume point was evicted and how much it lost — said
nothing about seed health, and that watcher is
catching up mid-incident. Both GAP sites carry it:
the replay gap at stream start and the first-wait
gap (a burst evicting the resume point between the
snapshot and the first wait). The two seq fields keep
their positions, so a parser reading the first two
numbers is unaffected. Same reading as above — GC'd
seeds included, healed and never-re-joined not
counting, 0 always present. Covered by unit tests in
`tests/test_control.c` (canned 1 on the GAP line,
canned 0 on a later GAP) and integration in
`tests/test_watch_event_log_cap.sh` (anchored GAP
line trailing 0 on the peer-file cluster); the
first-wait GAP shares the same formatter and is not
separately exercised, since it needs a burst inside
the snapshot-to-wait window.

Since 1.65.0 the same count also trails the remaining
stream-control lines: `ERR gap: events lost, reconnect
seed_rejoin_pending=<n>` and `OK paused <session>
seed_rejoin_pending=<n>` / `OK resumed <session>
seed_rejoin_pending=<n>`, read fresh when each line
fires. The `GAP` line (1.64.0) covers a resume point
evicted before a stream starts, but a stream dropped
mid-flight — or resumed after the ring scrolled past
it — ends with `ERR gap` instead, and that final line
is the last thing the consumer reads before
reconnecting; the pause/resume replies go to an
operator on a separate connection who may have no
live heartbeat or `GAP` line in front of them. The
existing `ERR gap` text and the session field keep
their positions, so parsers matching them are
unaffected. Same reading as above — GC'd seeds
included, healed and never-re-joined not counting, 0
always present. Covered by unit tests in
`tests/test_control.c` (canned 1 on all four
pause/resume replies, idempotent ones included) and
integration in `tests/test_watch_backpressure.sh`
(healthy cluster trails 0 on the pause/resume replies
and on the anchored `ERR gap` line); the first-wait
`ERR gap` site shares the same formatter and is not
separately exercised.

Since 1.66.0 the same count trails every remaining ERR
reply: `ERR <reason> seed_rejoin_pending=<n>`, read fresh
at reply time. The ERR gap line (1.65.0) was the only
refusal carrying it; LEAVE/META/RELOAD errors, the WATCH
pause/resume and filter refusals, watch-not-supported,
and empty/unknown commands said nothing about seed
health, and the operator who just mistyped a command
mid-incident had to poll STATUS to learn whether a seed
was still unreachable. The existing ERR text keeps its
position as the line's prefix, so parsers matching it are
unaffected, and the reply buffer reserves room for the
trailer so even the long RELOAD reason cannot push it
off the line. Same reading as above — GC'd seeds
included, healed and never-re-joined not counting, 0
always present. Covered by unit tests in
`tests/test_control.c` (canned 1 on the unknown/empty,
LEAVE, META, RELOAD, pause/resume and filter refusals;
canned 0 where each family is exercised) and integration
in `tests/test_control.sh`, `tests/test_meta.sh`,
`tests/test_reload.sh`, `tests/test_watch_backpressure.sh`,
`tests/test_watch_filter.sh`, `tests/test_watch_replay.sh`
and `tests/test_watch_state_filter.sh` (healthy clusters
trail 0).

Since 1.67.0 the same count trails the OK `LEAVE`,
`META` and `RELOAD` replies: `OK <id>
seed_rejoin_pending=<n>`, `OK <key=value>
seed_rejoin_pending=<n>` and `OK peers=N added=A
dropped=D kept=K bad=B seed_rejoin_pending=<n>`, read
fresh at reply time. Every ERR reply carried it since
1.66.0 and the OK watching/paused/resumed lines since
1.62.0/1.65.0, but the three one-shot success replies an
operator driving the cluster mid-incident actually reads
said nothing about seed health. The existing OK text
keeps its position as the line's prefix, so parsers
matching it are unaffected. Same reading as above — GC'd
seeds included, healed and never-re-joined not counting,
0 always present. Covered by unit tests in
`tests/test_control.c` (canned 1 on all three OK replies,
canned 0 on RELOAD) and integration in
`tests/test_control.sh`, `tests/test_meta.sh`,
`tests/test_reload.sh`, `tests/test_peerfile_metrics.sh`,
`tests/test_watch.sh` and
`tests/test_watch_backpressure.sh` (healthy clusters
trail 0; peerfile-metrics asserts the trailer's shape,
its not-yet-started file peer making the count 1).

Since 1.68.0 the same count trails the `MEMBERS` and
`PEERS` END lines: `END seed_rejoin_pending=<n>`, read
fresh at reply time. The OK LEAVE/META/RELOAD replies
carried it since 1.67.0 and every ERR reply since
1.66.0, but the two plain listing replies still ended
in a bare `END`, so an operator listing the table
mid-incident — exactly when a seed may be unreachable —
needed a second STATUS poll to learn it. `END` keeps
its position as the line's prefix, so parsers matching
it are unaffected. Same reading as above — GC'd seeds
included, healed and never-re-joined not counting, 0
always present. Covered by unit tests in
`tests/test_control.c` (canned 1 on both END lines,
canned 0 on the empty MEMBERS and empty/canned PEERS)
and integration in `tests/test_control.sh` and
`tests/test_ipv6.sh` (healthy MEMBERS trails 0) and
`tests/test_peers.sh` (PEERS END trailer shape, the
just-killed peer making the exact count timing-bound).

Since 1.69.0 the same count trails the WATCH snapshot
END line: `END seed_rejoin_pending=<n>`, read fresh at
the snapshot bracket's close. The MEMBERS/PEERS END
lines carried it since 1.68.0 and the WATCH header since
1.62.0, but the snapshot itself still closed with a bare
`END`, so a consumer keying off the terminator rather
than retaining the header got no seed-health reading
there. Read fresh, it can differ from the connect-time
header count only if a retry started or healed while
the snapshot was being sent. `END` keeps its position
as the line's prefix, so parsers matching it are
unaffected. Same reading as above — GC'd seeds
included, healed and never-re-joined not counting, 0
always present. Covered by unit tests in
`tests/test_control.c` (canned 1 and canned 0 snapshot
END lines, every other stream's END needle widened) and
integration in `tests/test_watch.sh` (healthy snapshot
END trails 0), the other watch shell tests' END waits
widened to the trailer shape.

Since 1.70.0 the same count trails the `STATUS`,
`METRICS`, `JSON` and `PROMETHEUS` END lines:
`END seed_rejoin_pending=<n>`, read fresh at reply
time. The MEMBERS/PEERS END lines carried it since
1.68.0 and the WATCH snapshot END line since 1.69.0,
but the four one-shot summary replies still closed
with a bare `END`, so a consumer keying off their
terminator rather than the count each body already
carries got no seed-health reading at the reply's
close. `END` keeps its position as the line's prefix,
so parsers matching it are unaffected. Same reading
as above — GC'd seeds included, healed and
never-re-joined not counting, 0 always present.
Covered by unit tests in `tests/test_control.c`
(canned 1 on all four END lines, canned 0 where each
reply is exercised) and integration in
`tests/test_control.sh`, `tests/test_meta.sh` and
`tests/test_prometheus.sh` (healthy replies trail 0).

Since 1.71.0 the same count also trails every
`WATCH` `EVENT` line as `seed_rejoin_pending=<n>`,
frozen at record time instead of read fresh and
carried in the persisted events file, cluster-level
so self carries it too. Since 1.72.0 an EVENT whose
member seed had a retry pending also freezes the
countdown itself as
`seed_rejoin_next_due_in_ms=<n>` after
`seed_rejoin_next_due_ms` and before that pending
count — due minus wall-clock now at record time,
clamped to 0 past the deadline, in the persisted
file too — so a replayed SUSPECTED/DEAD shows how
soon the seed's next retry was due to fire when the
transition happened without subtracting the event
time from the deadline client-side. Pending-only,
matching the live `SNAPSHOT` gate (1.58.0): a healed
seed carries no countdown (its next-due field reads
0), and self, a non-seed and a seed never re-joined
carry none; a persisted line written before 1.72.0
loads with it -1. Covered by unit tests in
`tests/test_control.c` (7000 ms frozen round-trip
through save/load, 5000 ms on a live EVENT line
before the pending count) and integration in
`tests/test_seed_rejoin_event_log.sh` (pending seed's
EVENT and persisted lines carry it, healed
`SNAPSHOT` and self do not), anchored EVENT regexes
across the watch shell tests widened for the
optional field.

## Slow-peer warning

The RTT numbers above are only useful if somebody is watching them.
With `--slow-peer-rtt-ms N` a node watches them itself: a peer whose
*mean* probe RTT rises above N ms counts as slow, and the node says
so four ways — a `SLOW <id> mean=Nms threshold=Mms` log line, a
`SLOW` event on the `WATCH` stream (0.73.0) carrying the mean that
crossed as a trailing ` rtt_mean_ms=<ms>`, a
`"slow":true` flag on that member in `JSON`, and a `slow_peers`
count in `METRICS` and in the `JSON` metrics object. The default is
0, which disables the warning entirely: without a threshold the node
reports no slow peers and logs no `SLOW` lines, exactly as before.

```sh
./pulse-node --port 17101 --control-port 18401 --slow-peer-rtt-ms 50 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{...,"rtt_ms":61,"rtt_mean_ms":58,"slow":true},...],"metrics":{...,"slow_peers":1,...}}
```

The comparison is on the mean, not the last RTT: one slow probe is
noise — a scheduling stall, a single dropped packet — and the mean
only climbs when the peer is consistently slow. The threshold is a
strict greater-than, so a peer sitting exactly at the threshold is
not slow. A peer that has answered no probe yet has no mean and is
never slow, and self is never slow (a node never probes itself).

The log line fires once per slow episode, not once per probe: the
first sample that pushes the mean above the threshold logs `SLOW`
and records a `SLOW` event, later samples while the peer stays slow
log nothing, and when the mean recovers to the threshold or below
the warning clears — the node logs a `SLOWOK <id> mean=Nms
threshold=Mms` line once per episode and records a `SLOWOK` event
carrying the recovered mean as the same trailing ` rtt_mean_ms=<ms>`
(0.73.0), the mirror of `SLOW`, so a consumer watching the alert
lifecycle sees the episode end instead of the flag silently
clearing — so a peer that recovers and slows again warns again.
The `SLOW` and `SLOWOK` events land on ALIVE for the state filter
and are subscribable by name, and both are persisted in
`<data-dir>/events` like every other event, so the mean that fired
the warning and the mean that ended it survive a restart and a
replay. That is the whole point of the warning: a peer whose RTT is
climbing toward the ack timeout is a peer about to be suspected, and
on a ward network that climb is the first sign of a congested link
or a device struggling under load — visible here while the peer is
still ALIVE, instead of only in the detection-latency histogram
after it has already been suspected.

Two honest caveats. The threshold is a single number for the whole
cluster, so it has to fit the slowest healthy link: set it just
below the ack timeout and a peer that is slow enough to be suspected
soon is exactly the peer that warns. And slowness is local
measurement, like the RTT itself: it is never gossiped, so two nodes
can disagree about whether a third peer is slow, and a restarted
node forgets which peers were slow until its probes measure them
again.

## Quiet-peer early warning

The last-contact age above is only useful if somebody is watching
it. With `--quiet-peer-ms N` a node watches it itself: an ALIVE
peer whose last-contact age rises above N ms counts as quiet, and
the node says so four ways — a `QUIET <id> age=Nms threshold=Mms`
log line, a `QUIET` event on the `WATCH` stream (carrying the age
as a trailing ` last_seen_ms=<ms>`, frozen at the crossing, and
persisted in `<data-dir>/events` like every other event), a
`"quiet":true` flag on that member in `JSON`, and a `quiet_peers`
count in `METRICS` and in the `JSON` metrics object (plus a
`pulse_quiet_peers` gauge in `PROMETHEUS`). The default is 0,
which disables the warning entirely: without a threshold the node
reports no quiet peers, logs no `QUIET` lines, and records no
`QUIET` events, exactly as before.

```sh
./pulse-node --port 17101 --control-port 18401 --quiet-peer-ms 300 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{...,"last_seen_ms":412,"quiet":true},...],"metrics":{...,"quiet_peers":1,...}}
```

The comparison is on the last-contact age, not on the probe
timeout: a peer that answers its probes stays under a few probe
intervals, so any age above the threshold means the peer has
stopped answering entirely — a dropped link, a wedged process, a
device that lost power — and the warning lands while the peer is
still ALIVE, before the fixed-timeout suspicion or the phi
threshold fires. The threshold is a strict greater-than, so a peer
sitting exactly at the threshold is not quiet. A peer never heard
from has no age and is never quiet, and self is never quiet (a
node never probes itself, and self's last-contact age would just
be the node's uptime).

The log line and the event fire once per quiet episode, not once
per probe cycle: the first probe cycle that sees the age above the
threshold logs `QUIET` and records the event, later cycles while
the peer stays quiet log nothing, and the warning re-arms only
when the peer is heard from again — so a peer that answers again
and goes quiet again warns again. The recovery itself is
announced, not silent (0.72.0): the probe cycle that sees the
peer's age back at or below the threshold logs one
`QUIETOK <id> age=Nms threshold=Mms` line and records one
`QUIETOK` event carrying the age when the peer was heard from
again as a trailing ` last_seen_ms=<ms>`, frozen at the recovery
and persisted in `<data-dir>/events` like the `QUIET` event — so
a consumer watching the alert lifecycle sees the episode end, and
the `quiet` flag in `JSON`, the `quiet_peers` count in `METRICS`
and `JSON`, and the `pulse_quiet_peers` gauge clear when the peer
is heard from again. The `QUIETOK` fires once per episode,
re-armed by the next `QUIET`. A recovery only fires while the peer
is ALIVE: a peer that was quiet and then suspected gets its
`QUIETOK` only once it revives to ALIVE, and a peer that never
revives never gets one, so the `QUIETOK` marks a recovery that
stuck, not a flicker on the way to DEAD. The flag in `JSON` clears the moment the peer
is suspected: a SUSPECT peer is not quiet, the suspicion already
says it is silent, and the warning exists to say something before
the suspicion, not to repeat it.

Two honest caveats. The threshold has to sit above a healthy
peer's normal silence (a few probe intervals, more on a large
cluster where the random probe target rotates) and below the
suspicion delay (two ack timeouts in fixed-timeout mode), or it
never fires while the peer is ALIVE — a threshold above the
suspicion delay can only ever fire for a peer that is already
SUSPECT, which is to say never. And quietness is local
measurement, like the last-contact age itself: it is never
gossiped, so two nodes can disagree about whether a third peer is
quiet, and a restarted node forgets which peers were quiet until
their silence crosses the threshold again.

## Low-probe-rate alert

The lifetime probe counts above say how many probes a peer has
ever answered, which dilutes a fresh problem across an hour of
good behaviour: a peer that answered everything for an hour and
then started dropping half its probes still shows a lifetime rate
near 1. With `--low-probe-rate-frac F` a node watches the recent
rate itself: each peer keeps the outcomes of its last 20 direct
probes, and an ALIVE peer whose answered / sent ratio over that
window falls below F counts as low-probe-rate, and the node says
so five ways — a `LOWRATE <id> rate=0.40 threshold=0.50` log line,
a `LOWRATE` event on the `WATCH` stream (carrying the rate as a
trailing ` probe_rate=<value>`, frozen at the crossing, and
persisted in `<data-dir>/events` like every other event), a
`"low_probe_rate":true` flag and a `"probe_rate"` number on that
member in `JSON`, a `low_probe_rate_peers` count in `METRICS` and
in the `JSON` metrics object (plus a `LOWRATE <id> <rate>` line in
`METRICS`), and a `pulse_low_probe_rate_peers` gauge plus a
`pulse_member_probe_rate` gauge in `PROMETHEUS`. The default is 0,
which disables the warning entirely: without a threshold the node
reports no low-rate peers, logs no `LOWRATE` lines, and records no
`LOWRATE` events, exactly as before.

```sh
./pulse-node --port 17101 --control-port 18401 --low-probe-rate-frac 0.5 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{...,"low_probe_rate":true,"probe_rate":0.40},...],"metrics":{...,"low_probe_rate_peers":1,...}}
```

The window is the last 20 direct probes this node sent the peer,
and only direct probes count: an indirect probe (a PING this node
sends because another node asked it to with PING_REQ) is not
counted — its ACK goes back to the requester and adds no RTT
sample here either — so a peer is never flagged for a probe this
node never judged. The rate is judged only once at least 5 probes
are in the window, so one missed probe cannot flag a peer: a peer
that answered 4 of its first 5 probes shows a rate of 0.80 and no
flag at a 0.5 threshold. The threshold is a strict less-than, so a
rate exactly at the threshold is not low. A peer never probed has
no rate and is never low, and self is never low (a node never
probes itself, so it has no window to judge).

The log line and the event fire once per low-rate episode, not
once per probe cycle: the first probe cycle that sees the rate
below the threshold logs `LOWRATE` and records the event, later
cycles while the peer stays low log nothing, and the warning
re-arms only when the windowed rate recovers to the threshold or
above — so a peer that recovers and drops again warns again. The
recovery itself is announced, not silent (0.69.0): the probe cycle
that sees the rate back at or above the threshold logs one
`RATEOK <id> rate=0.80 threshold=0.50` line and records one
`RATEOK` event carrying the recovered rate as a trailing
` probe_rate=<value>`, frozen at the recovery and persisted in
`<data-dir>/events` like the `LOWRATE` event — so a consumer
watching the alert lifecycle sees the episode end, and the flag
in `JSON`, `METRICS` and `PROMETHEUS` clears at the same moment
the `RATEOK` fires, never before it. The `RATEOK` fires once per
episode, re-armed by the next `LOWRATE`. The re-arm is on
recovery, the same way the quiet warning's is since 0.72.0: one
answered probe barely moves a 20-probe window, so clearing on
contact would re-fire almost at once for a peer answering one
probe in ten — while one answered probe drops a quiet peer's age
at once, so the quiet warning's recovery fires on the next probe
cycle after the peer answers. The flag in `JSON` clears the moment
the peer is suspected: a SUSPECT peer is not low-rate, the
suspicion already says it is silent, and the warning exists to say
something before the suspicion, not to repeat it. The rate itself
stays measurable for a SUSPECT or DEAD peer — a DEAD member keeps
its last window rate until GC, like its RTT and probe counts — so
a consumer can still see how low the rate was when the peer died.

Three honest caveats. The threshold has to sit below a healthy
peer's normal rate (near 1 on a good link, lower on a lossy one)
and above 0, or it never fires — and on a cluster where the
random probe target rotates, a peer's window fills slowly, so a
peer can sit below the threshold for a while before its window
holds enough probes to judge it. And the rate is local
measurement, like the probe counts themselves: it is never
gossiped, so two nodes can disagree about whether a third peer is
low-rate, and a restarted node forgets every window until its
probes fill them again. And a recovery only fires while the peer
is ALIVE: a peer that starts answering again while it is still
SUSPECT — probes keep going to SUSPECT peers, so its window does
recover — gets its `RATEOK` only once it revives to ALIVE, and a
peer that never revives never gets one, so the `RATEOK` marks a
recovery that stuck, not a flicker on the way to DEAD.

## Per-member probe-rate history in JSON

The live per-member `"probe_rate"` says how many of a peer's
last 20 probes were answered right now, but not how it got
there — was it a steady 1.00 that just dipped, or a slow slide
from 1.00 through 0.95 and 0.80? Each member in `JSON` now also
carries `"probe_rate_history"` (0.71.0): the last 16 windowed
rates sampled for that peer, as `[[age_ms, rate], ...]` pairs
oldest first — `age_ms` is the ms since this node started, the
rate to two decimals like the live value — so a JSON consumer
can see the rate fall over time instead of only its live value.
The samples are taken once per probe cycle (~100 ms by default,
so 16 samples cover ~1.6 s), for ALIVE and SUSPECT peers only:
a DEAD peer's history is frozen at the value it reached when
the peer went DEAD, since its window no longer changes, and
sampling it would only push the interesting fall out of the
bounded ring. The field is `null` for self — a node never
probes itself, so it has no window to sample — and `[]` for a
peer no probe cycle has sampled yet. Polling `JSON` never moves
the history it reads — the samples come from the prober thread,
not from a control-plane read — and the history is sampled
whether phi-accrual is on or not: the rate exists in both
modes, so the history does too. Like the rate itself it is
local measurement, never gossiped and never persisted: a
restarted node starts with an empty history until its probes
fill the window again.

```sh
./pulse-node --port 17101 --control-port 18401 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{...,"probe_rate":0.80,"probe_rate_history":[[1200,1.00],[1300,0.95],[1400,0.80]]},...]}
```

## Per-member probe-rate history in METRICS and PROMETHEUS

The `JSON` history shows the whole fall, but a text-protocol
consumer and a scraper should not have to parse `JSON` to see
it. The same 16 sampled windowed rates now also ride on the
other two surfaces (0.74.0), summarised the way `phi_history`
is: `METRICS` carries one `RATEHIST <id> <latest> <min>
<samples> [buckets]` line per member with at least one sample
(raw buckets trailing since 1.30.0, see "Per-member
probe-rate histogram"), after the
`LOWRATE` lines — the latest sampled rate, the minimum over the
window, and how many of the 16 slots are filled, two decimals
like `JSON` — and `PROMETHEUS` carries the same three as
`pulse_member_probe_rate_history_latest` /
`pulse_member_probe_rate_history_min` /
`pulse_member_probe_rate_history_samples` gauges, plus a real
histogram per member, `pulse_member_probe_rate_history` —
cumulative buckets at `le="0.5"`, `"0.75"`, `"0.9"`, `"0.95"`,
`"1"` and `"+Inf"`, plus `_sum` and `_count` — so a scraper can
compute quantiles of a peer's rate history instead of trusting
the latest and minimum alone. The minimum, not the maximum, is
the interesting extreme: a probe rate fails downward, so the
worst sample in the window is the lowest one, the mirror of
phi history's maximum. The rule is the `JSON` rule minus the
phi-mode gate: the rate exists whether phi-accrual is on or
not, so the history does too — self never probes itself and so
has no line or gauge, a peer no probe cycle has sampled yet
has none, and a DEAD member keeps its frozen history until GC,
so the shape of the fall at suspicion stays visible after the
peer is gone, on all three surfaces.

```sh
./pulse-node --port 17101 --control-port 18401 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... low_probe_rate_peers=0 ...
# RATEHIST 127.0.0.1:17102 0.80 0.80 2 [0,0,2,0,0,0]
# END
./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# pulse_member_probe_rate_history_latest{member="127.0.0.1:17102"} 0.80
# pulse_member_probe_rate_history_min{member="127.0.0.1:17102"} 0.80
# pulse_member_probe_rate_history_samples{member="127.0.0.1:17102"} 2
# pulse_member_probe_rate_history_bucket{member="127.0.0.1:17102",le="0.9"} 1
# pulse_member_probe_rate_history_bucket{member="127.0.0.1:17102",le="+Inf"} 2
# pulse_member_probe_rate_history_sum{member="127.0.0.1:17102"} 1.80
# pulse_member_probe_rate_history_count{member="127.0.0.1:17102"} 2
```

## Flap counter

A peer that dies once is an incident; a peer that keeps dying
and coming back is an unstable member, and the log alone does
not say how often it has happened — the evidence scrolls away.
Each member now carries a flap count (0.75.0): one completed
ALIVE -> SUSPECT -> ALIVE cycle (a refuted suspicion, the peer
came back) or ALIVE -> SUSPECT -> DEAD cycle (the peer died
after being suspected) is one flap. The count is the lifetime
total on this node — `"flap_count"` per member in `JSON` — plus
`"flaps_10m"`, how many of those flaps completed in the last
10 minutes, so a consumer can tell a peer flapping right now
from one that flapped an hour ago. The same two numbers ride
in `METRICS` as one `FLAP <id> <count> <recent>` line per
member with at least one flap, after the `RATEHIST` lines, and
in `PROMETHEUS` as `pulse_member_flap_count_total` (a counter)
and `pulse_member_flaps_10m` (a gauge), one labelled sample per
member with at least one flap.

A flap counts the same whether this node detected it or learned
it from gossip: the bookkeeping sits on the state transitions
themselves, so a SUSPECTED learned from a peer and a REVIVED
learned from a peer complete a cycle exactly like a locally
detected one. Three cases are deliberately not flaps. A
suspicion alone is not one — the cycle only completes when the
member leaves SUSPECT, so a peer sitting SUSPECT right now has
not flapped yet. A direct ALIVE -> DEAD with no suspicion in
between is not one — a graceful-leave announcement, or gossip
that a peer is DEAD at a higher incarnation without this node
ever suspecting it, has no cycle in it. And a member that
arrives SUSPECT from gossip — never ALIVE on this node — and is
then reported ALIVE is not one either: the cycle has to start
on this node, so a revival of a suspicion this node never saw
begin does not count. A DEAD peer coming back ALIVE is a
restart, not a flap: the SUSPECT -> DEAD leg already counted
the cycle when the peer died.

Both numbers are always numbers, never null: 0 for self (a node
never suspects itself) and for a peer that never flapped, and a
DEAD member keeps its count until GC, like its probe counts, so
the flaps that killed it stay visible after it is gone. The
10-minute count is read off a ring of the last 16 flap times,
so it saturates at 16: a peer flapping more than 16 times in
10 minutes still reads 16 recent, while the lifetime count
keeps growing — the recent number says "flapping right now",
the lifetime number says "how often in total". Like every other
per-member measurement the count is local, never gossiped and
never persisted: a restarted node starts at 0 until its peers
flap again.

```sh
./pulse-node --port 17101 --control-port 18401 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{...,"flap_count":3,"flaps_10m":2},...]}
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... low_probe_rate_peers=0 ...
# FLAP 127.0.0.1:17102 3 2
# END
./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# pulse_member_flap_count_total{member="127.0.0.1:17102"} 3
# pulse_member_flaps_10m{member="127.0.0.1:17102"} 2
```

## Flap-rate alert

The flap count above says how often a peer has flapped, but a
lifetime count never falls: a peer that flapped three times in
January and never again still reads 3 forever. With
`--flap-rate-threshold N` a node watches the recent count
itself: an ALIVE peer whose completed flap cycles in the last
10 minutes reach N counts as flap-rate, and the node says so
five ways — a `FLAPRATE <id> flaps=3 threshold=3` log line, a
`FLAPRATE` event on the `WATCH` stream (carrying the count as a
trailing ` flaps_10m=<n>`, frozen at the crossing, and persisted
in `<data-dir>/events` like every other event), a
`"flap_rate":true` flag on that member in `JSON`, a
`flap_rate_peers` count in `METRICS` and in the `JSON` metrics
object (plus a `FLAPRATE <id> <flaps>` line in `METRICS`), and a
`pulse_flap_rate_peers` gauge in `PROMETHEUS`. The default is 0,
which disables the warning entirely: without a threshold the node
reports no flap-rate peers, logs no `FLAPRATE` lines, and records
no `FLAPRATE` events, exactly as before.

```sh
./pulse-node --port 17101 --control-port 18401 --flap-rate-threshold 3 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{...,"flap_count":3,"flaps_10m":3,"flap_rate":true},...],"metrics":{...,"flap_rate_peers":1,...}}
./pulse-ctl 127.0.0.1:18401 METRICS
# METRICS ... flap_rate_peers=1 ...
# FLAP 127.0.0.1:17102 3 3
# FLAPRATE 127.0.0.1:17102 3
# END
./pulse-ctl 127.0.0.1:18401 PROMETHEUS
# pulse_flap_rate_peers 1
# pulse_member_flaps_10m{member="127.0.0.1:17102"} 3
```

The threshold is a count, not a rate: a peer that completed 3
flap cycles in the last 10 minutes counts with a threshold of 3,
and one that completed 2 does not — the comparison is at or
above, so the warning fires on the Nth flap, not the (N+1)th.
The count is the same `flaps_10m` the surfaces already report,
so the predicate and the surfaces agree, and it saturates at 16:
the ring only holds the last 16 flap times, so a threshold above
16 could never fire — it is a clean startup error instead of a
silent never. A peer never flapped has a recent count of 0, so it
never counts, and self is never flap-rate (a node never suspects
itself, so it has no flaps to judge).

The log line and the event fire once per flap-rate episode, not
once per probe cycle: the first probe cycle that sees the recent
count at or above the threshold logs `FLAPRATE` and records the
event, later cycles while the peer keeps flapping log nothing,
and the warning re-arms only when the count falls back below the
threshold — so a peer that recovers and flaps again warns again.
The recovery itself is announced, not silent: the probe cycle
that sees the count back below the threshold logs one `FLAPOK
<id> flaps=2 threshold=3` line and records one `FLAPOK` event
carrying the fallen count as a trailing ` flaps_10m=<n>`, frozen
at the recovery and persisted in `<data-dir>/events` like the
`FLAPRATE` event — so a consumer watching the alert lifecycle
sees the episode end, and the flag in `JSON`, `METRICS` and
`PROMETHEUS` clears at the same moment the `FLAPOK` fires, never
before it. The `FLAPOK` fires once per episode, re-armed by the
next `FLAPRATE`. The recovery is covered end to end by
`tests/test_flapok.sh`, which drives a peer through
kill/restart cycles until the `FLAPRATE` fires and then waits the
real 10 minutes for the flaps to age out of the window — about
11 minutes a run, the price of testing the real window instead
of a shortened one. The re-arm is on recovery, the same way the
quiet and low-probe-rate warnings' are: the count only falls as
flaps age out of the 10-minute window, so clearing on contact
would re-fire almost at once for a peer still flapping. The flag
in `JSON` clears the moment the peer is suspected: a SUSPECT peer
is not flap-rate, the suspicion already says it is silent, and
the warning exists to say something while the peer is still
counted ALIVE, not to repeat the suspicion. The count itself
stays measurable for a SUSPECT or DEAD peer — a DEAD member keeps
its count until GC, like its probe counts — so a consumer can
still see how fast the peer was flapping when it died.

Two honest caveats. A recovery only fires while the peer is
ALIVE: the count falls only as flaps age out of the window, so a
peer that flapped 3 times and then died never gets a `FLAPOK` —
its episode ends with the `DEAD` line instead — and a peer that
keeps flapping once every few minutes can stay above the
threshold for a long time, since each new flap refreshes the
window. And the count is local measurement, like the flap count
itself: it is never gossiped, so two nodes can disagree about
whether a third peer is flap-rate, and a restarted node forgets
every flap until its peers flap again.

## Flap event on the WATCH stream

The flap count says how often a peer has flapped, and the
flap-rate alert says when it is flapping too fast — but neither
says when a flap actually happens. A consumer watching the
`WATCH` stream had to poll `JSON` or `METRICS` to see the count
climb, and a flap that completed between two polls was invisible
as an event: the stream carried the `REVIVED` or `DEAD` that
ended the cycle, but nothing saying the cycle was a flap. Now
every completed flap cycle records one `FLAP` event on the
stream, right after the `REVIVED` or `DEAD` event for the same
transition, carrying the lifetime flap count frozen as a trailing
` flap_count=<n>` and the recent count frozen as a trailing
` flaps_10m=<n>` — the same values `JSON` reports as
`"flap_count"` / `"flaps_10m"` and `METRICS` as a `FLAP` line —
so a replayed `FLAP` event still shows which flap this was, the
first or the third, instead of only that one happened. The event
is persisted in `<data-dir>/events` like every other event, and
replayable with `WATCH FROM <seq>`.

```sh
./pulse-ctl 127.0.0.1:18401 WATCH
# OK watching seed_rejoin_pending=0
# SNAPSHOT 127.0.0.1:17101 1 ALIVE - self
# SNAPSHOT 127.0.0.1:17102 1 ALIVE 12 peer-file
# END seed_rejoin_pending=0
# EVENT 1 JOINED 127.0.0.1:17102 1 1795450000
# EVENT 2 SUSPECTED 127.0.0.1:17102 1 1795450001
# EVENT 3 DEAD 127.0.0.1:17102 1 1795450002
# EVENT 4 FLAP 127.0.0.1:17102 1 1795450002 last_seen_ms=512 probes_sent=47 probes_answered=45 flaps_10m=1 flap_count=1
```

A flap completes at exactly one transition, so exactly one
`FLAP` event records it: the SUSPECT -> ALIVE leg on a direct
contact revival or a gossip-learned revival, and the SUSPECT ->
DEAD leg on the probe cycle's suspect-to-dead sweep or a
gossip-learned death — local and gossip-learned cycles count
the same, like the counter itself. A suspicion alone is not a
flap, so a `SUSPECTED` is never followed by a `FLAP`; a direct
ALIVE -> DEAD with no suspicion in between is not one either;
and a DEAD peer coming back is a restart, not a flap, so its
`REVIVED` carries no `FLAP` after it. The event is subscribable
by name — `WATCH FLAP` carries only flap completions — but it
lands on no state for the state filter: a flap ending ALIVE
lands on ALIVE and one ending DEAD lands on DEAD, so no single
state is right for the type, and the state filter sees the
outcome through the `REVIVED` or `DEAD` event that rides just
before it, the same way `DROPPED` never matches a state filter.
Covered by unit tests for the word parse, the no-state result,
and the lifetime and recent counts round-tripping through
save/load, and by `tests/test_flap_event.sh`, which drives a
peer through a revival-completing flap and a death-completing
flap and checks the stream carries exactly one `FLAP` per
flap with the counts climbing 1, 2, 3 in order, the persisted
file and a replay carrying the same lines, and a `WATCH FLAP`
stream carrying only the `FLAP` events.

## Gossip-stall alert

The quiet-peer warning watches the last-contact age — but a peer
that answers probes and stops gossiping never goes quiet: its
`last_seen_ms` stays fresh, it is never suspected, and nothing in
the log says it stopped talking. That is the failure the
gossip-stall alert watches instead. With `--gossip-stall-ms N` a
node tracks, per peer, how long since it last received a GOSSIP,
SYNC or JOIN datagram from that peer — the last-gossip age, kept
separate from the last-contact age, which moves on any direct
contact including a probe ACK — and an ALIVE peer whose
last-gossip age rises above N ms counts as stalled, and the node
says so five ways — a `STALL <id> age=Nms threshold=Mms` log line,
a `STALL` event on the `WATCH` stream (carrying the age as a
trailing ` last_gossip_ms=<ms>`, frozen at the crossing, and
persisted in `<data-dir>/events` like every other event), a
`"gossip_stall":true` flag on that member in `JSON`, a
`gossip_stall_peers` count in `METRICS` and in the `JSON` metrics
object (plus a `pulse_gossip_stall_peers` gauge in `PROMETHEUS`),
and a `"last_gossip_ms"` age on every member in `JSON` — how long
since gossip arrived from it, `null` for self and for a peer never
heard gossiping from, so a consumer can watch the age climb
toward the threshold instead of only learning about it when the
warning fires. The default is 0, which disables the warning
entirely: without a threshold the node reports no stalled peers,
logs no `STALL` lines, and records no `STALL` events, exactly as
before — but the `"last_gossip_ms"` age is still reported, since
it is a measurement, not a warning.

```sh
./pulse-node --port 17101 --control-port 18401 --gossip-stall-ms 1000 --data-dir /tmp/p1
./pulse-ctl 127.0.0.1:18401 JSON
# {"id":"127.0.0.1:17101",...,"members":[{...,"last_gossip_ms":1250,"gossip_stall":true},...],"metrics":{...,"gossip_stall_peers":1,...}}
```

The comparison is on the last-gossip age, not on the probe
timeout: a peer that answers its probes stays ALIVE forever, so
any age above the threshold means the peer has stopped gossiping
entirely — a wedged gossip loop, a partition that drops UDP
digests but not probe replies, a peer that crashed its sender
thread but not its responder — while the probe path still says it
is alive. A peer never heard gossiping from has no age and is
never stalled: a seed that never gossiped is a different problem,
and a zero would claim nothing. SUSPECT and DEAD peers are not
stalled either — a suspicion already says the peer is silent — so
the warning is only for a peer still counted ALIVE. The warning
is once per episode: a persistently stalled peer logs one `STALL`
line and records one `STALL` event, and a peer that gossips again
and goes silent again warns again.

When gossip from the peer arrives again — its last-gossip age back
at or below the threshold — the node logs a `STALLOK <id>
age=Nms threshold=Mms` line once per episode and records a
`STALLOK` event carrying the age when gossip resumed, so the
recovery is visible too instead of the flag silently clearing —
the mirror of `QUIETOK` for the quiet-peer warning. A peer that
goes SUSPECT while stalled keeps its flag until it revives to
ALIVE, so its `STALLOK` fires only once the recovery stuck.

The threshold needs care: a converged cluster sends no gossip at
all until something changes (delta encoding), so the only gossip
a healthy peer sends is the periodic anti-entropy SYNC — one
random peer every `--sync-interval-ms` (10 s by default) — so the
threshold must sit well above that SYNC gap (tens of seconds,
growing with cluster size since each SYNC goes to one peer) and
below whatever silence the operator considers a stall, or it
fires on healthy clusters. On a 2-node cluster a peer SYNCs its
only peer every 10 s, so a 30 s threshold is quiet; on a 10-node
cluster the gap between SYNCs to one peer averages ~90 s, so the
same threshold is tight. While the cluster is changing — joins,
deaths, flaps — gossip flows every round, so a stalled peer is
visible quickly; while it is converged, only the SYNC keeps the
age fresh. Covered by unit tests for the predicate (threshold
edge, disabled, never gossiped, SUSPECT/DEAD not stalled, direct
contact not clearing the age, the count excluding self), the
`STALL`/`STALLOK` word parse and ALIVE state, and the last-gossip
age round-tripping through save/load, and by
`tests/test_gossip_stall.sh`, which drives a Python stand-in peer
through a quiet-then-gossiping cycle twice and checks the `STALL`
log line and event fire exactly once per episode with an age above
the threshold, the `JSON` flag / `METRICS` count / `PROMETHEUS`
gauge all read stalled while the peer is still ALIVE, the `STALLOK`
line and event fire exactly once per episode with an age at or
below the threshold and no `SUSPECTED` event at all, and the
persisted file and a replay carry the same lines.

## Time since last gossip per member

The gossip-stall alert tells an operator when a peer's last-gossip
age has crossed a threshold, and `JSON` carries the age itself as
`last_gossip_ms` — but the other two surfaces had no per-member
age to judge it against: `METRICS` only had the `gossip_stall_peers`
count, and `PROMETHEUS` only the matching gauge, so a
text-protocol consumer or a scraper could see that something was
stalled but not which peer, or how close a healthy peer was to
stalling. The last-contact age had the same gap in 0.59.0 and
closed it with a `LASTSEEN` line and a gauge; the last-gossip age
closes it the same way.

So `METRICS` now carries one `LASTGOSSIP <id> <ms>` line per
member heard gossiping from, after the `LASTSEEN` lines, and
`PROMETHEUS` carries one
`pulse_member_last_gossip_ms{member="<id>"}` gauge sample per
member heard gossiping from — the same value `JSON` reports as
`last_gossip_ms`, under the same rule: the age is now minus the
member's `last_gossip_ms`, the last GOSSIP, SYNC or JOIN datagram
received from it. Self is excluded everywhere: it never gossips
to itself, so its last-gossip age would be uptime, not a gossip
age. A peer never heard gossiping from reports `null` in `JSON`
and has no line or gauge sample — an absent value, not a zero,
because a zero would claim gossip just now. A live peer's age
stays under a few gossip rounds while the cluster is changing,
and under one SYNC interval while it is converged; a stalled
peer's climbs past `--gossip-stall-ms` while its `LASTSEEN` age
stays flat, because it still answers probes — the two ages
together say whether the peer is quiet or only gossip-quiet. A
DEAD member keeps its line and gauge sample until GC, the age
growing — how long it has been silent on the gossip channel —
where the stall flag disappears the moment the member goes DEAD.
Covered by unit tests for the exact canned lines in `METRICS`
and `PROMETHEUS` (the two heard-gossiping-from peers, self and
the never-heard-gossiping-from peer absent, and the 64th member
rendering in the growth test) and by
`tests/test_last_gossip.sh`, which checks all three surfaces for
a live peer, self, and a never-started peer, that the
`LASTGOSSIP` lines ride after the `LASTSEEN` lines and before
the `RTT` lines, and that the age grows while a crashed peer
sits SUSPECT.

Since 0.91.0 the age is also frozen onto every `WATCH` `EVENT`
line — a trailing ` last_gossip_ms=<ms>` after the
`probe_rate_hist` field when it is present — and into the
persisted `<data-dir>/events` file, for every event whose member
was heard gossiping from, not just a `STALL` or `STALLOK`: a
replayed `SUSPECTED` still shows how gossip-quiet the peer was
when it was suspected, and a `DEAD` a larger age than the
`SUSPECTED` before it. Self and a member never heard gossiping
from carry no field, never a fabricated zero, and a member
already gone from the table when the event is recorded carries
none either — a `DROPPED` writes the plain five fields. Old
lines without the field still load with no age. Adding the
trailing field to every event line meant widening the
`$`-anchored `EVENT`-line regexes in the shell tests to tolerate
the optional new field, as in 0.88.0. Covered by unit tests for
the age round-trip on a `FLAP` event (875 ms) through save/load
and for old-format lines loading with no age, and by the extended
`tests/test_last_gossip.sh`, which checks the live `WATCH`
`SUSPECTED` carries a frozen age, the persisted file and a
`WATCH FROM 0` replay carry the same event with the same frozen
age, no line for self carries a field, and the never-started
peer's `DEAD` carries none.

## Probe RTT in the event log

Since 0.92.0 the last, mean and worst probe RTT are also frozen
onto every `WATCH` `EVENT` line — trailing ` rtt_ms=<ms>
rtt_max_ms=<ms>` after the ` last_gossip_ms` field when it is
present, and ` rtt_mean_ms=<ms>` in its long-standing place after
the suspicion duration when it is present — and into the persisted
`<data-dir>/events` file, for every event whose member answered a
probe: a replayed `SUSPECTED` still shows how slow the peer's last
answer was and the worst probe it ever answered before it went
quiet — the one slow probe the mean hides — and a `DEAD` shows the
same three values frozen at the death, since no new probe can be
answered after the peer dies. The mean rode only on `SLOW`/`SLOWOK`
events before 0.92.0; the last and worst are new. Self and a member
that never answered a probe carry none of the three, never a
fabricated zero, and a member already gone from the table when the
event is recorded carries none either — a `DROPPED` writes the plain
five fields. Old lines without the fields still load with no RTTs. The WATCH line buffer grew from 256 to 1024 bytes with it, and the persisted-log read buffer from 512 to 1024: the longest line — a FLAP for a peer that answered probes, with every trailing field frozen — runs past 256 bytes now, and the old buffer silently truncated it mid-field and swallowed the newline, gluing the next event onto the same line — caught by `tests/test_watch.sh`, whose DROPPED-on-LEAVE check failed on the glued line.
Adding the trailing fields to every event line meant widening the
`$`-anchored `EVENT`-line regexes in the shell tests to tolerate
the optional new pair, as in 0.88.0 and 0.91.0. Covered by unit
tests for the three values round-tripping on a `FLAP` event (last
1 ms, mean 0 ms, worst 4 ms) through save/load and for old-format
lines loading with no RTTs, and by `tests/test_rtt_watch.sh`, which
checks the live `WATCH` `SUSPECTED` carries sane values (0 <= mean
<= max and 0 <= last <= max), the `DEAD` carries the same three
values frozen, the persisted file and a `WATCH FROM 0` replay carry
the same values, no line for self carries a field, and the
never-started peer's `SUSPECTED` carries none.

## Flap counts in the event log

Since 0.93.0 the flap counts are also frozen onto every `WATCH`
`EVENT` line — trailing ` flaps_10m=<n> flap_count=<n>` after the
` rtt_mean_ms` field when it is present — and into the persisted
`<data-dir>/events` file, for every event whose member has flapped
at least once: a replayed `SUSPECTED` still shows how often the
peer had flapped before it went quiet, a `DEAD` shows which flap
the death completed, and a `REVIVED` shows which flap the revival
completed, since the counts are read off the member at record
time — the `DEAD` and `REVIVED` already carry the just-completed
flap, because the table is updated before the event is recorded,
while a `SUSPECTED` carries the count as of before the flap
completes. The recent count rode only on `FLAPRATE`/`FLAPOK`
events before 0.93.0 and the lifetime count only on `FLAP` events.
Self and a member that never flapped carry neither count, never a
fabricated zero, and a member already gone from the table when the
event is recorded carries none either — a `DROPPED` writes the plain
five fields. Old lines without the fields still load with neither
count. Adding the trailing fields to every event line meant
widening the `$`-anchored `EVENT`-line regexes in the shell tests
to tolerate the optional new pair, as in 0.88.0, 0.91.0 and 0.92.0,
and the `FLAPRATE`/`FLAPOK` regexes to tolerate the lifetime count
now riding next to the recent one. Covered by unit tests for a
`FLAPRATE` line round-tripping with both counts through save/load,
and by `tests/test_flap_event_log.sh`, which drives a peer through
a revival-completing flap and a death-completing flap and checks
the `SUSPECTED` before any flap carries no fields, the `REVIVED`
and the second `SUSPECTED` carry the settled counts frozen, the
`DEAD` carries the counts one higher, and the persisted file and a
`WATCH FROM 0` replay carry the same `DEAD` line.

## Detection latency in the event log

Since 0.94.0 the per-member detection latency is also frozen onto
every `WATCH` `EVENT` line — trailing
` detect_ms=<ms> suspect_dead_ms=<ms>` after the ` rtt_max_ms`
field when it is present — and into the persisted
`<data-dir>/events` file, for every event whose member this node
has locally measured: a replayed `SUSPECTED` still shows how long
the peer had been quiet before this suspicion fired, and a `DEAD`
shows how long the suspicion lasted before the death, since the
values are read off the member at record time — the `SUSPECTED`
already carries the latency this suspicion just measured, because
the sample is recorded before the event, and the `DEAD` already
carries the duration this death just swept, for the same reason,
while a later `SUSPECTED` for the same peer still shows the
duration of the previous death. The two fields are independent: a
peer suspected but not yet swept dead carries a `detect_ms` and no
`suspect_dead_ms`, and a suspicion learned from gossip directly
adds no sample to either, like the global latencies. Self and a
member never suspected by this node carry neither field, never a
fabricated zero, and a member already gone from the table when the
event is recorded carries none either — a `DROPPED` writes the plain
five fields. Old lines without the fields still load with neither
value. Adding the trailing fields to every event line meant
widening the `$`-anchored `EVENT`-line regexes in the shell tests
to tolerate the optional new pair, as in 0.88.0, 0.91.0, 0.92.0
and 0.93.0. Covered by unit tests for a `FLAP` line round-tripping
with both latencies through save/load, and by
`tests/test_detect_event_log.sh`, which kills a peer and checks the
`SUSPECTED` carries the frozen `detect_ms` agreeing with `JSON`
and no `suspect_dead_ms`, the `DEAD` carries the same frozen
`detect_ms` and the frozen `suspect_dead_ms` agreeing with `JSON`,
and the persisted file and a `WATCH FROM 0` replay carry the same
`DEAD` line.

## Detection-latency aggregates in the event log

Since 0.98.0 the per-member detection-latency aggregates are also
frozen onto every `WATCH` `EVENT` line — trailing
` detect_mean_ms=<ms> detect_max_ms=<ms> detect_samples=<n>` after
the ` suspect_dead_ms` field when it is present, and trailing
` suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
suspect_dead_samples=<n>` after the ` detect_samples` field when
it is present — and into the persisted `<data-dir>/events` file,
for every event whose member this node has locally measured: a
replayed `SUSPECTED` still shows how long detection usually takes
for this peer and how many suspicions that is over, not only how
long this one suspicion took, and a `DEAD` shows how long
suspicions usually last for this peer, since the values are read
off the member at record time — the `SUSPECTED` already carries
the aggregates over the suspicion just measured, because the
sample is recorded before the event, and the `DEAD` already
carries the aggregates over the death just swept, for the same
reason, while a later `SUSPECTED` for the same peer still shows
the aggregates of the previous deaths. The two triples are
independent, under the same gates as the last values: a peer
suspected but not yet swept dead carries a detect triple and no
suspect-dead triple, and a suspicion or death learned from gossip
directly adds no sample to either, like the global latencies. Self
and a member never suspected or swept dead by this node carry
neither triple, never a fabricated zero, and a member already
gone from the table when the event is recorded carries none
either — a `DROPPED` writes the plain five fields. Old lines
without the fields still load with neither triple. Adding the
trailing fields to every event line meant widening the
`$`-anchored `EVENT`-line regexes in the shell tests to tolerate
the optional new triples, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0,
0.94.0, 0.95.0, 0.96.0 and 0.97.0. Covered by unit tests for a
`FLAP` line round-tripping with both triples through save/load —
mean 225 ms, worst 300 ms over 2 suspicions, mean 301 ms, worst
302 ms over 2 swept deaths — and by
`tests/test_detect_stats_event_log.sh`, which kills a peer and
checks the `SUSPECTED` carries the frozen detect triple agreeing
with `JSON` and no suspect-dead triple, the `DEAD` carries the
same frozen detect triple and the frozen suspect-dead triple
agreeing with `JSON`, and the persisted file and a `WATCH FROM 0`
replay carry the same `DEAD` line.

## Member source and metadata in the event log

Since 0.99.0 the member's source and metadata are also frozen
onto every `WATCH` `EVENT` line — trailing ` source=<word>`
after the ` phi_hist_list` field when it is present, and trailing
` meta=<k=v,k=v>` after the ` source` field when it is present —
and into the persisted `<data-dir>/events` file, for every event
whose member is still in the table when the event is recorded: a
replayed `SUSPECTED` still shows how this node found the peer
and what it was tagged with when the suspicion fired, and a
`DEAD` shows the same provenance frozen at the death, since the
values are read off the member at record time — a later `META`
change cannot rewrite what an earlier event saw, and a dead peer
keeps the tags it died with until it is garbage-collected. The
source is where this node learned the member from — "self" for
this node itself, "seed" for a `--seed`, "peer-file" for a member
of the `--peer-file` or kept from an earlier peer file,
"discovered" for anything learned from gossip or a `JOIN` — the
same provenance `JSON` reports as `source` and `PEERS` prints.
The metadata is the member's annotations as a comma-separated
`key=value` list — the same pairs `JSON` reports as the `meta`
object, in the order the member carries them. The two are
independent: a member in the table always carries a source, with
or without annotations, so a peer with no `meta` still freezes
its source, while a member already gone from the table when the
event is recorded carries neither — a `DROPPED` writes the plain
five fields — and a member with no annotations carries no `meta`
field, never a fabricated empty one. Old lines without the fields
still load with an empty source and no metadata. Adding the
trailing fields to every event line meant widening the
`$`-anchored `EVENT`-line regexes in the shell tests to tolerate
the optional new pair, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0,
0.94.0, 0.95.0, 0.96.0, 0.97.0 and 0.98.0. Covered by unit tests
for a `FLAP` line round-tripping with a source and two
annotations through save/load — learned from a seed, tagged
`role=api` and `zone=us-east-1` — and for old-format lines
loading with neither, and by
`tests/test_source_meta_event_log.sh`, which starts three nodes
from one peer file — one tagged, one untagged — and checks the
`SUSPECTED` and `DEAD` for the tagged peer carry the frozen
` source=peer-file meta=role=api,zone=us-east-1` agreeing with
`JSON`, the `SUSPECTED` and `DEAD` for the untagged peer carry
the frozen ` source=peer-file` and no `meta` field, and the
persisted file and a `WATCH FROM 0` replay carry the same `DEAD`
lines.

## Phi history in the event log

Since 0.95.0 the per-member phi-history summary is also frozen
onto every `WATCH` `EVENT` line — trailing
` phi_hist=<latest> <max> <samples>` after the
` suspect_dead_ms` field when it is present — and into the
persisted `<data-dir>/events` file, for every event whose member
has a sampled phi history: a replayed `SUSPECTED` still shows how
far the peer's phi had climbed before the suspicion fired, and a
`DEAD` shows the same summary frozen at the death, since the
values are read off the member at record time — the `SUSPECTED`
already carries the crossing sample, because the history is
sampled on the probe cycle before the suspicion is raised, and
the `DEAD` already carries the samples taken while the peer sat
`SUSPECT`, because sampling continues for `SUSPECT` peers until
the sweep declares them dead. The gate is the same as the
`PHIHIST` line's: phi-accrual mode on, heartbeat history with at
least `PULSE_PHI_MIN_SAMPLES` intervals, at least one sample
taken — a node without `--phi-accrual` carries no field, and a
member with fewer than `PULSE_PHI_MIN_SAMPLES` heartbeat
intervals — whose samples would all read 0.0 — carries none
either, never a fabricated zero. Self and a member already
gone from the table when the event is recorded carry none either
— a `DROPPED` writes the plain five fields. Old lines without
the field still load with no summary. Adding the trailing field
to every event line meant widening the `$`-anchored `EVENT`-line
regexes in `tests/test_phi_watch.sh` to tolerate the optional
new triple, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0 and 0.94.0.
Covered by unit tests for a `FLAP` line round-tripping with the
summary through save/load and for old-format lines loading with
no summary, and by `tests/test_phi_hist_event_log.sh`, which
kills a peer in phi-accrual mode and checks no event carries the
field before the crash though `JSON` already reports a
`phi_history`, the `SUSPECTED` carries the frozen summary with a
maximum at least the 8.0 threshold and at least the crossing phi
on the same line, the `DEAD` carries the frozen summary with the
maximum still at least the threshold, and the persisted file and
a `WATCH FROM 0` replay carry the same `DEAD` line.

## Per-kind gossip traffic counts in the event log

Since 0.96.0 the per-kind gossip traffic counts are also frozen
onto every `WATCH` `EVENT` line — trailing
` traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]`
after the ` phi_hist` field when it is present — and into the
persisted `<data-dir>/events` file, for every event whose member
had exchanged any gossip traffic with this node: a replayed
`SUSPECTED` still shows which kinds of traffic the pair had
exchanged before the peer went quiet, and a `DEAD` shows the
kinds that kept climbing while the peer sat `SUSPECT`, since
the values are read off the member at record time — the
`SUSPECTED` already carries PINGs sent while the peer was still
answering, because the probe cycle runs before the suspicion is
raised, and the `DEAD` already carries the PINGs sent while the
peer sat `SUSPECT`, because probing continues for `SUSPECT`
peers until the sweep declares them dead. The six counts in
each list are in `PULSE_TRAFFIC_KINDS` order — PING, ACK,
PING_REQ, JOIN, GOSSIP, SYNC — the same order `JSON` reports
them in the `traffic` object and `METRICS` in the `TRAFFIC`
line, so each list sums to the ` traffic_sent` /
` traffic_recv` total on the same line. The gate is the same as
the traffic totals': a member that never exchanged any traffic
carries neither list, never a fabricated zero. Self and a member
already gone from the table when the event is recorded carry
none either — a `DROPPED` writes the plain five fields. Old
lines without the fields still load with all twelve counts -1.
Adding the trailing fields to every event line meant widening
the `$`-anchored `EVENT`-line regexes in the shell tests to
tolerate the optional new pair, as in 0.88.0, 0.91.0, 0.92.0,
0.93.0, 0.94.0 and 0.95.0. Covered by unit tests for the counts
round-tripping on a `FLAP` event (sent [40,30,2,1,25,22],
received [38,28,1,1,24,26]) through save/load and for
old-format lines loading with no counts, and by
`tests/test_traffic_kinds_event_log.sh`, which kills a peer and
checks the `SUSPECTED` carries frozen counts summing to its
totals with at least one PING sent, the `DEAD` carries frozen
counts summing to its totals with the sent PING count at least
the `SUSPECTED`'s, and the persisted file and a `WATCH FROM 0`
replay carry the same `DEAD` line.

## Full phi history in the event log

Since 0.97.0 the member's whole 16-sample phi history is also
frozen onto every `WATCH` `EVENT` line — trailing
` phi_hist_list=[[age,phi],[age,phi],...]` after the
` traffic_recv_kinds` field when it is present — and into the
persisted `<data-dir>/events` file, for every event whose member
has a sampled phi history: a replayed `SUSPECTED` still shows how
phi climbed sample by sample before the suspicion fired, and a
`DEAD` shows the climb frozen at the death, since the values are
read off the member at record time — the `SUSPECTED` already
carries the crossing sample, because the probe cycle samples phi
before the suspicion is raised, and the `DEAD` already carries
the samples taken while the peer sat `SUSPECT`, because sampling
continues for `SUSPECT` peers until the sweep declares them dead.
The pairs are the same `[age_ms, phi]` pairs `JSON` reports as
`phi_history`, oldest first, ages in ms since the node started,
so the frozen list's length equals the ` phi_hist` sample count
on the same line, its last pair's phi equals the ` phi_hist`
latest, and its maximum pair equals the ` phi_hist` maximum —
the summary says how far phi climbed, the list says how it got
there. The gate is the same as the summary's: phi-accrual mode
on, heartbeat history with at least `PULSE_PHI_MIN_SAMPLES`
intervals, at least one sample taken — a node without
`--phi-accrual` carries no field, and a member with fewer than
`PULSE_PHI_MIN_SAMPLES` heartbeat intervals — whose samples
would all read 0.0 — carries none either, never a fabricated
zero. Self and a member already gone from the table when the
event is recorded carry none either — a `DROPPED` writes the
plain five fields. Old lines without the field still load with
no list. The longest event line — a `FLAP` for a peer that
answered probes, with every trailing field frozen — now runs
past 1024 bytes, so the `WATCH` line buffer and the persisted
log's read buffer both grew to 2048. Adding the trailing field
to every event line meant widening the `$`-anchored `EVENT`-line
regexes in `tests/test_phi_watch.sh` and
`tests/test_phi_hist_event_log.sh` to tolerate the optional new
list, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0, 0.94.0, 0.95.0 and
0.96.0. Covered by unit tests for a `FLAP` line round-tripping
with a 9-sample list through save/load — ages 800–1600 ms, phis
0.10 up to a maximum of 8.10 and latest 7.42, matching its
summary — and for old-format lines loading with no list, and by
`tests/test_phi_hist_list_event_log.sh`, which kills a peer in
phi-accrual mode and checks no event carries the field before
the crash though `JSON` already reports a `phi_history`, the
`SUSPECTED` carries the frozen list matching its ` phi_hist`
summary with a maximum at least the 8.0 threshold and at least
the crossing phi on the same line, the `DEAD` carries the frozen
list at least as long as the `SUSPECTED`'s with the maximum
still at least the threshold, and the persisted file and a
`WATCH FROM 0` replay carry the same `DEAD` line with the same
list.

## Seed-rejoin count

The seed-rejoin retry is silent unless you read the log: a node
waiting on a down seed logs one `REJOIN` line per retry only when
the seed had already been garbage-collected, and nothing at all for
a retry to a seed still SUSPECT/DEAD in the table. The count makes
the retry visible without the log: every re-JOIN the seed-rejoin
retry sends bumps `seed_rejoins` in `METRICS` and in the `JSON` metrics
object, and `pulse_seed_rejoin_total` in `PROMETHEUS` — one count
per re-JOIN, whether the seed was SUSPECT/DEAD in the table or
already GC'd, so the count can run ahead of the `REJOIN` lines in
the log. A node whose seeds were up at startup, or with no seeds
at all, reports 0.

```sh
./pulse-node --port 17102 --seed 127.0.0.1:17101 --control-port 18402 --data-dir /tmp/p2
./pulse-ctl 127.0.0.1:18402 METRICS
# METRICS suspected=1 dead=1 refutes=0 joins=0 seed_rejoins=2 seed_rejoins_by_seed=127.0.0.1:17101=2 ...
./pulse-ctl 127.0.0.1:18402 JSON
# ..."seed_rejoins":2,"seed_rejoins_by_seed":{"127.0.0.1:17101":2}...
./pulse-ctl 127.0.0.1:18402 PROMETHEUS
# pulse_seed_rejoin_total{seed="127.0.0.1:17101"} 2
```

Per-seed breakdown (0.54.0): the total says how often the retry
fires, but not to which seed — a node with three seeds and a
climbing total cannot tell which one is still down. `METRICS`
carries `seed_rejoins_by_seed=<id>=N,<id>=N` right after the total
(`-` when no seed has been re-joined yet), `JSON` carries the same
breakdown as `"seed_rejoins_by_seed":{"<id>":N}` in the metrics
object (`{}` when empty), and `PROMETHEUS` carries one labelled
sample per re-joined seed — `pulse_seed_rejoin_total{seed="<id>"}
N` — so a scraper can alert on a single seed that keeps being
rejoined; summing the labels gives the total. A seed that was
never re-joined has no entry anywhere (its count is implicitly 0),
entries appear in first-rejoin order, and the breakdown is local
measurement like the total: never gossiped, never persisted, reset
on restart.

Per-seed last rejoin (0.55.0): the count says how often each seed
was retried, but not when — a count that stopped climbing could
have stopped a minute ago or an hour ago. `METRICS` carries
`seed_last_rejoin_ms_by_seed=<id>=N,<id>=N` right after the
breakdown (`-` when no seed has been re-joined yet), `JSON`
carries the same timestamps as
`"seed_last_rejoin_ms":{"<id>":N}` in the metrics object (`{}`
when empty), and `PROMETHEUS` carries one labelled gauge sample
per re-joined seed — `pulse_seed_last_rejoin_ms{seed="<id>"} N`
— where N is the wall-clock time of that seed's most recent
re-JOIN, as unix milliseconds. Unix ms, not seconds: the retry
fires every 5–30 s, and second resolution would hide whether the
last attempt was this interval or the one before. A seed that was
never re-joined has no entry anywhere — there is no time to
report, so none is fabricated — entries appear in first-rejoin
order, like the counts, and a later re-JOIN to the same seed
moves only its timestamp; the timestamps are local measurement
like the counts: never gossiped, never persisted, reset on
restart.

```sh
./pulse-ctl 127.0.0.1:18402 METRICS
# ... seed_rejoins=2 seed_rejoins_by_seed=127.0.0.1:17101=2 seed_last_rejoin_ms_by_seed=127.0.0.1:17101=1700000100000 ...
./pulse-ctl 127.0.0.1:18402 JSON
# ..."seed_rejoins":2,"seed_rejoins_by_seed":{"127.0.0.1:17101":2},"seed_last_rejoin_ms":{"127.0.0.1:17101":1700000100000}...
./pulse-ctl 127.0.0.1:18402 PROMETHEUS
# pulse_seed_last_rejoin_ms{seed="127.0.0.1:17101"} 1700000100000
```

Two honest caveats. The count is local measurement, like the other
transition totals: it is never gossiped, so two nodes waiting on
the same down seed each count their own retries, and a restarted
node starts at 0 again — it is a lifetime counter for this process,
not a cluster-wide one. And it counts retries sent, not retries
answered: a seed that never comes up keeps the count climbing by
one per retry interval, which is exactly the signal — a climbing
count with no `JOIN` from the seed is a seed that is still down,
while a count that stops climbing once the cluster merges is a
seed that came up.

Per-seed rejoin backoff (0.56.0): the count says how often each seed
was retried and the timestamp says when, but neither says how long
the node will wait before trying again — a seed retried every 5 s
looks the same as one retried every 30 s until the next attempt
lands. `METRICS` carries
`seed_rejoin_backoff_ms_by_seed=<id>=N,<id>=N` right after the
last-rejoin timestamps (`-` when no seed has been re-joined yet),
`JSON` carries the same delays as
`"seed_rejoin_backoff_ms":{"<id>":N}` in the metrics object (`{}`
when empty), and `PROMETHEUS` carries one labelled gauge sample
per re-joined seed — `pulse_seed_rejoin_backoff_ms{seed="<id>"} N`
— where N is the delay in milliseconds the node will wait before
the next re-JOIN to that seed: the backoff for its consecutive
failures — 10 s after the first unanswered attempt, 20 s after
the second, 30 s from the third on — jittered ±10%, so the value
is the delay actually scheduled, not the unjittered policy value.
0 while the seed is ALIVE: the backoff resets the moment the seed
comes back, so a seed that merged reads 0 instead of the delay it
was last scheduled at, and a later outage starts again at the
base. A seed that was never re-joined has no entry anywhere,
entries appear in first-rejoin order like the counts, and the
delays are local measurement like the counts: never gossiped,
never persisted, reset on restart.

```sh
./pulse-ctl 127.0.0.1:18402 METRICS
# ... seed_rejoins=2 seed_rejoins_by_seed=127.0.0.1:17101=2 seed_last_rejoin_ms_by_seed=127.0.0.1:17101=1700000100000 seed_rejoin_backoff_ms_by_seed=127.0.0.1:17101=10000 ...
./pulse-ctl 127.0.0.1:18402 JSON
# ..."seed_rejoins":2,"seed_rejoins_by_seed":{"127.0.0.1:17101":2},"seed_last_rejoin_ms":{"127.0.0.1:17101":1700000100000},"seed_rejoin_backoff_ms":{"127.0.0.1:17101":10000}...
./pulse-ctl 127.0.0.1:18402 PROMETHEUS
# pulse_seed_rejoin_backoff_ms{seed="127.0.0.1:17101"} 10000
```

Two honest caveats. The delay is the scheduled wait, not a promise
about the wall clock: the retry fires on the prober's cycle, so a
loaded node can slip a cycle past the due time, and the jitter
moves each scheduled delay by up to 10% either way — the value
says which backoff step the seed is on, not the exact millisecond
the next JOIN goes out. And a seed that comes back after a long
outage can take up to the 30 s cap to be noticed: the backoff
trades merge latency for a quieter retry, so a ward that needs a
returning device noticed within seconds should keep the seed's
outage short or restart the waiting node, which resets every
backoff to the base.

## Detection-latency benchmark

`scripts/bench_detect.sh [3] [5] [9]` measures the thing the project
promises — how fast a crash is noticed. For each size it starts a
real N-node cluster on loopback with the default timings (100 ms
probe interval, 100 ms ack timeout, 300 ms suspect timeout), waits
for every node to report `STATUS alive=N`, SIGKILLs the last node,
and reads the first `SUSPECT` and `DEAD` lines for the victim out of
each survivor's log, timed against the kill with each node's own
start wall-clock. It reports the worst survivor, not the fastest, and
exits non-zero if any survivor fails to mark the victim DEAD within
5 s. A survivor may have detected the crash itself or learned it
from gossip — either way the number is when the cluster knew, which
is what an operator sees. `make bench` runs the default sizes.

Measured Dec 4, 2026, loopback on this machine, two runs (worst
survivor per size):

| nodes | crash -> SUSPECT | crash -> DEAD |
| ----- | ---------------- | ------------- |
| 3 | 300–354 ms | 618–668 ms |
| 5 | 315–487 ms | 624–692 ms |
| 9 | 326–408 ms | 649–656 ms |

Detection latency is nearly flat in cluster size on loopback: the
probe cycle picks a random peer each round, so a dead peer is
suspected once some survivor's random pick lands on it and the ack
timeout expires, and the suspect timeout then carries it to DEAD —
both dominated by the fixed timeouts, not by how many peers there
are. The numbers are loopback numbers; on a real ward network the
probe RTTs, not the timeouts, would move them.

## Adaptive phi threshold (`--phi-adaptive`)

A fixed phi threshold has one blind spot: it judges every peer by
the same number, but peers do not all have the same heartbeat
timing. A peer on a jittery link — a ward device on congested wifi,
a node sharing a loaded host — routinely shows phi 2 or 3 while it
is alive and answering, because its heartbeat gaps vary widely; a
node with `--phi-threshold 2.0` false-suspects it over and over,
flapping it SUSPECT and ALIVE, while a node with the threshold
raised to 8.0 to tolerate it is slow to suspect a genuinely dead
peer on a stable link.

With `--phi-adaptive` (which requires `--phi-accrual`), each peer
gets its own threshold: the configured `--phi-threshold` is the
floor, and the effective threshold for a peer is the floor or the
peer's healthy envelope plus a 2.0 margin, whichever is higher. The
envelope is the highest live phi the peer showed while it was ALIVE
and answering, decayed 1% per probe cycle so a one-off excursion
washes out in seconds while a peer that keeps peaking
re-establishes its envelope just as fast. Only samples below the
floor count toward the envelope: a sample at or above the floor is
the climb toward a suspicion, not evidence of health, and letting
it raise the envelope would let the threshold chase phi upward and
delay a real suspicion. A suspicion resets the envelope outright,
so the climb that preceded it does not inflate the threshold the
next suspicion is judged against.

The cost is bounded and small. Phi is steep in the gap — a dead
peer's phi climbs by more than the 2.0 margin within a probe cycle
or two of crossing the floor — so a real death is suspected at
most a cycle or two later than under the flat threshold, while a
jittery peer that never goes quiet is never suspected at all. A
peer that never peaks keeps the floor exactly, so the default
behaviour is unchanged unless a peer has actually shown jitter.

The effective threshold is visible per member as
`"phi_threshold_effective"` in `JSON` (two decimals) — `null` when
the node does not adapt, and for self, which has no phi; a peer
with no heartbeat history yet carries the floor, not a fabricated
zero. The top-level `"phi_threshold"` stays the configured floor,
and the `START` line reports `adaptive=on` when adaptation is on.
The threshold a suspicion fired at is also the one the event log
records the phi against: a `SUSPECTED` event carries the phi only
when it crossed the peer's effective threshold. `--phi-adaptive`
without `--phi-accrual` is a clean startup error, since without
phi-accrual suspicion comes from the fixed ack timeout and there
is no phi to adapt against.

Measured Dec 4, 2026, loopback on this machine: two separate
2-node clusters at a 0.3 floor, each peer on a jittery 250 ms
±90% probe interval — the plain observer false-suspected its peer
95–150 times in 25 s, the adaptive observer (effective threshold
about 2.2, learned from the peer's own routine excursions) never
suspected its peer once, and a SIGKILLed peer was still SUSPECTED
with a phi and marked DEAD within 10 s. See
`tests/test_phi_adaptive.sh`.

## Indirect probes prefer live relays

An indirect probe only helps if the relay answers. The old relay
pick drew two random peers from the table with no regard to state
— ALIVE or SUSPECT, whichever `rand()` landed on — so in a cluster
with several peers already SUSPECT, both relay slots could go to
peers this node already believes are unresponsive. The `PING_REQ`
went out, nobody probed the target, and the suspicion fired on the
fixed timeout anyway — the indirect leg contributed nothing except
traffic to a peer that was never going to answer.

Since 1.2.0 the relays are picked ALIVE first: up to two distinct
ALIVE peers, excluding self and the target, in random order. A
SUSPECT peer fills a slot only when no ALIVE peer can — in a tiny
cluster where the only other peer is SUSPECT, the indirect probe
still goes out instead of the leg being skipped outright, since a
suspect peer may still answer a relay even though it stopped
answering direct probes. A DEAD peer is never a relay, as before.
The relay count never drops: the change reorders who is asked, it
does not ask fewer peers, so detection latency is unchanged — the
suspicion still fires on the fixed timeout when the indirect leg
fails — and a target that is alive but briefly unreachable keeps
its chance to refute, now through a peer that actually answers.

Measured Dec 4, 2026, loopback on this machine, in
`tests/test_ping_req_relays.sh`: a 3-node cluster with two
never-started peers sitting SUSPECT on the observer for 5 s sent
54 and 55 `PING_REQ`s to its two ALIVE peers and none at all to
either SUSPECT peer, as read off the `TRAFFIC` lines in `METRICS`
and the `traffic` objects in `JSON`. The relay preference is
covered at the unit level in `tests/test_member.c` — ALIVE first,
SUSPECT fallback, DEAD never, self and target excluded, no
duplicates — and end to end in `tests/test_ping_req_relays.sh`.

## Relayed indirect probes expire

Taking on a `PING_REQ` as a relay leaves a pending entry that only
an ACK from the target closes: the relay records the sequence
number, the target, and who asked, so it can forward the ACK when
it arrives. When the target never answers — the common case, since
a `PING_REQ` only fires after a direct probe already timed out —
nothing ever cleared that entry. The table holds 32, so after 32
unanswered relays the node silently stopped relaying anything,
forever: every further `PING_REQ` was dropped for lack of a free
slot, with no log line and no counter, and the indirect leg quietly
died on exactly the node the cluster kept asking. The same failure
mode the 0.49.0 sweep fixed for unanswered phi-mode probes, which
is why the relay table was the only pending table with no sweep
at all — its `sent_ms` was recorded and never read.

Since 1.3.0 the probe cycle sweeps relay entries older than twice
the ack timeout — the same window the fixed path keeps a pending
probe for a late ACK, so an ACK inside it still forwards to the
requester — and counts each expiry as `indirect_expired` in
`METRICS`, as `"indirect_expired"` in the `JSON` metrics object,
and as `pulse_indirect_expired_total` in `PROMETHEUS`. Expiring
one sends nothing, suspects nobody, and touches no member: it only
frees the slot, so a relay that keeps being asked about a dead peer
keeps relaying instead of going quiet. The sweep runs in both
modes — relaying is the receiver thread's job, independent of how
this node judges its own peers — and detection latency is
unchanged, since the requester still suspects on its own fixed
timeout whether the indirect leg answers or not.

Measured Dec 5, 2026, loopback on this machine, in
`tests/test_indirect_expiry.sh`: a 2-node cluster with a silent
stand-in target that counts PINGs by sender id and never answers
saw the relay expire 33 relayed probes within seconds of the
target going SUSPECT — a full 32-slot table drained — and keep
relaying after that, with PINGs from the relay to the target
growing 63 to 110 over the next 3 s; `indirect_expired` agreed
across `METRICS`, `JSON` and `PROMETHEUS` and kept climbing. The
counter is covered at the unit level in `tests/test_metrics.c`
and end to end in `tests/test_indirect_expiry.sh`.

## Dropped indirect probes

The 1.3.0 sweep keeps the relay table draining, but a relay can
still be asked faster than it drains: a `PING_REQ` that arrives
while all 32 relay slots are taken gets no relay at all — the
target receives no indirect probe from this node, and before
1.4.0 the drop was silent, with no log line and no counter, so a
relay under more indirect load than its table could drain looked
exactly like a relay with nothing to do. The handler now counts
each such drop as `indirect_dropped` in `METRICS`, as
`"indirect_dropped"` in the `JSON` metrics object, and as
`pulse_indirect_dropped_total` in `PROMETHEUS`. Dropping one
sends nothing, suspects nobody, and touches no member — it only
records that the request had nowhere to go, so a climbing
counter against a flat relay table is the shed-load signal: the
cluster is asking this node to relay faster than its table
drains, and the indirect leg is the bottleneck, not the target.

Measured Dec 5, 2026, loopback on this machine, in
`tests/test_indirect_dropped.sh`: a lone relay blasted with 40
`PING_REQ`s in a few milliseconds — far inside the 200 ms sweep
window, so no slot could drain mid-blast — dropped exactly 8,
the 40 requests minus the 32 slots, and `indirect_dropped`
agreed across `METRICS`, `JSON` and `PROMETHEUS` at 8. The
counter is covered at the unit level in `tests/test_metrics.c`,
on all three surfaces in `tests/test_control.c`, and end to end
in `tests/test_indirect_dropped.sh`.

## Forwarded indirect probes

The 1.3.0 sweep and the 1.4.0 drop counter cover the two ways a
relayed probe ends badly — the target never answers, or the relay
table is full — but the way it ends well was still silent: a
target that answers the relayed PING gets its ACK forwarded back
to the requester, the requester learns the target is alive, and
nothing anywhere said the indirect leg had done its job, so a
relay that kept saving peers from false suspicion looked exactly
like one whose targets never answered. The handler now counts
each forwarded ACK as `indirect_forwarded` in `METRICS`, as
`"indirect_forwarded"` in the `JSON` metrics object, and as
`pulse_indirect_forwarded_total` in `PROMETHEUS`. Forwarding one
sends the ACK the requester was waiting for and closes the
pending relay entry, so a climbing counter against flat
`indirect_expired` is the trace that the relay is actually saving
peers instead of watching them go quiet — and the three counters
together now account for every relayed probe: forwarded, expired,
or dropped.

Measured Dec 5, 2026, loopback on this machine, in
`tests/test_indirect_forwarded.sh`: a lone relay sent 5
`PING_REQ`s from a stand-in requester, the stand-in target
answered all 5 PINGs, and the relay forwarded all 5 ACKs back to
the requester — `indirect_forwarded` agreed across `METRICS`,
`JSON` and `PROMETHEUS` at 5, exactly the number of forwarded
ACKs the stand-in received. The counter is covered at the unit
level in `tests/test_metrics.c`, on all three surfaces in
`tests/test_control.c`, and end to end in
`tests/test_indirect_forwarded.sh`.

## Requested indirect probes

The 1.3.0, 1.4.0 and 1.5.0 counters all count the relay side of
the indirect leg — what other nodes asked this node to relay —
but the requester side was still silent: a node whose direct
probes kept going unanswered escalated to `PING_REQ`s, and
nothing anywhere said how often it had to. A node that never
escalates looks exactly like one that escalates on every other
probe, so a cluster drifting toward suspicion — flaky links,
a peer going quiet — was invisible until the `SUSPECT` lines
started. The probe cycle now counts each `PING_REQ` it sends
as a requester as `indirect_requested` in `METRICS`, as
`"indirect_requested"` in the `JSON` metrics object, and as
`pulse_indirect_requested_total` in `PROMETHEUS` — one count
per `PING_REQ` datagram, so one escalation to two relays
counts two. A climbing counter against flat `indirect_expired`
is the trace that the requester side of the leg is firing and
the relays are answering, and the four counters together now
account for the indirect leg from both sides: requested by
this node, and forwarded, expired, or dropped by it as a
relay. Detection latency is unchanged, since the requester
still suspects on its own fixed timeout when the indirect leg
fails.

Measured Dec 10, 2026, loopback on this machine, in
`tests/test_indirect_requested.sh`: a node seeded with one live
relay and one dead target that never answers anything escalated
61 `PING_REQ`s in 6 s of probing — `indirect_requested` agreed
across `METRICS`, `JSON` and `PROMETHEUS` at 61, with the
`PROMETHEUS` read a moment later at 62 while the target was
still SUSPECT and the escalations kept coming. The counter is
covered at the unit level in `tests/test_metrics.c`, on all
three surfaces in `tests/test_control.c`, and end to end in
`tests/test_indirect_requested.sh`.

## Indirect probes answered after escalation

The 1.6.0 counter counts the escalations a requester sends, but
not whether they end in an answer: a node whose escalations kept
saving peers from false suspicion looked exactly like one whose
escalations all ended in suspicion, since the only other outcome
a requester could see was the `SUSPECT` line itself. The probe
cycle now counts each ACK that matches a pending direct probe it
had already escalated — the ack timeout fired, the `PING_REQ`s
went out, and the answer still arrived before the suspect timeout
— as `indirect_answered` in `METRICS`, as `"indirect_answered"`
in the `JSON` metrics object, and as `pulse_indirect_answered_total`
in `PROMETHEUS`, one count per answered escalation. A climbing
counter against flat suspicions is the trace that escalations end
in answers instead of deaths, and requested against answered is
the requester-side ledger for the indirect leg: every answered
escalation was first a requested one. Detection latency is
unchanged, since the requester still suspects on its own fixed
timeout when the indirect leg fails.

One honest caveat: the ACK may have arrived direct — a late
direct answer — or via a relay. The `ACK` wire format carries no
marker for which path it took, and on loopback the datagram
source addresses are indistinguishable (every node sends from an
ephemeral port), so the counter records that the probe was
answered after escalation, not which path the ACK took. In
`--phi-accrual` mode the counter stays 0: phi mode never
escalates, so there is nothing to answer after.

Measured Dec 10, 2026, loopback on this machine, in
`tests/test_indirect_answered.sh`: a node seeded with one live
relay and one target that answers every `PING` after 150 ms —
past the 100 ms ack timeout, inside the 200 ms suspect window —
counted 16 answered escalations in 6 s of probing, with
`indirect_answered` agreeing across `METRICS`, `JSON` and
`PROMETHEUS` at 16 and `indirect_requested` at 16 as well — one
`PING_REQ` per escalation, since the one live relay is the only
relay, and every escalation answered. The counter is covered at
the unit level in `tests/test_metrics.c`, on all three surfaces
in `tests/test_control.c`, and end to end in
`tests/test_indirect_answered.sh`.

## Indirect probes unanswered after escalation

The 1.7.0 counter counts the escalations that end in an answer,
but not the ones that end in suspicion: a node whose escalations
all died looked exactly like one whose escalations were still in
flight, since the only other outcome a requester could see was the
`SUSPECT` line itself, which says nothing about whether the probe
was escalated first. The probe cycle now counts each escalated
pending direct probe that expires unanswered at twice the ack
timeout — the ack timeout fired, the `PING_REQ`s went out, and no
answer arrived before the suspect timeout, so the peer was
suspected — as `indirect_unanswered` in `METRICS`, as
`"indirect_unanswered"` in the `JSON` metrics object, and as
`pulse_indirect_unanswered_total` in `PROMETHEUS`, one count per
unanswered escalation. Answered plus unanswered is every
escalation that resolved, so requested against the two is the
whole requester-side ledger for the indirect leg: a climbing
counter against flat `indirect_answered` is the trace that
escalations keep ending in suspicion instead of answers, and the
gap between requested and the sum of the two is the escalations
still inside the suspect window. Detection latency is unchanged,
since the requester still suspects on its own fixed timeout when
the indirect leg fails, and the count is taken at the expiry
whether or not the suspicion below it actually marks, so the
probe outcome is what it records, not the mark.

One honest caveat, the mirror of 1.7.0's: an escalation whose
pending probe is answered after the suspect timeout — a very late
direct answer — counts as unanswered, not answered, since the
probe had already expired and the suspicion had already fired;
the counter records that the escalation resolved without an
answer inside the window, not that the peer never answered at
all. In `--phi-accrual` mode the counter stays 0: phi mode never
escalates, so there is nothing to leave unanswered.

Measured Dec 11, 2026, loopback on this machine, in
`tests/test_indirect_unanswered.sh`: a node seeded with one live
relay and one dead target that never answers counted 52
unanswered escalations in 6 s of probing, with
`indirect_unanswered` agreeing across `METRICS`, `JSON` and
`PROMETHEUS` at 52 — `PROMETHEUS` 55 a moment later, still
climbing — and `indirect_requested` at 54, the two ahead being
escalations still inside the suspect window when read, with
`indirect_answered` at 0: every escalation ended in suspicion,
none in an answer. The counter is covered at the unit level in
`tests/test_metrics.c`, on all three surfaces in
`tests/test_control.c`, and end to end in
`tests/test_indirect_unanswered.sh`.

## Indirect probes with no relay

The 1.8.0 counter counts the escalations that end in suspicion
with a relay behind them, but not the ones that never had a relay
at all: a lone node escalating against its only peer — the target
is never its own relay, and self is excluded too — or a node
whose every other peer is already DEAD sends no `PING_REQ` for
the escalation, so `indirect_requested` stays 0, `indirect_answered`
stays 0 and `indirect_unanswered` stays 0, and a node whose
escalations all fire into a cluster with nobody left to relay
them looked exactly like one whose escalations were still in
flight. The probe cycle now counts each escalated pending direct
probe that expires with no relay picked — the ack timeout fired,
the escalation was attempted, but the relay pick found no peer
to ask — as `indirect_relayless` in `METRICS`, as
`"indirect_relayless"` in the `JSON` metrics object, and as
`pulse_indirect_relayless_total` in `PROMETHEUS`, one count per
relay-less escalation. Answered plus unanswered plus relay-less
is every escalation that resolved, so the three counters together
close the requester-side ledger for the indirect leg: a climbing
relay-less counter against flat `indirect_requested` is the trace
that escalations keep firing with nobody to carry them, and the
gap between the escalations out and the three resolved counts is
the escalations still inside the suspect window. Detection latency
is unchanged, since the requester still suspects on its own fixed
timeout when the indirect leg fails, and the count is taken at the
expiry whether or not the suspicion below it actually marks, so
the probe outcome is what it records, not the mark.

One honest caveat: the counter records how many relays the
escalation picked, not how many `PING_REQ` datagrams reached the
wire — a picked relay whose send failed would still count as
having a relay — and an escalation whose action never got built
because the 8-slot action table was full counts as unanswered,
the 1.8.0 behaviour, instead of relay-less, since no relay pick
ever ran for it. In `--phi-accrual` mode the counter stays 0: phi
mode never escalates, so there is nothing to leave relay-less.

Measured Dec 11, 2026, loopback on this machine, in
`tests/test_indirect_relayless.sh`: a lone node seeded only with
a dead target that never answers counted 109 relay-less
escalations in 6 s of probing, with `indirect_relayless`
agreeing across `METRICS`, `JSON` and `PROMETHEUS` at 109 —
`PROMETHEUS` 110 a moment later, still climbing — and
`indirect_requested`, `indirect_answered` and
`indirect_unanswered` all at 0: every escalation fired with no
relay to ask, none sent a `PING_REQ`, none ended in an answer.
The counter is covered at the unit level in
`tests/test_metrics.c`, on all three surfaces in
`tests/test_control.c`, and end to end in
`tests/test_indirect_relayless.sh`.

## Per-member indirect counters

The 1.6.0–1.9.0 counters close the requester-side ledger for the
indirect leg in total — requested, answered, unanswered,
relay-less — but not per peer: a node escalating against two
flaky peers could not say which one keeps needing relays, which
one answers after escalation, and which one only ever expires
with nobody to ask. The same four counts now ride per target
member: one `INDIRECT <id> <requested> <answered> <unanswered>
<relayless>` line per member with any indirect count in
`METRICS` (after the `SUSPECTDEAD` lines), the four fields per
member in `JSON` right after `probes_answered` (always numbers,
0 for self and for a peer never escalated about), and labelled
`pulse_member_indirect_requested_total` /
`pulse_member_indirect_answered_total` /
`pulse_member_indirect_unanswered_total` /
`pulse_member_indirect_relayless_total` counters in
`PROMETHEUS`, one sample per member with any indirect count.
Requested counts PING_REQs sent for that peer, one per relay
asked, like the global counter; answered plus unanswered plus
relay-less is every resolved escalation about that peer. A
relay-less-only member still gets its line and samples with
requested 0 — that is the interesting case — and a DEAD member
keeps its counts until GC. Detection latency is unchanged, and
in `--phi-accrual` mode all four stay 0 per member, since phi
mode never escalates.

One honest caveat: the per-member counts sum to the global
counters only while the target stays in the table. A count whose
target was garbage-collected between the escalation and its
resolution still lands on the global counter but has no member
left to land on, so after a GC the member sum can trail the
global total by that much — the same rule the traffic counters
already live with.

Measured Dec 11, 2026, loopback on this machine, in
`tests/test_indirect_member.sh`: a lone node seeded only with a
dead target read an `INDIRECT` line of `0 0 0 67` for the target
after 6 s of probing — every escalation relay-less, none
requested, answered or unanswered — with the per-member
relay-less exactly equal to the global `indirect_relayless` in
the same `METRICS` reply, no `INDIRECT` line for self, and
`JSON` (68) and `PROMETHEUS` (71) agreeing a moment later, still
climbing. The counters are covered at the unit level in
`tests/test_member.c`, on all three surfaces in
`tests/test_control.c`, and end to end in
`tests/test_indirect_member.sh`.

## Indirect counters in the event log

Since 1.11.0 the per-member indirect counters are also frozen
onto every `WATCH` `EVENT` line — trailing
` indirect_requested=<n> indirect_answered=<n>
indirect_unanswered=<n> indirect_relayless=<n>` after the
` meta` field when it is present — and into the persisted
`<data-dir>/events` file, for every event whose member has any
indirect count: a replayed `SUSPECTED` still shows how many
escalations about the peer had already failed before the
suspicion fired, and a `DEAD` shows the counts frozen at the
death, since the values are read off the member at record time
— later escalations cannot rewrite what an earlier event saw,
and a dead peer keeps the counts it died with until it is
garbage-collected. A relay-less-only member carries
`indirect_requested=0` — that is the interesting case, a peer
this node kept escalating about with nobody to ask. Self, a
member never escalated about, and a member already gone from
the table when the event is recorded carry no fields, never a
fabricated zero, and in `--phi-accrual` mode no event carries
them, since phi mode never escalates. Old lines without the
fields still load with none, and the `meta` value now stops
before them, so a line carrying both still parses its
annotations whole. Adding the trailing fields to every event
line meant widening the `$`-anchored `EVENT`-line regexes in
the shell tests to tolerate the optional new quad, as in
0.88.0, 0.91.0, 0.92.0, 0.93.0, 0.94.0, 0.95.0, 0.96.0, 0.97.0,
0.98.0 and 0.99.0.

Measured Dec 11, 2026, loopback on this machine, in
`tests/test_indirect_event_log.sh`: a lone node seeded only
with a dead target replayed a `SUSPECTED` carrying
`indirect_requested=0 indirect_answered=0
indirect_unanswered=0 indirect_relayless=1` — the first
relay-less expiry, counted before the suspicion was recorded —
and a `DEAD` carrying the same quad with
`indirect_relayless=4`, with the persisted events file
carrying the same `DEAD` quad and self carrying no indirect
fields. The counters are covered at the unit level in
`tests/test_control.c` — a `FLAP` line round-tripping with
8 requested, 1 answered, 2 unanswered and 1 relay-less after
its meta through save/load, and old-format lines loading with
none — and end to end in `tests/test_indirect_event_log.sh`.

## Per-member relay counters

Since 1.12.0 the relay-side ledger is also split by target.
The 1.3.0–1.5.0 counters say how this node's relaying resolved
in total — forwarded, expired, dropped — and 1.10.0 split the
requester side per peer, but the relay side was still global:
a relay whose table kept filling with probes about one dead
target, shedding everything else, looked exactly like a relay
under even load from every peer. The same three counts now
ride per target member: one `RELAY <id> <forwarded> <expired>
<dropped>` line per member with any relay count in `METRICS`
(after the `INDIRECT` lines), the three fields per member in
`JSON` right after `indirect_relayless` (always numbers, 0
for self and for a peer nobody asked this node to relay
about), and labelled `pulse_member_relay_forwarded_total` /
`pulse_member_relay_expired_total` /
`pulse_member_relay_dropped_total` counters in `PROMETHEUS`,
one sample per member with any relay count. Forwarded plus
expired plus dropped is every `PING_REQ` about that peer that
resolved here. A dropped-only member still gets its line and
samples with forwarded 0 — that is the shed-load case — and a
DEAD member keeps its counts until GC. Detection latency is
unchanged; relaying runs in both modes, so unlike the
requester-side counters these move in `--phi-accrual` mode
too, whenever another node asks this one to relay.

One honest caveat, the same rule the per-member indirect and
traffic counters already live with: the per-member counts sum
to the global counters only while the target stays in the
table. A relayed probe about a peer this node does not track
— never in the table, or garbage-collected before it resolved
— still lands on the global counter but has no member left to
land on, so the member sum can trail the global total by that
much.

Measured Dec 11, 2026, loopback on this machine, in
`tests/test_indirect_relay_member.sh`: a node seeded with a
dead target, blasted with 40 `PING_REQ`s about that target,
read a `RELAY` line of `0 32 8` for it — none forwarded, the
32 accepted probes expired unanswered, the 8 that found the
table full dropped — with expired and dropped exactly equal
to the global `indirect_expired` / `indirect_dropped` in the
same `METRICS` reply, no `RELAY` line for self, and `JSON`
and `PROMETHEUS` agreeing at 8 dropped. The counters
are covered at the unit level in `tests/test_member.c`, on all
three surfaces in `tests/test_control.c`, and end to end in
`tests/test_indirect_relay_member.sh`.

## Relay counters in the event log

Since 1.13.0 the per-member relay counters are also frozen
onto every `WATCH` `EVENT` line — trailing
` relay_forwarded=<n> relay_expired=<n> relay_dropped=<n>`
after the indirect counters when they are present — and into
the persisted `<data-dir>/events` file, for every event whose
member has any relay count: a replayed `DEAD` still shows how
much relay load the peer's silence had already shed here when
the death was recorded, since the values are read off the
member at record time — later `PING_REQ`s cannot rewrite what
an earlier event saw, and a dead peer keeps the counts it died
with until it is garbage-collected. A dropped-only member
carries `relay_forwarded=0` — that is the shed-load case, a
peer whose relayed probes only ever found the table full.
Self, a member nobody asked this node to relay about, and a
member already gone from the table when the event is recorded
carry no fields, never a fabricated zero. Relaying runs in
both modes, so unlike the indirect counters these can ride an
event in `--phi-accrual` mode too, whenever another node asked
this one to relay. Old lines without the fields still load
with none, and the `meta` value now stops before them as well
as before the indirect counters, so a line carrying meta and
relay counters with no indirect quad still parses its
annotations whole. Adding the trailing fields to every event
line meant widening the `$`-anchored `EVENT`-line regexes in
the shell tests to tolerate the optional new triple, as in
1.11.0.

Measured Dec 11, 2026, loopback on this machine, in
`tests/test_indirect_relay_event_log.sh`: a node seeded with a
dead target, blasted with 40 `PING_REQ`s about that target,
replayed a `DEAD` carrying `relay_forwarded=0
relay_expired=32 relay_dropped=8` — none forwarded, the 32
accepted probes expired unanswered, the 8 that found the table
full dropped, all frozen at the death — with the persisted
events file carrying the same `DEAD` triple and self carrying
no relay fields. The counters are covered at the unit level in
`tests/test_control.c` — a `FLAP` line round-tripping with
5 forwarded, 2 expired and 1 dropped after its indirect
counters through save/load, and old-format lines loading with
none — and end to end in
`tests/test_indirect_relay_event_log.sh`.

## Seed-rejoin count in the event log

Since 1.14.0 the per-seed re-JOIN count is also frozen onto
every `WATCH` `EVENT` line whose member is a seed this node
has re-joined at least once — trailing ` seed_rejoins=<n>`
after the relay counters when they are present — and into
the persisted `<data-dir>/events` file: a replayed `JOINED`
for a late seed still shows how many retries the merge took,
and a `DEAD` for a seed that died again shows the retries
already spent on it, since the value is read off the metrics
ledger at record time — later re-JOINs cannot rewrite what
an earlier event saw. The count lives in the ledger, not the
member table, so it rides even on an event recorded after
the seed was garbage-collected. Self, a member that is not a
re-joined seed, and a seed never re-joined carry no field,
never a fabricated zero. Old lines without the field still
load with none, and the `meta` value now stops before it as
well as before the indirect and relay counters, so a line
carrying meta and the count with neither counter set still
parses its annotations whole. Since 1.47.0 the seed's
consecutive unanswered streak freezes alongside it as
trailing ` seed_rejoin_failures=<n>` after the count, on
the `EVENT` line and in the persisted file, under the
same gate — 0 once the seed answered is a real reset
streak, absence is never a fabricated zero — and the live
streak rides the `SNAPSHOT` line in the same position;
see "Per-seed seed-rejoin failures" above. Since 1.48.0
the jittered delay before the next re-JOIN freezes
alongside it as trailing ` seed_rejoin_backoff_ms=<n>`
after the streak, on the `EVENT` line and in the
persisted file, under the same gate — 0 once the seed
answered is no wait pending, absence is never a
fabricated zero — and the live delay rides the
`SNAPSHOT` line in the same position. Since 1.49.0 the
wall-clock unix-ms time of the most recent re-JOIN
freezes alongside it as trailing
` seed_last_rejoin_ms=<n>` after the backoff, on the
`EVENT` line and in the persisted file, under the same
gate — kept once the seed answered, absence is never a
fabricated zero — and the live time rides the `SNAPSHOT`
line in the same position. Since 1.52.0 the age of that
most recent re-JOIN freezes alongside it as trailing
` seed_last_rejoin_age_ms=<n>` after the timestamp, on
the `EVENT` line and in the persisted file, under the
same gate — kept ageing once the seed answered, absence
is never a fabricated zero — and the live age rides the
`SNAPSHOT` line in the same position.

Measured Dec 11, 2026, loopback on this machine, in
`tests/test_seed_rejoin_event_log.sh`: a node whose seed was
down at startup GC'd the seed, re-JOINed it once it came up,
and replayed a `JOINED` carrying `seed_rejoins=1`, agreeing
with the live `seed_rejoins_by_seed` count, with the
persisted events file carrying the same field and self
carrying none. The count is covered at the unit level in
`tests/test_control.c` — a `FLAP` line round-tripping with
7 after its relay counters through save/load, and
old-format lines loading with none — and end to end in
`tests/test_seed_rejoin_event_log.sh`.

## Tests

```sh
make test
```

- `tests/test_member.c`: unit tests for the membership table — merge
  precedence, incarnation rules, refutation, state transitions, peer
  selection, and probe RTT recording (last/mean, unknown ids and
  negative samples ignored, recording an RTT is not a gossip-visible
  change). Slow-peer warning: a peer is slow only when its mean RTT
  is strictly above the threshold (mean == threshold is not slow, a
  threshold of 0 disables the warning, a peer with no samples is
  never slow), `member_note_rtt` returns 2 on the first crossing
  above the threshold and 1 while already warned, returns 3 on the
  sample that clears a warned episode (0.73.0, so the caller can
  log the recovery once too), and the warning clears
  when the mean recovers, and a second crossing warns again.
  Quiet-peer warning (0.62.0): a peer is quiet only when it is ALIVE
  and its last-contact age is strictly above the threshold (age ==
  threshold is not quiet, a threshold of 0 disables the warning, a
  peer never heard from has no age and is never quiet, SUSPECT/DEAD
  peers are not quiet), the count excludes self, and direct contact
  clears `quiet_warned` so a later silence warns again.
  Gossip-stall warning (0.89.0): a peer is stalled only when it is
  ALIVE and its last-gossip age is strictly above the threshold (age
  == threshold is not stalled, a threshold of 0 disables the warning,
  a peer never heard gossiping from has no age and is never stalled,
  SUSPECT/DEAD peers are not stalled), the count excludes self,
  direct contact does not move the gossip age — a peer that answers
  probes but stops gossiping stays stalled — only a GOSSIP, SYNC or
  JOIN from it stamps it, and gossip receipt does not clear
  `gossip_stall_warned`, so the probe cycle still sees the recovery
  and logs a `STALLOK` for it.
  Low-probe-rate alert (0.68.0): the rate is answered / sent over
  the last 20 direct probes, judged only once at least 5 are in
  the window (rate == threshold is not low, a threshold of 0
  disables the warning, a peer never probed has no rate and is
  never low, SUSPECT/DEAD peers are not low but their rate stays
  measurable), a slot slides out of the window at 20 so the rate
  tracks the recent probes, a very late ACK for an evicted slot
  flips nothing, and duplicate or unknown ACKs are ignored.
  Flap counter (0.75.0): one completed ALIVE -> SUSPECT -> ALIVE
  or ALIVE -> SUSPECT -> DEAD cycle is one flap, a suspicion
  alone is not one, a direct ALIVE -> DEAD is not one, a restart
  is not one, the 10-minute window counts only flaps inside it
  (exactly at the edge still counts, one millisecond later it
  does not), the ring holds the last 16 flap times so the recent
  count saturates at 16 while the lifetime count keeps growing,
  and gossip-learned cycles count the same as local ones while a
  member that arrives SUSPECT from gossip and is then reported
  ALIVE does not count.
- `tests/test_cluster.sh`: integration test with real processes — 3 nodes
  converge, a killed node is marked DEAD by both survivors, the survivors
  agree on membership, and a restarted node (same data dir) is cleared
  back to ALIVE.
- `tests/test_gc.sh`: integration test for garbage collection — with a
  2 s `--dead-retention`, a killed node is GC'd by both survivors (the
  cluster agrees on 2 nodes, dead=0), and a restarted node at a higher
  incarnation is accepted back as ALIVE.
- `tests/test_phi.c`: unit tests for phi-accrual — phi is 0 with no
  history, stays low for regular heartbeats, rises monotonically with
  silence and crosses 8, follows a changed cadence as old samples age
  out, and is fed by `member_mark_alive`. The phi history (0.47.0)
  samples the live phi with its timestamp, oldest first, bounded at
  16, and a same-millisecond re-sample is skipped; the history stats
  (0.51.0) report the latest and max over the window; and the history
  histogram (0.52.0) buckets the samples cumulatively at 0.5, 1, 2, 4
  and 8 — a sample exactly at a bound lands in that bucket — with the
  `+Inf` bucket holding every sample and the sum of the sampled
  values. The adaptive threshold (1.1.0) is the floor or the healthy
  envelope plus the 2.0 margin, whichever is higher; the envelope
  learns only from samples below the floor, decays one step per call,
  and resets on suspicion.
- `tests/test_phi.sh`: integration test for phi-accrual — a 3-node
  cluster in `--phi-accrual` mode converges, a killed node is SUSPECTED
  with a phi value and then marked DEAD by both survivors, and a
  restarted node comes back ALIVE.
- `tests/test_phi_adaptive.sh`: integration test for the adaptive phi
  threshold (1.1.0) — two separate 2-node clusters at a 0.3 floor, so
  no gossip crosses between them: the adaptive observer's peer and the
  plain observer's peer both run a jittery probe interval (250 ms
  ±90%), so their heartbeat gaps routinely push phi past the floor
  while the peer is alive. The adaptive node's `JSON` reports the
  peer's effective threshold above the floor (about 2.2), the plain
  node's reports null, the plain node false-suspects its peer ~100
  times in 25 s while the adaptive node never suspects its peer, and
  a SIGKILLed peer is still SUSPECTED with a phi and then marked DEAD
  by the adaptive node within 10 s. `--phi-adaptive` without
  `--phi-accrual` is a clean startup error.
- `tests/test_phi_watch.sh`: integration test for the phi threshold
  crossing in the event log (0.60.0) — a 2-node cluster in
  `--phi-accrual` mode converges with a `WATCH` open on the survivor,
  a killed node is SUSPECTED and the stream carries the event with a
  trailing ` phi=<value>` at least the 8.0 threshold, the DEAD event
  that follows carries no phi, and the persisted `<data-dir>/events`
  file carries the same phi.
- `tests/test_last_seen_watch.sh`: integration test for the
  last-contact age in the event log (0.61.0) — a 2-node cluster
  converges from a `--peer-file` with a `WATCH` open on the
  survivor, a third node joins and the stream carries its JOINED
  event with a small ` last_seen_ms`, a killed node is SUSPECTED
  with a ` last_seen_ms` of at least one ack timeout and then DEAD
  with a larger one, the persisted `<data-dir>/events` file
  carries the same age on the SUSPECTED line as the stream did,
  and a `WATCH FROM 0` replay shows the never-started peer's
  SUSPECTED event with no `last_seen_ms` field — it may or may
  not carry probe counts, depending on whether this node probed
  the peer before learning of the suspicion from gossip.
- `tests/test_quiet_peer.sh`: integration test for the quiet-peer
  early warning (0.62.0) — a 2-node cluster converges from a
  `--peer-file` with `--quiet-peer-ms 300` and a long ack timeout
  so the suspicion fires well after the quiet threshold, a killed
  node is logged and streamed as exactly one `QUIET` line and one
  `QUIET` event with a ` last_seen_ms` at least the threshold and
  under the suspicion delay, its `JSON` flag reads `"quiet":true`
  while it is still ALIVE with `quiet_peers=1` in `METRICS` and
  `pulse_quiet_peers 1` in `PROMETHEUS`, and all three clear once
  it is SUSPECTED — with the persisted `<data-dir>/events` file
  and a `WATCH FROM 0` replay carrying the same `QUIET` event.
- `tests/test_quietok.sh`: integration test for the quiet-peer
  recovery event (0.72.0) — the same 2-node cluster with a long
  ack timeout so the suspicion fires ~10 s after the kill, a
  killed node is logged and streamed as one `QUIET` line and one
  `QUIET` event, then restarting it before the suspicion fires
  is logged and streamed as exactly one `QUIETOK` line and one
  `QUIETOK` event with a ` last_seen_ms` at or below the
  threshold and no `SUSPECTED` event for the peer at all — the
  recovery landed while it was still ALIVE — its `JSON` flag
  reads `"quiet":false` with `quiet_peers=0` in `METRICS` once
  it is heard from again, and the persisted `<data-dir>/events`
  file and a `WATCH FROM 0` replay carry the same `QUIETOK`
  event; killing and restarting it a second time logs and streams
  a second `QUIET` and a second `QUIETOK`, so the recovery
  re-arms with the next quiet episode instead of firing once ever.
- `tests/test_slowok.sh`: integration test for the slow-peer
  warning on the `WATCH` stream (0.73.0) — one node with
  `--slow-peer-rtt-ms 5` and a Python stand-in peer that JOINs it
  and answers each PING with an ACK after a delay read from a
  file, so the test controls the peer's speed exactly: the peer
  starts fast and the two converge on alive=2 with a `WATCH` open,
  flipping it slow (20 ms a probe) is logged and streamed as
  exactly one `SLOW` line and one `SLOW` event with a
  ` rtt_mean_ms` above the threshold while the peer is still ALIVE
  (20 ms is well inside the 100 ms ack timeout, so no suspicion
  ever fires), its `JSON` flag reads `"slow":true` with
  `slow_peers=1` in `METRICS` and `pulse_slow_peers 1` in
  `PROMETHEUS`, and flipping it fast again is logged and streamed
  as exactly one `SLOWOK` line and one `SLOWOK` event with a
  ` rtt_mean_ms` at or below the threshold and no `SUSPECTED`
  event for the peer at all — its `JSON` flag reads `"slow":false`
  with `slow_peers=0` in `METRICS` once it answers fast again,
  and the persisted `<data-dir>/events` file and a `WATCH FROM 0`
  replay carry the same `SLOW` and `SLOWOK` events; flipping it
  slow and fast a second time logs and streams a second `SLOW`
  and a second `SLOWOK`, so the recovery re-arms with the next
  slow episode instead of firing once ever.
- `tests/test_gossip_stall.sh`: integration test for the
  gossip-stall alert lifecycle (0.89.0) — one node with
  `--gossip-stall-ms 1000` and a Python stand-in peer that JOINs
  it, answers each PING with an ACK at once, and sends a GOSSIP
  digest every 200 ms while a mode file says "gossip" and none
  while it says "quiet", so the test controls the peer's gossip
  exactly: the peer starts gossiping and the two converge on
  alive=2 with a `WATCH` open, flipping it quiet is logged and
  streamed as exactly one `STALL` line and one `STALL` event with
  a ` last_gossip_ms` above the 1000 ms threshold while the peer
  is still ALIVE (it keeps answering probes, so no suspicion ever
  fires), its `JSON` flag reads `"gossip_stall":true` with a
  `"last_gossip_ms"` at least the threshold and
  `gossip_stall_peers=1` in `METRICS` and
  `pulse_gossip_stall_peers 1` in `PROMETHEUS`, and flipping it
  gossiping again is logged and streamed as exactly one `STALLOK`
  line and one `STALLOK` event with a ` last_gossip_ms` at or
  below the threshold and no `SUSPECTED` event for the peer at
  all — its `JSON` flag reads `"gossip_stall":false` with
  `gossip_stall_peers=0` in `METRICS` once it gossips again, and
  the persisted `<data-dir>/events` file and a `WATCH FROM 0`
  replay carry the same `STALL` and `STALLOK` events; flipping it
  quiet and gossiping a second time logs and streams a second
  `STALL` and a second `STALLOK`, so the recovery re-arms with the
  next stalled episode instead of firing once ever.
- `tests/test_low_probe_rate.sh`: integration test for the
  low-probe-rate alert (0.68.0) — a 2-node cluster converges from
  a `--peer-file` with `--low-probe-rate-frac 0.5` and a long ack
  timeout so the suspicion fires ~4 s after the kill, well after
  the ~1.1 s it takes the 20-probe window to slide below 0.5, a
  killed node is logged and streamed as exactly one `LOWRATE` line
  and one `LOWRATE` event with a ` probe_rate` below the
  threshold, its `JSON` flag reads `"low_probe_rate":true` with a
  `"probe_rate"` below the threshold while it is still ALIVE with
  `low_probe_rate_peers=1` and a `LOWRATE` line in `METRICS` and
  `pulse_low_probe_rate_peers 1` with a `pulse_member_probe_rate`
  below the threshold in `PROMETHEUS`, and the flag and count
  clear once it is SUSPECTED — with the persisted
  `<data-dir>/events` file and a `WATCH FROM 0` replay carrying
  the same `LOWRATE` event at the same rate. Before the kill the
  peer reads `"low_probe_rate":false` with `"probe_rate":1.0` and
  self reads `"probe_rate":null` with `"low_probe_rate":false`.
  Recovery (0.69.0): the killed node is restarted at a higher
  incarnation, revives, and once its windowed rate climbs back to
  the threshold the node logs exactly one `RATEOK` line and
  streams one `RATEOK` event with a ` probe_rate` at or above the
  threshold, the `JSON` flag stays `false` with
  `low_probe_rate_peers=0` and no `LOWRATE` line in `METRICS` and
  `pulse_low_probe_rate_peers 0` in `PROMETHEUS`, and the persisted
  file and a replay carry the same `RATEOK` event at the same rate.
- `tests/test_metrics.c`: unit tests for the metrics module — a fresh
  struct formats with zero counts and `-` latencies and an all-zero
  histogram, locally detected suspicions feed mean/max detection latency
  and bucket into the histogram (<100, 100–249, 250–499, 500–999,
  ≥1000 ms, with boundary samples landing in the higher bucket),
  gossip-learned transitions bump the counts without adding a latency
  sample or a histogram count, and refutes/joins are plain counters.
  Answered probes feed a second histogram the same way (0.48.0) —
  mean/max probe RTT and buckets <1, 1–4, 5–9, 10–49, ≥50 ms, with
  boundary samples landing in the higher bucket and a `-1` adding
  nothing. Seed rejoins (0.53.0–0.55.0) count per re-JOIN sent and
  break down per seed with a last-rejoin timestamp, and the backoff
  (0.56.0) records the consecutive failures, the scheduled delay
  and its due time on each entry — the formatters render the delay
  as text and JSON (`-` / `{}` when nothing was ever re-joined) —
  and a reset clears the failures, delay and due time while leaving
  the lifetime count and timestamp untouched, never creating an
  entry for a seed that was never re-joined.
- `tests/test_adaptive.c`: unit tests for the adaptive probe interval
  — the default fast interval is half the base floored at 25 ms, no
  suspects means the base interval whatever the fast setting, suspects
  mean the configured fast interval (or the default when it is 0),
  the fast interval is clamped to the 25 ms floor and never slower
  than base, a base below the floor has nothing to speed up, and a
  nonsense base falls back to the floor instead of spinning.
  Probe-interval jitter (0.50.0): a zero fraction sleeps the exact
  base, 1000 draws at ±10% stay inside [90, 110] ms and land on both
  sides of the base, 10000 draws average within 2 ms of the base, the
  same seed replays the same sequence and a different seed draws a
  different one, the fraction clamps at 0.9, a base at the floor never
  sleeps below 25 ms, a nonsense base falls back to the floor, and a
  NULL state returns the base unchanged. Seed-rejoin backoff
  (0.56.0): no failures means the 5 s base, one failure 10 s, two
  20 s, three and beyond the 30 s cap, and a huge count never
  overflows past the cap.
- `tests/test_jitter.sh`: integration test for probe-interval jitter —
  a 2-node cluster converges with jitter on (one node at
  `--probe-jitter-frac 0.2`, the other at the 0.1 default), both
  members list the peer ALIVE, the members stay ALIVE after 3 s, and
  the same pair still converges with jitter off
  (`--probe-jitter-frac 0`).
- `tests/test_control.sh`: integration test for the TCP control plane —
  `MEMBERS` lists the node itself, `STATUS` reports id and totals,
  `METRICS` reports zero counts and no samples on a fresh node and
  the detected kill with measured latencies and a histogram after a
  peer dies, `JSON` returns one line of valid JSON with the node itself
  as the only member and zeroed metrics (including an all-zero
  histogram) on a fresh node — the member carries `"source":"self"`,
  and `"peer_file":null` since the node runs without `--peer-file` —
  and after a kill it lists
  the dead member with state `DEAD` and numeric latency means and a
  histogram,
  unknown commands and bad `LEAVE` usage get clean `ERR` lines, a
  second node appears in `MEMBERS` after joining, `LEAVE` removes it
  from the listing immediately, the live node comes back via direct
  contact, and `LEAVE` of a dead node removes it for good.
  Probe RTT: after the join, `JSON` reports a numeric `rtt_ms` /
  `rtt_mean_ms` for the peer and `null` for self, and after the kill
  the dead member still carries its measured RTT. Slow-peer warning:
  node 1 runs with `--slow-peer-rtt-ms 1` and loopback RTTs are 0-1 ms,
  so the peer is not slow — `JSON` reports `"slow":false` for it and
  `slow_peers` is 0 in `METRICS` and `JSON`, and a fresh node reports
  `slow_peers=0` too (a positive crossing is covered by the unit
  tests; loopback cannot be made deterministically slow).
- `tests/test_secret.c`: unit tests for the join gate — SHA-256
  against FIPS 180-4 vectors (including one million 'a's), HMAC-SHA256
  against the RFC 4231 test case 2 vector, tag shape and
  determinism, verify against a wrong secret / tampered message /
  tampered tag, and `pulse_secret_check` accept/drop decisions
  (untagged, wrong-secret, non-hex token, bare tag, trailing
  whitespace). Also checks a tagged message still parses.
- `tests/test_secret.sh`: integration test for the join gate — same
  secret converges, different secrets stay separate (the seeding node
  suspects, deads, and GCs the unanswering seed), no secret converges
  as before, and a mixed secret/plain pair does not merge. Also checks
  `START` reports `secret=on` only for secret nodes and that the
  secret value never appears in a log.
- `tests/test_gossip.c`: unit tests for digest prioritization over
  real UDP loopback sockets — a SUSPECT leads a small digest, the
  four most recently changed SUSPECT/DEAD entries lead a capped
  16-entry digest from a 20-member table in most-recent-first order,
  a same-instant tie puts DEAD before SUSPECT, a table with no
  urgent entries still caps at 16 distinct ALIVE entries, a
  tombstone still rides along as DEAD, and an empty table sends
  nothing. Anti-entropy: a SYNC carries the whole 20-member table,
  a stale node holding only 5 members converges to all 20 with the
  sender's states and incarnations after merging one SYNC, a
  tombstone rides along in a SYNC as DEAD, an empty table sends no
  SYNC, and a 64-member table of long IPv6 ids rotates so two
  consecutive SYNCs cover every member between them.
- `tests/test_ipv6.c`: unit tests for IPv6 — parse/format round-trips
  for IPv4, bracketed and bare IPv6 ids, rejects for malformed ids and
  ports, `pulse_addr_equal`/`pulse_addr_len`, bare-host parsing for
  `--bind`, gossip parsing of PING/JOIN/PING_REQ/GOSSIP messages
  carrying IPv6 ids, and membership-table operations on v6 ids.
- `tests/test_persist.c`: unit tests for membership persistence —
  save/load round-trips the id, incarnation, state, and age
  (including a bracketed IPv6 id), self and never-contacted entries
  are not saved, a DEAD entry loads back as SUSPECT (re-probed, not
  trusted), malformed lines are skipped, an empty save leaves an
  empty file, and ages clamp at one day. Annotations ride along as a
  fifth field in the members file and survive the round trip (with
  `-` for members that carry none, and a malformed annotations field
  dropped while the entry still loads), and the node's own
  annotations round-trip through the `meta` file (missing file loads
  zero, malformed lines are skipped, a duplicate key keeps its first
  value).
- `tests/test_persist.sh`: integration test for membership
  persistence — a 3-node cluster converges, node 3 stops cleanly and
  its peers land in the members file, node 3 restarts with no seed
  and re-discovers both peers (`RESTORE 2 members`, alive=3 again),
  and a node started from a hand-written members file converges
  with the real peer while the bogus peer is suspected, marked
  dead, and garbage-collected.
- `tests/test_rejoin.sh`: integration test for seed rejoin — a node
  starts with its seed down, GCs the unanswering seed, the seed comes
  up later, and the node re-sends JOIN (REJOIN log line) until both
  nodes converge on alive=2. The rejoin retry is visible in all
  three views: `METRICS` counts `seed_rejoins` and breaks it down
  per seed (`seed_rejoins_by_seed`), `JSON` carries the same
  breakdown, and `PROMETHEUS` labels the counter per seed; the
  per-seed last rejoin (0.55.0) is checked the same way in all
  three — `seed_last_rejoin_ms_by_seed` in `METRICS`,
  `"seed_last_rejoin_ms"` in `JSON`, and a labelled
  `pulse_seed_last_rejoin_ms` gauge in `PROMETHEUS`, each a
  13-digit unix-ms timestamp for the one seed that was re-joined.
  The backoff (0.56.0) is checked the same way too: once the seed
  is ALIVE its delay resets to 0 in all three views, and a third
  node whose seed never comes up at all retries on the doubling
  schedule — count 1 with a ~10 s delay, then count 2 with a
  ~20 s delay — in `METRICS`, `JSON` and `PROMETHEUS` alike.
  The per-seed next-due-in countdown (1.57.0) is checked the
  same way: the healed seed drops out (`-` / `{}` / no gauge
  sample) and the dead seed counts down inside its ~20 s
  wait in all three views. The per-member countdown
  (1.58.0) is checked on the healed seed's member object
  (`null`, no retry pending) and self (all `null`). The
  pending count (1.59.0) reads 0 for the healed seed and
  1 for the dead seed in all three views, and on
  `STATUS` (1.60.0) the same 0 / 1, the dead seed's 1
  also in its periodic `STATUS` log line, and at the
  `JSON` top level (1.61.0) after `"total"`, before
  `"members"`, the same 0 / 1, and on the `WATCH`
  header (1.62.0) the same 0 / 1.
- `tests/test_sync.sh`: integration test for anti-entropy — a 2-node
  cluster with `--sync-interval-ms 2000` converges, both nodes log a
  periodic `SYNC` line to each other within a few seconds, and both
  stay converged on alive=2 after the exchange.
- `tests/test_join_sync.sh`: integration test for JOIN answered with
  a full-table SYNC — a raw JOIN datagram sent to a lone node is
  answered with a SYNC carrying the node's table (not a GOSSIP
  digest), and a 4th node joining a converged 3-node cluster reports
  alive=4 within a few seconds, with the seed converging too. Also
  checks the SYNC reply loop is gone: once converged, both nodes
  stay near idle (under 15% of a core over 3 s) instead of burning
  CPU answering each other's SYNCs forever.
- `tests/test_leave.sh`: integration test for graceful leave — a
  3-node cluster converges, node 3 stops cleanly and both survivors
  mark it DEAD within 400 ms (the probe path alone needs ~500 ms, so
  a DEAD that fast can only come from the announcement), the leaving
  node logs its `LEAVE` announcement, the survivors never log a
  `SUSPECT` for it, and a restarted node comes back ALIVE. Crash
  detection itself is still covered by the other tests, which kill
  with SIGKILL so no announcement is sent.
- `tests/test_ipv6.sh`: integration test for IPv6 — a 3-node `--ipv6`
  cluster converges, a killed node is marked DEAD by both survivors,
  the survivors agree, a restarted node comes back ALIVE, the control
  plane answers over IPv6 (`pulse-ctl '[::1]:port'`), `--bind ::1`
  and `--bind 127.0.0.1` nodes join normally, and mixed families do
  not merge (each side GCs the unanswering cross-family seed and
  neither side ever learns the other's id).
- `tests/test_adaptive.sh`: integration test for the adaptive probe
  interval — a 3-node cluster converges, a killed node is suspected
  by both survivors, and while it is SUSPECT the survivors log an
  `ADAPTIVE fast` line and run probe cycles at the fast interval (a
  node started with `--probe-interval-fast-ms 40` logs probe=40ms, a
  default node logs probe=50ms), `METRICS` and `JSON` report
  `adaptive_fast_cycles` above zero, and once the dead peer is
  declared DEAD the survivors log `ADAPTIVE probe=100ms stable` — the
  speedup only lasts while the cluster is actually unstable. A stable
  cluster logs no `ADAPTIVE` line at all.

- `tests/test_refute.sh`: integration test for the
  suspicion-refutation window — a 2-node cluster converges, node 2
  is frozen with SIGSTOP until node 1 suspects it, then resumed with
  SIGCONT (with a stretched 2 s suspect timeout so the suspicion is
  still open); node 1 logs ALIVE, never DEAD, and `METRICS` reports
  `suspect_refuted=1` with one measured refute-latency sample, and
  `JSON` carries the same count and latency group. Suspicion
  duration (0.70.0): a background `WATCH` on node 1 streams the
  revival, and the `ALIVE` log line, the `WATCH` `REVIVED` event
  and the persisted `<data-dir>/events` file all carry the same
  ` suspect_ms`, which agrees with the `refute_latency_ms` mean in
  `METRICS` — the log line, the stream and the file all measure the
  same SUSPECT window.
- `tests/test_meta.c`: unit tests for member metadata — `key=value`
  parsing and validation (bad syntax, bad characters, the 32-char
  key/value and 64-char total limits), set/update and the 8-pair cap,
  format and list round-trips, order-insensitive equality, JSON
  rendering (`{"role":"worker"}` or `{}`), the gossip wire round-trip
  over real UDP loopback (annotations ride in the digest and parse
  back, a malformed suffix is dropped while the entry still merges,
  plain entries still parse), and merge propagation (learned
  annotations stamp the entry changed, the same set twice is a
  no-op, an entry with no annotations never wipes stored ones, self
  entries are untouched).
- `tests/test_meta.sh`: integration test for member metadata — a node
  started with `--meta` flags logs them and shows them in `MEMBERS`
  and as a `meta` object in `JSON`, a joiner with no annotations
  learns the seed's via gossip and shows `-` / `{}` itself, `META`
  at runtime is gossiped to peers within seconds, bad `META` usage
  gets clean `ERR` lines and the 8 cap is enforced (the ninth key is
  refused), and a clean restart with the same data dir and no
  `--meta` flags restores the node's own annotations from the saved
  meta file and its peers' annotations from the members file, with
  peers seeing them again after the rejoin.
- `tests/test_peerfile.c`: unit tests for the peer list file —
  comments (including indented ones) and blank lines ignored,
  valid IPv4 and bracketed IPv6 ids load, a bare IPv6 id
  canonicalizes to bracketed form, bad lines (garbage, bad port,
  missing port, unparseable host) are skipped and counted,
  duplicates are dropped silently, CRLF endings work, the cap
  counts overflow as bad, an empty file loads zero peers, and a
  missing file is an error. Live reload diff (0.24.0): the set
  difference between the old list and the new one — added is in new
  but not old, removed is in old but not new, identical lists diff
  to nothing, an empty side adds or removes everything, and
  duplicates inside one list collapse to a single entry.
- `tests/test_peerfile.sh`: integration test for seedless bootstrap
  — a missing peer file is a clean startup error (nonzero exit, no
  `START` line), three nodes started with `--peer-file` and no
  `--seed` converge on alive=3 from one shared file (with a comment,
  a blank line, and a bad line that is logged and skipped), and a
  node whose file lists a peer that never answers still joins the
  live cluster and GCs the dead entry.
- `tests/test_peerfile_reload.sh`: integration test for live
  peer-file reload on SIGHUP (0.24.0) — three nodes converge from
  one shared file; node 3 is removed from the file while ALIVE and
  a SIGHUP on node 1 logs `PEERFILE KEEP` while node 3 stays ALIVE
  in the membership; node 3 is then killed, and once node 1
  suspects it a second SIGHUP drops it at once (`PEERFILE DROP`,
  alive=2 within seconds instead of waiting out the 30 s dead
  retention, and gone from `JSON`); node 4 is added to the file and
  started, and a SIGHUP logs `PEERFILE ADD` with the cluster back
  to alive=3; a SIGHUP with an unchanged file reloads cleanly
  (added=0 dropped=0 kept=0), and a bad line added to the file is
  logged and skipped without disturbing the cluster; a SIGHUP on a
  node with no `--peer-file` is a no-op and the node keeps running;
  and no node restarts on SIGHUP (exactly one `START` line each).
- `tests/test_peerfile_watch.sh`: integration test for
  auto-reload on peer-file mtime change (0.26.0) — three nodes
  converge from one shared file; removing node 3 from the file while
  ALIVE makes node 1 log `PEERFILE KEEP` with no SIGHUP and no
  `RELOAD` ever sent; killing node 3 and then making a comment-only
  edit (no peer change, new mtime) drops the now-unreachable kept
  peer at once (`PEERFILE DROP`, alive=2); adding node 4 to the file
  and starting it logs `PEERFILE ADD` with the cluster back to
  alive=3; and with the file untouched the `PEERFILE RELOAD` count
  is stable across a 3 s idle window, so the watch does not spam
  reloads. No node restarts (exactly one `START` line each).
- `tests/test_control.c`: unit tests for the control-plane dispatch
  (0.25.0) — fake hooks serve canned state and the test drives the
  real `control_listen` / `control_serve` over loopback: `RELOAD`
  answers `OK peers=3 added=1 dropped=0 kept=0 bad=0` on success,
  `ERR no peer file` with no peer file, and `ERR cannot read peer
  file ...` for an unreadable file; a node with no reload hook
  answers `ERR reload not supported` instead of crashing on a NULL
  hook; and `MEMBERS` on an empty table is just `END`, with an
  unknown command still a clean `ERR unknown command`. `PEERS`
  (0.27.0) is covered the same way: a canned table of self, a seed
  peer, a peer-file peer and a never-heard-from discovered peer
  answers one `PEER` line each with the right id, incarnation,
  state and source — a numeric last-seen for peers heard from, `-`
  for self and for the never-heard-from peer — and `PEERS` on an
  empty table is just `END`; with no peer-source hook at all, every
  non-self member reports as `discovered` and self still as `self`.
  `METRICS` and `JSON` (0.28.0) are covered the same way: the exact
  `METRICS` line carries the peer-file path, last reload time /
  last mtime, and the counts from the last load, the `JSON` line
  carries the same state as a top-level `peer_file` object and a
  `source` on every member, and a node with no peer file — or no
  peer-file hook at all — reports `-` / `null` instead of crashing.
  `WATCH` (0.29.0) is covered two ways: the event log itself
  (record / wait order, timeout, wakeup on record from another
  thread, and the gap when the ring overflows past 128 events;
  a plain record carries no phi, a phi-mode SUSPECTED event
  recorded with a phi round-trips through save/load with it, and
  a pre-0.60.0 line without the phi field loads with no phi —
  0.60.0), and
  the stream over the control plane — `OK watching`, a `SNAPSHOT`
  of the canned table in the `PEERS` shape, then live `EVENT`
  lines for events recorded after connecting, with one-shot
  commands still answering while the stream is open, and a clean
  `ERR watch not supported` with no watch hooks. `WATCH` filtering
  (0.30.0) is covered the same way: a filtered stream's snapshot
  holds only the filtered peer, only matching events arrive, and a
  bad filter is refused up front. `WATCH` replay / resume
  (0.31.0) is covered the same way: `FROM <seq>` replays the
  buffered events from that seq after the snapshot and `END`,
  before live events; a `FROM` below the oldest buffered event
  replays from the oldest instead, after a `GAP` line; `FROM 0`
  replays from the oldest; a `FROM` past the latest starts live;
  and a bad `FROM` is refused up front. `WATCH` heartbeat
  (0.32.0) is covered the same way: a live `WATCH` on a quiet
  stream sends a `HEARTBEAT` line with a plausible unix timestamp
  once 5 s pass with nothing sent, and a second one about 5 s
  later, with no `EVENT` line in between. The `WATCH`
  events end to end are covered by `tests/test_watch.sh`, and the
  filter end to end by `tests/test_watch_filter.sh`, the
  replay end to end by `tests/test_watch_replay.sh`, and the
  heartbeat end to end by `tests/test_watch_heartbeat.sh`.
  `WATCH` subscriber count (0.33.0) is covered the same way:
  `METRICS` and `JSON` report the streams connected right now and
  the sessions served since startup — 1 subscriber / 2 sessions
  while one stream is open after an earlier one closed, 2 / 3 with
  a second open, back to 1 / 3 when the second closes, and 0 / 3
  when the first closes too — and a `WATCH` refused up front never
  becomes a session. `WATCH` drop and delivery counts (0.34.0)
  are covered the same way: a plain `WATCH` that receives two live
  events reports delivered=2 on its per-stream entry in `JSON`, a
  `WATCH DEAD` that sees two non-`DEAD` events reports filtered=2
  and delivered=0, and a `WATCH FROM 2` against a ring whose
  oldest held seq is 18 reports dropped=16 and replays the 128
  buffered events as delivered=128 — and the exact `METRICS` line
  carries `watch_delivered=0 watch_filtered=0 watch_dropped=0`
  before any `WATCH` connects. The lifetime totals in `METRICS`
  are not asserted exactly: a just-closed stream's thread lingers
  up to a second before it notices the close, and events recorded
  in that window are consumed by the lingering thread, so the
  totals depend on thread-exit timing. Low-probe-rate alert
  (0.68.0) is covered the same way: a snapshot hook fills the
  probe windows (5 sent / 4 answered for one peer, 5 / 1 for
  another, self and the never-heard-from peer 0 / 0) and the exact
  `METRICS` line carries `low_probe_rate_peers=0`, the `LOWRATE`
  event round-trips through the persisted event log with its
  ` probe_rate=` trailing field, and the `REVIVED` event
  round-trips with its ` suspect_ms=` trailing field (0.70.0) —
  a revival recorded with how long the peer sat SUSPECT comes
  back with the duration, while a plain record and a `RATEOK`
  event load with none — and at a 0.5 threshold only the
  5 / 1 peer shows a `LOWRATE` line in `METRICS`, a
  `"low_probe_rate":true` flag with a `"probe_rate"` below the
  threshold in `JSON`, and a `pulse_low_probe_rate_peers 1` gauge
  with a `pulse_member_probe_rate` below the threshold in
  `PROMETHEUS` — with the warning disabled again all of those
  read 0 / false / absent. Slow-peer warning on the `WATCH` stream
  (0.73.0) is covered the same way: the `SLOW` event round-trips
  through the persisted event log with its ` rtt_mean_ms=` trailing
  field, and the `SLOWOK` event round-trips with its own — a SLOW
  recorded with a mean of 12 ms comes back with 12, a SLOWOK with
  4 comes back with 4 — and the `SLOW` and `SLOWOK` words parse
  back to their types and land on ALIVE for the state filter.
  Flap-rate warning on the `WATCH` stream (0.76.0) is covered the
  same way: the `FLAPRATE` event round-trips through the persisted
  event log with its ` flaps_10m=` trailing field, and the `FLAPOK`
  event round-trips with its own — a FLAPRATE recorded with a
  count of 3 comes back with 3, a FLAPOK with 2 comes back with 2
  — and the `FLAPRATE` and `FLAPOK` words parse back to their
  types and land on ALIVE for the state filter; the canned
  `METRICS` / `JSON` / `PROMETHEUS` surfaces are covered too —
  with the threshold at 2 only the canned peer with 2 recent
  flaps shows a `FLAPRATE` line in `METRICS`, a
  `"flap_rate":true` flag in `JSON`, and a
  `pulse_flap_rate_peers 1` gauge in `PROMETHEUS` — with the
  warning disabled again all of those read 0 / false / absent.
- `tests/test_peerfile_metrics.sh`: integration test for
  METRICS/JSON exposure of peer-file state (0.28.0) — two nodes
  converge from one shared peer file (with a bad line) and `METRICS`
  reports the path, the counts from the initial load (`pf_peers=2
  pf_added=2 pf_bad=1`), a plausible `last_reload` and a `last_mtime`
  equal to the file's mtime, while `JSON` carries the same state as
  a `peer_file` object and `source` per member (`self` / `peer-file`);
  removing a live peer from the file and adding another, then
  SIGHUP, shows the new counts (`pf_peers=2 pf_kept=1 pf_bad=0`,
  `last_mtime` moved) with the kept peer still `peer-file` in
  `JSON`; a SIGHUP and a `RELOAD` on an unchanged file both refresh
  the state to the no-op reload (`added=0 dropped=0 kept=1`), and
  `RELOAD` advances `last_reload`; a node with no `--peer-file`
  reports `-` for every peer-file field in `METRICS` and
  `"peer_file":null` in `JSON`, with its seed peer's source still
  `seed`; and no node restarts (exactly one `START` line each).
- `tests/test_reload.sh`: integration test for the `RELOAD`
  control-plane command (0.25.0) — the same scenarios as the SIGHUP
  reload test, driven over TCP instead: three nodes converge from
  one shared file; removing node 3 from the file and sending `RELOAD`
  keeps it ALIVE (`OK peers=2 added=0 dropped=0 kept=1 bad=0`,
  `PEERFILE KEEP`); killing node 3 and sending `RELOAD` once it is
  suspected drops it at once (`OK peers=2 added=0 dropped=1 kept=0
  bad=0`, alive=2, gone from `JSON`); adding node 4 and sending
  `RELOAD` adds it (alive=3); an unchanged file is a clean no-op and
  a bad line is logged and skipped (`bad=1`); `RELOAD` on a node with
  no `--peer-file` is refused (`ERR no peer file`) and on a node
  whose file was deleted is refused (`ERR cannot read peer file ...`)
  with the old list kept; and no node restarts on `RELOAD` (exactly
  one `START` line each).
- `tests/test_peers.sh`: integration test for the `PEERS`
  control-plane command (0.27.0) — three nodes converge from one
  shared peer file and `PEERS` on node 1 lists the file peers as
  `peer-file` and itself as `self` (numeric last-seen for the live
  peers, `-` for self); a fourth node joining through `--seed` only
  lists the seed as `seed` and the peers it learned from the seed's
  SYNC as `discovered`; killing node 3 and waiting for node 1 to
  mark it `DEAD` still lists it as `DEAD` and `peer-file`; and the
  reply ends with `END`.
- `tests/test_watch.sh`: integration test for the `WATCH`
  control-plane command (0.29.0) — two nodes converge from one
  shared peer file and a `WATCH` on node 1 opens with `OK watching`,
  a `SNAPSHOT` line per member in the `PEERS` shape, and `END`, while
  `MEMBERS` still answers on another connection; a third node
  joining through `--seed` only streams `JOINED`, stopping it
  (SIGSTOP) streams `SUSPECTED` and resuming it (SIGCONT) streams
  `REVIVED` with a trailing ` suspect_ms` (0.70.0) — how long it
  sat SUSPECT before coming back — killing it streams `DEAD`, and
  `LEAVE` over the control plane streams `DROPPED`; the `EVENT`
  lines arrive in
  lifecycle order with strictly increasing sequence numbers, and
  the connection stays open for the whole test. A node joining
  through `--seed` is used deliberately: a peer-file peer already
  sits in the table before it ever answers, so it would come back
  as `REVIVED`, not `JOINED`.
- `tests/test_watch_filter.sh`: integration test for `WATCH`
  filtering (0.30.0) — two nodes converge from one shared peer
  file and two filtered `WATCH`es open on node 1: one for types
  `JOINED,DEAD` and peer `127.0.0.1:17833`, which has not joined
  yet, opens with `OK watching` and `END` but no `SNAPSHOT` lines
  at all, and one for peer `127.0.0.1:17832` snapshots only that
  peer; a third node joining through `--seed` only streams `JOINED`
  on the first stream and nothing on the second, stopping it
  (SIGSTOP) streams `SUSPECTED` on neither — the type filter drops
  it on the first, the peer filter on the second — resuming it
  (SIGCONT) streams `REVIVED` on neither, and killing it streams
  `DEAD` on the first and nothing on the second; a bad filter is
  refused up front (`WATCH BOGUS` answers `ERR invalid watch
  filter unknown event type BOGUS`); the first stream's `EVENT`
  lines are exactly `JOINED` then `DEAD`, with strictly increasing
  sequence numbers, and both streams stay open for the whole test.
  Both nodes run with a 3 s suspect timeout so neither declares
  the stopped node `DEAD` while it is stopped — with its default
  timeout the second node would gossip a `DEAD` to node 1 first,
  and the first stream would correctly carry it before the kill.
- `tests/test_watch_state_filter.sh`: integration test for `WATCH`
  state filtering (0.39.0) — two nodes converge from one shared
  peer file and two state-filtered `WATCH`es open on node 1: a
  `STATE DEAD` stream opens with `OK watching` and `END` but no
  `SNAPSHOT` lines at all (both members are ALIVE), and a `STATE
  ALIVE` stream snapshots both members; a third node joining
  through `--seed` only streams `JOINED` on the ALIVE stream and
  nothing on the DEAD stream, stopping it (SIGSTOP) streams
  `SUSPECTED` on neither — it lands on SUSPECT, in neither filter
  — resuming it (SIGCONT) streams `REVIVED` with a trailing
  ` suspect_ms` (0.70.0) on the ALIVE stream and nothing on the
  DEAD stream, and killing it streams `DEAD` on
  the DEAD stream and nothing on the ALIVE stream; after the kill
  a fresh `STATE DEAD` `WATCH` snapshots only the dead member and
  a fresh `STATE ALIVE` `WATCH` snapshots only the two live ones;
  bad `STATE` filters are refused up front (`WATCH STATE BOGUS`,
  `WATCH STATE` with no list, and a duplicate `STATE`); the DEAD
  stream's `EVENT` lines are exactly one `DEAD`, the ALIVE
  stream's exactly `JOINED` then `REVIVED`, with strictly
  increasing sequence numbers, and both streams stay open for the
  whole test. Both nodes run with a 3 s suspect timeout so neither
  declares the stopped node `DEAD` while it is stopped.
- `tests/test_watch_replay.sh`: integration test for `WATCH`
  replay / resume (0.31.0) — two nodes converge from one shared
  peer file and a live `WATCH` on node 1 records the sequence
  numbers of a third node's lifecycle (JOINED when it joins
  through `--seed`, SUSPECTED then DEAD when it is killed); a
  second `WATCH` opened after the kill with `FROM <join-seq>`
  replays exactly JOINED, SUSPECTED, DEAD with the same sequence
  numbers and no `GAP` line, since nothing was evicted; restarting
  node 3 streams REVIVED live on the resumed stream, after the
  replay; a `WATCH FROM 0` replays from the oldest buffered event
  and carries the JOINED too; and a bad `FROM` is refused up front
  (`WATCH FROM` and `WATCH FROM xyz` answer `ERR invalid watch
  filter ...`). The gap path — a `FROM` below the oldest buffered
  event, answered with a `GAP` line and a replay from the oldest —
  needs 128 events to evict the ring, so it is covered
  deterministically in the unit test instead.
- `tests/test_watch_heartbeat.sh`: integration test for the `WATCH`
  heartbeat (0.32.0) — two nodes converge from one shared peer
  file and a `WATCH` on node 1 sends a `HEARTBEAT` line with a
  unix timestamp close to now once 5 s pass with nothing sent, and
  a second one about 5 s later, with no `EVENT` line while the
  cluster is quiet; a third node joining through `--seed` then
  streams `JOINED` on the same connection, after the heartbeats,
  and the stream stays open for the whole test.
- `tests/test_watch_subscribers.sh`: integration test for the `WATCH`
  subscriber count (0.33.0) — two nodes converge from one shared
  peer file and with no watcher connected `METRICS` reports
  `watch_subscribers=0 watch_sessions=0` and `JSON` carries
  `"watch":{"subscribers":0,"sessions":0}`; one `WATCH` opening on
  node 1 takes both to 1, a second takes both to 2, the first
  watcher going away drops subscribers back to 1 while sessions
  stays at 2, and the second going away leaves subscribers at 0
  with sessions still at 2 — the session count only ever grows.
- `tests/test_watch_delivery.sh`: integration test for the `WATCH`
  drop and delivery counts (0.34.0) — two nodes converge from one
  shared peer file and with no watcher connected `METRICS` reports
  `watch_delivered=0 watch_filtered=0 watch_dropped=0` and `JSON`
  carries the same three zeros with an empty `streams` array; an
  unfiltered `WATCH` on node 1 streams the `DEAD` event when node 2
  is killed and `METRICS` reports at least 1 delivered while `JSON`
  shows session 1 with at least 1 delivered; a second `WATCH`
  filtered to `DEAD` only skips node 2's `REVIVED` on restart and
  `METRICS` reports at least 1 filtered while `JSON` shows session
  2 with 0 delivered and at least 1 filtered and no non-`DEAD`
  event reaches it; both watchers going away leaves subscribers at
  0 with sessions still at 2, the totals persisted, dropped still
  0, and `JSON` listing no live streams. The drop count itself — a
  gap in the event ring — is covered deterministically in the unit
  test (`tests/test_control.c`): it needs 128 events to evict the
  ring, so the integration test does not flood the cluster to
  force one.
- `tests/test_watch_backpressure.sh`: integration test for the
  `WATCH` backpressure / pause (0.37.0) — two nodes converge from
  one shared peer file with node 1 on `--event-log-cap 4` and with
  no watcher connected `METRICS` reports `watch_paused=0` and
  `JSON` carries `"paused":0` with an empty `streams` array; one
  `WATCH` opening on node 1 is session 1 and unpaused, `WATCH
  PAUSE 1` answers `OK paused 1 seed_rejoin_pending=0` (twice: idempotent) and `METRICS`
  reports `watch_paused=1` with `JSON` showing session 1
  `"paused":true`, killing node 2 marks it `DEAD` on node 1 but no
  `DEAD` event reaches the paused stream, and `WATCH RESUME 1`
  answers `OK resumed 1 seed_rejoin_pending=0` with the held `DEAD` event replayed from
  the ring; bad pause / resume commands are refused (unknown
  session, non-numeric session, missing session); and pausing
  again through five events (restart, kill, `LEAVE`, restart,
  kill) against a ring that holds four ends the stream on resume
  with `ERR gap: events lost, reconnect seed_rejoin_pending=0` and `METRICS` reporting
  at least 1 dropped event. The pause itself — no event delivered
  while paused, the held event replayed on resume, the idempotent
  replies and the refused commands — is covered deterministically
  in the unit test (`tests/test_control.c`).
- `tests/test_prometheus.sh`: integration test for the Prometheus
  exposition format (0.35.0) — two nodes converge from one shared
  peer file and `PROMETHEUS` answers in Prometheus text format
  (`# HELP` / `# TYPE` per family, then `name value` lines, then
  `END`) with the membership gauges (alive=2, total=2), zeroed
  counters, a `pulse_member_info` gauge per member labelled by
  member, state and source, and the peer-file gauges from the
  initial load (peers=2, added=2, bad=0); node 2 is killed with
  SIGKILL — an unclean death, so no graceful-leave announcement —
  and node 1's suspicion and death of it move the exposition
  (suspected and dead totals above 0, the dead member's info gauge
  at state="DEAD", the detection-latency histogram gaining one
  sample); and a node with no `--peer-file` exposes no
  `pulse_peer_file_*` metric at all. Two nodes in `--phi-accrual`
  mode expose the per-member phi gauge (0.42.0, agreeing with
  `JSON`), the threshold gauge (0.43.0), the phi history gauges
  (0.51.0) and the phi history histogram (0.52.0, cumulative buckets
  with the `+Inf` bucket equal to the samples gauge) — none of them
  for self, and none at all without `--phi-accrual` — and a killed
  peer keeps its last-known phi, its frozen history gauges and its
  frozen histogram until GC. The exact counter, gauge and
  histogram values are covered deterministically in the unit test
  (`tests/test_control.c`), which serves canned metrics instead of
  waiting on a real cluster.
- `tests/test_flap_counter.sh`: integration test for the flap
  counter (0.75.0) — two nodes converge from one shared peer
  file and self reports `flap_count` 0 / `flaps_10m` 0 with no
  `FLAP` line and no flap series, and a healthy peer reads 0
  too; node 2 is killed with SIGKILL and node 1 marks it DEAD —
  one completed ALIVE -> SUSPECT -> DEAD cycle, so the peer reads
  `flap_count` 1 and `flaps_10m` 1 in `JSON`, `FLAP
  127.0.0.1:17972 1 1` in `METRICS`, and 1 / 1 on the two
  `PROMETHEUS` series; node 2 restarts from the same data dir and
  comes back ALIVE, is killed again, and the count climbs to at
  least 2 with `METRICS` and `PROMETHEUS` agreeing with `JSON`
  (it can read 3 when the slow restart itself is briefly
  suspected and refuted, which is a real flap too).
- `tests/test_flaprate.sh`: integration test for the flap-rate
  alert (0.76.0) — two nodes converge from one shared peer file
  with `--flap-rate-threshold 3` and a `WATCH` open on node 1, and
  before any crash the peer reads `"flap_rate":false` with
  `flap_count` 0, `flap_rate_peers=0` in `METRICS` and `JSON`, no
  `FLAPRATE` line in `METRICS`, and `pulse_flap_rate_peers 0` in
  `PROMETHEUS`; node 2 is killed with SIGKILL and restarted, the
  flap count is left to settle, and the warning is judged against
  the settled count — below the threshold of 3 the peer still
  reads `"flap_rate":false` with no `FLAPRATE` line anywhere, at
  or above it the `FLAPRATE` has fired exactly once; node 2 is
  killed and restarted again, up to two more
  times, until the `FLAPRATE` fires — each kill is one more
  completed cycle, so three kills guarantee at least 3 recent
  flaps — and node 1 logs exactly one `FLAPRATE <id> flaps=<n>
  threshold=3` line, the `WATCH` stream carries exactly one
  `FLAPRATE` event with `flaps_10m` at least 3, and while the peer
  is ALIVE its `JSON` says `"flap_rate":true` with `flaps_10m` at
  least 3, `METRICS` says `flap_rate_peers=1` with a `FLAPRATE`
  line agreeing with `JSON`, and `PROMETHEUS` says
  `pulse_flap_rate_peers 1` with `pulse_member_flaps_10m`
  agreeing too; the persisted `<data-dir>/events` file carries
  the same `FLAPRATE` line, and a `WATCH FROM 0` replay shows it
  with the same frozen `flaps_10m`. The `FLAPOK` recovery is
  covered end to end by `tests/test_flapok.sh` instead — it fires
  when flaps age out of the 10-minute window, which no short test
  can wait for — and the predicate, including the ageing, is
  covered at the unit level in `test_member.c` too.
- `tests/test_flapok.sh`: integration test for the flap-rate
  recovery (0.78.0) — two nodes converge from one shared peer
  file with `--flap-rate-threshold 3` and a `WATCH` open on node
  1, node 2 is killed with SIGKILL and restarted until the
  `FLAPRATE` fires, and then the test waits the real 10 minutes
  for the flaps to age out of the window: node 1 logs exactly one
  `FLAPOK <id> flaps=<n> threshold=3` line — n is 1 or 2, two flaps
  can age out in one probe cycle when they completed within ~100
  ms of each other — the `WATCH` stream carries exactly one
  `FLAPOK` event with that same frozen `flaps_10m`, and while the
  peer is ALIVE its `JSON` says `"flap_rate":false`
  with `flaps_10m` below 3, `METRICS` says `flap_rate_peers=0`
  with no `FLAPRATE` line and a `FLAP` line whose recent count
  is below 3 too, and `PROMETHEUS` says
  `pulse_flap_rate_peers 0` with `pulse_member_flaps_10m`
  below 3 too. The live counts are ranges, not exact values:
  the count keeps falling as the remaining flaps age out
  seconds after the `FLAPOK`, so a live query may already read
  1 or 0 — the frozen log line and event are the exact proof;
  the persisted `<data-dir>/events` file carries the same
  `FLAPOK` line, and a `WATCH FROM 0` replay shows it with the
  same frozen `flaps_10m`. The whole test runs about 11
  minutes — the wait is the point, not a cost to trim: a shorter
  window would test a different configuration, not the
  documented 10-minute one.
- `tests/test_flap_event.sh`: integration test for the FLAP event
  on the `WATCH` stream (0.79.0) — two nodes converge from one
  shared peer file with a 5 s suspect timeout and a `WATCH` open
  on node 1, and before any crash the peer reads `flap_count` 0
  with no `FLAP` event; node 2 is killed with SIGKILL and
  restarted inside the suspect window, so the SUSPECT -> ALIVE
  leg completes a flap — the count is left to settle first,
  since a slow restart can land genuine extra refuted-suspicion
  flaps of its own — and the stream carries exactly one `FLAP`
  event per completed flap, each right after the `REVIVED` or
  `DEAD` that completed its cycle, with the lifetime counts
  climbing 1, 2, 3 in order; node 2 is killed again and not
  restarted, so the SUSPECT -> DEAD leg completes one more flap
  and the stream carries one more `FLAP` right after the `DEAD`,
  with `JSON` agreeing on `flap_count` and `flaps_10m`; the
  persisted `<data-dir>/events` file carries the same `FLAP`
  lines, a `WATCH FROM 0` replay shows them with the same frozen
  counts, and a `WATCH FLAP FROM 0` stream carries only the
  `FLAP` events.

## Roadmap

- ~~Garbage collection of old DEAD entries.~~ Done in 0.2.0.
- ~~Phi-accrual failure detection as an alternative to fixed timeouts.~~ Done in 0.3.0.
- ~~A TCP control plane: query membership, force-leave a member.~~ Done in 0.4.0.
- ~~Optional shared secret so only trusted devices can join.~~ Done in 0.5.0.
- ~~IPv6.~~ Done in 0.6.0.
- ~~Seed rejoin retry when a seed is down at startup.~~ Done in 0.7.0.
- ~~Cluster-size-aware gossip fanout: digest to 1 + floor(log2(peers)) random peers per round, capped at 4.~~ Done in 0.8.0.
- ~~Prioritized gossip digests: the most recently changed SUSPECT/DEAD entries lead each digest (up to 4, most recent first), so failure news is never stuck behind the random window when the table is larger than the 16-entry digest.~~ Done in 0.9.0.
- ~~Failure-detector metrics: detection latency (last heartbeat to SUSPECT) and suspect-to-dead duration, with transition counts, exposed as a `METRICS` command on the control plane.~~ Done in 0.10.0.
- ~~Machine-readable cluster view: a `JSON` control-plane command returning status, members, and metrics as one JSON object, so tooling can poll cluster state without scraping the text protocol.~~ Done in 0.11.0.
- ~~Membership persistence: save the known member list to disk periodically and on clean shutdown, and reload it on startup, so a restarted node re-discovers its old peers without a seed — re-probing every restored entry instead of trusting it.~~ Done in 0.12.0.
- ~~Anti-entropy full-table sync: periodically exchange the whole membership table with a random peer (SYNC, answered with the peer's own full table), so a node that missed many incremental digests converges in one exchange; tables too big for one datagram rotate across successive SYNCs.~~ Done in 0.13.0.
- ~~Graceful leave: a node that stops cleanly announces its departure to its peers (a GOSSIP digest with its own entry DEAD), so they mark it DEAD at once instead of waiting for the probe timeout; a crash sends nothing, so the probe path still covers unclean deaths, and a restart at a higher incarnation refutes the DEAD entry.~~ Done in 0.14.0.
- ~~JOIN answered with a full-table SYNC: a joiner gets the seed's whole membership table at once instead of the capped 16-entry digest, so it converges immediately instead of waiting for gossip rounds to rotate the missing members through; the joiner answers with its own full table, so one exchange converges both sides.~~ Done in 0.15.0.
- ~~SYNC replies only on new information: a SYNC is answered with the receiver's full table only when the exchange taught it something new (new/revived sender, refutation, or a merged entry that added or changed a member); a SYNC that changes nothing gets no reply, fixing the 0.13.0 reply ping-pong in which a converged pair burned a CPU core exchanging identical tables forever.~~ Done in 0.15.0.
- ~~Gossip delta encoding: instead of sending the full membership table in every gossip exchange, send only entries that changed since the peer's last known version (per-peer versions tracked from a table version bumped on every change, each entry stamped with the version it last changed at), falling back to a full SYNC when the peer has no recorded version or is more than a digest's worth of changes behind; a converged cluster sends no gossip bytes at all until something changes, and the periodic anti-entropy SYNC heals any delta lost to UDP.~~ Done in 0.16.0.
- ~~Detection-latency histogram: the locally measured detection latencies are bucketed (<100, 100–249, 250–499, 500–999, ≥1000 ms) alongside the existing mean/max, and exposed as `hist` in the `METRICS` text line and as `detect_latency_ms.hist` in `JSON`, so the mean cannot hide a slow tail — a detection that usually lands in ~200 ms but sometimes takes over a second is exactly what the ward-device use case needs to see.~~ Done in 0.17.0.
- ~~Adaptive probe interval: while any peer is SUSPECT the probe cycle shortens from the base interval to a fast interval (default half the base, `--probe-interval-fast-ms` to set it, floored at 25 ms, never slower than base), so direct probes, indirect PING_REQ, the suspect-to-dead sweep and gossip rounds all run faster exactly while the cluster is mid-incident, then return to base when the table is suspect-free; each switch is logged as an `ADAPTIVE` line and the fast cycles are counted as `adaptive_fast_cycles` in `METRICS` and `JSON`.~~ Done in 0.18.0.
- ~~Suspicion-refutation window: a SUSPECT that comes back ALIVE is counted as a refuted suspicion (`suspect_refuted` in `METRICS` and `JSON`), with the time it sat SUSPECT recorded as a refute latency (mean/max/samples) — locally revived peers add a measured sample, gossip-learned refutations count only, and a DEAD peer coming back is a restart, not a refutation — so an operator can see how long false suspicions stay visible to the cluster.~~ Done in 0.19.0.
- ~~Member metadata/annotations: each node carries up to 8 `key=value` annotations about itself (`role=worker`, `zone=us-east-1`, `version=1.2.3`), set with repeatable `--meta` flags or the control plane's `META` command, gossiped with its membership entry as an `;k=v,k=v` suffix (entries from older nodes parse unchanged), visible in `MEMBERS` and as a `meta` object per member in `JSON`, and persisted across restarts — the node's own set in `<data-dir>/meta` (flags win, otherwise the saved set is restored) and peers' sets as an optional fifth field in `<data-dir>/members`; an entry carrying no annotations never wipes stored ones.~~ Done in 0.20.0.
- ~~Probe RTT per peer: each node measures the round-trip time of its direct probes (PING send to ACK receipt) per peer and reports the last RTT and the mean over all answered probes per member in `JSON` as `rtt_ms` / `rtt_mean_ms` (`null` until a probe has been answered, always `null` for self), so an operator can see which peers are slow before they are ever suspected.~~ Done in 0.21.0.
- ~~Slow-peer warning: a peer whose mean probe RTT rises above a configurable threshold (`--slow-peer-rtt-ms`, 0 = disabled) is flagged `"slow":true` per member in `JSON` with a `slow_peers` count in `METRICS` and `JSON`, and the node logs a `SLOW` line once per slow episode (cleared on recovery, so a re-crossing warns again) — the mean, not the last RTT, so one slow probe is noise and only a consistently slow peer warns, while the peer is still ALIVE instead of only after it is suspected.~~ Done in 0.22.0.
- ~~Seedless bootstrap via a peer list file: a node reads its initial peers from a file (`--peer-file`, one `host:port` per line, comments and blank lines ignored), probes them on startup and joins the cluster without a `--seed` flag — the entries get exactly the `--seed` treatment (JOIN at startup, probing, ~5 s rejoin retry), bad lines are logged and skipped, and a missing file is a clean startup error instead of a silent solo start.~~ Done in 0.23.0.
- ~~Live peer-file reload on SIGHUP: while a `--peer-file` is in use, SIGHUP re-reads the file and merges it into the seed list without restarting — newly listed peers get the `--seed` treatment (seed list, table, JOIN at once), peers removed from the file are dropped from the table only once they stop answering (a still-ALIVE peer is kept and remembered, so a later reload drops it the moment it goes quiet), a peer named with `--seed` is never added or dropped by a reload, self is never dropped, and a reload that cannot read the file keeps the old list; every reload is logged (`PEERFILE RELOAD` summary plus `ADD`/`DROP`/`KEEP` lines), and SIGHUP on a node with no `--peer-file` is a no-op.~~ Done in 0.24.0.
- ~~RELOAD control-plane command over TCP: the same live peer-file reload SIGHUP triggers, driven from the control plane (`RELOAD`, answered `OK peers=N added=A dropped=D kept=K bad=B`) so an operator who cannot signal the process can still reload the roster; a node with no `--peer-file` answers `ERR no peer file`, an unreadable file answers `ERR cannot read peer file <path>: <reason>` and keeps the old list, and SIGHUP and RELOAD run the same code serialized on one lock so the two triggers can never interleave.~~ Done in 0.25.0.
- ~~Auto-reload on peer-file mtime change: while a `--peer-file` is in use, the node stats the file once a second and re-runs the same reload merge when its mtime moves — no SIGHUP, no control-plane call, no restart — with the reload logged (`PEERFILE <file> changed on disk, auto-reloading` plus the usual summary) and the watch baseline refreshed by every manual reload so it never re-runs right after one; an edit that preserves the mtime is invisible to the watch, a kept peer that dies after its edit is dropped at the next file change (or by normal GC), and a deleted file is skipped quietly until it reappears.~~ Done in 0.26.0.
- ~~PEERS control-plane command over TCP: one `PEER <id> <incarnation> <state> <last-seen-ms|-> <seed\|peer-file\|discovered\|self>` line per member, then `END`, so an operator can see at a glance how long since each peer was last heard from directly and where the peer came from — a `--seed` flag, the `--peer-file` roster (or a peer removed from it but kept because it was still ALIVE), or gossip/a JOIN from a peer the node was never told about; the flag outranks the file, self reports as `self` with a `-` last-seen, and a peer never heard from reports `-` too.~~ Done in 0.27.0.
- ~~METRICS/JSON exposure of peer-file state: `METRICS` reports the `--peer-file` path, the wall-clock time of the last successful load or reload, the file's mtime at that load, and the counts from that load (`pf_peers` / `pf_added` / `pf_dropped` / `pf_kept` / `pf_bad`), and `JSON` carries the same state as a top-level `peer_file` object (or `null` with no `--peer-file`) plus a `source` (`seed` / `peer-file` / `discovered` / `self`) on every member, so a peer-file peer is distinguishable from a discovered one in the machine-readable view too; the initial load at startup counts as the first reload, a failed reload leaves the last successful state untouched, and a node with no `--peer-file` reports `-` / `null`.~~ Done in 0.28.0.
- ~~Control-plane event stream (`WATCH`): a long-lived TCP connection that pushes membership events as they happen — `JOINED`, `SUSPECTED`, `DEAD`, `REVIVED`, `DROPPED`, `REFUTED`, each with a sequence number, the member id, its incarnation and the unix time — with the same id/incarnation/state shape as `PEERS` for the opening snapshot, so tooling can watch a cluster without polling `STATUS` / `MEMBERS` / `JSON` once a second; a slow consumer is dropped instead of buffering unboundedly, and the stream starts with a full snapshot so a late subscriber does not miss the current table.~~ Done in 0.29.0.
- ~~Per-peer event filtering on the `WATCH` stream: a watcher can subscribe to only certain event types, only certain peer ids, or both — `WATCH JOINED,DEAD`, `WATCH 127.0.0.1:17102`, or `WATCH JOINED,DEAD 127.0.0.1:17102`, in any order — with the filter applied server-side before sending, so a filtered-out event never crosses the wire; the snapshot is narrowed by the id list too, so a watcher subscribed to one peer sees only that peer, a filtered-out event still consumes its sequence number so a filtered stream's numbers jump by design, and a bad filter is refused up front with `ERR invalid watch filter <reason>`.~~ Done in 0.30.0.
- ~~Control-plane sends use `MSG_NOSIGNAL`: a client that goes away mid-send fails the send instead of killing the node with `SIGPIPE` — a `WATCH` client disconnecting just as an `EVENT` is being written would otherwise take the whole process down with it.~~ Done in 0.30.0.
- ~~WATCH replay / resume from a sequence number: a watcher can reconnect with `WATCH FROM <seq>` and the server replays the buffered events from that seq, in order, after the snapshot and `END` and before live events, so a client that dropped catches up instead of starting from now — `FROM 0` replays from the oldest buffered event, a `FROM` past the latest starts live, and a `FROM` below the oldest buffered event replays from the oldest instead, after a `GAP <requested> <oldest>` line that says how much was lost, with the stream staying open; `FROM` composes with the type/id filters in any order, and a bad `FROM` is refused up front with `ERR invalid watch filter <reason>`.~~ Done in 0.31.0.
- ~~WATCH heartbeat on idle streams: a stream that has sent nothing for 5 s sends `HEARTBEAT <unix-seconds>`, so a client on a quiet cluster can tell "nothing happened" from "the connection died silently" — a half-open TCP connection otherwise looks exactly like a quiet cluster. The heartbeat carries no sequence number and is sent regardless of the type/id filter, and any line sent (EVENT, GAP, or HEARTBEAT) resets the 5 s clock, so a busy cluster never sees one.~~ Done in 0.32.0.
- ~~WATCH subscriber count in METRICS and JSON: `METRICS` reports `watch_subscribers` (how many `WATCH` streams are connected right now) and `watch_sessions` (how many sessions the node has served since startup), and `JSON` carries the same counts as a top-level `watch` object, so an operator polling cluster state can see how many consumers are attached to the event stream — a client that went away drops out of the current count within about a second, while the session count only ever grows, so 0 subscribers with sessions above 0 means watchers that all went away and 0 / 0 means none ever connected.~~ Done in 0.33.0.
- ~~WATCH drop and delivery counts in METRICS and JSON: each stream counts the `EVENT` lines it sent (`delivered`), the events it consumed but skipped because its type/id filter excluded them (`filtered`), and the events it lost to a gap in the bounded event ring (`dropped` — a replay `GAP`, or a mid-stream gap that ends the stream with `ERR gap`), and `METRICS` reports the three as lifetime totals while `JSON` carries the same three totals plus a `streams` array with the same three counts per currently-connected stream, keyed by its session number, so an operator can see whether consumers are keeping up with the cluster instead of only how many are connected.~~ Done in 0.34.0.
- ~~Prometheus exposition format: a `PROMETHEUS` control-plane command answering the same values `METRICS` and `JSON` report as Prometheus text format — membership counts, slow peers, uptime and current watch subscribers as gauges, the lifetime transition totals as counters, the three latency groups as mean/max/samples gauges (0 with no samples, since Prometheus has no null), the detection latency as a real histogram (the same five buckets `METRICS` reports as `hist`, cumulative, with `_sum` and `_count`), one `pulse_member_info` gauge per member labelled by member, state and source, and the peer-file gauges only when the node runs with `--peer-file` — so a monitoring stack can scrape the cluster without parsing the text protocol; the reply still ends with the control plane's `END` trailer, since this is the exposition format, not an HTTP endpoint.~~ Done in 0.35.0.
- ~~Configurable WATCH event-log ring size: a node started with `--event-log-cap N` (1 to 100000, default 128) holds the last N membership events for replay instead of a fixed 128 — the ring is heap-allocated at startup, so a busy cluster can hold more history for reconnecting watchers and a small node can hold less — and the cap is reported on the control plane so an operator can see how far back a replay can reach: `watch_event_log_cap=N` in `METRICS`, `"event_log_cap":N` in the `watch` object in `JSON`, and `pulse_watch_event_log_cap` as a gauge in `PROMETHEUS`; the gap rules are unchanged, a slow consumer still gets `ERR gap` past the ring, and a bad cap is a clean startup error.~~ Done in 0.36.0.
- ~~WATCH backpressure / pause: a slow consumer can stop the flow without closing the connection — `WATCH PAUSE <session>` on a separate connection pauses the stream with that session number (the number `JSON` reports per stream), and `WATCH RESUME <session>` resumes it, replaying what the bounded ring still holds from the last consumed sequence, or ending with `ERR gap` when the ring has scrolled past the resume point; the paused state is visible as `watch_paused=N` in `METRICS`, `"paused":N` in the `watch` object and `"paused":true/false` per stream in `JSON`, and `pulse_watch_paused` as a gauge in `PROMETHEUS`; both commands are idempotent, and a paused stream still sends its heartbeat and ends when its client goes away, so pausing never stalls the node and never grows memory.~~ Done in 0.37.0.
- ~~WATCH event-log persistence across restarts: the node appends each membership event to `<data-dir>/events` as it records it and loads the file back into the ring on startup, so sequence numbers continue across a restart instead of resetting to 1 and a `WATCH FROM <seq>` issued after a restart can still replay the events recorded before it; the file is compacted to the last `--event-log-cap` events on startup and on clean shutdown, a missing file loads zero events, malformed lines are skipped, and a load or append failure never stops the node — it just starts at sequence 1.~~ Done in 0.38.0.
- ~~WATCH state filter: a watcher can subscribe to events by the member state they land on — `WATCH STATE SUSPECT,DEAD` — instead of only by event type or peer id: JOINED, REVIVED and REFUTED land on ALIVE, SUSPECTED on SUSPECT, DEAD on DEAD, and DROPPED lands on no state at all so it never matches a state filter; the snapshot is narrowed by the member's current state too, `STATE` composes with the type/id filters and `FROM` in any order, and a bad state is refused up front with `ERR invalid watch filter unknown member state <name>`.~~ Done in 0.39.0.
- ~~Per-member probe RTT in PROMETHEUS: the last and mean direct-probe round-trip time `JSON` reports as `rtt_ms` / `rtt_mean_ms` ride as `pulse_member_rtt_ms` and `pulse_member_rtt_mean_ms` gauges, one line per member that has answered a probe — self never probes itself and a peer never heard from has no line, a value of 0 is a real sub-millisecond probe rather than a missing one, and a dead member keeps its last RTT — so a scraper can alert on a slow peer without polling `JSON`.~~ Done in 0.40.0.
- ~~Configurable gossip digest size: a node started with `--gossip-digest-size N` (1 to 64, default 16) covers N members per gossip round's digest instead of a fixed 16 — a large cluster trades convergence speed for bandwidth by shrinking it, a small one can grow it to the whole table, the urgent SUSPECT/DEAD leading slots are clamped to the digest (a digest of 1 still leads with the single most urgent entry), the delta-to-SYNC threshold follows the size, and the size is reported on the control plane so an operator can see it without reading the command line: `gossip_digest_size=N` in `METRICS`, `"gossip_digest_size":N` top-level in `JSON`, and `pulse_gossip_digest_size` as a gauge in `PROMETHEUS`; a bad size is a clean startup error.~~ Done in 0.41.0.
- ~~Phi per member in PROMETHEUS: the phi failure-detector value `JSON` reports as `phi` per member rides as a `pulse_member_phi` gauge, one line per member that has a phi — phi mode on, not self, heartbeat history with at least two intervals — two decimals like `JSON`, so a scraper can alert on a rising phi before the threshold suspicion fires; a node without `--phi-accrual` emits no such line, a peer never heard from has none, and a dead member keeps its last-known phi until GC.~~ Done in 0.42.0.
- ~~Phi suspicion threshold in PROMETHEUS: the phi value at which a peer is suspected rides as a `pulse_phi_threshold` gauge — the `--phi-threshold` the node started with, 8.0 by default, two decimals like the phi gauges — so a scraper can alert on a rising phi against the threshold that actually fires the suspicion instead of hard-coding 8.0; it is emitted always, like the other config gauges, whether or not `--phi-accrual` is on.~~ Done in 0.43.0.
- ~~Per-member phi in METRICS: the phi failure-detector value `JSON` reports as `phi` per member and `PROMETHEUS` rides as a `pulse_member_phi` gauge now also rides in the text protocol — one `PHI <id> <value>` line after the `METRICS` line for each member that has a phi, under the same rule as the other two (phi mode on, not self, heartbeat history with at least two intervals), the live phi at reply time, two decimals like `JSON` — so an operator polling the text protocol can watch a peer's phi rise without parsing `JSON` or scraping Prometheus; a node without `--phi-accrual` emits no `PHI` line at all, a peer never heard from has none, and a dead member keeps its last-known phi until GC.~~ Done in 0.44.0.
- ~~Phi suspicion threshold in METRICS: the phi value at which a peer is suspected rides as `phi_threshold=<N.NN>` at the end of the `METRICS` line — the `--phi-threshold` the node started with, 8.0 by default, two decimals like the `pulse_phi_threshold` gauge in `PROMETHEUS` — emitted always, like the other config gauges, whether or not `--phi-accrual` is on, so a text-protocol consumer can judge a rising `PHI` line against the threshold that actually fires the suspicion instead of hard-coding 8.0.~~ Done in 0.45.0.
- ~~Phi suspicion threshold in JSON: the phi value at which a peer is suspected now also rides in `JSON` as a top-level `"phi_threshold":N.NN` number, after `"gossip_digest_size"` — the `--phi-threshold` the node started with, 8.0 by default, two decimals like `METRICS` and the `pulse_phi_threshold` gauge in `PROMETHEUS` — emitted always, like the other config fields, whether or not `--phi-accrual` is on, so a JSON consumer can judge a rising per-member `"phi"` against the threshold that actually fires the suspicion instead of hard-coding 8.0.~~ Done in 0.46.0.
- ~~Phi history in JSON: each member in `JSON` carries a `"phi_history"` — the last 16 phi values sampled for that peer, as `[[age_ms, phi], ...]` pairs oldest first, `age_ms` the ms since the node started — sampled once per probe cycle for ALIVE and SUSPECT peers and frozen when the peer goes DEAD, so an operator can see how a peer's suspicion evolved (near 0 while it answers, climbing past the threshold as it goes quiet) instead of only its live `"phi"`; `null` under the same rule as `"phi"` itself (phi-accrual off, self, or no heartbeat history), `[]` before the first sample, and polling `JSON` never moves the history it reads.~~ Done in 0.47.0.
- ~~Probe RTT histogram: every answered direct probe adds one sample to a global RTT histogram — mean/max/samples plus five buckets (<1, 1–4, 5–9, 10–49, ≥50 ms), a sample exactly at a bound landing in the higher bucket like the detection-latency histogram — exposed as `probe_rtt_ms` at the end of the `METRICS` line, as a `probe_rtt_ms` object in the `JSON` metrics object, and as a real `pulse_probe_rtt_ms` histogram (cumulative buckets, `_sum`, `_count`) with mean/max/samples gauges in `PROMETHEUS`, so the mean RTT cannot hide a slow tail; a probe never answered adds no sample, and the histogram is local measurement, never gossiped or persisted.~~ Done in 0.48.0.
- ~~Probe RTT in phi-accrual mode: the phi-mode probe creates a pending entry marked `rtt_only` — it exists only to match the ACK and measure the round-trip time, never to escalate to an indirect probe or suspect on age — so the per-member `rtt_ms` / `rtt_mean_ms` and the probe-RTT histogram are populated in `--phi-accrual` mode exactly as in the fixed-timeout mode, feeding the same `METRICS` / `JSON` / `PROMETHEUS` sample path; unanswered phi-mode probes leave stale entries that the probe cycle sweeps after twice the ack timeout, so the 32 pending slots never fill, and suspicion still comes from phi alone.~~ Done in 0.49.0.
- ~~Probe-interval jitter: each probe cycle sleeps the adaptive interval times (1 + u) with u uniform in [-j, +j] (`--probe-jitter-frac`, default 0.1, clamped to [0, 0.9], 0 disables it) — an explicit xorshift32 state seeded once per node from time/pid/port, so nodes that start together drift out of lockstep within a few cycles while each node's mean interval stays the base; the jitter applies to the sleep only, so the `ADAPTIVE` log lines and `adaptive_fast_cycles` still see the unjittered interval, the jittered sleep never drops below the 25 ms floor, and failure detection semantics are untouched (suspicion still comes from the fixed ack timeout or from phi alone).~~ Done in 0.50.0.
Done in 0.50.0.
- ~~Phi history in PROMETHEUS: the last 16 sampled phi values `JSON` reports as `"phi_history"` ride as `pulse_member_phi_history_latest` / `pulse_member_phi_history_max` / `pulse_member_phi_history_samples` gauges, one line per member that has a phi — the latest is the most recent probe-cycle sample, the max is over the whole window, and the samples gauge says how many of the 16 slots are filled — under the same rule as the live `pulse_member_phi` gauge (phi mode on, not self, heartbeat history with at least two intervals, and at least one sample taken), so a scraper can alert on a phi that climbed and fell back without polling `JSON`; a dead member keeps its frozen history gauges until GC.~~ Done in 0.51.0.
- ~~Phi history histogram in PROMETHEUS: the same 16 sampled phi values the history gauges summarise ride as a real histogram per member, `pulse_member_phi_history` — cumulative buckets at `le="0.5"`, `"1"`, `"2"`, `"4"`, `"8"` and `"+Inf"`, plus `_sum` and `_count` — under the same rule as the gauges (phi mode on, not self, heartbeat history with at least two intervals, and at least one sample taken), so a scraper can compute quantiles of a peer's phi history instead of trusting the latest and max alone: a peer that sat near 0 with one spike to 7.9 reads differently from one that climbed steadily; the `+Inf` bucket always equals the samples gauge for the same member, a sample exactly at a bound lands in that bucket, and a dead member keeps its frozen histogram until GC.~~ Done in 0.52.0.
- ~~Seed-rejoin count: every re-JOIN the ~5 s seed-rejoin retry sends is counted — one count per re-JOIN, whether the seed was SUSPECT/DEAD in the table or already garbage-collected — as `seed_rejoins` in `METRICS` and in the `JSON` metrics object (right after `joins`) and as `pulse_seed_rejoin_total` in `PROMETHEUS`, so an operator can see the retry firing, and how often, without reading the log; a node whose seeds were up at startup, or with no seeds, reports 0, and the count is local lifetime measurement for this process, never gossiped and reset on restart, like the other transition totals.~~ Done in 0.53.0.
- ~~Per-seed seed-rejoin breakdown: the `seed_rejoins` total is broken down per seed — one entry per seed that has been re-joined, in first-rejoin order, the counts always summing to the total — as `seed_rejoins_by_seed=<id>=N,<id>=N` in `METRICS` (right after `seed_rejoins`, `-` when no seed has been re-joined yet), as `"seed_rejoins_by_seed":{"<id>":N}` in the `JSON` metrics object (`{}` when empty), and as one labelled sample per re-joined seed in `PROMETHEUS` — `pulse_seed_rejoin_total{seed="<id>"} N`, a seed never re-joined has no line and a node that re-joined nothing emits the HELP/TYPE pair with no samples — so an operator can see which seed a node keeps rejoining instead of only how often the retry fires; a seed that was never re-joined has no entry anywhere, and the breakdown is local lifetime measurement for this process, never gossiped and reset on restart, like the total.~~ Done in 0.54.0.
- ~~Per-seed last rejoin timestamp: each seed that has been re-joined also carries the wall-clock time of its most recent re-JOIN, as unix milliseconds — `seed_last_rejoin_ms_by_seed=<id>=N,<id>=N` in `METRICS` (right after the breakdown, `-` when no seed has been re-joined yet), `"seed_last_rejoin_ms":{"<id>":N}` in the `JSON` metrics object (`{}` when empty), and one labelled gauge sample per re-joined seed in `PROMETHEUS` — `pulse_seed_last_rejoin_ms{seed="<id>"} N`, a seed never re-joined has no line and a node that re-joined nothing emits the HELP/TYPE pair with no samples — so an operator can tell when each seed was last retried, and whether a climbing count is still firing or stopped when the cluster merged; a seed that was never re-joined has no entry anywhere, never a fabricated zero, entries appear in first-rejoin order like the counts, and a later re-JOIN to the same seed moves only its timestamp; the timestamps are local lifetime measurement for this process, never gossiped and reset on restart, like the counts.~~ Done in 0.55.0.
- ~~Seed-rejoin backoff: a seed that keeps not answering is re-JOINed on a doubling schedule instead of every ~5 s forever — the first retry still fires on the ~5 s tick, then each consecutive unanswered attempt doubles the wait (10 s, 20 s, capped at 30 s, jittered with the probe jitter), so a permanently dead seed is probed less and less often while a seed that comes back is still re-joined within 30 s at worst, and the backoff resets the moment the seed is ALIVE again, so the next outage starts again at the base interval; the current wait rides per seed as `seed_rejoin_backoff_ms_by_seed=<id>=N,<id>=N` in `METRICS` (right after the last-rejoin timestamps, `-` when no seed has been re-joined yet), as `"seed_rejoin_backoff_ms":{"<id>":N}` in the `JSON` metrics object (`{}` when empty), and as one labelled gauge sample per re-joined seed in `PROMETHEUS` — `pulse_seed_rejoin_backoff_ms{seed="<id>"} N`, a seed never re-joined has no line and a node that re-joined nothing emits the HELP/TYPE pair with no samples — 0 while the seed is ALIVE (no backoff pending), the scheduled delay while it is down; a seed that was never re-joined has no entry anywhere, and the backoff state is local lifetime measurement for this process, never gossiped and reset on restart, like the counts.~~ Done in 0.56.0.
- ~~One-retry JOIN send on every one-shot `JOIN`: the 0.56.0 immediate retry on a failed re-JOIN send — the send socket is `connect()`ed to the first seed, so a stale ICMP port-unreachable from a dead seed can fail a send that would have gone out fine a moment later, and the error is consumed by the failed call so the retry succeeds — now covers the startup `JOIN` to each seed and a peer-file reload's `JOIN` to each newly listed peer as well, as one shared `gossip_send_join_retry` instead of three copies of the pattern, so a one-shot merge message is never lost to that stale error (the reload case matters most: with a dead first seed a stale error is pending about half the time, and the rejoin retry that would cover a lost reload `JOIN` can be backed off up to 30 s); a `JOIN` still goes out exactly once on the happy path, and the mechanism is covered by a unit test that reproduces the stale error on a connected socket and checks the plain send fails while the retry delivers exactly one datagram.~~ Done in 0.57.0.
- ~~Suspicion age per member: each member carries how long it has been SUSPECT, in ms — `suspect_ms` in `JSON` (`null` unless the member is SUSPECT), one `SUSPECT <id> <ms>` line per SUSPECT member after the `PHI` lines in `METRICS`, and one `pulse_member_suspect_ms{member="<id>"}` gauge sample per SUSPECT member in `PROMETHEUS` — measured from when the member's current state started on this node (for a suspicion learned from gossip, the time since this node learned of it), so an operator can judge how close a suspicion is to the suspect timeout instead of only learning about it when the member goes DEAD; the age grows while the member sits SUSPECT and disappears the moment it revives or goes DEAD, and ALIVE and DEAD members report `null` / have no line or sample; covered by unit tests for the age helper and an integration test that crashes a peer, checks all three surfaces while it is SUSPECT, and checks they are all clear again once it goes DEAD.~~ Done in 0.58.0.
- ~~Time since last contact per member: each member carries how long since this node last heard from it, in ms — `last_seen_ms` in `JSON` (`null` for self and for a peer never heard from), one `LASTSEEN <id> <ms>` line per member heard from after the `SUSPECT` lines in `METRICS`, and one `pulse_member_last_seen_ms{member="<id>"}` gauge sample per member heard from in `PROMETHEUS` — measured from the member's last direct contact on this node (a probe ACK or a gossip message carrying the member), so an operator can see a peer going quiet before the suspicion even fires, and how long a DEAD member has been silent; a live peer's age stays under a few probe intervals, a dying peer's climbs toward the suspect timeout, and a DEAD member keeps its line and gauge sample until GC, the age growing; covered by unit tests for the age helper and an integration test that checks all three surfaces for a live peer, self, and a never-started peer, and that the age grows while a crashed peer sits SUSPECT.~~ Done in 0.59.0.
- ~~Phi threshold crossing in the event log: a SUSPECTED event this node raises itself in phi-accrual mode carries the phi that crossed the threshold — a trailing ` phi=<value>` on the `WATCH` `EVENT` line and in the persisted `<data-dir>/events` file, so the record of a suspicion says why it fired instead of only that it did — two decimals, the same value the `SUSPECT ... phi=` log line printed; only a real crossing carries a phi, a peer suspected by the no-history guard or the fixed timeout and a suspicion learned from gossip carry none, and every other event writes the plain five fields so existing consumers see byte-identical lines; covered by unit tests for the phi round-trip through save/load and for old-format lines loading with no phi, and an integration test that kills a peer in a phi-mode cluster and checks the `WATCH` SUSPECTED event carries a phi at least the 8.0 threshold, the DEAD event carries none, and the persisted events file carries the same phi.~~ Done in 0.60.0.
- ~~Last-contact age in the event log: every `WATCH` `EVENT` line for a member this node heard from carries a trailing ` last_seen_ms=<ms>` — how long since this node last heard from the member when the event was recorded, the same value `JSON` reports as `last_seen_ms`, frozen at the event instead of recomputed at replay time, so a replayed SUSPECTED event still shows how quiet the peer was when it was suspected and a DEAD event shows a larger age than the SUSPECTED event before it — after the phi field when both are present; self, a member never heard from, and a member already gone from the table carry no field, never a fabricated zero, and the persisted `<data-dir>/events` file carries the same trailing field so the age survives a restart and a replay; covered by unit tests for the age round-trip through save/load (phi + age together, age alone, and old-format lines loading with neither) and an integration test that checks the live `WATCH` SUSPECTED age is at least one ack timeout, the DEAD age is larger, the persisted file carries the same age, and a replay shows the never-started peer's SUSPECTED event with no field.~~ Done in 0.61.0.
- ~~Quiet-peer early warning: an ALIVE peer whose last-contact age rises above a configurable threshold (`--quiet-peer-ms`, 0 = disabled) is flagged `"quiet":true` per member in `JSON` with a `quiet_peers` count in `METRICS` and `JSON` and a `pulse_quiet_peers` gauge in `PROMETHEUS`, and the node logs a `QUIET` line once per quiet episode (re-armed when the peer is heard from again — since 0.72.0 with a `QUIETOK` line and event announcing the recovery — so a re-crossing warns again) and records a `QUIET` event on the `WATCH` stream — a new event type, landing on ALIVE for the state filter and subscribable by name, carrying the age as a trailing ` last_seen_ms=<ms>` and persisted in `<data-dir>/events` like every other event — so a peer going quiet is visible before the suspicion even fires, instead of only when it is suspected; the flag clears the moment the peer is suspected, a peer never heard from has no age and is never quiet, and self is never counted (its age would be uptime); covered by unit tests for the quiet predicate, the count with self excluded, the re-arm on recovery, and the QUIET round-trip through save/load, and an integration test that crashes a peer with a long ack timeout, checks the `QUIET` log line and event fire exactly once with an age at least the threshold and under the suspicion delay, the `JSON` flag / `METRICS` count / `PROMETHEUS` gauge all read quiet while the peer is still ALIVE and all clear once it is SUSPECT, and the persisted file and a replay carry the same event.~~ Done in 0.62.0.
- ~~Per-member probe RTT in METRICS: the last and mean direct-probe round-trip time `JSON` reports as `rtt_ms` / `rtt_mean_ms` and `PROMETHEUS` as `pulse_member_rtt_ms` / `pulse_member_rtt_mean_ms` now also ride in the text protocol — one `RTT <id> <last_ms> <mean_ms>` line per member that has answered a probe, after the `LASTSEEN` lines in `METRICS` — so an operator polling the text protocol can watch a peer's RTT climb without parsing `JSON` or scraping Prometheus; self and a peer never heard from have no line (rtt_ms is -1 until a probe is answered), a 0 is a real sub-millisecond probe rather than a missing one, and a DEAD member keeps its last RTT until GC, so the line is the last measured RTT, not a live one, for a dead member; covered by unit tests for the exact canned lines (last 3, mean 2; last 0, mean 0) with self and the never-heard-from peer absent, and an integration test that checks the live line's values are non-negative and its mean agrees with `JSON`, that self and a never-started peer have no line, that the line rides after the `LASTSEEN` lines, and that it stays present with the same frozen values while a crashed peer sits SUSPECT.~~ Done in 0.63.0.
- ~~Worst probe RTT per member: the largest single direct-probe round-trip time over all answered probes per peer rides as `rtt_max_ms` in `JSON` (`null` until a probe has been answered, always `null` for self) and as a `pulse_member_rtt_max_ms` gauge in `PROMETHEUS`, one line per member that has answered a probe — self and a peer never heard from have no line, a value of 0 is a real worst case of sub-millisecond probes rather than a missing one, and a DEAD member keeps its worst RTT until GC — so the mean cannot hide one 60 ms probe among sub-millisecond ones; covered by unit tests for the max tracking (only ever grows, never falls on a faster probe, -1 with no samples) and the canned JSON / PROMETHEUS lines (max 7 for the peer with samples 3, 7, 0, 0; max 0 for the sub-millisecond peer; absent for self and the never-heard-from peer), and an integration test that checks the live gauge exists for a probed peer, is absent for self, and stays present while a crashed peer sits DEAD.~~ Done in 0.64.0.
- ~~Worst probe RTT per member in METRICS: the largest single direct-probe round-trip time over all answered probes per peer — the value `JSON` already reports as `rtt_max_ms` and `PROMETHEUS` as `pulse_member_rtt_max_ms` — now also rides in the text protocol, as the fourth field of the `RTT` line (`RTT <id> <last_ms> <mean_ms> <max_ms>`), after the `LASTSEEN` lines in `METRICS`, under the same rule as the last and mean (self and a peer never heard from have no line, a value of 0 is a real worst case of sub-millisecond probes rather than a missing one, and a DEAD member keeps its worst RTT until GC) — so a text-protocol consumer can see the slow tail per peer instead of only the mean; the field is appended after the last and mean, so a consumer reading the first three fields by position still gets the same last and mean, but a strict parser expecting exactly three numbers sees a format change; covered by unit tests for the exact canned lines (last 3, mean 2, max 7; last 0, mean 0, max 0) with self and the never-heard-from peer absent, and an integration test that checks the live line's max is non-negative, at least the last and the mean and at least the `JSON` max read a moment earlier, that it agrees exactly with `JSON` while a crashed peer sits SUSPECT, and that the whole line stays frozen a second apart.~~ Done in 0.65.0.
- ~~Per-member probe counts: each member counts its direct probes — how many this node sent and how many were answered, the probe success rate — as `probes_sent` / `probes_answered` in `JSON` (always numbers, never `null`: 0 sent for self and for a peer never probed, sent climbing with answered 0 for a peer probed but never answered), one `PROBES <id> <sent> <answered>` line per probed member after the `RTT` lines in `METRICS`, and `pulse_member_probes_sent_total` / `pulse_member_probes_answered_total` counters in `PROMETHEUS` (one labelled sample per probed member; self and a peer never probed have none) — so a peer that is probed but never answers is distinguishable from a peer never probed at all, and a peer that answers one probe in ten shows it in the rate even when its mean RTT is fine; sent counts only direct PINGs from the probe cycle (an indirect PING_REQ probe is not counted — its ACK goes to the requester and adds no RTT sample here either), answered increments with the RTT sample so it always equals the sample count, and a DEAD member keeps its counts until GC; covered by unit tests for the counting (sent moves on probe, answered moves with the RTT sample, unknown ids ignored, probed-but-never-answered stays 0 answered) and the exact canned lines (5 sent / 4 answered, 2 / 1, 0 / 0 for self and the never-heard-from peer) on all three surfaces, and an integration test that checks the live line's sent is at least answered and at least 1, that it agrees with `JSON` and the `PROMETHEUS` counters, that self has no line and the never-started peer has sent at least 1 with answered 0, that the lines ride after the `RTT` lines, and that answered stays frozen while a crashed peer sits SUSPECT.~~ Done in 0.66.0.
- ~~Probe counts in the event log: every `WATCH` `EVENT` line for a member this node has probed carries trailing ` probes_sent=<n> probes_answered=<n>` — how many direct probes this node had sent the member and how many were answered when the event was recorded, the same values `JSON` reports as `probes_sent` / `probes_answered` and `METRICS` as a `PROBES` line, frozen at the event instead of recomputed at replay time — after the ` last_seen_ms=<ms>` field when it is present; a SUSPECTED carries sent at least answered with answered at least 1 for a peer that used to answer, a DEAD carries a sent count at least as large with answered frozen, and a SUSPECTED for a peer that never answered carries sent at least 1 with answered 0, while self, a member never probed, and a member already gone from the table carry no fields, never a fabricated zero, and the persisted `<data-dir>/events` file carries the same trailing fields so the counts survive a restart and a replay; covered by unit tests for the counts round-trip through save/load (47 sent / 45 answered on a phi-mode SUSPECTED, no counts on an event recorded without them) and an integration test that checks the live `WATCH` SUSPECTED counts are sane, the DEAD sent grew while answered stayed frozen, the persisted file carries the same counts, a JOINED for a just-added member carries no probe fields, and a replay shows the never-started peer's SUSPECTED with sent at least 1, answered 0, and no last_seen_ms.~~ Done in 0.67.0.
- ~~Low-probe-rate alert: when an ALIVE member's recent probe success rate — answered / sent over its last 20 direct probes — falls below a configurable fraction (`--low-probe-rate-frac`, 0 disables it), the node logs one `LOWRATE <id> rate=0.40 threshold=0.50` line per low-rate episode, records one `LOWRATE` event on the `WATCH` stream (carrying the rate as a trailing ` probe_rate=<value>`, frozen at the crossing, persisted in `<data-dir>/events` and replayable), and reports the peer as `"low_probe_rate":true` with its `"probe_rate"` in `JSON`, a `low_probe_rate_peers` count plus a `LOWRATE <id> <rate>` line in `METRICS`, and a `pulse_low_probe_rate_peers` gauge plus a `pulse_member_probe_rate` gauge in `PROMETHEUS` — so a peer answering one probe in ten is visible while it is still ALIVE, before the suspicion fires; the rate is judged only once at least 5 probes are in the window, the threshold is a strict less-than, only direct probes count, self and a peer never probed are never low, SUSPECT/DEAD peers are not low but keep their last window rate, and the warning re-arms only when the rate recovers to the threshold or above; covered by unit tests for the window (fill, eviction at 20, stale ACKs, threshold edge, SUSPECT/DEAD not low) and the exact canned lines on all three surfaces plus the event round-trip, and an integration test that kills a peer and checks the single log line and event, the flag and rate while ALIVE, the counts and gauges, the clearing on SUSPECT, and the persisted file and replay.~~ Done in 0.68.0.
- ~~Low-probe-rate recovery event: when a flagged member's windowed rate recovers to the threshold or above, record a `RATEOK` event on the `WATCH` stream (and log a `RATEOK` line) so a consumer watching the alert lifecycle sees the recovery too, instead of the flag silently clearing — the mirror of `LOWRATE`, completing the alert lifecycle.~~ Done in 0.69.0.
- ~~Suspicion duration on revival: when a SUSPECT peer comes back ALIVE, the `REVIVED` event carries how long it sat SUSPECT as a trailing ` suspect_ms=<ms>` — the refute latency for this one recovery, frozen at the event — on the `WATCH` `EVENT` line and in the persisted `<data-dir>/events` file, and the `ALIVE` log line carries the same value, so a replayed revival shows how long the false suspicion lasted instead of only that the peer came back; a `REVIVED` for a DEAD peer (a restart) carries none, and for a direct-contact revival the value agrees with the `refute_latency_ms` sample in `METRICS` and `JSON`, since both measure the same window.~~ Done in 0.70.0.
- ~~Quiet-peer recovery event: when a flagged member is heard from again — its last-contact age back at or below `--quiet-peer-ms` — record a `QUIETOK` event on the `WATCH` stream (and log a `QUIETOK` line) so a consumer watching the alert lifecycle sees the recovery too, instead of the flag silently clearing — the mirror of `QUIET`, completing the quiet lifecycle.~~ Done in 0.72.0.
- ~~Slow-peer warning on the WATCH stream: when a peer's mean probe RTT crosses `--slow-peer-rtt-ms`, record a `SLOW` event on the `WATCH` stream (and keep the `SLOW` log line) carrying the mean that crossed as a trailing ` rtt_mean_ms=<ms>`, and when the mean recovers to the threshold or below, record a `SLOWOK` event (and log a `SLOWOK` line) carrying the recovered mean — the mirror of `LOWRATE`/`RATEOK` and `QUIET`/`QUIETOK`, completing the slow-peer alert lifecycle, which was the only alert with no stream presence at all; the events land on ALIVE for the state filter and are subscribable by name, and both are persisted in `<data-dir>/events` like every other event; covered by unit tests for the recovery return (3) from `member_note_rtt`, the `SLOW`/`SLOWOK` round-trip through save/load, and the word parse and ALIVE state, and an integration test with a Python stand-in peer that answers PINGs after a file-controlled delay, checking the `SLOW` log line and event fire exactly once with a mean above the threshold, the `JSON` flag / `METRICS` count / `PROMETHEUS` gauge all read slow while the peer is still ALIVE, the `SLOWOK` line and event fire exactly once with a mean at or below the threshold and no `SUSPECTED` event at all, and the persisted file and a replay carry the same events, with a second episode re-arming both.~~ Done in 0.73.0.
- ~~Per-member probe-rate history in METRICS and PROMETHEUS: the last 16 sampled windowed probe success rates `JSON` reports as `probe_rate_history` now also ride in the text protocol — one `RATEHIST <id> <latest> <min> <samples>` line per member with at least one sample, after the `LOWRATE` lines in `METRICS` — and in `PROMETHEUS` as `pulse_member_probe_rate_history_latest` / `_min` / `_samples` gauges plus a real histogram per member, `pulse_member_probe_rate_history` — cumulative buckets at `le="0.5"`, `"0.75"`, `"0.9"`, `"0.95"`, `"1"` and `"+Inf"`, plus `_sum` and `_count` — the mirror of the phi-history gauges and histogram, but the minimum instead of the maximum, since a probe rate fails downward; the history exists whether phi-accrual is on or not, so there is no phi-mode gate, self has no line or gauge, a peer no probe cycle has sampled yet has none, and a DEAD member keeps its frozen history on all three surfaces until GC; covered by unit tests for the stats (latest/min/count, empty and NULL, the bound edge at exactly 0.75, the wrapped 16-sample ring) and the histogram (cumulative buckets, sum, count), the exact canned lines on the METRICS and PROMETHEUS surfaces, and an integration test that checks the live gauges, histogram and RATEHIST line for a peer, their absence for self, and that all three stay frozen while a killed peer sits DEAD.~~ Done in 0.74.0.
- ~~Flap counter: count how many times each member flips ALIVE -> SUSPECT -> ALIVE (a refuted suspicion) or ALIVE -> SUSPECT -> DEAD (the peer died after being suspected) — the lifetime total as `flap_count` in `JSON` plus `flaps_10m` for the flaps in the last 10 minutes, one `FLAP <id> <count> <recent>` line per member with at least one flap after the `RATEHIST` lines in `METRICS`, and `pulse_member_flap_count_total` / `pulse_member_flaps_10m` in `PROMETHEUS` — so a peer that keeps flapping is visible as a count instead of only in the log; a flap counts the same whether detected locally or learned from gossip, a suspicion alone is not a flap, a direct ALIVE -> DEAD is not one, and a member that arrives SUSPECT from gossip and is then reported ALIVE is not one either, since the cycle has to start on this node; the 10-minute count reads off a ring of the last 16 flap times, so it saturates at 16 while the lifetime count keeps growing, and a DEAD member keeps its count until GC; covered by unit tests for the counting (local and gossip-learned cycles, direct ALIVE -> DEAD, restart, window edges, ring saturation) and the exact canned lines on all three surfaces, and an integration test that kills a peer twice and checks the count climbs on all three surfaces and agrees across them, with self always at 0.~~ Done in 0.75.0.
- ~~Flap-rate alert: when an ALIVE member's completed flap cycles in the last 10 minutes reach a configurable threshold (`--flap-rate-threshold`, 0 disables it), the node logs one `FLAPRATE <id> flaps=<n> threshold=<t>` line per flap-rate episode, records one `FLAPRATE` event on the `WATCH` stream (carrying the count as a trailing ` flaps_10m=<n>`, frozen at the crossing, persisted in `<data-dir>/events` and replayable), and reports the peer as `"flap_rate":true` in `JSON` with a `flap_rate_peers` count plus a `FLAPRATE <id> <flaps>` line in `METRICS` and a `pulse_flap_rate_peers` gauge in `PROMETHEUS` — so a peer dying and coming back over and over is visible while it is still ALIVE, before the next suspicion fires; when the count falls back below the threshold as flaps age out of the window, the node logs one `FLAPOK <id> flaps=<n> threshold=<t>` line and records one `FLAPOK` event carrying the fallen count, so the recovery is visible too instead of the flag silently clearing; the threshold is a count judged at or above, capped at 16 since the ring saturates there, only ALIVE peers count, self and a peer never flapped are never flap-rate, SUSPECT/DEAD peers are not flap-rate but keep their count, and the warning re-arms only when the count recovers below the threshold; covered by unit tests for the predicate (threshold edge, disabled, SUSPECT/DEAD not flap-rate, window ageing, table count excluding self) and an integration test that kills a peer until the FLAPRATE fires and checks the single log line and event, the flag and count while ALIVE, the counts and gauges, and the persisted file and replay — the FLAPOK recovery is not covered end to end, since it fires only when flaps age out of the 10-minute window.~~ Done in 0.76.0.
- ~~Fix the event-log-cap GAP test race: `tests/test_watch_event_log_cap.sh` killed node 2 twice with a plain SIGTERM and assumed six events (JOINED, SUSPECTED + DEAD, REVIVED, SUSPECTED + DEAD), but a graceful kill sends a LEAVE announcement so node 1 marks the peer DEAD at once with no SUSPECTED first, and a peer-file seed gets no JOINED at all — so the test deterministically recorded only DEAD, REVIVED, DEAD, three events that never evict the 4-event ring, and passed only when a slow restart transiently added a SUSPECTED + REVIVED pair. The kills are now SIGKILL, an unclean death, so the probe timeout suspects the peer and the suspect timeout declares it dead — one SUSPECTED + DEAD per kill, five events at least, and the GAP fires every run. The same change fixes a `wait_count` bug in that test: `grep -c` prints 0 but exits 1 on no match, so `|| echo 0` appended a second 0 and broke the count test until the first match arrived.~~ Done in 0.77.0.
- ~~FLAPOK end-to-end coverage: the flap-rate recovery was the one alert lifecycle with no live test — the `FLAPOK` fires only when flaps age out of the 10-minute window, which no short test can wait for, so `tests/test_flaprate.sh` covered the `FLAPRATE` side only and the predicate's ageing was covered at the unit level. A new `tests/test_flapok.sh` now waits the real 10 minutes: it drives a peer through kill/restart cycles until the `FLAPRATE` fires, then waits for the `FLAPOK` log line, the `WATCH` event with the fallen count frozen as `flaps_10m`, the flag clearing in `JSON`/`METRICS`/`PROMETHEUS` while the peer is still ALIVE, and the persisted events file and replay carrying the same line — about 11 minutes a run, the price of testing the real window instead of a shortened one. A pre-existing load-sensitive flake was found while verifying this: `tests/test_control.sh` assumes loopback probe RTTs stay at 0–1 ms for its `--slow-peer-rtt-ms 1` check, but under the load of a full `make test` run the mean hit 2 ms (max 11 ms) and the check failed once, then passed 3/3 on retry — the node behaved correctly, the test's assumption broke. The same verification caught a second load race in `tests/test_flaprate.sh`: its after-one-crash check read the flap count the moment the peer came back ALIVE, but a slow restart keeps landing genuine refuted-suspicion flaps for a second or two after that, so the `FLAPRATE` could fire between the check's reads and fail it even though the warning behaved correctly — it tripped twice in full runs and three times standalone under load, then passed when the machine went quiet. The check now waits for the count to settle (unchanged across a 1 s gap) and judges the warning against the settled count: below the threshold it must not have fired, at or above it must have fired exactly once. A second check in `tests/test_last_seen_watch.sh` was over-specific in the other direction: it demanded the replayed SUSPECTED for a never-started peer carry `probes_sent`/`probes_answered`, but a suspicion learned from gossip — the other node suspecting the never-started peer first — carries no probe fields at all, since this node never probed the peer itself, which is exactly what the probe-counts feature documents ("a member never probed carries no fields"). The check now accepts the SUSPECTED with or without probe counts and asserts only the missing `last_seen_ms`. The same verification caught the mirror image in `tests/test_probe_counts_watch.sh`: its replay check demanded the never-started peer's SUSPECTED carry probe counts, but a gossip-learned suspicion carries none — the same rule, the same race, the opposite over-assertion. That check now asserts the missing `last_seen_ms` in both cases and the counts (sent at least 1, answered 0) only when they are present, and the "Probe counts in the event log" section now says the sent-at-least-1 case is when this node probed the peer itself. Verifying the new test caught one more wrong assumption in the test itself: it asserted the `FLAPOK` always carries flaps=2, but two flaps can age out in one probe cycle when they completed within ~100 ms of each other — the first full run fired the `FLAPOK` with flaps=1 — so the test now reads the fallen count off the log line and checks the event, the persisted file and the replay carry that same value.~~ Done in 0.78.0.
- ~~FLAP event on the WATCH stream: a member completing one flap cycle — ALIVE -> SUSPECT -> ALIVE or ALIVE -> SUSPECT -> DEAD — records one FLAP event on the WATCH stream right after the REVIVED or DEAD event for the same transition, carrying the lifetime flap count frozen as flap_count and the recent count frozen as flaps_10m, so a consumer watching the stream sees each flap as it happens instead of only polling the counts — the event is persisted in <data-dir>/events and replayable like every other event, subscribable by name (WATCH FLAP), and lands on no state for the state filter, since a flap ending ALIVE lands on ALIVE and one ending DEAD lands on DEAD, so the state filter sees the outcome through the REVIVED or DEAD that rides just before it. Covered by unit tests for the word parse, the no-state result, and the counts round-tripping through save/load, and by tests/test_flap_event.sh, which drives a peer through a revival-completing flap and a death-completing flap and checks the stream carries exactly one FLAP per flap with the counts climbing in order, the persisted file and a replay carrying the same lines, and a WATCH FLAP stream carrying only FLAP events. Updating the persist test was part of the change: it counted exactly 3 events in <data-dir>/events, but node 3's death completes a flap, so the file now holds 4 — JOINED, SUSPECTED, DEAD, FLAP — and the test now expects 4 and checks the FLAP line and its replay too.~~ Done in 0.79.0.
- ~~Gossip traffic counters: count every gossip-protocol message exchanged with each member, by kind — PING, ACK, PING_REQ, JOIN, GOSSIP, SYNC — sent and received separately, as a `traffic` object per member in `JSON`, one `TRAFFIC <id> sent=... recv=...` line per member with any traffic after the `FLAPRATE` lines in `METRICS`, and `pulse_member_traffic_sent_total` / `pulse_member_traffic_recv_total` counters labelled by member and kind in `PROMETHEUS` — so an operator can see the traffic mix with a peer and whether a quiet peer is dead or just untalked-to; sent counts on the attempt like `probes_sent`, received counts only messages that passed the secret gate and parsed, all six kinds ride on every line and object even at 0 so the schema is fixed, self carries only join/sync when it lists itself as a seed, a peer never heard from still has a line with sent climbing and every received count 0, and a DEAD member keeps its counts until GC; covered by unit tests for the counting (every kind in both directions, unknown ids and kinds ignored, totals, kind names, no table-version bump) and an integration test that drives two nodes plus a never-started peer and checks the counts climb and agree across all three surfaces, with self's ping/ack/gossip at 0.~~ Done in 0.80.0.
- ~~Per-member detection latency: split the global detection latencies per peer — the last, mean and worst locally measured last-direct-contact -> SUSPECT latency and SUSPECT -> DEAD duration, with how many samples each mean is over — as `detect_ms` / `detect_mean_ms` / `detect_max_ms` / `detect_samples` and `suspect_dead_ms` / `suspect_dead_mean_ms` / `suspect_dead_max_ms` / `suspect_dead_samples` per member in `JSON`, one `DETECT <id> <last> <mean> <max> <samples>` line per member with at least one locally measured suspicion and one `SUSPECTDEAD <id> <last> <mean> <max> <samples>` line per member with at least one locally swept death after the `TRAFFIC` lines in `METRICS`, and `pulse_member_detect_ms` / `_mean_ms` / `_max_ms` / `_samples` and `pulse_member_suspect_dead_ms` / `_mean_ms` / `_max_ms` / `_samples` gauges in `PROMETHEUS` — so an operator can see which peer is slow to detect instead of only the node-wide mean; a peer never heard from before it was suspected has no detect sample, never a fabricated value, even though the global latency counts that case — but it can still carry a suspect-dead sample, since the sweep measures from when this node marked it SUSPECT; a suspicion or death learned from gossip directly adds no sample to either half, like the global latencies; self has no line or series, and a DEAD member keeps its values until GC; covered by unit tests for the recording (last/mean/max/samples, the max never falling on a faster sample, negative samples and unknown ids ignored, no table-version bump) and the exact canned lines on all three surfaces, and an integration test that starts one node alone so it detects a never-started peer locally — no DETECT line for it, a SUSPECTDEAD line that agrees across all three surfaces — then kills a second node and checks the DETECT line (last/mean/max 50–5000 ms, 1 sample) and the SUSPECTDEAD line (250–5000 ms, 1 sample) agree exactly across all three surfaces with the DETECT values frozen once the peer is DEAD.~~ Done in 0.81.0.
- ~~PROMETHEUS reply grows with the table: the exposition reply is built in a heap buffer that doubles until each piece fits instead of a fixed 64 KB static buffer — the old buffer overflowed at 64 fully-instrumented members (every per-member family emitting every line is over 200 KB) and the handler then sent nothing at all, not even END, because a truncated piece failed and the handler bailed — so a scraper polling a full cluster got silence instead of metrics; the buffer starts at 8 KB and doubles, and a failed allocation is the only way the reply is now dropped; covered by a unit test that serves PROMETHEUS for a canned 64-member table with every peer fully instrumented and checks the reply is longer than 64 KB, the 64th member renders in every per-member family, all 63 peers carry a detect gauge, and the reply still ends with END.~~ Done in 0.82.0.
- ~~Per-member probe-RTT histogram: the answered direct probes per peer ride as a real histogram per member in `PROMETHEUS` — `pulse_member_probe_rtt_ms`, cumulative buckets at le 1, 5, 10, 50 and +Inf, plus `_sum` and `_count`, the same five buckets as the global `pulse_probe_rtt_ms` histogram — so a scraper can compute quantiles of a peer's RTTs instead of trusting its mean and max alone: a peer that usually answers in under a millisecond with one 60 ms probe reads differently from one that sits at 10 ms all the time; one histogram per member that has answered a probe, under the same rule as the last/mean/max gauges — self and a peer never heard from have no series, a value of 0 is a real sub-millisecond probe rather than a missing one, and a DEAD member keeps its frozen histogram until GC — and the `+Inf` bucket always equals the `_count` and the `probes_answered` counter for the same member; covered by unit tests for the bucketing (bound edges, cumulative counts, sum, count, NULL member, no table-version bump) and the exact canned lines on the PROMETHEUS surface, and an integration test that checks the live histogram is cumulative, the `+Inf` bucket equals the `_count` and is at least the `probes_answered` JSON reported a moment earlier, the ≤1 ms bucket holds samples on loopback, and self and a never-started peer have no histogram.~~ Done in 0.83.0.
- ~~Per-member probe-RTT histogram in JSON: the raw bucket counts behind the `pulse_member_probe_rtt_ms` histogram ride as `rtt_hist` on each member in `JSON` — `[a,b,c,d,e]` over the same five buckets as the global `probe_rtt_ms` hist (<1, 1–4, 5–9, 10–49, ≥50 ms), raw counts like that hist rather than cumulative like PROMETHEUS — so a JSON consumer can see the tail per peer without scraping Prometheus: a peer that usually answers in under a millisecond with one 60 ms probe reads differently from one that sits at 10 ms all the time; `null` until a probe has been answered, under the same rule as `rtt_ms` / `rtt_mean_ms` / `rtt_max_ms` — self and a peer never heard from carry `null`, a value of 0 in a bucket is a real count of sub-millisecond probes rather than a missing one, and a DEAD member keeps its frozen histogram until GC — and the five buckets always sum to the `probes_answered` count for the same member; covered by unit tests for the exact canned lines in JSON (17901 `[2,1,1,0,0]`, 17903 `[1,0,0,0,0]`, 17902 `null`) and an integration test that checks the live array sums to at least the `probes_answered` JSON reported a moment earlier, the ≤1 ms bucket holds samples on loopback, and self and a never-started peer carry `null`.~~ Done in 0.84.0.
- ~~Per-member probe-RTT histogram in METRICS: the raw bucket counts behind the `pulse_member_probe_rtt_ms` histogram ride as one `RTTHIST <id> [a,b,c,d,e]` line per member that has answered a probe in `METRICS` — `[a,b,c,d,e]` over the same five buckets as the global `probe_rtt_ms` hist (<1, 1–4, 5–9, 10–49, ≥50 ms), raw counts like that hist and like `JSON`'s `rtt_hist` rather than cumulative like PROMETHEUS — so a text-protocol consumer can see the tail per peer without parsing JSON or scraping Prometheus: a peer that usually answers in under a millisecond with one 60 ms probe reads differently from one that sits at 10 ms all the time; `null` until a probe has been answered, under the same rule as the `RTT` line — self and a peer never heard from have no line, a value of 0 in a bucket is a real count of sub-millisecond probes rather than a missing one, and a DEAD member keeps its frozen histogram until GC — and the five buckets always sum to the `probes_answered` count for the same member; covered by unit tests for the exact canned lines in METRICS (17901 `[2,1,1,0,0]`, 17903 `[1,0,0,0,0]`, 17902 absent) and an integration test that checks the live array sums to at least the `probes_answered` JSON reported a moment earlier, the ≤1 ms bucket holds samples on loopback, and self and a never-started peer have no line.~~ Done in 0.85.0.
- ~~Per-member phi history in METRICS: the last 16 sampled phi values `JSON` reports as `phi_history` ride as one `PHIHIST <id> <latest> <max> <samples>` line per member with at least one sample in `METRICS` — the latest probe-cycle sample, the maximum over the window, and how many of the 16 slots are filled, two decimals like `JSON` and `PROMETHEUS` — after the `PHI` lines, under the same rule as the `PROMETHEUS` history gauges (phi mode on, not self, heartbeat history with at least two intervals, and at least one sample taken), so a text-protocol consumer can see how far a peer's phi climbed instead of only its live value: a peer that climbed to 7.9 and fell back reads differently from one that never climbed at all; a node without `--phi-accrual` emits no line, a peer never heard from has none, and a DEAD member keeps its frozen history until GC — and the latest and max agree with the last entry and the maximum of `JSON`'s `phi_history` for the same member; covered by unit tests for the exact canned line in METRICS (17901 `0.80 0.80 3`, self, 17903 and 17902 absent, none with phi mode off) and an integration test that checks the live line's samples, latest/max range and agreement with `JSON`, that it rides after the `PHI` line, that it stays present and frozen while a crashed peer sits DEAD (max never regressing, the whole line identical a second apart), and that self and a node without `--phi-accrual` have no line.~~ Done in 0.86.0.
- ~~Traffic totals in the event log: every `WATCH` `EVENT` line for a member this node has exchanged gossip traffic with carries trailing ` traffic_sent=<n> traffic_recv=<n>` — how many gossip-protocol messages this node had sent the member and how many it had received from it, all kinds summed, when the event was recorded, the totals behind the per-kind counts `JSON` reports as the `traffic` object and `METRICS` as a `TRAFFIC` line, frozen at the event instead of recomputed at replay time — after the ` flap_count=<n>` field when it is present; a SUSPECTED carries sent and received at least 1 for a peer that used to answer, a DEAD carries a sent total at least as large with received frozen, and a SUSPECTED for a peer that never answered carries sent at least 1 with received 0, while self, a member never exchanged with, and a member already gone from the table carry no fields, never a fabricated zero, and the persisted `<data-dir>/events` file carries the same trailing fields so the totals survive a restart and a replay; totals only, not the per-kind breakdown, which stays live in `METRICS` / `JSON` / `PROMETHEUS`; covered by unit tests for the totals round-trip through save/load (120 sent / 118 received on a FLAP event, no totals on a pre-0.87.0 line) and an integration test that checks the live `WATCH` SUSPECTED totals are sane, the DEAD sent grew while received stayed frozen, the persisted file carries the same totals, and a replay shows the never-started peer's SUSPECTED with sent at least 1, received 0; adding the trailing fields also meant widening the `$`-anchored EVENT-line regexes in 14 existing test files to tolerate the optional new fields, since every event line now carries them.~~ Done in 0.87.0.
- ~~RTT histogram buckets and probe-rate history in the event log: every `WATCH` `EVENT` line for a member this node has probed carries trailing ` rtt_hist=[a,b,c,d,e]` — the five raw per-member probe RTT bucket counts when the event was recorded, the same buckets `JSON` reports as `rtt_hist` and `METRICS` as an `RTTHIST` line — and trailing ` probe_rate_hist=<latest> <min> <samples>` — the latest, minimum and sample count of the member's sampled windowed probe success rates, the same summary `METRICS` reports as a `RATEHIST` line — both frozen at the event instead of recomputed at replay time, after the ` traffic_sent=<n> traffic_recv=<n>` fields when they are present; a SUSPECTED carries buckets summing to its `probes_answered` and a sane rate summary, a DEAD carries the same bucket sum with the rate summary sampled on, and a SUSPECTED for a peer that never answered carries no `rtt_hist` but a `probe_rate_hist` of `0.00 0.00` with its sample count, while self, a member never probed, and a member already gone from the table carry no fields, never a fabricated zero, and the persisted `<data-dir>/events` file carries the same trailing fields so the values survive a restart and a replay; the full 16-sample rate history stays live in `JSON` — the event log freezes only the summary — and the minimum is over a sliding 16-sample window, so it can rise again as old low samples age out; covered by unit tests for the buckets and summary round-trip through save/load (buckets [60,5,2,1,0] summing to 68 answered, latest 0.96 / min 0.80 / 6 samples on a FLAP event, no fields on a pre-0.88.0 line) and an integration test that checks the live `WATCH` SUSPECTED buckets sum to `probes_answered`, the DEAD bucket sum is frozen, the rate summary samples on, the persisted file carries the same values, and a replay shows the never-started peer's SUSPECTED with no `rtt_hist` but a zero rate summary; adding the trailing fields also meant widening the `$`-anchored EVENT-line regexes in 18 existing test files to tolerate the optional new fields, since every event line now carries them.~~ Done in 0.88.0.
- ~~Gossip-stall alert: when an ALIVE member's last-gossip age — how long since this node last received a GOSSIP, SYNC or JOIN datagram from it — rises above a configurable threshold (`--gossip-stall-ms`, 0 disables it), the node logs one `STALL <id> age=<n>ms threshold=<t>ms` line per stall episode, records one `STALL` event on the `WATCH` stream (carrying the age as a trailing ` last_gossip_ms=<ms>`, frozen at the crossing, persisted in `<data-dir>/events` and replayable), and reports the peer as `"gossip_stall":true` in `JSON` with a `gossip_stall_peers` count in `METRICS` and `JSON` and a `pulse_gossip_stall_peers` gauge in `PROMETHEUS` — so a peer that answers probes but stopped gossiping is visible while it is still ALIVE, instead of only when it is suspected (which never happens for a peer that keeps answering); each member also carries `"last_gossip_ms"` in `JSON` (how long since gossip arrived from it, `null` for self and for a peer never heard gossiping from), and when gossip from the peer arrives again the node logs one `STALLOK <id> age=<n>ms threshold=<t>ms` line and records one `STALLOK` event carrying the age when gossip resumed, so the recovery is visible too instead of the flag silently clearing; the threshold is a strict greater-than, only ALIVE peers count, self and a peer never heard gossiping from are never stalled, SUSPECT/DEAD peers are not stalled but keep their age, and the warning re-arms only when gossip arrives again; the STALL event carries the new field only on STALL/STALLOK lines, so no existing event-line regex needed widening; covered by unit tests for the predicate (threshold edge, disabled, never gossiped, SUSPECT/DEAD not stalled, direct contact not clearing the age, the count excluding self) and the `STALL`/`STALLOK` word parse and ALIVE state and the age round-trip through save/load, and an integration test that drives a Python stand-in peer through a quiet-then-gossiping cycle twice and checks the single log line and event, the flag and age while ALIVE, the counts and gauges, the clearing on recovery, and the persisted file and replay.~~ Done in 0.89.0.
- ~~Time since last gossip per member: the age `JSON` already reports as `last_gossip_ms` (0.89.0) now also rides in the text protocol — one `LASTGOSSIP <id> <ms>` line per member heard gossiping from in `METRICS`, after the `LASTSEEN` lines — and in `PROMETHEUS` as a `pulse_member_last_gossip_ms` gauge sample per member heard gossiping from, under the same rule as the last-seen line and gauge — self and a peer never heard gossiping from have no line or sample, a value of 0 is never fabricated, and a DEAD member keeps its line and gauge sample until GC, the age growing — so a text-protocol consumer or a scraper can see a peer that stopped gossiping while it still answers probes, before the STALL warning fires, instead of only the `gossip_stall_peers` count; covered by unit tests for the exact canned lines in `METRICS` and `PROMETHEUS` (the two heard-gossiping-from peers, self and the never-heard-gossiping-from peer absent, and the 64th member rendering in the growth test) and an integration test that checks all three surfaces for a live peer, self, and a never-started peer, that the `LASTGOSSIP` lines ride after the `LASTSEEN` lines and before the `RTT` lines, and that the age grows while a crashed peer sits SUSPECT.~~ Done in 0.90.0.
- ~~Last-gossip age in the event log: the age `JSON` already reports as `last_gossip_ms` (0.89.0) and `METRICS` / `PROMETHEUS` already carry per member (0.90.0) is now also frozen onto every `WATCH` `EVENT` line — a trailing ` last_gossip_ms=<ms>` after the ` probe_rate_hist` field when it is present — and into the persisted `<data-dir>/events` file, for every event whose member was heard gossiping from, not just a `STALL` or `STALLOK` event — so a replayed `SUSPECTED` still shows how gossip-quiet the peer was when it was suspected and a `DEAD` shows a larger age than the `SUSPECTED` before it; self, a member never heard gossiping from, and a member already gone from the table carry no field, never a fabricated zero, and old-format lines without the field still load with no age; adding the trailing field to every event line meant widening the `$`-anchored `EVENT`-line regexes in the shell tests to tolerate the optional new field, as in 0.88.0; covered by unit tests for the age round-trip on a `FLAP` event through save/load and for old-format lines loading with no age, and an integration test that checks the live `WATCH` `SUSPECTED` carries a frozen age, the persisted file and a `WATCH FROM 0` replay carry the same event with the same frozen age, no line for self carries a field, and the never-started peer's `DEAD` carries none.~~ Done in 0.91.0.
- ~~Probe RTT in the event log: the last, mean and worst probe RTT `JSON` already reports as `rtt_ms` / `rtt_mean_ms` / `rtt_max_ms` (0.21.0/0.63.0/0.65.0) are now also frozen onto every `WATCH` `EVENT` line — trailing ` rtt_ms=<ms> rtt_max_ms=<ms>` after the ` last_gossip_ms` field when it is present, and ` rtt_mean_ms=<ms>` in its long-standing place after the suspicion duration — and into the persisted `<data-dir>/events` file, for every event whose member answered a probe, not just a `SLOW` or `SLOWOK` event for the mean — so a replayed `SUSPECTED` still shows how slow the peer's last answer was and the worst probe it ever answered before it went quiet, the one slow probe the mean hides, and a `DEAD` shows the same three values frozen at the death; self, a member that never answered a probe, and a member already gone from the table carry none of the three, never a fabricated zero, and old-format lines without the fields still load with no RTTs; adding the trailing fields to every event line meant widening the `$`-anchored `EVENT`-line regexes in the shell tests to tolerate the optional new pair, as in 0.88.0 and 0.91.0; covered by unit tests for the three values round-tripping on a `FLAP` event (last 1 ms, mean 0 ms, worst 4 ms) through save/load and for old-format lines loading with no RTTs, and an integration test that checks the live `WATCH` `SUSPECTED` carries sane values, the `DEAD` carries the same three values frozen, the persisted file and a `WATCH FROM 0` replay carry the same values, no line for self carries a field, and the never-started peer's `SUSPECTED` carries none; the WATCH line buffer grew from 256 to 1024 bytes with it, and the persisted-log read buffer from 512 to 1024, since the longest line — a FLAP with every field frozen — runs past 256 now and the old buffer silently truncated it mid-field and swallowed the newline, caught by `tests/test_watch.sh`.~~ Done in 0.92.0.
- ~~Flap counts in the event log: the lifetime and recent flap counts `JSON` already reports as `flap_count` / `flaps_10m` (0.75.0) are now also frozen onto every `WATCH` `EVENT` line — trailing ` flaps_10m=<n> flap_count=<n>` after the ` rtt_mean_ms` field when it is present — and into the persisted `<data-dir>/events` file, for every event whose member has flapped at least once, not just a `FLAPRATE` or `FLAPOK` event for the recent count or a `FLAP` event for the lifetime count — so a replayed `SUSPECTED` still shows how often the peer had flapped before it went quiet, a `DEAD` shows which flap the death completed, and a `REVIVED` shows which flap the revival completed; self, a member that never flapped, and a member already gone from the table carry no fields, never a fabricated zero, and old-format lines without the fields still load with neither count; adding the trailing fields to every event line meant widening the `$`-anchored `EVENT`-line regexes in the shell tests to tolerate the optional new pair, as in 0.88.0, 0.91.0 and 0.92.0, and the `FLAPRATE`/`FLAPOK` regexes to tolerate the lifetime count now riding next to the recent one; covered by unit tests for a `FLAPRATE` line round-tripping with both counts through save/load, and an integration test that drives a peer through a revival-completing flap and a death-completing flap and checks the first `SUSPECTED` carries no fields, the `REVIVED` and the second `SUSPECTED` carry the settled counts frozen, the `DEAD` carries the counts one higher, and the persisted file and a `WATCH FROM 0` replay carry the same `DEAD` line.~~ Done in 0.93.0.
- ~~Detection latency in the event log: the last detection latency and the last suspect-to-dead duration `JSON` already reports as `detect_ms` / `suspect_dead_ms` (0.81.0) are now also frozen onto every `WATCH` `EVENT` line — trailing ` detect_ms=<ms> suspect_dead_ms=<ms>` after the ` rtt_max_ms` field when it is present — and into the persisted `<data-dir>/events` file, for every event whose member this node has locally measured, so a replayed `SUSPECTED` still shows how long the peer had been quiet before this suspicion fired, and a `DEAD` shows how long the suspicion lasted before the death; the two fields are independent, so a peer suspected but not yet swept dead carries a `detect_ms` and no `suspect_dead_ms`, and a suspicion or death learned from gossip directly adds no sample to either, like the global latencies; self, a member never suspected by this node, and a member already gone from the table carry no fields, never a fabricated zero, and old-format lines without the fields still load with neither value; adding the trailing fields to every event line meant widening the `$`-anchored `EVENT`-line regexes in the shell tests to tolerate the optional new pair, as in 0.88.0, 0.91.0, 0.92.0 and 0.93.0; covered by unit tests for a `FLAP` line round-tripping with both latencies through save/load, and an integration test that kills a peer and checks the `SUSPECTED` carries the frozen `detect_ms` agreeing with `JSON` and no `suspect_dead_ms`, the `DEAD` carries the same frozen `detect_ms` and the frozen `suspect_dead_ms` agreeing with `JSON`, and the persisted file and a `WATCH FROM 0` replay carry the same `DEAD` line.~~ Done in 0.94.0.
- ~~Phi history in the event log: the latest and maximum sampled phi and the sample count `METRICS` already reports as a `PHIHIST` line (0.86.0) and `JSON` already reports as the `phi_history` list (0.47.0) are now also frozen onto every `WATCH` `EVENT` line — trailing ` phi_hist=<latest> <max> <samples>` after the ` suspect_dead_ms` field when it is present — and into the persisted `<data-dir>/events` file, for every event whose member has a sampled phi history, so a replayed `SUSPECTED` still shows how far the peer's phi had climbed before the suspicion fired and a `DEAD` shows the same summary frozen at the death; the gate is the same as the `PHIHIST` line's — phi-accrual mode on, heartbeat history with at least `PULSE_PHI_MIN_SAMPLES` intervals, at least one sample taken — so a node without `--phi-accrual` carries no field, and a member with fewer than `PULSE_PHI_MIN_SAMPLES` heartbeat intervals carries none either, never a fabricated zero; self and a member already gone from the table carry no field, and old-format lines without the field still load with no summary; adding the trailing field to every event line meant widening the `$`-anchored `EVENT`-line regexes in `tests/test_phi_watch.sh` to tolerate the optional new triple, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0 and 0.94.0; covered by unit tests for the summary round-tripping on a `FLAP` event (latest 7.42, maximum 8.10, 9 samples) through save/load and for old-format lines loading with no summary, and an integration test that kills a peer in phi-accrual mode and checks no event carries the field before the crash though `JSON` already reports a `phi_history`, the `SUSPECTED` carries the frozen summary with a maximum at least the 8.0 threshold and at least the crossing phi on the same line, the `DEAD` carries the frozen summary with the maximum still at least the threshold, and the persisted file and a `WATCH FROM 0` replay carry the same `DEAD` line.~~ Done in 0.95.0.
- ~~Per-kind gossip traffic counts in the event log: the per-kind counts `JSON` already reports as the `traffic` object (0.80.0) and `METRICS` already carries as a `TRAFFIC` line are now also frozen onto every `WATCH` `EVENT` line — trailing ` traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]` after the ` phi_hist` field when it is present, in `PULSE_TRAFFIC_KINDS` order (PING, ACK, PING_REQ, JOIN, GOSSIP, SYNC), so each list sums to the ` traffic_sent` / ` traffic_recv` total on the same line — and into the persisted `<data-dir>/events` file, for every event whose member had exchanged any gossip traffic with this node, under the same gate as the traffic totals, so a replayed `SUSPECTED` still shows which kinds of traffic the pair had exchanged before the peer went quiet and a `DEAD` shows the kinds that kept climbing while the peer sat SUSPECT; self, a member that never exchanged any traffic, and a member already gone from the table carry no fields, never a fabricated zero, and old-format lines without the fields still load with all twelve counts -1; adding the trailing fields to every event line meant widening the `$`-anchored `EVENT`-line regexes in the shell tests to tolerate the optional new pair, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0, 0.94.0 and 0.95.0; covered by unit tests for the counts round-tripping on a `FLAP` event (sent [40,30,2,1,25,22], received [38,28,1,1,24,26]) through save/load and for old-format lines loading with no counts, and an integration test that kills a peer and checks the `SUSPECTED` carries frozen counts summing to its totals with at least one PING sent, the `DEAD` carries frozen counts summing to its totals with the sent PING count at least the `SUSPECTED`'s, and the persisted file and a `WATCH FROM 0` replay carry the same `DEAD` line.~~ Done in 0.96.0.
- ~~Full phi history in the event log: the member's whole 16-sample phi history `JSON` already reports as `phi_history` is now also frozen onto every `WATCH` `EVENT` line — trailing ` phi_hist_list=[[age,phi],[age,phi],...]` after the ` traffic_recv_kinds` field when it is present, the same `[age_ms, phi]` pairs oldest first, ages in ms since the node started — and into the persisted `<data-dir>/events` file, for every event whose member has a sampled phi history, under the same gate as the ` phi_hist` summary, so a replayed `SUSPECTED` still shows how phi climbed sample by sample before the suspicion fired and a `DEAD` shows the climb frozen at the death; the frozen list's length equals the ` phi_hist` sample count on the same line, its last pair's phi equals the ` phi_hist` latest, and its maximum pair equals the ` phi_hist` maximum; self, a member with no sampled history, and a member already gone from the table carry no field, never a fabricated zero, and old-format lines without the field still load with no list; the longest event line now runs past 1024 bytes, so the `WATCH` line buffer and the persisted log's read buffer both grew to 2048; adding the trailing field to every event line meant widening the `$`-anchored `EVENT`-line regexes in `tests/test_phi_watch.sh` and `tests/test_phi_hist_event_log.sh` to tolerate the optional new list, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0, 0.94.0, 0.95.0 and 0.96.0; covered by unit tests for a 9-sample list round-tripping on a `FLAP` event (ages 800-1600 ms, phis 0.10 up to a maximum of 8.10 and latest 7.42, matching its summary) through save/load and for old-format lines loading with no list, and an integration test that kills a peer in phi-accrual mode and checks no event carries the field before the crash though `JSON` already reports a `phi_history`, the `SUSPECTED` carries the frozen list matching its ` phi_hist` summary with a maximum at least the 8.0 threshold and at least the crossing phi on the same line, the `DEAD` carries the frozen list at least as long as the `SUSPECTED`'s with the maximum still at least the threshold, and the persisted file and a `WATCH FROM 0` replay carry the same `DEAD` line with the same list.~~ Done in 0.97.0.
- ~~Detection-latency aggregates in the event log: the mean and worst locally measured detection latency and how many suspicions the mean is over, and the mean and worst locally swept SUSPECT-to-DEAD duration and how many deaths the mean is over, that `JSON` already reports as `detect_mean_ms` / `detect_max_ms` / `detect_samples` and `suspect_dead_mean_ms` / `suspect_dead_max_ms` / `suspect_dead_samples` (0.81.0) and `METRICS` already carries as `DETECT` / `SUSPECTDEAD` lines, are now also frozen onto every `WATCH` `EVENT` line — trailing ` detect_mean_ms=<ms> detect_max_ms=<ms> detect_samples=<n>` after the ` suspect_dead_ms` field when it is present, and trailing ` suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms> suspect_dead_samples=<n>` after the ` detect_samples` field when it is present — and into the persisted `<data-dir>/events` file, for every event whose member this node has locally measured, so a replayed `SUSPECTED` still shows how long detection usually takes for this peer, not only how long this one suspicion took, and a `DEAD` shows how long suspicions usually last for it; the two triples are independent, under the same gates as the last values, so a peer suspected but not yet swept dead carries a detect triple and no suspect-dead triple, and a suspicion or death learned from gossip directly adds no sample to either, like the global latencies; self, a member never suspected or swept dead by this node, and a member already gone from the table carry no fields, never a fabricated zero, and old-format lines without the fields still load with neither triple; adding the trailing fields to every event line meant widening the `$`-anchored `EVENT`-line regexes in the shell tests to tolerate the optional new triples, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0, 0.94.0, 0.95.0, 0.96.0 and 0.97.0; covered by unit tests for a `FLAP` line round-tripping with both triples through save/load (mean 225 ms, worst 300 ms over 2 suspicions; mean 301 ms, worst 302 ms over 2 swept deaths) and for old-format lines loading with neither triple, and an integration test that kills a peer and checks the `SUSPECTED` carries the frozen detect triple agreeing with `JSON` and no suspect-dead triple, the `DEAD` carries the same frozen detect triple and the frozen suspect-dead triple agreeing with `JSON`, and the persisted file and a `WATCH FROM 0` replay carry the same `DEAD` line.~~ Done in 0.98.0.
- ~~Member source and metadata in the event log: where this node learned each member from (`source` — `self`, `seed`, `peer-file` or `discovered`) and the member's annotations (`meta`), that `JSON` already reports as `source` and the `meta` object (0.20.0/0.28.0) and `PEERS` already prints, are now also frozen onto every `WATCH` `EVENT` line — trailing ` source=<word>` after the ` phi_hist_list` field when it is present, and trailing ` meta=<k=v,k=v>` after the ` source` field when it is present — and into the persisted `<data-dir>/events` file, for every event whose member is still in the table when the event is recorded, so a replayed `SUSPECTED` still shows how this node found the peer and what it was tagged with when the suspicion fired, and a `DEAD` shows the same provenance frozen at the death; the two are independent, so a member in the table always carries a source, with or without annotations, while a member already gone from the table carries neither and a member with no annotations carries no `meta` field, never a fabricated empty one, and old-format lines without the fields still load with an empty source and no metadata; adding the trailing fields to every event line meant widening the `$`-anchored `EVENT`-line regexes in the shell tests to tolerate the optional new pair, as in 0.88.0, 0.91.0, 0.92.0, 0.93.0, 0.94.0, 0.95.0, 0.96.0, 0.97.0 and 0.98.0; covered by unit tests for a `FLAP` line round-tripping with a source and two annotations through save/load (learned from a seed, tagged `role=api` and `zone=us-east-1`) and for old-format lines loading with neither, and an integration test that starts three nodes from one peer file — one tagged, one untagged — and checks the `SUSPECTED` and `DEAD` for the tagged peer carry the frozen ` source=peer-file meta=role=api,zone=us-east-1` agreeing with `JSON`, the `SUSPECTED` and `DEAD` for the untagged peer carry the frozen ` source=peer-file` and no `meta` field, and the persisted file and a `WATCH FROM 0` replay carry the same `DEAD` lines.~~ Done in 0.99.0.
- ~~Detection-latency benchmark: the freeze pattern is exhausted — every per-member value worth freezing is already frozen onto the event log — so the next thing is to measure the claim the project makes instead of surfacing one more value: `scripts/bench_detect.sh` starts real clusters of 3, 5 and 9 nodes on loopback with the default timings, SIGKILLs one node, and measures crash to SUSPECT and crash to DEAD as seen by the worst survivor (local detection or gossip-learned, whichever the cluster knew first), exiting non-zero if any survivor misses DEAD within 5 s, with `make bench` as the entry point — and the README's new "Detection-latency benchmark" section records the measured numbers (worst survivor, two runs: 300–487 ms to SUSPECT, 618–692 ms to DEAD, nearly flat in cluster size because both legs are dominated by the fixed timeouts, not by the peer count), so the sub-second detection promise is a measured number instead of a design note; 1.0.0, not 0.100.0, because the roadmap is now complete — every item listed is done — and a benchmark that verifies the project's core promise is the milestone that closes it.~~ Done in 1.0.0.
- ~~Adaptive phi threshold: the freeze pattern is exhausted and the roadmap is closed at 1.0.0, so the next real thing is a new detector capability, not another value frozen onto the event log: `--phi-adaptive` (requires `--phi-accrual`) judges each peer against its own healthy phi envelope — the highest phi it showed while answering, decayed 1% per probe cycle — plus a 2.0 margin, instead of the flat `--phi-threshold` floor, so a jittery peer whose phi routinely peaks past the floor is not false-suspected for routine excursions, while a peer that actually dies is still suspected within a cycle or two (phi is steep in the gap); only samples below the floor count toward the envelope, and a suspicion resets it outright, so the climb toward a suspicion never raises the bar for that suspicion; the effective threshold rides per member as `"phi_threshold_effective"` in `JSON` (`null` when not adapting, and for self), the top-level `"phi_threshold"` stays the configured floor, the `START` line reports `adaptive=on`, and the `SUSPECTED` event carries its phi against the effective threshold that fired it; `--phi-adaptive` without `--phi-accrual` is a clean startup error; measured Dec 4, 2026, loopback: at a 0.3 floor with jittery 250 ms ±90% peers, the plain observer false-suspected its peer 95–150 times in 25 s while the adaptive observer (effective threshold about 2.2) never suspected its peer, and a SIGKILLed peer was still SUSPECTED with a phi and marked DEAD within 10 s; covered by unit tests for the threshold math, envelope learning, decay and reset, and an integration test in `tests/test_phi_adaptive.sh`; 1.1.0, the first minor after 1.0.0 closed the roadmap — a new capability on a closed roadmap, not a patch.~~ Done in 1.1.0.
- ~~Indirect probes prefer live relays: the relay pick for a `PING_REQ` drew two random peers with no regard to state, so in a cluster with several peers already SUSPECT both relay slots could go to peers this node already believes are unresponsive — the indirect leg then contributed nothing except traffic to a peer that was never going to answer, and the target got no chance to refute. The pick now draws ALIVE peers first — up to two distinct ALIVE peers, excluding self and the target, in random order — with a SUSPECT peer filling a slot only when no ALIVE peer can, so a tiny cluster where the only other peer is SUSPECT still sends the indirect probe instead of skipping the leg, and a DEAD peer is never a relay, as before; the relay count never drops, so detection latency is unchanged — the suspicion still fires on the fixed timeout when the indirect leg fails — and a target that is alive but briefly unreachable keeps its chance to refute, now through a peer that answers; covered by unit tests for the pick (`member_pick_relays`: ALIVE first, SUSPECT fallback, DEAD never, self and target excluded, no duplicates) and an integration test in `tests/test_ping_req_relays.sh` that measures, over 5 s with two never-started peers sitting SUSPECT, 54 and 55 `PING_REQ`s to the two ALIVE relays and none to either SUSPECT peer; 1.2.0, the second minor after 1.0.0 closed the roadmap — a protocol improvement, not a patch.~~ Done in 1.2.0.
- ~~Relayed indirect probes expire: taking on a `PING_REQ` as a relay left a pending entry that only an ACK from the target closed — when the target never answered, nothing ever cleared it, so after 32 unanswered relays the table was full and the node silently stopped relaying anything, forever, with no log line and no counter; the probe cycle now sweeps relay entries older than 2 x the ack timeout — the same window the fixed path keeps a pending probe for a late ACK, so an ACK inside it still forwards — and counts each expiry as `indirect_expired` in `METRICS`, `JSON` and `PROMETHEUS`, so a relay that keeps being asked about a dead peer keeps relaying instead of going quiet; the sweep runs in both modes and detection latency is unchanged, since the requester still suspects on its own fixed timeout; covered by unit tests for the counter in `tests/test_metrics.c` and an integration test in `tests/test_indirect_expiry.sh` that measures, with a silent stand-in target that counts PINGs by sender id and never answers, 33 expiries on the relay within seconds of the target going SUSPECT — a full 32-slot table drained — and PINGs from the relay to the target still growing 63 to 110 over the next 3 s; 1.3.0, the third minor after 1.0.0 closed the roadmap — a protocol fix for a silent failure mode, not a patch.~~ Done in 1.3.0.
- ~~Dropped indirect probes: the 1.3.0 sweep keeps the relay table draining, but a `PING_REQ` that arrives while all 32 relay slots are taken still gets no relay at all — the target receives no indirect probe from this node, and the drop was silent, with no log line and no counter, so a relay under more indirect load than its table could drain looked exactly like a relay with nothing to do; the handler now counts each such drop as `indirect_dropped` in `METRICS`, `JSON` and `PROMETHEUS`, so a climbing counter against a flat relay table is the shed-load signal; dropping one sends nothing, suspects nobody and touches no member — it only records that the request had nowhere to go; covered by unit tests for the counter in `tests/test_metrics.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_dropped.sh` that blasts 40 `PING_REQ`s at a lone relay in a few milliseconds — far inside the 200 ms sweep window, so no slot can drain mid-blast — and reads at least 8 drops, the 40 requests minus the 32 slots, with the three surfaces agreeing; 1.4.0, the fourth minor after 1.0.0 closed the roadmap — a missing counter for a silent failure mode, not a patch.~~ Done in 1.4.0.
- ~~Forwarded indirect probes: the 1.3.0 expiry and 1.4.0 drop counters cover the two ways a relayed probe ends badly, but the way it ends well was still silent — a target that answers the relayed PING gets its ACK forwarded back to the requester, the requester learns the target is alive, and nothing anywhere said the indirect leg had done its job, so a relay that kept saving peers from false suspicion looked exactly like one whose targets never answered; the handler now counts each forwarded ACK as `indirect_forwarded` in `METRICS`, `JSON` and `PROMETHEUS`, so a climbing counter against flat `indirect_expired` is the trace that the relay is actually saving peers, and the three counters together account for every relayed probe — forwarded, expired, or dropped; forwarding one closes the pending relay entry and sends the ACK the requester was waiting for, and detection latency is unchanged, since the requester still suspects on its own fixed timeout when the indirect leg fails; covered by unit tests for the counter in `tests/test_metrics.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_forwarded.sh` that sends 5 `PING_REQ`s from a stand-in requester at a lone relay, has the stand-in target answer all 5 PINGs, and reads 5 forwarded ACKs back at the requester with the three surfaces agreeing at 5; 1.5.0, the fifth minor after 1.0.0 closed the roadmap — the missing success counter for the indirect leg, not a patch.~~ Done in 1.5.0.
- ~~Requested indirect probes: the 1.3.0, 1.4.0 and 1.5.0 counters all count the relay side of the indirect leg — what other nodes asked this node to relay — but the requester side was still silent, so a node whose direct probes kept going unanswered escalated to PING_REQs and nothing anywhere said how often it had to; the probe cycle now counts each PING_REQ it sends as a requester as `indirect_requested` in `METRICS`, `JSON` and `PROMETHEUS`, one count per PING_REQ datagram, so one escalation to two relays counts two, and the four counters together account for the indirect leg from both sides; detection latency is unchanged, since the requester still suspects on its own fixed timeout when the indirect leg fails; covered by unit tests for the counter in `tests/test_metrics.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_requested.sh` that seeds a node with one live relay and one dead target and reads 61 requested PING_REQs in 6 s of probing with the three surfaces agreeing; 1.6.0, the sixth minor after 1.0.0 closed the roadmap — the missing requester-side counter for the indirect leg, not a patch.~~ Done in 1.6.0.
- ~~Answered indirect probes: the 1.6.0 counter counts the escalations a requester sends, but not whether they end in an answer, so a node whose escalations kept saving peers from false suspicion looked exactly like one whose escalations all ended in suspicion; the probe cycle now counts each ACK that matches a pending direct probe it had already escalated — the ack timeout fired, the PING_REQs went out, and the answer still arrived before the suspect timeout — as `indirect_answered` in `METRICS`, `JSON` and `PROMETHEUS`, one count per answered escalation, so requested against answered is the requester-side ledger for the indirect leg; the ACK may have arrived direct (a late direct answer) or via a relay — the wire format carries no marker — so the counter records that the probe was answered after escalation, not which path the ACK took, and in phi-accrual mode it stays 0 since phi mode never escalates; detection latency is unchanged, since the requester still suspects on its own fixed timeout when the indirect leg fails; covered by unit tests for the counter in `tests/test_metrics.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_answered.sh` that seeds a node with one live relay and one target answering every PING after 150 ms and reads 16 answered escalations in 6 s of probing with the three surfaces agreeing and `indirect_requested` at 16 as well; 1.7.0, the seventh minor after 1.0.0 closed the roadmap — the missing requester-side success counter for the indirect leg, not a patch.~~ Done in 1.7.0.
- ~~Unanswered indirect probes: the 1.7.0 counter counts the escalations that end in an answer, but not the ones that end in suspicion, so a node whose escalations all died looked exactly like one whose escalations were still in flight; the probe cycle now counts each escalated pending direct probe that expires unanswered at twice the ack timeout — the ack timeout fired, the PING_REQs went out, and no answer arrived before the suspect timeout, so the peer was suspected — as `indirect_unanswered` in `METRICS`, `JSON` and `PROMETHEUS`, one count per unanswered escalation, so answered plus unanswered is every escalation that resolved and requested against the two is the whole requester-side ledger for the indirect leg; a pending probe that was never escalated adds nothing, an answer arriving after the suspect timeout counts as unanswered since the probe had already expired, and in phi-accrual mode it stays 0 since phi mode never escalates; detection latency is unchanged, since the requester still suspects on its own fixed timeout when the indirect leg fails; covered by unit tests for the counter in `tests/test_metrics.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_unanswered.sh` that seeds a node with one live relay and one dead target and reads 52 unanswered escalations in 6 s of probing with the three surfaces agreeing, `indirect_requested` at 54 — the two ahead being escalations still inside the suspect window — and `indirect_answered` at 0; 1.8.0, the eighth minor after 1.0.0 closed the roadmap — the missing requester-side failure counter for the indirect leg, not a patch.~~ Done in 1.8.0.
- ~~Relay-less indirect probes: the 1.8.0 counter counts the escalations that end in suspicion with a relay behind them, but not the ones that never had a relay at all, so a lone node escalating against its only peer looked exactly like one whose escalations were still in flight, since requested, answered and unanswered all stayed 0; the probe cycle now counts each escalated pending direct probe that expires with no relay picked — the ack timeout fired, the escalation was attempted, but the relay pick found no peer to ask, so no PING_REQ went out — as `indirect_relayless` in `METRICS`, `JSON` and `PROMETHEUS`, one count per relay-less escalation, so answered plus unanswered plus relay-less is every escalation that resolved and the three counters together close the requester-side ledger for the indirect leg; a pending probe that was never escalated adds nothing, an escalation with at least one relay counts as unanswered instead, and in phi-accrual mode it stays 0 since phi mode never escalates; detection latency is unchanged, since the requester still suspects on its own fixed timeout when the indirect leg fails; covered by unit tests for the counter in `tests/test_metrics.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_relayless.sh` that seeds a lone node with only a dead target and reads 109 relay-less escalations in 6 s of probing with the three surfaces agreeing and `indirect_requested`, `indirect_answered` and `indirect_unanswered` all at 0; 1.9.0, the ninth minor after 1.0.0 closed the roadmap — the missing requester-side relay-less counter for the indirect leg, not a patch.~~ Done in 1.9.0.
- ~~Per-member indirect counters: the 1.6.0-1.9.0 counters close the requester-side ledger for the indirect leg in total, but not per peer, so a node escalating against two flaky peers could not say which one keeps needing relays, which answers after escalation, and which only ever expires with nobody to ask; the same four counts now ride per target member — one `INDIRECT <id> <requested> <answered> <unanswered> <relayless>` line per member with any indirect count in `METRICS`, the four fields per member in `JSON` right after `probes_answered` (always numbers, 0 for self and a peer never escalated about), and labelled `pulse_member_indirect_*_total` counters in `PROMETHEUS` — requested counting PING_REQs sent for that peer (one per relay asked), answered plus unanswered plus relay-less every resolved escalation about it, a relay-less-only member still getting its line and samples with requested 0, and a DEAD member keeping its counts until GC; the member sum can trail the global total by counts whose target was GC'd between escalation and resolution, and in phi-accrual mode all four stay 0 since phi mode never escalates; detection latency is unchanged; covered by unit tests in `tests/test_member.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_member.sh` that seeds a lone node with only a dead target and reads an `INDIRECT` line of `0 0 0 67` in 6 s of probing, exactly equal to the global `indirect_relayless` in the same reply, with no line for self and `JSON` / `PROMETHEUS` agreeing; 1.10.0, the tenth minor after 1.0.0 closed the roadmap — the per-member split of the indirect ledger, not a patch.~~ Done in 1.10.0.
- ~~Indirect counters in the event log: the per-member indirect counters (1.10.0) say how this node's escalations about each peer resolved live, but a replayed `SUSPECTED` could not say how many escalations about the peer had already failed when the suspicion fired; the same four counts now ride frozen on every `WATCH` `EVENT` line whose member has any indirect count — trailing ` indirect_requested=<n> indirect_answered=<n> indirect_unanswered=<n> indirect_relayless=<n>` after the ` meta` field when it is present — and in the persisted `<data-dir>/events` file, a relay-less-only member carrying requested 0, self and a member never escalated about or already gone from the table carrying none, never a fabricated zero, and no event carrying them in phi-accrual mode since phi mode never escalates; old lines without the fields still load with none, the `meta` value stops before them so a line carrying both parses its annotations whole, and the `$`-anchored `EVENT`-line regexes in the shell tests were widened to tolerate the optional quad, as in 0.99.0; covered by unit tests in `tests/test_control.c` for a `FLAP` line round-tripping with 8/1/2/1 after its meta and old-format lines loading with none, and an integration test in `tests/test_indirect_event_log.sh` that seeds a lone node with only a dead target and replays a `SUSPECTED` carrying `0 0 0 1` and a `DEAD` carrying `0 0 0 4`, with the persisted file agreeing and self carrying no fields; 1.11.0, the eleventh minor after 1.0.0 closed the roadmap — the indirect ledger frozen into the event log, not a patch.~~ Done in 1.11.0.
- ~~Per-member relay counters: the 1.10.0 split closed the requester-side ledger per peer, but the relay side (expired 1.3.0, dropped 1.4.0, forwarded 1.5.0) was still global, so a relay whose 32 slots kept filling with probes about one dead target — shedding every other peer's PING_REQs — looked exactly like a relay under even load; the same three counts now ride per target member — one `RELAY <id> <forwarded> <expired> <dropped>` line per member with any relay count in `METRICS` after the `INDIRECT` lines, the three `relay_*` fields per member in `JSON` right after `indirect_relayless` (always numbers, 0 for self and a peer nobody asked this node to relay about), and labelled `pulse_member_relay_*_total` counters in `PROMETHEUS` — forwarded plus expired plus dropped every PING_REQ about that peer that resolved here, a dropped-only member still getting its line and samples with forwarded 0, and a DEAD member keeping its counts until GC; the member sum can trail the global total by counts whose target was never in the table or was GC'd before resolution, relaying runs in both modes so the counters move in phi-accrual mode too, and detection latency is unchanged; covered by unit tests in `tests/test_member.c`, by `tests/test_control.c` for the three surfaces, and an integration test in `tests/test_indirect_relay_member.sh` that blasts 40 PING_REQs about a seeded dead target at a node and reads a `RELAY` line of `0 32 8`, expired and dropped exactly equal to the globals in the same reply, with no line for self and `JSON` / `PROMETHEUS` agreeing; 1.12.0, the twelfth minor after 1.0.0 closed the roadmap — the per-member split of the relay ledger, not a patch.~~ Done in 1.12.0.
- ~~Relay counters in the event log: the per-member relay counters (1.12.0) say how this node's relaying about each peer resolved live, but a replayed `DEAD` could not say how much relay load the peer's silence had already shed here when the death was recorded; the same three counts now ride frozen on every `WATCH` `EVENT` line whose member has any relay count — trailing ` relay_forwarded=<n> relay_expired=<n> relay_dropped=<n>` after the indirect counters when they are present — and in the persisted `<data-dir>/events` file, a dropped-only member carrying forwarded 0, self and a member nobody asked this node to relay about or already gone from the table carrying none, never a fabricated zero, and relaying running in both modes so the fields can ride an event in phi-accrual mode too; old lines without the fields still load with none, the `meta` value stops before them as well as before the indirect counters so a line carrying both parses its annotations whole, and the `$`-anchored `EVENT`-line regexes in the shell tests were widened to tolerate the optional triple, as in 1.11.0; covered by unit tests in `tests/test_control.c` for a `FLAP` line round-tripping with 5/2/1 after its indirect counters and old-format lines loading with none, and an integration test in `tests/test_indirect_relay_event_log.sh` that blasts 40 `PING_REQ`s about a seeded dead target at a node and replays a `DEAD` carrying `0 32 8`, with the persisted file agreeing and self carrying no fields; 1.13.0, the thirteenth minor after 1.0.0 closed the roadmap — the relay ledger frozen into the event log, not a patch.~~ Done in 1.13.0.
- ~~Seed-rejoin count in the event log: `seed_rejoins_by_seed` (0.54.0) says how many re-JOINs this node has sent each seed live, but a replayed `JOINED` for a late seed could not say how many retries the merge took; the per-seed count now rides frozen on every `WATCH` `EVENT` line whose member is a seed this node has re-joined — trailing ` seed_rejoins=<n>` after the relay counters when they are present — and in the persisted `<data-dir>/events` file, read off the metrics ledger at record time so it rides even after the seed was GC'd from the table, self and a member that is not a re-joined seed or a seed never re-joined carrying none, never a fabricated zero; old lines without the field still load with none, and the `meta` value stops before it as well as before the indirect and relay counters; covered by unit tests in `tests/test_control.c` for a `FLAP` line round-tripping with 7 after its relay counters and old-format lines loading with none, and an integration test in `tests/test_seed_rejoin_event_log.sh` where a late seed merges after one re-JOIN and the replayed `JOINED` carries `seed_rejoins=1` agreeing with the live count, with the persisted file agreeing and self carrying no field; 1.14.0, the fourteenth minor after 1.0.0 closed the roadmap — the seed-rejoin ledger frozen into the event log, not a patch.~~ Done in 1.14.0.
- ~~Snapshot counters: the `WATCH` `EVENT` log freezes each member's counters at every transition (probe counts 0.67.0 through seed-rejoin count 1.14.0), but the `SNAPSHOT` a watcher starts from carried only id, incarnation, state, last-seen and source, so connecting mid-incident meant a second `METRICS`/`JSON` poll for the counts behind the current table — values that had already moved on from the snapshot; each `SNAPSHOT` line now carries the member's live counters as trailing `key=value` fields after the source — `probes_sent`/`probes_answered`, `flaps_10m`/`flap_count`, `traffic_sent`/`traffic_recv` totals, the four `indirect_*` counts, the three `relay_*` counts, and `seed_rejoins` read off the metrics ledger — in the same names and order the event log uses, each group only when it has something to report, never a fabricated zero, self carrying none, and `PEERS` keeping the plain shape; covered by unit tests in `tests/test_control.c` for the canned seed/peer-file/DEAD members' exact trailing fields and self/traffic/seed-rejoin absence, an integration test in `tests/test_snapshot_counters.sh` where a live peer's snapshot carries sane probe and traffic counters while self and `PEERS` stay plain, and a `seed_rejoins` snapshot assertion in `tests/test_seed_rejoin_event_log.sh` agreeing with the live ledger; anchored `SNAPSHOT` regexes in the watch shell tests were widened to tolerate the optional counters; 1.15.0, the fifteenth minor after 1.0.0 closed the roadmap — the counter ledger on the snapshot a watcher starts from, not a patch.~~ Done in 1.15.0.
- ~~Snapshot RTT/detect counters: 1.15.0 put the counter ledger on the `WATCH` `SNAPSHOT` a watcher starts from, but the member's probe RTT and detection latency — frozen onto every `EVENT` since 0.92.0/0.94.0, aggregates since 0.98.0 — still needed a second `METRICS`/`JSON` poll whose values had already moved on from the snapshot; each `SNAPSHOT` line now also carries `rtt_mean_ms` after the probe counts, `rtt_hist=[a,b,c,d,e]` and `rtt_ms`/`rtt_max_ms` after the traffic totals (only after an answered probe), then `detect_ms`/`suspect_dead_ms` and their mean/max/samples aggregates before the indirect counters (detect only after a locally measured suspicion, suspect-dead only after a locally swept death, independently), in the same names and order the event log uses, never a fabricated zero, self carrying none, and `PEERS` keeping the plain shape; covered by unit tests in `tests/test_control.c` for the canned seed peer's exact RTT/detect fields, the peer-file peer's real zero RTT with no detect fields, and the DEAD member's suspect-dead-only group, an integration test in `tests/test_snapshot_counters.sh` where a live peer's snapshot RTT histogram sums to `probes_answered` with mean/last at most max and no detect fields, and widened anchored `SNAPSHOT` regexes in the watch/seed shell tests; 1.16.0, the sixteenth minor after 1.0.0 closed the roadmap — the RTT and detection-latency ledger on the snapshot, not a patch.~~ Done in 1.16.0.
- ~~Snapshot phi/probe-rate: 1.15.0/1.16.0 put the counter, RTT and detection-latency ledgers on the `WATCH` `SNAPSHOT`, but the two live failure-detector values a watcher most wants mid-incident — how close a peer's phi sits to the suspicion threshold and how well it has been answering its recent probes — still needed a second `METRICS`/`JSON` poll whose values had already moved on; each `SNAPSHOT` line now also carries `phi=<value>` before the probe counts (only in phi-accrual mode for a member with enough heartbeat history, the `JSON`/`MEMBERS` gate, two decimals, the live value at stream open where an `EVENT` line's phi is the frozen threshold crossing) and `probe_rate=<value>` after the probe counts (only once a probe is in the recent window, the `JSON` gate, a DEAD member keeping its frozen window rate including a real `0.00`), in the same names and order the event log uses, never a fabricated zero, self carrying none, and `PEERS` keeping the plain shape; covered by unit tests in `tests/test_control.c` for the canned seed peer's capped `phi=30.00` and `probe_rate=0.80`, the peer-file peer's `probe_rate=0.20` with no phi despite phi mode on (no heartbeat history), and the DEAD member's frozen `probe_rate=0.00`, an integration test in `tests/test_snapshot_counters.sh` where a live peer's snapshot probe rate is in [0,1] with no `phi=` while phi-accrual is off, and widened anchored `SNAPSHOT` regexes in the watch/seed shell tests; 1.17.0, the seventeenth minor after 1.0.0 closed the roadmap — the live failure-detector values on the snapshot, not a patch.~~ Done in 1.17.0.
- ~~Snapshot per-kind traffic: 1.15.0-1.17.0 put the counter, RTT, detection-latency and live failure-detector ledgers on the `WATCH` `SNAPSHOT`, but the traffic mix behind the `traffic_sent`/`traffic_recv` totals — whether a peer only ever gets PINGs or actually exchanges GOSSIP/SYNC — still needed a second `METRICS`/`JSON` poll whose values had already moved on; each `SNAPSHOT` line now also carries `traffic_sent_kinds=[a,b,c,d,e,f]` and `traffic_recv_kinds=[a,b,c,d,e,f]` after the suspect-dead aggregates (six counts each in PING/ACK/PING_REQ/JOIN/GOSSIP/SYNC order, the EVENT log's arrays, summing to the totals earlier on the line, only after any datagram, a kind never exchanged reading a real 0 inside the array while a member with no traffic carries neither group, never a fabricated group, self carrying none, and `PEERS` keeping the plain shape); covered by unit tests in `tests/test_control.c` for the canned seed peer's exact kind arrays and totals (and its `TRAFFIC` line in `METRICS`), an integration test in `tests/test_snapshot_counters.sh` where a live peer's snapshot kind arrays each hold six counts summing to its traffic totals, and widened anchored `SNAPSHOT` regexes in the watch/seed shell tests; 1.18.0, the eighteenth minor after 1.0.0 closed the roadmap — the traffic mix on the snapshot, not a patch.~~ Done in 1.18.0.
- ~~Snapshot suspect-age/histories: 1.15.0-1.18.0 put the counter, RTT, detection-latency, live failure-detector and traffic-mix ledgers on the `WATCH` `SNAPSHOT`, but how long a SUSPECT peer had been suspected and where its sampled phi/probe-rate histories had been — frozen onto `EVENT` lines as `suspect_ms`, `probe_rate_hist` and `phi_hist` — still needed a second `METRICS`/`JSON` poll whose values had already moved on; each `SNAPSHOT` line now also carries `suspect_ms=<ms>` after `probe_rate` (only while SUSPECT, the live suspicion age `JSON`/`METRICS` report, where the EVENT log's field is the refute latency frozen at a `REVIVED`), `probe_rate_hist=<latest> <min> <samples>` after `rtt_hist` (only after a probe cycle sampled the rate, a DEAD member keeping its frozen history, riding even with no `rtt_hist` when no probe ever answered), and `phi_hist=<latest> <max> <samples>` after the suspect-dead aggregates (the phi gate plus at least one sample), in the same names and order the event log uses, never a fabricated zero, self carrying none, and `PEERS` keeping the plain shape; covered by unit tests in `tests/test_control.c` for the canned seed peer's exact `probe_rate_hist=0.80 0.80 2` and `phi_hist=0.80 0.80 3`, the peer-file peer's `probe_rate_hist=0.20 0.20 2` with no `phi_hist`, the DEAD member's frozen `probe_rate_hist=0.00 0.00 1` with no `suspect_ms`, and a flipped-SUSPECT peer carrying exactly one live `suspect_ms` in the snapshot, an integration test in `tests/test_snapshot_counters.sh` where a live peer's snapshot probe-rate history is sane (min at most latest, at least one sample) with no `phi_hist`/`suspect_ms` while phi-accrual is off and the peer is ALIVE, and widened anchored `SNAPSHOT` regexes in the watch/seed shell tests; 1.19.0, the nineteenth minor after 1.0.0 closed the roadmap — the suspicion age and sampled-history summaries on the snapshot, not a patch.~~ Done in 1.19.0.
- ~~Snapshot last-gossip age: 1.15.0-1.19.0 put the counter, RTT, detection-latency, live failure-detector, traffic-mix, suspicion-age and sampled-history ledgers on the `WATCH` `SNAPSHOT`, but how long since gossip last arrived from a member — frozen onto `EVENT` lines as `last_gossip_ms` and reported live by `JSON`/`METRICS`/`PROMETHEUS` — still needed a second poll whose value had already moved on; each `SNAPSHOT` line now also carries `last_gossip_ms=<ms>` after `probe_rate_hist` (only for a member heard gossiping from, the live age at stream open where the EVENT log's field is frozen at the event, riding even with no `probe_rate_hist`/`rtt_hist` before it), in the same name and order the event log uses, never a fabricated zero, self and a never-heard member carrying none, and `PEERS` keeping the plain shape; covered by unit tests in `tests/test_control.c` parsing the canned seed and peer-file peers' small live ages between `probe_rate_hist` and `rtt_ms` with exactly two in the snapshot (self and the DEAD never-heard member none), an integration test in `tests/test_snapshot_counters.sh` where a live peer's snapshot carries a sane `last_gossip_ms` after its probe-rate history and `PEERS` carries none, and widened anchored `SNAPSHOT` regexes in the watch/seed shell tests; 1.20.0, the twentieth minor after 1.0.0 closed the roadmap — the last-gossip age on the snapshot, not a patch.~~ Done in 1.20.0.
- ~~Snapshot member metadata: 1.15.0-1.20.0 put the counter, RTT, detection-latency, live failure-detector, traffic-mix, suspicion-age, sampled-history and last-gossip ledgers on the `WATCH` `SNAPSHOT`, but which member was the worker in which zone — frozen onto `EVENT` lines as `meta=<k=v,k=v>` since 0.99.0 and reported by `JSON` as the `meta` object and by `MEMBERS` as its last field — still needed a second poll whose table had already moved on; each `SNAPSHOT` line now also carries `meta=<k=v,k=v>` after the per-kind traffic and before the indirect counters (only for a member carrying at least one annotation, never a fabricated empty field, a DEAD member keeping its annotations until GC, and self included — the one snapshot field self does carry, since its own annotations are real data about the member, not a counter it never measured — while `PEERS` keeps the plain shape); covered by unit tests in `tests/test_control.c` for the canned seed peer's exact `meta=role=worker,zone=us-east-1` between the traffic kinds and the indirect counters, the DEAD peer's `meta=role=api`, and exactly two `meta=` fields in the snapshot (self and the peer-file peer, with no annotations, none), and an integration test in `tests/test_snapshot_counters.sh` where two nodes started with `--meta` snapshot the peer's gossiped `meta=role=worker,zone=us-east-1` after its traffic kinds and self's `meta=role=gateway` with no counters, while `PEERS` carries no `meta=`; 1.21.0, the twenty-first minor after 1.0.0 closed the roadmap — the member annotations on the snapshot, not a patch.~~ Done in 1.21.0.
- ~~Snapshot phi-history list: 1.15.0-1.21.0 put the counter, RTT, detection-latency, live failure-detector, traffic-mix, suspicion-age, sampled-history-summary, last-gossip and annotation ledgers on the `WATCH` `SNAPSHOT`, but how phi actually climbed sample by sample — frozen onto `EVENT` lines as `phi_hist_list=[[age_ms,phi],...]` since 0.97.0 and reported by `JSON` as `phi_history` — still needed a second poll whose ring had already moved on, the snapshot carrying only the `phi_hist` latest/max/samples summary; each `SNAPSHOT` line now also carries `phi_hist_list=[[age_ms,phi],...]` after the per-kind traffic and before the metadata (every sampled pair, oldest first, age since node start, under the same phi gate as `phi_hist` — phi-accrual mode, heartbeat history, at least one sample — never a fabricated empty list, self carrying none, and `PEERS` keeping the plain shape); covered by unit tests in `tests/test_control.c` for exactly one list in the snapshot, the canned seed peer's three 0.80 samples between its traffic kinds and its metadata, and an integration test in `tests/test_snapshot_counters.sh` asserting no `phi_hist_list=` on the peer snapshot or `PEERS` while phi-accrual is off, with the anchored `SNAPSHOT` regex widened for the new field; 1.22.0, the twenty-second minor after 1.0.0 closed the roadmap — the full phi climb on the snapshot, not a patch.~~ Done in 1.22.0.
- ~~Snapshot probe-rate-history list: 1.15.0-1.22.0 put the counter, RTT, detection-latency, live failure-detector, traffic-mix, suspicion-age, sampled-history-summary, last-gossip, annotation and phi-climb ledgers on the `WATCH` `SNAPSHOT`, but how the probe success rate fell and recovered sample by sample — reported by `JSON` as `probe_rate_history` — still needed a second poll whose ring had already moved on, the snapshot carrying only the `probe_rate_hist` latest/min/samples summary; each `SNAPSHOT` line now also carries `probe_rate_hist_list=[[age_ms,rate],...]` after the phi-history list and before the metadata (every sampled pair, oldest first, age since node start, only after a probe cycle sampled the rate — the `probe_rate_hist` gate, a DEAD member keeping its frozen history — never a fabricated empty list, self carrying none, and `PEERS` keeping the plain shape); covered by unit tests in `tests/test_control.c` for exactly three lists in the snapshot (the canned seed peer's two 0.80 samples between its phi-history list and its metadata, the peer-file peer's two 0.20 samples, the DEAD peer's one frozen 0.00 sample), an integration test in `tests/test_snapshot_counters.sh` asserting a live peer's list before its metadata and none on `PEERS`, and widened anchored `SNAPSHOT` regexes in the watch/seed shell tests; 1.23.0, the twenty-third minor after 1.0.0 closed the roadmap — the full probe-rate fall and recovery on the snapshot, not a patch.~~ Done in 1.23.0.
- ~~Event probe-rate-history list: 1.23.0 put the full sampled probe-rate fall/recovery on `WATCH SNAPSHOT`, but `EVENT` lines froze only the `probe_rate_hist` latest/min/samples summary, so a replayed SUSPECTED/DEAD could not show the rate sample by sample; each EVENT now also carries `probe_rate_hist_list=[[age_ms,rate],...]` after `phi_hist_list` and before source/meta (every sampled pair, oldest first, summary gate, never fabricated empty, persisted and replayed, old lines load without it); covered by unit round-trip/absent checks in `tests/test_control.c`, integration `tests/test_probe_rate_hist_list_event_log.sh` (SUSPECTED/DEAD consistency with summary, persisted + replayed DEAD identical), and widened anchored EVENT regexes; 1.24.0.~~ Done in 1.24.0.
- ~~SUSPECT-to-DEAD histogram: `detect_latency_ms` and `probe_rtt_ms` carried five-bucket histograms on `METRICS`/`JSON`/`PROMETHEUS` but their sibling `suspect_to_dead_ms` was mean/max/samples only, hiding a slow sweep tail behind a healthy mean; it now carries `hist=[a,b,c,d,e]` / `"hist":[...]` / a cumulative `pulse_suspect_to_dead_ms` histogram with `_sum`/`_count`, same 100/250/500/1000 bounds as detection, buckets summing to samples, gossiped deaths adding no sample; covered by bucket-boundary unit tests in `tests/test_metrics.c`, canned/empty checks in `tests/test_control.c`, and widened `tests/test_control.sh`/`tests/test_prometheus.sh`; 1.25.0.~~ Done in 1.25.0.
- ~~Refute-latency histogram: after 1.25.0 `refute_latency_ms` was the last summary-only latency group, hiding false suspicions that only just beat the suspect timeout behind a healthy mean; it now carries `hist=[a,b,c,d,e]` / `"hist":[...]` / a cumulative `pulse_refute_latency_ms` histogram with `_sum`/`_count`, same 100/250/500/1000 bounds as detection/suspect-to-dead, buckets summing to samples, gossiped refutations adding no sample; covered by bucket-boundary unit tests in `tests/test_metrics.c`, canned/empty checks in `tests/test_control.c`, and widened `tests/test_refute.sh`/`tests/test_prometheus.sh`; 1.26.0.~~ Done in 1.26.0.
- ~~Per-member refute split: global `refute_latency_ms` histogram (1.26.0) could not say which peer's false suspicions only just beat the timeout; per-member last/mean/max/samples/hist now ride `JSON`, `METRICS` `REFUTE` line, `PROMETHEUS` gauges + cumulative histogram, and frozen `SNAPSHOT`/`EVENT`/persisted fields, locally revived only, gossiped refutations adding no sample, unsampled/self absent, old event lines loading without it; covered by unit tests in `tests/test_member.c`/`tests/test_control.c`, integration in `tests/test_refute.sh`, and widened anchored EVENT/SNAPSHOT regexes; 1.27.0.~~ Done in 1.27.0.
- ~~Per-member detect/suspect-dead histograms: per-member refute (1.27.0) carried a histogram but per-member detect/suspect-dead were last/mean/max/samples only, hiding which peer's detections/sweeps had a slow tail; both now carry raw five-bucket histograms (100/250/500/1000, boundary higher, summing to samples) in `JSON` (`detect_hist`/`suspect_dead_hist`, null unsampled), trailing on `METRICS` `DETECT`/`SUSPECTDEAD`, cumulative `pulse_member_detect_latency_ms`/`pulse_member_suspect_dead_latency_ms` in `PROMETHEUS`, and frozen after the matching aggregates on `SNAPSHOT`/`EVENT`/persisted lines, sampling rules unchanged, old lines loading without them; covered by unit tests in `tests/test_member.c`/`tests/test_control.c`, integration in `tests/test_detect_latency.sh`, and widened anchored EVENT/SNAPSHOT regexes; 1.28.0.~~ Done in 1.28.0.
- ~~Per-member phi histogram: the sampled phi window was bucketed only cumulatively in `PROMETHEUS` (`pulse_member_phi_history`, 0.5/1/2/4/8), while `JSON`/`METRICS`/`SNAPSHOT`/`EVENT` carried only latest/max/samples and the raw list, so the shape of recent phi (mostly near 0 vs repeatedly in the tail) needed client-side bucketing; raw six-bucket counts (<=0.5, (0.5,1], (1,2], (2,4], (4,8], >8, boundary in the bound's bucket per Prometheus `le`, summing to the <=16 window samples, not lifetime) now ride as `phi_hist_buckets` in `JSON` (null gated/unsampled), trailing on `METRICS` `PHIHIST`, and frozen after `phi_hist` on `SNAPSHOT`/`EVENT`/persisted lines, old lines loading without them, sampling/gate unchanged; covered by unit tests in `tests/test_phi.c`/`tests/test_control.c`, integration in `tests/test_phi_history_metrics.sh`/`tests/test_phi_hist_event_log.sh`, and widened anchored EVENT/SNAPSHOT regexes; 1.29.0.~~ Done in 1.29.0.
- ~~Per-member probe-rate histogram: suspect durations already carried per-member histograms (refute 1.27.0, suspect-dead 1.28.0) and the sampled phi window got raw buckets in 1.29.0, but the sampled probe-rate window was bucketed only cumulatively in `PROMETHEUS` (`pulse_member_probe_rate_history`, 0.5/0.75/0.9/0.95/1), while `JSON`/`METRICS`/`SNAPSHOT`/`EVENT` carried only latest/min/samples and the raw list, so the shape of recent rates (pinned at 1.00 vs repeatedly dipping) needed client-side bucketing; raw six-bucket counts (<=0.5, (0.5,0.75], (0.75,0.9], (0.9,0.95], (0.95,1], >1 structurally 0, boundary in the bound's bucket per Prometheus `le`, summing to the <=16 window samples, not lifetime) now ride as `probe_rate_hist_buckets` in `JSON` (null self/unsampled), trailing on `METRICS` `RATEHIST`, and frozen after `probe_rate_hist` on `SNAPSHOT`/`EVENT`/persisted lines, old lines loading without them, sampling/gate unchanged; covered by unit tests in `tests/test_member.c`/`tests/test_control.c`, integration in `tests/test_probe_rate_history_json.sh`/`tests/test_probe_rate_hist_list_event_log.sh`/`tests/test_prometheus.sh`, and widened anchored EVENT/SNAPSHOT regexes; 1.30.0.~~ Done in 1.30.0.
- ~~Cluster last-gossip-age histogram: per-member last-gossip ages rode on every surface but the cluster shape (how much of the cluster has stopped gossiping) needed client-side bucketing of every member; current ages across non-self members heard gossiping from (DEAD until GC, never-heard excluded) now bucket raw into <=100, (100,500], (500,1000], (1000,5000], (5000,30000], >30000 ms (bound in its own bucket, summing to members) as `metrics.last_gossip_age_ms` in `JSON`, `LASTGOSSIPHIST` in `METRICS`, and cumulative `pulse_last_gossip_age_ms` in `PROMETHEUS`, always present all-zero/0 before any gossip, a snapshot not a lifetime counter, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_last_gossip.sh`; 1.31.0.~~ Done in 1.31.0.
- ~~Cluster last-seen-age histogram: per-member last-contact ages rode on every surface but the cluster shape (how much of the cluster has gone quiet) needed client-side bucketing of every member, and the last-gossip-age histogram (1.31.0) had no contact-side sibling to diff against; current ages across non-self members heard from (DEAD until GC, never-heard excluded) now bucket raw into <=100, (100,500], (500,1000], (1000,5000], (5000,30000], >30000 ms (same bounds as last-gossip, bound in its own bucket, summing to members) as `metrics.last_seen_age_ms` in `JSON`, `LASTSEENHIST` in `METRICS`, and cumulative `pulse_last_seen_age_ms` in `PROMETHEUS`, always present all-zero/0 before any contact, a snapshot not a lifetime counter, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_last_seen_ms.sh`; 1.32.0.~~ Done in 1.32.0.
- ~~Cluster suspect-age histogram: per-member suspicion ages rode on every surface but the cluster shape (how many suspicions are nearing the suspect timeout) needed client-side bucketing of every member, and the last-seen/last-gossip histograms (1.31.0/1.32.0) had no suspicion-side sibling; current ages across non-self SUSPECT members (ALIVE/DEAD excluded) now bucket raw into <=50, (50,100], (100,200], (200,300], (300,1000], >1000 ms (finer than last-seen because a suspicion normally lives under the 300 ms default suspect timeout, bound in its own bucket, summing to members) as `metrics.suspect_age_ms` in `JSON`, `SUSPECTHIST` in `METRICS`, and cumulative `pulse_suspect_age_ms` in `PROMETHEUS`, always present all-zero/0 when nobody is suspected, a snapshot not a lifetime counter, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_suspect_ms.sh`; 1.33.0.~~ Done in 1.33.0.
- ~~Cluster probe-rate histogram: per-member live probe rates rode on every surface but the cluster shape (how much of the cluster is answering badly right now) needed client-side bucketing of every member, and the age histograms (1.31.0-1.33.0) had no rate-side sibling; current live windowed rates across non-self members with a probe in their window (SUSPECT/DEAD until GC, self/never-probed excluded) now bucket raw into <=0.5, (0.5,0.75], (0.75,0.9], (0.9,0.95], (0.95,1], >1 structurally 0 (same bounds as the per-member sampled-history histogram 1.30.0, bound in its own bucket, summing to members) as `metrics.probe_rate` in `JSON`, `PROBERATEHIST` in `METRICS`, and cumulative `pulse_probe_rate` in `PROMETHEUS`, always present all-zero/0 before any probe, a snapshot of current rates not the sampled history or a lifetime counter, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_probe_counts.sh`; 1.34.0.~~ Done in 1.34.0.
- ~~Cluster phi histogram: per-member live phi rode on every surface but the cluster shape (how much of the cluster is close to suspicion right now) needed client-side bucketing of every member, and the age/rate histograms (1.31.0-1.34.0) had no phi-side sibling; current live phi across non-self members with heartbeat history (SUSPECT/DEAD until GC, self/never-heard excluded) now buckets raw into <=0.5, (0.5,1], (1,2], (2,4], (4,8], >8 (same bounds as the per-member sampled-history histogram 1.29.0, bound in its own bucket, summing to members) as `metrics.phi` in `JSON`, `CLUSTERPHIHIST` in `METRICS`, and cumulative `pulse_phi` in `PROMETHEUS`, always present all-zero/0 with phi mode off or before any heartbeat history, a snapshot of current phi not the sampled history or a lifetime counter, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_phi_history_metrics.sh`; 1.35.0.~~ Done in 1.35.0.
- ~~Cluster RTT-mean histogram: per-member mean RTTs rode on every surface but the cluster shape (how much of the cluster is answering slowly right now) needed client-side bucketing of every member, and the age/rate/phi histograms (1.31.0-1.35.0) had no latency-side sibling; current means across non-self members that have answered a probe (SUSPECT/DEAD until GC, self/never-answered excluded) now bucket raw into <=1, (1,5], (5,10], (10,50], (50,100], >100 ms (first four bounds on the probe-RTT sample scale, 100 the default ack timeout, bound in its own bucket, summing to members) as `metrics.rtt_mean_ms` in `JSON`, `RTTMEANHIST` in `METRICS`, and cumulative `pulse_rtt_mean_ms` in `PROMETHEUS`, always present all-zero/0 before any probe is answered, a snapshot of current means not the lifetime sample histogram, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_rtt_metrics.sh`; 1.36.0.~~ Done in 1.36.0.
- ~~Cluster flap-count histogram: per-member lifetime flap counts rode on every surface but the cluster shape (how much of the cluster keeps flapping) needed client-side bucketing of every member, and the age/rate/phi/RTT-mean histograms (1.31.0-1.36.0) had no stability-side sibling; current lifetime counts across every non-self member (never-flapped counted at 0 since flap_count is always a number, SUSPECT/DEAD until GC, self excluded) now bucket raw into <=0, (0,1], (1,3], (3,5], (5,10], >10 (bound in its own bucket, summing to members) as `metrics.flap_count` in `JSON`, `FLAPHIST` in `METRICS`, and cumulative `pulse_flap_count` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of lifetime counts not the recent flaps_10m window, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_flap_counter.sh`; 1.37.0.~~ Done in 1.37.0.
- ~~Cluster flaps-10m histogram: per-member recent flap counts rode on every surface but the cluster shape (how much of the cluster is flapping right now) needed client-side bucketing of every member, and the lifetime flap-count histogram (1.37.0) had no recent-window sibling to diff against; current recent counts across every non-self member (quiet counted at 0 since flaps_10m is always a number, flaps aged out of the window back at 0, SUSPECT/DEAD until GC or the window slides past, self excluded) now bucket raw into <=0, (0,1], (1,3], (3,5], (5,10], >10 (same bounds as the lifetime histogram, bound in its own bucket, summing to members) as `metrics.flaps_10m` in `JSON`, `FLAPS10MHIST` in `METRICS`, and cumulative `pulse_flaps_10m` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of the recent window not the lifetime counts, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_flap_counter.sh`; 1.38.0.~~ Done in 1.38.0.
- ~~Cluster traffic-totals histograms: per-member lifetime gossip traffic totals rode on every surface but the cluster shape (how much of the cluster we actually talk to, and how much never answers) needed client-side bucketing of every member, and the flap histograms (1.37.0-1.38.0) had no traffic-side sibling; current sent and received totals across every non-self member (never-exchanged counted at 0 since the totals are always numbers, so a peer probed but never heard from climbs the sent shape while sitting at <=0 received, SUSPECT/DEAD until GC, self excluded) now bucket raw separately on one decade scale into <=0, (0,10], (10,100], (100,1000], (1000,10000], >10000 (bound in its own bucket, each shape summing to members) as `metrics.traffic_sent` / `metrics.traffic_recv` in `JSON`, `TRAFFICSENTHIST` / `TRAFFICRECVHIST` in `METRICS`, and cumulative `pulse_traffic_sent` / `pulse_traffic_recv` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of the lifetime totals, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_traffic_counters.sh`; 1.39.0.~~ Done in 1.39.0.
- ~~Cluster probe-counts histograms: per-member lifetime direct-probe counts rode on every surface but the cluster shape (how much of the cluster we actually probe, and how much never answers) needed client-side bucketing of every member, and the traffic-totals histograms (1.39.0) had no probe-side sibling; current sent and answered counts across every non-self member (never-probed counted at 0 since the counts are always numbers, so a peer probed but never answering climbs the sent shape while sitting at <=0 answered and answered never sits right of sent for the same member, SUSPECT/DEAD until GC, self excluded) now bucket raw separately on one decade scale into <=0, (0,10], (10,100], (100,1000], (1000,10000], >10000 (same bounds as the traffic totals, bound in its own bucket, each shape summing to members) as `metrics.probes_sent` / `metrics.probes_answered` in `JSON`, `PROBESSENTHIST` / `PROBESANSWEREDHIST` in `METRICS`, and cumulative `pulse_probes_sent` / `pulse_probes_answered` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of the lifetime counts, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_probe_counts.sh`; 1.40.0.~~ Done in 1.40.0.
- ~~Cluster indirect-probe-counts histograms: per-member lifetime indirect-probe counts rode on every surface but the cluster shape (how much of the cluster keeps needing relays, how much answers after escalation, and how much only ever expires with nobody to ask) needed client-side bucketing of every member, and the probe-counts histograms (1.40.0) had no escalation-side sibling; current requested / answered / unanswered / relayless counts across every non-self member (never-escalated-about counted at 0 since the counts are always numbers, so a peer escalated about but never answering climbs the requested shape while sitting at <=0 answered and a relay-less-only peer climbs relayless alone, requested counting PING_REQs sent while the other three count resolved escalations, SUSPECT/DEAD until GC, self excluded) now bucket raw separately on one decade scale into <=0, (0,10], (10,100], (100,1000], (1000,10000], >10000 (same bounds as the probe counts, bound in its own bucket, each shape summing to members) as `metrics.indirect_requested_hist` / `indirect_answered_hist` / `indirect_unanswered_hist` / `indirect_relayless_hist` in `JSON` (`_hist` keys, since the plain `indirect_*` keys are the global scalars), `INDIRECTREQUESTEDHIST` / `INDIRECTANSWEREDHIST` / `INDIRECTUNANSWEREDHIST` / `INDIRECTRELAYLESSHIST` in `METRICS`, and cumulative `pulse_indirect_requested` / `pulse_indirect_answered` / `pulse_indirect_unanswered` / `pulse_indirect_relayless` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of the lifetime counts, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_indirect_member.sh`; 1.41.0.~~ Done in 1.41.0.
- ~~Cluster relay-counts histograms: per-member lifetime relay counts rode on every surface but the cluster shape (how much of the cluster is shedding relay load, and how much never answers its relayed probes) needed client-side bucketing of every member, and the indirect-probe-counts histograms (1.41.0) had no relay-side sibling; current forwarded / expired / dropped counts across every non-self member (never-relayed-about counted at 0 since the counts are always numbers, so a peer climbing dropped while sitting at <=0 forwarded is shedding relay load and one climbing expired alone never answers, forwarded plus expired plus dropped every PING_REQ about the peer that resolved here, SUSPECT/DEAD until GC, self excluded) now bucket raw separately on one decade scale into <=0, (0,10], (10,100], (100,1000], (1000,10000], >10000 (same bounds as the indirect counts, bound in its own bucket, each shape summing to members) as `metrics.relay_forwarded_hist` / `relay_expired_hist` / `relay_dropped_hist` in `JSON`, `RELAYFORWARDEDHIST` / `RELAYEXPIREDHIST` / `RELAYDROPPEDHIST` in `METRICS`, and cumulative `pulse_relay_forwarded` / `pulse_relay_expired` / `pulse_relay_dropped` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of the lifetime counts, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_indirect_relay_member.sh`; 1.42.0.~~ Done in 1.42.0.
- ~~Cluster seed-rejoin-count histogram: per-member lifetime seed-rejoin counts rode on every surface but the cluster shape (is one seed flapping while the rest of the cluster is quiet) needed client-side bucketing of every member, and the relay-counts histograms (1.42.0) had no rejoin-side sibling; current counts across every non-self member (never-re-joined and non-seed members counted at 0 since the count is always a number, so a seed climbing right alone is the one that keeps going down, SUSPECT/DEAD until GC, self excluded, a re-joined seed GC'd or not yet joined contributing no sample so the summed counts can sit below the `seed_rejoins` total) now bucket raw on one decade scale into <=0, (0,10], (10,100], (100,1000], (1000,10000], >10000 (same bounds as the relay counts, bound in its own bucket, summing to members) as `metrics.seed_rejoins_hist` in `JSON` (`_hist` key, since plain `seed_rejoins` is the global scalar), `SEEDREJOINHIST` in `METRICS`, and cumulative `pulse_seed_rejoins` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of the lifetime counts, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.43.0.~~ Done in 1.43.0.
- ~~Cluster seed-rejoin-backoff histogram: per-seed current backoff delays rode on every surface but the cluster shape (are the seeds backing off together, or is one seed gone while the rest recovered) needed client-side bucketing of every per-seed series, and the seed-rejoin-count histogram (1.43.0) had no backoff-side sibling; current delays across every non-self member (never-re-joined, non-seed and recovered-and-reset members counted at 0 since the delay is always a number, so seeds climbing right together are an outage ageing and one seed alone at the cap is a seed that is gone, SUSPECT/DEAD until GC, self excluded, a seed still backing off GC'd or not yet joined contributing no sample so the summed delays can sit below the per-seed breakdown's, the delay the jittered value actually scheduled so a stage can land either side of its bound) now bucket raw on the schedule's own steps into <=0, (0,5000], (5000,10000], (10000,20000], (20000,30000], >30000 ms (bound in its own bucket, summing to members) as `metrics.seed_rejoin_backoff_ms_hist` in `JSON` (`_hist` key, since plain `seed_rejoin_backoff_ms` is the per-seed object), `SEEDREJOINBACKOFFHIST` in `METRICS`, and cumulative `pulse_seed_rejoin_backoff_ms_hist` in `PROMETHEUS` (`_hist` suffix, since the plain name is the labelled per-seed gauge), always present all-zero/0 when the table holds only self, a snapshot of the current delays, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.44.0.~~ Done in 1.44.0.
- ~~Cluster seed-rejoin-failures histogram: the per-seed consecutive-failure streak behind the backoff was internal state visible only through the jittered delay it schedules, so the cluster shape (are the seeds missing together, or is one seed gone while the rest recovered) needed client-side bucketing of every per-seed entry, and the seed-rejoin-backoff histogram (1.44.0) had no attempts-side sibling to diff against without the jitter; current streaks across every non-self member (never-re-joined, non-seed and recovered-and-reset members counted at 0 since the streak is always a number, so seeds climbing right together are an outage deepening and one seed alone past 10 is a seed that is gone, SUSPECT/DEAD until GC, self excluded, a seed mid-streak GC'd or not yet joined contributing no sample so the summed streaks can sit below the per-seed entries', the streak exact policy state never jittered) now bucket raw on the schedule's own stages in attempts into <=0, (0,1], (1,2], (2,3], (3,10], >10 (bound in its own bucket, summing to members) as `metrics.seed_rejoin_failures_hist` in `JSON` (`_hist` key matching the backoff sibling), `SEEDREJOINFAILURESHIST` in `METRICS`, and cumulative `pulse_seed_rejoin_failures_hist` in `PROMETHEUS`, always present all-zero/0 when the table holds only self, a snapshot of the current streaks, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.45.0.~~ Done in 1.45.0.
- ~~Per-seed seed-rejoin failures breakdown: the exact consecutive-failure streak behind each seed's jittered backoff delay was visible only bucketed cluster-wide in the failures histogram (1.45.0), which cannot name which seed is gone, and the per-seed surfaces carried count/last/backoff but not the streak itself; each re-joined seed's current streak now rides as `seed_rejoin_failures_by_seed=<id>=N,<id>=N` in `METRICS` (after the backoff delays, `-` when empty), `"seed_rejoin_failures":{"<id>":N}` in `JSON` (after `seed_rejoin_backoff_ms`, `{}` when empty, the plain name 1.45.0 left free), and labelled `pulse_seed_rejoin_failures{seed="<id>"}` gauge in `PROMETHEUS` (HELP/TYPE, no samples when empty), first-rejoin order, 0 while ALIVE (reset, entry intact), climbing per unanswered attempt, never-re-joined no entry; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.46.0.~~ Done in 1.46.0.
- ~~Seed-rejoin failures on WATCH SNAPSHOT/EVENT: the per-seed consecutive unanswered streak rode METRICS/JSON/PROMETHEUS (1.46.0) but a watcher saw only the lifetime count (`seed_rejoins`, 1.14.0/1.15.0), so a replayed JOINED could not say what streak the merge reset and a snapshot could not name how deep into backoff a down seed already was; the streak now rides live as trailing `seed_rejoin_failures=<n>` after `seed_rejoins` on SNAPSHOT (0 while ALIVE) and frozen after `seed_rejoins` on EVENT lines and the persisted events file, same re-joined-seed gate, self/non-seed/never-re-joined absent, pre-1.47.0 lines load with none, meta stops before it; covered by unit tests in `tests/test_control.c` and integration in `tests/test_seed_rejoin_event_log.sh`; 1.47.0.~~ Done in 1.47.0.
- ~~Seed-rejoin backoff on WATCH SNAPSHOT/EVENT: the per-seed jittered delay before the next re-JOIN rode METRICS/JSON/PROMETHEUS (0.56.0) but a watcher saw only the lifetime count (`seed_rejoins`, 1.14.0/1.15.0) and the streak behind the delay (`seed_rejoin_failures`, 1.47.0), so a replayed JOINED could not say what wait the merge cancelled and a snapshot could not name the actual scheduled wait for a down seed; the delay now rides live as trailing `seed_rejoin_backoff_ms=<n>` after `seed_rejoin_failures` on SNAPSHOT (0 while ALIVE) and frozen after `seed_rejoin_failures` on EVENT lines and the persisted events file, same re-joined-seed gate, self/non-seed/never-re-joined absent, pre-1.48.0 lines load with none, meta stops before it; covered by unit tests in `tests/test_control.c` and integration in `tests/test_seed_rejoin_event_log.sh`; 1.48.0.~~ Done in 1.48.0.
- ~~Seed last-rejoin time on WATCH SNAPSHOT/EVENT: the per-seed wall-clock unix-ms time of the most recent re-JOIN rode METRICS/JSON/PROMETHEUS (0.55.0) but a watcher saw only the lifetime count (`seed_rejoins`, 1.14.0/1.15.0), the streak behind the delay (`seed_rejoin_failures`, 1.47.0) and the scheduled wait (`seed_rejoin_backoff_ms`, 1.48.0), so a replayed JOINED could not say when the retry that merged was sent and a snapshot could not name when a down seed was last retried; the time now rides live as trailing `seed_last_rejoin_ms=<n>` after `seed_rejoin_backoff_ms` on SNAPSHOT (kept while ALIVE, unlike the streak and the wait) and frozen after `seed_rejoin_backoff_ms` on EVENT lines and the persisted events file, same re-joined-seed gate, self/non-seed/never-re-joined absent, pre-1.49.0 lines load with none, meta stops before it; covered by unit tests in `tests/test_control.c` and integration in `tests/test_seed_rejoin_event_log.sh`; 1.49.0.~~ Done in 1.49.0.
- ~~Cluster seed-last-rejoin-age histogram: per-seed last-rejoin timestamps rode on every surface but the cluster shape (are the retries firing now, or is that timestamp history from a seed that recovered long ago) needed client-side ageing and bucketing of every per-seed entry, and the count/backoff/failures histograms (1.43.0-1.45.0) had no age-side sibling for the fourth per-seed field; current ages (now minus last_rejoin_unix_ms) across re-joined seeds still in the table (never-re-joined and non-seed members excluded, never at age 0, since they have no last attempt to age -- unlike the count/backoff/failures shapes where 0 is a real reading; recovered seeds keep ageing right, timestamp kept while streak and wait reset, so ages at <=5000 are retries firing now and one seed past 60000 beside them recovered long ago, SUSPECT/DEAD until GC, self excluded, a re-joined seed GC'd or not yet joined contributing no sample so the summed ages can sit below the per-seed entries', future timestamps after a wall-clock step back clamped to age 0) now bucket raw on the schedule's own steps plus a minute into <=5000, (5000,10000], (10000,20000], (20000,30000], (30000,60000], >60000 ms (bound in its own bucket, summing to members) as `metrics.seed_last_rejoin_age_ms_hist` in `JSON` (`_age_ms_hist` key, since plain `seed_last_rejoin_ms` is the per-seed object), `SEEDLASTREJOINAGEHIST` in `METRICS`, and cumulative `pulse_seed_last_rejoin_age_ms_hist` in `PROMETHEUS`, always present all-zero/0 when no re-joined seed is in the table, a snapshot of the current ages, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.50.0.~~ Done in 1.50.0.
- ~~Per-seed seed-last-rejoin-age breakdown: each re-joined seed's most recent re-JOIN was visible only as the raw timestamp (0.55.0) a consumer had to age itself, or bucketed cluster-wide in the age histogram (1.50.0), which cannot name which seed was retried when, and the per-seed surfaces carried count/last/backoff/failures but not the age itself; each re-joined seed's current age (wall-clock now minus last_rejoin_unix_ms, future timestamps after a wall-clock step back clamped to 0) now rides as `seed_last_rejoin_age_ms_by_seed=<id>=N,<id>=N` in `METRICS` (after the failure streaks, `-` when empty), `"seed_last_rejoin_age_ms":{"<id>":N}` in `JSON` (after `seed_rejoin_failures`, `{}` when empty, the plain name 1.50.0 left free), and labelled `pulse_seed_last_rejoin_age_ms{seed="<id>"}` gauge in `PROMETHEUS` (HELP/TYPE, no samples when empty), first-rejoin order, one shared now per read, a recovered seed keeping ageing while streak and wait reset, every re-joined seed riding even after GC unlike the table-sampling histogram, never-re-joined no entry; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.51.0.~~ Done in 1.51.0.
- ~~Seed last-rejoin age on WATCH SNAPSHOT/EVENT: the per-seed age of the most recent re-JOIN rode METRICS/JSON/PROMETHEUS (1.51.0) but a watcher saw only the raw timestamp (`seed_last_rejoin_ms`, 1.49.0) beside the count, streak and wait, so a replayed JOINED could not say the retry that merged was fresh without ageing the timestamp client-side and a snapshot could not name how stale a down seed's last retry already was; the age now rides live as trailing `seed_last_rejoin_age_ms=<n>` after `seed_last_rejoin_ms` on SNAPSHOT (kept ageing while ALIVE, future timestamps clamped to 0) and frozen after `seed_last_rejoin_ms` on EVENT lines and the persisted events file, same re-joined-seed gate, self/non-seed/never-re-joined absent, pre-1.52.0 lines load with none, meta stops before it; covered by unit tests in `tests/test_control.c` and integration in `tests/test_seed_rejoin_event_log.sh`, anchored WATCH regexes widened; 1.52.0.~~ Done in 1.52.0.
- ~~Per-seed seed-rejoin next-due time: when the next re-JOIN to each seed fires was only derivable client-side by adding the scheduled wait (0.56.0) to the last attempt (0.55.0), and the monotonic deadline the scheduler uses is never printed; each re-joined seed's wall-clock due time (last attempt plus scheduled wait, derived at read time, 0 while ALIVE with no retry pending, up to a second early from whole-second timestamp truncation) now rides as `seed_rejoin_next_due_ms_by_seed=<id>=N,<id>=N` in `METRICS` (after the last-rejoin ages, `-` when empty), `"seed_rejoin_next_due_ms":{"<id>":N}` in `JSON` (after `seed_last_rejoin_age_ms`, `{}` when empty), and labelled `pulse_seed_rejoin_next_due_ms{seed="<id>"}` gauge in `PROMETHEUS` (HELP/TYPE, no samples when empty), first-rejoin order, every re-joined seed riding even after GC, never-re-joined no entry; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.53.0.~~ Done in 1.53.0.
- ~~Seed-rejoin next-due time on WATCH SNAPSHOT/EVENT: when the next re-JOIN to each seed fires rode METRICS/JSON/PROMETHEUS (1.53.0) but a watcher saw only the last attempt (`seed_last_rejoin_ms`, 1.49.0), its age (1.52.0) and the scheduled wait (`seed_rejoin_backoff_ms`, 1.48.0) beside the count and streak, so a replayed JOINED could not say what deadline the merge cancelled without adding the wait client-side and a snapshot could not name when a down seed's next retry fires; the due time now rides live as trailing `seed_rejoin_next_due_ms=<n>` after `seed_last_rejoin_age_ms` on SNAPSHOT (0 while ALIVE, no retry pending) and frozen after `seed_last_rejoin_age_ms` on EVENT lines and the persisted events file, same re-joined-seed gate, self/non-seed/never-re-joined absent, pre-1.54.0 lines load with none, meta stops before it; covered by unit tests in `tests/test_control.c` and integration in `tests/test_seed_rejoin_event_log.sh`, anchored WATCH regexes widened; 1.54.0.~~ Done in 1.54.0.
- ~~Per-member seed fields in JSON: the six seed-rejoin values rode per-seed maps in the JSON metrics object and trailing on WATCH SNAPSHOT/EVENT (1.54.0), but a JSON consumer filtering members[] had to join the maps by id to see a seed's retry state beside its state/RTT; all six now ride on the member object after `"phi_threshold_effective"` in WATCH order, null for self/non-seed/never-re-joined, numbers for a re-joined seed in the table (streak/wait/due 0 while ALIVE, timestamp kept, age ageing/clamped), GC'd seeds only in the per-seed maps; covered by unit tests in `tests/test_control.c` and integration in `tests/test_rejoin.sh`, anchored exact-JSON regexes widened; 1.55.0.~~ Done in 1.55.0.
- ~~Cluster seed-rejoin next-due-in histogram: per-seed next-due times rode on every surface (1.53.0-1.55.0) but the cluster shape (are the retries about to fire, or did a seed just schedule a cap-length wait) needed client-side countdown and bucketing of every per-seed due time, and the count/backoff/failures/age histograms (1.43.0-1.45.0, 1.50.0) had no forward-looking sibling for the sixth per-seed field; current times until the next re-JOIN (due minus now) across seeds still in the table with a retry pending (never-re-joined, non-seed and recovered-and-reset members excluded, never at 0, since they have no time-until-next -- unlike the count/backoff/failures shapes where 0 is a real reading, and unlike the age shape where a recovered seed keeps ageing instead of dropping out; passed deadlines clamped to 0, SUSPECT/DEAD until GC, self excluded, a seed awaiting a retry GC'd or not yet joined contributing no sample so the summed waits can sit below the per-seed entries') now bucket raw on the backoff histogram's own bounds into <=0, (0,5000], (5000,10000], (10000,20000], (20000,30000], >30000 ms (bound in its own bucket, summing to members, remaining bucket never right of the scheduled bucket) as `metrics.seed_rejoin_next_due_in_ms_hist` in `JSON` (`_in_ms_hist` key, since plain `seed_rejoin_next_due_ms` is the per-seed object), `SEEDREJOINNEXTDUEINHIST` in `METRICS`, and cumulative `pulse_seed_rejoin_next_due_in_ms_hist` in `PROMETHEUS`, always present all-zero/0 when no seed in the table awaits a retry, a snapshot of the current remaining waits, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`, anchored exact-JSON/METRICS checks widened; 1.56.0.~~ Done in 1.56.0.
- ~~Per-seed seed-rejoin next-due-in breakdown: the cluster next-due-in histogram (1.56.0) bucketed the remaining waits but could not name which seed sits in which bucket, and naming it needed client-side countdown of every per-seed due time (1.53.0); the time still remaining until each pending seed's next re-JOIN (due minus now, clamped to 0 past the deadline -- due now/overdue or the second-truncated timestamp reading it early; only seeds with a retry pending, a recovered seed dropping out instead of reading a due-now 0, the histogram's exclusion rule, never-re-joined no entry, every pending seed riding even after GC unlike the histogram's table sample, first-rejoin order) now rides as `seed_rejoin_next_due_in_ms_by_seed=<id>=N,<id>=N` in `METRICS` (after the due times, `-` when nothing pending), `"seed_rejoin_next_due_in_ms":{"id":N}` in `JSON` (after `seed_rejoin_next_due_ms`, `{}` when nothing pending), and labelled `pulse_seed_rejoin_next_due_in_ms{seed="<id>"}` gauge in `PROMETHEUS` (HELP/TYPE, no samples when nothing pending), a snapshot walking left with the clock; covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`; 1.57.0.~~ Done in 1.57.0.
- ~~Per-member / SNAPSHOT seed-rejoin countdown: the remaining wait rode only the per-seed maps (1.57.0) and bucketed cluster-wide (1.56.0), so a JSON consumer filtering members[] had to join the maps by id and a watcher saw only the due time (1.54.0) to count down itself; the countdown now rides as `"seed_rejoin_next_due_in_ms"` on the JSON member object after `"seed_rejoin_next_due_ms"` (seventh per-member seed field) and live as trailing `seed_rejoin_next_due_in_ms=<n>` after `seed_rejoin_next_due_ms` on WATCH SNAPSHOT, pending-only (due minus now, clamped to 0 past the deadline; healed seed null/absent instead of a due-now 0 while its other six fields keep reset numbers, self/non-seed/never-re-joined null/absent, GC'd seed only in the per-seed maps), EVENT/persisted lines not freezing it yet since a frozen countdown goes stale at record time; covered by unit tests in `tests/test_control.c` and integration in `tests/test_rejoin.sh`, anchored exact-JSON checks widened; 1.58.0.~~ Done in 1.58.0.
- ~~Pending seed-retry count: the countdown maps (1.57.0) named each pending seed and the histogram (1.56.0) bucketed the waits, but "is any seed still unreachable" took counting map entries or labelled series client-side, and no surface carried the plain count the slow/quiet peer warnings have; how many seeds have a re-JOIN retry pending (the countdown maps' own pending gate, GC'd seeds included unlike the histogram's table sample, healed and never-re-joined seeds not counting, 0 emitted as a real nothing-pending reading) now rides as `seed_rejoin_pending=<n>` in `METRICS` (after the countdown map), `"seed_rejoin_pending":<n>` in the `JSON` metrics object (after the countdown object), and unlabelled `pulse_seed_rejoin_pending` gauge in `PROMETHEUS` (HELP/TYPE, always emitted); covered by unit tests in `tests/test_metrics.c`/`tests/test_control.c` and integration in `tests/test_rejoin.sh`, anchored exact-METRICS check widened; 1.59.0.~~ Done in 1.59.0.
- ~~Pending seed-retry count on STATUS: the count (1.59.0) rode METRICS/JSON/PROMETHEUS, but the one-line health checks an operator already polls (control `STATUS`) and greps (the periodic `STATUS` log line) still could not say a seed was unreachable without a second METRICS poll; the same count now trails both as `seed_rejoin_pending=<n>` after `total=` (same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always emitted as a real nothing-pending reading); covered by unit tests in `tests/test_control.c` (canned 0 and 1) and integration in `tests/test_rejoin.sh` (healed 0 on STATUS, dead 1 on STATUS and in the periodic log line); 1.60.0.~~ Done in 1.60.0.
- ~~Pending seed-retry count at the JSON top level: the count rode the JSON metrics object (1.59.0) and trails STATUS (1.60.0), but the JSON header -- which mirrors the STATUS fields id/uptime/alive/suspect/dead/total -- lacked it, so a header-only consumer (jq .seed_rejoin_pending, a streaming parse stopping before metrics) still had to dig into the metrics object; the same count now rides at the top level right after `"total"`, before `"members"` (metrics copy kept, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 0 anchored on total=4 and canned 1 before members) and integration in `tests/test_rejoin.sh` (healed 0 and dead 1 at the top level); 1.61.0.~~ Done in 1.61.0.
- ~~Pending seed-retry count on the WATCH header: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0) and rides the JSON header (1.61.0), but a watcher connecting mid-incident still needed a second poll to learn whether any seed was unreachable, the per-member SNAPSHOT seed fields naming each seed rather than the cluster total; the same count now trails the `OK watching` header as `seed_rejoin_pending=<n>` before the SNAPSHOT lines (cluster state once on the header, not repeated per SNAPSHOT/EVENT line, same ledger as the snapshot counters, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present, connect-time snapshot); covered by unit tests in `tests/test_control.c` (canned 1 and canned 0 headers, other streams widened) and integration in `tests/test_rejoin.sh` (healed 0 and dead 1 on the header), anchored watch shell header checks widened; 1.62.0.~~ Done in 1.62.0.
- ~~Pending seed-retry count on the WATCH heartbeat: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0), rides the JSON header (1.61.0) and trails the WATCH header at connect time (1.62.0), but a watcher already connected when a seed became unreachable or healed still needed a reconnect or a second poll, the header being a connect-time snapshot and a quiet stream sending no EVENT when a retry starts; the same count now trails the idle heartbeat as `HEARTBEAT <unix-seconds> seed_rejoin_pending=<n>`, read fresh from the metrics ledger at heartbeat time (paused streams included, same line), so the count moves on the next heartbeat without reconnecting (same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present, no sequence number, regardless of filter); covered by unit tests in `tests/test_control.c` (canned 1 header and both heartbeats) and integration in `tests/test_watch_heartbeat.sh` (healthy 0) and `tests/test_rejoin.sh` (dead seed heartbeat 1); 1.63.0.~~ Done in 1.63.0.
- ~~Pending seed-retry count on the WATCH GAP line: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0), rides the JSON header (1.61.0), trails the WATCH header at connect time (1.62.0) and the idle heartbeat read fresh (1.63.0), but the GAP line -- the other stream-control line, telling a reconnecting watcher its resume point was evicted -- said nothing about seed health; both GAP lines (replay gap at stream start and first-wait gap) now trail `GAP <requested> <oldest> seed_rejoin_pending=<n>`, read fresh at GAP time, seq fields keeping their positions (same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 1 and canned 0 GAP lines) and integration in `tests/test_watch_event_log_cap.sh` (anchored GAP trailing 0), first-wait GAP sharing the formatter, not separately exercised; 1.64.0.~~ Done in 1.64.0.
- ~~Pending seed-retry count on the WATCH ERR gap and OK paused/resumed lines: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0), rides the JSON header (1.61.0), trails the WATCH header at connect time (1.62.0), the idle heartbeat read fresh (1.63.0) and the GAP line read fresh (1.64.0), but the remaining stream-control lines said nothing about seed health -- the final ERR gap line a dropped/resumed-past-the-ring consumer reads before reconnecting, and the one-shot OK paused/resumed replies to an operator on a separate connection; both now trail `seed_rejoin_pending=<n>` read fresh (`ERR gap: events lost, reconnect seed_rejoin_pending=<n>`, `OK paused|resumed <session> seed_rejoin_pending=<n>`, existing text/session field keeping their positions, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 1 on all four pause/resume replies) and integration in `tests/test_watch_backpressure.sh` (healthy 0 on pause/resume replies and anchored ERR gap line), first-wait ERR gap sharing the formatter, not separately exercised; 1.65.0.~~ Done in 1.65.0.
- ~~Pending seed-retry count on every remaining ERR reply: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0), rides the JSON header (1.61.0), trails the WATCH header at connect time (1.62.0), the idle heartbeat read fresh (1.63.0), the GAP line read fresh (1.64.0) and the ERR gap / OK paused/resumed lines read fresh (1.65.0), but every other refusal said nothing about seed health -- LEAVE/META/RELOAD errors, WATCH pause/resume and filter refusals, watch-not-supported, empty and unknown commands; every ERR reply now trails `seed_rejoin_pending=<n>` read fresh (`ERR <reason> seed_rejoin_pending=<n>`, existing ERR text keeping its position as the prefix, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 1 on unknown/empty, LEAVE, META, RELOAD, pause/resume and filter refusals, canned 0 where each family is exercised) and integration in `tests/test_control.sh`, `tests/test_meta.sh`, `tests/test_reload.sh`, `tests/test_watch_backpressure.sh`, `tests/test_watch_filter.sh`, `tests/test_watch_replay.sh` and `tests/test_watch_state_filter.sh` (healthy 0); 1.66.0.~~ Done in 1.66.0.
- ~~Pending seed-retry count on the OK LEAVE/META/RELOAD replies: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0), rides the JSON header (1.61.0), trails the WATCH header at connect time (1.62.0), the idle heartbeat read fresh (1.63.0), the GAP line read fresh (1.64.0), the ERR gap / OK paused/resumed lines read fresh (1.65.0) and every ERR reply read fresh (1.66.0), but the three one-shot success replies said nothing about seed health -- a successful LEAVE, META or RELOAD, the replies an operator driving the cluster mid-incident actually reads; those OK replies now trail `seed_rejoin_pending=<n>` read fresh (`OK <id> seed_rejoin_pending=<n>`, `OK <key=value> seed_rejoin_pending=<n>`, `OK peers=N added=A dropped=D kept=K bad=B seed_rejoin_pending=<n>`, existing OK text keeping its position as the prefix, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 1 on all three OK replies, canned 0 on RELOAD) and integration in `tests/test_control.sh`, `tests/test_meta.sh`, `tests/test_reload.sh`, `tests/test_peerfile_metrics.sh`, `tests/test_watch.sh` and `tests/test_watch_backpressure.sh` (healthy 0, peerfile-metrics trailer shape with count 1); 1.67.0.~~ Done in 1.67.0.
- ~~Pending seed-retry count on the MEMBERS/PEERS END lines: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0), rides the JSON header (1.61.0), trails the WATCH header at connect time (1.62.0), the idle heartbeat read fresh (1.63.0), the GAP line read fresh (1.64.0), the ERR gap / OK paused/resumed lines read fresh (1.65.0), every ERR reply read fresh (1.66.0) and the OK LEAVE/META/RELOAD replies read fresh (1.67.0), but the two plain listing replies still ended in a bare END, so listing the table mid-incident said nothing about seed health; both listings now end `END seed_rejoin_pending=<n>` read fresh (END keeping its position as the prefix, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 1 on both END lines, canned 0 on empty MEMBERS and empty/canned PEERS) and integration in `tests/test_control.sh`, `tests/test_ipv6.sh` (healthy MEMBERS 0) and `tests/test_peers.sh` (PEERS END trailer shape); 1.68.0.~~ Done in 1.68.0.
- ~~Pending seed-retry count on the WATCH snapshot END line: the count rode METRICS/JSON/PROMETHEUS (1.59.0), trails STATUS (1.60.0), rides the JSON header (1.61.0), trails the WATCH header at connect time (1.62.0), the idle heartbeat read fresh (1.63.0), the GAP line read fresh (1.64.0), the ERR gap / OK paused/resumed lines read fresh (1.65.0), every ERR reply read fresh (1.66.0), the OK LEAVE/META/RELOAD replies read fresh (1.67.0) and the MEMBERS/PEERS END lines read fresh (1.68.0), but the WATCH snapshot still closed with a bare END, so a consumer keying off the snapshot terminator rather than retaining the header got no seed-health reading at the bracket's close; the snapshot now ends `END seed_rejoin_pending=<n>` read fresh at the close (differing from the header only if a retry started or healed mid-snapshot, END keeping its position as the prefix, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 1 and canned 0 snapshot END lines, other streams' END needles widened) and integration in `tests/test_watch.sh` (healthy 0), other watch shell END waits widened to the trailer shape; 1.69.0.~~ Done in 1.69.0.
- ~~Pending seed-retry count on the STATUS/METRICS/JSON/PROMETHEUS END lines: the MEMBERS/PEERS END lines carried it read fresh (1.68.0) and the WATCH snapshot END line read fresh (1.69.0), but the four one-shot summary replies still closed with a bare END, so a consumer keying off their terminator got no seed-health reading at the reply's close; all four now end `END seed_rejoin_pending=<n>` read fresh (END keeping its position as the prefix, same pending gate, GC'd seeds included, healed/never-re-joined not counting, 0 always present); covered by unit tests in `tests/test_control.c` (canned 1 on all four END lines, canned 0 where each reply is exercised) and integration in `tests/test_control.sh`, `tests/test_meta.sh` and `tests/test_prometheus.sh` (healthy 0); 1.70.0.~~ Done in 1.70.0.
- ~~Seed-rejoin next-due-in countdown on WATCH EVENT lines: the countdown rode the per-seed maps (1.57.0), the JSON member object and live SNAPSHOT lines (1.58.0), and the pending count froze on EVENT lines (1.71.0), but an EVENT for a down seed carried only the next-due deadline (1.54.0), so a replay consumer subtracted the event time from it to learn how soon the retry was due at the transition; an EVENT whose member seed had a retry pending now trails `seed_rejoin_next_due_in_ms=<n>` after `seed_rejoin_next_due_ms` and before `seed_rejoin_pending`, frozen at record time (due minus wall-clock now, clamped to 0 past the deadline), persisted events file included, pending-only matching SNAPSHOT (healed seed absent, never a due-now 0, self/non-seed/never-re-joined absent, pre-1.72.0 lines load -1); covered by unit tests in `tests/test_control.c` (7000 ms save/load round-trip, 5000 ms live EVENT) and integration in `tests/test_seed_rejoin_event_log.sh` (pending EVENT + persisted carry it, healed SNAPSHOT/self do not), anchored EVENT regexes widened; 1.72.0.~~ Done in 1.72.0.
- ~~Effective phi threshold on WATCH EVENT/SNAPSHOT: `phi_threshold_effective` rode only per member in JSON (1.1.0), so a watcher saw a SUSPECTED phi with no bar it crossed and a replay read the floor the envelope reset left behind; it now trails SNAPSHOT live and freezes on EVENT lines and the persisted events file (after seed_rejoin_next_due_in_ms, before seed_rejoin_pending), --phi-adaptive only, non-self, floor before any envelope is learned, absent when not adapting or on pre-1.73.0 lines, a locally raised SUSPECTED freezing the firing threshold; covered by unit tests in tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.73.0.~~ Done in 1.73.0.
- ~~Effective phi threshold in METRICS: `phi_threshold_effective` rode per member in JSON (1.1.0) and on WATCH SNAPSHOT/EVENT (1.73.0), but METRICS showed each peer's PHI line against only the flat `phi_threshold=` floor; METRICS now carries one `PHITHRESHOLDEFFECTIVE <id> <value>` line per non-self member after the PHI lines, same value/gate as JSON/WATCH (--phi-adaptive only, floor before any envelope is learned, DEAD keeps its last bar until GC, absent when not adapting); covered by unit tests in tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.74.0.~~ Done in 1.74.0.
- ~~Effective phi threshold in PROMETHEUS: `phi_threshold_effective` rode per member in JSON (1.1.0), on WATCH SNAPSHOT/EVENT (1.73.0) and in METRICS (1.74.0), but a scraper alerting on `pulse_member_phi` had only the flat `pulse_phi_threshold` floor; PROMETHEUS now carries a `pulse_member_phi_threshold_effective{member}` gauge per non-self member after `pulse_member_phi`, same value/gate as JSON/WATCH/METRICS (--phi-adaptive only, floor before any envelope is learned, DEAD keeps its last bar until GC, absent entirely HELP/TYPE included when not adapting); covered by unit tests in tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.75.0.~~ Done in 1.75.0.
- ~~Cluster effective-threshold histogram: the adaptive bar rode per member on every surface (JSON 1.1.0, WATCH 1.73.0, METRICS 1.74.0, PROMETHEUS gauge 1.75.0) but the cluster shape (how much of the cluster is judged above the floor right now) needed client-side bucketing of every member, and the cluster phi histogram (1.35.0) had no threshold-side sibling; current bars across every non-self member (no heartbeat history needed, floor before any envelope is learned, DEAD until GC, self excluded) now bucket raw into <=2, (2,4], (4,6], (6,8], (8,10], >10 (8 the default floor, (8,10] a lifted bar, >10 a floor above the default, bound in its own bucket, summing to members) as `metrics.phi_threshold_effective` in `JSON` (after `phi`), `PHITHRESHOLDEFFECTIVEHIST` in `METRICS` (after the per-member lines), and cumulative `pulse_phi_threshold_effective` in `PROMETHEUS` (after the per-member gauge), always present all-zero/0 when not adapting, a snapshot of current bars not a lifetime counter, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_phi_adaptive.sh`; 1.76.0.~~ Done in 1.76.0.
- ~~Cluster envelope-headroom histogram: the cluster effective-threshold histogram (1.76.0) showed where the bars sit but not how much spare each peer is judged with, and the healthy envelope rides on no surface so bar-minus-envelope could not even be derived client-side; current headroom across every non-self member (no heartbeat history needed, envelope 0 reading the floor, DEAD until GC, self excluded) now buckets raw into <=2, (2,3], (3,4], (4,6], (6,8], >8 (<=2 the 2.0 margin itself, an envelope-driven bar, bound in its own bucket, summing to members) as `metrics.phi_envelope_headroom` in `JSON` (after `phi_threshold_effective`), `PHIENVELOPEHEADROOMHIST` in `METRICS` (after `PHITHRESHOLDEFFECTIVEHIST`), and cumulative `pulse_phi_envelope_headroom` in `PROMETHEUS` (after `pulse_phi_threshold_effective`), always present all-zero/0 when not adapting, a snapshot of current headroom not a lifetime counter, no per-member SNAPSHOT/EVENT field; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_phi_adaptive.sh`; 1.77.0.~~ Done in 1.77.0.
- ~~Per-member effective-threshold history: the bar rode live per member on every surface and froze on EVENT lines, but how a peer's bar climbed and decayed over the last probe cycles (the sampled-history treatment phi 0.47.0 and probe rate 0.71.0 already have) was not kept, so a bar that only just lifted read the same as one lifted for a minute; the prober now samples the bar once per cycle while ALIVE under the adaptive gate into the same 16-sample ring shape and `JSON` rides it as `phi_threshold_effective_history` [[age_ms, bar], ...] after `phi_threshold_effective` (null not adapting/self, [] unsampled, frozen SUSPECT/DEAD until GC); covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_phi_adaptive.sh`; 1.78.0.~~ Done in 1.78.0.
- ~~Per-member effective-threshold history summary: the sampled bars ride as a list in `JSON` (1.78.0) but no summary (latest/max/samples, the phi_history treatment in METRICS/PROMETHEUS) or raw buckets ride anywhere, so a text/scraper consumer cannot alert on a bar that lifted without parsing the list; the summary now rides beside the other history summaries under the adaptive gate as `PHITHRESHOLDEFFECTIVEHISTORY <id> <latest> <max> <samples> [raw]` in `METRICS` (after `PHIHIST`, cluster bounds) and `pulse_member_phi_threshold_effective_history_latest`/`_max`/`_samples` plus the cumulative `pulse_member_phi_threshold_effective_history` histogram in `PROMETHEUS` (after `pulse_member_phi_history`), sampled-only, frozen SUSPECT/DEAD until GC, absent HELP/TYPE included when not adapting; covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_phi_adaptive.sh`; 1.79.0.~~ Done in 1.79.0.
- ~~Per-member effective-threshold history on WATCH: the sampled bars ride in `JSON` (1.78.0) and summarised in `METRICS`/`PROMETHEUS` (1.79.0), but a watcher sees only the live/frozen bar on `SNAPSHOT`/`EVENT` lines, so how the bar climbed before a suspicion is invisible on the stream; the summary now trails `SNAPSHOT` live as `phi_threshold_effective_hist=<latest> <max> <samples>` plus `phi_threshold_effective_hist_buckets=[raw]` after the live bar and freezes on `EVENT`/persisted lines after `phi_threshold_effective`, before `seed_rejoin_pending`, under the adaptive gate, sampled-only, frozen SUSPECT/DEAD until GC, absent when not adapting/unsampled or on pre-1.80.0 lines, like `phi_hist`; covered by unit tests in tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.80.0.~~ Done in 1.80.0.
- ~~Per-member effective-threshold history list on WATCH: the summary rides `SNAPSHOT`/`EVENT` (1.80.0) but the sampled pairs themselves ride only in `JSON` (1.78.0), so a watcher cannot see when each lift landed or how fast the bar decayed, the way `phi_hist_list` (0.97.0) shows for phi; the list now trails `SNAPSHOT` live as `phi_threshold_effective_hist_list=[[age_ms,bar],...]` after the summary buckets and freezes on `EVENT`/persisted lines after the buckets, before `seed_rejoin_pending`, under the adaptive gate, sampled-only, frozen SUSPECT/DEAD until GC, absent when not adapting/unsampled or on pre-1.81.0 lines, malformed persisted lists dropped whole, WATCH/persisted buffers 8192, like `phi_hist_list`; covered by unit tests in tests/test_member.c/tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.81.0.~~ Done in 1.81.0.
- ~~Per-member envelope-headroom history in JSON: headroom rides only as a cluster histogram (1.77.0) and the sampled bar history (1.78.0-1.81.0) cannot show how much spare each sample was judged with, since the envelope itself is on no surface; the prober now samples headroom beside the bar at the same instant and `JSON` rides it per member as `phi_envelope_headroom_history` [[age_ms, headroom], ...] after `phi_threshold_effective_history` (ages pairing sample for sample, floor before any envelope, exactly the 2.0 margin once the envelope lifts the bar, null not adapting/self, [] unsampled, frozen SUSPECT/DEAD until GC); covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_phi_adaptive.sh`, exact-shape JSON checks in `tests/test_control.sh`/`tests/test_meta.sh`/`tests/test_rejoin.sh` widened; 1.82.0.~~ Done in 1.82.0.
- ~~Per-member envelope-headroom history summary: the sampled headrooms rode as a list in `JSON` (1.82.0) but no summary or raw buckets rode anywhere, so a text/scraper consumer could not alert on a peer judged at its margin without parsing the list; `METRICS` now carries `PHIENVELOPEHEADROOMHISTORY <id> <latest> <min> <samples> [raw]` after `PHITHRESHOLDEFFECTIVEHISTORY` and `PROMETHEUS` the `pulse_member_phi_envelope_headroom_history_latest`/`_min`/`_samples` gauges plus cumulative histogram after the threshold-history summary, raw/cumulative buckets on the cluster headroom bounds <=2, (2,3], (3,4], (4,6], (6,8], >8, sampled-only, frozen SUSPECT/DEAD until GC, absent HELP/TYPE included when not adapting, like the threshold-history summary (1.79.0) with minimum instead of maximum (headroom fails downward); covered by unit tests in `tests/test_member.c`/`tests/test_control.c` and integration in `tests/test_phi_adaptive.sh`; 1.83.0.~~ Done in 1.83.0.
- ~~Per-member envelope-headroom history summary on WATCH: the sampled headrooms ride in `JSON` (1.82.0) and summarised in `METRICS`/`PROMETHEUS` (1.83.0), but a watcher sees only the live/frozen bar and its history on `SNAPSHOT`/`EVENT` lines, so how much spare the peer was judged with before a suspicion is invisible on the stream; the summary now trails `SNAPSHOT` live as `phi_envelope_headroom_hist=<latest> <min> <samples>` plus `phi_envelope_headroom_hist_buckets=[raw]` after the threshold-history list and freezes on `EVENT`/persisted lines after the list, before `seed_rejoin_pending`, under the adaptive gate, sampled-only, frozen SUSPECT/DEAD until GC, absent when not adapting/unsampled or on pre-1.84.0 lines, like the threshold-history summary (1.80.0) with minimum instead of maximum; covered by unit tests in tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.84.0.~~ Done in 1.84.0.
- ~~Per-member envelope-headroom history list on WATCH: the summary rides `SNAPSHOT`/`EVENT` (1.84.0) but the sampled pairs themselves ride only in `JSON` (1.82.0), so a watcher cannot see when the spare tightened to the margin or how fast it recovered, the way `phi_threshold_effective_hist_list` (1.81.0) shows for the bar; the list now trails on `SNAPSHOT` live and freezes on `EVENT`/persisted lines after the summary buckets, before `seed_rejoin_pending`, under the adaptive gate, sampled-only, frozen SUSPECT/DEAD until GC, absent when not adapting/unsampled or on pre-1.85.0 lines, malformed persisted lists dropped whole, like the threshold-history list (1.81.0).; covered by unit tests in tests/test_member.c/tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.85.0.~~ Done in 1.85.0.
- ~~Per-member time-at-margin in JSON: the headroom history rode every surface (1.82.0-1.85.0) but how long a peer has been judged at its 2.0 margin was still a client-side count over the list; `JSON` now carries `phi_envelope_headroom_margin_samples`/`phi_envelope_headroom_margin_share` (four decimals) after `phi_envelope_headroom_history`, exact-margin samples only (the <=2 bucket's count), under the adaptive gate, sampled-only, frozen SUSPECT/DEAD until GC, null when not adapting/unsampled; covered by unit tests in tests/test_member.c/tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.86.0.~~ Done in 1.86.0.
- ~~Per-member time-at-margin on METRICS/PROMETHEUS: the count/share ride in `JSON` (1.86.0) but a text/scraper consumer still cannot alert on a peer living at its margin without parsing JSON; carry them like the other history summaries (`PHIENVELOPEHEADROOMMARGIN <id> <samples> <share>` in `METRICS`, `pulse_member_phi_envelope_headroom_margin_samples`/`_share` gauges in `PROMETHEUS`), under the adaptive gate, sampled-only, frozen SUSPECT/DEAD until GC, absent HELP/TYPE included when not adapting; covered by unit tests in tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.87.0.~~ Done in 1.87.0.
- ~~Per-member time-at-margin on WATCH: the count/share ride in `JSON` (1.86.0) and `METRICS`/`PROMETHEUS` (1.87.0) but a watcher sees only the headroom summary/list on `SNAPSHOT`/`EVENT` lines, so how long the peer had been judged at its margin before a suspicion is invisible on the stream; trail `SNAPSHOT` live as `phi_envelope_headroom_margin=<samples> <share>` after the headroom list and freeze on `EVENT`/persisted lines before `seed_rejoin_pending`, under the adaptive gate, sampled-only, frozen SUSPECT/DEAD until GC, absent when not adapting/unsampled or on pre-1.88.0 lines, like the headroom summary (1.84.0).; covered by unit tests in tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.88.0.~~ Done in 1.88.0.
- ~~Cluster time-at-margin: time at margin rides per member on every surface (1.86.0-1.88.0) but how much of the cluster is judged at its margin right now is still a client-side sum over members; aggregate the sampled windows cluster-wide (members, margin samples, samples, share) as `metrics.phi_envelope_headroom_margin` in `JSON`, one `PHIENVELOPEHEADROOMMARGINHIST`-style line in `METRICS` and gauges in `PROMETHEUS`, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, always present all-zero when not adapting, cluster-level so no per-member SNAPSHOT/EVENT field, like the cluster headroom histogram (1.77.0); covered by unit tests in tests/test_member.c/tests/test_control.c and integration in tests/test_phi_adaptive.sh; 1.89.0.~~ Done in 1.89.0.
- ~~Cluster time-at-margin on WATCH: the aggregate rides in `JSON`/`METRICS`/`PROMETHEUS` (1.89.0) but a watcher still sums the per-member margin fields itself to learn how much of the cluster was judged at its margin; trail the aggregate on the `WATCH` header at connect time (and read fresh on the snapshot `END` line), under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, always present all-zero when not adapting, cluster-level so no per-member `SNAPSHOT`/`EVENT` field, like the pending seed-retry count on the `WATCH` header/END (1.62.0/1.69.0).~~ Done in 1.90.0 (adaptive-gated on `WATCH`, absent when not adapting like the per-member margin field 1.88.0, all-zero while adapting before any sample).
- ~~Cluster time-at-margin on EVENT: the aggregate trails the `WATCH` header/`END` at connect time (1.90.0) but a replayed `SUSPECTED`/`DEAD` still cannot show how much of the cluster was judged at its margin when the transition happened; freeze `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on `EVENT`/persisted lines after the per-member margin field and before `seed_rejoin_pending`, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, cluster-level so it rides every event while adapting (all-zero before any sample), absent when not adapting or on pre-1.91.0 persisted lines, like the pending seed-retry count frozen on `EVENT` (1.71.0).~~ Done in 1.91.0.
- ~~Cluster time-at-margin on HEARTBEAT/GAP: the aggregate freezes on `EVENT` (1.91.0) and trails the `WATCH` header/`END` (1.90.0), but an idle watcher between events still cannot tell whether the cluster drifted to its margin without polling or reconnecting; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on `HEARTBEAT`/`GAP` lines after `seed_rejoin_pending`, read fresh, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, absent when not adapting, like the pending seed-retry count on those lines (1.63.0/1.64.0).~~ Done in 1.92.0.
- ~~Cluster time-at-margin on the ERR gap / OK paused-resumed lines: the aggregate trails the `WATCH` header/`END` (1.90.0), freezes on `EVENT` (1.91.0) and trails `HEARTBEAT`/`GAP` read fresh (1.92.0), but the remaining stream-control lines say nothing about it -- the final `ERR gap` line a dropped/resumed-past-the-ring consumer reads before reconnecting, and the one-shot `OK paused`/`resumed` replies to an operator on a separate connection; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on both after `seed_rejoin_pending`, read fresh, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, absent when not adapting, like the pending seed-retry count on those lines (1.65.0).~~ Done in 1.93.0.
- ~~Cluster time-at-margin on the OK LEAVE/META/RELOAD replies: the aggregate now trails every WATCH stream-control line (1.90.0-1.93.0), but the one-shot success replies an operator driving the cluster mid-incident reads -- `OK <id>`, `OK <key=value>`, `OK peers=N ...` -- say nothing about how much of the cluster is judged at its margin; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on all three after `seed_rejoin_pending`, read fresh at reply time, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, absent when not adapting, like the pending seed-retry count on those replies (1.67.0).~~ Done in 1.94.0.
- ~~Cluster time-at-margin on the ERR replies: the aggregate trails the WATCH stream-control lines (1.90.0-1.93.0) and the OK LEAVE/META/RELOAD replies (1.94.0), but every other refusal -- unknown/empty commands, LEAVE/META/RELOAD errors, WATCH pause/resume and filter refusals -- says nothing about how much of the cluster is judged at its margin, and the operator who just mistyped a command mid-incident is exactly who needs it without a second poll; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on all ERR replies after `seed_rejoin_pending`, read fresh at reply time, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, absent when not adapting, like the pending seed-retry count on those replies (1.66.0; the ERR gap line already trails it, 1.93.0, and must not gain it twice).~~ Done in 1.95.0.
- ~~Cluster time-at-margin on the one-shot END lines: the aggregate trails the WATCH stream-control lines (1.90.0-1.93.0), the OK LEAVE/META/RELOAD replies (1.94.0) and every ERR reply (1.95.0), but the one-shot listings still close with a plain `END seed_rejoin_pending=<n>` -- MEMBERS/PEERS (1.68.0) and STATUS/METRICS/JSON/PROMETHEUS (1.70.0) -- so a consumer keying off the terminator rather than the body gets no margin reading at the reply's close, and MEMBERS/PEERS/STATUS carry no aggregate in their bodies at all; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on those END lines after `seed_rejoin_pending`, read fresh at reply close, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, absent when not adapting, like the pending seed-retry count on those lines (1.68.0/1.70.0; the WATCH snapshot END already trails it, 1.90.0, and must not gain it twice).~~ Done in 1.96.0.
- ~~Cluster time-at-margin on the STATUS body line: the aggregate now trails every one-shot END line (1.96.0), but the STATUS line itself -- the one line a health-check consumer parses, which already carries seed_rejoin_pending in its body (1.60.0) -- still says nothing about how much of the cluster is judged at its margin, so a first-line-only consumer must read to the terminator; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on the STATUS line after `seed_rejoin_pending`, read fresh at reply time, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, absent when not adapting, like the pending seed-retry count on that line (1.60.0; the END line keeps its own copy, 1.96.0, read at reply close).~~ Done in 1.97.0.
- ~~Cluster time-at-margin at the JSON top level: the aggregate now trails the STATUS body line (1.97.0), and the JSON header mirrors the STATUS fields with seed_rejoin_pending at the top level (1.61.0), but the cluster margin still lives only inside the metrics object (1.89.0, always present, all zeros when not adapting), so a header-only consumer must dig into metrics; add `phi_envelope_headroom_margin_cluster` at the top level after `seed_rejoin_pending`, before `members`, mirroring the STATUS reading -- sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, null when not adapting (the metrics-object copy is kept).~~ Done in 1.98.0.
- ~~Cluster time-at-margin on the periodic log STATUS line: the aggregate now rides the JSON top level (1.98.0) and trails the control STATUS body line (1.97.0), but the node's own periodic log line -- the one an operator tailing the log without a control connection reads, which already trails seed_rejoin_pending -- still says nothing about how much of the cluster is judged at its margin; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on that log line after `seed_rejoin_pending`, read from the same snapshot as the counts, under the adaptive gate, sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero while adapting before any sample, absent when not adapting, like the pending seed-retry count on that line.~~ Done in 1.99.0.
- Cluster time-at-margin on the ADAPTIVE log line: the aggregate now trails the periodic log STATUS line (1.99.0), but the ADAPTIVE line the node logs when its probe interval adapts -- the other log line an operator tailing an adapting node reads -- still says nothing about how much of the cluster is judged at its margin at the moment the interval changed; trail `phi_envelope_headroom_margin_cluster=<members> <margin_samples> <samples> <share>` on that line, read fresh when it fires, under the adaptive gate (the line only fires while adapting), sampled members only, DEAD keeping its frozen window until GC, self excluded, all-zero before any sample.
