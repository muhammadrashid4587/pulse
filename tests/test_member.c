/* Unit tests for the membership table (no networking). */
#include <math.h>
#include <stdio.h>
#include <string.h>

#include "member.h"

static int checks = 0, failures = 0;

#define CHECK(cond) do { \
    checks++; \
    if (!(cond)) { \
        failures++; \
        printf("FAIL line %d: %s\n", __LINE__, #cond); \
    } \
} while (0)

static struct sockaddr_storage addr(const char *id) {
    struct sockaddr_storage a;
    if (member_parse_addr(id, &a) != 0) {
        memset(&a, 0, sizeof a);
    }
    return a;
}

int main(void) {
    member_table_t t;
    member_table_init(&t);
    int64_t now = 1000;

    /* add / find / address round-trip */
    struct sockaddr_storage a1 = addr("127.0.0.1:17101");
    member_t *m = member_add(&t, "127.0.0.1:17101", &a1, 1);
    CHECK(m != NULL);
    CHECK(t.count == 1);
    CHECK(member_find(&t, "127.0.0.1:17101") == m);
    CHECK(member_find(&t, "127.0.0.1:17102") == NULL);
    char idbuf[PULSE_ID_LEN];
    member_format_id(&a1, idbuf, sizeof idbuf);
    CHECK(strcmp(idbuf, "127.0.0.1:17101") == 0);
    CHECK(member_parse_addr("not-an-address", &a1) != 0);
    CHECK(member_parse_addr("127.0.0.1:99999", &a1) != 0);
    /* adding the same id twice returns the existing entry */
    CHECK(member_add(&t, "127.0.0.1:17101", &a1, 5) == m);
    CHECK(t.count == 1);
    CHECK(m->incarnation == 1); /* re-add does not bump incarnation */

    /* merge: a new member via gossip */
    struct sockaddr_storage a2 = addr("127.0.0.1:17102");
    int r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17102", &a2, 1,
                         MEMBER_ALIVE, now);
    CHECK(r & MERGE_NEW);
    CHECK(t.count == 2);

    /* merge: higher incarnation wins, even to a worse state */
    r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17102", &a2, 2,
                     MEMBER_SUSPECT, now);
    CHECK(r & MERGE_CHANGED);
    CHECK(member_find(&t, "127.0.0.1:17102")->state == MEMBER_SUSPECT);
    CHECK(member_find(&t, "127.0.0.1:17102")->incarnation == 2);

    /* merge: lower incarnation is ignored */
    r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17102", &a2, 1,
                     MEMBER_ALIVE, now);
    CHECK(r == MERGE_NONE);
    CHECK(member_find(&t, "127.0.0.1:17102")->state == MEMBER_SUSPECT);

    /* merge: same incarnation, worse state wins (SUSPECT -> DEAD) */
    r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17102", &a2, 2,
                     MEMBER_DEAD, now);
    CHECK(r & MERGE_CHANGED);
    CHECK(member_find(&t, "127.0.0.1:17102")->state == MEMBER_DEAD);

    /* merge: same incarnation, better state does NOT win (DEAD stays) */
    r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17102", &a2, 2,
                     MEMBER_ALIVE, now);
    CHECK(r == MERGE_NONE);
    CHECK(member_find(&t, "127.0.0.1:17102")->state == MEMBER_DEAD);

    /* gossip about self: SUSPECT at our incarnation must be refuted */
    r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17101", &a1, 1,
                     MEMBER_SUSPECT, now);
    CHECK(r & MERGE_SELF_SUSPECTED);
    CHECK(member_find(&t, "127.0.0.1:17101")->state == MEMBER_ALIVE);
    /* gossip about self at a lower incarnation is stale, ignore it */
    r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17101", &a1, 1,
                     MEMBER_DEAD, now);
    CHECK(r & MERGE_SELF_SUSPECTED); /* inc 1 >= our inc 1, still refutable */
    member_t *self = member_find(&t, "127.0.0.1:17101");
    self->incarnation = 5;
    r = member_merge(&t, "127.0.0.1:17101", "127.0.0.1:17101", &a1, 1,
                     MEMBER_DEAD, now);
    CHECK(r == MERGE_NONE); /* stale: inc 1 < our inc 5 */

    /* mark_suspect / mark_dead / mark_alive transitions */
    struct sockaddr_storage a3 = addr("127.0.0.1:17103");
    member_add(&t, "127.0.0.1:17103", &a3, 1);
    CHECK(member_mark_suspect(&t, "127.0.0.1:17103", now) == 1);
    CHECK(member_mark_suspect(&t, "127.0.0.1:17103", now) == 0); /* already */
    CHECK(member_mark_dead(&t, "127.0.0.1:17103", now) == 1);
    CHECK(member_mark_dead(&t, "127.0.0.1:17103", now) == 0); /* already */
    CHECK(member_mark_suspect(&t, "127.0.0.1:17103", now) == 0); /* dead stays */
    CHECK(member_mark_alive(&t, "127.0.0.1:17103", &a3, 1, now) == 1); /* revive */
    CHECK(member_find(&t, "127.0.0.1:17103")->state == MEMBER_ALIVE);
    CHECK(member_mark_alive(&t, "127.0.0.1:17103", &a3, 1, now) == 0);
    CHECK(member_mark_suspect(&t, "127.0.0.1:17999", now) == 0); /* unknown */
    CHECK(member_mark_dead(&t, "127.0.0.1:17999", now) == 0);

    /* counts and random peer selection */
    CHECK(member_count_state(&t, MEMBER_ALIVE) == 2); /* .101, .103 */
    CHECK(member_count_state(&t, MEMBER_DEAD) == 1);  /* .102 */
    CHECK(member_count_state(&t, MEMBER_SUSPECT) == 0);
    for (int i = 0; i < 20; i++) {
        member_t *p = member_random_peer(&t, "127.0.0.1:17101");
        CHECK(p != NULL);
        CHECK(strcmp(p->id, "127.0.0.1:17101") != 0); /* never self */
        CHECK(p->state != MEMBER_DEAD);               /* never dead */
    }
    /* a table with only self + dead has no peer */
    member_table_t t2;
    member_table_init(&t2);
    member_add(&t2, "127.0.0.1:17101", &a1, 1);
    member_add(&t2, "127.0.0.1:17102", &a2, 1);
    member_mark_dead(&t2, "127.0.0.1:17102", now);
    CHECK(member_random_peer(&t2, "127.0.0.1:17101") == NULL);

    /* indirect-probe relays (1.2.0): ALIVE first, SUSPECT only to
     * fill, never DEAD, never self, never the target, no duplicates */
    member_table_t tRelay;
    member_table_init(&tRelay);
    struct sockaddr_storage b1 = addr("127.0.0.1:17101");
    struct sockaddr_storage b2 = addr("127.0.0.1:17102");
    struct sockaddr_storage b3 = addr("127.0.0.1:17103");
    struct sockaddr_storage b4 = addr("127.0.0.1:17104");
    struct sockaddr_storage b5 = addr("127.0.0.1:17105");
    struct sockaddr_storage b6 = addr("127.0.0.1:17106");
    struct sockaddr_storage b7 = addr("127.0.0.1:17107");
    member_add(&tRelay, "127.0.0.1:17101", &b1, 1); /* self */
    member_add(&tRelay, "127.0.0.1:17102", &b2, 1); /* target */
    member_add(&tRelay, "127.0.0.1:17103", &b3, 1); /* ALIVE */
    member_add(&tRelay, "127.0.0.1:17104", &b4, 1); /* ALIVE */
    member_add(&tRelay, "127.0.0.1:17105", &b5, 1);
    member_add(&tRelay, "127.0.0.1:17106", &b6, 1);
    member_add(&tRelay, "127.0.0.1:17107", &b7, 1);
    member_mark_suspect(&tRelay, "127.0.0.1:17105", now);
    member_mark_suspect(&tRelay, "127.0.0.1:17106", now);
    member_mark_dead(&tRelay, "127.0.0.1:17107", now);
    member_t *relays[4];
    /* two ALIVE peers besides the target: both picked every time,
     * SUSPECT and DEAD never chosen while an ALIVE peer is free */
    for (int i = 0; i < 20; i++) {
        int n = member_pick_relays(&tRelay, "127.0.0.1:17101",
                                   "127.0.0.1:17102", relays, 2);
        CHECK(n == 2);
        if (n == 2) {
            CHECK(relays[0] != relays[1]);
            int saw3 = 0, saw4 = 0;
            for (int j = 0; j < n; j++) {
                CHECK(relays[j]->state == MEMBER_ALIVE);
                if (strcmp(relays[j]->id, "127.0.0.1:17103") == 0) saw3 = 1;
                if (strcmp(relays[j]->id, "127.0.0.1:17104") == 0) saw4 = 1;
            }
            CHECK(saw3 && saw4);
        }
    }
    /* one ALIVE peer left: it is always picked, the second slot
     * falls back to a SUSPECT peer, never the DEAD one */
    member_mark_suspect(&tRelay, "127.0.0.1:17104", now);
    for (int i = 0; i < 20; i++) {
        int n = member_pick_relays(&tRelay, "127.0.0.1:17101",
                                   "127.0.0.1:17102", relays, 2);
        CHECK(n == 2);
        if (n == 2) {
            CHECK(relays[0] != relays[1]);
            int saw3 = 0, saw_suspect = 0;
            for (int j = 0; j < n; j++) {
                CHECK(relays[j]->state != MEMBER_DEAD);
                if (strcmp(relays[j]->id, "127.0.0.1:17103") == 0) saw3 = 1;
                if (relays[j]->state == MEMBER_SUSPECT) saw_suspect = 1;
            }
            CHECK(saw3 && saw_suspect);
        }
    }
    /* no ALIVE peer left: both slots are SUSPECT peers, still no DEAD */
    member_mark_suspect(&tRelay, "127.0.0.1:17103", now);
    for (int i = 0; i < 20; i++) {
        int n = member_pick_relays(&tRelay, "127.0.0.1:17101",
                                   "127.0.0.1:17102", relays, 2);
        CHECK(n == 2);
        if (n == 2) {
            CHECK(relays[0] != relays[1]);
            CHECK(relays[0]->state == MEMBER_SUSPECT);
            CHECK(relays[1]->state == MEMBER_SUSPECT);
        }
    }
    /* asking for more than the pool holds returns the whole pool:
     * four SUSPECT peers, none ALIVE, none DEAD */
    CHECK(member_pick_relays(&tRelay, "127.0.0.1:17101", "127.0.0.1:17102",
                             relays, 10) == 4);
    /* n == 0 picks nothing, and a table with only self, the target
     * and a DEAD peer has no relay at all */
    CHECK(member_pick_relays(&tRelay, "127.0.0.1:17101", "127.0.0.1:17102",
                             relays, 0) == 0);
    member_table_t tRelayEmpty;
    member_table_init(&tRelayEmpty);
    member_add(&tRelayEmpty, "127.0.0.1:17101", &b1, 1);
    member_add(&tRelayEmpty, "127.0.0.1:17102", &b2, 1);
    member_add(&tRelayEmpty, "127.0.0.1:17107", &b7, 1);
    member_mark_dead(&tRelayEmpty, "127.0.0.1:17107", now);
    CHECK(member_pick_relays(&tRelayEmpty, "127.0.0.1:17101", "127.0.0.1:17102",
                             relays, 2) == 0);

    /* garbage collection of DEAD entries (retention 60 s, tombstones 120 s) */
    member_table_t t3;
    member_table_init(&t3);
    struct sockaddr_storage a4 = addr("127.0.0.1:17104");
    struct sockaddr_storage a5 = addr("127.0.0.1:17105");
    struct sockaddr_storage a6 = addr("127.0.0.1:17106");
    member_add(&t3, "127.0.0.1:17104", &a4, 1);
    member_add(&t3, "127.0.0.1:17105", &a5, 1);
    member_add(&t3, "127.0.0.1:17106", &a6, 1);
    member_mark_dead(&t3, "127.0.0.1:17104", now); /* dead since 1000 */
    member_mark_suspect(&t3, "127.0.0.1:17105", now);
    char removed[8][PULSE_ID_LEN];
    /* before the retention expires, nothing is collected */
    CHECK(member_gc(&t3, now + 59999, 60000, 120000, removed, 8) == 0);
    CHECK(member_find(&t3, "127.0.0.1:17104") != NULL);
    /* at the retention boundary the DEAD entry goes, ALIVE/SUSPECT stay */
    CHECK(member_gc(&t3, now + 60000, 60000, 120000, removed, 8) == 1);
    CHECK(strcmp(removed[0], "127.0.0.1:17104") == 0);
    CHECK(member_find(&t3, "127.0.0.1:17104") == NULL);
    CHECK(t3.count == 2);
    CHECK(member_find(&t3, "127.0.0.1:17105") != NULL); /* SUSPECT kept */
    CHECK(member_find(&t3, "127.0.0.1:17106") != NULL); /* ALIVE kept */
    /* the tombstone blocks gossip from resurrecting it at the same inc */
    r = member_merge(&t3, "127.0.0.1:17106", "127.0.0.1:17104", &a4, 1,
                     MEMBER_DEAD, now + 60000);
    CHECK(r == MERGE_NONE);
    CHECK(member_find(&t3, "127.0.0.1:17104") == NULL);
    /* ... but a rejoin at a higher incarnation clears the tombstone */
    r = member_merge(&t3, "127.0.0.1:17106", "127.0.0.1:17104", &a4, 2,
                     MEMBER_ALIVE, now + 60000);
    CHECK(r & MERGE_NEW);
    CHECK(member_find(&t3, "127.0.0.1:17104")->state == MEMBER_ALIVE);
    /* direct contact revives a GC'd member even at the same incarnation */
    member_mark_dead(&t3, "127.0.0.1:17104", now + 60000);
    CHECK(member_gc(&t3, now + 120000, 60000, 120000, removed, 8) == 1);
    CHECK(member_find(&t3, "127.0.0.1:17104") == NULL);
    CHECK(member_mark_alive(&t3, "127.0.0.1:17104", &a4, 2, now + 120000) == 1);
    CHECK(member_find(&t3, "127.0.0.1:17104")->state == MEMBER_ALIVE);
    /* the tombstone itself expires: after 2x retention, stale gossip
     * can re-add the id again (nobody holds the DEAD entry by then) */
    member_mark_dead(&t3, "127.0.0.1:17104", now + 120000);
    CHECK(member_gc(&t3, now + 180000, 60000, 120000, removed, 8) == 1);
    CHECK(member_find(&t3, "127.0.0.1:17104") == NULL);
    /* tombstone recorded at 180000, expires at 180000 + 120000 */
    r = member_merge(&t3, "127.0.0.1:17106", "127.0.0.1:17104", &a4, 2,
                     MEMBER_DEAD, now + 180000);
    CHECK(r == MERGE_NONE); /* tombstone still live */
    CHECK(member_gc(&t3, now + 300000, 60000, 120000, removed, 8) == 0);
    r = member_merge(&t3, "127.0.0.1:17106", "127.0.0.1:17104", &a4, 2,
                     MEMBER_DEAD, now + 300000);
    CHECK(r & MERGE_NEW); /* tombstone expired, entry accepted again */

    /* probe RTT (0.21.0): -1 until a probe is answered, then last and
     * mean; unknown ids and negative samples are ignored, and
     * recording an RTT is not a gossip-visible change. Worst RTT
     * (0.64.0): the largest single sample so far — it only ever
     * grows, never falls when a later probe is faster. */
    member_t *m2 = member_find(&t, "127.0.0.1:17102");
    CHECK(m2->rtt_ms == -1);
    CHECK(m2->rtt_samples == 0);
    CHECK(m2->rtt_max_ms == -1);
    CHECK(member_rtt_max_ms(m2) == -1);
    uint64_t v_before = t.version;
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 3, 0) == 1);
    CHECK(m2->rtt_ms == 3);
    CHECK(m2->rtt_samples == 1);
    CHECK(m2->rtt_sum_ms == 3);
    CHECK(m2->rtt_max_ms == 3);
    CHECK(member_rtt_max_ms(m2) == 3);
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 7, 0) == 1);
    CHECK(m2->rtt_ms == 7);
    CHECK(m2->rtt_samples == 2);
    CHECK(m2->rtt_sum_ms == 10);
    CHECK(m2->rtt_max_ms == 7);
    CHECK(t.version == v_before); /* RTT is local, not gossip content */
    CHECK(member_note_rtt(&t, "127.0.0.1:17999", 5, 0) == 0);
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", -1, 0) == 0);
    CHECK(m2->rtt_ms == 7);

    /* slow-peer warning (0.22.0): a peer is slow when its mean RTT is
     * above the threshold; the threshold is a strict greater-than
     * (mean == threshold is not slow), 0 disables the warning, and a
     * peer with no samples is never slow. member_note_rtt returns 2
     * on the first crossing above the threshold (the caller warns
     * once per episode), 1 while already warned, and 3 on the sample
     * that clears a warned episode (0.73.0, so the caller can log
     * the recovery once too) — a second crossing then returns 2
     * again. */
    CHECK(member_rtt_mean_ms(m2) == 5);
    CHECK(member_is_slow(m2, 0) == 0);  /* disabled */
    CHECK(member_is_slow(m2, 5) == 0);  /* mean == threshold: not slow */
    CHECK(member_is_slow(m2, 4) == 1);
    CHECK(member_count_slow(&t, 4) == 1);
    CHECK(member_count_slow(&t, 5) == 0);
    CHECK(member_count_slow(&t, 0) == 0);
    /* m2's mean is 5 (samples 3, 7). A 10 ms sample pushes the mean
     * to 6, above a threshold of 5: first crossing returns 2. */
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 10, 5) == 2);
    CHECK(member_rtt_mean_ms(m2) == 6);
    CHECK(member_rtt_max_ms(m2) == 10);
    CHECK(member_is_slow(m2, 5) == 1);
    /* Still slow, already warned: no second warning. */
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 10, 5) == 1);
    CHECK(member_rtt_mean_ms(m2) == 7);
    CHECK(member_rtt_max_ms(m2) == 10);
    /* Four 0 ms samples drag the mean to (30+0)/8 = 3, back below
     * the threshold: the warning clears. The max stays 10: a fast
     * probe never erases the worst one. The first 0 leaves the
     * mean at 6, still slow; the second brings it to exactly 5 —
     * not slow, so that sample returns 3, the recovery, and the
     * two after it are ordinary samples again. */
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 0, 5) == 1);
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 0, 5) == 3);
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 0, 5) == 1);
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 0, 5) == 1);
    CHECK(member_rtt_mean_ms(m2) == 3);
    CHECK(member_rtt_max_ms(m2) == 10);
    CHECK(member_is_slow(m2, 5) == 0);
    CHECK(member_count_slow(&t, 5) == 0);
    /* A fresh crossing after recovery warns again. */
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 100, 5) == 2);
    CHECK(member_rtt_max_ms(m2) == 100);
    CHECK(member_is_slow(m2, 5) == 1);
    /* A peer with no samples is never slow, whatever the threshold. */
    member_t *m3 = member_find(&t, "127.0.0.1:17103");
    CHECK(m3->rtt_samples == 0);
    CHECK(member_rtt_mean_ms(m3) == -1);
    CHECK(member_rtt_max_ms(m3) == -1);
    CHECK(member_is_slow(m3, 1) == 0);

    /* Per-member probe counts (0.66.0): sent and answered start at
     * 0; sent moves on member_note_probe_sent (the probe cycle's
     * PING), answered moves with each RTT sample in
     * member_note_rtt, so answered always equals rtt_samples —
     * a probe never answered adds to sent and to nothing else.
     * An unknown id is ignored, and counting is not a
     * gossip-visible change. m2 already has 9 answered samples
     * from the RTT and slow-peer blocks above (3, 7, 10, 10, 0,
     * 0, 0, 0, 100), so its answered count is 9 before this
     * block sends any. The sequence numbers are the probe
     * cycle's: each sent probe records its seq in the
     * recent-probe window (0.68.0), so the ACK can flip exactly
     * that probe's outcome — the window side effect is checked
     * in the low-probe-rate block below, on a fresh table. */
    CHECK(m2->probes_sent == 0);
    CHECK(m2->probes_answered == 9);
    CHECK(m2->probes_answered == m2->rtt_samples);
    member_note_probe_sent(&t, "127.0.0.1:17102", 101);
    member_note_probe_sent(&t, "127.0.0.1:17102", 102);
    member_note_probe_sent(&t, "127.0.0.1:17102", 103);
    CHECK(m2->probes_sent == 3);
    CHECK(m2->probes_answered == 9);
    CHECK(t.version == v_before); /* counts are local, not gossip */
    member_note_probe_sent(&t, "127.0.0.1:17999", 104); /* unknown: ignored */
    CHECK(m2->probes_sent == 3);
    /* One more answered probe moves answered (and rtt_samples)
     * together; sent is untouched by the answer. */
    CHECK(member_note_rtt(&t, "127.0.0.1:17102", 4, 0) == 1);
    CHECK(m2->probes_sent == 3);
    CHECK(m2->probes_answered == 10);
    CHECK(m2->rtt_samples == 10);
    /* A peer probed but never answered: sent climbs, answered
     * stays 0 — the "probed, never answered" case, not "never
     * probed". */
    CHECK(m3->probes_sent == 0);
    CHECK(m3->probes_answered == 0);
    member_note_probe_sent(&t, "127.0.0.1:17103", 201);
    member_note_probe_sent(&t, "127.0.0.1:17103", 202);
    CHECK(m3->probes_sent == 2);
    CHECK(m3->probes_answered == 0);
    CHECK(m3->rtt_samples == 0);
    CHECK(member_rtt_mean_ms(m3) == -1);

    /* Per-member indirect counters (1.10.0): the four
     * requester-side counts split by target start at 0, each
     * kind moves only its own counter, an unknown id and an
     * out-of-range kind are ignored, and counting is not a
     * gossip-visible change. */
    CHECK(m2->indirect_requested == 0 && m2->indirect_answered == 0 &&
          m2->indirect_unanswered == 0 && m2->indirect_relayless == 0);
    member_note_indirect(&t, "127.0.0.1:17102", PULSE_INDIRECT_REQUESTED);
    member_note_indirect(&t, "127.0.0.1:17102", PULSE_INDIRECT_REQUESTED);
    member_note_indirect(&t, "127.0.0.1:17102", PULSE_INDIRECT_ANSWERED);
    member_note_indirect(&t, "127.0.0.1:17102", PULSE_INDIRECT_UNANSWERED);
    member_note_indirect(&t, "127.0.0.1:17103", PULSE_INDIRECT_RELAYLESS);
    member_note_indirect(&t, "127.0.0.1:17999", PULSE_INDIRECT_ANSWERED);
    member_note_indirect(&t, "127.0.0.1:17102", 99);
    member_note_indirect(&t, "127.0.0.1:17102", -1);
    CHECK(m2->indirect_requested == 2 && m2->indirect_answered == 1 &&
          m2->indirect_unanswered == 1 && m2->indirect_relayless == 0);
    CHECK(m3->indirect_requested == 0 && m3->indirect_answered == 0 &&
          m3->indirect_unanswered == 0 && m3->indirect_relayless == 1);
    CHECK(t.version == v_before); /* counts are local, not gossip */

    /* Per-member relay counters (1.12.0): the relay-side counts
     * split by target start at 0, each kind moves only its own
     * counter and never the requester-side four, an unknown id
     * is ignored, and counting is not a gossip-visible change. */
    CHECK(m2->relay_forwarded == 0 && m2->relay_expired == 0 &&
          m2->relay_dropped == 0);
    member_note_indirect(&t, "127.0.0.1:17102", PULSE_RELAY_FORWARDED);
    member_note_indirect(&t, "127.0.0.1:17102", PULSE_RELAY_FORWARDED);
    member_note_indirect(&t, "127.0.0.1:17102", PULSE_RELAY_EXPIRED);
    member_note_indirect(&t, "127.0.0.1:17103", PULSE_RELAY_DROPPED);
    member_note_indirect(&t, "127.0.0.1:17999", PULSE_RELAY_DROPPED);
    CHECK(m2->relay_forwarded == 2 && m2->relay_expired == 1 &&
          m2->relay_dropped == 0);
    CHECK(m3->relay_forwarded == 0 && m3->relay_expired == 0 &&
          m3->relay_dropped == 1);
    CHECK(m2->indirect_requested == 2 && m2->indirect_answered == 1 &&
          m2->indirect_unanswered == 1 && m2->indirect_relayless == 0);
    CHECK(t.version == v_before); /* counts are local, not gossip */

    /* Per-member probe-RTT histogram (0.83.0): every answered
     * probe buckets one sample into the same five buckets the
     * global probe-RTT histogram uses — <1, 1-4, 5-9, 10-49,
     * >=50 ms — and member_rtt_hist reads them back as
     * cumulative counts with the sum of the sampled RTTs and
     * the sample count. A fresh member has no samples: an
     * all-zero histogram with sum 0 and count 0, and a NULL
     * member reports the same instead of crashing. */
    member_table_t th;
    member_table_init(&th);
    member_t *mh = member_add(&th, "127.0.0.1:17110", &a4, 1);
    uint64_t th_v = th.version;
    int rcounts[PULSE_MEMBER_RTT_HIST_NBOUNDS + 1];
    int64_t rsum;
    int rcount;
    member_rtt_hist(mh, rcounts, &rsum, &rcount);
    CHECK(rcount == 0 && rsum == 0 && rcounts[0] == 0 &&
          rcounts[PULSE_MEMBER_RTT_HIST_NBOUNDS] == 0);
    member_rtt_hist(NULL, rcounts, &rsum, &rcount);
    CHECK(rcount == 0 && rsum == 0 &&
          rcounts[PULSE_MEMBER_RTT_HIST_NBOUNDS] == 0);
    /* Samples 0, 0, 3, 7, 60: two sub-millisecond, one in 1-4,
     * one in 5-9, one at or above 50 — so the cumulative buckets
     * read 2, 3, 4, 4, 5, the sum is 70 over 5 samples, and the
     * count always equals rtt_samples. */
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 0, 0) == 1);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 0, 0) == 1);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 3, 0) == 1);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 7, 0) == 1);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 60, 0) == 1);
    member_rtt_hist(mh, rcounts, &rsum, &rcount);
    CHECK(rcount == 5);
    CHECK(rcount == (int)mh->rtt_samples);
    CHECK(rsum == 70);
    CHECK(rsum == mh->rtt_sum_ms);
    CHECK(rcounts[0] == 2); /* le 1: the two 0 ms samples */
    CHECK(rcounts[1] == 3); /* le 5: plus the 3 ms sample */
    CHECK(rcounts[2] == 4); /* le 10: plus the 7 ms sample */
    CHECK(rcounts[3] == 4); /* le 50: the 60 ms sample is above it */
    CHECK(rcounts[4] == 5); /* +Inf: every sample */
    /* A sample exactly at a bound lands in the higher bucket:
     * 1 ms is not sub-millisecond, 5 ms is not 1-4, 10 ms is
     * not 5-9, and 50 ms is not 10-49 — the same boundary rule
     * as the global probe-RTT histogram. */
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 1, 0) == 1);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 5, 0) == 1);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 10, 0) == 1);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", 50, 0) == 1);
    member_rtt_hist(mh, rcounts, &rsum, &rcount);
    CHECK(rcount == 9);
    CHECK(rsum == 136);
    CHECK(rcounts[0] == 2); /* le 1: still only the two 0 ms samples */
    CHECK(rcounts[1] == 4); /* le 5: plus 3 and the new 1, not the 5 */
    CHECK(rcounts[2] == 6); /* le 10: plus 7 and the new 5, not the 10 */
    CHECK(rcounts[3] == 7); /* le 50: plus the new 10, not the 50 */
    CHECK(rcounts[4] == 9); /* +Inf: every sample */
    /* Bucketing is not a gossip-visible change, and a negative
     * sample buckets nothing. */
    CHECK(th.version == th_v);
    CHECK(member_note_rtt(&th, "127.0.0.1:17110", -1, 0) == 0);
    member_rtt_hist(mh, rcounts, &rsum, &rcount);
    CHECK(rcount == 9);

    /* Gossip traffic counters (0.80.0): sent and received start at
     * 0 for every kind; each note moves exactly one kind in one
     * direction, and the total is the sum over both directions and
     * all kinds. Kind names are the wire verbs in lowercase, and an
     * out-of-range kind names "unknown". An unknown id and an
     * out-of-range kind are ignored, and counting is not a
     * gossip-visible change. */
    for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
        CHECK(m2->traffic_sent[k] == 0);
        CHECK(m2->traffic_recv[k] == 0);
    }
    CHECK(member_traffic_total(m2) == 0);
    CHECK(strcmp(pulse_traffic_kind_name(PULSE_TRAFFIC_PING),
                 "ping") == 0);
    CHECK(strcmp(pulse_traffic_kind_name(PULSE_TRAFFIC_ACK),
                 "ack") == 0);
    CHECK(strcmp(pulse_traffic_kind_name(PULSE_TRAFFIC_PING_REQ),
                 "ping_req") == 0);
    CHECK(strcmp(pulse_traffic_kind_name(PULSE_TRAFFIC_JOIN),
                 "join") == 0);
    CHECK(strcmp(pulse_traffic_kind_name(PULSE_TRAFFIC_GOSSIP),
                 "gossip") == 0);
    CHECK(strcmp(pulse_traffic_kind_name(PULSE_TRAFFIC_SYNC),
                 "sync") == 0);
    CHECK(strcmp(pulse_traffic_kind_name(-1), "unknown") == 0);
    CHECK(strcmp(pulse_traffic_kind_name(PULSE_TRAFFIC_KINDS),
                 "unknown") == 0);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_PING, 1);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_PING, 1);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_PING, 0);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_ACK, 1);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_GOSSIP, 0);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_GOSSIP, 0);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_SYNC, 1);
    CHECK(m2->traffic_sent[PULSE_TRAFFIC_PING] == 2);
    CHECK(m2->traffic_recv[PULSE_TRAFFIC_PING] == 1);
    CHECK(m2->traffic_sent[PULSE_TRAFFIC_ACK] == 1);
    CHECK(m2->traffic_recv[PULSE_TRAFFIC_ACK] == 0);
    CHECK(m2->traffic_sent[PULSE_TRAFFIC_PING_REQ] == 0);
    CHECK(m2->traffic_recv[PULSE_TRAFFIC_JOIN] == 0);
    CHECK(m2->traffic_recv[PULSE_TRAFFIC_GOSSIP] == 2);
    CHECK(m2->traffic_sent[PULSE_TRAFFIC_SYNC] == 1);
    CHECK(member_traffic_total(m2) == 7);
    CHECK(t.version == v_before); /* counts are local, not gossip */
    member_note_traffic(&t, "127.0.0.1:17999", PULSE_TRAFFIC_PING,
                        1); /* unknown: ignored */
    member_note_traffic(&t, "127.0.0.1:17102", -1, 1);
    member_note_traffic(&t, "127.0.0.1:17102", PULSE_TRAFFIC_KINDS, 0);
    CHECK(member_traffic_total(m2) == 7);
    CHECK(member_traffic_total(NULL) == 0);

    /* Per-member detection latency (0.81.0): the last, mean and
     * worst locally measured last-contact -> SUSPECT latency
     * (detect_*) and SUSPECT -> DEAD duration (suspect_dead_*),
     * with how many samples each mean is over. Both start
     * unmeasured — last/max -1, sums and counts 0, means -1 —
     * and each note moves exactly its own half: the last is the
     * newest sample, the mean is the sum over the samples, the
     * max only ever grows, never falls on a faster sample. A
     * negative sample is ignored, an unknown id is ignored, and
     * recording is not a gossip-visible change. */
    CHECK(m2->detect_last_ms == -1);
    CHECK(m2->detect_sum_ms == 0);
    CHECK(m2->detect_samples == 0);
    CHECK(m2->detect_max_ms == -1);
    CHECK(member_detect_mean_ms(m2) == -1);
    CHECK(m2->suspect_dead_last_ms == -1);
    CHECK(m2->suspect_dead_sum_ms == 0);
    CHECK(m2->suspect_dead_samples == 0);
    CHECK(m2->suspect_dead_max_ms == -1);
    CHECK(member_suspect_dead_mean_ms(m2) == -1);
    CHECK(member_detect_mean_ms(NULL) == -1);
    CHECK(member_suspect_dead_mean_ms(NULL) == -1);
    member_note_detect(&t, "127.0.0.1:17102", 203);
    CHECK(m2->detect_last_ms == 203);
    CHECK(m2->detect_sum_ms == 203);
    CHECK(m2->detect_samples == 1);
    CHECK(m2->detect_max_ms == 203);
    CHECK(member_detect_mean_ms(m2) == 203);
    member_note_detect(&t, "127.0.0.1:17102", 297);
    CHECK(m2->detect_last_ms == 297);
    CHECK(m2->detect_sum_ms == 500);
    CHECK(m2->detect_samples == 2);
    CHECK(m2->detect_max_ms == 297);
    CHECK(member_detect_mean_ms(m2) == 250);
    /* A faster sample moves the last and the mean but never the
     * max: the worst detection stays visible. */
    member_note_detect(&t, "127.0.0.1:17102", 150);
    CHECK(m2->detect_last_ms == 150);
    CHECK(m2->detect_sum_ms == 650);
    CHECK(m2->detect_samples == 3);
    CHECK(m2->detect_max_ms == 297);
    CHECK(member_detect_mean_ms(m2) == 216);
    member_note_detect(&t, "127.0.0.1:17102", -5); /* ignored */
    member_note_detect(&t, "127.0.0.1:17999", 100); /* unknown: ignored */
    CHECK(m2->detect_samples == 3);
    CHECK(t.version == v_before); /* latencies are local, not gossip */
    /* The other half is independent: suspect-dead samples move
     * only suspect_dead_*, never detect_*. */
    member_note_suspect_dead(&t, "127.0.0.1:17102", 301);
    CHECK(m2->suspect_dead_last_ms == 301);
    CHECK(m2->suspect_dead_sum_ms == 301);
    CHECK(m2->suspect_dead_samples == 1);
    CHECK(m2->suspect_dead_max_ms == 301);
    CHECK(member_suspect_dead_mean_ms(m2) == 301);
    CHECK(m2->detect_samples == 3);
    member_note_suspect_dead(&t, "127.0.0.1:17102", 305);
    CHECK(m2->suspect_dead_last_ms == 305);
    CHECK(m2->suspect_dead_sum_ms == 606);
    CHECK(m2->suspect_dead_samples == 2);
    CHECK(m2->suspect_dead_max_ms == 305);
    CHECK(member_suspect_dead_mean_ms(m2) == 303);
    member_note_suspect_dead(&t, "127.0.0.1:17102", 300);
    CHECK(m2->suspect_dead_last_ms == 300);
    CHECK(m2->suspect_dead_max_ms == 305); /* max never falls */
    CHECK(member_suspect_dead_mean_ms(m2) == 302);
    member_note_suspect_dead(&t, "127.0.0.1:17102", -1); /* ignored */
    member_note_suspect_dead(&t, "127.0.0.1:17999", 300);
    CHECK(m2->suspect_dead_samples == 3);
    CHECK(t.version == v_before);
    /* A peer with no samples stays unmeasured on both halves. */
    CHECK(m3->detect_samples == 0);
    CHECK(m3->suspect_dead_samples == 0);
    CHECK(member_detect_mean_ms(m3) == -1);
    CHECK(member_suspect_dead_mean_ms(m3) == -1);
    /* Per-member refute latency (1.27.0): boundaries land higher. */
    CHECK(m2->refute_last_ms == -1 && m2->refute_samples == 0);
    CHECK(member_refute_mean_ms(m2) == -1);
    CHECK(member_refute_mean_ms(NULL) == -1);
    member_note_refute(&t, "127.0.0.1:17102", 99);
    member_note_refute(&t, "127.0.0.1:17102", 100);
    member_note_refute(&t, "127.0.0.1:17102", 1000);
    member_note_refute(&t, "127.0.0.1:17102", -1);
    member_note_refute(&t, "127.0.0.1:17999", 10);
    CHECK(m2->refute_last_ms == 1000);
    CHECK(m2->refute_sum_ms == 1199 && m2->refute_samples == 3);
    CHECK(m2->refute_max_ms == 1000);
    CHECK(member_refute_mean_ms(m2) == 399);
    CHECK(m2->refute_hist[0] == 1 && m2->refute_hist[1] == 1);
    CHECK(m2->refute_hist[2] == 0 && m2->refute_hist[3] == 0);
    CHECK(m2->refute_hist[4] == 1);
    {
        int counts[5]; int64_t sum; int n;
        member_refute_hist(m2, counts, &sum, &n);
        CHECK(counts[0]==1 && counts[1]==2 && counts[2]==2);
        CHECK(counts[3]==2 && counts[4]==3 && sum==1199 && n==3);
        member_refute_hist(NULL, counts, &sum, &n);
        CHECK(counts[4]==0 && sum==0 && n==0);
    }
    CHECK(m3->refute_samples == 0);
    /* Per-member detect/suspect-dead histograms (1.28.0): the
     * samples above bucket raw, summing to samples. */
    CHECK(m2->detect_hist[0]==0 && m2->detect_hist[1]==2);
    CHECK(m2->detect_hist[2]==1 && m2->detect_hist[4]==0);
    CHECK(m2->suspect_dead_hist[1]==0 && m2->suspect_dead_hist[2]==3);
    {
        int counts[5]; int64_t sum; int n;
        member_detect_hist(m2, counts, &sum, &n);
        CHECK(counts[0]==0 && counts[1]==2 && counts[2]==3 && counts[4]==3);
        CHECK(sum==650 && n==3);
        member_suspect_dead_hist(m2, counts, &sum, &n);
        CHECK(counts[1]==0 && counts[2]==3 && counts[4]==3);
        CHECK(sum==906 && n==3);
        member_detect_hist(NULL, counts, &sum, &n);
        CHECK(counts[4]==0 && sum==0 && n==0);
        member_suspect_dead_hist(NULL, counts, &sum, &n);
        CHECK(counts[4]==0 && sum==0 && n==0);
    }
    /* Boundaries land in the higher bucket, both halves. */
    member_note_detect(&t, "127.0.0.1:17103", 99);
    member_note_detect(&t, "127.0.0.1:17103", 100);
    member_note_suspect_dead(&t, "127.0.0.1:17103", 999);
    member_note_suspect_dead(&t, "127.0.0.1:17103", 1000);
    CHECK(m3->detect_hist[0]==1 && m3->detect_hist[1]==1);
    CHECK(m3->suspect_dead_hist[3]==1 && m3->suspect_dead_hist[4]==1);
    CHECK(t.version == v_before);

    /* suspicion age (0.58.0): -1 unless the member is SUSPECT, then
     * now minus when it went SUSPECT; the age resets when the member
     * revives, and a DEAD member reports -1 — its suspicion is over. */
    CHECK(member_suspect_age_ms(m3, now) == -1); /* ALIVE */
    CHECK(member_mark_suspect(&t, "127.0.0.1:17103", now + 500) == 1);
    CHECK(member_suspect_age_ms(m3, now + 500) == 0);
    CHECK(member_suspect_age_ms(m3, now + 800) == 300);
    CHECK(member_mark_alive(&t, "127.0.0.1:17103", &a3, 1, now + 800) == 1);
    CHECK(member_suspect_age_ms(m3, now + 800) == -1); /* revived */
    CHECK(member_suspect_age_ms(m2, now) == -1); /* DEAD */
    CHECK(member_suspect_age_ms(NULL, now) == -1);

    /* time since last contact (0.59.0): -1 for a peer never heard
     * from, then now minus last_seen once contact is recorded;
     * the age keeps growing after the peer goes DEAD — how long
     * it has been silent — and NULL is -1. */
    member_table_t t4;
    member_table_init(&t4);
    member_t *m4 = member_add(&t4, "127.0.0.1:17104", &a4, 1);
    CHECK(member_last_seen_age_ms(m4, now) == -1); /* never heard from */
    CHECK(member_mark_suspect(&t4, "127.0.0.1:17104", now + 100) == 1);
    CHECK(member_mark_alive(&t4, "127.0.0.1:17104", &a4, 1, now + 200) == 1);
    CHECK(member_last_seen_age_ms(m4, now + 200) == 0);
    CHECK(member_last_seen_age_ms(m4, now + 700) == 500);
    CHECK(member_mark_dead(&t4, "127.0.0.1:17104", now + 700) == 1);
    CHECK(member_last_seen_age_ms(m4, now + 1700) == 1500); /* DEAD, still aging */
    CHECK(member_last_seen_age_ms(NULL, now) == -1);

    /* quiet-peer warning (0.62.0): a peer is quiet when it is ALIVE
     * and its last-contact age is above the threshold; the
     * threshold is a strict greater-than (age == threshold is not
     * quiet), 0 disables the warning, a peer never heard from has
     * no age and is never quiet, and SUSPECT/DEAD peers are not
     * quiet — the suspicion already says they are silent, so the
     * warning is only for a peer still counted ALIVE. */
    member_table_t t5;
    member_table_init(&t5);
    member_t *m5 = member_add(&t5, "127.0.0.1:17105", &a4, 1);
    CHECK(member_is_quiet(m5, 300, now) == 0); /* never heard from */
    CHECK(member_count_quiet(&t5, "127.0.0.1:17101", 300, now) == 0);
    CHECK(member_mark_alive(&t5, "127.0.0.1:17105", &a4, 1, now) == 0);
    CHECK(member_is_quiet(m5, 300, now) == 0); /* just heard from */
    CHECK(member_is_quiet(m5, 0, now + 1000) == 0); /* disabled */
    CHECK(member_is_quiet(m5, 500, now + 500) == 0); /* age == threshold */
    CHECK(member_is_quiet(m5, 499, now + 500) == 1); /* age above it */
    CHECK(member_count_quiet(&t5, "127.0.0.1:17101", 499, now + 500) == 1);
    CHECK(member_count_quiet(&t5, "127.0.0.1:17101", 500, now + 500) == 0);
    /* Self is never counted as quiet (0.62.0): self's last_seen is
     * startup time, so its age is uptime, not a contact age — a
     * count that included self would report a quiet peer on every
     * node up longer than the threshold. */
    CHECK(member_count_quiet(&t5, "127.0.0.1:17105", 499, now + 500) == 0);
    /* SUSPECT and DEAD peers are not quiet, whatever their age. */
    CHECK(member_mark_suspect(&t5, "127.0.0.1:17105", now + 500) == 1);
    CHECK(member_is_quiet(m5, 499, now + 1500) == 0);
    CHECK(member_mark_dead(&t5, "127.0.0.1:17105", now + 1500) == 1);
    CHECK(member_is_quiet(m5, 499, now + 2500) == 0);
    CHECK(member_is_quiet(NULL, 499, now) == 0);
    /* Re-arm (0.72.0): direct contact does NOT clear quiet_warned
     * any more — the probe cycle owns the flag, so a peer that was
     * quiet and answers again keeps it set until the cycle sees
     * its age back below the threshold and clears it with a
     * QUIETOK line and event. Clearing it here would lose the
     * recovery: the cycle would never see a flagged peer that
     * answered again. The age still drops to 0 on contact, so the
     * peer reads not-quiet the moment it answers. */
    m5->quiet_warned = 1;
    CHECK(member_mark_alive(&t5, "127.0.0.1:17105", &a4, 1, now + 2600) == 1);
    CHECK(m5->quiet_warned == 1);
    CHECK(member_is_quiet(m5, 499, now + 2600) == 0); /* just heard from */

    /* Gossip-stall warning (0.89.0): a peer is stalled when it is
     * ALIVE and its last-gossip age is above the threshold; the
     * threshold is a strict greater-than (age == threshold is not
     * stalled), 0 disables the warning, a peer never heard
     * gossiping from has no age and is never stalled, and
     * SUSPECT/DEAD peers are not stalled — the suspicion already
     * says they are silent, so the warning is only for a peer
     * still counted ALIVE. Direct contact alone does not move
     * the gossip age: a peer that answers probes but stops
     * gossiping stays stalled, which is the point — only a
     * GOSSIP, SYNC or JOIN from it stamps last_gossip_ms. */
    member_table_t t5b;
    member_table_init(&t5b);
    member_t *m5b = member_add(&t5b, "127.0.0.1:17115", &a4, 1);
    CHECK(member_last_gossip_age_ms(m5b, now) == -1); /* never gossiped */
    CHECK(member_is_gossip_stall(m5b, 300, now) == 0);
    CHECK(member_count_gossip_stall(&t5b, "127.0.0.1:17101", 300, now) == 0);
    member_note_gossip(&t5b, "127.0.0.1:17115", now);
    CHECK(member_last_gossip_age_ms(m5b, now) == 0);
    CHECK(member_is_gossip_stall(m5b, 300, now) == 0); /* just gossiped */
    CHECK(member_is_gossip_stall(m5b, 0, now + 1000) == 0); /* disabled */
    CHECK(member_is_gossip_stall(m5b, 500, now + 500) == 0); /* age == threshold */
    CHECK(member_is_gossip_stall(m5b, 499, now + 500) == 1); /* age above it */
    CHECK(member_count_gossip_stall(&t5b, "127.0.0.1:17101", 499, now + 500) == 1);
    CHECK(member_count_gossip_stall(&t5b, "127.0.0.1:17101", 500, now + 500) == 0);
    /* Self is never counted as stalled (0.89.0): self never
     * gossips to itself, so its age is uptime, not a gossip age. */
    CHECK(member_count_gossip_stall(&t5b, "127.0.0.1:17115", 499, now + 500) == 0);
    /* Answering probes does not clear a stall: only gossip does. */
    CHECK(member_mark_alive(&t5b, "127.0.0.1:17115", &a4, 1, now + 600) == 0);
    CHECK(member_is_gossip_stall(m5b, 499, now + 600) == 1);
    CHECK(member_last_gossip_age_ms(m5b, now + 600) == 600);
    /* Gossip again and the age drops to 0 at once. */
    member_note_gossip(&t5b, "127.0.0.1:17115", now + 600);
    CHECK(member_is_gossip_stall(m5b, 499, now + 600) == 0);
    CHECK(member_last_gossip_age_ms(m5b, now + 600) == 0);
    /* A stale stamp never counts: a peer that gossiped once and
     * went silent stalls again once the age crosses. */
    CHECK(member_is_gossip_stall(m5b, 499, now + 1100) == 1);
    /* SUSPECT and DEAD peers are not stalled, whatever their age. */
    CHECK(member_mark_suspect(&t5b, "127.0.0.1:17115", now + 1100) == 1);
    CHECK(member_is_gossip_stall(m5b, 499, now + 2100) == 0);
    CHECK(member_mark_dead(&t5b, "127.0.0.1:17115", now + 2100) == 1);
    CHECK(member_is_gossip_stall(m5b, 499, now + 3100) == 0);
    CHECK(member_is_gossip_stall(NULL, 499, now) == 0);
    CHECK(member_last_gossip_age_ms(NULL, now) == -1);
    /* Unknown ids are ignored, and a DEAD member keeps its gossip
     * age growing until GC, like its last-contact age. */
    member_note_gossip(&t5b, "127.0.0.1:17999", now);
    CHECK(member_last_gossip_age_ms(m5b, now + 4100) == 3500);
    /* Re-arm (0.89.0): gossip receipt does NOT clear
     * gossip_stall_warned — the probe cycle owns the flag, so a
     * peer that was stalled and gossips again keeps it set until
     * the cycle sees its age back below the threshold and clears
     * it with a STALLOK line and event. Clearing it here would
     * lose the recovery. */
    m5b->gossip_stall_warned = 1;
    member_note_gossip(&t5b, "127.0.0.1:17115", now + 4200);
    CHECK(m5b->gossip_stall_warned == 1);
    CHECK(member_is_gossip_stall(m5b, 499, now + 4200) == 0);

    /* Cluster last-gossip-age histogram (1.31.0): current ages
     * across the table in <=100, (100,500], (500,1000],
     * (1000,5000], (5000,30000], >30000 ms buckets, an age
     * exactly at a bound in that bound's bucket. Self (however
     * old its stamp) and a never-heard member are excluded; a
     * DEAD member counts until GC, its age still growing. */
    {
        member_table_t th;
        member_table_init(&th);
        int64_t base = now + 100000;
        static const int64_t ages[] = {0, 100, 101, 500, 501,
                                       1000, 5000, 30000, 30001, 60000};
        member_t *self = member_add(&th, "127.0.0.1:17200", &a4, 1);
        self->last_gossip_ms = base - 999999;
        member_add(&th, "127.0.0.1:17201", &a4, 1); /* never heard */
        for (int i = 0; i < 10; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17210 + i);
            member_t *mm = member_add(&th, id, &a4, 1);
            mm->last_gossip_ms = base - ages[i];
            if (i == 9) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_LAST_GOSSIP_HIST_BUCKETS];
        int64_t sum_ms = -1;
        int n = member_last_gossip_age_hist(&th, "127.0.0.1:17200",
                                            base, raw, &sum_ms);
        CHECK(n == 10);
        CHECK(raw[0] == 2 && raw[1] == 2 && raw[2] == 2 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 2);
        CHECK(sum_ms == 127203);
        /* NULL sum_ms is fine; NULL table is 0 / all zeros. */
        CHECK(member_last_gossip_age_hist(&th, "127.0.0.1:17200",
                                          base, raw, NULL) == 10);
        sum_ms = -1;
        CHECK(member_last_gossip_age_hist(NULL, NULL, base, raw,
                                          &sum_ms) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum_ms == 0);
    }

    /* Cluster last-seen-age histogram (1.32.0): same shape and
     * bounds as the last-gossip histogram above, over last-contact
     * ages. Self (however old its stamp) and a never-heard member
     * are excluded; a DEAD member counts until GC. Boundary ages
     * land in the bound's own bucket. */
    {
        member_table_t ts;
        member_table_init(&ts);
        int64_t base = now + 200000;
        static const int64_t ages[] = {0, 100, 101, 500, 501,
                                       1000, 5000, 30000, 30001, 60000};
        member_t *self = member_add(&ts, "127.0.0.1:17300", &a4, 1);
        self->last_seen_ms = base - 999999;
        member_add(&ts, "127.0.0.1:17301", &a4, 1); /* never heard */
        for (int i = 0; i < 10; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17310 + i);
            member_t *mm = member_add(&ts, id, &a4, 1);
            mm->last_seen_ms = base - ages[i];
            if (i == 9) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_LAST_SEEN_HIST_BUCKETS];
        int64_t sum_ms = -1;
        int n = member_last_seen_age_hist(&ts, "127.0.0.1:17300",
                                          base, raw, &sum_ms);
        CHECK(n == 10);
        CHECK(raw[0] == 2 && raw[1] == 2 && raw[2] == 2 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 2);
        CHECK(sum_ms == 127203);
        CHECK(member_last_seen_age_hist(&ts, "127.0.0.1:17300",
                                        base, raw, NULL) == 10);
        sum_ms = -1;
        CHECK(member_last_seen_age_hist(NULL, NULL, base, raw,
                                        &sum_ms) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum_ms == 0);
    }

    /* Cluster suspect-age histogram (1.33.0): finer bounds
     * (50/100/200/300/1000) than last-seen, over current
     * suspicion ages. Self (even if SUSPECT), ALIVE and DEAD
     * members excluded; boundary ages in the bound's bucket. */
    {
        member_table_t tsa;
        member_table_init(&tsa);
        int64_t base = now + 300000;
        static const int64_t ages[] = {0, 50, 51, 100, 101,
                                       200, 300, 1000, 1001, 5000};
        member_t *self = member_add(&tsa, "127.0.0.1:17400", &a4, 1);
        self->state = MEMBER_SUSPECT;
        self->state_since_ms = base - 99999;
        member_add(&tsa, "127.0.0.1:17401", &a4, 1); /* ALIVE */
        member_t *dead = member_add(&tsa, "127.0.0.1:17402", &a4, 1);
        dead->state = MEMBER_DEAD;
        dead->state_since_ms = base - 99999;
        for (int i = 0; i < 10; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17410 + i);
            member_t *mm = member_add(&tsa, id, &a4, 1);
            mm->state = MEMBER_SUSPECT;
            mm->state_since_ms = base - ages[i];
        }
        int64_t raw[PULSE_SUSPECT_HIST_BUCKETS];
        int64_t sum_ms = -1;
        int n = member_suspect_age_hist(&tsa, "127.0.0.1:17400",
                                       base, raw, &sum_ms);
        CHECK(n == 10);
        CHECK(raw[0] == 2 && raw[1] == 2 && raw[2] == 2 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 2);
        CHECK(sum_ms == 7803);
        CHECK(member_suspect_age_hist(&tsa, "127.0.0.1:17400",
                                      base, raw, NULL) == 10);
        sum_ms = -1;
        CHECK(member_suspect_age_hist(NULL, NULL, base, raw,
                                      &sum_ms) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum_ms == 0);
    }

    /* Cluster probe-rate histogram (1.34.0): current live
     * windowed rates bucketed on the sampled-history bounds
     * (0.5/0.75/0.9/0.95/1). Self (even with a rate) and a
     * never-probed member excluded; SUSPECT and DEAD members
     * keep their last rate; boundary rates in the bound's
     * bucket; >1 structurally 0. */
    {
        member_table_t tpr;
        member_table_init(&tpr);
        static const int answered[] = {0, 10, 11, 15, 16, 18, 19, 20};
        member_t *self = member_add(&tpr, "127.0.0.1:17420", &a4, 1);
        self->probe_window_count = 20;
        for (int k = 0; k < 20; k++) self->probe_window_answered[k] = 1;
        member_add(&tpr, "127.0.0.1:17421", &a4, 1); /* never probed */
        for (int i = 0; i < 8; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17430 + i);
            member_t *mm = member_add(&tpr, id, &a4, 1);
            mm->probe_window_count = 20;
            for (int k = 0; k < 20; k++)
                mm->probe_window_answered[k] = k < answered[i];
            if (i == 0) mm->state = MEMBER_DEAD;    /* rate 0.00 */
            if (i == 1) mm->state = MEMBER_SUSPECT; /* rate 0.50 */
        }
        int64_t raw[PULSE_PROBE_RATE_HIST_BUCKETS];
        double sum = -1.0;
        int n = member_probe_rate_hist(&tpr, "127.0.0.1:17420",
                                       raw, &sum);
        CHECK(n == 8);
        CHECK(raw[0] == 2 && raw[1] == 2 && raw[2] == 2 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 0);
        CHECK(sum > 5.44 && sum < 5.46);
        CHECK(member_probe_rate_hist(&tpr, "127.0.0.1:17420",
                                     raw, NULL) == 8);
        sum = -1.0;
        CHECK(member_probe_rate_hist(NULL, NULL, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0.0);
    }

    /* Cluster phi histogram (1.35.0): current live phi bucketed
     * on the sampled-history bounds (0.5/1/2/4/8). Intervals of
     * 100 ms (mean 100, floored stddev 100) at gaps 0/200/300/
     * 400/500/700 ms give phi ~0.08/0.80/1.64/2.87/4.50/9, one
     * per bucket. Self (even with history), a never-heard member
     * and a one-interval member excluded; SUSPECT/DEAD keep
     * their growing phi. */
    {
        member_table_t tphi;
        member_table_init(&tphi);
        int64_t base = 100000;
        static const int gaps[] = {0, 200, 300, 400, 500, 700};
        member_t *self = member_add(&tphi, "127.0.0.1:17440", &a4, 1);
        phi_heartbeat(&self->phi, base - 200);
        phi_heartbeat(&self->phi, base - 100);
        phi_heartbeat(&self->phi, base);
        member_add(&tphi, "127.0.0.1:17441", &a4, 1); /* never heard */
        member_t *one = member_add(&tphi, "127.0.0.1:17442", &a4, 1);
        phi_heartbeat(&one->phi, base - 100);
        phi_heartbeat(&one->phi, base); /* one interval only */
        for (int i = 0; i < 6; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17450 + i);
            member_t *mm = member_add(&tphi, id, &a4, 1);
            phi_heartbeat(&mm->phi, base - gaps[i] - 200);
            phi_heartbeat(&mm->phi, base - gaps[i] - 100);
            phi_heartbeat(&mm->phi, base - gaps[i]);
            if (i == 4) mm->state = MEMBER_SUSPECT;
            if (i == 5) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_PHI_HIST_BUCKETS];
        double sum = -1.0;
        int n = member_phi_hist(&tphi, "127.0.0.1:17440", base,
                                raw, &sum);
        CHECK(n == 6);
        CHECK(raw[0] == 1 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum > 18.5 && sum < 19.5);
        CHECK(member_phi_hist(&tphi, "127.0.0.1:17440", base,
                              raw, NULL) == 6);
        sum = -1.0;
        CHECK(member_phi_hist(NULL, NULL, base, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0.0);
    }

    /* Cluster effective-threshold histogram (1.76.0): current
     * adaptive bars bucketed on 2/4/6/8/10. Floor 2.0 with
     * healthy envelopes 0/2/4/6/8/9 gives bars 2/4/6/8/10/11,
     * one per bucket (bound in its own bucket). Self (even
     * with an envelope) excluded; no heartbeat history needed
     * (the floor bar counts); SUSPECT and DEAD keep their bar. */
    {
        member_table_t teff;
        member_table_init(&teff);
        static const double env[] = {0, 2, 4, 6, 8, 9};
        member_t *self = member_add(&teff, "127.0.0.1:17444", &a4, 1);
        self->phi.healthy_max = 99;
        for (int i = 0; i < 6; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17445 + i);
            member_t *mm = member_add(&teff, id, &a4, 1);
            mm->phi.healthy_max = env[i];
            if (i == 4) mm->state = MEMBER_SUSPECT;
            if (i == 5) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
        double sum = -1.0;
        int n = member_phi_threshold_effective_hist(
            &teff, "127.0.0.1:17444", 2.0, raw, &sum);
        CHECK(n == 6);
        CHECK(raw[0] == 1 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 41.0);
        CHECK(member_phi_threshold_effective_hist(
                  &teff, "127.0.0.1:17444", 2.0, raw, NULL) == 6);
        sum = -1.0;
        CHECK(member_phi_threshold_effective_hist(
                  NULL, NULL, 2.0, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0.0);
    }

    /* Cluster envelope-headroom histogram (1.77.0): current
     * headroom (bar minus envelope) bucketed on 2/3/4/6/8.
     * Floor 10 with envelopes 8/7.5/6.5/5/3/0 gives bars
     * 10/10/10/10/10/10 and headrooms 2/2.5/3.5/5/7/10, one
     * per bucket (bound in its own bucket; <=2 is the 2.0
     * margin itself). Self (even with an envelope) excluded;
     * no heartbeat history needed (envelope 0 reads the
     * floor); SUSPECT and DEAD keep their envelope. */
    {
        member_table_t thead;
        member_table_init(&thead);
        static const double env[] = {8, 7.5, 6.5, 5, 3, 0};
        member_t *self = member_add(&thead, "127.0.0.1:17454", &a4, 1);
        self->phi.healthy_max = 99;
        for (int i = 0; i < 6; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17455 + i);
            member_t *mm = member_add(&thead, id, &a4, 1);
            mm->phi.healthy_max = env[i];
            if (i == 4) mm->state = MEMBER_SUSPECT;
            if (i == 5) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
        double sum = -1.0;
        int n = member_phi_envelope_headroom_hist(
            &thead, "127.0.0.1:17454", 10.0, raw, &sum);
        CHECK(n == 6);
        CHECK(raw[0] == 1 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 30.0);
        CHECK(member_phi_envelope_headroom_hist(
                  &thead, "127.0.0.1:17454", 10.0, raw, NULL) == 6);
        sum = -1.0;
        CHECK(member_phi_envelope_headroom_hist(
                  NULL, NULL, 10.0, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0.0);
    }

    /* Cluster RTT-mean histogram (1.36.0): current per-member
     * means bucketed on 1/5/10/50/100. Means 0/1/5/10/50/100/101
     * give [2,1,1,1,1,1] (bound in its own bucket). Self (even
     * with a mean) and a never-answered member excluded;
     * SUSPECT and DEAD members keep their last mean. */
    {
        member_table_t trm;
        member_table_init(&trm);
        static const int means[] = {0, 1, 5, 10, 50, 100, 101};
        member_t *self = member_add(&trm, "127.0.0.1:17460", &a4, 1);
        self->rtt_samples = 1;
        self->rtt_sum_ms = 0;
        member_add(&trm, "127.0.0.1:17461", &a4, 1); /* never answered */
        for (int i = 0; i < 7; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17470 + i);
            member_t *mm = member_add(&trm, id, &a4, 1);
            mm->rtt_samples = 1;
            mm->rtt_sum_ms = means[i];
            if (i == 5) mm->state = MEMBER_SUSPECT;
            if (i == 6) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_RTT_MEAN_HIST_BUCKETS];
        int64_t sum = -1;
        int n = member_rtt_mean_hist(&trm, "127.0.0.1:17460",
                                     raw, &sum);
        CHECK(n == 7);
        CHECK(raw[0] == 2 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 267);
        CHECK(member_rtt_mean_hist(&trm, "127.0.0.1:17460",
                                   raw, NULL) == 7);
        sum = -1;
        CHECK(member_rtt_mean_hist(NULL, NULL, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }

    /* Cluster flap-count histogram (1.37.0): current lifetime
     * flap counts bucketed on 0/1/3/5/10. Counts 0/0/1/3/5/10/11
     * give [2,1,1,1,1,1] (bound in its own bucket, never-flapped
     * counted at 0). Self (even with flaps) excluded; SUSPECT
     * and DEAD members keep their count. */
    {
        member_table_t tfc;
        member_table_init(&tfc);
        static const int counts[] = {0, 0, 1, 3, 5, 10, 11};
        member_t *self = member_add(&tfc, "127.0.0.1:17480", &a4, 1);
        self->flap_count = 99;
        for (int i = 0; i < 7; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17490 + i);
            member_t *mm = member_add(&tfc, id, &a4, 1);
            mm->flap_count = counts[i];
            if (i == 5) mm->state = MEMBER_SUSPECT;
            if (i == 6) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_FLAP_COUNT_HIST_BUCKETS];
        int64_t sum = -1;
        int n = member_flap_count_hist(&tfc, "127.0.0.1:17480",
                                       raw, &sum);
        CHECK(n == 7);
        CHECK(raw[0] == 2 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 30);
        CHECK(member_flap_count_hist(&tfc, "127.0.0.1:17480",
                                     raw, NULL) == 7);
        sum = -1;
        CHECK(member_flap_count_hist(NULL, NULL, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }

    /* Cluster flaps-10m histogram (1.38.0): current recent
     * flap counts bucketed on the same 0/1/3/5/10. Recent
     * counts 0/0/1/3/5/10/11 give [2,1,1,1,1,1] (bound in
     * its own bucket, quiet counted at 0); one of the zeros
     * flapped 20 minutes ago, so it reads 0 here while its
     * lifetime count stays 4 -- the window, not the lifetime.
     * Self (even with recent flaps) excluded; SUSPECT and
     * DEAD members keep their recent count. */
    {
        member_table_t tf10;
        member_table_init(&tf10);
        const int64_t now = 100000000;
        static const int recent[] = {0, 0, 1, 3, 5, 10, 11};
        member_t *self = member_add(&tf10, "127.0.0.1:17580", &a4, 1);
        self->flap_count = 99;
        self->flap_hist_ms[0] = now - 1000;
        self->flap_hist_count = 1;
        for (int i = 0; i < 7; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17590 + i);
            member_t *mm = member_add(&tf10, id, &a4, 1);
            mm->flap_count = recent[i];
            for (int j = 0; j < recent[i]; j++)
                mm->flap_hist_ms[j] = now - 1000 - j;
            mm->flap_hist_count = recent[i];
            if (i == 1) { /* aged out: lifetime 4, recent 0 */
                mm->flap_count = 4;
                for (int j = 0; j < 4; j++)
                    mm->flap_hist_ms[j] = now - 20 * 60 * 1000 - j;
                mm->flap_hist_count = 4;
            }
            if (i == 5) mm->state = MEMBER_SUSPECT;
            if (i == 6) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_FLAPS_10M_HIST_BUCKETS];
        int64_t sum = -1;
        int n = member_flaps_10m_hist(&tf10, "127.0.0.1:17580",
                                      now, raw, &sum);
        CHECK(n == 7);
        CHECK(raw[0] == 2 && raw[1] == 1 && raw[2] == 1 &&
              raw[3] == 1 && raw[4] == 1 && raw[5] == 1);
        CHECK(sum == 30);
        CHECK(member_flaps_10m_hist(&tf10, "127.0.0.1:17580",
                                    now, raw, NULL) == 7);
        sum = -1;
        CHECK(member_flaps_10m_hist(NULL, NULL, now, raw, &sum) == 0);
        CHECK(raw[0] == 0 && raw[5] == 0 && sum == 0);
    }

    /* Cluster traffic-totals histograms (1.39.0): lifetime
     * sent / received totals bucketed on the decade
     * 0/10/100/1000/10000 scale, both directions on one
     * scale. Sent 0/10/100/1000/10000/10001/5 gives
     * [1,2,1,1,1,1] (bound in its own bucket, never-sent
     * counted at 0); received 10001/10000/1000/100/10/0/0
     * gives [2,1,1,1,1,1] -- the two shapes read against
     * each other, so a peer climbing sent while at <=0
     * received is visible. Self (even with huge totals)
     * excluded; SUSPECT and DEAD members keep theirs. */
    {
        member_table_t tth;
        member_table_init(&tth);
        static const int64_t sent[] =
            {0, 10, 100, 1000, 10000, 10001, 5};
        static const int64_t recv[] =
            {10001, 10000, 1000, 100, 10, 0, 0};
        member_t *self = member_add(&tth, "127.0.0.1:17680", &a4, 1);
        self->traffic_sent[0] = 999999;
        self->traffic_recv[0] = 999999;
        for (int i = 0; i < 7; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17690 + i);
            member_t *mm = member_add(&tth, id, &a4, 1);
            mm->traffic_sent[0] = sent[i];
            mm->traffic_recv[0] = recv[i];
            if (i == 5) mm->state = MEMBER_SUSPECT;
            if (i == 6) mm->state = MEMBER_DEAD;
        }
        int64_t sraw[PULSE_TRAFFIC_HIST_BUCKETS];
        int64_t rraw[PULSE_TRAFFIC_HIST_BUCKETS];
        int64_t ssum = -1, rsum = -1;
        int n = member_traffic_hist(&tth, "127.0.0.1:17680",
                                    sraw, rraw, &ssum, &rsum);
        CHECK(n == 7);
        CHECK(sraw[0] == 1 && sraw[1] == 2 && sraw[2] == 1 &&
              sraw[3] == 1 && sraw[4] == 1 && sraw[5] == 1);
        CHECK(rraw[0] == 2 && rraw[1] == 1 && rraw[2] == 1 &&
              rraw[3] == 1 && rraw[4] == 1 && rraw[5] == 1);
        CHECK(ssum == 21116 && rsum == 21111);
        CHECK(member_traffic_hist(&tth, "127.0.0.1:17680",
                                  sraw, rraw, NULL, NULL) == 7);
        ssum = rsum = -1;
        CHECK(member_traffic_hist(NULL, NULL, sraw, rraw,
                                  &ssum, &rsum) == 0);
        CHECK(sraw[0] == 0 && sraw[5] == 0 && rraw[0] == 0 &&
              rraw[5] == 0 && ssum == 0 && rsum == 0);
    }

    /* Cluster probe-counts histograms (1.40.0): lifetime
     * sent / answered counts bucketed on the decade
     * 0/10/100/1000/10000 scale, both directions on one
     * scale. Sent 0/10/100/1000/10000/10001/5 gives
     * [1,2,1,1,1,1] (bound in its own bucket, never-probed
     * counted at 0); answered 10001/10000/1000/100/10/0/0
     * gives [2,1,1,1,1,1] -- the two shapes read against
     * each other, so a peer climbing sent while at <=0
     * answered is visible. Self (even with huge counts)
     * excluded; SUSPECT and DEAD members keep theirs. */
    {
        member_table_t tpc;
        member_table_init(&tpc);
        static const int64_t sent[] =
            {0, 10, 100, 1000, 10000, 10001, 5};
        static const int64_t answered[] =
            {10001, 10000, 1000, 100, 10, 0, 0};
        member_t *self = member_add(&tpc, "127.0.0.1:17780", &a4, 1);
        self->probes_sent = 999999;
        self->probes_answered = 999999;
        for (int i = 0; i < 7; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17790 + i);
            member_t *mm = member_add(&tpc, id, &a4, 1);
            mm->probes_sent = sent[i];
            mm->probes_answered = answered[i];
            if (i == 5) mm->state = MEMBER_SUSPECT;
            if (i == 6) mm->state = MEMBER_DEAD;
        }
        int64_t sraw[PULSE_PROBE_COUNT_HIST_BUCKETS];
        int64_t araw[PULSE_PROBE_COUNT_HIST_BUCKETS];
        int64_t ssum = -1, asum = -1;
        int n = member_probe_count_hist(&tpc, "127.0.0.1:17780",
                                        sraw, araw, &ssum, &asum);
        CHECK(n == 7);
        CHECK(sraw[0] == 1 && sraw[1] == 2 && sraw[2] == 1 &&
              sraw[3] == 1 && sraw[4] == 1 && sraw[5] == 1);
        CHECK(araw[0] == 2 && araw[1] == 1 && araw[2] == 1 &&
              araw[3] == 1 && araw[4] == 1 && araw[5] == 1);
        CHECK(ssum == 21116 && asum == 21111);
        CHECK(member_probe_count_hist(&tpc, "127.0.0.1:17780",
                                      sraw, araw, NULL, NULL) == 7);
        ssum = asum = -1;
        CHECK(member_probe_count_hist(NULL, NULL, sraw, araw,
                                      &ssum, &asum) == 0);
        CHECK(sraw[0] == 0 && sraw[5] == 0 && araw[0] == 0 &&
              araw[5] == 0 && ssum == 0 && asum == 0);
    }

    /* Cluster indirect-probe-counts histograms (1.41.0):
     * lifetime requested / answered / unanswered / relayless
     * counts bucketed on the decade 0/10/100/1000/10000
     * scale, all four shapes on one scale. Requested
     * 0/10/100/1000/10000/10001/5 gives [1,2,1,1,1,1]
     * (bound in its own bucket, never-escalated counted at
     * 0); answered the mirror gives [2,1,1,1,1,1];
     * unanswered all 0 gives [7,0,0,0,0,0]; relayless
     * 0/0/0/0/0/0/11 gives [6,0,1,0,0,0] -- the shapes read
     * against each other, so a peer climbing requested while
     * at <=0 answered, or relayless alone, is visible. Self
     * (even with huge counts) excluded; SUSPECT and DEAD
     * members keep theirs. */
    {
        member_table_t tic;
        member_table_init(&tic);
        static const int64_t requested[] =
            {0, 10, 100, 1000, 10000, 10001, 5};
        static const int64_t answered[] =
            {10001, 10000, 1000, 100, 10, 0, 0};
        member_t *self = member_add(&tic, "127.0.0.1:17880", &a4, 1);
        self->indirect_requested = 999999;
        self->indirect_answered = 999999;
        self->indirect_unanswered = 999999;
        self->indirect_relayless = 999999;
        for (int i = 0; i < 7; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17890 + i);
            member_t *mm = member_add(&tic, id, &a4, 1);
            mm->indirect_requested = requested[i];
            mm->indirect_answered = answered[i];
            mm->indirect_relayless = (i == 6) ? 11 : 0;
            if (i == 5) mm->state = MEMBER_SUSPECT;
            if (i == 6) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_INDIRECT_COUNT_HIST_KINDS]
                   [PULSE_INDIRECT_COUNT_HIST_BUCKETS];
        int64_t sums[PULSE_INDIRECT_COUNT_HIST_KINDS] = {-1, -1, -1, -1};
        int n = member_indirect_count_hist(&tic, "127.0.0.1:17880",
                                           raw, sums);
        CHECK(n == 7);
        CHECK(raw[0][0] == 1 && raw[0][1] == 2 && raw[0][2] == 1 &&
              raw[0][3] == 1 && raw[0][4] == 1 && raw[0][5] == 1);
        CHECK(raw[1][0] == 2 && raw[1][1] == 1 && raw[1][2] == 1 &&
              raw[1][3] == 1 && raw[1][4] == 1 && raw[1][5] == 1);
        CHECK(raw[2][0] == 7 && raw[2][1] == 0 && raw[2][5] == 0);
        CHECK(raw[3][0] == 6 && raw[3][1] == 0 && raw[3][2] == 1 &&
              raw[3][3] == 0 && raw[3][5] == 0);
        CHECK(sums[0] == 21116 && sums[1] == 21111 &&
              sums[2] == 0 && sums[3] == 11);
        CHECK(member_indirect_count_hist(&tic, "127.0.0.1:17880",
                                         raw, NULL) == 7);
        sums[0] = sums[1] = sums[2] = sums[3] = -1;
        CHECK(member_indirect_count_hist(NULL, NULL, raw, sums) == 0);
        CHECK(raw[0][0] == 0 && raw[0][5] == 0 && raw[3][0] == 0 &&
              raw[3][5] == 0 && sums[0] == 0 && sums[3] == 0);
    }

    /* Cluster relay-counts histograms (1.42.0): lifetime
     * forwarded / expired / dropped counts bucketed on the
     * decade 0/10/100/1000/10000 scale, all three shapes on
     * one scale. Forwarded 0/10/100/1000/10000/10001/5 gives
     * [1,2,1,1,1,1] (bound in its own bucket, never-relayed-
     * about counted at 0); expired the mirror gives
     * [2,1,1,1,1,1]; dropped 0/0/0/0/0/0/11 gives
     * [6,0,1,0,0,0] -- the shapes read against each other, so
     * a peer climbing dropped while at <=0 forwarded, or
     * expired alone, is visible. Self (even with huge counts)
     * excluded; SUSPECT and DEAD members keep theirs. */
    {
        member_table_t trc;
        member_table_init(&trc);
        static const int64_t forwarded[] =
            {0, 10, 100, 1000, 10000, 10001, 5};
        static const int64_t expired[] =
            {10001, 10000, 1000, 100, 10, 0, 0};
        member_t *self = member_add(&trc, "127.0.0.1:17880", &a4, 1);
        self->relay_forwarded = 999999;
        self->relay_expired = 999999;
        self->relay_dropped = 999999;
        for (int i = 0; i < 7; i++) {
            char id[64];
            snprintf(id, sizeof id, "127.0.0.1:%d", 17890 + i);
            member_t *mm = member_add(&trc, id, &a4, 1);
            mm->relay_forwarded = forwarded[i];
            mm->relay_expired = expired[i];
            mm->relay_dropped = (i == 6) ? 11 : 0;
            if (i == 5) mm->state = MEMBER_SUSPECT;
            if (i == 6) mm->state = MEMBER_DEAD;
        }
        int64_t raw[PULSE_RELAY_COUNT_HIST_KINDS]
                   [PULSE_RELAY_COUNT_HIST_BUCKETS];
        int64_t sums[PULSE_RELAY_COUNT_HIST_KINDS] = {-1, -1, -1};
        int n = member_relay_count_hist(&trc, "127.0.0.1:17880",
                                        raw, sums);
        CHECK(n == 7);
        CHECK(raw[0][0] == 1 && raw[0][1] == 2 && raw[0][2] == 1 &&
              raw[0][3] == 1 && raw[0][4] == 1 && raw[0][5] == 1);
        CHECK(raw[1][0] == 2 && raw[1][1] == 1 && raw[1][2] == 1 &&
              raw[1][3] == 1 && raw[1][4] == 1 && raw[1][5] == 1);
        CHECK(raw[2][0] == 6 && raw[2][1] == 0 && raw[2][2] == 1 &&
              raw[2][3] == 0 && raw[2][5] == 0);
        CHECK(sums[0] == 21116 && sums[1] == 21111 &&
              sums[2] == 11);
        CHECK(member_relay_count_hist(&trc, "127.0.0.1:17880",
                                      raw, NULL) == 7);
        sums[0] = sums[1] = sums[2] = -1;
        CHECK(member_relay_count_hist(NULL, NULL, raw, sums) == 0);
        CHECK(raw[0][0] == 0 && raw[0][5] == 0 && raw[2][0] == 0 &&
              raw[2][5] == 0 && sums[0] == 0 && sums[2] == 0);
    }

    /* Low-probe-rate warning (0.68.0): a peer is low when it is
     * ALIVE, at least PULSE_PROBE_WINDOW_MIN direct probes are in
     * its window, and its recent success rate — answered / sent
     * over the last PULSE_PROBE_WINDOW probes — is strictly below
     * the threshold (a rate exactly at the threshold is not low),
     * 0 disables the warning, and a peer never probed has no rate
     * and is never low. The window is matched by sequence number:
     * an ACK flips exactly its own probe's slot, a stale ACK for
     * a slot that already slid out flips nothing, and the oldest
     * outcome leaves the window once it holds 20. */
    member_table_t t6;
    member_table_init(&t6);
    member_t *m6 = member_add(&t6, "127.0.0.1:17106", &a4, 1);
    CHECK(member_probe_rate(m6) == -1); /* never probed: no rate */
    CHECK(member_is_low_probe_rate(m6, 0.5) == 0);
    CHECK(member_count_low_probe_rate(&t6, "127.0.0.1:17101", 0.5) == 0);
    /* Four probes, all answered: a rate of 1, but only four in
     * the window — below the minimum, so not judged yet. */
    for (uint32_t s = 1; s <= 4; s++) {
        member_note_probe_sent(&t6, "127.0.0.1:17106", s);
        member_note_probe_answered(&t6, "127.0.0.1:17106", s);
    }
    CHECK(m6->probe_window_count == 4);
    CHECK(member_probe_rate(m6) == 1.0);
    CHECK(member_is_low_probe_rate(m6, 0.5) == 0); /* too few to judge */
    /* A fifth probe, unanswered: 4/5 = 0.8 — judged now, and not
     * low at a 0.5 threshold. */
    member_note_probe_sent(&t6, "127.0.0.1:17106", 5);
    CHECK(member_probe_rate(m6) == 0.8);
    CHECK(member_is_low_probe_rate(m6, 0.5) == 0);
    CHECK(member_is_low_probe_rate(m6, 0.8) == 0); /* rate == threshold */
    CHECK(member_is_low_probe_rate(m6, 0.81) == 1);
    CHECK(member_is_low_probe_rate(m6, 0) == 0); /* disabled */
    /* Five more probes, none answered: 4/10 = 0.4 — low at 0.5. */
    for (uint32_t s = 6; s <= 10; s++)
        member_note_probe_sent(&t6, "127.0.0.1:17106", s);
    CHECK(member_probe_rate(m6) == 0.4);
    CHECK(member_is_low_probe_rate(m6, 0.5) == 1);
    CHECK(member_count_low_probe_rate(&t6, "127.0.0.1:17101", 0.5) == 1);
    /* Self is never counted as low (0.68.0): self never probes
     * itself, so it has no window to judge — a count that
     * included self would need a window self never fills. */
    CHECK(member_count_low_probe_rate(&t6, "127.0.0.1:17106", 0.5) == 0);
    /* An ACK for one of the unanswered probes flips exactly that
     * slot: 5/10 = 0.5 — back at the threshold, so not low. */
    member_note_probe_answered(&t6, "127.0.0.1:17106", 8);
    CHECK(member_probe_rate(m6) == 0.5);
    CHECK(member_is_low_probe_rate(m6, 0.5) == 0);
    /* Ten more unanswered probes fill the window to 20: the five
     * answered probes are still in it, so the rate is 5/20. Four
     * more unanswered probes slide the oldest outcomes out — the
     * four answered probes (seqs 1-4) leave one at a time, so the
     * rate falls to 1/20 (only seq 8 still answered). */
    for (uint32_t s = 11; s <= 20; s++)
        member_note_probe_sent(&t6, "127.0.0.1:17106", s);
    CHECK(m6->probe_window_count == 20);
    CHECK(member_probe_rate(m6) == 0.25);
    CHECK(member_is_low_probe_rate(m6, 0.5) == 1);
    for (uint32_t s = 21; s <= 24; s++)
        member_note_probe_sent(&t6, "127.0.0.1:17106", s);
    CHECK(m6->probe_window_count == 20);
    CHECK(member_probe_rate(m6) == 0.05);
    /* A stale ACK for a probe whose slot already slid out (seq 1)
     * flips nothing: the rate stays 0.05, and the answer is not
     * counted twice. */
    member_note_probe_answered(&t6, "127.0.0.1:17106", 1);
    CHECK(member_probe_rate(m6) == 0.05);
    /* An answered probe for an unknown id, and a duplicate answer
     * for a slot already flipped, are both ignored. */
    member_note_probe_answered(&t6, "127.0.0.1:17999", 8);
    CHECK(member_probe_rate(m6) == 0.05);
    member_note_probe_answered(&t6, "127.0.0.1:17106", 8);
    CHECK(member_probe_rate(m6) == 0.05);
    /* SUSPECT and DEAD peers are not low, whatever their rate:
     * the suspicion already says they are silent. */
    CHECK(member_mark_suspect(&t6, "127.0.0.1:17106", now) == 1);
    CHECK(member_is_low_probe_rate(m6, 0.5) == 0);
    CHECK(member_count_low_probe_rate(&t6, "127.0.0.1:17101", 0.5) == 0);
    /* ...but the rate itself is still measurable: a DEAD member
     * keeps its last window rate until GC, like its RTT. */
    CHECK(member_mark_dead(&t6, "127.0.0.1:17106", now) == 1);
    CHECK(member_probe_rate(m6) == 0.05);
    CHECK(member_probe_rate(NULL) == -1);
    CHECK(member_is_low_probe_rate(NULL, 0.5) == 0);

    /* Probe-rate history (0.71.0): the last 16 sampled windowed
     * rates as [[age_ms, rate], ...] pairs, oldest first — the
     * same shape as phi_history. A peer never probed has no rate
     * to sample, so sampling records nothing; a sample in the
     * same millisecond as the last one is skipped, so the ring
     * holds distinct times; and once 16 samples are in, the
     * oldest slides out, so the ring always holds the most
     * recent windowed rates. */
    member_table_t t7;
    member_table_init(&t7);
    member_t *m7 = member_add(&t7, "127.0.0.1:17107", &a4, 1);
    char rhbuf[512];
    CHECK(member_probe_rate_history_json(m7, now, rhbuf, sizeof rhbuf) == 2);
    CHECK(strcmp(rhbuf, "[]") == 0);
    member_sample_probe_rate(m7, now + 100);
    CHECK(member_probe_rate_history_json(m7, now, rhbuf, sizeof rhbuf) == 2);
    CHECK(strcmp(rhbuf, "[]") == 0); /* never probed: no rate to sample */
    /* Four probes, all answered: rate 1.00, sampled at +100. */
    for (uint32_t s = 1; s <= 4; s++) {
        member_note_probe_sent(&t7, "127.0.0.1:17107", s);
        member_note_probe_answered(&t7, "127.0.0.1:17107", s);
    }
    member_sample_probe_rate(m7, now + 100);
    CHECK(m7->probe_rate_hist_count == 1);
    CHECK(member_probe_rate_history_json(m7, now, rhbuf, sizeof rhbuf) > 2);
    CHECK(strcmp(rhbuf, "[[100,1.00]]") == 0);
    /* Same-millisecond sample: skipped, not duplicated. */
    member_sample_probe_rate(m7, now + 100);
    CHECK(m7->probe_rate_hist_count == 1);
    /* A fifth probe, unanswered: 4/5 = 0.80, sampled at +200. */
    member_note_probe_sent(&t7, "127.0.0.1:17107", 5);
    member_sample_probe_rate(m7, now + 200);
    CHECK(m7->probe_rate_hist_count == 2);
    CHECK(strcmp(rhbuf, "[[100,1.00]]") == 0); /* rhbuf not re-written */
    CHECK(member_probe_rate_history_json(m7, now, rhbuf, sizeof rhbuf) > 2);
    CHECK(strcmp(rhbuf, "[[100,1.00],[200,0.80]]") == 0);
    /* Twenty more samples, one per 100 ms, each at the current
     * rate (still 0.80 — no new probes): 22 samples in all, so
     * the ring holds the last 16 — the six earliest (100..600)
     * slide out and the oldest kept is the one at +700. */
    for (int k = 0; k < 20; k++)
        member_sample_probe_rate(m7, now + 300 + k * 100);
    CHECK(m7->probe_rate_hist_count == 16);
    CHECK(member_probe_rate_history_json(m7, now, rhbuf, sizeof rhbuf) > 2);
    CHECK(strstr(rhbuf, "[700,0.80]") == rhbuf + 1); /* oldest first */
    CHECK(strstr(rhbuf, "[100,1.00]") == NULL);      /* slid out */
    CHECK(strstr(rhbuf, "[200,0.80]") == NULL);      /* slid out */
    CHECK(strstr(rhbuf, "[600,0.80]") == NULL);      /* slid out */
    CHECK(strstr(rhbuf, "[2200,0.80]") != NULL);     /* newest kept */
    /* A buffer too small for even one pair, and a NULL member,
     * both fail instead of writing a truncated array. */
    CHECK(member_probe_rate_history_json(m7, now, rhbuf, 4) == -1);
    CHECK(member_probe_rate_history_json(NULL, now, rhbuf, sizeof rhbuf) == -1);
    member_sample_probe_rate(NULL, now + 3000); /* no crash */

    /* Effective-threshold history (1.78.0): the last 16 sampled
     * adaptive bars as [[age_ms, bar], ...] pairs, oldest first
     * — the same shape as phi_history. Before any envelope is
     * learned the bar is the configured floor; once the
     * envelope lifts it, the sample is envelope plus the 2.0
     * margin; a sample in the same millisecond as the last one
     * is skipped; and once 16 samples are in, the oldest slides
     * out. */
    member_table_t t9h;
    member_table_init(&t9h);
    member_t *m9h = member_add(&t9h, "127.0.0.1:17119", &a4, 1);
    char ehbuf[512];
    CHECK(member_phi_threshold_effective_history_json(m9h, now, ehbuf,
                                                      sizeof ehbuf) == 2);
    CHECK(strcmp(ehbuf, "[]") == 0);
    member_sample_phi_threshold_effective(m9h, 8.0, now + 100);
    CHECK(m9h->phi_threshold_effective_hist_count == 1);
    CHECK(member_phi_threshold_effective_history_json(m9h, now, ehbuf,
                                                      sizeof ehbuf) > 2);
    CHECK(strcmp(ehbuf, "[[100,8.00]]") == 0); /* floor, no envelope */
    /* Same-millisecond sample: skipped, not duplicated. */
    member_sample_phi_threshold_effective(m9h, 8.0, now + 100);
    CHECK(m9h->phi_threshold_effective_hist_count == 1);
    /* Envelope learned at 7.50: the bar lifts to 9.50. */
    m9h->phi.healthy_max = 7.5;
    member_sample_phi_threshold_effective(m9h, 8.0, now + 200);
    CHECK(m9h->phi_threshold_effective_hist_count == 2);
    CHECK(member_phi_threshold_effective_history_json(m9h, now, ehbuf,
                                                      sizeof ehbuf) > 2);
    CHECK(strcmp(ehbuf, "[[100,8.00],[200,9.50]]") == 0);
    /* Envelope decayed/reset below the floor: back to 8.00. */
    m9h->phi.healthy_max = 1.0;
    member_sample_phi_threshold_effective(m9h, 8.0, now + 300);
    CHECK(member_phi_threshold_effective_history_json(m9h, now, ehbuf,
                                                      sizeof ehbuf) > 2);
    CHECK(strcmp(ehbuf, "[[100,8.00],[200,9.50],[300,8.00]]") == 0);
    /* Twenty more samples, one per 100 ms, at the floor: 23 in
     * all, so the ring holds the last 16 — the seven earliest
     * (100..700) slide out and the oldest kept is +800. */
    for (int k = 0; k < 20; k++)
        member_sample_phi_threshold_effective(m9h, 8.0, now + 400 + k * 100);
    CHECK(m9h->phi_threshold_effective_hist_count == 16);
    CHECK(member_phi_threshold_effective_history_json(m9h, now, ehbuf,
                                                      sizeof ehbuf) > 2);
    CHECK(strstr(ehbuf, "[800,8.00]") == ehbuf + 1); /* oldest first */
    CHECK(strstr(ehbuf, "[200,9.50]") == NULL);      /* slid out */
    CHECK(strstr(ehbuf, "[2300,8.00]") != NULL);     /* newest kept */
    /* A buffer too small for even one pair, and a NULL member,
     * both fail instead of writing a truncated array. */
    CHECK(member_phi_threshold_effective_history_json(m9h, now, ehbuf,
                                                      4) == -1);
    CHECK(member_phi_threshold_effective_history_json(NULL, now, ehbuf,
                                                      sizeof ehbuf) == -1);
    member_sample_phi_threshold_effective(NULL, 8.0, now + 3000);

    /* Envelope-headroom history (1.82.0): the last 16
     * sampled headrooms (bar minus envelope) as
     * [[age_ms, headroom], ...] pairs, oldest first,
     * sampled beside the bar. Before any envelope is
     * learned the headroom reads the floor; once the
     * envelope lifts the bar it is exactly the 2.0 margin;
     * with the envelope below the floor it is floor minus
     * envelope; a same-millisecond sample is skipped; and
     * once 16 samples are in, the oldest slides out. */
    member_table_t t9j;
    member_table_init(&t9j);
    member_t *m9j = member_add(&t9j, "127.0.0.1:17121", &a4, 1);
    char hhbuf[512];
    CHECK(member_phi_envelope_headroom_history_json(m9j, now, hhbuf,
                                                    sizeof hhbuf) == 2);
    CHECK(strcmp(hhbuf, "[]") == 0);
    member_sample_phi_envelope_headroom(m9j, 8.0, now + 100);
    CHECK(m9j->phi_envelope_headroom_hist_count == 1);
    CHECK(member_phi_envelope_headroom_history_json(m9j, now, hhbuf,
                                                    sizeof hhbuf) > 2);
    CHECK(strcmp(hhbuf, "[[100,8.00]]") == 0); /* floor, no envelope */
    /* Same-millisecond sample: skipped, not duplicated. */
    member_sample_phi_envelope_headroom(m9j, 8.0, now + 100);
    CHECK(m9j->phi_envelope_headroom_hist_count == 1);
    /* Envelope learned at 7.50: bar 9.50, headroom the
     * 2.0 margin exactly. */
    m9j->phi.healthy_max = 7.5;
    member_sample_phi_envelope_headroom(m9j, 8.0, now + 200);
    CHECK(m9j->phi_envelope_headroom_hist_count == 2);
    CHECK(member_phi_envelope_headroom_history_json(m9j, now, hhbuf,
                                                    sizeof hhbuf) > 2);
    CHECK(strcmp(hhbuf, "[[100,8.00],[200,2.00]]") == 0);
    /* Envelope decayed to 1.00: bar back at the floor,
     * headroom floor minus envelope. */
    m9j->phi.healthy_max = 1.0;
    member_sample_phi_envelope_headroom(m9j, 8.0, now + 300);
    CHECK(member_phi_envelope_headroom_history_json(m9j, now, hhbuf,
                                                    sizeof hhbuf) > 2);
    CHECK(strcmp(hhbuf, "[[100,8.00],[200,2.00],[300,7.00]]") == 0);
    /* Twenty more samples, one per 100 ms, at headroom
     * 7.00: 23 in all, so the ring holds the last 16 —
     * the seven earliest (100..700) slide out and the
     * oldest kept is +800. */
    for (int k = 0; k < 20; k++)
        member_sample_phi_envelope_headroom(m9j, 8.0, now + 400 + k * 100);
    CHECK(m9j->phi_envelope_headroom_hist_count == 16);
    CHECK(member_phi_envelope_headroom_history_json(m9j, now, hhbuf,
                                                    sizeof hhbuf) > 2);
    CHECK(strstr(hhbuf, "[800,7.00]") == hhbuf + 1); /* oldest first */
    CHECK(strstr(hhbuf, "[200,2.00]") == NULL);      /* slid out */
    CHECK(strstr(hhbuf, "[2300,7.00]") != NULL);     /* newest kept */
    /* A buffer too small for even one pair, and a NULL
     * member, both fail instead of writing a truncated
     * array. */
    CHECK(member_phi_envelope_headroom_history_json(m9j, now, hhbuf,
                                                    4) == -1);
    CHECK(member_phi_envelope_headroom_history_json(NULL, now, hhbuf,
                                                    sizeof hhbuf) == -1);
    member_sample_phi_envelope_headroom(NULL, 8.0, now + 3000);

    /* Effective-threshold history summary (1.79.0): latest /
     * max / samples plus cumulative and raw buckets over the
     * sampled bars. m9h's ring now holds 16 floor samples
     * (the 9.50 lifted bar slid out), so latest=max=8.00,
     * raw [0,0,0,16,0,0] on the cluster bounds, cumulative
     * +Inf 16, sum 128.00. A fresh/NULL member: all zero. */
    {
        double elatest, emx, esum;
        int en, ecounts[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS + 1];
        int ecount;
        int64_t eraw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
        static const double ebounds[] =
            PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BOUNDS;
        member_phi_threshold_effective_history_stats(m9h, &elatest,
                                                     &emx, &en);
        CHECK(en == 16 && fabs(elatest - 8.0) < 1e-9 &&
              fabs(emx - 8.0) < 1e-9);
        member_phi_threshold_effective_history_hist(
            m9h, ebounds, PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS,
            ecounts, &esum, &ecount);
        CHECK(ecount == 16 && fabs(esum - 128.0) < 1e-9);
        CHECK(ecounts[0] == 0 && ecounts[2] == 0 &&
              ecounts[3] == 16 && ecounts[5] == 16);
        CHECK(member_phi_threshold_effective_history_buckets(
                  m9h, eraw) == 16);
        CHECK(eraw[0] == 0 && eraw[1] == 0 && eraw[2] == 0 &&
              eraw[3] == 16 && eraw[4] == 0 && eraw[5] == 0);
        /* Lifted-then-decayed: latest back at the floor, max
         * keeps the lifted bar; 5.50 in (4,6], 7.50 in (6,8],
         * 8.00 exactly at its bound's bucket. */
        member_table_t t9i;
        member_table_init(&t9i);
        member_t *m9i = member_add(&t9i, "127.0.0.1:17120", &a4, 1);
        member_phi_threshold_effective_history_stats(m9i, &elatest,
                                                     &emx, &en);
        CHECK(en == 0 && elatest == 0.0 && emx == 0.0);
        CHECK(member_phi_threshold_effective_history_buckets(
                  m9i, eraw) == 0);
        CHECK(eraw[3] == 0);
        member_sample_phi_threshold_effective(m9i, 5.5, now + 100);
        m9i->phi.healthy_max = 5.5;
        member_sample_phi_threshold_effective(m9i, 5.5, now + 200);
        m9i->phi.healthy_max = 6.0;
        member_sample_phi_threshold_effective(m9i, 8.0, now + 300);
        member_phi_threshold_effective_history_stats(m9i, &elatest,
                                                     &emx, &en);
        CHECK(en == 3 && fabs(elatest - 8.0) < 1e-9 &&
              fabs(emx - 8.0) < 1e-9);
        member_phi_threshold_effective_history_hist(
            m9i, ebounds, PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS,
            ecounts, &esum, &ecount);
        CHECK(ecount == 3 && fabs(esum - 21.0) < 1e-9);
        CHECK(ecounts[0] == 0 && ecounts[1] == 0 &&
              ecounts[2] == 1 && ecounts[3] == 3 &&
              ecounts[5] == 3);
        CHECK(member_phi_threshold_effective_history_buckets(
                  m9i, eraw) == 3);
        CHECK(eraw[2] == 1 && eraw[3] == 2 && eraw[4] == 0);
        member_phi_threshold_effective_history_stats(NULL, &elatest,
                                                     &emx, &en);
        CHECK(en == 0 && elatest == 0.0 && emx == 0.0);
        member_phi_threshold_effective_history_hist(
            NULL, ebounds, PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS,
            ecounts, &esum, &ecount);
        CHECK(ecount == 0 && esum == 0.0 && ecounts[5] == 0);
        CHECK(member_phi_threshold_effective_history_buckets(
                  NULL, eraw) == 0);
        /* History copy (1.81.0): m9i's pairs oldest first
         * for the WATCH freeze; NULL copies none. */
        int64_t eages[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
        double ebars[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
        CHECK(member_phi_threshold_effective_history_copy(
                  m9i, now, eages, ebars) == 3);
        CHECK(eages[0] == 100 && eages[1] == 200 &&
              eages[2] == 300);
        CHECK(fabs(ebars[0] - 5.5) < 1e-9 &&
              fabs(ebars[1] - 7.5) < 1e-9 &&
              fabs(ebars[2] - 8.0) < 1e-9);
        CHECK(member_phi_threshold_effective_history_copy(
                  NULL, now, eages, ebars) == 0);
    }

    /* Envelope-headroom history summary (1.83.0): latest /
     * min / samples plus cumulative and raw buckets.
     * m9j's ring holds 16 samples at 7.00 (the 8.00/2.00
     * slid out), so latest=min=7.00, raw [0,0,0,0,16,0],
     * sum 112.00. Fresh member [8.00 floor, 2.00 margin,
     * 7.00]: latest 7.00, min 2.00 (fails downward), raw
     * [1,0,0,0,2,0] on <=2,(2,3],(3,4],(4,6],(6,8],>8,
     * cumulative 1/1/1/1/3/3, sum 17.00. NULL: all zero. */
    {
        double hlatest, hmn, hsum2;
        int hn, hcounts2[PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS + 1];
        int hcount2;
        int64_t hraw[PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
        static const double hbounds[] =
            PULSE_PHI_ENVELOPE_HEADROOM_HIST_BOUNDS;
        member_phi_envelope_headroom_history_stats(m9j, &hlatest,
                                                   &hmn, &hn);
        CHECK(hn == 16 && fabs(hlatest - 7.0) < 1e-9 &&
              fabs(hmn - 7.0) < 1e-9);
        member_phi_envelope_headroom_history_hist(
            m9j, hbounds, PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS,
            hcounts2, &hsum2, &hcount2);
        CHECK(hcount2 == 16 && fabs(hsum2 - 112.0) < 1e-9);
        CHECK(hcounts2[0] == 0 && hcounts2[3] == 0 &&
              hcounts2[4] == 16 && hcounts2[5] == 16);
        CHECK(member_phi_envelope_headroom_history_buckets(
                  m9j, hraw) == 16);
        CHECK(hraw[0] == 0 && hraw[4] == 16 && hraw[5] == 0);
        member_table_t t9k;
        member_table_init(&t9k);
        member_t *m9k = member_add(&t9k, "127.0.0.1:17122", &a4, 1);
        member_phi_envelope_headroom_history_stats(m9k, &hlatest,
                                                   &hmn, &hn);
        CHECK(hn == 0 && hlatest == 0.0 && hmn == 0.0);
        CHECK(member_phi_envelope_headroom_history_buckets(
                  m9k, hraw) == 0);
        member_sample_phi_envelope_headroom(m9k, 8.0, now + 100);
        m9k->phi.healthy_max = 7.5;
        member_sample_phi_envelope_headroom(m9k, 8.0, now + 200);
        m9k->phi.healthy_max = 1.0;
        member_sample_phi_envelope_headroom(m9k, 8.0, now + 300);
        member_phi_envelope_headroom_history_stats(m9k, &hlatest,
                                                   &hmn, &hn);
        CHECK(hn == 3 && fabs(hlatest - 7.0) < 1e-9 &&
              fabs(hmn - 2.0) < 1e-9);
        member_phi_envelope_headroom_history_hist(
            m9k, hbounds, PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS,
            hcounts2, &hsum2, &hcount2);
        CHECK(hcount2 == 3 && fabs(hsum2 - 17.0) < 1e-9);
        CHECK(hcounts2[0] == 1 && hcounts2[1] == 1 &&
              hcounts2[3] == 1 && hcounts2[4] == 3 &&
              hcounts2[5] == 3);
        CHECK(member_phi_envelope_headroom_history_buckets(
                  m9k, hraw) == 3);
        CHECK(hraw[0] == 1 && hraw[1] == 0 && hraw[4] == 2 &&
              hraw[5] == 0);
        member_phi_envelope_headroom_history_stats(NULL, &hlatest,
                                                   &hmn, &hn);
        CHECK(hn == 0 && hlatest == 0.0 && hmn == 0.0);
        member_phi_envelope_headroom_history_hist(
            NULL, hbounds, PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS,
            hcounts2, &hsum2, &hcount2);
        CHECK(hcount2 == 0 && hsum2 == 0.0 && hcounts2[5] == 0);
        CHECK(member_phi_envelope_headroom_history_buckets(
                  NULL, hraw) == 0);
        /* History copy (1.85.0): m9k's pairs oldest first
         * for the WATCH freeze; NULL copies none. */
        int64_t hages[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
        double hhrs[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
        CHECK(member_phi_envelope_headroom_history_copy(
                  m9k, now, hages, hhrs) == 3);
        CHECK(hages[0] == 100 && hages[1] == 200 &&
              hages[2] == 300);
        CHECK(fabs(hhrs[0] - 8.0) < 1e-9 &&
              fabs(hhrs[1] - 2.0) < 1e-9 &&
              fabs(hhrs[2] - 7.0) < 1e-9);
        CHECK(member_phi_envelope_headroom_history_copy(
                  NULL, now, hages, hhrs) == 0);
        /* Time at margin (1.86.0): m9k [8.00, 2.00, 7.00]
         * is 1 margin sample of 3; m9j's 16 at 7.00 none;
         * fresh/NULL all zero. */
        int msamp, mcnt;
        double mshare;
        member_phi_envelope_headroom_time_at_margin(
            m9k, &msamp, &mcnt, &mshare);
        CHECK(msamp == 1 && mcnt == 3 &&
              fabs(mshare - 1.0 / 3.0) < 1e-9);
        member_phi_envelope_headroom_time_at_margin(
            m9j, &msamp, &mcnt, &mshare);
        CHECK(msamp == 0 && mcnt == 16 && mshare == 0.0);
        member_table_t t9l;
        member_table_init(&t9l);
        member_t *m9l = member_add(&t9l, "127.0.0.1:17123", &a4, 1);
        member_phi_envelope_headroom_time_at_margin(
            m9l, &msamp, &mcnt, &mshare);
        CHECK(msamp == 0 && mcnt == 0 && mshare == 0.0);
        member_sample_phi_envelope_headroom(m9l, 8.0, now + 100);
        m9l->phi.healthy_max = 7.5;
        member_sample_phi_envelope_headroom(m9l, 8.0, now + 200);
        member_phi_envelope_headroom_time_at_margin(
            m9l, &msamp, &mcnt, &mshare);
        CHECK(msamp == 1 && mcnt == 2 && mshare == 0.5);
        member_phi_envelope_headroom_time_at_margin(
            NULL, &msamp, &mcnt, &mshare);
        CHECK(msamp == 0 && mcnt == 0 && mshare == 0.0);
        /* Cluster time at margin (1.89.0): sampled windows
         * summed cluster-wide. Self sampled at the margin
         * is excluded, an unsampled peer is excluded, and
         * a DEAD peer keeps its frozen window: peer
         * [8.00, 2.00, 7.00] plus DEAD [2.00, 2.00] is
         * 2 members, 3 margin samples of 5, share 0.6.
         * NULL table: all zero. */
        member_table_t t9m;
        member_table_init(&t9m);
        member_t *self9m = member_add(&t9m, "127.0.0.1:17124",
                                      &a4, 1);
        self9m->phi.healthy_max = 7.5;
        member_sample_phi_envelope_headroom(self9m, 8.0,
                                            now + 100);
        member_t *peer9m = member_add(&t9m, "127.0.0.1:17125",
                                      &a4, 1);
        member_sample_phi_envelope_headroom(peer9m, 8.0,
                                            now + 100);
        peer9m->phi.healthy_max = 7.5;
        member_sample_phi_envelope_headroom(peer9m, 8.0,
                                            now + 200);
        peer9m->phi.healthy_max = 1.0;
        member_sample_phi_envelope_headroom(peer9m, 8.0,
                                            now + 300);
        member_t *dead9m = member_add(&t9m, "127.0.0.1:17126",
                                      &a4, 1);
        dead9m->phi.healthy_max = 7.5;
        member_sample_phi_envelope_headroom(dead9m, 8.0,
                                            now + 100);
        member_sample_phi_envelope_headroom(dead9m, 8.0,
                                            now + 200);
        dead9m->state = MEMBER_DEAD;
        member_add(&t9m, "127.0.0.1:17127", &a4, 1);
        int cmembers = member_phi_envelope_headroom_margin_cluster(
            &t9m, "127.0.0.1:17124", &msamp, &mcnt, &mshare);
        CHECK(cmembers == 2 && msamp == 3 && mcnt == 5 &&
              fabs(mshare - 0.6) < 1e-9);
        cmembers = member_phi_envelope_headroom_margin_cluster(
            NULL, "127.0.0.1:17124", &msamp, &mcnt, &mshare);
        CHECK(cmembers == 0 && msamp == 0 && mcnt == 0 &&
              mshare == 0.0);
    }

    /* Probe-rate history stats and histogram (0.74.0): the
     * latest and minimum of the sampled rates, and how many
     * samples the ring holds — the minimum, not the maximum,
     * because the rate fails downward — plus cumulative bucket
     * counts over the same samples. A fresh member has no
     * samples: latest/min 0.0, count 0, an all-zero histogram
     * with sum 0.0; a NULL member reports the same instead of
     * crashing. */
    member_table_t t8;
    member_table_init(&t8);
    member_t *m8 = member_add(&t8, "127.0.0.1:17108", &a4, 1);
    double latest, mn, hsum;
    int n, hcounts[PULSE_PROBE_RATE_HIST_NBOUNDS + 1], hcount;
    member_probe_rate_history_stats(m8, &latest, &mn, &n);
    CHECK(latest == 0.0 && mn == 0.0 && n == 0);
    member_probe_rate_history_hist(m8, (const double[]){0.5, 0.75, 0.9,
                                                         0.95, 1.0},
                                   PULSE_PROBE_RATE_HIST_NBOUNDS, hcounts,
                                   &hsum, &hcount);
    CHECK(hcount == 0 && hsum == 0.0 && hcounts[0] == 0 &&
          hcounts[PULSE_PROBE_RATE_HIST_NBOUNDS] == 0);
    member_probe_rate_history_stats(NULL, &latest, &mn, &n);
    CHECK(latest == 0.0 && mn == 0.0 && n == 0);
    member_probe_rate_history_hist(NULL, (const double[]){0.5, 0.75, 0.9,
                                                           0.95, 1.0},
                                   PULSE_PROBE_RATE_HIST_NBOUNDS, hcounts,
                                   &hsum, &hcount);
    CHECK(hcount == 0 && hsum == 0.0 &&
          hcounts[PULSE_PROBE_RATE_HIST_NBOUNDS] == 0);
    /* Five probes: answer three (0.60), sample; answer a fourth
     * (0.80), sample; answer the fifth (1.00), sample — so the
     * latest is the recovery to 1.00 while the minimum is the
     * 0.60 dip, and the histogram holds one sample in each of
     * the 0.75, 0.9 and 1.0 buckets. */
    for (uint32_t s = 1; s <= 5; s++)
        member_note_probe_sent(&t8, "127.0.0.1:17108", s);
    member_note_probe_answered(&t8, "127.0.0.1:17108", 1);
    member_note_probe_answered(&t8, "127.0.0.1:17108", 2);
    member_note_probe_answered(&t8, "127.0.0.1:17108", 3);
    member_sample_probe_rate(m8, now + 100);
    member_note_probe_answered(&t8, "127.0.0.1:17108", 4);
    member_sample_probe_rate(m8, now + 200);
    member_note_probe_answered(&t8, "127.0.0.1:17108", 5);
    member_sample_probe_rate(m8, now + 300);
    member_probe_rate_history_stats(m8, &latest, &mn, &n);
    CHECK(n == 3);
    CHECK(fabs(latest - 1.00) < 1e-9);
    CHECK(fabs(mn - 0.60) < 1e-9);
    static const double rbounds[] = PULSE_PROBE_RATE_HIST_BOUNDS;
    member_probe_rate_history_hist(m8, rbounds,
                                   PULSE_PROBE_RATE_HIST_NBOUNDS, hcounts,
                                   &hsum, &hcount);
    CHECK(hcount == 3);
    CHECK(fabs(hsum - 2.40) < 1e-9);
    CHECK(hcounts[0] == 0); /* le 0.5: none */
    CHECK(hcounts[1] == 1); /* le 0.75: the 0.60 sample */
    CHECK(hcounts[2] == 2); /* le 0.9: 0.60 and 0.80 */
    CHECK(hcounts[3] == 2); /* le 0.95: same two */
    CHECK(hcounts[4] == 3); /* le 1.0: all three */
    CHECK(hcounts[5] == 3); /* +Inf: every sample */
    /* Raw probe-rate buckets (1.30.0): [0.60, 0.80, 1.00] ->
     * [0,1,1,0,1,0], the successive differences of the
     * cumulative counts above, summing to the 3 samples; the
     * >1 bucket is structurally 0. NULL/unsampled: 0, all zero. */
    int64_t raw[PULSE_PROBE_RATE_HIST_BUCKETS];
    CHECK(member_probe_rate_history_buckets(m8, raw) == 3);
    CHECK(raw[0] == 0 && raw[1] == 1 && raw[2] == 1);
    CHECK(raw[3] == 0 && raw[4] == 1 && raw[5] == 0);
    CHECK(member_probe_rate_history_buckets(NULL, raw) == 0);
    CHECK(raw[0] == 0 && raw[5] == 0);
    /* A sample exactly at a bound lands in that bucket: 3 of 4
     * answered is exactly 0.75, so it counts under le 0.75 and
     * not under le 0.5. */
    member_table_t t9;
    member_table_init(&t9);
    member_t *m9 = member_add(&t9, "127.0.0.1:17109", &a4, 1);
    for (uint32_t s = 1; s <= 4; s++)
        member_note_probe_sent(&t9, "127.0.0.1:17109", s);
    member_note_probe_answered(&t9, "127.0.0.1:17109", 1);
    member_note_probe_answered(&t9, "127.0.0.1:17109", 2);
    member_note_probe_answered(&t9, "127.0.0.1:17109", 3);
    member_sample_probe_rate(m9, now + 100);
    member_probe_rate_history_stats(m9, &latest, &mn, &n);
    CHECK(n == 1);
    CHECK(fabs(latest - 0.75) < 1e-9);
    CHECK(fabs(mn - 0.75) < 1e-9);
    member_probe_rate_history_hist(m9, rbounds,
                                   PULSE_PROBE_RATE_HIST_NBOUNDS, hcounts,
                                   &hsum, &hcount);
    CHECK(hcount == 1);
    CHECK(hcounts[0] == 0);
    CHECK(hcounts[1] == 1);
    CHECK(hcounts[5] == 1);
    /* Boundary raw bucket (1.30.0): exactly 0.75 lands in
     * (0.5,0.75], not (0.75,0.9]. */
    CHECK(member_probe_rate_history_buckets(m9, raw) == 1);
    CHECK(raw[0] == 0 && raw[1] == 1 && raw[2] == 0 && raw[5] == 0);
    /* The wrapped ring (0.71.0's m7, 16 samples all 0.80): the
     * stats read the last 16, not the 22 taken, and the
     * histogram buckets all 16 under le 0.9. */
    member_probe_rate_history_stats(m7, &latest, &mn, &n);
    CHECK(n == 16);
    CHECK(fabs(latest - 0.80) < 1e-9);
    CHECK(fabs(mn - 0.80) < 1e-9);
    member_probe_rate_history_hist(m7, rbounds,
                                   PULSE_PROBE_RATE_HIST_NBOUNDS, hcounts,
                                   &hsum, &hcount);
    CHECK(hcount == 16);
    CHECK(fabs(hsum - 12.80) < 1e-9);
    CHECK(hcounts[0] == 0);
    CHECK(hcounts[1] == 0);
    CHECK(hcounts[2] == 16);
    CHECK(hcounts[5] == 16);
    /* Wrapped ring raw buckets (1.30.0): all 16 kept samples
     * are 0.80, so (0.75,0.9] holds 16 -- the window, not the
     * 22 samples taken. */
    CHECK(member_probe_rate_history_buckets(m7, raw) == 16);
    CHECK(raw[0] == 0 && raw[1] == 0 && raw[2] == 16);
    CHECK(raw[3] == 0 && raw[4] == 0 && raw[5] == 0);

    /* Flap counter (0.75.0): one completed ALIVE -> SUSPECT ->
     * ALIVE cycle (a refuted suspicion) or ALIVE -> SUSPECT ->
     * DEAD (the peer died after being suspected) is one flap,
     * and the recent count is how many completed inside the
     * last 10 minutes. A suspicion alone is not a flap yet —
     * the cycle only completes when the member leaves SUSPECT —
     * and a direct ALIVE -> DEAD with no suspicion in between
     * is not one either. */
    member_table_t tf;
    member_table_init(&tf);
    member_t *mf = member_add(&tf, "127.0.0.1:17110", &a4, 1);
    CHECK(mf->flap_count == 0);
    CHECK(member_flaps_recent(mf, now) == 0);
    CHECK(member_flaps_recent(NULL, now) == 0);
    CHECK(member_mark_suspect(&tf, "127.0.0.1:17110", now + 100) == 1);
    CHECK(mf->flap_count == 0); /* suspected, not yet flapped */
    CHECK(member_flaps_recent(mf, now + 100) == 0);
    CHECK(member_mark_alive(&tf, "127.0.0.1:17110", &a4, 1, now + 200) == 1);
    CHECK(mf->flap_count == 1);
    CHECK(member_flaps_recent(mf, now + 200) == 1);
    /* A second suspicion that ends in death is a second flap. */
    CHECK(member_mark_suspect(&tf, "127.0.0.1:17110", now + 300) == 1);
    CHECK(member_mark_dead(&tf, "127.0.0.1:17110", now + 400) == 1);
    CHECK(mf->flap_count == 2);
    CHECK(member_flaps_recent(mf, now + 400) == 2);
    /* A restart is not a flap: the DEAD -> ALIVE leg is a new
     * life, and the SUSPECT -> DEAD leg already counted the
     * cycle when the peer died — and a direct ALIVE -> DEAD
     * after the restart counts nothing either. */
    CHECK(member_mark_alive(&tf, "127.0.0.1:17110", &a4, 2, now + 500) == 1);
    CHECK(mf->flap_count == 2);
    CHECK(member_mark_dead(&tf, "127.0.0.1:17110", now + 600) == 1);
    CHECK(mf->flap_count == 2);
    /* A third cycle, back through SUSPECT and ALIVE. */
    CHECK(member_mark_alive(&tf, "127.0.0.1:17110", &a4, 3, now + 700) == 1);
    CHECK(member_mark_suspect(&tf, "127.0.0.1:17110", now + 800) == 1);
    CHECK(member_mark_alive(&tf, "127.0.0.1:17110", &a4, 3, now + 900) == 1);
    CHECK(mf->flap_count == 3);
    /* The 10-minute window: the three flaps completed at +200,
     * +400 and +900, so at exactly one window after the first
     * all three still count, one millisecond later the first
     * has aged out, and a window after the last none do. */
    CHECK(member_flaps_recent(mf, now + 200 + PULSE_FLAP_WINDOW_MS) == 3);
    CHECK(member_flaps_recent(mf, now + 201 + PULSE_FLAP_WINDOW_MS) == 2);
    CHECK(member_flaps_recent(mf, now + 901 + PULSE_FLAP_WINDOW_MS) == 0);
    /* The ring holds the last 16 flap times: 20 more cycles in
     * quick succession push the lifetime count to 23, but the
     * recent count saturates at 16 — the honest limit of the
     * bounded ring, documented on the surfaces. */
    for (int k = 0; k < 20; k++) {
        member_mark_suspect(&tf, "127.0.0.1:17110", now + 1000 + k * 10);
        member_mark_alive(&tf, "127.0.0.1:17110", &a4, 3,
                          now + 1005 + k * 10);
    }
    CHECK(mf->flap_count == 23);
    CHECK(mf->flap_hist_count == 16);
    CHECK(member_flaps_recent(mf, now + 1200) == 16);
    /* Gossip-learned transitions count the same way (0.75.0):
     * a member that arrives SUSPECT from gossip — never ALIVE
     * on this node — and is then reported ALIVE is not a flap,
     * since the cycle never started here; but once it is ALIVE
     * here, a gossip-learned SUSPECT -> ALIVE and a
     * gossip-learned SUSPECT -> DEAD each count one. */
    member_table_t tg;
    member_table_init(&tg);
    CHECK(member_merge(&tg, "127.0.0.1:17101", "127.0.0.1:17111", &a4,
                       1, MEMBER_SUSPECT, now) == MERGE_NEW);
    member_t *mg = member_find(&tg, "127.0.0.1:17111");
    CHECK(mg != NULL);
    CHECK(mg->flap_count == 0);
    CHECK(member_merge(&tg, "127.0.0.1:17101", "127.0.0.1:17111", &a4,
                       2, MEMBER_ALIVE, now + 100) == MERGE_CHANGED);
    CHECK(mg->flap_count == 0);
    CHECK(member_merge(&tg, "127.0.0.1:17101", "127.0.0.1:17111", &a4,
                       2, MEMBER_SUSPECT, now + 200) == MERGE_CHANGED);
    CHECK(member_merge(&tg, "127.0.0.1:17101", "127.0.0.1:17111", &a4,
                       3, MEMBER_ALIVE, now + 300) == MERGE_CHANGED);
    CHECK(mg->flap_count == 1);
    CHECK(member_flaps_recent(mg, now + 300) == 1);
    CHECK(member_merge(&tg, "127.0.0.1:17101", "127.0.0.1:17111", &a4,
                       3, MEMBER_SUSPECT, now + 400) == MERGE_CHANGED);
    CHECK(member_merge(&tg, "127.0.0.1:17101", "127.0.0.1:17111", &a4,
                       3, MEMBER_DEAD, now + 500) == MERGE_CHANGED);
    CHECK(mg->flap_count == 2);
    CHECK(member_flaps_recent(mg, now + 500) == 2);

    /* Flap-rate warning (0.76.0): a member counts as flap-rate
     * when it is ALIVE and at least threshold of its completed
     * flap cycles fall inside the last 10 minutes — the count
     * is the same member_flaps_recent the surfaces report, so
     * the predicate and the surfaces agree. The comparison is
     * at or above: a threshold of 3 fires on the third flap,
     * not the fourth. A disabled threshold (0 or negative)
     * never counts, a peer that never flapped never counts, and
     * a SUSPECT or DEAD peer does not count either — the
     * warning is for a peer still counted ALIVE. The count only
     * falls as flaps age out of the window, so a peer at the
     * threshold stops counting a window after its earliest flap
     * — that is the recovery the probe cycle turns into a
     * FLAPOK. The table count excludes self: self never
     * suspects itself, so it has no flaps to judge. */
    member_table_t tr;
    member_table_init(&tr);
    member_t *mr = member_add(&tr, "127.0.0.1:17112", &a4, 1);
    CHECK(member_is_flap_rate(NULL, 1, now) == 0);
    CHECK(member_is_flap_rate(mr, 0, now + 100) == 0);
    CHECK(member_is_flap_rate(mr, -1, now + 100) == 0);
    CHECK(member_is_flap_rate(mr, 1, now + 100) == 0);
    /* Three cycles: SUSPECT -> ALIVE, SUSPECT -> ALIVE,
     * SUSPECT -> ALIVE, completing at +200, +400 and +600. */
    CHECK(member_mark_suspect(&tr, "127.0.0.1:17112", now + 100) == 1);
    CHECK(member_mark_alive(&tr, "127.0.0.1:17112", &a4, 1,
                            now + 200) == 1);
    CHECK(member_mark_suspect(&tr, "127.0.0.1:17112", now + 300) == 1);
    CHECK(member_mark_alive(&tr, "127.0.0.1:17112", &a4, 1,
                            now + 400) == 1);
    CHECK(member_mark_suspect(&tr, "127.0.0.1:17112", now + 500) == 1);
    CHECK(member_mark_alive(&tr, "127.0.0.1:17112", &a4, 1,
                            now + 600) == 1);
    CHECK(mr->flap_count == 3);
    CHECK(member_is_flap_rate(mr, 1, now + 700) == 1);
    CHECK(member_is_flap_rate(mr, 3, now + 700) == 1);
    CHECK(member_is_flap_rate(mr, 4, now + 700) == 0);
    /* A SUSPECT peer does not count, even at the threshold. */
    CHECK(member_mark_suspect(&tr, "127.0.0.1:17112", now + 800) == 1);
    CHECK(member_is_flap_rate(mr, 1, now + 800) == 0);
    /* A DEAD peer does not count either — and the suspicion
     * that just ended in death is a fourth flap. */
    CHECK(member_mark_dead(&tr, "127.0.0.1:17112", now + 900) == 1);
    CHECK(mr->flap_count == 4);
    CHECK(member_is_flap_rate(mr, 1, now + 900) == 0);
    /* The recovery: revive the peer first — a DEAD peer never
     * counts, so the ageing has to be judged on an ALIVE one.
     * A window after the earliest flap it ages out, so 3 of
     * the 4 still count — at the threshold, but below 4 — and
     * a window after the last, none do. */
    CHECK(member_mark_alive(&tr, "127.0.0.1:17112", &a4, 2,
                            now + 1000) == 1);
    CHECK(member_is_flap_rate(mr, 4,
                              now + 201 + PULSE_FLAP_WINDOW_MS) == 0);
    CHECK(member_is_flap_rate(mr, 3,
                              now + 201 + PULSE_FLAP_WINDOW_MS) == 1);
    CHECK(member_is_flap_rate(mr, 1,
                              now + 901 + PULSE_FLAP_WINDOW_MS) == 0);
    /* The table count: mr is ALIVE again with all four flaps
     * recent, so it counts at a threshold of 4 and not at 5 —
     * and the count is 0 with the warning disabled, and 0 when
     * the member itself is passed as self. */
    CHECK(member_count_flap_rate(&tr, "127.0.0.1:17101", 4,
                                 now + 1000) == 1);
    CHECK(member_count_flap_rate(&tr, "127.0.0.1:17101", 5,
                                 now + 1000) == 0);
    CHECK(member_count_flap_rate(&tr, "127.0.0.1:17101", 0,
                                 now + 1000) == 0);
    CHECK(member_count_flap_rate(&tr, "127.0.0.1:17112", 4,
                                 now + 1000) == 0);

    /* gossip fanout: 1 + floor(log2(peers)), capped at 4 */
    CHECK(member_gossip_fanout(0) == 1);
    CHECK(member_gossip_fanout(1) == 1);
    CHECK(member_gossip_fanout(2) == 2);
    CHECK(member_gossip_fanout(3) == 2);
    CHECK(member_gossip_fanout(4) == 3);
    CHECK(member_gossip_fanout(7) == 3);
    CHECK(member_gossip_fanout(8) == 4);
    CHECK(member_gossip_fanout(16) == 4);
    CHECK(member_gossip_fanout(63) == 4);

    printf("test_member: %d checks, %d failures\n", checks, failures);
    return failures ? 1 : 0;
}
