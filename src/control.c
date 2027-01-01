#define _POSIX_C_SOURCE 200809L
#include "control.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "phi.h"
#include "gossip.h"

#define CONTROL_MAX_LINE 1024

/* WATCH heartbeat (0.32.0): ms a stream may go without sending a
 * line before it sends a HEARTBEAT line of its own, so a client on
 * a quiet cluster can tell "nothing happened" from "the connection
 * died silently". Five seconds: long enough that a busy cluster
 * never sees one (events reset the clock), short enough that a
 * half-open connection is noticed quickly. */
#define WATCH_HEARTBEAT_IDLE_MS 5000

/* WATCH subscribers (0.33.0): how many WATCH streams are currently
 * connected, and how many WATCH sessions the node has served since
 * startup — so an operator polling METRICS or JSON can see how many
 * consumers are attached to the event stream. Counted here, in the
 * control plane, because the watch threads live here: the current
 * count is live state, like slow_peers, not a failure-detector
 * metric, so it needs no hook. A session is counted when its thread
 * starts (a WATCH refused up front — bad filter, no watch hooks —
 * never becomes a session); the count drops when the thread ends,
 * so a client that went away is gone from the count within about a
 * second of the disconnect being noticed.
 *
 * WATCH delivery / drop counts (0.34.0): per stream, how many
 * EVENT lines were actually sent (delivered), how many events the
 * stream consumed but skipped because its type/id filter excluded
 * them (filtered), and how many events it lost because they had
 * already scrolled out of the bounded event ring before the stream
 * could consume them (dropped — a replay GAP, or a mid-stream gap
 * that ends the stream). The per-stream counts live in a small
 * fixed registry (one slot per stream, at most WATCH_MAX_STREAMS
 * concurrent streams — a 65th stream still works and still feeds
 * the totals, it just has no slot to list), and the lifetime
 * totals accumulate every counted event, so METRICS and JSON
 * report the totals including what live streams have done so far,
 * not only what finished streams did. All of it is guarded by the
 * one watch mutex: the counts are updated once per event, which
 * is cheap next to the send itself. */
#define WATCH_MAX_STREAMS 64

typedef struct {
    uint64_t session; /* session number assigned at stream start */
    uint64_t delivered; /* EVENT lines sent on this stream */
    uint64_t filtered; /* events consumed but skipped by the filter */
    uint64_t dropped; /* events lost to a gap, never deliverable */
    int paused; /* 1 when this stream is paused (0.37.0) */
    int active;
} watch_stream_stat_t;

/* WATCH pause (0.37.0): one entry per live WATCH stream, keyed by
 * its session number, holding the stream's paused flag. A paused
 * stream stops consuming events — its thread waits instead of
 * calling watch_next — so a slow consumer can stop the flow
 * without closing the connection, and resume later with the ring
 * replaying what it missed (or the gap signal when the ring has
 * scrolled past it). The entries live in a list of their own,
 * separate from the 64-slot counts registry above: any live
 * session can be paused, listed or not. The list is guarded by
 * g_watch_mu; an entry is freed only by its own stream's thread
 * when the stream ends, so a PAUSE / RESUME command can only ever
 * find entries for streams that are still alive. */
typedef struct watch_pause_entry {
    uint64_t session;
    int paused; /* 1 when the stream is paused */
    struct watch_pause_entry *next;
} watch_pause_entry_t;

static pthread_mutex_t g_watch_mu = PTHREAD_MUTEX_INITIALIZER;
static watch_pause_entry_t *g_watch_pause_list; /* under g_watch_mu */

/* Find a pause entry by session. The caller must hold g_watch_mu. */
static watch_pause_entry_t *watch_pause_find_locked(uint64_t session) {
    for (watch_pause_entry_t *e = g_watch_pause_list; e; e = e->next)
        if (e->session == session) return e;
    return NULL;
}

/* Register a pause entry for a new stream. Returns the entry, or
 * NULL on allocation failure: the stream still runs, it just
 * cannot be paused (a PAUSE for its session then answers
 * "unknown watch session"). */
static watch_pause_entry_t *watch_pause_register(uint64_t session) {
    watch_pause_entry_t *e = malloc(sizeof *e);
    if (!e) return NULL;
    e->session = session;
    e->paused = 0;
    pthread_mutex_lock(&g_watch_mu);
    e->next = g_watch_pause_list;
    g_watch_pause_list = e;
    pthread_mutex_unlock(&g_watch_mu);
    return e;
}

static void watch_pause_unregister(watch_pause_entry_t *e) {
    if (!e) return;
    pthread_mutex_lock(&g_watch_mu);
    watch_pause_entry_t **p = &g_watch_pause_list;
    while (*p && *p != e) p = &(*p)->next;
    if (*p) *p = e->next;
    pthread_mutex_unlock(&g_watch_mu);
    free(e);
}

/* Set the paused flag for the stream with this session number.
 * Returns 0 on success, -1 when no live stream has that session. */
static int watch_pause_set(uint64_t session, int paused) {
    pthread_mutex_lock(&g_watch_mu);
    watch_pause_entry_t *e = watch_pause_find_locked(session);
    if (e) e->paused = paused;
    pthread_mutex_unlock(&g_watch_mu);
    return e ? 0 : -1;
}

/* Is this stream paused? A watch thread reads its own entry's
 * flag; a NULL entry (allocation failed at stream start) is never
 * paused. */
static int watch_pause_is_paused(watch_pause_entry_t *e) {
    if (!e) return 0;
    pthread_mutex_lock(&g_watch_mu);
    int p = e->paused;
    pthread_mutex_unlock(&g_watch_mu);
    return p;
}

static int g_watch_current = 0;
static uint64_t g_watch_total = 0;
static uint64_t g_watch_delivered_total = 0;
static uint64_t g_watch_filtered_total = 0;
static uint64_t g_watch_dropped_total = 0;
static watch_stream_stat_t g_watch_streams[WATCH_MAX_STREAMS];

typedef struct {
    int current;
    uint64_t sessions;
    uint64_t delivered;
    uint64_t filtered;
    uint64_t dropped;
    int paused; /* WATCH streams paused right now (0.37.0) */
    watch_stream_stat_t streams[WATCH_MAX_STREAMS];
    int n_streams;
} watch_stats_t;

static void watch_stats_snapshot(watch_stats_t *out) {
    pthread_mutex_lock(&g_watch_mu);
    out->current = g_watch_current;
    out->sessions = g_watch_total;
    out->delivered = g_watch_delivered_total;
    out->filtered = g_watch_filtered_total;
    out->dropped = g_watch_dropped_total;
    out->paused = 0;
    for (watch_pause_entry_t *e = g_watch_pause_list; e; e = e->next)
        if (e->paused) out->paused++;
    out->n_streams = 0;
    for (int i = 0; i < WATCH_MAX_STREAMS; i++) {
        if (g_watch_streams[i].active) {
            watch_stream_stat_t s = g_watch_streams[i];
            /* The paused flag lives in the pause list, keyed by
             * session: a stream with no entry (allocation failed
             * at stream start) is never paused. */
            watch_pause_entry_t *e =
                watch_pause_find_locked(s.session);
            s.paused = e ? e->paused : 0;
            out->streams[out->n_streams++] = s;
        }
    }
    pthread_mutex_unlock(&g_watch_mu);
}

/* Claim a registry slot for a new stream (its session number).
 * Returns the slot, or -1 when every slot is taken: the stream
 * still runs and still feeds the totals, it just is not listed
 * per-stream in JSON until a slot frees up. */
static int watch_stream_register(uint64_t session) {
    pthread_mutex_lock(&g_watch_mu);
    for (int i = 0; i < WATCH_MAX_STREAMS; i++) {
        if (!g_watch_streams[i].active) {
            memset(&g_watch_streams[i], 0, sizeof g_watch_streams[i]);
            g_watch_streams[i].session = session;
            g_watch_streams[i].active = 1;
            pthread_mutex_unlock(&g_watch_mu);
            return i;
        }
    }
    pthread_mutex_unlock(&g_watch_mu);
    return -1;
}

/* Add to one stream's counts and to the lifetime totals. A slot
 * of -1 (registry full) still feeds the totals: the events
 * happened, only the per-stream listing is missing. */
static void watch_stream_add(int slot, uint64_t delivered,
                             uint64_t filtered, uint64_t dropped) {
    pthread_mutex_lock(&g_watch_mu);
    if (slot >= 0 && g_watch_streams[slot].active) {
        g_watch_streams[slot].delivered += delivered;
        g_watch_streams[slot].filtered += filtered;
        g_watch_streams[slot].dropped += dropped;
    }
    g_watch_delivered_total += delivered;
    g_watch_filtered_total += filtered;
    g_watch_dropped_total += dropped;
    pthread_mutex_unlock(&g_watch_mu);
}

static void watch_stream_unregister(int slot) {
    if (slot < 0) return;
    pthread_mutex_lock(&g_watch_mu);
    g_watch_streams[slot].active = 0;
    pthread_mutex_unlock(&g_watch_mu);
}

/* The WATCH event ring capacity (0.36.0): the --event-log-cap the
 * node started with. A NULL hook — an older harness, or a node
 * that does not support watching — reports the default, so
 * METRICS / JSON / PROMETHEUS never print a nonsense cap. */
static int event_log_cap_or_default(const control_hooks_t *hooks) {
    if (hooks->event_log_cap) return hooks->event_log_cap(hooks->ctx);
    return PULSE_EVENT_LOG_CAP;
}

/* The gossip digest size (0.41.0): how many members one gossip
 * round's digest covers — the --gossip-digest-size the node
 * started with. A NULL hook reports the default, so METRICS /
 * JSON / PROMETHEUS never print a nonsense size. */
static int gossip_digest_size_or_default(const control_hooks_t *hooks) {
    if (hooks->gossip_digest_size)
        return hooks->gossip_digest_size(hooks->ctx);
    return PULSE_GOSSIP_ENTRIES;
}

/* The phi suspicion threshold (0.43.0): the phi value at which a
 * peer is suspected — the --phi-threshold the node started with.
 * A NULL hook reports the default, so PROMETHEUS never prints a
 * nonsense threshold. */
static double phi_threshold_or_default(const control_hooks_t *hooks) {
    if (hooks->phi_threshold)
        return hooks->phi_threshold(hooks->ctx);
    return PULSE_PHI_THRESHOLD_DEFAULT;
}

int control_listen(int port, int family) {
    int fd = socket(family, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_storage addr;
    memset(&addr, 0, sizeof addr);
    if (family == AF_INET6) {
        struct sockaddr_in6 *a6 = (struct sockaddr_in6 *)&addr;
        a6->sin6_family = AF_INET6;
        a6->sin6_addr = in6addr_loopback;
        a6->sin6_port = htons((uint16_t)port);
    } else {
        struct sockaddr_in *a4 = (struct sockaddr_in *)&addr;
        a4->sin_family = AF_INET;
        a4->sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        a4->sin_port = htons((uint16_t)port);
    }
    if (bind(fd, (struct sockaddr *)&addr, pulse_addr_len(&addr)) < 0) {
        close(fd);
        return -1;
    }
    if (listen(fd, 8) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* Wall-clock now as unix milliseconds (1.50.0): the clock the
 * per-seed last_rejoin_unix_ms timestamps are stored on, so the
 * seed-last-rejoin-age histogram can age them. pulse_now_ms is
 * monotonic and means nothing against a unix timestamp. */
static int64_t wall_now_unix_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int send_all(int fd, const char *s) {
    size_t len = strlen(s);
    size_t sent = 0;
    while (sent < len) {
        /* MSG_NOSIGNAL: a client that went away mid-send must fail
         * this send (and close the stream), not kill the node with
         * SIGPIPE — a WATCH client disconnecting just as an EVENT
         * is being written would otherwise take the whole process
         * down with it. */
        ssize_t n = send(fd, s + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

/* Pending seed retries on control replies: the count STATUS
 * trails (1.60.0) and the WATCH header trails at connect time
 * (1.62.0), read fresh from the metrics ledger when a reply
 * fires, so an operator learns a seed became unreachable -- or
 * healed -- without polling STATUS. Same gate and reading as
 * 1.59.0 (GC'd seeds included, healed and never-re-joined not
 * counting, 0 always present); no metrics hook reads as the
 * real nothing-pending 0, like the header. */
static int control_seed_rejoin_pending(const control_hooks_t *hooks) {
    if (!hooks || !hooks->metrics) return 0;
    pulse_metrics_t m;
    hooks->metrics(hooks->ctx, &m);
    return metrics_seed_rejoin_pending_count(&m);
}

/* Defined below, with the WATCH cluster-margin formatters. */
static const char *format_cluster_margin_fresh(
    char *buf, size_t cap, const control_hooks_t *hooks);

/* Pending seed retries on every remaining ERR reply (1.66.0):
 * the ERR gap line got the count in 1.65.0, but every other
 * refusal -- LEAVE/META/RELOAD errors, WATCH pause/resume and
 * filter refusals, watch-not-supported, empty and unknown
 * commands -- said nothing about seed health, and the operator
 * who just mistyped a command mid-incident is exactly who
 * needs it without a second STATUS poll. send_err formats the
 * existing ERR text (kept as the line's prefix, so parsers
 * matching it are unaffected) and trails the fresh count:
 * "ERR <reason> seed_rejoin_pending=<n>".
 * Cluster time at margin on the ERR replies (1.95.0): the
 * aggregate trails the WATCH stream-control lines
 * (1.90.0-1.93.0) and the OK LEAVE/META/RELOAD replies
 * (1.94.0), but every other refusal still said nothing
 * about how much of the cluster is judged at its margin,
 * and the operator who just mistyped a command
 * mid-incident is exactly who needs it without a second
 * poll; the same aggregate now trails the pending count
 * here, read fresh at reply time, same adaptive gate as
 * the OK replies (absent, never a fabricated zero, when
 * not adapting; all-zero while adapting before any
 * sample lands; sampled members only, SUSPECT/DEAD
 * frozen until GC, self excluded), like the pending
 * count on these replies (1.66.0). The ERR gap line does
 * not come through here -- it has its own formatter and
 * already trails the aggregate (1.93.0), so it does not
 * gain it twice. The buffer reserves room for both
 * trailers, so even the 640-byte RELOAD reason cannot
 * push them off the line. */
static void send_err(int fd, const control_hooks_t *hooks,
                     const char *fmt, ...) {
    char cluster[96];
    char line[1024];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(line, sizeof line - 128, fmt, ap);
    va_end(ap);
    if (n < 0) n = 0;
    if (n > (int)sizeof line - 129) n = (int)sizeof line - 129;
    snprintf(line + n, sizeof line - (size_t)n,
             " seed_rejoin_pending=%d%s\n",
             control_seed_rejoin_pending(hooks),
             format_cluster_margin_fresh(cluster, sizeof cluster,
                                         hooks));
    send_all(fd, line);
}

/* Pending seed retries on the OK LEAVE/META/RELOAD replies
 * (1.67.0): every ERR reply got the count in 1.66.0 and the
 * OK paused/resumed/watching lines in 1.62.0/1.65.0, but a
 * successful LEAVE, META or RELOAD -- the replies an operator
 * driving the cluster mid-incident actually reads -- still
 * said nothing about seed health. send_ok mirrors send_err:
 * the existing OK text keeps its position as the line's
 * prefix and the fresh count trails it:
 * "OK <...> seed_rejoin_pending=<n>".
 * Cluster time at margin on the OK replies (1.94.0): the
 * aggregate trails every WATCH stream-control line
 * (1.90.0-1.93.0), but these one-shot success replies still
 * said nothing about how much of the cluster is judged at
 * its margin; the same aggregate now trails the pending
 * count here, read fresh at reply time, same adaptive gate
 * as the OK paused/resumed replies (absent, never a
 * fabricated zero, when not adapting; all-zero while
 * adapting before any sample lands; sampled members only,
 * SUSPECT/DEAD frozen until GC, self excluded), like the
 * pending count on these replies (1.67.0). The buffer
 * reserves room for both trailers. A refused
 * LEAVE/META/RELOAD trails the same aggregate via
 * send_err (1.95.0). */
static void send_ok(int fd, const control_hooks_t *hooks,
                    const char *fmt, ...) {
    char cluster[96];
    char line[1024];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(line, sizeof line - 128, fmt, ap);
    va_end(ap);
    if (n < 0) n = 0;
    if (n > (int)sizeof line - 129) n = (int)sizeof line - 129;
    snprintf(line + n, sizeof line - (size_t)n,
             " seed_rejoin_pending=%d%s\n",
             control_seed_rejoin_pending(hooks),
             format_cluster_margin_fresh(cluster, sizeof cluster,
                                         hooks));
    send_all(fd, line);
}

/* Read one line (up to \n, or EOF). Returns the length, 0 on EOF with
 * nothing read, -1 on error. The line is NUL-terminated without the
 * trailing newline. */
static int read_line(int fd, char *buf, size_t cap) {
    size_t n = 0;
    while (n + 1 < cap) {
        char c;
        ssize_t r = recv(fd, &c, 1, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) break; /* EOF */
        if (c == '\n') break;
        if (c == '\r') continue;
        buf[n++] = c;
    }
    buf[n] = '\0';
    return (int)n;
}

/* Where a member came from, for PEERS and JSON (0.27.0 / 0.28.0):
 * the node's peer_source hook when it has one, else "self" for this
 * node and "discovered" for everyone else. Returns a string literal;
 * the caller must not free it. */
static const char *peer_source_str(const control_hooks_t *hooks,
                                   const char *id) {
    if (hooks->peer_source) {
        const char *s = hooks->peer_source(hooks->ctx, id);
        if (s && s[0] != '\0') return s;
    }
    return strcmp(id, hooks->self_id) == 0 ? "self" : "discovered";
}

/* Peer-file state (0.28.0), shared by METRICS and JSON: fill out
 * from the hook, or report "no peer file" when the node has no
 * hook for it. */
static void peer_file_state_or_none(const control_hooks_t *hooks,
                                    pulse_peer_file_state_t *out) {
    memset(out, 0, sizeof *out);
    if (hooks->peer_file_state)
        hooks->peer_file_state(hooks->ctx, out);
}

/* Copy s into dst, escaping backslash, quote and control characters
 * for JSON. Returns 0 on success, -1 when dst is too small (dst is
 * still NUL-terminated). Member ids need no escaping (they are
 * host:port), but a peer-file path is user-supplied and may contain
 * either. */
static int json_escape(const char *s, char *dst, size_t cap) {
    size_t n = 0;
    int truncated = 0;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        char esc[8];
        int m = 0;
        if (*p == '"' || *p == '\\') {
            esc[0] = '\\';
            esc[1] = (char)*p;
            m = 2;
        } else if (*p < 0x20) {
            m = snprintf(esc, sizeof esc, "\\u%04x", *p);
        } else {
            esc[0] = (char)*p;
            m = 1;
        }
        if (n + (size_t)m >= cap) {
            truncated = 1;
            break;
        }
        memcpy(dst + n, esc, (size_t)m);
        n += (size_t)m;
    }
    if (cap > 0) dst[n < cap ? n : cap - 1] = '\0';
    return truncated ? -1 : 0;
}

/* Pending seed retries on the MEMBERS/PEERS END lines
 * (1.68.0), the WATCH snapshot END line (1.69.0) and the
 * STATUS/METRICS/JSON/PROMETHEUS END lines (1.70.0): the
 * OK LEAVE/META/RELOAD replies got the count in 1.67.0
 * and every ERR reply in 1.66.0, but the two plain
 * listing replies still ended in a bare END, so an
 * operator listing the table mid-incident -- exactly when
 * a seed may be unreachable -- needed a second STATUS poll
 * to learn it; the WATCH snapshot likewise closed with a
 * bare END, so a consumer that keys off the snapshot
 * terminator (rather than retaining the 1.62.0 header)
 * got no seed-health reading at the bracket's close; and
 * the four one-shot summary replies likewise closed with
 * a bare END, so a consumer keying off their terminator
 * (rather than the count each body already carries) got
 * no seed-health reading at the reply's close.
 * The END line now trails the fresh count:
 * "END seed_rejoin_pending=<n>", END keeping its position
 * as the line's prefix, so parsers matching it are
 * unaffected. Same gate and reading as 1.59.0 (GC'd seeds
 * included, healed/never-re-joined not counting, 0 always
 * present).
 * Cluster time at margin on the one-shot END lines
 * (1.96.0): the aggregate trails the WATCH stream-control
 * lines (1.90.0-1.93.0), the OK LEAVE/META/RELOAD replies
 * (1.94.0) and every ERR reply (1.95.0), but the one-shot
 * listings still closed with a plain END, so a consumer
 * keying off the terminator rather than the body got no
 * margin reading at the reply's close, and MEMBERS/PEERS
 * carry no aggregate in their bodies at all (STATUS
 * gained one on its body line in 1.97.0); the
 * same aggregate now trails the pending count here, read
 * fresh at reply close, same adaptive gate as the WATCH
 * header field (absent, never a fabricated zero, when not
 * adapting; all-zero while adapting before any sample
 * lands; sampled members only, SUSPECT/DEAD frozen until
 * GC, self excluded), like the pending count on these
 * lines (1.68.0/1.70.0). The WATCH snapshot END comes
 * through here too (send_watch_end below), so it keeps
 * its single aggregate (1.90.0) and does not gain it
 * twice. Returns send_all's result: one-shot callers
 * ignore it, the WATCH stream ends when it fails. */
static int send_end(int fd, const control_hooks_t *hooks) {
    char cluster[96];
    char line[192];
    snprintf(line, sizeof line, "END seed_rejoin_pending=%d%s\n",
             control_seed_rejoin_pending(hooks),
             format_cluster_margin_fresh(cluster, sizeof cluster,
                                         hooks));
    return send_all(fd, line);
}

/* Cluster time at margin on WATCH (1.90.0; the STATUS
 * body line reuses this formatter on its own snapshot
 * since 1.97.0): the aggregate
 * JSON/METRICS/PROMETHEUS carry (1.89.0) as a trailing
 * " phi_envelope_headroom_margin_cluster=<members>
 * <margin_samples> <samples> <share>" field, so a watcher
 * learns how much of the cluster is judged at its margin
 * without summing the per-member SNAPSHOT fields itself.
 * Cluster state, so once on the WATCH header at connect
 * time and read fresh on the snapshot END line -- not
 * repeated on every SNAPSHOT/EVENT line, like the pending
 * seed-retry count (1.62.0/1.69.0). Same adaptive gate as
 * the per-member WATCH margin field (1.88.0): absent --
 * never a fabricated zero -- when not adapting, unlike
 * the always-present JSON/METRICS/PROMETHEUS aggregate;
 * all-zero while adapting before any sample lands is a
 * real reading. Sampled members only, SUSPECT/DEAD frozen
 * until GC, self excluded. Formats into buf (empty when
 * not adapting) and returns buf. */
static const char *format_cluster_margin(
    char *buf, size_t cap, const control_hooks_t *hooks,
    const member_table_t *t) {
    buf[0] = '\0';
    if (!(hooks->phi_adaptive &&
          hooks->phi_adaptive(hooks->ctx) &&
          hooks->phi_enabled && hooks->phi_enabled(hooks->ctx)))
        return buf;
    int margin_samples = 0, samples = 0;
    double share = 0.0;
    int members = member_phi_envelope_headroom_margin_cluster(
        t, hooks->self_id, &margin_samples, &samples, &share);
    snprintf(buf, cap,
             " phi_envelope_headroom_margin_cluster=%d %d %d %.4f",
             members, margin_samples, samples, share);
    return buf;
}

/* The same aggregate read fresh from a new snapshot, for
 * the stream-control lines that fire after connect time --
 * the snapshot END (1.90.0), the idle HEARTBEAT and the
 * GAP lines (1.92.0), the ERR gap line and the OK
 * paused/resumed replies (1.93.0), the OK
 * LEAVE/META/RELOAD replies (1.94.0), every ERR reply
 * (1.95.0) and the one-shot END lines (1.96.0) -- so a
 * watcher already connected
 * sees the cluster drift to (or away from) its margin
 * without reconnecting or polling. Empty when not
 * adapting, like format_cluster_margin. */
static const char *format_cluster_margin_fresh(
    char *buf, size_t cap, const control_hooks_t *hooks) {
    buf[0] = '\0';
    if (!hooks->snapshot) return buf;
    member_table_t t;
    hooks->snapshot(hooks->ctx, &t);
    return format_cluster_margin(buf, cap, hooks, &t);
}

/* WATCH snapshot END (1.90.0): the cluster time-at-margin
 * aggregate read fresh at the bracket's close, so it can
 * differ from the connect-time header reading only if a
 * sample landed while the snapshot was being sent. Since
 * 1.96.0 the one-shot END lines trail the same aggregate
 * through send_end, so this is just send_end -- one
 * aggregate, never two. */
static int send_watch_end(int fd, const control_hooks_t *hooks) {
    return send_end(fd, hooks);
}

static void handle_members(int fd, const control_hooks_t *hooks) {
    member_table_t t;
    hooks->snapshot(hooks->ctx, &t);
    int phi_on = hooks->phi_enabled(hooks->ctx);
    int64_t now = pulse_now_ms();
    /* A member line can carry up to 8 annotations at 64 chars each,
     * plus the id, incarnation, state and phi. */
    char line[768];
    for (int i = 0; i < t.count; i++) {
        const member_t *m = &t.members[i];
        /* Phi is meaningful only in phi mode, only for peers with
         * heartbeat history, and never for self. */
        char phibuf[32];
        if (!phi_on || strcmp(m->id, hooks->self_id) == 0 ||
            !m->phi.have_last || m->phi.count < PULSE_PHI_MIN_SAMPLES) {
            snprintf(phibuf, sizeof phibuf, "-");
        } else {
            snprintf(phibuf, sizeof phibuf, "%.2f",
                     phi_value(&m->phi, now));
        }
        char meta[PULSE_MAX_META * (PULSE_META_MAX_LEN + 1)];
        if (member_meta_format(m, meta, sizeof meta) < 0 || meta[0] == '\0')
            snprintf(meta, sizeof meta, "-");
        snprintf(line, sizeof line, "MEMBER %s %u %s %s %s\n", m->id,
                 m->incarnation, member_state_name(m->state), phibuf,
                 meta);
        if (send_all(fd, line) != 0) return;
    }
    send_end(fd, hooks);
}

/* One member line in the PEERS shape — id, incarnation, state,
 * last-seen-ms (or '-') and source — with the caller's prefix:
 * "PEER" for PEERS, "SNAPSHOT" for the WATCH snapshot. Last-seen
 * is ms since direct contact. Self never probes itself (its
 * last_seen is just startup time), and a peer never heard from
 * has last_seen_ms 0 — both report '-'. */
static void format_peer_line(char *line, size_t cap, const char *prefix,
                             const member_t *m,
                             const control_hooks_t *hooks, int64_t now) {
    char seenbuf[32];
    if (strcmp(m->id, hooks->self_id) == 0 || m->last_seen_ms <= 0) {
        snprintf(seenbuf, sizeof seenbuf, "-");
    } else {
        snprintf(seenbuf, sizeof seenbuf, "%lld",
                 (long long)(now - m->last_seen_ms));
    }
    const char *source = peer_source_str(hooks, m->id);
    snprintf(line, cap, "%s %s %u %s %s %s\n", prefix, m->id,
             m->incarnation, member_state_name(m->state), seenbuf,
             source);
}

/* One SNAPSHOT line (1.15.0, RTT/detect 1.16.0, phi/probe-rate
 * 1.17.0, per-kind traffic 1.18.0, suspect-age/histories
 * 1.19.0, last-gossip age 1.20.0, member metadata 1.21.0,
 * phi-history list 1.22.0, probe-rate-history list
 * 1.23.0):
 * the PEERS shape
 * plus the member's live counters as trailing key=value fields,
 * in the same order and under the same names the WATCH EVENT log
 * freezes them (phi, probes, probe rate, suspicion age, mean
 * RTT, flaps, traffic totals, RTT histogram, probe-rate
 * history, last-gossip age, last/worst RTT, detection latency and its
 * aggregates, suspect-to-dead and its aggregates, phi history,
 * per-kind traffic, phi-history list, probe-rate-history
 * list, member metadata,
 * indirect, relay, seed
 * re-JOINs), so a watcher
 * connecting mid-incident
 * sees the counts behind the current table without a second
 * METRICS or JSON poll whose values have already moved on. A
 * counter group rides only when it has something to report —
 * phi only in phi-accrual mode for a member with enough
 * heartbeat history (the JSON/MEMBERS gate; the live value at
 * stream open, two decimals, where the EVENT log's phi is the
 * frozen threshold crossing), probes only for a member this
 * node has probed, probe_rate only once a probe is in the
 * recent window (member_probe_rate >= 0, the JSON gate; a DEAD
 * member keeps its frozen window rate, 0.00 included),
 * suspect_ms only while SUSPECT — the live suspicion age
 * (member_suspect_age_ms, the JSON/METRICS rule), where the
 * EVENT log's suspect_ms is the refute latency frozen at a
 * REVIVED — probe_rate_hist (latest/min/samples, the RATEHIST
 * summary) only after a probe cycle sampled the rate, a DEAD
 * member keeping its frozen history, last_gossip_ms only for
 * a member heard gossiping from (member_last_gossip_age_ms
 * >= 0, the JSON/METRICS/PROMETHEUS rule; the live age at
 * stream open, where the EVENT log's field is the age frozen
 * at the event), phi_hist
 * (latest/max/samples, the PHIHIST summary) under the phi gate
 * plus at least one sample, RTT only after
 * an answered probe, flaps only after a completed cycle, traffic
 * totals and per-kind traffic (PING, ACK, PING_REQ, JOIN, GOSSIP,
 * SYNC order, the EVENT log's traffic_sent_kinds/
 * traffic_recv_kinds arrays) only after any datagram — a kind
 * never exchanged reads a real 0 inside the array, like the
 * EVENT log, while a member with no traffic carries neither
 * group — detect only after a locally measured
 * suspicion, suspect_dead only after a locally swept death,
 * indirect/relay only after any such count, seed_rejoins only
 * for a seed this node has re-joined — never a fabricated zero,
 * and self carries no counters. Member metadata (1.21.0) is
 * the one exception to self carrying nothing: meta=<k=v,k=v>
 * (the EVENT log's field, the pairs JSON reports as the
 * "meta" object and MEMBERS as its last field) rides after
 * the per-kind traffic and before the indirect counters for
 * any member carrying at least one annotation, self included
 * — a watcher should not need a second poll to learn which
 * member is the worker in which zone — and a member with no
 * annotations carries no meta field, never a fabricated
 * empty one. The phi-history list (1.22.0) is
 * phi_hist_list=[[age_ms,phi],...] — every sampled pair,
 * oldest first, age_ms since node start, the EVENT log's
 * field and the pairs JSON reports as phi_history — after
 * the per-kind traffic and before the metadata, under the
 * same phi gate as phi_hist (phi mode, heartbeat history,
 * at least one sample), so a watcher sees how phi climbed
 * sample by sample, not only its latest/max summary. The
 * probe-rate-history list (1.23.0) is
 * probe_rate_hist_list=[[age_ms,rate],...] — every sampled
 * pair, oldest first, age_ms since node start, the pairs
 * JSON reports as probe_rate_history — after the phi-history
 * list and before the metadata, only after a probe cycle
 * sampled the rate (the probe_rate_hist gate, a DEAD member
 * keeping its frozen history), so a watcher sees how the
 * rate fell and recovered sample by sample, not only its
 * latest/min summary. The
 * detect and suspect_dead groups are
 * independent, like the EVENT log's: a peer suspected but not
 * yet swept dead carries detect fields and no suspect_dead
 * fields, and a gossip-suspected peer swept dead here carries
 * the reverse. PEERS keeps the plain shape: only the snapshot,
 * taken once at stream open, carries counters. metrics may be
 * NULL (no metrics hook), in which case seed_rejoins is
 * omitted. */
/* Append " meta=<k=v,k=v>" (1.21.0) when the member carries
 * annotations; shared by the self line (meta only, no
 * counters) and the peer line (meta in its EVENT-log
 * position, after per-kind traffic, before indirect). */
static void append_snapshot_meta(char *line, size_t cap, size_t *used,
                                 const member_t *m) {
    if (m->meta_count <= 0) return;
    char meta_buf[PULSE_MAX_META * (PULSE_META_MAX_LEN + 1)];
    if (member_meta_format(m, meta_buf, sizeof meta_buf) < 0 ||
        meta_buf[0] == '\0')
        return;
    snprintf(line + *used, cap - *used, " meta=%s", meta_buf);
    *used = strlen(line);
}

static void format_snapshot_line(char *line, size_t cap,
                                 const member_t *m,
                                 const control_hooks_t *hooks,
                                 const pulse_metrics_t *metrics,
                                 int64_t now) {
    format_peer_line(line, cap, "SNAPSHOT", m, hooks, now);
    size_t used = strlen(line);
    if (used > 0 && line[used - 1] == '\n') line[--used] = '\0';
    if (strcmp(m->id, hooks->self_id) == 0) {
        append_snapshot_meta(line, cap, &used, m);
        snprintf(line + used, cap - used, "\n");
        return;
    }
#define APPEND_COUNTERS(...) do { \
        snprintf(line + used, cap - used, __VA_ARGS__); \
        used = strlen(line); \
    } while (0)
    if (hooks->phi_enabled && hooks->phi_enabled(hooks->ctx) &&
        m->phi.have_last && m->phi.count >= PULSE_PHI_MIN_SAMPLES)
        APPEND_COUNTERS(" phi=%.2f", phi_value(&m->phi, now));
    if (m->probes_sent > 0)
        APPEND_COUNTERS(" probes_sent=%lld probes_answered=%lld",
                        (long long)m->probes_sent,
                        (long long)m->probes_answered);
    if (member_probe_rate(m) >= 0)
        APPEND_COUNTERS(" probe_rate=%.2f", member_probe_rate(m));
    if (member_suspect_age_ms(m, now) >= 0)
        APPEND_COUNTERS(" suspect_ms=%lld",
                        (long long)member_suspect_age_ms(m, now));
    if (m->rtt_samples > 0)
        APPEND_COUNTERS(" rtt_mean_ms=%lld",
                        (long long)member_rtt_mean_ms(m));
    if (m->flap_count > 0)
        APPEND_COUNTERS(" flaps_10m=%d flap_count=%lld",
                        member_flaps_recent(m, now),
                        (long long)m->flap_count);
    if (member_traffic_total(m) > 0)
        APPEND_COUNTERS(" traffic_sent=%lld traffic_recv=%lld",
                        (long long)member_traffic_sent_total(m),
                        (long long)member_traffic_recv_total(m));
    if (m->rtt_samples > 0) {
        APPEND_COUNTERS(" rtt_hist=[%lld,%lld,%lld,%lld,%lld]",
                        (long long)m->rtt_hist[0],
                        (long long)m->rtt_hist[1],
                        (long long)m->rtt_hist[2],
                        (long long)m->rtt_hist[3],
                        (long long)m->rtt_hist[4]);
    }
    {
        double latest, mn;
        int n;
        member_probe_rate_history_stats(m, &latest, &mn, &n);
        if (n > 0) {
            /* Raw probe-rate buckets after the summary (1.30.0),
             * like phi_hist_buckets after phi_hist. */
            int64_t raw[PULSE_PROBE_RATE_HIST_BUCKETS];
            member_probe_rate_history_buckets(m, raw);
            APPEND_COUNTERS(" probe_rate_hist=%.2f %.2f %d"
                            " probe_rate_hist_buckets=[%lld,%lld,%lld,%lld,%lld,%lld]",
                            latest, mn, n,
                            (long long)raw[0], (long long)raw[1],
                            (long long)raw[2], (long long)raw[3],
                            (long long)raw[4], (long long)raw[5]);
        }
    }
    if (member_last_gossip_age_ms(m, now) >= 0)
        APPEND_COUNTERS(" last_gossip_ms=%lld",
                        (long long)member_last_gossip_age_ms(m, now));
    if (m->rtt_samples > 0)
        APPEND_COUNTERS(" rtt_ms=%lld rtt_max_ms=%lld",
                        (long long)m->rtt_ms,
                        (long long)member_rtt_max_ms(m));
    if (m->detect_samples > 0)
        APPEND_COUNTERS(" detect_ms=%lld",
                        (long long)m->detect_last_ms);
    if (m->suspect_dead_samples > 0)
        APPEND_COUNTERS(" suspect_dead_ms=%lld",
                        (long long)m->suspect_dead_last_ms);
    if (m->detect_samples > 0)
        APPEND_COUNTERS(" detect_mean_ms=%lld detect_max_ms=%lld"
                        " detect_samples=%lld"
                        " detect_hist=[%lld,%lld,%lld,%lld,%lld]",
                        (long long)member_detect_mean_ms(m),
                        (long long)m->detect_max_ms,
                        (long long)m->detect_samples,
                        (long long)m->detect_hist[0],
                        (long long)m->detect_hist[1],
                        (long long)m->detect_hist[2],
                        (long long)m->detect_hist[3],
                        (long long)m->detect_hist[4]);
    if (m->suspect_dead_samples > 0)
        APPEND_COUNTERS(" suspect_dead_mean_ms=%lld"
                        " suspect_dead_max_ms=%lld"
                        " suspect_dead_samples=%lld"
                        " suspect_dead_hist=[%lld,%lld,%lld,%lld,%lld]",
                        (long long)member_suspect_dead_mean_ms(m),
                        (long long)m->suspect_dead_max_ms,
                        (long long)m->suspect_dead_samples,
                        (long long)m->suspect_dead_hist[0],
                        (long long)m->suspect_dead_hist[1],
                        (long long)m->suspect_dead_hist[2],
                        (long long)m->suspect_dead_hist[3],
                        (long long)m->suspect_dead_hist[4]);
    /* Per-member refute latency (1.27.0), same gate/order as EVENT. */
    if (m->refute_samples > 0)
        APPEND_COUNTERS(" refute_ms=%lld refute_mean_ms=%lld"
                        " refute_max_ms=%lld refute_samples=%lld"
                        " refute_hist=[%lld,%lld,%lld,%lld,%lld]",
                        (long long)m->refute_last_ms,
                        (long long)member_refute_mean_ms(m),
                        (long long)m->refute_max_ms,
                        (long long)m->refute_samples,
                        (long long)m->refute_hist[0],
                        (long long)m->refute_hist[1],
                        (long long)m->refute_hist[2],
                        (long long)m->refute_hist[3],
                        (long long)m->refute_hist[4]);
    if (hooks->phi_enabled && hooks->phi_enabled(hooks->ctx) &&
        m->phi.have_last && m->phi.count >= PULSE_PHI_MIN_SAMPLES) {
        double latest, mx;
        int n;
        phi_history_stats(&m->phi, &latest, &mx, &n);
        if (n > 0) {
            int64_t raw[PULSE_PHI_HIST_BUCKETS];
            phi_history_buckets(&m->phi, raw);
            APPEND_COUNTERS(" phi_hist=%.2f %.2f %d"
                            " phi_hist_buckets=[%lld,%lld,%lld,%lld,%lld,%lld]",
                            latest, mx, n,
                            (long long)raw[0], (long long)raw[1],
                            (long long)raw[2], (long long)raw[3],
                            (long long)raw[4], (long long)raw[5]);
        }
    }
    if (member_traffic_total(m) > 0) {
        APPEND_COUNTERS(" traffic_sent_kinds=[%lld,%lld,%lld,%lld,%lld,%lld]",
                        (long long)m->traffic_sent[0],
                        (long long)m->traffic_sent[1],
                        (long long)m->traffic_sent[2],
                        (long long)m->traffic_sent[3],
                        (long long)m->traffic_sent[4],
                        (long long)m->traffic_sent[5]);
        APPEND_COUNTERS(" traffic_recv_kinds=[%lld,%lld,%lld,%lld,%lld,%lld]",
                        (long long)m->traffic_recv[0],
                        (long long)m->traffic_recv[1],
                        (long long)m->traffic_recv[2],
                        (long long)m->traffic_recv[3],
                        (long long)m->traffic_recv[4],
                        (long long)m->traffic_recv[5]);
    }
    if (hooks->phi_enabled && hooks->phi_enabled(hooks->ctx) &&
        m->phi.have_last && m->phi.count >= PULSE_PHI_MIN_SAMPLES &&
        m->phi.hist_count > 0) {
        int64_t ages[PULSE_PHI_HISTORY];
        double phis[PULSE_PHI_HISTORY];
        int n = phi_history_copy(&m->phi, hooks->start_ms, ages, phis);
        APPEND_COUNTERS(" phi_hist_list=[");
        for (int i = 0; i < n; i++)
            APPEND_COUNTERS("%s[%lld,%.2f]", i == 0 ? "" : ",",
                            (long long)ages[i], phis[i]);
        APPEND_COUNTERS("]");
    }
    if (m->probe_rate_hist_count > 0) {
        char list[PULSE_PROBE_RATE_HISTORY * 24];
        if (member_probe_rate_history_json(m, hooks->start_ms,
                                           list, sizeof list) >= 0)
            APPEND_COUNTERS(" probe_rate_hist_list=%s", list);
    }
    append_snapshot_meta(line, cap, &used, m);
    if (m->indirect_requested > 0 || m->indirect_answered > 0 ||
        m->indirect_unanswered > 0 || m->indirect_relayless > 0)
        APPEND_COUNTERS(" indirect_requested=%lld"
                        " indirect_answered=%lld"
                        " indirect_unanswered=%lld"
                        " indirect_relayless=%lld",
                        (long long)m->indirect_requested,
                        (long long)m->indirect_answered,
                        (long long)m->indirect_unanswered,
                        (long long)m->indirect_relayless);
    if (m->relay_forwarded > 0 || m->relay_expired > 0 ||
        m->relay_dropped > 0)
        APPEND_COUNTERS(" relay_forwarded=%lld relay_expired=%lld"
                        " relay_dropped=%lld",
                        (long long)m->relay_forwarded,
                        (long long)m->relay_expired,
                        (long long)m->relay_dropped);
    if (metrics) {
        const pulse_seed_rejoin_entry_t *e =
            metrics_seed_rejoin_entry(metrics, m->id);
        /* Seed-rejoin failures (1.47.0), backoff (1.48.0),
         * last-rejoin time (1.49.0), last-rejoin age
         * (1.52.0), next-due time (1.54.0) and next-due-in
         * countdown (1.58.0): the live
         * consecutive unanswered streak, the jittered
         * delay before the next re-JOIN, the wall-clock
         * unix-ms time of the most recent re-JOIN, its age
         * against wall-clock now and when the next re-JOIN
         * is due ride right after the count, under the
         * same re-joined-seed gate — 0 while ALIVE is the
         * real reset streak, cancelled wait and no retry
         * pending, the last-rejoin time stays the time of
         * that last attempt and its age keeps ageing, never
         * a fabricated zero; a future timestamp after a
         * wall-clock step back clamps to age 0, like the
         * per-seed age breakdown (1.51.0), and the due time
         * is the per-seed derivation (1.53.0). The
         * countdown after the due time is the one field
         * with a narrower gate: only while a retry is
         * pending, clamped to 0 past the deadline, so a
         * recovered seed carries no countdown instead of
         * a 0 claiming a retry is due now -- the per-seed
         * breakdown's exclusion rule (1.57.0), live here
         * so a watcher reads "fires in N ms" without
         * counting the due time down itself. */
        if (e && e->count > 0) {
            int64_t now_unix_ms = wall_now_unix_ms();
            int64_t age = now_unix_ms -
                          e->last_rejoin_unix_ms;
            if (age < 0) age = 0;
            APPEND_COUNTERS(" seed_rejoins=%lld"
                            " seed_rejoin_failures=%lld"
                            " seed_rejoin_backoff_ms=%lld"
                            " seed_last_rejoin_ms=%lld"
                            " seed_last_rejoin_age_ms=%lld"
                            " seed_rejoin_next_due_ms=%lld",
                            (long long)e->count,
                            (long long)e->failures,
                            (long long)e->next_delay_ms,
                            (long long)e->last_rejoin_unix_ms,
                            (long long)age,
                            (long long)
                                metrics_seed_rejoin_next_due_ms(e));
            int64_t until = metrics_seed_rejoin_next_due_in_ms(
                e, now_unix_ms);
            if (until >= 0)
                APPEND_COUNTERS(
                    " seed_rejoin_next_due_in_ms=%lld",
                    (long long)until);
        }
    }
    /* Effective phi threshold (1.73.0): the adaptive bar
     * this member is judged against, live -- the same
     * value and gate JSON reports per member (1.1.0):
     * --phi-adaptive and phi mode on, non-self (self
     * returned above); a peer with no heartbeat history
     * yet carries the configured floor, not an absent
     * field, since the floor is the threshold that would
     * fire. Trailing the line, after the seed fields,
     * matching the EVENT order before seed_rejoin_pending
     * (which SNAPSHOT does not carry). Absent -- never a
     * fabricated zero -- when not adapting. */
    if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
        hooks->phi_enabled && hooks->phi_enabled(hooks->ctx))
        APPEND_COUNTERS(" phi_threshold_effective=%.2f",
                        phi_adaptive_threshold(
                            phi_threshold_or_default(hooks),
                            m->phi.healthy_max));
    /* Effective-threshold history summary (1.80.0): how
     * the bar above climbed, live -- latest/max/samples
     * of the sampled bars plus their raw buckets, the
     * summary METRICS/PROMETHEUS carry (1.79.0), trailing
     * the live bar in the EVENT order. Same gate plus at
     * least one sample (no heartbeat history needed,
     * floor samples included); a SUSPECT/DEAD member
     * keeps its frozen summary until GC. Absent -- never
     * a fabricated zero -- when not adapting or
     * unsampled. */
    if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
        hooks->phi_enabled && hooks->phi_enabled(hooks->ctx)) {
        double latest, mx;
        int n;
        member_phi_threshold_effective_history_stats(m, &latest,
                                                     &mx, &n);
        if (n > 0) {
            int64_t raw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
            member_phi_threshold_effective_history_buckets(m, raw);
            APPEND_COUNTERS(" phi_threshold_effective_hist=%.2f %.2f %d"
                            " phi_threshold_effective_hist_buckets="
                            "[%lld,%lld,%lld,%lld,%lld,%lld]",
                            latest, mx, n,
                            (long long)raw[0], (long long)raw[1],
                            (long long)raw[2], (long long)raw[3],
                            (long long)raw[4], (long long)raw[5]);
            /* Threshold-history list (1.81.0): the sampled
             * pairs themselves, oldest first, trailing the
             * summary like phi_hist_list trails phi_hist,
             * so a watcher sees when each lift landed. */
            int64_t ages[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
            double bars[PULSE_PHI_THRESHOLD_EFFECTIVE_HISTORY];
            int ln = member_phi_threshold_effective_history_copy(
                m, hooks->start_ms, ages, bars);
            APPEND_COUNTERS(
                " phi_threshold_effective_hist_list=[");
            for (int i = 0; i < ln; i++)
                APPEND_COUNTERS("%s[%lld,%.2f]",
                                i == 0 ? "" : ",",
                                (long long)ages[i], bars[i]);
            APPEND_COUNTERS("]");
        }
        /* Envelope-headroom history summary (1.84.0):
         * how much spare the bar above was judged
         * with, live -- latest/min/samples of the
         * sampled headrooms plus their raw buckets,
         * the summary METRICS/PROMETHEUS carry
         * (1.83.0), trailing the threshold-history
         * list in the EVENT order. Same gate plus at
         * least one sample; a SUSPECT/DEAD member
         * keeps its frozen summary until GC. Absent
         * -- never a fabricated zero -- when not
         * adapting or unsampled. */
        double hlatest, hmin;
        int hn;
        member_phi_envelope_headroom_history_stats(
            m, &hlatest, &hmin, &hn);
        if (hn > 0) {
            int64_t hraw
                [PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
            member_phi_envelope_headroom_history_buckets(
                m, hraw);
            APPEND_COUNTERS(
                " phi_envelope_headroom_hist=%.2f %.2f %d"
                " phi_envelope_headroom_hist_buckets="
                "[%lld,%lld,%lld,%lld,%lld,%lld]",
                hlatest, hmin, hn,
                (long long)hraw[0], (long long)hraw[1],
                (long long)hraw[2], (long long)hraw[3],
                (long long)hraw[4], (long long)hraw[5]);
            /* Headroom-history list (1.85.0): the sampled
             * pairs themselves, oldest first, trailing
             * the summary like the threshold-history
             * list trails its summary, so a watcher sees
             * when the spare tightened to the margin. */
            int64_t hages[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
            double hrs[PULSE_PHI_ENVELOPE_HEADROOM_HISTORY];
            int hln = member_phi_envelope_headroom_history_copy(
                m, hooks->start_ms, hages, hrs);
            APPEND_COUNTERS(
                " phi_envelope_headroom_hist_list=[");
            for (int i = 0; i < hln; i++)
                APPEND_COUNTERS("%s[%lld,%.2f]",
                                i == 0 ? "" : ",",
                                (long long)hages[i], hrs[i]);
            APPEND_COUNTERS("]");
            /* Time at margin (1.88.0): how many of the
             * sampled headrooms above sat at the 2.0
             * margin, and their share of the window,
             * live -- the count/share JSON (1.86.0) and
             * METRICS/PROMETHEUS (1.87.0) carry, trailing
             * the headroom list in the EVENT order.
             * Same gate (hn > 0 above); a SUSPECT/DEAD
             * member keeps its frozen count/share until
             * GC. Absent -- never a fabricated zero --
             * when not adapting or unsampled. */
            int margin_samples, margin_n;
            double margin_share;
            member_phi_envelope_headroom_time_at_margin(
                m, &margin_samples, &margin_n, &margin_share);
            APPEND_COUNTERS(
                " phi_envelope_headroom_margin=%d %.4f",
                margin_samples, margin_share);
        }
    }
#undef APPEND_COUNTERS
    snprintf(line + used, cap - used, "\n");
}

static void handle_peers(int fd, const control_hooks_t *hooks) {
    member_table_t t;
    hooks->snapshot(hooks->ctx, &t);
    int64_t now = pulse_now_ms();
    /* A peer line is short: id, incarnation, state, last-seen, source. */
    char line[256];
    for (int i = 0; i < t.count; i++) {
        format_peer_line(line, sizeof line, "PEER", &t.members[i],
                         hooks, now);
        if (send_all(fd, line) != 0) return;
    }
    send_end(fd, hooks);
}

static void handle_status(int fd, const control_hooks_t *hooks) {
    member_table_t t;
    hooks->snapshot(hooks->ctx, &t);
    /* Pending seed retries (1.60.0): the same count METRICS /
     * JSON / PROMETHEUS carry (1.59.0), trailing STATUS so the
     * one-line health check an operator already polls also
     * answers "is any seed still unreachable" without a second
     * METRICS poll. Always present; 0 is a real
     * nothing-pending reading.
     * Cluster time at margin on the STATUS body line
     * (1.97.0): the aggregate trails every one-shot END
     * line (1.96.0), but the STATUS line itself -- the one
     * line a health-check consumer parses -- still said
     * nothing about how much of the cluster is judged at
     * its margin, so a first-line-only consumer had to
     * read to the terminator; the same aggregate now
     * trails the pending count here, read from the same
     * snapshot as the member counts, same adaptive gate
     * as the END line (absent, never a fabricated zero,
     * when not adapting; all-zero while adapting before
     * any sample lands; sampled members only, SUSPECT/DEAD
     * frozen until GC, self excluded), like the pending
     * count on this line (1.60.0). The END line keeps its
     * own copy (1.96.0), read fresh at reply close. */
    pulse_metrics_t m;
    hooks->metrics(hooks->ctx, &m);
    int64_t uptime = (pulse_now_ms() - hooks->start_ms) / 1000;
    char cluster[96];
    char line[384];
    snprintf(line, sizeof line,
             "STATUS id=%s uptime=%lld alive=%d suspect=%d dead=%d total=%d"
             " seed_rejoin_pending=%d%s\n",
             hooks->self_id, (long long)uptime,
             member_count_state(&t, MEMBER_ALIVE),
             member_count_state(&t, MEMBER_SUSPECT),
             member_count_state(&t, MEMBER_DEAD), t.count,
             metrics_seed_rejoin_pending_count(&m),
             format_cluster_margin(cluster, sizeof cluster, hooks,
                                   &t));
    if (send_all(fd, line) != 0) return;
    send_end(fd, hooks);
}

static void handle_metrics(int fd, const control_hooks_t *hooks) {
    pulse_metrics_t m;
    hooks->metrics(hooks->ctx, &m);
    member_table_t t;
    hooks->snapshot(hooks->ctx, &t);
    int64_t now = pulse_now_ms(); /* quiet-peer ages are measured now */
    /* The metrics line plus slow_peers plus the peer-file fields
     * (path up to 512 chars) plus the per-seed rejoin breakdown
     * (16 seeds at most, each "host:port=N") can run long; 4 KB
     * holds the whole line for any realistic path. snprintf
     * truncates safely. */
    char line[4096];
    metrics_format(&m, wall_now_unix_ms(), line, sizeof line);
    /* Slow-peer warning (0.22.0): how many members currently count
     * as slow — mean probe RTT above the configured threshold. The
     * count is derived from the table, not a metrics counter, since
     * slowness is current state, not a transition. */
    size_t used = strlen(line);
    snprintf(line + used, sizeof line - used, " slow_peers=%d",
             member_count_slow(&t, hooks->slow_rtt_threshold_ms));
    /* Quiet-peer warning (0.62.0): how many members currently
     * count as quiet — ALIVE with a last-contact age above the
     * configured threshold. Like slow_peers, the count is derived
     * from the table, not a metrics counter, since quietness is
     * current state, not a transition. */
    used = strlen(line);
    snprintf(line + used, sizeof line - used, " quiet_peers=%d",
             member_count_quiet(&t, hooks->self_id, hooks->quiet_threshold_ms, now));
    /* Gossip-stall warning (0.89.0): how many members currently
     * count as gossip-stalled — ALIVE with a last-gossip age
     * above the configured threshold. Like quiet_peers, the
     * count is derived from the table, not a metrics counter,
     * since stalling is current state, not a transition. */
    used = strlen(line);
    snprintf(line + used, sizeof line - used, " gossip_stall_peers=%d",
             member_count_gossip_stall(&t, hooks->self_id,
                                       hooks->gossip_stall_threshold_ms,
                                       now));
    /* Low-probe-rate warning (0.68.0): how many members currently
     * count as low-probe-rate — ALIVE with a recent probe success
     * rate below the configured threshold. Like quiet_peers, the
     * count is derived from the table, not a metrics counter,
     * since the rate is current state, not a transition. */
    used = strlen(line);
    snprintf(line + used, sizeof line - used, " low_probe_rate_peers=%d",
             member_count_low_probe_rate(&t, hooks->self_id,
                                        hooks->low_probe_rate_frac));
    /* Flap-rate warning (0.76.0): how many members currently
     * count as flap-rate — ALIVE with at least
     * --flap-rate-threshold completed flap cycles in the last 10
     * minutes. Like low_probe_rate_peers, the count is derived
     * from the table, not a metrics counter, since flapping is
     * current state, not a transition. */
    used = strlen(line);
    snprintf(line + used, sizeof line - used, " flap_rate_peers=%d",
             member_count_flap_rate(&t, hooks->self_id,
                                   hooks->flap_rate_threshold, now));
    /* Peer-file state (0.28.0): the roster this node seeds from and
     * what the last load of it did. A path with a space breaks the
     * space-separated format — JSON is the machine-readable form —
     * but a plain path reads fine here. */
    pulse_peer_file_state_t pf;
    peer_file_state_or_none(hooks, &pf);
    used = strlen(line);
    if (pf.have_file) {
        snprintf(line + used, sizeof line - used,
                 " peer_file=%s last_reload=%lld last_mtime=%lld "
                 "pf_peers=%d pf_added=%d pf_dropped=%d pf_kept=%d "
                 "pf_bad=%d",
                 pf.path, (long long)pf.last_reload_unix,
                 (long long)pf.last_mtime_unix, pf.peers, pf.added,
                 pf.dropped, pf.kept, pf.bad);
    } else {
        snprintf(line + used, sizeof line - used,
                 " peer_file=- last_reload=- last_mtime=- pf_peers=- "
                 "pf_added=- pf_dropped=- pf_kept=- pf_bad=-");
    }
    /* WATCH subscribers (0.33.0): how many WATCH streams are
     * connected right now, and how many sessions the node has
     * served since startup. The current count is live state — a
     * client that went away drops out of it within about a second
     * — while the session count only ever grows. Delivery / drop
     * counts (0.34.0): how many EVENT lines WATCH streams have
     * sent in total (delivered), how many events streams consumed
     * but skipped because their filter excluded them (filtered),
     * and how many events streams lost to a gap in the bounded
     * event ring (dropped) — all lifetime totals, including what
     * live streams have done so far. */
    watch_stats_t ws;
    watch_stats_snapshot(&ws);
    used = strlen(line);
    snprintf(line + used, sizeof line - used,
             " watch_subscribers=%d watch_sessions=%llu "
             "watch_delivered=%llu watch_filtered=%llu "
             "watch_dropped=%llu watch_paused=%d "
             "watch_event_log_cap=%d gossip_digest_size=%d",
             ws.current, (unsigned long long)ws.sessions,
             (unsigned long long)ws.delivered,
             (unsigned long long)ws.filtered,
             (unsigned long long)ws.dropped,
             ws.paused,
             event_log_cap_or_default(hooks),
             gossip_digest_size_or_default(hooks));
    /* Phi suspicion threshold (0.45.0): the phi value at which a
     * peer is suspected — the --phi-threshold the node started
     * with, 8.0 by default, two decimals like PROMETHEUS's
     * pulse_phi_threshold gauge. Emitted always, like the other
     * config gauges (gossip_digest_size, watch_event_log_cap),
     * whether or not --phi-accrual is on, so a text-protocol
     * consumer can judge a rising PHI line against the threshold
     * that actually fires the suspicion instead of hard-coding
     * 8.0. */
    used = strlen(line);
    snprintf(line + used, sizeof line - used, " phi_threshold=%.2f",
             phi_threshold_or_default(hooks));
    if (send_all(fd, line) != 0) return;
    /* Per-member phi (0.44.0): the failure-detector value JSON and
     * PROMETHEUS already report per member, as one "PHI <id>
     * <value>" line per member that has a phi, under the same rule
     * as JSON: phi mode on, not self, heartbeat history with at
     * least PULSE_PHI_MIN_SAMPLES intervals. The value is the live
     * phi at reply time, two decimals like JSON and PROMETHEUS, so
     * it rises as a peer goes quiet. A node without --phi-accrual
     * emits no PHI line at all, and a peer never heard from has
     * none either; a dead member keeps its last-known phi until
     * GC, the same as JSON reports it. */
    {
        int phi_on = hooks->phi_enabled(hooks->ctx);
        int64_t now = pulse_now_ms();
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (!phi_on || strcmp(mem->id, hooks->self_id) == 0 ||
                !mem->phi.have_last ||
                mem->phi.count < PULSE_PHI_MIN_SAMPLES) continue;
            char philine[128];
            snprintf(philine, sizeof philine, "\nPHI %s %.2f",
                     mem->id, phi_value(&mem->phi, now));
            if (send_all(fd, philine) != 0) return;
        }
    }
    /* Per-member effective phi threshold in METRICS (1.74.0):
     * the adaptive bar each peer is judged against, as one
     * "PHITHRESHOLDEFFECTIVE <id> <value>" line per non-self
     * member, after the PHI lines -- the same value and gate
     * JSON reports per member (1.1.0) and WATCH SNAPSHOT
     * trails live (1.73.0): --phi-adaptive and phi mode on,
     * non-self. Unlike PHI it needs no heartbeat history: a
     * peer with none yet carries the configured floor, since
     * the floor is the threshold that would fire, and a DEAD
     * member keeps its last bar until GC. Absent entirely --
     * never a fabricated zero -- when not adapting, so a
     * text-protocol consumer can judge a PHI line against
     * the bar that actually fires without parsing JSON. */
    if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
        hooks->phi_enabled && hooks->phi_enabled(hooks->ctx)) {
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (strcmp(mem->id, hooks->self_id) == 0) continue;
            char effline[160];
            snprintf(effline, sizeof effline,
                     "\nPHITHRESHOLDEFFECTIVE %s %.2f", mem->id,
                     phi_adaptive_threshold(
                         phi_threshold_or_default(hooks),
                         mem->phi.healthy_max));
            if (send_all(fd, effline) != 0) return;
        }
    }
    /* Cluster effective-threshold histogram (1.76.0): the
     * per-member adaptive bars above as one distribution --
     * "PHITHRESHOLDEFFECTIVEHIST [a,b,c,d,e,f] <members>", raw
     * six-bucket counts (<=2, (2,4], (4,6], (6,8], (8,10],
     * >10; 8 the default floor, (8,10] a lifted bar, bound in
     * its own bucket) summing to <members>, every non-self
     * member (no heartbeat history needed, the floor before
     * any envelope is learned; DEAD keeps its last bar until
     * GC; self excluded), after the PHITHRESHOLDEFFECTIVE
     * lines and before CLUSTERPHIHIST. Always present like
     * CLUSTERPHIHIST, all zeros / 0 members when not adapting
     * (the per-member lines above are absent then; the zero
     * histogram is how the cluster shape says the same), a
     * snapshot of current bars, not a lifetime counter, so a
     * cluster of jittery peers walks right of the floor bucket
     * without bucketing every member line client-side. Same
     * raw counts JSON reports as metrics.phi_threshold_effective
     * and PROMETHEUS as cumulative pulse_phi_threshold_effective. */
    {
        int adapting = hooks->phi_adaptive &&
            hooks->phi_adaptive(hooks->ctx) &&
            hooks->phi_enabled && hooks->phi_enabled(hooks->ctx);
        int64_t raw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
        int n = adapting
            ? member_phi_threshold_effective_hist(
                  &t, hooks->self_id,
                  phi_threshold_or_default(hooks), raw, NULL)
            : (memset(raw, 0, sizeof raw), 0);
        char effhistline[160];
        snprintf(effhistline, sizeof effhistline,
                 "\nPHITHRESHOLDEFFECTIVEHIST "
                 "[%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, effhistline) != 0) return;
    }
    /* Cluster envelope-headroom histogram (1.77.0): how far
     * above its own healthy envelope each peer is judged
     * (effective bar minus envelope) as one distribution --
     * "PHIENVELOPEHEADROOMHIST [a,b,c,d,e,f] <members>", raw
     * six-bucket counts (<=2, (2,3], (3,4], (4,6], (6,8],
     * >8; <=2 is the 2.0 margin itself, an envelope-driven
     * bar, bound in its own bucket) summing to <members>,
     * every non-self member (no heartbeat history needed,
     * envelope 0 reading the floor; DEAD keeps its last
     * envelope until GC; self excluded), after the
     * PHITHRESHOLDEFFECTIVEHIST line and before
     * CLUSTERPHIHIST. Always present like the line above,
     * all zeros / 0 members when not adapting, a snapshot
     * of current headroom, not a lifetime counter, so a
     * cluster piling into <=2 is judged by its own peaks
     * while one sitting right is floor-driven with spare
     * to burn. Same raw counts JSON reports as
     * metrics.phi_envelope_headroom and PROMETHEUS as
     * cumulative pulse_phi_envelope_headroom. */
    {
        int adapting = hooks->phi_adaptive &&
            hooks->phi_adaptive(hooks->ctx) &&
            hooks->phi_enabled && hooks->phi_enabled(hooks->ctx);
        int64_t raw[PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
        int n = adapting
            ? member_phi_envelope_headroom_hist(
                  &t, hooks->self_id,
                  phi_threshold_or_default(hooks), raw, NULL)
            : (memset(raw, 0, sizeof raw), 0);
        char headhistline[160];
        snprintf(headhistline, sizeof headhistline,
                 "\nPHIENVELOPEHEADROOMHIST "
                 "[%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, headhistline) != 0) return;
    }
    /* Cluster phi histogram (1.35.0): the current per-member
     * live phi values above as one distribution --
     * "CLUSTERPHIHIST [a,b,c,d,e,f] <members>", raw six-bucket
     * counts (<=0.5, (0.5,1], (1,2], (2,4], (4,8], >8, same
     * bounds as the PHIHIST sampled-history buckets below, bound
     * in its own bucket) summing to <members>, the non-self
     * members with heartbeat history (SUSPECT/DEAD phi keeps
     * growing until GC, like the pulse_member_phi gauge; self/
     * never-heard excluded), after the PHI lines. Always
     * present, all zeros / 0 members with phi mode off or before
     * any heartbeat history; a snapshot of current phi, not the
     * sampled history and not a lifetime counter, so a healthy
     * cluster piles into <=0.5 and a failing peer walks right
     * without bucketing every member series client-side. Same
     * raw counts JSON reports as metrics.phi and PROMETHEUS as
     * cumulative pulse_phi. */
    {
        int64_t raw[PULSE_PHI_HIST_BUCKETS];
        int n = hooks->phi_enabled(hooks->ctx)
            ? member_phi_hist(&t, hooks->self_id, pulse_now_ms(),
                              raw, NULL)
            : (memset(raw, 0, sizeof raw), 0);
        char cphiline[128];
        snprintf(cphiline, sizeof cphiline,
                 "\nCLUSTERPHIHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, cphiline) != 0) return;
    }
    /* Per-member phi history in METRICS (0.86.0): the last 16
     * sampled phi values JSON reports as "phi_history",
     * summarised as one "PHIHIST <id> <latest> <max>
     * <samples>" line per member with at least one sample,
     * after the PHI lines — the latest is the most recent
     * probe-cycle sample, the maximum is the worst sample in
     * the window (phi fails upward, so the maximum is the
     * interesting extreme, the mirror of the probe-rate
     * history's minimum), and the samples count says how many
     * of the 16 slots are filled. The rule is the same as the
     * PROMETHEUS history gauges (0.51.0): phi mode on, not
     * self, heartbeat history with at least
     * PULSE_PHI_MIN_SAMPLES intervals, and at least one sample
     * taken — so a node without --phi-accrual emits no PHIHIST
     * line at all, a peer never heard from has none, and a DEAD
     * member keeps its frozen history until GC, like its phi,
     * so a text-protocol consumer can see how far a peer's phi
     * climbed before it died instead of only its live value. */
    {
        int phi_on = hooks->phi_enabled(hooks->ctx);
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (!phi_on || strcmp(mem->id, hooks->self_id) == 0 ||
                !mem->phi.have_last ||
                mem->phi.count < PULSE_PHI_MIN_SAMPLES) continue;
            double latest, mx;
            int n;
            phi_history_stats(&mem->phi, &latest, &mx, &n);
            if (n == 0) continue;
            /* Raw phi buckets trail the summary (1.29.0), like
             * DETECT/SUSPECTDEAD trail their histograms. */
            int64_t raw[PULSE_PHI_HIST_BUCKETS];
            phi_history_buckets(&mem->phi, raw);
            char histline[192];
            snprintf(histline, sizeof histline,
                     "\nPHIHIST %s %.2f %.2f %d [%lld,%lld,%lld,%lld,%lld,%lld]",
                     mem->id, latest, mx, n,
                     (long long)raw[0], (long long)raw[1],
                     (long long)raw[2], (long long)raw[3],
                     (long long)raw[4], (long long)raw[5]);
            if (send_all(fd, histline) != 0) return;
        }
    }
    /* Per-member effective-threshold history summary in
     * METRICS (1.79.0): the sampled bars JSON reports as
     * "phi_threshold_effective_history" (1.78.0), summarised
     * as one "PHITHRESHOLDEFFECTIVEHISTORY <id> <latest>
     * <max> <samples> [a,b,c,d,e,f]" line per sampled member,
     * after the PHIHIST lines -- the phi_history treatment
     * (0.86.0) for the adaptive bar: latest is the most
     * recent probe-cycle sample, max the highest bar in the
     * window (a bar that lifted and decayed still shows),
     * raw buckets on the cluster histogram's bounds (<=2,
     * (2,4], (4,6], (6,8], (8,10], >10) summing to samples.
     * Same gate as the live bar: --phi-adaptive and phi mode
     * on, non-self, at least one sample -- no heartbeat
     * history needed, the floor samples before any envelope
     * is learned; SUSPECT/DEAD keep the frozen summary until
     * GC. Absent entirely when not adapting, so a
     * text-protocol consumer can alert on a lifted bar
     * without parsing the JSON list. */
    if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
        hooks->phi_enabled && hooks->phi_enabled(hooks->ctx)) {
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (strcmp(mem->id, hooks->self_id) == 0) continue;
            double latest, mx;
            int n;
            member_phi_threshold_effective_history_stats(
                mem, &latest, &mx, &n);
            if (n == 0) continue;
            int64_t raw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
            member_phi_threshold_effective_history_buckets(mem, raw);
            char histline[224];
            snprintf(histline, sizeof histline,
                     "\nPHITHRESHOLDEFFECTIVEHISTORY %s %.2f %.2f %d "
                     "[%lld,%lld,%lld,%lld,%lld,%lld]",
                     mem->id, latest, mx, n,
                     (long long)raw[0], (long long)raw[1],
                     (long long)raw[2], (long long)raw[3],
                     (long long)raw[4], (long long)raw[5]);
            if (send_all(fd, histline) != 0) return;
        }
    }
    /* Per-member envelope-headroom history summary in
     * METRICS (1.83.0): the sampled headrooms JSON reports
     * as "phi_envelope_headroom_history" (1.82.0),
     * summarised as one "PHIENVELOPEHEADROOMHISTORY <id>
     * <latest> <min> <samples> [a,b,c,d,e,f]" line per
     * sampled member, after the
     * PHITHRESHOLDEFFECTIVEHISTORY lines -- the
     * threshold-history treatment (1.79.0) with minimum
     * instead of maximum: headroom fails downward, so min
     * is the tightest spare in the window (exactly 2.00
     * once envelope-driven), raw buckets on the cluster
     * headroom bounds (<=2, (2,3], (3,4], (4,6], (6,8],
     * >8) summing to samples. Same gate: --phi-adaptive
     * and phi mode on, non-self, at least one sample;
     * SUSPECT/DEAD keep the frozen summary until GC.
     * Absent entirely when not adapting. */
    if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
        hooks->phi_enabled && hooks->phi_enabled(hooks->ctx)) {
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (strcmp(mem->id, hooks->self_id) == 0) continue;
            double latest, mn;
            int n;
            member_phi_envelope_headroom_history_stats(
                mem, &latest, &mn, &n);
            if (n == 0) continue;
            int64_t raw[PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
            member_phi_envelope_headroom_history_buckets(mem, raw);
            char histline[224];
            snprintf(histline, sizeof histline,
                     "\nPHIENVELOPEHEADROOMHISTORY %s %.2f %.2f %d "
                     "[%lld,%lld,%lld,%lld,%lld,%lld]",
                     mem->id, latest, mn, n,
                     (long long)raw[0], (long long)raw[1],
                     (long long)raw[2], (long long)raw[3],
                     (long long)raw[4], (long long)raw[5]);
            if (send_all(fd, histline) != 0) return;
        }
    }
    /* Per-member time-at-margin in METRICS (1.87.0): the
     * count/share JSON reports as
     * "phi_envelope_headroom_margin_samples" / "_share"
     * (1.86.0), as one "PHIENVELOPEHEADROOMMARGIN <id>
     * <margin_samples> <share>" line per sampled member,
     * after the PHIENVELOPEHEADROOMHISTORY lines -- share
     * to four decimals like JSON, exact for the 16-sample
     * ring, so a text-protocol consumer can alert on a
     * peer living at its 2.0 margin without counting the
     * JSON pairs. Same gate: --phi-adaptive and phi mode
     * on, non-self, at least one sample (no window, no
     * share); SUSPECT/DEAD keep the frozen values until
     * GC. Absent entirely when not adapting. */
    if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
        hooks->phi_enabled && hooks->phi_enabled(hooks->ctx)) {
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (strcmp(mem->id, hooks->self_id) == 0) continue;
            int margin_samples, n;
            double share;
            member_phi_envelope_headroom_time_at_margin(
                mem, &margin_samples, &n, &share);
            if (n == 0) continue;
            char histline[192];
            snprintf(histline, sizeof histline,
                     "\nPHIENVELOPEHEADROOMMARGIN %s %d %.4f",
                     mem->id, margin_samples, share);
            if (send_all(fd, histline) != 0) return;
        }
    }
    /* Cluster time at margin (1.89.0): the per-member
     * sampled windows above aggregated cluster-wide as one
     * "PHIENVELOPEHEADROOMMARGINHIST <members>
     * <margin_samples> <samples> <share>" line after the
     * PHIENVELOPEHEADROOMMARGIN lines -- members the sampled
     * non-self members, margin_samples the exact-margin
     * samples summed over their windows, samples every
     * sampled headroom summed, share their ratio to four
     * decimals, so a text-protocol consumer can alert on
     * how much of the cluster is judged at its 2.0 margin
     * without summing every member line. Sampled members
     * only; SUSPECT/DEAD keep their frozen window until
     * GC; self excluded. Always present like the cluster
     * histograms, all zeros when not adapting (the
     * per-member lines above are absent then). Same values
     * JSON reports as metrics.phi_envelope_headroom_margin
     * and PROMETHEUS as pulse_phi_envelope_headroom_margin_*
     * gauges. Cluster-level, so no per-member SNAPSHOT/
     * EVENT field. */
    {
        int adapting = hooks->phi_adaptive &&
            hooks->phi_adaptive(hooks->ctx) &&
            hooks->phi_enabled && hooks->phi_enabled(hooks->ctx);
        int margin_samples = 0, samples = 0, members = 0;
        double share = 0.0;
        if (adapting)
            members = member_phi_envelope_headroom_margin_cluster(
                &t, hooks->self_id, &margin_samples, &samples,
                &share);
        char marginhistline[192];
        snprintf(marginhistline, sizeof marginhistline,
                 "\nPHIENVELOPEHEADROOMMARGINHIST %d %d %d %.4f",
                 members, margin_samples, samples, share);
        if (send_all(fd, marginhistline) != 0) return;
    }
    /* Suspicion age per member (0.58.0): how long each SUSPECT
     * member has been suspected, in ms, as one "SUSPECT <id> <ms>"
     * line per SUSPECT member, under the same rule as JSON's
     * "suspect_ms" — the age is now minus when the member's
     * current state started, so it grows while the member sits
     * SUSPECT and the member drops off the list the moment it
     * revives or goes DEAD. ALIVE and DEAD members have no line:
     * an absent line is how the text protocol says "not
     * suspected". A text-protocol consumer judges the age against
     * the suspect timeout the same way a JSON consumer judges
     * "suspect_ms". */
    {
        int64_t now = pulse_now_ms();
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            int64_t age = member_suspect_age_ms(mem, now);
            if (age < 0) continue;
            char susline[128];
            snprintf(susline, sizeof susline, "\nSUSPECT %s %lld",
                     mem->id, (long long)age);
            if (send_all(fd, susline) != 0) return;
        }
    }
    /* Cluster suspect-age histogram (1.33.0): the SUSPECT ages
     * above as one distribution -- "SUSPECTHIST [a,b,c,d,e,f]
     * <members>" after the SUSPECT lines, raw counts in <=50,
     * (50,100], (100,200], (200,300], (300,1000], >1000 ms
     * buckets (bound in its own bucket; finer than LASTSEENHIST
     * because a suspicion normally lives under the 300 ms
     * default suspect timeout), summing to <members>, the
     * non-self SUSPECT members. Always present, all zeros with
     * 0 members when nobody is suspected, like the global
     * latency histograms: fresh suspicions pile left, ones
     * nearing or past the timeout walk right, without the
     * consumer bucketing every SUSPECT line itself. A snapshot
     * of current ages, not a lifetime counter. */
    {
        int64_t raw[PULSE_SUSPECT_HIST_BUCKETS];
        int n = member_suspect_age_hist(&t, hooks->self_id,
                                        pulse_now_ms(), raw, NULL);
        char histline[128];
        snprintf(histline, sizeof histline,
                 "\nSUSPECTHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, histline) != 0) return;
    }
    /* Time since last contact per member (0.59.0): how long since
     * this node last heard from each member, in ms, as one
     * "LASTSEEN <id> <ms>" line per member heard from, after the
     * SUSPECT lines, under the same rule as JSON's "last_seen_ms"
     * — the age is now minus the member's last_seen_ms. Self is
     * excluded (its last_seen is just startup time, so the age
     * would be uptime, not a contact age) and a peer never heard
     * from has no line: an absent line is how the text protocol
     * says "never heard from". A DEAD member keeps its line until
     * GC, the age growing — how long it has been silent. A
     * text-protocol consumer judges the age against the probe
     * interval and the suspect timeout the same way a JSON
     * consumer judges "last_seen_ms": a live peer's age stays
     * under a few probe intervals, a dying peer's climbs. */
    {
        int64_t now = pulse_now_ms();
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (strcmp(mem->id, hooks->self_id) == 0) continue;
            int64_t age = member_last_seen_age_ms(mem, now);
            if (age < 0) continue;
            char seenline[128];
            snprintf(seenline, sizeof seenline, "\nLASTSEEN %s %lld",
                     mem->id, (long long)age);
            if (send_all(fd, seenline) != 0) return;
        }
    }
    /* Cluster last-seen-age histogram (1.32.0): the LASTSEEN
     * ages above as one distribution -- "LASTSEENHIST
     * [a,b,c,d,e,f] <members>" after the LASTSEEN lines, raw
     * counts in <=100, (100,500], (500,1000], (1000,5000],
     * (5000,30000], >30000 ms buckets (bound in its own bucket,
     * same bounds as LASTGOSSIPHIST), summing to <members>, the
     * non-self members heard from (DEAD included until GC).
     * Always present, all zeros with 0 members before any
     * contact, like the global latency histograms: a healthy
     * cluster piles into the first buckets, a partition walks
     * right, without the consumer bucketing every LASTSEEN line
     * itself. A snapshot of current ages, not a lifetime
     * counter. */
    {
        int64_t raw[PULSE_LAST_SEEN_HIST_BUCKETS];
        int n = member_last_seen_age_hist(&t, hooks->self_id,
                                          pulse_now_ms(), raw, NULL);
        char histline[128];
        snprintf(histline, sizeof histline,
                 "\nLASTSEENHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, histline) != 0) return;
    }
    /* Time since last gossip per member (0.90.0): how long since
     * this node last received a GOSSIP, SYNC or JOIN datagram from
     * each member, in ms, as one "LASTGOSSIP <id> <ms>" line per
     * member heard gossiping from, after the LASTSEEN lines,
     * under the same rule as JSON's "last_gossip_ms" — the age is
     * now minus the member's last_gossip_ms. Self is excluded
     * (it never gossips to itself, so the age would be uptime,
     * not a gossip age) and a peer never heard gossiping from
     * has no line: an absent line is how the text protocol says
     * "never heard gossiping from". A DEAD member keeps its line
     * until GC, the age growing — how long it has been silent on
     * the gossip channel. A text-protocol consumer judges the age
     * against the gossip-stall threshold the same way a JSON
     * consumer judges "last_gossip_ms": a live peer's age stays
     * under a few gossip rounds, a stalled peer's climbs past
     * --gossip-stall-ms while its LASTSEEN age stays flat,
     * because it still answers probes. */
    {
        int64_t now = pulse_now_ms();
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (strcmp(mem->id, hooks->self_id) == 0) continue;
            int64_t age = member_last_gossip_age_ms(mem, now);
            if (age < 0) continue;
            char gossipline[128];
            snprintf(gossipline, sizeof gossipline,
                     "\nLASTGOSSIP %s %lld",
                     mem->id, (long long)age);
            if (send_all(fd, gossipline) != 0) return;
        }
    }
    /* Cluster last-gossip-age histogram (1.31.0): the LASTGOSSIP
     * ages above as one distribution -- "LASTGOSSIPHIST
     * [a,b,c,d,e,f] <members>" after the LASTGOSSIP lines, raw
     * counts in <=100, (100,500], (500,1000], (1000,5000],
     * (5000,30000], >30000 ms buckets (bound in its own bucket),
     * summing to <members>, the non-self members heard gossiping
     * from (DEAD included until GC). Always present, all zeros
     * with 0 members before any gossip arrives, like the global
     * latency histograms: a healthy cluster piles into the first
     * buckets, a gossip stall walks right, without the consumer
     * bucketing every LASTGOSSIP line itself. A snapshot of
     * current ages, not a lifetime counter. */
    {
        int64_t raw[PULSE_LAST_GOSSIP_HIST_BUCKETS];
        int n = member_last_gossip_age_hist(&t, hooks->self_id,
                                            pulse_now_ms(), raw, NULL);
        char histline[128];
        snprintf(histline, sizeof histline,
                 "\nLASTGOSSIPHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, histline) != 0) return;
    }
    /* Per-member probe RTT (0.63.0): the last and mean direct-probe
     * round-trip time JSON and PROMETHEUS already report per member,
     * as one "RTT <id> <last_ms> <mean_ms> <max_ms>" line per member
     * that has answered a probe, after the LASTGOSSIP lines, under the
     * same rule as JSON's "rtt_ms" / "rtt_mean_ms" / "rtt_max_ms"
     * and PROMETHEUS's pulse_member_rtt_ms /
     * pulse_member_rtt_mean_ms / pulse_member_rtt_max_ms gauges —
     * rtt_ms is -1 until a probe has been answered, so self (which
     * never probes itself) and a peer never heard from have no line:
     * an absent line is how the text protocol says "never probed".
     * A value of 0 is a real sub-millisecond probe, not a missing
     * one. The worst RTT (0.65.0) is appended as a fourth field,
     * after the last and mean — a consumer that reads the first
     * three fields by position still gets the same last and mean,
     * but a strict parser expecting exactly three numbers sees a
     * format change, so this is a minor one, documented as such.
     * A DEAD member keeps its last RTT until GC, the same as
     * JSON reports it, so a text-protocol consumer can see the last
     * measured RTT of a peer that just died instead of only the
     * global probe_rtt_ms histogram. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->rtt_ms < 0 || mem->rtt_samples == 0) continue;
        char rttline[128];
        snprintf(rttline, sizeof rttline, "\nRTT %s %lld %lld %lld",
                 mem->id, (long long)mem->rtt_ms,
                 (long long)member_rtt_mean_ms(mem),
                 (long long)member_rtt_max_ms(mem));
        if (send_all(fd, rttline) != 0) return;
    }
    /* Cluster RTT-mean histogram (1.36.0): the current per-member
     * mean RTTs above as one distribution --
     * "RTTMEANHIST [a,b,c,d,e,f] <members>", raw six-bucket
     * counts (<=1, (1,5], (5,10], (10,50], (50,100], >100 ms,
     * bound in its own bucket) summing to <members>, the
     * non-self members that have answered a probe (SUSPECT/DEAD
     * keep their last mean until GC, like the
     * pulse_member_rtt_mean_ms gauge; self/never-answered
     * excluded), after the RTT lines. Always present, all
     * zeros / 0 members before any probe is answered; a
     * snapshot of current means, not the lifetime probe-RTT
     * sample histogram, so a healthy cluster piles into <=1
     * and a slow link walks right without bucketing every
     * member series client-side. Same raw counts JSON reports
     * as metrics.rtt_mean_ms and PROMETHEUS as cumulative
     * pulse_rtt_mean_ms. */
    {
        int64_t raw[PULSE_RTT_MEAN_HIST_BUCKETS];
        int n = member_rtt_mean_hist(&t, hooks->self_id, raw, NULL);
        char rmline[128];
        snprintf(rmline, sizeof rmline,
                 "\nRTTMEANHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, rmline) != 0) return;
    }
    /* Per-member probe-RTT histogram in METRICS (0.85.0): the raw
     * bucket counts behind the per-member PROMETHEUS histogram and
     * JSON's "rtt_hist", as one "RTTHIST <id> [a,b,c,d,e]" line per
     * member that has answered a probe, after the RTTMEANHIST
     * line, under
     * the same rule as the RTT line — rtt_ms is -1 until a probe
     * has been answered, so self (which never probes itself) and a
     * peer never heard from have no line — and the counts are raw,
     * like JSON's array and the global probe_rtt_ms hist, not
     * cumulative like PROMETHEUS: the five buckets always sum to
     * probes_answered for the same member. A DEAD member keeps its
     * frozen histogram until GC, like its RTT, so a text-protocol
     * consumer can see the shape of the RTTs just before the peer
     * died instead of only the last measured value. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->rtt_ms < 0 || mem->rtt_samples == 0) continue;
        char histline[128];
        snprintf(histline, sizeof histline,
                 "\nRTTHIST %s [%lld,%lld,%lld,%lld,%lld]",
                 mem->id, (long long)mem->rtt_hist[0],
                 (long long)mem->rtt_hist[1],
                 (long long)mem->rtt_hist[2],
                 (long long)mem->rtt_hist[3],
                 (long long)mem->rtt_hist[4]);
        if (send_all(fd, histline) != 0) return;
    }
    /* Per-member probe counts (0.66.0): how many direct probes
     * this node sent to each peer and how many were answered —
     * the probe success rate — as one "PROBES <id> <sent>
     * <answered>" line per member that has been probed, after
     * the RTTHIST lines, under the same rule as the RTT line's
     * membership but not the same threshold: a peer that was
     * probed and never answered still has a line — sent climbing,
     * answered 0 — because that is the interesting case, a peer
     * being probed but never answering, while a peer never
     * probed at all has none. Self never probes itself, so self
     * has no line; a DEAD member keeps its counts until GC, the
     * same as its RTT, so a text-protocol consumer can see how
     * many probes went unanswered just before the peer died.
     * The counts are the same values JSON reports as
     * "probes_sent" / "probes_answered" and PROMETHEUS as
     * pulse_member_probes_sent_total /
     * pulse_member_probes_answered_total. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->probes_sent == 0) continue;
        char probeline[128];
        snprintf(probeline, sizeof probeline, "\nPROBES %s %lld %lld",
                 mem->id, (long long)mem->probes_sent,
                 (long long)mem->probes_answered);
        if (send_all(fd, probeline) != 0) return;
    }
    /* Cluster probe-counts histograms (1.40.0): the current
     * per-member lifetime direct-probe counts, sent and
     * answered separately on one decade scale --
     * "PROBESSENTHIST [a,b,c,d,e,f] <members>" and
     * "PROBESANSWEREDHIST [a,b,c,d,e,f] <members>", raw
     * six-bucket counts (<=0, (0,10], (10,100], (100,1000],
     * (1000,10000], >10000, same bounds as the traffic-totals
     * histograms, bound in its own bucket) each summing to
     * <members>, every non-self member counted -- never
     * probed at 0, since the counts are always numbers, so a
     * peer probed but never answering climbs the sent shape
     * while sitting at <=0 answered; SUSPECT/DEAD keeping
     * their counts until GC, self excluded -- after the
     * PROBES lines. Always present, all zeros / 0 members
     * when the table holds only self; a snapshot of the
     * lifetime counts, so each shape only walks right until
     * a member is GC'd or a new one joins at the left,
     * without bucketing every member series client-side. Same
     * raw counts JSON reports as metrics.probes_sent /
     * metrics.probes_answered and PROMETHEUS as cumulative
     * pulse_probes_sent / pulse_probes_answered. */
    {
        int64_t sent_raw[PULSE_PROBE_COUNT_HIST_BUCKETS];
        int64_t ans_raw[PULSE_PROBE_COUNT_HIST_BUCKETS];
        int n = member_probe_count_hist(&t, hooks->self_id,
                                        sent_raw, ans_raw,
                                        NULL, NULL);
        char phline[256];
        snprintf(phline, sizeof phline,
                 "\nPROBESSENTHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d"
                 "\nPROBESANSWEREDHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)sent_raw[0], (long long)sent_raw[1],
                 (long long)sent_raw[2], (long long)sent_raw[3],
                 (long long)sent_raw[4], (long long)sent_raw[5], n,
                 (long long)ans_raw[0], (long long)ans_raw[1],
                 (long long)ans_raw[2], (long long)ans_raw[3],
                 (long long)ans_raw[4], (long long)ans_raw[5], n);
        if (send_all(fd, phline) != 0) return;
    }
    /* Low-probe-rate warning (0.68.0): the recent probe success
     * rate JSON reports as "probe_rate", as one "LOWRATE <id>
     * <rate>" line per member that counts as low-probe-rate,
     * after the PROBESSENTHIST / PROBESANSWEREDHIST lines,
     * under the same rule as JSON's
     * "low_probe_rate" — ALIVE, at least
     * PULSE_PROBE_WINDOW_MIN direct probes in the window, and a
     * rate below the configured threshold — two decimals like
     * JSON and PROMETHEUS. A peer at or above the threshold, a
     * peer never probed, and a SUSPECT or DEAD peer have no line:
     * an absent line is how the text protocol says "answering
     * enough of its probes". Self never probes itself, so self
     * has no line either. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (strcmp(mem->id, hooks->self_id) == 0) continue;
        if (!member_is_low_probe_rate(mem, hooks->low_probe_rate_frac))
            continue;
        char lowline[128];
        snprintf(lowline, sizeof lowline, "\nLOWRATE %s %.2f",
                 mem->id, member_probe_rate(mem));
        if (send_all(fd, lowline) != 0) return;
    }
    /* Cluster probe-rate histogram (1.34.0): the current
     * per-member live windowed probe success rates above as one
     * distribution -- "PROBERATEHIST [a,b,c,d,e,f] <members>",
     * raw six-bucket counts (<=0.5, (0.5,0.75], (0.75,0.9],
     * (0.9,0.95], (0.95,1], >1 structurally 0, same bounds as
     * the RATEHIST sampled-history buckets below, bound in its
     * own bucket) summing to <members>, the non-self members
     * with at least one direct probe in their window (SUSPECT/
     * DEAD keep their last rate until GC, like the
     * pulse_member_probe_rate gauge; self/never-probed excluded),
     * after the LOWRATE lines. Always present, all zeros / 0
     * members before any probe; a snapshot of current rates, not
     * the sampled history and not a lifetime counter, so a
     * healthy cluster piles into (0.95,1] and a lossy link walks
     * left without bucketing every member series client-side.
     * Same raw counts JSON reports as metrics.probe_rate and
     * PROMETHEUS as cumulative pulse_probe_rate. */
    {
        int64_t raw[PULSE_PROBE_RATE_HIST_BUCKETS];
        int n = member_probe_rate_hist(&t, hooks->self_id, raw, NULL);
        char prline[128];
        snprintf(prline, sizeof prline,
                 "\nPROBERATEHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, prline) != 0) return;
    }
    /* Per-member probe-rate history (0.74.0): the last 16 sampled
     * windowed probe success rates JSON reports as
     * "probe_rate_history", summarised as one "RATEHIST <id>
     * <latest> <min> <samples>" line per member with at least one
     * sample, after the PROBERATEHIST line — the latest is the most
     * recent probe-cycle sample, the minimum is the worst sample
     * in the window (the rate fails downward, so the minimum is
     * the interesting extreme, the mirror of phi history's
     * maximum), and the samples count says how many of the 16
     * slots are filled. The rule is the JSON rule minus the
     * phi-mode gate: the rate exists whether phi-accrual is on
     * or not, so the history does too — self never probes itself
     * and so has no line, a peer no probe cycle has sampled yet
     * has none, and a DEAD member keeps its frozen history until
     * GC, like its phi history, so a text-protocol consumer can
     * see how far a peer's rate fell before it died instead of
     * only its live probe_rate. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (strcmp(mem->id, hooks->self_id) == 0) continue;
        double latest, mn;
        int n;
        member_probe_rate_history_stats(mem, &latest, &mn, &n);
        if (n == 0) continue;
        /* Raw probe-rate buckets trail the summary (1.30.0),
         * like PHIHIST trails its buckets. */
        int64_t raw[PULSE_PROBE_RATE_HIST_BUCKETS];
        member_probe_rate_history_buckets(mem, raw);
        char histline[192];
        snprintf(histline, sizeof histline,
                 "\nRATEHIST %s %.2f %.2f %d [%lld,%lld,%lld,%lld,%lld,%lld]",
                 mem->id, latest, mn, n,
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5]);
        if (send_all(fd, histline) != 0) return;
    }
    /* Flap counter (0.75.0): how many completed ALIVE ->
     * SUSPECT -> ALIVE / DEAD cycles each member has had, as one
     * "FLAP <id> <count> <recent>" line per member with at least
     * one flap, after the RATEHIST lines — the lifetime count
     * and how many of those flaps completed in the last 10
     * minutes, the same values JSON reports as "flap_count" /
     * "flaps_10m" and PROMETHEUS as
     * pulse_member_flap_count_total / pulse_member_flaps_10m —
     * so a text-protocol consumer can spot an unstable member
     * without parsing JSON or scraping Prometheus. Self never
     * suspects itself and so has no line, a peer that never
     * flapped has none, and a DEAD member keeps its count until
     * GC, like its probe counts, so the flaps that killed it
     * stay visible after it is gone. */
    {
        int64_t now = pulse_now_ms();
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (mem->flap_count == 0) continue;
            char flapline[128];
            snprintf(flapline, sizeof flapline, "\nFLAP %s %lld %d",
                     mem->id, (long long)mem->flap_count,
                     member_flaps_recent(mem, now));
            if (send_all(fd, flapline) != 0) return;
        }
    }
    /* Cluster flap-count histogram (1.37.0): the current
     * per-member lifetime flap counts as one distribution --
     * "FLAPHIST [a,b,c,d,e,f] <members>", raw six-bucket
     * counts (<=0, (0,1], (1,3], (3,5], (5,10], >10, bound
     * in its own bucket) summing to <members>, every non-self
     * member counted -- never-flapped members at 0, since
     * flap_count is always a number (unlike the FLAP lines
     * above, which only list members with at least one flap),
     * SUSPECT/DEAD keeping their count until GC, self
     * excluded -- after the FLAP lines. Always present, all
     * zeros / 0 members when the table holds only self; a
     * snapshot of the lifetime counts, not the recent
     * flaps_10m window, so a healthy cluster piles into <=0
     * and chronic flappers walk right without bucketing every
     * member series client-side. Same raw counts JSON reports
     * as metrics.flap_count and PROMETHEUS as cumulative
     * pulse_flap_count. */
    {
        int64_t raw[PULSE_FLAP_COUNT_HIST_BUCKETS];
        int n = member_flap_count_hist(&t, hooks->self_id, raw, NULL);
        char fhline[128];
        snprintf(fhline, sizeof fhline,
                 "\nFLAPHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, fhline) != 0) return;
    }
    /* Cluster flaps-10m histogram (1.38.0): the current
     * per-member recent flap counts (cycles completed in the
     * last 10 minutes) as one distribution --
     * "FLAPS10MHIST [a,b,c,d,e,f] <members>", raw six-bucket
     * counts (<=0, (0,1], (1,3], (3,5], (5,10], >10, bound
     * in its own bucket, same bounds as FLAPHIST so the two
     * shapes read on one scale) summing to <members>, every
     * non-self member counted -- quiet members at 0, since
     * flaps_10m is always a number, and a member whose flaps
     * aged out of the window back at 0 here while FLAPHIST
     * keeps it right; SUSPECT/DEAD keeping their recent
     * count until GC or the window slides past, self
     * excluded -- after the FLAPHIST line. Always present,
     * all zeros / 0 members when the table holds only self;
     * a snapshot of the recent window, not the lifetime
     * counts, so a cluster flapping right now walks right
     * and settles back left as the window slides, without
     * bucketing every member series client-side. Same raw
     * counts JSON reports as metrics.flaps_10m and
     * PROMETHEUS as cumulative pulse_flaps_10m. */
    {
        int64_t raw[PULSE_FLAPS_10M_HIST_BUCKETS];
        int n = member_flaps_10m_hist(&t, hooks->self_id,
                                      pulse_now_ms(), raw, NULL);
        char f10line[128];
        snprintf(f10line, sizeof f10line,
                 "\nFLAPS10MHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, f10line) != 0) return;
    }
    /* Flap-rate warning (0.76.0): the recent flap count JSON
     * reports as "flaps_10m", as one "FLAPRATE <id> <flaps>"
     * line per member that counts as flap-rate, after the
     * FLAPS10MHIST line, under the same rule as JSON's "flap_rate" — ALIVE,
     * with at least --flap-rate-threshold completed flap cycles
     * in the last 10 minutes — so a text-protocol consumer can
     * see how fast a flagged peer is flapping. A peer below the
     * threshold, a peer that never flapped, and a SUSPECT or
     * DEAD peer have no line: an absent line is how the text
     * protocol says "not flapping too fast". Self never suspects
     * itself, so self has no line either. */
    {
        int64_t now = pulse_now_ms();
        for (int i = 0; i < t.count; i++) {
            const member_t *mem = &t.members[i];
            if (strcmp(mem->id, hooks->self_id) == 0) continue;
            if (!member_is_flap_rate(mem, hooks->flap_rate_threshold,
                                     now))
                continue;
            char flaprateline[128];
            snprintf(flaprateline, sizeof flaprateline,
                     "\nFLAPRATE %s %d", mem->id,
                     member_flaps_recent(mem, now));
            if (send_all(fd, flaprateline) != 0) return;
        }
    }
    /* Gossip traffic counters (0.80.0): how many messages of
     * each kind this node sent to each member and received from
     * it, as one "TRAFFIC <id>
     * sent=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N
     * recv=ping:N,ack:N,ping_req:N,join:N,gossip:N,sync:N" line
     * per member with any traffic at all, after the FLAPRATE
     * lines — the same values JSON reports as the "traffic"
     * object and PROMETHEUS as
     * pulse_member_traffic_sent_total /
     * pulse_member_traffic_recv_total, so a text-protocol
     * consumer can see the traffic mix without parsing JSON or
     * scraping Prometheus. All six kinds ride on every line, in
     * the same order, even when a kind is 0 — the line is a
     * fixed schema, parsed by position within each direction —
     * so a missing kind means "never exchanged", never "the
     * field was left out". Self exchanges nothing with itself
     * except a startup JOIN and its SYNC reply, when it lists
     * itself as a seed — a shared peer file lists the node's own
     * id — so self's line, when present, carries only join and
     * sync; a peer never exchanged with has none, and a DEAD
     * member keeps its counts until GC, like its probe counts,
     * so the traffic that killed it stays visible after it is
     * gone. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (member_traffic_total(mem) == 0) continue;
        char trafficline[512];
        size_t used = 0;
        int w = snprintf(trafficline, sizeof trafficline,
                         "\nTRAFFIC %s sent=", mem->id);
        if (w < 0) continue;
        used = (size_t)w;
        for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
            w = snprintf(trafficline + used,
                         sizeof trafficline - used, "%s%s:%lld",
                         k == 0 ? "" : ",",
                         pulse_traffic_kind_name(k),
                         (long long)mem->traffic_sent[k]);
            if (w < 0 || (size_t)w >= sizeof trafficline - used)
                break;
            used += (size_t)w;
        }
        w = snprintf(trafficline + used, sizeof trafficline - used,
                     " recv=");
        if (w < 0 || (size_t)w >= sizeof trafficline - used) continue;
        used += (size_t)w;
        for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
            w = snprintf(trafficline + used,
                         sizeof trafficline - used, "%s%s:%lld",
                         k == 0 ? "" : ",",
                         pulse_traffic_kind_name(k),
                         (long long)mem->traffic_recv[k]);
            if (w < 0 || (size_t)w >= sizeof trafficline - used)
                break;
            used += (size_t)w;
        }
        if (send_all(fd, trafficline) != 0) return;
    }
    /* Cluster traffic-totals histograms (1.39.0): the current
     * per-member lifetime gossip traffic totals, sent and
     * received separately on one decade scale --
     * "TRAFFICSENTHIST [a,b,c,d,e,f] <members>" and
     * "TRAFFICRECVHIST [a,b,c,d,e,f] <members>", raw six-bucket
     * counts (<=0, (0,10], (10,100], (100,1000],
     * (1000,10000], >10000, bound in its own bucket) each
     * summing to <members>, every non-self member counted --
     * never exchanged at 0, since the totals are always
     * numbers, so a peer probed but never heard from climbs
     * the sent shape while sitting at <=0 received;
     * SUSPECT/DEAD keeping their totals until GC, self
     * excluded -- after the TRAFFIC lines. Always present,
     * all zeros / 0 members when the table holds only self;
     * a snapshot of the lifetime totals, so each shape only
     * walks right until a member is GC'd or a new one joins
     * at the left, without bucketing every member series
     * client-side. Same raw counts JSON reports as
     * metrics.traffic_sent / metrics.traffic_recv and
     * PROMETHEUS as cumulative pulse_traffic_sent /
     * pulse_traffic_recv. */
    {
        int64_t sent_raw[PULSE_TRAFFIC_HIST_BUCKETS];
        int64_t recv_raw[PULSE_TRAFFIC_HIST_BUCKETS];
        int n = member_traffic_hist(&t, hooks->self_id, sent_raw,
                                    recv_raw, NULL, NULL);
        char thline[256];
        snprintf(thline, sizeof thline,
                 "\nTRAFFICSENTHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d"
                 "\nTRAFFICRECVHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)sent_raw[0], (long long)sent_raw[1],
                 (long long)sent_raw[2], (long long)sent_raw[3],
                 (long long)sent_raw[4], (long long)sent_raw[5], n,
                 (long long)recv_raw[0], (long long)recv_raw[1],
                 (long long)recv_raw[2], (long long)recv_raw[3],
                 (long long)recv_raw[4], (long long)recv_raw[5], n);
        if (send_all(fd, thline) != 0) return;
    }
    /* Per-member detection latency (0.81.0): how long detection
     * took for each peer — the last, mean and worst
     * last-direct-contact -> SUSPECT latency, and how many
     * samples the mean is over — as one "DETECT <id> <last_ms>
     * <mean_ms> <max_ms> <samples>" line per member with at
     * least one locally measured suspicion, after the
     * TRAFFICSENTHIST / TRAFFICRECVHIST lines, under the same
     * rule as JSON's "detect_ms" /
     * "detect_mean_ms" / "detect_max_ms" and PROMETHEUS's
     * pulse_member_detect_ms / pulse_member_detect_mean_ms /
     * pulse_member_detect_max_ms gauges — so a text-protocol
     * consumer can see which peer is slow to detect instead of
     * only the node-wide mean. A peer never heard from before
     * it was suspected has no line: it has no heartbeat gap to
     * measure, never a fabricated value. Self never suspects
     * itself and so has no line, and a DEAD member keeps its
     * values until GC, like its RTT, so how long detection took
     * stays visible after the peer is gone. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->detect_samples == 0) continue;
        char detectline[192];
        snprintf(detectline, sizeof detectline,
                 "\nDETECT %s %lld %lld %lld %lld [%lld,%lld,%lld,%lld,%lld]",
                 mem->id, (long long)mem->detect_last_ms,
                 (long long)member_detect_mean_ms(mem),
                 (long long)mem->detect_max_ms,
                 (long long)mem->detect_samples,
                 (long long)mem->detect_hist[0],
                 (long long)mem->detect_hist[1],
                 (long long)mem->detect_hist[2],
                 (long long)mem->detect_hist[3],
                 (long long)mem->detect_hist[4]);
        if (send_all(fd, detectline) != 0) return;
    }
    /* Per-member SUSPECT -> DEAD duration (0.81.0): how long
     * each peer sat SUSPECT before the sweep declared it DEAD —
     * the last, mean and worst duration, and how many samples
     * the mean is over — as one "SUSPECTDEAD <id> <last_ms>
     * <mean_ms> <max_ms> <samples>" line per member with at
     * least one locally swept death, after the DETECT lines,
     * under the same rule as JSON's "suspect_dead_ms" /
     * "suspect_dead_mean_ms" / "suspect_dead_max_ms" and
     * PROMETHEUS's pulse_member_suspect_dead_ms /
     * pulse_member_suspect_dead_mean_ms /
     * pulse_member_suspect_dead_max_ms gauges — so a
     * text-protocol consumer can see whether a peer sat out the
     * whole suspect timeout or was declared dead faster. The
     * duration is measured from when this node marked the peer
     * SUSPECT, so a suspicion first learned from gossip still
     * gets a line once the sweep declares it DEAD; a death
     * learned from gossip directly adds no sample, like the
     * global suspect_to_dead_ms. Self never suspects itself and
     * so has no line, and a DEAD member keeps its values until
     * GC, like its detect latency, so the duration stays visible
     * after the peer is gone. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->suspect_dead_samples == 0) continue;
        char sdline[192];
        snprintf(sdline, sizeof sdline,
                 "\nSUSPECTDEAD %s %lld %lld %lld %lld [%lld,%lld,%lld,%lld,%lld]",
                 mem->id, (long long)mem->suspect_dead_last_ms,
                 (long long)member_suspect_dead_mean_ms(mem),
                 (long long)mem->suspect_dead_max_ms,
                 (long long)mem->suspect_dead_samples,
                 (long long)mem->suspect_dead_hist[0],
                 (long long)mem->suspect_dead_hist[1],
                 (long long)mem->suspect_dead_hist[2],
                 (long long)mem->suspect_dead_hist[3],
                 (long long)mem->suspect_dead_hist[4]);
        if (send_all(fd, sdline) != 0) return;
    }
    /* Per-member refute latency (1.27.0): one
     * "REFUTE <id> <last> <mean> <max> <samples> [<hist>]" line per
     * member with a locally measured refutation, after SUSPECTDEAD.
     * Gossiped refutations add no sample; self/unsampled have none. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->refute_samples == 0) continue;
        char refline[192];
        snprintf(refline, sizeof refline,
                 "\nREFUTE %s %lld %lld %lld %lld [%lld,%lld,%lld,%lld,%lld]",
                 mem->id, (long long)mem->refute_last_ms,
                 (long long)member_refute_mean_ms(mem),
                 (long long)mem->refute_max_ms,
                 (long long)mem->refute_samples,
                 (long long)mem->refute_hist[0],
                 (long long)mem->refute_hist[1],
                 (long long)mem->refute_hist[2],
                 (long long)mem->refute_hist[3],
                 (long long)mem->refute_hist[4]);
        if (send_all(fd, refline) != 0) return;
    }
    /* Per-member indirect-probe counters (1.10.0): the global
     * <id> <requested> <answered> <unanswered> <relayless>" line
     * per member with any indirect count, after the SUSPECTDEAD
     * lines — requested is PING_REQs sent for that peer (one per
     * relay asked), the other three are how its escalations
     * resolved, so answered + unanswered + relayless is every
     * resolved escalation about it. A member never escalated
     * about (self included) has no line; a relay-less-only member
     * still has one, requested 0 and all, because that is the
     * interesting case. A DEAD member keeps its counts until GC.
     * The same values ride per member in JSON and as labelled
     * pulse_member_indirect_*_total counters in PROMETHEUS. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->indirect_requested == 0 && mem->indirect_answered == 0 &&
            mem->indirect_unanswered == 0 && mem->indirect_relayless == 0)
            continue;
        char indline[160];
        snprintf(indline, sizeof indline, "\nINDIRECT %s %lld %lld %lld %lld",
                 mem->id, (long long)mem->indirect_requested,
                 (long long)mem->indirect_answered,
                 (long long)mem->indirect_unanswered,
                 (long long)mem->indirect_relayless);
        if (send_all(fd, indline) != 0) return;
    }
    /* Cluster indirect-probe-counts histograms (1.41.0): the
     * current per-member lifetime indirect-probe counts,
     * requested / answered / unanswered / relayless
     * separately on one decade scale --
     * "INDIRECTREQUESTEDHIST [a,b,c,d,e,f] <members>" and its
     * ANSWERED / UNANSWERED / RELAYLESS siblings, raw
     * six-bucket counts (<=0, (0,10], (10,100], (100,1000],
     * (1000,10000], >10000, same bounds as the probe-counts
     * histograms, bound in its own bucket) each summing to
     * <members>, every non-self member counted -- never
     * escalated about at 0, since the counts are always
     * numbers, so a peer escalated about but never answering
     * climbs the requested shape while sitting at <=0
     * answered, and a relay-less-only peer climbs relayless
     * alone; SUSPECT/DEAD keeping their counts until GC,
     * self excluded -- after the INDIRECT lines. Always
     * present, all zeros / 0 members when the table holds
     * only self; a snapshot of the lifetime counts, so each
     * shape only walks right until a member is GC'd or a new
     * one joins at the left, without bucketing every member
     * series client-side. Same raw counts JSON reports as
     * metrics.indirect_*_hist and PROMETHEUS as cumulative
     * pulse_indirect_requested / _answered / _unanswered /
     * _relayless. */
    {
        static const char *names[PULSE_INDIRECT_COUNT_HIST_KINDS] = {
            "INDIRECTREQUESTEDHIST", "INDIRECTANSWEREDHIST",
            "INDIRECTUNANSWEREDHIST", "INDIRECTRELAYLESSHIST"};
        int64_t raw[PULSE_INDIRECT_COUNT_HIST_KINDS]
                   [PULSE_INDIRECT_COUNT_HIST_BUCKETS];
        int n = member_indirect_count_hist(&t, hooks->self_id,
                                           raw, NULL);
        for (int k = 0; k < PULSE_INDIRECT_COUNT_HIST_KINDS; k++) {
            char ihline[160];
            snprintf(ihline, sizeof ihline,
                     "\n%s [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                     names[k], (long long)raw[k][0],
                     (long long)raw[k][1], (long long)raw[k][2],
                     (long long)raw[k][3], (long long)raw[k][4],
                     (long long)raw[k][5], n);
            if (send_all(fd, ihline) != 0) return;
        }
    }
    /* Per-member relay counters (1.12.0): the relay-side ledger
     * split by target, as one "RELAY <id> <forwarded> <expired>
     * <dropped>" line per member with any relay count, after the
     * INDIRECT*HIST lines — forwarded is relayed probes about that
     * peer whose ACK this node passed back, expired is relayed
     * probes about it that timed out in the relay table, and
     * dropped is PING_REQs about it shed with all 32 slots
     * taken, so the three together are every PING_REQ about it
     * that resolved here. A member nobody asked this node to
     * relay about (self included) has no line; a dropped-only
     * member still has one, because that is the shed-load case.
     * A DEAD member keeps its counts until GC. The same values
     * ride per member in JSON and as labelled
     * pulse_member_relay_*_total counters in PROMETHEUS. */
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        if (mem->relay_forwarded == 0 && mem->relay_expired == 0 &&
            mem->relay_dropped == 0)
            continue;
        char relline[160];
        snprintf(relline, sizeof relline, "\nRELAY %s %lld %lld %lld",
                 mem->id, (long long)mem->relay_forwarded,
                 (long long)mem->relay_expired,
                 (long long)mem->relay_dropped);
        if (send_all(fd, relline) != 0) return;
    }
    /* Cluster relay-counts histograms (1.42.0): the current
     * per-member lifetime relay counts, forwarded / expired /
     * dropped separately on one decade scale --
     * "RELAYFORWARDEDHIST [a,b,c,d,e,f] <members>" and its
     * EXPIRED / DROPPED siblings, raw six-bucket counts
     * (<=0, (0,10], (10,100], (100,1000], (1000,10000],
     * >10000, same bounds as the indirect-counts histograms,
     * bound in its own bucket) each summing to <members>,
     * every non-self member counted -- never relayed about
     * at 0, since the counts are always numbers, so a peer
     * climbing dropped while sitting at <=0 forwarded is
     * shedding relay load, and one climbing expired alone
     * never answers its relayed probes; SUSPECT/DEAD keeping
     * their counts until GC, self excluded -- after the
     * RELAY lines. Always present, all zeros / 0 members
     * when the table holds only self; a snapshot of the
     * lifetime counts, so each shape only walks right until
     * a member is GC'd or a new one joins at the left,
     * without bucketing every member series client-side.
     * Same raw counts JSON reports as metrics.relay_*_hist
     * and PROMETHEUS as cumulative pulse_relay_forwarded /
     * _expired / _dropped. */
    {
        static const char *names[PULSE_RELAY_COUNT_HIST_KINDS] = {
            "RELAYFORWARDEDHIST", "RELAYEXPIREDHIST",
            "RELAYDROPPEDHIST"};
        int64_t raw[PULSE_RELAY_COUNT_HIST_KINDS]
                   [PULSE_RELAY_COUNT_HIST_BUCKETS];
        int n = member_relay_count_hist(&t, hooks->self_id,
                                        raw, NULL);
        for (int k = 0; k < PULSE_RELAY_COUNT_HIST_KINDS; k++) {
            char rhline[160];
            snprintf(rhline, sizeof rhline,
                     "\n%s [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                     names[k], (long long)raw[k][0],
                     (long long)raw[k][1], (long long)raw[k][2],
                     (long long)raw[k][3], (long long)raw[k][4],
                     (long long)raw[k][5], n);
            if (send_all(fd, rhline) != 0) return;
        }
    }
    /* Cluster seed-rejoin-count histogram (1.43.0): the
     * current per-member lifetime seed-rejoin counts as one
     * distribution -- "SEEDREJOINHIST [a,b,c,d,e,f]
     * <members>", raw six-bucket counts (<=0, (0,10],
     * (10,100], (100,1000], (1000,10000], >10000, same
     * bounds as the relay-counts histograms, bound in its
     * own bucket) summing to <members>, every non-self
     * member counted -- never re-joined (or not a seed) at
     * 0, since the count is always a number, so a seed
     * climbing right alone is the one that keeps going down
     * while the rest sits at <=0; SUSPECT/DEAD keeping their
     * counts until GC, self excluded -- after the
     * RELAY*HIST lines. A re-joined seed GC'd or not yet
     * joined contributes no sample, so the shape can sum
     * below the seed_rejoins total. Always present, all
     * zeros / 0 members when the table holds only self; a
     * snapshot of the lifetime counts, so the shape only
     * walks right until a member is GC'd or a new one joins
     * at the left, without bucketing every member series
     * client-side. Same raw counts JSON reports as
     * metrics.seed_rejoins_hist and PROMETHEUS as cumulative
     * pulse_seed_rejoins. */
    {
        int64_t raw[PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS];
        int n = metrics_seed_rejoin_count_hist(&m, &t,
                                               hooks->self_id,
                                               raw, NULL);
        char srhline[160];
        snprintf(srhline, sizeof srhline,
                 "\nSEEDREJOINHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, srhline) != 0) return;
    }
    /* Cluster seed-rejoin-backoff histogram (1.44.0): the
     * current per-member seed-rejoin backoff delays as one
     * distribution -- "SEEDREJOINBACKOFFHIST [a,b,c,d,e,f]
     * <members>", raw six-bucket counts (<=0, (0,5000],
     * (5000,10000], (10000,20000], (20000,30000], >30000,
     * the backoff schedule's own 5/10/20/30 s steps, bound
     * in its own bucket) summing to <members>, every
     * non-self member counted -- never re-joined (or not a
     * seed, or ALIVE again and reset) at 0, since the delay
     * is always a number, so seeds climbing right together
     * are an outage ageing and one seed alone at the cap
     * is a seed that is gone; SUSPECT/DEAD keeping their
     * delays until GC, self excluded -- after the
     * SEEDREJOINHIST line. A seed still backing off that
     * was GC'd or has not joined yet contributes no
     * sample, so the shape can sum below the per-seed
     * breakdown. Always present, all zeros / 0 members
     * when the table holds only self; a snapshot of the
     * current (jittered) delays, so it walks right as an
     * outage ages and collapses to <=0 as seeds recover,
     * without bucketing every per-seed series client-side.
     * Same raw counts JSON reports as
     * metrics.seed_rejoin_backoff_ms_hist and PROMETHEUS as
     * cumulative pulse_seed_rejoin_backoff_ms_hist. */
    {
        int64_t raw[PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS];
        int n = metrics_seed_rejoin_backoff_hist(&m, &t,
                                                 hooks->self_id,
                                                 raw, NULL);
        char srbhline[160];
        snprintf(srbhline, sizeof srbhline,
                 "\nSEEDREJOINBACKOFFHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, srbhline) != 0) return;
    }
    /* Cluster seed-rejoin-failures histogram (1.45.0): the
     * current per-member consecutive unanswered re-JOIN
     * counts as one distribution --
     * "SEEDREJOINFAILURESHIST [a,b,c,d,e,f] <members>", raw
     * six-bucket counts (<=0, (0,1], (1,2], (2,3], (3,10],
     * >10, the backoff schedule's own stages in attempts,
     * bound in its own bucket) summing to <members>, every
     * non-self member counted -- never re-joined (or not a
     * seed, or ALIVE again and reset) at 0, since the
     * streak is always a number, so seeds climbing right
     * together are an outage deepening and one seed alone
     * past 10 is a seed that is gone; SUSPECT/DEAD keeping
     * their streaks until GC, self excluded -- after the
     * SEEDREJOINBACKOFFHIST line. A seed mid-streak that
     * was GC'd or has not joined yet contributes no
     * sample, so the shape can sum below the per-seed
     * entries. Always present, all zeros / 0 members when
     * the table holds only self; a snapshot of the current
     * (exact, never jittered) streaks, so it walks right
     * as an outage deepens and collapses to <=0 as seeds
     * recover, without bucketing every per-seed entry
     * client-side. Same raw counts JSON reports as
     * metrics.seed_rejoin_failures_hist and PROMETHEUS as
     * cumulative pulse_seed_rejoin_failures_hist. */
    {
        int64_t raw[PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS];
        int n = metrics_seed_rejoin_failures_hist(&m, &t,
                                                  hooks->self_id,
                                                  raw, NULL);
        char srfhline[160];
        snprintf(srfhline, sizeof srfhline,
                 "\nSEEDREJOINFAILURESHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, srfhline) != 0) return;
    }
    /* Cluster seed-last-rejoin-age histogram (1.50.0): the
     * current per-member ages of the most recent re-JOIN
     * as one distribution --
     * "SEEDLASTREJOINAGEHIST [a,b,c,d,e,f] <members>", raw
     * six-bucket counts (<=5000, (5000,10000],
     * (10000,20000], (20000,30000], (30000,60000],
     * >60000, the backoff schedule's own 5/10/20/30 s
     * steps plus a minute, bound in its own bucket)
     * summing to <members>, only re-joined seeds still in
     * the table counted -- never re-joined (or not a
     * seed) has no last attempt to age, so it is
     * excluded, never at age 0, unlike the count/
     * backoff/failures shapes above; a recovered seed
     * keeps ageing right, its timestamp kept while its
     * streak and wait reset, so ages at <=5000 are
     * retries firing now and one seed past 60000 beside
     * them recovered long ago; SUSPECT/DEAD keeping
     * their ages until GC, self excluded -- after the
     * SEEDREJOINFAILURESHIST line. A re-joined seed GC'd
     * or not yet joined contributes no sample, so the
     * summed ages can sit below the per-seed entries'.
     * Always present, all zeros / 0 members when no
     * re-joined seed is in the table; a snapshot of the
     * current ages, so every age walks right with the
     * clock until the next re-JOIN resets that seed to
     * the left, without ageing every per-seed timestamp
     * client-side. Same raw counts JSON reports as
     * metrics.seed_last_rejoin_age_ms_hist and PROMETHEUS
     * as cumulative pulse_seed_last_rejoin_age_ms_hist. */
    {
        int64_t raw[PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS];
        int n = metrics_seed_last_rejoin_age_hist(
            &m, &t, hooks->self_id, wall_now_unix_ms(), raw,
            NULL);
        char srahline[160];
        snprintf(srahline, sizeof srahline,
                 "\nSEEDLASTREJOINAGEHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, srahline) != 0) return;
    }
    /* Cluster seed-rejoin next-due-in histogram (1.56.0):
     * the current per-member times until the next re-JOIN
     * fires as one distribution --
     * "SEEDREJOINNEXTDUEINHIST [a,b,c,d,e,f] <members>",
     * raw six-bucket counts (<=0, (0,5000], (5000,10000],
     * (10000,20000], (20000,30000], >30000, the backoff
     * histogram's own bounds so scheduled and remaining
     * waits read on one scale, bound in its own bucket)
     * summing to <members>, only seeds still in the table
     * with a retry pending counted -- never re-joined
     * (or not a seed, or recovered and reset) has no
     * time-until-next, so it is excluded, never at 0,
     * unlike the count/backoff/failures shapes above and
     * unlike the age shape, where a recovered seed keeps
     * ageing; a passed deadline clamps to 0 (due now);
     * SUSPECT/DEAD keeping their remaining waits until
     * GC, self excluded -- after the SEEDLASTREJOINAGEHIST
     * line. A seed awaiting a retry GC'd or not yet joined
     * contributes no sample, so the summed waits can sit
     * below the per-seed entries'. Always present, all
     * zeros / 0 members when no seed in the table awaits
     * a retry; a snapshot of the current remaining waits,
     * so every wait walks left with the clock until the
     * re-JOIN fires, without subtracting now from every
     * per-seed due time client-side. Same raw counts JSON
     * reports as metrics.seed_rejoin_next_due_in_ms_hist
     * and PROMETHEUS as cumulative
     * pulse_seed_rejoin_next_due_in_ms_hist. */
    {
        int64_t raw[PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS];
        int n = metrics_seed_rejoin_next_due_in_hist(
            &m, &t, hooks->self_id, wall_now_unix_ms(), raw,
            NULL);
        char srdihline[160];
        snprintf(srdihline, sizeof srdihline,
                 "\nSEEDREJOINNEXTDUEINHIST [%lld,%lld,%lld,%lld,%lld,%lld] %d",
                 (long long)raw[0], (long long)raw[1],
                 (long long)raw[2], (long long)raw[3],
                 (long long)raw[4], (long long)raw[5], n);
        if (send_all(fd, srdihline) != 0) return;
    }
    if (send_all(fd, "\n") != 0) return;
    send_end(fd, hooks);
}

/* JSON: one machine-readable line combining STATUS, MEMBERS and
 * METRICS, then END seed_rejoin_pending=<n> (1.70.0). Member ids are host:port (IPv6 bracketed), so
 * they contain no quote or backslash and need no escaping. Phi is a
 * number when phi-accrual is on and the peer has heartbeat history,
 * null otherwise (including self). Latency means are null when there
 * are no samples. Built into a fixed buffer: 64 members at ~120
 * bytes each plus up to ~520 bytes of annotations each plus up to
 * ~360 bytes of phi history each plus up to ~360 bytes of
 * probe-rate history each plus up to ~360 bytes of
 * effective-threshold history each plus up to ~360 bytes
 * of envelope-headroom history each is under 160 KB, so
 * 256 KB has ample headroom. */
static void handle_json(int fd, const control_hooks_t *hooks) {
    member_table_t t;
    hooks->snapshot(hooks->ctx, &t);
    pulse_metrics_t m;
    hooks->metrics(hooks->ctx, &m);
    int phi_on = hooks->phi_enabled(hooks->ctx);
    int64_t now = pulse_now_ms();
    int64_t uptime = (now - hooks->start_ms) / 1000;
    static char buf[262144];
    size_t used = 0;
    /* Pending seed retries at the top level (1.61.0): the
     * JSON header mirrors the STATUS fields (id / uptime /
     * alive / suspect / dead / total), and since 1.60.0
     * STATUS also trails seed_rejoin_pending -- so the same
     * count rides here right after "total", before
     * "members", and a consumer reading only the header
     * (jq .seed_rejoin_pending, a streaming parse that stops
     * before the metrics object) gets the same
     * seed-unreachable answer STATUS gives, without digging
     * into metrics.seed_rejoin_pending (1.59.0, kept). Same
     * gate and reading: GC'd seeds included,
     * healed/never-re-joined not counting, 0 always
     * present as a real nothing-pending reading. */
    /* Cluster time at margin at the top level (1.98.0):
     * the aggregate trails the STATUS body line (1.97.0)
     * and the header above mirrors the STATUS fields, but
     * in JSON it lived only inside the metrics object
     * (1.89.0), so a header-only consumer had to dig into
     * metrics. It now rides right after
     * "seed_rejoin_pending", before "members", as
     * {"members":N,"margin_samples":N,"samples":N,
     * "share":X} -- the metrics-object shape -- computed
     * once here from this snapshot and reused for the
     * metrics copy below, so the two always agree.
     * Sampled members only, SUSPECT/DEAD frozen until GC,
     * self excluded, all-zero while adapting before any
     * sample lands, null (never a fabricated zero object)
     * when not adapting; the metrics-object copy stays
     * always present, all zeros when not adapting. */
    int cmargin_members = 0, cmargin_samples = 0, cmargin_total = 0;
    double cmargin_share = 0.0;
    int cmargin_adapting = phi_on && hooks->phi_adaptive &&
                           hooks->phi_adaptive(hooks->ctx);
    if (cmargin_adapting)
        cmargin_members =
            member_phi_envelope_headroom_margin_cluster(
                &t, hooks->self_id, &cmargin_samples,
                &cmargin_total, &cmargin_share);
    char cmargin_top[128];
    if (cmargin_adapting)
        snprintf(cmargin_top, sizeof cmargin_top,
                 "{\"members\":%d,\"margin_samples\":%d,"
                 "\"samples\":%d,\"share\":%.4f}",
                 cmargin_members, cmargin_samples,
                 cmargin_total, cmargin_share);
    else
        snprintf(cmargin_top, sizeof cmargin_top, "null");
    int w = snprintf(buf + used, sizeof buf - used,
        "{\"id\":\"%s\",\"uptime\":%lld,\"alive\":%d,\"suspect\":%d,"
        "\"dead\":%d,\"total\":%d,\"seed_rejoin_pending\":%d,"
        "\"phi_envelope_headroom_margin_cluster\":%s,"
        "\"members\":[",
        hooks->self_id, (long long)uptime,
        member_count_state(&t, MEMBER_ALIVE),
        member_count_state(&t, MEMBER_SUSPECT),
        member_count_state(&t, MEMBER_DEAD), t.count,
        metrics_seed_rejoin_pending_count(&m), cmargin_top);
    if (w < 0) return;
    used += (size_t)w;
    for (int i = 0; i < t.count; i++) {
        const member_t *mem = &t.members[i];
        char phibuf[32];
        /* Phi history (0.47.0): the last 16 sampled phi values with
         * their age in ms since this node started, oldest first —
         * [[age_ms, phi], ...] — so a JSON consumer can see how a
         * peer's suspicion evolved instead of only its live phi.
         * Same rule as "phi" itself: null when phi-accrual is off,
         * for self, or with no heartbeat history; "[]" when the
         * peer has history but no probe cycle has sampled it yet.
         * The samples are taken by the prober thread, never by a
         * control-plane read: polling JSON must not move the
         * history it is reading. */
        char histbuf[512];
        /* Raw phi histogram buckets (1.29.0): six counts over the
         * sampled window (<=0.5, (0.5,1], (1,2], (2,4], (4,8],
         * >8), summing to the phi_history length — the raw form
         * of the PROMETHEUS cumulative histogram. Null under the
         * phi gate, and null (not all zeros) when the gate passes
         * but no sample has landed yet, like detect_hist. */
        char phibucketsbuf[128];
        if (!phi_on || strcmp(mem->id, hooks->self_id) == 0 ||
            !mem->phi.have_last || mem->phi.count < PULSE_PHI_MIN_SAMPLES) {
            snprintf(phibuf, sizeof phibuf, "null");
            snprintf(histbuf, sizeof histbuf, "null");
            snprintf(phibucketsbuf, sizeof phibucketsbuf, "null");
        } else {
            snprintf(phibuf, sizeof phibuf, "%.2f",
                     phi_value(&mem->phi, now));
            if (phi_history_json(&mem->phi, hooks->start_ms, histbuf,
                                 sizeof histbuf) < 0)
                snprintf(histbuf, sizeof histbuf, "[]");
            int64_t raw[PULSE_PHI_HIST_BUCKETS];
            if (phi_history_buckets(&mem->phi, raw) == 0)
                snprintf(phibucketsbuf, sizeof phibucketsbuf, "null");
            else
                snprintf(phibucketsbuf, sizeof phibucketsbuf,
                         "[%lld,%lld,%lld,%lld,%lld,%lld]",
                         (long long)raw[0], (long long)raw[1],
                         (long long)raw[2], (long long)raw[3],
                         (long long)raw[4], (long long)raw[5]);
        }
        /* Annotations are a JSON object: {"role":"worker"} — keys and
         * values are restricted to JSON-safe characters, so no
         * escaping is needed (see member_meta_json). */
        char metajson[PULSE_MAX_META * (PULSE_META_MAX_LEN + 1) + 32];
        member_meta_json(mem, metajson, sizeof metajson);
        /* Probe RTT (0.21.0): the last measured PING->ACK round trip
         * in ms, and the mean over all answered probes. Both are
         * null until a probe has been answered; self never probes
         * itself, so self stays null. "slow" (0.22.0) is true when
         * the peer's mean RTT is above the configured slow-peer
         * threshold (false when the warning is disabled, or the peer
         * has answered no probe yet). The worst RTT (0.64.0) is the
         * largest single probe round trip over all answered probes —
         * null under the same rule as the last and mean — so one
         * 60 ms probe among sub-millisecond ones is visible instead
         * of averaged away. */
        char rttbuf[32], rttmeanbuf[32], rttmaxbuf[32];
        if (mem->rtt_ms < 0 || mem->rtt_samples == 0) {
            snprintf(rttbuf, sizeof rttbuf, "null");
            snprintf(rttmeanbuf, sizeof rttmeanbuf, "null");
            snprintf(rttmaxbuf, sizeof rttmaxbuf, "null");
        } else {
            snprintf(rttbuf, sizeof rttbuf, "%lld",
                     (long long)mem->rtt_ms);
            snprintf(rttmeanbuf, sizeof rttmeanbuf, "%lld",
                     (long long)(mem->rtt_sum_ms / mem->rtt_samples));
            snprintf(rttmaxbuf, sizeof rttmaxbuf, "%lld",
                     (long long)member_rtt_max_ms(mem));
        }
        /* Per-member probe-RTT histogram in JSON (0.84.0): the
         * raw bucket counts behind the PROMETHEUS histogram —
         * the same five buckets as the global probe_rtt_ms
         * hist (<1, 1-4, 5-9, 10-49, >=50 ms), raw counts like
         * that hist rather than cumulative like PROMETHEUS —
         * null until a probe has been answered, like rtt_ms, so
         * a JSON consumer can see the tail per peer without
         * scraping Prometheus. */
        char rtthistbuf[128];
        if (mem->rtt_ms < 0 || mem->rtt_samples == 0) {
            snprintf(rtthistbuf, sizeof rtthistbuf, "null");
        } else {
            snprintf(rtthistbuf, sizeof rtthistbuf,
                     "[%lld,%lld,%lld,%lld,%lld]",
                     (long long)mem->rtt_hist[0],
                     (long long)mem->rtt_hist[1],
                     (long long)mem->rtt_hist[2],
                     (long long)mem->rtt_hist[3],
                     (long long)mem->rtt_hist[4]);
        }
        /* Suspicion age (0.58.0): how long this member has been
         * SUSPECT, in ms — now minus when its current state started.
         * Null unless the member is SUSPECT: an ALIVE member has no
         * suspicion to age, and a DEAD member's suspicion is over.
         * A consumer judges it against the suspect timeout
         * (--suspect-timeout-ms, 300 by default) to see how close
         * the member is to being marked DEAD. */
        char suspectbuf[32];
        int64_t age = member_suspect_age_ms(mem, now);
        if (age < 0)
            snprintf(suspectbuf, sizeof suspectbuf, "null");
        else
            snprintf(suspectbuf, sizeof suspectbuf, "%lld",
                     (long long)age);
        /* Time since last contact (0.59.0): how long since this
         * node last heard from this member, in ms — now minus its
         * last_seen_ms. Null for self (its last_seen is just
         * startup time, so the age would be uptime, not a contact
         * age) and for a peer never heard from (last_seen_ms 0):
         * an absent value, not a zero — a zero would claim
         * contact just now. A live peer's age stays under a few
         * probe intervals; a dying peer's climbs toward the
         * suspect timeout, and a DEAD member's keeps growing
         * until GC — how long it has been silent. */
        char seenbuf[32];
        if (strcmp(mem->id, hooks->self_id) == 0)
            snprintf(seenbuf, sizeof seenbuf, "null");
        else {
            int64_t seen_age = member_last_seen_age_ms(mem, now);
            if (seen_age < 0)
                snprintf(seenbuf, sizeof seenbuf, "null");
            else
                snprintf(seenbuf, sizeof seenbuf, "%lld",
                         (long long)seen_age);
        }
        /* Time since last gossip (0.89.0): how long since this
         * node last received a GOSSIP, SYNC or JOIN datagram
         * from this member, in ms — now minus its
         * last_gossip_ms. Null for self (it never gossips to
         * itself, so the age would be uptime, not a gossip age)
         * and for a peer never heard gossiping from
         * (last_gossip_ms 0): an absent value, not a zero — a
         * zero would claim gossip just now. A live peer's age
         * stays under a few gossip rounds; a stalled peer's
         * climbs past the stall threshold while its last_seen_ms
         * stays fresh — it still answers probes — and a DEAD
         * member's keeps growing until GC. */
        char gossipbuf[32];
        if (strcmp(mem->id, hooks->self_id) == 0)
            snprintf(gossipbuf, sizeof gossipbuf, "null");
        else {
            int64_t gossip_age = member_last_gossip_age_ms(mem, now);
            if (gossip_age < 0)
                snprintf(gossipbuf, sizeof gossipbuf, "null");
            else
                snprintf(gossipbuf, sizeof gossipbuf, "%lld",
                         (long long)gossip_age);
        }
        /* "source" (0.28.0) is where this node got the peer from —
         * "seed", "peer-file", "discovered" or "self" — the same
         * provenance PEERS reports, so a peer-file peer is
         * distinguishable from a discovered one in JSON too.
         * "quiet" (0.62.0) is true when the peer is ALIVE and its
         * last-contact age is above --quiet-peer-ms — the peer
         * has gone quiet but the suspicion has not fired yet —
         * false when the warning is disabled, the peer was never
         * heard from, or it is SUSPECT or DEAD. Self is always
         * false: self's last_seen is startup time, so its age
         * would be the node's uptime, not a contact age.
         * "probes_sent" / "probes_answered" (0.66.0) are how many
         * direct probes this node sent to the peer and how many
         * were answered — the probe success rate — always numbers,
         * never null: 0 sent for self (it never probes itself)
         * and for a peer never probed, and a peer probed but
         * never answered shows sent climbing with answered 0,
         * which is the interesting case, not a missing value.
         * Answered always equals the number of RTT samples.
         * "low_probe_rate" (0.68.0) is true when the peer is
         * ALIVE and its recent probe success rate is below
         * --low-probe-rate-frac — the peer is still alive, it
         * has just started answering too few of its probes —
         * false when the warning is disabled, when fewer than
         * PULSE_PROBE_WINDOW_MIN probes are in the window, or
         * the peer is SUSPECT or DEAD. Self is always false: it
         * never probes itself, so it has no window to judge.
         * "probe_rate" (0.68.0) is the rate itself — answered /
         * sent over the last PULSE_PROBE_WINDOW direct probes,
         * two decimals — null until the first probe to the peer
         * goes out, and always null for self: an absent value,
         * never a fabricated zero. A DEAD member keeps its last
         * window rate until GC, like its RTT and probe counts.
         * "probe_rate_history" (0.71.0) is the last 16 sampled
         * windowed rates as [[age_ms, rate], ...] pairs, oldest
         * first — the same shape as "phi_history" — sampled
         * once per probe cycle, null for self, "[]" until the
         * first sample lands, and frozen for a DEAD member
         * until GC, so a JSON consumer can see the rate fall
         * over time instead of only its live value.
         * "flap_count" / "flaps_10m" (0.75.0) are how many
         * completed ALIVE -> SUSPECT -> ALIVE / DEAD cycles
         * this peer has had in total and in the last 10
         * minutes — always numbers, never null, 0 for self
         * and for a peer that never flapped, and a DEAD member
         * keeps its count until GC. */
        char ratebuf[32];
        double rate = member_probe_rate(mem);
        if (rate < 0)
            snprintf(ratebuf, sizeof ratebuf, "null");
        else
            snprintf(ratebuf, sizeof ratebuf, "%.2f", rate);
        /* Probe-rate history (0.71.0): the last 16 sampled
         * windowed probe success rates as [[age_ms, rate], ...]
         * pairs, oldest first — the same shape as phi_history,
         * so a JSON consumer can see a peer's rate fall over
         * time instead of only its live probe_rate. Null for
         * self (it never probes itself, so it has no window to
         * sample); "[]" for a peer no probe cycle has sampled
         * yet; a DEAD member keeps its frozen history until
         * GC, like its phi history. The samples are taken by
         * the prober thread, never by a control-plane read:
         * polling JSON must not move the history it is
         * reading. */
        char ratehistbuf[512];
        if (strcmp(mem->id, hooks->self_id) == 0)
            snprintf(ratehistbuf, sizeof ratehistbuf, "null");
        else if (member_probe_rate_history_json(mem, hooks->start_ms,
                                                ratehistbuf,
                                                sizeof ratehistbuf) < 0)
            snprintf(ratehistbuf, sizeof ratehistbuf, "[]");
        /* Raw probe-rate histogram buckets (1.30.0): six counts
         * over the sampled window (<=0.5, (0.5,0.75], (0.75,0.9],
         * (0.9,0.95], (0.95,1], >1), summing to the
         * probe_rate_history length -- the raw form of the
         * PROMETHEUS cumulative histogram. Null for self, and
         * null (not all zeros) before the first sample lands,
         * like phi_hist_buckets. */
        char ratebucketsbuf[128];
        {
            int64_t raw[PULSE_PROBE_RATE_HIST_BUCKETS];
            if (strcmp(mem->id, hooks->self_id) == 0 ||
                member_probe_rate_history_buckets(mem, raw) == 0)
                snprintf(ratebucketsbuf, sizeof ratebucketsbuf, "null");
            else
                snprintf(ratebucketsbuf, sizeof ratebucketsbuf,
                         "[%lld,%lld,%lld,%lld,%lld,%lld]",
                         (long long)raw[0], (long long)raw[1],
                         (long long)raw[2], (long long)raw[3],
                         (long long)raw[4], (long long)raw[5]);
        }
        /* Flap counter (0.75.0): "flap_count" is how many
         * completed ALIVE -> SUSPECT -> ALIVE / DEAD cycles
         * this peer has had — a peer that keeps flapping is
         * visible as a count instead of only in the log — and
         * "flaps_10m" is how many of those completed in the
         * last 10 minutes, so a consumer can tell a peer
         * flapping right now from one that flapped an hour ago.
         * Both are always numbers, never null: 0 for self (it
         * never suspects itself) and for a peer that never
         * flapped. A DEAD member keeps its count until GC, like
         * its probe counts, so the flaps that killed it stay
         * visible after it is gone. "flap_rate" (0.76.0) is
         * true when the peer is ALIVE and its recent flap count
         * reaches --flap-rate-threshold — the peer is flapping
         * too fast right now — false when the warning is
         * disabled, when the peer is below the threshold, or
         * when the peer is SUSPECT or DEAD. Self is always
         * false: it never suspects itself, so it has no flaps
         * to judge. */
        /* Gossip traffic counters (0.80.0): how many messages of
         * each kind this node sent to the peer and received from
         * it, as a "traffic" object with "sent" and "recv" maps
         * keyed by kind — ping, ack, ping_req, join, gossip,
         * sync — always present, always numbers, never null: 0
         * for a peer never exchanged with, and a DEAD member
         * keeps its counts until GC, like its probe counts. Self
         * never probes or gossips with itself, so its ping, ack,
         * ping_req and gossip are 0 — but it can carry join and
         * sync when it lists itself as a seed, since the startup
         * JOIN goes to every seed including itself and the JOIN
         * handler answers with a SYNC. All six kinds ride on
         * every member, even when a kind is 0, so a consumer can
         * read a kind without checking for its presence first. */
        char trafficbuf[512];
        {
            size_t tused = 0;
            int tw = snprintf(trafficbuf, sizeof trafficbuf,
                              "{\"sent\":{");
            if (tw < 0) tw = 0;
            tused = (size_t)tw;
            for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
                tw = snprintf(trafficbuf + tused,
                             sizeof trafficbuf - tused, "%s\"%s\":%lld",
                             k == 0 ? "" : ",",
                             pulse_traffic_kind_name(k),
                             (long long)mem->traffic_sent[k]);
                if (tw < 0 || (size_t)tw >= sizeof trafficbuf - tused)
                    break;
                tused += (size_t)tw;
            }
            tw = snprintf(trafficbuf + tused,
                          sizeof trafficbuf - tused, "},\"recv\":{");
            if (tw >= 0 && (size_t)tw < sizeof trafficbuf - tused)
                tused += (size_t)tw;
            for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
                tw = snprintf(trafficbuf + tused,
                             sizeof trafficbuf - tused, "%s\"%s\":%lld",
                             k == 0 ? "" : ",",
                             pulse_traffic_kind_name(k),
                             (long long)mem->traffic_recv[k]);
                if (tw < 0 || (size_t)tw >= sizeof trafficbuf - tused)
                    break;
                tused += (size_t)tw;
            }
            tw = snprintf(trafficbuf + tused,
                          sizeof trafficbuf - tused, "}}");
            if (tw < 0 || (size_t)tw >= sizeof trafficbuf - tused)
                snprintf(trafficbuf, sizeof trafficbuf, "{}");
        }
        /* Per-member detection latency (0.81.0): how long
         * detection took for this peer — "detect_ms" is the last
         * locally measured last-direct-contact -> SUSPECT
         * latency, "detect_mean_ms" / "detect_max_ms" the mean /
         * worst over "detect_samples" suspicions this node raised
         * itself, and "suspect_dead_ms" / "suspect_dead_mean_ms"
         * / "suspect_dead_max_ms" / "suspect_dead_samples" the
         * same for the SUSPECT -> DEAD duration the local sweep
         * measured — the per-member split of the global
         * detect_latency_ms / suspect_to_dead_ms, so a consumer
         * can see which peer is slow to detect instead of only
         * the node-wide mean. The last / mean / max are null
         * until the first sample lands, like "rtt_ms" /
         * "rtt_mean_ms" / "rtt_max_ms"; the sample counts are
         * always numbers, never null: 0 for self (it never
         * suspects itself) and for a peer never suspected or
         * never declared DEAD by the sweep. A peer never heard
         * from before it was suspected has no detect sample —
         * it has no heartbeat gap to measure, never a fabricated
         * value — but it can still carry a suspect-dead sample,
         * since the sweep measures from when this node marked
         * it SUSPECT. A DEAD member keeps its values until GC,
         * like its RTT and probe counts. */
        char detectbuf[32], detectmeanbuf[32], detectmaxbuf[32];
        char detecthistbuf[128];
        if (mem->detect_samples == 0) {
            snprintf(detectbuf, sizeof detectbuf, "null");
            snprintf(detectmeanbuf, sizeof detectmeanbuf, "null");
            snprintf(detectmaxbuf, sizeof detectmaxbuf, "null");
            snprintf(detecthistbuf, sizeof detecthistbuf, "null");
        } else {
            snprintf(detectbuf, sizeof detectbuf, "%lld",
                     (long long)mem->detect_last_ms);
            snprintf(detectmeanbuf, sizeof detectmeanbuf, "%lld",
                     (long long)member_detect_mean_ms(mem));
            snprintf(detectmaxbuf, sizeof detectmaxbuf, "%lld",
                     (long long)mem->detect_max_ms);
            snprintf(detecthistbuf, sizeof detecthistbuf,
                     "[%lld,%lld,%lld,%lld,%lld]",
                     (long long)mem->detect_hist[0],
                     (long long)mem->detect_hist[1],
                     (long long)mem->detect_hist[2],
                     (long long)mem->detect_hist[3],
                     (long long)mem->detect_hist[4]);
        }
        char sdeadbuf[32], sdeadmeanbuf[32], sdeadmaxbuf[32];
        char sdeadhistbuf[128];
        if (mem->suspect_dead_samples == 0) {
            snprintf(sdeadbuf, sizeof sdeadbuf, "null");
            snprintf(sdeadmeanbuf, sizeof sdeadmeanbuf, "null");
            snprintf(sdeadmaxbuf, sizeof sdeadmaxbuf, "null");
            snprintf(sdeadhistbuf, sizeof sdeadhistbuf, "null");
        } else {
            snprintf(sdeadbuf, sizeof sdeadbuf, "%lld",
                     (long long)mem->suspect_dead_last_ms);
            snprintf(sdeadmeanbuf, sizeof sdeadmeanbuf, "%lld",
                     (long long)member_suspect_dead_mean_ms(mem));
            snprintf(sdeadmaxbuf, sizeof sdeadmaxbuf, "%lld",
                     (long long)mem->suspect_dead_max_ms);
            snprintf(sdeadhistbuf, sizeof sdeadhistbuf,
                     "[%lld,%lld,%lld,%lld,%lld]",
                     (long long)mem->suspect_dead_hist[0],
                     (long long)mem->suspect_dead_hist[1],
                     (long long)mem->suspect_dead_hist[2],
                     (long long)mem->suspect_dead_hist[3],
                     (long long)mem->suspect_dead_hist[4]);
        }
        /* Per-member refute latency (1.27.0): nulls until sampled,
         * samples always a number, hist raw buckets or null. */
        char refbuf[32], refmeanbuf[32], refmaxbuf[32], refhistbuf[128];
        if (mem->refute_samples == 0) {
            snprintf(refbuf, sizeof refbuf, "null");
            snprintf(refmeanbuf, sizeof refmeanbuf, "null");
            snprintf(refmaxbuf, sizeof refmaxbuf, "null");
            snprintf(refhistbuf, sizeof refhistbuf, "null");
        } else {
            snprintf(refbuf, sizeof refbuf, "%lld",
                     (long long)mem->refute_last_ms);
            snprintf(refmeanbuf, sizeof refmeanbuf, "%lld",
                     (long long)member_refute_mean_ms(mem));
            snprintf(refmaxbuf, sizeof refmaxbuf, "%lld",
                     (long long)mem->refute_max_ms);
            snprintf(refhistbuf, sizeof refhistbuf,
                     "[%lld,%lld,%lld,%lld,%lld]",
                     (long long)mem->refute_hist[0],
                     (long long)mem->refute_hist[1],
                     (long long)mem->refute_hist[2],
                     (long long)mem->refute_hist[3],
                     (long long)mem->refute_hist[4]);
        }
        /* Effective phi threshold (1.1.0): the threshold this peer
         * is actually judged against when --phi-adaptive is on —
         * the configured floor, or the peer's healthy envelope
         * plus the adaptive margin, whichever is higher. Null
         * when the node does not adapt, and for self (which has
         * no phi and is never suspected): a consumer that wants
         * the flat threshold reads the top-level "phi_threshold"
         * instead. A peer with no heartbeat history yet carries
         * the floor, not a fabricated zero — its envelope is
         * empty, so the floor is the threshold that would fire. */
        char effthreshbuf[32];
        if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
            phi_on && strcmp(mem->id, hooks->self_id) != 0) {
            snprintf(effthreshbuf, sizeof effthreshbuf, "%.2f",
                     phi_adaptive_threshold(
                         phi_threshold_or_default(hooks),
                         mem->phi.healthy_max));
        } else {
            snprintf(effthreshbuf, sizeof effthreshbuf, "null");
        }
        /* Effective-threshold history (1.78.0): the last 16
         * sampled adaptive bars as [[age_ms, bar], ...] pairs,
         * oldest first — the same shape as "phi_history", so a
         * JSON consumer can see a peer's bar climb as its
         * envelope is learned and decay back toward the floor
         * instead of only its live phi_threshold_effective.
         * Same gate as the live bar: null when the node does
         * not adapt (or phi mode is off) and for self; "[]"
         * for a peer no probe cycle has sampled yet; sampled
         * while ALIVE only, so a SUSPECT/DEAD member keeps
         * the frozen history of the bar it was last judged
         * against while alive until GC. The samples are taken
         * by the prober thread, never by a control-plane read:
         * polling JSON must not move the history it is
         * reading. */
        char effhistbuf[512];
        if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
            phi_on && strcmp(mem->id, hooks->self_id) != 0) {
            if (member_phi_threshold_effective_history_json(
                    mem, hooks->start_ms, effhistbuf,
                    sizeof effhistbuf) < 0)
                snprintf(effhistbuf, sizeof effhistbuf, "[]");
        } else {
            snprintf(effhistbuf, sizeof effhistbuf, "null");
        }
        /* Envelope-headroom history (1.82.0): the last 16
         * sampled headrooms (bar minus healthy envelope)
         * as [[age_ms, headroom], ...] pairs, oldest first,
         * sampled beside the bar at the same instant each
         * cycle — so a JSON consumer can pair each sampled
         * bar with the spare it was judged with, which the
         * bar list alone cannot show (the envelope rides
         * on no surface). Same gate as the bar history:
         * null when not adapting (or phi mode is off) and
         * for self; "[]" before the first sample; frozen
         * for SUSPECT/DEAD until GC. */
        char headhistbuf[512];
        if (hooks->phi_adaptive && hooks->phi_adaptive(hooks->ctx) &&
            phi_on && strcmp(mem->id, hooks->self_id) != 0) {
            if (member_phi_envelope_headroom_history_json(
                    mem, hooks->start_ms, headhistbuf,
                    sizeof headhistbuf) < 0)
                snprintf(headhistbuf, sizeof headhistbuf, "[]");
        } else {
            snprintf(headhistbuf, sizeof headhistbuf, "null");
        }
        /* Time at margin (1.86.0): how many of the sampled
         * headrooms sit at the 2.0 adaptive margin, and
         * their share of the sampled window (four decimals,
         * exact for a 16-sample ring), beside the history
         * list so a JSON consumer need not count the pairs
         * client-side. Same adaptive gate; null when not
         * adapting, for self, and before the first sample
         * (no window, so no share -- never a fabricated
         * zero); frozen for SUSPECT/DEAD until GC with the
         * ring it summarises. */
        char marginbuf[32], marginsbuf[32];
        {
            int margin_samples = 0, margin_count = 0;
            double margin_share = 0.0;
            if (hooks->phi_adaptive &&
                hooks->phi_adaptive(hooks->ctx) && phi_on &&
                strcmp(mem->id, hooks->self_id) != 0)
                member_phi_envelope_headroom_time_at_margin(
                    mem, &margin_samples, &margin_count,
                    &margin_share);
            if (margin_count > 0) {
                snprintf(marginbuf, sizeof marginbuf, "%d",
                         margin_samples);
                snprintf(marginsbuf, sizeof marginsbuf, "%.4f",
                         margin_share);
            } else {
                snprintf(marginbuf, sizeof marginbuf, "null");
                snprintf(marginsbuf, sizeof marginsbuf, "null");
            }
        }
        /* Per-member seed-rejoin fields in JSON (1.55.0,
         * countdown 1.58.0): the six values WATCH SNAPSHOT
         * carries trailing for a re-joined seed (count,
         * failure streak, scheduled wait, last attempt,
         * its live age, next due) plus the live countdown
         * to that due time ride
         * on the member object itself, after
         * "phi_envelope_headroom_margin_share", so a JSON consumer
         * reads a seed's retry state beside its state/RTT
         * without joining the metrics object's per-seed
         * maps by id. Same re-joined-seed gate, JSON style:
         * all seven are null for self, a non-seed, and a
         * seed never re-joined -- never a fabricated zero
         * -- while a healed seed keeps numbers for the
         * first six (streak, wait and due reset to 0,
         * timestamp kept, age ageing) and a null countdown,
         * since no retry is pending and 0 would claim one
         * is due now (the 1.57.0 exclusion rule); a pending
         * seed's countdown is due minus now, clamped to 0
         * past the deadline. A GC'd seed has no member
         * object, so it rides only in the per-seed maps,
         * which keep every re-joined seed. Future
         * timestamp clamps age 0. */
        char seedbuf[7][32];
        {
            const pulse_seed_rejoin_entry_t *e =
                metrics_seed_rejoin_entry(&m, mem->id);
            if (e && e->count > 0) {
                int64_t seed_now = wall_now_unix_ms();
                int64_t seed_age = seed_now -
                                   e->last_rejoin_unix_ms;
                if (seed_age < 0) seed_age = 0;
                snprintf(seedbuf[0], sizeof seedbuf[0], "%lld",
                         (long long)e->count);
                snprintf(seedbuf[1], sizeof seedbuf[1], "%lld",
                         (long long)e->failures);
                snprintf(seedbuf[2], sizeof seedbuf[2], "%lld",
                         (long long)e->next_delay_ms);
                snprintf(seedbuf[3], sizeof seedbuf[3], "%lld",
                         (long long)e->last_rejoin_unix_ms);
                snprintf(seedbuf[4], sizeof seedbuf[4], "%lld",
                         (long long)seed_age);
                snprintf(seedbuf[5], sizeof seedbuf[5], "%lld",
                         (long long)
                             metrics_seed_rejoin_next_due_ms(e));
                int64_t seed_until =
                    metrics_seed_rejoin_next_due_in_ms(e,
                                                       seed_now);
                if (seed_until >= 0)
                    snprintf(seedbuf[6], sizeof seedbuf[6],
                             "%lld", (long long)seed_until);
                else
                    snprintf(seedbuf[6], sizeof seedbuf[6],
                             "null");
            } else {
                for (int k = 0; k < 7; k++)
                    snprintf(seedbuf[k], sizeof seedbuf[k],
                             "null");
            }
        }
        w = snprintf(buf + used, sizeof buf - used,
                     "%s{\"id\":\"%s\",\"incarnation\":%u,\"state\":\"%s\","
                     "\"phi\":%s,\"phi_history\":%s,"
                     "\"phi_hist_buckets\":%s,\"meta\":%s,\"rtt_ms\":%s,"
                     "\"rtt_mean_ms\":%s,\"rtt_max_ms\":%s,\"rtt_hist\":%s,\"slow\":%s,\"quiet\":%s,"
                     "\"gossip_stall\":%s,"
                     "\"suspect_ms\":%s,"
                     "\"last_seen_ms\":%s,\"last_gossip_ms\":%s,"
                     "\"source\":\"%s\",\"probes_sent\":%lld,"
                     "\"probes_answered\":%lld,"
                     "\"indirect_requested\":%lld,\"indirect_answered\":%lld,"
                     "\"indirect_unanswered\":%lld,\"indirect_relayless\":%lld,"
                     "\"relay_forwarded\":%lld,\"relay_expired\":%lld,"
                     "\"relay_dropped\":%lld,"
                     "\"low_probe_rate\":%s,"
                     "\"probe_rate\":%s,\"probe_rate_history\":%s,"
                     "\"probe_rate_hist_buckets\":%s,"
                     "\"flap_count\":%lld,\"flaps_10m\":%d,"
                     "\"flap_rate\":%s,\"traffic\":%s,"
                     "\"detect_ms\":%s,\"detect_mean_ms\":%s,"
                     "\"detect_max_ms\":%s,\"detect_samples\":%lld,"
                     "\"detect_hist\":%s,"
                     "\"suspect_dead_ms\":%s,\"suspect_dead_mean_ms\":%s,"
                     "\"suspect_dead_max_ms\":%s,"
                     "\"suspect_dead_samples\":%lld,"
                     "\"suspect_dead_hist\":%s,"
                     "\"refute_ms\":%s,\"refute_mean_ms\":%s,"
                     "\"refute_max_ms\":%s,\"refute_samples\":%lld,"
                     "\"refute_hist\":%s,\"phi_threshold_effective\":%s,"
                     "\"phi_threshold_effective_history\":%s,"
                     "\"phi_envelope_headroom_history\":%s,"
                     "\"phi_envelope_headroom_margin_samples\":%s,"
                     "\"phi_envelope_headroom_margin_share\":%s,"
                     "\"seed_rejoins\":%s,"
                     "\"seed_rejoin_failures\":%s,"
                     "\"seed_rejoin_backoff_ms\":%s,"
                     "\"seed_last_rejoin_ms\":%s,"
                     "\"seed_last_rejoin_age_ms\":%s,"
                     "\"seed_rejoin_next_due_ms\":%s,"
                     "\"seed_rejoin_next_due_in_ms\":%s}",
                     i == 0 ? "" : ",", mem->id, mem->incarnation,
                     member_state_name(mem->state), phibuf, histbuf, phibucketsbuf,
                     metajson,
                     rttbuf, rttmeanbuf, rttmaxbuf, rtthistbuf,
                     member_is_slow(mem, hooks->slow_rtt_threshold_ms)
                         ? "true"
                         : "false",
                     (strcmp(mem->id, hooks->self_id) != 0 &&
                      member_is_quiet(mem, hooks->quiet_threshold_ms,
                                      now))
                         ? "true"
                         : "false",
                     (strcmp(mem->id, hooks->self_id) != 0 &&
                      member_is_gossip_stall(mem,
                                             hooks->gossip_stall_threshold_ms,
                                             now))
                         ? "true"
                         : "false",
                     suspectbuf, seenbuf, gossipbuf,
                     peer_source_str(hooks, mem->id),
                     (long long)mem->probes_sent,
                     (long long)mem->probes_answered,
                     (long long)mem->indirect_requested,
                     (long long)mem->indirect_answered,
                     (long long)mem->indirect_unanswered,
                     (long long)mem->indirect_relayless,
                     (long long)mem->relay_forwarded,
                     (long long)mem->relay_expired,
                     (long long)mem->relay_dropped,
                     (strcmp(mem->id, hooks->self_id) != 0 &&
                      member_is_low_probe_rate(mem,
                                               hooks->low_probe_rate_frac))
                         ? "true"
                         : "false",
                     ratebuf, ratehistbuf, ratebucketsbuf,
                     (long long)mem->flap_count,
                     member_flaps_recent(mem, now),
                     (strcmp(mem->id, hooks->self_id) != 0 &&
                      member_is_flap_rate(mem,
                                          hooks->flap_rate_threshold,
                                          now))
                         ? "true"
                         : "false",
                     trafficbuf,
                     detectbuf, detectmeanbuf, detectmaxbuf,
                     (long long)mem->detect_samples, detecthistbuf,
                     sdeadbuf, sdeadmeanbuf, sdeadmaxbuf,
                     (long long)mem->suspect_dead_samples, sdeadhistbuf,
                     refbuf, refmeanbuf, refmaxbuf,
                     (long long)mem->refute_samples, refhistbuf,
                     effthreshbuf, effhistbuf, headhistbuf,
                     marginbuf, marginsbuf,
                     seedbuf[0], seedbuf[1], seedbuf[2], seedbuf[3],
                     seedbuf[4], seedbuf[5], seedbuf[6]);
        if (w < 0 || (size_t)w >= sizeof buf - used) return;
        used += (size_t)w;
    }
    /* Peer-file state (0.28.0): the same state METRICS reports, as
     * a JSON object, or null when the node runs without --peer-file.
     * The path is escaped: unlike member ids it is user-supplied
     * and may contain a quote or a backslash. */
    pulse_peer_file_state_t pf;
    peer_file_state_or_none(hooks, &pf);
    /* 1 KB holds the object for any realistic path: the fixed fields
     * are ~110 bytes, so the escaped path is capped at 700 (a longer
     * path is shortened, never cut mid-escape — json_escape only
     * copies whole escape sequences). */
    char pfjson[1024];
    if (!pf.have_file) {
        snprintf(pfjson, sizeof pfjson, "null");
    } else {
        char escpath[700];
        json_escape(pf.path, escpath, sizeof escpath);
        snprintf(pfjson, sizeof pfjson,
                 "{\"path\":\"%s\",\"last_reload\":%lld,"
                 "\"last_mtime\":%lld,\"peers\":%d,\"added\":%d,"
                 "\"dropped\":%d,\"kept\":%d,\"bad\":%d}",
                 escpath, (long long)pf.last_reload_unix,
                 (long long)pf.last_mtime_unix, pf.peers, pf.added,
                 pf.dropped, pf.kept, pf.bad);
    }
    char dmean[16], smean[16], rmean[16], pmean[16], dhist[64],
        sdhist[64], rfhist[64], prhist[64];
    if (m.detect_samples > 0)
        snprintf(dmean, sizeof dmean, "%lld",
                 (long long)(m.detect_sum_ms / m.detect_samples));
    else
        snprintf(dmean, sizeof dmean, "null");
    if (m.suspect_dead_samples > 0)
        snprintf(smean, sizeof smean, "%lld",
                 (long long)(m.suspect_dead_sum_ms / m.suspect_dead_samples));
    else
        snprintf(smean, sizeof smean, "null");
    if (m.refute_samples > 0)
        snprintf(rmean, sizeof rmean, "%lld",
                 (long long)(m.refute_sum_ms / m.refute_samples));
    else
        snprintf(rmean, sizeof rmean, "null");
    /* Probe-RTT histogram (0.48.0): the same mean/max/samples/hist
     * shape as detect_latency_ms, over answered direct probes —
     * mean is null with no samples yet, like the other latency
     * groups. */
    if (m.rtt_samples > 0)
        snprintf(pmean, sizeof pmean, "%lld",
                 (long long)(m.rtt_sum_ms / m.rtt_samples));
    else
        snprintf(pmean, sizeof pmean, "null");
    metrics_detect_hist_json(&m, dhist, sizeof dhist);
    metrics_suspect_dead_hist_json(&m, sdhist, sizeof sdhist);
    metrics_refute_hist_json(&m, rfhist, sizeof rfhist);
    metrics_rtt_hist_json(&m, prhist, sizeof prhist);
    /* Cluster flap-count histogram (1.37.0): the per-member
     * "flap_count" values as one distribution in the metrics
     * object -- raw six-bucket counts (<=0, (0,1], (1,3],
     * (3,5], (5,10], >10) summing to "members", every
     * non-self member counted (never-flapped at 0, SUSPECT/
     * DEAD keep their count until GC; self excluded). Always
     * present, all zeros with 0 members when the table holds
     * only self; a snapshot of the lifetime counts, not the
     * recent flaps_10m window. Same raw counts METRICS
     * reports as FLAPHIST and PROMETHEUS as cumulative
     * pulse_flap_count. */
    int64_t fc_raw[PULSE_FLAP_COUNT_HIST_BUCKETS];
    int fc_members = member_flap_count_hist(&t, hooks->self_id,
                                            fc_raw, NULL);
    char fchist[96];
    snprintf(fchist, sizeof fchist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)fc_raw[0], (long long)fc_raw[1],
             (long long)fc_raw[2], (long long)fc_raw[3],
             (long long)fc_raw[4], (long long)fc_raw[5]);
    /* Cluster flaps-10m histogram (1.38.0): the per-member
     * "flaps_10m" values as one distribution in the metrics
     * object -- raw six-bucket counts (<=0, (0,1], (1,3],
     * (3,5], (5,10], >10, same bounds as flap_count above)
     * summing to "members", every non-self member counted
     * (quiet at 0, flaps aged out of the window back at 0;
     * SUSPECT/DEAD keep their recent count until GC or the
     * window slides past; self excluded). Always present,
     * all zeros with 0 members when the table holds only
     * self; a snapshot of the recent window at now, not the
     * lifetime counts. Same raw counts METRICS reports as
     * FLAPS10MHIST and PROMETHEUS as cumulative
     * pulse_flaps_10m. */
    int64_t f10_raw[PULSE_FLAPS_10M_HIST_BUCKETS];
    int f10_members = member_flaps_10m_hist(&t, hooks->self_id,
                                            now, f10_raw, NULL);
    char f10hist[96];
    snprintf(f10hist, sizeof f10hist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)f10_raw[0], (long long)f10_raw[1],
             (long long)f10_raw[2], (long long)f10_raw[3],
             (long long)f10_raw[4], (long long)f10_raw[5]);
    /* Cluster traffic-totals histograms (1.39.0): the
     * per-member lifetime sent / received traffic totals as
     * two distributions in the metrics object -- raw
     * six-bucket counts (<=0, (0,10], (10,100], (100,1000],
     * (1000,10000], >10000, one decade scale for both
     * directions) each summing to "members", every non-self
     * member counted (never exchanged at 0, so a peer probed
     * but never heard from sits at <=0 received while its
     * sent total climbs; SUSPECT/DEAD keep their totals
     * until GC; self excluded). Always present, all zeros
     * with 0 members when the table holds only self; a
     * snapshot of the lifetime totals. Same raw counts
     * METRICS reports as TRAFFICSENTHIST / TRAFFICRECVHIST
     * and PROMETHEUS as cumulative pulse_traffic_sent /
     * pulse_traffic_recv. */
    int64_t ts_raw[PULSE_TRAFFIC_HIST_BUCKETS];
    int64_t tr_raw[PULSE_TRAFFIC_HIST_BUCKETS];
    int traffic_members = member_traffic_hist(&t, hooks->self_id,
                                              ts_raw, tr_raw,
                                              NULL, NULL);
    char tshist[96], trhist[96];
    snprintf(tshist, sizeof tshist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)ts_raw[0], (long long)ts_raw[1],
             (long long)ts_raw[2], (long long)ts_raw[3],
             (long long)ts_raw[4], (long long)ts_raw[5]);
    snprintf(trhist, sizeof trhist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)tr_raw[0], (long long)tr_raw[1],
             (long long)tr_raw[2], (long long)tr_raw[3],
             (long long)tr_raw[4], (long long)tr_raw[5]);
    /* Cluster probe-counts histograms (1.40.0): the
     * per-member lifetime direct-probe counts sent / answered
     * as two distributions in the metrics object -- raw
     * six-bucket counts (<=0, (0,10], (10,100], (100,1000],
     * (1000,10000], >10000, one decade scale for both
     * directions, same bounds as the traffic totals) each
     * summing to "members", every non-self member counted
     * (never probed at 0, so a peer probed but never
     * answering sits at <=0 answered while its sent count
     * climbs; SUSPECT/DEAD keep their counts until GC; self
     * excluded). Always present, all zeros with 0 members
     * when the table holds only self; a snapshot of the
     * lifetime counts. Same raw counts METRICS reports as
     * PROBESSENTHIST / PROBESANSWEREDHIST and PROMETHEUS as
     * cumulative pulse_probes_sent / pulse_probes_answered. */
    int64_t ps_raw[PULSE_PROBE_COUNT_HIST_BUCKETS];
    int64_t pa_raw[PULSE_PROBE_COUNT_HIST_BUCKETS];
    int probe_members = member_probe_count_hist(&t, hooks->self_id,
                                                ps_raw, pa_raw,
                                                NULL, NULL);
    char pshist[96], pahist[96];
    snprintf(pshist, sizeof pshist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)ps_raw[0], (long long)ps_raw[1],
             (long long)ps_raw[2], (long long)ps_raw[3],
             (long long)ps_raw[4], (long long)ps_raw[5]);
    snprintf(pahist, sizeof pahist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)pa_raw[0], (long long)pa_raw[1],
             (long long)pa_raw[2], (long long)pa_raw[3],
             (long long)pa_raw[4], (long long)pa_raw[5]);
    /* Cluster indirect-probe-counts histograms (1.41.0): the
     * per-member lifetime indirect-probe counts requested /
     * answered / unanswered / relayless as four distributions
     * in the metrics object -- raw six-bucket counts (<=0,
     * (0,10], (10,100], (100,1000], (1000,10000], >10000,
     * one decade scale for all four, same bounds as the
     * probe counts) each summing to "members", every
     * non-self member counted (never escalated about at 0,
     * so a peer escalated about but never answering sits at
     * <=0 answered while its requested count climbs, and a
     * relay-less-only peer climbs relayless alone; SUSPECT/
     * DEAD keep their counts until GC; self excluded). The
     * keys carry a _hist suffix because the plain
     * indirect_* keys above are the global scalar totals.
     * Always present, all zeros with 0 members when the
     * table holds only self; a snapshot of the lifetime
     * counts. Same raw counts METRICS reports as
     * INDIRECT*HIST and PROMETHEUS as cumulative
     * pulse_indirect_requested / _answered / _unanswered /
     * _relayless. */
    int64_t ind_raw[PULSE_INDIRECT_COUNT_HIST_KINDS]
                   [PULSE_INDIRECT_COUNT_HIST_BUCKETS];
    int indirect_members = member_indirect_count_hist(
        &t, hooks->self_id, ind_raw, NULL);
    char indhist[PULSE_INDIRECT_COUNT_HIST_KINDS][96];
    for (int k = 0; k < PULSE_INDIRECT_COUNT_HIST_KINDS; k++)
        snprintf(indhist[k], sizeof indhist[k],
                 "%lld,%lld,%lld,%lld,%lld,%lld",
                 (long long)ind_raw[k][0], (long long)ind_raw[k][1],
                 (long long)ind_raw[k][2], (long long)ind_raw[k][3],
                 (long long)ind_raw[k][4], (long long)ind_raw[k][5]);
    /* Cluster relay-counts histograms (1.42.0): the
     * per-member lifetime relay counts forwarded / expired /
     * dropped as three distributions in the metrics object
     * -- raw six-bucket counts (<=0, (0,10], (10,100],
     * (100,1000], (1000,10000], >10000, one decade scale
     * for all three, same bounds as the indirect counts)
     * each summing to "members", every non-self member
     * counted (never relayed about at 0, so a peer climbing
     * dropped while at <=0 forwarded is shedding relay
     * load, and one climbing expired alone never answers
     * its relayed probes; SUSPECT/DEAD keep their counts
     * until GC; self excluded). The keys carry a _hist
     * suffix to match the indirect_*_hist keys above and
     * stay apart from the per-member relay_* fields. Always
     * present, all zeros with 0 members when the table
     * holds only self; a snapshot of the lifetime counts.
     * Same raw counts METRICS reports as RELAY*HIST and
     * PROMETHEUS as cumulative pulse_relay_forwarded /
     * _expired / _dropped. */
    int64_t rel_raw[PULSE_RELAY_COUNT_HIST_KINDS]
                   [PULSE_RELAY_COUNT_HIST_BUCKETS];
    int relay_members = member_relay_count_hist(
        &t, hooks->self_id, rel_raw, NULL);
    char relhist[PULSE_RELAY_COUNT_HIST_KINDS][96];
    for (int k = 0; k < PULSE_RELAY_COUNT_HIST_KINDS; k++)
        snprintf(relhist[k], sizeof relhist[k],
                 "%lld,%lld,%lld,%lld,%lld,%lld",
                 (long long)rel_raw[k][0], (long long)rel_raw[k][1],
                 (long long)rel_raw[k][2], (long long)rel_raw[k][3],
                 (long long)rel_raw[k][4], (long long)rel_raw[k][5]);
    /* Cluster seed-rejoin-count histogram (1.43.0): the
     * per-member lifetime seed-rejoin counts as one
     * distribution in the metrics object -- raw six-bucket
     * counts (<=0, (0,10], (10,100], (100,1000],
     * (1000,10000], >10000, same bounds as the relay counts)
     * summing to "members", every non-self member counted
     * (never re-joined or not a seed at 0, so a seed
     * climbing right alone is the one that keeps going down;
     * SUSPECT/DEAD keep their counts until GC; self
     * excluded; a re-joined seed GC'd or not yet joined
     * contributes no sample, so the summed counts can sit
     * below the seed_rejoins total). The key carries a _hist
     * suffix because the plain seed_rejoins key is the
     * global scalar. Always present, all zeros with 0
     * members when the table holds only self; a snapshot of
     * the lifetime counts. Same raw counts METRICS reports
     * as SEEDREJOINHIST and PROMETHEUS as cumulative
     * pulse_seed_rejoins. */
    int64_t sr_raw[PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS];
    int seed_rejoin_members = metrics_seed_rejoin_count_hist(
        &m, &t, hooks->self_id, sr_raw, NULL);
    char srhist[96];
    snprintf(srhist, sizeof srhist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)sr_raw[0], (long long)sr_raw[1],
             (long long)sr_raw[2], (long long)sr_raw[3],
             (long long)sr_raw[4], (long long)sr_raw[5]);
    /* Cluster seed-rejoin-backoff histogram (1.44.0): the
     * current per-member seed-rejoin backoff delays as one
     * distribution in the metrics object -- raw six-bucket
     * counts (<=0, (0,5000], (5000,10000], (10000,20000],
     * (20000,30000], >30000, the backoff schedule's own
     * 5/10/20/30 s steps) summing to "members", every
     * non-self member counted (never re-joined, not a seed,
     * or ALIVE again and reset at 0, so seeds climbing
     * right together are an outage ageing and one seed
     * alone at the cap is a seed that is gone; SUSPECT/DEAD
     * keep their delays until GC; self excluded; a seed
     * still backing off that was GC'd or has not joined yet
     * contributes no sample, so the summed delays can sit
     * below the per-seed breakdown's). The key carries a
     * _hist suffix because the plain seed_rejoin_backoff_ms
     * key is the per-seed object. Always present, all
     * zeros with 0 members when the table holds only self;
     * a snapshot of the current (jittered) delays. Same raw
     * counts METRICS reports as SEEDREJOINBACKOFFHIST and
     * PROMETHEUS as cumulative
     * pulse_seed_rejoin_backoff_ms_hist. */
    int64_t srb_raw[PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS];
    int seed_backoff_members = metrics_seed_rejoin_backoff_hist(
        &m, &t, hooks->self_id, srb_raw, NULL);
    char srbhist[96];
    snprintf(srbhist, sizeof srbhist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)srb_raw[0], (long long)srb_raw[1],
             (long long)srb_raw[2], (long long)srb_raw[3],
             (long long)srb_raw[4], (long long)srb_raw[5]);
    /* Cluster seed-rejoin-failures histogram (1.45.0): the
     * current per-member consecutive unanswered re-JOIN
     * counts as one distribution in the metrics object --
     * raw six-bucket counts (<=0, (0,1], (1,2], (2,3],
     * (3,10], >10, the backoff schedule's own stages in
     * attempts) summing to "members", every non-self
     * member counted (never re-joined, not a seed, or
     * ALIVE again and reset at 0, so seeds climbing right
     * together are an outage deepening and one seed alone
     * past 10 is a seed that is gone; SUSPECT/DEAD keep
     * their streaks until GC; self excluded; a seed
     * mid-streak that was GC'd or has not joined yet
     * contributes no sample, so the summed streaks can sit
     * below the per-seed entries'). The key carries a
     * _hist suffix matching the seed_rejoin_backoff_ms_hist
     * sibling, leaving the plain name for a per-seed
     * failures breakdown. Always present, all zeros with
     * 0 members when the table holds only self; a snapshot
     * of the current (exact, never jittered) streaks.
     * Same raw counts METRICS reports as
     * SEEDREJOINFAILURESHIST and PROMETHEUS as cumulative
     * pulse_seed_rejoin_failures_hist. */
    int64_t srf_raw[PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS];
    int seed_failures_members = metrics_seed_rejoin_failures_hist(
        &m, &t, hooks->self_id, srf_raw, NULL);
    char srfhist[96];
    snprintf(srfhist, sizeof srfhist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)srf_raw[0], (long long)srf_raw[1],
             (long long)srf_raw[2], (long long)srf_raw[3],
             (long long)srf_raw[4], (long long)srf_raw[5]);
    /* Cluster seed-last-rejoin-age histogram (1.50.0): the
     * current per-member ages of the most recent re-JOIN
     * as one distribution in the metrics object -- raw
     * six-bucket counts (<=5000, (5000,10000],
     * (10000,20000], (20000,30000], (30000,60000],
     * >60000, the backoff schedule's own steps plus a
     * minute) summing to "members", only re-joined seeds
     * still in the table counted (never re-joined or not
     * a seed has no last attempt and is excluded, never
     * at age 0; a recovered seed keeps ageing right, so
     * ages at <=5000 are retries firing now and one seed
     * past 60000 beside them recovered long ago;
     * SUSPECT/DEAD keep their ages until GC; self
     * excluded; a re-joined seed GC'd or not yet joined
     * contributes no sample, so the summed ages can sit
     * below the per-seed entries'). The key carries the
     * _age_ms_hist suffix because the plain
     * seed_last_rejoin_ms key is the per-seed object of
     * timestamps this ages. Always present, all zeros
     * with 0 members when no re-joined seed is in the
     * table; a snapshot of the current ages. Same raw
     * counts METRICS reports as SEEDLASTREJOINAGEHIST and
     * PROMETHEUS as cumulative
     * pulse_seed_last_rejoin_age_ms_hist. */
    int64_t sra_raw[PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS];
    int seed_age_members = metrics_seed_last_rejoin_age_hist(
        &m, &t, hooks->self_id, wall_now_unix_ms(), sra_raw,
        NULL);
    char srahist[96];
    snprintf(srahist, sizeof srahist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)sra_raw[0], (long long)sra_raw[1],
             (long long)sra_raw[2], (long long)sra_raw[3],
             (long long)sra_raw[4], (long long)sra_raw[5]);
    /* Cluster seed-rejoin next-due-in histogram (1.56.0):
     * the current per-member times until the next re-JOIN
     * fires as one distribution in the metrics object --
     * raw six-bucket counts (<=0, (0,5000], (5000,10000],
     * (10000,20000], (20000,30000], >30000, the backoff
     * histogram's own bounds) summing to "members", only
     * seeds still in the table with a retry pending
     * counted (never re-joined, not a seed, or recovered
     * and reset has no time-until-next and is excluded,
     * never at 0; a passed deadline clamps to 0;
     * SUSPECT/DEAD keep their remaining waits until GC;
     * self excluded; a seed awaiting a retry GC'd or not
     * yet joined contributes no sample, so the summed
     * waits can sit below the per-seed entries'). The key
     * carries the _in_ms_hist suffix because the plain
     * seed_rejoin_next_due_ms key is the per-seed object
     * of due times this counts down from. Always present,
     * all zeros with 0 members when no seed in the table
     * awaits a retry; a snapshot of the current remaining
     * waits. Same raw counts METRICS reports as
     * SEEDREJOINNEXTDUEINHIST and PROMETHEUS as cumulative
     * pulse_seed_rejoin_next_due_in_ms_hist. */
    int64_t srdi_raw[PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS];
    int seed_due_in_members =
        metrics_seed_rejoin_next_due_in_hist(
            &m, &t, hooks->self_id, wall_now_unix_ms(),
            srdi_raw, NULL);
    char srdihist[96];
    snprintf(srdihist, sizeof srdihist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)srdi_raw[0], (long long)srdi_raw[1],
             (long long)srdi_raw[2], (long long)srdi_raw[3],
             (long long)srdi_raw[4], (long long)srdi_raw[5]);
    /* Cluster RTT-mean histogram (1.36.0): the per-member
     * "rtt_mean_ms" values as one distribution in the metrics
     * object -- raw six-bucket counts (<=1, (1,5], (5,10],
     * (10,50], (50,100], >100 ms) summing to "members", the
     * non-self members that have answered a probe (SUSPECT/
     * DEAD keep their last mean until GC; self/never-answered
     * excluded). Always present, all zeros with 0 members
     * before any probe is answered; a snapshot of current
     * means, not the lifetime sample histogram. Same raw
     * counts METRICS reports as RTTMEANHIST and PROMETHEUS as
     * cumulative pulse_rtt_mean_ms. */
    int64_t rm_raw[PULSE_RTT_MEAN_HIST_BUCKETS];
    int rm_members = member_rtt_mean_hist(&t, hooks->self_id,
                                          rm_raw, NULL);
    char rmhist[96];
    snprintf(rmhist, sizeof rmhist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)rm_raw[0], (long long)rm_raw[1],
             (long long)rm_raw[2], (long long)rm_raw[3],
             (long long)rm_raw[4], (long long)rm_raw[5]);
    /* Cluster phi histogram (1.35.0): the per-member live "phi"
     * values as one distribution in the metrics object -- raw
     * six-bucket counts (<=0.5, (0.5,1], (1,2], (2,4], (4,8], >8,
     * same bounds as the per-member sampled-history histogram)
     * summing to "members", the non-self members with heartbeat
     * history (SUSPECT/DEAD phi keeps growing until GC; self/
     * never-heard excluded). Always present, all zeros with 0
     * members when phi mode is off or before any heartbeat
     * history; a snapshot of current phi, not the sampled
     * history and not a lifetime counter. Same raw counts
     * METRICS reports as CLUSTERPHIHIST and PROMETHEUS as
     * cumulative pulse_phi. */
    int64_t cphi_raw[PULSE_PHI_HIST_BUCKETS];
    int cphi_members = phi_on
        ? member_phi_hist(&t, hooks->self_id, now, cphi_raw, NULL)
        : (memset(cphi_raw, 0, sizeof cphi_raw), 0);
    char cphihist[96];
    snprintf(cphihist, sizeof cphihist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)cphi_raw[0], (long long)cphi_raw[1],
             (long long)cphi_raw[2], (long long)cphi_raw[3],
             (long long)cphi_raw[4], (long long)cphi_raw[5]);
    /* Cluster effective-threshold histogram (1.76.0): the
     * per-member "phi_threshold_effective" bars as one
     * distribution in the metrics object -- raw six-bucket
     * counts (<=2, (2,4], (4,6], (6,8], (8,10], >10; 8 the
     * default floor, (8,10] a lifted bar) summing to
     * "members", every non-self member (no heartbeat history
     * needed, the floor before any envelope is learned; DEAD
     * keeps its last bar until GC; self excluded). Always
     * present, all zeros with 0 members when not adapting,
     * like metrics.phi with phi mode off; a snapshot of
     * current bars, not a lifetime counter. Same raw counts
     * METRICS reports as PHITHRESHOLDEFFECTIVEHIST and
     * PROMETHEUS as cumulative pulse_phi_threshold_effective. */
    int64_t ceff_raw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
    int ceff_members = (phi_on && hooks->phi_adaptive &&
                        hooks->phi_adaptive(hooks->ctx))
        ? member_phi_threshold_effective_hist(
              &t, hooks->self_id, phi_threshold_or_default(hooks),
              ceff_raw, NULL)
        : (memset(ceff_raw, 0, sizeof ceff_raw), 0);
    char ceffhist[96];
    snprintf(ceffhist, sizeof ceffhist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)ceff_raw[0], (long long)ceff_raw[1],
             (long long)ceff_raw[2], (long long)ceff_raw[3],
             (long long)ceff_raw[4], (long long)ceff_raw[5]);
    /* Cluster envelope-headroom histogram (1.77.0): the
     * per-member headroom (effective bar minus healthy
     * envelope) as one distribution in the metrics object
     * -- raw six-bucket counts (<=2, (2,3], (3,4], (4,6],
     * (6,8], >8; <=2 the 2.0 margin itself) summing to
     * "members", every non-self member (no heartbeat
     * history needed, envelope 0 reading the floor; DEAD
     * keeps its last envelope until GC; self excluded).
     * Always present, all zeros with 0 members when not
     * adapting, like phi_threshold_effective above; a
     * snapshot of current headroom, not a lifetime
     * counter. Same raw counts METRICS reports as
     * PHIENVELOPEHEADROOMHIST and PROMETHEUS as cumulative
     * pulse_phi_envelope_headroom. */
    int64_t chead_raw[PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
    int chead_members = (phi_on && hooks->phi_adaptive &&
                         hooks->phi_adaptive(hooks->ctx))
        ? member_phi_envelope_headroom_hist(
              &t, hooks->self_id, phi_threshold_or_default(hooks),
              chead_raw, NULL)
        : (memset(chead_raw, 0, sizeof chead_raw), 0);
    char cheadhist[96];
    snprintf(cheadhist, sizeof cheadhist,
             "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)chead_raw[0], (long long)chead_raw[1],
             (long long)chead_raw[2], (long long)chead_raw[3],
             (long long)chead_raw[4], (long long)chead_raw[5]);
    /* Cluster time at margin (1.89.0): the per-member
     * sampled windows aggregated cluster-wide in the
     * metrics object -- sampled members, exact-margin
     * samples and every sampled headroom summed over their
     * windows, and the margin share to four decimals
     * (SUSPECT/DEAD frozen until GC, self/unsampled
     * excluded). Always present, all zeros when not
     * adapting, like phi_envelope_headroom above. Same
     * values METRICS reports as
     * PHIENVELOPEHEADROOMMARGINHIST and PROMETHEUS as
     * pulse_phi_envelope_headroom_margin_* gauges. */
    /* (Computed once at the header above, 1.98.0, and
     * reused here so the top-level and metrics copies
     * always agree; zeros when not adapting.) */
    /* Cluster probe-rate histogram (1.34.0): the per-member
     * live windowed "probe_rate" values as one distribution in
     * the metrics object -- raw six-bucket counts (<=0.5,
     * (0.5,0.75], (0.75,0.9], (0.9,0.95], (0.95,1], >1
     * structurally 0, same bounds as the per-member
     * sampled-history histogram) summing to "members", the
     * non-self members with a probe in their window (SUSPECT/
     * DEAD keep their last rate until GC; self/never-probed
     * excluded). Always present, all zeros with 0 members
     * before any probe; a snapshot of current rates, not the
     * sampled history and not a lifetime counter. Same raw
     * counts METRICS reports as PROBERATEHIST and PROMETHEUS as
     * cumulative pulse_probe_rate. */
    int64_t prate_raw[PULSE_PROBE_RATE_HIST_BUCKETS];
    int prate_members = member_probe_rate_hist(&t, hooks->self_id,
                                               prate_raw, NULL);
    char pratehist[96];
    snprintf(pratehist, sizeof pratehist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)prate_raw[0], (long long)prate_raw[1],
             (long long)prate_raw[2], (long long)prate_raw[3],
             (long long)prate_raw[4], (long long)prate_raw[5]);
    /* Cluster suspect-age histogram (1.33.0): the per-member
     * "suspect_ms" ages as one distribution in the metrics
     * object -- raw six-bucket counts (<=50, (50,100], (100,200],
     * (200,300], (300,1000], >1000 ms) summing to "members", the
     * non-self SUSPECT members (ALIVE/DEAD excluded). Always
     * present, all zeros with 0 members when nobody is
     * suspected; a snapshot of current ages, not a lifetime
     * counter. Same raw counts METRICS reports as SUSPECTHIST
     * and PROMETHEUS as cumulative pulse_suspect_age_ms. */
    int64_t sa_raw[PULSE_SUSPECT_HIST_BUCKETS];
    int sa_members = member_suspect_age_hist(
        &t, hooks->self_id, now, sa_raw, NULL);
    char sahist[96];
    snprintf(sahist, sizeof sahist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)sa_raw[0], (long long)sa_raw[1],
             (long long)sa_raw[2], (long long)sa_raw[3],
             (long long)sa_raw[4], (long long)sa_raw[5]);
    /* Cluster last-seen-age histogram (1.32.0): the per-member
     * "last_seen_ms" ages as one distribution in the metrics
     * object -- raw six-bucket counts (<=100, (100,500],
     * (500,1000], (1000,5000], (5000,30000], >30000 ms, same
     * bounds as last_gossip_age_ms) summing to "members", the
     * non-self members heard from (DEAD included until GC,
     * never-heard excluded). Always present, all zeros with 0
     * members before any contact, like the global latency
     * histograms; a snapshot of current ages, not a lifetime
     * counter. The same raw counts METRICS reports as
     * LASTSEENHIST and PROMETHEUS as the cumulative
     * pulse_last_seen_age_ms histogram. */
    int64_t ls_raw[PULSE_LAST_SEEN_HIST_BUCKETS];
    int ls_members = member_last_seen_age_hist(
        &t, hooks->self_id, now, ls_raw, NULL);
    char lshist[96];
    snprintf(lshist, sizeof lshist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)ls_raw[0], (long long)ls_raw[1],
             (long long)ls_raw[2], (long long)ls_raw[3],
             (long long)ls_raw[4], (long long)ls_raw[5]);
    /* Cluster last-gossip-age histogram (1.31.0): the per-member
     * "last_gossip_ms" ages as one distribution in the metrics
     * object -- raw six-bucket counts (<=100, (100,500],
     * (500,1000], (1000,5000], (5000,30000], >30000 ms) summing
     * to "members", the non-self members heard gossiping from
     * (DEAD included until GC, never-heard excluded). Always
     * present, all zeros with 0 members before any gossip
     * arrives, like the global latency histograms; a snapshot of
     * current ages, not a lifetime counter. The same raw counts
     * METRICS reports as LASTGOSSIPHIST and PROMETHEUS as the
     * cumulative pulse_last_gossip_age_ms histogram. */
    int64_t lg_raw[PULSE_LAST_GOSSIP_HIST_BUCKETS];
    int lg_members = member_last_gossip_age_hist(
        &t, hooks->self_id, now, lg_raw, NULL);
    char lghist[96];
    snprintf(lghist, sizeof lghist, "%lld,%lld,%lld,%lld,%lld,%lld",
             (long long)lg_raw[0], (long long)lg_raw[1],
             (long long)lg_raw[2], (long long)lg_raw[3],
             (long long)lg_raw[4], (long long)lg_raw[5]);
    /* Per-seed seed-rejoin breakdown (0.54.0): the same counts
     * METRICS reports as seed_rejoins_by_seed, as a JSON object —
     * {"127.0.0.1:17101":2} — or {} when no seed has been
     * re-joined yet. Member ids carry no quote or backslash, so
     * no escaping is needed (see metrics_seed_rejoins_json).
     * Per-seed last rejoin (0.55.0): the same shape, but the
     * wall-clock time of each seed's most recent re-JOIN as unix
     * milliseconds — {"127.0.0.1:17101":1700000100000} — or {}
     * when no seed has been re-joined yet, so a JSON consumer can
     * tell when each seed was last retried, not just how often;
     * a seed that was never re-joined has no key in either.
     * Per-seed rejoin backoff (0.56.0): the same shape again,
     * but the delay in ms the node will wait before the next
     * re-JOIN to each seed — {"127.0.0.1:17101":10000} — or {}
     * when no seed has been re-joined yet; 0 while the seed is
     * ALIVE (no backoff pending), the scheduled delay while it
     * is down and being backed off, so a JSON consumer can tell
     * a seed that is merely quiet from one whose retry has
     * backed off to the 30 s cap.
     * Per-seed rejoin failures (1.46.0): the same shape again,
     * but each seed's current consecutive unanswered re-JOIN
     * streak -- {"127.0.0.1:17101":1} -- or {} when no seed has
     * been re-joined yet; 0 while the seed is ALIVE (streak
     * reset), so a JSON consumer can pin the exact schedule
     * stage the jittered delay only approximates, and tell
     * which seed is gone from the cluster histogram (1.45.0)
     * alone.
     * Per-seed last-rejoin ages (1.51.0): the same shape
     * again, but each seed's most recent re-JOIN aged
     * against wall-clock now -- {"127.0.0.1:17101":3000} --
     * or {} when no seed has been re-joined yet, so a JSON
     * consumer reads "retried 3 s ago" without ageing the
     * raw timestamp itself, and can name the seed the
     * cluster age histogram (1.50.0) only buckets. A
     * recovered seed keeps ageing (timestamp kept while
     * streak and wait reset), so a small age beside
     * failures 0 is a retry that just merged and a large
     * one is history; every re-joined seed rides, even one
     * GC'd out of the table the histogram samples.
     * Per-seed next-rejoin due times (1.53.0): the same
     * shape again, but when each seed's next re-JOIN is
     * due as wall-clock unix ms -- last attempt plus the
     * scheduled wait, derived in metrics since the
     * monotonic deadline itself is never printed --
     * {"127.0.0.1:17101":1700000110000} -- or {} when no
     * seed has been re-joined yet; 0 while the seed is
     * ALIVE and no retry is pending, so a JSON consumer
     * reads the deadline directly instead of adding the
     * wait to the last attempt itself. The stored last
     * attempt is truncated to whole seconds, so the due
     * time can read up to a second early.
     * Per-seed next-rejoin countdowns (1.57.0): the same
     * shape again, but the time still remaining until
     * each pending seed's next re-JOIN -- due minus now,
     * clamped to 0 past the deadline -- so a JSON
     * consumer names the seed the cluster next-due-in
     * histogram (1.56.0) only buckets without counting
     * down every due time itself. Only seeds with a
     * retry pending ride: a recovered seed drops out
     * ({} when none is pending) instead of reading 0,
     * which would claim a retry is due now -- the
     * histogram's exclusion rule -- while every pending
     * seed rides even after GC, unlike the histogram. */
    char srjson[1408];
    metrics_seed_rejoins_json(&m, srjson, sizeof srjson);
    char srljson[1408];
    metrics_seed_last_rejoin_json(&m, srljson, sizeof srljson);
    char srbjson[1408];
    metrics_seed_rejoin_backoff_json(&m, srbjson, sizeof srbjson);
    char srfjson[1408];
    metrics_seed_rejoin_failures_json(&m, srfjson, sizeof srfjson);
    char srajson[1408];
    metrics_seed_last_rejoin_age_json(&m, wall_now_unix_ms(),
                                      srajson, sizeof srajson);
    char srdjson[1408];
    metrics_seed_rejoin_next_due_json(&m, srdjson, sizeof srdjson);
    char srdijson[1408];
    metrics_seed_rejoin_next_due_in_json(&m, wall_now_unix_ms(),
                                         srdijson,
                                         sizeof srdijson);
    /* WATCH subscribers (0.33.0): the same counts METRICS reports,
     * as a top-level "watch" object — how many WATCH streams are
     * connected right now, and how many sessions since startup —
     * plus the delivery / drop counts (0.34.0): how many EVENT
     * lines streams have sent in total, how many events were
     * skipped by a stream's filter, and how many were lost to a
     * gap, and a "streams" array with the same three counts per
     * currently-connected stream, keyed by its session number, so
     * an operator can tell which consumer is falling behind
     * instead of only that some consumer is. The streams array is
     * built into its own buffer first: 64 streams at ~110 bytes
     * each fit in 8 KB with room to spare. */
    watch_stats_t ws;
    watch_stats_snapshot(&ws);
    char streams_json[8192];
    size_t s_used = 0;
    int sw = snprintf(streams_json, sizeof streams_json, "[");
    if (sw < 0) return;
    s_used += (size_t)sw;
    for (int i = 0; i < ws.n_streams; i++) {
        sw = snprintf(streams_json + s_used,
                      sizeof streams_json - s_used,
                      "%s{\"session\":%llu,\"delivered\":%llu,"
                      "\"filtered\":%llu,\"dropped\":%llu,"
                      "\"paused\":%s}",
                      i == 0 ? "" : ",",
                      (unsigned long long)ws.streams[i].session,
                      (unsigned long long)ws.streams[i].delivered,
                      (unsigned long long)ws.streams[i].filtered,
                      (unsigned long long)ws.streams[i].dropped,
                      ws.streams[i].paused ? "true" : "false");
        if (sw < 0 || (size_t)sw >= sizeof streams_json - s_used) return;
        s_used += (size_t)sw;
    }
    sw = snprintf(streams_json + s_used, sizeof streams_json - s_used,
                  "]");
    if (sw < 0 || (size_t)sw >= sizeof streams_json - s_used) return;
    /* Phi suspicion threshold (0.46.0): the same threshold METRICS
     * and PROMETHEUS report, as a top-level JSON number — the
     * --phi-threshold the node started with, 8.0 by default, two
     * decimals like the other two views — emitted always, whether
     * or not --phi-accrual is on, so a JSON consumer can judge a
     * rising per-member "phi" against the threshold that actually
     * fires the suspicion instead of hard-coding 8.0. */
    w = snprintf(buf + used, sizeof buf - used,
        "],\"metrics\":{\"suspected\":%lld,\"dead\":%lld,\"refutes\":%lld,"
        "\"joins\":%lld,\"seed_rejoins\":%lld,\"seed_rejoins_by_seed\":%s,"
        "\"seed_last_rejoin_ms\":%s,\"seed_rejoin_backoff_ms\":%s,"
        "\"seed_rejoin_failures\":%s,"
        "\"seed_last_rejoin_age_ms\":%s,"
        "\"seed_rejoin_next_due_ms\":%s,"
        "\"seed_rejoin_next_due_in_ms\":%s,\"seed_rejoin_pending\":%d,"
        "\"adaptive_fast_cycles\":%lld,"
        "\"indirect_expired\":%lld,\"indirect_dropped\":%lld,"
        "\"indirect_forwarded\":%lld,\"indirect_requested\":%lld,"
        "\"indirect_answered\":%lld,\"indirect_unanswered\":%lld,"
        "\"indirect_relayless\":%lld,"
        "\"suspect_refuted\":%lld,\"slow_peers\":%d,\"quiet_peers\":%d,"
        "\"gossip_stall_peers\":%d,"
        "\"low_probe_rate_peers\":%d,\"flap_rate_peers\":%d,"
        "\"detect_latency_ms\":{\"mean\":%s,\"max\":%lld,"
        "\"samples\":%lld,\"hist\":[%s]},\"suspect_to_dead_ms\":{\"mean\":%s,"
        "\"max\":%lld,\"samples\":%lld,\"hist\":[%s]},"
        "\"refute_latency_ms\":{\"mean\":%s,"
        "\"max\":%lld,\"samples\":%lld,\"hist\":[%s]},"
        "\"probe_rtt_ms\":{\"mean\":%s,"
        "\"max\":%lld,\"samples\":%lld,\"hist\":[%s]},"
        "\"flap_count\":{\"members\":%d,\"hist\":[%s]},"
        "\"flaps_10m\":{\"members\":%d,\"hist\":[%s]},"
        "\"traffic_sent\":{\"members\":%d,\"hist\":[%s]},"
        "\"traffic_recv\":{\"members\":%d,\"hist\":[%s]},"
        "\"probes_sent\":{\"members\":%d,\"hist\":[%s]},"
        "\"probes_answered\":{\"members\":%d,\"hist\":[%s]},"
        "\"indirect_requested_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"indirect_answered_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"indirect_unanswered_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"indirect_relayless_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"relay_forwarded_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"relay_expired_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"relay_dropped_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"seed_rejoins_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"seed_rejoin_backoff_ms_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"seed_rejoin_failures_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"seed_last_rejoin_age_ms_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"seed_rejoin_next_due_in_ms_hist\":{\"members\":%d,\"hist\":[%s]},"
        "\"rtt_mean_ms\":{\"members\":%d,\"hist\":[%s]},"
        "\"phi\":{\"members\":%d,\"hist\":[%s]},"
        "\"phi_threshold_effective\":{\"members\":%d,\"hist\":[%s]},"
        "\"phi_envelope_headroom\":{\"members\":%d,\"hist\":[%s]},"
        "\"phi_envelope_headroom_margin\":{\"members\":%d,"
        "\"margin_samples\":%d,\"samples\":%d,\"share\":%.4f},"
        "\"probe_rate\":{\"members\":%d,\"hist\":[%s]},"
        "\"suspect_age_ms\":{\"members\":%d,\"hist\":[%s]},"
        "\"last_seen_age_ms\":{\"members\":%d,\"hist\":[%s]},"
        "\"last_gossip_age_ms\":{\"members\":%d,\"hist\":[%s]}},"
        "\"peer_file\":%s,"
        "\"watch\":{\"subscribers\":%d,\"sessions\":%llu,"
        "\"delivered\":%llu,\"filtered\":%llu,\"dropped\":%llu,"
        "\"paused\":%d,\"event_log_cap\":%d,\"streams\":%s},"
        "\"gossip_digest_size\":%d,\"phi_threshold\":%.2f}\n",
        (long long)m.suspected, (long long)m.dead, (long long)m.refutes,
        (long long)m.joins, (long long)m.seed_rejoins, srjson, srljson,
        srbjson, srfjson, srajson, srdjson, srdijson,
        metrics_seed_rejoin_pending_count(&m),
        (long long)m.adaptive_fast_cycles,
        (long long)m.indirect_expired,
        (long long)m.indirect_dropped,
        (long long)m.indirect_forwarded,
        (long long)m.indirect_requested,
        (long long)m.indirect_answered,
        (long long)m.indirect_unanswered,
        (long long)m.indirect_relayless,
        (long long)m.suspect_refuted,
        member_count_slow(&t, hooks->slow_rtt_threshold_ms),
        member_count_quiet(&t, hooks->self_id, hooks->quiet_threshold_ms, now),
        member_count_gossip_stall(&t, hooks->self_id,
                                  hooks->gossip_stall_threshold_ms, now),
        member_count_low_probe_rate(&t, hooks->self_id,
                                    hooks->low_probe_rate_frac),
        member_count_flap_rate(&t, hooks->self_id,
                               hooks->flap_rate_threshold, now),
        dmean, (long long)m.detect_max_ms,
        (long long)m.detect_samples, dhist, smean,
        (long long)m.suspect_dead_max_ms,
        (long long)m.suspect_dead_samples, sdhist,
        rmean, (long long)m.refute_max_ms,
        (long long)m.refute_samples, rfhist,
        pmean, (long long)m.rtt_max_ms,
        (long long)m.rtt_samples, prhist,
        fc_members, fchist, f10_members, f10hist,
        traffic_members, tshist, traffic_members, trhist,
        probe_members, pshist, probe_members, pahist,
        indirect_members, indhist[0], indirect_members, indhist[1],
        indirect_members, indhist[2], indirect_members, indhist[3],
        relay_members, relhist[0], relay_members, relhist[1],
        relay_members, relhist[2],
        seed_rejoin_members, srhist,
        seed_backoff_members, srbhist,
        seed_failures_members, srfhist,
        seed_age_members, srahist,
        seed_due_in_members, srdihist,
        rm_members, rmhist,
        cphi_members, cphihist,
        ceff_members, ceffhist,
        chead_members, cheadhist,
        cmargin_members, cmargin_samples, cmargin_total,
        cmargin_share,
        prate_members, pratehist, sa_members, sahist,
        ls_members, lshist, lg_members, lghist,
        pfjson, ws.current,
        (unsigned long long)ws.sessions,
        (unsigned long long)ws.delivered,
        (unsigned long long)ws.filtered,
        (unsigned long long)ws.dropped,
        ws.paused,
        event_log_cap_or_default(hooks), streams_json,
        gossip_digest_size_or_default(hooks),
        phi_threshold_or_default(hooks));
    if (w < 0 || (size_t)w >= sizeof buf - used) return;
    if (send_all(fd, buf) != 0) return;
    send_end(fd, hooks);
}

/* Prometheus exposition format (0.35.0): the same values METRICS and
 * JSON report, as Prometheus text format — one "# HELP" / "# TYPE"
 * pair per metric family, then "name value" lines, then
 * END seed_rejoin_pending=<n> (1.70.0; the
 * control plane's usual trailer; this is the exposition format, not
 * an HTTP endpoint — scrape it with pulse-ctl, or point a scraper
 * at a tiny exporter that forwards the command). Counters are the
 * lifetime transition totals (suspected, dead, refutes, joins, seed
 * rejoins, adaptive fast cycles, suspect refuted, watch sessions and
 * the watch delivery / drop counts); gauges are the current membership
 * counts, slow peers, uptime and current watch subscribers.
 * Latencies are mean/max gauges (0 with no samples — Prometheus
 * has no null, and the matching _samples gauge says whether the
 * mean is real), and the detection latency also rides as a real
 * histogram: the same five buckets METRICS reports as hist, with
 * _sum and _count, so a scraper can compute quantiles instead of
 * trusting the mean; since 1.25.0 the SUSPECT -> DEAD duration
 * rides the same way too (same bounds), and since 1.26.0 the
 * refute latency does as well. The probe RTT rides the same way since
 * 0.48.0: mean/max/samples gauges plus a real histogram over the
 * same five buckets METRICS reports as probe_rtt_ms hist
 * (<1, 1-4, 5-9, 10-49, >=50 ms). Each member rides as a pulse_member_info
 * gauge (1, labelled by member, state and source), so a scraper
 * can alert on a member's state without polling JSON. The
 * peer-file gauges are only emitted when the node runs with
 * --peer-file: a node without one has no roster state to report,
 * and an absent metric is the Prometheus way of saying "not
 * applicable". Member ids are host:port (IPv6 bracketed), so they
 * carry no quote or backslash and need no label escaping. */
/* Append one formatted piece to the Prometheus reply, growing the
 * buffer until the piece fits (0.82.0): vsnprintf reports the
 * length it wanted, so one grow-and-retry per piece is enough, and
 * the reply is complete at any member count the table can hold —
 * no fixed size can overflow. The buffer starts at 8 KB and
 * doubles, so the common small-cluster reply costs one
 * allocation; a failed allocation is the only way this returns
 * -1. */
static int prom_add(char **bufp, size_t *capp, size_t *used,
                    const char *fmt, ...) {
    for (;;) {
        if (*used >= *capp) return -1;
        va_list ap;
        va_start(ap, fmt);
        int w = vsnprintf(*bufp + *used, *capp - *used, fmt, ap);
        va_end(ap);
        if (w < 0) return -1;
        if ((size_t)w < *capp - *used) {
            *used += (size_t)w;
            return 0;
        }
        size_t need = *used + (size_t)w + 1;
        size_t ncap = *capp ? *capp : 1024;
        while (ncap < need) ncap *= 2;
        char *nb = realloc(*bufp, ncap);
        if (!nb) return -1;
        *bufp = nb;
        *capp = ncap;
    }
}

static void handle_prometheus(int fd, const control_hooks_t *hooks) {
    pulse_metrics_t m;
    hooks->metrics(hooks->ctx, &m);
    member_table_t t;
    hooks->snapshot(hooks->ctx, &t);
    int64_t uptime = (pulse_now_ms() - hooks->start_ms) / 1000;
    /* Phi (0.42.0): the live phi values, at scrape time — the same
     * now MEMBERS and JSON use, so the gauge agrees with JSON's
     * "phi" to the second decimal. */
    int phi_on = hooks->phi_enabled(hooks->ctx);
    int64_t now = pulse_now_ms();
    watch_stats_t ws;
    watch_stats_snapshot(&ws);
    pulse_peer_file_state_t pf;
    peer_file_state_or_none(hooks, &pf);

    /* The reply is built in a heap buffer that grows as needed
     * (0.82.0): the old 64 KB static buffer overflowed at 64
     * fully-instrumented members — every per-member family
     * emitting every line is over 200 KB — and the handler then
     * sent nothing at all, not even END, because a truncated
     * piece failed prom_add and the handler bailed. The buffer
     * now doubles until each piece fits, so the reply is
     * complete at any member count the table can hold; it is
     * also per-call, not shared. */
    char *buf = malloc(8192);
    size_t cap = buf ? 8192 : 0;
    size_t used = 0;
    int ok = buf != NULL;
    /* Membership counts: current state, so gauges. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_members_alive Members currently ALIVE.\n"
        "# TYPE pulse_members_alive gauge\n"
        "pulse_members_alive %d\n",
        member_count_state(&t, MEMBER_ALIVE)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_members_suspect Members currently SUSPECT.\n"
        "# TYPE pulse_members_suspect gauge\n"
        "pulse_members_suspect %d\n",
        member_count_state(&t, MEMBER_SUSPECT)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_members_dead Members currently DEAD.\n"
        "# TYPE pulse_members_dead gauge\n"
        "pulse_members_dead %d\n",
        member_count_state(&t, MEMBER_DEAD)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_members_total Members in the table.\n"
        "# TYPE pulse_members_total gauge\n"
        "pulse_members_total %d\n", t.count) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_slow_peers Members whose mean probe RTT is "
        "above --slow-peer-rtt-ms.\n"
        "# TYPE pulse_slow_peers gauge\n"
        "pulse_slow_peers %d\n",
        member_count_slow(&t, hooks->slow_rtt_threshold_ms)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_quiet_peers ALIVE members whose last-contact "
        "age is above --quiet-peer-ms.\n"
        "# TYPE pulse_quiet_peers gauge\n"
        "pulse_quiet_peers %d\n",
        member_count_quiet(&t, hooks->self_id, hooks->quiet_threshold_ms, now)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_gossip_stall_peers ALIVE members whose "
        "last-gossip age is above --gossip-stall-ms.\n"
        "# TYPE pulse_gossip_stall_peers gauge\n"
        "pulse_gossip_stall_peers %d\n",
        member_count_gossip_stall(&t, hooks->self_id,
                                  hooks->gossip_stall_threshold_ms,
                                  now)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_low_probe_rate_peers ALIVE members whose "
        "recent probe success rate is below "
        "--low-probe-rate-frac.\n"
        "# TYPE pulse_low_probe_rate_peers gauge\n"
        "pulse_low_probe_rate_peers %d\n",
        member_count_low_probe_rate(&t, hooks->self_id,
                                    hooks->low_probe_rate_frac)) == 0;
    /* Flap-rate warning (0.76.0): how many members currently
     * count as flap-rate — ALIVE with at least
     * --flap-rate-threshold completed flap cycles in the last 10
     * minutes. Like the other alert counts it is derived from
     * the table, not a metrics counter, since flapping is
     * current state, not a transition — and 0 when the warning
     * is disabled, so a scraper can alert on a member flapping
     * right now instead of only on the per-member flap counts. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_flap_rate_peers ALIVE members whose flap "
        "cycles in the last 10 minutes reach "
        "--flap-rate-threshold.\n"
        "# TYPE pulse_flap_rate_peers gauge\n"
        "pulse_flap_rate_peers %d\n",
        member_count_flap_rate(&t, hooks->self_id,
                               hooks->flap_rate_threshold, now)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_uptime_seconds Seconds since this node "
        "started.\n"
        "# TYPE pulse_uptime_seconds gauge\n"
        "pulse_uptime_seconds %lld\n", (long long)uptime) == 0;
    /* Transition counts: lifetime totals, so counters. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_suspected_total ALIVE to SUSPECT transitions "
        "seen.\n"
        "# TYPE pulse_suspected_total counter\n"
        "pulse_suspected_total %lld\n", (long long)m.suspected) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_dead_total SUSPECT to DEAD transitions seen.\n"
        "# TYPE pulse_dead_total counter\n"
        "pulse_dead_total %lld\n", (long long)m.dead) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_refutes_total Times this node refuted gossip "
        "about itself.\n"
        "# TYPE pulse_refutes_total counter\n"
        "pulse_refutes_total %lld\n", (long long)m.refutes) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_joins_total First sightings of a member.\n"
        "# TYPE pulse_joins_total counter\n"
        "pulse_joins_total %lld\n", (long long)m.joins) == 0;
    /* Seed rejoins (0.53.0, per-seed 0.54.0): one labelled sample
     * per seed that has been re-joined, so a scraper can see which
     * seed a node keeps rejoining — sum over the labels is the
     * old total. A seed never re-joined has no line (its count is
     * implicitly 0), and a node that re-joined nothing emits the
     * HELP/TYPE pair with no samples: an absent metric is how
     * Prometheus says "not applicable". Member ids carry no quote
     * or backslash, so no label escaping is needed. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_rejoin_total Re-JOINs sent to a seed "
        "that was not ALIVE, by seed.\n"
        "# TYPE pulse_seed_rejoin_total counter\n") == 0;
    for (int i = 0; i < m.seed_rejoin_seed_count; i++) {
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoin_total{seed=\"%s\"} %lld\n",
            m.seed_rejoins_by_seed[i].id,
            (long long)m.seed_rejoins_by_seed[i].count) == 0;
    }
    /* Per-seed last rejoin (0.55.0): the wall-clock time of each
     * seed's most recent re-JOIN, as unix milliseconds, one
     * labelled gauge sample per re-joined seed — so a scraper can
     * alert on a seed whose last retry is getting stale, or tell
     * a retry that is still firing from one that stopped when the
     * cluster merged. A seed never re-joined has no line (it was
     * never retried, so there is no time to report — never a
     * fabricated zero), and a node that re-joined nothing emits
     * the HELP/TYPE pair with no samples, like the counter above.
     * Unix ms, not seconds: the retry fires every ~5 s, and
     * second resolution would hide whether the last attempt was
     * this interval or the one before. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_last_rejoin_ms Wall-clock time of the "
        "most recent re-JOIN sent to each seed, as unix "
        "milliseconds, by seed.\n"
        "# TYPE pulse_seed_last_rejoin_ms gauge\n") == 0;
    for (int i = 0; i < m.seed_rejoin_seed_count; i++) {
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_last_rejoin_ms{seed=\"%s\"} %lld\n",
            m.seed_rejoins_by_seed[i].id,
            (long long)m.seed_rejoins_by_seed[i].last_rejoin_unix_ms) == 0;
    }
    /* Per-seed rejoin backoff (0.56.0): the delay in ms this node
     * will wait before the next re-JOIN to each seed, one labelled
     * gauge sample per re-joined seed — so a scraper can tell a
     * seed whose retry is still at the 5 s base from one whose
     * retry has backed off to the 30 s cap, and a seed that came
     * back (backoff reset, 0) from one still being retried. A
     * seed never re-joined has no line, never a fabricated zero,
     * and a node that re-joined nothing emits the HELP/TYPE pair
     * with no samples, like the counter and the last-rejoin
     * gauge above. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_rejoin_backoff_ms Delay in ms before the "
        "next re-JOIN to each seed: the current exponential "
        "backoff, 0 while the seed is ALIVE.\n"
        "# TYPE pulse_seed_rejoin_backoff_ms gauge\n") == 0;
    for (int i = 0; i < m.seed_rejoin_seed_count; i++) {
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoin_backoff_ms{seed=\"%s\"} %lld\n",
            m.seed_rejoins_by_seed[i].id,
            (long long)m.seed_rejoins_by_seed[i].next_delay_ms) == 0;
    }
    /* Per-seed rejoin failures (1.46.0): each seed's current
     * consecutive unanswered re-JOIN streak, one labelled gauge
     * sample per re-joined seed -- the exact policy state behind
     * the jittered backoff delay above, so a scraper can alert
     * on a streak past 10 (a seed gone for a long stretch)
     * without inferring the stage from a jittered delay, and
     * name the seed the cluster failures histogram (1.45.0)
     * only buckets. A seed never re-joined has no line, never a
     * fabricated zero, and a node that re-joined nothing emits
     * the HELP/TYPE pair with no samples, like the gauges above.
     * 0 while the seed is ALIVE (streak reset). The plain name
     * is free: the cluster histogram is
     * pulse_seed_rejoin_failures_hist. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_rejoin_failures Consecutive unanswered "
        "re-JOINs to each seed: the current failure streak behind "
        "the backoff, 0 while the seed is ALIVE, by seed.\n"
        "# TYPE pulse_seed_rejoin_failures gauge\n") == 0;
    for (int i = 0; i < m.seed_rejoin_seed_count; i++) {
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoin_failures{seed=\"%s\"} %lld\n",
            m.seed_rejoins_by_seed[i].id,
            (long long)m.seed_rejoins_by_seed[i].failures) == 0;
    }
    /* Per-seed last-rejoin ages (1.51.0): each seed's most
     * recent re-JOIN aged against wall-clock now, one
     * labelled gauge sample per re-joined seed -- so a
     * scraper can alert on a seed retried within the last
     * interval (the retry is firing now) versus one whose
     * last attempt is minutes old (recovered, the
     * timestamp is history) without ageing the raw
     * pulse_seed_last_rejoin_ms timestamp itself, and name
     * the seed the cluster age histogram (1.50.0) only
     * buckets. A seed never re-joined has no line, never a
     * fabricated zero, and a node that re-joined nothing
     * emits the HELP/TYPE pair with no samples, like the
     * gauges above. A recovered seed keeps ageing; a
     * future timestamp after a wall-clock step back clamps
     * to 0. The plain name is free: the cluster histogram
     * is pulse_seed_last_rejoin_age_ms_hist. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_last_rejoin_age_ms Age in ms of "
        "the most recent re-JOIN sent to each seed, by "
        "seed.\n"
        "# TYPE pulse_seed_last_rejoin_age_ms gauge\n") == 0;
    {
        int64_t wall_now = wall_now_unix_ms();
        for (int i = 0; i < m.seed_rejoin_seed_count; i++) {
            int64_t last =
                m.seed_rejoins_by_seed[i].last_rejoin_unix_ms;
            if (last <= 0) continue;
            int64_t age = wall_now - last;
            if (age < 0) age = 0;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_seed_last_rejoin_age_ms{seed=\"%s\"} %lld\n",
                m.seed_rejoins_by_seed[i].id,
                (long long)age) == 0;
        }
    }
    /* Per-seed next-rejoin due times (1.53.0): when each
     * seed's next re-JOIN is due, as wall-clock unix ms --
     * last attempt plus the scheduled wait, derived in
     * metrics since the monotonic deadline is never
     * printed -- one labelled gauge sample per re-joined
     * seed, so a scraper can alert on a deadline already
     * past (the retry should have fired) without adding
     * the wait to the last attempt itself. 0 while the
     * seed is ALIVE and no retry is pending; a seed never
     * re-joined has no line, never a fabricated zero, and
     * a node that re-joined nothing emits the HELP/TYPE
     * pair with no samples, like the gauges above. The
     * stored last attempt is truncated to whole seconds,
     * so the due time can read up to a second early. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_rejoin_next_due_ms Wall-clock time "
        "the next re-JOIN to each seed is due, as unix "
        "milliseconds, by seed (0 when no retry is "
        "pending).\n"
        "# TYPE pulse_seed_rejoin_next_due_ms gauge\n") == 0;
    for (int i = 0; i < m.seed_rejoin_seed_count; i++) {
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoin_next_due_ms{seed=\"%s\"} %lld\n",
            m.seed_rejoins_by_seed[i].id,
            (long long)metrics_seed_rejoin_next_due_ms(
                &m.seed_rejoins_by_seed[i])) == 0;
    }
    /* Per-seed next-rejoin countdowns (1.57.0): the time
     * still remaining until each pending seed's next
     * re-JOIN -- due minus wall-clock now, clamped to 0
     * past the deadline -- one labelled gauge sample per
     * seed with a retry pending, so a scraper can alert
     * on the seed about to fire (or overdue at 0) and
     * name the seed the cluster next-due-in histogram
     * (1.56.0) only buckets, without counting down the
     * pulse_seed_rejoin_next_due_ms deadlines itself. A
     * recovered seed has no line instead of a fabricated
     * due-now 0, and a node with nothing pending emits
     * the HELP/TYPE pair with no samples, like the
     * gauges above. The plain name is free: the cluster
     * histogram is pulse_seed_rejoin_next_due_in_ms_hist. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_rejoin_next_due_in_ms Time in ms "
        "until the next re-JOIN to each seed is due, by "
        "seed (only seeds with a retry pending).\n"
        "# TYPE pulse_seed_rejoin_next_due_in_ms gauge\n") == 0;
    {
        int64_t wall_now = wall_now_unix_ms();
        for (int i = 0; i < m.seed_rejoin_seed_count; i++) {
            int64_t until = metrics_seed_rejoin_next_due_in_ms(
                &m.seed_rejoins_by_seed[i], wall_now);
            if (until < 0) continue; /* recovered: no countdown */
            ok &= prom_add(&buf, &cap, &used,
                "pulse_seed_rejoin_next_due_in_ms{seed=\"%s\"} %lld\n",
                m.seed_rejoins_by_seed[i].id,
                (long long)until) == 0;
        }
    }
    /* Pending seed retries (1.59.0): how many seeds have a
     * re-JOIN retry pending right now -- the count behind
     * the labelled countdown samples above, GC'd seeds
     * included, so a scraper can alert on "any seed still
     * unreachable" (pulse_seed_rejoin_pending > 0) without
     * counting labelled series. Always emitted, 0 included:
     * nothing pending is a real reading, like slow_peers. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_seed_rejoin_pending Seeds with a re-JOIN "
        "retry pending.\n"
        "# TYPE pulse_seed_rejoin_pending gauge\n"
        "pulse_seed_rejoin_pending %d\n",
        metrics_seed_rejoin_pending_count(&m)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_adaptive_fast_cycles_total Probe cycles that "
        "ran at the fast interval because a peer was SUSPECT.\n"
        "# TYPE pulse_adaptive_fast_cycles_total counter\n"
        "pulse_adaptive_fast_cycles_total %lld\n",
        (long long)m.adaptive_fast_cycles) == 0;
    /* Relayed indirect probes expired (1.3.0): PING_REQ relays this
     * node took on whose target never answered, so the pending
     * relay entry was swept after 2 x the ack timeout instead of
     * sitting in the 32-slot relay table forever. A climbing
     * counter with a flat relay table is healthy — the sweep is
     * draining; a relay that stopped relaying would show the
     * counter flat while its ping_req recv kept climbing. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_indirect_expired_total Relayed indirect "
        "probes whose target never answered, swept after 2 x the "
        "ack timeout.\n"
        "# TYPE pulse_indirect_expired_total counter\n"
        "pulse_indirect_expired_total %lld\n",
        (long long)m.indirect_expired) == 0;
    /* Dropped indirect probes (1.4.0): a PING_REQ arrived while
     * the 32-slot relay table was full, so this node could not
     * take it on and dropped it — the target got no indirect
     * probe from this node. A climbing counter with a flat relay
     * table is a shed-load signal: the cluster is asking this
     * node to relay faster than its table drains. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_indirect_dropped_total PING_REQ requests "
        "dropped because the 32-slot relay table was full.\n"
        "# TYPE pulse_indirect_dropped_total counter\n"
        "pulse_indirect_dropped_total %lld\n",
        (long long)m.indirect_dropped) == 0;
    /* Forwarded indirect probes (1.5.0): the target answered a
     * relayed probe, so this node forwarded the ACK back to the
     * requester — the indirect leg doing its job. A climbing
     * counter against flat indirect_expired is the trace that
     * the relay is saving peers from false suspicion instead
     * of watching them go quiet. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_indirect_forwarded_total Relayed indirect "
        "probes whose target answered, so the ACK was forwarded "
        "back to the requester.\n"
        "# TYPE pulse_indirect_forwarded_total counter\n"
        "pulse_indirect_forwarded_total %lld\n",
        (long long)m.indirect_forwarded) == 0;
    /* Requested indirect probes (1.6.0): PING_REQs this node
     * sent as a requester because a direct probe went
     * unanswered — one count per PING_REQ datagram. A climbing
     * counter is the trace that the requester side of the
     * indirect leg fires at all; the relay-side counters only
     * ever see what other nodes asked this node to relay. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_indirect_requested_total PING_REQ probes "
        "this node sent as a requester because a direct probe "
        "went unanswered.\n"
        "# TYPE pulse_indirect_requested_total counter\n"
        "pulse_indirect_requested_total %lld\n",
        (long long)m.indirect_requested) == 0;
    /* Answered indirect probes (1.7.0): direct probes this node
     * escalated to indirect probes that were answered before
     * the suspect timeout, so the peer was not suspected. A
     * climbing counter against flat suspicions is the trace
     * that escalations end in answers instead of deaths; the
     * ACK may have arrived direct or via a relay — the counter
     * records that the probe was answered after escalation. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_indirect_answered_total Direct probes "
        "answered after this node escalated them to indirect "
        "probes, so the peer was not suspected.\n"
        "# TYPE pulse_indirect_answered_total counter\n"
        "pulse_indirect_answered_total %lld\n",
        (long long)m.indirect_answered) == 0;
    /* Unanswered indirect probes (1.8.0): direct probes this node
     * escalated to indirect probes that were never answered
     * before the suspect timeout, so the peer was suspected.
     * The mirror of indirect_answered: answered plus
     * unanswered is every escalation that resolved, so a
     * climbing counter against flat indirect_answered is the
     * trace that escalations keep ending in suspicion instead
     * of answers. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_indirect_unanswered_total Direct probes "
        "never answered after this node escalated them to "
        "indirect probes, so the peer was suspected.\n"
        "# TYPE pulse_indirect_unanswered_total counter\n"
        "pulse_indirect_unanswered_total %lld\n",
        (long long)m.indirect_unanswered) == 0;
    /* Relay-less indirect probes (1.9.0): direct probes this
     * node escalated but no relay was available to ask, so no
     * PING_REQ ever went out and the probe expired unanswered
     * at twice the ack timeout. The complement of
     * indirect_unanswered: answered plus unanswered plus
     * relay-less is every escalation that resolved, so a
     * climbing counter against flat indirect_requested is the
     * trace that escalations keep firing into a cluster with
     * nobody left to relay them. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_indirect_relayless_total Direct probes "
        "escalated to indirect probes that no relay was "
        "available for, so no PING_REQ went out and the peer "
        "was suspected.\n"
        "# TYPE pulse_indirect_relayless_total counter\n"
        "pulse_indirect_relayless_total %lld\n",
        (long long)m.indirect_relayless) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_suspect_refuted_total SUSPECT to ALIVE "
        "transitions: suspicions that turned out wrong.\n"
        "# TYPE pulse_suspect_refuted_total counter\n"
        "pulse_suspect_refuted_total %lld\n",
        (long long)m.suspect_refuted) == 0;
    /* Latency groups: mean/max/samples as gauges. A mean of 0
     * with 0 samples means "no sample yet" — Prometheus has no
     * null, and the samples gauge says whether the mean is real. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_detect_latency_ms_mean Mean last-direct-"
        "contact to SUSPECT latency in ms.\n"
        "# TYPE pulse_detect_latency_ms_mean gauge\n"
        "pulse_detect_latency_ms_mean %lld\n",
        (long long)(m.detect_samples > 0
                        ? m.detect_sum_ms / m.detect_samples
                        : 0)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_detect_latency_ms_max Max last-direct-"
        "contact to SUSPECT latency in ms.\n"
        "# TYPE pulse_detect_latency_ms_max gauge\n"
        "pulse_detect_latency_ms_max %lld\n",
        (long long)m.detect_max_ms) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_detect_latency_ms_samples Suspicions with a "
        "measured detection latency.\n"
        "# TYPE pulse_detect_latency_ms_samples gauge\n"
        "pulse_detect_latency_ms_samples %lld\n",
        (long long)m.detect_samples) == 0;
    /* Detection-latency histogram: the same five buckets METRICS
     * reports as hist (<100, 100-249, 250-499, 500-999, >=1000 ms),
     * cumulative, with _sum and _count — a real histogram, so a
     * scraper can compute quantiles instead of trusting the mean. */
    {
        static const int64_t bounds[] = PULSE_DETECT_HIST_BOUNDS;
        int64_t cumulative = 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_detect_latency_ms Detection latency in "
            "ms, last direct contact to SUSPECT.\n"
            "# TYPE pulse_detect_latency_ms histogram\n") == 0;
        for (int b = 0; b < PULSE_DETECT_HIST_BUCKETS; b++) {
            cumulative += m.detect_hist[b];
            if (b < PULSE_DETECT_HIST_BUCKETS - 1) {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_detect_latency_ms_bucket{le=\"%lld\"} "
                    "%lld\n",
                    (long long)bounds[b],
                    (long long)cumulative) == 0;
            } else {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_detect_latency_ms_bucket{le=\"+Inf\"} "
                    "%lld\n",
                    (long long)cumulative) == 0;
            }
        }
        ok &= prom_add(&buf, &cap, &used,
            "pulse_detect_latency_ms_sum %lld\n"
            "pulse_detect_latency_ms_count %lld\n",
            (long long)m.detect_sum_ms,
            (long long)m.detect_samples) == 0;
    }
    /* Probe-RTT histogram (0.48.0): the same shape as the
     * detection-latency histogram — mean/max/samples gauges plus a
     * real histogram, cumulative, with _sum and _count — but over
     * answered direct probes: buckets <1, 1-4, 5-9, 10-49, >=50 ms,
     * the same five buckets METRICS reports as probe_rtt_ms hist.
     * A mean of 0 with 0 samples means "no probe answered yet". */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_probe_rtt_ms_mean Mean direct-probe "
        "round-trip time in ms.\n"
        "# TYPE pulse_probe_rtt_ms_mean gauge\n"
        "pulse_probe_rtt_ms_mean %lld\n",
        (long long)(m.rtt_samples > 0
                        ? m.rtt_sum_ms / m.rtt_samples
                        : 0)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_probe_rtt_ms_max Max direct-probe "
        "round-trip time in ms.\n"
        "# TYPE pulse_probe_rtt_ms_max gauge\n"
        "pulse_probe_rtt_ms_max %lld\n",
        (long long)m.rtt_max_ms) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_probe_rtt_ms_samples Direct probes answered.\n"
        "# TYPE pulse_probe_rtt_ms_samples gauge\n"
        "pulse_probe_rtt_ms_samples %lld\n",
        (long long)m.rtt_samples) == 0;
    {
        static const int64_t bounds[] = PULSE_RTT_HIST_BOUNDS;
        int64_t cumulative = 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_probe_rtt_ms Direct-probe round-trip "
            "time in ms.\n"
            "# TYPE pulse_probe_rtt_ms histogram\n") == 0;
        for (int b = 0; b < PULSE_RTT_HIST_BUCKETS; b++) {
            cumulative += m.rtt_hist[b];
            if (b < PULSE_RTT_HIST_BUCKETS - 1) {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_probe_rtt_ms_bucket{le=\"%lld\"} "
                    "%lld\n",
                    (long long)bounds[b],
                    (long long)cumulative) == 0;
            } else {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_probe_rtt_ms_bucket{le=\"+Inf\"} "
                    "%lld\n",
                    (long long)cumulative) == 0;
            }
        }
        ok &= prom_add(&buf, &cap, &used,
            "pulse_probe_rtt_ms_sum %lld\n"
            "pulse_probe_rtt_ms_count %lld\n",
            (long long)m.rtt_sum_ms,
            (long long)m.rtt_samples) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_suspect_to_dead_ms_mean Mean SUSPECT to DEAD "
        "duration in ms.\n"
        "# TYPE pulse_suspect_to_dead_ms_mean gauge\n"
        "pulse_suspect_to_dead_ms_mean %lld\n",
        (long long)(m.suspect_dead_samples > 0
                        ? m.suspect_dead_sum_ms / m.suspect_dead_samples
                        : 0)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_suspect_to_dead_ms_max Max SUSPECT to DEAD "
        "duration in ms.\n"
        "# TYPE pulse_suspect_to_dead_ms_max gauge\n"
        "pulse_suspect_to_dead_ms_max %lld\n",
        (long long)m.suspect_dead_max_ms) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_suspect_to_dead_ms_samples Deaths with a "
        "measured SUSPECT to DEAD duration.\n"
        "# TYPE pulse_suspect_to_dead_ms_samples gauge\n"
        "pulse_suspect_to_dead_ms_samples %lld\n",
        (long long)m.suspect_dead_samples) == 0;
    /* SUSPECT -> DEAD histogram (1.25.0): the same shape as the
     * detection-latency histogram — cumulative buckets over the
     * same five bounds METRICS/JSON report as suspect_to_dead_ms
     * hist, with _sum and _count — so a scraper can quantile the
     * sweep duration instead of trusting its mean. */
    {
        static const int64_t bounds[] = PULSE_SUSPECT_DEAD_HIST_BOUNDS;
        int64_t cumulative = 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_suspect_to_dead_ms SUSPECT to DEAD "
            "duration in ms.\n"
            "# TYPE pulse_suspect_to_dead_ms histogram\n") == 0;
        for (int b = 0; b < PULSE_SUSPECT_DEAD_HIST_BUCKETS; b++) {
            cumulative += m.suspect_dead_hist[b];
            if (b < PULSE_SUSPECT_DEAD_HIST_BUCKETS - 1) {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_suspect_to_dead_ms_bucket{le=\"%lld\"} "
                    "%lld\n",
                    (long long)bounds[b],
                    (long long)cumulative) == 0;
            } else {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_suspect_to_dead_ms_bucket{le=\"+Inf\"} "
                    "%lld\n",
                    (long long)cumulative) == 0;
            }
        }
        ok &= prom_add(&buf, &cap, &used,
            "pulse_suspect_to_dead_ms_sum %lld\n"
            "pulse_suspect_to_dead_ms_count %lld\n",
            (long long)m.suspect_dead_sum_ms,
            (long long)m.suspect_dead_samples) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_refute_latency_ms_mean Mean time a refuted "
        "suspicion sat SUSPECT, in ms.\n"
        "# TYPE pulse_refute_latency_ms_mean gauge\n"
        "pulse_refute_latency_ms_mean %lld\n",
        (long long)(m.refute_samples > 0
                        ? m.refute_sum_ms / m.refute_samples
                        : 0)) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_refute_latency_ms_max Max time a refuted "
        "suspicion sat SUSPECT, in ms.\n"
        "# TYPE pulse_refute_latency_ms_max gauge\n"
        "pulse_refute_latency_ms_max %lld\n",
        (long long)m.refute_max_ms) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_refute_latency_ms_samples Refuted suspicions "
        "with a measured SUSPECT duration.\n"
        "# TYPE pulse_refute_latency_ms_samples gauge\n"
        "pulse_refute_latency_ms_samples %lld\n",
        (long long)m.refute_samples) == 0;
    /* Refute-latency histogram (1.26.0): the same shape as the
     * detection-latency histogram — cumulative buckets over the
     * same five bounds METRICS/JSON report as refute_latency_ms
     * hist, with _sum and _count — so a scraper can quantile how
     * long false suspicions stay visible instead of trusting
     * their mean. */
    {
        static const int64_t bounds[] = PULSE_REFUTE_HIST_BOUNDS;
        int64_t cumulative = 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_refute_latency_ms Time a refuted "
            "suspicion sat SUSPECT, in ms.\n"
            "# TYPE pulse_refute_latency_ms histogram\n") == 0;
        for (int b = 0; b < PULSE_REFUTE_HIST_BUCKETS; b++) {
            cumulative += m.refute_hist[b];
            if (b < PULSE_REFUTE_HIST_BUCKETS - 1) {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_refute_latency_ms_bucket{le=\"%lld\"} "
                    "%lld\n",
                    (long long)bounds[b],
                    (long long)cumulative) == 0;
            } else {
                ok &= prom_add(&buf, &cap, &used,
                    "pulse_refute_latency_ms_bucket{le=\"+Inf\"} "
                    "%lld\n",
                    (long long)cumulative) == 0;
            }
        }
        ok &= prom_add(&buf, &cap, &used,
            "pulse_refute_latency_ms_sum %lld\n"
            "pulse_refute_latency_ms_count %lld\n",
            (long long)m.refute_sum_ms,
            (long long)m.refute_samples) == 0;
    }
    /* Watch stream state: current subscribers are a gauge, the
     * session and delivery / drop counts are lifetime totals. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_watch_subscribers WATCH streams connected "
        "right now.\n"
        "# TYPE pulse_watch_subscribers gauge\n"
        "pulse_watch_subscribers %d\n", ws.current) == 0;
    /* Paused streams (0.37.0): how many WATCH streams are paused
     * right now — a paused stream is still connected and still
     * counts as a subscriber, it just is not consuming events. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_watch_paused WATCH streams paused right "
        "now.\n"
        "# TYPE pulse_watch_paused gauge\n"
        "pulse_watch_paused %d\n", ws.paused) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_watch_sessions_total WATCH sessions served "
        "since startup.\n"
        "# TYPE pulse_watch_sessions_total counter\n"
        "pulse_watch_sessions_total %llu\n",
        (unsigned long long)ws.sessions) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_watch_delivered_total EVENT lines WATCH "
        "streams have sent in total.\n"
        "# TYPE pulse_watch_delivered_total counter\n"
        "pulse_watch_delivered_total %llu\n",
        (unsigned long long)ws.delivered) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_watch_filtered_total Events WATCH streams "
        "consumed but skipped because their filter excluded them.\n"
        "# TYPE pulse_watch_filtered_total counter\n"
        "pulse_watch_filtered_total %llu\n",
        (unsigned long long)ws.filtered) == 0;
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_watch_dropped_total Events WATCH streams "
        "lost to a gap in the bounded event ring.\n"
        "# TYPE pulse_watch_dropped_total counter\n"
        "pulse_watch_dropped_total %llu\n",
        (unsigned long long)ws.dropped) == 0;
    /* The event ring capacity (0.36.0): how many events the WATCH
     * ring holds — the --event-log-cap the node started with, 128
     * by default — as a gauge, so a scraper can see how far back
     * a replay can reach. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_watch_event_log_cap Events the WATCH event "
        "ring holds.\n"
        "# TYPE pulse_watch_event_log_cap gauge\n"
        "pulse_watch_event_log_cap %d\n",
        event_log_cap_or_default(hooks)) == 0;
    /* The gossip digest size (0.41.0): how many members one gossip
     * round's digest covers — the --gossip-digest-size the node
     * started with, 16 by default — as a gauge, so a scraper can
     * see whether the node is trading convergence speed for
     * bandwidth. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_gossip_digest_size Members one gossip round's "
        "digest covers.\n"
        "# TYPE pulse_gossip_digest_size gauge\n"
        "pulse_gossip_digest_size %d\n",
        gossip_digest_size_or_default(hooks)) == 0;
    /* The phi suspicion threshold (0.43.0): the phi value at which
     * a peer is suspected — the --phi-threshold the node started
     * with, 8.0 by default — as a gauge, so a scraper can alert on
     * a rising pulse_member_phi against the threshold that
     * actually fires the suspicion, instead of hard-coding 8.0.
     * It is emitted always, like the other config gauges: the
     * threshold is the node's configured value whether or not
     * --phi-accrual is on. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_phi_threshold Phi value at which a peer is "
        "suspected.\n"
        "# TYPE pulse_phi_threshold gauge\n"
        "pulse_phi_threshold %.2f\n",
        phi_threshold_or_default(hooks)) == 0;
    /* One info gauge per member, labelled by member, state and
     * source — the Prometheus way of exposing per-member state
     * without a separate metric per peer. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_info One per member, labelled by "
        "member, state and source.\n"
        "# TYPE pulse_member_info gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_info{member=\"%s\",state=\"%s\","
            "source=\"%s\"} 1\n",
            t.members[i].id, member_state_name(t.members[i].state),
            peer_source_str(hooks, t.members[i].id)) == 0;
    }
    /* Probe RTT per member (0.40.0): the last and mean direct-probe
     * round-trip time JSON already reports as rtt_ms /
     * rtt_mean_ms, as gauges a scraper can alert on — one line per
     * member that has answered a probe. Self never probes itself
     * and a peer never heard from has no RTT, so both are absent:
     * an absent series is how Prometheus says "not applicable",
     * the same as the peer-file gauges below. A value of 0 is a
     * real sub-millisecond probe, not a missing one. A member that
     * goes DEAD keeps its last RTT — the same as JSON, which
     * reports the last measured value too — so the gauge is the
     * last-known RTT, not a live one, for a dead member. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_rtt_ms Last direct-probe round-trip "
        "time in ms, per member.\n"
        "# TYPE pulse_member_rtt_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].rtt_ms < 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_rtt_ms{member=\"%s\"} %lld\n",
            t.members[i].id, (long long)t.members[i].rtt_ms) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_rtt_mean_ms Mean direct-probe "
        "round-trip time in ms, per member.\n"
        "# TYPE pulse_member_rtt_mean_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].rtt_ms < 0 ||
            t.members[i].rtt_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_rtt_mean_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)member_rtt_mean_ms(&t.members[i])) == 0;
    }
    /* Worst probe RTT per member (0.64.0): the largest single
     * direct-probe round-trip time JSON now reports as
     * rtt_max_ms, as a gauge a scraper can alert on — one line
     * per member that has answered a probe, under the same rule
     * as the last and mean gauges. The mean can hide one 60 ms
     * probe among sub-millisecond ones; the max cannot. A value
     * of 0 is a real worst case of sub-millisecond probes, not a
     * missing one, and a dead member keeps its worst RTT until
     * GC, like its last and mean. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_rtt_max_ms Worst direct-probe "
        "round-trip time in ms, per member.\n"
        "# TYPE pulse_member_rtt_max_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].rtt_ms < 0 ||
            t.members[i].rtt_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_rtt_max_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)member_rtt_max_ms(&t.members[i])) == 0;
    }
    /* Cluster RTT-mean histogram (1.36.0): the per-member mean
     * gauges above as one cumulative histogram over current
     * means -- pulse_rtt_mean_ms, le 1/5/10/50/100/+Inf (first
     * four bounds on the probe-RTT sample scale, 100 the
     * default ack timeout), _sum the means summed, _count the
     * members counted (non-self, answered a probe, DEAD until
     * GC), so a scraper can alert on the share of the cluster
     * past a mean-RTT bound without aggregating every member
     * series. Always emitted, all zeros before any probe is
     * answered; raw buckets are successive differences,
     * matching JSON/METRICS. Snapshot at scrape time, not
     * lifetime observations. */
    {
        static const int64_t bounds[] = PULSE_RTT_MEAN_HIST_BOUNDS;
        int64_t raw[PULSE_RTT_MEAN_HIST_BUCKETS];
        int64_t sum = 0;
        int n = member_rtt_mean_hist(&t, hooks->self_id, raw, &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_rtt_mean_ms Current mean probe RTT "
            "across members in ms.\n"
            "# TYPE pulse_rtt_mean_ms histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_RTT_MEAN_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_rtt_mean_ms_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_RTT_MEAN_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_rtt_mean_ms_bucket{le=\"+Inf\"} %lld\n"
            "pulse_rtt_mean_ms_sum %lld\n"
            "pulse_rtt_mean_ms_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Per-member probe-RTT histogram (0.83.0): the same five
     * buckets the global pulse_probe_rtt_ms histogram uses —
     * <1, 1-4, 5-9, 10-49, >=50 ms — but per peer, as a real
     * histogram, so a scraper can compute quantiles of one
     * peer's RTTs instead of trusting its mean and max alone: a
     * peer that usually answers in under a millisecond with one
     * 60 ms probe reads differently from one that sits at 10 ms
     * all the time. One histogram per member that has answered
     * a probe, under the same rule as the last/mean/max gauges
     * — self never probes itself and a peer never heard from
     * has no series, and a dead member keeps its frozen
     * histogram until GC, like its gauges, so the shape of the
     * RTTs at suspicion stays visible after the peer is gone.
     * The sum is the sum of the sampled RTTs (the same
     * rtt_sum_ms the mean divides) and the +Inf bucket always
     * equals the _count and the probes_answered counter for the
     * same member. */
    {
        static const int64_t bounds[] = PULSE_MEMBER_RTT_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_probe_rtt_ms Direct-probe "
            "round-trip time in ms, per member, cumulative "
            "histogram.\n"
            "# TYPE pulse_member_probe_rtt_ms histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (t.members[i].rtt_ms < 0 ||
                t.members[i].rtt_samples == 0) continue;
            int counts[PULSE_MEMBER_RTT_HIST_NBOUNDS + 1];
            int64_t sum;
            int n;
            member_rtt_hist(&t.members[i], counts, &sum, &n);
            if (n == 0) continue;
            for (int b = 0; b <= PULSE_MEMBER_RTT_HIST_NBOUNDS; b++) {
                if (b < PULSE_MEMBER_RTT_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_probe_rtt_ms_bucket{member="
                        "\"%s\",le=\"%lld\"} %d\n",
                        t.members[i].id, (long long)bounds[b],
                        counts[b]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_probe_rtt_ms_bucket{member="
                        "\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[b]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_probe_rtt_ms_sum{member=\"%s\"} %lld\n"
                "pulse_member_probe_rtt_ms_count{member=\"%s\"} %d\n",
                t.members[i].id, (long long)sum, t.members[i].id,
                n) == 0;
        }
    }
    /* Per-member probe counts (0.66.0): how many direct probes
     * this node sent to each peer and how many were answered —
     * the probe success rate — as counters, one labelled sample
     * per member that has been probed, under the same rule as
     * the METRICS PROBES line: a peer probed but never answered
     * still has a sample — sent climbing, answered 0 — because
     * that is the interesting case, while a peer never probed
     * (self, which never probes itself) has none: an absent
     * series is how Prometheus says "never probed", the same as
     * the RTT gauges say "never answered". Answered always
     * equals the number of RTT samples, so the two counters
     * divide to the success rate a scraper can alert on, and a
     * dead member keeps its counters until GC, like its RTT
     * gauges, so the count is the last-known one, not a live
     * one, for a dead member. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_probes_sent_total Direct probes sent "
        "to a member.\n"
        "# TYPE pulse_member_probes_sent_total counter\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].probes_sent == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_probes_sent_total{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].probes_sent) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_probes_answered_total Direct probes "
        "answered by a member.\n"
        "# TYPE pulse_member_probes_answered_total counter\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].probes_sent == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_probes_answered_total{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].probes_answered) == 0;
    }
    /* Gossip traffic counters (0.80.0): how many messages of each
     * kind this node sent to each member and received from it, as
     * two counter families labelled by member and kind — one
     * sample per member and kind with a count above 0, so a kind
     * never exchanged has no series: an absent series is how
     * Prometheus says "never exchanged", the same as the probe
     * counters say "never probed". A scraper sums over kind for
     * the per-member total, or over member for the node total.
     * Self has series only for join and sync, when it lists
     * itself as a seed — the startup JOIN and its SYNC reply —
     * and a DEAD member keeps its series until GC, like its probe
     * counters, so the traffic that killed it stays visible after
     * it is gone. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_traffic_sent_total Gossip-protocol "
        "messages sent to a member, by kind.\n"
        "# TYPE pulse_member_traffic_sent_total counter\n") == 0;
    for (int i = 0; i < t.count; i++) {
        for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
            if (t.members[i].traffic_sent[k] == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_traffic_sent_total{member=\"%s\","
                "kind=\"%s\"} %lld\n",
                t.members[i].id, pulse_traffic_kind_name(k),
                (long long)t.members[i].traffic_sent[k]) == 0;
        }
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_traffic_recv_total Gossip-protocol "
        "messages received from a member, by kind.\n"
        "# TYPE pulse_member_traffic_recv_total counter\n") == 0;
    for (int i = 0; i < t.count; i++) {
        for (int k = 0; k < PULSE_TRAFFIC_KINDS; k++) {
            if (t.members[i].traffic_recv[k] == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_traffic_recv_total{member=\"%s\","
                "kind=\"%s\"} %lld\n",
                t.members[i].id, pulse_traffic_kind_name(k),
                (long long)t.members[i].traffic_recv[k]) == 0;
        }
    }
    /* Per-member detection latency (0.81.0): how long detection
     * took for each peer — the last, mean and worst
     * last-direct-contact -> SUSPECT latency and how many
     * suspicions the mean is over — as gauges a scraper can
     * alert on, one line per member with at least one locally
     * measured suspicion, under the same rule as JSON's
     * "detect_ms" / "detect_mean_ms" / "detect_max_ms" /
     * "detect_samples" and METRICS's DETECT line. The mean
     * cannot hide one slow detection among fast ones; the max
     * cannot. A peer never heard from before it was suspected
     * has no sample — it has no heartbeat gap to measure, never
     * a fabricated value — self never suspects itself and has
     * none either, and a DEAD member keeps its gauges until GC,
     * like its RTT gauges, so the latency that killed it stays
     * visible after it is gone. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_detect_ms Last locally measured "
        "detection latency in ms, per member — last direct "
        "contact to SUSPECT.\n"
        "# TYPE pulse_member_detect_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].detect_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_detect_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].detect_last_ms) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_detect_mean_ms Mean locally measured "
        "detection latency in ms, per member.\n"
        "# TYPE pulse_member_detect_mean_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].detect_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_detect_mean_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)member_detect_mean_ms(&t.members[i])) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_detect_max_ms Worst locally measured "
        "detection latency in ms, per member.\n"
        "# TYPE pulse_member_detect_max_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].detect_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_detect_max_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].detect_max_ms) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_detect_samples Locally measured "
        "detection latencies per member — how many suspicions "
        "the mean is over.\n"
        "# TYPE pulse_member_detect_samples gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].detect_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_detect_samples{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].detect_samples) == 0;
    }
    /* Per-member detect histogram (1.28.0). */
    {
        static const int64_t bounds[] = PULSE_MEMBER_DETECT_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_detect_latency_ms Detection latency "
            "in ms, per member, cumulative histogram.\n"
            "# TYPE pulse_member_detect_latency_ms histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (t.members[i].detect_samples == 0) continue;
            int counts[PULSE_MEMBER_DETECT_HIST_NBOUNDS + 1];
            int64_t sum;
            int n;
            member_detect_hist(&t.members[i], counts, &sum, &n);
            if (n == 0) continue;
            for (int bb = 0; bb <= PULSE_MEMBER_DETECT_HIST_NBOUNDS; bb++) {
                if (bb < PULSE_MEMBER_DETECT_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_detect_latency_ms_bucket{member="
                        "\"%s\",le=\"%lld\"} %d\n",
                        t.members[i].id, (long long)bounds[bb],
                        counts[bb]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_detect_latency_ms_bucket{member="
                        "\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[bb]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_detect_latency_ms_sum{member=\"%s\"} %lld\n"
                "pulse_member_detect_latency_ms_count{member=\"%s\"} %d\n",
                t.members[i].id, (long long)sum, t.members[i].id,
                n) == 0;
        }
    }
    /* Per-member SUSPECT -> DEAD duration (0.81.0): how long
     * each peer sat SUSPECT before the sweep declared it DEAD —
     * the last, mean and worst duration and how many deaths the
     * mean is over — as gauges a scraper can alert on, one line
     * per member with at least one locally swept death, under
     * the same rule as JSON's "suspect_dead_ms" /
     * "suspect_dead_mean_ms" / "suspect_dead_max_ms" /
     * "suspect_dead_samples" and METRICS's SUSPECTDEAD line.
     * The duration is measured from when this node marked the
     * peer SUSPECT, so a suspicion first learned from gossip
     * still gets a gauge once the sweep declares it DEAD; a
     * death learned from gossip directly adds no sample. Self
     * never suspects itself and has none, and a DEAD member
     * keeps its gauges until GC, like its detect gauges, so the
     * duration stays visible after the peer is gone. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_suspect_dead_ms Last locally "
        "measured SUSPECT to DEAD duration in ms, per member.\n"
        "# TYPE pulse_member_suspect_dead_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].suspect_dead_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_suspect_dead_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].suspect_dead_last_ms) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_suspect_dead_mean_ms Mean locally "
        "measured SUSPECT to DEAD duration in ms, per member.\n"
        "# TYPE pulse_member_suspect_dead_mean_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].suspect_dead_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_suspect_dead_mean_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)member_suspect_dead_mean_ms(&t.members[i])) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_suspect_dead_max_ms Worst locally "
        "measured SUSPECT to DEAD duration in ms, per member.\n"
        "# TYPE pulse_member_suspect_dead_max_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].suspect_dead_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_suspect_dead_max_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].suspect_dead_max_ms) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_suspect_dead_samples Locally "
        "measured SUSPECT to DEAD durations per member — how "
        "many deaths the mean is over.\n"
        "# TYPE pulse_member_suspect_dead_samples gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].suspect_dead_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_suspect_dead_samples{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].suspect_dead_samples) == 0;
    }
    /* Per-member suspect-dead histogram (1.28.0). */
    {
        static const int64_t bounds[] = PULSE_MEMBER_SUSPECT_DEAD_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_suspect_dead_latency_ms SUSPECT to DEAD duration "
            "in ms, per member, cumulative histogram.\n"
            "# TYPE pulse_member_suspect_dead_latency_ms histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (t.members[i].suspect_dead_samples == 0) continue;
            int counts[PULSE_MEMBER_DETECT_HIST_NBOUNDS + 1];
            int64_t sum;
            int n;
            member_suspect_dead_hist(&t.members[i], counts, &sum, &n);
            if (n == 0) continue;
            for (int bb = 0; bb <= PULSE_MEMBER_DETECT_HIST_NBOUNDS; bb++) {
                if (bb < PULSE_MEMBER_DETECT_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_suspect_dead_latency_ms_bucket{member="
                        "\"%s\",le=\"%lld\"} %d\n",
                        t.members[i].id, (long long)bounds[bb],
                        counts[bb]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_suspect_dead_latency_ms_bucket{member="
                        "\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[bb]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_suspect_dead_latency_ms_sum{member=\"%s\"} %lld\n"
                "pulse_member_suspect_dead_latency_ms_count{member=\"%s\"} %d\n",
                t.members[i].id, (long long)sum, t.members[i].id,
                n) == 0;
        }
    }
    /* Per-member refute latency (1.27.0): last/mean/max/samples
     * gauges plus cumulative histogram, sampled members only. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_refute_ms Last locally measured refute "
        "latency in ms, per member.\n"
        "# TYPE pulse_member_refute_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].refute_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_refute_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].refute_last_ms) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_refute_mean_ms Mean locally measured "
        "refute latency in ms, per member.\n"
        "# TYPE pulse_member_refute_mean_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].refute_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_refute_mean_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)member_refute_mean_ms(&t.members[i])) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_refute_max_ms Worst locally measured "
        "refute latency in ms, per member.\n"
        "# TYPE pulse_member_refute_max_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].refute_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_refute_max_ms{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].refute_max_ms) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_refute_samples Locally measured refute "
        "latencies per member.\n"
        "# TYPE pulse_member_refute_samples gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].refute_samples == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_refute_samples{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].refute_samples) == 0;
    }
    {
        static const int64_t bounds[] = PULSE_MEMBER_REFUTE_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_refute_latency_ms Refute latency "
            "in ms, per member, cumulative histogram.\n"
            "# TYPE pulse_member_refute_latency_ms histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (t.members[i].refute_samples == 0) continue;
            int counts[PULSE_MEMBER_REFUTE_HIST_NBOUNDS + 1];
            int64_t sum;
            int n;
            member_refute_hist(&t.members[i], counts, &sum, &n);
            if (n == 0) continue;
            for (int bb = 0; bb <= PULSE_MEMBER_REFUTE_HIST_NBOUNDS; bb++) {
                if (bb < PULSE_MEMBER_REFUTE_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_refute_latency_ms_bucket{member="
                        "\"%s\",le=\"%lld\"} %d\n",
                        t.members[i].id, (long long)bounds[bb],
                        counts[bb]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_refute_latency_ms_bucket{member="
                        "\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[bb]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_refute_latency_ms_sum{member=\"%s\"} %lld\n"
                "pulse_member_refute_latency_ms_count{member=\"%s\"} %d\n",
                t.members[i].id, (long long)sum, t.members[i].id,
                n) == 0;
        }
    }
    /* Recent probe success rate per member (0.68.0): the answered
     * / sent ratio over the last PULSE_PROBE_WINDOW direct probes
     * JSON reports as "probe_rate", as a gauge a scraper can alert
     * on — one line per member with at least one direct probe in
     * its window, two decimals like JSON. The lifetime counters
     * above divide to the lifetime rate; this gauge is the recent
     * one, so a peer that answered everything for an hour and
     * then started dropping half its probes shows it here within
     * a window instead of diluted across its lifetime. A value of
     * 0.00 is a real window with no answers, not a missing one,
     * and a dead member keeps its last window rate until GC, like
     * its RTT gauges — so the gauge is the last-known rate, not a
     * live one, for a dead member. Self and a peer never probed
     * have no line: an absent series is how Prometheus says
     * "never probed", the same as the RTT gauges say "never
     * answered". */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_probe_rate Recent direct-probe "
        "success rate per member, answered / sent over the last "
        "20 direct probes.\n"
        "# TYPE pulse_member_probe_rate gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        double rate = member_probe_rate(&t.members[i]);
        if (rate < 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_probe_rate{member=\"%s\"} %.2f\n",
            t.members[i].id, rate) == 0;
    }
    /* Cluster probe-rate histogram (1.34.0): the per-member
     * gauges above as one cumulative histogram over current live
     * windowed rates -- pulse_probe_rate, le 0.5/0.75/0.9/0.95/1/
     * +Inf (same bounds as pulse_member_probe_rate_history, so
     * current and sampled rates read on one scale), _sum the
     * rates summed to two decimals like the gauges, _count the
     * members counted (non-self, at least one probe in the
     * window, DEAD until GC), so a scraper can alert on the
     * share of the cluster below a rate bound without aggregating
     * every member series. Always emitted, all zeros before any
     * probe; raw buckets are successive differences, matching
     * JSON/METRICS. Snapshot at scrape time, not lifetime
     * observations and not the sampled history. */
    {
        static const double bounds[] = PULSE_PROBE_RATE_HIST_BOUNDS;
        int64_t raw[PULSE_PROBE_RATE_HIST_BUCKETS];
        double sum = 0.0;
        int n = member_probe_rate_hist(&t, hooks->self_id, raw, &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_probe_rate Current direct-probe success "
            "rates across members.\n"
            "# TYPE pulse_probe_rate histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_PROBE_RATE_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_probe_rate_bucket{le=\"%g\"} %lld\n",
                bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_PROBE_RATE_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_probe_rate_bucket{le=\"+Inf\"} %lld\n"
            "pulse_probe_rate_sum %.2f\n"
            "pulse_probe_rate_count %d\n",
            (long long)cum, sum, n) == 0;
    }
    /* Suspicion age per member (0.58.0): how long each SUSPECT
     * member has been suspected, in ms — the same value JSON
     * reports as "suspect_ms" and METRICS as a SUSPECT line — as
     * a gauge a scraper can alert on, one line per SUSPECT
     * member. ALIVE and DEAD members have no line: an absent
     * series is how Prometheus says "not suspected", the same as
     * the RTT gauges say "never probed". The gauge grows while
     * the member sits SUSPECT and disappears the moment it
     * revives or goes DEAD, so a scraper can alert on a suspicion
     * nearing the suspect timeout instead of only on the DEAD
     * transition. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_suspect_ms How long a member has been "
        "suspected, in ms, per member.\n"
        "# TYPE pulse_member_suspect_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        int64_t age = member_suspect_age_ms(&t.members[i], now);
        if (age < 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_suspect_ms{member=\"%s\"} %lld\n",
            t.members[i].id, (long long)age) == 0;
    }
    /* Cluster suspect-age histogram (1.33.0): the per-member
     * gauges above as one cumulative histogram over current
     * suspicion ages -- pulse_suspect_age_ms, le 50/100/200/300/
     * 1000/+Inf, _sum the ages summed, _count the SUSPECT
     * members counted (non-self), so a scraper can alert on the
     * share of suspicions nearing/past the suspect timeout
     * without aggregating every member series. Always emitted,
     * all zeros when nobody is suspected; raw buckets are
     * successive differences, matching JSON/METRICS. Snapshot
     * at scrape time, not lifetime observations. */
    {
        static const int64_t bounds[] = PULSE_SUSPECT_HIST_BOUNDS;
        int64_t raw[PULSE_SUSPECT_HIST_BUCKETS];
        int64_t sum_ms = 0;
        int n = member_suspect_age_hist(&t, hooks->self_id, now,
                                        raw, &sum_ms);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_suspect_age_ms Current suspicion ages "
            "across SUSPECT members, in ms.\n"
            "# TYPE pulse_suspect_age_ms histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_SUSPECT_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_suspect_age_ms_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_SUSPECT_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_suspect_age_ms_bucket{le=\"+Inf\"} %lld\n"
            "pulse_suspect_age_ms_sum %lld\n"
            "pulse_suspect_age_ms_count %d\n",
            (long long)cum, (long long)sum_ms, n) == 0;
    }
    /* Time since last contact per member (0.59.0): how long since
     * this node last heard from each member, in ms — the same
     * value JSON reports as "last_seen_ms" and METRICS as a
     * LASTSEEN line — as a gauge a scraper can alert on, one line
     * per member heard from. Self is excluded (its last_seen is
     * just startup time) and a peer never heard from has no line:
     * an absent series is how Prometheus says "never heard from",
     * the same as the RTT gauges say "never probed". A live
     * peer's gauge stays under a few probe intervals; a dying
     * peer's climbs toward the suspect timeout, and a DEAD
     * member's keeps growing until GC, so a scraper can alert on
     * a peer going quiet before the suspicion even fires. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_last_seen_ms How long since this node "
        "last heard from a member, in ms, per member.\n"
        "# TYPE pulse_member_last_seen_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
        int64_t age = member_last_seen_age_ms(&t.members[i], now);
        if (age < 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_last_seen_ms{member=\"%s\"} %lld\n",
            t.members[i].id, (long long)age) == 0;
    }
    /* Cluster last-seen-age histogram (1.32.0): the per-member
     * gauges above as one cumulative histogram over current ages
     * -- pulse_last_seen_age_ms, le 100/500/1000/5000/30000/
     * +Inf (same bounds as pulse_last_gossip_age_ms), _sum the
     * ages summed, _count the members counted (non-self, heard
     * from, DEAD until GC), so a scraper can alert on the share
     * of the cluster past a silence bound without aggregating
     * every member series. Always emitted, all zeros before any
     * contact, like the global latency histograms; raw buckets
     * are successive differences, matching JSON/METRICS. A
     * snapshot of current ages at scrape time, not lifetime
     * observations. */
    {
        static const int64_t bounds[] = PULSE_LAST_SEEN_HIST_BOUNDS;
        int64_t raw[PULSE_LAST_SEEN_HIST_BUCKETS];
        int64_t sum_ms = 0;
        int n = member_last_seen_age_hist(&t, hooks->self_id, now,
                                          raw, &sum_ms);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_last_seen_age_ms Current last-contact "
            "ages across members, in ms.\n"
            "# TYPE pulse_last_seen_age_ms histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_LAST_SEEN_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_last_seen_age_ms_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_LAST_SEEN_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_last_seen_age_ms_bucket{le=\"+Inf\"} %lld\n"
            "pulse_last_seen_age_ms_sum %lld\n"
            "pulse_last_seen_age_ms_count %d\n",
            (long long)cum, (long long)sum_ms, n) == 0;
    }
    /* Time since last gossip per member (0.90.0): how long since
     * this node last received a GOSSIP, SYNC or JOIN datagram
     * from each member, in ms — the same value JSON reports as
     * "last_gossip_ms" and METRICS as a LASTGOSSIP line — as a
     * gauge a scraper can alert on, one line per member heard
     * gossiping from. Self is excluded (it never gossips to
     * itself) and a peer never heard gossiping from has no line:
     * an absent series is how Prometheus says "never heard
     * gossiping from", the same as the last-seen gauge says
     * "never heard from". A live peer's gauge stays under a few
     * gossip rounds; a stalled peer's climbs toward the
     * gossip-stall threshold while its last-seen gauge stays
     * flat, and a DEAD member's keeps growing until GC, so a
     * scraper can alert on a peer that stopped gossiping before
     * the STALL warning even fires. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_last_gossip_ms How long since this node "
        "last received gossip from a member, in ms, per member.\n"
        "# TYPE pulse_member_last_gossip_ms gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
        int64_t age = member_last_gossip_age_ms(&t.members[i], now);
        if (age < 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_last_gossip_ms{member=\"%s\"} %lld\n",
            t.members[i].id, (long long)age) == 0;
    }
    /* Cluster last-gossip-age histogram (1.31.0): the per-member
     * gauges above as one cumulative histogram over current ages
     * -- pulse_last_gossip_age_ms, le 100/500/1000/5000/30000/
     * +Inf, _sum the ages summed, _count the members counted
     * (non-self, heard gossiping from, DEAD until GC), so a
     * scraper can alert on the share of the cluster past a stall
     * bound without aggregating every member series. Always
     * emitted, all zeros before any gossip arrives, like the
     * global latency histograms; raw buckets are successive
     * differences, matching JSON/METRICS. A snapshot of current
     * ages at scrape time, not lifetime observations. */
    {
        static const int64_t bounds[] = PULSE_LAST_GOSSIP_HIST_BOUNDS;
        int64_t raw[PULSE_LAST_GOSSIP_HIST_BUCKETS];
        int64_t sum_ms = 0;
        int n = member_last_gossip_age_hist(&t, hooks->self_id, now,
                                            raw, &sum_ms);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_last_gossip_age_ms Current last-gossip "
            "ages across members, in ms.\n"
            "# TYPE pulse_last_gossip_age_ms histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_LAST_GOSSIP_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_last_gossip_age_ms_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_LAST_GOSSIP_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_last_gossip_age_ms_bucket{le=\"+Inf\"} %lld\n"
            "pulse_last_gossip_age_ms_sum %lld\n"
            "pulse_last_gossip_age_ms_count %d\n",
            (long long)cum, (long long)sum_ms, n) == 0;
    }
    /* Phi per member (0.42.0): the failure-detector value JSON
     * reports as "phi" per member, as a gauge a scraper can alert
     * on — one line per member that has a phi, under the same
     * rule as JSON: phi mode on, not self, heartbeat history with
     * at least PULSE_PHI_MIN_SAMPLES intervals. Self has no phi
     * history and a peer never heard from has none either, so
     * both are absent; a node without --phi-accrual emits no
     * pulse_member_phi line at all. The value is the live phi at
     * scrape time, two decimals like JSON, so it rises as a peer
     * goes quiet — a scraper can alert well before the threshold
     * suspicion fires. A member that goes DEAD keeps its last
     * heartbeat, so its phi keeps growing until GC, the same as
     * JSON reports it. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_phi Phi-accrual failure-detector "
        "value, per member.\n"
        "# TYPE pulse_member_phi gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (!phi_on || strcmp(t.members[i].id, hooks->self_id) == 0 ||
            !t.members[i].phi.have_last ||
            t.members[i].phi.count < PULSE_PHI_MIN_SAMPLES) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_phi{member=\"%s\"} %.2f\n",
            t.members[i].id, phi_value(&t.members[i].phi, now)) == 0;
    }
    /* Effective phi threshold per member (1.75.0): the adaptive
     * bar each peer is judged against, as a gauge a scraper can
     * alert pulse_member_phi against -- the same value and gate
     * JSON reports per member (1.1.0), WATCH SNAPSHOT trails
     * live (1.73.0) and METRICS carries as PHITHRESHOLDEFFECTIVE
     * (1.74.0): --phi-adaptive and phi mode on, non-self. Unlike
     * pulse_member_phi it needs no heartbeat history: a peer with
     * none yet carries the configured floor (pulse_phi_threshold),
     * since the floor is the threshold that would fire, and a
     * DEAD member keeps its last bar until GC. Absent entirely --
     * HELP/TYPE included, never a fabricated zero -- when not
     * adapting, so an alert comparing phi to this gauge only
     * exists where the adaptive bar is real. */
    if (phi_on && hooks->phi_adaptive &&
        hooks->phi_adaptive(hooks->ctx)) {
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_threshold_effective Effective "
            "(adaptive) phi suspicion threshold, per member.\n"
            "# TYPE pulse_member_phi_threshold_effective gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_threshold_effective{member=\"%s\"} "
                "%.2f\n",
                t.members[i].id,
                phi_adaptive_threshold(
                    phi_threshold_or_default(hooks),
                    t.members[i].phi.healthy_max)) == 0;
        }
    }
    /* Cluster effective-threshold histogram (1.76.0): the
     * per-member gauges above as one cumulative histogram over
     * current adaptive bars -- pulse_phi_threshold_effective,
     * le 2/4/6/8/10/+Inf (8 the default floor, (8,10] a lifted
     * bar, >10 a floor configured above the default), _sum the
     * bars summed to two decimals like the gauges, _count the
     * members counted (every non-self member, no heartbeat
     * history needed, DEAD until GC), so a scraper can alert
     * on the share of the cluster judged above the floor
     * without aggregating every member series. Always emitted
     * like pulse_phi below, all zeros when not adapting (the
     * per-member gauge above is absent then); raw buckets are
     * successive differences, matching JSON/METRICS. Snapshot
     * at scrape time, not lifetime observations. */
    {
        static const double bounds[] =
            PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BOUNDS;
        int64_t raw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BUCKETS];
        double sum = 0.0;
        int n = (phi_on && hooks->phi_adaptive &&
                 hooks->phi_adaptive(hooks->ctx))
            ? member_phi_threshold_effective_hist(
                  &t, hooks->self_id,
                  phi_threshold_or_default(hooks), raw, &sum)
            : (memset(raw, 0, sizeof raw), 0);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_phi_threshold_effective Current "
            "effective (adaptive) phi thresholds across members.\n"
            "# TYPE pulse_phi_threshold_effective histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS;
             b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_phi_threshold_effective_bucket{le=\"%g\"} "
                "%lld\n",
                bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_phi_threshold_effective_bucket{le=\"+Inf\"} %lld\n"
            "pulse_phi_threshold_effective_sum %.2f\n"
            "pulse_phi_threshold_effective_count %d\n",
            (long long)cum, sum, n) == 0;
    }
    /* Cluster envelope-headroom histogram (1.77.0): the
     * per-member headroom (effective bar minus healthy
     * envelope) as one cumulative histogram --
     * pulse_phi_envelope_headroom, le 2/3/4/6/8/+Inf (<=2
     * the 2.0 margin itself, an envelope-driven bar; >8 a
     * floor configured above the default), _sum the
     * headrooms summed to two decimals, _count the members
     * counted (every non-self member, no heartbeat history
     * needed, DEAD until GC), so a scraper can alert on
     * the share of the cluster judged at its own margin
     * without aggregating every member series. Always
     * emitted like pulse_phi_threshold_effective above,
     * all zeros when not adapting; raw buckets are
     * successive differences, matching JSON/METRICS.
     * Snapshot at scrape time, not lifetime observations. */
    {
        static const double bounds[] =
            PULSE_PHI_ENVELOPE_HEADROOM_HIST_BOUNDS;
        int64_t raw[PULSE_PHI_ENVELOPE_HEADROOM_HIST_BUCKETS];
        double sum = 0.0;
        int n = (phi_on && hooks->phi_adaptive &&
                 hooks->phi_adaptive(hooks->ctx))
            ? member_phi_envelope_headroom_hist(
                  &t, hooks->self_id,
                  phi_threshold_or_default(hooks), raw, &sum)
            : (memset(raw, 0, sizeof raw), 0);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_phi_envelope_headroom Current "
            "envelope headroom (effective phi threshold minus "
            "healthy envelope) across members.\n"
            "# TYPE pulse_phi_envelope_headroom histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0;
             b < PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_phi_envelope_headroom_bucket{le=\"%g\"} "
                "%lld\n",
                bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_phi_envelope_headroom_bucket{le=\"+Inf\"} %lld\n"
            "pulse_phi_envelope_headroom_sum %.2f\n"
            "pulse_phi_envelope_headroom_count %d\n",
            (long long)cum, sum, n) == 0;
    }
    /* Cluster phi histogram (1.35.0): the per-member gauges
     * above as one cumulative histogram over current live phi
     * values -- pulse_phi, le 0.5/1/2/4/8/+Inf (same bounds as
     * pulse_member_phi_history, so current and sampled phi read
     * on one scale), _sum the phi values summed to two decimals
     * like the gauges, _count the members counted (non-self,
     * heartbeat history, DEAD until GC), so a scraper can alert
     * on the share of the cluster past a phi bound without
     * aggregating every member series. Always emitted, all
     * zeros with phi mode off or before any heartbeat history;
     * raw buckets are successive differences, matching
     * JSON/METRICS. Snapshot at scrape time, not lifetime
     * observations and not the sampled history. */
    {
        static const double bounds[] = PULSE_PHI_HIST_BOUNDS;
        int64_t raw[PULSE_PHI_HIST_BUCKETS];
        double sum = 0.0;
        int n = phi_on
            ? member_phi_hist(&t, hooks->self_id, now, raw, &sum)
            : (memset(raw, 0, sizeof raw), 0);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_phi Current phi values across members.\n"
            "# TYPE pulse_phi histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_PHI_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_phi_bucket{le=\"%g\"} %lld\n",
                bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_PHI_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_phi_bucket{le=\"+Inf\"} %lld\n"
            "pulse_phi_sum %.2f\n"
            "pulse_phi_count %d\n",
            (long long)cum, sum, n) == 0;
    }
    /* Phi history per member (0.51.0): the last 16 sampled phi
     * values JSON reports as "phi_history", as gauges a scraper
     * can alert on — the latest sampled phi (the most recent
     * probe-cycle sample, not the live value recomputed at scrape
     * time), the max over the window, and how many samples the
     * window holds (1-16). Same rule as pulse_member_phi: phi
     * mode on, not self, heartbeat history with at least
     * PULSE_PHI_MIN_SAMPLES intervals — and at least one sample
     * taken, so a peer with history but no sample yet has no
     * lines; a member that goes DEAD keeps its frozen history,
     * so its gauges stay at the last-known values until GC, like
     * the live phi gauge. The samples gauge says whether the
     * latest/max are real, the same convention as the latency
     * groups' samples gauges. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_phi_history_latest Latest sampled "
        "phi in the member's phi history.\n"
        "# TYPE pulse_member_phi_history_latest gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (!phi_on || strcmp(t.members[i].id, hooks->self_id) == 0 ||
            !t.members[i].phi.have_last ||
            t.members[i].phi.count < PULSE_PHI_MIN_SAMPLES) continue;
        double latest, mx;
        int n;
        phi_history_stats(&t.members[i].phi, &latest, &mx, &n);
        if (n == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_phi_history_latest{member=\"%s\"} %.2f\n",
            t.members[i].id, latest) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_phi_history_max Max sampled phi in "
        "the member's phi history.\n"
        "# TYPE pulse_member_phi_history_max gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (!phi_on || strcmp(t.members[i].id, hooks->self_id) == 0 ||
            !t.members[i].phi.have_last ||
            t.members[i].phi.count < PULSE_PHI_MIN_SAMPLES) continue;
        double latest, mx;
        int n;
        phi_history_stats(&t.members[i].phi, &latest, &mx, &n);
        if (n == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_phi_history_max{member=\"%s\"} %.2f\n",
            t.members[i].id, mx) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_phi_history_samples Samples in the "
        "member's phi history (at most 16).\n"
        "# TYPE pulse_member_phi_history_samples gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (!phi_on || strcmp(t.members[i].id, hooks->self_id) == 0 ||
            !t.members[i].phi.have_last ||
            t.members[i].phi.count < PULSE_PHI_MIN_SAMPLES) continue;
        double latest, mx;
        int n;
        phi_history_stats(&t.members[i].phi, &latest, &mx, &n);
        if (n == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_phi_history_samples{member=\"%s\"} %d\n",
            t.members[i].id, n) == 0;
    }
    /* Phi history histogram per member (0.52.0): the same 16
     * sampled phi values the gauges above summarise, as a real
     * histogram — cumulative buckets at le 0.5, 1, 2, 4, 8 and
     * +Inf, plus _sum and _count — so a scraper can compute
     * quantiles of a peer's phi history instead of trusting the
     * latest and max alone: a peer that spent most of its window
     * near 0 with one spike to 7.9 reads differently from one
     * that climbed steadily. Same rule as the history gauges:
     * phi mode on, not self, heartbeat history with at least
     * PULSE_PHI_MIN_SAMPLES intervals, and at least one sample
     * taken; a member that goes DEAD keeps its frozen histogram
     * until GC, like its gauges, so the shape of the rise at
     * suspicion stays visible after the peer is gone. The sum is
     * the sum of the sampled values to two decimals like the
     * gauges, and the +Inf bucket always equals the samples
     * gauge for the same member. */
    {
        static const double bounds[] = PULSE_PHI_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_history Sampled phi values "
            "in the member's phi history, cumulative histogram.\n"
            "# TYPE pulse_member_phi_history histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (!phi_on ||
                strcmp(t.members[i].id, hooks->self_id) == 0 ||
                !t.members[i].phi.have_last ||
                t.members[i].phi.count < PULSE_PHI_MIN_SAMPLES)
                continue;
            int counts[PULSE_PHI_HIST_NBOUNDS + 1];
            double sum;
            int n;
            phi_history_hist(&t.members[i].phi, bounds,
                             PULSE_PHI_HIST_NBOUNDS, counts, &sum, &n);
            if (n == 0) continue;
            for (int b = 0; b <= PULSE_PHI_HIST_NBOUNDS; b++) {
                if (b < PULSE_PHI_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_phi_history_bucket{member="
                        "\"%s\",le=\"%g\"} %d\n",
                        t.members[i].id, bounds[b], counts[b]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_phi_history_bucket{member="
                        "\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[b]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_history_sum{member=\"%s\"} %.2f\n"
                "pulse_member_phi_history_count{member=\"%s\"} %d\n",
                t.members[i].id, sum, t.members[i].id, n) == 0;
        }
    }
    /* Effective-threshold history per member (1.79.0): the
     * sampled bars JSON reports as
     * "phi_threshold_effective_history" (1.78.0), as gauges
     * plus a histogram a scraper can alert on -- latest /
     * max / samples and cumulative buckets at the cluster
     * histogram's le 2/4/6/8/10/+Inf with _sum/_count, the
     * phi_history treatment (0.51.0/0.52.0) for the adaptive
     * bar, after pulse_member_phi_history. Same gate as the
     * live gauge: --phi-adaptive and phi mode on, non-self,
     * at least one sample (no heartbeat history needed);
     * SUSPECT/DEAD keep the frozen summary until GC. Absent
     * entirely -- HELP/TYPE included, never a fabricated
     * zero -- when not adapting. */
    if (phi_on && hooks->phi_adaptive &&
        hooks->phi_adaptive(hooks->ctx)) {
        static const double bounds[] =
            PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_threshold_effective_history_latest "
            "Latest sampled effective (adaptive) phi threshold in "
            "the member's history.\n"
            "# TYPE pulse_member_phi_threshold_effective_history_latest "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            double latest, mx;
            int n;
            member_phi_threshold_effective_history_stats(
                &t.members[i], &latest, &mx, &n);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_threshold_effective_history_latest"
                "{member=\"%s\"} %.2f\n",
                t.members[i].id, latest) == 0;
        }
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_threshold_effective_history_max "
            "Max sampled effective (adaptive) phi threshold in "
            "the member's history.\n"
            "# TYPE pulse_member_phi_threshold_effective_history_max "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            double latest, mx;
            int n;
            member_phi_threshold_effective_history_stats(
                &t.members[i], &latest, &mx, &n);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_threshold_effective_history_max"
                "{member=\"%s\"} %.2f\n",
                t.members[i].id, mx) == 0;
        }
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_threshold_effective_history_samples "
            "Samples in the member's effective-threshold history "
            "(at most 16).\n"
            "# TYPE pulse_member_phi_threshold_effective_history_samples "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            double latest, mx;
            int n;
            member_phi_threshold_effective_history_stats(
                &t.members[i], &latest, &mx, &n);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_threshold_effective_history_samples"
                "{member=\"%s\"} %d\n",
                t.members[i].id, n) == 0;
        }
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_threshold_effective_history "
            "Sampled effective (adaptive) phi thresholds in the "
            "member's history, cumulative histogram.\n"
            "# TYPE pulse_member_phi_threshold_effective_history "
            "histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            int counts[PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS + 1];
            double sum;
            int n;
            member_phi_threshold_effective_history_hist(
                &t.members[i], bounds,
                PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS, counts,
                &sum, &n);
            if (n == 0) continue;
            for (int b = 0;
                 b <= PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS; b++) {
                if (b < PULSE_PHI_THRESHOLD_EFFECTIVE_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_phi_threshold_effective_history"
                        "_bucket{member=\"%s\",le=\"%g\"} %d\n",
                        t.members[i].id, bounds[b], counts[b]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_phi_threshold_effective_history"
                        "_bucket{member=\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[b]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_threshold_effective_history_sum"
                "{member=\"%s\"} %.2f\n"
                "pulse_member_phi_threshold_effective_history_count"
                "{member=\"%s\"} %d\n",
                t.members[i].id, sum, t.members[i].id, n) == 0;
        }
    }
    /* Envelope-headroom history per member (1.83.0): the
     * sampled headrooms JSON reports as
     * "phi_envelope_headroom_history" (1.82.0), as gauges
     * plus a histogram -- latest / min / samples and
     * cumulative buckets at the cluster headroom le
     * 2/3/4/6/8/+Inf with _sum/_count, the
     * threshold-history treatment (1.79.0) with minimum
     * instead of maximum (headroom fails downward; min
     * exactly 2.00 is a peer judged at its margin), after
     * pulse_member_phi_threshold_effective_history. Same
     * gate: --phi-adaptive and phi mode on, non-self, at
     * least one sample; SUSPECT/DEAD frozen until GC.
     * Absent entirely -- HELP/TYPE included -- when not
     * adapting. */
    if (phi_on && hooks->phi_adaptive &&
        hooks->phi_adaptive(hooks->ctx)) {
        static const double bounds[] =
            PULSE_PHI_ENVELOPE_HEADROOM_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_envelope_headroom_history_latest "
            "Latest sampled envelope headroom (effective phi "
            "threshold minus healthy envelope) in the member's "
            "history.\n"
            "# TYPE pulse_member_phi_envelope_headroom_history_latest "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            double latest, mn;
            int n;
            member_phi_envelope_headroom_history_stats(
                &t.members[i], &latest, &mn, &n);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_envelope_headroom_history_latest"
                "{member=\"%s\"} %.2f\n",
                t.members[i].id, latest) == 0;
        }
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_envelope_headroom_history_min "
            "Min sampled envelope headroom in the member's "
            "history.\n"
            "# TYPE pulse_member_phi_envelope_headroom_history_min "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            double latest, mn;
            int n;
            member_phi_envelope_headroom_history_stats(
                &t.members[i], &latest, &mn, &n);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_envelope_headroom_history_min"
                "{member=\"%s\"} %.2f\n",
                t.members[i].id, mn) == 0;
        }
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_envelope_headroom_history_samples "
            "Samples in the member's envelope-headroom history "
            "(at most 16).\n"
            "# TYPE pulse_member_phi_envelope_headroom_history_samples "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            double latest, mn;
            int n;
            member_phi_envelope_headroom_history_stats(
                &t.members[i], &latest, &mn, &n);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_envelope_headroom_history_samples"
                "{member=\"%s\"} %d\n",
                t.members[i].id, n) == 0;
        }
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_envelope_headroom_history "
            "Sampled envelope headrooms in the member's "
            "history, cumulative histogram.\n"
            "# TYPE pulse_member_phi_envelope_headroom_history "
            "histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            int counts[PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS + 1];
            double sum;
            int n;
            member_phi_envelope_headroom_history_hist(
                &t.members[i], bounds,
                PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS, counts,
                &sum, &n);
            if (n == 0) continue;
            for (int b = 0;
                 b <= PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS; b++) {
                if (b < PULSE_PHI_ENVELOPE_HEADROOM_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_phi_envelope_headroom_history"
                        "_bucket{member=\"%s\",le=\"%g\"} %d\n",
                        t.members[i].id, bounds[b], counts[b]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_phi_envelope_headroom_history"
                        "_bucket{member=\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[b]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_envelope_headroom_history_sum"
                "{member=\"%s\"} %.2f\n"
                "pulse_member_phi_envelope_headroom_history_count"
                "{member=\"%s\"} %d\n",
                t.members[i].id, sum, t.members[i].id, n) == 0;
        }
    }
    /* Time-at-margin per member (1.87.0): the count/share
     * JSON reports as
     * "phi_envelope_headroom_margin_samples" / "_share"
     * (1.86.0) and METRICS as PHIENVELOPEHEADROOMMARGIN,
     * as margin_samples / margin_share gauges after
     * pulse_member_phi_envelope_headroom_history -- share
     * to four decimals like JSON, exact for the 16-sample
     * ring, so a scraper can alert on a peer living at
     * its 2.0 margin. Same gate: --phi-adaptive and phi
     * mode on, non-self, at least one sample;
     * SUSPECT/DEAD frozen until GC. Absent entirely --
     * HELP/TYPE included -- when not adapting. */
    if (phi_on && hooks->phi_adaptive &&
        hooks->phi_adaptive(hooks->ctx)) {
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_envelope_headroom_margin_samples "
            "Sampled envelope headrooms at the 2.0 adaptive "
            "margin in the member's history.\n"
            "# TYPE pulse_member_phi_envelope_headroom_margin_samples "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            int margin_samples, n;
            double share;
            member_phi_envelope_headroom_time_at_margin(
                &t.members[i], &margin_samples, &n, &share);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_envelope_headroom_margin_samples"
                "{member=\"%s\"} %d\n",
                t.members[i].id, margin_samples) == 0;
        }
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_phi_envelope_headroom_margin_share "
            "Share of sampled envelope headrooms at the 2.0 "
            "adaptive margin in the member's history.\n"
            "# TYPE pulse_member_phi_envelope_headroom_margin_share "
            "gauge\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            int margin_samples, n;
            double share;
            member_phi_envelope_headroom_time_at_margin(
                &t.members[i], &margin_samples, &n, &share);
            if (n == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_phi_envelope_headroom_margin_share"
                "{member=\"%s\"} %.4f\n",
                t.members[i].id, share) == 0;
        }
    }
    /* Cluster time at margin (1.89.0): the per-member
     * sampled windows above aggregated cluster-wide as
     * pulse_phi_envelope_headroom_margin_members /
     * _margin_samples / _total_samples / _share gauges
     * after the
     * per-member margin gauges -- sampled non-self members,
     * exact-margin samples and every sampled headroom summed
     * over their windows, share to four decimals like JSON,
     * so a scraper can alert on how much of the cluster is
     * judged at its 2.0 margin without aggregating every
     * member series. Sampled members only; SUSPECT/DEAD
     * frozen until GC; self excluded. Always emitted like
     * the cluster histograms, all zeros when not adapting
     * (the per-member gauges above are absent then). Same
     * values JSON reports as
     * metrics.phi_envelope_headroom_margin and METRICS as
     * PHIENVELOPEHEADROOMMARGINHIST. */
    {
        int members = 0, margin_samples = 0, samples = 0;
        double share = 0.0;
        if (phi_on && hooks->phi_adaptive &&
            hooks->phi_adaptive(hooks->ctx))
            members = member_phi_envelope_headroom_margin_cluster(
                &t, hooks->self_id, &margin_samples, &samples,
                &share);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_phi_envelope_headroom_margin_members "
            "Sampled members in the cluster time-at-margin "
            "aggregate.\n"
            "# TYPE pulse_phi_envelope_headroom_margin_members "
            "gauge\n"
            "pulse_phi_envelope_headroom_margin_members %d\n"
            "# HELP pulse_phi_envelope_headroom_margin_samples "
            "Sampled envelope headrooms at the 2.0 adaptive "
            "margin, summed across sampled members.\n"
            "# TYPE pulse_phi_envelope_headroom_margin_samples "
            "gauge\n"
            "pulse_phi_envelope_headroom_margin_samples %d\n"
            "# HELP pulse_phi_envelope_headroom_margin_total_samples "
            "Sampled envelope headrooms summed across sampled "
            "members.\n"
            "# TYPE pulse_phi_envelope_headroom_margin_total_samples "
            "gauge\n"
            "pulse_phi_envelope_headroom_margin_total_samples %d\n"
            "# HELP pulse_phi_envelope_headroom_margin_share "
            "Share of sampled envelope headrooms at the 2.0 "
            "adaptive margin, across sampled members.\n"
            "# TYPE pulse_phi_envelope_headroom_margin_share "
            "gauge\n"
            "pulse_phi_envelope_headroom_margin_share %.4f\n",
            members, margin_samples, samples, share) == 0;
    }
    /* Probe-rate history per member (0.74.0): the last 16 sampled
     * windowed probe success rates JSON reports as
     * "probe_rate_history", as gauges a scraper can alert on —
     * the latest sampled rate (the most recent probe-cycle
     * sample, not the live value recomputed at scrape time), the
     * minimum over the window, and how many samples the window
     * holds (1-16). The mirror of the phi-history gauges, but
     * the minimum instead of the maximum: a probe rate fails
     * downward, so the worst sample is the lowest one, and a
     * scraper can alert on a rate that fell and recovered without
     * polling JSON. Same rule as the live pulse_member_probe_rate
     * gauge, minus the phi-mode gate: not self, and at least one
     * sample taken, so a peer no probe cycle has sampled yet has
     * no lines; a member that goes DEAD keeps its frozen history,
     * so its gauges stay at the last-known values until GC, like
     * the live rate gauge. The samples gauge says whether the
     * latest/min are real, the same convention as the latency
     * groups' samples gauges. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_probe_rate_history_latest Latest "
        "sampled probe success rate in the member's probe-rate "
        "history.\n"
        "# TYPE pulse_member_probe_rate_history_latest gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
        double latest, mn;
        int n;
        member_probe_rate_history_stats(&t.members[i], &latest, &mn, &n);
        if (n == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_probe_rate_history_latest{member=\"%s\"} "
            "%.2f\n",
            t.members[i].id, latest) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_probe_rate_history_min Minimum "
        "sampled probe success rate in the member's probe-rate "
        "history.\n"
        "# TYPE pulse_member_probe_rate_history_min gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
        double latest, mn;
        int n;
        member_probe_rate_history_stats(&t.members[i], &latest, &mn, &n);
        if (n == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_probe_rate_history_min{member=\"%s\"} "
            "%.2f\n",
            t.members[i].id, mn) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_probe_rate_history_samples Samples "
        "in the member's probe-rate history (at most 16).\n"
        "# TYPE pulse_member_probe_rate_history_samples gauge\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
        double latest, mn;
        int n;
        member_probe_rate_history_stats(&t.members[i], &latest, &mn, &n);
        if (n == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_probe_rate_history_samples{member=\"%s\"} "
            "%d\n",
            t.members[i].id, n) == 0;
    }
    /* Probe-rate history histogram per member (0.74.0): the same
     * 16 sampled rates the gauges above summarise, as a real
     * histogram — cumulative buckets at le 0.5, 0.75, 0.9, 0.95
     * and 1.0, plus _sum and _count — so a scraper can compute
     * quantiles of a peer's rate history instead of trusting the
     * latest and minimum alone: a peer that spent most of its
     * window at 1.00 with one dip to 0.40 reads differently from
     * one that slid steadily down. Same rule as the history
     * gauges: not self, and at least one sample taken; a member
     * that goes DEAD keeps its frozen histogram until GC, like
     * its gauges, so the shape of the fall at suspicion stays
     * visible after the peer is gone. The sum is the sum of the
     * sampled rates to two decimals like the gauges, and the
     * +Inf bucket always equals the samples gauge for the same
     * member. */
    {
        static const double bounds[] = PULSE_PROBE_RATE_HIST_BOUNDS;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_member_probe_rate_history Sampled probe "
            "success rates in the member's probe-rate history, "
            "cumulative histogram.\n"
            "# TYPE pulse_member_probe_rate_history histogram\n") == 0;
        for (int i = 0; i < t.count; i++) {
            if (strcmp(t.members[i].id, hooks->self_id) == 0) continue;
            int counts[PULSE_PROBE_RATE_HIST_NBOUNDS + 1];
            double sum;
            int n;
            member_probe_rate_history_hist(&t.members[i], bounds,
                PULSE_PROBE_RATE_HIST_NBOUNDS, counts, &sum, &n);
            if (n == 0) continue;
            for (int b = 0; b <= PULSE_PROBE_RATE_HIST_NBOUNDS; b++) {
                if (b < PULSE_PROBE_RATE_HIST_NBOUNDS) {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_probe_rate_history_bucket{member="
                        "\"%s\",le=\"%g\"} %d\n",
                        t.members[i].id, bounds[b], counts[b]) == 0;
                } else {
                    ok &= prom_add(&buf, &cap, &used,
                        "pulse_member_probe_rate_history_bucket{member="
                        "\"%s\",le=\"+Inf\"} %d\n",
                        t.members[i].id, counts[b]) == 0;
                }
            }
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_probe_rate_history_sum{member=\"%s\"} "
                "%.2f\n"
                "pulse_member_probe_rate_history_count{member=\"%s\"} "
                "%d\n",
                t.members[i].id, sum, t.members[i].id, n) == 0;
        }
    }
    /* Flap counter per member (0.75.0): how many completed
     * ALIVE -> SUSPECT -> ALIVE / DEAD cycles each member has
     * had, as a counter — the same value JSON reports as
     * "flap_count" and METRICS as a FLAP line — plus how many
     * of those completed in the last 10 minutes as a gauge, so
     * a scraper can alert on a member flapping right now
     * instead of only on a lifetime count that never falls. One
     * labelled sample per member with at least one flap, under
     * the same rule as the PROBES counters: a peer that never
     * flapped (self, which never suspects itself) has no sample
     * — an absent series is how Prometheus says "never flapped"
     * — and a dead member keeps its count and gauge until GC,
     * like its probe counters, so the flaps that killed it stay
     * visible after it is gone. The gauge saturates at 16: the
     * ring only holds the last 16 flap times, so a peer
     * flapping more than 16 times in 10 minutes still reads 16
     * recent while the counter keeps growing. */
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_flap_count_total Completed "
        "ALIVE -> SUSPECT -> ALIVE / DEAD cycles per member.\n"
        "# TYPE pulse_member_flap_count_total counter\n") == 0;
    for (int i = 0; i < t.count; i++) {
        if (t.members[i].flap_count == 0) continue;
        ok &= prom_add(&buf, &cap, &used,
            "pulse_member_flap_count_total{member=\"%s\"} %lld\n",
            t.members[i].id,
            (long long)t.members[i].flap_count) == 0;
    }
    ok &= prom_add(&buf, &cap, &used,
        "# HELP pulse_member_flaps_10m Flap cycles completed in "
        "the last 10 minutes, per member (at most 16).\n"
        "# TYPE pulse_member_flaps_10m gauge\n") == 0;
    {
        int64_t now = pulse_now_ms();
        for (int i = 0; i < t.count; i++) {
            if (t.members[i].flap_count == 0) continue;
            ok &= prom_add(&buf, &cap, &used,
                "pulse_member_flaps_10m{member=\"%s\"} %d\n",
                t.members[i].id,
                member_flaps_recent(&t.members[i], now)) == 0;
        }
    }
    /* Cluster flap-count histogram (1.37.0): the per-member
     * lifetime flap counts above as one cumulative histogram
     * over current counts -- pulse_flap_count, le
     * 0/1/3/5/10/+Inf, _sum the lifetime flaps summed across
     * the counted members, _count the members counted (every
     * non-self member, never-flapped at 0, DEAD until GC),
     * so a scraper can alert on the share of the cluster past
     * a flap-count bound without aggregating every member
     * series. Always emitted, all zeros when the table holds
     * only self; raw buckets are successive differences,
     * matching JSON/METRICS. Snapshot at scrape time of the
     * lifetime counts, not the recent flaps_10m window. */
    {
        static const int64_t bounds[] = PULSE_FLAP_COUNT_HIST_BOUNDS;
        int64_t raw[PULSE_FLAP_COUNT_HIST_BUCKETS];
        int64_t sum = 0;
        int n = member_flap_count_hist(&t, hooks->self_id, raw, &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_flap_count Lifetime flap cycles per "
            "member across the cluster.\n"
            "# TYPE pulse_flap_count histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_FLAP_COUNT_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_flap_count_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_FLAP_COUNT_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_flap_count_bucket{le=\"+Inf\"} %lld\n"
            "pulse_flap_count_sum %lld\n"
            "pulse_flap_count_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Cluster flaps-10m histogram (1.38.0): the per-member
     * recent flap counts above as one cumulative histogram
     * over current counts -- pulse_flaps_10m, le
     * 0/1/3/5/10/+Inf (same bounds as pulse_flap_count, so
     * the two shapes read on one scale), _sum the recent
     * flaps summed across the counted members, _count the
     * members counted (every non-self member, quiet at 0,
     * DEAD until GC or the window slides past), so a scraper
     * can alert on the share of the cluster flapping right
     * now without aggregating every member series. Always
     * emitted, all zeros when the table holds only self;
     * raw buckets are successive differences, matching
     * JSON/METRICS. Snapshot at scrape time of the recent
     * window, not the lifetime counts: members settle back
     * left as their flaps age out. */
    {
        static const int64_t bounds[] = PULSE_FLAPS_10M_HIST_BOUNDS;
        int64_t raw[PULSE_FLAPS_10M_HIST_BUCKETS];
        int64_t sum = 0;
        int n = member_flaps_10m_hist(&t, hooks->self_id,
                                      pulse_now_ms(), raw, &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_flaps_10m Flap cycles completed in "
            "the last 10 minutes per member across the "
            "cluster.\n"
            "# TYPE pulse_flaps_10m histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_FLAPS_10M_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_flaps_10m_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_FLAPS_10M_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_flaps_10m_bucket{le=\"+Inf\"} %lld\n"
            "pulse_flaps_10m_sum %lld\n"
            "pulse_flaps_10m_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Cluster traffic-totals histograms (1.39.0): the
     * per-member lifetime sent / received traffic totals as
     * two cumulative histograms over current totals --
     * pulse_traffic_sent and pulse_traffic_recv, le
     * 0/10/100/1000/10000/+Inf on one decade scale, _sum the
     * totals summed across the counted members, _count the
     * members counted (every non-self member, never
     * exchanged at 0, DEAD until GC), so a scraper can alert
     * on the share of the cluster never answering -- at <=0
     * received while the sent shape climbs -- without
     * aggregating every member series. Always emitted, all
     * zeros when the table holds only self; raw buckets are
     * successive differences, matching JSON/METRICS.
     * Snapshot at scrape time of the lifetime totals: each
     * shape only walks right until a member is GC'd or a
     * new one joins at the left. */
    {
        static const int64_t bounds[] = PULSE_TRAFFIC_HIST_BOUNDS;
        int64_t sent_raw[PULSE_TRAFFIC_HIST_BUCKETS];
        int64_t recv_raw[PULSE_TRAFFIC_HIST_BUCKETS];
        int64_t sent_sum = 0, recv_sum = 0;
        int n = member_traffic_hist(&t, hooks->self_id, sent_raw,
                                    recv_raw, &sent_sum, &recv_sum);
        const struct {
            const char *name;
            const char *help;
            const int64_t *raw;
            int64_t sum;
        } dirs[2] = {
            {"pulse_traffic_sent",
             "Lifetime gossip messages sent per member across "
             "the cluster.", sent_raw, sent_sum},
            {"pulse_traffic_recv",
             "Lifetime gossip messages received per member "
             "across the cluster.", recv_raw, recv_sum},
        };
        for (int d = 0; d < 2; d++) {
            ok &= prom_add(&buf, &cap, &used,
                "# HELP %s %s\n# TYPE %s histogram\n",
                dirs[d].name, dirs[d].help, dirs[d].name) == 0;
            int64_t cum = 0;
            for (int b = 0; b < PULSE_TRAFFIC_HIST_NBOUNDS; b++) {
                cum += dirs[d].raw[b];
                ok &= prom_add(&buf, &cap, &used,
                    "%s_bucket{le=\"%lld\"} %lld\n",
                    dirs[d].name, (long long)bounds[b],
                    (long long)cum) == 0;
            }
            cum += dirs[d].raw[PULSE_TRAFFIC_HIST_NBOUNDS];
            ok &= prom_add(&buf, &cap, &used,
                "%s_bucket{le=\"+Inf\"} %lld\n"
                "%s_sum %lld\n"
                "%s_count %d\n",
                dirs[d].name, (long long)cum,
                dirs[d].name, (long long)dirs[d].sum,
                dirs[d].name, n) == 0;
        }
    }
    /* Cluster probe-counts histograms (1.40.0): the
     * per-member lifetime direct-probe counts sent / answered
     * as two cumulative histograms over current counts --
     * pulse_probes_sent and pulse_probes_answered, le
     * 0/10/100/1000/10000/+Inf on one decade scale (same
     * bounds as pulse_traffic_sent / pulse_traffic_recv),
     * _sum the counts summed across the counted members,
     * _count the members counted (every non-self member,
     * never probed at 0, DEAD until GC), so a scraper can
     * alert on the share of the cluster never answering --
     * at <=0 answered while the sent shape climbs -- without
     * aggregating every member series. Always emitted, all
     * zeros when the table holds only self; raw buckets are
     * successive differences, matching JSON/METRICS.
     * Snapshot at scrape time of the lifetime counts: each
     * shape only walks right until a member is GC'd or a new
     * one joins at the left. */
    {
        static const int64_t bounds[] = PULSE_PROBE_COUNT_HIST_BOUNDS;
        int64_t sent_raw[PULSE_PROBE_COUNT_HIST_BUCKETS];
        int64_t ans_raw[PULSE_PROBE_COUNT_HIST_BUCKETS];
        int64_t sent_sum = 0, ans_sum = 0;
        int n = member_probe_count_hist(&t, hooks->self_id,
                                        sent_raw, ans_raw,
                                        &sent_sum, &ans_sum);
        const struct {
            const char *name;
            const char *help;
            const int64_t *raw;
            int64_t sum;
        } dirs[2] = {
            {"pulse_probes_sent",
             "Lifetime direct probes sent per member across "
             "the cluster.", sent_raw, sent_sum},
            {"pulse_probes_answered",
             "Lifetime direct probes answered per member "
             "across the cluster.", ans_raw, ans_sum},
        };
        for (int d = 0; d < 2; d++) {
            ok &= prom_add(&buf, &cap, &used,
                "# HELP %s %s\n# TYPE %s histogram\n",
                dirs[d].name, dirs[d].help, dirs[d].name) == 0;
            int64_t cum = 0;
            for (int b = 0; b < PULSE_PROBE_COUNT_HIST_NBOUNDS; b++) {
                cum += dirs[d].raw[b];
                ok &= prom_add(&buf, &cap, &used,
                    "%s_bucket{le=\"%lld\"} %lld\n",
                    dirs[d].name, (long long)bounds[b],
                    (long long)cum) == 0;
            }
            cum += dirs[d].raw[PULSE_PROBE_COUNT_HIST_NBOUNDS];
            ok &= prom_add(&buf, &cap, &used,
                "%s_bucket{le=\"+Inf\"} %lld\n"
                "%s_sum %lld\n"
                "%s_count %d\n",
                dirs[d].name, (long long)cum,
                dirs[d].name, (long long)dirs[d].sum,
                dirs[d].name, n) == 0;
        }
    }
    /* Cluster indirect-probe-counts histograms (1.41.0): the
     * per-member lifetime indirect-probe counts requested /
     * answered / unanswered / relayless as four cumulative
     * histograms over current counts --
     * pulse_indirect_requested / _answered / _unanswered /
     * _relayless (no _total: that suffix is the global scalar
     * counters above), le 0/10/100/1000/10000/+Inf on one
     * decade scale (same bounds as pulse_probes_sent /
     * pulse_probes_answered), _sum the counts summed across
     * the counted members, _count the members counted (every
     * non-self member, never escalated about at 0, DEAD until
     * GC), so a scraper can alert on the share of the cluster
     * escalated about but never answering -- at <=0 answered
     * while the requested shape climbs -- without aggregating
     * every member series. Always emitted, all zeros when the
     * table holds only self; raw buckets are successive
     * differences, matching JSON/METRICS. Snapshot at scrape
     * time of the lifetime counts: each shape only walks
     * right until a member is GC'd or a new one joins at the
     * left. */
    {
        static const int64_t bounds[] =
            PULSE_INDIRECT_COUNT_HIST_BOUNDS;
        int64_t raw[PULSE_INDIRECT_COUNT_HIST_KINDS]
                   [PULSE_INDIRECT_COUNT_HIST_BUCKETS];
        int64_t sums[PULSE_INDIRECT_COUNT_HIST_KINDS] = {0};
        int n = member_indirect_count_hist(&t, hooks->self_id,
                                           raw, sums);
        const struct {
            const char *name;
            const char *help;
        } kinds[PULSE_INDIRECT_COUNT_HIST_KINDS] = {
            {"pulse_indirect_requested",
             "Lifetime PING_REQ probes sent per member as "
             "target across the cluster."},
            {"pulse_indirect_answered",
             "Lifetime escalations answered after escalation "
             "per member across the cluster."},
            {"pulse_indirect_unanswered",
             "Lifetime escalations expired unanswered with a "
             "relay per member across the cluster."},
            {"pulse_indirect_relayless",
             "Lifetime escalations expired with no relay to "
             "ask per member across the cluster."},
        };
        for (int k = 0; k < PULSE_INDIRECT_COUNT_HIST_KINDS; k++) {
            ok &= prom_add(&buf, &cap, &used,
                "# HELP %s %s\n# TYPE %s histogram\n",
                kinds[k].name, kinds[k].help, kinds[k].name) == 0;
            int64_t cum = 0;
            for (int b = 0; b < PULSE_INDIRECT_COUNT_HIST_NBOUNDS;
                 b++) {
                cum += raw[k][b];
                ok &= prom_add(&buf, &cap, &used,
                    "%s_bucket{le=\"%lld\"} %lld\n",
                    kinds[k].name, (long long)bounds[b],
                    (long long)cum) == 0;
            }
            cum += raw[k][PULSE_INDIRECT_COUNT_HIST_NBOUNDS];
            ok &= prom_add(&buf, &cap, &used,
                "%s_bucket{le=\"+Inf\"} %lld\n"
                "%s_sum %lld\n"
                "%s_count %d\n",
                kinds[k].name, (long long)cum,
                kinds[k].name, (long long)sums[k],
                kinds[k].name, n) == 0;
        }
    }
    /* Per-member indirect-probe counters (1.10.0): the global
     * requester-side ledger split by target, as four labelled
     * counters — one sample per member with any indirect count
     * on each, under the same rule as METRICS's INDIRECT line:
     * a member never escalated about (self included) has no
     * sample, a relay-less-only member reads requested 0 with a
     * climbing relayless, and a DEAD member keeps its samples
     * until GC. The four sum across members to the unlabelled
     * pulse_indirect_*_total counters above, modulo a target
     * GC'd between an escalation and its count. */
    {
        static const char *names[4] = {
            "pulse_member_indirect_requested_total",
            "pulse_member_indirect_answered_total",
            "pulse_member_indirect_unanswered_total",
            "pulse_member_indirect_relayless_total"
        };
        static const char *helps[4] = {
            "PING_REQ probes sent for this member as target.",
            "Escalations about this member answered after escalation.",
            "Escalations about this member expired unanswered with a relay.",
            "Escalations about this member expired with no relay to ask."
        };
        for (int k = 0; k < 4; k++) {
            ok &= prom_add(&buf, &cap, &used,
                "# HELP %s %s\n# TYPE %s counter\n",
                names[k], helps[k], names[k]) == 0;
            for (int i = 0; i < t.count; i++) {
                const member_t *mem = &t.members[i];
                if (mem->indirect_requested == 0 &&
                    mem->indirect_answered == 0 &&
                    mem->indirect_unanswered == 0 &&
                    mem->indirect_relayless == 0)
                    continue;
                int64_t v = k == 0 ? mem->indirect_requested
                          : k == 1 ? mem->indirect_answered
                          : k == 2 ? mem->indirect_unanswered
                                   : mem->indirect_relayless;
                ok &= prom_add(&buf, &cap, &used,
                    "%s{member=\"%s\"} %lld\n",
                    names[k], mem->id, (long long)v) == 0;
            }
        }
    }
    /* Cluster relay-counts histograms (1.42.0): the
     * per-member lifetime relay counts forwarded / expired /
     * dropped as three cumulative histograms over current
     * counts -- pulse_relay_forwarded / _expired / _dropped
     * (no _total: that suffix is the pulse_member_relay_*_total
     * labelled counters below and the global
     * pulse_indirect_*_total scalars above), le
     * 0/10/100/1000/10000/+Inf on one decade scale (same
     * bounds as pulse_indirect_requested and siblings), _sum
     * the counts summed across the counted members, _count
     * the members counted (every non-self member, never
     * relayed about at 0, DEAD until GC), so a scraper can
     * alert on the share of the cluster shedding relay load
     * -- climbing dropped while at <=0 forwarded -- without
     * aggregating every member series. Always emitted, all
     * zeros when the table holds only self; raw buckets are
     * successive differences, matching JSON/METRICS. Snapshot
     * at scrape time of the lifetime counts: each shape only
     * walks right until a member is GC'd or a new one joins
     * at the left. */
    {
        static const int64_t bounds[] =
            PULSE_RELAY_COUNT_HIST_BOUNDS;
        int64_t raw[PULSE_RELAY_COUNT_HIST_KINDS]
                   [PULSE_RELAY_COUNT_HIST_BUCKETS];
        int64_t sums[PULSE_RELAY_COUNT_HIST_KINDS] = {0};
        int n = member_relay_count_hist(&t, hooks->self_id,
                                        raw, sums);
        const struct {
            const char *name;
            const char *help;
        } kinds[PULSE_RELAY_COUNT_HIST_KINDS] = {
            {"pulse_relay_forwarded",
             "Lifetime relayed probes forwarded per member as "
             "target across the cluster."},
            {"pulse_relay_expired",
             "Lifetime relayed probes expired unanswered per "
             "member across the cluster."},
            {"pulse_relay_dropped",
             "Lifetime PING_REQs dropped, relay table full, "
             "per member across the cluster."},
        };
        for (int k = 0; k < PULSE_RELAY_COUNT_HIST_KINDS; k++) {
            ok &= prom_add(&buf, &cap, &used,
                "# HELP %s %s\n# TYPE %s histogram\n",
                kinds[k].name, kinds[k].help, kinds[k].name) == 0;
            int64_t cum = 0;
            for (int b = 0; b < PULSE_RELAY_COUNT_HIST_NBOUNDS;
                 b++) {
                cum += raw[k][b];
                ok &= prom_add(&buf, &cap, &used,
                    "%s_bucket{le=\"%lld\"} %lld\n",
                    kinds[k].name, (long long)bounds[b],
                    (long long)cum) == 0;
            }
            cum += raw[k][PULSE_RELAY_COUNT_HIST_NBOUNDS];
            ok &= prom_add(&buf, &cap, &used,
                "%s_bucket{le=\"+Inf\"} %lld\n"
                "%s_sum %lld\n"
                "%s_count %d\n",
                kinds[k].name, (long long)cum,
                kinds[k].name, (long long)sums[k],
                kinds[k].name, n) == 0;
        }
    }
    /* Cluster seed-rejoin-count histogram (1.43.0): the
     * per-member lifetime seed-rejoin counts as one cumulative
     * histogram over current counts -- pulse_seed_rejoins (no
     * _total: that suffix is the labelled pulse_seed_rejoin_total
     * counter above), le 0/10/100/1000/10000/+Inf on one decade
     * scale (same bounds as pulse_relay_forwarded and
     * siblings), _sum the counts summed across the counted
     * members, _count the members counted (every non-self
     * member, never re-joined or not a seed at 0, DEAD until
     * GC; a re-joined seed GC'd or not yet joined contributes
     * no sample, so _sum can sit below the
     * pulse_seed_rejoin_total sum), so a scraper can alert on
     * a seed climbing right alone -- the one that keeps going
     * down -- without aggregating every member series. Always
     * emitted, all zeros when the table holds only self; raw
     * buckets are successive differences, matching
     * JSON/METRICS. Snapshot at scrape time of the lifetime
     * counts: the shape only walks right until a member is
     * GC'd or a new one joins at the left. */
    {
        static const int64_t bounds[] =
            PULSE_SEED_REJOIN_COUNT_HIST_BOUNDS;
        int64_t raw[PULSE_SEED_REJOIN_COUNT_HIST_BUCKETS];
        int64_t sum = 0;
        int n = metrics_seed_rejoin_count_hist(&m, &t,
                                               hooks->self_id,
                                               raw, &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_seed_rejoins Lifetime re-JOINs sent "
            "per member as seed across the cluster.\n"
            "# TYPE pulse_seed_rejoins histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0; b < PULSE_SEED_REJOIN_COUNT_HIST_NBOUNDS;
             b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_seed_rejoins_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_SEED_REJOIN_COUNT_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoins_bucket{le=\"+Inf\"} %lld\n"
            "pulse_seed_rejoins_sum %lld\n"
            "pulse_seed_rejoins_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Cluster seed-rejoin-backoff histogram (1.44.0): the
     * current per-member seed-rejoin backoff delays as one
     * cumulative histogram over current delays --
     * pulse_seed_rejoin_backoff_ms_hist (the _hist suffix
     * because the plain pulse_seed_rejoin_backoff_ms name
     * is the labelled per-seed gauge above), le
     * 0/5000/10000/20000/30000/+Inf on the backoff
     * schedule's own 5/10/20/30 s steps, _sum the delays
     * summed across the counted members, _count the members
     * counted (every non-self member, never re-joined or
     * not a seed or ALIVE again and reset at 0, DEAD until
     * GC; a seed still backing off that was GC'd or has not
     * joined yet contributes no sample, so _sum can sit
     * below the pulse_seed_rejoin_backoff_ms gauge sum), so
     * a scraper can alert on seeds piling at the cap -- an
     * outage ageing -- without aggregating every per-seed
     * series. Always emitted, all zeros when the table
     * holds only self; raw buckets are successive
     * differences, matching JSON/METRICS. Snapshot at scrape
     * time of the current (jittered) delays: the shape
     * walks right as an outage ages and collapses to <=0
     * as seeds recover. */
    {
        static const int64_t bounds[] =
            PULSE_SEED_REJOIN_BACKOFF_HIST_BOUNDS;
        int64_t raw[PULSE_SEED_REJOIN_BACKOFF_HIST_BUCKETS];
        int64_t sum = 0;
        int n = metrics_seed_rejoin_backoff_hist(&m, &t,
                                                 hooks->self_id,
                                                 raw, &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_seed_rejoin_backoff_ms_hist Current "
            "seed-rejoin backoff delay in ms per member as seed "
            "across the cluster.\n"
            "# TYPE pulse_seed_rejoin_backoff_ms_hist histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0;
             b < PULSE_SEED_REJOIN_BACKOFF_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_seed_rejoin_backoff_ms_hist_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_SEED_REJOIN_BACKOFF_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoin_backoff_ms_hist_bucket{le=\"+Inf\"} %lld\n"
            "pulse_seed_rejoin_backoff_ms_hist_sum %lld\n"
            "pulse_seed_rejoin_backoff_ms_hist_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Cluster seed-rejoin-failures histogram (1.45.0): the
     * current per-member consecutive unanswered re-JOIN
     * counts as one cumulative histogram over current
     * streaks -- pulse_seed_rejoin_failures_hist (the
     * _hist suffix matching the backoff sibling, leaving
     * the plain name for a labelled per-seed gauge), le
     * 0/1/2/3/10/+Inf on the backoff schedule's own stages
     * in attempts, _sum the streaks summed across the
     * counted members, _count the members counted (every
     * non-self member, never re-joined or not a seed or
     * ALIVE again and reset at 0, DEAD until GC; a seed
     * mid-streak that was GC'd or has not joined yet
     * contributes no sample, so _sum can sit below the
     * per-seed entries'), so a scraper can alert on seeds
     * piling past 10 -- a seed gone for a long stretch --
     * without aggregating every per-seed entry. Always
     * emitted, all zeros when the table holds only self;
     * raw buckets are successive differences, matching
     * JSON/METRICS. Snapshot at scrape time of the current
     * (exact, never jittered) streaks: the shape walks
     * right as an outage deepens and collapses to <=0 as
     * seeds recover. */
    {
        static const int64_t bounds[] =
            PULSE_SEED_REJOIN_FAILURES_HIST_BOUNDS;
        int64_t raw[PULSE_SEED_REJOIN_FAILURES_HIST_BUCKETS];
        int64_t sum = 0;
        int n = metrics_seed_rejoin_failures_hist(&m, &t,
                                                  hooks->self_id,
                                                  raw, &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_seed_rejoin_failures_hist Current "
            "consecutive unanswered re-JOINs per member as "
            "seed across the cluster.\n"
            "# TYPE pulse_seed_rejoin_failures_hist histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0;
             b < PULSE_SEED_REJOIN_FAILURES_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_seed_rejoin_failures_hist_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_SEED_REJOIN_FAILURES_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoin_failures_hist_bucket{le=\"+Inf\"} %lld\n"
            "pulse_seed_rejoin_failures_hist_sum %lld\n"
            "pulse_seed_rejoin_failures_hist_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Cluster seed-last-rejoin-age histogram (1.50.0): the
     * current per-member ages of the most recent re-JOIN
     * as one cumulative histogram over current ages --
     * pulse_seed_last_rejoin_age_ms_hist (the _age_ms_hist
     * suffix because the plain pulse_seed_last_rejoin_ms
     * name is the labelled per-seed gauge of timestamps
     * this ages), le 5000/10000/20000/30000/60000/+Inf on
     * the backoff schedule's own 5/10/20/30 s steps plus
     * a minute, _sum the ages summed across the counted
     * members, _count the members counted (only re-joined
     * seeds still in the table -- never re-joined or not
     * a seed has no last attempt and is excluded, never
     * at age 0, DEAD until GC; a re-joined seed GC'd or
     * not yet joined contributes no sample, so _sum can
     * sit below the per-seed entries'), so a scraper can
     * alert on ages piling at <=5000 -- retries firing
     * now -- beside a seed past 60000 that recovered long
     * ago, without ageing every per-seed timestamp.
     * Always emitted, all zeros when no re-joined seed is
     * in the table; raw buckets are successive
     * differences, matching JSON/METRICS. Snapshot at
     * scrape time of the current ages: every age walks
     * right with the clock until the next re-JOIN resets
     * that seed to the left. */
    {
        static const int64_t bounds[] =
            PULSE_SEED_LAST_REJOIN_AGE_HIST_BOUNDS;
        int64_t raw[PULSE_SEED_LAST_REJOIN_AGE_HIST_BUCKETS];
        int64_t sum = 0;
        int n = metrics_seed_last_rejoin_age_hist(
            &m, &t, hooks->self_id, wall_now_unix_ms(), raw,
            &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_seed_last_rejoin_age_ms_hist Current "
            "age in ms of the most recent re-JOIN per member "
            "as seed across the cluster.\n"
            "# TYPE pulse_seed_last_rejoin_age_ms_hist histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0;
             b < PULSE_SEED_LAST_REJOIN_AGE_HIST_NBOUNDS; b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_seed_last_rejoin_age_ms_hist_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_SEED_LAST_REJOIN_AGE_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_last_rejoin_age_ms_hist_bucket{le=\"+Inf\"} %lld\n"
            "pulse_seed_last_rejoin_age_ms_hist_sum %lld\n"
            "pulse_seed_last_rejoin_age_ms_hist_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Cluster seed-rejoin next-due-in histogram (1.56.0):
     * the current per-member times until the next re-JOIN
     * fires as one cumulative histogram over remaining
     * waits -- pulse_seed_rejoin_next_due_in_ms_hist (the
     * _in_ms_hist suffix because the plain
     * pulse_seed_rejoin_next_due_ms name is the labelled
     * per-seed gauge of due times this counts down from),
     * le 0/5000/10000/20000/30000/+Inf on the backoff
     * histogram's own bounds, _sum the remaining waits
     * summed across the counted members, _count the
     * members counted (only seeds still in the table with
     * a retry pending -- never re-joined, not a seed, or
     * recovered and reset has no time-until-next and is
     * excluded, never at 0, DEAD until GC; a seed awaiting
     * a retry GC'd or not yet joined contributes no
     * sample, so _sum can sit below the per-seed
     * entries'), so a scraper can alert on waits piling
     * at <=0 -- retries firing now -- beside a seed past
     * 20000 that just scheduled a cap-length wait,
     * without subtracting now from every per-seed due
     * time. Always emitted, all zeros when no seed in the
     * table awaits a retry; raw buckets are successive
     * differences, matching JSON/METRICS. Snapshot at
     * scrape time of the current remaining waits: every
     * wait walks left with the clock until the re-JOIN
     * fires. */
    {
        static const int64_t bounds[] =
            PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BOUNDS;
        int64_t raw[PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_BUCKETS];
        int64_t sum = 0;
        int n = metrics_seed_rejoin_next_due_in_hist(
            &m, &t, hooks->self_id, wall_now_unix_ms(), raw,
            &sum);
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_seed_rejoin_next_due_in_ms_hist "
            "Current time in ms until the next re-JOIN per "
            "member as seed across the cluster.\n"
            "# TYPE pulse_seed_rejoin_next_due_in_ms_hist "
            "histogram\n") == 0;
        int64_t cum = 0;
        for (int b = 0;
             b < PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_NBOUNDS;
             b++) {
            cum += raw[b];
            ok &= prom_add(&buf, &cap, &used,
                "pulse_seed_rejoin_next_due_in_ms_hist_bucket{le=\"%lld\"} %lld\n",
                (long long)bounds[b], (long long)cum) == 0;
        }
        cum += raw[PULSE_SEED_REJOIN_NEXT_DUE_IN_HIST_NBOUNDS];
        ok &= prom_add(&buf, &cap, &used,
            "pulse_seed_rejoin_next_due_in_ms_hist_bucket{le=\"+Inf\"} %lld\n"
            "pulse_seed_rejoin_next_due_in_ms_hist_sum %lld\n"
            "pulse_seed_rejoin_next_due_in_ms_hist_count %d\n",
            (long long)cum, (long long)sum, n) == 0;
    }
    /* Per-member relay counters (1.12.0): the relay-side ledger
     * split by target, as three labelled counters — one sample
     * per member with any relay count on each, under the same
     * rule as METRICS's RELAY line: a member nobody asked this
     * node to relay about (self included) has no sample, a
     * dropped-only member reads forwarded 0 with a climbing
     * dropped, and a DEAD member keeps its samples until GC.
     * The three sum across members to the unlabelled
     * pulse_indirect_forwarded_total / _expired_total /
     * _dropped_total counters above, modulo a target GC'd (or
     * never in the table) before its count landed. */
    {
        static const char *names[3] = {
            "pulse_member_relay_forwarded_total",
            "pulse_member_relay_expired_total",
            "pulse_member_relay_dropped_total"
        };
        static const char *helps[3] = {
            "Relayed probes about this member whose ACK was forwarded.",
            "Relayed probes about this member expired unanswered.",
            "PING_REQs about this member dropped, relay table full."
        };
        for (int k = 0; k < 3; k++) {
            ok &= prom_add(&buf, &cap, &used,
                "# HELP %s %s\n# TYPE %s counter\n",
                names[k], helps[k], names[k]) == 0;
            for (int i = 0; i < t.count; i++) {
                const member_t *mem = &t.members[i];
                if (mem->relay_forwarded == 0 &&
                    mem->relay_expired == 0 &&
                    mem->relay_dropped == 0)
                    continue;
                int64_t v = k == 0 ? mem->relay_forwarded
                          : k == 1 ? mem->relay_expired
                                   : mem->relay_dropped;
                ok &= prom_add(&buf, &cap, &used,
                    "%s{member=\"%s\"} %lld\n",
                    names[k], mem->id, (long long)v) == 0;
            }
        }
    }
    /* Peer-file state (0.28.0): only when the node runs with
     * --peer-file — an absent metric is how Prometheus says "not
     * applicable", matching METRICS reporting "-" and JSON null. */
    if (pf.have_file) {
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_peer_file_peers Peers listed in "
            "--peer-file at the last load.\n"
            "# TYPE pulse_peer_file_peers gauge\n"
            "pulse_peer_file_peers %d\n", pf.peers) == 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_peer_file_added Peers added by the last "
            "peer-file load.\n"
            "# TYPE pulse_peer_file_added gauge\n"
            "pulse_peer_file_added %d\n", pf.added) == 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_peer_file_dropped Peers dropped by the "
            "last peer-file load.\n"
            "# TYPE pulse_peer_file_dropped gauge\n"
            "pulse_peer_file_dropped %d\n", pf.dropped) == 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_peer_file_kept Peers kept by the last "
            "peer-file load (removed from the file but still "
            "ALIVE).\n"
            "# TYPE pulse_peer_file_kept gauge\n"
            "pulse_peer_file_kept %d\n", pf.kept) == 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_peer_file_bad Malformed lines skipped "
            "by the last peer-file load.\n"
            "# TYPE pulse_peer_file_bad gauge\n"
            "pulse_peer_file_bad %d\n", pf.bad) == 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_peer_file_last_reload_seconds Unix time "
            "of the last successful peer-file load.\n"
            "# TYPE pulse_peer_file_last_reload_seconds gauge\n"
            "pulse_peer_file_last_reload_seconds %lld\n",
            (long long)pf.last_reload_unix) == 0;
        ok &= prom_add(&buf, &cap, &used,
            "# HELP pulse_peer_file_last_mtime_seconds Mtime of "
            "--peer-file at the last successful load.\n"
            "# TYPE pulse_peer_file_last_mtime_seconds gauge\n"
            "pulse_peer_file_last_mtime_seconds %lld\n",
            (long long)pf.last_mtime_unix) == 0;
    }
    if (!ok) { free(buf); return; } /* allocation failed: send nothing, as in handle_json */
    if (send_all(fd, buf) != 0) { free(buf); return; }
    free(buf);
    send_end(fd, hooks);
}

static void handle_leave(int fd, const control_hooks_t *hooks,
                         const char *arg) {
    if (!arg || arg[0] == '\0') {
        send_err(fd, hooks, "ERR usage: LEAVE <member-id>");
        return;
    }
    int r = hooks->force_leave(hooks->ctx, arg);
    if (r == 1) {
        send_ok(fd, hooks, "OK %s", arg);
    } else if (r == -1) {
        send_err(fd, hooks, "ERR cannot leave self");
    } else {
        send_err(fd, hooks, "ERR unknown member %s", arg);
    }
}

static void handle_meta(int fd, const control_hooks_t *hooks,
                        const char *arg) {
    if (!arg || arg[0] == '\0') {
        send_err(fd, hooks, "ERR usage: META <key=value>");
        return;
    }
    if (!hooks->set_meta) {
        send_err(fd, hooks, "ERR meta not supported");
        return;
    }
    char key[PULSE_META_KEY_LEN + 1];
    char value[PULSE_META_VAL_LEN + 1];
    if (member_meta_parse(arg, key, sizeof key, value, sizeof value) != 0) {
        send_err(fd, hooks, "ERR invalid meta %s", arg);
        return;
    }
    int r = hooks->set_meta(hooks->ctx, key, value);
    if (r == 0) {
        send_ok(fd, hooks, "OK %s=%s", key, value);
    } else if (r == -2) {
        send_err(fd, hooks, "ERR meta full (max %d)", PULSE_MAX_META);
    } else {
        send_err(fd, hooks, "ERR invalid meta %s", arg);
    }
}

/* RELOAD (0.25.0): re-read --peer-file through the node's reload hook
 * — the same reload SIGHUP triggers — and report the outcome. The
 * error buffer is 640 bytes; send_err's buffer holds "ERR " plus
 * the whole reason plus the seed_rejoin_pending trailer (1.66.0)
 * and the cluster time-at-margin trailer (1.95.0). */
static void handle_reload(int fd, const control_hooks_t *hooks) {
    if (!hooks->reload_peer_file) {
        send_err(fd, hooks, "ERR reload not supported");
        return;
    }
    pulse_reload_result_t r;
    hooks->reload_peer_file(hooks->ctx, &r);
    if (!r.have_file) {
        send_err(fd, hooks, "ERR no peer file");
    } else if (!r.read_ok) {
        send_err(fd, hooks, "ERR %s", r.error);
    } else {
        send_ok(fd, hooks,
                "OK peers=%d added=%d dropped=%d kept=%d bad=%d",
                r.peers, r.added, r.dropped, r.kept, r.bad);
    }
}

/* WATCH filter (0.30.0): what a filtered WATCH subscribes to. A
 * WATCH with no filter matches everything; a filter narrows it to
 * certain event types, certain peer ids, or both. The type mask has
 * one bit per pulse_event_type_t; the id list holds canonical
 * "host:port" ids (parsed and re-formatted, so an equivalent
 * spelling still matches). At most PULSE_MAX_MEMBERS ids: a filter
 * naming more peers than the table can hold is nonsense. */
typedef struct {
    int have_types;
    uint32_t type_mask;
    int have_ids;
    char ids[PULSE_MAX_MEMBERS][PULSE_ID_LEN];
    int n_ids;
    /* State filter (0.39.0): "STATE <list>" narrows the stream to
     * events that leave their member in one of these states —
     * JOINED/REVIVED/REFUTED/QUIET/QUIETOK/LOWRATE/RATEOK/SLOW/SLOWOK land on ALIVE, SUSPECTED on SUSPECT,
     * DEAD on DEAD — and narrows the snapshot the same way, so a
     * watcher subscribed to DEAD snapshots only the dead members.
     * One bit per member_state_t; DROPPED lands on no state, so it
     * never matches a state filter. */
    int have_states;
    uint32_t state_mask;
    /* Replay / resume (0.31.0): "FROM <seq>" asks the stream to
     * replay buffered events from that sequence number before
     * going live. have_from is 0 for a plain live WATCH. from_seq
     * 0 means "from the oldest buffered event". */
    int have_from;
    uint64_t from_seq;
} watch_filter_t;

/* Parse one comma-separated filter token. A token containing ':' is
 * a peer-id list: every part must parse as a host:port address
 * (IPv6 bracketed), and is stored canonicalised. A token without
 * ':' is an event-type list: every part must be one of the ten
 * EVENT words. Returns 0 on success, -1 with err filled on a bad
 * token (unknown type, unparsable id, or too many ids). */
static int parse_watch_filter_token(const char *token, watch_filter_t *f,
                                    char *err, size_t errcap) {
    char copy[CONTROL_MAX_LINE];
    snprintf(copy, sizeof copy, "%s", token);
    int is_ids = strchr(copy, ':') != NULL;
    char *save = NULL;
    for (char *part = strtok_r(copy, ",", &save); part;
         part = strtok_r(NULL, ",", &save)) {
        if (is_ids) {
            struct sockaddr_storage addr;
            if (member_parse_addr(part, &addr) != 0) {
                snprintf(err, errcap, "invalid peer id %s", part);
                return -1;
            }
            if (f->n_ids >= PULSE_MAX_MEMBERS) {
                snprintf(err, errcap, "too many peer ids (max %d)",
                         PULSE_MAX_MEMBERS);
                return -1;
            }
            /* Canonicalise through parse + format, so an id typed
             * in an equivalent spelling still matches the ids
             * the events carry. */
            member_format_id(&addr, f->ids[f->n_ids], PULSE_ID_LEN);
            f->n_ids++;
            f->have_ids = 1;
        } else {
            pulse_event_type_t type;
            if (pulse_event_type_parse(part, &type) != 0) {
                snprintf(err, errcap, "unknown event type %s", part);
                return -1;
            }
            f->type_mask |= (uint32_t)(1u << type);
            f->have_types = 1;
        }
    }
    return 0;
}

/* Parse one STATE token: the token after "STATE" must be a
 * comma-separated list of member states (ALIVE, SUSPECT, DEAD).
 * Returns 0 on success, -1 with err filled. A second STATE is
 * refused: one state list per stream. */
static int parse_watch_state(const char *tok, watch_filter_t *f,
                             char *err, size_t errcap) {
    if (f->have_states) {
        snprintf(err, errcap, "duplicate STATE");
        return -1;
    }
    if (!tok || tok[0] == '\0') {
        snprintf(err, errcap, "STATE requires a state list");
        return -1;
    }
    char copy[CONTROL_MAX_LINE];
    snprintf(copy, sizeof copy, "%s", tok);
    char *save = NULL;
    for (char *part = strtok_r(copy, ",", &save); part;
         part = strtok_r(NULL, ",", &save)) {
        member_state_t state;
        if (strcmp(part, "ALIVE") == 0) {
            state = MEMBER_ALIVE;
        } else if (strcmp(part, "SUSPECT") == 0) {
            state = MEMBER_SUSPECT;
        } else if (strcmp(part, "DEAD") == 0) {
            state = MEMBER_DEAD;
        } else {
            snprintf(err, errcap, "unknown member state %s", part);
            return -1;
        }
        f->state_mask |= (uint32_t)(1u << state);
        f->have_states = 1;
    }
    return 0;
}

/* Parse one FROM token: the token after "FROM" must be a decimal
 * sequence number (digits only, fits in a uint64_t). Returns 0 on
 * success, -1 with err filled. A second FROM is refused: one
 * resume point per stream. */
static int parse_watch_from(const char *tok, watch_filter_t *f,
                            char *err, size_t errcap) {
    if (f->have_from) {
        snprintf(err, errcap, "duplicate FROM");
        return -1;
    }
    if (!tok || tok[0] == '\0') {
        snprintf(err, errcap, "FROM requires a sequence number");
        return -1;
    }
    for (const char *p = tok; *p; p++) {
        if (*p < '0' || *p > '9') {
            snprintf(err, errcap, "invalid FROM seq %s", tok);
            return -1;
        }
    }
    errno = 0;
    char *end = NULL;
    unsigned long long v = strtoull(tok, &end, 10);
    if (errno != 0 || end == tok || *end != '\0') {
        snprintf(err, errcap, "invalid FROM seq %s", tok);
        return -1;
    }
    f->have_from = 1;
    f->from_seq = (uint64_t)v;
    return 0;
}

/* Parse the argument of a WATCH command into a filter: a type list,
 * an id list, or both, in any order, each list comma-separated and
 * each token whitespace-separated, plus an optional "STATE <list>"
 * state filter (0.39.0) and an optional "FROM <seq>"
 * replay point (0.31.0). A NULL or empty argument is an unfiltered
 * live WATCH. Returns 0 on success, -1 with err filled. */
static int parse_watch_filter(const char *arg, watch_filter_t *f,
                              char *err, size_t errcap) {
    memset(f, 0, sizeof *f);
    if (!arg || arg[0] == '\0') return 0;
    char copy[CONTROL_MAX_LINE];
    snprintf(copy, sizeof copy, "%s", arg);
    char *save = NULL;
    for (char *tok = strtok_r(copy, " \t", &save); tok;
         tok = strtok_r(NULL, " \t", &save)) {
        if (strcmp(tok, "FROM") == 0) {
            /* Consume the sequence number right after FROM: the
             * loop's next strtok_r call then continues past it. */
            char *seq_tok = strtok_r(NULL, " \t", &save);
            if (parse_watch_from(seq_tok, f, err, errcap) != 0)
                return -1;
            continue;
        }
        if (strcmp(tok, "STATE") == 0) {
            /* Consume the state list right after STATE, the same
             * way FROM consumes its sequence number. */
            char *state_tok = strtok_r(NULL, " \t", &save);
            if (parse_watch_state(state_tok, f, err, errcap) != 0)
                return -1;
            continue;
        }
        if (parse_watch_filter_token(tok, f, err, errcap) != 0)
            return -1;
    }
    return 0;
}

/* Does this event pass the filter? A filtered-out type, state, or
 * an id outside the list is dropped server-side, before sending.
 * The state filter (0.39.0) matches on the state the event leaves
 * its member in: an event that lands on no state (DROPPED) never
 * matches it. */
static int watch_filter_match(const watch_filter_t *f,
                              const pulse_event_t *ev) {
    if (f->have_types && !(f->type_mask & (uint32_t)(1u << ev->type)))
        return 0;
    if (f->have_states) {
        member_state_t state;
        if (!pulse_event_result_state(ev->type, &state))
            return 0;
        if (!(f->state_mask & (uint32_t)(1u << state)))
            return 0;
    }
    if (f->have_ids) {
        for (int i = 0; i < f->n_ids; i++)
            if (strcmp(f->ids[i], ev->id) == 0) return 1;
        return 0;
    }
    return 1;
}

/* Does this member pass the filter's snapshot side (0.39.0): the
 * snapshot is narrowed by the id list and by the state list — a
 * type filter does not narrow the snapshot, which has no event
 * type, but a state filter does, since a SNAPSHOT line carries the
 * member's current state. With no id or state filter, everything
 * passes. */
static int watch_filter_match_member(const watch_filter_t *f,
                                     const member_t *m) {
    if (f->have_ids) {
        int found = 0;
        for (int i = 0; i < f->n_ids; i++)
            if (strcmp(f->ids[i], m->id) == 0) found = 1;
        if (!found) return 0;
    }
    if (f->have_states &&
        !(f->state_mask & (uint32_t)(1u << m->state)))
        return 0;
    return 1;
}

/* WATCH PAUSE / WATCH RESUME (0.37.0): one-shot commands on a
 * separate connection that pause or resume an existing WATCH
 * stream by its session number (the number JSON reports per
 * stream). Pausing stops the stream consuming events — it waits
 * instead of calling watch_next — so a slow consumer can stop
 * the flow without closing the connection; resuming picks up
 * from the last consumed sequence, replaying what the ring still
 * holds, or the stream ends with ERR gap when the ring has
 * scrolled past it. Both are idempotent: pausing an already
 * paused stream (or resuming a running one) answers OK again —
 * the state is observable in METRICS / JSON, so the reply does
 * not need to say whether anything changed. A session that is
 * not a live stream — never existed, or already closed — answers
 * ERR unknown watch session; a session that is not a number, or
 * 0 (sessions start at 1), answers ERR invalid watch session;
 * a missing session answers ERR usage. Pending seed retries on
 * the OK replies (1.65.0): "OK paused <session>
 * seed_rejoin_pending=<n>" / "OK resumed <session>
 * seed_rejoin_pending=<n>", read fresh at reply time -- the
 * operator pausing or resuming a stream mid-incident is on a
 * separate connection and may have no live heartbeat/GAP line
 * in front of them, so the reply itself says whether any seed
 * is still unreachable. Session field keeps its position. The
 * ERR replies trail the same fresh count (1.66.0, via send_err).
 * Cluster time at margin on the OK replies (1.93.0): the
 * aggregate trails the header/END (1.90.0), freezes on EVENT
 * lines (1.91.0) and trails HEARTBEAT/GAP read fresh
 * (1.92.0), but the operator pausing or resuming a stream on
 * a separate connection -- the one-shot reply in front of
 * them mid-incident -- still learned nothing about how much
 * of the cluster is judged at its margin; the same aggregate
 * now trails the pending count here, read fresh at reply
 * time, same adaptive gate as the heartbeat (absent, never a
 * fabricated zero, when not adapting; all-zero while
 * adapting before any sample lands; sampled members only,
 * SUSPECT/DEAD frozen until GC, self excluded), like the
 * pending count on these replies (1.65.0). A refused
 * pause/resume trails the same aggregate via send_err
 * (1.95.0). */
static void handle_watch_pause(int fd, const control_hooks_t *hooks,
                               const char *arg) {
    int pause = strncmp(arg, "PAUSE", 5) == 0;
    const char *rest = arg + (pause ? 5 : 6);
    while (*rest == ' ' || *rest == '\t') rest++;
    if (*rest == '\0') {
        send_err(fd, hooks, "ERR usage: WATCH %s <session>",
                 pause ? "PAUSE" : "RESUME");
        return;
    }
    /* The session is digits only, with trailing blanks allowed —
     * anything else is not a session number. */
    const char *p = rest;
    while (*p >= '0' && *p <= '9') p++;
    const char *digits_end = p;
    while (*p == ' ' || *p == '\t') p++;
    if (*p != '\0' || digits_end == rest) {
        send_err(fd, hooks, "ERR invalid watch session %s", rest);
        return;
    }
    errno = 0;
    char *end = NULL;
    unsigned long long v = strtoull(rest, &end, 10);
    if (errno != 0 || v == 0) {
        send_err(fd, hooks, "ERR invalid watch session %s", rest);
        return;
    }
    if (watch_pause_set((uint64_t)v, pause) != 0) {
        send_err(fd, hooks, "ERR unknown watch session %llu", v);
        return;
    }
    char cluster[96];
    char line[192];
    snprintf(line, sizeof line,
             "OK %s %llu seed_rejoin_pending=%d%s\n",
             pause ? "paused" : "resumed", v,
             control_seed_rejoin_pending(hooks),
             format_cluster_margin_fresh(cluster, sizeof cluster,
                                         hooks));
    send_all(fd, line);
}

/* Wait while this stream is paused (0.37.0): sleep in 100 ms
 * slices so a resume lands within a tenth of a second, checking
 * each slice whether the client went away (a closed socket ends
 * the stream — a paused stream whose client is gone must not
 * linger as a thread forever) and sending the heartbeat when the
 * stream has sent nothing for 5 s. The heartbeat keeps its usual
 * meaning while paused — the stream is alive, it is just not
 * consuming events — and it is the only line a paused stream
 * sends, so a paused consumer sees no EVENT lines at all.
 * Returns 0 when the stream resumed (or was never paused), -1
 * when the client went away or a heartbeat send failed. */
/* Pending seed retries on the WATCH heartbeat (1.63.0):
 * format_watch_heartbeat trails the fresh count (helper above)
 * on the idle line, paused streams included. Cluster time
 * at margin on the heartbeat (1.92.0): the aggregate trails
 * the header/END at connect time (1.90.0) and freezes on
 * EVENT lines (1.91.0), but an idle watcher between events
 * still could not tell whether the cluster had drifted to
 * its margin without polling or reconnecting -- the same
 * aggregate now trails the pending count here, read fresh
 * at heartbeat time, same adaptive gate (absent, never a
 * fabricated zero, when not adapting; all-zero while
 * adapting before any sample lands; sampled members only,
 * SUSPECT/DEAD frozen until GC, self excluded), like the
 * pending count on this line (1.63.0). Paused streams send
 * the same line. */
static void format_watch_heartbeat(char *line, size_t cap,
                                   const control_hooks_t *hooks) {
    char cluster[96];
    snprintf(line, cap,
             "HEARTBEAT %lld seed_rejoin_pending=%d%s\n",
             (long long)time(NULL),
             control_seed_rejoin_pending(hooks),
             format_cluster_margin_fresh(cluster, sizeof cluster,
                                         hooks));
}

/* Pending seed retries on the WATCH GAP line (1.64.0): the GAP
 * line is the other stream-control line beside the header
 * (1.62.0) and the heartbeat (1.63.0), and a reconnecting watcher
 * whose resume point was evicted is exactly the client catching
 * up mid-incident -- it should learn whether any seed is still
 * unreachable from the line that tells it how much it lost,
 * without waiting for the next heartbeat or polling STATUS.
 * Read fresh at GAP time (both GAP sites: the replay gap at
 * stream start and the first-wait gap), same gate and reading
 * as 1.59.0 (GC'd seeds included, healed and never-re-joined
 * not counting, 0 always present). The two seq fields keep
 * their positions, so a parser reading the first two numbers
 * is unaffected. Cluster time at margin on the GAP line
 * (1.92.0): the aggregate trails the header/END (1.90.0),
 * freezes on EVENT lines (1.91.0) and trails the idle
 * heartbeat read fresh (above), but a reconnecting watcher
 * whose resume point was evicted is catching up
 * mid-incident and should learn how much of the cluster is
 * judged at its margin from the line that tells it how
 * much it lost -- the same aggregate now trails the
 * pending count here, read fresh at GAP time (both GAP
 * sites share this formatter), same adaptive gate as the
 * heartbeat, like the pending count on this line
 * (1.64.0). */
static void format_watch_gap(char *line, size_t cap,
                             uint64_t requested, uint64_t oldest,
                             const control_hooks_t *hooks) {
    char cluster[96];
    snprintf(line, cap,
             "GAP %llu %llu seed_rejoin_pending=%d%s\n",
             (unsigned long long)requested,
             (unsigned long long)oldest,
             control_seed_rejoin_pending(hooks),
             format_cluster_margin_fresh(cluster, sizeof cluster,
                                         hooks));
}

/* Pending seed retries on the ERR gap line (1.65.0): the GAP
 * line (1.64.0) covers a resume point evicted before the stream
 * starts; a stream dropped mid-flight (or on resume past the
 * ring) ends with ERR gap instead, and that final line is the
 * last thing the consumer reads before reconnecting -- it now
 * trails the same fresh count: "ERR gap: events lost, reconnect
 * seed_rejoin_pending=<n>". The existing text keeps its prefix,
 * so a parser matching it is unaffected. Both ERR gap sites
 * share this formatter. Cluster time at margin on the ERR
 * gap line (1.93.0): the aggregate trails the header/END
 * (1.90.0), freezes on EVENT lines (1.91.0) and trails
 * HEARTBEAT/GAP read fresh (1.92.0), but this final line --
 * the last thing a dropped or resumed-past-the-ring
 * consumer reads before reconnecting -- said nothing about
 * how much of the cluster is judged at its margin; the same
 * aggregate now trails the pending count here, read fresh
 * at gap time, same adaptive gate as the heartbeat, like
 * the pending count on this line (1.65.0). */
static void format_watch_err_gap(char *line, size_t cap,
                                 const control_hooks_t *hooks) {
    char cluster[96];
    snprintf(line, cap,
             "ERR gap: events lost, reconnect"
             " seed_rejoin_pending=%d%s\n",
             control_seed_rejoin_pending(hooks),
             format_cluster_margin_fresh(cluster, sizeof cluster,
                                         hooks));
}

static int watch_wait_paused(int fd, const control_hooks_t *hooks,
                             watch_pause_entry_t *pause_entry,
                             int64_t *last_sent_ms) {
    char line[256];
    while (watch_pause_is_paused(pause_entry)) {
        struct timespec ts = { .tv_sec = 0,
                               .tv_nsec = 100 * 1000 * 1000 };
        nanosleep(&ts, NULL);
        char c;
        ssize_t n = recv(fd, &c, 1, MSG_PEEK | MSG_DONTWAIT);
        if (n == 0) return -1;
        if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK &&
            errno != EINTR)
            return -1;
        int64_t now_ms = pulse_now_ms();
        if (now_ms - *last_sent_ms >= WATCH_HEARTBEAT_IDLE_MS) {
            format_watch_heartbeat(line, sizeof line, hooks);
            if (send_all(fd, line) != 0) return -1;
            *last_sent_ms = now_ms;
        }
    }
    return 0;
}

/* WATCH (0.29.0): stream membership events on a long-lived
 * connection. Runs on its own thread (see start_watch): the accept
 * loop keeps serving one-shot commands while a client watches.
 * The stream starts with the current table as SNAPSHOT lines (the
 * PEERS shape) so a late subscriber sees the cluster as it is,
 * then one EVENT line per membership event as it happens. The
 * latest sequence is read BEFORE the snapshot, so no event is ever
 * lost between the two: an event that lands in that window may
 * appear both in the snapshot and in the stream, and the client
 * dedupes by sequence number. The wait times out every second so
 * a client that went away without closing is noticed promptly (a
 * peek that returns 0 is a closed socket). A consumer that fell
 * more than a ring behind gets an ERR line and the connection
 * closes: it reconnects and re-reads the snapshot.
 *
 * A filter (0.30.0) narrows the stream: WATCH takes an optional
 * type list, an id list, or both, e.g. "WATCH JOINED,DEAD" (only
 * those event types), "WATCH 127.0.0.1:17102" (only that peer), or
 * "WATCH JOINED,DEAD 127.0.0.1:17102" (both). The filter is
 * applied server-side before sending, and the snapshot is narrowed
 * by the id list too, so a watcher subscribed to one peer sees
 * only that peer. An event that does not match is skipped but its
 * sequence number is still consumed, so a filtered stream's numbers
 * jump by design — a jump means filtered-out events, not lost ones,
 * and only a gap ERR means the client fell behind. A bad filter is
 * refused up front with "ERR invalid watch filter <reason>" and
 * the connection closes.
 *
 * A state filter (0.39.0) narrows the stream by the member state
 * an event leaves its member in: "WATCH STATE SUSPECT,DEAD"
 * carries only events that land on SUSPECT or DEAD, so a watcher
 * that only cares about trouble never sees joins or revivals.
 * JOINED, REVIVED, REFUTED, QUIET, QUIETOK, LOWRATE, RATEOK, SLOW and SLOWOK land on ALIVE, SUSPECTED on SUSPECT,
 * DEAD on DEAD, and DROPPED lands on no state at all — the member
 * left the table — so it never matches a state filter; a watcher
 * that wants removals subscribes to the DROPPED type instead.
 * The state filter narrows the snapshot too, by the member's
 * current state, and composes with the type/id filters and FROM,
 * in any order. A second STATE is refused, like a second FROM,
 * and a bad state is refused up front with "ERR invalid watch
 * filter unknown member state <name>".
 *
 * Replay / resume (0.31.0): "WATCH FROM <seq>" replays the
 * buffered events from that sequence number — in order, after the
 * snapshot and its END seed_rejoin_pending=<n> line (1.69.0),
 * before live events — so a client that
 * reconnects catches up instead of starting from now. The
 * snapshot still goes first: it is the current table, the replay
 * is the transitions the client missed, and a client dedupes by
 * sequence number when an event appears in both. FROM 0 replays
 * from the oldest buffered event; a FROM past the latest sequence
 * starts live, with nothing to replay yet. A FROM below the oldest
 * buffered event — the requested event has been evicted from the
 * event ring (whose capacity is --event-log-cap, 128 by default)
 * — replays from the oldest buffered event instead,
 * after a "GAP <requested> <oldest> seed_rejoin_pending=<n>"
 * line (pending count 1.64.0, read fresh at GAP time, always
 * present -- the header/heartbeat count, 1.62.0/1.63.0, on the
 * line that tells a reconnecting watcher how much it lost;
 * 1.92.0 trails the cluster time-at-margin aggregate after
 * the count, read fresh, --phi-adaptive only) that says how
 * much was lost; the stream stays open, unlike the
 * mid-stream gap below. The first-wait GAP below carries
 * the same trailing fields.
 * FROM composes with the type/id filters, in any order, and the
 * filter applies to replayed events exactly as to live ones.
 *
 * Heartbeat (0.32.0): a stream that has sent nothing for 5 s sends
 * "HEARTBEAT <unix-seconds> seed_rejoin_pending=<n>" (pending
 * count 1.63.0, read fresh at heartbeat time — unlike the
 * connect-time header count, 1.62.0 — so a watcher on a quiet
 * stream learns a seed became unreachable or healed without
 * reconnecting; same gate, 0 always present; 1.92.0 trails
 * the cluster time-at-margin aggregate after the count,
 * read fresh, --phi-adaptive only), so a client on a
 * quiet cluster can tell "nothing happened" from "the connection
 * died silently" — a half-open TCP connection otherwise looks
 * exactly like a quiet cluster. The heartbeat carries no sequence
 * number (it is not an event) and is sent regardless of the
 * filter: it is a property of the stream, not of the membership.
 * Any line sent — EVENT, GAP, or HEARTBEAT — resets the 5 s
 * clock, so a busy cluster never sees one. A client that only
 * understands EVENT lines ignores anything else, so the heartbeat
 * is safe to add to an existing watcher.
 *
 * Delivery / drop counts (0.34.0): the stream counts what it does
 * with every event it consumes — delivered when an EVENT line is
 * sent successfully (live and replayed alike), filtered when the
 * type/id filter skips it, dropped when the event is gone before
 * the stream can have it: a replay GAP at stream start (the
 * events between the requested seq and the oldest buffered one),
 * a replay GAP on the first wait (a burst evicted the resume
 * point between the snapshot and the wait), or a mid-stream gap
 * (the events between the last consumed seq and the oldest
 * buffered one). A send that fails ends the stream and is counted
 * neither way — the client is gone, so there is no consumer left
 * to report it to. The counts are per stream and feed lifetime
 * totals, exposed in METRICS and JSON.
 *
 * Pause / resume (0.37.0): a stream paused with "WATCH PAUSE
 * <session>" stops consuming events — its thread waits instead of
 * calling watch_next — so a slow consumer can stop the flow
 * without closing the connection. The events it misses while
 * paused stay in the bounded ring: on "WATCH RESUME <session>"
 * the stream picks up from the last sequence it consumed,
 * replaying what the ring still holds, in order, exactly as a
 * live stream does. When the ring has scrolled past the resume
 * point the same gap signal covers it: the stream ends with
 * "ERR gap: events lost, reconnect seed_rejoin_pending=<n>"
 * (pending count 1.65.0, read fresh; 1.93.0 trails the
 * cluster time-at-margin aggregate after the count, read
 * fresh, --phi-adaptive only, as on the OK paused/resumed
 * replies) and the lost events count as
 * dropped, as with any mid-stream gap. A paused stream still
 * sends its HEARTBEAT when 5 s pass with nothing sent — the
 * stream is alive, it is just not consuming — and a paused stream
 * whose client goes away ends, like any other stream, instead of
 * lingering as a thread. Pausing never stalls the node and never
 * grows memory: the node keeps recording events into the same
 * bounded ring, and the paused stream simply does not read from
 * it. */
static void handle_watch(int fd, const control_hooks_t *hooks,
                         const char *arg, int slot,
                         watch_pause_entry_t *pause_entry) {
    watch_filter_t filter;
    char ferr[128];
    if (parse_watch_filter(arg, &filter, ferr, sizeof ferr) != 0) {
        send_err(fd, hooks, "ERR invalid watch filter %s", ferr);
        close(fd);
        return;
    }
    /* Capture the hooks this thread needs up front: the thread is
     * detached and outlives the connection setup, so it must not
     * re-read the hooks struct on every loop iteration. */
    int (*watch_next)(void *ctx, uint64_t last_seq, pulse_event_t *out,
                      int timeout_ms) = hooks->watch_next;
    uint64_t (*watch_latest_seq)(void *ctx) = hooks->watch_latest_seq;
    uint64_t (*watch_oldest_seq)(void *ctx) = hooks->watch_oldest_seq;
    void (*snapshot)(void *ctx, member_table_t *out) = hooks->snapshot;
    uint64_t latest = watch_latest_seq(hooks->ctx);
    uint64_t oldest = watch_oldest_seq(hooks->ctx);
    /* The first sequence number to deliver: latest + 1 means live
     * only (nothing buffered to send). With FROM, the requested
     * seq — clamped to what the ring still holds, with a gap
     * signalled when the request fell off the ring. */
    uint64_t start = latest + 1;
    int gap = 0;
    uint64_t gap_from = 0;
    if (filter.have_from) {
        if (oldest == 0) {
            start = 1; /* log empty: wait for the first event */
        } else if (filter.from_seq == 0) {
            start = oldest;
        } else if (filter.from_seq < oldest) {
            gap = 1;
            gap_from = filter.from_seq;
            start = oldest;
        } else if (filter.from_seq > latest) {
            start = latest + 1; /* future: start live */
        } else {
            start = filter.from_seq;
        }
    }
    uint64_t seq = start - 1;
    member_table_t t;
    snapshot(hooks->ctx, &t);
    /* Snapshot counters (1.15.0): the metrics ledger rides along
     * for the per-seed re-JOIN count; the rest is per-member.
     * Fetched before the header (1.62.0) so the header and the
     * SNAPSHOT lines read one ledger. */
    pulse_metrics_t snap_metrics;
    const pulse_metrics_t *snap_metrics_p = NULL;
    if (hooks->metrics) {
        hooks->metrics(hooks->ctx, &snap_metrics);
        snap_metrics_p = &snap_metrics;
    }
    /* Pending seed retries on the WATCH header (1.62.0): the
     * count STATUS trails (1.60.0) and the JSON header carries
     * (1.61.0) now trails "OK watching", before the SNAPSHOT
     * lines, so a watcher learns at connect time whether any
     * seed is still unreachable -- cluster state, so once on
     * the header, not repeated on every SNAPSHOT/EVENT line.
     * Always present; 0 is a real nothing-pending reading,
     * same gate as 1.59.0 (GC'd seeds included, healed and
     * never-re-joined seeds not counting). A snapshot of
     * connect time: later changes arrive as events / a fresh
     * WATCH, like the SNAPSHOT lines below. */
    char cluster[96];
    char header[192];
    snprintf(header, sizeof header,
             "OK watching seed_rejoin_pending=%d%s\n",
             snap_metrics_p
                 ? metrics_seed_rejoin_pending_count(snap_metrics_p)
                 : 0,
             format_cluster_margin(cluster, sizeof cluster, hooks,
                                   &t));
    if (send_all(fd, header) != 0) {
        close(fd);
        return;
    }
    int64_t now = pulse_now_ms();
    /* 4096 bytes (1.11.0, 2048 since 0.97.0): the longest EVENT line — a FLAP for a
     * peer that answered probes, with every trailing field frozen
     * — runs past 1024 bytes now that the full 16-sample phi
     * history rides at the end, and a 1024-byte buffer silently
     * truncated it mid-field and swallowed the newline, gluing
     * the next event onto the same line. 2048 covers the worst
     * case with room: every field at its widest is still under
     * 1900 now that the source and metadata (0.99.0) add at most
     * ~530 bytes — eight annotations at their widest — and the
     * indirect counters (1.11.0) ~110 more, so 4096 covers it
     * with room instead of truncating mid-field. 8192
     * since 1.81.0, matching the persisted-line buffer:
     * the 16-pair threshold-history list trails the
     * summary. The SNAPSHOT lines above share this
     * buffer; they are far shorter. */
    char line[8192];
    for (int i = 0; i < t.count; i++) {
        if (!watch_filter_match_member(&filter, &t.members[i])) continue;
        format_snapshot_line(line, sizeof line, &t.members[i],
                             hooks, snap_metrics_p, now);
        if (send_all(fd, line) != 0) {
            close(fd);
            return;
        }
    }
    /* Snapshot END trailer (1.69.0): read fresh at the
     * bracket's close, like the MEMBERS/PEERS END lines
     * (1.68.0) -- it can differ from the connect-time
     * header count (1.62.0) only if a retry started or
     * healed while the snapshot was being sent. The
     * cluster time-at-margin aggregate (1.90.0) rides
     * the same fresh read after the count. */
    if (send_watch_end(fd, hooks) != 0) {
        close(fd);
        return;
    }
    /* last_sent_ms is the wall clock (ms) of the last line sent on
     * this stream: the heartbeat (0.32.0) fires when it is 5 s old.
     * Every send below — EVENT, GAP, HEARTBEAT — refreshes it. */
    int64_t last_sent_ms = pulse_now_ms();
    if (gap) {
        format_watch_gap(line, sizeof line, gap_from, oldest,
                         hooks);
        if (send_all(fd, line) != 0) {
            close(fd);
            return;
        }
        /* Delivery / drop counts (0.34.0): the events between the
         * requested seq and the oldest buffered one are gone —
         * this stream asked for them and will never see them. */
        watch_stream_add(slot, 0, 0, oldest - gap_from);
        last_sent_ms = pulse_now_ms();
    }
    /* first_wait is still set while no event has been consumed:
     * a gap on the very first wait means the replay point was
     * evicted between the snapshot and the wait (a burst of more
     * events than the ring holds in that window) — re-read the
     * ring and resume from the new oldest with a GAP line, instead
     * of dropping a stream that only just opened. Once an event has been
     * consumed the client is live, and a gap then means it fell
     * behind mid-stream: ERR and close, as before. */
    int first_wait = 1;
    for (;;) {
        /* Paused (0.37.0): stop consuming events until the stream
         * is resumed — the sequence number stays where it was, so
         * the resume replays from the ring (or ends with ERR gap
         * when the ring has scrolled past it). A client that went
         * away while paused ends the stream here. */
        if (watch_wait_paused(fd, hooks, pause_entry, &last_sent_ms) != 0)
            break;
        pulse_event_t ev;
        int r = watch_next(hooks->ctx, seq, &ev, 1000);
        if (r == 1) {
            /* Paused (0.37.0): the event arrived while a PAUSE
             * was landing — the thread was already inside the
             * wait when the flag flipped, so the loop-top check
             * above never saw it. Do not send it and do not
             * consume it: rewind the cursor so the resume
             * replays it from the ring (or ends with ERR gap
             * when the ring has scrolled past it), then wait
             * paused. An event already being sent when the
             * pause lands — returned before the flag flipped —
             * still arrives: the pause stops the flow from the
             * moment it takes effect, it does not recall a line
             * already on the wire. */
            if (watch_pause_is_paused(pause_entry)) {
                seq = ev.seq - 1;
                continue;
            }
            first_wait = 0;
            /* Always consume the sequence number, even for a
             * filtered-out event: the next wait is for the event
             * after this one, or the same event would be returned
             * again forever. Only a matching event is sent. */
            seq = ev.seq;
            if (!watch_filter_match(&filter, &ev)) {
                /* Delivery / drop counts (0.34.0): the event was
                 * consumed but the filter kept it off the wire. */
                watch_stream_add(slot, 0, 1, 0);
                continue;
            }
            /* Phi at threshold crossing (0.60.0): a SUSPECTED
             * event this node raised in phi-accrual mode carries
             * the phi that crossed the threshold as a trailing
             * " phi=<value>" — two decimals, the same value the
             * "SUSPECT ... phi=" log line printed — so a watcher
             * sees why the suspicion fired without polling
             * METRICS for a phi that has already moved on.
             * Last-contact age (0.61.0): an event whose member was
             * heard from carries the ms since this node last
             * heard from it when the event was recorded, as a
             * trailing " last_seen_ms=<ms>" — the same value
             * JSON reports as "last_seen_ms", frozen at the
             * event so a replay still shows how quiet the peer
             * was when the transition happened, and a DEAD event
             * shows a larger age than the SUSPECTED event before
             * it — after the phi field when both are present. An
             * event with neither writes the plain five fields,
             * so existing consumers see byte-identical lines.
             * Probe counts (0.67.0): an event whose member was
             * probed carries how many direct probes this node
             * had sent the member and how many were answered
             * when the event was recorded, as trailing
             * " probes_sent=<n> probes_answered=<n>" — the same
             * values JSON reports as "probes_sent" /
             * "probes_answered" and METRICS as a PROBES line,
             * frozen at the event so a replay still shows how
             * many probes went unanswered before a SUSPECTED
             * fired, and a DEAD event shows a sent count that
             * kept climbing while the answered count stayed
             * frozen — after the last_seen_ms field when it is
             * present. Probe rate (0.68.0): a LOWRATE event
             * carries the recent probe success rate when the
             * threshold was crossed, as a trailing
             * " probe_rate=<value>" — two decimals, the same
             * value JSON reports as "probe_rate", frozen at the
             * event so a replay still shows how low the rate was
             * — after the probe counts when they are present; a
             * RATEOK event (0.69.0) carries the same field with
             * the rate when it recovered to the threshold or
             * above; no other event carries one. Suspicion
             * duration (0.70.0): a REVIVED event for a peer that
             * was SUSPECT carries how long the peer sat SUSPECT
             * before it came back ALIVE, as a trailing
             * " suspect_ms=<ms>" — the refute latency for this
             * one recovery, frozen at the event so a replay still
             * shows how long the false suspicion lasted — after
             * the probe rate when it is present; a REVIVED for a
             * DEAD peer (a restart) and every other event carry
             * no field. Mean probe RTT (0.73.0, every event
             * since 0.92.0): a SLOW event carries the peer's mean
             * probe RTT when the threshold was crossed, as a
             * trailing " rtt_mean_ms=<ms>" — the same value
             * JSON reports as "rtt_mean_ms", frozen at the event
             * so a replay still shows how slow the peer was —
             * after the suspicion duration when it is present; a
             * SLOWOK event carries the same field with the mean
             * when it recovered to the threshold or below; no
             * other event carried one before 0.92.0, when the mean
             * joined every event whose member answered a probe.
             * Last and worst probe RTT (0.92.0): an event whose
             * member had answered a probe carries the round-trip
             * time of its most recent answered direct probe and
             * the largest single direct-probe round trip over all
             * answered probes, as trailing " rtt_ms=<ms>
             * rtt_max_ms=<ms>" — the same values JSON reports
             * as "rtt_ms" / "rtt_max_ms", frozen at the event so
             * a replay still shows how slow the peer's last answer
             * was and the worst probe it ever answered — after
             * the last_gossip_ms field when it is present; a member
             * that never answered a probe carries neither. Flap
             * counts (0.76.0, every event since 0.93.0): an event
             * whose member had flapped at least once carries how
             * many of the peer's flap cycles fall inside the
             * recent window and how many it has completed in
             * total when the event was recorded, as trailing
             * " flaps_10m=<n> flap_count=<n>" — the same values
             * JSON reports as "flaps_10m" / "flap_count", frozen
             * at the event so a replay still shows how often the
             * peer had flapped when the transition happened —
             * after the mean probe RTT when it is present; a
             * FLAPRATE event was the only carrier of the recent
             * count before 0.93.0, and a FLAP event the only
             * carrier of the lifetime count, since only those
             * events had a count to report then. Traffic
             * totals (0.87.0): an event whose member had
             * exchanged gossip traffic with this node carries
             * how many messages this node had sent the member
             * and how many it had received from it, all kinds
             * summed, as trailing
             * " traffic_sent=<n> traffic_recv=<n>" — the totals
             * behind the per-kind counts JSON reports as the
             * "traffic" object and METRICS as a TRAFFIC line,
             * frozen at the event so a replay still shows how
             * much traffic the pair had exchanged — after the
             * flap_count field when it is present; a member
             * that never exchanged traffic carries none. RTT
             * histogram buckets (0.88.0): an event whose member
             * had answered a probe carries the five raw bucket
             * counts when the event was recorded, as a trailing
             * " rtt_hist=[a,b,c,d,e]" — the same buckets JSON
             * reports as "rtt_hist" and METRICS as an RTTHIST
             * line, frozen at the event so a replay still shows
             * whether the peer's tail was slow before it went
             * quiet — after the traffic totals when they are
             * present; a member that never answered a probe
             * carries none. Probe-rate history (0.88.0): an
             * event whose member had at least one sampled probe
             * rate carries the latest, minimum and sample count
             * of its sampled windowed probe success rates when
             * the event was recorded, as a trailing
             * " probe_rate_hist=<latest> <min> <samples>" — the
             * same summary METRICS reports as a RATEHIST line,
             * frozen at the event so a replay still shows how
             * low the rate had ever been — after the rtt_hist
             * field when it is present; a member never probed
             * carries none. Last-gossip age (0.89.0, every event
             * since 0.91.0): an event whose member was heard
             * gossiping from carries the ms since this node last
             * received gossip from the member when the event was
             * recorded, as a trailing " last_gossip_ms=<ms>" —
             * the same value JSON reports as "last_gossip_ms",
             * frozen at the event so a replay still shows how
             * long the peer had been silent — after the
             * probe_rate_hist field when it is present; a STALL
             * event carries the age when the threshold was
             * crossed and a STALLOK event the age when gossip
             * resumed, but a SUSPECTED or DEAD carries it too —
             * a STALL or STALLOK was the only carrier before
             * 0.91.0. Self and a member never heard gossiping
             * from carry none, never a fabricated zero. The last
             * and worst probe RTT (0.92.0) ride after it when the
             * member answered a probe — see above. Detection
             * latency (0.94.0): an event whose member has a
             * locally measured detection latency or a locally
             * swept death carries the last detection latency and
             * the last suspect-to-dead duration, as trailing
             * " detect_ms=<ms> suspect_dead_ms=<ms>" — the same
             * values JSON reports as "detect_ms" /
             * "suspect_dead_ms", frozen at the event so a replay
             * still shows how long detection took and how long
             * the suspicion lasted — after the rtt_max_ms field
             * when it is present; the two are independent, so a
             * peer suspected but not yet swept dead carries a
             * detect_ms and no suspect_dead_ms. A member with no
             * sample carries neither, never a fabricated zero.
             * Detection-latency aggregates (0.98.0): an event
             * whose member has at least one locally measured
             * suspicion carries the mean and worst detection
             * latency and how many suspicions the mean is over,
             * as trailing
             * " detect_mean_ms=<ms> detect_max_ms=<ms>
             * detect_samples=<n>" — the same values JSON reports
             * as "detect_mean_ms" / "detect_max_ms" /
             * "detect_samples", frozen at the event so a replay
             * still shows how long detection usually takes for
             * this peer, not only how long this one suspicion
             * took — after the suspect_dead_ms field when it is
             * present; and an event whose member has at least
             * one locally swept death carries the mean and worst
             * suspect-to-dead duration and how many deaths the
             * mean is over, as trailing
             * " suspect_dead_mean_ms=<ms> suspect_dead_max_ms=<ms>
             * suspect_dead_samples=<n>" — the same values JSON
             * reports as "suspect_dead_mean_ms" /
             * "suspect_dead_max_ms" / "suspect_dead_samples",
             * frozen at the event — after the detect_samples
             * field when it is present. The two triples are
             * independent, under the same gates as the last
             * values, so a detect triple always rides with a
             * detect_ms and a suspect-dead triple always rides
             * with a suspect_dead_ms. A member with no sample
             * carries neither triple, never a fabricated zero.
             * Phi-history summary (0.95.0): an event whose member
             * has a sampled phi history carries the latest and
             * maximum sampled phi and how many samples the window
             * holds, as a trailing
             * " phi_hist=<latest> <max> <samples>" — the same
             * summary METRICS reports as a PHIHIST line, frozen
             * at the event so a replay still shows how far the
             * peer's phi had climbed before the suspicion fired
             * — after the suspect_dead_samples field when it is
             * present; a node without --phi-accrual carries
             * none, never a fabricated zero. Per-kind gossip
             * traffic counts (0.96.0): an event whose member had
             * exchanged any gossip traffic with this node
             * carries how many messages of each kind — PING,
             * ACK, PING_REQ, JOIN, GOSSIP, SYNC, in
             * PULSE_TRAFFIC_KINDS order — this node had sent
             * the member and how many it had received from it,
             * as trailing
             * " traffic_sent_kinds=[a,b,c,d,e,f] traffic_recv_kinds=[a,b,c,d,e,f]"
             * — the same per-kind counts JSON reports as the
             * "traffic" object, frozen at the event so a replay
             * still shows which kinds of traffic the pair had
             * exchanged before the peer went quiet — after the
             * phi_hist field when it is present, under the same
             * gate as the traffic totals, so the two always ride
             * together; self and a member that never exchanged
             * any traffic carry none, never a fabricated zero.
             * Full phi history (0.97.0): an event whose member
             * has a sampled phi history carries the member's
             * whole 16-sample phi history, as a trailing
             * " phi_hist_list=[[age,phi],[age,phi],...]" — the
             * same [age_ms, phi] pairs JSON reports as
             * "phi_history", oldest first, ages in ms since the
             * node started, frozen at the event so a replay
             * still shows how phi climbed sample by sample
             * before the suspicion fired — after the
             * traffic_recv_kinds field when it is present,
             * under the same gate as the phi_hist summary, so
             * the two always ride together; self and a member
             * with no sampled history carry none, never a
             * fabricated zero. Member source and metadata
             * (0.99.0): an event whose member is still in the
             * table carries where this node learned it from as
             * a trailing " source=<word>" — "self", "seed",
             * "peer-file" or "discovered", the same provenance
             * JSON reports as "source" — after the
             * phi_hist_list field when it is present, and an
             * event whose member carries at least one annotation
             * carries them as a trailing
             * " meta=<k=v,k=v>" — the same pairs JSON reports
             * as the "meta" object — after the source when it
             * is present; a member already gone from the table
             * carries neither, and a member with no annotations
             * carries no meta field, never a fabricated empty
             * one. Indirect counters (1.11.0): an event whose
             * member has any indirect-probe count carries the
             * four per-member counts as trailing
             * " indirect_requested=<n> indirect_answered=<n>
             * indirect_unanswered=<n> indirect_relayless=<n>"
             * after the meta field when it is present, frozen
             * at the event; self and a member never escalated
             * about carry none, never a fabricated zero. Relay
             * counters (1.13.0): an event whose member has any
             * relay count carries the three per-member counts
             * as trailing " relay_forwarded=<n>
             * relay_expired=<n> relay_dropped=<n>" after the
             * indirect counters when they are present, frozen
             * at the event; self and a member nobody asked
             * this node to relay about carry none, never a
             * fabricated zero. Seed-rejoin count (1.14.0): an
             * event whose member is a seed this node has
             * re-joined carries the per-seed re-JOIN count as
             * trailing " seed_rejoins=<n>" after the relay
             * counters when they are present, frozen at the
             * event; self and a member that is not a re-joined
             * seed carry none, never a fabricated zero.
             * Seed-rejoin failure streak (1.47.0): the same
             * event carries the seed's consecutive unanswered
             * streak as trailing " seed_rejoin_failures=<n>"
             * after seed_rejoins, frozen at the event (0 once
             * the seed answered); same gate and absence rule.
             * Seed-rejoin backoff (1.48.0): the same event
             * carries the delay before the next re-JOIN as
             * trailing " seed_rejoin_backoff_ms=<n>" after
             * seed_rejoin_failures, frozen at the event (0
             * once the seed answered); same gate and absence
             * rule. Seed last-rejoin time (1.49.0): the same
             * event carries the wall-clock unix-ms time of
             * the most recent re-JOIN as trailing
             * " seed_last_rejoin_ms=<n>" after
             * seed_rejoin_backoff_ms, frozen at the event
             * (kept, not reset, once the seed answered);
             * same gate and absence rule. Seed last-rejoin
             * age (1.52.0): the same event carries the age
             * of that most recent re-JOIN at record time as
             * trailing " seed_last_rejoin_age_ms=<n>" after
             * seed_last_rejoin_ms, frozen at the event (kept
             * ageing across later events, not reset, once
             * the seed answered); same gate and absence
             * rule. Seed-rejoin next-due time (1.54.0): the
             * same event carries when the next re-JOIN was
             * due as trailing
             * " seed_rejoin_next_due_ms=<n>" after
             * seed_last_rejoin_age_ms, frozen at the event
             * (0 once the seed answered, no retry pending);
             * same gate and absence rule. Pending
             * seed-rejoin next-due-in countdown (1.72.0):
             * an event whose member seed had a retry
             * pending carries how long remained until it
             * fired as trailing
             * " seed_rejoin_next_due_in_ms=<n>" after
             * seed_rejoin_next_due_ms, frozen at the
             * event (clamped to 0 past the deadline;
             * absent for a healed seed, never a due-now
             * 0); same narrower pending-only gate as
             * SNAPSHOT (1.58.0). Pending
             * seed-retry count (1.71.0): every event the
             * node records carries the cluster-wide count
             * as trailing " seed_rejoin_pending=<n>" after
             * seed_rejoin_next_due_in_ms /
             * seed_rejoin_next_due_ms when present,
             * frozen at the event (0 a real nothing-pending
             * reading, self included); absent only on an
             * event recorded through an older entry point
             * or loaded from a pre-1.71.0 persisted line. */
            size_t used = (size_t)snprintf(
                line, sizeof line, "EVENT %llu %s %s %u %lld",
                (unsigned long long)ev.seq,
                pulse_event_type_name(ev.type), ev.id,
                ev.incarnation, (long long)ev.unix_ts);
            if (ev.phi >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi=%.2f", ev.phi);
                used = strlen(line);
            }
            if (ev.last_seen_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " last_seen_ms=%lld",
                         (long long)ev.last_seen_ms);
                used = strlen(line);
            }
            if (ev.probes_sent >= 0) {
                snprintf(line + used, sizeof line - used,
                         " probes_sent=%lld probes_answered=%lld",
                         (long long)ev.probes_sent,
                         (long long)ev.probes_answered);
                used = strlen(line);
            }
            if (ev.probe_rate >= 0) {
                snprintf(line + used, sizeof line - used,
                         " probe_rate=%.2f", ev.probe_rate);
                used = strlen(line);
            }
            if (ev.suspect_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " suspect_ms=%lld",
                         (long long)ev.suspect_ms);
                used = strlen(line);
            }
            if (ev.rtt_mean_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " rtt_mean_ms=%lld",
                         (long long)ev.rtt_mean_ms);
                used = strlen(line);
            }
            if (ev.flaps_10m >= 0) {
                snprintf(line + used, sizeof line - used,
                         " flaps_10m=%lld",
                         (long long)ev.flaps_10m);
                used = strlen(line);
            }
            if (ev.flap_count >= 0) {
                snprintf(line + used, sizeof line - used,
                         " flap_count=%lld",
                         (long long)ev.flap_count);
                used = strlen(line);
            }
            if (ev.traffic_sent >= 0) {
                snprintf(line + used, sizeof line - used,
                         " traffic_sent=%lld traffic_recv=%lld",
                         (long long)ev.traffic_sent,
                         (long long)ev.traffic_recv);
                used = strlen(line);
            }
            if (ev.rtt_hist[0] >= 0) {
                snprintf(line + used, sizeof line - used,
                         " rtt_hist=[%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.rtt_hist[0],
                         (long long)ev.rtt_hist[1],
                         (long long)ev.rtt_hist[2],
                         (long long)ev.rtt_hist[3],
                         (long long)ev.rtt_hist[4]);
                used = strlen(line);
            }
            if (ev.probe_rate_hist_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " probe_rate_hist=%.2f %.2f %lld",
                         ev.probe_rate_hist_latest,
                         ev.probe_rate_hist_min,
                         (long long)ev.probe_rate_hist_samples);
                used = strlen(line);
            }
            if (ev.probe_rate_hist_buckets[0] >= 0) {
                snprintf(line + used, sizeof line - used,
                         " probe_rate_hist_buckets=[%lld,%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.probe_rate_hist_buckets[0],
                         (long long)ev.probe_rate_hist_buckets[1],
                         (long long)ev.probe_rate_hist_buckets[2],
                         (long long)ev.probe_rate_hist_buckets[3],
                         (long long)ev.probe_rate_hist_buckets[4],
                         (long long)ev.probe_rate_hist_buckets[5]);
                used = strlen(line);
            }
            if (ev.last_gossip_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " last_gossip_ms=%lld",
                         (long long)ev.last_gossip_ms);
                used = strlen(line);
            }
            if (ev.rtt_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " rtt_ms=%lld rtt_max_ms=%lld",
                         (long long)ev.rtt_ms,
                         (long long)ev.rtt_max_ms);
                used = strlen(line);
            }
            if (ev.detect_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " detect_ms=%lld",
                         (long long)ev.detect_ms);
                used = strlen(line);
            }
            if (ev.suspect_dead_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " suspect_dead_ms=%lld",
                         (long long)ev.suspect_dead_ms);
                used = strlen(line);
            }
            if (ev.detect_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " detect_mean_ms=%lld detect_max_ms=%lld "
                         "detect_samples=%lld",
                         (long long)ev.detect_mean_ms,
                         (long long)ev.detect_max_ms,
                         (long long)ev.detect_samples);
                used = strlen(line);
            }
            if (ev.detect_hist[0] >= 0) {
                snprintf(line + used, sizeof line - used,
                         " detect_hist=[%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.detect_hist[0],
                         (long long)ev.detect_hist[1],
                         (long long)ev.detect_hist[2],
                         (long long)ev.detect_hist[3],
                         (long long)ev.detect_hist[4]);
                used = strlen(line);
            }
            if (ev.suspect_dead_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " suspect_dead_mean_ms=%lld "
                         "suspect_dead_max_ms=%lld "
                         "suspect_dead_samples=%lld",
                         (long long)ev.suspect_dead_mean_ms,
                         (long long)ev.suspect_dead_max_ms,
                         (long long)ev.suspect_dead_samples);
                used = strlen(line);
            }
            if (ev.suspect_dead_hist[0] >= 0) {
                snprintf(line + used, sizeof line - used,
                         " suspect_dead_hist=[%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.suspect_dead_hist[0],
                         (long long)ev.suspect_dead_hist[1],
                         (long long)ev.suspect_dead_hist[2],
                         (long long)ev.suspect_dead_hist[3],
                         (long long)ev.suspect_dead_hist[4]);
                used = strlen(line);
            }
            if (ev.refute_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " refute_ms=%lld refute_mean_ms=%lld "
                         "refute_max_ms=%lld refute_samples=%lld "
                         "refute_hist=[%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.refute_ms,
                         (long long)ev.refute_mean_ms,
                         (long long)ev.refute_max_ms,
                         (long long)ev.refute_samples,
                         (long long)ev.refute_hist[0],
                         (long long)ev.refute_hist[1],
                         (long long)ev.refute_hist[2],
                         (long long)ev.refute_hist[3],
                         (long long)ev.refute_hist[4]);
                used = strlen(line);
            }
            if (ev.phi_hist_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_hist=%.2f %.2f %lld",
                         ev.phi_hist_latest,
                         ev.phi_hist_max,
                         (long long)ev.phi_hist_samples);
                used = strlen(line);
            }
            if (ev.phi_hist_buckets[0] >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_hist_buckets=[%lld,%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.phi_hist_buckets[0],
                         (long long)ev.phi_hist_buckets[1],
                         (long long)ev.phi_hist_buckets[2],
                         (long long)ev.phi_hist_buckets[3],
                         (long long)ev.phi_hist_buckets[4],
                         (long long)ev.phi_hist_buckets[5]);
                used = strlen(line);
            }
            if (ev.traffic_sent_kinds[0] >= 0) {
                snprintf(line + used, sizeof line - used,
                         " traffic_sent_kinds=[%lld,%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.traffic_sent_kinds[0],
                         (long long)ev.traffic_sent_kinds[1],
                         (long long)ev.traffic_sent_kinds[2],
                         (long long)ev.traffic_sent_kinds[3],
                         (long long)ev.traffic_sent_kinds[4],
                         (long long)ev.traffic_sent_kinds[5]);
                used = strlen(line);
                snprintf(line + used, sizeof line - used,
                         " traffic_recv_kinds=[%lld,%lld,%lld,%lld,%lld,%lld]",
                         (long long)ev.traffic_recv_kinds[0],
                         (long long)ev.traffic_recv_kinds[1],
                         (long long)ev.traffic_recv_kinds[2],
                         (long long)ev.traffic_recv_kinds[3],
                         (long long)ev.traffic_recv_kinds[4],
                         (long long)ev.traffic_recv_kinds[5]);
                used = strlen(line);
            }
            if (ev.phi_hist_list_count >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_hist_list=[");
                used = strlen(line);
                for (int s = 0; s < ev.phi_hist_list_count; s++) {
                    snprintf(line + used, sizeof line - used,
                             "%s[%lld,%.2f]", s == 0 ? "" : ",",
                             (long long)ev.phi_hist_list_ms[s],
                             ev.phi_hist_list_phi[s]);
                    used = strlen(line);
                }
                snprintf(line + used, sizeof line - used, "]");
                used = strlen(line);
            }
            if (ev.probe_rate_hist_list_count >= 0) {
                snprintf(line + used, sizeof line - used,
                         " probe_rate_hist_list=[");
                used = strlen(line);
                for (int s = 0; s < ev.probe_rate_hist_list_count; s++) {
                    snprintf(line + used, sizeof line - used,
                             "%s[%lld,%.2f]", s == 0 ? "" : ",",
                             (long long)ev.probe_rate_hist_list_ms[s],
                             ev.probe_rate_hist_list_rate[s]);
                    used = strlen(line);
                }
                snprintf(line + used, sizeof line - used, "]");
                used = strlen(line);
            }
            if (ev.source[0] != '\0') {
                snprintf(line + used, sizeof line - used,
                         " source=%s", ev.source);
                used = strlen(line);
            }
            if (ev.meta_count > 0) {
                char meta_buf[PULSE_MAX_META *
                              (PULSE_META_MAX_LEN + 1)];
                if (member_meta_format_list(ev.meta, ev.meta_count,
                                            meta_buf,
                                            sizeof meta_buf) >= 0) {
                    snprintf(line + used, sizeof line - used,
                             " meta=%s", meta_buf);
                    used = strlen(line);
                }
            }
            if (ev.indirect_requested >= 0) {
                snprintf(line + used, sizeof line - used,
                         " indirect_requested=%lld"
                         " indirect_answered=%lld"
                         " indirect_unanswered=%lld"
                         " indirect_relayless=%lld",
                         (long long)ev.indirect_requested,
                         (long long)ev.indirect_answered,
                         (long long)ev.indirect_unanswered,
                         (long long)ev.indirect_relayless);
                used = strlen(line);
            }
            if (ev.relay_forwarded >= 0) {
                snprintf(line + used, sizeof line - used,
                         " relay_forwarded=%lld"
                         " relay_expired=%lld"
                         " relay_dropped=%lld",
                         (long long)ev.relay_forwarded,
                         (long long)ev.relay_expired,
                         (long long)ev.relay_dropped);
                used = strlen(line);
            }
            if (ev.seed_rejoins >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_rejoins=%lld",
                         (long long)ev.seed_rejoins);
                used = strlen(line);
            }
            if (ev.seed_rejoin_failures >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_rejoin_failures=%lld",
                         (long long)ev.seed_rejoin_failures);
                used = strlen(line);
            }
            if (ev.seed_rejoin_backoff_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_rejoin_backoff_ms=%lld",
                         (long long)ev.seed_rejoin_backoff_ms);
                used = strlen(line);
            }
            if (ev.seed_last_rejoin_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_last_rejoin_ms=%lld",
                         (long long)ev.seed_last_rejoin_ms);
                used = strlen(line);
            }
            if (ev.seed_last_rejoin_age_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_last_rejoin_age_ms=%lld",
                         (long long)ev.seed_last_rejoin_age_ms);
                used = strlen(line);
            }
            if (ev.seed_rejoin_next_due_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_rejoin_next_due_ms=%lld",
                         (long long)ev.seed_rejoin_next_due_ms);
                used = strlen(line);
            }
            if (ev.seed_rejoin_next_due_in_ms >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_rejoin_next_due_in_ms=%lld",
                         (long long)
                             ev.seed_rejoin_next_due_in_ms);
                used = strlen(line);
            }
            if (ev.phi_threshold_effective >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_threshold_effective=%.2f",
                         ev.phi_threshold_effective);
                used = strlen(line);
            }
            if (ev.phi_threshold_effective_hist_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_threshold_effective_hist=%.2f %.2f %lld"
                         " phi_threshold_effective_hist_buckets="
                         "[%lld,%lld,%lld,%lld,%lld,%lld]",
                         ev.phi_threshold_effective_hist_latest,
                         ev.phi_threshold_effective_hist_max,
                         (long long)
                             ev.phi_threshold_effective_hist_samples,
                         (long long)
                             ev.phi_threshold_effective_hist_buckets[0],
                         (long long)
                             ev.phi_threshold_effective_hist_buckets[1],
                         (long long)
                             ev.phi_threshold_effective_hist_buckets[2],
                         (long long)
                             ev.phi_threshold_effective_hist_buckets[3],
                         (long long)
                             ev.phi_threshold_effective_hist_buckets[4],
                         (long long)
                             ev.phi_threshold_effective_hist_buckets[5]);
                used = strlen(line);
            }
            if (ev.phi_threshold_effective_hist_list_count >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_threshold_effective_hist_list=[");
                used = strlen(line);
                for (int s = 0;
                     s < ev.phi_threshold_effective_hist_list_count;
                     s++) {
                    snprintf(line + used, sizeof line - used,
                             "%s[%lld,%.2f]", s == 0 ? "" : ",",
                             (long long)ev
                                 .phi_threshold_effective_hist_list_ms[s],
                             ev.phi_threshold_effective_hist_list_bar[s]);
                    used = strlen(line);
                }
                snprintf(line + used, sizeof line - used, "]");
                used = strlen(line);
            }
            if (ev.phi_envelope_headroom_hist_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_envelope_headroom_hist=%.2f %.2f %lld"
                         " phi_envelope_headroom_hist_buckets="
                         "[%lld,%lld,%lld,%lld,%lld,%lld]",
                         ev.phi_envelope_headroom_hist_latest,
                         ev.phi_envelope_headroom_hist_min,
                         (long long)
                             ev.phi_envelope_headroom_hist_samples,
                         (long long)
                             ev.phi_envelope_headroom_hist_buckets[0],
                         (long long)
                             ev.phi_envelope_headroom_hist_buckets[1],
                         (long long)
                             ev.phi_envelope_headroom_hist_buckets[2],
                         (long long)
                             ev.phi_envelope_headroom_hist_buckets[3],
                         (long long)
                             ev.phi_envelope_headroom_hist_buckets[4],
                         (long long)
                             ev.phi_envelope_headroom_hist_buckets[5]);
                used = strlen(line);
            }
            if (ev.phi_envelope_headroom_hist_list_count >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_envelope_headroom_hist_list=[");
                used = strlen(line);
                for (int s = 0;
                     s < ev.phi_envelope_headroom_hist_list_count;
                     s++) {
                    snprintf(line + used, sizeof line - used,
                             "%s[%lld,%.2f]", s == 0 ? "" : ",",
                             (long long)ev
                                 .phi_envelope_headroom_hist_list_ms[s],
                             ev.phi_envelope_headroom_hist_list_headroom[s]);
                    used = strlen(line);
                }
                snprintf(line + used, sizeof line - used, "]");
                used = strlen(line);
            }
            if (ev.phi_envelope_headroom_margin_samples >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_envelope_headroom_margin=%lld %.4f",
                         (long long)ev
                             .phi_envelope_headroom_margin_samples,
                         ev.phi_envelope_headroom_margin_share);
                used = strlen(line);
            }
            /* Cluster time at margin (1.91.0): the aggregate
             * frozen at the event, after the per-member
             * margin field and before seed_rejoin_pending;
             * absent on non-adaptive / pre-1.91.0 events. */
            if (ev.phi_envelope_headroom_margin_cluster_members >= 0) {
                snprintf(line + used, sizeof line - used,
                         " phi_envelope_headroom_margin_cluster="
                         "%lld %lld %lld %.4f",
                         (long long)ev
                             .phi_envelope_headroom_margin_cluster_members,
                         (long long)ev
                             .phi_envelope_headroom_margin_cluster_margin_samples,
                         (long long)ev
                             .phi_envelope_headroom_margin_cluster_samples,
                         ev.phi_envelope_headroom_margin_cluster_share);
                used = strlen(line);
            }
            if (ev.seed_rejoin_pending >= 0) {
                snprintf(line + used, sizeof line - used,
                         " seed_rejoin_pending=%lld",
                         (long long)ev.seed_rejoin_pending);
                used = strlen(line);
            }
            if (used < sizeof line - 1) {
                line[used++] = '\n';
                line[used] = '\0';
            }
            if (send_all(fd, line) != 0) break;
            watch_stream_add(slot, 1, 0, 0);
            last_sent_ms = pulse_now_ms();
        } else if (r == -1) {
            if (first_wait && filter.have_from) {
                uint64_t new_oldest = watch_oldest_seq(hooks->ctx);
                if (new_oldest == 0) {
                    format_watch_err_gap(line, sizeof line, hooks);
                    send_all(fd, line);
                    break;
                }
                format_watch_gap(line, sizeof line, start,
                                 new_oldest, hooks);
                if (send_all(fd, line) != 0) break;
                /* Delivery / drop counts (0.34.0): the events
                 * between the replay point and the new oldest
                 * scrolled out while the stream was opening. */
                watch_stream_add(slot, 0, 0, new_oldest - start);
                last_sent_ms = pulse_now_ms();
                seq = new_oldest - 1;
                first_wait = 0;
                continue;
            }
            /* Delivery / drop counts (0.34.0): the events between
             * the last one this stream consumed and the oldest
             * still buffered scrolled out while the consumer was
             * behind — they are lost to this stream, which is
             * why it is being dropped with an ERR. */
            {
                uint64_t oldest_now = watch_oldest_seq(hooks->ctx);
                if (oldest_now > seq + 1)
                    watch_stream_add(slot, 0, 0,
                                     oldest_now - (seq + 1));
            }
            format_watch_err_gap(line, sizeof line, hooks);
            send_all(fd, line);
            break;
        } else {
            /* Timed out with nothing new: check the client is
             * still there. A peek that returns 0 is a closed
             * socket; EAGAIN means nothing to read (and the
             * client sent nothing, as expected); anything the
             * client did send is ignored — WATCH takes no input
             * after the command line. */
            char c;
            ssize_t n = recv(fd, &c, 1, MSG_PEEK | MSG_DONTWAIT);
            if (n == 0) break;
            if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK &&
                errno != EINTR)
                break;
            /* Heartbeat (0.32.0): nothing sent for 5 s means the
             * stream looks dead to a client that cannot tell a
             * quiet cluster from a half-open connection, so send
             * a HEARTBEAT line with the current unix time. It
             * carries no sequence number and ignores the filter:
             * it is the stream saying it is alive, not an event.
             * The wait above times out every second, so the
             * heartbeat lands within a second of the 5 s mark. */
            int64_t now_ms = pulse_now_ms();
            if (now_ms - last_sent_ms >= WATCH_HEARTBEAT_IDLE_MS) {
                /* Wall-clock unix seconds, like the EVENT
                 * timestamps — not pulse_now_ms, which is
                 * CLOCK_MONOTONIC and means nothing to a client —
                 * trailing the live pending seed-retry count
                 * (1.63.0). */
                format_watch_heartbeat(line, sizeof line, hooks);
                if (send_all(fd, line) != 0) break;
                last_sent_ms = now_ms;
            }
        }
    }
    close(fd);
}

typedef struct {
    int fd;
    const control_hooks_t *hooks;
    /* The WATCH argument, copied: the thread outlives the
     * connection's line buffer, so it must own its copy. */
    char arg[CONTROL_MAX_LINE];
    /* Delivery / drop counts (0.34.0): the registry slot this
     * stream counts into (-1 when the registry was full), and
     * the session number it was assigned at start. */
    int slot;
    uint64_t session;
    /* Pause / resume (0.37.0): this stream's entry in the pause
     * list (NULL when its allocation failed — the stream then
     * runs unpausable). The thread frees it when the stream
     * ends. */
    watch_pause_entry_t *pause_entry;
} watch_arg_t;

static void *watch_thread(void *arg) {
    watch_arg_t *w = arg;
    int slot = w->slot;
    watch_pause_entry_t *pause_entry = w->pause_entry;
    handle_watch(w->fd, w->hooks, w->arg, slot, pause_entry);
    free(w);
    /* The stream is over: give its pause entry back (a later
     * PAUSE for this session must answer "unknown session") and
     * its registry slot, and leave the subscriber count. */
    watch_pause_unregister(pause_entry);
    /* The stream is over: this subscriber leaves the count and
     * gives its registry slot back. The increment happened in
     * start_watch before the thread was created, so the count can
     * never dip below zero here. */
    watch_stream_unregister(slot);
    pthread_mutex_lock(&g_watch_mu);
    g_watch_current--;
    pthread_mutex_unlock(&g_watch_mu);
    return NULL;
}

/* Start a WATCH stream on its own detached thread. Returns 1 when
 * the thread owns the fd now (the caller must not close it), 0
 * when the reply was already sent and the caller should close. */
static int start_watch(int fd, const control_hooks_t *hooks,
                       const char *arg) {
    if (!hooks->watch_next || !hooks->watch_latest_seq ||
        !hooks->watch_oldest_seq) {
        send_err(fd, hooks, "ERR watch not supported");
        return 0;
    }
    watch_arg_t *w = malloc(sizeof *w);
    if (!w) {
        send_err(fd, hooks, "ERR watch not supported");
        return 0;
    }
    w->fd = fd;
    w->hooks = hooks;
    snprintf(w->arg, sizeof w->arg, "%s", arg ? arg : "");
    /* Count the session before the thread starts: a thread that
     * runs and exits fast must not decrement before this increment
     * lands. On a create failure the session never ran, so the
     * count is given back. The session number doubles as the
     * stream's key in the delivery / drop registry (0.34.0). */
    pthread_mutex_lock(&g_watch_mu);
    g_watch_current++;
    g_watch_total++;
    w->session = g_watch_total;
    pthread_mutex_unlock(&g_watch_mu);
    w->slot = watch_stream_register(w->session);
    /* Pause / resume (0.37.0): register the stream's pause entry
     * before the thread starts, so a PAUSE sent the moment the
     * stream opens already finds it. */
    w->pause_entry = watch_pause_register(w->session);
    pthread_t th;
    if (pthread_create(&th, NULL, watch_thread, w) != 0) {
        watch_pause_unregister(w->pause_entry);
        watch_stream_unregister(w->slot);
        pthread_mutex_lock(&g_watch_mu);
        g_watch_current--;
        g_watch_total--;
        pthread_mutex_unlock(&g_watch_mu);
        free(w);
        send_err(fd, hooks, "ERR watch not supported");
        return 0;
    }
    pthread_detach(th);
    return 1;
}

/* Handle one connection. Returns 1 when the fd was handed to a
 * WATCH thread (the caller must not close it), 0 otherwise. */
static int handle_connection(int fd, const control_hooks_t *hooks) {
    char line[CONTROL_MAX_LINE];
    int n = read_line(fd, line, sizeof line);
    if (n < 0) return 0;
    if (n == 0) {
        send_err(fd, hooks, "ERR empty command");
        return 0;
    }
    /* Split the command word from its argument. */
    char *sp = strchr(line, ' ');
    char *arg = NULL;
    if (sp) {
        *sp = '\0';
        arg = sp + 1;
        while (*arg == ' ') arg++;
    }
    if (strcmp(line, "MEMBERS") == 0) {
        handle_members(fd, hooks);
    } else if (strcmp(line, "PEERS") == 0) {
        handle_peers(fd, hooks);
    } else if (strcmp(line, "STATUS") == 0) {
        handle_status(fd, hooks);
    } else if (strcmp(line, "LEAVE") == 0) {
        handle_leave(fd, hooks, arg);
    } else if (strcmp(line, "META") == 0) {
        handle_meta(fd, hooks, arg);
    } else if (strcmp(line, "RELOAD") == 0) {
        handle_reload(fd, hooks);
    } else if (strcmp(line, "METRICS") == 0) {
        handle_metrics(fd, hooks);
    } else if (strcmp(line, "PROMETHEUS") == 0) {
        handle_prometheus(fd, hooks);
    } else if (strcmp(line, "JSON") == 0) {
        handle_json(fd, hooks);
    } else if (strcmp(line, "WATCH") == 0) {
        /* WATCH PAUSE <session> / WATCH RESUME <session>
         * (0.37.0) are one-shot commands on a separate
         * connection, not new streams: they pause or resume an
         * existing WATCH stream by its session number. Anything
         * else starts a stream. (A bare "PAUSE" was never a valid
         * filter token, so no valid WATCH is affected.) */
        if (arg && (strcmp(arg, "PAUSE") == 0 ||
                    strncmp(arg, "PAUSE ", 6) == 0 ||
                    strcmp(arg, "RESUME") == 0 ||
                    strncmp(arg, "RESUME ", 7) == 0)) {
            handle_watch_pause(fd, hooks, arg);
        } else {
            return start_watch(fd, hooks, arg);
        }
    } else {
        send_err(fd, hooks, "ERR unknown command");
    }
    return 0;
}

void control_serve(int fd, const control_hooks_t *hooks) {
    for (;;) {
        struct sockaddr_storage peer;
        socklen_t peerlen = sizeof peer;
        int conn = accept(fd, (struct sockaddr *)&peer, &peerlen);
        if (conn < 0) {
            if (errno == EINTR) continue;
            return; /* listen socket shut down: stop serving */
        }
        /* A WATCH hands its fd to its own thread; every other
         * command is served here and the connection closes. */
        if (!handle_connection(conn, hooks)) close(conn);
    }
}
