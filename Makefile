CC ?= gcc
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic -O2 -g -Isrc
LDFLAGS ?= -pthread -lm

NODE_SRC = src/node.c src/member.c src/gossip.c src/phi.c src/secret.c src/control.c src/metrics.c src/persist.c src/adaptive.c src/peerfile.c src/events.c
HEADERS = src/member.h src/gossip.h src/phi.h src/secret.h src/control.h src/metrics.h src/persist.h src/adaptive.h src/peerfile.h src/events.h

.PHONY: all test bench clean

bench: pulse-node
	bash scripts/bench_detect.sh

all: pulse-node pulse-ctl test_member test_phi test_secret test_ipv6 test_gossip test_join_retry test_metrics test_persist test_adaptive test_meta test_peerfile test_control

pulse-node: $(NODE_SRC) $(HEADERS)
	$(CC) $(CFLAGS) -o $@ $(NODE_SRC) $(LDFLAGS)

pulse-ctl: src/pulse_ctl.c src/member.c src/phi.c src/member.h src/phi.h
	$(CC) $(CFLAGS) -o $@ src/pulse_ctl.c src/member.c src/phi.c $(LDFLAGS)

test_member: tests/test_member.c src/member.c src/phi.c src/member.h src/phi.h
	$(CC) $(CFLAGS) -o $@ tests/test_member.c src/member.c src/phi.c $(LDFLAGS)

test_phi: tests/test_phi.c src/member.c src/phi.c src/member.h src/phi.h
	$(CC) $(CFLAGS) -o $@ tests/test_phi.c src/member.c src/phi.c $(LDFLAGS)

test_secret: tests/test_secret.c src/member.c src/phi.c src/gossip.c src/secret.c src/member.h src/phi.h src/gossip.h src/secret.h
	$(CC) $(CFLAGS) -o $@ tests/test_secret.c src/member.c src/phi.c src/gossip.c src/secret.c $(LDFLAGS)

test_ipv6: tests/test_ipv6.c src/member.c src/phi.c src/gossip.c src/secret.c src/member.h src/phi.h src/gossip.h src/secret.h
	$(CC) $(CFLAGS) -o $@ tests/test_ipv6.c src/member.c src/phi.c src/gossip.c src/secret.c $(LDFLAGS)

test_gossip: tests/test_gossip.c src/member.c src/phi.c src/gossip.c src/secret.c src/member.h src/phi.h src/gossip.h src/secret.h
	$(CC) $(CFLAGS) -o $@ tests/test_gossip.c src/member.c src/phi.c src/gossip.c src/secret.c $(LDFLAGS)

test_join_retry: tests/test_join_retry.c src/member.c src/phi.c src/gossip.c src/secret.c src/member.h src/phi.h src/gossip.h src/secret.h
	$(CC) $(CFLAGS) -o $@ tests/test_join_retry.c src/member.c src/phi.c src/gossip.c src/secret.c $(LDFLAGS)

test_metrics: tests/test_metrics.c src/metrics.c src/metrics.h
	$(CC) $(CFLAGS) -o $@ tests/test_metrics.c src/metrics.c $(LDFLAGS)

test_persist: tests/test_persist.c src/member.c src/phi.c src/persist.c src/member.h src/phi.h src/persist.h
	$(CC) $(CFLAGS) -o $@ tests/test_persist.c src/member.c src/phi.c src/persist.c $(LDFLAGS)

test_adaptive: tests/test_adaptive.c src/adaptive.c src/adaptive.h
	$(CC) $(CFLAGS) -o $@ tests/test_adaptive.c src/adaptive.c $(LDFLAGS)

test_meta: tests/test_meta.c src/member.c src/phi.c src/gossip.c src/secret.c src/member.h src/phi.h src/gossip.h src/secret.h
	$(CC) $(CFLAGS) -o $@ tests/test_meta.c src/member.c src/phi.c src/gossip.c src/secret.c $(LDFLAGS)

test_peerfile: tests/test_peerfile.c src/member.c src/phi.c src/peerfile.c src/member.h src/phi.h src/peerfile.h
	$(CC) $(CFLAGS) -o $@ tests/test_peerfile.c src/member.c src/phi.c src/peerfile.c $(LDFLAGS)

test_control: tests/test_control.c src/control.c src/events.c src/member.c src/phi.c src/metrics.c src/control.h src/events.h src/member.h src/phi.h src/metrics.h
	$(CC) $(CFLAGS) -o $@ tests/test_control.c src/control.c src/events.c src/member.c src/phi.c src/metrics.c $(LDFLAGS)

test: pulse-node pulse-ctl test_member test_phi test_secret test_ipv6 test_gossip test_join_retry test_metrics test_persist test_adaptive test_meta test_peerfile test_control
	./test_member
	./test_phi
	./test_secret
	./test_ipv6
	./test_gossip
	./test_join_retry
	./test_metrics
	./test_persist
	./test_adaptive
	./test_meta
	./test_peerfile
	./test_control
	bash tests/test_cluster.sh
	bash tests/test_gc.sh
	bash tests/test_rejoin.sh
	bash tests/test_phi.sh
	bash tests/test_phi_watch.sh
	bash tests/test_control.sh
	bash tests/test_secret.sh
	bash tests/test_ipv6.sh
	bash tests/test_persist.sh
	bash tests/test_sync.sh
	bash tests/test_leave.sh
	bash tests/test_join_sync.sh
	bash tests/test_adaptive.sh
	bash tests/test_jitter.sh
	bash tests/test_refute.sh
	bash tests/test_meta.sh
	bash tests/test_peerfile.sh
	bash tests/test_peerfile_reload.sh
	bash tests/test_peerfile_watch.sh
	bash tests/test_peerfile_metrics.sh
	bash tests/test_reload.sh
	bash tests/test_peers.sh
	bash tests/test_watch.sh
	bash tests/test_watch_filter.sh
	bash tests/test_watch_state_filter.sh
	bash tests/test_watch_replay.sh
	bash tests/test_watch_heartbeat.sh
	bash tests/test_watch_subscribers.sh
	bash tests/test_watch_delivery.sh
	bash tests/test_watch_event_log_cap.sh
	bash tests/test_gossip_digest_size.sh
	bash tests/test_phi_threshold_metrics.sh
	bash tests/test_phi_threshold_json.sh
	bash tests/test_phi_adaptive.sh
	bash tests/test_phi_history_json.sh
	bash tests/test_phi_history_metrics.sh
	bash tests/test_probe_rate_history_json.sh
	bash tests/test_probe_rtt_hist.sh
	bash tests/test_rtt_hist_member.sh
	bash tests/test_suspect_ms.sh
	bash tests/test_last_seen_ms.sh
	bash tests/test_last_gossip.sh
	bash tests/test_last_seen_watch.sh
	bash tests/test_rtt_metrics.sh
	bash tests/test_probe_counts.sh
	bash tests/test_probe_counts_watch.sh
	bash tests/test_traffic_watch.sh
	bash tests/test_rtt_hist_watch.sh
	bash tests/test_rtt_watch.sh
	bash tests/test_traffic_counters.sh
	bash tests/test_ping_req_relays.sh
	bash tests/test_indirect_expiry.sh
	bash tests/test_indirect_dropped.sh
	bash tests/test_indirect_forwarded.sh
	bash tests/test_indirect_requested.sh
	bash tests/test_indirect_answered.sh
	bash tests/test_indirect_unanswered.sh
	bash tests/test_indirect_relayless.sh
	bash tests/test_indirect_member.sh
	bash tests/test_indirect_event_log.sh
	bash tests/test_indirect_relay_member.sh
	bash tests/test_indirect_relay_event_log.sh
	bash tests/test_seed_rejoin_event_log.sh
	bash tests/test_snapshot_counters.sh
	bash tests/test_detect_latency.sh
	bash tests/test_detect_event_log.sh
	bash tests/test_detect_stats_event_log.sh
	bash tests/test_source_meta_event_log.sh
	bash tests/test_phi_hist_event_log.sh
	bash tests/test_phi_hist_list_event_log.sh
	bash tests/test_probe_rate_hist_list_event_log.sh
	bash tests/test_traffic_kinds_event_log.sh
	bash tests/test_flap_counter.sh
	bash tests/test_flaprate.sh
	bash tests/test_flapok.sh
	bash tests/test_flap_event.sh
	bash tests/test_flap_event_log.sh
	bash tests/test_quiet_peer.sh
	bash tests/test_quietok.sh
	bash tests/test_low_probe_rate.sh
	bash tests/test_slowok.sh
	bash tests/test_gossip_stall.sh
	bash tests/test_phi_rtt.sh
	bash tests/test_watch_backpressure.sh
	bash tests/test_watch_events_persist.sh
	bash tests/test_prometheus.sh

clean:
	rm -f pulse-node pulse-ctl test_member test_phi test_secret test_ipv6 test_gossip test_join_retry test_metrics test_persist test_adaptive test_meta test_peerfile test_control
