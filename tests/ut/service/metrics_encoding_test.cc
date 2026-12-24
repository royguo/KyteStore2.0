#include <snappy.h>

#include <algorithm>
#include <bit>
#include <cassert>
#include <iostream>
#include <map>

#include "protocol/openmetrics_counters.h"
#include "remote_write.pb.h"
#include "service/metrics.h"

namespace kytestore::tests::metrics_encoding {
using namespace kyte::v2::local;
int Entry(int, char**) {
  kyte::protocol::OpenMetricsCounters counters;
  counters.Family("calls");
  counters.Sample(0);
  counters.Sample(UINT64_MAX, {{"path", "all"}});
  assert(counters.Finish() ==
         "# TYPE calls counter\ncalls_total 0\ncalls_total{path=\"all\"} 18446744073709551615\n# EOF\n");
  MetricsOptions options;
  options.node = "node-1";
  MetricsSnapshot snapshot;
  std::fill_n(snapshot.disk_id.begin(), 32, 'd');
  std::fill_n(snapshot.node_id.begin(), 32, 'a');
  snapshot.timestamp_ms = 1700000000123;
  snapshot.start_time_ms = 1700000000000;
  snapshot.rpc.resources.request_dma_bytes = 1048576;
  snapshot.rpc.resources.request_dma_rejected = 7;
  snapshot.rpc.connections.active = 5;
  snapshot.rpc.connections.rdma_active = 2;
  snapshot.rpc.connections.rdma_accepted = 5;
  snapshot.rpc.connections.reused = 12;
  snapshot.rpc.connections.limit = 200000;
  snapshot.rpc.connections.stack_bytes = 2ULL << 20;
  snapshot.rpc.connections.socket_bytes = 64ULL << 10;
  snapshot.rpc.connections.count_rejections = 4;
  snapshot.rpc.connections.memory_rejections = 3;
  snapshot.rpc.connections.fd_rejections = 1;
  snapshot.rpc.resources.queue_coverage = IoResourceMetrics::QueueCoverage::Spdk;
  snapshot.rpc.resources.io_wait.depth = 2;
  snapshot.rpc.resources.metadata.reclaim_bytes = 123;
  snapshot.rpc.resources.unmapped_bytes = 1048576;
  snapshot.rpc.trim_reads = {
      .blocked_ranges = 8, .guards = 3, .guard_us = 500000, .drain_us = 250, .active = 2, .oldest_us = 1500};
  snapshot.rpc.trim_reads.contended.Observe(1000);
  snapshot.rpc.trim_reads.contended.Observe(125000);
  snapshot.recovery.reclaim.bytes = 16384;
  snapshot.recovery.reclaim.recent = 4;
  auto& retention = snapshot.maintenance.tasks[size_t(MaintenanceTask::Retention)];
  retention.interval_us = 30000000;
  retention.started = 3;
  retention.completed = 2;
  retention.failures = 1;
  retention.last_code = Code::kIoError;
  retention.started_at_us = 100;
  snapshot.monotonic_us = 600;
  retention.durations[0] = 2;
  snapshot.journal.removed_bytes = 8192;
  snapshot.journal.barrier_hold_us = 125000;
  snapshot.rpc.operations[2].requests = 3;
  snapshot.rpc.operations[2].bytes = 8192;
  auto& histogram = snapshot.rpc.operations[2].latency;
  histogram.Observe(1);
  histogram.Observe(100);
  histogram.Observe(9000000);
  // Every byte boundary is inclusive. One byte over goes to the
  // next bucket, including the overflow bin. Empty payloads have no size.
  IoSizeHistogram probe;
  probe.Observe(0);
  assert(!probe.count);
  for (size_t i = 0; i + 1 < probe.kBounds.size(); ++i) {
    const auto edge = probe.kBounds[i];
    probe.Observe(edge);
    probe.Observe(edge + 1);
    assert(probe.buckets[i] == (i ? 2 : 1) && probe.buckets[i + 1] == 1);
  }
  const auto& bounds = IoSizeHistogram::kBounds;
  const auto aligned = std::find(bounds.begin(), bounds.end(), 65536);
  assert(bounds.end() - aligned >= 3 && aligned[1] == 17 * 4096 && aligned[2] == 18 * 4096);
  auto& payload = snapshot.rpc.io[1].sizes[size_t(IoSize::Request)];
  for (auto n : {4096, 4097, 8192, 8388609}) payload.Observe(n);
  constexpr size_t size_series = 6 * (IoSizeHistogram::kBounds.size() + 2);
  snapshot.rpc.batch_read_requests = 1;
  snapshot.rpc.batch_read_items = 4;
  snapshot.rpc.batch_read_failed_items = 2;
  snapshot.rpc.batch_read_size[3] = 1;
  size_t batch_series = 0;
  const auto body = MetricsEncoder::RemoteWrite(snapshot, options);
  assert(body.size() < MetricsOptions::kMaxEncodedBytes);
  std::string decoded;
  assert(snappy::Uncompress(body.data(), body.size(), &decoded));
  prometheus::WriteRequest request;
  assert(request.ParseFromString(decoded));
  bool found = false, running = false, pruned = false, wait_reported = false;
  unsigned connection_series = 0;
  unsigned reclaim_series = 0;
  size_t sizes = 0, payload_series = 0;
  for (const auto& series : request.timeseries()) {
    std::map<std::string, std::string> labels;
    std::string previous;
    for (const auto& label : series.labels()) {
      assert(label.name() > previous);
      previous = label.name();
      labels[label.name()] = label.value();
    }
    if (labels.at("__name__").starts_with("kytestore_chunkserver_batch_read_")) {
      ++batch_series;
      const auto& name = labels.at("__name__");
      const auto value = series.samples(0).value();
      if (name.ends_with("_size_total"))
        assert(value == 1 && labels.at("items") == "4");
      else if (name.ends_with("_failed_items_total"))
        assert(value == 2);
      else if (name.ends_with("_items_total"))
        assert(value == 4);
      else
        assert(name.ends_with("_requests_total") && value == 1);
    }
    if (labels.at("__name__").starts_with("kytestore_chunkserver_io_size_bytes_")) {
      ++sizes;
      const auto value = series.samples(0).value();
      if (labels.at("operation") == "read" && labels.at("stage") == "request") {
        ++payload_series;
        if (labels.contains("le")) {
          const auto& le = labels.at("le");
          if (le == "+Inf")
            assert(value == 4);
          else {
            const auto bound = std::stoull(le);
            assert(value == (bound < 4096 ? 0 : bound == 4096 ? 1 : 3));
          }
        } else if (labels.at("__name__").ends_with("_sum"))
          assert(value == payload.sum_bytes);
        else
          assert(value == 4);
      } else
        assert(value == 0);
    }
    if (labels.at("__name__") == "kytestore_chunkserver_trim_contended_guard_seconds_bucket") {
      const auto& bound = labels.at("le");
      assert(series.samples(0).value() == (bound == "+Inf" ? 2 : std::stod(bound) >= 0.001 ? 1 : 0));
      ++reclaim_series;
    }
    for (const auto& [name, expected] : std::initializer_list<std::pair<const char*, double>>{
             {"kytestore_chunkserver_trim_blocked_read_ranges_total", 8},
             {"kytestore_chunkserver_trim_guards_total", 3},
             {"kytestore_chunkserver_trim_guard_seconds_total", 0.5},
             {"kytestore_chunkserver_trim_reader_drain_seconds_total", 0.00025},
             {"kytestore_chunkserver_trim_active_guards", 2},
             {"kytestore_chunkserver_trim_oldest_guard_seconds", 0.0015},
             {"kytestore_chunkserver_trim_contended_guard_seconds_count", 2},
             {"kytestore_chunkserver_trim_contended_guard_seconds_sum", 0.126},
             {"kytestore_chunkserver_reclaim_pending_logical_bytes", 123},
             {"kytestore_chunkserver_reclaim_unmapped_bytes_total", 1048576},
             {"kytestore_chunkserver_reclaim_logical_bytes_total", 16384},
             {"kytestore_chunkserver_reclaim_recent_attempts_total", 4}}) {
      if (labels.at("__name__") == name) {
        assert(series.samples(0).value() == expected);
        ++reclaim_series;
      }
    }
    assert(labels.at("disk_id") == std::string(32, 'd'));
    assert(labels.at("instance") == "node-1" && labels.at("job") == "kytestore_chunkserver");
    assert(series.samples_size() == 1 && series.samples(0).timestamp() == 1700000000123);
    for (const auto& [name, expected] : std::initializer_list<std::pair<const char*, double>>{
             {"kytestore_chunkserver_connection_limit", 200000},
             {"kytestore_chunkserver_connection_stack_reserved_bytes", 2U << 20},
             {"kytestore_chunkserver_connection_socket_estimated_bytes", 64U << 10}}) {
      if (labels.at("__name__") == name) {
        assert(series.samples(0).value() == expected);
        ++connection_series;
      }
    }
    if (labels.at("__name__") == "kytestore_chunkserver_transport_connections" ||
        labels.at("__name__") == "kytestore_chunkserver_transport_connections_accepted_total") {
      const bool rdma = labels.at("transport") == "rdma";
      const bool active = labels.at("__name__") == "kytestore_chunkserver_transport_connections";
      assert(series.samples(0).value() == (active ? (rdma ? 2 : 3) : (rdma ? 5 : 7)));
      ++connection_series;
    }
    if (labels.at("__name__") == "kytestore_chunkserver_connection_handlers_reused_total") {
      assert(series.samples(0).value() == 12);
      ++connection_series;
    }
    if (labels.at("__name__") == "kytestore_chunkserver_connection_resource_rejections_total") {
      const auto& reason = labels.at("reason");
      assert((reason == "limit" && series.samples(0).value() == 4) ||
             (reason == "memory" && series.samples(0).value() == 3) ||
             (reason == "fd" && series.samples(0).value() == 1));
      ++connection_series;
    }
    if (labels.at("__name__") == "kytestore_chunkserver_request_dma_bytes")
      assert(series.samples(0).value() == 1048576);
    if (labels.at("__name__") == "kytestore_chunkserver_request_dma_rejected_total")
      assert(series.samples(0).value() == 7);
    if (labels.at("__name__") == "kytestore_chunkserver_maintenance_running_seconds" && labels["task"] == "retention")
      running = series.samples(0).value() == 0.0005;
    if (labels.at("__name__") == "kytestore_chunkserver_retention_removed_bytes_total")
      pruned = series.samples(0).value() == 8192;
    if (labels.at("__name__") == "kytestore_chunkserver_chunk_meta_checkpoint_barrier_hold_seconds")
      wait_reported = series.samples(0).value() == 0.125;
    if (labels.at("__name__") == "kytestore_chunkserver_queue_depth" && labels["queue"] == "io_wait")
      assert(series.samples(0).value() == 2);
    if (labels.at("__name__") == "kytestore_chunkserver_request_duration_seconds_bucket" &&
        labels["operation"] == "append") {
      if (labels.at("le") == "+Inf") {
        assert(series.samples(0).value() == 3);
        found = true;
      }
      if (labels.at("le") == "0.000100") assert(series.samples(0).value() == 2);
    }
  }
  assert(sizes == size_series && payload_series == IoSizeHistogram::kBounds.size() + 2);
  assert(reclaim_series == 4 + 8 + IoHistogram::kBoundsUs.size());
  assert(batch_series == 4 && connection_series == 11 && found && running && pruned && wait_reported &&
         size_t(request.timeseries_size()) < 586 + reclaim_series + 4 + size_series + batch_series);
  const auto stale = MetricsEncoder::RemoteWrite(snapshot, options, true);
  assert(snappy::Uncompress(stale.data(), stale.size(), &decoded));
  assert(request.ParseFromString(decoded));
  for (const auto& series : request.timeseries())
    assert(std::bit_cast<uint64_t>(series.samples(0).value()) == uint64_t{0x7ff0000000000002});
  options.cluster = "quoted\"\\label";
  const auto text = MetricsEncoder::OpenMetrics(snapshot, options);
  assert(text.find("kytestore_chunkserver_backpressure_waits_total") != text.npos);
  assert(text.find("kytestore_chunkserver_backpressure_limit_bytes") != text.npos);
  assert(text.find("# TYPE kytestore_chunkserver_io_size_bytes histogram\n") != text.npos);
  assert(text.find("# TYPE kytestore_chunkserver_trim_blocked_read_ranges counter\n") != text.npos);
  assert(text.find("# TYPE kytestore_chunkserver_trim_contended_guard_seconds histogram\n") != text.npos);
  assert(text.find("# TYPE kytestore_chunkserver_trim_oldest_guard_seconds gauge\n") != text.npos);
  assert(text.find(R"(operation="read",stage="request",le="8192"} 3)") != text.npos);
  assert(text.ends_with("# EOF\n"));
  assert(text.find("# TYPE kytestore_chunkserver_requests counter\n") != text.npos);
  assert(text.find("cluster=\"quoted\\\"\\\\label\"") != text.npos);
  assert(text.find("le=\"+Inf\"") != text.npos);
  // Append data counters are collected even when timing is disabled.
  snapshot.rpc.io[0].counters[size_t(IoCounter::WriteBytes)] = 4096;
  const auto unsampled = MetricsEncoder::OpenMetrics(snapshot, options);
  const auto counter = unsampled.find("kytestore_chunkserver_write_bytes_total{");
  assert(counter != unsampled.npos && unsampled.find("operation=\"append\"} 4096", counter) != unsampled.npos);
  options.node = std::string(128, 'n');
  options.cluster = std::string(128, 'c');
  assert(!MetricsEncoder::RemoteWrite(snapshot, options).empty());
  assert(!MetricsEncoder::OpenMetrics(snapshot, options).empty());
  options.cluster = std::string(128, '"');
  assert(!MetricsConfig::Validate(options).ok());
  options.cluster = std::string(64, '"');
  options.node = std::string(64, '\\');
  assert(MetricsConfig::Validate(options).ok());
  for (auto& r : snapshot.recovery.replicas) r = {UINT64_MAX, UINT64_MAX, UINT64_MAX, UINT64_MAX};
  for (auto& op : snapshot.rpc.operations) {
    op.requests = op.completed = op.failed = op.bytes = UINT64_MAX;
    op.latency.count = op.latency.sum_us = UINT64_MAX;
    op.latency.buckets = {};
    op.latency.buckets.back() = UINT64_MAX;
  }
  for (auto& op : snapshot.rpc.io) {
    op.counters.fill(UINT64_MAX);
    op.sampled_requests = UINT64_MAX;
    for (auto& h : op.sizes) {
      h.count = h.sum_bytes = UINT64_MAX;
      h.buckets = {};
      h.buckets.front() = UINT64_MAX;
    }
    for (auto& h : op.stages) {
      h.count = h.sum_us = UINT64_MAX;
      h.buckets.back() = UINT64_MAX;
    }
  }
  snapshot.rpc.rtc_count = snapshot.rpc.rtc.size();
  snapshot.rpc.resources.image_allocated_bytes = UINT64_MAX;
  snapshot.rpc.resources.filesystem_available_bytes = UINT64_MAX;
  snapshot.rpc.resources.disk_admission_bytes = UINT64_MAX;
  snapshot.rpc.resources.blob_creates.limit = 32;
  snapshot.rpc.errors.fill(UINT64_MAX);
  for (auto& task : snapshot.maintenance.tasks) {
    task.interval_us = 30000000;
    task.completed = task.started = task.failures = UINT64_MAX;
    task.durations.back() = task.total_duration_us = UINT64_MAX;
  }
  assert(!MetricsEncoder::RemoteWrite(snapshot, options).empty());
  std::cout << "bounded exposition bytes=" << MetricsEncoder::OpenMetrics(snapshot, options).size() << '\n';
  options.node = std::string(128, 'n');
  options.cluster = std::string(128, 'c');
  // Three fixed counters plus one series per possible batch size (2..max).
  snapshot.rpc.batch_read_size.fill(UINT64_MAX);
  const size_t max_batch_series = 3 + snapshot.rpc.batch_read_size.size() - 1;
  const auto largest = MetricsEncoder::RemoteWrite(snapshot, options);
  assert(snappy::Uncompress(largest.data(), largest.size(), &decoded) && request.ParseFromString(decoded));
  // Bounded control RPC histograms (8 series each) and per-kind repair counters (4 each).
  // The scrub task exports 13 scheduler series plus nine counters. The shared
  // repair limiter adds one wait counter and one series per transfer role.
  constexpr size_t scrub_series = 13 + 9 + 1 + RepairTrafficStats::kNames.size();
  constexpr size_t heartbeat_series = 2 * 13;
  // Five gauges, seven counters and the extra admission decision.
  constexpr size_t backpressure_series = 5 + 7 + 1;
  assert(size_t(request.timeseries_size()) < 587 + 6 * 8 + kytestore::client::kRepairNames.size() * 4 + scrub_series +
                                                 heartbeat_series + backpressure_series + size_series + reclaim_series +
                                                 max_batch_series + 3 * snapshot.rpc.rtc.size() + 3);
  std::cout << "saturated series=" << request.timeseries_size() << " remote_write_bytes=" << decoded.size() << '\n';
  options.node = "writer\"\\rack\n7";
  options.cluster = "cluster\\west";
  const auto escaped = MetricsEncoder::OpenMetrics(snapshot, options);
  assert(escaped.find(R"(cluster="cluster\\west",instance="writer\"\\rack\n7")") != escaped.npos);
  const auto encoded_labels = MetricsEncoder::RemoteWrite(snapshot, options);
  assert(snappy::Uncompress(encoded_labels.data(), encoded_labels.size(), &decoded));
  assert(request.ParseFromString(decoded));
  for (const auto& series : request.timeseries()) {
    const auto& labels = series.labels();
    const auto instance =
        std::find_if(labels.begin(), labels.end(), [](const auto& label) { return label.name() == "instance"; });
    assert(instance != labels.end() && instance->value() == options.node);
  }
  options.node = std::string(2048, 'n');
  bool rejected = false;
  try {
    MetricsEncoder::RemoteWrite(snapshot, options);
  } catch (const std::length_error&) {
    rejected = true;
  }
  assert(rejected);
  rejected = false;
  try {
    MetricsEncoder::OpenMetrics(snapshot, options);
  } catch (const std::length_error&) {
    rejected = true;
  }
  assert(rejected);
  return 0;
}
}  // namespace kytestore::tests::metrics_encoding
