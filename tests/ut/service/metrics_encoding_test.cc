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
  const auto body = MetricsEncoder::RemoteWrite(snapshot, options);
  assert(body.size() < MetricsOptions::kMaxEncodedBytes);
  std::string decoded;
  assert(snappy::Uncompress(body.data(), body.size(), &decoded));
  prometheus::WriteRequest request;
  assert(request.ParseFromString(decoded));
  bool found = false, running = false, pruned = false, wait_reported = false;
  unsigned connection_series = 0;
  for (const auto& series : request.timeseries()) {
    std::map<std::string, std::string> labels;
    std::string previous;
    for (const auto& label : series.labels()) {
      assert(label.name() > previous);
      previous = label.name();
      labels[label.name()] = label.value();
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
  assert(connection_series == 11 && found && running && pruned && wait_reported &&
         request.timeseries_size() < 586 + 3 + 4);
  const auto stale = MetricsEncoder::RemoteWrite(snapshot, options, true);
  assert(snappy::Uncompress(stale.data(), stale.size(), &decoded));
  assert(request.ParseFromString(decoded));
  for (const auto& series : request.timeseries())
    assert(std::bit_cast<uint64_t>(series.samples(0).value()) == uint64_t{0x7ff0000000000002});
  options.cluster = "quoted\"\\label";
  const auto text = MetricsEncoder::OpenMetrics(snapshot, options);
  assert(text.find("kytestore_chunkserver_backpressure_waits_total") != text.npos);
  assert(text.find("kytestore_chunkserver_backpressure_limit_bytes") != text.npos);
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
    for (auto& h : op.stages) {
      h.count = h.sum_us = UINT64_MAX;
      h.buckets.back() = UINT64_MAX;
    }
  }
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
                                                 heartbeat_series + backpressure_series);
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
