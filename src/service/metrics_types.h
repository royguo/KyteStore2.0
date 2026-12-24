#pragma once
#include <array>
#include <string>
#include <string_view>
#include <type_traits>

#include "chunkserver/chunk_types.h"
#include "chunkserver/io_metrics.h"
#include "common/memory_budget.h"
#include "protocol/batch_read.h"
#include "protocol/rtc_route.h"
#include "service/chunkserver_options.h"
#include "service/maintenance_types.h"

namespace kyte::v2::local {
class MetricsConfig {
 public:
  static Result Validate(const MetricsOptions&);
  static bool ValidInterval(uint64_t seconds) noexcept {
    return seconds >= MetricsOptions::kMinIntervalSeconds && seconds <= MetricsOptions::kMaxIntervalSeconds;
  }
};
struct MetricsHistogram {
  // Disjoint buckets internally; encoders export cumulative Prometheus buckets.
  static constexpr std::array<uint64_t, 13> kBoundsUs = {10,    50,     100,    500,     1000,    5000,      10000,
                                                         50000, 100000, 500000, 1000000, 5000000, UINT64_MAX};
  std::array<uint64_t, kBoundsUs.size()> buckets{};  // Latency observations by bucket.
  uint64_t count = 0;                                // Number of observations.
  uint64_t sum_us = 0;                               // Sum of observed microseconds.
  void Observe(uint64_t us) noexcept {
    size_t i = 0;
    while (us > kBoundsUs[i]) ++i;
    ++buckets[i];
    ++count;
    sum_us += us;
  }
};
struct OperationMetrics {
  uint64_t requests = 0;     // Requests received for this operation.
  uint64_t completed = 0;    // Requests completed.
  uint64_t failed = 0;       // Requests that completed with an error.
  uint64_t bytes = 0;        // Payload bytes recorded for this operation.
  MetricsHistogram latency;  // End-to-end latency histogram.
};
struct RpcConnectionStats {
  uint64_t active = 0;             // Open data sockets including handshakes.
  uint64_t rdma_active = 0;        // Subset of active data sockets accepted by the RDMA listener.
  uint64_t stack_bytes = 0;        // Virtual stack capacity of active and cached data handlers, outside managed memory.
  uint64_t cached_bytes = 0;       // Portion of stack_bytes retained for reuse after disconnect.
  uint64_t socket_bytes = 0;       // Estimated transport bytes for open sockets, not measured RSS.
  uint32_t limit = 0;              // Configured ceiling for open data sockets.
  uint64_t created = 0;            // Handler fibers allocated since listener construction.
  uint64_t reused = 0;             // Sockets assigned an existing idle handler fiber.
  uint64_t count_rejections = 0;   // Sockets rejected at the configured connection ceiling.
  uint64_t memory_rejections = 0;  // Sockets rejected after an actual allocator or transport memory failure.
  uint64_t fd_rejections = 0;      // Sockets refused to preserve descriptor headroom or by OS descriptor exhaustion.
  uint64_t rdma_accepted = 0;      // RDMA streams admitted since listener construction, including disconnected peers.
};
struct RpcRtcCounters {
  uint64_t active = 0;    // Bound connections including idle peers.
  uint64_t requests = 0;  // Validated SDK data request headers on this worker.
  uint64_t bytes = 0;     // Successful data bytes, excluding framing.
};
struct RpcMetricsSnapshot {
  TrimReadMetrics trim_reads;                  // Read interference from Trim across the sampled partitions.
  RecoveryWorkStats::Reclaim mounted_reclaim;  // Owner-published counters for every partition except partition zero.
  unsigned rtc_count = 0;                      // Active configuration, bounded to keep snapshots allocation-free.
  std::array<RpcRtcCounters, kytestore::wire::RtcRoute::kMaxWorkers> rtc{};  // Published by the disk owner.
  static constexpr std::array<std::string_view, 17> kOperations = {
      "invalid",    "create",    "append",        "read",         "sync",   "delete",       "trim",
      "info",       "inventory", "mark_readonly", "open_replica", "repair", "replica_info", "schedule_install",
      "quarantine", "seal",      "freeze"};
  uint64_t batch_read_requests = 0;      // Independent read envelopes executed on this owner.
  uint64_t batch_read_items = 0;         // Logical read requests received in those envelopes.
  uint64_t batch_read_failed_items = 0;  // Per-item failures after successful routing.
  std::array<uint64_t, kytestore::wire::BatchReadFrame::kMaxItems> batch_read_size{};  // Frames of size index + 1.
  uint64_t multi_read_requests = 0;       // Valid MultiReadChunk frames included in aggregate read traffic.
  uint64_t multi_read_ranges = 0;         // Physical intervals in those frames before storage execution.
  uint64_t multi_read_saved_ios = 0;      // Backend commands avoided by the plan before retries.
  uint64_t multi_read_shared_pages = 0;   // Requested pages served from another range in the same frame.
  uint64_t multi_read_hole_pages = 0;     // Unrequested physical pages included in planned reads.
  uint64_t multi_read_split_retries = 0;  // Failed merged reads retried on the requested subranges.
  uint64_t multi_read_failed_ranges = 0;  // Intervals returning non-OK storage statuses.
  static constexpr size_t kFreezeOperation = kOperations.size() - 1;
  static constexpr size_t kCodeCount = kytestore::client::kStatusCodeCount;
  std::array<OperationMetrics, kOperations.size()> operations{};                // Counters indexed by operation.
  std::array<uint64_t, kCodeCount> errors{};                                    // Errors indexed by status.
  std::array<IoOperationMetrics, IoOperationMetrics::kOperations.size()> io{};  // Per-stage I/O timing and counters.
  std::array<uint64_t, kyte::kAdmissionDecisionNames.size()>
      admission_decisions{};  // Decisions indexed by admission outcome.
  uint64_t sample_every =
      PhotonChunkServerOptions::kDefaultMetricsSampleEvery;  // Sampling divisor used for detailed timing.
  IoResourceMetrics resources;                               // Latest storage resource snapshot.
  kytestore::metrics::QueueSnapshot writer_wait;             // Queue of requests waiting for single-writer access.
  kytestore::metrics::QueueSnapshot repair_rpc;              // Internal repair RPC counters.
  uint64_t repair_read_budget_rejections = 0;                // Repair source reads denied by the background budget.
  RpcConnectionStats connections;                            // Owner-local data connection usage and admission.
  uint64_t writer_chunks = 0;                                // Chunks represented in the writer serialization map.
  bool store_fenced = false;                                 // The local store has fenced mutations.
};
struct MetricsReporterStats {
  uint64_t published = 0;           // Snapshots published by the producer.
  uint64_t snapshot_skips = 0;      // Snapshot collections skipped.
  uint64_t queue_skips = 0;         // Reports skipped at the queue limit.
  uint64_t encode_failures = 0;     // Encoding errors.
  uint64_t attempts = 0;            // Remote-write attempts.
  uint64_t successes = 0;           // Successful remote writes.
  uint64_t retries = 0;             // Retry attempts.
  uint64_t permanent_failures = 0;  // Unrecoverable upload errors.
  uint64_t shutdown_drops = 0;      // Reports discarded during shutdown.
  uint64_t queued = 0;              // Reports currently queued.
  uint64_t last_success_ms = 0;     // Wall-clock time of last success in milliseconds.
  uint64_t last_http_status = 0;    // Most recent HTTP status.
  uint64_t queued_peak = 0;         // Peak queued reports.
  uint64_t oldest_queued_us = 0;    // Age of the oldest queued report in microseconds.
  uint64_t snapshot_pending = 0;    // A new snapshot is waiting for collection.
  uint64_t cached_snapshots = 0;    // Number of cached snapshots.
};
struct MetricsSnapshot {
  uint64_t sequence = 0;       // Monotonic snapshot sequence.
  uint64_t monotonic_us = 0;   // Collection time on the monotonic clock in microseconds.
  uint64_t timestamp_ms = 0;   // Wall-clock collection time in milliseconds.
  uint64_t start_time_ms = 0;  // Process start time in milliseconds.
  uint64_t interval_seconds = MetricsOptions::kDefaultIntervalSeconds;  // Reporting interval in seconds.
  std::array<char, KYTESTORE_NODE_ID_MAX + 1> node_id{};                // Persistent node identity owning this disk.
  std::array<char, KYTESTORE_DISK_ID_MAX + 1> disk_id{};                // Stable disk identity labeling this report.
  bool log_summary = true;                      // Emit the aggregate diagnostic log for this snapshot.
  RpcMetricsSnapshot rpc;                       // RPC traffic measurements.
  RpcAdmissionStats transport;                  // Transport counters.
  kyte::AdmissionSnapshot admission;            // Admission measurements.
  kyte::AdmissionConfig admission_config;       // Admission limits in effect.
  kytestore::memory::BudgetSnapshot memory;     // Process memory budget snapshot.
  uint64_t metadata_records = 0;                // Number of managed metadata records.
  uint64_t cached_tail_bytes = 0;               // Resident cached tail bytes.
  uint64_t chunk_journal_sn = 0;                // Latest local lifecycle sequence.
  MaintenanceStats maintenance;                 // Per-task scheduler counters.
  RecoveryWorkStats recovery;                   // Recovery and repair counters.
  JournalMaintenanceStats journal;              // Journal and checkpoint measurements.
  BlobAuditStats blob_audit;                    // Physical object reconciliation measurements.
  Code chunk_meta_checkpoint_code = Code::kOk;  // Latest checkpoint status code.
  MetricsReporterStats reporter;                // Remote-write and collection counters.
};
static_assert(std::is_nothrow_copy_assignable_v<MetricsSnapshot>);
}  // namespace kyte::v2::local
