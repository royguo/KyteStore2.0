#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>

#include "common/memory/instance_budget.h"
#include "kytestore/c/io_limits.h"
#include "protocol/openmetrics_counters.h"
#include "sdk/runtime/task_budget.h"

namespace kytestore::blob {
// Per-instance counters. Read routes count extents; batching counts original application requests.
class BlobMetrics {
 public:
  explicit BlobMetrics(bool report_workers = false) : report_workers_(report_workers) {}
  enum Route { Direct, Alternate, EcFull, EcTail };
  enum Refresh { EndOfFile, StaleSource, SourcesExhausted };
  void Served(Route route) noexcept { routes_[route].fetch_add(1, std::memory_order_relaxed); }
  void Refreshed(Refresh reason) noexcept { refreshes_[reason].fetch_add(1, std::memory_order_relaxed); }
  void WriteRefresh() noexcept { write_refreshes_.fetch_add(1, std::memory_order_relaxed); }
  void SkipWriteRefresh() noexcept { skipped_write_refreshes_.fetch_add(1, std::memory_order_relaxed); }
  enum DiskEvent { Open, Skip, ProbeStarted, Recovered, CheckSent, CheckFailed };
  void Disk(DiskEvent event) noexcept { disk_[event].fetch_add(1, std::memory_order_relaxed); }
  void JoinedRefresh() noexcept { refresh_joins_.fetch_add(1, std::memory_order_relaxed); }
  void Failed() noexcept { failures_.fetch_add(1, std::memory_order_relaxed); }

  void CooldownSkip() noexcept { skips_.fetch_add(1, std::memory_order_relaxed); }
  void Probe() noexcept { probes_.fetch_add(1, std::memory_order_relaxed); }

  void DigestMismatch() noexcept { digest_mismatches_.fetch_add(1, std::memory_order_relaxed); }
  void OpenedDispatcher(uint32_t bound) noexcept {
    if (bound == 1) connects_.fetch_add(1, std::memory_order_relaxed);
    if (report_workers_) dispatchers_.fetch_add(1, std::memory_order_relaxed);
    auto peak = max_per_disk_.load(std::memory_order_relaxed);
    while (peak < bound && !max_per_disk_.compare_exchange_weak(peak, bound, std::memory_order_relaxed)) {
    }
  }
  uint32_t PeakDispatchers() const { return max_per_disk_.load(std::memory_order_relaxed); }
  void ReadGroups(size_t count) noexcept { groups_.fetch_add(count, std::memory_order_relaxed); }
  void ParallelReadBatch() noexcept { parallel_batches_.fetch_add(1, std::memory_order_relaxed); }
  void ReadCallbackWait() noexcept { callback_waits_.fetch_add(1, std::memory_order_relaxed); }
  void Batched(bool append, size_t count) noexcept { batched_[append].fetch_add(count, std::memory_order_relaxed); }

  template <class NetworkStats>
  std::string OpenMetrics(const memory::InstanceBudget& memory, NetworkStats network,
                          const PluginTasks& plugins) const {
    kyte::protocol::OpenMetricsCounters out;
    out.Gauge("kytestore_sdk_blob_io_threads", network.threads);
    out.Gauge("kytestore_sdk_blob_control_threads", network.control);
    out.Gauge("kytestore_sdk_blob_worker_threads", network.threads + network.control);
    out.Gauge("kytestore_sdk_blob_worker_limit", network.worker_limit);
    if (plugins.pending.load() || plugins.completed.load() || plugins.rejected.load()) {
      out.Gauge("kytestore_sdk_blob_plugin_task_limit", plugins.limit);
      out.Gauge("kytestore_sdk_blob_plugin_tasks", plugins.pending.load());
      out.Family("kytestore_sdk_blob_plugin_completions");
      out.Sample(plugins.completed.load());
      out.Family("kytestore_sdk_blob_plugin_rejections");
      out.Sample(plugins.rejected.load());
    }
    out.Family("kytestore_sdk_blob_request_jobs");
    out.Sample(network.requests);
    out.Family("kytestore_sdk_blob_unit_jobs");
    out.Sample(network.units);
    out.Family("kytestore_sdk_blob_local_unit_jobs");
    out.Sample(network.local);
    out.Gauge("kytestore_sdk_blob_inflight_rpcs", network.active);
    out.Gauge("kytestore_sdk_blob_inflight_rpcs_peak", network.peak);
    out.Gauge("kytestore_sdk_blob_inflight_rpcs_limit", network.limit);
    out.Gauge("kytestore_sdk_blob_connections_per_disk_limit", network.per_disk_limit);
    out.Gauge("kytestore_sdk_blob_disk_stream_handlers", network.lanes);
    out.Gauge("kytestore_sdk_blob_disk_stream_stack_reserved_bytes",
              uint64_t{network.lanes} * KYTESTORE_DATA_CONNECTION_STACK_BYTES);
    out.Gauge("kytestore_sdk_blob_disk_rtc_extra_sockets", network.worker_sockets);
    out.Gauge("kytestore_sdk_blob_disk_stream_socket_estimated_bytes",
              (uint64_t{network.lanes} + network.worker_sockets) * KYTESTORE_DATA_SOCKET_ALLOWANCE_BYTES);
    out.Family("kytestore_sdk_blob_disk_stream_idle_closes");
    out.Sample(network.idle_closed);
    if (network.cache_enabled) {
      out.Gauge("kytestore_sdk_chunk_cache_used_bytes", network.cache_used);
      out.Gauge("kytestore_sdk_chunk_cache_files", network.cache_files);
      out.Gauge("kytestore_sdk_chunk_cache_inflight", network.cache_inflight);
      out.Family("kytestore_sdk_chunk_cache_hit_bytes");
      out.Sample(network.cache_hits);
      out.Family("kytestore_sdk_chunk_cache_evictions");
      out.Sample(network.cache_evictions);
      out.Family("kytestore_sdk_chunk_cache_errors");
      out.Sample(network.cache_errors);
    }
    constexpr std::array routes{"direct", "alternate", "ec_full", "ec_tail"};
    constexpr std::array reasons{"eof", "stale_source", "sources_exhausted"};
    out.Family("kytestore_sdk_blob_read_extents");
    for (size_t i = 0; i < routes.size(); ++i)
      out.Sample(routes_[i].load(std::memory_order_relaxed), {{"route", routes[i]}});
    out.Family("kytestore_sdk_blob_read_map_refreshes");
    for (size_t i = 0; i < reasons.size(); ++i)
      out.Sample(refreshes_[i].load(std::memory_order_relaxed), {{"reason", reasons[i]}});
    out.Family("kytestore_sdk_blob_append_failure_map_refreshes");
    out.Sample(write_refreshes_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_append_failure_map_refresh_skips");
    out.Sample(skipped_write_refreshes_.load(std::memory_order_relaxed));
    constexpr std::array disk_events{"cooldown_open", "skip", "probe", "recovered", "check_sent", "check_failed"};
    out.Family("kytestore_sdk_blob_disk_events");
    for (size_t i = 0; i < disk_events.size(); ++i)
      out.Sample(disk_[i].load(std::memory_order_relaxed), {{"event", disk_events[i]}});
    out.Family("kytestore_sdk_blob_read_map_refresh_joins");
    out.Sample(refresh_joins_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_read_failures");
    out.Sample(failures_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_read_source_events");
    out.Sample(skips_.load(std::memory_order_relaxed), {{"event", "cooldown_skip"}});
    out.Sample(probes_.load(std::memory_order_relaxed), {{"event", "probe"}});
    out.Family("kytestore_sdk_blob_uaw_digest_mismatches");
    out.Sample(digest_mismatches_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_disk_connections");
    out.Sample(connects_.load(std::memory_order_relaxed));
    // Legacy applications may use a fixed 4 KiB buffer even when the SSD cache is enabled.
    if (report_workers_) {
      out.Family("kytestore_sdk_blob_disk_dispatchers");
      out.Sample(dispatchers_.load(std::memory_order_relaxed));
      out.Gauge("kytestore_sdk_blob_dispatchers_per_disk_peak", max_per_disk_.load(std::memory_order_relaxed));
    }
    out.Family("kytestore_sdk_blob_parallel_read_groups");
    out.Sample(groups_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_read_scheduler_events");
    out.Sample(parallel_batches_.load(std::memory_order_relaxed), {{"event", "parallel_batch"}});
    out.Sample(callback_waits_.load(std::memory_order_relaxed), {{"event", "callback_wait"}});
    out.Family("kytestore_sdk_blob_batched_requests");
    out.Sample(batched_[0].load(std::memory_order_relaxed), {{"operation", "pread"}});
    out.Sample(batched_[1].load(std::memory_order_relaxed), {{"operation", "append"}});
    out.Family("kytestore_sdk_blob_memory_rejections");
    out.Sample(memory.Rejections());
    out.Gauge("kytestore_sdk_blob_memory_reserved_bytes", memory.Used());
    out.Gauge("kytestore_sdk_blob_memory_limit_bytes", memory.Limit());
    return out.Finish();
  }

 private:
  std::array<std::atomic<uint64_t>, 4> routes_{};
  std::array<std::atomic<uint64_t>, 3> refreshes_{};
  std::array<std::atomic<uint64_t>, CheckFailed + 1> disk_{};
  std::atomic<uint64_t> refresh_joins_{}, write_refreshes_{}, skipped_write_refreshes_{};
  std::array<std::atomic<uint64_t>, 2> batched_{};
  const bool report_workers_;             // The budget-aware API requests per-disk worker metrics.
  std::atomic<uint64_t> dispatchers_{};   // Total successful dispatcher bindings across all disks.
  std::atomic<uint32_t> max_per_disk_{};  // Peak bound network workers for a single disk generation.
  std::atomic<uint64_t> connects_{}, groups_{}, digest_mismatches_{};
  std::atomic<uint64_t> parallel_batches_{};  // Batches admitted alongside another on the same read handle.
  std::atomic<uint64_t> callback_waits_{};    // Ready batches waiting for their callback turn.
  std::atomic<uint64_t> failures_{}, skips_{}, probes_{};
};
}  // namespace kytestore::blob
