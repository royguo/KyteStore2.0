#pragma once
#include <array>
#include <cstddef>
#include <cstdint>

#include "chunkserver/chunk_result.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
enum class MaintenanceTask : size_t {
  ChunkMetaCheckpoint,
  Recovery,
  Metrics,
  RpcWatchdog,
  Retention,
  BlobAudit,
  RepairScrub,
  CoordinatorHeartbeat,
  MetaHeartbeat,
  Count
};
struct MaintenanceSchedule {
  static constexpr uint64_t kWatchdogUs = 100000, kRetryUs = 5000000;
  static constexpr uint64_t kReclaimUs = 100000;  // Cheap first attempts only. Full retries remain at kRetryUs.
  static constexpr std::array<const char*, size_t(MaintenanceTask::Count)> kNames = {
      "chunk_meta_checkpoint", "recovery",      "metrics", "rpc_watchdog", "retention", "blob_audit", "repair_scrub",
      "coordinator_heartbeat", "meta_heartbeat"};
  std::array<uint64_t, kNames.size()> intervals;  // Periods in microseconds indexed by maintenance task.
  static constexpr MaintenanceSchedule Host(uint64_t chunk_meta_checkpoint_us, uint64_t metrics_seconds, bool spdk,
                                            uint64_t scrub_us = ChunkRepairOptions{}.scrub_interval_us,
                                            uint64_t heartbeat_seconds = MembershipOptions::kDefaultIntervalSeconds) {
    return {{chunk_meta_checkpoint_us, kReclaimUs, metrics_seconds * 1000000, kWatchdogUs, 30000000,
             spdk ? 30000000ULL : 0, scrub_us, heartbeat_seconds * 1000000, heartbeat_seconds * 1000000}};
  }
  constexpr uint64_t operator[](MaintenanceTask task) const { return intervals[size_t(task)]; }
  constexpr size_t Enabled() const {
    size_t count = 0;
    for (size_t i = 0; i < intervals.size(); ++i) {
      // Keep a timer and owner fiber for tasks that can be enabled at runtime.
      if (intervals[i] || i == size_t(MaintenanceTask::ChunkMetaCheckpoint) ||
          i == size_t(MaintenanceTask::RepairScrub))
        ++count;
    }
    return count;
  }
  constexpr size_t Fds() const { return 1 + 2 * Enabled(); }
};
// The existing owner coroutine runs both paths serially. A stream of new
// tombstones cannot move the next full sweep into the future.
struct RecoverySchedule {
  uint64_t next_us = 0;  // Monotonic time of the next full scan. Zero also handles startup and forced repair cleanup.
  bool FullSweepDue(uint64_t now) {
    if (now < next_us) return false;
    next_us = now + MaintenanceSchedule::kRetryUs;
    return true;
  }
};
struct MaintenanceStats {
  static constexpr auto kNames = MaintenanceSchedule::kNames;
  static constexpr std::array<uint64_t, 3> kBoundsUs = {1000, 100000, UINT64_MAX};
  struct Task {
    uint64_t interval_us = 0;        // Configured interval in microseconds.
    uint64_t started = 0;            // Task executions started.
    uint64_t completed = 0;          // Task executions completed.
    uint64_t failures = 0;           // Executions returning errors.
    uint64_t last_duration_us = 0;   // Duration of the latest execution in microseconds.
    uint64_t last_delay_us = 0;      // Delay from due time to last start in microseconds.
    uint64_t started_at_us = 0;      // Monotonic timestamp of the current or last start in microseconds.
    uint64_t total_duration_us = 0;  // Accumulated execution time in microseconds.
    Code last_code = Code::kOk;      // Most recent task status.
    std::array<uint64_t, kBoundsUs.size()> durations{};  // Execution duration histogram.
  };
  std::array<Task, kNames.size()> tasks{};  // Per-task execution statistics.
};
}  // namespace kyte::v2::local
