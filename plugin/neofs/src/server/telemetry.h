#pragma once

#include <array>
#include <atomic>

#include "gc/activity.h"
#include "protocol.h"

namespace neofs {
namespace monitoring {
class OpenMetrics;
}  // namespace monitoring
struct Telemetry {
  gc::Activity gc;  // Cumulative process activity survives shard handoff and remount.
  // Cumulative NM totals survive local shard retirement. No shard, file
  // or peer labels are added to the monitoring series.
  struct Scheduling {
    uint32_t trace_every = 0;                 // Immutable after the ownership manager starts.
    std::atomic<uint64_t> jobs{0};            // Requests dispatched from shard FIFOs, including maintenance.
    std::atomic<uint64_t> groups{0};          // Contiguous runs selected at dispatch.
    std::atomic<uint64_t> wait_us{0};         // Sum over individual requests, excluding validation.
    std::atomic<uint64_t> publishes{0};       // Deferred PublishData requests dispatched.
    std::atomic<uint64_t> batches{0};         // Groups of independent deferred streams.
    std::atomic<uint64_t> wal_groups{0};      // Actual grouped WAL attempts, excluding receipt retries.
    std::atomic<uint64_t> overlap_groups{0};  // Following groups started before WAL completion.
    std::atomic<uint64_t> overlap_jobs{0};    // Descriptors RPCs staged while a WAL was pending.
    std::atomic<uint64_t> discarded{0};       // Tentative requests discarded with their predecessor.
    std::atomic<uint64_t> apply_us{0};        // Descriptor validation and staging, once per deferred group.
    std::atomic<uint64_t> commit_us{0};       // Journal commit attempt, excluding failure recovery.
    std::atomic<uint64_t> failures{0};        // Groups ending in an ambiguous outcome.
  } scheduling;
  // Charge only the matching bin at completion. A scrape forms the cumulative
  // histogram, including +Inf, without taking a lock on the RPC path.
  static constexpr uint64_t kSlowUs = 100000;
  static constexpr std::array<uint64_t, 15> kLatencyUs{100,   250,     500,    1000,   2500,    5000,    10000,  25000,
                                                       50000, kSlowUs, 250000, 500000, 1000000, 2500000, 5000000};
  struct LogGate {
    std::atomic<int64_t> next{0};  // Earliest next automatic diagnostic, in steady-clock milliseconds.
    bool Admit(int64_t now) {
      auto due = next.load(std::memory_order_relaxed);
      return due <= now && next.compare_exchange_strong(due, now + 10000, std::memory_order_relaxed);
    }
  };
  struct Counter {
    std::array<std::atomic<uint64_t>, kLatencyUs.size() + 1> bins{};  // One non-cumulative count per latency interval.
    LogGate fault_log;                // A slow success cannot silence the next service failure.
    LogGate slow_log;                 // Limit repeated high-latency reports independently per operation.
    std::atomic<uint64_t> faults{0};  // Infrastructure faults, excluding normal filesystem results.
    std::atomic<uint64_t> calls{0};   // Peer RPCs by operation, including failures.
    std::atomic<uint64_t> errors{0};  // Transport failures and unsuccessful top-level replies.
    std::atomic<uint64_t> micros{0};  // Aggregate end-to-end NM handling time.
    std::atomic<uint64_t> slow{0};    // Handlers taking at least 100 ms.
  };
  std::array<Counter, static_cast<size_t>(kLastOperation) + 1> rpc{};  // Zero is malformed or unknown.
  std::atomic<uint64_t> stat_nodes{0};            // Rows in successful StatNode RPCs, including per-name errors.
  std::atomic<uint64_t> closed_tokens{0};         // Acknowledged pins, counted individually for a batched close.
  std::atomic<int64_t> topology_ms{0};            // Last usable CO snapshot check, zero until checked, -1 on loss.
  std::atomic<uint64_t> topology_losses{0};       // Transitions into an unavailable CO view.
  std::atomic<uint64_t> maintenance_failures{0};  // Unsuccessful scheduled shard maintenance attempts.
  std::atomic<uint64_t> malformed{0};             // Invalid shard envelopes rejected before dispatch.
  std::atomic<uint64_t> ticks{0};                 // Completed ownership passes on the shared runtime.
  std::atomic<uint64_t> maintenance{0};           // Shard maintenance attempts on that runtime.
  std::atomic<uint64_t> unmounted{0};             // Calls routed before mount or after retirement.
  std::atomic<uint64_t> takeovers{0};             // Mounted non-preferred shards.
  std::atomic<uint64_t> deferred{0};              // Mounts delayed by leases, recovery or topology.
  std::atomic<uint64_t> retirements{0};           // Services withdrawn after an assignment change.
  std::atomic<uint64_t> queries{0};               // Aggregate queries on this process.
  std::atomic<uint64_t> accepted{0};              // New shard reports.
  std::atomic<uint64_t> rejected{0};              // Reports from a different owner.
  std::atomic<uint64_t> ignored{0};               // Duplicate or superseded samples.
  std::atomic<uint64_t> send_failures{0};         // Unacknowledged report batches.
  std::atomic<uint64_t> snapshot_errors{0};       // Failed local shard samples.
  static size_t Operation(std::string_view frame) {
    if (frame.size() <= sizeof(uint32_t)) return 0;
    const auto op = DecodeOperation(static_cast<uint8_t>(frame[sizeof(uint32_t)]));
    return op <= kLastOperation ? static_cast<size_t>(op) : 0;
  }
  bool TopologyCurrent(int64_t now, uint32_t lease_ms) const {
    const auto last = topology_ms.load(std::memory_order_relaxed);
    return last > 0 && now - last < lease_ms;
  }
  void Observe(uint32_t ns, uint64_t nm, uint64_t peer, std::string_view request, std::string_view reply,
               const Status& result, uint64_t us, uint32_t trace_every);
  void ExportRpc(monitoring::OpenMetrics& metrics) const;
};
}  // namespace neofs
