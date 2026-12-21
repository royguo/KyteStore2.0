#pragma once

#include <algorithm>
#include <cstdint>

#include "kytestore/c/blob.h"
#include "kytestore/c/io_limits.h"

namespace kytestore::blob {
// Size the Photon pool once per SDK. Multi-worker pools leave half the budget
// for maps, request stacks, additional disks and the application's IO windows.
struct BlobIoPlan {
  static constexpr uint32_t kMaxAutomaticLanes = 24;
  static constexpr uint64_t kDispatcherBytes = (256U << 10) + KYTESTORE_CLIENT_DISPATCH_STACK_BYTES;
  static constexpr uint64_t ThreadBytes(uint64_t stack) {
    return stack > UINT64_MAX - 4096 ? UINT64_MAX : stack + 4096;
  }
  uint32_t threads;     // Maximum shared Photon event loops. Zero rejects an infeasible explicit budget.
  const char* reason;   // Limiting input for startup diagnostics.
  bool control = true;  // Reserve a native thread unless the caller allows only one thread.

  static constexpr BlobIoPlan Resolve(uint32_t cpus, uint64_t memory, uint64_t stack, uint32_t depth,
                                      uint32_t requested) {
    if (requested > KYTESTORE_BLOB_MAX_IO_THREADS) return {0, "io-threads"};
    // Clients without a CPU budget retain the original lazy reservation and error semantics.
    if (!cpus)
      return {requested ? requested : uint32_t{KYTESTORE_BLOB_DEFAULT_IO_THREADS}, requested ? "explicit" : "default"};
    if (!memory) memory = KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES;
    if (!depth) depth = KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS;
    constexpr uint64_t extra =
        kDispatcherBytes + KYTESTORE_DATA_CONNECTION_STACK_BYTES + KYTESTORE_DATA_SOCKET_ALLOWANCE_BYTES;
    const auto bytes = ThreadBytes(stack);
    const bool control = cpus > 1;
    const uint64_t available = memory / 2;
    const auto reserve = control ? bytes : 0;
    const auto fit = reserve >= available || bytes > UINT64_MAX - extra ? 0 : (available - reserve) / (bytes + extra);
    // A small embedded SDK can have only 16 MiB with an inherited 8 MiB native
    // stack. Permit the minimum one-loop plan if a third remains for actual IO.
    // Never drop the control thread or shrink an explicit worker request here.
    const auto minimum = memory - memory / 3;
    if (!fit && requested <= 1 && reserve < minimum && extra <= minimum - reserve && bytes <= minimum - reserve - extra)
      return {1, "max-memory-bytes", control};
    const auto workers = cpus - unsigned(control);
    const auto limit = std::min({workers, depth, uint32_t{KYTESTORE_BLOB_MAX_IO_THREADS}});
    if (requested) return {requested <= std::min<uint64_t>(fit, limit) ? requested : 0, "explicit", control};
    if (fit < limit) return {static_cast<uint32_t>(fit), "max-memory-bytes", control};
    return {limit,
            limit == workers ? "cpu-budget"
            : limit == depth ? "max-inflight-rpcs"
                             : "SDK worker limit",
            control};
  }

  struct Disk {
    uint32_t lanes;         // Concurrent RPC ceiling shared by every handle targeting one disk.
    uint64_t idle_us;       // Positive reuse interval for idle lanes and additional RTC sockets.
    bool distribute_reads;  // CPU-budgeted clients can spread reads across network workers.
    const char* reason;     // Input limiting the effective lane count for startup diagnostics.
    bool control;           // One blocking control thread shares the SDK's CPU and stack budget.
    constexpr uint32_t Dispatchers(uint32_t threads, uint32_t depth) const {
      return distribute_reads ? BlobIoPlan::Workers(threads, depth, lanes) : 1;
    }
  };
  // Use the resolved worker count, including any memory or explicit thread limit. The two
  // automatic bounds keep naturally queued reads available for same-RTC aggregation.
  constexpr Disk PerDisk(bool budgeted, uint32_t depth, uint32_t requested, uint32_t idle_ms) const {
    constexpr uint32_t lanes_per_worker = 6;
    if (!depth) depth = KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS;
    if (!idle_ms) idle_ms = KYTESTORE_BLOB_DEFAULT_CONNECTION_IDLE_TIMEOUT_MS;
    uint32_t count = requested;
    const char* limit = "explicit";
    if (!count) {
      count = budgeted ? lanes_per_worker * threads : uint32_t{KYTESTORE_BLOB_DEFAULT_CONNECTIONS_PER_DISK};
      limit = budgeted ? "io-threads" : "no CPU budget";
      if (count > kMaxAutomaticLanes) {
        count = kMaxAutomaticLanes;
        limit = "automatic per-disk limit";
      }
    }
    return {std::min(count, depth), uint64_t(idle_ms) * 1000, budgeted, count > depth ? "max-inflight-rpcs" : limit,
            control};
  }

  // Lanes belong to one disk across all of its dispatchers. Allocate every
  // remainder lane once and keep all partitions nonempty.
  static constexpr uint32_t Workers(uint32_t threads, uint32_t depth, uint32_t lanes) {
    // If the disk can occupy the entire SDK, one dispatcher needs at least
    // two lanes. It can then yield one to a peer without parking its queue.
    // Target three lanes per dispatcher on busy disks so reads for the same
    // RTC can share a frame. Small fan-outs can still use up to three loops.
    const auto dispatchers = std::max(3U, lanes / 3 + unsigned(lanes % 3 != 0));
    return std::min({threads, dispatchers, lanes, std::max(1U, depth - 1)});
  }
  static constexpr uint32_t Lanes(uint32_t total, uint32_t workers, uint32_t index) {
    return total / workers + (index < total % workers);
  }
};
}  // namespace kytestore::blob
