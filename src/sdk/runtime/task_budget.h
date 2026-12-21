#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>

#include "client/sdk_runtime.h"

namespace kytestore::blob {
// A timer owns a stack even while parked. Limit plugin stacks to an eighth of the instance
// budget and charge actual reservations through the same executor as Blob requests.
class PluginTasks {
 public:
  static constexpr uint32_t Limit(uint64_t memory) {
    return std::min<uint64_t>(UINT32_MAX, memory / 8 / (kKyteBlobJobStackBytes + 512));
  }
  explicit PluginTasks(uint64_t memory) : limit(Limit(memory)) {}
  bool Admit() {
    auto n = pending.load(std::memory_order_relaxed);
    while (n < limit) {
      if (pending.compare_exchange_weak(n, n + 1, std::memory_order_relaxed)) return true;
    }
    return false;
  }
  void Finish(bool accepted) {
    (accepted ? completed : rejected).fetch_add(1, std::memory_order_relaxed);
    pending.fetch_sub(1, std::memory_order_relaxed);
  }
  const uint32_t limit;               // Shared by all plugins attached to this SDK.
  std::atomic<uint32_t> pending{};    // Includes callbacks, suspended jobs and timers.
  std::atomic<uint64_t> completed{};  // Accepted jobs whose callback has returned.
  std::atomic<uint64_t> rejected{};   // Capacity, startup or worker queue rejections.
};
}  // namespace kytestore::blob
