#pragma once

#include <algorithm>
#include <atomic>

#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
constexpr uint64_t kMiB = 1ULL << 20;
inline uint64_t AutomaticMemtable(uint64_t rocksdb_bytes) { return std::min(128 * kMiB, rocksdb_bytes / 4); }

// Host discovery stays outside the deterministic planner. The caller passes a prepared, private options copy.
ResourceLimits AvailableResources();
Status SizeResources(KiteCacheOptions& options, ResourceLimits host, const BlobSdkRuntime::Plan* borrowed,
                     ResourcePlan& out);
SdkOptions BlobOptions(std::string_view endpoints, const ResourcePlan& plan);

// Only originating calls use this window. A saturated client must still serve inbound peer traffic,
// finish its pending Blob IOs and renew leases. Rejection never waits behind a bucket mutex.
// Isolate the shared admission counter from per-operation metrics on the hot read path.
class alignas(64) CallWindow {
 public:
  explicit CallWindow(uint32_t limit) : available_(limit) {}
  uint32_t Available() const { return available_.load(std::memory_order_relaxed); }
  uint64_t Rejected() const { return rejected_.load(std::memory_order_relaxed); }
  class Permit {
   public:
    explicit Permit(CallWindow& window) : window_(window) {
      auto left = window_.available_.load(std::memory_order_relaxed);
      while (left && !window_.available_.compare_exchange_weak(left, left - 1, std::memory_order_relaxed)) {
      }
      acquired_ = left != 0;
      if (!acquired_) window_.rejected_.fetch_add(1, std::memory_order_relaxed);
    }
    Permit(const Permit&) = delete;
    Permit& operator=(const Permit&) = delete;
    ~Permit() {
      if (acquired_) window_.available_.fetch_add(1, std::memory_order_relaxed);
    }
    explicit operator bool() const { return acquired_; }

   private:
    CallWindow& window_;  // Owner outlives all calls, including a pressure Put waiting for eviction.
    bool acquired_;       // Only admitted operations return a slot.
  };

 private:
  std::atomic<uint64_t> rejected_{0};  // Requests refused before invoking an owner.
  std::atomic<uint32_t> available_;    // Free originating KV slots shared across the entire instance.
};
}  // namespace kytestore::kitecache
