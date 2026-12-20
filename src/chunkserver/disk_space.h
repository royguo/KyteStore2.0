#pragma once
#include <atomic>

#include "chunkserver/chunk_types.h"

namespace kyte::v2::local {
// The sparse images draw from one physical device. Only changes in allocated
// clusters and pending growth touch this counter. No per-partition disk quota.
class DiskSpace {
 public:
  // Called in serialized startup order, before the first registration.
  bool Add(const DiskAllocationSpace& s, uint64_t image_bytes) {
    if (!s.unit_bytes || !s.total_units || s.free_units > s.total_units) return false;
    if (!unit_) {
      unit_ = s.unit_bytes;
      total_ = image_bytes / unit_;
    }
    if (unit_ != s.unit_bytes || image_bytes / unit_ < s.total_units) return false;
    const auto overhead = image_bytes / unit_ - s.total_units;
    if (total_ <= overhead) return false;
    total_ -= overhead;
    return true;
  }
  void Reconcile(uint64_t used, uint64_t previous, uint64_t release = 0) {
    // Modular subtraction is exact: the old contribution and any reservation
    // being released have already been counted. Reconcile before giving space back.
    if (used != previous + release) charged_.fetch_add(used - previous - release, std::memory_order_relaxed);
  }
  DiskAllocationSpace Sample() const { return Space(charged_.load(std::memory_order_relaxed)); }
  bool Reserve(uint64_t growth, unsigned rate) {
    uint64_t old = charged_.load(std::memory_order_relaxed);
    do {
      if (!Space(old).AllowsGrowth(rate, growth)) return false;
      if (!growth) return true;
    } while (!charged_.compare_exchange_weak(old, old + growth, std::memory_order_relaxed));
    return true;
  }

 private:
  DiskAllocationSpace Space(uint64_t charged) const {
    return {total_, charged >= total_ ? 0 : total_ - charged, unit_};
  }
  uint64_t unit_ = 0, total_ = 0;
  std::atomic<uint64_t> charged_{0};
};
}  // namespace kyte::v2::local
