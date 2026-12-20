#pragma once
#include <algorithm>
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
  DiskAllocationSpace Sample() const { return Space(total_, charged_.load(std::memory_order_relaxed)); }
  // Sample the backing filesystem off the RPC path. A preallocated image,
  // blocks left behind by an old server, or other files on the mount can
  // exhaust real storage before the Blobstores reach the disk watermark.
  void ObserveBacking(uint64_t image_bytes, uint64_t allocated_bytes, uint64_t available_bytes) {
    const auto remaining = image_bytes - std::min(image_bytes, allocated_bytes);
    const auto free = std::min(remaining, available_bytes) / unit_;
    const auto used = std::min(total_, charged_.load(std::memory_order_relaxed));
    capacity_.store(used + std::min(total_ - used, free), std::memory_order_relaxed);
  }
  void BlockGrowth() { capacity_.store(0, std::memory_order_relaxed); }
  DiskAllocationSpace Admission() const { return Space(Capacity(), charged_.load(std::memory_order_relaxed)); }
  bool Reserve(uint64_t growth, unsigned rate) {
    uint64_t old = charged_.load(std::memory_order_relaxed);
    do {
      if (!Space(Capacity(), old).AllowsGrowth(rate, growth)) return false;
      if (!growth) return true;
    } while (!charged_.compare_exchange_weak(old, old + growth, std::memory_order_relaxed));
    return true;
  }

 private:
  uint64_t Capacity() const { return std::min(total_, capacity_.load(std::memory_order_relaxed)); }
  DiskAllocationSpace Space(uint64_t total, uint64_t charged) const {
    return {total, charged >= total ? 0 : total - charged, unit_};
  }
  uint64_t unit_ = 0;                           // Bytes in a Blobstore allocation unit.
  uint64_t total_ = 0;                          // Disk-wide units after deducting all partition metadata.
  std::atomic<uint64_t> charged_{0};            // Live and reserved units across RTCs.
  std::atomic<uint64_t> capacity_{UINT64_MAX};  // Effective allocation ceiling at the last sample.
};
}  // namespace kyte::v2::local
