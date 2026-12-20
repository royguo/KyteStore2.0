#pragma once
#include <malloc.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <limits>
#include <optional>

#include "chunkserver/chunk_types.h"
#include "common/memory.h"
#include "kytestore/c/client.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
struct MetadataStats : DiskSpaceUsage {
  uint64_t bytes = 0;                                          // Current managed metadata bytes.
  uint64_t peak_bytes = 0;                                     // Peak managed metadata bytes.
  uint64_t byte_limit = 0;                                     // Metadata memory limit in bytes.
  uint64_t record_limit = 0;                                   // Maximum number of admitted records.
  uint64_t rejected = 0;                                       // Metadata reservations rejected.
  uint64_t locators = 0;                                       // Physical locator records.
  uint64_t records = 0;                                        // Logical Chunk records.
  uint64_t preparing = 0;                                      // Records reserved for a pending create.
  uint64_t recovery_pending = 0;                               // Records awaiting recovery.
  uint64_t reclaim_pending = 0;                                // Records awaiting reclamation.
  std::array<uint64_t, KYTESTORE_CHUNK_STATE_COUNT> states{};  // Chunk counts indexed by disposition.
};
// Owner-thread sub-budget. Allocations still use ordinary new/delete, so the
// existing process allocator charges them exactly once to the global budget.
class MetadataBudget {
 public:
  class Limit : public std::bad_alloc {};
  // Owner-local containers draw from a common process limit only when a
  // directory grows or shrinks. Reads and in-place updates stay owner-only.
  struct Shared {
    std::atomic<uint64_t> bytes{0}, records{0};
    static bool Take(std::atomic<uint64_t>& total, uint64_t count, uint64_t limit) {
      auto old = total.load(std::memory_order_relaxed);
      do {
        if (old > limit || count > limit - old) return false;
      } while (!total.compare_exchange_weak(old, old + count, std::memory_order_relaxed));
      return true;
    }
  };
  explicit MetadataBudget(MetadataOptions options = {}, Shared* shared = nullptr)
      : options_(options), shared_(shared) {}
  bool ReserveRecord() {
    if (!shared_ || Shared::Take(shared_->records, 1, options_.max_records)) return true;
    ++stats_.rejected;
    return false;
  }
  void ReturnRecords(size_t n) {
    if (shared_ && n) shared_->records.fetch_sub(n, std::memory_order_relaxed);
  }
  const MetadataOptions& options() const { return options_; }
  bool AllowRecords(size_t count) {
    if (count <= std::min(options_.max_records, MetadataOptions::kMaxRecords)) return true;
    ++stats_.rejected;
    return false;
  }
  bool Charge(size_t bytes) {
    if (bytes > options_.max_bytes - stats_.bytes ||
        (shared_ && !Shared::Take(shared_->bytes, bytes, options_.max_bytes))) {
      ++stats_.rejected;
      return false;
    }
    stats_.bytes += bytes;
    stats_.peak_bytes = std::max(stats_.peak_bytes, stats_.bytes);
    return true;
  }
  void Release(size_t bytes) {
    assert(bytes <= stats_.bytes);
    stats_.bytes -= bytes;
    if (shared_) shared_->bytes.fetch_sub(bytes, std::memory_order_relaxed);
  }
  void SetLocators(size_t count) { stats_.locators = count; }
  MetadataStats Snapshot() const {
    auto s = stats_;
    s.byte_limit = options_.max_bytes;
    s.record_limit = std::min(options_.max_records, MetadataOptions::kMaxRecords);
    return s;
  }

 private:
  MetadataOptions options_;
  Shared* shared_;
  MetadataStats stats_;
};
// Used only by the directory and physical locator containers. Rebind also
// accounts hash buckets/deque blocks, including old+new storage during growth.
template <class T>
class MetadataAllocator {
 public:
  using value_type = T;
  MetadataBudget* budget;
  explicit MetadataAllocator(MetadataBudget* b = nullptr) : budget(b) {}
  template <class U>
  MetadataAllocator(const MetadataAllocator<U>& other) : budget(other.budget) {}
  T* allocate(size_t n) {
    if (n > std::numeric_limits<size_t>::max() / sizeof(T)) throw std::bad_alloc();
    const auto bytes = n * sizeof(T);
    assert(budget);
    if (!budget->Charge(bytes)) throw MetadataBudget::Limit();
    void* p = nullptr;
    try {
      p = kytestore::memory::Allocate(bytes, alignof(T));
    } catch (...) {
      budget->Release(bytes);
      throw;
    }
    const auto actual = ::malloc_usable_size(p);
    if (actual > bytes && !budget->Charge(actual - bytes)) {
      kytestore::memory::Free(p, alignof(T));
      budget->Release(bytes);
      throw MetadataBudget::Limit();
    }
    return static_cast<T*>(p);
  }
  void deallocate(T* p, size_t) noexcept {
    budget->Release(::malloc_usable_size(p));
    kytestore::memory::Free(p, alignof(T));
  }
  template <class U>
  bool operator==(const MetadataAllocator<U>& other) const {
    return budget == other.budget;
  }
};
}  // namespace kyte::v2::local
