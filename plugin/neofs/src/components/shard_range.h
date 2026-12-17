#pragma once

#include <cstdint>

namespace neofs::components {
// A contiguous slice of a ring. Callers supply a valid start and 1 <= size <= total.
// Both point routing and enumeration use the same order, including across zero.
class ShardRange {
 public:
  constexpr ShardRange(uint16_t total, uint16_t first, uint16_t size) : total_(total), first_(first), size_(size) {}
  constexpr uint16_t Size() const { return size_; }
  constexpr uint16_t At(uint16_t slot) const {
    const unsigned n = first_ + slot;
    return n < total_ ? n : n - total_;
  }
  // A nonmember yields Size(), even for an out-of-bounds physical ID.
  constexpr uint16_t Slot(uint16_t id) const {
    if (id >= total_) return size_;
    const unsigned n = id >= first_ ? id - first_ : total_ - first_ + id;
    return n < size_ ? n : size_;
  }
  constexpr bool Contains(uint16_t id) const { return Slot(id) < size_; }
  constexpr uint16_t ForHash(uint64_t hash) const { return size_ == 1 ? first_ : At(hash % size_); }

 private:
  uint16_t total_;  // Ring size in physical shards.
  uint16_t first_;  // First physical shard, inclusive.
  uint16_t size_;   // Number of consecutive members.
};
}  // namespace neofs::components
