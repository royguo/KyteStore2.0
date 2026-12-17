#pragma once

#include <bit>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace neofs::components {
// Deduplicate an immutable input window in arrival order. Each occupied slot
// refers back to an original row. Hash collisions always compare the full key.
// One allocation, at most half full, with no per-key copies or node allocations.
class BatchIndex {
 public:
  explicit BatchIndex(size_t count) : count_(count) {
    if (count > UINT16_MAX) throw std::length_error("batch index overflow");
    if (count) slots_.resize(std::bit_ceil(2 * count));
  }

  // Call once per input. Return this position or the first equivalent one.
  size_t First(size_t hash, auto equal) {
    if (next_ == count_) throw std::out_of_range("batch index is full");
    const size_t mask = slots_.size() - 1;
    size_t pos = hash & mask;
    while (auto row = slots_[pos]) {
      if (equal(row - 1)) {
        ++next_;
        return row - 1;
      }
      pos = (pos + 1) & mask;
    }
    slots_[pos] = next_ + 1;
    return next_++;
  }

 private:
  std::vector<uint16_t> slots_;  // Input position plus one. Zero denotes an empty slot.
  size_t count_;                 // Number of rows in the caller's immutable input.
  size_t next_ = 0;              // Position assigned to the next call, including duplicates.
};
}  // namespace neofs::components
