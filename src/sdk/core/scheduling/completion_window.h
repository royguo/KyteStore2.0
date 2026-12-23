#pragma once

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace kytestore::scheduling {

enum class CompletionOrder { Submission, Ready };

// The caller serializes transitions under the admission lock. Workers lend their reservations
// until the callback returns. The window never calls user code, allocates or owns a thread.
template <class Reservation, size_t Capacity>
class CompletionWindow {
 public:
  CompletionWindow(size_t limit, CompletionOrder order) : limit_(std::min(limit, Capacity)), order_(order) {}
  size_t Size() const { return size_; }
  size_t Limit() const { return limit_; }
  bool Available(const Reservation& item) const {
    if (size_ == limit_) return false;
    for (size_t i = 0; i < size_; ++i)
      if (active_[i]->Conflicts(item)) return false;
    return true;
  }
  // Reserve in submission order. A sequence number is assigned exactly once, at admission
  // for FIFO or when the worker has finished borrowing the transport for ready order.
  uint64_t Start(const Reservation& item) {
    assert(Available(item));
    active_[size_++] = &item;
    return order_ == CompletionOrder::Submission ? next_++ : 0;
  }
  uint64_t Ready(uint64_t ticket) { return order_ == CompletionOrder::Ready ? next_++ : ticket; }
  bool Turn(uint64_t ticket) const { return ticket == delivering_; }
  void Release(const Reservation& item) {
    auto end = active_.begin() + size_;
    auto pos = std::find(active_.begin(), end, &item);
    assert(pos != end);
    *pos = active_[--size_];
    ++delivering_;
  }

 private:
  const size_t limit_;                                 // Maximum concurrent reservations including pending completions.
  const CompletionOrder order_;                        // Immutable delivery policy for this window.
  std::array<const Reservation*, Capacity> active_{};  // Borrowed items in slots [0, size_).
  size_t size_ = 0;                                    // Count of reserved workers.
  uint64_t next_ = 0;                                  // Next sequence to assign, modulo 2^64.
  uint64_t delivering_ = 0;                            // Only this sequence can enter its callback.
};

// Sorted destination addresses, independent of the lifetime of the user's descriptors.
// A callback may release them while another worker checks whether it can begin writing.
template <size_t Capacity>
class OutputRanges {
 public:
  void Exclusive() { exclusive_ = true; }
  bool ExclusiveAccess() const { return exclusive_; }
  void Add(const void* data, size_t size) {
    if (!size || exclusive_) return;
    const auto begin = reinterpret_cast<uintptr_t>(data);
    if (size > std::numeric_limits<uintptr_t>::max() - begin || count_ == Capacity) {
      Exclusive();
      return;
    }
    ranges_[count_++] = {begin, begin + size};
    high_ = std::max(high_, begin + size);
  }
  void Sort() {
    std::sort(ranges_.begin(), ranges_.begin() + count_, [](Range a, Range b) { return a.begin < b.begin; });
  }
  bool Conflicts(const OutputRanges& other) const {
    if (exclusive_ || other.exclusive_) return true;
    // Separate buffer pools often have disjoint bounds. The last sorted
    // range need not have the largest end when descriptors overlap.
    if (!count_ || !other.count_ || high_ <= other.ranges_[0].begin || other.high_ <= ranges_[0].begin) return false;
    size_t i = 0, j = 0;
    while (i < count_ && j < other.count_) {
      auto a = ranges_[i], b = other.ranges_[j];
      if (a.end <= b.begin)
        ++i;
      else if (b.end <= a.begin)
        ++j;
      else
        return true;
    }
    return false;
  }

 private:
  struct Range {
    uintptr_t begin;  // First writable byte in the caller's address space.
    uintptr_t end;    // Exclusive end of this output.
  };
  std::array<Range, Capacity> ranges_;  // Initialized prefix contains the destination intervals.
  uintptr_t high_ = 0;                  // Largest exclusive end across populated ranges.
  size_t count_ = 0;                    // Number of intervals in the initialized prefix.
  bool exclusive_ = false;              // A control operation or an unrepresentable output occupies the whole window.
};
}  // namespace kytestore::scheduling
