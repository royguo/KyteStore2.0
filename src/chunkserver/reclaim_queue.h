#pragma once

#include <array>
#include <cstddef>
#include <cstdint>

namespace kyte::v2::local {
// Hints belong to the same RTC as the partition's LocalKV. The lifecycle
// journal and the tombstones remain sufficient after overflow or restart.
class ReclaimQueue {
 public:
  struct Hint {
    uint64_t id;   // Local Chunk ID, reusable after physical removal.
    uint64_t uid;  // Physical incarnation accepted by Delete.
    uint64_t sn;   // Committed logical deletion in this partition's journal.
  };
  static constexpr size_t kCapacity = 256;
  static constexpr size_t kBatch = 32;
  static constexpr uint64_t kBusyUs = 3000;   // Limit extra work competing with a reader or mutation.
  static constexpr uint64_t kIdleUs = 25000;  // Cap an otherwise idle partition's share of each 100 ms tick.
  void Push(Hint h) noexcept {
    if (size_ == kCapacity) return;
    slots_[(head_ + size_) % kCapacity] = h;
    ++size_;
  }
  bool Pop(Hint& h) noexcept {
    if (!size_) return false;
    h = slots_[head_];
    head_ = (head_ + 1) % kCapacity;
    --size_;
    return true;
  }
  void Clear() noexcept { size_ = 0; }
  size_t Size() const noexcept { return size_; }

 private:
  std::array<Hint, kCapacity> slots_{};  // Fixed storage, with no allocations after committing a deletion.
  size_t head_ = 0;                      // Next entry to validate.
  size_t size_ = 0;                      // Hints awaiting their first attempt.
};
}  // namespace kyte::v2::local
