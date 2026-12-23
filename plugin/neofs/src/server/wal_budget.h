#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <set>

#include "kytestore/cpp/runtime.h"

namespace neofs {
// One NM-wide reservation for queued descriptors, tentative edits and
// encoded frames. SDK data bytes stay in Data Blobs. This bounds estimated
// publication work, not the peer transport buffers or the process RSS.
class WalBudget {
 public:
  struct Sample {
    uint64_t used = 0;      // Charges held until the group replies or is discarded.
    uint64_t peak = 0;      // High water mark across all mounted shards.
    uint64_t waiting = 0;   // Live reservations stalled before entering a shard.
    uint64_t wait_us = 0;   // Total admission delay of previously stalled reservations.
    uint64_t rejected = 0;  // Requests that could never fit, even on an idle NM.
    uint64_t waits = 0;     // Number of requests parked before entering any shard.
  };
  static constexpr uint64_t Limit(uint64_t memory) { return memory / 64; }
  static constexpr uint32_t GroupItems(uint64_t limit) { return std::clamp<uint64_t>(limit / (32u << 10), 256, 4096); }
  static constexpr uint64_t Charge(size_t blocks) {
    // Per-RPC job, receipt and allocator overhead plus the descriptor,
    // extent edits, private overlay and WAL bytes for each scattered block.
    return 8192 + 1024 * blocks;
  }
  explicit WalBudget(uint64_t limit) : limit_(limit) {}
  uint64_t Bytes() const { return limit_; }
  Sample Stats() const {
    std::lock_guard lock(mutex_);
    return sample_;
  }

  // The service clears its admission flag first. Synchronize with Take's
  // predicate so a waiter cannot miss the withdrawal before it parks.
  void WakeWaiters() {
    std::lock_guard lock(mutex_);
    if (sample_.waiting) changed_.notify_all();
  }

  class Reservation {
   public:
    Reservation() = default;
    Reservation(const Reservation&) = delete;
    Reservation& operator=(const Reservation&) = delete;
    ~Reservation() {
      if (owner_) owner_->Release(bytes_);
    }
    // Acquire before any shard mutex or transaction slot. Existing
    // reservations never wait for a second reservation to commit.
    bool Acquire(WalBudget& owner, size_t blocks, const std::atomic<bool>* ready = nullptr) {
      if (owner_) return false;
      const auto bytes = Charge(blocks);
      if (!owner.Take(bytes, ready)) return false;
      owner_ = &owner;
      bytes_ = bytes;
      return true;
    }

   private:
    WalBudget* owner_ = nullptr;  // Lives through the peer drain.
    uint64_t bytes_ = 0;          // Exactly one release, including cancellation.
  };

 private:
  void Advance() {
    ++serving_;
    while (!cancelled_.empty() && cancelled_.erase(serving_)) ++serving_;
    if (serving_ != next_) changed_.notify_all();
  }
  bool Take(uint64_t bytes, const std::atomic<bool>* ready) {
    std::unique_lock lock(mutex_);
    if (bytes > limit_) {
      ++sample_.rejected;
      return false;
    }
    const auto turn = next_++;
    auto fits = [&] { return turn == serving_ && bytes <= limit_ - sample_.used; };
    if (!fits()) {
      // Avoid a clock read on the uncontended path.
      const auto start = std::chrono::steady_clock::now();
      ++sample_.waits;
      ++sample_.waiting;
      changed_.wait(lock, [&] { return (ready && !ready->load()) || fits(); });
      --sample_.waiting;
      sample_.wait_us +=
          std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
      // A withdrawn waiter can be anywhere in the FIFO. Skip its
      // ticket even if older healthy waiters are still blocked.
      if (ready && !ready->load()) {
        if (turn == serving_)
          Advance();
        else
          cancelled_.insert(turn);
        return false;
      }
    }
    sample_.used += bytes;
    sample_.peak = std::max(sample_.peak, sample_.used);
    Advance();
    return true;
  }
  void Release(uint64_t bytes) {
    std::lock_guard lock(mutex_);
    sample_.used -= bytes;
    if (serving_ != next_) changed_.notify_all();
  }

  const uint64_t limit_;                 // Derived once from the effective process budget.
  mutable std::mutex mutex_;             // Short accounting sections only.
  kytestore::BlobSdkCondition changed_;  // Park the requesting coroutine without blocking its worker.
  uint64_t next_ = 0, serving_ = 0;      // FIFO admission prevents large requests starving.
  std::set<uint64_t> cancelled_;         // Allocated only on out-of-order withdrawal.
  Sample sample_;                        // Protected by mutex_.
};
}  // namespace neofs
