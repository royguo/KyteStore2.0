#pragma once

#include <photon/thread/thread.h>

#include <array>
#include <cstddef>
#include <cstdint>

namespace kytestore::client {
// Idle coroutines belong to a single Photon event loop. Producers still enqueue on
// IoWorker. Only that loop may resume a coroutine or withdraw its timed-out wait.
template <class Job>
class SdkJobCache {
 public:
  // Cover short gaps between scatter reads. Each of the 20 process-shared workers
  // retains at most 8 MiB of idle stack mappings, independent of SDK and disk count.
  static constexpr size_t kCapacity = 32;
  static constexpr uint64_t kIdleUs = 10'000;

  Job* Wait(uint64_t timeout_us = kIdleUs) {
    if (count_ == kCapacity) return nullptr;
    Waiter slot;
    slot.index = count_;
    idle_[count_++] = &slot;
    slot.ready.wait(1, timeout_us);
    // A timer can make us runnable just before dispatch takes the slot. The
    // handoff, not the timer result, decides who owns the accepted job.
    if (slot.index < kCapacity) {
      auto* last = idle_[--count_];
      idle_[slot.index] = last;
      last->index = slot.index;
    }
    return slot.next;
  }

  bool Resume(Job* job) {
    if (!count_) return false;
    auto* slot = idle_[--count_];
    slot->index = kCapacity;
    slot->next = job;
    slot->ready.signal(1);
    return true;
  }

  void Drain() {
    while (Resume(nullptr)) {
    }
  }

 private:
  struct Waiter {
    photon::semaphore ready;  // Signalled by dispatch or shutdown on the owning event loop.
    size_t index;             // Slot in idle_, or kCapacity after the dispatcher takes ownership.
    Job* next = nullptr;      // Transferred to the awakened coroutine. Null retires its stack.
  };
  std::array<Waiter*, kCapacity> idle_;  // Borrowed pointers to parked coroutine stacks in [0, count_).
  size_t count_ = 0;                     // Number of idle coroutines. Running jobs never occupy slots.
};
}  // namespace kytestore::client
