#pragma once

#include <mutex>

#include "kytestore/cpp/runtime.h"

namespace neofs::components {
// A lock owner can suspend in the middle of an RPC. Other requests must
// yield this worker until it resumes, including on single-worker runtimes.
class RuntimeMutex {
 public:
  void lock() {
    std::unique_lock lock(mutex_);
    if (held_) {
      ++waiters_;
      released_.wait(lock, [this] { return !held_; });
      --waiters_;
    }
    held_ = true;
  }
  void unlock() {
    std::lock_guard lock(mutex_);
    held_ = false;
    if (waiters_) released_.notify_all();
  }

 private:
  std::mutex mutex_;                      // Protects ownership and waiter registration.
  kytestore::BlobSdkCondition released_;  // Parks a coroutine or an external thread.
  unsigned waiters_ = 0;                  // Skip uncontended notifications.
  bool held_ = false;                     // True until the current logical owner unlocks.
};
}  // namespace neofs::components
