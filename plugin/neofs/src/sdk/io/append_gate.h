#pragma once

#include <mutex>

#include "kytestore/cpp/runtime.h"

namespace neofs::sdk::internal {
// Reads on an exclusive handle can cross a pending publication. The append owner
// may itself need this Photon worker to finish CS IO. Hold a logical gate across
// IO and hold the native mutex only while changing or testing that gate.
class AppendGate {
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
  bool held_ = false;                     // Publisher callbacks never acquire the gate.
};
}  // namespace neofs::sdk::internal
