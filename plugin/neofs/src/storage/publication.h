#pragma once

#include <chrono>
#include <mutex>

#include "kytestore/cpp/runtime.h"
#include "kytestore/cpp/sdk.h"
#include "model.h"

namespace neofs {
// One publication per writer. The sequencer owns the receipt until Wait, including inline completion.
// Keep the SDK callback independent of the journal and its caches, which the sequencer is still editing.
class Publication final : private kytestore::BlobCompletion {
 public:
  explicit Publication(bool terminal) : terminal_(terminal) {}
  Status Start(kytestore::BlobHandle& writer) {
    // Close checks the adopted EOF at MS and releases the lease. No separate Sync is needed at rollover.
    return terminal_ ? writer.CloseAsync(*this) : writer.SyncBlobMetaAsync(published_, *this);
  }
  // Called under a shared scheduling lock. Never wait for a pending
  // callback or a contended receipt to enlarge a publication group.
  bool Confirmed(uint64_t expected) const {
    std::unique_lock lock(mutex_, std::try_to_lock);
    return lock && finished_ && status_.ok() && !terminal_ && published_ == expected;
  }
  Status Wait(uint64_t expected) noexcept {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return finished_; });
    if (status_.ok() && !terminal_ && published_ != expected) return {KYTESTORE_OFFSET_MISMATCH, {}};
    return std::move(status_);
  }
  // Read only after Wait. Measure callback latency separately from any
  // time this receipt spends behind a previous NM publication.
  auto Completed() const { return completed_; }
  uint64_t Published() const { return published_; }
  bool Terminal() const { return terminal_; }

 private:
  void Done(Status s) noexcept override {
    std::lock_guard lock(mutex_);
    completed_ = std::chrono::steady_clock::now();
    status_ = std::move(s);
    finished_ = true;
    ready_.notify_all();
  }

  std::chrono::steady_clock::time_point completed_;  // Delivery time of the Blob SDK callback.
  const bool terminal_;                              // Close the writer instead of retaining its active tail.
  uint64_t published_ = 0;                           // SDK output, absolute EOF after SyncBlobMeta.
  mutable std::mutex mutex_;                         // Protects completion delivery to the sequencer.
  kytestore::BlobSdkCondition ready_;                // One waiter, including teardown after an encoding failure.
  bool finished_ = false;                            // The SDK has returned ownership of its output.
  Status status_;                                    // Final MS result or transport error.
};
}  // namespace neofs
