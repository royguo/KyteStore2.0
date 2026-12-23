#pragma once

#include <atomic>
#include <exception>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <thread>

#include "kytestore/cpp/runtime.h"

namespace neofs::components {
// One synchronous plan borrows its caller and, if available, extra Photon
// coroutines. Helpers hand local file access and user callbacks back to
// the calling thread before those operations can block a worker.
class FanoutGroup {
 public:
  void OnCaller(const std::function<void()>& pull);

 private:
  friend class Fanout;
  struct Pull {
    const std::function<void()>& run;  // Borrowed from a parked helper.
    kytestore::BlobSdkEvent done;      // Caller ran the operation or captured an exception.
    std::exception_ptr error;          // Rethrown on the requesting helper.
  };
  void Leave(std::exception_ptr error);
  void Drain(bool wait);
  const std::thread::id caller_ = std::this_thread::get_id();  // The thread allowed to enter blocking code.
  std::mutex mutex_;                                           // Never held across IO or an input callback.
  kytestore::BlobSdkCondition changed_;                        // Work arrived or the last helper returned.
  std::list<Pull*> pulls_;                                     // At most one borrowed frame per admitted helper.
  size_t pending_ = 1;                                         // Caller keeps the group open during submission.
  std::exception_ptr error_;                                   // Delivered after all borrowed callbacks are done.
};

class Fanout {
 public:
  // Offline in-memory backends run inline. All copies of a live dispatcher
  // share one reservation counter, including newly mounted and recovering shards.
  Fanout() = default;
  explicit Fanout(kytestore::BlobSdkRuntime runtime) : state_(std::make_shared<State>(std::move(runtime))) {}
  const kytestore::BlobSdkRuntime* Runtime() const { return state_ ? &state_->runtime : nullptr; }
  void Run(size_t count, size_t limit, const std::function<void(size_t)>& invoke,
           const std::function<bool()>& reserve_helper = {}, FanoutGroup* caller_group = nullptr) const;

 private:
  struct State {
    explicit State(kytestore::BlobSdkRuntime r) : runtime(std::move(r)) {}
    kytestore::BlobSdkRuntime runtime;  // Retains the Blob SDK's existing worker pool.
    std::atomic<size_t> busy{0};        // Extra lanes borrowed by simultaneous and nested plans.
  };
  std::shared_ptr<State> state_;  // Null only for inline execution.
};
}  // namespace neofs::components
