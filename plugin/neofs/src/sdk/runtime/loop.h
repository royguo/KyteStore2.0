#pragma once

#include <mutex>
#include <utility>

#include "kytestore/cpp/runtime.h"

namespace neofs::sdk::internal {
// A successful Post reserves a slot but the coroutine can still fail to
// start. A timer or renewal registration needs a live consumer before it
// may promise progress. All starts use the same owner's predicate mutex.
class RuntimeLoop {
 public:
  using Condition = kytestore::BlobSdkCondition;
  explicit RuntimeLoop(kytestore::BlobSdkRuntime runtime = {}) : runtime_(std::move(runtime)) {}
  bool Start(std::unique_lock<std::mutex>& lock, auto run) { return Start(lock, runtime_, std::move(run)).ok(); }
  kytestore::Status Start(std::unique_lock<std::mutex>& lock, const kytestore::BlobSdkRuntime& runtime, auto run) {
    if (!submitted_) {
      auto status = runtime.Post([this, mutex = lock.mutex(), run = std::move(run), done = done_](auto code) noexcept {
        {
          std::lock_guard lock(*mutex);
          code_ = code;
          ready_ = true;
          started_.notify_all();
        }
        if (!code) run();
        done.Signal();
      });
      if (!status.ok()) return status;
      submitted_ = true;
    }
    if (!ready_) started_.wait(lock, [this] { return ready_; });
    return {code_, {}};
  }
  // The owner has stopped admission, signaled shutdown and released its mutex.
  void Join() {
    if (submitted_) done_.Wait();
  }

 private:
  kytestore::BlobSdkRuntime runtime_;       // Optional default runtime of a lazy timer.
  kytestore::BlobSdkEvent done_;            // One terminal signal including failed starts.
  Condition started_;                       // Wake every concurrent starter once the callback runs.
  bool submitted_ = false;                  // Accepted by the runtime and must be joined.
  bool ready_ = false;                      // Startup result published under the owner mutex.
  kytestore_status_t code_ = KYTESTORE_OK;  // Sticky failure if allocation of the coroutine stack failed.
};
}  // namespace neofs::sdk::internal
