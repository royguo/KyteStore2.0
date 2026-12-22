#pragma once

#include <condition_variable>
#include <deque>

#include "kytestore/tree/tree.h"

namespace kytestore::tree::bench {
// The application's main thread performs the blocking local syscalls. Even
// fdatasync on a slow disk parks only the requesting SDK coroutine. This is
// a loopback test adapter, not a second executor or a worker per tree.
class DiskLoop {
 public:
  DiskDispatch Dispatcher() {
    return [this](std::function<Status()> op) -> Status {
      auto job = std::make_shared<Job>();
      job->op = std::move(op);
      {
        std::lock_guard lock(mutex_);
        queue_.push_back(job);
      }
      wake_.notify_one();
      if (auto s = job->ready.Wait(); !s.ok()) return s;
      return std::move(job->result);
    };
  }
  template <class F>
  Status Run(const BlobSdkRuntime& runtime, F&& body) {
    Status status;
    auto start = runtime.Post([&](kytestore_status_t code) noexcept {
      try {
        status = code ? Status{code, {}} : body();
      } catch (const std::exception& e) {
        status = {KYTESTORE_INTERNAL, e.what()};
      }
      std::lock_guard lock(mutex_);
      done_ = true;
      wake_.notify_one();
    });
    if (!start.ok()) return start;
    for (;;) {
      std::shared_ptr<Job> job;
      {
        std::unique_lock lock(mutex_);
        wake_.wait(lock, [&] { return done_ || !queue_.empty(); });
        if (queue_.empty()) return status;
        job = std::move(queue_.front());
        queue_.pop_front();
      }
      job->result = job->op();
      job->ready.Signal();
    }
  }

 private:
  struct Job {
    std::function<Status()> op;  // Consumes caller buffers before signaling.
    BlobSdkEvent ready;          // Coroutine completion, safe with early signal.
    Status result;               // Single producer on the main thread.
  };
  std::mutex mutex_;                        // Only protects handoff and exit.
  std::condition_variable wake_;            // Waited on by the native main thread only.
  std::deque<std::shared_ptr<Job>> queue_;  // Requests from the runtime.
  bool done_ = false;                       // The application body has drained all trees.
};
}  // namespace kytestore::tree::bench
