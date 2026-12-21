#pragma once

#include <vector>

#include "kytestore/cpp/runtime.h"

namespace neofs::sdk::internal {
// A queue lane is a parked coroutine, charged against the same SDK budget as
// fanout. One join event per lane keeps destruction safe even on a pool worker.
class QueueWorkers {
 public:
  using Condition = kytestore::BlobSdkCondition;
  explicit QueueWorkers(kytestore::BlobSdkRuntime runtime) : runtime_(std::move(runtime)) {}
  void Reserve(unsigned limit) { exits_.reserve(limit); }
  size_t Size() const { return exits_.size(); }
  bool Start(auto run, auto failed) {
    kytestore::BlobSdkEvent exit;
    auto s = runtime_.Post([run, failed, exit](auto code) noexcept {
      if (!code)
        run();
      else
        failed([](auto& job) { job.Finish({KYTESTORE_OUT_OF_MEMORY, {}}); });
      exit.Signal();
    });
    if (!s.ok()) return false;
    exits_.push_back(std::move(exit));  // Capacity reserved before the first submission.
    return true;
  }
  void Wake(Condition& condition) { condition.notify_all(); }
  void Join() {
    for (const auto& exit : exits_) exit.Wait();
  }

 private:
  kytestore::BlobSdkRuntime runtime_;           // The client's existing execution pool, including its task quota.
  std::vector<kytestore::BlobSdkEvent> exits_;  // Signaled after the final access to the queue.
};
}  // namespace neofs::sdk::internal
