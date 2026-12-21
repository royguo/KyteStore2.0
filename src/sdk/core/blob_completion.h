#pragma once
#include <condition_variable>
#include <mutex>

#include "kytestore/c/blob.h"
#include "sdk/runtime/blob_condition.h"

namespace kytestore::blob {
class CompletionWait {
 public:
  // A submitter returning an error has not retained the callback or accepted the request.
  template <class Submit>
  static kytestore_blob_status_t Run(kytestore_blob_completion_t completion, Submit submit) {
    if (completion.done) return submit(completion);
    CompletionWait waiter;
    auto admitted = submit(kytestore_blob_completion_t{Complete, &waiter});
    if (admitted.code != KYTESTORE_OK) return admitted;
    std::unique_lock lock(waiter.mutex_);
    waiter.ready_.wait(lock, [&] { return waiter.completed_; });
    return waiter.status_;
  }

 private:
  static void Complete(void* context, kytestore_blob_status_t status) {
    auto& waiter = *static_cast<CompletionWait*>(context);
    std::lock_guard lock(waiter.mutex_);
    waiter.status_ = status;
    waiter.completed_ = true;
    // Notify under the lock. The caller may destroy this stack object as soon as it wakes.
    waiter.ready_.notify_one();
  }
  std::mutex mutex_;
  BlobCondition ready_;
  kytestore_blob_status_t status_{};
  bool completed_ = false;
};
}  // namespace kytestore::blob
