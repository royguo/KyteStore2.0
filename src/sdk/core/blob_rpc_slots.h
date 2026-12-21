#pragma once

#include <mutex>

#include "blob_deadline.h"
#include "common/memory/instance_budget.h"
#include "sdk/runtime/blob_condition.h"

namespace kytestore::blob {
// Cooperative limit on physical submissions. Acquire only for the RPC. A waiting decoder or a foreground
// request on the same disk can continue on its existing worker.
class BlobRpcSlots {
 public:
  BlobRpcSlots(size_t limit, memory::InstanceBudget::Lease charge)
      : limit_(limit), free_(limit), charge_(std::move(charge)) {}
  size_t Limit() const { return limit_; }
  class Permit {
   public:
    explicit Permit(BlobRpcSlots* slots) : slots_(slots) {
      if (!slots_) return;
      std::unique_lock lock(slots_->mutex_);
      if (!slots_->free_) {
        ++slots_->waiters_;
        const auto remaining = BlobDeadline::Current().Remaining();
        auto available = [&] { return slots_->free_ != 0; };
        if (remaining == UINT64_MAX)
          slots_->ready_.wait(lock, available);
        else
          expired_ = !slots_->ready_.wait_for(lock, std::chrono::microseconds(remaining), available);
        --slots_->waiters_;
        if (expired_) return;
      }
      --slots_->free_;
    }
    ~Permit() {
      if (slots_ && !expired_) {
        std::lock_guard lock(slots_->mutex_);
        ++slots_->free_;
        if (slots_->waiters_) slots_->ready_.notify_one();
      }
    }
    Permit(const Permit&) = delete;
    Permit& operator=(const Permit&) = delete;
    bool Expired() const { return expired_; }

   private:
    BlobRpcSlots* slots_;
    bool expired_ = false;
  };

 private:
  std::mutex mutex_;
  BlobCondition ready_;
  const size_t limit_;
  size_t free_;
  size_t waiters_ = 0;
  memory::InstanceBudget::Lease charge_;
};
}  // namespace kytestore::blob
