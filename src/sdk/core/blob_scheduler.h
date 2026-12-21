#pragma once

#include <atomic>
#include <memory>
#include <mutex>

#include "blob_io_plan.h"
#include "client/sdk_runtime.h"
#include "common/memory/instance_budget.h"
#include "common/system_util.h"

namespace kytestore::blob {
// One pool per SDK. Declare this before all of its borrowers in BlobRuntime.
// An SDK used only for synchronous catalog operations need not start any workers.
class BlobScheduler {
 public:
  BlobScheduler(memory::InstanceBudget& memory, uint32_t threads, uint32_t depth, BlobIoPlan::Disk disk)
      : charge_(memory), threads_(threads), depth_(depth), idle_us_(disk.idle_us), control_(disk.control) {}
  uint32_t Threads() const { return threads_; }
  uint32_t Depth() const { return depth_; }
  uint32_t Limit() const { return threads_ + unsigned(control_); }
#ifdef KYTE_BLOB_DATA_CLIENT
  kytestore_io_pool* Pool() const { return ready_.load(std::memory_order_acquire); }
  // Cache enablement is immutable. When enabled, InitCache runs before publishing the SDK.
  kytestore_status_t Ensure(bool cache = false) {
    if (Pool()) return KYTESTORE_OK;
    std::lock_guard lock(mutex_);
    if (pool_) return KYTESTORE_OK;
    auto charge = charge_.Sibling();
    const auto bytes = BlobIoPlan::ThreadBytes(SystemUtil::NativeThreadStackBytes());
    if (!threads_ || bytes > UINT64_MAX / Limit() || !charge.TryGrow(Limit() * bytes)) return KYTESTORE_OUT_OF_MEMORY;
    kytestore_io_pool* pool = nullptr;
    auto code = kytestore_io_pool_create_blob(threads_, depth_, idle_us_, control_, cache, &pool);
    if (code) return code;
    pool_.reset(pool);
    charge_ = std::move(charge);
    ready_.store(pool, std::memory_order_release);
    return KYTESTORE_OK;
  }
#endif
 private:
  memory::InstanceBudget::Lease charge_;  // Native stacks, held until the pool shuts down.
  const uint32_t threads_, depth_;        // Photon workers and physical IO admission limit.
  const uint64_t idle_us_;                // Socket reuse interval.
  const bool control_;                    // One dedicated native worker for synchronous control calls.
#ifdef KYTE_BLOB_DATA_CLIENT
  std::mutex mutex_;  // Serializes first use and retry after a failed start.
  std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool_{
      nullptr, kytestore_io_pool_destroy};          // Owns every native worker.
  std::atomic<kytestore_io_pool*> ready_{nullptr};  // Published once after all workers start.
#endif
};
}  // namespace kytestore::blob
