#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <new>
#include <utility>

#include "blob_io_plan.h"
#include "client/sdk_runtime.h"
#include "common/memory/instance_budget.h"
#include "common/system_util.h"
#include "task_budget.h"

namespace kytestore::blob {
// One pool per SDK. Declare this before all of its borrowers in BlobRuntime.
// An SDK used only for synchronous catalog operations need not start any workers.
class BlobScheduler {
 public:
  BlobScheduler(memory::InstanceBudget& memory, uint32_t threads, uint32_t depth, BlobIoPlan::Disk disk)
      : plugins_(memory.Limit()),
        charge_(memory),
        threads_(threads),
        depth_(depth),
        idle_us_(disk.idle_us),
        control_(disk.control) {}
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
  const PluginTasks& Plugins() const { return plugins_; }
  uint32_t CurrentWorker() const {
#ifdef KYTE_BLOB_DATA_CLIENT
    return kytestore_io_current_worker(Pool());
#else
    return UINT32_MAX;
#endif
  }

  // Select a worker only at ingress. A plugin cannot accidentally move a child to
  // another worker while its parent is parked on the current loop.
  template <class Owner, class Action>
  kytestore_status_t PostPlugin(const std::shared_ptr<Owner>& owner, uint32_t worker, Action done) {
    const auto local = CurrentWorker();
    if (worker != UINT32_MAX && (worker >= threads_ || (local != UINT32_MAX && local != worker)))
      return KYTESTORE_INVALID_ARGUMENT;
    if (!plugins_.Admit()) {
      plugins_.rejected.fetch_add(1, std::memory_order_relaxed);
      return KYTESTORE_BUSY;
    }
    // A callback can drop the last SDK reference before Post returns.
    // Only a rejected job leaves its admission slot for this caller to release.
    const auto code = Post(
        owner, kytestore_io_group::kPlugin,
        [this, done](bool started) {
          done(started);
          plugins_.Finish(true);
        },
        local == UINT32_MAX ? worker : UINT32_MAX);
    if (code) plugins_.Finish(false);
    return code;
  }

  // All jobs retain their submitting instance. Account for the stack until
  // callback return, including time parked on IO, a timer or an event.
  template <class Owner, class Action>
  kytestore_status_t Post(const std::shared_ptr<Owner>& owner, kytestore_io_group group, Action run,
                          uint32_t worker = UINT32_MAX) {
#ifdef KYTE_BLOB_DATA_CLIENT
    constexpr size_t stack = kKyteBlobJobStackBytes;
    struct Job {
      std::shared_ptr<Owner> owner;          // Runtime retained until the job finishes.
      Action run;                            // Function scheduled on the worker.
      memory::InstanceBudget::Lease charge;  // Memory reserved for the job.
    };
    if (auto code = Ensure()) return code;
    auto charge = charge_.Sibling();
    if (!charge.TryGrow(stack + sizeof(Job) + 256)) return KYTESTORE_OUT_OF_MEMORY;
    auto* job = new (std::nothrow) Job{owner, std::move(run), std::move(charge)};
    if (!job) return KYTESTORE_OUT_OF_MEMORY;
    auto execute = [](void* arg, bool started) {
      std::unique_ptr<Job> job(static_cast<Job*>(arg));
      job->run(started);
    };
    auto* pool = Pool();
    auto code = worker == UINT32_MAX ? kytestore_io_post_blob(pool, group, stack, execute, job)
                                     : kytestore_io_post_on(pool, worker, stack, execute, job);
    if (code) delete job;
    return code;
#else
    return KYTESTORE_UNSUPPORTED;
#endif
  }

 private:
  PluginTasks plugins_;                   // Outstanding plugin jobs share this pool's stack budget.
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
