#pragma once
#include "blob_runtime.h"
#include "client/sdk_runtime.h"

namespace kytestore::blob {
// These process-shared workers execute Blob policy, EC and handle completions.
// Each admitted job has its own charged stack and parks on physical completion.
class BlobExecutor {
 public:
  static BlobExecutor& Requests() {
    static BlobExecutor pool(kytestore_io_group::kRequests);
    return pool;
  }
  static constexpr size_t kUnitWorkers = kKyteBlobUnitWorkers, kGroupsPerRead = 4;
  static BlobExecutor& Units() {
    static BlobExecutor pool(kytestore_io_group::kUnits);
    return pool;
  }

  template <class Action>
  kytestore_status_t Post(const std::shared_ptr<BlobRuntime>& runtime, Action run) {
#ifdef KYTE_BLOB_DATA_CLIENT
    constexpr size_t stack = kKyteBlobJobStackBytes;
    struct Job {
      std::shared_ptr<BlobRuntime> owner;    // Runtime retained until the job finishes.
      Action run;                            // Function scheduled on the worker.
      memory::InstanceBudget::Lease charge;  // Memory reserved for the job.
    };
    auto charge = memory::InstanceBudget::Lease(runtime->memory);
    if (!charge.TryGrow(stack + sizeof(Job) + 256)) return KYTESTORE_OUT_OF_MEMORY;
    auto* job = new (std::nothrow) Job{runtime, std::move(run), std::move(charge)};
    if (!job) return KYTESTORE_OUT_OF_MEMORY;
    auto code = kytestore_io_post_shared(
        group_, stack,
        [](void* arg, bool started) {
          std::unique_ptr<Job> job(static_cast<Job*>(arg));
          job->run(started);
        },
        job);
    if (code) delete job;
    return code;
#else
    return KYTESTORE_UNSUPPORTED;
#endif
  }

  template <class F>
  static Status Parallel(const std::shared_ptr<BlobRuntime>& runtime, size_t count, F&& fn) {
    if (!count) return {};
    if (count == 1) return fn(0);
    const auto deadline = BlobDeadline::Current();
    const auto receipt = BlobDeadline::Receipt();
    std::vector<Status> results(count);
    BlobCondition ready;
    std::mutex mutex;
    size_t pending = count;
    auto& pool = Units();
    for (size_t i = 0; i < count; ++i) {
      auto run = [&, i](bool started) {
        BlobDeadline scope(deadline, receipt);
        try {
          if (!started)
            results[i].code = KYTESTORE_OUT_OF_MEMORY;
          else if (deadline.Expired())
            results[i].code = KYTESTORE_DEADLINE_EXCEEDED;
          else
            results[i] = fn(i);
        } catch (const std::bad_alloc&) {
          results[i].code = KYTESTORE_OUT_OF_MEMORY;
        } catch (...) {
          results[i].code = KYTESTORE_INTERNAL;
        }
        std::lock_guard lock(mutex);
        if (!--pending) ready.notify_all();
      };
      // Run one unit inline. On local stack pressure the caller can also
      // execute another unit on its existing stack, within the same deadline.
      if (i + 1 == count || pool.Post(runtime, run)) run(true);
    }
    std::unique_lock lock(mutex);
    ready.wait(lock, [&] { return pending == 0; });
    for (auto& status : results)
      if (!status.ok()) return std::move(status);
    return {};
  }

 private:
  explicit constexpr BlobExecutor(kytestore_io_group group) : group_(group) {}
  const kytestore_io_group group_;
};
}  // namespace kytestore::blob
