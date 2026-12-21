#include <chrono>
#include <mutex>

#include "kytestore/c/runtime.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/core/blob_runtime.h"
#include "sdk/runtime/blob_condition.h"

struct kytestore_blob_runtime {
  std::shared_ptr<kytestore::blob::BlobRuntime> owner;  // Pins the same scheduler as its originating handles.
};

struct kytestore_blob_event {
  std::mutex lock;                       // Protects signal and registration of waiters.
  kytestore::blob::BlobCondition ready;  // Parks Photon tasks and native application callers independently.
  uint64_t sequence = 0;                 // Zero until the first signal. Each further signal advances all waiters.
};

kytestore_status_t kytestore_blob_runtime_plan(uint32_t cpu, uint64_t memory, uint32_t threads, uint32_t depth,
                                               uint32_t lanes, kytestore_blob_runtime_plan_t* out) {
  using kytestore::blob::BlobIoPlan;
  if (!out || depth > KYTESTORE_BLOB_MAX_INFLIGHT_RPCS) return KYTESTORE_INVALID_ARGUMENT;
  if (!depth) depth = KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS;
  if (!memory) memory = KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES;
  const auto plan = BlobIoPlan::Resolve(cpu, memory, kytestore::SystemUtil::NativeThreadStackBytes(), depth, threads);
  if (!plan.threads) return KYTESTORE_INVALID_ARGUMENT;
  const auto disk = plan.PerDisk(cpu != 0, depth, lanes, 0);
  *out = {plan.threads,
          unsigned(plan.control),
          depth,
          disk.lanes,
          disk.Dispatchers(plan.threads, depth),
          kytestore::blob::PluginTasks::Limit(memory),
          memory};
  return KYTESTORE_OK;
}

kytestore_status_t kytestore_blob_runtime_acquire(kytestore_blob_client_t* client, kytestore_blob_runtime_t** out) {
  if (!client) return KYTESTORE_CLOSED;
  if (!out || *out) return KYTESTORE_INVALID_ARGUMENT;
  *out = new (std::nothrow) kytestore_blob_runtime_t{client->runtime};
  return *out ? KYTESTORE_OK : KYTESTORE_OUT_OF_MEMORY;
}
void kytestore_blob_runtime_release(kytestore_blob_runtime_t* runtime) { delete runtime; }

kytestore_status_t kytestore_blob_runtime_stats(const kytestore_blob_runtime_t* runtime,
                                                kytestore_blob_runtime_stats_t* out) {
  if (!runtime) return KYTESTORE_CLOSED;
  if (!out) return KYTESTORE_INVALID_ARGUMENT;
  const auto& r = *runtime->owner;
  const auto io = r.disks.Stats();
  const auto& scheduler = r.scheduler;
  const auto& plugins = scheduler.Plugins();
  *out = {{scheduler.Threads(), scheduler.Limit() - scheduler.Threads(), scheduler.Depth(), r.disks.PerDiskLimit(),
           r.disks.WorkersPerDisk(), plugins.limit, r.memory.Limit()},
          io.threads,
          io.control,
          r.metrics.PeakDispatchers(),
          io.active,
          io.peak,
          plugins.pending.load(),
          plugins.completed.load(),
          plugins.rejected.load(),
          r.memory.Used()};
  return KYTESTORE_OK;
}
uint32_t kytestore_blob_runtime_worker(const kytestore_blob_runtime_t* runtime) {
  return runtime ? runtime->owner->scheduler.CurrentWorker() : UINT32_MAX;
}

kytestore_status_t kytestore_blob_runtime_post(kytestore_blob_runtime_t* runtime, uint32_t worker,
                                               kytestore_blob_completion_t job) {
  if (!runtime) return KYTESTORE_CLOSED;
  if (!job.done) return KYTESTORE_INVALID_ARGUMENT;
  return runtime->owner->scheduler.PostPlugin(runtime->owner, worker, [job](bool started) {
    job.done(job.context, {started ? KYTESTORE_OK : KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK});
  });
}

kytestore_blob_event_t* kytestore_blob_event_create() { return new (std::nothrow) kytestore_blob_event; }
void kytestore_blob_event_release(kytestore_blob_event_t* event) { delete event; }
void kytestore_blob_event_signal(kytestore_blob_event_t* event) {
  if (!event) return;
  std::lock_guard lock(event->lock);
  if (!++event->sequence) ++event->sequence;
  event->ready.notify_all();
}
kytestore_status_t kytestore_blob_event_wait(kytestore_blob_event_t* event, uint64_t us) {
  return kytestore_blob_event_timed_wait_after(event, 0, us);
}

kytestore_status_t kytestore_blob_event_timed_wait_after(kytestore_blob_event_t* event, uint64_t sequence,
                                                         uint64_t us) {
  if (!event) return KYTESTORE_INVALID_ARGUMENT;
  using Clock = std::chrono::steady_clock;
  std::unique_lock lock(event->lock);
  const auto ready = [&] { return event->sequence != sequence; };
  if (us == UINT64_MAX) {
    event->ready.wait(lock, ready);
    return KYTESTORE_OK;
  }
  const auto now = Clock::now();
  if (us > uint64_t(std::chrono::duration_cast<std::chrono::microseconds>(Clock::time_point::max() - now).count()))
    return KYTESTORE_INVALID_ARGUMENT;
  return event->ready.wait_until(lock, now + std::chrono::microseconds(us), ready) ? KYTESTORE_OK
                                                                                   : KYTESTORE_DEADLINE_EXCEEDED;
}

uint64_t kytestore_blob_event_sequence(kytestore_blob_event_t* event) {
  if (!event) return 0;
  std::lock_guard lock(event->lock);
  return event->sequence;
}
kytestore_status_t kytestore_blob_event_wait_after(kytestore_blob_event_t* event, uint64_t sequence) {
  return kytestore_blob_event_timed_wait_after(event, sequence, UINT64_MAX);
}
