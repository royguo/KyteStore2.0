#pragma once

#include "kytestore/c/blob.h"

#ifdef __cplusplus
extern "C" {
#endif

// Plugins share one SDK's execution and memory limits. No Photon type crosses this ABI.
typedef struct kytestore_blob_runtime kytestore_blob_runtime_t;
typedef struct kytestore_blob_event kytestore_blob_event_t;

typedef struct {
  uint32_t io_threads;            // Photon workers in the shared pool.
  uint32_t control_threads;       // Reserved synchronous control workers, zero or one.
  uint32_t max_inflight_rpcs;     // Physical RPC limit across all disks.
  uint32_t connections_per_disk;  // Maximum concurrent RPC lanes on one disk.
  uint32_t workers_per_disk;      // Upper bound on independent network dispatchers per disk.
  uint32_t plugin_task_limit;     // Maximum accepted plugin jobs including parked jobs.
  uint64_t max_memory_bytes;      // SDK memory limit shared with plugin stacks.
} kytestore_blob_runtime_plan_t;

typedef struct {
  kytestore_blob_runtime_plan_t plan;  // Immutable limits, available even before the pool starts.
  uint32_t io_threads;                 // Running Photon workers, zero before first use.
  uint32_t control_threads;            // Running blocking control workers.
  uint32_t dispatchers_per_disk_peak;  // Highest number of dispatchers bound to a single disk.
  uint32_t inflight_rpcs;              // Physical RPCs currently using a permit.
  uint32_t peak_inflight_rpcs;         // Physical RPC high water mark.
  uint32_t plugin_tasks;               // Queued, running and suspended plugin jobs.
  uint64_t plugin_completed;           // Accepted jobs that returned, including failed starts.
  uint64_t plugin_rejected;            // Jobs refused by scheduling or admission.
  uint64_t memory_reserved_bytes;      // Active SDK reservations, including plugin stacks.
} kytestore_blob_runtime_stats_t;

// Offline sizing uses the same defaults and validation as Blob initialization. No network or workers.
KYTESTORE_BLOB_API kytestore_status_t kytestore_blob_runtime_plan(uint32_t cpu_budget, uint64_t max_memory_bytes,
                                                                  uint32_t io_threads, uint32_t max_inflight_rpcs,
                                                                  uint32_t connections_per_disk,
                                                                  kytestore_blob_runtime_plan_t* out);
// Acquire retains the execution context until release. Pass an empty output handle.
KYTESTORE_BLOB_API kytestore_status_t kytestore_blob_runtime_acquire(kytestore_blob_client_t* client,
                                                                     kytestore_blob_runtime_t** out);
KYTESTORE_BLOB_API void kytestore_blob_runtime_release(kytestore_blob_runtime_t* runtime);
KYTESTORE_BLOB_API kytestore_status_t kytestore_blob_runtime_stats(const kytestore_blob_runtime_t* runtime,
                                                                   kytestore_blob_runtime_stats_t* out);
// Zero-based worker index, or UINT32_MAX outside this instance's Photon workers.
KYTESTORE_BLOB_API uint32_t kytestore_blob_runtime_worker(const kytestore_blob_runtime_t* runtime);
// UINT32_MAX chooses a worker at ingress and keeps nested submissions local. Accepted jobs invoke
// done once with OK on a coroutine, or OUT_OF_MEMORY if startup failed. Rejections never invoke done.
// Keep the context and plugin code alive through return. Do not block the native worker or throw.
KYTESTORE_BLOB_API kytestore_status_t kytestore_blob_runtime_post(kytestore_blob_runtime_t* runtime, uint32_t worker,
                                                                  kytestore_blob_completion_t job);

// A latched broadcast event. Signal may precede wait. Retain the event until all operations return.
KYTESTORE_BLOB_API kytestore_blob_event_t* kytestore_blob_event_create(void);
KYTESTORE_BLOB_API void kytestore_blob_event_release(kytestore_blob_event_t* event);
KYTESTORE_BLOB_API void kytestore_blob_event_signal(kytestore_blob_event_t* event);
// On the shared pool only the calling coroutine parks. Zero polls, UINT64_MAX waits indefinitely.
KYTESTORE_BLOB_API kytestore_status_t kytestore_blob_event_wait(kytestore_blob_event_t* event, uint64_t timeout_us);
// For repeated notifications, snapshot the sequence while holding the predicate lock.
// Release that lock before waiting. A signal in the gap also satisfies wait_after.
KYTESTORE_BLOB_API uint64_t kytestore_blob_event_sequence(kytestore_blob_event_t* event);
KYTESTORE_BLOB_API kytestore_status_t kytestore_blob_event_wait_after(kytestore_blob_event_t* event, uint64_t sequence);
// Timed variant. Zero polls and UINT64_MAX waits until the sequence changes.
KYTESTORE_BLOB_API kytestore_status_t kytestore_blob_event_timed_wait_after(kytestore_blob_event_t* event,
                                                                            uint64_t sequence, uint64_t timeout_us);
#ifdef __cplusplus
}
#endif
