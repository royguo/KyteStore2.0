#pragma once

#include <stddef.h>

#include <atomic>

#include "kytestore/c/client.h"

// Private ABI for the SDK and MS physical scheduler. Photon types and coroutine stacks stay in the Client DSO.
struct kytestore_io_pool;
struct kytestore_io_placement {
  uint32_t worker;  // Fixed event loop index, or UINT32_MAX for round robin.
  uint32_t share;   // Active lanes at which this dispatcher yields the last SDK permit to another warm disk.
  std::atomic<uint32_t>* warm;  // Shared by dispatchers of a single disk generation, retained through shutdown.
};
struct kytestore_io_context {
  void* waiter;                       // Wait mechanism for this coroutine.
  uint64_t blob_deadline_us;          // Inherited Blob deadline in monotonic microseconds.
  uint64_t client_deadline_us;        // Inherited Chunk Client deadline in microseconds.
  uint64_t receipt_deadline_us = 0;   // Absolute limit for receiving already transmitted Append receipts.
  bool in_callback = false;           // Execution is inside an application callback.
  kytestore_io_pool* pool = nullptr;  // Scheduler that owns the current job, if any.
};
struct kytestore_io_stats {
  uint32_t threads;  // Number of Photon event loops.
  uint32_t active;   // Current in-flight physical requests.
  uint32_t peak;     // Highest observed concurrency.
};
struct kytestore_io_lane_stats {
  uint32_t live;            // Live data-stream fibers across all target disks.
  uint32_t worker_sockets;  // TCP sockets bound to RTCs other than RTC 0.
  uint64_t idle_closed;     // Idle handlers whose sockets and stacks have been released.
};
using kytestore_io_job = void (*)(void*, bool);
// Request jobs coordinate a handle. Unit jobs execute independent pieces of one plan.
struct kytestore_blob_worker_stats {
  uint32_t control;   // Dedicated blocking workers currently running.
  uint64_t requests;  // Accepted handle jobs.
  uint64_t units;     // Accepted child jobs.
  uint64_t local;     // Child jobs dispatched on the submitting loop.
};
enum class kytestore_io_group { kRequests, kUnits, kPlugin };
inline constexpr uint32_t kKyteBlobUnitWorkers = 16;
inline constexpr size_t kKyteBlobJobStackBytes = 256U << 10;

extern "C" {
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_pool_create(uint32_t threads, uint32_t depth, kytestore_io_pool**);
// Elastic pools release disk streams after idle_us without consuming a managed-memory reservation.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_pool_create_elastic(uint32_t threads, uint32_t depth,
                                                                         uint64_t idle_us, kytestore_io_pool** out);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_pool_create_blob(uint32_t threads, uint32_t depth,
                                                                      uint64_t idle_us, bool control, bool local_aio,
                                                                      kytestore_io_pool** out);
KYTESTORE_CLIENT_API kytestore_blob_worker_stats kytestore_io_pool_workers(const kytestore_io_pool*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_post_blob(kytestore_io_pool*, kytestore_io_group, size_t,
                                                               kytestore_io_job, void*);
KYTESTORE_CLIENT_API void kytestore_io_pool_destroy(kytestore_io_pool*);
KYTESTORE_CLIENT_API kytestore_io_stats kytestore_io_pool_stats(const kytestore_io_pool*);
KYTESTORE_CLIENT_API kytestore_io_lane_stats kytestore_io_pool_lane_stats(const kytestore_io_pool*);
// On acceptance the job runs exactly once. A false argument means its stack
// could not be allocated, so the job must deliver its failure without doing I/O.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_post(kytestore_io_pool*, size_t stack_size, kytestore_io_job,
                                                          void*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_post_on(kytestore_io_pool*, uint32_t, size_t, kytestore_io_job,
                                                             void*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_post_shared(kytestore_io_group, size_t stack_size,
                                                                 kytestore_io_job, void*);
KYTESTORE_CLIENT_API kytestore_io_context* kytestore_io_current();
KYTESTORE_CLIENT_API uint32_t kytestore_io_current_worker(const kytestore_io_pool* pool);
// Synchronously borrow a native worker for a blocking transport. The callback must contain its exceptions.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_io_call_native(void (*run)(void*), void*);
// UINT64_MAX reads the current value. Zero disables the receipt extension.
KYTESTORE_CLIENT_API uint64_t kytestore_client_exchange_receipt_deadline(uint64_t until);
// Suspend only the current SDK coroutine. Returns 1 ready, 0 expired, -1 on error.
// The stream and transfer function are borrowed only for the duration of use.
// False indicates connect failure before any request bytes were submitted.
using kytestore_io_transfer = bool (*)(void*, char*, size_t, bool);
using kytestore_io_connected = void (*)(void*, void*, kytestore_io_transfer);
KYTESTORE_CLIENT_API bool kytestore_io_control(const char* host, uint16_t port, uint64_t expires_us,
                                               kytestore_io_connected use, void* arg);
KYTESTORE_CLIENT_API int kytestore_io_wait_fd(int fd, bool writable, uint64_t timeout_us);
KYTESTORE_CLIENT_API void kytestore_io_park(kytestore_io_context*, uint64_t timeout_us);
KYTESTORE_CLIENT_API void kytestore_io_wake(kytestore_io_context*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_open_pooled(kytestore_io_pool*,
                                                                     const kytestore_client_options_v2_t*,
                                                                     const kytestore_client_target_options_t*,
                                                                     kytestore_client_t**, kytestore_error_t*);
// Bind this disk dispatcher to a fixed event loop. UINT32_MAX uses the ordinary round-robin assignment.
KYTESTORE_CLIENT_API kytestore_status_t
kytestore_client_open_pooled_on(kytestore_io_pool*, const kytestore_io_placement*, kytestore_rdma_params_t,
                                kytestore_rdma_qp_info_t*, const kytestore_client_options_v2_t*,
                                const kytestore_client_target_options_t*, kytestore_client_t**, kytestore_error_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_open_pooled_rdma(kytestore_io_pool*, kytestore_rdma_params_t,
                                                                          kytestore_rdma_qp_info_t*,
                                                                          const kytestore_client_options_v2_t*,
                                                                          const kytestore_client_target_options_t*,
                                                                          kytestore_client_t**, kytestore_error_t*);
}

namespace kytestore::client {
// Reserves one SDK-wide physical RPC permit for a target bind or an available disk lane.
class IoSlot {
 public:
  IoSlot(kytestore_io_pool*, uint64_t remaining_us);
  IoSlot(const IoSlot&) = delete;
  IoSlot& operator=(const IoSlot&) = delete;
  ~IoSlot();
  explicit operator bool() const { return acquired_; }

 private:
  kytestore_io_pool* pool_;
  bool acquired_;
};
}  // namespace kytestore::client
