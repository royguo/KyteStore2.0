#include <photon/io/fd-events.h>
#include <photon/photon.h>
#include <photon/thread/thread-key.h>
#include <photon/thread/thread.h>
#include <pthread.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <system_error>
#include <thread>
#include <vector>

#include "common/photon_log.h"
#include "kytestore/c/io_limits.h"
#include "sdk_io_slots.h"
#include "sdk_job_cache.h"

namespace kytestore::client {
class IoWorker {
  struct Job {
    IoWorker& owner;       // I/O worker owning the job.
    size_t stack;          // Stack bytes allocated for its coroutine.
    kytestore_io_job run;  // Callback to run on the I/O worker.
    void* arg;             // Opaque caller argument for that callback.
    bool reusable;         // Only fixed-size jobs from shared Blob pools can reuse a coroutine.
    Job* next = nullptr;   // Next job in dispatch order.
  };
  struct Fiber {
    photon::semaphore signal;                                        // Semaphore used to park this coroutine.
    kytestore_io_context context{&signal, UINT64_MAX, 0, 0, false};  // Per-coroutine deadline and callback state.
  };

 public:
  static photon::thread_key_t Key() {
    static const auto key = [] {
      photon::thread_key_t key;
      return photon::thread_key_create(&key, nullptr) == 0 ? key : UINT64_MAX;
    }();
    return key;
  }
  explicit IoWorker(kytestore_io_pool& pool, bool local_aio)
      : pool_(pool), index_(pool.workers.size()), local_aio_(local_aio) {
    fd_ = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (fd_ < 0) throw std::system_error(errno, std::generic_category());
  }
  ~IoWorker() { close(fd_); }
  static void Start(kytestore_io_pool& pool, bool local_aio = false) {
    auto owner = std::make_shared<IoWorker>(pool, local_aio);
    pool.workers.push_back(owner);
    owner->thread_ = std::thread([owner] { owner->Run(); });
    std::unique_lock lock(owner->mutex_);
    owner->ready_.wait(lock, [&] { return owner->initialized_; });
    if (!owner->healthy_) throw std::runtime_error("Photon scheduler initialization failed");
  }
  void Stop() {
    {
      std::lock_guard guard(mutex_);
      stopping_ = true;
    }
    Notify();
  }
  void Join() {
    if (!thread_.joinable()) return;
    // CloseAsync can release the final SDK reference in its own callback epilogue.
    // The runner holds this event loop through Photon teardown. Never join ourselves.
    if (thread_.get_id() == std::this_thread::get_id())
      thread_.detach();
    else
      thread_.join();
  }
  uint32_t Index() const { return index_; }
  static IoWorker* Local(const kytestore_io_pool* pool) {
    return current_ && &current_->pool_ == pool ? current_ : nullptr;
  }
  kytestore_status_t Spawn(size_t stack, kytestore_io_job run, void* arg) {
    if (stopping_) return KYTESTORE_CLOSED;
    auto* job = new (std::nothrow) Job{*this, stack, run, arg, stack == kKyteBlobJobStackBytes};
    if (!job) return KYTESTORE_OUT_OF_MEMORY;
    if (job->reusable && idle_jobs_.Resume(job)) return KYTESTORE_OK;
    if (!photon::thread_create(Execute, job, stack)) {
      delete job;
      return KYTESTORE_OUT_OF_MEMORY;
    }
    ++running_;
    return KYTESTORE_OK;
  }
  kytestore_status_t Post(size_t stack, kytestore_io_job run, void* arg, bool shared) {
    std::lock_guard guard(mutex_);
    if (stopping_) return KYTESTORE_CLOSED;
    if (queued_ >= 1024) return KYTESTORE_BUSY;
    auto* job = new (std::nothrow) Job{*this, stack, run, arg, shared && stack == kKyteBlobJobStackBytes};
    if (!job) return KYTESTORE_OUT_OF_MEMORY;
    *tail_ = job;
    tail_ = &job->next;
    if (queued_++ == 0) Notify();
    return KYTESTORE_OK;
  }

 private:
  void Notify() noexcept {
    uint64_t one = 1;
    while (write(fd_, &one, sizeof(one)) < 0 && errno == EINTR) {
    }
  }
  // Each invocation gets a new semaphore, callback state and deadlines. Release
  // its runtime reference and memory lease before the next job can use the stack.
  static void RunJob(Job* ptr) {
    std::unique_ptr<Job> job(ptr);
    Fiber fiber;
    fiber.context.pool = &ptr->owner.pool_;
    fiber.context.inline_control = ptr->owner.pool_.blob && !ptr->owner.pool_.control;
    const bool registered = photon::thread_setspecific(Key(), &fiber.context) == 0;
    job->run(job->arg, registered);
    if (registered) photon::thread_setspecific(Key(), nullptr);
  }
  static void* Execute(void* ptr) {
    auto* job = static_cast<Job*>(ptr);
    auto& owner = job->owner;
    do {
      const bool reuse = job->reusable;
      RunJob(job);
      if (!reuse) break;
      // Photon normally runs key destructors on exit. A new job must never
      // inherit the previous coroutine-local state, even on an idle timeout.
      photon::deallocate_tls();
      if (owner.stopping_) break;
      job = owner.idle_jobs_.Wait();
    } while (job);
    if (--owner.running_ == 0 && owner.stopping_) owner.Notify();
    return nullptr;
  }
  void Run() {
    current_ = this;
    if (pool_.blob) pthread_setname_np(pthread_self(), "kyte-blob-io");
    logging::PhotonLog::Install();
    const bool initialized =
        photon::init(photon::INIT_EVENT_EPOLL, local_aio_ ? photon::INIT_IO_LIBAIO : photon::INIT_IO_NONE) == 0;
    {
      std::lock_guard lock(mutex_);
      healthy_ = initialized && Key() != UINT64_MAX;
      initialized_ = true;
      ready_.notify_one();
    }
    if (!initialized) {
      current_ = nullptr;
      return;
    }
    if (healthy_)
      for (;;) {
        uint64_t counter;
        while (read(fd_, &counter, sizeof(counter)) < 0 && errno == EINTR) {
        }
        Job* jobs;
        {
          std::lock_guard lock(mutex_);
          jobs = head_;
          head_ = nullptr;
          tail_ = &head_;
          queued_ = 0;
          if (!jobs && stopping_ && !running_) break;
        }
        if (stopping_) idle_jobs_.Drain();
        while (jobs) {
          auto* job = jobs;
          jobs = jobs->next;
          if (job->reusable && idle_jobs_.Resume(job)) continue;
          if (photon::thread_create(Execute, job, job->stack))
            ++running_;
          else {
            job->run(job->arg, false);
            delete job;
          }
        }
        photon::wait_for_fd_readable(fd_);
      }
    photon::fini();
    current_ = nullptr;
  }

  static inline thread_local IoWorker* current_ = nullptr;  // Confined to the owning OS thread.
  kytestore_io_pool& pool_;                                 // Alive for every admitted job.
  const uint32_t index_;  // Stable within the owning pool, assigned before starting the thread.
  const bool local_aio_;
  std::mutex mutex_;
  std::condition_variable ready_;
  std::thread thread_;
  int fd_ = -1;
  Job* head_ = nullptr;
  Job** tail_ = &head_;
  SdkJobCache<Job> idle_jobs_;       // Accessed only from this worker, including during shutdown.
  size_t queued_ = 0, running_ = 0;  // Queued submissions and live coroutines (including parked stacks).
  bool initialized_ = false, healthy_ = false;
  std::atomic<bool> stopping_{false};
};
}  // namespace kytestore::client

kytestore_io_pool::kytestore_io_pool(uint32_t depth, uint64_t idle) : depth(depth), slots(depth), idle_us(idle) {}
kytestore_io_pool::~kytestore_io_pool() {
  Stop();
  Join();
}
std::unique_ptr<kytestore_io_pool> kytestore_io_pool::ForLocalCache() {
  auto pool = std::make_unique<kytestore_io_pool>(1);
  kytestore::client::IoWorker::Start(*pool, true);
  return pool;
}
void kytestore_io_pool::Stop() {
  for (auto& worker : workers) worker->Stop();
}
void kytestore_io_pool::Join() {
  for (auto& worker : workers) worker->Join();
}

static kytestore_status_t CreatePool(uint32_t threads, uint32_t depth, uint64_t idle_us, bool blob, bool control,
                                     bool local_aio, kytestore_io_pool** out) {
  if (!out || !threads || !depth) return KYTESTORE_INVALID_ARGUMENT;
  *out = nullptr;
  try {
    auto pool = std::make_unique<kytestore_io_pool>(depth, idle_us);
    pool->blob = blob;
    pool->shared_jobs = blob;
    if (control) pool->control = kytestore::client::StartBlobControl();
    pool->workers.reserve(threads);
    for (uint32_t i = 0; i != threads; ++i) kytestore::client::IoWorker::Start(*pool, local_aio && i == 0);
    *out = pool.release();
    return KYTESTORE_OK;
  } catch (const std::bad_alloc&) {
    return KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    return KYTESTORE_UNAVAILABLE;
  }
}
kytestore_status_t kytestore_io_pool_create(uint32_t threads, uint32_t depth, kytestore_io_pool** out) {
  return kytestore_io_pool_create_elastic(threads, depth, 0, out);
}
kytestore_status_t kytestore_io_pool_create_elastic(uint32_t threads, uint32_t depth, uint64_t idle_us,
                                                    kytestore_io_pool** out) {
  return CreatePool(threads, depth, idle_us, false, false, false, out);
}
kytestore_status_t kytestore_io_pool_create_blob(uint32_t threads, uint32_t depth, uint64_t idle_us, bool control,
                                                 bool local_aio, kytestore_io_pool** out) {
  return CreatePool(threads, depth, idle_us, true, control, local_aio, out);
}
kytestore_blob_worker_stats kytestore_io_pool_workers(const kytestore_io_pool* pool) {
  if (!pool) return {};
  return {uint32_t(bool(pool->control)), pool->requests.load(), pool->units.load(), pool->local.load()};
}
kytestore_status_t kytestore_io_post_blob(kytestore_io_pool* pool, kytestore_io_group group, size_t stack,
                                          kytestore_io_job job, void* arg) {
  if (!pool || !pool->blob || !job) return KYTESTORE_INVALID_ARGUMENT;
  if (group == kytestore_io_group::kPlugin) {
    if (auto* local = kytestore::client::IoWorker::Local(pool)) return local->Spawn(stack, job, arg);
    return kytestore_io_post(pool, stack, job, arg);
  }
  if (group != kytestore_io_group::kRequests && group != kytestore_io_group::kUnits) return KYTESTORE_INVALID_ARGUMENT;
  const bool unit = group == kytestore_io_group::kUnits;
  auto* local = unit ? kytestore::client::IoWorker::Local(pool) : nullptr;
  // Child I/O can park independently without a round trip through another OS thread.
  // A callback can release the pool before Post returns. Touch counters only
  // before handoff, or on rejection when the submitting caller still owns it.
  auto& accepted = unit ? pool->units : pool->requests;
  accepted.fetch_add(1, std::memory_order_relaxed);
  if (local) pool->local.fetch_add(1, std::memory_order_relaxed);
  auto code = local ? local->Spawn(stack, job, arg) : kytestore_io_post(pool, stack, job, arg);
  if (code) {
    accepted.fetch_sub(1, std::memory_order_relaxed);
    if (local) pool->local.fetch_sub(1, std::memory_order_relaxed);
  }
  return code;
}
void kytestore_io_pool_destroy(kytestore_io_pool* pool) { delete pool; }
kytestore_io_stats kytestore_io_pool_stats(const kytestore_io_pool* pool) {
  if (!pool) return {};
  return {static_cast<uint32_t>(pool->workers.size()), pool->active.load(), pool->peak.load()};
}
kytestore_io_lane_stats kytestore_io_pool_lane_stats(const kytestore_io_pool* pool) {
  if (!pool) return {};
  return {pool->live_lanes.load(std::memory_order_relaxed), pool->worker_sockets.load(std::memory_order_relaxed),
          pool->idle_closed.load(std::memory_order_relaxed)};
}
kytestore_status_t kytestore_io_post(kytestore_io_pool* pool, size_t stack, kytestore_io_job job, void* arg) {
  return kytestore_io_post_on(pool, UINT32_MAX, stack, job, arg);
}
kytestore_status_t kytestore_io_post_on(kytestore_io_pool* pool, uint32_t index, size_t stack, kytestore_io_job job,
                                        void* arg) {
  if (!pool || !job || pool->workers.empty()) return KYTESTORE_INVALID_ARGUMENT;
  if (index == UINT32_MAX) index = pool->next.fetch_add(1, std::memory_order_relaxed) % pool->workers.size();
  if (index >= pool->workers.size()) return KYTESTORE_INVALID_ARGUMENT;
  return pool->workers[index]->Post(stack, job, arg, pool->shared_jobs);
}
uint32_t kytestore_io_current_worker(const kytestore_io_pool* pool) {
  auto* local = kytestore::client::IoWorker::Local(pool);
  return local ? local->Index() : UINT32_MAX;
}
kytestore_io_context* kytestore_io_current() {
  if (!photon::CURRENT) return nullptr;
  const auto key = kytestore::client::IoWorker::Key();
  return key == UINT64_MAX ? nullptr : static_cast<kytestore_io_context*>(photon::thread_getspecific(key));
}
uint64_t kytestore_client_exchange_receipt_deadline(uint64_t until) {
  static thread_local uint64_t native = 0;
  auto* task = kytestore_io_current();
  auto& clock = task ? task->receipt_deadline_us : native;
  return until == UINT64_MAX ? clock : std::exchange(clock, until);
}
int kytestore_io_wait_fd(int fd, bool writable, uint64_t us) {
  if (!kytestore_io_current()) {
    errno = EINVAL;
    return -1;
  }
  // An always-ready socket or a zero-timeout reactor must not starve siblings.
  photon::thread_yield();
  if (!us) return 0;
  int rc = writable ? photon::wait_for_fd_writable(fd, us) : photon::wait_for_fd_readable(fd, us);
  if (!rc) return 1;
  return errno == ETIMEDOUT ? 0 : -1;
}
void kytestore_io_park(kytestore_io_context* ctx, uint64_t us) {
  static_cast<photon::semaphore*>(ctx->waiter)->wait(1, us);
}
void kytestore_io_wake(kytestore_io_context* ctx) { static_cast<photon::semaphore*>(ctx->waiter)->signal(1); }
