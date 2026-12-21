#include <pthread.h>

#include <deque>
#include <memory>
#include <thread>
#include <vector>

#include "cooperative_condition.h"
#include "sdk_io_slots.h"

namespace kytestore::client {
class NativeControlWorkers {
 public:
  struct Task {
    void (*run)(void*);             // Function executed by the control worker.
    void* argument;                 // Opaque function argument.
    CooperativeCondition finished;  // Notifies the submitting coroutine.
    bool done = false;              // The control operation completed.
  };
  explicit NativeControlWorkers(unsigned count = 4) : threads_(count) {
    try {
      for (auto& thread : threads_) thread = std::thread(&NativeControlWorkers::Work, this);
    } catch (...) {
      Stop();
      throw;
    }
  }
  ~NativeControlWorkers() { Stop(); }
  kytestore_status_t Call(Task& task) {
    std::unique_lock lock(mutex_);
    if (queue_.size() >= 1024) return KYTESTORE_BUSY;
    queue_.push_back(&task);
    ready_.notify_one();
    task.finished.wait(lock, [&] { return task.done; });
    return KYTESTORE_OK;
  }

 private:
  void Stop() {
    {
      std::lock_guard lock(mutex_);
      stopping_ = true;
    }
    ready_.notify_all();
    for (auto& thread : threads_)
      if (thread.joinable()) thread.join();
  }
  void Work() {
    pthread_setname_np(pthread_self(), "kyte-control");
    std::unique_lock lock(mutex_);
    for (;;) {
      ready_.wait(lock, [&] { return !queue_.empty() || stopping_; });
      if (queue_.empty()) return;
      auto* task = queue_.front();
      queue_.pop_front();
      lock.unlock();
      task->run(task->argument);
      lock.lock();
      task->done = true;
      task->finished.notify_all();
    }
  }
  std::mutex mutex_;
  std::condition_variable ready_;
  std::vector<std::thread> threads_;
  std::deque<Task*> queue_;
  bool stopping_ = false;
};

std::shared_ptr<NativeControlWorkers> StartBlobControl() { return std::make_shared<NativeControlWorkers>(1); }

// The old Client ABI remains available to prebuilt SDKs. The current Blob runtime never posts here.
// Last replies can report a slow disk from a unit job, and Close jobs can fan out from a request to units.
// Keep both sets of workers and their native control transport alive until all accepted jobs have returned.
class SharedSdkWorkers {
 public:
  static SharedSdkWorkers& Instance() {
    static SharedSdkWorkers workers;
    return workers;
  }
  kytestore_status_t Post(kytestore_io_group group, size_t stack, kytestore_io_job job, void* arg) {
    auto& queue = group == kytestore_io_group::kUnits ? units_ : requests_;
    std::call_once(queue.init, [&] {
      kytestore_io_pool* pool = nullptr;
      queue.status = kytestore_io_pool_create(group == kytestore_io_group::kUnits ? kKyteBlobUnitWorkers : 4, 1, &pool);
      if (pool) pool->shared_jobs = true;
      queue.pool.reset(pool);
    });
    return queue.status ? queue.status : kytestore_io_post(queue.pool.get(), stack, job, arg);
  }
  kytestore_status_t Call(NativeControlWorkers::Task& task) {
    std::call_once(native_init_, [&] { native_ = std::make_unique<NativeControlWorkers>(); });
    return native_->Call(task);
  }
  ~SharedSdkWorkers() {
    for (auto* queue : {&requests_, &units_}) {
      // A late submitter may be the first user of a queue during shutdown. Leave it closed and unallocated.
      std::call_once(queue->init, [] {});
      if (queue->pool) queue->pool->Stop();
    }
    for (auto* queue : {&requests_, &units_})
      if (queue->pool) queue->pool->Join();
  }

 private:
  struct Queue {
    std::once_flag init;                           // Arbitrates first use against shutdown.
    std::unique_ptr<kytestore_io_pool> pool;       // Retained until both groups have drained.
    kytestore_status_t status = KYTESTORE_CLOSED;  // Initialization result, or Closed if shutdown won.
  };
  std::once_flag native_init_;
  std::unique_ptr<NativeControlWorkers> native_;
  Queue requests_, units_;
};
}  // namespace kytestore::client

kytestore_status_t kytestore_io_post_shared(kytestore_io_group group, size_t stack, kytestore_io_job job, void* arg) {
  if (!job || (group != kytestore_io_group::kRequests && group != kytestore_io_group::kUnits))
    return KYTESTORE_INVALID_ARGUMENT;
  return kytestore::client::SharedSdkWorkers::Instance().Post(group, stack, job, arg);
}

kytestore_status_t kytestore_io_call_native(void (*run)(void*), void* arg) {
  using kytestore::client::NativeControlWorkers;
  if (!run) return KYTESTORE_INVALID_ARGUMENT;
  try {
    NativeControlWorkers::Task task{run, arg};
    if (auto* ctx = kytestore_io_current(); ctx && ctx->pool && ctx->pool->blob) {
      if (ctx->pool->control) return ctx->pool->control->Call(task);
      run(arg);
      return KYTESTORE_OK;
    }
    return kytestore::client::SharedSdkWorkers::Instance().Call(task);
  } catch (const std::bad_alloc&) {
    return KYTESTORE_OUT_OF_MEMORY;
  } catch (const std::system_error&) {
    return KYTESTORE_UNAVAILABLE;
  }
}
