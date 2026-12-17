#include "fanout.h"

#include <algorithm>
#include <atomic>

namespace neofs::components {
Fanout::~Fanout() {
  {
    std::lock_guard lock(mutex_);
    stop_ = true;
  }
  wake_.notify_all();
  for (auto& t : workers_) t.join();
}
void Fanout::Work() {
  for (;;) {
    std::packaged_task<void()> task;
    {
      std::unique_lock lock(mutex_);
      wake_.wait(lock, [&] { return stop_ || !tasks_.empty(); });
      if (tasks_.empty()) return;
      task = std::move(tasks_.front());
      tasks_.pop_front();
    }
    task();
    std::lock_guard lock(mutex_);
    --busy_;
  }
}
void Fanout::Run(size_t count, size_t limit, const std::function<void(size_t)>& invoke,
                 const std::function<bool()>& reserve_helper) {
  if (count <= 1 || limit <= 1) {
    for (size_t i = 0; i < count; i++) invoke(i);
    return;
  }
  // Every caller works on its own request. A busy SDK must not serialize all clients
  // behind the first multi-shard call. Reserve only spare helpers and never queue for one.
  std::atomic<size_t> next = 0;
  auto run = [&] {
    for (;;) {
      auto i = next.fetch_add(1, std::memory_order_relaxed);
      if (i >= count) return;
      invoke(i);
    }
  };
  std::vector<std::future<void>> done;
  {
    std::unique_lock lock(mutex_);
    if (busy_ >= limit - 1) {
      lock.unlock();
      run();
      return;
    }
    size_t helpers = std::min(count - 1, limit - 1 - busy_);
    while (workers_.size() < helpers + busy_) {
      try {
        workers_.emplace_back(&Fanout::Work, this);
      } catch (const std::system_error&) {
        // A process can run out of thread slots or virtual stack space. The caller
        // still owns every operation, so use only successfully created helpers.
        helpers = workers_.size() - busy_;
        break;
      }
    }
    // Prepare all borrowed callbacks before making any visible to a worker.
    std::list<std::packaged_task<void()>> pending;
    done.reserve(helpers);
    for (size_t i = 0; i < helpers; ++i) {
      if (reserve_helper && !reserve_helper()) break;
      done.push_back(pending.emplace_back(run).get_future());
    }
    busy_ += pending.size();
    tasks_.splice(tasks_.end(), pending);
  }
  wake_.notify_all();
  std::exception_ptr error;
  try {
    run();
  } catch (...) {
    error = std::current_exception();
  }
  // All borrowed state has to outlive even a throwing callback on another thread.
  for (auto& f : done) f.wait();
  if (error) std::rethrow_exception(error);
  for (auto& f : done) f.get();
}
}  // namespace neofs::components
