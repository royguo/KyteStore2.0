#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <map>
#include <mutex>
#include <thread>
#include <utility>

namespace neofs::components {
// The server owns a native timer. Client timers supply their own executor
// and wait primitive while sharing deadline ordering and shutdown.
class TimerThread {
 public:
  using Condition = std::condition_variable;
  bool Start(std::unique_lock<std::mutex>&, auto run) {
    if (thread_.joinable()) return true;
    try {
      thread_ = std::thread(std::move(run));
      return true;
    } catch (const std::system_error&) {
      return false;
    }
  }
  void Join() {
    if (thread_.joinable()) thread_.join();
  }

 private:
  std::thread thread_;  // Started on first use and joined by the timer.
};

// One lazily started worker. Never hold the timer lock across a callback.
// Stop waits for the running callback and cancels pending tasks. Callers
// must have a synchronous fallback when Post rejects a task.
template <class Executor>
class TimerQueue {
  const size_t limit_;                // Maximum number of pending timers, excluding the running task.
  std::mutex mutex;                   // Protects queue and shutdown.
  typename Executor::Condition wake;  // Idle until there is work.
  std::multimap<std::chrono::steady_clock::time_point, std::function<void()>>
      work;           // Owns its arguments until completion.
  bool stop = false;  // No additional tasks after shutdown.
  Executor worker;    // Started on first use.
 public:
  explicit TimerQueue(size_t limit, auto&&... args) : limit_(limit), worker(std::forward<decltype(args)>(args)...) {}
  ~TimerQueue() { Stop(); }
  void Stop() {
    {
      std::lock_guard lock(mutex);
      stop = true;
    }
    wake.notify_all();
    worker.Join();
  }
  bool Post(std::function<void()> task, std::chrono::milliseconds delay = {}) {
    std::unique_lock lock(mutex);
    if (stop || work.size() >= limit_) return false;
    if (!worker.Start(lock, [this] { Run(); })) return false;
    // Start can yield to other submitters, including a concurrent Stop.
    if (stop || work.size() >= limit_) return false;
    work.emplace(std::chrono::steady_clock::now() + delay, std::move(task));
    wake.notify_all();
    return true;
  }

 private:
  void Run() {
    std::unique_lock held(mutex);
    for (;;) {
      wake.wait(held, [&] { return stop || !work.empty(); });
      if (stop) return;
      auto first = work.begin();
      auto due = first->first;
      if (std::chrono::steady_clock::now() < due) {
        wake.wait_until(held, due);
        continue;
      }
      auto task = std::move(first->second);
      work.erase(first);
      held.unlock();
      try {
        task();
      } catch (...) {
        std::fprintf(stderr, "NeoFS timer callback failed\n");
      }
      held.lock();
    }
  }
};
using TimedWorker = TimerQueue<TimerThread>;
}  // namespace neofs::components
