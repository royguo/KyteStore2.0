#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <map>
#include <mutex>
#include <thread>

namespace neofs::components {
// One lazily started worker. Never hold the timer lock across a callback.
// Stop waits for the running callback and cancels pending tasks. Callers
// must have a synchronous fallback when Post rejects a task.
class TimedWorker {
  const size_t limit_;           // Maximum number of pending timers, excluding the running task.
  std::mutex mutex;              // Protects queue and shutdown.
  std::condition_variable wake;  // Idle until there is work.
  std::multimap<std::chrono::steady_clock::time_point, std::function<void()>>
      work;            // Owns its arguments until completion.
  bool stop = false;   // No additional tasks after shutdown.
  std::thread worker;  // Started on first use.
 public:
  explicit TimedWorker(size_t limit) : limit_(limit) {}
  ~TimedWorker() { Stop(); }
  void Stop() {
    {
      std::lock_guard lock(mutex);
      stop = true;
    }
    wake.notify_one();
    if (worker.joinable()) worker.join();
  }
  bool Post(std::function<void()> task, std::chrono::milliseconds delay = {}) {
    std::lock_guard lock(mutex);
    if (stop || work.size() >= limit_) return false;
    if (!worker.joinable()) {
      try {
        worker = std::thread([this] { Run(); });
      } catch (const std::system_error&) {
        return false;
      }
    }
    work.emplace(std::chrono::steady_clock::now() + delay, std::move(task));
    wake.notify_one();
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
}  // namespace neofs::components
