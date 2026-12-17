#pragma once

#include <condition_variable>
#include <functional>
#include <future>
#include <list>
#include <mutex>
#include <thread>
#include <vector>

namespace neofs::components {
// The caller participates. Reserve only idle helpers and join every job before returning.
class Fanout {
 public:
  ~Fanout();
  // A nonblocking reservation may decline an idle helper. The caller always
  // participates and drains the remaining work without starting another thread.
  void Run(size_t count, size_t limit, const std::function<void(size_t)>& invoke,
           const std::function<bool()>& reserve_helper = {});

 private:
  void Work();
  std::mutex mutex_;                             // Protects pending work, worker creation and shutdown.
  std::condition_variable wake_;                 // New tasks or shutdown.
  std::list<std::packaged_task<void()>> tasks_;  // One task per reserved helper.
  std::vector<std::thread> workers_;             // Grows lazily to the immutable parallelism cap.
  size_t busy_ = 0;    // Workers reserved by current calls. Other callers continue on their own threads.
  bool stop_ = false;  // Pool is closing after application calls have drained.
};
}  // namespace neofs::components
