#pragma once

#include <algorithm>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

namespace neofs::components {
// Jobs own their inputs, weight and optional scheduling key. A stalled key cannot occupy
// the last available worker in a pool of two or more. Preserve FIFO selection within a
// key and never delay a runnable job while waiting for a larger group.
template <typename T>
class BatchQueue {
 public:
  using Group = std::list<T>;
  using Iterator = typename Group::const_iterator;
  using Select = std::function<size_t(Iterator, Iterator)>;
  using Run = std::function<void(Group&)>;
  BatchQueue(unsigned workers, size_t depth, uint64_t bytes, Select select, Run run)
      : limit_(workers), slots_(depth), bytes_(bytes), select_(std::move(select)), run_(std::move(run)) {
    workers_.reserve(workers);
    active_.reserve(workers);
  }
  ~BatchQueue() {
    {
      std::lock_guard lock(mutex_);
      stopping_ = true;
    }
    wake_.notify_all();
    for (auto& worker : workers_) worker.join();
  }
  // Refusal leaves the job and its completion with the producer.
  bool Push(T&& item) {
    std::unique_lock lock(mutex_);
    if (!limit_ || stopping_ || !slots_ || item.weight > bytes_) return false;
    if (workers_.size() < limit_ && active_.size() + pending_.size() >= workers_.size()) {
      try {
        workers_.emplace_back(&BatchQueue::Work, this);
      } catch (const std::system_error&) {
        if (workers_.empty()) return false;
      }
    }
    pending_.push_back(std::move(item));
    --slots_;
    bytes_ -= pending_.back().weight;
    lock.unlock();
    wake_.notify_one();
    return true;
  }

 private:
  Iterator Next() const {
    if (active_.size() + 1 < workers_.size() || workers_.size() < 2) return pending_.begin();
    return std::find_if(pending_.begin(), pending_.end(), [&](const T& item) {
      return !item.key || !std::all_of(active_.begin(), active_.end(), [&](auto key) { return key == item.key; });
    });
  }
  void Work() {
    for (;;) {
      Group group;
      uint64_t weight = 0;
      {
        std::unique_lock lock(mutex_);
        Iterator it;
        wake_.wait(lock, [&] {
          it = Next();
          return it != pending_.end() || (stopping_ && pending_.empty());
        });
        if (it == pending_.end()) return;
        active_.push_back(it->key);
        auto count = std::max<size_t>(1, select_(it, pending_.end()));
        do {
          weight += it->weight;
          auto selected = it++;
          group.splice(group.end(), pending_, selected);
        } while (it != pending_.end() && --count);
      }
      run_(group);
      // Return admission credits before publishing the futures. Even at depth one a
      // caller that observed completion can immediately submit its next request.
      bool signal;
      {
        std::lock_guard lock(mutex_);
        active_.erase(std::find(active_.begin(), active_.end(), group.front().key));
        slots_ += group.size();
        bytes_ += weight;
        signal = stopping_ || !pending_.empty();
      }
      if (signal) wake_.notify_all();
      for (auto& job : group) job.Publish();
    }
  }

  const unsigned limit_;                         // Hard cap on lazily started workers.
  size_t slots_;                                 // Free queued and running jobs, protected by mutex_.
  uint64_t bytes_;                               // Remaining input storage budget under the same lock.
  Select select_;                                // Compatible prefix length, at least one, without I/O.
  Run run_;                                      // Nonthrowing consumer. Stages each result without removing jobs.
  std::mutex mutex_;                             // Serializes admission, dequeue and shutdown.
  std::condition_variable wake_;                 // Work available, a key became runnable or shutdown began.
  std::vector<std::thread> workers_;             // Joined before releasing the consumer or its dependencies.
  Group pending_;                                // Undispatched work in submission order.
  std::vector<std::optional<uint32_t>> active_;  // One key per active group. Null disables isolation.
  bool stopping_ = false;                        // Reject new jobs and finish all accepted jobs.
};
}  // namespace neofs::components
