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
enum class KeyOrder { Parallel, Serial };

// The queue controls admission and grouping. The worker policy controls where
// its consumers run and how they park while empty.
class BatchThreads {
 public:
  using Condition = std::condition_variable;
  void Reserve(unsigned limit) { threads_.reserve(limit); }
  size_t Size() const { return threads_.size(); }
  bool Start(auto run, auto) {
    try {
      threads_.emplace_back(run);
      return true;
    } catch (const std::system_error&) {
      return false;
    }
  }
  void Wake(Condition& condition) { condition.notify_one(); }
  void Join() {
    for (auto& t : threads_) t.join();
  }

 private:
  std::vector<std::thread> threads_;  // Owned consumers for queues that use blocking work.
};

template <typename T, class Workers = BatchThreads, bool RequireConsumer = false>
class BatchQueue {
 public:
  using Group = std::list<T>;
  using Iterator = typename Group::const_iterator;
  using Select = std::function<size_t(Iterator, Iterator)>;
  using Run = std::function<void(Group&)>;
  BatchQueue(unsigned workers, size_t depth, uint64_t bytes, Select select, Run run, unsigned in_flight = 0,
             KeyOrder order = KeyOrder::Parallel, Workers executor = {})
      : limit_(workers),
        in_flight_(std::max(workers, in_flight)),
        order_(order),
        slots_(depth),
        bytes_(bytes),
        select_(std::move(select)),
        run_(std::move(run)),
        workers_(std::move(executor)) {
    workers_.Reserve(workers);
    active_.reserve(in_flight_);
  }
  ~BatchQueue() {
    {
      std::lock_guard lock(mutex_);
      stopping_ = true;
    }
    wake_.notify_all();
    workers_.Join();
  }
  // Consumers keep their stack while parked, including after a burst ends.
  size_t WorkersStarted() {
    std::lock_guard lock(mutex_);
    return workers_.Size() - failed_;
  }

  // Refusal leaves the job and its completion with the producer.
  bool Push(T&& item) {
    std::unique_lock lock(mutex_);
    if (!limit_ || stopping_ || !slots_ || item.weight > bytes_) return false;
    // An unkeyed burst already has a wakeup outstanding. Let a single
    // consumer gather the prefix. A different key can always wake a helper.
    // A caller behind its own active shard cannot use the final lane.
    // Completion already signals the pending jobs when that lane opens.
    const bool wake = item.key ? Runnable(item) : pending_.empty();
    if (wake && workers_.Size() < limit_ && active_.size() + pending_.size() >= workers_.Size()) {
      auto failed = [this](auto finish) { this->FailedStart(finish); };
      if (!workers_.Start([this] { Work(); }, failed) && !workers_.Size()) return false;
    }
    // A publisher already owns a Blob callback. Wait for the first live
    // consumer before transferring it. On failure the caller retains the job
    // and can publish inline. The wait releases the admission mutex.
    if constexpr (RequireConsumer) {
      if (!started_) {
        wake_.wait(lock, [this] { return started_ || stopping_; });
        if (stopping_ || !slots_ || item.weight > bytes_) return false;
      }
    }
    const bool notify = wake && active_.size() < in_flight_;
    pending_.push_back(std::move(item));
    --slots_;
    bytes_ -= pending_.back().weight;
    lock.unlock();
    if (notify) workers_.Wake(wake_);
    return true;
  }

  // Suspend a running group without tying up a worker. submit must arrange exactly
  // one resume (possibly inline), or throw before accepting. Keep its key and
  // admission charged until the resumed consumer publishes every result.
  void Suspend(Group& group, auto submit) {
    std::unique_lock lock(mutex_);
    auto it = suspended_.emplace(suspended_.end());
    it->splice(it->end(), group);
    lock.unlock();
    try {
      submit([this, it] {
        std::lock_guard guard(mutex_);
        ready_.splice(ready_.end(), suspended_, it);
        workers_.Wake(wake_);
      });
    } catch (...) {
      lock.lock();
      group.splice(group.end(), *it);
      suspended_.erase(it);
      throw;
    }
  }

  // Return an undispatched group to the front without releasing its admission
  // credits. The consumer must change its grouping policy before retrying.
  void Requeue(Group& group) {
    {
      std::lock_guard lock(mutex_);
      active_.erase(std::find(active_.begin(), active_.end(), group.front().key));
      pending_.splice(pending_.begin(), group);
    }
    wake_.notify_all();
  }

 private:
  // An accepted coroutine can fail to allocate its stack. Other live lanes
  // can still drain. If none started, no job could have been suspended yet.
  void FailedStart(auto finish) {
    Group refused;
    {
      std::lock_guard lock(mutex_);
      if (++failed_ != workers_.Size()) return;
      stopping_ = true;
      if constexpr (RequireConsumer) {
        wake_.notify_all();
      } else {
        refused.swap(pending_);
      }
    }
    if constexpr (!RequireConsumer) {
      for (auto& job : refused) {
        finish(job);
        job.Publish();
      }
    }
  }
  bool Runnable(const T& item) const {
    if (active_.size() >= in_flight_) return false;
    // Writers must also *finish* one group before another worker begins
    // the same key. Read groups may issue concurrently.
    if (item.key && order_ == KeyOrder::Serial)
      return std::find(active_.begin(), active_.end(), item.key) == active_.end();
    return !item.key || active_.size() + 1 < in_flight_ || in_flight_ < 2 ||
           !std::all_of(active_.begin(), active_.end(), [&](auto key) { return key == item.key; });
  }
  Iterator Next() const {
    if (active_.size() >= in_flight_) return pending_.end();
    return std::find_if(pending_.begin(), pending_.end(), [&](const T& item) { return Runnable(item); });
  }
  void Work() {
    if constexpr (RequireConsumer) {
      std::lock_guard lock(mutex_);
      if (!started_) {
        started_ = true;
        wake_.notify_all();
      }
    }
    for (;;) {
      Group group;
      uint64_t weight = 0;
      {
        std::unique_lock lock(mutex_);
        Iterator it;
        wake_.wait(lock, [&] {
          if (!ready_.empty()) return true;
          it = Next();
          return it != pending_.end() || (stopping_ && pending_.empty() && suspended_.empty());
        });
        if (!ready_.empty()) {
          group.splice(group.end(), ready_.front());
          ready_.pop_front();
        } else {
          if (it == pending_.end()) return;
          auto key = it->key;
          active_.push_back(key);
          auto count = std::max<size_t>(1, select_(it, pending_.end()));
          do {
            auto selected = it++;
            if (selected->key != key) continue;
            group.splice(group.end(), pending_, selected);
            --count;
          } while (it != pending_.end() && count);
        }
      }
      run_(group);
      if (group.empty()) continue;  // Suspended or requeued. Another worker can already own the jobs.
      for (const auto& job : group) weight += job.weight;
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
  const unsigned in_flight_;                     // Running plus suspended groups. Never below the number of workers.
  const KeyOrder order_;                         // Serial permits one running group per nonempty scheduling key.
  size_t slots_;                                 // Free queued and running jobs, protected by mutex_.
  uint64_t bytes_;                               // Remaining input storage budget under the same lock.
  Select select_;                                // Compatible prefix length within the chosen key. No I/O.
  Run run_;                                      // Nonthrowing consumer. Stages results or suspends the entire group.
  std::mutex mutex_;                             // Serializes admission, dequeue and shutdown.
  typename Workers::Condition wake_;             // Work available, a key became runnable or shutdown began.
  Workers workers_;                              // Joined before releasing the consumer or its dependencies.
  std::list<Group> suspended_, ready_;           // Stable nodes moved to ready_ by their one-shot continuation.
  Group pending_;                                // Undispatched work in submission order.
  std::vector<std::optional<uint32_t>> active_;  // One key per active group. Null disables isolation.
  unsigned failed_ = 0;                          // Accepted workers that could not start. Protected by mutex_.
  bool started_ = false;                         // The first consumer reached its queue loop.
  bool stopping_ = false;                        // Reject new jobs and finish all accepted jobs.
};
}  // namespace neofs::components
