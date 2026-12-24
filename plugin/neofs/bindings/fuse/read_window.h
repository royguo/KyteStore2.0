#pragma once

#include <algorithm>
#include <condition_variable>
#include <mutex>

#include "neofs/sdk/statistics.h"

namespace neofs::mount {
// A single dispatcher admits reads and retires handles. Replies may complete
// on any SDK worker, including inline during admission. Never hold the mutex
// across an SDK call or a write to /dev/fuse.
class ReadWindow {
 public:
  using Count = uint32_t;
  explicit ReadWindow(const sdk::ClientStats& stats)
      : limit_(std::max<uint64_t>(
            1, std::min<uint64_t>(stats.settings.async_read_depth, stats.work_bytes / (2 * sdk::kMaxRangeBytes)))) {}
  void Start(Count& handle) {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return active_ < limit_; });
    ++handle;
    peak_ = std::max(peak_, ++active_);
  }
  void Finish(Count& handle) {
    std::lock_guard lock(mutex_);
    --handle;
    --active_;
    // Notify before unlocking. A draining dispatcher can destroy this
    // object or the file immediately after it observes the final reply.
    ready_.notify_one();
  }
  void Wait(const Count& handle) {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return !handle; });
  }
  void Drain() { Wait(active_); }
  Count Peak() const { return peak_; }  // Dispatcher only.
  Count Limit() const { return limit_; }

 private:
  const Count limit_;              // SDK queue depth, capped for one response and one temporary range per slot.
  Count active_ = 0;               // Requests without a terminal kernel reply, across all file descriptions.
  Count peak_ = 0;                 // Peak number of concurrent reads in this mount.
  std::mutex mutex_;               // Protects active_ and every per-handle count.
  std::condition_variable ready_;  // Only the dispatcher waits, for capacity, release or shutdown.
};
}  // namespace neofs::mount
