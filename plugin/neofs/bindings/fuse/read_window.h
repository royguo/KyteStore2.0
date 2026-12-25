#pragma once

#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <vector>

#include "neofs/sdk/statistics.h"

namespace neofs::mount {
// A single dispatcher admits reads and retires handles. Replies may complete
// on any SDK worker, including inline during admission. Never hold the mutex
// across an SDK call or a write to /dev/fuse.
class ReadWindow {
 public:
  struct Count {
    uint32_t pending = 0;  // Unanswered reads on this file description.
    uint32_t slot = 0;     // Position in handles_ while at least one read is active.
  };
  explicit ReadWindow(const sdk::ClientStats& stats)
      : limit_(std::max<uint64_t>(
            1, std::min<uint64_t>(stats.settings.async_read_depth, stats.work_bytes / (2 * sdk::kMaxRangeBytes)))) {
    handles_.reserve(limit_);
  }
  void Start(Count& handle, uint64_t id) {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return active_ < limit_; });
    if (!handle.pending++) {
      handle.slot = handles_.size();
      handles_.push_back({id, &handle});
    }
    peak_ = std::max(peak_, ++active_);
  }
  void Finish(Count& handle) {
    std::lock_guard lock(mutex_);
    if (!--handle.pending) {
      handles_[handle.slot] = handles_.back();
      handles_[handle.slot].counter->slot = handle.slot;
      handles_.pop_back();
    }
    --active_;
    // Notify before unlocking. A draining dispatcher can destroy this
    // object or the file immediately after it observes the final reply.
    ready_.notify_one();
  }
  void Wait(const Count& handle) {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return !handle.pending; });
  }
  // The kernel caches by inode, not by open description. Finish old
  // replies before OPEN invalidates pages, even for another hard link.
  // Only scan descriptions with outstanding reads, never the entire mount.
  void WaitInode(uint64_t id) {
    std::unique_lock lock(mutex_);
    ready_.wait(
        lock, [&] { return std::none_of(handles_.begin(), handles_.end(), [id](auto& h) { return h.inode == id; }); });
  }
  void Drain() {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return !active_; });
  }
  uint32_t Peak() const { return peak_; }  // Dispatcher only.
  uint32_t Limit() const { return limit_; }

 private:
  struct Active {
    uint64_t inode;  // Shared by all aliases.
    Count* counter;  // Pinned in mount.files through the last completion.
  };
  std::vector<Active> handles_;    // Dense active set, never larger than limit_.
  const uint32_t limit_;           // SDK queue depth, capped for one response and one temporary range per slot.
  uint32_t active_ = 0;            // Requests without a terminal kernel reply, across all file descriptions.
  uint32_t peak_ = 0;              // Peak number of concurrent reads in this mount.
  std::mutex mutex_;               // Protects active_ and every per-handle count.
  std::condition_variable ready_;  // Only the dispatcher waits, for capacity, release or shutdown.
};
}  // namespace neofs::mount
