#pragma once

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <vector>

#include "neofs/sdk/statistics.h"

namespace neofs::mount {
// Only the dispatcher admits operations. Keep one write per inode across
// all opens (including hard links). Completion runs on the SDK runtime and
// must drop its reference to the open description before waking RELEASE.
class WriteWindow {
 public:
  explicit WriteWindow(const sdk::ClientStats& stats)
      : limit_(std::max<uint64_t>(1, std::min<uint64_t>({stats.max_calls, stats.settings.async_write_depth,
                                                         stats.work_bytes / (4 * sdk::kMaxRangeBytes)}))) {
    inodes_.reserve(limit_);
  }
  void Start(uint64_t id) {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return inodes_.size() < limit_ && !Contains(id); });
    inodes_.push_back(id);
    active_ = true;
    peak_ = std::max(peak_, inodes_.size());
  }
  void Finish(uint64_t id) {
    std::lock_guard lock(mutex_);
    std::erase(inodes_, id);
    active_ = !inodes_.empty();
    ready_.notify_one();
  }
  void Wait(uint64_t id) {
    if (!active_) return;
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return !Contains(id); });
  }
  void Drain() {
    std::unique_lock lock(mutex_);
    ready_.wait(lock, [&] { return inodes_.empty(); });
  }
  size_t Limit() const { return limit_; }
  size_t Peak() const { return peak_; }

 private:
  bool Contains(uint64_t id) const { return std::find(inodes_.begin(), inodes_.end(), id) != inodes_.end(); }
  const size_t limit_;               // Effective SDK ceiling including space for the detached FUSE buffers.
  std::vector<uint64_t> inodes_;     // Bounded by max_calls, no allocation after construction.
  std::atomic<bool> active_{false};  // Skip the mutex on read-only mounts.
  std::mutex mutex_;                 // Protects admission, retirement and the completion barrier.
  std::condition_variable ready_;    // The FUSE dispatcher is the sole waiter.
  size_t peak_ = 0;                  // High water mark, read by the dispatcher at shutdown.
};
}  // namespace neofs::mount
