#pragma once

#include <fuse_lowlevel.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

namespace neofs::mount {
// Linux is the only positive name cache. LOOKUP_REVAL must never hit
// another user-space hint after OPEN rejected a stale kernel dentry.
class LookupCache {
 public:
  using Clock = std::chrono::steady_clock;
  static constexpr uint32_t kDefaultMs = 10000;
  explicit LookupCache(uint32_t ms) : lifetime_(ms) {}
  ~LookupCache() { Stop(); }
  bool Enabled() const { return lifetime_.count() != 0; }
  double Remaining(Clock::time_point started, Clock::time_point now) const {
    return std::max(0.0, std::chrono::duration<double>(started + lifetime_ - now).count());
  }
  static bool Eligible(const struct stat& attr) { return S_ISREG(attr.st_mode) && attr.st_nlink == 1; }

  // An inode can outlive a cached name. Before authorizing OPEN through
  // another name we must retire the old dentry, including if its inode is
  // still reachable through the new name. No kernel locks on SDK workers.
  struct Retirement {
    fuse_ino_t parent;                     // Old directory node ID.
    std::string name;                      // Snapshot independent of FORGET.
    std::atomic<int> result{EINPROGRESS};  // Zero once Linux discarded the name.
    Retirement(fuse_ino_t parent, const std::string& name) : parent(parent), name(name) {}
  };
  using Ticket = std::shared_ptr<Retirement>;
  using Notify = decltype(&fuse_lowlevel_notify_inval_entry);
  using NotifyInode = decltype(&fuse_lowlevel_notify_inval_inode);
  void Attach(fuse_session* session, Notify notify = fuse_lowlevel_notify_inval_entry,
              NotifyInode inode = fuse_lowlevel_notify_inval_inode) {
    session_ = session;
    notify_ = notify;
    invalidate_ = inode;
  }
  Ticket Retire(fuse_ino_t parent, const std::string& name);
  // The single dispatcher reserves before attempting a distributed lock.
  // A denied attempt leaves its empty slot available for the next call.
  bool ReserveGrant();
  void ReplyGrant(fuse_req_t req, fuse_ino_t inode);
  void Stop();

 private:
  struct Notification {
    Ticket entry;          // Name retirement or, when absent, a granted lock.
    fuse_req_t req = {};   // Only the notifier replies to a queued grant.
    fuse_ino_t inode = 0;  // No descriptor or mount table escapes the dispatcher.
  };
  void Run();
  const std::chrono::milliseconds lifetime_;  // Zero disables mutable metadata caching.
  fuse_session* session_ = nullptr;           // Stop before destroying the session.
  Notify notify_ = nullptr;                   // Injectable for tests without a kernel mount.
  std::mutex mutex_;
  std::condition_variable ready_;
  NotifyInode invalidate_ = nullptr;
  std::list<Notification> pending_;
  std::list<Notification> reserved_;  // At most one, never visible to the notifier.
  bool stopping_ = false;             // Guarded by mutex_.
  std::thread notifier_;              // Lazy, at most one per mount.
};
}  // namespace neofs::mount
