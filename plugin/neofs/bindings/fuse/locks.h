#pragma once

#include <fuse_lowlevel.h>

#include <chrono>
#include <deque>
#include <optional>
#include <set>

#include "neofs/sdk/advisory_lock.h"

namespace neofs::mount {
class Mount;

// Owned exclusively by the FUSE dispatcher. A blocking syscall retains
// its request, never a pointer to the transient fuse_file_info or flock.
class Locks {
 public:
  void Set(Mount& mount, fuse_req_t req, fuse_ino_t inode, uint64_t fh, sdk::AdvisoryLock lock, bool wait);
  int Flush(Mount& mount, fuse_ino_t inode, const fuse_file_info& fi);
  int Dispatch(Mount& mount, fuse_session* session);

 private:
  using Clock = std::chrono::steady_clock;
  struct Pending {
    fuse_req_t req;          // Replied exactly once on grant, interruption or shutdown.
    fuse_ino_t inode;        // Stable across link, move and unlink.
    uint64_t fh;             // Recheck the open description on each attempt.
    sdk::AdvisoryLock lock;  // Requested mode and byte interval.
    Clock::time_point next;  // Local retry time. No polling while idle.
  };
  // An empty result transfers the reply to the kernel cache notifier.
  std::optional<int> Try(Mount& mount, const Pending& request);
  int Wait(Mount& mount);
  std::deque<Pending> pending_;  // Bounded in-flight blocking calls, independent of advisory lock storage.
  std::set<std::pair<fuse_ino_t, uint64_t>> records_;  // Process keys that need a POSIX unlock on close.
};
void InstallLocks(fuse_lowlevel_ops& ops);
}  // namespace neofs::mount
