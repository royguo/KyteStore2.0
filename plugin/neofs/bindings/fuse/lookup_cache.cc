#include "lookup_cache.h"

#include <cerrno>
#include <cstdio>

namespace neofs::mount {
LookupCache::Ticket LookupCache::Retire(fuse_ino_t parent, const std::string& name) {
  if (!session_) return {};  // No kernel cache in an unmounted dispatcher.
  auto ticket = std::make_shared<Retirement>(parent, name);
  std::lock_guard lock(mutex_);
  // An overloaded notifier must not grant a new name. A later LOOKUP
  // can retry admission without retaining an unbounded stream of names.
  if (stopping_ || pending_.size() >= 1024) {
    ticket->result = EAGAIN;
    return ticket;
  }
  if (!notifier_.joinable()) notifier_ = std::thread(&LookupCache::Run, this);
  pending_.push_back({ticket});
  ready_.notify_one();
  return ticket;
}

bool LookupCache::ReserveGrant() {
  std::lock_guard lock(mutex_);
  if (!session_ || stopping_ || pending_.size() >= 1024) return false;
  if (!notifier_.joinable()) notifier_ = std::thread(&LookupCache::Run, this);
  if (reserved_.empty()) reserved_.emplace_back();
  return true;
}

void LookupCache::ReplyGrant(fuse_req_t req, fuse_ino_t inode) {
  std::lock_guard lock(mutex_);
  reserved_.front() = {{}, req, inode};
  pending_.splice(pending_.end(), reserved_);
  ready_.notify_one();
}

void LookupCache::Run() {
  // The kernel takes the parent directory lock here. It can be waiting for
  // this very LOOKUP or LINK reply. Never block the dispatcher or the SDK
  // coroutine pool, and never hold the queue lock across the syscall.
  for (;;) {
    Notification job;
    bool stopping;
    {
      std::unique_lock lock(mutex_);
      ready_.wait(lock, [this] { return stopping_ || !pending_.empty(); });
      if (pending_.empty()) return;
      stopping = stopping_;
      job = std::move(pending_.front());
      pending_.pop_front();
    }
    if (job.req) {
      // Both ranks can OPEN before either takes flock. The next SEEK_END
      // needs a new EOF, and an equal-length overwrite needs fresh pages.
      // Linux can wait on a page fault here, so the dispatcher must remain
      // free to service READ and WRITE until the invalidation completes.
      int error = stopping ? EINTR : -invalidate_(session_, job.inode, 0, 0);
      if (error && !stopping)
        std::fprintf(stderr, "NeoFS FUSE lock cache refresh failed inode=%llu errno=%d, close the descriptor\n",
                     (unsigned long long)job.inode, error);
      fuse_reply_err(job.req, error && !stopping ? EIO : error);
      continue;
    }
    auto& ticket = job.entry;
    if (stopping) {
      ticket->result = EINTR;
      continue;
    }
    const auto& name = ticket->name;
    int error = -notify_(session_, ticket->parent, name.c_str(), name.size());
    if (error == ENOENT) error = 0;
    if (error)
      std::fprintf(stderr, "NeoFS FUSE dentry invalidation failed parent=%llu errno=%d\n",
                   (unsigned long long)ticket->parent, error);
    ticket->result = error;
  }
}

void LookupCache::Stop() {
  if (!notifier_.joinable()) return;
  {
    std::lock_guard lock(mutex_);
    stopping_ = true;
  }
  ready_.notify_one();
  notifier_.join();
}
}  // namespace neofs::mount
