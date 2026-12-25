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
  pending_.push_back(ticket);
  ready_.notify_one();
  return ticket;
}

void LookupCache::Run() {
  // The kernel takes the parent directory lock here. It can be waiting for
  // this very LOOKUP or LINK reply. Never block the dispatcher or the SDK
  // coroutine pool, and never hold the queue lock across the syscall.
  for (;;) {
    Ticket ticket;
    {
      std::unique_lock lock(mutex_);
      ready_.wait(lock, [this] { return stopping_ || !pending_.empty(); });
      if (stopping_) return;
      ticket = std::move(pending_.front());
      pending_.pop_front();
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
