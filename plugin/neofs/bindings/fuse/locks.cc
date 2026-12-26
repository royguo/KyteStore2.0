#include "locks.h"

#include <fcntl.h>
#include <poll.h>
#include <sys/file.h>

#include <cstdlib>
#include <utility>

#include "callbacks.h"

namespace neofs::mount {
using namespace std::chrono_literals;
using sdk::AdvisoryLock;
using sdk::LockType;

static int Range(const struct flock& in, uint64_t owner, AdvisoryLock& out) {
  if (in.l_whence != SEEK_SET || in.l_start < 0 || in.l_len < 0 || in.l_pid < 0) return EINVAL;
  if (in.l_len && in.l_len - 1 > INT64_MAX - in.l_start) return EOVERFLOW;
  switch (in.l_type) {
    case F_RDLCK:
      out.type = LockType::kRead;
      break;
    case F_WRLCK:
      out.type = LockType::kWrite;
      break;
    case F_UNLCK:
      out.type = LockType::kUnlock;
      break;
    default:
      return EINVAL;
  }
  out.owner = owner;
  out.first = in.l_start;
  out.last = in.l_len ? out.first + in.l_len - 1 : INT64_MAX;
  out.pid = in.l_pid;
  return 0;
}
static void Get(fuse_req_t req, fuse_ino_t, fuse_file_info* fi, struct flock* lock) {
  auto& mount = State(req);
  if (!mount.inode_attributes) return (void)fuse_reply_err(req, EOPNOTSUPP);
  AdvisoryLock query, blocked;
  if (int e = Range(*lock, fi->lock_owner, query)) return (void)fuse_reply_err(req, e);
  if (int e = mount.files.at(fi->fh).Lock(query, &blocked)) return (void)fuse_reply_err(req, e);
  struct flock reply {};
  reply.l_type = blocked.type == LockType::kUnlock ? F_UNLCK : blocked.type == LockType::kWrite ? F_WRLCK : F_RDLCK;
  reply.l_whence = SEEK_SET;
  reply.l_pid = blocked.pid;
  reply.l_start = blocked.first;
  reply.l_len = blocked.last == INT64_MAX ? 0 : blocked.last - blocked.first + 1;
  fuse_reply_lock(req, &reply);
}
static void SetRange(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi, struct flock* in, int wait) {
  auto& mount = State(req);
  if (!mount.inode_attributes) return (void)fuse_reply_err(req, EOPNOTSUPP);
  AdvisoryLock lock;
  if (int e = Range(*in, fi->lock_owner, lock)) return (void)fuse_reply_err(req, e);
  mount.locks.Set(mount, req, id, fi->fh, lock, wait);
}
static void Flock(fuse_req_t req, fuse_ino_t id, fuse_file_info* fi, int op) {
  auto& mount = State(req);
  if (!mount.inode_attributes) return (void)fuse_reply_err(req, EOPNOTSUPP);
  AdvisoryLock lock;
  lock.whole_file = true;
  switch (op & ~LOCK_NB) {
    case LOCK_SH:
      lock.type = LockType::kRead;
      break;
    case LOCK_EX:
      lock.type = LockType::kWrite;
      break;
    case LOCK_UN:
      break;
    default:
      return (void)fuse_reply_err(req, EINVAL);
  }
  mount.locks.Set(mount, req, id, fi->fh, lock, !(op & LOCK_NB));
}

std::optional<int> Locks::Try(Mount& mount, const Pending& request) {
  // Deferred lock retries bypass the ordinary request dispatcher.
  mount.metadata.Drain();
  mount.writes.Wait(request.inode);
  const bool refresh = !mount.immutable && request.lock.type != LockType::kUnlock;
  if (refresh && !mount.names.ReserveGrant()) return ENOLCK;
  auto file = mount.files.find(request.fh);
  if (file == mount.files.end()) return EBADF;
  auto& lock = request.lock;
  // An outcome-unknown grant still needs a close barrier. Reserve the
  // bookkeeping first, before the owner can commit the lock.
  const bool record = !lock.whole_file && lock.type != LockType::kUnlock;
  auto key = std::pair{request.inode, lock.owner};
  bool added = record && records_.insert(key).second;
  int error = file->second.Lock(lock);
  if ((added && error == EAGAIN) ||
      (!error && !lock.whole_file && lock.type == LockType::kUnlock && !lock.first && lock.last == INT64_MAX))
    records_.erase(key);
  if (!error && refresh) {
    mount.reads.WaitInode(request.inode);
    if (auto it = mount.nodes.find(request.inode); it != mount.nodes.end()) it->second.Granted();
    mount.names.ReplyGrant(request.req, request.inode);
    return std::nullopt;
  }
  return error == ENOSPC ? ENOLCK : error;
}

void Locks::Set(Mount& mount, fuse_req_t req, fuse_ino_t id, uint64_t fh, AdvisoryLock lock, bool wait) {
  Pending request{req, id, fh, lock, {}};
  auto error = Try(mount, request);
  if (!error) return;
  if (*error != EAGAIN || !wait || lock.type == LockType::kUnlock) return (void)fuse_reply_err(req, *error);
  if (pending_.size() >= 1024) return (void)fuse_reply_err(req, ENOLCK);
  request.next = Clock::now() + 25ms;
  pending_.push_back(request);
}

int Locks::Flush(Mount& mount, fuse_ino_t id, const fuse_file_info& fi) {
  // POSIX drops all process locks on *any* close of this inode, even
  // another description. BSD locks instead live until the final RELEASE.
  auto match = records_.find({id, fi.lock_owner});
  if (match == records_.end()) return 0;
  AdvisoryLock unlock;
  unlock.owner = fi.lock_owner;
  int error = mount.files.at(fi.fh).Lock(unlock);
  if (!error || error == ESTALE) records_.erase(match);
  return error;
}

int Locks::Wait(Mount& mount) {
  // Never wait inside an NM request. The same dispatcher must service
  // unlock, close and interruption while a blocking lock is queued.
  int budget = 4;
  auto next = Clock::now() + 25ms;
  for (auto it = pending_.begin(); it != pending_.end();) {
    std::optional<int> error = EINTR;
    if (!fuse_req_interrupted(it->req)) {
      if (it->next > Clock::now() || !budget) {
        next = std::min(next, it->next);
        ++it;
        continue;
      }
      --budget;
      try {
        error = Try(mount, *it);
      } catch (const std::bad_alloc&) {
        error = ENOMEM;
      } catch (...) {
        error = EIO;
      }
      if (error == EAGAIN) {
        it->next = Clock::now() + 50ms;
        ++it;
        continue;
      }
    }
    if (error) fuse_reply_err(it->req, *error);
    it = pending_.erase(it);
  }
  return std::max<int>(0, std::chrono::ceil<std::chrono::milliseconds>(next - Clock::now()).count());
}

int Locks::Dispatch(Mount& mount, fuse_session* session) {
  auto* profile = mount.metadata.Profile();
  auto* trace = profile ? profile->trace.get() : nullptr;
  fuse_buf buf{};
  pollfd fds[] = {{fuse_session_fd(session), POLLIN, 0}, {mount.metadata.Fd(), POLLIN, 0}};
  // An INTERRUPT can disappear from the kernel queue between poll and
  // receive when its request gets a reply. Never strand a completed RPC
  // on eventfd behind a blocking /dev/fuse read.
  int flags = fcntl(fds[0].fd, F_GETFL);
  if (flags < 0 || fcntl(fds[0].fd, F_SETFL, flags | O_NONBLOCK) < 0) return -errno;
  int status = 0;
  // Read only work already queued in the kernel. Bound the burst so a
  // continuously readable device cannot starve replies or lock retries.
  constexpr unsigned kBurst = 8;
  unsigned remaining = kBurst;
  bool exhausted = false;
  bool init = true;
  while (!fuse_session_exited(session)) {
    // A single process may be asleep on the only outstanding LOOKUP.
    // Its completion must wake the dispatcher even without another request.
    const int timeout = pending_.empty() ? -1 : Wait(mount);
    // A full SDK window still leaves room for unrelated READ and RELEASE.
    // At the storage bound keep polling completions and the lock retry
    // deadline, without taking another request out of the kernel queue.
    const bool full = mount.metadata.Full();
    if (full || exhausted || !remaining || !pending_.empty()) {
      fds[0].events = full ? 0 : POLLIN;
      remaining = kBurst;
      // Seal any accumulated observations before sleeping. O_NONBLOCK
      // below also ends a short burst immediately on EAGAIN.
      mount.metadata.Flush();
      int ready;
      {
        DispatchProfile::Scope wait(profile, full ? DispatchProfile::kCapacity : DispatchProfile::kPoll);
        auto begin = full && trace ? DispatchProfile::Now() : 0;
        ready = poll(fds, 2, timeout);
        if (begin) trace->Pause(begin, DispatchProfile::Now());
      }
      if (!ready || (ready < 0 && errno == EINTR)) continue;
      if (ready < 0) {
        status = -errno;
        break;
      }
      if (fds[1].revents & POLLIN) mount.metadata.Collect();
      if (!fds[0].revents) continue;
    }
    int n;
    {
      DispatchProfile::Scope receive(profile, DispatchProfile::kReceive);
      n = fuse_session_receive_buf(session, &buf);
    }
    exhausted = n == -EAGAIN;
    if (exhausted || n == -EINTR) {
      mount.metadata.Flush();
      continue;
    }
    if (n <= 0) {
      status = n;
      break;
    }
    if (trace) trace->Receive(buf, DispatchProfile::Now());
    --remaining;
    DispatchProfile::Scope process(profile, DispatchProfile::kProcess);
    const auto before = mount.metadata.Submitted();
    fuse_session_process_buf(session, &buf);
    if (trace) trace->Processed(DispatchProfile::Now());
    mount.metadata.EndDispatch(before);
    // INIT can change the negotiated receive buffer size. The public
    // libfuse receive API allocates external buffers with malloc.
    if (init) {
      std::free(buf.mem);
      buf = {};
      init = false;
    }
  }
  std::free(buf.mem);
  for (auto& p : pending_) fuse_reply_err(p.req, EINTR);
  pending_.clear();
  mount.metadata.Drain();
  fuse_session_reset(session);
  return status;
}
void InstallLocks(fuse_lowlevel_ops& ops) {
  ops.getlk = Request<Get>::Run;
  ops.setlk = Request<SetRange>::Run;
  ops.flock = Request<Flock>::Run;
}
}  // namespace neofs::mount
