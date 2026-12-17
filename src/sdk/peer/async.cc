#include "sdk/peer/async.h"

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include "sdk/peer/runtime.h"

namespace kytestore::blob::peer {
Status Async::Start() {
  Socket poller(epoll_create1(EPOLL_CLOEXEC)), wake(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
  epoll_event event{};
  event.events = EPOLLIN;
  if (poller.fd < 0 || wake.fd < 0 || epoll_ctl(poller.fd, EPOLL_CTL_ADD, wake.fd, &event))
    return {KYTESTORE_UNAVAILABLE, 0};
  std::swap(poller_.fd, poller.fd);
  std::swap(wake_.fd, wake.fd);
  io_ = std::thread(&Async::Run, this);
  return {};
}
void Async::Wake() const {
  const uint64_t one = 1;
  while (::write(wake_.fd, &one, sizeof(one)) < 0 && errno == EINTR) {
  }
}
Status Async::Submit(const Member& member, Message message, std::string_view data, Deadline deadline,
                     kytestore_peer_completion_t completion) {
  std::unique_lock lock(mutex_);
  if (stopped_) return {KYTESTORE_CLOSED, 0};
  if (count_ >= std::min<size_t>(4096, owner_.options_.max_outbound * kDepth)) return {KYTESTORE_BUSY, 0};
  if (!io_.joinable()) {
    if (auto s = Start(); s.code) return s;
  }
  if (!member.sdk_id && !resolver_.joinable()) resolver_ = std::thread(&Async::Discover, this);
  Queue& queue = member.sdk_id ? ready_ : unresolved_;
  bool notify = queue.empty();
  message.id = owner_.pool_.NextId();
  queue.emplace_back(member, message, data, deadline, completion);
  ++count_;
  lock.unlock();
  if (notify) {
    if (member.sdk_id)
      Wake();
    else
      lookup_.notify_one();
  }
  return {};
}
void Async::Interrupt() noexcept {
  std::lock_guard lock(mutex_);
  if (stopped_.exchange(true)) return;
  if (io_.joinable()) Wake();
  lookup_.notify_all();
}
void Async::Join() noexcept {
  if (resolver_.joinable()) resolver_.join();
  if (io_.joinable()) io_.join();
}

void Async::Discover() noexcept {
  Queue one;
  std::unique_lock lock(mutex_);
  for (;;) {
    lookup_.wait(lock, [&] { return stopped_ || !unresolved_.empty(); });
    if (stopped_) {
      ready_.splice(ready_.end(), unresolved_);
      Wake();
      return;
    }
    one.splice(one.end(), unresolved_, unresolved_.begin());
    lock.unlock();
    auto& call = one.front();
    try {
      call.status = owner_.Resolve(call.message.destination, call.deadline, call.target);
    } catch (const std::bad_alloc&) {
      call.status = {KYTESTORE_OUT_OF_MEMORY, 0};
    } catch (...) {
      call.status = {KYTESTORE_INTERNAL, 0};
    }
    lock.lock();
    bool notify = ready_.empty();
    ready_.splice(ready_.end(), one);
    if (notify) Wake();
  }
}
void Async::Finish(Queue& calls, Status status, kytestore_peer_bytes_t bytes) {
  auto completion = calls.front().completion;
  calls.pop_front();
  --count_;
  if (status.code) owner_.Observe(status);
  completion.done(completion.context, status, bytes);
}

void Async::Attach(Queue& ready) {
  auto& call = ready.front();
  if (!owner_.Live()) return Finish(ready, {KYTESTORE_CLOSED, 0});
  if (call.deadline.Expired()) return Finish(ready, {KYTESTORE_DEADLINE_EXCEEDED, 0});
  if (call.status.code) return Finish(ready, call.status);

  // Use parallel connections for independent handlers first. When the shared pool
  // fills, use the shortest compatible pipeline without exceeding either socket cap.
  auto& pool = owner_.pool_;
  auto& target = call.target;
  Pipeline* best = nullptr;
  size_t same = 0;
  for (auto& [id, p] : active_) {
    auto& m = p.channel->member;
    if (target.sdk_id != m.sdk_id || target.ipv4 != m.ipv4 || target.port != m.port) continue;
    ++same;
    if (p.calls.size() < kDepth && (!best || p.calls.size() < best->calls.size())) best = &p;
  }
  if (same < owner_.options_.max_per_peer && active_.size() < owner_.options_.max_outbound) {
    auto channel = pool.Checkout(target);
    if (channel) {
      bool connecting = false;
      if (channel->socket.fd < 0) {
        if (auto s = Socket::Start(target, channel->socket, connecting); s.code) {
          pool.Release(channel, false);
          return Finish(ready, s);
        }
        if (!connecting) ++pool.opened_;
      }
      auto id = next_++;
      try {
        best = &active_.try_emplace(id).first->second;
      } catch (...) {
        pool.Release(channel, false);
        throw;
      }
      best->channel = std::move(channel);
      best->connecting = best->writable = connecting;
      epoll_event event{};
      event.events = EPOLLIN | (connecting ? EPOLLOUT : 0);
      event.data.u64 = id;
      if (epoll_ctl(poller_.fd, EPOLL_CTL_ADD, best->channel->socket.fd, &event)) {
        pool.Release(best->channel, false);
        active_.erase(id);
        return Finish(ready, {KYTESTORE_UNAVAILABLE, 0});
      }
    }
  }
  if (!best) return Finish(ready, {KYTESTORE_BUSY, 0});
  Wire::EncodeRequest(call.header, call.message);
  best->expiry = std::min(best->expiry, call.deadline.ExpiresUs());
  best->calls.splice(best->calls.end(), ready, ready.begin());
  best->dirty = true;
}

void Async::Release(Pipeline& p, bool keep) {
  epoll_ctl(poller_.fd, EPOLL_CTL_DEL, p.channel->socket.fd, nullptr);
  owner_.pool_.Release(p.channel, keep);
  p.channel.reset();
}
// A broken stream cannot be resynchronized. Never replay an ambiguous request.
// A later frame that has sent no bytes can safely report a local failure.
void Async::Retire(Active::iterator it, kytestore_status_t reason) {
  auto& p = it->second;
  if (p.channel) Release(p, !reason);
  while (!p.calls.empty()) {
    const auto& call = p.calls.front();
    auto cause = call.deadline.Expired() ? KYTESTORE_DEADLINE_EXCEEDED : reason;
    Finish(p.calls, call.sent ? Status{KYTESTORE_OUTCOME_UNKNOWN, cause} : Status{cause, 0});
  }
  active_.erase(it);
}

// Gather headers and borrowed bodies across adjacent calls. sent includes header
// bytes, so partial writes and EAGAIN never cause a prefix to be replayed.
kytestore_status_t Async::Send(Pipeline& p) {
  for (;;) {
    iovec parts[2 * kDepth];
    size_t n = 0, total = 0;
    for (auto& call : p.calls) {
      total += Wire::kBytes + call.body.size() - call.sent;
      size_t sent = call.sent;
      if (sent < Wire::kBytes) {
        parts[n++] = {call.header.data() + sent, Wire::kBytes - sent};
        sent = 0;
      } else
        sent -= Wire::kBytes;
      if (sent < call.body.size()) parts[n++] = {const_cast<char*>(call.body.data()) + sent, call.body.size() - sent};
    }
    if (!n) return KYTESTORE_OK;
    // A connect, another callback or an earlier short write may have consumed
    // the remaining budget. Do not dispatch an expired mutation on EPOLLOUT.
    if (!owner_.Live()) return KYTESTORE_CLOSED;
    if (Deadline::Until(p.expiry).Expired()) return KYTESTORE_DEADLINE_EXCEEDED;
    msghdr message{};
    message.msg_iov = parts;
    message.msg_iovlen = n;
    auto written = ::sendmsg(p.channel->socket.fd, &message, MSG_DONTWAIT | MSG_NOSIGNAL);
    if (written < 0 && errno == EINTR) continue;
    if (written < 0 && errno == EAGAIN) {
      p.dirty = true;
      return KYTESTORE_OK;
    }
    if (written <= 0) return KYTESTORE_UNAVAILABLE;
    size_t left = written;
    for (auto& call : p.calls) {
      auto used = std::min(left, Wire::kBytes + call.body.size() - call.sent);
      call.sent += used;
      left -= used;
      if (!left) break;
    }
    if (size_t(written) == total) return KYTESTORE_OK;
  }
}

kytestore_status_t Async::Receive(Pipeline& p) {
  while (!p.calls.empty()) {
    auto& call = p.calls.front();
    if (call.sent != Wire::kBytes + call.body.size()) return KYTESTORE_PROTOCOL_ERROR;
    if (call.deadline.Expired()) return KYTESTORE_DEADLINE_EXCEEDED;
    bool header = p.received < Wire::kBytes;
    char* dst = header ? p.header.data() + p.received : p.response.get() + (p.received - Wire::kBytes);
    size_t left = (header ? Wire::kBytes : Wire::kBytes + p.length) - p.received;
    auto n = ::recv(p.channel->socket.fd, dst, left, MSG_DONTWAIT);
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && errno == EAGAIN) return KYTESTORE_OK;
    if (n <= 0) return KYTESTORE_UNAVAILABLE;
    p.received += n;
    if (size_t(n) < left) continue;
    if (header) {
      if (!Wire::DecodeResponse(p.header, call.message.id, call.status, p.length) ||
          p.length > owner_.options_.max_message_bytes)
        return KYTESTORE_PROTOCOL_ERROR;
      if (p.length) {
        p.response.reset(new (std::nothrow) char[p.length]);
        if (!p.response) return KYTESTORE_OUT_OF_MEMORY;
        continue;
      }
    }
    p.received = 0;
    // Release the last socket credit before waking a caller that may immediately
    // switch back to synchronous I/O on a one-connection pool.
    if (p.calls.size() == 1) Release(p, true);
    bool earliest = call.deadline.ExpiresUs() == p.expiry;
    Finish(p.calls, call.status, {p.response.release(), p.length});
    if (earliest) {
      p.expiry = UINT64_MAX;
      for (const auto& next : p.calls) p.expiry = std::min(p.expiry, next.deadline.ExpiresUs());
    }
    if (stopped_) return KYTESTORE_CLOSED;
    // No reply is expected for the next frame until its last byte has been sent.
    if (!p.calls.empty() && p.calls.front().sent < Wire::kBytes + p.calls.front().body.size()) break;
  }
  return KYTESTORE_OK;
}

kytestore_status_t Async::Advance(uint64_t id, Pipeline& p, uint32_t flags) {
  int fd = p.channel->socket.fd;
  if (p.connecting) {
    if (!flags) return KYTESTORE_OK;
    if (!(flags & EPOLLOUT) || !Socket::Connected(fd)) return KYTESTORE_UNAVAILABLE;
    p.connecting = false;
    ++owner_.pool_.opened_;
  }
  if (flags & EPOLLIN) {
    if (auto s = Receive(p); s || p.calls.empty()) return s;
  }
  if (flags & (EPOLLHUP | EPOLLERR)) return KYTESTORE_UNAVAILABLE;
  if (!p.dirty || (p.writable && !(flags & EPOLLOUT))) return KYTESTORE_OK;
  p.dirty = false;
  if (auto status = Send(p)) return status;
  if (p.writable != p.dirty) {
    p.writable = p.dirty;
    epoll_event ev{};
    ev.data.u64 = id;
    ev.events = EPOLLIN | (p.writable ? EPOLLOUT : 0);
    if (epoll_ctl(poller_.fd, EPOLL_CTL_MOD, fd, &ev)) return KYTESTORE_UNAVAILABLE;
  }
  return KYTESTORE_OK;
}
void Async::Run() noexcept {
  Queue ready;
  epoll_event events[64];
  int timeout = -1;
  for (;;) {
    int n = epoll_wait(poller_.fd, events, 64, timeout);
    if (n < 0 && errno != EINTR) Interrupt();
    for (int i = 0; i < n; ++i) {
      uint64_t key = events[i].data.u64;
      if (!key) {
        uint64_t signals;
        while (::read(wake_.fd, &signals, sizeof(signals)) < 0 && errno == EINTR) {
        }
        std::lock_guard lock(mutex_);
        ready.splice(ready.end(), ready_);
        continue;
      }
      auto it = active_.find(key);
      if (it == active_.end()) continue;
      auto s = stopped_ ? KYTESTORE_CLOSED : Advance(key, it->second, events[i].events);
      if (s || it->second.calls.empty()) Retire(it, s);
    }
    while (!ready.empty()) {
      try {
        Attach(ready);
      } catch (const std::bad_alloc&) {
        Finish(ready, {KYTESTORE_OUT_OF_MEMORY, 0});
      }
    }
    uint64_t next = UINT64_MAX;
    const auto now = SystemUtil::MonotonicMicros();
    const bool live = owner_.Live();
    for (auto it = active_.begin(); it != active_.end();) {
      auto& p = it->second;
      auto s = !live                    ? KYTESTORE_CLOSED
               : now >= p.expiry        ? KYTESTORE_DEADLINE_EXCEEDED
               : p.dirty && !p.writable ? Advance(it->first, p, 0)
                                        : KYTESTORE_OK;
      if (s)
        Retire(it++, s);
      else {
        next = std::min(next, p.expiry);
        ++it;
      }
    }
    if (stopped_ && !count_) return;
    timeout = next == UINT64_MAX ? -1 : int((Deadline::Until(next).Remaining() + 999) / 1000);
  }
}
}  // namespace kytestore::blob::peer
