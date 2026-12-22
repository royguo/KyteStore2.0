#include "sdk/peer/listener.h"

#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <array>

#include "sdk/core/blob_runtime.h"
namespace kytestore::blob::peer {
bool Listener::Arm(int op, int fd, uint64_t key, uint32_t flags) {
  epoll_event ev{};
  ev.data.u64 = key;
  ev.events = flags;
  const int queue = key && blocking_.fd >= 0 ? blocking_.fd : poller_.fd;
  return epoll_ctl(queue, op, fd, &ev) == 0;
}
Status Listener::Start(const Options& options, Handler handler, BlobRuntime* runtime, bool cooperative) {
  options_ = options;
  handler_ = std::move(handler);
  socket_.fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  poller_.fd = epoll_create1(EPOLL_CLOEXEC);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(options.bind_ipv4);
  addr.sin_port = htons(options.port);
  int yes = 1;
  socklen_t n = sizeof(addr);
  if (socket_.fd < 0 || poller_.fd < 0 || setsockopt(socket_.fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) ||
      bind(socket_.fd, reinterpret_cast<sockaddr*>(&addr), n) || listen(socket_.fd, 128) ||
      getsockname(socket_.fd, reinterpret_cast<sockaddr*>(&addr), &n) || !Arm(EPOLL_CTL_ADD, socket_.fd, 0, EPOLLIN))
    return {KYTESTORE_UNAVAILABLE, 0};
  port_ = ntohs(addr.sin_port);
  runtime_ = runtime;
  if (runtime && !cooperative) {
    // Accept, expiry, membership and the outbound reactor stay on the
    // SDK. Only a potentially blocking exchange needs a native worker.
    // Use the readiness queue itself for handoff, avoiding an extra wake
    // for each ABI callback, reply release, or subsequent pipelined frame.
    blocking_.fd = epoll_create1(EPOLL_CLOEXEC);
    cancel_.fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    epoll_event event{};
    event.events = EPOLLIN;
    if (blocking_.fd < 0 || cancel_.fd < 0 || epoll_ctl(blocking_.fd, EPOLL_CTL_ADD, cancel_.fd, &event))
      return {KYTESTORE_UNAVAILABLE, 0};
  }
  stats_.limit = options.workers;
  // No descriptor aliases or preallocated handler stacks on Photon.
  // Builds without it retain the native blocking socket implementation.
  for (unsigned i = 0; i < (runtime ? 1u : options.workers); ++i) {
    auto s = workers_.emplace_back().Start(runtime, [this] { Serve(); });
    if (s.code) return s;
  }
  return {};
}
kytestore_peer_ingress_t Listener::Inspect() {
  std::lock_guard lock(mutex_);
  auto result = stats_;
  result.connections = sessions_.size();
  result.callback_threads = callbacks_.size();
  return result;
}
void Listener::Interrupt() noexcept {
  std::lock_guard lock(mutex_);
  if (stop_.exchange(true)) return;
  available_.notify_all();
  if (cancel_.fd >= 0) {
    const uint64_t one = 1;
    while (::write(cancel_.fd, &one, sizeof(one)) < 0 && errno == EINTR) {
    }
  }
  if (socket_.fd >= 0) shutdown(socket_.fd, SHUT_RDWR);
  for (auto& [key, s] : sessions_) shutdown(s->socket.fd, SHUT_RDWR);
  sessions_.clear();  // In-flight tasks keep their socket through completion.
}

void Listener::Stop() noexcept {
  Interrupt();
  for (auto& receiver : workers_) receiver.Join();
  workers_.clear();
  std::unique_lock lock(mutex_);
  // A blocking handler may need this same SDK loop to finish a nested call.
  available_.wait(lock, [this] { return !stats_.active; });
  lock.unlock();
  for (auto& t : callbacks_) t.join();
  callbacks_.clear();
}
void Listener::Sweep() {
  auto now = SystemUtil::MonotonicMillis();
  std::lock_guard lock(mutex_);
  if (now < sweep_at_) return;
  sweep_at_ = now + std::min<uint32_t>(100, options_.idle_ms);
  std::erase_if(sessions_, [&](const auto& item) {
    const auto& s = *item.second;
    return !s.busy && IdleExpired(now, s.idle_since, options_.idle_ms);
  });
}
void Listener::Accept() {
  Socket incoming(accept4(socket_.fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
  if (incoming.fd < 0) return;
  std::lock_guard lock(mutex_);
  if (stop_) return;
  if (sessions_.size() >= options_.max_inbound || !next_) {
    ++stats_.rejected;
    return;
  }
  if (blocking_.fd >= 0 && callbacks_.size() < stats_.limit && callbacks_.size() <= sessions_.size()) {
    try {
      callbacks_.emplace_back([this] { BlockingLoop(); });
    } catch (...) {
      if (callbacks_.empty()) {
        ++stats_.rejected;
        return;
      }
    }
  }
  auto s = std::make_shared<Session>(incoming.fd);
  incoming.fd = -1;
  Socket::LowLatency(s->socket.fd);
  auto key = next_++;
  s->idle_since = SystemUtil::MonotonicMillis();
  if (Arm(EPOLL_CTL_ADD, s->socket.fd, key, EPOLLIN | EPOLLONESHOT | EPOLLRDHUP)) sessions_.emplace(key, std::move(s));
}
void Listener::BlockingLoop() noexcept {
  while (!stop_) {
    epoll_event event{};
    if (epoll_wait(blocking_.fd, &event, 1, -1) > 0 && event.data.u64) Ready(event.data.u64);
  }
}

void Listener::Ready(uint64_t key) {
  uint32_t lane = 0;
  std::shared_ptr<Session> s;
  {
    std::lock_guard lock(mutex_);
    auto it = sessions_.find(key);
    if (stop_ || it == sessions_.end() || it->second->busy) return;
    s = it->second;
    s->busy = true;
    ++stats_.dispatched;
    stats_.peak = std::max(stats_.peak, ++stats_.active);
    if (blocking_.fd >= 0 && stats_.active == stats_.limit) ++stats_.throttled;
    if (runtime_ && blocking_.fd < 0) {
      if (stats_.active == 1) worker_ = runtime_->scheduler.CurrentWorker();
      lane = worker_++ % runtime_->scheduler.Threads();
    }
  }
  if (!runtime_ || blocking_.fd >= 0) return Exchange(key, s, true);

  // This event is an ingress boundary. Select one worker here and never
  // migrate the handler while it parses, suspends, or writes the reply.
  const auto target = lane == runtime_->scheduler.CurrentWorker() ? UINT32_MAX : lane;
  auto code = runtime_->scheduler.Post(
      runtime_->shared_from_this(), kytestore_io_group::kPlugin,
      [this, key, s](bool started) noexcept { Exchange(key, s, started); }, target);
  if (code) Exchange(key, s, false);
}

void Listener::Exchange(uint64_t key, const std::shared_ptr<Session>& s, bool started) noexcept {
  bool keep = false;
  try {
    keep = started && !stop_ && handler_(s->socket.fd);
  } catch (...) {
    keep = false;
  }
  std::lock_guard lock(mutex_);
  if (!started) ++stats_.rejected;
  if (!stop_ && keep && Arm(EPOLL_CTL_MOD, s->socket.fd, key, EPOLLIN | EPOLLONESHOT | EPOLLRDHUP)) {
    s->idle_since = SystemUtil::MonotonicMillis();
    s->busy = false;
  } else
    sessions_.erase(key);
  const bool full = stats_.active == stats_.limit;
  --stats_.active;
  if (full || (stop_ && !stats_.active)) available_.notify_all();
}

void Listener::Serve() noexcept {
  std::array<epoll_event, 16> batch{};
  while (!stop_) {
    uint32_t room = 1;
    if (runtime_ && blocking_.fd < 0) {
      std::unique_lock lock(mutex_);
      if (stats_.active == stats_.limit) {
        ++stats_.throttled;
        // Leave the next ONESHOT event in epoll. No backlog of copied
        // messages or scheduled tasks can build up behind this gate.
        available_.wait(lock, [this] { return stop_ || stats_.active < stats_.limit; });
        if (stop_) return;
      }
      // Only this reactor admits new tasks. Completions can only increase
      // room before the next poll. Consume ready events without a fill wait.
      room = std::min<uint32_t>(batch.size(), stats_.limit - stats_.active);
    }
    int n = Worker::Poll(poller_.fd, batch.data(), room, static_cast<int>(std::min<uint32_t>(options_.idle_ms, 100)));
    Sweep();
    for (int i = 0; i < n && !stop_; ++i) {
      try {
        if (auto key = batch[i].data.u64)
          Ready(key);
        else
          Accept();
      } catch (const std::bad_alloc&) {
        // A failed accept must not drop the rest of the ONESHOT events.
        std::lock_guard lock(mutex_);
        ++stats_.rejected;
      }
    }
  }
}
}  // namespace kytestore::blob::peer
