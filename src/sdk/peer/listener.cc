#include "sdk/peer/listener.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/epoll.h>
namespace kytestore::blob::peer {
bool Listener::Arm(int op, int fd, uint64_t key, uint32_t flags) {
  epoll_event ev{};
  ev.data.u64 = key;
  ev.events = flags;
  return epoll_ctl(poller_.fd, op, fd, &ev) == 0;
}
Status Listener::Start(const Options& options, Handler handler, BlobRuntime* runtime) {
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
  for (unsigned i = 0; i < options.workers; ++i) {
    auto& receiver = workers_.emplace_back();
    // Photon permits one waiter per fd per event loop. Several handlers
    // may share one IO worker, so register aliases of the same epoll queue.
    int fd = poller_.fd;
    if (runtime && i) {
      fd = receiver.alias.fd = fcntl(fd, F_DUPFD_CLOEXEC, 0);
      if (fd < 0) return {KYTESTORE_UNAVAILABLE, 0};
    }
    // Each receiver is an independent ingress loop. A peer opened on a
    // worker must not pin every receiver to its opening coroutine. Assign
    // lanes once here so requests stay on their accepting worker.
    if (auto s = receiver.worker.Start(
            runtime, [this, fd] { Serve(fd); }, i);
        s.code)
      return s;
  }
  return {};
}
void Listener::Interrupt() noexcept {
  std::lock_guard lock(mutex_);
  if (stop_.exchange(true)) return;
  if (socket_.fd >= 0) shutdown(socket_.fd, SHUT_RDWR);
  for (auto& [key, s] : sessions_) shutdown(s->socket.fd, SHUT_RDWR);
  sessions_.clear();  // Active handlers own their session until Ready returns.
}

void Listener::Stop() noexcept {
  Interrupt();
  for (auto& receiver : workers_) receiver.worker.Join();
  workers_.clear();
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
  if (stop_ || sessions_.size() >= options_.max_inbound || !next_) return;
  auto s = std::make_shared<Session>(incoming.fd);
  incoming.fd = -1;
  Socket::LowLatency(s->socket.fd);
  auto key = next_++;
  s->idle_since = SystemUtil::MonotonicMillis();
  if (Arm(EPOLL_CTL_ADD, s->socket.fd, key, EPOLLIN | EPOLLONESHOT | EPOLLRDHUP)) sessions_.emplace(key, std::move(s));
}
void Listener::Ready(uint64_t key) {
  std::shared_ptr<Session> s;
  {
    std::lock_guard lock(mutex_);
    auto it = sessions_.find(key);
    if (stop_ || it == sessions_.end() || it->second->busy) return;
    s = it->second;
    s->busy = true;
  }
  bool keep = false;
  try {
    keep = handler_(s->socket.fd);
  } catch (...) {
    keep = false;
  }
  std::lock_guard lock(mutex_);
  if (!stop_ && keep && Arm(EPOLL_CTL_MOD, s->socket.fd, key, EPOLLIN | EPOLLONESHOT | EPOLLRDHUP)) {
    s->idle_since = SystemUtil::MonotonicMillis();
    s->busy = false;
  } else
    sessions_.erase(key);
}
void Listener::Serve(int poller) noexcept {
  while (!stop_) {
    epoll_event event{};
    int n = Worker::Poll(poller, &event, 1, static_cast<int>(std::min<uint32_t>(options_.idle_ms, 100)));
    try {
      Sweep();
      if (n > 0 && !stop_) {
        if (event.data.u64)
          Ready(event.data.u64);
        else
          Accept();
      }
    } catch (const std::bad_alloc&) {
    }  // A rejected admission leaves the listening socket usable.
  }
}
}  // namespace kytestore::blob::peer
