#pragma once

#include <arpa/inet.h>
#include <poll.h>
#include <strings.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "kytestore/cpp/status.h"

namespace kytestore::plugin {
using RenderMetrics = std::function<Status(std::string&)>;
// Optional read-only management requests run on the host runtime. A pending
// response never holds up /metrics or requires a second listener thread.
using Response = std::shared_future<std::string>;
using ManagementGet = std::function<std::string(std::string_view, Response&)>;
inline bool ManagementAddress(uint32_t ip) {
  return ip >> 24 == 127 || ip >> 24 == 10 || ip >> 20 == 0xac1 || ip >> 16 == 0xc0a8;
}

inline std::string ErrorReply(std::string_view status) {
  std::string result("HTTP/1.1 ");
  result += status;
  if (status.starts_with("405")) result += "\r\nAllow: GET";
  return result + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
}

// One bodyless request per connection. No path normalization, redirects or reflection of request bytes.
inline std::string Reply(const RenderMetrics& render, std::string_view request, const ManagementGet& get = {},
                         Response* pending = nullptr) {
  const auto bad = [] { return ErrorReply("400 Bad Request"); };
  const auto eol = request.find("\r\n");
  const auto line = request.substr(0, eol);
  if (!line.starts_with("GET ")) return ErrorReply("405 Method Not Allowed");
  if (eol == request.npos) return bad();
  const auto space = line.find(' ', 4);
  const auto target = line.substr(4, space - 4);
  if (target != "/metrics" && (!get || !pending)) return ErrorReply("404 Not Found");
  if (space == line.npos) return bad();
  const bool http11 = line.substr(space) == " HTTP/1.1";
  if (!http11 && line.substr(space) != " HTTP/1.0") return bad();
  request.remove_prefix(eol + 2);
  bool host = false, length = false;
  while (request != "\r\n") {
    const auto end = request.find("\r\n");
    if (!end || end == request.npos) return bad();
    const auto field = request.substr(0, end);
    const auto colon = field.find(':');
    if (!colon || colon == field.npos || field.substr(0, colon).find_first_of(" \t") != field.npos) return bad();
    for (unsigned char c : field)
      if ((c < 32 && c != '\t') || c == 127) return bad();
    auto value = field.substr(colon + 1);
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) value.remove_prefix(1);
    const auto is = [&](std::string_view name) {
      return name.size() == colon && !strncasecmp(field.data(), name.data(), colon);
    };
    if (is("Transfer-Encoding")) return bad();
    if (is("Host")) {
      if (host || value.empty()) return bad();
      host = true;
    }
    if (is("Content-Length")) {
      if (length || value != "0") return bad();
      length = true;
    }
    request.remove_prefix(end + 2);
  }
  if (http11 && !host) return bad();
  if (target != "/metrics") return get(target, *pending);
  std::string body;
  if (!render(body).ok()) return ErrorReply("503 Service Unavailable");
  return "HTTP/1.1 200 OK\r\nContent-Type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\n"
         "Connection: close\r\nCache-Control: no-store\r\nContent-Length: " +
         std::to_string(body.size()) + "\r\n\r\n" + body;
}

// One listener per opt-in endpoint. The caller keeps the renderer source alive
// until destruction has interrupted outstanding clients and joined the worker.
struct MetricsListener {
  using Clock = std::chrono::steady_clock;
  struct Client {
    int fd = -1;                   // Owned nonblocking connection, negative for a free slot.
    Clock::time_point deadline{};  // Absolute limit for both the request and the reply.
    Response pending;
    std::array<char, 12288> header;  // Only bytes below received are initialized for this request.
    size_t received = 0;             // Number of header bytes in this connection.
    std::string reply;               // Nonempty while sending the sole response.
    size_t sent = 0;                 // Bytes already accepted by the socket.
    ~Client() { Close(); }
    void Close() {
      if (fd >= 0) close(fd);
      fd = -1;
      received = sent = 0;
      reply.clear();
      pending = {};
    }
    static bool Retry() { return errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK; }
    bool Advance(const RenderMetrics& render, const ManagementGet& get) {
      if (pending.valid()) {
        if (pending.wait_for(std::chrono::seconds(0)) != std::future_status::ready) return true;
        reply = pending.get();
        pending = {};
      } else if (reply.empty()) {
        const auto limit = get ? header.size() : 4096;
        const auto n = recv(fd, header.data() + received, limit - received, 0);
        if (n <= 0) return n < 0 && Retry();
        received += size_t(n);
        const std::string_view request(header.data(), received);
        if (request.find("\r\n\r\n") != request.npos)
          reply = Reply(render, request, get, &pending);
        else if (received == limit)
          reply = ErrorReply("431 Request Header Fields Too Large");
        else
          return true;
      }
      if (pending.valid()) return true;
      const auto n = send(fd, reply.data() + sent, reply.size() - sent, MSG_NOSIGNAL);
      if (n <= 0) return n < 0 && Retry();
      sent += size_t(n);
      return sent < reply.size();
    }
  };

  int fd = -1;         // Listening socket, owned until the worker exits.
  int wake = -1;       // Stop notification polled alongside the listener and client sockets.
  uint16_t port = 0;   // Actual bound port in host byte order.
  std::thread worker;  // Exclusive owner of all accepted sockets and metrics scrapes.

  MetricsListener() = default;
  MetricsListener(const MetricsListener&) = delete;
  MetricsListener& operator=(const MetricsListener&) = delete;
  Status Start(RenderMetrics render, uint32_t ip, uint16_t bind_port, ManagementGet get = {});
  ~MetricsListener() {
    if (worker.joinable()) {
      const uint64_t stop = 1;
      while (write(wake, &stop, sizeof(stop)) < 0 && errno == EINTR) {
      }
      worker.join();
    }
    if (wake >= 0) close(wake);
    if (fd >= 0) close(fd);
  }

  void Run(const RenderMetrics& render, const ManagementGet& get) noexcept {
    // A slow receiver or a partial header consumes one bounded slot. It cannot hold up the other scrapes.
    std::array<Client, 8> clients;
    std::array<pollfd, clients.size() + 2> events{};
    events[0] = {wake, POLLIN, 0};
    for (;;) {
      Client* available = nullptr;
      int timeout = -1;
      auto now = Clock::now();
      for (size_t i = 0; i < clients.size(); ++i) {
        auto& c = clients[i];
        if (c.fd >= 0 && now >= c.deadline) c.Close();
        if (c.fd < 0)
          available = &c;
        else {
          const auto left = std::chrono::ceil<std::chrono::milliseconds>(c.deadline - now);
          timeout = timeout < 0 ? int(left.count()) : std::min(timeout, int(left.count()));
        }
        if (c.pending.valid()) timeout = std::min(5, timeout);
        events[i + 2] = {c.fd, short(c.pending.valid() ? 0 : c.reply.empty() ? POLLIN : POLLOUT), 0};
      }
      events[1] = {available ? fd : -1, POLLIN, 0};
      if (poll(events.data(), events.size(), timeout) < 0) {
        if (errno == EINTR) continue;
        return;
      }
      if (events[0].revents || (events[1].revents & (POLLHUP | POLLNVAL))) return;
      for (size_t i = 0; i < clients.size(); ++i) {
        if (!events[i + 2].revents && !clients[i].pending.valid()) continue;
        auto& c = clients[i];
        try {
          if (Clock::now() >= c.deadline || (events[i + 2].revents & (POLLERR | POLLHUP | POLLNVAL)) ||
              !c.Advance(render, get))
            c.Close();
        } catch (...) {
          c.Close();  // A scrape allocation failure must never terminate the host application.
        }
      }
      if (available && (events[1].revents & (POLLIN | POLLERR))) {
        sockaddr_in peer{};
        socklen_t size = sizeof(peer);
        const int incoming = accept4(fd, reinterpret_cast<sockaddr*>(&peer), &size, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (incoming < 0) {
          if (!Client::Retry()) std::this_thread::sleep_for(std::chrono::milliseconds(25));
        } else if (!ManagementAddress(ntohl(peer.sin_addr.s_addr))) {
          close(incoming);
        } else {
          available->fd = incoming;
          available->deadline = Clock::now() + std::chrono::seconds(2);
        }
      }
    }
  }
};

inline Status MetricsListener::Start(RenderMetrics render, uint32_t ip, uint16_t bind_port, ManagementGet get) try {
  if (fd >= 0 || wake >= 0) return {KYTESTORE_ALREADY_EXISTS, {}};
  if (!ManagementAddress(ip)) return {KYTESTORE_INVALID_ARGUMENT, {}};
  fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  wake = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  const int yes = 1;
  if (fd < 0 || wake < 0 || setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)))
    return {KYTESTORE_IO_ERROR, {}};
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(ip);
  address.sin_port = htons(bind_port);
  auto* addr = reinterpret_cast<sockaddr*>(&address);
  if (bind(fd, addr, sizeof(address))) return {errno == EADDRINUSE ? KYTESTORE_BUSY : KYTESTORE_IO_ERROR, {}};
  socklen_t size = sizeof(address);
  if (listen(fd, 16) || getsockname(fd, addr, &size)) return {KYTESTORE_IO_ERROR, {}};
  port = ntohs(address.sin_port);
  worker = std::thread([this, render = std::move(render), get = std::move(get)] { Run(render, get); });
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, {}};
} catch (...) {
  return {KYTESTORE_INTERNAL, {}};
}
}  // namespace kytestore::plugin
