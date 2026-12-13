#include "kytestore/kitecache/metrics_endpoint.h"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <string_view>

#include "kytestore/kitecache/kitecache.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static int ConnectMetrics(uint16_t port) {
  int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  assert(fd >= 0);
  const timeval timeout{5, 0};
  assert(!setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)));
  assert(!setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)));
  sockaddr_in server{};
  server.sin_family = AF_INET;
  server.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  server.sin_port = htons(port);
  assert(!connect(fd, reinterpret_cast<sockaddr*>(&server), sizeof(server)));
  return fd;
}

static void SendMetrics(int fd, std::string_view bytes) {
  while (!bytes.empty()) {
    const auto n = send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
    if (n < 0 && errno == EINTR) continue;
    assert(n > 0);
    bytes.remove_prefix(size_t(n));
  }
}

static void ExpectFailure(int fd, std::string_view status) {
  std::string reply;
  char bytes[512];
  for (;;) {
    const auto n = recv(fd, bytes, sizeof(bytes), 0);
    if (n < 0 && errno == EINTR) continue;
    assert(n >= 0);
    if (!n) break;
    reply.append(bytes, size_t(n));
    assert(reply.size() <= sizeof(bytes));
  }
  close(fd);
  assert(reply.starts_with(std::string("HTTP/1.1 ") + std::string(status)));
  assert(reply.ends_with("Content-Length: 0\r\nConnection: close\r\n\r\n"));
  assert(reply.find("secret") == reply.npos && reply.find("Location:") == reply.npos);
}

void MetricsEndpointTests() {
  KiteCache closed;  // An unavailable exporter must return an empty 503 and keep serving future requests.
  MetricsEndpoint server;
  assert(!server.Port());
  server.Stop();
  for (uint32_t ip : {0U, 0xc0000201U, 0xa9fe0001U, 0xac0fffffU, 0xac200000U, 0xc0a90000U, UINT32_MAX}) {
    assert(server.Start(closed, ip, 0).code == KYTESTORE_INVALID_ARGUMENT);
    assert(!server.Port());
  }
  assert(server.Start(closed, INADDR_LOOPBACK, 0).ok());
  const uint16_t port = server.Port();
  assert(port && server.Start(closed, INADDR_LOOPBACK, 0).code == KYTESTORE_ALREADY_EXISTS);
  MetricsEndpoint second;
  assert(second.Start(closed, INADDR_LOOPBACK, port).code == KYTESTORE_BUSY && !second.Port());

  const auto check = [port](std::string_view query, std::string_view status) {
    const auto fd = ConnectMetrics(port);
    SendMetrics(fd, query);
    ExpectFailure(fd, status);
  };
  check("GET /metrics?secret HTTP/1.1\r\nHost: test\r\n\r\n", "404");
  check("POST /metrics HTTP/1.1\r\nHost: secret\r\n\r\n", "405");
  check("GET /metrics HTTP/1.1\r\n\r\n", "400");
  check("GET /metrics HTTP/1.1\r\nHost: one\r\nhOSt: two\r\n\r\n", "400");
  check("GET /metrics HTTP/1.0\r\nTransfer-encoding: chunked\r\n\r\n", "400");
  check("GET /metrics HTTP/1.0\r\nContent-Length: 12\r\n\r\n", "400");
  check(std::string(4096, 'A'), "431");

  const auto reset = ConnectMetrics(port);
  const linger abortive{1, 0};
  assert(!setsockopt(reset, SOL_SOCKET, SO_LINGER, &abortive, sizeof(abortive)));
  SendMetrics(reset, "GET /metrics HTTP/1.0\r\n\r\n");
  close(reset);

  // A partial request must not block the next scrape. Its own deadline eventually closes the socket.
  const auto slow = ConnectMetrics(port);
  SendMetrics(slow, "GET /metrics HTTP/1.1\r\n");
  const auto fast = ConnectMetrics(port);
  SendMetrics(fast, "GET /metrics HTTP/1.1\r\nHost: secret\r\n");
  SendMetrics(fast, "Content-Length: 0\r\n\r\n");
  pollfd pending[]{{slow, POLLIN, 0}, {fast, POLLIN, 0}};
  assert(poll(pending, 2, 5000) > 0 && pending[1].revents);
  ExpectFailure(fast, "503");
  char byte;
  assert(recv(slow, &byte, 1, 0) == 0);
  close(slow);

  const auto incomplete = ConnectMetrics(port);
  SendMetrics(incomplete, "GET /");
  server.Stop();
  server.Stop();
  close(incomplete);
  assert(!server.Port());
  {
    MetricsEndpoint temporary;
    assert(temporary.Start(closed, INADDR_LOOPBACK, port).ok());
    check("GET /metrics HTTP/1.0\r\n\r\n", "503");
  }
  assert(server.Start(closed, INADDR_LOOPBACK, port).ok());
  check("GET /metrics HTTP/1.0\r\n\r\n", "503");
}
}  // namespace kytestore::kitecache::tests
