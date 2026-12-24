#include "../../common/metrics_listener.h"
#include "../../common/neofs_inspection.h"
#include "check.h"

namespace {
using namespace kytestore::plugin;
using namespace std::chrono_literals;
static int Get(uint16_t port, const std::string& path) {
  int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  CHECK(fd >= 0);
  sockaddr_in dest{};
  dest.sin_family = AF_INET;
  dest.sin_port = htons(port);
  dest.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  CHECK(connect(fd, reinterpret_cast<sockaddr*>(&dest), sizeof(dest)) == 0);
  const auto req = "GET " + path + " HTTP/1.1\r\nHost: test\r\n\r\n";
  for (size_t done = 0; done < req.size();) {
    auto n = send(fd, req.data() + done, req.size() - done, MSG_NOSIGNAL);
    CHECK(n > 0);
    done += n;
  }
  return fd;
}

static std::string Read(int fd) {
  std::string response;
  char bytes[256];
  for (;;) {
    pollfd event{fd, POLLIN, 0};
    CHECK(poll(&event, 1, 3000) > 0);
    auto n = recv(fd, bytes, sizeof(bytes), 0);
    CHECK(n >= 0);
    if (!n) break;
    response.append(bytes, n);
  }
  close(fd);
  return response;
}
}  // namespace

int main() {
  auto render = [](std::string& out) {
    out = "# EOF\n";
    return kytestore::Status{};
  };
  neofs::inspection::Query q;
  q.view = "path";
  q.cluster = q.filesystem = q.nm = q.ns = 1;
  q.path = "/";
  const auto target = q.Target();
  CHECK(Reply(render, "GET " + target + " HTTP/1.0\r\n\r\n").starts_with("HTTP/1.1 404"));
  std::promise<void> admitted;
  std::promise<std::string> response;
  const auto waiting = response.get_future().share();
  ManagementGet get = [&](std::string_view raw, Response& pending) {
    neofs::inspection::Query parsed;
    CHECK(neofs::inspection::Query::Parse(raw, parsed) && parsed.path == q.path);
    pending = waiting;
    admitted.set_value();
    return std::string{};
  };
  Response pending;
  CHECK(Reply(render, "GET " + target + " HTTP/1.0\r\nContent-Length: 1\r\n\r\n", get, &pending)
            .starts_with("HTTP/1.1 400"));
  CHECK(!pending.valid());

  // A maximum-length path waits for a simulated remote shard. The live
  // OpenMetrics scrape must complete before its promise is made ready.
  q.path.append(neofs::inspection::kPath - 1, 'x');
  MetricsListener listener;
  OK(listener.Start(render, INADDR_LOOPBACK, 0, get));
  auto start = admitted.get_future();
  const auto first = Get(listener.port, q.Target());
  CHECK(start.wait_for(3s) == std::future_status::ready);
  CHECK(Read(Get(listener.port, "/metrics")).ends_with("# EOF\n"));
  response.set_value(ErrorReply("409 Conflict"));
  CHECK(Read(first).starts_with("HTTP/1.1 409"));
}
