#include <cstdio>
#include <future>

#include "common/dashboard.h"
#include "coordinator/membership.h"
#include "protocol/control_socket.h"
#include "ut/common/loopback_socket.h"

namespace kytestore::tests::dashboard_instance {
using namespace kyte::dashboard;
static std::string Request(uint16_t port, std::string request) {
  auto socket = LoopbackSocket(port);
  request += " HTTP/1.1\r\nHost: localhost\r\n\r\n";
  assert(kyte::protocol::ControlSocket::Transfer(socket.value, request, true, kyte::v2::local::IoDeadline(2000000)));
  std::string response;
  std::array<char, 4096> buffer{};
  for (;;) {
    auto n = ::recv(socket.value, buffer.data(), buffer.size(), 0);
    if (n < 0 && errno == EINTR) continue;
    assert(n >= 0);
    if (!n) break;
    response.append(buffer.data(), static_cast<size_t>(n));
  }
  const auto length = response.find("Content-Length: ");
  const auto body = response.find("\r\n\r\n");
  assert(length != response.npos && body != response.npos);
  assert(std::stoul(response.substr(length + sizeof("Content-Length: ") - 1)) == response.size() - body - 4);
  return response;
}
static void QuotedLogBytes() {
  const auto quote = [](std::string_view s) { return ProcessDashboard::Quote(s); };
  assert(quote(std::string_view("\0\t\n\"\\", 5)) == R"("\u0000\u0009\u000a\"\\")");
  for (const std::string valid : {"\xc2\x80", "\xe0\xa0\x80", "\xed\x9f\xbf", "\xf0\x90\x80\x80", "\xf4\x8f\xbf\xbf"})
    assert(quote(valid) == '"' + valid + '"');
  for (const std::string bad : {"\x80", "\xc0\xae", "\xe0\x9f\x80", "\xed\xa0\x80", "\xf0\x8f\x80\x80",
                                "\xf4\x90\x80\x80", "\xf5\x81\x82\x83", "\xe2\x82"}) {
    std::string expected = "\"";
    for (size_t i = 0; i < bad.size(); ++i) expected += "\\ufffd";
    assert(quote(bad) == expected + '"');
  }
  assert(quote("\xe2X") == "\"\\ufffdX\"");
}
int Entry(int, char**) {
  QuotedLogBytes();
  ProcessDashboard dashboard;
  assert(dashboard.Start({}, "coordinator", {}).ok() && dashboard.Advertisement("127.0.0.1").empty());
  Options options;
  assert(options.Assign(Options::kAddress, "0.0.0.0") && options.Assign(Options::kPort, "0"));
  assert(!options.Assign(Options::kAddress, "127.0.0.256") && options.address == "0.0.0.0");
  assert(!options.Assign(Options::kPort, "65536") && options.port == 0);
  assert(!options.Assign("unknown", "1") && !options.Assign(Options::kLog, std::string("a\0b", 3)));
  std::unique_ptr<FILE, decltype(&std::fclose)> log(std::tmpfile(), std::fclose);
  assert(log && std::fputs("done\nbad:\xed\xa0\x80\n", log.get()) >= 0 && std::fflush(log.get()) == 0);
  assert(options.Assign(Options::kLog, "/proc/self/fd/" + std::to_string(fileno(log.get()))));
  assert(dashboard.Start(options, "chunkserver", {{"node", "quoted\"value", "file", false}}).ok());
  assert(dashboard.Advertisement("").empty() && dashboard.Advertisement("0.0.0.0").empty());
  const auto route = dashboard.Advertisement("127.0.0.1");
  assert(kyte::coordinator::MembershipPolicy::ValidDashboard(route));
  const auto port = static_cast<uint16_t>(std::stoul(route.substr(route.find(':') + 1)));
  const auto old_id = route.substr(route.find('/') + 1);
  const auto expect = [&](std::string path, int code, std::string_view id) {
    auto response = Request(port, std::move(path));
    assert(response.starts_with("HTTP/1.1 " + std::to_string(code) + " "));
    assert(response.find("X-Kyte-Dashboard-Instance: " + std::string(id) + "\r\n") != response.npos);
    return response.substr(response.find("\r\n\r\n") + 4);
  };
  assert(expect("GET /api/status", 200, old_id).find("\"sample_current\":false") != std::string::npos);
  expect("GET /metrics?instance=" + old_id, 503, old_id);
  dashboard.PublishMetrics(std::make_shared<const std::string>("old_metric 1\n# EOF\n"));
  assert(expect("GET /metrics", 200, old_id) == "old_metric 1\n# EOF\n");
  assert(expect("GET /metrics?instance=" + old_id, 200, old_id) == "old_metric 1\n# EOF\n");
  assert(expect("GET /metrics?instance=", 409, old_id).find("old_metric") == std::string::npos);
  expect("POST /metrics", 405, old_id);
  expect("GET /unknown", 404, old_id);
  expect("GET /api/logs?before=*", 400, old_id);
  auto logs = expect("GET /api/logs", 200, old_id);
  assert(logs.find(R"(done\u000abad:\ufffd\ufffd\ufffd)") != logs.npos);
  assert(logs.find(R"("before":"")") != logs.npos);
  auto changed = expect("GET /api/logs?before=f.0.0.123", 409, old_id);
  assert(changed.find("done") == changed.npos);
  assert(expect("GET /dashboard/", 200, old_id).find("html") != std::string::npos);
  assert(expect("GET /api/config", 200, old_id).find(R"(quoted\"value)") != std::string::npos);
  dashboard.Stop();
  assert(dashboard.Advertisement("127.0.0.1").empty());

  // Reuse the exact endpoint across a restart. A scraper carrying the former instance cannot see the new metrics.
  options.address = "127.0.0.1";
  options.port = port;
  assert(dashboard
             .Start(options, "coordinator", {},
                    [](Sample& s, std::string& phase, std::string& metrics) {
                      s.queues[0] = {"store", "pool", 2};
                      phase = "serving";
                      metrics = "new_metric 2\n# EOF\n";
                    })
             .ok());
  const auto next_route = dashboard.Advertisement("127.0.0.2");
  const auto next = next_route.substr(next_route.find('/') + 1);
  assert(next_route.starts_with("127.0.0.1:") && kyte::coordinator::MembershipPolicy::ValidDashboard(next_route) &&
         next != old_id);
  assert(expect("GET /metrics?instance=" + old_id, 409, next).find("new_metric") == std::string::npos);
  assert(expect("GET /metrics?instance=" + next, 200, next) == "new_metric 2\n# EOF\n");
  auto overview = expect("GET /api/status", 200, next);
  assert(overview.find("\"sample_current\":true") != overview.npos && overview.find("\"store\"") != overview.npos);
  expect("GET /api/blob/v1/example", 404, next);
  dashboard.Stop();

  // A slow management lookup must leave a worker for status and metrics.
  // Block the first callback deterministically, then exercise the same listener.
  std::promise<void> entered, release;
  auto ready = entered.get_future();
  auto barrier = release.get_future().share();
  auto inspect = [&](std::string_view target, std::string& body) {
    assert(target == "/api/blob/v1/example");
    entered.set_value();
    if (barrier.wait_for(std::chrono::seconds(10)) != std::future_status::ready) return 503;
    body = R"({"ok":true})";
    return 200;
  };
  assert(dashboard.Start(options, "metaserver", {}, {}, inspect).ok());
  auto ms = dashboard.Advertisement("127.0.0.1");
  ms.erase(0, ms.find('/') + 1);
  auto pending = std::async(std::launch::async, [&] { return expect("GET /api/blob/v1/example", 200, ms); });
  assert(ready.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
  expect("GET /api/blob/v1/example", 429, ms);
  expect("POST /api/blob/v1/example", 405, ms);
  expect("GET /api/status", 200, ms);
  release.set_value();
  assert(pending.get() == R"({"ok":true})");
  dashboard.Stop();
  return 0;
}
}  // namespace kytestore::tests::dashboard_instance
