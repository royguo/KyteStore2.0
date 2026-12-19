#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/read_until.hpp>
#include <boost/asio/write.hpp>

#include "assets.h"
#include "protocol/coordinator_rpc.h"
#include "test_support.h"

namespace kyte::admin::tests {
namespace asio = boost::asio;
using asio::ip::tcp;
class Endpoint {
 public:
  int Port() const { return acceptor_.local_endpoint().port(); }
  std::string Address() const { return Loopback(Port()); }
  tcp::socket Accept() { return acceptor_.accept(); }
  std::future<void> Reply(std::string body, std::function<void(const std::string&)> check = {}, int code = 200,
                          std::string extra = "") {
    return std::async(std::launch::async, [=, this] {
      auto socket = Accept();
      std::string request;
      asio::read_until(socket, asio::dynamic_buffer(request), "\r\n\r\n");
      if (check) check(request);
      std::string reply = "HTTP/1.1 " + std::to_string(code) +
                          " Response\r\nConnection: close\r\nContent-Length: " + std::to_string(body.size()) + "\r\n" +
                          extra + "\r\n" + body;
      boost::system::error_code ec;
      asio::write(socket, asio::buffer(reply), ec);
    });
  }

 private:
  asio::io_context io_;
  tcp::acceptor acceptor_{io_, {asio::ip::address_v4::loopback(), 0}};
};

static void Cursor(bool change_cluster) {
  using coordinator::CoordinatorWire;
  Endpoint server;
  auto serve = std::async(std::launch::async, [&] {
    for (unsigned step = 0; step < 4; ++step) {
      auto socket = server.Accept();
      CoordinatorWire::Frame frame;
      asio::read(socket, asio::buffer(frame));
      CoordinatorWire::Request req;
      assert(CoordinatorWire::Decode(frame, req).ok());
      assert(req.op == CoordinatorWire::Request::Inventory);
      assert(req.inventory.role == (step == 0 ? coordinator::kCoordinatorRole : step == 1 ? "ms" : "cs"));
      assert(req.cluster_id == (step ? 7 : 0) && req.inventory.limit == 128);
      if (step == 3) assert(req.inventory.after == Id(128));
      unsigned count = step == 2 ? 128 : step == 3 ? 1 : 0;
      CoordinatorWire::EncodeInventoryReply({}, step == 3 && change_cluster ? 8 : 7, count, frame);
      asio::write(socket, asio::buffer(frame));
      if (step == 3 && change_cluster) return;
      for (unsigned i = 0; i < count; ++i) {
        coordinator::InventoryEntry row{
            Id(7), Id(step == 3 ? 129 : i + 1), {"127.0.0.1", 0, 9900}, "", 2000000, 12, "active", true};
        CoordinatorWire::Encode(row, frame);
        asio::write(socket, asio::buffer(frame));
      }
    }
  });
  auto discover = [&] { return Catalog::Discover(server.Address(), "", false); };
  if (change_cluster)
    Reject(discover);
  else {
    auto cat = discover();
    assert(cat.targets.size() == 129 && cat.cluster == "7");
    assert(cat.targets.back().rpc.empty() && cat.targets.back().rdma == "127.0.0.1:9900");
  }
  serve.get();
}
static std::string Boot(const std::string& id) { return "X-Kyte-Dashboard-Instance: " + id + "\r\n"; }

static void Diagnostics() {
  Endpoint server;
  Console console({});
  Api api(console);
  auto local = Get(api, "/api/v1/config");
  assert(local.status == 200 && json::parse(local.body).at("version").as_int64() == 1);
  auto now = Clock::now();
  auto disk = Disk(now);
  disk.route = server.Address() + "/" + Id(3);
  auto path = "/api/v1/process/" + disk.Key();
  auto summary = "/api/v1/cluster?view=summary&process=cs%2F" + disk.disk;
  auto unavailable = [&](int code, std::string_view reason) {
    auto response = Get(api, summary);
    assert(response.status == 200 && response.body.find(reason) != response.body.npos);
    for (auto kind : {"/status", "/metrics", "/logs", "/config", "/config-details"}) {
      auto r = Get(api, path + kind);
      assert(r.status == code && r.body.find(reason) != r.body.npos);
    }
  };
  unavailable(503, "unconfirmed");
  console.Install(Directory(now, Disk(now, 9)), true);
  unavailable(404, "no longer registered");
  auto old = disk;
  old.expires = now;
  console.Install(Directory(now, old), true);
  unavailable(503, "lease expired");
  console.Install(Directory(now - 1s, old), true);
  unavailable(503, "awaiting lease");
  old.route.clear();
  old.expires = now + 10s;
  console.Install(Directory(now, old), true);
  unavailable(503, "disabled");
  console.Install(Directory(now, disk), true);
  assert(json::parse(Get(api, summary).body).at("process").at("instance").as_string() == Id(3));
  assert(Get(api, path + "/delete").status == 404);
  assert(Get(api, path + "/logs?before=cursor&instance=different").status == 409);
  assert(Get(api, path + "/logs?before=%2F").status == 400);
  assert(Get(api, path + "/logs?before=" + std::string(2049, 'a')).status == 400);
  assert(Get(api, path + "/status?before=x").status == 400);
  assert(Get(api, path + "/status%xx").status == 400);
  auto wrong = server.Reply("other log", {}, 200, Boot(Id(4)));
  auto result = Get(api, path + "/logs");
  assert(result.status == 502 && result.body.find("other log") == result.body.npos);
  wrong.get();
  auto right = server.Reply(
      "own log", [](auto& req) { assert(req.starts_with("GET /api/logs?before=cursor ")); }, 200, Boot(Id(3)));
  result = Get(api, path + "/logs?before=cursor&instance=" + Id(3));
  assert(result.status == 200 && result.body == "own log" && result.Header("X-Kyte-Dashboard-Instance") == Id(3));
  right.get();
  auto large = server.Reply(std::string((2 << 20) + 1, 'x'), {}, 200, Boot(Id(3)));
  assert(Get(api, path + "/metrics").status == 502);
  large.get();
  auto replacement = server.Reply(
      "previous process metrics",
      [&](auto&) {
        disk.route = server.Address() + "/" + Id(4);
        console.Install(Directory(Clock::now(), disk), true);
      },
      200, Boot(Id(3)));
  result = Get(api, path + "/metrics");
  assert(result.status == 409 && result.body.find("previous process") == result.body.npos);
  replacement.get();
}

static void DuringProbe(std::string_view change) {
  Endpoint server;
  Console console({});
  auto disk = Disk(Clock::now());
  disk.route = server.Address() + "/" + Id(3);
  console.Install(Directory(Clock::now(), disk), true);
  std::promise<void> started, release;
  auto reply = server.Reply(
      Body(disk),
      [&](auto&) {
        started.set_value();
        release.get_future().wait();
      },
      200, Boot(disk.Instance()));
  auto round = std::async(std::launch::async, [&] { console.SampleRound(); });
  assert(started.get_future().wait_for(2s) == std::future_status::ready);
  auto next = Clock::now();
  disk.expires = next + 1min;
  if (change == "restart") disk.route = server.Address() + "/" + Id(4);
  if (change == "move") disk.node = Id(5);
  if (change == "expired") disk.expires = next;
  if (change == "withdraw") console.Withdraw("lost Coordinator");
  console.Install(Directory(next, disk), true);
  assert(console.View()->Source().catalog->at == next);
  release.set_value();
  reply.get();
  round.get();
  assert(console.Read()->samples.size() == (change == "renew" ? 1 : 0));
  if (change == "renew") {
    auto failure = server.Reply("bad status", {}, 500, Boot(disk.Instance()));
    console.SampleRound();
    failure.get();
    assert(console.Read()->samples.empty());
  }
}

static void MonitoringApi() {
  Endpoint server;
  Config cfg;
  cfg.prom_port = cfg.graf_port = server.Port();
  Console bare(cfg);
  Api plain(bare);
  assert(Get(plain, "/plugins/kitecache").body.find("plugin-targets --plugin kitecache") != std::string::npos);
  assert(Get(plain, "/").Header("X-Frame-Options") == "DENY");
  assert(Get(plain, "/api/v1/plugins/kitecache").status == 404);
  assert(Get(plain, "/plugins/neofs").body.find("plugin-targets --plugin neofs") != std::string::npos);
  assert(Get(plain, "/api/v1/plugins/neofs").status == 404);
  assert(Get(plain, "/grafana/").status == 404);
  assert(plain.Handle({"POST", "/", {}, {}}).status == 405);
  cfg.monitoring = true;
  Console console(cfg);
  Api api(console);
  console.Install(Directory(Clock::now(), Disk(Clock::now())), true);
  for (std::string method : {"GET", "POST"}) {
    auto reply =
        server.Reply("grafana", [&](auto& req) { assert(req.starts_with(method + " /grafana/api/ds/query ")); });
    auto r = api.Handle({method, "/grafana/api/ds/query", {}, "data"});
    assert(r.status == 200 && r.body == "grafana" && r.Header("X-Frame-Options") == "SAMEORIGIN");
    assert(r.Header("Content-Security-Policy") == "frame-ancestors 'self'");
    reply.get();
  }
  const std::string sample = R"({"status":"success","data":{"resultType":"vector","result":[]}})";
  for (std::string plugin : {"kitecache", "neofs"})
    for (int code : {200, 307, 500}) {
      auto reply = server.Reply(
          sample,
          [&](auto& req) {
            auto expected = Escape(kAssets.at("monitoring/" + plugin + ".promql"));
            assert(req.starts_with("GET /api/v1/query?query=" + expected + " "));
            assert(req.find("private") == std::string::npos);
          },
          code, "Location: /blocked\r\n");
      auto r = api.Handle({"GET",
                           "/api/v1/plugins/" + plugin + "?query=ignored",
                           {{"cookie", "private"}, {"authorization", "private"}},
                           {}});
      assert(r.status == (code == 200 ? 200 : 502) && r.Header("Cache-Control") == "no-store");
      reply.get();
    }
  auto bad = server.Reply("not json");
  assert(Get(api, "/api/v1/plugins/kitecache").status == 502);
  bad.get();
  auto ok = server.Reply(sample);
  console.UpdatePerformance();
  ok.get();
  for (int i = 0; i < 3; ++i) assert(console.Summary({}).at("performance").is_object());
  auto failure = server.Reply(std::string(40000, 'x'));
  console.UpdatePerformance();
  failure.get();
  auto view = console.Summary({});
  assert(view.at("live") == true && view.at("performance_unavailable") == true && view.at("performance").is_null());
}
void TestNetwork() {
  Cursor(false);
  Cursor(true);
  Diagnostics();
  for (auto change : {"renew", "move", "expired", "restart", "withdraw"}) DuringProbe(change);
  MonitoringApi();
}
}  // namespace kyte::admin::tests
