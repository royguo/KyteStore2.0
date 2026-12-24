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

static void BlobQueries() {
  Console console({});
  Api api(console);
  const std::string path = "/api/v1/blobs/inspect?";
  const std::string id = "0000000000001cf30001000000000001";
  assert(Get(api, "/blobs").body.find("Blob inspector") != std::string::npos);
  for (const auto* file : {"/blobs.css", "/blobs.js", "/blob_view.mjs"}) assert(Get(api, file).status == 200);
  auto now = Clock::now();
  auto disk = Disk(now);
  assert(Get(api, path + "id=" + id).status == 503);
  assert(api.Handle({"POST", path + "id=" + id, {}, {}}).status == 405);
  console.Install(Directory(now, disk), true);
  for (auto bad : {"", "id=1", "name=a", "name=&namespace_id=1", "name=&name=x&namespace_id=1", "name=x&namespace_id=0",
                   "name=x&namespace_id=65536", "name=x&namespace_id=1&stamp=4.5", "name=x&namespace_id=1&offset=-1",
                   "id=00000000000000070001000000000001"})
    assert(Get(api, path + bad).status == 400);
  for (auto extra : {"&%69d=x", "&name=n", "&namespace_id=1", "&offset=18446744073709551616", "&stamp=.", "&x=1"})
    assert(Get(api, path + "id=" + id + extra).status == 400);
  assert(Get(api, path + "id=" + id).status == 503);

  Endpoint server;
  Target ms{"ms", {}, {}, "127.0.0.1:9501", {}, server.Address() + "/" + Id(5), now + 1min, now};
  auto install = [&] {
    auto cat = Directory(Clock::now(), disk);
    cat.Add(ms);
    console.Install(std::move(cat), true);
  };
  install();
  auto response = [&](int code, std::string body, int expected, const std::string& boot) {
    auto future = server.Reply(std::move(body), {}, code, Boot(boot));
    auto reply = Get(api, path + "id=" + id);
    future.get();
    assert(reply.status == expected);
  };
  response(404, "Unknown path", 503, Id(5));
  response(404, R"({"error":"not_found"})", 404, Id(5));
  response(503, R"({"error":"inconsistent_catalog"})", 502, Id(5));
  response(409, "", 409, Id(5));
  response(429, "", 429, Id(5));
  response(200, "broken", 502, Id(5));
  response(200, R"({"id":"1"})", 502, Id(5));
  response(200, "{}", 503, Id(6));
  const auto doc = json::serialize(
      json::object{{"cluster", "7411"},
                   {"id", id},
                   {"namespace_id", 1},
                   {"stamp", "2.18446744073709551615"},
                   {"groups", json::array{json::object{{"units", json::array{json::object{{"disk", disk.disk}}}}}}}});
  auto reply = server.Reply(
      doc, [](const auto& req) { assert(req.starts_with("GET /api/blob/v1/7411/23/-/1/612b26202f20 HTTP/")); }, 200,
      Boot(Id(5)));
  auto view = Get(api, path + "namespace_id=1&name=a%2B%26+%2F%20&offset=23");
  reply.get();
  assert(view.status == 200);
  auto body = json::parse(view.body);
  assert(body.at("id").as_string() == id && body.at("disks").at(disk.disk).at("node").as_string() == disk.node);
  assert(body.at("instance").as_string() == Id(5) && body.at("source").as_string() == ms.rpc);
  for (auto extra : {"&work_from=1.0", "&stamp=2.3&work_from=3", "&stamp=2.3&work_from=0.1",
                     "&stamp=2.3&work_from=9.0&slot=1&group=9&binding=4"})
    assert(Get(api, path + "id=" + id + extra).status == 400);
  reply = server.Reply(
      doc, [](const auto& req) { assert(req.find("/work/57.0 HTTP/") != req.npos); }, 200, Boot(Id(5)));
  assert(Get(api, path + "id=" + id + "&stamp=2.18446744073709551615&work_from=57.0").status == 200);
  reply.get();
  reply = server.Reply(doc, {}, 200, Boot(Id(5)));
  assert(Get(api, path + "id=" + id + "&stamp=1.2").status == 502);
  reply.get();
  const std::string check = path + "id=" + id + "&offset=23&stamp=2.4&group=9&binding=4&slot=0";
  for (auto suffix :
       {"&group=0", "&slot=0", "&binding=1", "&group=1&binding=4&slot=0", "&slot=64&group=1&binding=4&stamp=1.2"})
    assert(Get(api, path + "id=" + id + suffix).status == 400);
  const auto answer =
      json::serialize(json::object{{"cluster", "7411"},
                                   {"id", id},
                                   {"namespace_id", 1},
                                   {"stamp", "2.4"},
                                   {"probe", json::object{{"slot", 0}, {"group", "9"}, {"binding", "4"}}}});
  reply = server.Reply(
      answer,
      [&](const auto& req) { assert(req.starts_with("GET /api/blob/v1/7411/23/2.4/0/" + id + "/9/4/0 HTTP/")); }, 200,
      Boot(Id(5)));
  assert(Get(api, check).status == 200);
  reply.get();
  reply = server.Reply(answer, {}, 200, Boot(Id(5)));
  assert(Get(api, check.substr(0, check.size() - 1) + "1").status == 502);
  reply.get();
  // A stale reply cannot survive a change in boot identity while the RPC is running.
  reply = server.Reply(
      doc,
      [&](const auto&) {
        ms.route = server.Address() + "/" + Id(23);
        install();
      },
      200, Boot(Id(5)));
  assert(Get(api, path + "id=" + id).status == 409);
  reply.get();
}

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

static void NeoFSInspection() {
  Endpoint server;
  auto dir = (fs::temp_directory_path() / "neofs-inspect-XXXXXX").string();
  assert(mkdtemp(dir.data()));
  Config cfg;
  cfg.monitoring = true;
  Console console(cfg);
  Api api(console, dir);
  const auto base =
      "/api/v1/plugins/neofs/inspect?cluster=17&ns=2&filesystem=9007199254740993&nm=11&target=" + server.Address();
  const auto query = base + "&view=path&path=%2Fa%2Bb%20c";
  assert(Get(api, query).status == 503);
  SetPluginTargets(dir, {server.Address()}, false, Plugin::NeoFS);
  for (const auto& bad : {"&view=delete", "&view=path&path=relative", "&view=files", "&view=files&shard=65536",
                          "&view=files&shard=1&after=3", "&view=directory&inode=1&shard=1",
                          "&view=inode&shard=0&inode=65537", "&view=path&path=/x&nm=12", "&view=path&path=/x&extra=1"})
    assert(Get(api, base + bad).status == 400);
  const std::string hit = R"({"cluster":"17","ns":"2","filesystem":"9007199254740993","nm":"11","owner":"12",)"
                          R"("shard":"1","fence":"9","inode":"65537","directory":false})";
  auto resolved = server.Reply(hit, [](const auto& request) {
    assert(request.starts_with("GET /inspect/neofs/v1/17/2/9007199254740993/11/0/0/0/0/path/2f612b622063 HTTP/"));
    assert(request.find("private") == request.npos);
  });
  auto response = api.Handle({"GET", query, {{"cookie", "private"}, {"authorization", "private"}}, {}});
  assert(response.status == 200 && response.body == hit && response.Header("Cache-Control") == "no-store");
  resolved.get();
  auto wrong_owner = server.Reply(hit);
  assert(Get(api, base + "&view=inode&inode=65537&shard=1").status == 502);
  wrong_owner.get();
  for (int code : {404, 409, 429, 503}) {
    auto error = server.Reply(R"({"error":"not_found"})", {}, code);
    assert(Get(api, query).status == code);
    error.get();
  }
  auto disabled = server.Reply("", {}, 404);
  assert(Get(api, query).status == 503);
  disabled.get();
  SetPluginTargets(dir, {}, true, Plugin::NeoFS);
  assert(Get(api, query).status == 409);
  fs::remove_all(dir);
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
  assert(Get(plain, "/api/v1/plugins/neofs/inspect").status == 404);
  assert(Get(plain, "/api/v1/plugins/neofs/history").status == 404);
  assert(Get(plain, "/grafana/").status == 404);
  assert(plain.Handle({"POST", "/", {}, {}}).status == 405);
  cfg.monitoring = true;
  Console console(cfg);
  Api api(console);
  console.Install(Directory(Clock::now(), Disk(Clock::now())), true);
  const std::string history = "/api/v1/plugins/neofs/history?cluster=17&ns=2&filesystem=9007199254740993&window=";
  for (auto bad : {"", "1", "900&query=x", "604801", "300&ns=1", "0300"}) assert(Get(api, history + bad).status == 400);
  auto range = server.Reply(R"({"status":"success","data":{"resultType":"matrix","result":[]}})", [](auto& req) {
    assert(req.starts_with("GET /api/v1/query_range?start="));
    assert(req.find("&step=30&query=") != std::string::npos);
    assert(req.find(Escape("filesystem_id=\"9007199254740993\"")) != std::string::npos);
    assert(req.find("nm_gc_completed_bytes_total") != std::string::npos);
  });
  assert(Get(api, history + "3600").status == 200);
  range.get();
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
  BlobQueries();
  for (auto change : {"renew", "move", "expired", "restart", "withdraw"}) DuringProbe(change);
  NeoFSInspection();
  MonitoringApi();
}
}  // namespace kyte::admin::tests
