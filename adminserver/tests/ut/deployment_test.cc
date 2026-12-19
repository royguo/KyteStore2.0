#include <sys/stat.h>

#include <boost/asio/ip/tcp.hpp>
#include <fstream>

#include "monitoring.h"
#include "test_support.h"

namespace kyte::admin::tests {
static std::string Read(const Path& path) {
  std::ifstream input(path);
  assert(input);
  return std::string(std::istreambuf_iterator<char>(input), {});
}
static void Settings(const Path& dir) {
  Config c;
  c.postgres = "postgres://test@localhost/admin";
  c.coordinators = {"127.0.0.1:9700", "backup:9700"};
  c.listen = "0.0.0.0:9900";
  auto path = dir / "admin.json";
  c.Save(path);
  const auto loaded = Config::Load(path);
  assert(loaded.coordinators == c.coordinators);
  const auto report = kytestore::config::Json(loaded.startup);
  assert(report.find(c.postgres) == report.npos && report.find("configured (redacted)") != report.npos);
  assert(report.find(R"("name":"workers")") != report.npos);
  assert(Config::Template().find(c.postgres) == std::string::npos);
  assert(fs::status(path).permissions() == (fs::perms::owner_read | fs::perms::owner_write));
  c.monitoring = true;
  Reject([&] { c.Save(path); });
  assert(!Config::Load(path).monitoring);
  for (auto origin :
       {"ftp://app", "https://@test", "http://0.0.0.0", "http://user:pw@site", "https://a/b", "http://a?"}) {
    c.public_url = origin;
    Reject([&] { c.Validate(); });
  }
  c.public_url = "https://console.example/";
  assert(c.Origin() == "https://console.example" && c.LocalAddress() == "127.0.0.1:9900");
  c.Save(path);
  c.prom_port = 9900;
  Reject([&] { c.Save(path); });
  c = Config::Load(path);
  c.workers = 65;
  Reject([&] { c.Validate(); });
  c.workers = 1;
  c.refresh = 0;
  Reject([&] { c.Validate(); });
  c.refresh = 30;
  c.postgres = "postgresql://host/";
  Reject([&] { c.Validate(); });
  AtomicFile(path, R"({"unknown":1})");
  Reject([&] { Config::Load(path); });
}
static void PluginTargets(const Path& dir) {
  auto path = PluginFile(dir);
  SetPluginTargets(dir, {"127.0.0.1:9108", "[fd00::1]:9108", "10.0.0.4:9108"}, false);
  auto saved = Read(path);
  assert(json::parse(saved).at(0).at("targets").as_array().size() == 3);
  assert(fs::status(path).permissions() == (fs::perms::owner_read | fs::perms::owner_write));
  Reject([&] { SetPluginTargets(dir, {"127.0.0.1:9108", "[::ffff:127.0.0.1]:9108"}, false); });
  Reject([&] { SetPluginTargets(dir, {}, false); });
  Reject([&] { SetPluginTargets(dir, {"127.0.0.1:9108"}, true); });
  for (auto bad : {"https://10.1.2.3:9108", "secret@127.0.0.1:9108", "10.1.2.3:9108/metrics", "[::]:9108",
                   "127.0.0.1:0", "169.254.169.254:80", "203.0.113.8:9108", "[fd00::1%eth0]:8080",
                   "[::ffff:127.0.0.1%eth0]:9108", "10.1.2.3:9108\nmore"}) {
    Reject([&] { SetPluginTargets(dir, {bad}, false); });
  }
  AtomicFile(path, "[]\n", false);
  assert(Read(path) == saved);
  std::vector<std::string> all;
  for (size_t i = 1; i <= kMaxPluginTargets; ++i) all.push_back(Loopback(i));
  SetPluginTargets(dir, all, false);
  all.push_back(Loopback(2000));
  Reject([&] { SetPluginTargets(dir, all, false); });
  SetPluginTargets(dir, {}, true);
  assert(Read(path) == "[]\n");
}
static void Provisioning(const Path& dir) {
  using boost::asio::ip::tcp;
  Config c;
  c.public_url = "https://console.example";
  c.postgres = "postgres://test:pass@host/db";
  auto state = dir / "state";
  Reject([&] { CheckMonitoring(c, dir, state); });
  for (auto name : {"monitoring/prometheus/prometheus", "monitoring/grafana/bin/grafana"}) {
    AtomicFile(dir / name, "");
    fs::permissions(dir / name, fs::perms::owner_exec, fs::perm_options::add);
  }
  boost::asio::io_context io;
  tcp::endpoint loop{boost::asio::ip::address_v4::loopback(), 0};
  tcp::acceptor live(io, loop), grafana(io, loop);
  c.prom_port = live.local_endpoint().port();
  c.graf_port = grafana.local_endpoint().port();
  grafana.close();
  Reject([&] { CheckMonitoring(c, dir, state); });
  // Close the accepted side first to leave a server-side TIME_WAIT socket.
  // A restart must succeed on that port while an active listener must fail.
  tcp::socket client(io);
  client.connect(live.local_endpoint());
  auto server = live.accept();
  server.close();
  live.close();
  char b;
  boost::system::error_code ec;
  client.read_some(boost::asio::buffer(&b, 1), ec);
  assert(ec == boost::asio::error::eof);
  client.close();
  CheckMonitoring(c, dir, state);
  assert(PrepareMonitoring(c, dir, state).size() == 2);
  assert(Read(PluginFile(state)) == "[]\n");
  assert(Read(PluginFile(state, Plugin::NeoFS)) == "[]\n");
  SetPluginTargets(state, {"10.1.1.1:9000"}, false);
  SetPluginTargets(state, {"10.1.1.1:9109"}, false, Plugin::NeoFS);
  PrepareMonitoring(c, dir, state);
  assert(Read(PluginFile(state)).find("10.1.1.1:9000") != std::string::npos);
  assert(Read(PluginFile(state, Plugin::NeoFS)).find("10.1.1.1:9109") != std::string::npos);
  SetPluginTargets(state, {}, true, Plugin::NeoFS);
  assert(Read(PluginFile(state, Plugin::NeoFS)) == "[]\n" && Read(PluginFile(state)) != "[]\n");
  auto ini = Read(state / "grafana.ini");
  assert(ini.find("https://console.example/grafana/") != ini.npos && ini.find(c.postgres) != ini.npos);
  auto prom = Read(state / "prometheus.yml");
  for (auto token : {"job_name: kytestore-plugin", "follow_redirects: false", "honor_timestamps: false",
                     "file_sd_configs:", "regex: kytestore_kitecache_.+", "regex: kytestore_neofs_.+", "neofs.json",
                     "target_limit: 1024"})
    assert(prom.find(token) != prom.npos);
  for (std::string name : {"cluster", "disks", "health", "control", "kitecache", "neofs"}) {
    auto panel = Read(state / "dashboard-files" / (name + ".json"));
    assert(panel.find("https://console.example/") != panel.npos);
    assert(json::parse(panel).at("uid").as_string() == "kytestore-" + name);
  }
  for (auto name : {"alerting", "plugins", "dashboards", "datasources"})
    assert(fs::is_directory(state / "provisioning" / name));
  Reject([&] { CheckMonitoring(c, dir, dir / "illegal\npath"); });
}
void TestDeployment() {
  auto tmp = (fs::temp_directory_path() / "admin-ut-XXXXXX").string();
  assert(mkdtemp(tmp.data()));
  Settings(tmp);
  PluginTargets(tmp);
  Provisioning(tmp);
  fs::remove_all(tmp);
}
}  // namespace kyte::admin::tests
