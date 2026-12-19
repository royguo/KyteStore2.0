#include "monitoring.h"

#include <sys/prctl.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <boost/asio/ip/tcp.hpp>
#include <iostream>

#include "assets.h"

namespace kyte::admin {
using std::runtime_error;
// Substitute each placeholder exactly once. Do not interpret a password or
// state directory containing another placeholder as part of the template.
static std::string Render(std::string_view file, const std::map<std::string, std::string>& settings) {
  auto input = kAssets.at(file);
  std::string out;
  while (!input.empty()) {
    auto start = input.find('@');
    out += input.substr(0, start);
    if (start == input.npos) break;
    input.remove_prefix(start + 1);
    auto end = input.find('@');
    if (end == input.npos) throw runtime_error("invalid monitoring template");
    out += settings.at(std::string(input.substr(0, end)));
    input.remove_prefix(end + 1);
  }
  return out;
}
void CheckMonitoring(const Config& cfg, const Path& home, const Path& state) {
  using boost::asio::ip::tcp;
  auto prom = home / "monitoring/prometheus/prometheus";
  auto graf_home = home / "monitoring/grafana";
  auto graf = graf_home / "bin/grafana";
  for (auto& path : {prom, graf}) {
    if (!fs::is_regular_file(path) || access(path.c_str(), X_OK) != 0)
      throw runtime_error("monitoring binaries missing, install the --with-monitoring package");
  }
  for (int port : {cfg.prom_port, cfg.graf_port}) {
    boost::asio::io_context io;
    tcp::acceptor probe(io);
    probe.open(tcp::v4());
    // A recently stopped child can leave connections in TIME_WAIT. Probe
    // with the same reuse setting as the child, including the listen step.
    probe.set_option(tcp::acceptor::reuse_address(true));
    boost::system::error_code ec;
    probe.bind({boost::asio::ip::address_v4::loopback(), static_cast<unsigned short>(port)}, ec);
    if (!ec) probe.listen(1, ec);
    if (ec) throw runtime_error("monitoring port " + std::to_string(port) + " is unavailable");
  }
  for (auto& text : {cfg.postgres, state.string(), cfg.Origin()})
    if (text.find_first_of("\r\n") != text.npos || text.find("\"\"\"") != text.npos)
      throw runtime_error("invalid monitoring setting");
}
std::vector<Child> PrepareMonitoring(const Config& cfg, const Path& home, const Path& state) {
  auto prom = home / "monitoring/prometheus/prometheus";
  auto graf_home = home / "monitoring/grafana";
  auto graf = graf_home / "bin/grafana";
  for (auto sub : {"prometheus", "grafana", "plugins", "plugin-targets", "dashboard-files", "provisioning/plugins",
                   "provisioning/alerting"})
    fs::create_directories(state / sub);
  auto provision = state / "provisioning";
  auto panels = state / "dashboard-files";
  json::object source{{"name", "KyteStore Prometheus"},
                      {"type", "prometheus"},
                      {"access", "proxy"},
                      {"uid", "kytestore-prometheus"},
                      {"url", "http://" + Loopback(cfg.prom_port)},
                      {"isDefault", true},
                      {"editable", false}};
  json::object provider{{"name", "KyteStore"},
                        {"type", "file"},
                        {"allowUiUpdates", false},
                        {"options", json::object{{"path", panels.string()}}}};
  AtomicFile(provision / "datasources/kytestore.yaml",
             json::serialize(json::object{{"apiVersion", 1}, {"datasources", json::array{source}}}));
  AtomicFile(provision / "dashboards/kytestore.yaml",
             json::serialize(json::object{{"apiVersion", 1}, {"providers", json::array{provider}}}));
  for (auto& [file, text] : kAssets) {
    if (!file.starts_with("monitoring/") || !file.ends_with(".json")) continue;
    std::string panel(text);
    constexpr std::string_view marker = "${KYTE_ADMIN_ORIGIN}";
    auto origin = cfg.Origin();
    size_t pos = 0;
    while ((pos = panel.find(marker, pos)) != panel.npos) {
      panel.replace(pos, marker.size(), origin);
      pos += origin.size();
    }
    AtomicFile(panels / Path(file).filename(), panel);
  }
  for (auto plugin : {Plugin::KiteCache, Plugin::NeoFS}) AtomicFile(PluginFile(state, plugin), "[]\n", false);
  auto prom_cfg = state / "prometheus.yml";
  auto graf_cfg = state / "grafana.ini";
  auto quote = [](const std::string& v) { return json::serialize(json::value(v)); };
  AtomicFile(prom_cfg, Render("monitoring/prometheus.yml.in",
                              {{"DISCOVERY", quote("http://" + cfg.LocalAddress() + "/api/v1/prometheus/targets")},
                               {"LIMIT", std::to_string(kMaxPluginTargets)},
                               {"TARGETS", quote(PluginFile(state).string())},
                               {"NEOFS_TARGETS", quote(PluginFile(state, Plugin::NeoFS).string())},
                               {"ADMIN", quote(cfg.LocalAddress())}}));
  AtomicFile(graf_cfg, Render("monitoring/grafana.ini.in", {{"PORT", std::to_string(cfg.graf_port)},
                                                            {"ROOT", cfg.Origin()},
                                                            {"URI", cfg.postgres},
                                                            {"DATA", (state / "grafana").string()},
                                                            {"LOGS", state.string()},
                                                            {"PLUGINS", (state / "plugins").string()},
                                                            {"PROVISIONING", provision.string()}}));
  return {{"Prometheus",
           prom,
           {"--config.file=" + prom_cfg.string(), "--web.listen-address=" + Loopback(cfg.prom_port),
            "--storage.tsdb.path=" + (state / "prometheus").string(), "--storage.tsdb.retention.time=7d",
            "--storage.tsdb.retention.size=5GB", "--log.level=warn"}},
          {"Grafana", graf, {"server", "--homepath", graf_home.string(), "--config", graf_cfg.string()}}};
}
void Supervisor::Start(std::vector<Child> plan) {
  for (auto& child : plan) threads_.emplace_back([this, child = std::move(child)] { Run(child); });
}
Supervisor::~Supervisor() {
  stopping_ = true;
  for (auto& thread : threads_) thread.join();
}
void Supervisor::Run(const Child& child) {
  using Steady = std::chrono::steady_clock;
  std::vector<char*> args{const_cast<char*>(child.binary.c_str())};
  for (auto& arg : child.args) args.push_back(const_cast<char*>(arg.c_str()));
  args.push_back(nullptr);
  auto* argv = args.data();
  auto parent = getpid();
  const auto fd_limit = sysconf(_SC_OPEN_MAX);
  auto delay = 1s;
  while (!stopping_) {
    auto started = Steady::now();
    pid_t pid = fork();
    if (pid == 0) {
      // Only async-signal-safe operations until exec. Close the parent-death
      // race before handing off to a process that can bind the loopback port.
      signal(SIGTERM, SIG_DFL);
      if (prctl(PR_SET_PDEATHSIG, SIGTERM) < 0 || getppid() != parent) _exit(127);
        // A restart can race with any accepted socket. A child must not retain
        // a console listener, a diagnostic connection or a PostgreSQL session.
#ifdef SYS_close_range
      if (syscall(SYS_close_range, 3U, ~0U, 0U) != 0)
#endif
        for (int fd = 3; fd < fd_limit; ++fd) close(fd);
      execv(argv[0], argv);
      _exit(127);
    }
    int status = 0;
    if (pid > 0) {
      auto deadline = Steady::time_point::max();
      for (;;) {
        auto rc = waitpid(pid, &status, WNOHANG);
        if (rc == pid || (rc < 0 && errno != EINTR)) break;
        if (stopping_ && deadline == Steady::time_point::max()) {
          kill(pid, SIGTERM);
          deadline = Steady::now() + 6s;
        }
        if (Steady::now() >= deadline) kill(pid, SIGKILL);
        std::this_thread::sleep_for(100ms);
      }
    }
    if (stopping_) break;
    if (Steady::now() - started > 1min) delay = 1s;
    std::cerr << child.name << " exited (" << status << "), retry in " << delay.count() << "s\n";
    auto next = Steady::now() + delay;
    while (!stopping_ && Steady::now() < next) std::this_thread::sleep_for(100ms);
    delay = std::min(30s, 2 * delay);
  }
}
}  // namespace kyte::admin
