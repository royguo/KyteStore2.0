#include <curl/curl.h>
#include <sys/stat.h>

#include <charconv>
#include <csignal>
#include <iostream>

#include "assets.h"
#include "server.h"

namespace kyte::admin {
using std::runtime_error;
static void Usage() {
  std::cout << R"(kytestore-admin configure [--interactive | --coordinator HOST:PORT[,HOST:PORT...] --pg URI]
    [--config PATH] [--listen HOST:PORT] [--refresh SECONDS] [--workers COUNT]
    [--monitoring] [--public-url ORIGIN] [--prometheus-port PORT] [--grafana-port PORT]
    [--start --state DIR]
    Use KYTE_ADMIN_PG or deploy.sh to keep the PostgreSQL URI out of the server command.
kytestore-admin serve [--config admin.json] [--state admin-data]
kytestore-admin plugin-targets --plugin kitecache|neofs [--state DIR] IP:PORT ... | --clear
kytestore-admin version
)";
}
static std::string Ask(const std::string& prompt, const std::string& default_value) {
  std::cout << prompt << " [" << default_value << "]: " << std::flush;
  std::string s;
  if (!std::getline(std::cin, s)) throw runtime_error("incomplete configuration");
  s = Trim(s);
  return s.empty() ? default_value : s;
}
static void Interactive(Config& c, std::string& seeds) {
  seeds = Ask("Coordinator RPC seeds, comma-separated", seeds);
  if (c.postgres.empty()) c.postgres = Ask("PostgreSQL URI (postgres://user@host:5432/database)", "");
  c.listen = Ask("Console listen address", c.listen);
  auto mode = Lower(Ask("Start bundled historical monitoring (yes/no)", c.monitoring ? "yes" : "no"));
  if (mode == "yes" || mode == "y")
    c.monitoring = true;
  else if (mode == "no" || mode == "n")
    c.monitoring = false;
  else
    throw runtime_error("choose yes or no");
  if (c.monitoring)
    c.public_url = Ask("Browser-facing console origin for Grafana",
                       c.public_url.empty() && c.listen != c.LocalAddress() ? "" : c.Origin());
}
static int Number(const std::string& value) {
  int n;
  auto end = value.data() + value.size();
  auto parsed = std::from_chars(value.data(), end, n);
  if (parsed.ec != std::errc{} || parsed.ptr != end) throw runtime_error("expected numeric setting");
  return n;
}

static void Run(int argc, char** argv) {
  std::string command = argv[1];
  if (command == "version") {
    std::cout << kAssets.at("VERSION");
    return;
  }
  if (command == "help" || command == "--help" || command == "-h") {
    Usage();
    return;
  }
  bool configure = command == "configure", plugins = command == "plugin-targets";
  if (!configure && !plugins && command != "serve") throw runtime_error("unknown command");
  Config c;
  std::string path = "admin.json", state = "admin-data", seeds, plugin;
  bool interactive = argc == 2, start = false, clear = false;
  std::vector<std::string> addresses;
  for (int i = 2; i < argc; ++i) {
    std::string arg = argv[i];
    if (!arg.starts_with('-')) {
      if (!plugins) throw runtime_error("unexpected argument");
      addresses.push_back(arg);
      continue;
    }
    arg.erase(0, arg.starts_with("--") ? 2 : 1);
    auto sep = arg.find('=');
    auto key = arg.substr(0, sep);
    auto value = [&]() -> std::string {
      if (sep != arg.npos) return arg.substr(sep + 1);
      if (++i == argc) throw runtime_error("missing option value");
      return argv[i];
    };
    auto flag = [&] {
      if (sep == arg.npos || value() == "true" || value() == "1") return true;
      if (value() == "false" || value() == "0") return false;
      throw runtime_error("expected true or false");
    };
    if (key == "help" || key == "h") {
      Usage();
      return;
    }
    if (key == "state")
      state = value();
    else if (key == "config" && !plugins)
      path = value();
    else if (plugins && key == "plugin")
      plugin = value();
    else if (plugins && key == "clear")
      clear = flag();
    else if (configure && key == "coordinator")
      seeds = value();
    else if (configure && key == "pg")
      c.postgres = value();
    else if (configure && key == "listen")
      c.listen = value();
    else if (configure && key == "public-url")
      c.public_url = value();
    else if (configure && key == "monitoring")
      c.monitoring = flag();
    else if (configure && key == "refresh")
      c.refresh = Number(value());
    else if (configure && key == "workers")
      c.workers = Number(value());
    else if (configure && key == "prometheus-port")
      c.prom_port = Number(value());
    else if (configure && key == "grafana-port")
      c.graf_port = Number(value());
    else if (configure && key == "interactive")
      interactive = flag();
    else if (configure && key == "start")
      start = flag();
    else
      throw runtime_error("flag provided but not defined");
  }
  if (state.empty() || path.empty()) throw runtime_error("provide nonempty state and configuration paths");
  if (plugins) {
    if (plugin != "kitecache" && plugin != "neofs") throw runtime_error("provide --plugin kitecache or --plugin neofs");
    const auto selected = plugin == "neofs" ? Plugin::NeoFS : Plugin::KiteCache;
    SetPluginTargets(state, addresses, clear, selected);
    std::cout << "Saved " << addresses.size() << " " << plugin << " scrape targets in " << PluginFile(state, selected)
              << ". Prometheus watches this file.\n";
    return;
  }
  if (start && !c.postgres.empty())
    throw runtime_error("use KYTE_ADMIN_PG or deploy.sh to keep credentials out of process arguments");
  if (auto* pg = getenv("KYTE_ADMIN_PG"); pg && c.postgres.empty()) c.postgres = pg;
  if (unsetenv("KYTE_ADMIN_PG") != 0) throw runtime_error("cannot clear deployment environment");
  if (!configure) {
    Serve(Config::Load(path), state);
    return;
  }
  if (interactive) Interactive(c, seeds);
  for (size_t offset = 0;;) {
    auto comma = seeds.find(',', offset);
    c.coordinators.emplace_back(Trim(seeds.substr(offset, comma - offset)));
    if (comma == seeds.npos) break;
    offset = comma + 1;
  }
  c.Validate();
  if (start)
    Serve(c, state, path);
  else {
    c.Save(path);
    std::cout << "Configuration saved to " << path << ".\n";
  }
}
}  // namespace kyte::admin
int main(int argc, char** argv) {
  if (argc < 2) {
    kyte::admin::Usage();
    return 2;
  }
  umask(0077);
  std::signal(SIGPIPE, SIG_IGN);
  if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) return 1;
  int rc = 0;
  try {
    kyte::admin::Run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    rc = 1;
  }
  curl_global_cleanup();
  return rc;
}
