#include <curl/curl.h>
#include <sys/stat.h>

#include <csignal>
#include <iostream>

#include "assets.h"
#include "kytestore/config/registry.h"
#include "server.h"

namespace kyte::admin {
using std::runtime_error;
namespace cfg = kytestore::config;
static void Usage() {
  std::cout << R"(kytestore-admin configure [--interactive | --coordinator HOST:PORT[,HOST:PORT...] --pg URI]
    [--config PATH]
    [--start --state DIR]
    Use KYTE_ADMIN_PG or deploy.sh to keep the PostgreSQL URI out of the server command.
kytestore-admin serve [--config admin.json] [--state admin-data] [diagnostic switch]
kytestore-admin plugin-targets --plugin kitecache|neofs [--state DIR] IP:PORT ... | --clear
kytestore-admin version
)";
  Config c;
  cfg::Registry r;
  c.Register(r, true);
  std::cout << cfg::Report(cfg::Action::Help, r.Rows());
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
  cfg::Registry registry;
  c.Register(registry, configure);
  cfg::Values values;
  auto action = cfg::Action::Run;
  std::string path = "admin.json", state = "admin-data", seeds, plugin;
  bool interactive = argc == 2, start = false, clear = false;
  std::vector<std::string> addresses;
  for (int i = 2; i < argc; ++i) {
    std::string arg = argv[i];
    if (command == "serve") {
      std::vector<std::string_view> option{arg};
      if (!cfg::Actions(option, action)) throw runtime_error("multiple diagnostic switches");
      if (option.empty()) {
        if (action == cfg::Action::Help) {
          Usage();
          return;
        }
        continue;
      }
    }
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
    else if (configure && registry.Contains(key)) {
      if (!values.emplace(key, key == "monitoring" ? cfg::Format(flag()) : value()).second)
        throw runtime_error("duplicate option: " + key);
    } else if (configure && key == "interactive")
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
  if (start && values.count("pg"))
    throw runtime_error("use KYTE_ADMIN_PG or deploy.sh to keep credentials out of process arguments");
  if (action == cfg::Action::Generate) {
    std::cout << Config::Template();
    return;
  }
  if (!configure) {
    if (unsetenv("KYTE_ADMIN_PG") != 0) throw runtime_error("cannot clear deployment environment");
    auto loaded = Config::Load(path);
    if (action != cfg::Action::Run) {
      std::cout << (action == cfg::Action::Check ? "configuration valid\n" : cfg::Report(action, loaded.startup));
      return;
    }
    std::clog << cfg::Text(loaded.startup);
    Serve(loaded, state);
    return;
  }
  if (interactive) {
    registry.At("coordinator").Required(false);
    registry.At("pg").Required(false);
  }
  auto error = registry.Resolve({}, std::move(values));
  if (unsetenv("KYTE_ADMIN_PG") != 0) throw runtime_error("cannot clear deployment environment");
  if (!error.empty()) throw runtime_error(error);
  if (interactive) {
    for (const auto& seed : c.coordinators) {
      if (!seeds.empty()) seeds += ',';
      seeds += seed;
    }
    Interactive(c, seeds);
    cfg::Registry edited;
    c.Register(edited);
    if (!edited.Resolve({}, {{"coordinator", seeds}, {"pg", c.postgres}}).empty())
      throw runtime_error("invalid interactive configuration");
    // Reuse the original declarations for interactive values so the template's
    // defaults stay independent of values entered in the terminal.
    for (auto key : {"coordinator", "listen", "monitoring", "public-url", "pg"}) {
      registry.At(key).Source("interactive");
    }
    registry.At("coordinator").Required();
    registry.At("pg").Required();
  }
  c.Validate();
  if (start) {
    c.startup = registry.Rows();
    std::clog << cfg::Text(c.startup);
    Serve(c, state, path);
  } else {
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
