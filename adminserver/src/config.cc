#include "config.h"

#include <fcntl.h>
#include <libpq-fe.h>
#include <unistd.h>

#include <boost/asio/ip/address.hpp>
#include <fstream>
#include <set>

#include "common/system_util.h"
#include "kytestore/config/registry.h"

namespace kyte::admin {
namespace ip = boost::asio::ip;
using std::runtime_error;

std::string Trim(std::string_view s) {
  constexpr auto whitespace = " \n\t\r";
  auto start = s.find_first_not_of(whitespace);
  return start == s.npos ? "" : std::string(s.substr(start, s.find_last_not_of(whitespace) - start + 1));
}
std::string Lower(std::string s) {
  for (auto& c : s)
    if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
  return s;
}

static bool Wildcard(const std::string& host) {
  boost::system::error_code ec;
  auto addr = ip::make_address(host, ec);
  return !ec && addr.is_unspecified();
}
std::pair<std::string, std::string> SplitAddress(std::string_view value) {
  auto pos = value.rfind(':');
  uint64_t port;
  if (pos == value.npos || !kytestore::SystemUtil::ParseUnsigned(value.substr(pos + 1), port) || !port || port > 65535)
    throw runtime_error("expected host and port in 1-65535");
  std::string h(value.substr(0, pos));
  if (h.starts_with('[') && h.ends_with(']')) {
    h = h.substr(1, h.size() - 2);
    boost::system::error_code ec;
    ip::make_address_v6(h, ec);
    if (ec || h.find('%') != h.npos || h.find('\0') != h.npos) throw runtime_error("invalid IPv6 address");
  } else if (h.empty() ||
             h.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") != h.npos) {
    throw runtime_error("invalid host name");
  }
  return {h, std::to_string(port)};
}
void Config::Validate() const {
  if (coordinators.empty() || coordinators.size() > 32) throw runtime_error("provide 1-32 Coordinator RPC addresses");
  for (const auto& seed : coordinators) SplitAddress(seed);
  // PQconninfoParse also recognizes connection strings without a scheme. Only URIs
  // with an explicit database can be shared with the packaged Grafana service.
  auto first = postgres.find("://");
  auto slash = first == postgres.npos ? postgres.npos : postgres.find('/', first + 3);
  std::unique_ptr<PQconninfoOption, decltype(&PQconninfoFree)> options(PQconninfoParse(postgres.c_str(), nullptr),
                                                                       PQconninfoFree);
  if (!options || (!postgres.starts_with("postgres://") && !postgres.starts_with("postgresql://")) ||
      postgres.find('\0') != postgres.npos || slash == postgres.npos || slash + 1 == postgres.size() ||
      postgres.find_first_of("?#") <= slash + 1)
    throw runtime_error("provide a PostgreSQL URI with a database name");
  auto [host, port] = SplitAddress(listen);
  if (refresh < 1 || refresh > 3600 || workers < 1 || workers > 64)
    throw runtime_error("invalid refresh interval (1-3600s) or sample workers (1-64)");
  if (monitoring) {
    if (prom_port < 1 || graf_port < 1 || prom_port > 65535 || graf_port > 65535 || prom_port == graf_port ||
        std::stoi(port) == prom_port || std::stoi(port) == graf_port)
      throw runtime_error("console and monitoring need separate ports in 1-65535");
    if (Wildcard(host) && public_url.empty())
      throw runtime_error("set --public-url for monitoring on a wildcard address");
  }
  if (!public_url.empty()) {
    if (!public_url.starts_with("http://") && !public_url.starts_with("https://"))
      throw runtime_error("public URL must be an HTTP(S) origin");
    auto authority = public_url.substr(public_url.find("://") + 3);
    while (authority.ends_with('/')) authority.pop_back();
    if (authority.find(':') == authority.npos || authority.ends_with(']')) authority += ":80";
    if (Wildcard(SplitAddress(authority).first)) throw runtime_error("invalid public origin");
  }
}
std::string Config::LocalAddress() const {
  auto [host, port] = SplitAddress(listen);
  if (!Wildcard(host)) return listen;
  return host == "0.0.0.0" ? Loopback(std::stoi(port)) : "[::1]:" + port;
}
std::string Config::Origin() const {
  if (public_url.empty()) return "http://" + LocalAddress();
  return public_url.substr(0, public_url.find_last_not_of('/') + 1);
}

void Config::Register(kytestore::config::Registry& r, bool configuring) {
  r.Custom(
       "coordinator", "discovery", "Coordinator RPC seeds in failover order.",
       [this] {
         std::string text;
         for (auto& seed : coordinators) {
           if (!text.empty()) text += ',';
           text += seed;
         }
         return text;
       },
       [this](std::string_view seeds) -> std::string {
         coordinators.clear();
         while (true) {
           auto comma = seeds.find(',');
           coordinators.emplace_back(Trim(seeds.substr(0, comma)));
           if (comma == seeds.npos) break;
           seeds.remove_prefix(comma + 1);
         }
         return {};
       })
      .Alias("coordinators")
      .Type("endpoints")
      .Required();
  auto& pg =
      r.Bind("pg", postgres, "storage", "Private AdminServer database URI.").Alias("postgres").Sensitive().Required();
  if (configuring) pg.Env("KYTE_ADMIN_PG");
  r.Bind("listen", listen, "console", "Console HTTP address.");
  r.Bind("refresh", refresh, "console", "Maximum interval between discovery rounds.")
      .Alias("refresh_seconds")
      .Unit("s")
      .Range(1, 3600);
  r.Bind("workers", workers, "console", "Parallel process probes per sample round.")
      .Alias("sample_workers")
      .Range(1, 64);
  r.Bind("monitoring", monitoring, "monitoring", "Run the packaged monitoring services.");
  r.Bind("public-url", public_url, "monitoring", "Browser-facing HTTP origin.").Alias("public_url");
  r.Bind("prometheus-port", prom_port, "monitoring", "Loopback Prometheus port.").Alias("prometheus_port");
  r.Bind("grafana-port", graf_port, "monitoring", "Loopback Grafana port.").Alias("grafana_port");
}

// The private on-disk document retains its native JSON types and field names.
// Build the public template strictly from declarations on a fresh instance.
std::string Config::Template() {
  Config c;
  kytestore::config::Registry r;
  c.Register(r);
  json::object out;
  for (const auto& row : r.Rows()) {
    const auto& key = row.alias.empty() ? row.name : row.alias;
    if (row.type == "endpoints")
      out[key] = json::array{};
    else if (row.type == "integer" || row.type == "bool")
      out[key] = json::parse(row.fallback);
    else
      out[key] = row.required || row.sensitive ? "" : row.fallback;
  }
  return json::serialize(out) + "\n";
}
Config Config::Load(const Path& path) {
  std::ifstream file(path);
  if (!file) throw runtime_error("cannot open admin configuration");
  Config c;
  kytestore::config::Registry r;
  c.Register(r);
  try {
    auto doc = json::parse(file);
    kytestore::config::Values values;
    for (const auto& row : r.Rows()) {
      auto key = row.alias.empty() ? row.name : row.alias;
      auto* value = doc.as_object().if_contains(key);
      if (!value) continue;
      auto& text = values[row.name];
      if (row.type == "endpoints") {
        auto addresses = json::value_to<std::vector<std::string>>(*value);
        for (const auto& address : addresses) {
          if (address.empty() || address.find(',') != address.npos) throw runtime_error("invalid endpoint");
          if (!text.empty()) text += ',';
          text += address;
        }
      } else if (row.type == "integer")
        text = std::to_string(value->to_number<int>());
      else if (row.type == "bool")
        text = kytestore::config::Format(value->as_bool());
      else
        text = value->as_string();
    }
    if (values.size() != doc.as_object().size() || !r.Resolve(std::move(values)).empty())
      throw runtime_error("invalid setting");
  } catch (const std::exception&) {
    throw runtime_error("invalid admin configuration or unknown field");
  }
  c.Validate();
  c.startup = r.Rows();
  return c;
}
void Config::Save(const Path& path) const {
  Validate();
  json::object doc{{"coordinators", json::value_from(coordinators)},
                   {"listen", listen},
                   {"postgres", postgres},
                   {"refresh_seconds", refresh},
                   {"sample_workers", workers},
                   {"monitoring", monitoring},
                   {"prometheus_port", prom_port},
                   {"grafana_port", graf_port}};
  if (!public_url.empty()) doc["public_url"] = public_url;
  AtomicFile(path, json::serialize(doc) + "\n");
}

void AtomicFile(const Path& path, std::string_view data, bool replace) {
  auto dir = path.parent_path();
  if (!dir.empty()) fs::create_directories(dir);
  auto tmp = (dir / ".kyte-admin-XXXXXX").string();
  int fd = mkostemp(tmp.data(), O_CLOEXEC);
  if (fd < 0) throw runtime_error("cannot create private configuration");
  while (!data.empty()) {
    ssize_t n = write(fd, data.data(), data.size());
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) break;
    data.remove_prefix(n);
  }
  bool ok = close(fd) == 0 && data.empty();
  // First boot must never replace a concurrent operator update with an empty list.
  if (ok)
    ok = replace ? rename(tmp.c_str(), path.c_str()) == 0 : (link(tmp.c_str(), path.c_str()) == 0 || errno == EEXIST);
  if (!replace || !ok) unlink(tmp.c_str());
  if (!ok) throw runtime_error("cannot publish private configuration");
}

static std::string ManagementAddress(std::string_view endpoint) {
  auto [host, port] = SplitAddress(endpoint);
  boost::system::error_code ec;
  auto addr = ip::make_address(host, ec);
  if (ec) throw runtime_error("expected a management IP");
  if (addr.is_v6() && addr.to_v6().is_v4_mapped()) addr = ip::make_address_v4(ip::v4_mapped, addr.to_v6());
  bool allowed = addr.is_loopback();
  if (addr.is_v4()) {
    auto b = addr.to_v4().to_bytes();
    allowed |= b[0] == 10 || (b[0] == 172 && b[1] >= 16 && b[1] <= 31) || (b[0] == 192 && b[1] == 168);
  } else
    allowed |= (addr.to_v6().to_bytes()[0] & 0xfe) == 0xfc;
  if (!allowed) throw runtime_error("expected a private or loopback management IP");
  return (addr.is_v6() ? "[" + addr.to_string() + "]" : addr.to_string()) + ":" + port;
}
void SetPluginTargets(const Path& state, const std::vector<std::string>& endpoints, bool clear, Plugin plugin) {
  if (state.empty() || clear != endpoints.empty() || endpoints.size() > kMaxPluginTargets)
    throw runtime_error("provide 1-1024 management addresses or --clear");
  std::set<std::string> seen;
  json::array targets, groups;
  for (const auto& raw : endpoints) {
    auto dest = ManagementAddress(raw);
    if (!seen.insert(dest).second) throw runtime_error("duplicate plugin scrape target");
    targets.emplace_back(dest);
  }
  if (!clear) groups.emplace_back(json::object{{"targets", std::move(targets)}});
  AtomicFile(PluginFile(state, plugin), json::serialize(groups) + "\n");
}
}  // namespace kyte::admin
