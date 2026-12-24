#pragma once
#include <boost/json.hpp>
#include <chrono>
#include <filesystem>
#include <string>
#include <vector>

#include "kytestore/config/snapshot.h"

namespace kytestore::config {
class Registry;
}
namespace kyte::admin {
namespace json = boost::json;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
using Path = std::filesystem::path;
using Millis = std::chrono::milliseconds;

struct Config {
  std::vector<std::string> coordinators;  // RPC addresses in failover order.
  std::string postgres;                   // Private admin database URI. Never include in logs.
  std::string listen = "127.0.0.1:9900";  // Console HTTP address.
  int refresh = 30;                       // Seconds per sample round and maximum discovery interval.
  int workers = 8;                        // Concurrent status probes per round.
  bool monitoring = false;                // Supervise the two packaged monitoring services.
  std::string public_url;                 // Optional browser-facing origin for dashboard links.
  int prom_port = 19090;                  // Prometheus loopback port.
  int graf_port = 13000;                  // Grafana loopback port.
  void Validate() const;
  void Register(kytestore::config::Registry&, bool configuring = false);
  kytestore::config::Snapshot startup{};  // Sanitized winning inputs and limits for the local console.
  static Config Load(const Path&);
  static std::string Template();
  void Save(const Path&) const;
  std::string LocalAddress() const;
  std::string Origin() const;
  Millis Interval() const { return std::chrono::seconds(refresh); }
  Millis Freshness() const { return std::max(Millis(15s), 3 * Interval()); }
};
inline constexpr size_t kMaxPluginTargets = 1024;
enum class Plugin { KiteCache, NeoFS };
inline Path PluginFile(const Path& state, Plugin plugin = Plugin::KiteCache) {
  return state / "plugin-targets" / (plugin == Plugin::NeoFS ? "neofs.json" : "kitecache.json");
}
inline std::string Loopback(int port) { return "127.0.0.1:" + std::to_string(port); }
std::pair<std::string, std::string> SplitAddress(std::string_view);
void AtomicFile(const Path&, std::string_view, bool replace = true);
std::string ManagementAddress(std::string_view endpoint);
void SetPluginTargets(const Path& state, const std::vector<std::string>& endpoints, bool clear,
                      Plugin plugin = Plugin::KiteCache);
std::string Trim(std::string_view);
std::string Lower(std::string);
}  // namespace kyte::admin
