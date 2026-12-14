#pragma once
#include <atomic>
#include <unordered_map>

#include "config.h"

namespace kyte::admin {
using Clock = std::chrono::system_clock;
using Time = Clock::time_point;
std::string Timestamp(Time);
std::string RoleName(std::string_view role);

struct Target {
  std::string role;      // Public role. Coordinator uses the short code only on disk and on the wire.
  std::string node;      // Persistent CS host identity across process restarts.
  std::string disk;      // Persistent CS disk identity, also the disk cursor.
  std::string rpc;       // Business TCP endpoint, absent on RDMA-only disks.
  std::string rdma;      // Optional RDMA address on the same advertised host.
  std::string route;     // Leased management IPv4:port/boot-id, empty when disabled.
  Time expires{};        // Local conservative deadline measured from the page request.
  Time seen{};           // Coordinator database time of the last accepted heartbeat.
  std::string policy;    // Administrative disk access policy.
  bool accepts = false;  // Readiness for new placement from the last heartbeat.
  std::string Key() const { return role + "/" + (role == "cs" ? disk : rpc); }
  const std::string& Endpoint() const { return rpc.empty() ? rdma : rpc; }
  std::string Address() const { return route.substr(0, route.find('/')); }
  std::string Instance() const { return route.empty() ? "" : route.substr(route.find('/') + 1); }
  bool SameOwner(const Target* current, Time now) const;
  json::object Json(bool persisted = false) const;
};

struct Catalog {
  std::string cluster;                            // Decimal string preserves the full uint64 range in browsers.
  Time at{};                                      // Completion time of the last complete discovery walk.
  std::vector<Target> targets;                    // Stable role and cursor order for this walk.
  std::unordered_map<std::string, size_t> index;  // Target row by public process key.
  void Add(Target);
  const Target* Find(const std::string& key) const;
  Millis Delay(Time now, Millis interval) const;
  json::object Json(json::array rows) const;
  std::string Serialize() const;
  static Catalog Restore(std::string_view snapshot, std::string_view cluster);
  static Catalog Discover(const std::string& seed, const std::string& scope, const std::atomic<bool>& stopping);
};
}  // namespace kyte::admin
