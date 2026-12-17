#pragma once

#include <mutex>
#include <unordered_map>

#include "coordinator/membership.h"
#include "coordinator/topology/assignments.h"
#include "coordinator/topology/directory.h"
#include "coordinator/topology/route_cache.h"
#include "metastore/pool_stats.h"

namespace kyte::coordinator {
// The service owns the membership contract. Each adapter owns its physical schema.
class CoordinatorStore : public Membership {
 public:
  enum class SchemaAction { Check, Apply };
  virtual CoordinatorHeartbeatReply ManageDisk(const DiskPolicyRequest&) = 0;
  virtual Result Schema(SchemaAction) = 0;
  virtual Result PluginTopology(const topology::Request&, topology::Reply&) {
    return {Code::kUnsupported, "topology directory unavailable"};
  }
  void AttachRoutes(const topology::Request& request, topology::Reply& renewal) {
    routes_.Attach(*this, request, renewal);
  }
  virtual Result ResourceTopology(const resources::Request&, resources::Reply&) {
    return {Code::kUnsupported, "resource topology unavailable"};
  }
  virtual metastore::PoolStats PoolStats() const { return {}; }
  Result PublishMeta(const ControlServiceReport& report) { return PublishService("ms", report); }
  virtual Result PublishService(std::string_view role, const ControlServiceReport&) = 0;
  virtual Result Inventory(const InventoryPage&, std::vector<InventoryEntry>&) const = 0;
  virtual Result ListMeta(const ChunkServerEndpoint& after, uint64_t limit,
                          std::vector<ChunkServerEndpoint>&) const = 0;
  uint64_t cluster_id() const noexcept override { return cluster_id_; }

 protected:
  explicit CoordinatorStore(uint64_t cluster_id) : cluster_id_(cluster_id) {}
  const uint64_t cluster_id_;  // Immutable physical cluster served by this store.
  uint64_t Observe(const std::string& disk, uint64_t session, uint64_t renewals, uint64_t interval);

 private:
  static constexpr size_t kMaxObservations = 65536;
  struct Observation {
    uint64_t session;   // Registration session observed in the database.
    uint64_t renewals;  // Last renewal counter seen for this disk session in the database.
    uint64_t since;     // Local monotonic time in microseconds when that counter was first observed.
  };
  topology::RouteCache routes_;  // Shared across connections to this directory.
  std::mutex mutex_;
  std::unordered_map<std::string, Observation> observations_;
};
}  // namespace kyte::coordinator
