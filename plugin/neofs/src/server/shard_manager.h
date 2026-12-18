#pragma once

#include <shared_mutex>

#include "server/node_options.h"
#include "server/service.h"
#include "shard_routes.h"
#include "storage/blob.h"

namespace neofs {
// The main thread changes placement. Peer workers take a reference to just
// their shard. Quiescing a departing shard never holds the table lock over I/O.
class ShardManager {
 public:
  ShardManager(const kytestore::Sdk& sdk, const Config& config, const NodeOptions& node);
  ~ShardManager();
  Status Open(kytestore::PeerOptions options);
  Status Tick(std::chrono::milliseconds& delay);

 private:
  using Clock = std::chrono::steady_clock;
  struct Shard {
    Shard(const kytestore::Sdk& sdk, ShardLeases& leases, const Config& c)
        : backend(sdk, leases, c), service(c, backend) {}
    BlobBackend backend;            // Released only after the service and the last active RPC have drained.
    Service service;                // Independent journal, FIFO, directory transactions and cache.
    Clock::time_point maintain{};   // Next background pass, main thread only.
    Clock::time_point report{};     // Next GC report.
    Clock::time_point error_log{};  // Limit repeated maintenance diagnostics.
  };
  Status Receive(uint64_t sender, std::string_view frame, std::string& response);
  Status Call(uint16_t shard, const Request& req, Reply& reply);
  std::shared_ptr<Shard> Lookup(uint16_t id);
  Status Reconcile();
  Status Mount(uint16_t id, bool preferred);
  void Retire(uint16_t id);
  void Maintain(uint16_t id, Shard& shard, std::chrono::milliseconds& delay);
  const kytestore::Sdk& sdk_;                   // One Blob client and one memory budget for the process.
  const Config& config_;                        // Resolved geometry and total cache budget.
  const NodeOptions& node_;                     // Validated, sorted preferred shards.
  kytestore::PeerConnection peer_;              // Single CO registration, listener and worker pool.
  ShardLeases leases_;                          // One MS renewal worker for all acquired shards.
  ShardRoutes routes_;                          // Same resolver as SDK foreground requests.
  kytestore::PeerInfo info_{};                  // Stable identity after successful Open.
  std::shared_mutex admission_;                 // Exclusive only while opening or draining the whole endpoint.
  bool accepting_ = false;                      // Guarded by admission_.
  std::mutex table_;                            // Protects publication and lookup of shard references.
  std::vector<std::shared_ptr<Shard>> shards_;  // Indexed by logical shard. Only Tick mutates the table.
  std::vector<Clock::time_point> retry_;        // First eligible takeover or lease retry per shard.
  Clock::time_point refresh_{};                 // Next local CO snapshot check, never a foreground network call.
};
}  // namespace neofs
