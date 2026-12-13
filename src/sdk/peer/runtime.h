#pragma once
#include <condition_variable>
#include <memory>

#include "kytestore/cpp/topology.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/peer/listener.h"
#include "sdk/peer/pool.h"

struct kytestore_peer_reply {
  std::string bytes;  // Owned response, copied while the plugin callback runs.
  uint32_t limit;     // Negotiated local cap on callback output.
};

namespace kytestore::blob::peer {
class Runtime {
 public:
  Runtime(kytestore_blob_client client, TopologyScope scope, Options options, kytestore_peer_handler_t handler,
          void* context)
      : client_(std::move(client)),
        scope_(std::move(scope)),
        options_(options),
        handler_(handler),
        context_(context),
        pool_(options) {}
  ~Runtime() { Stop(); }
  static bool Configure(Options&);
  Status Start(bool background, kytestore_shard_placement_t placement);
  Status CachedTopology(kytestore_topology_snapshot_t*);
  Status CachedWriters(uint16_t first, uint64_t* ids, Member* members, size_t count);
  Status Call(uint64_t destination, std::string_view request, std::string& reply);
  void StopHeartbeat() noexcept;
  kytestore_peer_info_t Info();

 private:
  Status Resolve(uint64_t, const Deadline&, Member&);
  void Heartbeat() noexcept;
  void WatchRoutes() noexcept;
  void RequestRefresh();
  Status LoadRoutes(const Deadline& d);
  bool Receive(int fd);
  void Stop() noexcept;
  bool Live() const;
  kytestore_blob_client client_;          // Shared reference keeps the underlying Blob SDK runtime alive.
  const TopologyScope scope_;             // Immutable namespace-local directory identity.
  const Options options_;                 // Normalized peer-only budgets.
  kytestore_peer_handler_t handler_;      // Callback for a plugin's opaque messages.
  void* context_;                         // Borrowed until all handler threads join.
  Pool pool_;                             // Exclusive to this peer instance.
  Listener listener_;                     // Starts only on explicit peer_open.
  kytestore_topology_ticket_t ticket_{};  // Private registration ticket, renewed by the heartbeat thread alone.
  std::atomic<uint64_t> expires_{0};      // Conservative lease cutoff in local monotonic milliseconds.
  std::mutex mutex_;                      // Protects route snapshot and shutdown notification.
  std::condition_variable changed_;
  std::atomic<bool> stopping_{false};
  std::thread heartbeat_;
  std::timed_mutex refresh_;  // Single in-flight Coordinator snapshot refresh.
  std::shared_ptr<const TopologySnapshot>
      routes_;                   // Cached endpoints and the matching writer index, replaced together.
  bool background_ = false;      // Fixed before listener startup. Disables synchronous discovery on both ends.
  std::thread watcher_;          // Independent of renewal, even when a Coordinator lookup times out.
  bool requested_ = false;       // A routing miss woke the watcher. Coalesced under mutex_.
  uint64_t cached_until_ = 0;    // Freshness cutoff for positive lookups.
  uint64_t negative_until_ = 0;  // Short cooldown for repeated directory misses.
};
}  // namespace kytestore::blob::peer
