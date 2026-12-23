#pragma once
#include <condition_variable>
#include <memory>

#include "kytestore/cpp/topology.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/peer/async.h"
#include "sdk/peer/listener.h"
#include "sdk/topology/renew.h"

struct kytestore_peer_reply {
  explicit kytestore_peer_reply(uint32_t cap) : limit(cap) {}
  ~kytestore_peer_reply() { Reset(); }
  void Reset() {
    if (release) std::exchange(release, nullptr)(context);
    bytes = {};
  }
  std::string owned;                 // Storage for copying C handlers.
  std::string_view bytes;            // Active response borrowed through the last socket write.
  void (*release)(void*) = nullptr;  // Handler-supplied destructor for an adopted response.
  void* context = nullptr;           // Opaque owner passed to release.
  uint32_t limit;                    // Negotiated local cap on callback output.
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
  static bool Configure(Options&, bool background = false);
  Status Start(bool background, kytestore_shard_placement_t placement, bool shared = false);
  Status PublishPosition(uint16_t shard, uint64_t epoch, uint8_t state);
  Status CachedPlacement(uint64_t known, kytestore_peer_placement_view_t&);
  Status CachedTopology(kytestore_topology_snapshot_t*);
  Status CachedWriters(uint16_t first, uint64_t* ids, Member* members, size_t count);
  Status Call(uint64_t destination, std::string_view request, kytestore_peer_sink_t reply);
  Status CallAsync(uint64_t destination, std::string_view request, kytestore_peer_completion_t);
  void StopHeartbeat() noexcept;
  kytestore_peer_info_t Info();
  kytestore_peer_ingress_t Ingress() { return listener_.Inspect(); }

 private:
  friend class Async;
  Status Resolve(uint64_t, const Deadline&, Member&, bool cached_only = false);
  Status Prepare(uint64_t, std::string_view, Message&) const;
  void Observe(Status);
  void Heartbeat(uint64_t joined_ms) noexcept;
  void PublishRoutes(kyte::coordinator::topology::Reply&, uint64_t start_ms);
  void RequestRefresh();
  Status LoadRoutes(const Deadline& d);
  bool Receive(int fd);
  bool Reply(int fd, Wire::Frame&, const Deadline&);
  void Stop() noexcept;
  bool Live() const;
  kytestore_blob_client client_;          // Shared reference keeps the underlying Blob SDK runtime alive.
  const TopologyScope scope_;             // Immutable namespace-local directory identity.
  const Options options_;                 // Normalized peer-only budgets.
  kytestore_peer_handler_t handler_;      // Callback for a plugin's opaque messages.
  void* context_;                         // Borrowed until all handler threads join.
  Pool pool_;                             // Exclusive to this peer instance.
  Async async_{*this};                    // Shares the connection pool with synchronous calls.
  Listener listener_;                     // Starts only on explicit peer_open.
  kytestore_topology_ticket_t ticket_{};  // Private registration ticket, renewed by the heartbeat loop alone.
  std::atomic<uint64_t> expires_{0};      // Conservative lease cutoff in local monotonic milliseconds.
  std::mutex mutex_;                      // Protects route snapshot and shutdown notification.
  BlobCondition changed_;
  std::atomic<bool> stopping_{false};
  Worker heartbeat_;
  bool refreshing_ = false;  // Single in-flight Coordinator snapshot refresh.
  std::shared_ptr<const TopologySnapshot>
      routes_;  // Cached endpoints and the matching writer index, replaced together.
  std::shared_ptr<const std::vector<kytestore_topology_position_t>> positions_;  // Same revision as routes_.
  bool background_ = false;      // Fixed before listener startup. Disables synchronous discovery on both ends.
  uint64_t revision_ = 0;        // Snapshot validated by the background worker, or zero before its initial List.
  bool requested_ = false;       // A routing miss woke the heartbeat. Coalesced under mutex_.
  uint64_t cached_until_ = 0;    // Freshness cutoff for positive lookups.
  uint64_t negative_until_ = 0;  // Short cooldown for repeated directory misses.
};
}  // namespace kytestore::blob::peer
