#pragma once
#include <functional>

#include "kytestore/c/peer.h"
#include "kytestore/cpp/topology.h"

namespace kytestore {
using PeerOptions = kytestore_peer_options_t;
using PeerInfo = kytestore_peer_info_t;
class PeerConnection {
 public:
  using Handler = std::function<Status(uint64_t source_sdk_id, std::string_view request, std::string& response)>;
  PeerConnection() = default;
  PeerConnection(const PeerConnection&) = delete;
  PeerConnection& operator=(const PeerConnection&) = delete;
  ~PeerConnection() { Close(); }
  Status Open(const Sdk& sdk, const TopologyScope& scope, PeerOptions options, Handler handler,
              const ShardPlacement& placement) {
    return Start(false, sdk, scope, options, std::move(handler), placement);
  }
  // Load routes during Open, then refresh in the background. Both sides of a call use local snapshots.
  Status OpenWithBackgroundRoutes(const Sdk& sdk, const TopologyScope& scope, PeerOptions options, Handler handler,
                                  const ShardPlacement& placement) {
    return Start(true, sdk, scope, options, std::move(handler), placement);
  }
  // Exact, zero-based shard lookup. A fresh snapshot with no writer returns NOT_FOUND. Errors
  // preserve the caller's ID. Neither this method nor CachedWriters waits for Coordinator.
  Status CachedWriter(uint16_t shard, uint64_t& sdk_id) const {
    uint64_t id = 0;
    auto s = detail::BlobStatus(kytestore_blob_peer_cached_writers(peer_, shard, &id, 1));
    if (!s.ok()) return s;
    if (!id) return {KYTESTORE_NOT_FOUND, {}};
    sdk_id = id;
    return {};
  }
  // Copy a contiguous range from one snapshot. A zero SDK ID denotes a vacant shard.
  Status CachedWriters(uint16_t first_shard, uint64_t* sdk_ids, size_t count) const {
    return detail::BlobStatus(kytestore_blob_peer_cached_writers(peer_, first_shard, sdk_ids, count));
  }
  // A single local view of every member, writer index and advertised capability.
  Status CachedTopology(TopologySnapshot& snapshot) const {
    kytestore_topology_snapshot_t raw{};
    auto status = detail::BlobStatus(kytestore_blob_peer_cached_topology(peer_, &raw));
    return status.ok() ? snapshot.Import(shards_, raw) : status;
  }
  // As CachedWriters, including the placement of each registered writer. Zeroed entries denote vacancies.
  Status CachedWriterMembers(uint16_t first_shard, TopologyMember* writers, size_t count) const {
    return detail::BlobStatus(kytestore_blob_peer_cached_writer_members(peer_, first_shard, writers, count));
  }
  // Terminal, nonblocking withdrawal. Close still owns callback teardown and explicit Coordinator leave.
  void StopHeartbeat() const noexcept { kytestore_blob_peer_stop_heartbeat(peer_); }
  PeerInfo Info() const { return kytestore_blob_peer_info(peer_); }
  Status Call(uint64_t sdk_id, std::string_view request, std::string& response) const {
    kytestore_peer_bytes_t raw{};
    auto status = detail::BlobStatus(kytestore_blob_peer_call(peer_, sdk_id, detail::BlobView(request), &raw));
    if (status.ok()) {
      try {
        response.assign(raw.data ? raw.data : "", raw.size);
      } catch (const std::bad_alloc&) {
        status = detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
      }
    }
    kytestore_blob_peer_bytes_free(&raw);
    return status;
  }
  void Close() {
    kytestore_blob_peer_close(std::exchange(peer_, nullptr));
    handler_ = {};
  }

 private:
  Status Start(bool background, const Sdk& sdk, const TopologyScope& scope, PeerOptions options, Handler handler,
               const ShardPlacement& placement) {
    if (peer_ || !handler) return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, 0});
    shards_ = scope.shard_count;
    handler_ = std::move(handler);
    auto status = detail::BlobStatus(kytestore_blob_peer_open(sdk.NativeHandle(), scope.Native(), options,
                                                              placement.Native(), background, Dispatch, this, &peer_));
    if (!status.ok()) handler_ = {};
    return status;
  }
  static kytestore_blob_status_t Dispatch(void* self, uint64_t id, kytestore_blob_string_view_t req,
                                          kytestore_peer_reply_t* out) noexcept {
    try {
      std::string data;
      const auto s = static_cast<PeerConnection*>(self)->handler_(id, {req.data, req.size}, data);
      if (!s.ok()) return {s.code, s.cause_code};
      return kytestore_blob_peer_reply_set(out, detail::BlobView(data));
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, 0};
    } catch (...) {
      return {KYTESTORE_INTERNAL, 0};
    }
  }
  uint16_t shards_ = 0;               // Immutable geometry used when importing cached membership.
  Handler handler_;                   // Plugin callback retained until all listener workers have stopped.
  kytestore_peer_t* peer_ = nullptr;  // Owned opt-in runtime.
};
}  // namespace kytestore
