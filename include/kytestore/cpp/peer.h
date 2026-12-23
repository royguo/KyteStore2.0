#pragma once
#include <functional>

#include "kytestore/c/peer.h"
#include "kytestore/cpp/topology.h"

namespace kytestore {
using PeerOptions = kytestore_peer_options_t;
using PeerInfo = kytestore_peer_info_t;
// Owns the original TCP receive buffer. Views expire on destruction or reassignment.
class PeerResponse {
 public:
  PeerResponse() = default;
  PeerResponse(PeerResponse&& other) noexcept : bytes_(std::exchange(other.bytes_, {})) {}
  PeerResponse& operator=(PeerResponse&& other) noexcept {
    std::swap(bytes_, other.bytes_);
    return *this;
  }
  ~PeerResponse() { kytestore_blob_peer_bytes_free(&bytes_); }
  std::string_view View() const noexcept { return {bytes_.data ? bytes_.data : "", bytes_.size}; }

 private:
  friend class PeerConnection;
  explicit PeerResponse(kytestore_peer_bytes_t bytes) : bytes_(bytes) {}
  kytestore_peer_bytes_t bytes_{};  // SDK-owned bytes, released by this instance.
};
class PeerCompletion {
 public:
  virtual ~PeerCompletion() = default;
  // Runs on the peer I/O thread. Move the response to a consumer for lengthy work.
  virtual void Done(Status status, PeerResponse response) noexcept = 0;
};
// The arrays remain valid across further heartbeats until this view is destroyed.
struct PeerPlacementView : kytestore_peer_placement_view_t {
  PeerPlacementView() : kytestore_peer_placement_view_t{} {}
  PeerPlacementView(const PeerPlacementView&) = delete;
  PeerPlacementView& operator=(const PeerPlacementView&) = delete;
  ~PeerPlacementView() { kytestore_blob_peer_placement_free(this); }
};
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
  // Same background snapshots, with network and membership tasks on the SDK's IO workers.
  // Handlers and completions must not block the worker or close this peer.
  Status OpenOnRuntime(const Sdk& sdk, const TopologyScope& scope, PeerOptions options, Handler handler,
                       const ShardPlacement& placement) {
    return Start(true, sdk, scope, options, std::move(handler), placement, true);
  }
  // An epoch must come from the plugin's own authority. CO only distributes it.
  Status PublishPosition(uint16_t shard, uint64_t epoch, uint8_t state) const {
    return detail::BlobStatus(kytestore_blob_peer_publish_position(peer_, shard, epoch, state));
  }
  // A fresh view is required on entry. Equal revision returns no arrays.
  Status CachedPlacement(uint64_t known, PeerPlacementView& view) const {
    return detail::BlobStatus(kytestore_blob_peer_cached_placement(peer_, known, &view));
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
  kytestore_peer_ingress_t Ingress() const { return kytestore_blob_peer_ingress(peer_); }
  PeerInfo Info() const { return kytestore_blob_peer_info(peer_); }
  Status Call(uint64_t sdk_id, std::string_view request, std::string& response) const {
    std::string buffer;
    const auto allocate = [](void* ctx, size_t n) noexcept -> char* {
      auto& bytes = *static_cast<std::string*>(ctx);
      try {
        bytes.resize(n);
        return bytes.data();
      } catch (...) {
        return nullptr;
      }
    };
    auto s = detail::BlobStatus(
        kytestore_blob_peer_call_into(peer_, sdk_id, detail::BlobView(request), {&buffer, allocate}));
    if (s.ok()) response.swap(buffer);
    return s;
  }
  Status Call(uint64_t sdk_id, std::string_view request, PeerResponse& response) const {
    kytestore_peer_bytes_t raw{};
    auto s = detail::BlobStatus(kytestore_blob_peer_call(peer_, sdk_id, detail::BlobView(request), &raw));
    if (s.ok()) response = PeerResponse(raw);
    return s;
  }
  // Keep request bytes and completion alive through Done. On rejection there is no callback.
  // Done can run before CallAsync returns. Do not block or call Close from Done.
  Status CallAsync(uint64_t sdk_id, std::string_view request, PeerCompletion& completion) const {
    const auto done = [](void* ctx, kytestore_blob_status_t status, kytestore_peer_bytes_t bytes) noexcept {
      static_cast<PeerCompletion*>(ctx)->Done(detail::BlobStatus(status), PeerResponse(bytes));
    };
    return detail::BlobStatus(
        kytestore_blob_peer_call_async(peer_, sdk_id, detail::BlobView(request), {&completion, done}));
  }
  // Stop submitting calls first. Close drains all accepted completions.
  void Close() {
    kytestore_blob_peer_close(std::exchange(peer_, nullptr));
    handler_ = {};
  }

 private:
  Status Start(bool background, const Sdk& sdk, const TopologyScope& scope, PeerOptions options, Handler handler,
               const ShardPlacement& placement, bool shared = false) {
    if (peer_ || !handler) return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, 0});
    shards_ = scope.shard_count;
    handler_ = std::move(handler);
    auto status =
        detail::BlobStatus(shared ? kytestore_blob_peer_open_on_runtime(sdk.NativeHandle(), scope.Native(), options,
                                                                        placement.Native(), Dispatch, this, &peer_)
                                  : kytestore_blob_peer_open(sdk.NativeHandle(), scope.Native(), options,
                                                             placement.Native(), background, Dispatch, this, &peer_));
    if (!status.ok()) handler_ = {};
    return status;
  }
  static kytestore_blob_status_t Dispatch(void* self, uint64_t id, kytestore_blob_string_view_t req,
                                          kytestore_peer_reply_t* out) noexcept {
    try {
      auto data = std::make_unique<std::string>();
      const auto s = static_cast<PeerConnection*>(self)->handler_(id, {req.data, req.size}, *data);
      if (!s.ok()) return {s.code, s.cause_code};
      const auto release = [](void* ctx) { delete static_cast<std::string*>(ctx); };
      auto result = kytestore_blob_peer_reply_take(out, detail::BlobView(*data), release, data.get());
      if (!result.code) data.release();
      return result;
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
