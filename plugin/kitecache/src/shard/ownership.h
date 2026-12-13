#pragma once
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <thread>

#include "monitoring/metrics.h"

namespace kytestore::kitecache {
// One local deadline for the entire writer. Only acquisition may reopen a closed window.
// Each complete round uses the first send time, even when MS requires several batches.
class LeaseWindow {
 public:
  explicit LeaseWindow(uint32_t ttl_ms) : usable_ms_(ttl_ms - ttl_ms / 9) {}
  void Begin(uint64_t sent) { deadline_ = sent + usable_ms_; }
  void Revoke() { deadline_ = 0; }
  uint64_t Deadline() const { return deadline_.load(); }
  uint32_t Budget(uint64_t now, uint32_t cap) const {
    const auto end = Deadline();
    return now >= end ? 0 : static_cast<uint32_t>(std::min<uint64_t>(cap, end - now));
  }
  bool Live(uint64_t now) {
    auto end = deadline_.load();
    while (end && now >= end) {
      if (deadline_.compare_exchange_strong(end, 0)) return false;
    }
    return end != 0;
  }
  bool Extend(uint64_t sent, uint64_t now) {
    auto end = deadline_.load();
    const auto next = sent + usable_ms_;
    if (!end || now >= end || now >= next) {
      Revoke();
      return false;
    }
    return deadline_.compare_exchange_strong(end, next);
  }

 private:
  const uint32_t usable_ms_;  // Local lifetime from request start. Reserve one second out of a nine-second lease.
  std::atomic<uint64_t> deadline_{0};  // Exclusive local cutoff in boot-time milliseconds. Zero revokes this fence.
};

// Only the publication path acquires, releases or replaces a grant. Foreground KV operations read the window.
class Ownership {
 public:
  Ownership(const Sdk&, const PeerConnection&, const KiteCacheOptions&, std::string identity, Metrics&);
  ~Ownership() { Release(); }
  // Include configured shards without buckets too. Each bucket is bound to exactly one of these parent grants.
  using Holdings = std::map<uint16_t, std::vector<uint32_t>>;
  Status Acquire(uint64_t sdk_id, const Holdings& holdings);
  void Release();
  uint32_t RenewalPeriodMs() const { return ttl_ms_ / 3; }
  bool Live(uint32_t bucket) const { return (direct_ ? !bucket : slots_.contains(bucket)) && AllLive(); }
  bool LiveShard(uint16_t shard) const { return grants_.contains(shard) && AllLive(); }
  bool AllLive() const;
  void Revoke(uint32_t bucket, kytestore_status_t code) { Fail(Parent(bucket), "bucket_failure", {code}); }
  Status Publish(uint32_t bucket, BlobId next);
  BlobId Head(uint32_t bucket) const { return direct_ ? grants_.at(0).token.head : slots_.at(bucket).head; }
  // Only publication touches mutable heads. Renewal reads immutable owner and fence fields.
  Status CheckGrant(uint32_t bucket) const;
  uint64_t Fence(uint16_t shard) const { return grants_.at(shard).token.fence; }

  // Snapshot lookup independent of the writer's grant. A caller can open a published head after all writers left.
  Status Inspect(const std::vector<uint64_t>& buckets, std::vector<BlobId>& heads) const;
  static uint64_t Now();

 private:
  struct Grant {
    std::string resource;             // Named parent lease scoped by descriptor and fixed shard.
    kytestore_lease_state_t token{};  // Latest confirmed publication under this grant.
  };
  struct Slot {
    uint16_t shard;  // Fixed parent shard.
    BlobId head;     // Last published bucket directory for this slot.
  };
  using Grants = std::map<uint16_t, Grant>;
  void Heartbeat(uint64_t first_send) noexcept;
  // Publish the current batch and the last retry cause together for any thread observing expiry.
  struct Attempt {
    enum class Stage : uint16_t { Waiting, Membership, Renewal };
    uint16_t shard = 0;                       // Specific failed resource or first shard of an in-flight batch.
    Stage stage = Stage::Waiting;             // Last check attempted since complete confirmation.
    kytestore_status_t cause = KYTESTORE_OK;  // Most recent transient failure, if any.
    const char* Name() const {
      if (stage == Stage::Membership) return "coordinator_membership";
      return stage == Stage::Renewal ? "ms_renewal" : "waiting";
    }
  };
  Status Renew(Attempt&);
  void Expire() const;
  void Fail(uint16_t shard, const char* reason, const Status&, const char* step = nullptr) const noexcept;
  Status Bind(uint64_t sdk_id, const Holdings& holdings);
  uint16_t Parent(uint32_t bucket) const { return direct_ ? 0 : slots_.at(bucket).shard; }
  const Sdk& sdk_;                  // Borrowed through the final ReleaseLease.
  const PeerConnection& peer_;      // Supplies the Coordinator membership without synchronous discovery.
  const uint16_t ns_;               // Business namespace of the writer lock.
  const bool direct_;               // A singleton publishes through its sole grant, with no slot indirection.
  const std::string directory_;     // Shared slot directory for all shards of this descriptor.
  Grants grants_;                   // Per-shard MS grants. Access under the controller or a pinned serving set.
  std::map<uint32_t, Slot> slots_;  // Bucket to its own parent grant and committed head.
  const uint32_t ttl_ms_;           // MS grant duration in milliseconds.
  Metrics& metrics_;                // Instance diagnostics remain available after service stops.
  std::atomic<uint64_t> confirmed_send_{0};   // Boot-time ms at the start of the last fully confirmed round.
  std::atomic<Attempt> attempt_{};            // Diagnostics only, never extends the deadline.
  mutable LeaseWindow window_;                // One deadline for all configured grants, independent of bucket count.
  mutable std::atomic<bool> running_{false};  // Only one observer reports failure and withdraws the peer.
  mutable std::mutex mutex_;                  // Synchronizes the renewal wait with shutdown.
  mutable std::condition_variable wake_;      // Interrupts the wait before joining the heartbeat.
  std::thread heartbeat_;                     // Independent of local database work, recovery and remote file transfers.
};
}  // namespace kytestore::kitecache
