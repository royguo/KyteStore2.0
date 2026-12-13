#pragma once
#include <atomic>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <thread>

#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
// A conservative local window for one MS fence. Only acquisition may reopen a closed window.
class LeaseWindow {
 public:
  explicit LeaseWindow(uint32_t ttl_ms) : usable_ms_(ttl_ms - ttl_ms / 9) {}
  void Begin(uint64_t sent) { deadline_ = sent + usable_ms_; }
  void Revoke() { deadline_ = 0; }
  bool Valid(uint64_t now) const { return now < deadline_.load(); }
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
  Ownership(const Sdk&, const PeerConnection&, const KiteCacheOptions&, std::string identity);
  ~Ownership() { Release(); }
  // Include configured shards without buckets too. Each bucket is bound to exactly one of these parent grants.
  using Holdings = std::map<uint16_t, std::vector<uint32_t>>;
  Status Acquire(uint64_t sdk_id, const Holdings& holdings);
  void Release();
  uint32_t RenewalPeriodMs() const { return ttl_ms_ / 3; }
  bool Live(uint32_t bucket) const {
    if (direct_) return !bucket && LiveShard(0);
    auto slot = slots_.find(bucket);
    return slot != slots_.end() && LiveShard(slot->second.shard);
  }
  bool LiveShard(uint16_t shard) const {
    auto grant = grants_.find(shard);
    return grant != grants_.end() && grant->second.window->Live(Now());
  }
  bool AllLive() const;
  void Revoke(uint32_t bucket) { grants_.at(Parent(bucket)).window->Revoke(); }
  Status Publish(uint32_t bucket, BlobId next);
  BlobId Head(uint32_t bucket) const { return direct_ ? grants_.at(0).token.head : slots_.at(bucket).head; }
  // The control mutex covers all reads of bound heads and publication. The heartbeat reads a private grant.
  Status CheckGrant(uint32_t bucket) const;
  uint64_t Fence(uint16_t shard) const { return grants_.at(shard).token.fence; }

  // Snapshot lookup independent of the writer's grant. A caller can open a published head after all writers left.
  Status Inspect(const std::vector<uint64_t>& buckets, std::vector<BlobId>& heads) const;
  static uint64_t Now();

 private:
  struct Grant {
    std::string resource;                 // Named parent lease scoped by descriptor and fixed shard.
    std::shared_ptr<LeaseWindow> window;  // Shared with the heartbeat. Loss closes only this shard.
    kytestore_lease_state_t token{};      // Latest confirmed publication under this grant.
  };
  struct Slot {
    uint16_t shard;  // Fixed parent shard.
    BlobId head;     // Last published bucket directory for this slot.
  };
  using Grants = std::map<uint16_t, Grant>;
  void Heartbeat(Grants grants);
  Status Bind(uint64_t sdk_id, const Holdings& holdings);
  uint16_t Parent(uint32_t bucket) const { return direct_ ? 0 : slots_.at(bucket).shard; }
  const Sdk& sdk_;                  // Borrowed through the final ReleaseLease.
  const PeerConnection& peer_;      // Supplies the RS membership without synchronous discovery.
  const uint16_t ns_;               // Business namespace of the writer lock.
  const bool direct_;               // A singleton publishes through its sole grant, with no slot indirection.
  const std::string directory_;     // Shared slot directory for all shards of this descriptor.
  Grants grants_;                   // Per-shard MS grants. Access under the controller or a pinned serving set.
  std::map<uint32_t, Slot> slots_;  // Bucket to its own parent grant and committed head.
  const uint32_t ttl_ms_;           // MS grant duration in milliseconds.
  std::mutex mutex_;                // Protects renewal shutdown only.
  std::condition_variable wake_;    // Interrupts the wait before joining the heartbeat.
  bool stop_ = false;               // Set before releasing the token.
  std::thread heartbeat_;           // Independent of local database work, recovery and remote file transfers.
};
}  // namespace kytestore::kitecache
