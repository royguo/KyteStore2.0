#include "shard/ownership.h"

#include <time.h>

#include <algorithm>
#include <chrono>

namespace kytestore::kitecache {
uint64_t Ownership::Now() {
  // Count suspend time as well as process pauses. A clock failure must close admission.
  timespec ts{};
  if (clock_gettime(CLOCK_BOOTTIME, &ts) != 0) return UINT64_MAX;
  return uint64_t(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

Ownership::Ownership(const Sdk& sdk, const PeerConnection& peer, const KiteCacheOptions& options, std::string identity)
    : sdk_(sdk),
      peer_(peer),
      ns_(ResolveNamespaceId(options.namespace_id)),
      direct_(options.shard_count == 1 && options.bucket_count == 1),
      // Keep the singleton's existing published pointer and fence on its original resource.
      directory_((direct_ ? "kitecache-bucket/" : "kitecache-shard/") + identity),
      ttl_ms_(options.peer.lease_ms ? options.peer.lease_ms : 9000) {}

Status Ownership::Inspect(const std::vector<uint64_t>& buckets, std::vector<BlobId>& heads) const {
  if (!direct_) return sdk_.InspectLeaseHeads(ns_, directory_, buckets, heads);
  if (buckets.size() != 1 || buckets.front()) return {KYTESTORE_INVALID_ARGUMENT};
  kytestore_lease_state_t slot{};
  auto s = sdk_.InspectLease(ns_, directory_ + "/0", slot);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  heads.assign(1, slot.head);
  return {};
}

Status Ownership::Acquire(uint64_t sdk_id, const Holdings& holdings) {
  // Build in shard order. A lost reply or a partially bound set never admits a foreground operation.
  try {
    auto status = Bind(sdk_id, holdings);
    if (!status.ok()) Release();
    return status;
  } catch (...) {
    Release();
    throw;
  }
}

Status Ownership::Bind(uint64_t sdk_id, const Holdings& holdings) {
  if (holdings.empty()) return {KYTESTORE_INVALID_ARGUMENT};
  for (const auto& [shard, ids] : holdings) {
    uint64_t owner = 0;
    auto s = peer_.CachedWriter(shard, owner);
    if (s.code == KYTESTORE_NOT_FOUND || (s.ok() && owner != sdk_id))
      return {KYTESTORE_BUSY, "writer registration missing"};
    if (!s.ok()) return s;
    auto& grant = grants_[shard];
    grant.resource = directory_ + "/" + std::to_string(shard);
    grant.window = std::make_shared<LeaseWindow>(ttl_ms_);
    const auto sent = Now();
    if (sent == UINT64_MAX) return {KYTESTORE_UNAVAILABLE};
    s = sdk_.AcquireLease(ns_, grant.resource, sdk_id, ttl_ms_, grant.token);
    if (!s.ok()) return s;
    grant.window->Begin(sent);
  }
  // The heartbeat owns private tokens but shares each admission deadline with the data path.
  if (!AllLive()) return {KYTESTORE_UNAVAILABLE, "shard grant expired during acquisition"};
  stop_ = false;
  heartbeat_ = std::thread(&Ownership::Heartbeat, this, grants_);
  if (direct_) return {};
  for (const auto& [shard, buckets] : holdings) {
    const auto& grant = grants_.at(shard);
    for (size_t i = 0; i < buckets.size(); i += KYTESTORE_LEASE_HEAD_BATCH_MAX) {
      const auto end = std::min(buckets.size(), i + KYTESTORE_LEASE_HEAD_BATCH_MAX);
      std::vector<uint64_t> ids(buckets.begin() + i, buckets.begin() + end);
      std::vector<BlobId> heads;
      auto s = sdk_.BindLeaseHeads(ns_, grant.resource, grant.token, directory_, ids, heads);
      if (!s.ok()) return s;
      if (!LiveShard(shard)) return {KYTESTORE_CONFLICT};
      if (heads.size() != ids.size()) return {KYTESTORE_PROTOCOL_ERROR};
      for (size_t j = 0; j < heads.size(); ++j)
        if (!slots_.emplace(buckets[i + j], Slot{shard, heads[j]}).second) return {KYTESTORE_CONFLICT};
    }
  }
  return {};
}

bool Ownership::AllLive() const {
  const auto now = Now();
  return !grants_.empty() && std::all_of(grants_.begin(), grants_.end(),
                                         [now](const auto& entry) { return entry.second.window->Live(now); });
}

void Ownership::Release() {
  for (auto& [id, grant] : grants_)
    if (grant.window) grant.window->Revoke();
  if (heartbeat_.joinable()) {
    {
      std::lock_guard lock(mutex_);
      stop_ = true;
    }
    wake_.notify_one();
    heartbeat_.join();
  }
  for (auto& [shard, grant] : grants_) {
    if (grant.token.owner) sdk_.ReleaseLease(ns_, grant.resource, grant.token);
  }
  grants_.clear();
  slots_.clear();
}

void Ownership::Heartbeat(Grants grants) {
  const auto period = RenewalPeriodMs();
  const auto retry = std::min(250u, period / 2);
  auto delay = period;
  for (;;) {
    {
      std::unique_lock lock(mutex_);
      if (wake_.wait_for(lock, std::chrono::milliseconds(delay), [this] { return stop_; })) return;
    }
    delay = period;
    for (auto& [shard, grant] : grants) {
      auto& window = *grant.window;
      const auto sent = Now();
      if (!window.Live(sent)) continue;
      uint64_t owner = 0;
      auto s = peer_.CachedWriter(shard, owner);
      if (s.ok() && owner != grant.token.owner) {
        window.Revoke();
        continue;
      }
      if (s.ok()) s = sdk_.RenewLease(ns_, grant.resource, ttl_ms_, grant.token);
      if (s.ok()) {
        window.Extend(sent, Now());
      } else if (s.code == KYTESTORE_CONFLICT || s.code == KYTESTORE_CLOSED || s.code == KYTESTORE_NOT_FOUND) {
        window.Revoke();
      } else {
        // An ambiguous renewal never extends the old deadline or prevents visiting the next grant.
        delay = retry;
      }
    }
  }
}

Status Ownership::CheckGrant(uint32_t bucket) const {
  if (!Live(bucket)) return {KYTESTORE_CONFLICT};
  // All slots were bound before activation. MS cannot rebind them while this parent fence is live.
  // The controller serializes changes to slots_ and revokes the grant on an ambiguous publication.
  kytestore_lease_state_t state{};
  const auto& grant = grants_.at(Parent(bucket));
  auto s = sdk_.InspectLease(ns_, grant.resource, state);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  if (!s.ok() || !Live(bucket) || state.owner != grant.token.owner || state.fence != grant.token.fence ||
      state.head.high != grant.token.head.high || state.head.low != grant.token.head.low) {
    grant.window->Revoke();  // Stop foreground admission as soon as MS disproves local authority.
    return {KYTESTORE_CONFLICT, "bucket cleanup lost its grant"};
  }
  return {};
}

Status Ownership::Publish(uint32_t bucket, BlobId next) {
  // Only MS can switch the reachable head. No publication may follow an ambiguous switch on the same fence.
  if (!Live(bucket)) return {KYTESTORE_CONFLICT, "bucket ownership expired during upload"};
  auto& grant = grants_.at(Parent(bucket));
  auto s = direct_ ? sdk_.PublishLeaseHead(ns_, grant.resource, grant.token, next)
                   : sdk_.PublishBoundHead(ns_, grant.resource, grant.token, directory_, bucket, next);
  if (s.ok()) {
    if (direct_)
      grant.token.head = next;
    else
      slots_.at(bucket).head = next;
  } else if (s.code == KYTESTORE_OUTCOME_UNKNOWN || s.code == KYTESTORE_CONFLICT)
    Revoke(bucket);
  return s;
}
}  // namespace kytestore::kitecache
