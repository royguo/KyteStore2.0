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

Ownership::Ownership(const Sdk& sdk, const PeerConnection& peer, const KiteCacheOptions& options, std::string identity,
                     Metrics& metrics)
    : sdk_(sdk),
      peer_(peer),
      ns_(ResolveNamespaceId(options.namespace_id)),
      direct_(options.shard_count == 1 && options.bucket_count == 1),
      // Keep the singleton's existing published pointer and fence on its original resource.
      directory_((direct_ ? "kitecache-bucket/" : "kitecache-shard/") + identity),
      ttl_ms_(options.peer.lease_ms ? options.peer.lease_ms : 9000),
      metrics_(metrics),
      window_(ttl_ms_) {}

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
  const auto first_send = Now();
  if (first_send == UINT64_MAX) return {KYTESTORE_UNAVAILABLE};
  for (const auto& [shard, ids] : holdings) {
    uint64_t owner = 0;
    auto s = peer_.CachedWriter(shard, owner);
    if (s.code == KYTESTORE_NOT_FOUND || (s.ok() && owner != sdk_id))
      return {KYTESTORE_BUSY, "writer registration missing"};
    if (!s.ok()) return s;
    auto& grant = grants_[shard];
    grant.resource = directory_ + "/" + std::to_string(shard);
    s = sdk_.AcquireLease(ns_, grant.resource, sdk_id, ttl_ms_, grant.token);
    if (!s.ok()) return s;
  }
  // Never admit a partial assignment. A long acquisition consumes the first lease's budget.
  window_.Begin(first_send);
  if (!window_.Live(Now())) return {KYTESTORE_UNAVAILABLE, "shard grant expired during acquisition"};
  confirmed_send_ = first_send;
  running_ = true;
  heartbeat_ = std::thread(&Ownership::Heartbeat, this, first_send);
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
  if (!running_) return false;
  if (window_.Live(Now())) return true;
  Expire();
  return false;
}

void Ownership::Expire() const {
  const auto last = attempt_.load();
  const auto shard = last.stage == Attempt::Stage::Waiting ? grants_.begin()->first : last.shard;
  Fail(shard, "lease_expired", {KYTESTORE_DEADLINE_EXCEEDED, {}, last.cause}, last.Name());
}

void Ownership::Fail(uint16_t shard, const char* reason, const Status& status, const char* step) const noexcept {
  // Any thread may notice loss first. Stop admission before withdrawing the Coordinator heartbeat.
  // Do not join peer workers here: this can run inside an incoming request or under a bucket lock.
  {
    std::lock_guard lock(mutex_);
    if (!running_.exchange(false)) return;
    window_.Revoke();
  }
  const auto now = Now();
  peer_.StopHeartbeat();
  wake_.notify_one();
  metrics_.WriterStopped(shard, Fence(shard), grants_.size(), reason, status, ttl_ms_, now - confirmed_send_.load(),
                         step ? step : reason);
}

void Ownership::Release() {
  {
    std::lock_guard lock(mutex_);
    running_ = false;
    window_.Revoke();
  }
  wake_.notify_one();
  if (heartbeat_.joinable()) heartbeat_.join();
  for (auto& [shard, grant] : grants_) {
    if (grant.token.owner) sdk_.ReleaseLease(ns_, grant.resource, grant.token);
  }
  grants_.clear();
  slots_.clear();
}

Status Ownership::Renew(Attempt& attempt) {
  std::vector<kytestore_lease_renewal_t> requests;
  std::vector<kytestore_lease_renewal_result_t> results;
  requests.reserve(std::min<size_t>(grants_.size(), KYTESTORE_LEASE_RENEW_BATCH_MAX));
  auto it = grants_.cbegin();
  while (it != grants_.cend()) {
    requests.clear();
    const auto first = it;
    attempt.stage = Attempt::Stage::Membership;
    attempt.shard = first->first;
    attempt_ = attempt;
    for (; it != grants_.cend() && requests.size() < KYTESTORE_LEASE_RENEW_BATCH_MAX; ++it) {
      attempt.shard = it->first;
      const auto& grant = it->second;
      uint64_t owner = 0;
      auto s = peer_.CachedWriter(attempt.shard, owner);
      if (!s.ok()) return s;
      if (owner != grant.token.owner) return {KYTESTORE_CONFLICT};
      requests.push_back({{grant.resource.data(), grant.resource.size()}, owner, grant.token.fence});
    }
    attempt.stage = Attempt::Stage::Renewal;
    attempt.shard = first->first;
    attempt_ = attempt;
    const auto timeout = window_.Budget(Now(), RenewalPeriodMs());
    if (!timeout || !running_) return {KYTESTORE_DEADLINE_EXCEEDED};
    auto s = sdk_.BatchRenewLeases(ns_, requests, ttl_ms_, timeout, results);
    if (!s.ok()) return s;
    auto grant = first;
    for (const auto& result : results) {
      if (result.code) {
        attempt.shard = grant->first;
        return {result.code};
      }
      ++grant;
    }
  }
  return {};
}

void Ownership::Heartbeat(uint64_t first_send) noexcept {
  const auto period = RenewalPeriodMs();
  const auto retry = std::min(250u, period / 2);
  auto due = first_send + period;
  Attempt attempt;
  while (running_) {
    const auto now = Now();
    const auto until = std::min(due, window_.Deadline());
    if (until > now) {
      std::unique_lock lock(mutex_);
      wake_.wait_for(lock, std::chrono::milliseconds(until - now), [this] { return !running_; });
      continue;
    }
    if (!AllLive()) return;
    const auto sent = Now();
    Status s;
    try {
      s = Renew(attempt);
    } catch (const std::bad_alloc&) {
      s.code = KYTESTORE_OUT_OF_MEMORY;
    } catch (...) {
      s.code = KYTESTORE_INTERNAL;
    }
    const auto received = Now();
    if (!running_) return;
    if (s.code == KYTESTORE_CONFLICT || s.code == KYTESTORE_CLOSED || s.code == KYTESTORE_NOT_FOUND) {
      Fail(attempt.shard, attempt.Name(), s);
      return;
    }
    // No partial extension. A timeout can hide a successful commit. Retry while the old
    // window is live and never let even a successful late response reopen this instance.
    if (!s.ok()) {
      attempt.cause = s.cause_code ? s.cause_code : s.code;
      attempt_ = attempt;
      metrics_.Log(Metrics::Event::kRenewFailed, s.code);
      due = received + retry;
      continue;
    }
    if (!window_.Extend(sent, received)) {
      Expire();
      return;
    }
    attempt = {};
    attempt_ = attempt;
    confirmed_send_ = sent;
    due = sent + period;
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
    Fail(Parent(bucket), "ms_inspection", {KYTESTORE_CONFLICT});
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
    Fail(Parent(bucket), "ms_publication", s);
  return s;
}
}  // namespace kytestore::kitecache
