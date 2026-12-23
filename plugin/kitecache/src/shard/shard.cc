#include "shard/shard.h"

#include <algorithm>
#include <chrono>
#include <optional>

#include "follower/view.h"

namespace kytestore::kitecache {
Shard::Shard(const Sdk& sdk, const PeerConnection& peer, KiteCacheOptions options, std::string identity,
             uint32_t max_calls)
    : sdk_(sdk),
      peer_(peer),
      roles_(std::exchange(options.shard_ids, {})),
      options_(std::move(options)),
      identity_(std::move(identity)),
      calls_(max_calls),
      ownership_(sdk, peer, options_, identity_, metrics_),
      turns_(options_.shard_count),
      cleaner_(options_.house_cleaner),
      eviction_(options_.eviction, metrics_) {}

Status Shard::Start(PeerInfo self) {
  self_ = self;
  for (auto& turn : turns_) turn.store(self.sdk_id, std::memory_order_relaxed);
  metrics_.Identify(ResolveNamespaceId(options_.namespace_id), self.sdk_id, self.shard_id);
  resources_ = std::make_unique<BucketResources>(options_.max_memory_bytes, options_.compaction_threads);
  if (options_.run_as_read_follower) {
    // Readers inspect published heads only. They never bind slots or acquire writer grants.
    std::vector<uint32_t> buckets;
    for (auto role : roles_) {
      const auto stripe = Plan::Stripe(role, options_.shard_count, options_.bucket_count);
      buckets.insert(buckets.end(), stripe.begin(), stripe.end());
    }
    follower_ = std::make_unique<Follower>(
        options_.follower, std::move(buckets), metrics_,
        [this](const auto& ids, auto& heads) { return ownership_.Inspect(ids, heads); },
        [this](uint32_t id, BlobId head, std::shared_ptr<Follower::View>& out) {
          auto view = std::make_shared<PublishedView>(sdk_, options_, identity_, id, *resources_);
          auto status = view->Open(head);
          if (status.ok()) out = std::move(view);
          return status;
        },
        Ownership::Now);
  }
  auto s = follower_ ? RefreshRoutes() : Activate(options_.recovery_policy == RecoveryPolicy::kCleanStart);
  if (!s.ok()) return s;
  worker_ = std::thread(&Shard::Maintain, this);
  metrics_.Log(Metrics::Event::kStarted);
  return {};
}

void Shard::Wake() {
  std::lock_guard lock(wake_mutex_);
  signaled_ = true;
  wake_.notify_one();
}

void Shard::Stop() {
  if (stopping_.exchange(true)) return;
  Wake();
  if (worker_.joinable()) worker_.join();
  std::lock_guard lock(control_);
  Retire();
  if (self_.sdk_id) metrics_.Log(Metrics::Event::kStopped);
}

Status Shard::Describe(const ResourcePlan& plan, const BlobSdkRuntime::Stats& runtime, std::string& out) const {
  Metrics::Gauges gauges;
  gauges.plan = plan;
  gauges.blob_reserved_bytes = runtime.memory_reserved_bytes;
  gauges.blob_rpcs = runtime.inflight_rpcs;
  gauges.peak_blob_rpcs = runtime.peak_inflight_rpcs;
  gauges.calls = plan.max_calls - calls_.Available();
  gauges.rejected = calls_.Rejected();
  gauges.cache_bytes = resources_->CacheUsage();
  gauges.memtable_bytes = resources_->MemtableUsage();
  // Placement survives grant loss. Borrow the immutable IDs without copying buckets or consulting Coordinator or MS.
  gauges.shard_count = options_.shard_count;
  gauges.bucket_count = options_.bucket_count;
  gauges.shard_ids = roles_;
  {
    std::shared_lock lock(gate_);
    if (active_ && ownership_.AllLive()) {
      gauges.active_writer = true;
      gauges.owned_buckets = buckets_.size();
    }
  }
  if (follower_) {
    const auto stats = Following();
    gauges.follower = true;
    gauges.follower_views = stats.views;
    gauges.oldest_check_age_ms = stats.oldest_check_age_ms;
  }
  return metrics_.Render(gauges, Stats(), CleaningStats(), out);
}

Status Shard::Snapshot(ShardSnapshot& result) const try {
  std::shared_lock lock(gate_);
  ShardSnapshot next;
  next.sdk_id = self_.sdk_id;
  next.shard_id = self_.shard_id;
  next.shard_ids = roles_;
  if (active_ && ownership_.AllLive()) {
    for (const auto& [role, ids] : installed_) next.grants.push_back({role, ownership_.Fence(role)});
    for (const auto& [id, bucket] : buckets_) next.buckets.push_back(id);
  }
  if (!next.grants.empty()) next.fence = next.grants.front().fence;
  result = std::move(next);
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Shard::RefreshRoutes() {
  TopologySnapshot members;
  auto s = peer_.CachedTopology(members);
  if (!s.ok()) return s;
  const auto* self = members.Find(self_.sdk_id);
  if (!self || bool(self->read_only) != options_.run_as_read_follower || members.Shards(self_.sdk_id) != roles_)
    return {KYTESTORE_CLOSED};
  Plan next;
  next.Install(members, options_.shard_count);
  std::unique_lock lock(gate_);
  routes_ = std::move(next);
  return {};
}

Status Shard::Activate(bool clean) {
  Ownership::Holdings holdings;
  std::vector<uint32_t> ids;
  for (auto role : roles_) {
    auto& stripe = holdings[role];
    stripe = Plan::Stripe(role, options_.shard_count, options_.bucket_count);
    ids.insert(ids.end(), stripe.begin(), stripe.end());
  }
  auto s = ownership_.Acquire(self_.sdk_id, holdings);
  if (!s.ok()) return s;
  struct Rollback {
    Ownership& lease;        // Releases even partially restored sets on every failure or exception.
    bool committed = false;  // True after the local serving snapshot is installed.
    ~Rollback() {
      if (!committed) lease.Release();
    }
  } rollback{ownership_};
  Buckets ready;
  std::vector<Bucket*> rotation;
  rotation.reserve(ids.size());
  // One ordered page can rule out many empty buckets. Never unlink at the descriptor scope.
  // Each purge is restricted to a bound, unpublished bucket, including slots with no local DB.
  std::optional<BlobListPage> initial;
  if (ids.size() > 1 && std::any_of(ids.begin(), ids.end(), [&](uint32_t id) { return !ownership_.Head(id).low; })) {
    s = sdk_.ListBlobs(RemoteFiles::RootPrefix(identity_), {}, options_.house_cleaner.page_size, initial.emplace(),
                       ResolveNamespaceId(options_.namespace_id));
    if (!s.ok()) return s;
  }
  for (auto id : ids) {
    if (!ownership_.Live(id) || stopping_) return {KYTESTORE_CONFLICT};
    auto b = std::make_unique<Bucket>(sdk_, options_, identity_, id, ownership_, *resources_, metrics_);
    if (!ownership_.Head(id).low) {
      s = b->RecoverOrphans(cleaner_, stopping_, initial ? &*initial : nullptr);
      if (!s.ok()) return s;
    }
    if (clean || ownership_.Head(id).low || options_.bucket_count == 1) {
      s = b->Prepare(clean, cleaner_);
      if (!s.ok()) return s;
    }
    rotation.push_back(b.get());
    ready.emplace(id, std::move(b));
  }
  // Recheck the registration after potentially slow restoration. No partial set may serve.
  if (auto status = RefreshRoutes(); !status.ok()) return status;
  std::unique_lock lock(gate_);
  if (stopping_ || !ownership_.AllLive()) return {KYTESTORE_CONFLICT};
  cleaner_.Start(HouseCleaner::Clock::now());
  eviction_.Start(std::move(rotation));
  installed_ = std::move(holdings);
  buckets_.swap(ready);
  active_ = true;
  rollback.committed = true;
  for (size_t i = 0; i < installed_.size(); ++i) metrics_.Acquired();
  return {};
}

void Shard::Retire() {
  if (!active_) return;
  Buckets old;
  eviction_.Cancel();  // Wake queued Puts before waiting on their shared gate.
  {
    // Drain in-flight calls before the last barrier. New calls fail during shutdown.
    std::unique_lock lock(gate_);
    active_ = false;
    installed_.clear();
    old.swap(buckets_);
  }
  eviction_.Stop();  // Drain all logical deletions before the last explicit barrier.
  if (ownership_.AllLive()) {
    auto s = Publish(old, true);
    if (!s.ok()) metrics_.Log(Metrics::Event::kPublishFailed, s.code);
    for (auto& [id, b] : old)
      if (ownership_.Live(id)) b->Drain(cleaner_);
  }
  old.clear();  // Join RocksDB flush and compaction jobs before releasing the grants.
  cleaner_.Retire();
  metrics_.Log(Metrics::Event::kGrantReleased);
  ownership_.Release();
}

Status Shard::Publish(Buckets& buckets, bool manual, bool periodic) {
  // A damaged bucket must not starve later buckets of their publication or recovery pass.
  Status first;
  for (auto& [id, b] : buckets) {
    if (!ownership_.AllLive()) break;
    auto s = b->Flush(manual, periodic);
    if (!s.ok() && first.ok()) first = std::move(s);
  }
  // Report loss even if a concurrent revocation stopped publication before the first bucket.
  if (manual && first.ok() && !ownership_.AllLive()) return {KYTESTORE_CONFLICT};
  return first;
}

Status Shard::Flush() {
  if (options_.peer.read_only) return {KYTESTORE_UNSUPPORTED};
  std::lock_guard lock(control_);
  if (!active_ || stopping_) return {KYTESTORE_BUSY};
  if (!ownership_.AllLive()) return {KYTESTORE_CONFLICT};
  auto s = Publish(buckets_, true);
  Wake();
  return s;
}

void Shard::Maintain() {
  const auto stable = std::chrono::milliseconds(ownership_.RenewalPeriodMs());
  using Millis = std::chrono::milliseconds;
  const auto interval = Millis(follower_ ? options_.follower.refresh_interval_ms : options_.publish_interval_ms);
  const auto route_tick = std::min(Millis(250), stable);
  const auto tick = interval.count() ? std::min(route_tick, interval) : route_tick;
  auto next_io = std::chrono::steady_clock::now() + (follower_ ? Millis(0) : interval);
  if (follower_) Wake();  // First publication check also runs on the worker, never on Initialize or a reader.
  auto due = std::chrono::steady_clock::now() + route_tick;
  while (!stopping_) {
    {
      std::unique_lock lock(wake_mutex_);
      wake_.wait_for(lock, tick, [&] { return signaled_ || stopping_; });
      signaled_ = false;
    }
    std::lock_guard lock(control_);
    if (stopping_) return;
    try {
      const auto now = std::chrono::steady_clock::now();
      if (now >= due) {
        due = now + route_tick;
        // Membership can change the forwarding targets only. Never acquire a grant from this loop.
        auto s = RefreshRoutes();
        if (!s.ok() && s.code != KYTESTORE_CLOSED && s.code != KYTESTORE_UNAVAILABLE)
          metrics_.Log(Metrics::Event::kMaintenanceFailed, s.code);
      }
      const bool periodic = interval.count() && now >= next_io;
      if (periodic) next_io = now + interval;
      if (follower_ && periodic) follower_->Refresh(stopping_);
      if (active_) {
        if (!ownership_.AllLive()) {
          eviction_.Cancel();
          return;  // Keep diagnostics and the handle alive until the application closes it.
        }
        auto s = Publish(buckets_, false, periodic);
        if (!s.ok()) metrics_.Log(Metrics::Event::kPublishFailed, s.code);
        const auto failures = CleaningStats().failures;
        cleaner_.Round(buckets_, ownership_, stopping_);
        if (CleaningStats().failures != failures) metrics_.Log(Metrics::Event::kCleanupFailed);
      }
    } catch (const std::exception&) {
      metrics_.Log(Metrics::Event::kMaintenanceFailed, KYTESTORE_UNAVAILABLE);
    }
  }
}

}  // namespace kytestore::kitecache
