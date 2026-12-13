#include "shard/shard.h"

#include <algorithm>
#include <chrono>
#include <optional>

#include "follower/view.h"

namespace kytestore::kitecache {
Shard::Shard(const Sdk& sdk, const PeerConnection& peer, KiteCacheOptions options, std::string identity)
    : sdk_(sdk),
      peer_(peer),
      roles_(std::exchange(options.shard_ids, {})),
      options_(std::move(options)),
      identity_(std::move(identity)),
      assignments_(sdk, ResolveNamespaceId(options_.namespace_id), "kitecache-buckets/" + identity_),
      ownership_(sdk, peer, options_, identity_),
      turns_(options_.shard_count),
      cleaner_(options_.house_cleaner),
      eviction_(options_.eviction, metrics_) {}

Status Shard::Start(PeerInfo self) {
  self_ = self;
  for (auto& turn : turns_) turn.store(self.sdk_id, std::memory_order_relaxed);
  metrics_.Identify(ResolveNamespaceId(options_.namespace_id), self.sdk_id, self.shard_id);
  if (!options_.peer.read_only || options_.run_as_read_follower)
    resources_ = std::make_unique<BucketResources>(options_.max_memory_bytes, options_.compaction_threads);
  if (options_.run_as_read_follower) {
    // No RS routing decision is needed to consume a published bucket. In particular, a
    // read-only SDK never binds slots, acquires grants or takes over an abandoned writer.
    follower_ = std::make_unique<Follower>(
        options_.follower, metrics_, [this](const auto& ids, auto& heads) { return ownership_.Inspect(ids, heads); },
        [this](uint32_t id, BlobId head, std::shared_ptr<const Follower::View>& out) {
          auto view = std::make_shared<PublishedView>(sdk_, options_, identity_, id, *resources_);
          auto status = view->Open(head);
          if (status.ok()) out = std::move(view);
          return status;
        },
        Ownership::Now);
  }
  auto s = Reconcile(true);
  if (!s.ok() && (options_.recovery_policy == RecoveryPolicy::kCleanStart || s.code != KYTESTORE_BUSY)) return s;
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
  Retire(true);
  if (self_.sdk_id) metrics_.Log(Metrics::Event::kStopped);
}

Status Shard::Describe(std::string& out) const {
  Metrics::Gauges gauges;
  const auto count = served_.load();
  gauges.read_only = options_.peer.read_only;
  gauges.active_writer = count >= 0 && ownership_.Valid();
  if (gauges.active_writer) gauges.owned_buckets = static_cast<uint64_t>(count);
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
  next.revision = routes_.Revision();
  next.shard_ids = roles_;
  if (follower_)
    for (uint16_t i = 0; i < options_.shard_count; ++i)
      if (routes_.Readers().Local(i)) next.read_shard_ids.push_back(i);
  if (!options_.peer.read_only && next.shard_ids.empty()) next.shard_ids.push_back(self_.shard_id);
  if (active_ && ownership_.Live()) {
    for (const auto& [role, ids] : installed_) {
      next.grants.push_back({role, ownership_.Fence(role)});
      next.buckets.insert(next.buckets.end(), ids.begin(), ids.end());
    }
    std::sort(next.buckets.begin(), next.buckets.end());
    if (ownership_.Live())
      next.fence = next.grants.front().fence;
    else {
      next.buckets.clear();
      next.grants.clear();
    }
  }
  result = std::move(next);
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Shard::Move(uint64_t expected, std::string_view id, const std::vector<BucketMove>& changes, uint64_t& revision) {
  auto s = Plan::Move(options_, assignments_, expected, id, changes, revision);
  if (s.ok()) {
    stale_ = true;
    Wake();
  }
  return s;
}

Status Shard::Observe(Target& next) const {
  if (options_.shard_count > 1) {
    auto s = next.plan.Load(options_, assignments_);
    if (!s.ok()) return s;
  }
  TopologySnapshot members;
  auto s = peer_.CachedTopology(members);
  if (!s.ok()) return s;
  if (!members.Find(self_.sdk_id)) return {KYTESTORE_CLOSED};
  next.plan.Install(members, options_.shard_count, self_.sdk_id);
  if (!options_.peer.read_only) {
    // The first registered role can be on standby while the same SDK is elected on other roles.
    for (uint16_t i = 0; i < options_.shard_count; ++i)
      if (next.plan.Writer(i) == self_.sdk_id) next.holdings.try_emplace(i);
  }
  if (!next.holdings.empty()) {
    for (uint32_t id = 0; id < options_.bucket_count; ++id) {
      auto it = next.holdings.find(next.plan.Route(id, options_.shard_count));
      if (it != next.holdings.end()) {
        it->second.push_back(id);
        next.ids.push_back(id);
      }
    }
  }
  return {};
}

Status Shard::Reconcile(bool initial) {
  if (active_ && !ownership_.Live()) Retire(false);
  Target next;
  auto s = Observe(next);
  if (!s.ok()) {
    pending_valid_ = false;
    return s;
  }
  if (next.plan.Revision() < routes_.Revision()) return {KYTESTORE_CONFLICT};
  if (active_ && !next.holdings.empty() && installed_ != next.holdings) {
    // Membership is normally stable. Ignore a single transient observation while MS still guards all
    // existing slots. A prospective writer cannot bind any of those slots during this grace period.
    if (!pending_valid_ || pending_ != next.holdings) {
      pending_ = std::move(next.holdings);
      pending_valid_ = true;
      return {};
    }
  }
  pending_valid_ = false;
  if (active_ && installed_ != next.holdings) Retire(true);
  if (active_ || next.holdings.empty()) {
    std::unique_lock lock(gate_);
    routes_ = std::move(next.plan);
    standby_ = !active_ && !options_.peer.read_only;
    if (initial && options_.recovery_policy == RecoveryPolicy::kCleanStart && !active_) return {KYTESTORE_BUSY};
    return {};
  }
  {
    std::unique_lock lock(gate_);
    standby_ = false;
  }
  return Activate(next, initial && options_.recovery_policy == RecoveryPolicy::kCleanStart);
}

Status Shard::Activate(Target& next, bool clean) {
  auto s = ownership_.Acquire(self_.sdk_id, next.holdings);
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
  rotation.reserve(next.ids.size());
  // One ordered page can rule out many empty buckets. Never unlink at the descriptor scope.
  // Each purge is restricted to a bound, unpublished bucket, including slots with no local DB.
  std::optional<BlobListPage> initial;
  if (next.ids.size() > 1 &&
      std::any_of(next.ids.begin(), next.ids.end(), [&](uint32_t id) { return !ownership_.Head(id).low; })) {
    s = sdk_.ListBlobs(RemoteFiles::RootPrefix(identity_), {}, options_.house_cleaner.page_size, initial.emplace(),
                       ResolveNamespaceId(options_.namespace_id));
    if (!s.ok()) return s;
  }
  for (auto id : next.ids) {
    if (!ownership_.Live() || stopping_) return {KYTESTORE_CONFLICT};
    auto b = std::make_unique<Bucket>(sdk_, options_, identity_, id, ownership_, *resources_, metrics_);
    if (!ownership_.Head(id).low) {
      s = b->Takeover(cleaner_, stopping_, initial ? &*initial : nullptr);
      if (!s.ok()) return s;
    }
    if (clean || ownership_.Head(id).low || options_.bucket_count == 1) {
      s = b->Prepare(clean, cleaner_);
      if (!s.ok()) return s;
    }
    rotation.push_back(b.get());
    ready.emplace(id, std::move(b));
  }
  // Recovery can span several refresh periods. Discard a superseded target before admitting a caller.
  if (options_.shard_count > 1) {
    Target latest;
    s = Observe(latest);
    if (!s.ok()) return s;
    if (latest.holdings != next.holdings || latest.plan.Revision() < next.plan.Revision()) return {KYTESTORE_BUSY};
    next.plan = std::move(latest.plan);
  }
  std::unique_lock lock(gate_);
  if (stopping_ || !ownership_.Live()) return {KYTESTORE_CONFLICT};
  cleaner_.Start(HouseCleaner::Clock::now());
  eviction_.Start(std::move(rotation));
  routes_ = std::move(next.plan);
  installed_ = std::move(next.holdings);
  buckets_.swap(ready);
  active_ = true;
  rollback.committed = true;
  served_ = static_cast<int64_t>(buckets_.size());
  metrics_.Acquired();
  return {};
}

void Shard::Retire(bool drain) {
  if (!active_) return;
  Buckets old;
  served_ = -1;
  eviction_.Cancel();  // Wake queued Puts before waiting on their shared gate.
  {
    // Drain in-flight calls before the last barrier. New calls see BUSY throughout the transfer.
    std::unique_lock lock(gate_);
    active_ = false;
    installed_.clear();
    old.swap(buckets_);
  }
  eviction_.Stop();  // Drain all logical deletions before the last explicit barrier.
  if (drain && ownership_.Live()) {
    auto s = Publish(old, true);
    if (!s.ok()) metrics_.Log(Metrics::Event::kPublishFailed, s.code);
    for (auto& [id, b] : old) b->Drain(cleaner_);
  }
  old.clear();  // Join RocksDB flush and compaction jobs before releasing the grant or installing its successor.
  cleaner_.Retire();
  if (drain && ownership_.Live())
    metrics_.Log(Metrics::Event::kGrantReleased);
  else
    metrics_.Lost();
  ownership_.Release();
}

Status Shard::Publish(Buckets& buckets, bool manual, bool periodic) {
  // A damaged bucket must not starve later buckets of their publication or recovery pass.
  Status first;
  for (auto& [id, b] : buckets) {
    if (!ownership_.Live()) return first.ok() ? Status{KYTESTORE_CONFLICT} : first;
    auto s = b->Flush(manual, periodic);
    if (!s.ok() && first.ok()) first = std::move(s);
  }
  return !first.ok() || ownership_.Live() ? first : Status{KYTESTORE_CONFLICT};
}

Status Shard::Flush() {
  if (options_.peer.read_only) return {KYTESTORE_UNSUPPORTED};
  std::lock_guard lock(control_);
  if (!active_ || stopping_) return {KYTESTORE_BUSY};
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
  auto earliest = std::chrono::steady_clock::now() + route_tick;
  auto due = earliest;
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
      // Route rejections only set a hint. Even sustained peer traffic cannot force an RS query per call.
      if (now >= due || (stale_ && now >= earliest) || (active_ && !ownership_.Live())) {
        stale_ = false;
        earliest = now + route_tick;
        auto s = Reconcile(false);
        if (!s.ok() && s.code != KYTESTORE_BUSY && s.code != KYTESTORE_CLOSED && s.code != KYTESTORE_UNAVAILABLE)
          metrics_.Log(Metrics::Event::kGrantFailed, s.code);
        // Stable writers, readers and standbys check the map once per renewal period. Verify a
        // changed set sooner and retry outstanding transfers without waiting an entire period.
        due = now + (s.ok() && !pending_valid_ ? stable : route_tick);
      }
      const bool periodic = interval.count() && now >= next_io;
      if (periodic) next_io = now + interval;
      if (follower_ && periodic) {
        follower_->Refresh(stopping_, options_.bucket_count, [&](uint32_t bucket) {
          return routes_.Readers().Local(routes_.Assigned(bucket, options_.shard_count));
        });
      }
      if (active_ && ownership_.Live()) {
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
