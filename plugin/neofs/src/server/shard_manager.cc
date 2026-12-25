#include "server/shard_manager.h"

#include <cstdio>

#include "components/peer_call.h"
#include "peer_bootstrap.h"
#include "server/receive.h"

namespace neofs {
using namespace std::chrono_literals;
ShardManager::ShardManager(const kytestore::Sdk& sdk, const Config& config, const NodeOptions& node, uint64_t memory)
    : sdk_(sdk),
      config_(config),
      node_(node),
      wal_(WalBudget::Limit(memory)),
      leases_(sdk, config.options.namespace_id, config.lease_ms),
      routes_(peer_),
      shards_(config.options.shard_count),
      retry_(shards_.size()) {
  telemetry_.scheduling.trace_every = node.trace_every;
  routes_.SetCount(config.options.shard_count);
}
ShardManager::~ShardManager() {
  // Stop new peer work, then let previously admitted callbacks finish using
  // peer_ before Close invalidates its handle. Never hold admission_ over Close.
  if (!info_.sdk_id) return;
  reporter_->Stop();
  peer_.StopHeartbeat();
  {
    std::unique_lock lock(admission_);
    accepting_ = false;
    drained_.wait(lock, [this] { return !active_; });
  }
  for (size_t i = 0; i < shards_.size(); ++i)
    if (shards_[i]) Retire(i, false);
  peer_.Close();
}
Status ShardManager::Open(kytestore::PeerOptions options) {
  // Bind before CO can assign the first shard. A failed acquisition must
  // fail startup, never silently select the in-memory tests' serial path.
  if (auto s = sdk_.GetRuntime(runtime_); !s.ok()) return s;
  reporter_.emplace(1, runtime_);
  helpers_ = components::Fanout(runtime_);
  uint8_t flags = kHandleRangesV1 | kLargeUpload | kReadExtentsV1 | kReaderTokensV1 | kSpaceReports | kReaderChangesV1 |
                  kOpenInfoV1;
  if (node_.takeover) flags |= kTakeover;
  // CO reserves all preferred slots atomically. The endpoint can be
  // discovered during recovery but a missing local service refuses admission.
  auto s = RegisterPeer(config_.options.namespace_id, [&] {
    return peer_.OpenOnRuntime(sdk_, Scope(config_.options), options,
                               [this](uint64_t sender, std::string_view frame, std::string& response) {
                                 return HandlePeer(sender, frame, response);
                               },
                               {node_.preferred, flags});
  });
  if (!s.ok()) return s;
  {
    std::unique_lock lock(admission_);
    info_ = peer_.Info();
    accepting_ = true;
  }
  return {};
}
std::shared_ptr<ShardManager::Shard> ShardManager::Lookup(uint16_t id) {
  std::lock_guard lock(table_);
  return shards_[id];
}
Status ShardManager::HandlePeer(uint64_t sender, std::string_view frame, std::string& response) {
  {
    std::lock_guard lock(admission_);
    if (!accepting_) return Error(KYTESTORE_UNAVAILABLE);
    ++active_;
    if (node_.metrics_port && runtime_.CurrentWorker() != kytestore::BlobSdkRuntime::kAnyWorker) ++runtime_calls_;
  }
  struct Handler {
    ShardManager& owner;  // Shutdown waits for the last suspended handler.
    ~Handler() {
      std::lock_guard lock(owner.admission_);
      if (!--owner.active_ && !owner.accepting_) owner.drained_.notify_one();
    }
  } handler{*this};
  return Receive(sender, frame, response);
}
Status ShardManager::Receive(uint64_t sender, std::string_view frame, std::string& response) {
  if (frame.starts_with(space::kQuery) || frame.starts_with(space::kReport))
    return ReceiveSpace(sender, frame, response);
  uint64_t target, source;
  if (!TakeGrant(frame, target, source)) {
    ++telemetry_.malformed;
    return Error(KYTESTORE_PROTOCOL_ERROR);
  }
  // Time the entire admission path, including unavailable and malformed
  // requests. Bypass timing completely when neither exporter nor tracing runs.
  const bool observe = node_.metrics_port || node_.trace_every;
  const auto start = observe ? Clock::now() : Clock::time_point{};
  auto result = ReceiveShard(
      sender, frame, shards_.size(), telemetry_,
      [&](uint16_t id) {
        auto local = Lookup(id);
        return local && local->backend.Fence() == target && local->backend.Live() ? local : nullptr;
      },
      [&](uint64_t peer) {
        uint64_t coordinator = 0, epoch = 0;
        auto route = routes_.Owner(0, coordinator, &epoch);
        return coordinator_fence_.Check(peer, source, route, coordinator, epoch);
      },
      [&](uint16_t, Service& service, bool trusted) { return service.Handle(frame, response, trusted, sender); });
  if (observe) {
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
    telemetry_.Observe(config_.options.namespace_id, info_.sdk_id, sender, frame, response, result, us,
                       node_.trace_every);
  }
  return result;
}
Status ShardManager::Call(uint16_t id, const Request& req, Reply& reply, uint64_t coordinator) {
  uint64_t owner = 0, epoch = 0;
  auto s = routes_.Owner(id, owner, &epoch);
  if (!s.ok()) return s.code == KYTESTORE_NOT_FOUND ? Error(KYTESTORE_UNAVAILABLE) : s;
  auto frame = EncodeForShard(id, req);
  BindGrant(frame, epoch, coordinator);
  std::string response;
  // Never consume a second listener worker to reach a colocated participant.
  // Use the same validation and FIFO, including the shard-zero sender check.
  s = owner == info_.sdk_id ? Receive(owner, frame, response) : components::PeerCall(peer_, owner, frame, response);
  if (s.ok() && !routes_.Matches(id, epoch)) return Error(KYTESTORE_UNAVAILABLE);
  return s.ok() ? DecodeReply(response, reply) : s;
}
void ShardManager::Notify() {
  for (unsigned n = 0; n < 16 && !notices_.empty(); ++n) {
    const auto& notice = notices_.front();
    auto s = peer_.PublishPosition(notice.id, notice.fence, notice.state);
    // A newer epoch has already superseded a delayed release.
    if (!s.ok() && s.code != KYTESTORE_CONFLICT) {
      std::fprintf(stderr, "NeoFS position pending shard=%u peer=%lu fence=%lu state=%u status=%d\n", notice.id,
                   info_.sdk_id, notice.fence, notice.state, s.code);
      return;
    }
    notices_.pop_front();
  }
}
void ShardManager::Retire(uint16_t id, bool announce) {
  std::shared_ptr<Shard> retired;
  {
    std::lock_guard lock(table_);
    retired.swap(shards_[id]);
  }
  retired->service.Stop();
  if (announce) notices_.push_back({id, retired->backend.Fence(), KYTESTORE_POSITION_RELEASED});
  ++telemetry_.retirements;
  std::fprintf(stderr, "NeoFS retiring shard=%u peer=%lu fence=%lu\n", id, info_.sdk_id, retired->backend.Fence());
  // A concurrent handler still holds its own reference. The MS grant stays
  // exclusive until that reference drains or the grant expires.
}
void ShardManager::Isolate(uint16_t id, uint64_t fence, const char* reason, kytestore_status_t error) {
  std::shared_ptr<Shard> retired;
  {
    std::lock_guard lock(table_);
    if (!isolation_.Block(id)) return;
    retired.swap(shards_[id]);
    if (retired) retired->backend.Invalidate();
  }
  // No table lock, no waiting on a remote directory confirmation. In-flight
  // handlers retain their own reference, including any outstanding WAL IO.
  if (retired) retired->service.Withdraw();
  notices_.push_back({id, fence, KYTESTORE_POSITION_WITHDRAWN});
  if (auto zero = Lookup(0)) zero->registry->Withdraw(id, fence);
  std::fprintf(stderr, "NeoFS shard isolated namespace=%u shard=%u peer=%lu fence=%lu reason=%s status=%d\n",
               config_.options.namespace_id, id, info_.sdk_id, fence, reason, error);
}
Status ShardManager::Mount(uint16_t id, bool preferred) {
  Config c = config_;
  c.shard = id;
  c.cache_pages = node_.CachePages(c.cache_pages, c.options.shard_count, preferred);
  uint64_t target = 0;
  auto selected = routes_.Candidate(id, target);
  if (!selected.ok()) return selected;
  if (target != info_.sdk_id) return Error(KYTESTORE_UNAVAILABLE);
  auto local = std::make_shared<Shard>(sdk_, leases_, c, helpers_, telemetry_.scheduling, wal_);
  local->backend.ObserveGC(telemetry_.gc);
  auto s = local->service.Start(
      info_.sdk_id,
      [this](Inode inode) {
        Reply reply;
        return Call(static_cast<uint16_t>(inode), {Op::CheckDirectory, inode}, reply);
      },
      [this, source = local.get()](uint16_t target, const Request& req, Reply& reply) {
        // The callback belongs to this Service. Never borrow the fence of a
        // later incarnation from the live shard table.
        return Call(target, req, reply, source->backend.Fence());
      });
  if (!s.ok()) {
    // A corrupt checkpoint identified after successful acquisition belongs
    // to this shard. Never quarantine an ordinary BUSY mount or a bootstrap
    // error from the shared SDK.
    if (local->backend.Live() && (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED))
      Isolate(id, local->backend.Fence(), "replay", s.code);
    return s;
  }
  // Acquiring the MS lease is the eviction barrier. Recheck placement after
  // potentially slow checkpoint replay, before publishing the service.
  selected = routes_.Candidate(id, target);
  if (!selected.ok()) return selected;
  if (target != info_.sdk_id || !local->service.Healthy()) return Error(KYTESTORE_UNAVAILABLE);
  if (!id)
    local->registry =
        std::make_unique<space::Registry>(c.options.shard_count, c.capacity_bytes, 3 * node_.space_report_ms);
  const auto fence = local->backend.Fence();
  s = peer_.PublishPosition(id, fence, KYTESTORE_POSITION_READY);
  // The response can be lost, membership can change or MS can expire
  // while CO is processing the update. Fail closed and retire that epoch.
  if (!s.ok() || !routes_.Candidate(id, target).ok() || target != info_.sdk_id || !local->service.Healthy()) {
    notices_.push_back({id, fence, KYTESTORE_POSITION_RELEASED});
    return Error(KYTESTORE_UNAVAILABLE);
  }
  if (!preferred) ++telemetry_.takeovers;
  next_report_ = {};
  local->maintain = Clock::now() + std::chrono::milliseconds(c.gc_ms ? c.gc_ms : 1000);
  {
    std::lock_guard lock(table_);
    shards_[id] = local;
  }
  std::printf(
      "NeoFS ready namespace=%u shard=%u/%u peer=%lu port=%u segment_bytes=%lu "
      "inlined_filesize_upper_limit=%u role=%s fence=%lu cache_pages=%u\n",
      c.options.namespace_id, id, c.options.shard_count, info_.sdk_id, info_.port, c.capacity,
      c.inlined_filesize_upper_limit, preferred ? "preferred" : "takeover", local->backend.Fence(), c.cache_pages);
  std::fflush(stdout);
  return {};
}
Status ShardManager::Reconcile() {
  Notify();
  auto& next = election_;
  auto s = next.Load(peer_, config_.options.shard_count);
  if (s.code == KYTESTORE_UNAVAILABLE) {
    // An expired snapshot cannot authorize a takeover. An old live lease
    // still protects the shard, but operators must see the stale placement.
    if (telemetry_.topology_ms.exchange(-1) != -1) {
      ++telemetry_.topology_losses;
      std::fprintf(stderr, "NeoFS nm_topology namespace=%u nm=%lu current=0 status=%d cause=%d\n",
                   config_.options.namespace_id, info_.sdk_id, s.code, s.cause_code);
    }
    return {};
  }
  if (!s.ok()) return s;
  for (auto id : node_.preferred)
    if (next.Registered(id) != info_.sdk_id) return Error(KYTESTORE_CLOSED);
  if (telemetry_.topology_ms.exchange(ShardLeases::Now()) == -1)
    std::fprintf(stderr, "NeoFS nm_topology namespace=%u nm=%lu current=1 status=0\n", config_.options.namespace_id,
                 info_.sdk_id);
  // Withdraw before trying new assignments. This also permits two live
  // temporary owners to exchange shards without waiting on each other.
  for (size_t i = 0; i < shards_.size(); ++i) {
    if (next.Owner(i).sdk_id == info_.sdk_id) continue;
    // Let Tick record a failed grant even when placement changed on the
    // same pass. A later vacancy must not resurrect this incarnation.
    if (shards_[i] && shards_[i]->service.Healthy()) Retire(i);
    retry_[i] = {};
  }
  const auto now = Clock::now();
  // Recheck membership and give GC a turn between recovery batches.
  unsigned mounts = 0;
  for (size_t i = 0; i < shards_.size() && mounts < 16; ++i) {
    if (shards_[i] || next.Owner(i).sdk_id != info_.sdk_id || isolation_.Blocked(i)) continue;
    const bool preferred = next.Preferred(i);
    // Let concurrent starters register their own slots before opening
    // temporary journals. A missing heartbeat alone never breaks an MS lease.
    if (!preferred && retry_[i] == Clock::time_point{}) retry_[i] = now + 3s;
    if (now < retry_[i]) continue;
    ++mounts;
    s = Mount(i, preferred);
    if (s.ok()) {
      retry_[i] = {};
      continue;
    }
    if (isolation_.Blocked(i)) continue;
    ++telemetry_.deferred;
    std::fprintf(stderr, "NeoFS mount deferred shard=%zu peer=%lu preferred=%d status=%d cause=%d\n", i, info_.sdk_id,
                 preferred, s.code, s.cause_code);
    // A returning preferred NM can see the previous owner's live MS grant.
    // Busy means wait for a real release or expiry. Never force-break it.
    if (s.code == KYTESTORE_CLOSED || (preferred && s.code != KYTESTORE_BUSY && s.code != KYTESTORE_UNAVAILABLE))
      return s;
    retry_[i] = Clock::now() + 1s;
  }
  return {};
}
void ShardManager::Maintain(uint16_t id, Shard& shard) {
  const auto now = Clock::now();
  bool more = false, contended = false;
  auto s = shard.service.Maintain(&more, &contended);
  if (runtime_.CurrentWorker() != kytestore::BlobSdkRuntime::kAnyWorker)
    telemetry_.maintenance.fetch_add(1, std::memory_order_relaxed);
  if (!s.ok()) ++telemetry_.maintenance_failures;
  if (!s.ok() && now >= shard.error_log) {
    std::fprintf(stderr, "NeoFS maintenance namespace=%u shard=%u status=%d cause=%d\n", config_.options.namespace_id,
                 id, s.code, s.cause_code);
    shard.error_log = now + 5s;
  }
  shard.maintain = Clock::now() +
                   (more ? (contended ? 20ms : 2ms) : std::chrono::milliseconds(config_.gc_ms ? config_.gc_ms : 1000));
}
Status ShardManager::Tick(std::chrono::milliseconds& delay) {
  if (auto error = leases_.Failure()) {
    std::fprintf(stderr, "NeoFS ownership lost shard=%u peer=%lu batch_status=%d\n", config_.shard, info_.sdk_id,
                 error);
    return Error(error);
  }
  if (Clock::now() >= refresh_) {
    auto s = Reconcile();
    if (!s.ok()) {
      std::fprintf(stderr, "NeoFS ownership lost shard=%u peer=%lu status=%d\n", config_.shard, info_.sdk_id, s.code);
      return s;
    }
    ScheduleReport();
    refresh_ = Clock::now() + 250ms;
  }
  auto deadline = Clock::now() + 100ms;
  due_.clear();
  size_t healthy = 0;
  uint16_t last = config_.shard;
  for (size_t i = 0; i < shards_.size(); ++i) {
    if (!shards_[i]) continue;
    if (!shards_[i]->service.Healthy()) {
      const auto error = shards_[i]->service.Failure();
      if (auto common = leases_.Failure(); common || !ShardIsolation::Local(error)) {
        std::fprintf(stderr, "NeoFS ownership lost shard=%zu peer=%lu status=%d batch_status=%d\n", i, info_.sdk_id,
                     error, common);
        return Error(common ? common : error);
      }
      auto& backend = shards_[i]->backend;
      last = i;
      Isolate(i, backend.Fence(), backend.Live() ? "journal" : "lease", error ? error : KYTESTORE_UNAVAILABLE);
      continue;
    }
    ++healthy;
    auto next = shards_[i]->maintain;
    if (next <= Clock::now())
      due_.push_back(i);
    else
      deadline = std::min(deadline, next);
  }
  if (isolation_.StopNode(healthy)) {
    std::fprintf(stderr, "NeoFS ownership lost shard=%u peer=%lu reason=no_healthy_shards\n", last, info_.sdk_id);
    return Error(KYTESTORE_UNAVAILABLE);
  }
  // Tick alone changes ownership. Join before reconciliation can retire
  // a shard. Borrow spare shared lanes without allocating a pool per shard.
  // A saturated process runs inline and always makes progress.
  if (!due_.empty()) {
    helpers_.Run(due_.size(), config_.read_parallelism, [&](size_t slot) {
      const auto id = due_[slot];
      Maintain(id, *shards_[id]);
    });
    for (auto id : due_) deadline = std::min(deadline, shards_[id]->maintain);
  }
  if (runtime_.CurrentWorker() != kytestore::BlobSdkRuntime::kAnyWorker)
    telemetry_.ticks.fetch_add(1, std::memory_order_relaxed);
  delay = std::max(1ms, std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()));
  return {};
}
}  // namespace neofs
