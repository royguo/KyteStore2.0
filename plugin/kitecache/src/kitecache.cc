#include <system_error>

#include "descriptor.h"
#include "registration.h"
#include "resources.h"
#include "shard/shard.h"
namespace kytestore::kitecache {
struct KiteCache::Instance {
  ~Instance() {
    if (shard) shard->Stop();  // Reject new peer requests and flush before leaving the Coordinator membership.
  }
  // Reverse destruction order drains Peer callbacks, then releases buckets, then the managed SDK.
  std::unique_ptr<Sdk> owned;    // Empty when the application supplies a live SDK.
  BlobSdkRuntime runtime;        // Retains the one scheduler used by this SDK for local metrics.
  ResourcePlan plan;             // Applied resource limits, independent of persistent cache geometry.
  std::unique_ptr<Shard> shard;  // Owns the local serving set and lease.
  PeerConnection peer;           // Destroyed before the shard, after its last callback returns.
  std::string config_json;       // Resolved startup options for this handle only.
  BlobId descriptor{};           // Immutable MS-published cache configuration.
};
KiteCache::KiteCache() = default;
KiteCache::~KiteCache() = default;
void KiteCache::Close() { instance_.reset(); }
PeerInfo KiteCache::Info() const { return instance_ ? instance_->peer.Info() : PeerInfo{}; }
BlobId KiteCache::DescriptorId() const { return instance_ ? instance_->descriptor : BlobId{}; }
Status KiteCache::Topology(TopologySnapshot& snapshot) const {
  return instance_ ? instance_->peer.CachedTopology(snapshot) : Status{KYTESTORE_CLOSED};
}
Status KiteCache::BucketOwner(uint32_t id, uint64_t& sdk_id) const {
  return instance_ ? instance_->shard->BucketOwner(id, sdk_id) : Status{KYTESTORE_CLOSED};
}
Status KiteCache::GetEvictionStats(EvictionStats& stats) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  stats = instance_->shard->Stats();
  return {};
}
Status KiteCache::GetHouseCleanerStats(HouseCleanerStats& stats) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  stats = instance_->shard->CleaningStats();
  return {};
}
Status KiteCache::GetFollowerStats(FollowerStats& stats) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  stats = instance_->shard->Following();
  return {};
}
Status KiteCache::GetConfigJson(std::string& text) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  text = instance_->config_json;
  return {};
}
Status KiteCache::GetMetricsText(std::string& text) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  BlobSdkRuntime::Stats stats{};
  auto s = instance_->runtime.GetStats(stats);
  return s.ok() ? instance_->shard->Describe(instance_->plan, stats, text) : s;
}
Status KiteCache::GetBucketUsage(uint32_t bucket_id, BucketUsage& usage) const {
  return instance_ ? instance_->shard->Usage(bucket_id, usage) : Status{KYTESTORE_CLOSED};
}
Status KiteCache::PlanResources(const KiteCacheOptions& requested, ResourcePlan& out) try {
  auto options = requested;
  TopologyScope scope{};
  auto s = Descriptor::Prepare(options, scope);
  return s.ok() ? SizeResources(options, AvailableResources(), nullptr, out) : s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}
Status KiteCache::GetResourcePlan(ResourcePlan& out) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  out = instance_->plan;
  return {};
}
Status KiteCache::Initialize(std::string_view endpoints, const KiteCacheOptions& requested) {
  return Open(nullptr, endpoints, requested);
}
Status KiteCache::Initialize(const Sdk& sdk, const KiteCacheOptions& requested) { return Open(&sdk, {}, requested); }
Status KiteCache::Open(const Sdk* borrowed, std::string_view endpoints, const KiteCacheOptions& requested) try {
  if (instance_) return {KYTESTORE_ALREADY_EXISTS, "cache handle is already open"};
  KiteCacheOptions o = requested;
  TopologyScope scope{};
  auto s = Descriptor::Prepare(o, scope);
  if (!s.ok()) return s;
  auto next = std::make_unique<Instance>();
  // Validate before touching the namespace. An existing runtime cannot shrink once it has started.
  BlobSdkRuntime::Stats stats{};
  if (borrowed) {
    s = borrowed->GetRuntime(next->runtime);
    if (s.ok()) s = next->runtime.GetStats(stats);
    if (!s.ok()) return s;
  }
  s = SizeResources(o, AvailableResources(), borrowed ? &stats.plan : nullptr, next->plan);
  if (!s.ok()) return s;
  if (!borrowed) {
    next->owned = std::make_unique<Sdk>();
    s = next->owned->Initialize(BlobOptions(endpoints, next->plan));
    if (s.ok()) s = next->owned->GetRuntime(next->runtime);
    if (s.ok()) s = next->runtime.GetStats(stats);
    if (!s.ok()) return s;
    const auto& expected = next->plan.blob;
    if (stats.plan.max_memory_bytes != expected.max_memory_bytes || stats.plan.io_threads != expected.io_threads ||
        stats.plan.max_inflight_rpcs != expected.max_inflight_rpcs)
      return {KYTESTORE_INVALID_ARGUMENT, "Blob runtime limits differ from the KiteCache resource plan"};
    next->plan.blob = stats.plan;
  }
  const auto& sdk = borrowed ? *borrowed : *next->owned;
  next->config_json = ConfigJson(requested, o, next->plan);
  s = Descriptor(sdk, scope, o).Open(next->descriptor);
  if (!s.ok()) return s;
  // Only peers that agree on the namespace configuration may join this instance.
  std::string identity;
  s = FormatBlobId(next->descriptor, identity);
  if (!s.ok()) return s;
  next->shard = std::make_unique<Shard>(sdk, next->peer, o, std::move(identity), next->plan.max_calls);
  s = next->peer.OpenWithBackgroundRoutes(
      sdk, scope, o.peer,
      [shard = next->shard.get()](uint64_t source, std::string_view req, std::string& out) {
        return shard->Handle(source, req, out);
      },
      ShardPlacement{std::move(o.shard_ids)});
  if (s.ok()) s = next->shard->Start(next->peer.Info());
  if (s.ok()) instance_ = std::move(next);
  return s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
} catch (const std::system_error&) {
  return {KYTESTORE_UNAVAILABLE};
}
Status KiteCache::LocalShard(ShardSnapshot& snapshot) const {
  return instance_ ? instance_->shard->Snapshot(snapshot) : Status{KYTESTORE_CLOSED};
}
Status KiteCache::Put(std::string_view key, std::string_view value, uint64_t ttl) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string unused;
  return instance_->shard->Apply({Operation::Put, key, value, ttl}, unused);
}
Status KiteCache::Get(std::string_view key, std::string& value) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  return instance_->shard->Apply({Operation::Get, key}, value);
}
Status KiteCache::Delete(std::string_view key) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string unused;
  return instance_->shard->Apply({Operation::Delete, key}, unused);
}
Status KiteCache::Exist(std::string_view key, bool& found) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string result;
  auto s = instance_->shard->Apply({Operation::Exist, key}, result);
  if (s.ok()) {
    if (result != "0" && result != "1") return {KYTESTORE_PROTOCOL_ERROR};
    found = result == "1";
  }
  return s;
}
Status KiteCache::Touch(std::string_view key, uint64_t ttl) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string unused;
  return instance_->shard->Apply({Operation::Touch, key, {}, ttl}, unused);
}
Status KiteCache::Flush() const { return instance_ ? instance_->shard->Flush() : Status{KYTESTORE_CLOSED}; }
}  // namespace kytestore::kitecache
