#include <system_error>

#include "descriptor.h"
#include "shard/shard.h"
namespace kytestore::kitecache {
struct KiteCache::Instance {
  ~Instance() {
    if (shard) shard->Stop();  // Reject new peer requests and flush before leaving the RS membership.
  }
  std::unique_ptr<Shard> shard;  // Owns the local serving set and lease.
  PeerConnection peer;           // Destroyed before the shard, after its last callback returns.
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
Status KiteCache::GetMetricsText(std::string& text) const {
  return instance_ ? instance_->shard->Describe(text) : Status{KYTESTORE_CLOSED};
}
Status KiteCache::GetBucketUsage(uint32_t bucket_id, BucketUsage& usage) const {
  return instance_ ? instance_->shard->Usage(bucket_id, usage) : Status{KYTESTORE_CLOSED};
}
Status KiteCache::Initialize(const Sdk& sdk, const KiteCacheOptions& requested) try {
  if (instance_) return {KYTESTORE_ALREADY_EXISTS, "cache handle is already open"};
  KiteCacheOptions o = requested;
  TopologyScope scope{};
  auto s = Descriptor::Prepare(o, scope);
  if (!s.ok()) return s;
  auto next = std::make_unique<Instance>();
  s = Descriptor(sdk, scope, o).Open(next->descriptor);
  if (!s.ok()) return s;
  // Only peers that agree on the namespace configuration may join this instance.
  std::string identity;
  s = FormatBlobId(next->descriptor, identity);
  if (!s.ok()) return s;
  next->shard = std::make_unique<Shard>(sdk, next->peer, o, std::move(identity));
  const uint8_t capabilities = o.run_as_read_follower ? kPublishedReader : 0;
  s = next->peer.OpenWithBackgroundRoutes(
      sdk, scope, o.peer,
      [shard = next->shard.get()](uint64_t source, std::string_view req, std::string& out) {
        return shard->Handle(source, req, out);
      },
      ShardPlacement{std::move(o.shard_ids), !o.takeover_vacant_shards, capabilities});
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
Status KiteCache::ReassignBuckets(uint64_t expected, std::string_view id, const std::vector<BucketMove>& changes,
                                  uint64_t& revision) const {
  return instance_ ? instance_->shard->Move(expected, id, changes, revision) : Status{KYTESTORE_CLOSED};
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
