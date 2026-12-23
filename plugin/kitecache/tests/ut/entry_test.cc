#include <cassert>

#include "descriptor.h"
#include "kytestore/kitecache/kitecache.h"
#include "registration.h"
#include "resources.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static void ReaderBucketLimit() {
  Sdk sdk;
  KiteCache cache;
  KiteCacheOptions o;
  o.peer.advertise_ipv4 = 0x7f000001;
  o.run_as_read_follower = true;
  o.capacity_bytes = 1u << 20;
  // The default covers 64 buckets per reader, including the exact boundary across multiple shards.
  o.shard_count = 4;
  o.shard_ids = {0, 3};
  o.bucket_count = 128;
  std::string config;
  assert(cache.GetConfigJson(config).code == KYTESTORE_CLOSED);
  auto normalized = o;
  TopologyScope scope{};
  assert(Descriptor::Prepare(normalized, scope).ok());
  ResourcePlan plan;
  assert(SizeResources(normalized, {}, nullptr, plan).ok());
  config = ConfigJson(o, normalized, plan);
  assert(config.find(R"("name":"replica-count","value":"1")") != config.npos);
  assert(config.find(R"("name":"peer-read-only","value":"true")") != config.npos);
  assert(config.find(R"("name":"peer-route-cache-ms","value":"6000")") != config.npos);
  assert(cache.Initialize(sdk, o).code == KYTESTORE_CLOSED);
  o.bucket_count = 129;
  const auto over = cache.Initialize(sdk, o);
  assert(over.code == KYTESTORE_INVALID_ARGUMENT && over.message.find("65 buckets") != std::string::npos &&
         over.message.find("follower.max_open_buckets=64") != std::string::npos);

  o.shard_count = 3;
  o.bucket_count = 10;
  o.shard_ids = {2, 0};
  o.follower.max_open_buckets = 6;
  // Shard 0 owns four buckets, 1 and 2 own three each. Reject before any SDK access.
  auto s = cache.Initialize(sdk, o);
  assert(s.code == KYTESTORE_INVALID_ARGUMENT && s.message.find("7 buckets") != std::string::npos &&
         s.message.find("follower.max_open_buckets=6") != std::string::npos);
  assert(!cache.Info().sdk_id && !cache.DescriptorId().low);
  o.follower.fallback_to_writer = true;
  assert(cache.Initialize(sdk, o).code == KYTESTORE_INVALID_ARGUMENT);
  o.shard_ids = {1, 2};
  assert(cache.Initialize(sdk, o).code == KYTESTORE_CLOSED);
  o.shard_ids = {2, 0};
  o.follower.max_open_buckets = 7;
  assert(cache.Initialize(sdk, o).code == KYTESTORE_CLOSED);

  // Count huge assignments without constructing their bucket lists. Writers ignore reader limits.
  o.shard_count = 1;
  o.shard_ids = {0};
  o.bucket_count = UINT32_MAX;
  s = cache.Initialize(sdk, o);
  assert(s.code == KYTESTORE_INVALID_ARGUMENT && s.message.find("4294967295 buckets") != std::string::npos);
  o.run_as_read_follower = false;
  assert(cache.Initialize(sdk, o).code == KYTESTORE_CLOSED);
}

void EntryTests() {
  ReaderBucketLimit();
  Sdk blob;
  KiteCache cache;
  KiteCacheOptions options;
  EvictionStats stats;
  stats.rounds = 73;
  assert(cache.GetEvictionStats(stats).code == KYTESTORE_CLOSED && stats.rounds == 73);
  FollowerStats follower_stats;
  follower_stats.views = 73;
  assert(cache.GetFollowerStats(follower_stats).code == KYTESTORE_CLOSED && follower_stats.views == 73);
  assert(!options.run_as_read_follower && !options.peer.read_only);
  ShardSnapshot state;
  assert(cache.LocalShard(state).code == KYTESTORE_CLOSED);

  assert(KiteCache::BucketForKey("", 0) == UINT32_MAX && KiteCache::BucketForKey("hello", 128) == 11);
  assert(KiteCache::BucketForKey(std::string_view("a\0b", 3), 128) != KiteCache::BucketForKey("a", 128));
  assert(options.recovery_policy == RecoveryPolicy::kBestEffort);
  std::string bytes = "keep";
  bool found = true;
  TopologySnapshot snapshot;
  assert(cache.Topology(snapshot).code == KYTESTORE_CLOSED && !cache.DescriptorId().low);
  uint64_t route = 71;
  assert(cache.BucketOwner(0, route).code == KYTESTORE_CLOSED && route == 71);
  assert(cache.Get("k", bytes).code == KYTESTORE_CLOSED && bytes == "keep");
  assert(cache.Exist("k", found).code == KYTESTORE_CLOSED && found);
  assert(cache.Delete("k").code == KYTESTORE_CLOSED && cache.Touch("k", 50).code == KYTESTORE_CLOSED);
  assert(cache.Put("k", "v", 100).code == KYTESTORE_CLOSED && cache.Flush().code == KYTESTORE_CLOSED);
  options.peer.advertise_ipv4 = 0x7f000001;
  BucketUsage usage{10, 20, 60};
  assert(cache.GetBucketUsage(0, usage).code == KYTESTORE_CLOSED);
  assert(usage.user_written_bytes == 10 && usage.logical_bytes == 20 && usage.physical_bytes == 60);
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.capacity_bytes = 1;
  options.bucket_count = 1;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.shard_count = UINT16_MAX;
  options.shard_ids = {0};
  options.bucket_count = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.bucket_count = 1;
  options.wait_ms = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.wait_ms = 30000;
  options.peer.workers = 40;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.peer.workers = 0;
  assert(cache.Initialize(blob, options).code == KYTESTORE_CLOSED);
  for (bool follower : {false, true}) {
    auto local = options;
    local.run_as_read_follower = follower;
    local.shard_ids.clear();
    assert(cache.Initialize(blob, local).code == KYTESTORE_INVALID_ARGUMENT);
    local.shard_ids = {0, UINT16_MAX};
    assert(cache.Initialize(blob, local).code == KYTESTORE_INVALID_ARGUMENT);
    local.shard_ids = {1, 0, 1};
    assert(cache.Initialize(blob, local).code == KYTESTORE_INVALID_ARGUMENT);
    local.shard_ids = {UINT16_MAX - 1, 0, 7};
    assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
    assert(local.shard_ids.front() == UINT16_MAX - 1);
    TopologyScope scope{};
    assert(Descriptor::Prepare(local, scope).ok());
    assert(local.shard_ids == std::vector<uint16_t>({0, 7, UINT16_MAX - 1}) && bool(local.peer.read_only) == follower);
  }
  options.recovery_policy = static_cast<RecoveryPolicy>(77);
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.recovery_policy = RecoveryPolicy::kCleanStart;
  assert(cache.Initialize(blob, options).code == KYTESTORE_UNSUPPORTED);
  options.shard_count = 1;
  options.peer.read_only = true;
  assert(cache.Initialize(blob, options).code == KYTESTORE_INVALID_ARGUMENT);
  options.peer.read_only = false;
  assert(cache.Initialize(blob, options).code == KYTESTORE_CLOSED);
  assert(options.replica_type == ReplicaType::Replica && !options.replica_count);
  assert(!options.memtable_bytes && !options.max_memory_bytes);
  assert(options.blob_threshold_bytes == (16u << 10) && options.compression == Compression::kSnappy);
  // A closed Blob SDK distinguishes local validation errors from configurations that reach descriptor lookup.
  auto invalid = [&](const KiteCacheOptions& candidate) {
    assert(cache.Initialize(blob, candidate).code == KYTESTORE_INVALID_ARGUMENT && !cache.DescriptorId().low);
  };
  {
    KiteCacheOptions reader = options;
    reader.run_as_read_follower = true;
    auto& follower = reader.follower;
    assert(follower.refresh_interval_ms == 1000 && follower.max_staleness_ms == 5000 &&
           follower.max_open_buckets == 64 && !follower.fallback_to_writer);
    invalid(reader);  // Follower mode implies read-only even when the caller did not set the peer flag.
    reader.recovery_policy = RecoveryPolicy::kBestEffort;
    follower.refresh_interval_ms = 0;
    invalid(reader);
    follower.refresh_interval_ms = follower.max_staleness_ms + 1;
    invalid(reader);
    follower.refresh_interval_ms = follower.max_staleness_ms;
    follower.max_open_buckets = 0;
    invalid(reader);
    follower.max_open_buckets = 1;
    follower.fallback_to_writer = true;
    assert(cache.Initialize(blob, reader).code == KYTESTORE_CLOSED && !reader.peer.read_only);
    TopologyScope scope{};
    assert(Descriptor::Prepare(reader, scope).ok() && reader.peer.read_only);
  }
  KiteCacheOptions local = options;
  for (auto field : {&EvictionOptions::interval_ms, &EvictionOptions::buckets_per_round,
                     &EvictionOptions::keys_per_batch, &EvictionOptions::low_watermark_percent}) {
    local.eviction = {};
    local.eviction.*field = 0;
    invalid(local);
  }
  for (auto field : {&KiteCacheOptions::l0_file_trigger, &KiteCacheOptions::compaction_threads}) {
    local = options;
    local.*field = 0;
    if (field == &KiteCacheOptions::l0_file_trigger) invalid(local);
    local.*field = 65536;
    invalid(local);
  }
  assert(options.sst_bytes == (128u << 20) && options.num_levels == 4);
  local = options;
  local.num_levels = 1;
  invalid(local);
  local.num_levels = 17;
  invalid(local);
  local = options;
  local.sst_bytes = 65535;
  invalid(local);
  local.sst_bytes = (64ULL << 30) + 1;
  invalid(local);
  local = options;
  local.compression = static_cast<Compression>(123);
  invalid(local);
  local = options;
  local.compaction_threads = 129;
  invalid(local);
  local.compaction_threads = 1;
  local.num_levels = 3;
  local.sst_bytes = 64u << 10;
  local.compression = Compression::kNone;
  assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  assert(options.l0_file_trigger == 8 && !options.compaction_threads &&
         options.eviction.delete_flush_interval_ms == 30000);
  local = options;
  local.eviction.keys_per_batch = 65537;
  invalid(local);
  local.eviction.keys_per_batch = 65536;
  local.eviction.high_watermark_percent = 101;
  invalid(local);
  local.eviction.high_watermark_percent = local.eviction.low_watermark_percent;
  invalid(local);
  --local.eviction.high_watermark_percent;
  invalid(local);
  local.eviction.high_watermark_percent = 100;
  local.eviction.delete_flush_interval_ms = 0;
  assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  local = options;
  local.memtable_bytes = (64u << 10) - 1;
  invalid(local);
  local.memtable_bytes = 64u << 10;
  local.max_memory_bytes = (4u << 20) - 1;
  invalid(local);
  local.max_memory_bytes = 4u << 20;
  local.blob_threshold_bytes = 0;
  assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  local.memtable_bytes = local.max_memory_bytes / 2 + 1;
  invalid(local);
  local = options;
  local.max_memory_bytes = UINT64_MAX;
  invalid(local);
  local = options;
  local.blob_threshold_bytes = UINT64_MAX;
  invalid(local);
  local = options;
  for (uint16_t copies : {1, 2, 3, 10, 64}) {
    local.replica_count = copies;
    assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  }
  local.replica_count = 65;
  invalid(local);
  local.replica_count = 1;
  local.ec = {2, 1, 0};
  invalid(local);
  local.replica_type = ReplicaType::EcAw;
  invalid(local);
  local.replica_count = 0;
  for (const auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    local.replica_type = type;
    for (const auto ec : {EcLayout{1, 1, 0}, EcLayout{2, 0, 0}, EcLayout{2, 3, 0}, EcLayout{63, 2, 0},
                          EcLayout{2, 1, 3}, EcLayout{2, 1, 32u << 20}}) {
      local.ec = ec;
      invalid(local);
    }
    local.ec = {};
    assert(cache.Initialize(blob, local).code == KYTESTORE_CLOSED);
  }
  local.replica_type = static_cast<ReplicaType>(2);
  invalid(local);
  cache.Close();
  cache.Close();
}
}  // namespace kytestore::kitecache::tests
