#include <algorithm>
#include <cassert>
#include <random>

#include "descriptor.h"
#include "shard/ownership.h"
#include "shard/plan.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static void ReaderPlacement() {
  ReadRoutes routes(UINT16_MAX);
  TopologyMember m{};
  m.read_only = 1;
  for (uint64_t id = 1; id <= 7; ++id) {
    m.sdk_id = id;
    routes.Add(m, {0, static_cast<uint16_t>(id), UINT16_MAX - 1});
  }
  // Every complete round covers each subscribed reader once, with or without a writer.
  for (uint64_t turn = 0; turn < 560; ++turn) {
    assert(routes.Choose(0, 8, turn) == turn % 8 + 1);
    assert(routes.Choose(UINT16_MAX - 1, 0, turn) == turn % 7 + 1);
    assert(routes.Choose(5, 0, turn) == 5);
    assert(!routes.Choose(8, 0, turn));
    assert(routes.Choose(8, 99, turn) == 99);
  }
  assert(!routes.Choose(UINT16_MAX, 42, 0));
  LeaseWindow first(900), second(900);
  first.Begin(100);
  second.Begin(100);
  first.Revoke();
  assert(!first.Extend(200, 201) && !first.Live(202));
  assert(second.Extend(200, 201) && second.Live(900));
}

static void StableHash() {
  std::mt19937_64 rng(0xda79);
  for (int n = 0; n < 4096; ++n) {
    std::string key(rng() % 256, '\0');
    uint64_t expected = 14695981039346656037ULL;
    for (char& ch : key) {
      ch = static_cast<char>(rng());
      expected ^= static_cast<unsigned char>(ch);
      expected *= 1099511628211ULL;
    }
    for (auto count : {1u, 3u, 65535u, UINT32_MAX}) assert(KiteCache::BucketForKey(key, count) == expected % count);
  }
}

static void DescriptorLimits() {
  KiteCacheOptions base;
  base.capacity_bytes = UINT64_MAX;
  base.shard_count = UINT16_MAX;
  base.shard_ids = {0};
  base.bucket_count = UINT32_MAX;
  base.peer.advertise_ipv4 = 0x7f000001;
  base.namespace_id = 0;
  TopologyScope scope{};
  for (uint16_t count : {0, 1, 2, 3, 10, 64}) {
    auto local = base;
    local.replica_count = count;
    assert(Descriptor::Prepare(local, scope).ok());
    assert(scope.namespace_id == 1 && scope.group == "kitecache" && scope.shard_count == UINT16_MAX);
    assert(local.replica_count == (count ? count : 1));
    assert(Descriptor::Prepare(local, scope).ok());
  }
  for (auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    auto local = base;
    local.replica_type = type;
    assert(Descriptor::Prepare(local, scope).ok());
    assert(local.ec.data_units == 8 && local.ec.parity_units == 3 && !local.replica_count);
    local.replica_count = 1;
    assert(Descriptor::Prepare(local, scope).code == KYTESTORE_INVALID_ARGUMENT);
  }
  auto local = base;
  local.memtable_bytes = 64ULL << 30;
  local.max_memory_bytes = local.memtable_bytes * 2;
  local.sst_bytes = local.memtable_bytes;
  local.l0_file_trigger = UINT16_MAX;
  local.compaction_threads = 128;
  assert(Descriptor::Prepare(local, scope).ok());
  --local.max_memory_bytes;
  assert(Descriptor::Prepare(local, scope).code == KYTESTORE_INVALID_ARGUMENT);
}

static void StripeSizes() {
  // Count before allocating the reader's fixed list. Match the independent modulo used for routing.
  for (uint16_t shards = 1; shards <= 19; ++shards) {
    for (uint32_t buckets = 1; buckets < 65; ++buckets) {
      std::vector<std::vector<uint32_t>> expected(shards);
      for (uint32_t id = 0; id < buckets; ++id) expected[id % shards].push_back(id);
      for (uint16_t role = 0; role < shards; ++role) {
        assert(Plan::StripeSize(role, shards, buckets) == expected[role].size());
        assert(Plan::Stripe(role, shards, buckets) == expected[role]);
      }
    }
  }
  assert(!Plan::StripeSize(0, 0, 1) && !Plan::StripeSize(3, 3, 5));
  assert(Plan::StripeSize(0, 1, UINT32_MAX) == UINT32_MAX);
  assert(Plan::StripeSize(UINT16_MAX - 1, UINT16_MAX, UINT32_MAX) == 65537);
}

void PlacementTests() {
  StripeSizes();
  ReaderPlacement();
  StableHash();
  DescriptorLimits();
  LeaseWindow lease(900);
  for (uint64_t i = 1; i < 200; ++i) {
    const uint64_t start = i * 10000;
    lease.Begin(start);
    assert(lease.Live(start + 799));
    assert(!lease.Extend(start + 10, start + 800));
    assert(!lease.Live(start + 1));
    lease.Begin(start + 1000);
    lease.Revoke();
    assert(!lease.Extend(start + 1100, start + 1101) && !lease.Live(start + 1101));
  }
}
}  // namespace kytestore::kitecache::tests
