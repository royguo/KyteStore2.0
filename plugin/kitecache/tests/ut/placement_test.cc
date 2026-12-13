#include <algorithm>
#include <cassert>
#include <random>

#include "descriptor.h"
#include "shard/ownership.h"
#include "shard/plan.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static void ElectionMatrix() {
  // Exhaustively exercise vacant, shard-only and takeover-enabled elections, including a missing shard zero.
  Plan plan;
  unsigned combinations = 1;
  for (unsigned shards = 1; shards <= 9; ++shards) {
    KiteCacheOptions options;
    options.shard_count = shards;
    options.bucket_count = shards * 9 + 2;
    std::vector<TopologyMember> writers(shards);
    combinations *= 3;
    for (unsigned pattern = 0; pattern < combinations; ++pattern) {
      std::vector<unsigned> eligible;
      for (unsigned i = 0, code = pattern; i < shards; ++i, code /= 3) {
        writers[i].sdk_id = code % 3 ? 731 + i : 0;
        writers[i].shard_only = code % 3 == 1;
        if (code % 3 == 2) eligible.push_back(i);
      }
      plan.Place(writers);
      std::vector<uint32_t> visits(options.bucket_count);
      for (unsigned shard = 0; shard < shards; ++shard) {
        const auto held = plan.Select(options, shard);
        assert(std::is_sorted(held.begin(), held.end()));
        if (!writers[shard].sdk_id) assert(held.empty());
        for (uint32_t id : held) {
          assert(id < options.bucket_count && plan.Route(id, shards) == shard);
          if (writers[id % shards].sdk_id || writers[shard].shard_only) assert(id % shards == shard);
          ++visits[id];
        }
      }
      size_t next = 0;
      for (uint32_t id = 0; id < options.bucket_count; ++id) {
        unsigned owner = id % shards;
        if (!writers[owner].sdk_id && !eligible.empty()) owner = eligible[next++ % eligible.size()];
        assert(plan.Route(id, shards) == owner);
        assert(visits[id] == (writers[owner].sdk_id ? 1u : 0u));
      }
      assert(plan.Select(options, shards).empty());
    }
  }
}

static void ReaderPlacement() {
  const auto reader = [](uint64_t id, bool limit) {
    TopologyMember member{};
    member.sdk_id = id;
    member.shard_only = limit;
    member.read_only = member.pinned = 1;
    member.capabilities = kPublishedReader;
    return member;
  };
  ReadRoutes empty(1);
  empty.Finish(9);
  assert(!empty.Local(0) && !empty.Choose(0, 0, 1) && !empty.Choose(1, 42, 0));
  assert(empty.Choose(0, 42, UINT64_MAX) == 42);
  ReadRoutes partial(6);
  auto proxy = reader(1, false);
  proxy.capabilities = 0;
  partial.Add(proxy, {0, 1, 2, 3, 4, 5});
  auto writer = reader(2, false);
  writer.read_only = 0;
  partial.Add(writer, {0, 1, 2, 3, 4, 5});
  partial.Add(reader(3, true), {0, 2});
  partial.Add(reader(4, false), {0, 2});
  partial.Add(reader(5, false), {1});
  partial.Finish(4);
  for (unsigned i = 0; i < 6; ++i) assert(partial.Local(i) == (i != 1 && i != 4));
  for (uint64_t turn = 0; turn < 150; ++turn) {
    assert(partial.Choose(0, 2, turn) == std::vector<uint64_t>({3, 4, 2})[turn % 3]);
    assert(partial.Choose(2, 0, turn) == 3 + turn % 2);
    assert(partial.Choose(3, 0, turn) == 4 && partial.Choose(4, 0, turn) == 5);
  }
  ReadRoutes all(3);
  auto every = reader(6, false);
  every.pinned = 0;
  all.Add(reader(4, false), {1});
  all.Add(every, {0});
  all.Finish(6);
  assert(all.Local(0) && all.Local(1) && all.Local(2));
  assert(all.Choose(1, 0, 0) == 4 && all.Choose(1, 0, 1) == 6 && all.Choose(2, 0, 0) == 6);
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

void PlacementTests() {
  ElectionMatrix();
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
