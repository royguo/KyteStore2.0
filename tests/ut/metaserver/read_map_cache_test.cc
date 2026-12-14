#include <barrier>
#include <cassert>
#include <thread>

#include "ut/common/active_group_fixture.h"
#include "ut/common/read_map_snapshot.h"

namespace kytestore::tests::read_map_cache {
using namespace meta_fixture;

static BlobRecord LoadBlob(Fixture& f, BlobId id) {
  std::optional<StoreRow> row;
  RequireCatalogSuccess(f.store.ReadOne(f.call, {Table::Blob, id.low}, row));
  return std::get<BlobRecord>(*row);
}

static void AuthorityAndBypass() {
  Fixture f;
  const auto id = f.SeedSealedGroup("authority");
  const auto initial = f.store.mapping_scans.load();
  BlobReadMap first, next;
  RequireCatalogSuccess(f.a->OpenRead(f.call, id, first));
  const auto group = first.blocks.front().groups.front().group_id;
  const auto uid = first.blocks.front().unique_ids.front();
  first.blocks.front().unique_ids.front() = 0;
  RequireCatalogSuccess(f.a->OpenRead(f.call, id, next));
  assert(next.Valid(id) && next.blocks.front().unique_ids.front() == uid && f.store.mapping_scans == initial + 1);
  // Each MS has its own candidate. Even a warm hit must check the store and reject expired or foreign calls.
  RequireCatalogSuccess(f.b->OpenRead(f.call, id, next));
  assert(f.store.mapping_scans == initial + 2);
  f.faults.Once("ms.store.read", KYTESTORE_UNAVAILABLE);
  assert(f.a->OpenRead(f.call, id, next).code == KYTESTORE_UNAVAILABLE);
  assert(f.a->OpenRead({7, 0}, id, next).code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(f.a->OpenRead({8, 1'000'000}, id, next).code == KYTESTORE_CLUSTER_MISMATCH);
  assert(f.a->OpenRead(f.call, {8, id.low}, next).code == KYTESTORE_INVALID_ARGUMENT);
  // Force a fresh route after a data fault. A broken Mapping must fail even with a matching stamp.
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Erase({Table::Mapping, id.low});
    return {};
  }));
  const ReadMapStamp stamp{id, 0, next.info.eof, next.info.map_version};
  bool same = true;
  assert(f.a->ReadMapIfChanged(f.call, stamp, next, same, true).code == KYTESTORE_CORRUPTION && !same);
  assert(f.a->OpenRead(f.call, id, next).code == KYTESTORE_CORRUPTION);
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put({Table::Mapping, id.low}, group);
    return {};
  }));
  RequireCatalogSuccess(f.a->OpenRead(f.call, id, next));
  assert(next.Valid(id) && next.info.eof == 4096);
  const auto metrics = f.a->WorkMetricsText();
  assert(metrics.find("read_map_cache_lookups_total{result=\"hit\"} 1") != metrics.npos);
  assert(metrics.find("read_map_cache_lookups_total{result=\"bypass\"} 1") != metrics.npos);

  Decision<AdoptedEnd> end;
  RequireCatalogSuccess(f.b->TruncateBlob(f.Mut(), id, 1024, f.Guard(id), end));
  RequireCatalogSuccess(f.a->ReadMapIfChanged(f.call, stamp, next, same));
  assert(!same && next.info.eof == 1024 && next.info.map_version > stamp.map_version);
  assert(f.a->WorkMetricsText().find("read_map_cache_lookups_total{result=\"stale\"} 1") != std::string::npos);
  Decision<std::monostate> removed;
  RequireCatalogSuccess(f.b->DeleteBlob(f.Mut(), id, removed));
  assert(f.a->OpenRead(f.call, id, next).code == KYTESTORE_NOT_FOUND);
  const auto replacement = f.SeedSealedGroup("authority");
  assert(replacement.low != id.low);
  RequireCatalogSuccess(f.a->OpenRead(f.call, replacement, next));
  assert(next.Valid(replacement) && next.info.eof == 4096);
}

static void ExcludedBinding() {
  Fixture f;
  const auto id = f.SeedSealedGroup("excluded");
  RequireCatalogSuccess(f.Pump());
  ReplicaSlot slot;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    const auto key = tx.Required<uint64_t>({Table::Mapping, id.low});
    auto group = tx.Required<GroupRecord>({Table::Group, key});
    slot = group.chunk.plan.replicas[0];
    group.chunk.eligible_slots &= ~uint64_t{1};
    group.chunk.plan.replicas[0].unique_id = 0;
    tx.Put({Table::Group, key}, std::move(group));
    return {};
  }));
  BlobReadMap old, fresh;
  RequireCatalogSuccess(f.a->OpenRead(f.call, id, old));
  assert(!old.Locate(0, 1).Source(0).uid);
  const auto observation = f.chunks.Observe(slot);
  const auto disk = f.coordinator.SessionFor(slot.target);
  uint64_t accepted = 0;
  RequireCatalogSuccess(f.b->ReportReplicaState(f.call, disk, 1, {&observation, 1}, accepted));
  RequireCatalogSuccess(f.a->OpenRead(f.call, id, fresh));
  assert(fresh.info.map_version > old.info.map_version && fresh.Locate(0, 1).Source(0).uid == slot.unique_id);
  assert(fresh.Locate(0, 1).eligible_slots == old.Locate(0, 1).eligible_slots);
  RequireCatalogSuccess(f.b->ReportReplicaState(f.call, disk, 2, {&observation, 1}, accepted));
  BlobReadMap same;
  RequireCatalogSuccess(f.a->OpenRead(f.call, id, same));
  assert(same.info.map_version == fresh.info.map_version);
}

static void BudgetAndRevision() {
  Fixture f;
  const auto id = f.SeedSealedGroup("lru");
  auto blob = LoadBlob(f, id);
  BlobReadMap one, out;
  RequireCatalogSuccess(f.a->OpenRead(f.call, id, one));
  ReadMapCache size(1 << 20);
  size.Publish(one, 1);
  const auto charge = size.Used();
  assert(charge > sizeof(BlobReadMap));
  ReadMapCache small(charge - 1);
  small.Publish(one, 1);
  assert(!small.Used() && !small.Lookup(blob, out));
  ReadMapCache cache(charge * 2);
  cache.Publish(one, 1);
  assert(cache.Lookup(blob, out));
  auto two = one, three = one;
  two.info.blob.low ^= UINT64_C(1) << 48;
  ++three.info.blob.high;
  auto other = blob;
  other.state.blob = two.info.blob;
  assert(!cache.Lookup(other, out));
  cache.Publish(two, 1);
  assert(cache.Lookup(blob, out));
  cache.Publish(three, 1);
  assert(cache.Used() <= charge * 2 && !cache.Lookup(other, out));
  other.state.blob = three.info.blob;
  assert(cache.Lookup(other, out) && out.Valid(three.info.blob));

  // A late publication and a late lookup from an older snapshot cannot replace or evict a newer map.
  auto newer = one;
  ++newer.info.map_version;
  cache.Publish(newer, 1);
  cache.Publish(one, 1);
  assert(!cache.Lookup(blob, out));
  blob.state.map_version = newer.info.map_version;
  assert(cache.Lookup(blob, out) && out.info.map_version == newer.info.map_version);
  for (int i = 0; i != 6; ++i) {
    auto changed = blob;
    if (i == 0) ++changed.state.capacity_bytes;
    if (i == 1) ++changed.state.first_valid_offset;
    if (i == 2) --changed.state.sealed_prefix_end;
    if (i == 3) ++changed.state.replica_count;
    if (i == 4) changed.state.replica_type = ReplicaType::EcAw;
    if (i == 5) ++changed.state.ec.parity_units;
    assert(!cache.Lookup(changed, out));
    cache.Publish(newer, 1);
  }
  auto blocked = blob;
  blocked.pending = StoreKey{Table::Operation, 42};
  assert(!cache.Lookup(blocked, out));
  blocked.pending.reset();
  blocked.recovering = true;
  assert(!cache.Lookup(blocked, out));
  blocked.recovering = false;
  blocked.active = 42;
  assert(cache.Lookup(blocked, out) && out.info.eof == blocked.state.sealed_prefix_end);
  blocked.active = 0;
  blocked.deleted = true;
  assert(!cache.Lookup(blocked, out));

  f.options.read_map_cache_bytes = 0;
  f.Restart();
  const auto scans = f.store.mapping_scans.load();
  for (int i = 0; i < 2; ++i) RequireCatalogSuccess(f.a->OpenRead(f.call, id, out));
  assert(f.store.mapping_scans == scans + 2);
}

// Dispatch a second MS between the end of the read callback and acceptance of that snapshot.
// The real store can reject a read at this point if it has lost primary authority.
class SnapshotStore final : public MetadataStore {
 public:
  explicit SnapshotStore(MetadataStore& source) : source_(source) {}
  Status ReserveIds(const Call& c, IdKind kind, uint64_t count, IdRange& ids) override {
    return source_.ReserveIds(c, kind, count, ids);
  }
  Status Run(const Call& c, bool write, const std::function<Status(Transaction&)>& fn) override {
    return source_.Run(c, write, fn);
  }
  Status ReadMapSnapshot(const Call& c, const std::function<Status(Transaction&)>& fn) override {
    auto s = source_.ReadMapSnapshot(c, fn);
    if (s.ok() && after) return std::exchange(after, {})();
    return s;
  }
  std::function<Status()> after;  // One-shot callback after the store has released its transaction.

 private:
  MetadataStore& source_;
};

static void LateSnapshot() {
  Fixture f;
  const auto id = f.SeedSealedGroup("snapshot-race");
  SnapshotStore store(f.store);
  Service reader(f.call.cluster_id, store, f.coordinator, f.chunks, f.options);
  const auto before = f.store.mapping_scans.load();
  BlobReadMap old, current;
  store.after = [] { return Status{KYTESTORE_UNAVAILABLE, "primary changed"}; };
  assert(reader.OpenRead(f.call, id, old).code == KYTESTORE_UNAVAILABLE && old.blocks.empty());
  store.after = [&] {
    Decision<AdoptedEnd> end;
    RequireCatalogSuccess(f.b->TruncateBlob(f.Mut(), id, 2048, f.Guard(id), end));
    RequireCatalogSuccess(reader.OpenRead(f.call, id, current));
    assert(current.info.eof == 2048);
    return Status{};
  };
  RequireCatalogSuccess(reader.OpenRead(f.call, id, old));
  assert(old.info.eof == 4096 && old.info.map_version < current.info.map_version);
  assert(f.store.mapping_scans >= before + 3);
  const auto scans = f.store.mapping_scans.load();
  RequireCatalogSuccess(reader.OpenRead(f.call, id, current));
  assert(current.info.eof == 2048 && f.store.mapping_scans == scans);
  // A caller with a matching stamp must not receive confirmation if the read is rejected.
  store.after = [] { return Status{KYTESTORE_UNAVAILABLE, "authority lost"}; };
  bool same = true;
  const ReadMapStamp stamp{id, current.info.first, current.info.eof, current.info.map_version};
  assert(reader.ReadMapIfChanged(f.call, stamp, old, same).code == KYTESTORE_UNAVAILABLE && !same);
  assert(old.info.eof == 4096);
}

static void GrowingPrefix() {
  Fixture f;
  const auto id = f.SeedSealedGroup("active-prefix");
  ActiveGroupFixture writer(f, id);
  SnapshotStore store(f.store);
  Service reader(f.call.cluster_id, store, f.coordinator, f.chunks, f.options);
  BlobReadMap first, hot, forced;
  auto scans = f.store.mapping_scans.load();
  store.after = [] { return Status{KYTESTORE_UNAVAILABLE, "lost primary after reading active tail"}; };
  assert(reader.OpenRead(f.call, id, first).code == KYTESTORE_UNAVAILABLE && first.blocks.empty());
  assert(reader.WorkMetricsText().find("read_map_cache_used_bytes 0") != std::string::npos);
  RequireCatalogSuccess(reader.OpenRead(f.call, id, first));
  assert(first.info.eof == 4096 && f.store.mapping_scans == scans + 2);
  const ReadMapStamp initial{id, 0, first.info.eof, first.info.map_version};
  writer.Checkin(64);
  scans = f.store.mapping_scans.load();
  bool same = true;
  RequireCatalogSuccess(reader.ReadMapIfChanged(f.call, initial, hot, same));
  assert(!same && hot.info.map_version == initial.map_version && hot.info.eof == 4160);
  const ReadMapStamp current{id, 0, hot.info.eof, hot.info.map_version};
  RequireCatalogSuccess(reader.ReadMapIfChanged(f.call, current, forced, same));
  assert(same && forced.blocks.empty() && f.store.mapping_scans == scans);
  hot.blocks.front().targets.front().target.node_id = "modified-by-caller";
  RequireCatalogSuccess(reader.OpenRead(f.call, id, hot));
  assert(f.store.mapping_scans == scans);
  RequireCatalogSuccess(reader.ReadMapIfChanged(f.call, current, forced, same, true));
  assert(!same && EncodeReadMap(hot) == EncodeReadMap(forced) && f.store.mapping_scans == scans + 1);

  // A live prefix cannot hide a missing Group, even for an otherwise matching stamp.
  const StoreKey key{Table::Group, writer.Active().key.chunk_id};
  GroupRecord saved;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    saved = tx.Required<GroupRecord>(key);
    tx.Erase(key);
    return {};
  }));
  assert(reader.ReadMapIfChanged(f.call, current, hot, same).code == KYTESTORE_CORRUPTION && !same);
  assert(reader.OpenRead(f.call, id, hot).code == KYTESTORE_CORRUPTION && EncodeReadMap(hot) == EncodeReadMap(forced));
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put(key, saved);
    return {};
  }));
  writer.Rotate();
  writer.Checkin(32);
  RequireCatalogSuccess(reader.ReadMapIfChanged(f.call, current, hot, same));
  assert(!same && hot.info.eof == 4192 && hot.info.map_version > current.map_version);
  RequireCatalogSuccess(reader.ReadMapIfChanged(f.call, {id}, forced, same, true));
  assert(EncodeReadMap(hot) == EncodeReadMap(forced));
  writer.Close();
  RequireCatalogSuccess(reader.OpenRead(f.call, id, hot));
  assert(hot.Valid(id) && hot.info.eof == 4192 && hot.info.map_version > forced.info.map_version);
}

static void BlockBoundary(uint64_t count) {
  Fixture f;
  BlobId id{};
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "fragmented", {}, 1}, id));
  constexpr uint64_t base = 1ULL << 58;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    auto b = tx.Required<BlobRecord>({Table::Blob, id.low});
    b.state.sealed_prefix_end = count;
    b.active = base + count;
    ++b.state.map_version;
    tx.Put({Table::Blob, id.low}, b);
    for (uint64_t i = 0; i <= count; ++i) {
      GroupRecord group;
      group.blob = id;
      auto& p = group.chunk.plan;
      p.replica_type = ReplicaType::Replica;
      p.replica_count = 1;
      p.blob_start = i;
      p.key = {base + i, i, 1};
      p.writer_epoch = p.capacity_bytes = p.unit_capacity_bytes = 1;
      auto& slot = p.replicas.emplace_back();
      slot.target = {"node", "disk"};
      slot.unit_chunk_id = p.key.chunk_id;
      slot.unique_id = i + 1;
      if (i == count) {
        group.state = GroupState::Active;
        group.confirmed = 1;
      } else {
        group.state = GroupState::Sealed;
        group.chunk.seal_length = group.chunk.mapped_length = 1;
        tx.Put({Table::Mapping, id.low, i}, base + i);
      }
      tx.Put({Table::Group, base + i}, std::move(group));
    }
    return {};
  }));
  BlobReadMap cold, hot;
  RequireCatalogSuccess(f.b->OpenRead(f.call, id, cold));
  const auto scans = f.store.mapping_scans.load();
  RequireCatalogSuccess(f.b->OpenRead(f.call, id, hot));
  assert(scans == f.store.mapping_scans && hot.Valid(id) && EncodeReadMap(hot) == EncodeReadMap(cold));
  assert(hot.blocks.size() == count / ReadMapBlock::kMaxGroups + 1 && hot.blocks.back().targets.size() == 1);
  if (count % ReadMapBlock::kMaxGroups == 0) return;
  // Disk identities must agree within the last partial block on both paths.
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    const StoreKey key{Table::Group, base + count};
    auto tail = tx.Required<GroupRecord>(key);
    tail.chunk.plan.replicas.front().target.node_id = "other";
    tx.Put(key, tail);
    return {};
  }));
  assert(f.b->OpenRead(f.call, id, hot).code == KYTESTORE_CORRUPTION);
  assert(f.a->OpenRead(f.call, id, cold).code == KYTESTORE_CORRUPTION);
}

static void HintIdentity() {
  ActiveGroupCache hints;
  const BlobId a{7, 42}, b{8, 42};
  hints.Remember(a, 101);
  assert(hints.Lookup(a) == 101 && hints.Lookup(b) == 0);
  hints.Remember(b, 0);
  assert(hints.Lookup(a) == 101);
  hints.Remember(b, 102);
  assert(hints.Lookup(a) == 0 && hints.Lookup(b) == 102);
  hints.Remember(b, 0);
  assert(hints.Lookup(b) == 0);
}

static void ConcurrentReaders() {
  Fixture f;
  const auto id = f.SeedSealedGroup("shared");
  std::barrier start(8);
  std::vector<std::thread> workers;
  for (unsigned i = 0; i < 8; ++i)
    workers.emplace_back([&, i] {
      start.arrive_and_wait();
      for (unsigned j = 0; j < 32; ++j) {
        BlobReadMap map;
        bool same = false;
        RequireCatalogSuccess(f.a->ReadMapIfChanged(f.call, {id}, map, same, i == 0 && j % 4 == 0));
        assert(!same && map.Valid(id) && map.info.eof == 4096);
        map.blocks.clear();
      }
    });
  for (auto& worker : workers) worker.join();
  assert(f.store.mapping_scans < 256);
}

int Entry(int, char**) {
  AuthorityAndBypass();
  ExcludedBinding();
  BudgetAndRevision();
  LateSnapshot();
  GrowingPrefix();
  for (int delta : {-1, 0, 1}) BlockBoundary(ReadMapBlock::kMaxGroups + delta);
  HintIdentity();
  ConcurrentReaders();
  return 0;
}
}  // namespace kytestore::tests::read_map_cache
