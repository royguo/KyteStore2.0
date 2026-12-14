#include <barrier>
#include <cassert>
#include <thread>

#include "ut/common/metaserver_fixture.h"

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
  assert(!small.Used() && !small.Lookup(blob, out, false));
  ReadMapCache cache(charge * 2);
  cache.Publish(one, 1);
  assert(cache.Lookup(blob, out, false));
  auto two = one, three = one;
  two.info.blob.low ^= UINT64_C(1) << 48;
  ++three.info.blob.high;
  auto other = blob;
  other.state.blob = two.info.blob;
  assert(!cache.Lookup(other, out, false));
  cache.Publish(two, 1);
  assert(cache.Lookup(blob, out, false));
  cache.Publish(three, 1);
  assert(cache.Used() <= charge * 2 && !cache.Lookup(other, out, false));
  other.state.blob = three.info.blob;
  assert(cache.Lookup(other, out, false) && out.Valid(three.info.blob));

  // A late publication and a late lookup from an older snapshot cannot replace or evict a newer map.
  auto newer = one;
  ++newer.info.map_version;
  cache.Publish(newer, 1);
  cache.Publish(one, 1);
  assert(!cache.Lookup(blob, out, false));
  blob.state.map_version = newer.info.map_version;
  assert(cache.Lookup(blob, out, false) && out.info.map_version == newer.info.map_version);
  for (int i = 0; i != 6; ++i) {
    auto changed = blob;
    if (i == 0) ++changed.state.capacity_bytes;
    if (i == 1) ++changed.state.first_valid_offset;
    if (i == 2) --changed.state.sealed_prefix_end;
    if (i == 3) ++changed.state.replica_count;
    if (i == 4) changed.state.replica_type = ReplicaType::EcAw;
    if (i == 5) ++changed.state.ec.parity_units;
    assert(!cache.Lookup(changed, out, false));
    cache.Publish(newer, 1);
  }
  auto blocked = blob;
  blocked.pending = StoreKey{Table::Operation, 42};
  assert(!cache.Lookup(blocked, out, false));
  blocked.pending.reset();
  blocked.recovering = true;
  assert(!cache.Lookup(blocked, out, false));
  blocked.recovering = false;
  blocked.active = 42;
  assert(!cache.Lookup(blocked, out, false));
  blocked.active = 0;
  blocked.deleted = true;
  assert(!cache.Lookup(blocked, out, false));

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
  ConcurrentReaders();
  return 0;
}
}  // namespace kytestore::tests::read_map_cache
