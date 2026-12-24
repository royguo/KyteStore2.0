#include <cassert>
#include <iostream>
#include <sstream>

#include "ut/common/metaserver_fixture.h"
#include "ut/common/stderr_capture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

void PostgresCatalogTaskContract(Fixture& f, MetadataStore& store) {
  // A second schedule can wake an object early after a deferred sweep. Preserve its cursor, including
  // when a different object type in this cluster has the same numeric ID.
  constexpr uint64_t id = UINT64_MAX - 1;
  auto due = [&](Table object, uint64_t at) { return StoreKey{Table::GcDue, at, id, std::string(1, char(object))}; };
  const auto first = due(Table::Group, 40);
  const auto later = due(Table::Group, 100);
  const auto earlier = due(Table::Group, 70);
  const auto other = due(Table::Session, 70);
  const StoreKey prefix{Table::Reclaim, id}, expiry{Table::SessionExpiry, 11, id};
  const StoreKey renewed{Table::SessionExpiry, 12, id}, detached{Table::Detached, id, id - 1};
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put(first, uint64_t{0});
    tx.RescheduleCatalog(first, later, 29);
    tx.Put(earlier, uint64_t{0});
    tx.Put(later, uint64_t{0});
    tx.Put(other, uint64_t{0});
    tx.Put(prefix, UINT64_MAX);
    tx.Put(prefix, uint64_t{7});
    tx.Put(expiry, uint64_t{0});
    tx.InsertNew({{detached, id - 1}, {{Table::Detached, id, id - 2}, id - 2}});
    tx.RescheduleCatalog(expiry, renewed, 18);
    return {};
  }));
  // A stale discovered deadline cannot erase the renewed job. The natural key stays stable across retries.
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Erase(expiry);
    tx.Erase(later);
    assert(!tx.Find(first) && !tx.Find(later) && !tx.Find(expiry));
    assert(tx.Required<uint64_t>(earlier) == 29 && tx.Required<uint64_t>(other) == 0);
    assert(tx.Required<uint64_t>(renewed) == 18 && tx.Required<uint64_t>(prefix) == UINT64_MAX);
    auto members = tx.Range({Table::Detached, id}, {Table::Detached, id, UINT64_MAX}, 3, true);
    assert(members.size() == 2 && members.front().first == detached);
    auto candidates = tx.Range({Table::GcDue, 70}, {Table::GcDue, 70, UINT64_MAX}, 3);
    assert(candidates.size() == 2 && candidates[0].first == other && candidates[1].first == earlier);
    return {};
  }));
  const auto failed = store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.RescheduleCatalog(earlier, later, 90);
    tx.Erase(detached);
    return {KYTESTORE_BUSY, "cancelled catalog page"};
  });
  assert(failed.code == KYTESTORE_BUSY);
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<uint64_t>(earlier) == 29 && tx.Required<uint64_t>(detached) == id - 1);
    assert(!tx.Find(later));
    for (const auto& key : {earlier, other, renewed, prefix, detached, StoreKey{Table::Detached, id, id - 2}})
      tx.Erase(key);
    return {};
  }));
}

static void ExactGroupKeyRemoval(Fixture& f, MetadataStore& store) {
  constexpr uint64_t blob = 95678;
  const StoreKey keep{Table::Mapping, blob, 0}, first{Table::Mapping, blob, 4}, second{Table::Mapping, blob, 8};
  const std::array keys{first, second, first, StoreKey{Table::Mapping, blob, 12}};
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    for (const auto& key : {keep, first, second}) tx.Put(key, uint64_t{11});
    return {};
  }));
  StderrCapture capture;
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Find(first));
    tx.EraseGroupKeys(keys, blob);
    assert(!tx.Find(first) && !tx.Find(second) && tx.Find(keep));
    tx.DiscardWrites();
    assert(tx.Find(first) && tx.Find(second));
    return {};
  }));
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.EraseGroupKeys(keys, blob);
    tx.EraseGroupKeys(keys, blob);  // A replay must not generate additional removal log entries.
    tx.Put(first, uint64_t{17});
    return {};
  }));
  const auto logs = capture.Finish();
  std::istringstream lines(logs);
  unsigned removed = 0;
  for (std::string line; std::getline(lines, line);) {
    if (line.find("family=mapping owner=95678 ") == line.npos) continue;
    assert(line.find(" index=4 ") != line.npos || line.find(" index=8 ") != line.npos);
    ++removed;
  }
  assert(removed == 2);
  RequireCatalogSuccess(store.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
    assert(tx.Required<uint64_t>(keep) == 11 && tx.Required<uint64_t>(first) == 17 && !tx.Find(second));
    return {};
  }));
}

void MetadataGcContract(Fixture& f, MetadataStore& store) {
  ExactGroupKeyRemoval(f, store);
  // The in-memory and SQL backends exercise the same lifecycle, physical evidence and post-commit logs.
  StderrCapture capture;
  BlobCreateOptions options{65536, ReplicaType::Replica, "gc/reused", {}, 3};
  BlobId id, live;
  const auto create = f.Mut();
  RequireCatalogSuccess(RetryConcurrentUpdate([&] { return f.a->CreateBlob(create, options, id); }));
  SessionLease session;
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) { return f.a->CreateSession(m, "writer", session); }));
  Decision<WriteView> opened;
  RequireCatalogSuccess(
      f.RetryMutation([&](const Mutation& m) { return f.a->OpenWrite(m, id, session.session_id, opened); }));
  const auto& view = std::get<WriteView>(opened);
  const auto& group = *view.candidate;
  WriterPosition pos{view.owner, view.view.state.map_version, 0};
  CommittedChunkGroup committed;
  const auto units = f.chunks.CreateUnits(group);
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) {
    return f.a->CommitChunkGroup(m, {{pos, {}}, group.plan.key, {}, units}, committed);
  }));
  pos.map_version = committed.map_version;
  const auto proof = f.chunks.Write(committed.active, std::string(4096, 'x'));
  Decision<AdoptedEnd> end;
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) { return f.b->CloseWriter(m, {pos, proof}, end); }));
  RequireCatalogSuccess(f.Pump());
  RequireCatalogSuccess(f.b->HardLinkBlob(f.Mut(), id, "gc/survives-unlink"));
  Decision<std::monostate> removed;
  RequireCatalogSuccess(f.b->UnlinkBlob(f.Mut(), id, options.blob_name, removed));
  RequireCatalogSuccess(f.b->CreateBlob(f.Mut(), options, live));
  assert(live.low != id.low);
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) { return f.b->DeleteBlob(m, id, removed); }));
  RequireCatalogSuccess(f.Pump());
  assert(f.chunks.units.empty());

  const StoreKey saved{Table::Sequence, 0, 0, "aa"};
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put(saved, uint64_t{2});
    return {};
  }));
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Erase(saved);
    tx.DiscardWrites();
    tx.Erase({Table::Sequence, 0, 0, "bb"});
    return {};
  }));
  assert(!store
              .Run(f.call, true,
                   [&](Transaction& tx) -> Status {
                     tx.Erase(saved);
                     return {KYTESTORE_BUSY, "rollback test"};
                   })
              .ok());

  GcRound pass;
  auto& gc = f.a->Collector();
  auto run = [&] { RequireCatalogSuccess(gc.Run(f.call, "worker", pass)); };
  run();
  RequireCatalogSuccess(f.b->Collector().Run(f.call, "other", pass));
  assert(!pass.examined);
  for (unsigned i = 0; i < 32; ++i) run();
  const auto logs = capture.Finish();
  // The final Group must wake its parent without a manual schedule or a 60-second clock jump.
  bool derived = false;
  RequireCatalogSuccess(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    derived = tx.DerivedTaskIndexes();
    assert(!tx.Find({Table::Blob, id.low}) && !tx.Find({Table::Group, group.plan.key.chunk_id}));
    assert(tx.Range({Table::GcMember, id.low}, {Table::GcMember, id.low, UINT64_MAX}, 1).empty());
    assert(!tx.Find({Table::Physical, committed.active.replicas.front().unit_chunk_id}));
    assert(tx.Find(saved) && tx.Find({Table::Blob, live.low}) && tx.Find({Table::Session, session.session_id}));
    return {};
  }));
  for (const auto* family :
       {"name", "alias", "mapping", "reclaim", "group", "blob", "physical", "work", "gc_due", "gc_member"})
    assert(logs.find(" family=" + std::string(family) + " ") != logs.npos);
  // An index maintained by PostgreSQL has no independently erased Ready row to audit.
  assert((logs.find(" family=ready ") == logs.npos) == derived);
  assert(logs.find("suffix_hex=6161\n") == logs.npos && logs.find("suffix_hex=6262\n") == logs.npos);
  bool logical = false, physical = false;
  std::istringstream lines(logs);
  for (std::string line; std::getline(lines, line);) {
    if (line.find("event=blob_logically_deleted ") != line.npos &&
        line.find(" blob_id=" + std::to_string(id.low) + " ") != line.npos)
      logical = true;
    if (line.find(" family=work ") != line.npos &&
        line.find(" group_id=" + std::to_string(group.plan.key.chunk_id) + " ") != line.npos &&
        line.find("node_id=- ") == line.npos && line.find("disk_id=- ") == line.npos &&
        line.find("unique_id=0 ") == line.npos && line.find("task_id=0 ") == line.npos)
      physical = true;
  }
  assert(logical && physical);
  BlobId found;
  RequireCatalogSuccess(f.b->LookupBlobId(f.call, options.blob_name, found));
  assert(found.low == live.low);
  RequireCatalogSuccess(f.b->CreateBlob(create, options, found));
  assert(found.low == id.low);
}

static void RemovalLogDecisions() {
  Fixture f;
  // Use a maximum-size key with arbitrary bytes to exercise the bounded process logger.
  auto c = f.call;
  c.trace_id = 42;
  std::string name(KYTESTORE_BLOB_NAME_MAX_BYTES, 'y');
  name.replace(0, 4, std::string("a\0b\n", 4));
  const StoreKey key{Table::Name, KYTESTORE_DEFAULT_NAMESPACE_ID, 0, name};
  const StoreKey uncertain{Table::Sequence, 0, 0, "cc"};
  RequireCatalogSuccess(f.store.Run(c, true, [&](Transaction& tx) -> Status {
    tx.Put(key, uint64_t{19});
    tx.Put(uncertain, uint64_t{1});
    return {};
  }));
  StderrCapture capture;
  auto remove = [&](const StoreKey& k) {
    return f.store.Run(c, true, [&](Transaction& tx) -> Status {
      tx.Erase(k, {19});
      return {};
    });
  };
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(remove(key).code == KYTESTORE_UNAVAILABLE);
  RequireCatalogSuccess(remove(key));
  RequireCatalogSuccess(remove(key));
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(remove(uncertain).code == KYTESTORE_OUTCOME_UNKNOWN);
  RequireCatalogSuccess(remove(uncertain));
  const auto output = capture.Finish();
  assert(output.find("suffix_hex=6363") == output.npos);
  std::istringstream lines(output);
  size_t count = 0;
  std::string hex;
  for (std::string line; std::getline(lines, line);) {
    assert(line.find("event=metadata_removed ") != line.npos && line.find("trace_id=42 ") != line.npos &&
           line.find(" family=name ") != line.npos && line.find(" blob_id=19 ") != line.npos);
    ++count;
    auto marker = " key_part=" + std::to_string(count) + "/2 suffix_hex=";
    auto offset = line.find(marker);
    assert(offset != line.npos);
    hex.append(line.substr(offset + marker.size()));
  }
  assert(count == 2 && hex.size() == 2 * name.size() && hex.starts_with("6100620a"));
  for (size_t i = 8; i < hex.size(); i += 2) assert(hex.substr(i, 2) == "79");
}
static void TruncatedLiveGroup() {
  Fixture f;
  constexpr uint64_t blob = 70, old_group = 90, replacement = 91, old_physical = 93;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    BlobRecord b;
    b.state.blob = {7, blob};
    b.state.link_count = 1;
    b.state.sealed_prefix_end = 4096;
    tx.Put({Table::Blob, blob}, b);
    GroupRecord old;
    old.state = GroupState::Retired;
    old.blob = b.state.blob;
    old.chunk.plan.key.chunk_id = old_group;
    old.chunk.plan.replicas.resize(3);
    old.chunk.plan.replicas[0].unit_chunk_id = old_physical;
    old.chunk.plan.replicas[1].unit_chunk_id = old_physical;
    old.chunk.plan.replicas[2].unit_chunk_id = replacement;
    old.delete_revisions.resize(3);
    tx.Put({Table::Group, old_group}, old);
    MetadataGc::Member(tx, blob, old_group, 0);
    MetadataGc::Schedule(tx, Table::Group, old_group);
    GroupRecord live;
    live.state = GroupState::Sealed;
    live.chunk.mapped_length = 4096;
    live.blob = b.state.blob;
    live.chunk.plan.key.chunk_id = replacement;
    tx.Put({Table::Group, replacement}, live);
    tx.Put({Table::Mapping, blob, 0}, replacement);
    tx.Put({Table::Physical, old_physical}, old_group);
    tx.Put({Table::Physical, replacement}, replacement);
    return {};
  }));
  GcRound pass;
  for (unsigned i = 0; i < 8; ++i) RequireCatalogSuccess(f.a->Collector().Run(f.call, "gc", pass));
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find({Table::Group, old_group}) && !tx.Find({Table::Physical, old_physical}));
    assert(tx.Required<BlobRecord>({Table::Blob, blob}).state.sealed_prefix_end == 4096);
    assert(tx.Required<uint64_t>({Table::Mapping, blob, 0}) == replacement &&
           tx.Required<uint64_t>({Table::Physical, replacement}) == replacement &&
           tx.Find({Table::Group, replacement}));
    return {};
  }));
}

static void SeedReclaimOwner(Transaction& tx, uint64_t cluster, uint64_t id, uint64_t before) {
  BlobRecord record;
  auto& s = record.state;
  s.blob = {cluster, id};
  record.deleted = before == UINT64_MAX;
  s.first_valid_offset = record.deleted ? 0 : before;
  s.sealed_prefix_end = s.first_valid_offset;
  s.link_count = record.deleted ? 0 : 1;
  tx.Put({Table::Blob, id}, record);
}

static void ReclaimPrefixChecksOwner() {
  Fixture f;
  constexpr uint64_t blob = 51, first = 120, second = 121;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    SeedReclaimOwner(tx, f.call.cluster_id, blob, 8192);
    tx.Put({Table::Reclaim, blob}, uint64_t{0});
    for (const auto id : {first, second}) {
      GroupRecord g;
      g.blob = {f.call.cluster_id, id == second ? blob + 1 : blob};
      g.state = GroupState::Sealed;
      g.chunk.plan.key.chunk_id = id;
      g.chunk.plan.blob_start = id == first ? 0 : 4096;
      tx.Put({Table::Mapping, blob, g.chunk.plan.blob_start}, id);
      tx.Put({Table::Group, id}, g);
    }
    return {};
  }));
  // An invalid zero exclusive end must never wrap and retire every mapping.
  ReclaimTurn cursor;
  auto status = f.a->Maintain(f.call, 16, cursor, true);
  assert(!cursor.progressed && !cursor.prefix.after);
  assert(status.code == KYTESTORE_CORRUPTION && status.message == "zero prefix reclamation end");
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<GroupRecord>({Table::Group, first}).state == GroupState::Sealed);
    assert(tx.Required<uint64_t>({Table::Mapping, blob, 0}) == first);
    tx.Put({Table::Reclaim, blob}, uint64_t{8192});
    return {};
  }));
  // The second reference belongs to another Blob. Roll back the first retirement as well.
  assert(f.a->Maintain(f.call, 16).code == KYTESTORE_CORRUPTION);
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<GroupRecord>({Table::Group, first}).state == GroupState::Sealed);
    assert(tx.Required<uint64_t>({Table::Mapping, blob, 0}) == first);
    auto g = tx.Required<GroupRecord>({Table::Group, second});
    g.blob.low = blob;
    g.chunk.mapped_length = 4097;
    tx.Put({Table::Group, second}, g);
    return {};
  }));
  // A stale or damaged marker cutting through even one retained byte must roll back the entire batch.
  assert(f.a->Maintain(f.call, 16).code == KYTESTORE_CORRUPTION);
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<GroupRecord>({Table::Group, first}).state == GroupState::Sealed);
    auto g = tx.Required<GroupRecord>({Table::Group, second});
    g.chunk.mapped_length = 4096;
    tx.Put({Table::Group, second}, g);
    return {};
  }));
  for (auto bad : {uint64_t{8192}, UINT64_MAX}) {
    RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
      SeedReclaimOwner(tx, f.call.cluster_id, blob, 4096);
      tx.Put({Table::Reclaim, blob}, bad);
      return {};
    }));
    assert(f.b->Maintain(f.call, 16).code == KYTESTORE_CORRUPTION);
  }
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<GroupRecord>({Table::Group, second}).state == GroupState::Sealed);
    SeedReclaimOwner(tx, f.call.cluster_id, blob, 8192);
    tx.Put({Table::Reclaim, blob}, uint64_t{8192});
    return {};
  }));
  const auto reads = f.store.group_read_batches.load();
  RequireCatalogSuccess(f.b->Maintain(f.call, 16));
  assert(f.store.group_read_batches == reads + 1);
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find({Table::Reclaim, blob}));
    for (const auto id : {first, second})
      assert(tx.Required<GroupRecord>({Table::Group, id}).state == GroupState::Retired);
    return {};
  }));
}
// A page can include many small Blobs or end inside a large Blob. Never skip a job
// that was read ahead, and never expose the cursor of a transaction that aborted.
static void ReclaimSmallBlobsInOneTurn() {
  Fixture f;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    for (uint64_t blob = 1; blob <= 6; ++blob) {
      SeedReclaimOwner(tx, f.call.cluster_id, blob, UINT64_MAX);
      tx.Put({Table::Reclaim, blob}, uint64_t{UINT64_MAX});
      const auto count = blob == 4 ? 3 : blob == 6 ? 0 : 1;
      for (int i = 0; i < count; ++i) {
        GroupRecord g;
        g.blob = {f.call.cluster_id, blob};
        g.state = GroupState::Sealed;
        const auto id = blob * 10 + i;
        g.chunk.plan.key.chunk_id = id;
        g.chunk.plan.blob_start = i * 4096;
        g.chunk.mapped_length = 4096;
        tx.Put({Table::Mapping, blob, g.chunk.plan.blob_start}, id);
        tx.Put({Table::Group, id}, g);
      }
    }
    return {};
  }));
  ReclaimTurn cursor;
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(f.a->Maintain(f.call, 16, cursor, false).code == KYTESTORE_UNAVAILABLE);
  assert(!cursor.progressed && !cursor.prefix.after);
  assert(f.a->WorkMetricsText().find("kytestore_metaserver_reclaim_turns_total 0\n") != std::string::npos);
  const auto reads = f.store.group_read_batches.load();
  RequireCatalogSuccess(f.a->Maintain(f.call, 16, cursor, false));
  assert(cursor.prefix.after == 4 && f.store.group_read_batches == reads + 1);
  assert(cursor.prefix_groups == 4 && cursor.prefix_bytes == 16384 && !cursor.detached_bytes);
  const auto metrics = f.a->WorkMetricsText();
  assert(metrics.find("kytestore_metaserver_reclaim_turns_total 1\n") != metrics.npos);
  assert(metrics.find(R"(kytestore_metaserver_reclaim_mapped_bytes_total{source="prefix"} 16384)") != metrics.npos);
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    for (uint64_t i = 1; i <= 6; ++i) assert(bool(tx.Find({Table::Reclaim, i})) == (i >= 4));
    assert(!tx.Find({Table::Mapping, 4, 0}));
    assert(tx.Find({Table::Mapping, 4, 4096}));
    assert(tx.Required<GroupRecord>({Table::Group, 40}).state == GroupState::Retired);
    return {};
  }));
  RequireCatalogSuccess(f.b->Maintain(f.call, 16, cursor, false));
  assert(cursor.prefix.after == 6);
  RequireCatalogSuccess(f.b->Maintain(f.call, 16, cursor, false));
  assert(cursor.prefix.after == 4);
  RequireCatalogSuccess(f.a->Maintain(f.call, 16, cursor, false));
  assert(!cursor.progressed && !cursor.prefix.after);
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Keys({Table::Mapping}, {Table::Mapping, UINT64_MAX, UINT64_MAX}, 1).empty());
    assert(tx.Keys({Table::Reclaim}, {Table::Reclaim, UINT64_MAX}, 1).empty());
    return {};
  }));
}

static void ReclaimRotatesBlobs() {
  Fixture f;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    for (uint64_t blob : {51, 52}) {
      SeedReclaimOwner(tx, f.call.cluster_id, blob, 3);
      tx.Put({Table::Reclaim, blob}, uint64_t{3});
      for (uint64_t i = 0; i < 3; ++i) {
        for (bool detached : {false, true}) {
          const uint64_t id = blob * 10 + i + (detached ? 3 : 0);
          GroupRecord g;
          g.blob = {f.call.cluster_id, blob};
          g.state = detached ? GroupState::Detached : GroupState::Sealed;
          g.chunk.plan.key.chunk_id = id;
          g.chunk.plan.blob_start = i;
          tx.Put({Table::Group, id}, g);
          tx.Put(detached ? StoreKey{Table::Detached, blob, id} : StoreKey{Table::Mapping, blob, i}, id);
        }
      }
    }
    return {};
  }));
  ReclaimTurn cursor;
  constexpr std::array<uint64_t, 7> prefix_order{51, 52, 51, 52, 53, 51, 52};
  constexpr std::array<uint64_t, 7> detached_order{51, 52, 51, 52, 51, 52, 0};
  for (size_t i = 0; i < prefix_order.size(); ++i) {
    RequireCatalogSuccess(f.a->Maintain(f.call, 1, cursor, false));
    assert(cursor.progressed && cursor.prefix.after == prefix_order[i] && cursor.detached.after == detached_order[i]);
    if (i == 0) {
      // A newly released higher ID joins the next sweep after both older Blobs have been revisited.
      RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
        SeedReclaimOwner(tx, f.call.cluster_id, 53, 1);
        tx.Put({Table::Reclaim, 53}, uint64_t{1});
        return {};
      }));
    }
  }
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    for (const uint64_t blob : {51, 52}) {
      assert(!tx.Find({Table::Reclaim, blob}));
      assert(tx.Keys({Table::Detached, blob}, {Table::Detached, blob, UINT64_MAX}, 1).empty());
      for (unsigned i = 0; i < 6; ++i)
        assert(tx.Required<GroupRecord>({Table::Group, blob * 10 + i}).state == GroupState::Retired);
    }
    return {};
  }));
  RequireCatalogSuccess(f.b->Maintain(f.call, 1, cursor, true));
  assert(!cursor.progressed && !cursor.prefix.after && !cursor.detached.after);
}
static void SessionExpiryHandoff() {
  Fixture f;
  SessionLease lease;
  BlobId blob;
  const auto create = f.Mut();
  RequireCatalogSuccess(f.a->CreateSession(create, "gc-writer", lease));
  SessionLease replay;
  RequireCatalogSuccess(f.b->CreateSession(create, "gc-writer", replay));
  assert(replay.session_id == lease.session_id);
  assert(f.b->CreateSession(create, "other-writer", replay).code == KYTESTORE_CONFLICT);
  RequireCatalogSuccess(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "gc/lease", {}, 3}, blob));
  const auto id = lease.session_id;
  ++f.store.now;
  RequireCatalogSuccess(f.a->RenewSession(f.call, blob, id, 11, lease));
  const uint64_t deadline = f.store.now + lease.remaining_lease_us;
  const StoreKey expiry{Table::SessionExpiry, deadline, id};
  const auto due = MetadataGc::DueKey(Table::Session, id, deadline);
  const auto close = f.Mut();
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(f.a->CloseSession(close, id).code == KYTESTORE_UNAVAILABLE);
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Required<SessionRecord>({Table::Session, id}).closed && tx.Find(expiry) && !tx.Find(due));
    return {};
  }));
  RequireCatalogSuccess(f.b->CloseSession(close, id));
  f.Restart();
  f.store.now = deadline - 1;
  GcRound round;
  RequireCatalogSuccess(f.b->Collector().Run(f.call, "gc", round));
  assert(!round.examined && f.a->RenewSession(f.call, blob, id, 12, lease).code == KYTESTORE_NOT_FOUND);
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto& session = tx.Required<SessionRecord>({Table::Session, id});
    assert(session.closed && session.renew_sn == 11 && session.expires == deadline);
    assert(!tx.Find(expiry) && tx.Required<uint64_t>(due) == 11);
    return {};
  }));
  ++f.store.now;
  RequireCatalogSuccess(f.b->Collector().Run(f.call, "gc", round));
  assert(round.examined == 1 && round.collected == 1);
  RequireCatalogSuccess(f.a->CloseSession(close, id));
  assert(f.a->CloseSession(f.Mut(), id).code == KYTESTORE_NOT_FOUND);
}

static void PressureSchedule() {
  using namespace std::chrono_literals;
  GcPressure pressure;
  assert(MetadataGc::kDefaultIntervalSeconds == 10 && pressure.Interval(10, 1) == 10);
  pressure.Observe(30, 1);
  assert(pressure.Interval(10, 1) == 6);
  pressure.Observe(17, 2);
  assert(pressure.Interval(10, 2) == 3 && pressure.Interval(2, 2) == 2);
  pressure.Observe(6, 3);
  pressure.Observe(99, 4);
  pressure.Observe(20, 10);
  assert(pressure.Interval(10, 10) == 1 && pressure.Interval(10, 3 + GcPressure::kHoldUs) == 3);
  assert(pressure.Interval(10, 10 + GcPressure::kHoldUs) == 10);
  GcTimer::Time now{};
  GcTimer timer(now);
  assert(timer.Remaining(now + 1s, 10s) == 9s && timer.Remaining(now + 1s, 1s) == 0ms);
  timer.Finish(now + 1s, 250ms);
  assert(timer.Remaining(now + 1050ms, 1s) == 200ms);
  timer.Finish(now + 1500ms);
  assert(timer.Remaining(now + 2s, 10s) == 9500ms);
}
void MetadataGcRecoveryAndFaults() {
  PressureSchedule();
  using namespace std::chrono_literals;
  GcRound idle, active;
  active.busy = true;
  assert(MetadataGc::NextDelay({}, idle, 8ms, 60s, false) == 60s);
  assert(MetadataGc::NextDelay({}, active, 8ms, 60s, true) == 72ms);
  assert(MetadataGc::NextDelay({}, active, 8ms, 60s, false) == 8ms);
  assert(MetadataGc::NextDelay({}, active, 1ms, 60s, false) == 5ms);
  auto contended = active;
  contended.contended = 1;
  assert(MetadataGc::NextDelay({}, contended, 8ms, 60s, false) == 72ms);
  for (auto code : {KYTESTORE_BUSY, KYTESTORE_DEADLINE_EXCEEDED})
    assert(MetadataGc::NextDelay({code, "retry"}, idle, 1ms, 60s, true) == 1s);
  assert(MetadataGc::NextDelay({KYTESTORE_CORRUPTION, "inspect"}, active, 1ms, 60s, false) == 60s);
  SessionExpiryHandoff();
  RemovalLogDecisions();
  TruncatedLiveGroup();
  ReclaimPrefixChecksOwner();
  ReclaimRotatesBlobs();
  ReclaimSmallBlobsInOneTurn();
  Fixture f;
  const uint64_t blob = 810, group = 715, session = 62;
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    // Leave a pending old-UID cleanup at the head of a long work list indexed by the current lifecycle.
    BlobRecord b;
    b.state.blob = {f.call.cluster_id, blob};
    b.deleted = true;
    b.last_frozen_group = group;
    tx.Put({Table::Blob, blob}, b);
    GroupRecord g;
    g.blob = b.state.blob;
    g.state = GroupState::Retired;
    g.chunk.plan.key.chunk_id = group;
    ReplicaSlot unit;
    unit.unit_chunk_id = group;
    unit.unique_id = 191;
    unit.target = {f.coordinator.disks.front().node_id, f.coordinator.disks.front().disk_id};
    g.chunk.plan.replicas.push_back(unit);
    g.last_decision_revision = 7;
    g.delete_revisions = {g.last_decision_revision};
    tx.Put({Table::Group, group}, g);
    MetadataGc::Member(tx, blob, group, 0);
    MetadataGc::Schedule(tx, Table::Group, group);
    MetadataGc::Schedule(tx, Table::Blob, blob);
    MetadataGc::Schedule(tx, Table::Session, session);
    for (uint64_t i = 1; i <= 24; ++i) {
      TaskRecord t;
      t.work.ticket.task_id = i;
      t.work.blob = g.blob;
      t.work.target.chunk.chunk_id = group;
      t.work.action = CleanupWork{};
      if (i == 2) {
        t.work.ticket.decision_revision = 7;
        t.work.target.replica = unit;
      }
      t.state = i != 1 ? TaskState::Completed : TaskState::Scheduled;
      tx.Put({Table::Work, i}, t);
      MetadataGc::Member(tx, blob, group, i);
    }
    tx.Put({Table::Session, session}, SessionRecord{f.store.now + 100, 1, true});
    tx.Put({Table::OwnerBlob, session, blob}, blob);
    return {};
  }));
  GcRound pass;
  auto run = [&](std::string_view worker) { RequireCatalogSuccess(f.a->Collector().Run(f.call, worker, pass)); };
  run("a");
  f.Restart();
  f.store.now += MetadataGc::kLeaseUs + 1;
  for (int i = 0; i < 25; ++i) {
    ++f.store.now;
    run("b");
  }
  RequireCatalogSuccess(f.a->Maintain(f.call, 16));
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Range({Table::Work}, {Table::Work, UINT64_MAX}, 32).size() == 2);
    assert(!tx.Required<TaskRecord>({Table::Work, 2}).Completed());
    assert(tx.Find({Table::Work, 1}) && tx.Find({Table::Group, group}) && tx.Find({Table::Blob, blob}));
    assert(tx.Find({Table::Session, session}));
    return {};
  }));
  RequireCatalogSuccess(f.Pump());
  RequireCatalogSuccess(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<GroupRecord>({Table::Group, group}).delete_revisions[0] == 0);
    auto t = tx.Required<TaskRecord>({Table::Work, 1});
    t.state = TaskState::Completed;
    tx.Put({Table::Work, 1}, t);
    tx.Erase({Table::OwnerBlob, session, blob});
    return {};
  }));
  // A failed collector transaction leaves the work discoverable after the next wake-up.
  f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
  assert(f.a->Collector().Run(f.call, "b", pass).code == KYTESTORE_UNAVAILABLE);
  for (int i = 0; i < 7; ++i) {
    f.store.now += MetadataGc::kDeferredUs + 1;
    run("b");
  }
  RequireCatalogSuccess(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    for (auto table : {Table::Work, Table::Group, Table::GcMember, Table::Blob, Table::Session, Table::GcDue})
      assert(tx.Range({table}, {table, UINT64_MAX, UINT64_MAX}, 1).empty());
    return {};
  }));
}
}  // namespace kytestore::tests::metaserver_service
