#include <cassert>

#include "metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

void CreationProbeHandoff(Fixture& f, MetadataStore& store) {
  f.options.writer_group_window = 1;
  f.options.creation_probe_max_attempts = 2;
  f.options.inventory_interval_seconds = 1;
  f.options.claim_lease_us = 1;
  f.Restart();
  BlobId id;
  SessionLease session;
  Decision<WriteView> opened;
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) {
    return f.a->CreateBlob(m, {16384, ReplicaType::Replica, "unconfirmed-create", {}, 3}, id);
  }));
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) { return f.a->CreateSession(m, "writer", session); }));
  RequireCatalogSuccess(
      f.RetryMutation([&](const Mutation& m) { return f.a->OpenWrite(m, id, session.session_id, opened); }));
  RequireCatalogSuccess(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto sessions = tx.Keys({Table::Session}, {Table::Session, UINT64_MAX}, 2);
    const StoreKey expected{Table::Session, session.session_id};
    assert(sessions.size() == 1 && sessions.front() == expected);
    return {};
  }));
  const auto& view = std::get<WriteView>(opened);
  const auto& plan = view.grant->groups.front();
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}, {}};
  writer.unpublished.emplace().started = 1;
  Decision<AdoptedEnd> closed;
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) { return f.a->CloseWriter(m, writer, closed); }));
  Decision<std::monostate> removed;
  RequireCatalogSuccess(f.RetryMutation([&](const Mutation& m) { return f.b->DeleteBlob(m, id, removed); }));
  std::vector<ReplicaWork> work;
  RequireCatalogSuccess(f.a->ClaimWork(f.call, "first", 8, work));
  assert(work.size() == 3 && work.front().Operation() == ReplicaWork::InspectCreation);
  const auto first = work.front();
  for (const auto& w : work)
    RequireCatalogSuccess(f.a->ReportWork(f.call, w.ticket, w.target, {KYTESTORE_IO_TIMEOUT}, {}));
  assert(f.b->ReportWork(f.call, first.ticket, first.target, {KYTESTORE_IO_TIMEOUT}, {}).code == KYTESTORE_CONFLICT);
  f.Restart();
  f.ExpireClaims();
  RequireCatalogSuccess(f.b->ClaimWork(f.call, "second", 8, work));
  assert(work.size() == 3 && work.front().ticket.claim_generation == first.ticket.claim_generation + 1);
  const auto parked = work;
  const auto& last = parked.front();
  for (const auto& w : parked) {
    WorkEvidence e;
    const auto absent = f.chunks.ApplyWork(f.call, w, e);
    assert(absent.code == KYTESTORE_NOT_FOUND);
    RequireCatalogSuccess(f.b->ReportWork(f.call, w.ticket, w.target, absent, e));
  }
  f.Restart();
  f.store.now += 7ULL * 86400 * 1000000;
  GcRound round;
  RequireCatalogSuccess(f.a->Collector().Run(f.call, "collector", round));
  RequireCatalogSuccess(f.a->ClaimWork(f.call, "later", 8, work));
  assert(work.empty());
  assert(f.a->ReportWork(f.call, last.ticket, last.target, {}, {}).code == KYTESTORE_CONFLICT);
  RequireCatalogSuccess(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX, UINT64_MAX}, 1).empty());
    const auto& t = tx.Required<TaskRecord>({Table::Work, last.ticket.task_id});
    assert(t.state == TaskState::AwaitingReconciliation && !tx.CanCollectTask(t) && t.failures == 2 &&
           t.last_error == KYTESTORE_NOT_FOUND &&
           std::get<DeleteWork>(t.work.action).creation_tag == plan.creation_tag);
    const auto& g = tx.Required<GroupRecord>({Table::Group, plan.plan.key.chunk_id});
    assert(g.state == GroupState::Retired && g.delete_revisions.at(0) == last.ticket.decision_revision);
    assert(tx.Required<BlobRecord>({Table::Blob, id.low}).deleted);
    return {};
  }));

  const auto& slot = plan.plan.replicas.at(last.target.replica.slot);
  auto disk = f.coordinator.SessionFor(slot.target);
  const StoreKey progress{Table::Inventory, 0, 0, disk.target.disk_id};
  // Release a durable timer explicitly so PostgreSQL exercises the exact same schedule as the controlled clock.
  auto due = [&](const DiskSession& target) {
    const StoreKey key{Table::Inventory, 0, 0, target.target.disk_id};
    RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
      auto scan = tx.Required<DiskInventoryRecord>(key);
      scan.next_due = 0;
      tx.Put(key, scan);
      return {};
    }));
  };
  bool more = false;
  uint64_t retry = 0;
  f.chunks.offline_disks.insert(disk.target.disk_id);
  assert(f.a->ReconcileDisk(f.call, disk, more, &retry).code == KYTESTORE_UNAVAILABLE && !more && retry == 1'000'000);
  due(disk);
  f.options.inventory_interval_seconds = 60;
  f.Restart();
  assert(f.a->ReconcileDisk(f.call, disk, more, &retry).code == KYTESTORE_UNAVAILABLE && !more && retry == 60'000'000);
  // A restart with a shorter interval must shorten the old failed-page timer once. The page remains
  // unacknowledged, and a second MS cannot push its new deadline out by observing the same disk.
  f.options.inventory_interval_seconds = 1;
  f.Restart();
  RequireCatalogSuccess(f.a->ReconcileDisk(f.call, disk, more, &retry));
  assert(!more && retry > 0 && retry <= 1'000'000);
  const auto first_retry = retry;
  RequireCatalogSuccess(f.b->ReconcileDisk(f.call, disk, more, &retry));
  assert(retry > 0 && retry <= first_retry);
  RequireCatalogSuccess(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Required<DiskInventoryRecord>(progress).completed);
    assert(tx.Required<TaskRecord>({Table::Work, last.ticket.task_id}).state == TaskState::AwaitingReconciliation);
    return {};
  }));
  f.chunks.offline_disks.clear();
  due(disk);
  f.Restart();
  RequireCatalogSuccess(f.b->ReconcileDisk(f.call, disk, more));
  assert(!more);
  RequireCatalogSuccess(f.b->ReconcileDisk(f.call, f.coordinator.SessionFor(parked[1].target.replica.target), more));
  RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    // Put one complete page of stale due entries ahead of this group. A collector must yield before reaching it
    // even when the test runs on an idle database.
    for (size_t i = 0; i < MetadataGc::kCandidatePage; ++i)
      tx.Put(MetadataGc::DueKey(Table::Blob, 10000 + i, 1), uint64_t{0});
    MetadataGc::Schedule(tx, Table::Group, plan.plan.key.chunk_id);
    return {};
  }));
  size_t slices = 0;
  do {
    // Even when the time budget allows only one candidate per slice, this finite backlog must drain.
    assert(++slices <= 2 * MetadataGc::kCandidatePage);
    RequireCatalogSuccess(f.a->Collector().Run(f.call, "collector", round));
  } while (round.busy);
  assert(slices >= 2);
  // One bounded group visit retires every proven slot on that page. The unscanned disk keeps its exact decision.
  RequireCatalogSuccess(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    const auto& group = tx.Required<GroupRecord>({Table::Group, plan.plan.key.chunk_id});
    for (size_t i = 0; i < parked.size(); ++i) {
      const auto& w = parked[i];
      assert(bool(tx.Find({Table::Work, w.ticket.task_id})) == (i == 2));
      assert(group.delete_revisions.at(w.target.replica.slot) == (i == 2 ? w.ticket.decision_revision : 0));
    }
    return {};
  }));
  RequireCatalogSuccess(f.b->ReconcileDisk(f.call, f.coordinator.SessionFor(parked[2].target.replica.target), more));
  for (unsigned i = 0; i < 6; ++i) {
    RequireCatalogSuccess(f.a->Maintain(f.call, 16));
    RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
      MetadataGc::Schedule(tx, Table::Group, plan.plan.key.chunk_id);
      MetadataGc::Schedule(tx, Table::Blob, id.low);
      return {};
    }));
    RequireCatalogSuccess(f.a->Collector().Run(f.call, "collector", round));
  }
  RequireCatalogSuccess(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    for (const auto& k : {StoreKey{Table::Work, last.ticket.task_id}, StoreKey{Table::Group, plan.plan.key.chunk_id},
                          StoreKey{Table::Physical, slot.unit_chunk_id}, StoreKey{Table::Blob, id.low}})
      assert(!tx.Find(k));
    return {};
  }));
  // The old Create finally reaches disk after the empty walk, catalog GC and an MS restart.
  f.chunks.CreateUnits(plan);
  const auto identity = std::pair{slot.unit_chunk_id, slot.slot};
  const auto old = f.chunks.units.at(identity);
  due(disk);
  f.faults.Once("ms.cs.inventory_delete_reply", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->ReconcileDisk(f.call, disk, more).code == KYTESTORE_OUTCOME_UNKNOWN &&
         !f.chunks.units.contains(identity));
  due(disk);
  f.Restart();
  RequireCatalogSuccess(f.b->ReconcileDisk(f.call, disk, more));
  // The late Create reached all three disks. Each independent inventory retires only its own local UID.
  for (const auto& w : std::span(parked).subspan(1)) {
    const auto& replica = w.target.replica;
    const auto peer = f.coordinator.SessionFor(replica.target);
    due(peer);
    RequireCatalogSuccess(f.b->ReconcileDisk(f.call, peer, more));
    assert(!f.chunks.units.contains({replica.unit_chunk_id, replica.slot}));
  }
  // The same numeric unit recreated by an independent owner survives subsequent inventories.
  auto& other = f.chunks.units[identity];
  other = old;
  ++other.slot.unique_id;
  other.creation_tag ^= 1;
  due(disk);
  RequireCatalogSuccess(f.a->ReconcileDisk(f.call, disk, more));
  assert(f.chunks.units.at(identity).slot.unique_id == old.slot.unique_id + 1);
  auto stale = disk;
  ++stale.session_id;
  assert(f.b->ReconcileDisk(f.call, stale, more).code == KYTESTORE_CONFLICT);
  due(disk);
  f.chunks.before_inventory_reply = [&] {
    bool again = false;
    uint64_t wait = 0;
    RequireCatalogSuccess(f.b->ReconcileDisk(f.call, disk, again, &wait));
    assert(!again && wait > 0);  // The first MS released its database connection but still owns the page.
    RequireCatalogSuccess(store.Run(f.call, true, [&](Transaction& tx) -> Status {
      auto expired = tx.Required<DiskInventoryRecord>(progress);
      expired.lease_until = tx.NowMicros();
      tx.Put(progress, expired);
      return {};
    }));
    RequireCatalogSuccess(f.b->ReconcileDisk(f.call, disk, again));
  };
  assert(f.a->ReconcileDisk(f.call, disk, more).code == KYTESTORE_CONFLICT);
  assert(f.chunks.units.at(identity).slot.unique_id == old.slot.unique_id + 1);
  due(disk);
  f.options.inventory_interval_seconds = 0;
  f.Restart();
  f.chunks.units[identity] = old;
  RequireCatalogSuccess(f.a->ReconcileDisk(f.call, disk, more));
  assert(!more && f.chunks.units.contains(identity));  // A restore can inspect disks with automatic collection paused.
}
}  // namespace kytestore::tests::metaserver_service
