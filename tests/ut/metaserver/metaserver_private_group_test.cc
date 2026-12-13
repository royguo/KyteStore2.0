#include <cassert>

#include "metaserver/frozen_quorum.h"
#include "metaserver/group_grant_policy.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

static void EmptyPrivateUawWithFirstDataDiskOffline() {
  for (const EcLayout layout : {EcLayout{4, 2, 65536}, EcLayout{8, 3, 65536}}) {
    GroupRecord group;
    auto& plan = group.chunk.plan;
    plan.replica_type = ReplicaType::EcUaw;
    plan.ec = layout;
    const size_t formal = layout.data_units + layout.parity_units;
    plan.replicas.resize(formal + layout.parity_units);
    group.fences.resize(plan.replicas.size());
    for (size_t i = 1; i < plan.replicas.size(); ++i) group.fences[i].emplace().absent = true;
    assert(FrozenQuorum::EmptyPrivate(group));
    // With D0 unavailable, a missing redo proof or any observed payload requires normal recovery.
    group.fences.back().reset();
    assert(!FrozenQuorum::EmptyPrivate(group));
    group.fences[0].emplace().absent = true;
    assert(FrozenQuorum::EmptyPrivate(group));
    group.fences[0].reset();
    auto& proof = group.fences.back().emplace();
    auto& redo = plan.replicas.back();
    redo.unique_id = proof.stable.unique_id = 7;
    proof.stable.disposition.phase = ChunkPhase::Frozen;
    assert(FrozenQuorum::EmptyPrivate(group));
    proof.stable.length = 1;
    assert(!FrozenQuorum::EmptyPrivate(group));
    proof.stable.length = 0;
    group.confirmed = 1;
    assert(!FrozenQuorum::EmptyPrivate(group));
    group.confirmed = 0;
    for (size_t i = layout.data_units; i < formal; ++i) group.fences[i].reset();
    assert(!FrozenQuorum::EmptyPrivate(group));
  }
}

static void AdaptiveGrantSizing() {
  constexpr uint64_t unit = UINT64_C(64) << 20;
  const auto limit = ServiceOptions{}.writer_group_window;
  BlobState b;
  b.replica_type = ReplicaType::Replica;
  b.replica_count = 3;
  b.capacity_bytes = UINT64_C(128) << 30;
  assert(GroupGrantPolicy::Plan(b, 0, 0, unit, limit).placements == 64);
  assert(GroupGrantPolicy::Plan(b, 1, 0, unit, limit).placements == 1);
  assert(GroupGrantPolicy::Plan(b, unit + 1, unit, unit, limit).placements == 1);
  assert(GroupGrantPolicy::Plan(b, unit, unit, unit, limit).placements == 64);
  assert(GroupGrantPolicy::Plan(b, UINT64_MAX, b.capacity_bytes - 1, unit, limit).placements == 1);
  b.first_valid_offset = 5 * unit;
  assert(GroupGrantPolicy::Plan(b, 2 * unit, 6 * unit, unit, limit).placements == 1);
  assert(GroupGrantPolicy::Plan(b, 0, b.CapacityEnd(), unit, limit).placements == 0);
  b.replica_count = 64;
  assert(GroupGrantPolicy::Plan(b, 0, b.first_valid_offset, unit, limit).placements == 4);
  b.replica_count = 0;
  for (auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    b.replica_type = type;
    b.ec = {4, 2, 512 << 10};
    assert(GroupGrantPolicy::Plan(b, 0, b.first_valid_offset, unit, limit).placements == 16);
    const auto large = GroupGrantPolicy::Plan(b, UINT64_C(20) << 30, b.first_valid_offset, unit, limit);
    assert(large.groups == 80 && large.placements == 16);
    assert(GroupGrantPolicy::Plan(b, 300U << 20, b.first_valid_offset, unit, limit).placements == 2);
    assert(GroupGrantPolicy::PayloadBytes(b, unit + 4096) == 4 * unit);
    b.ec = {8, 3, 512 << 10};
    assert(GroupGrantPolicy::Plan(b, 0, b.first_valid_offset, unit, limit).placements == 8);
  }
}

static void DiskReuseGrantReplay() {
  Fixture f;
  f.options.writer_group_window = 16;
  f.options.grant_placement.reuse_disks = true;
  f.Restart();
  BlobId id;
  SessionLease session;
  assert(f.a->CreateBlob(f.Mut(), {1U << 20, ReplicaType::Replica, "disk-reuse", {}, 3}, id).ok());
  assert(f.a->CreateSession(f.Mut(), "owner", session).ok());
  const auto request = f.Mut();
  std::array<GroupPlacement, 16> expected;
  const PlacementPolicy policy(f.coordinator.disks);
  assert(policy.SelectWindow(3, id, request.operation_id, expected, {.reuse_disks = true}).ok());
  auto verify = [&](const Decision<WriteView>& decision) {
    const auto& grant = std::get<WriteView>(decision).grant;
    assert(grant && grant->groups.size() == expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      const auto& slots = grant->groups[i].plan.replicas;
      assert(slots.size() == 3);
      for (size_t j = 0; j < slots.size(); ++j) assert(slots[j].target.disk_id == expected[i].disks[j].disk_id);
    }
  };
  Decision<WriteView> open;
  assert(f.a->OpenWrite(request, id, session.session_id, open).ok());
  verify(open);
  // The peer has a different placement setting and directory. The committed decision owns all targets.
  f.options.grant_placement.reuse_disks = false;
  f.coordinator.disks.front().accepts_new_groups = false;
  f.Restart();
  assert(f.b->OpenWrite(request, id, session.session_id, open).ok());
  verify(open);
}

static void AdaptiveGrantReplayAndCleanup() {
  Fixture f;
  f.options.writer_group_window = ServiceOptions{}.writer_group_window;
  f.Restart();
  BlobId id, replay;
  BlobCreateOptions options{2U << 20, ReplicaType::Replica, "adaptive", {}, 3, 1};
  auto create = f.Mut();
  assert(f.a->CreateBlob(create, options, id).ok());
  ++options.expected_blob_size_bytes;
  assert(f.b->CreateBlob(create, options, replay).code == KYTESTORE_CONFLICT);
  --options.expected_blob_size_bytes;
  assert(f.b->CreateBlob(create, options, replay).ok() && replay.low == id.low);
  SessionLease session;
  Decision<WriteView> open;
  assert(f.a->CreateSession(f.Mut(), "owner", session).ok());
  assert(f.b->OpenWrite(f.Mut(), id, session.session_id, open).ok());
  auto view = std::get<WriteView>(open);
  assert(view.grant && view.grant->groups.size() == 1 && f.chunks.units.empty());
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  auto consume = [&](const PreparedChunkGroup& g) {
    f.chunks.CreateUnits(g);
    writer.unpublished->completed.push_back(f.chunks.Write(g.plan, "x"));
    ++writer.unpublished->started;
  };
  const auto& first = view.grant->groups.front();
  consume(first);
  const auto refill = f.Mut();
  GroupGrant next;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->RefillGroups(refill, writer, first.plan.key, next).code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  assert(f.b->RefillGroups(refill, writer, first.plan.key, next).ok() && next.groups.size() == 64);
  assert(f.chunks.units.size() == 3);
  writer.unpublished.emplace();
  for (const auto& g : next.groups) consume(g);
  GroupGrant unused;
  // A bad receipt in the second SQL page must roll back the whole refill, including its first page.
  ++writer.unpublished->completed[16].key.index;
  assert(f.b->RefillGroups(f.Mut(), writer, next.groups.back().plan.key, unused).code == KYTESTORE_CONFLICT);
  --writer.unpublished->completed[16].key.index;
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(b.staged == 1 && b.staged_end == 1 && b.reserved_chunk_ids.remaining == 64);
                    assert(!tx.Required<GroupRecord>({Table::Group, next.groups.front().plan.key.chunk_id}).confirmed);
                    return {};
                  })
             .ok());
  assert(f.b->RefillGroups(f.Mut(), writer, next.groups.back().plan.key, unused).ok() && unused.groups.size() == 64);
  const auto ready = f.chunks.units.size();
  writer.unpublished.emplace();
  Decision<AdoptedEnd> closed;
  assert(f.a->CloseWriter(f.Mut(), writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 65);
  assert(f.chunks.units.size() == ready);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(b.expected_blob_size_bytes == 1 && !b.staged && !b.staged_end && b.grants.empty() &&
                           !b.reserved_chunk_ids.remaining);
                    for (const auto& g : unused.groups) assert(!tx.Find({Table::Group, g.plan.key.chunk_id}));
                    return {};
                  })
             .ok());
}

static void PublishGroupBatch(bool has_staged_prefix) {
  constexpr size_t window = 16;
  Fixture f;
  f.options.writer_group_window = window;
  f.Restart();
  BlobId id;
  assert(
      f.a->CreateBlob(f.Mut(), {2U << 20, ReplicaType::Replica, "batch", {}, 3, has_staged_prefix ? 1U : 0U}, id).ok());
  SessionLease lease;
  Decision<WriteView> open;
  assert(f.a->CreateSession(f.Mut(), "writer", lease).ok());
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, open).ok());
  auto& view = std::get<WriteView>(open);
  GroupGrant grant = *view.grant;
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace();
  if (has_staged_prefix) {
    assert(grant.groups.size() == 1);
    const auto first = grant.groups.front();
    f.chunks.CreateUnits(first);
    w.unpublished->started = 1;
    w.unpublished->completed.push_back(f.chunks.Write(first.plan, "a"));
    assert(f.a->RefillGroups(f.Mut(), w, first.plan.key, grant).ok());
    w.unpublished.emplace();
  }
  assert(grant.groups.size() == window);
  for (const auto& group : grant.groups) {
    f.chunks.CreateUnits(group);
    w.unpublished->completed.push_back(f.chunks.Write(group.plan, "b"));
  }
  w.tail = std::move(w.unpublished->completed.back());
  w.unpublished->completed.pop_back();
  w.unpublished->started = window;
  const size_t end = window + has_staged_prefix;
  Decision<PublishedEnd> synced;
  Decision<AdoptedEnd> closed;
  if (has_staged_prefix) {
    // The last receipt falls in the second SQL page. Rejecting it must also roll back the first page's Seal work.
    ++w.tail->key.index;
    assert(f.a->SyncWriter(f.Mut(), w, end, synced).code == KYTESTORE_CONFLICT);
    --w.tail->key.index;
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                      assert(b.staged == 1 && b.staged_end == 1 && b.state.sealed_prefix_end == 0);
                      assert(tx.Keys({Table::Mapping, id.low}, {Table::Mapping, id.low, UINT64_MAX}, 1).empty());
                      assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty());
                      assert(tx.Required<GroupRecord>({Table::Group, b.grants.front()}).state == GroupState::Prepared);
                      return {};
                    })
               .ok());
  }
  const auto op = f.Mut();
  const auto reads = f.store.group_read_batches.load();
  const auto writes = f.store.group_save_batches.load();
  if (has_staged_prefix) {
    assert(f.b->SyncWriter(op, w, end, synced).ok() && std::get<PublishedEnd>(synced).published_end == end);
  } else {
    f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.a->CloseWriter(op, w, closed).code == KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.b->CloseWriter(op, w, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == end);
  }
  const size_t batches = has_staged_prefix ? 2 : 1;
  assert(f.store.group_read_batches == reads + batches && f.store.group_save_batches == writes + batches);
  BlobReadMap map;
  assert(f.b->OpenRead(f.call, id, map).ok() && map.Valid(id) && map.info.eof == end);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Keys({Table::Mapping, id.low}, {Table::Mapping, id.low, UINT64_MAX}, end + 1).size() ==
                           end - has_staged_prefix);
                    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, end * 3 + 1).size() ==
                           (end - has_staged_prefix) * 3);
                    return {};
                  })
             .ok());
}

static void LargeHintReservesNumbersAcrossFailover() {
  constexpr uint64_t gib = UINT64_C(1) << 30;
  Fixture f;
  f.options.unit_capacity = 64U << 20;
  f.options.writer_group_window = ServiceOptions{}.writer_group_window;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {32 * gib, ReplicaType::EcUaw, "reserved-ids", {4, 2, 512U << 10}, 0, 20 * gib}, id)
             .ok());
  SessionLease lease;
  Decision<WriteView> decision;
  assert(f.a->CreateSession(f.Mut(), "writer", lease).ok());
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
  const auto& view = std::get<WriteView>(decision);
  assert(view.grant && view.grant->groups.size() == 16 && f.chunks.units.empty());
  const auto stride = 1 + view.grant->groups.front().plan.replicas.size();
  uint64_t reserved_first = 0;
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& range = tx.Required<BlobRecord>({Table::Blob, id.low}).reserved_chunk_ids;
                    assert(range.remaining == 64 * stride);
                    reserved_first = range.last - range.remaining + 1;
                    assert(!tx.Find({Table::Group, reserved_first}) && !tx.Find({Table::Physical, reserved_first + 1}));
                    return {};
                  })
             .ok());
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  for (const auto& g : view.grant->groups) {
    f.chunks.CreateUnits(g);
    writer.unpublished->completed.push_back(f.chunks.Write(g.plan, "x"));
    ++writer.unpublished->started;
  }
  f.Restart();
  GroupGrant next;
  assert(f.b->RefillGroups(f.Mut(), writer, view.grant->groups.back().plan.key, next).ok());
  assert(next.groups.size() == 16 && next.groups.front().plan.key.chunk_id == reserved_first);
  writer.unpublished.emplace();
  Decision<AdoptedEnd> closed;
  assert(f.a->CloseWriter(f.Mut(), writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 16);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(!b.reserved_chunk_ids.remaining && b.grants.empty());
                    assert(!tx.Find({Table::Group, reserved_first}) && !tx.Find({Table::Physical, reserved_first + 1}));
                    return {};
                  })
             .ok());
}

static void OpenWithoutSparePlacement() {
  Fixture f;
  auto id = f.SeedSealedGroup("private-no-spares");
  auto disks = std::move(f.coordinator.disks);
  f.options.writer_group_window = 4;
  f.Restart();
  SessionLease lease;
  assert(f.a->CreateSession(f.Mut(), "reader-writer", lease).ok());
  Decision<WriteView> decision;
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
  const auto& view = std::get<WriteView>(decision);
  assert(view.append_offset == 4096 && view.grant && view.grant->groups.empty());
  WriterProgress w{{view.owner, view.view.state.map_version, 4096}};
  w.unpublished.emplace();
  GroupGrant next;
  assert(f.a->RefillGroups(f.Mut(), w, {}, next).code == KYTESTORE_UNAVAILABLE);
  f.coordinator.disks = std::move(disks);
  f.Restart();
  assert(f.b->RefillGroups(f.Mut(), w, {}, next).ok() && !next.groups.empty());
}

static void PrivateTakeover() {
  Fixture f;
  f.options.writer_group_window = 2;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {1U << 20, ReplicaType::Replica, "private-takeover", {}, 3}, id).ok());
  SessionLease lease;
  assert(f.a->CreateSession(f.Mut(), "lost", lease).ok());
  Decision<WriteView> decision;
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
  const auto& view = std::get<WriteView>(decision);
  const auto old_map_version = view.view.state.map_version;
  WriterProgress w{{view.owner, old_map_version, 0}};
  w.unpublished.emplace();
  for (const auto& plan : view.grant->groups) {
    f.chunks.CreateUnits(plan);
    w.unpublished->completed.push_back(f.chunks.Write(plan.plan, "A"));
    ++w.unpublished->started;
  }
  GroupGrant next;
  assert(f.a->RefillGroups(f.Mut(), w, view.grant->groups.back().plan.key, next).ok());
  const auto& grants = next.groups;
  for (size_t i = 0; i < 2; ++i) {
    f.chunks.CreateUnits(grants[i]);
    f.chunks.Write(grants[i].plan, i ? "tail" : "prefix");
  }
  // A missing target has no UID recorded at MS. Keep it out of the read map and adopt both acknowledged groups.
  const auto& lost = grants[1].plan.replicas.back();
  f.chunks.offline_disks.insert(lost.target.disk_id);
  f.store.now += f.options.session_lease_us + 1;
  auto targets = std::move(f.coordinator.disks);
  f.Restart();
  SessionLease successor;
  assert(f.b->CreateSession(f.Mut(), "next", successor).ok());
  assert(f.b->OpenWrite(f.Mut(), id, successor.session_id, decision).ok() && std::holds_alternative<Pending>(decision));
  BlobReadMap recovering;
  assert(f.a->OpenRead(f.call, id, recovering).ok() && recovering.Valid(id));
  assert(recovering.info.eof == 2 && recovering.info.map_version > old_map_version);
  f.coordinator.disks = std::move(targets);
  bool closed = false;
  for (unsigned round = 0; round < 100 && !closed; ++round) {
    f.Pump();
    f.store.now += 25000;
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      closed = !tx.Required<BlobRecord>({Table::Blob, id.low}).owner;
                      return {};
                    })
               .ok());
  }
  assert(closed);
  BlobReadMap map;
  assert(f.b->OpenRead(f.call, id, map).ok() && map.Valid(id) && map.info.eof == 12);
  const auto& block = map.blocks.back();
  assert(block.groups.size() == 4);
  assert(!(block.groups.back().eligible_slots & (UINT64_C(1) << lost.slot)));
  assert(!block.unique_ids[9 + lost.slot]);
}

static void FrozenPrivateCleanup() {
  Fixture f;
  f.options.writer_group_window = 1;
  f.Restart();
  BlobId id;
  SessionLease session;
  Decision<WriteView> open;
  assert(f.a->CreateBlob(f.Mut(), {16384, ReplicaType::Replica, "late-freeze", {}, 3}, id).ok());
  assert(f.a->CreateSession(f.Mut(), "lost-writer", session).ok());
  assert(f.a->OpenWrite(f.Mut(), id, session.session_id, open).ok());
  const auto& group = std::get<WriteView>(open).grant->groups.front();
  f.chunks.CreateUnits(group);
  f.store.now += f.options.session_lease_us + 1;
  assert(f.a->Maintain(f.call, 16).ok());
  std::vector<ReplicaWork> work;
  assert(f.a->ClaimWork(f.call, "fence", 16, work).ok() && work.size() == 3);
  for (size_t i = 0; i < work.size(); ++i) {
    const auto& w = work[i];
    FenceReceipt proof;
    assert(w.Operation() == ReplicaWork::Fence && !w.target.replica.unique_id);
    assert(f.chunks.FenceTail(f.call, {w.target, std::get<FenceWork>(w.action)}, proof).ok());
    // All disks froze, but the reply carrying the first UID never reached MS. Two empty votes retire the group.
    if (i == 0)
      assert(f.a->ReportWork(f.call, w.ticket, w.target, {KYTESTORE_IO_TIMEOUT}, {}).ok());
    else
      assert(f.a->ReportWork(f.call, w.ticket, w.target, {}, proof).ok());
  }
  const auto lost = work.front().target.replica;
  assert(f.a->ClaimWork(f.call, "discover", 16, work).ok() && work.size() == 3);
  for (const auto& w : work) {
    WorkEvidence evidence;
    assert(w.Operation() == (w.target.replica.slot == lost.slot ? ReplicaWork::InspectCreation : ReplicaWork::Cleanup));
    assert(f.chunks.ApplyWork(f.call, w, evidence).ok());
    assert(f.a->ReportWork(f.call, w.ticket, w.target, {}, evidence).ok());
  }
  f.Restart();
  assert(f.b->ClaimWork(f.call, "clean", 16, work).ok() && work.size() == 1);
  auto w = work.front();
  const auto& unit = f.chunks.units.at({lost.unit_chunk_id, lost.slot});
  assert(w.Operation() == ReplicaWork::Cleanup && w.target.replica.unique_id == unit.slot.unique_id);
  const auto& cleanup = std::get<CleanupWork>(w.action);
  assert(cleanup.seal_revision && cleanup.final_seal && cleanup.final_seal->freeze == unit.freeze);
  auto foreign = w;
  ++std::get<CleanupWork>(foreign.action).final_seal->freeze.freeze_operation_id;
  WorkEvidence receipt;
  assert(f.chunks.ApplyWork(f.call, foreign, receipt).code == KYTESTORE_CONFLICT);

  // Replay the ordinary Delete actually found in persisted queues after the missed Freeze. Its failing claim
  // must create one token-bound successor. Replaying the old receipt cannot clear the physical binding.
  assert(f.store
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    const auto* original = tx.Get<TaskRecord>({Table::Work, w.ticket.task_id});
                    auto pending = *original;
                    pending.work.action = DeleteWork{};
                    tx.SaveTask(original, std::move(pending));
                    return {};
                  })
             .ok());
  w.action = DeleteWork{};
  const auto frozen = f.chunks.ApplyWork(f.call, w, receipt);
  assert(frozen.code == KYTESTORE_CHUNK_FROZEN);
  assert(f.b->ReportWork(f.call, w.ticket, w.target, frozen, {}).ok());
  assert(f.a->ReportWork(f.call, w.ticket, w.target, frozen, {}).ok());
  assert(f.a->ClaimWork(f.call, "finish", 16, work).ok() && work.size() == 1);
  const auto& retry = work.front();
  assert(retry.Operation() == ReplicaWork::Cleanup && retry.ticket.task_id != w.ticket.task_id &&
         retry.ticket.decision_revision == w.ticket.decision_revision &&
         retry.target.replica.unique_id == unit.slot.unique_id);
  assert(f.chunks.ApplyWork(f.call, retry, receipt).ok());
  assert(f.b->ReportWork(f.call, retry.ticket, retry.target, {}, receipt).ok());
  assert(f.chunks.units.empty());
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& retired = tx.Required<GroupRecord>({Table::Group, group.plan.key.chunk_id});
                    assert(retired.state == GroupState::Retired &&
                           std::ranges::all_of(retired.delete_revisions, [](auto rev) { return !rev; }));
                    return {};
                  })
             .ok());
}

static void UncertainClosePublishesConfirmedPredecessors(bool prior_cut) {
  Fixture f;
  f.options.writer_group_window = 2;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {1U << 20, ReplicaType::Replica, "uncertain-private-tail", {}, 3}, id).ok());
  SessionLease lease;
  Decision<WriteView> opened;
  if (prior_cut) {
    // A foreign Truncate must fence a private writer before rejecting a target beyond its actual EOF.
    // That target belongs to the rejected operation, even when a later Close also needs fencing.
    assert(f.a->CreateSession(f.Mut(), "previous", lease).ok());
    assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, opened).ok());
    f.chunks.CreateUnits(std::get<WriteView>(opened).grant->groups.front());
    const auto cut = f.Mut();
    const auto guard = f.Guard(id);
    Decision<AdoptedEnd> result;
    assert(f.b->TruncateBlob(cut, id, 10, guard, result).ok() && std::holds_alternative<Pending>(result));
    f.store.now += f.options.session_lease_us + 1;
    assert(f.Pump().ok());
    f.Restart();
    assert(f.a->TruncateBlob(cut, id, 10, guard, result).code == KYTESTORE_OUT_OF_RANGE);
  }
  assert(f.a->CreateSession(f.Mut(), "writer", lease).ok());
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, opened).ok());
  const auto& view = std::get<WriteView>(opened);
  const auto& grants = view.grant->groups;
  assert(grants.size() == 2);
  for (const auto& grant : grants) f.chunks.CreateUnits(grant);
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace();
  w.unpublished->started = 2;
  w.unpublished->completed.push_back(f.chunks.Write(grants[0].plan, "A"));
  w.tail = f.chunks.Write(grants[1].plan, "B");
  // All disks accepted "CD" after the last confirmed byte, but its Append reply was lost.
  f.chunks.Write(grants[1].plan, "BCD", 2);
  w.outcome_unknown = true;
  const auto close = f.Mut();
  Decision<AdoptedEnd> result;
  assert(f.a->CloseWriter(close, w, result).ok() && std::holds_alternative<Pending>(result));
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(b.state.sealed_prefix_end == 1 && b.state.map_version == view.view.state.map_version + 1);
                    assert(b.recovering && b.active == grants[1].plan.key.chunk_id);
                    assert(tx.Required<GroupRecord>({Table::Group, b.active}).confirmed == 1);
                    assert(!tx.Find({Table::Mapping, id.low, 1}));
                    return {};
                  })
             .ok());
  f.Restart();
  // The private Create lease must expire before its final disk observations become authoritative.
  f.store.now += f.options.session_lease_us + 1;
  for (unsigned i = 0; i < 64 && std::holds_alternative<Pending>(result); ++i) {
    assert(f.Pump().ok());
    assert(f.b->CloseWriter(close, w, result).ok());
  }
  assert(std::get<AdoptedEnd>(result).adopted_end == 4);
  assert(f.a->CloseWriter(close, w, result).ok() && std::get<AdoptedEnd>(result).adopted_end == 4);
  BlobReadMap map;
  assert(f.a->OpenRead(f.call, id, map).ok() && map.Valid(id) && map.info.eof == 4);
}

static void PublishedTailInspection() {
  Fixture f;
  f.options.writer_group_window = 1;
  f.Restart();
  BlobId id;
  SessionLease lease;
  Decision<WriteView> opened;
  assert(f.a->CreateBlob(f.Mut(), {6, ReplicaType::Replica, "published-tail", {}, 3}, id).ok());
  assert(f.a->CreateSession(f.Mut(), "writer", lease).ok());
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, opened).ok());
  const auto& view = std::get<WriteView>(opened);
  const auto& group = view.grant->groups.front();
  f.chunks.CreateUnits(group);
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace().started = 1;
  w.tail = f.chunks.Write(group.plan, "prefix");
  const auto sync = f.Mut();
  Decision<PublishedEnd> published;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->SyncWriter(sync, w, 6, published).code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  assert(f.b->SyncWriter(sync, w, 6, published).ok() && std::get<PublishedEnd>(published).published_end == 6);
  BlobReadMap map;
  assert(f.a->OpenRead(f.call, id, map).ok() && map.Valid(id) && map.info.eof == 6);
  Decision<AdoptedEnd> unchanged;
  assert(f.a->TruncateBlob(f.Mut(), id, 6, f.Guard(id), unchanged).ok() &&
         std::get<AdoptedEnd>(unchanged).adopted_end == 6);
  PublishedEnd live;
  assert(f.b->ConfirmSync(f.call, w.position, group.plan.key, 6, live).ok());
  const auto& source = group.plan.replicas.front();
  ChunkCheckHint hint{id,
                      group.plan.key.chunk_id,
                      source.slot,
                      source.target,
                      source.unit_chunk_id,
                      map.blocks.front().unique_ids.front(),
                      7};
  assert(f.a->RequestChunkCheck(f.call, hint).code == KYTESTORE_OUT_OF_RANGE);
  hint.read_end = 6;
  ++hint.unique_id;
  assert(f.a->RequestChunkCheck(f.call, hint).code == KYTESTORE_CONFLICT);
  --hint.unique_id;
  assert(f.a->RequestChunkCheck(f.call, hint).ok() && f.b->RequestChunkCheck(f.call, hint).ok());
  std::vector<ReplicaWork> checks;
  assert(f.a->ClaimWork(f.call, "watch", 16, checks).ok() && checks.size() == 1);
  assert(std::holds_alternative<CheckChunkWork>(checks.front().action));
  WorkEvidence proof;
  assert(f.chunks.ApplyWork(f.call, checks.front(), proof).ok());
  assert(f.b->ReportWork(f.call, checks.front().ticket, checks.front().target, {}, proof).ok());
  assert(f.b->OpenRead(f.call, id, map).ok() && map.info.eof == 6 &&
         map.blocks.front().groups.front().eligible_slots == 7);
  // Fencing an unresolved Append on this same grant preserves the published prefix.
  w.outcome_unknown = true;
  Decision<AdoptedEnd> closed;
  auto close = f.Mut();
  assert(f.a->CloseWriter(close, w, closed).ok() && std::holds_alternative<Pending>(closed));
  f.store.now += f.options.session_lease_us + 1;
  for (unsigned i = 0; i != 32 && std::holds_alternative<Pending>(closed); ++i) {
    assert(f.Pump().ok());
    assert(f.b->CloseWriter(close, w, closed).ok());
  }
  assert(std::get<AdoptedEnd>(closed).adopted_end == 6);
}

static void RefillPreservesPublishedTail() {
  Fixture f;
  f.options.writer_group_window = 1;
  f.Restart();
  BlobId id;
  SessionLease session;
  Decision<WriteView> opened;
  assert(f.a->CreateBlob(f.Mut(), {1U << 20, ReplicaType::EcUaw, "staged-active", {4, 2, 16384}}, id).ok());
  assert(f.a->CreateSession(f.Mut(), "writer", session).ok());
  assert(f.a->OpenWrite(f.Mut(), id, session.session_id, opened).ok());
  const auto& view = std::get<WriteView>(opened);
  const auto& g = view.grant->groups.front();
  f.chunks.CreateUnits(g);
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace().started = 1;
  w.tail = f.chunks.Write(g.plan, "abc");
  Decision<PublishedEnd> published;
  assert(f.a->SyncWriter(f.Mut(), w, 3, published).ok());
  w.position.map_version = std::get<PublishedEnd>(published).map_version;
  auto extension = f.chunks.Write(g.plan, "abcdef", 2);
  w.unpublished->completed.push_back(extension);
  w.tail.reset();
  GroupGrant next;
  assert(f.b->RefillGroups(f.Mut(), w, g.plan.key, next).ok() && !next.groups.empty());
  f.Restart();
  BlobReadMap read;
  assert(f.b->OpenRead(f.call, id, read).ok() && read.Valid(id) && read.info.eof == 3);
  assert(read.blocks.front().tails.front().protected_end == 3);
  w.unpublished.emplace();
  assert(f.a->SyncWriter(f.Mut(), w, 6, published).ok());
  assert(f.b->OpenRead(f.call, id, read).ok() && read.Valid(id) && read.info.eof == 6);
  assert(read.blocks.front().tails.front().protected_end == 6);
}

static void WriterCloseRecovery(bool lost_reply) {
  Fixture f;
  f.options.writer_group_window = 1;
  f.Restart();
  BlobId id, other;
  SessionLease owner;
  assert(f.a->CreateBlob(f.Mut(), {1024, ReplicaType::Replica, "closing", {}, 3}, id).ok());
  assert(f.a->CreateSession(f.Mut(), "writer", owner).ok());
  Decision<WriteView> opened;
  if (!lost_reply) {
    assert(f.a->CreateBlob(f.Mut(), {1024, ReplicaType::Replica, "shared", {}, 3}, other).ok());
    assert(f.a->OpenWrite(f.Mut(), other, owner.session_id, opened).ok());
  }
  assert(f.a->OpenWrite(f.Mut(), id, owner.session_id, opened).ok());
  const auto& view = std::get<WriteView>(opened);
  const auto& g = view.grant->groups.front();
  f.chunks.CreateUnits(g);
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace().started = 1;
  writer.tail = f.chunks.Write(g.plan, "ready");
  const auto op = f.Mut();
  WriterCloseReply reply;
  if (lost_reply) f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  auto status = f.a->CloseHandle(op, writer, reply);
  assert(status.code == (lost_reply ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_OK));
  assert(reply.seals.size() == (lost_reply ? 0 : 1));
  if (!lost_reply) assert(reply.seals.front().group_id == g.plan.key.chunk_id && reply.seals.front().first_task);
  f.Restart();
  WriterCloseReply replay;
  assert(f.b->CloseHandle(op, writer, replay).ok() && std::get<AdoptedEnd>(replay.decision).adopted_end == 5);
  assert(replay.seals.empty());
  BlobState state;
  assert(f.b->StatBlob(f.call, id, state).ok() && state.published_end == 5 && state.sealed_prefix_end == 5);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Required<SessionRecord>({Table::Session, owner.session_id}).closed == lost_reply);
                    return {};
                  })
             .ok());
  // A committed Close is sufficient even if its reply was lost. A peer can claim every slot immediately.
  std::vector<ReplicaWork> pending;
  assert(f.b->ClaimWork(f.call, "worker", 64, pending).ok() && pending.size() == 3);
  for (const auto& job : pending) assert(job.ticket.claim_generation == 1);
  WorkEvidence proof;
  const auto& first = pending.front();
  assert(f.chunks.ApplyWork(f.call, first, proof).ok());
  auto wrong = std::get<UnitWorkReceipt>(proof);
  ++wrong.target.replica.unique_id;
  assert(f.b->ReportWork(f.call, first.ticket, first.target, {}, wrong).code == KYTESTORE_CONFLICT);
  ++wrong.physical_end;
  wrong.target = first.target;
  assert(f.a->ReportWork(f.call, first.ticket, first.target, {}, wrong).code == KYTESTORE_CONFLICT);
  assert(f.a->ReportWork(f.call, first.ticket, first.target, {}, proof).ok());
  assert(f.b->ReportWork(f.call, first.ticket, first.target, {}, proof).ok());
  // Remaining claims can be recovered after the executing MS disappears.
  f.ExpireClaims();
  assert(f.Pump().ok());
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& stored = tx.Required<GroupRecord>({Table::Group, g.plan.key.chunk_id});
                    assert(std::ranges::all_of(stored.durable, [](bool done) { return done; }));
                    return {};
                  })
             .ok());
}

void PrivateGroupContract() {
  DiskReuseGrantReplay();
  EmptyPrivateUawWithFirstDataDiskOffline();
  PublishedTailInspection();
  RefillPreservesPublishedTail();
  WriterCloseRecovery(false);
  WriterCloseRecovery(true);
  AdaptiveGrantSizing();
  AdaptiveGrantReplayAndCleanup();
  PublishGroupBatch(false);
  PublishGroupBatch(true);
  LargeHintReservesNumbersAcrossFailover();
  OpenWithoutSparePlacement();
  PrivateTakeover();
  FrozenPrivateCleanup();
  UncertainClosePublishesConfirmedPredecessors(false);
  UncertainClosePublishesConfirmedPredecessors(true);
  Fixture f;
  f.options.writer_group_window = 4;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {1024U * 1024, ReplicaType::Replica, "private-contract", {}, 3}, id).ok());
  SessionLease lease;
  assert(f.a->CreateSession(f.Mut(), "owner", lease).ok());
  auto open = [&] {
    Decision<WriteView> decision;
    assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
    return std::get<WriteView>(decision);
  };
  auto view = open();
  assert(view.grant && view.grant->groups.size() == 4 && !view.candidate);
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  Decision<AdoptedEnd> closed;
  const auto close = f.Mut();
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->CloseWriter(close, writer, closed).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.b->CloseWriter(close, writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 0);
  auto first = view.grant->groups.front().plan.key;
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty());
                    for (const auto& g : view.grant->groups) {
                      assert(!tx.Find({Table::Group, g.plan.key.chunk_id}));
                      for (const auto& slot : g.plan.replicas) assert(!tx.Find({Table::Physical, slot.unit_chunk_id}));
                    }
                    return {};
                  })
             .ok());
  view = open();
  assert(view.grant->groups.front().plan.key.chunk_id > first.chunk_id);
  writer = {{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  const auto& grants = view.grant->groups;
  writer.unpublished->started = 4;
  for (const auto& candidate : grants) {
    f.chunks.CreateUnits(candidate);
    writer.unpublished->completed.push_back(f.chunks.Write(candidate.plan, "payload"));
  }
  // A mismatched publication boundary rejects Sync after it tentatively builds the map and Seal tickets.
  // Rolling back that decision must leave all four groups private and eligible for a later valid refill.
  Decision<PublishedEnd> durable;
  assert(f.a->SyncWriter(f.Mut(), writer, 29, durable).code == KYTESTORE_CONFLICT);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(!b.staged && !b.state.sealed_prefix_end && b.grants.size() == 4);
                    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty());
                    for (const auto& g : grants) {
                      const auto& row = tx.Required<GroupRecord>({Table::Group, g.plan.key.chunk_id});
                      assert(row.state == GroupState::Prepared && !row.confirmed);
                      assert(!tx.Find({Table::Physical, g.plan.key.chunk_id}));
                    }
                    return {};
                  })
             .ok());
  GroupGrant more;
  const auto refill = f.Mut();
  const auto cursor = grants.back().plan.key;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->RefillGroups(refill, writer, cursor, more).code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  assert(f.b->RefillGroups(refill, writer, cursor, more).ok() && more.groups.size() == 4);
  const auto old = writer;
  writer.unpublished.emplace();
  BlobState stat;
  assert(f.a->StatBlob(f.call, id, stat).ok() && !stat.open_tail && !stat.sealed_prefix_end);
  // A substituted identity and a replay with a different dispatch watermark cannot publish the staged prefix.
  auto invalid = writer;
  invalid.unpublished->started = 1;
  invalid.tail = old.unpublished->completed.front();
  assert(f.a->CloseWriter(f.Mut(), invalid, closed).code == KYTESTORE_CONFLICT);
  f.chunks.CreateUnits(more.groups.front());
  writer.unpublished->started = 1;
  const auto closing = f.Mut();
  assert(f.a->CloseWriter(closing, writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 28);
  writer.unpublished->started = 0;
  assert(f.b->CloseWriter(closing, writer, closed).code == KYTESTORE_CONFLICT);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(!b.private_writer && b.grants.empty() && !b.owner);
                    assert(tx.Required<GroupRecord>({Table::Group, more.groups.front().plan.key.chunk_id}).state ==
                           GroupState::Retired);
                    for (size_t i = 1; i < more.groups.size(); ++i)
                      assert(!tx.Find({Table::Group, more.groups[i].plan.key.chunk_id}));
                    return {};
                  })
             .ok());
  view = open();
  writer = {{view.owner, view.view.state.map_version, view.view.state.sealed_prefix_end}};
  writer.unpublished.emplace();
  const auto& failed = view.grant->groups.front();
  const auto replace = f.Mut();
  const PrepareChunkGroupRequest request{writer.position, failed.predecessor, failed.plan.key, 1, true};
  PreparedChunkGroup replacement;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->PrepareChunkGroup(replace, request, replacement).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.b->PrepareChunkGroup(replace, request, replacement).ok());
  assert(replacement.plan.key != failed.plan.key && replacement.creation_tag != failed.creation_tag);
  assert(replacement.plan.key.index == failed.plan.key.index);
  PreparedChunkGroup rejected;
  assert(f.a->PrepareChunkGroup(f.Mut(), request, rejected).code == KYTESTORE_CONFLICT);
  const PreparedChunkGroup* succeeded[] = {&replacement, &view.grant->groups[1]};
  for (const auto* candidate : succeeded) {
    f.chunks.CreateUnits(*candidate);
    writer.unpublished->completed.push_back(f.chunks.Write(candidate->plan, "correct"));
    ++writer.unpublished->started;
  }
  assert(f.b->CloseWriter(f.Mut(), writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 42);
}
}  // namespace kytestore::tests::metaserver_service
