#include <algorithm>

#include "metaserver/blob_validation.h"
#include "metaserver/replica_health.h"
#include "metaserver/service.h"

namespace kyte::meta {
Status Service::ValidateDiskSession(const Call& c, const DiskSession& disk, coordinator::ChunkServerEndpoint* route) {
  if (c.cluster_id != cluster_id_) return {KYTESTORE_CLUSTER_MISMATCH, "wrong metadata cluster"};
  if (!options_.Valid() || !disk.target.Valid() || !disk.session_id)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid cluster or disk identity"};
  coordinator::ChunkServerEndpoint endpoint;
  uint64_t session = 0;
  auto result = coordinators_.Resolve(disk.target.node_id, disk.target.disk_id, endpoint, c.timeout_us, &session);
  if (!result.ok()) {
    if (c.reply_hint && result.control_hint.scope != control::FailureScope::Request)
      c.reply_hint->scope = control::FailureScope::Dependency;
    if (result.code == coordinator::Code::kClusterMismatch) {
      if (c.reply_hint) c.reply_hint->scope = control::FailureScope::Dependency;
      return {KYTESTORE_UNAVAILABLE, "Coordinator cluster mismatch during disk resolution"};
    }
    return {static_cast<kytestore_status_t>(result.code), result.message};
  }
  if (session != disk.session_id) return {KYTESTORE_CONFLICT, "superseded disk session"};
  if (route) *route = std::move(endpoint);
  return {};
}
Status Service::Heartbeat(const Call& c, const DiskSession& d) {
  auto s = ValidateDiskSession(c, d);
  if (!s.ok()) return s;
  return Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    StoreKey key{Table::Disk, 0, 0, d.target.disk_id};
    auto* old = tx.Get<DiskRecord>(key);
    if (old && old->session > d.session_id) return {KYTESTORE_CONFLICT, "stale disk incarnation"};
    if (!old || old->session != d.session_id) tx.Put(key, DiskRecord{d.session_id});
    return {};
  });
}
Status Service::BindObservation(GroupRecord& g, const kytestore::ChunkServerTarget& disk, const ReplicaObservation& o) {
  const auto& i = o.info;
  const auto& p = g.chunk.plan;
  if (o.slot >= p.replicas.size() || o.creation_epoch != p.writer_epoch ||
      o.placement_revision != p.key.placement_revision || !i.unique_id || !i.disposition.Valid() ||
      i.damage_range_count > i.damaged_pages.size())
    return {KYTESTORE_CONFLICT, "invalid replica observation"};
  auto& slot = g.chunk.plan.replicas[o.slot];
  if (slot.target != disk || slot.unit_chunk_id != i.id || (slot.unique_id && slot.unique_id != i.unique_id))
    return {KYTESTORE_CONFLICT, "observed physical instance differs from placement"};
  if (g.repair_revisions[o.slot] && g.observations[o.slot]) {
    const auto& prior = g.observations[o.slot]->info;
    const bool same_damage =
        prior.disposition == i.disposition && prior.damage_reasons == i.damage_reasons &&
        prior.damage_range_count == i.damage_range_count && prior.seal_revision == i.seal_revision &&
        std::equal(i.damaged_pages.begin(), i.damaged_pages.begin() + i.damage_range_count, prior.damaged_pages.begin(),
                   [](auto a, auto b) { return a.first == b.first && a.count == b.count; });
    if (!same_damage) g.repair_revisions[o.slot] = 0;
  }
  slot.unique_id = i.unique_id;
  g.observations[o.slot] = o;
  return {};
}
void Service::ScheduleRepair(Transaction& tx, GroupRecord& g, size_t i) {
  if (g.repair_revisions[i]) return;
  const auto request = ReplicaHealthPolicy::RepairScope(g, i);
  if (!request) return;
  g.repair_revisions[i] = g.NextDecision();
  Enqueue(tx, g, g.chunk.plan.replicas[i], RepairWork{*request, g.chunk.plan.writer_epoch}, g.repair_revisions[i]);
}

void Service::PublishReplicaRoutes(Transaction& tx, BlobRecord& owner, GroupRecord& g) {
  ++owner.state.map_version;
  Save(tx, owner);
  if (g.state == GroupState::Sealed) g.source_revision = g.NextDecision();
}

Status Service::ReportReplicaState(const Call& c, const DiskSession& disk, uint64_t sn,
                                   std::span<const ReplicaObservation> observations, uint64_t& accepted) {
  accepted = 0;
  if (!sn || observations.size() > 1024) return {KYTESTORE_INVALID_ARGUMENT, "invalid inventory batch"};
  auto s = ValidateDiskSession(c, disk);
  if (!s.ok()) return s;
  Arguments args;
  for (const auto& o : observations) args.Add(o);
  const auto digest = args.Hash();
  s = Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    StoreKey key{Table::Disk, 0, 0, disk.target.disk_id};
    auto* previous = tx.Get<DiskRecord>(key);
    if (previous && previous->session > disk.session_id) return {KYTESTORE_CONFLICT, "old disk session"};
    if (previous && previous->session == disk.session_id) {
      if (previous->report_sn > sn || (previous->report_sn == sn && previous->report_digest != digest))
        return {KYTESTORE_CONFLICT, "stale or conflicting report sequence"};
      if (previous->report_sn == sn) return {};
    }
    for (const auto& o : observations) {
      auto* id = tx.Get<uint64_t>({Table::Physical, o.info.id});
      if (!id) continue;  // An unexpected inventory entry cannot authorize placement or deletion.
      auto g = Group(tx, *id);
      // A detached Group's persisted original identities already own its cleanup.
      if (g.state == GroupState::Detached) continue;
      // Only the conditional creation probe may bind an unpublished instance.
      // A generic inventory entry can describe an unrelated reuse of the ID.
      if (o.slot < g.chunk.plan.replicas.size() && !g.chunk.plan.replicas[o.slot].unique_id &&
          (g.state == GroupState::Prepared || g.state == GroupState::Retired))
        continue;
      // Even an excluded slot carries its disk-local incarnation in a published map.
      const bool first_binding = o.slot < g.chunk.plan.replicas.size() && !g.chunk.plan.replicas[o.slot].unique_id;
      const bool was_readable = ReplicaHealthPolicy::CanReadSlot(g, o.slot);
      auto status = BindObservation(g, disk.target, o);
      if (!status.ok()) return status;
      if ((g.state == GroupState::Active || g.state == GroupState::Sealed) &&
          (first_binding || was_readable != ReplicaHealthPolicy::CanReadSlot(g, o.slot))) {
        auto b = tx.Required<BlobRecord>({Table::Blob, g.blob.low});
        PublishReplicaRoutes(tx, b, g);
      }
      if (g.state == GroupState::Retired && !g.delete_revisions[o.slot] &&
          o.info.disposition.phase != kytestore::ChunkPhase::LogicalDeleted) {
        g.delete_revisions[o.slot] = g.NextDecision();
        Enqueue(tx, g, g.chunk.plan.replicas[o.slot], DeleteWork{}, g.delete_revisions[o.slot]);
      }
      ScheduleRepair(tx, g, o.slot);
      Save(tx, g);
    }
    tx.Put(key, DiskRecord{disk.session_id, sn, digest});
    return {};
  });
  if (s.ok()) accepted = sn;
  return s;
}
Status Service::InspectInventory(const Call& c, const DiskSession& disk, const InventoryCursor& cursor, uint32_t limit,
                                 ChunkInventoryPage& out) {
  out = {};
  if (!cursor.Valid() || !limit || limit > ChunkInventoryPage::kMaxSlots)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid inventory cursor"};
  coordinator::ChunkServerEndpoint route;
  auto s = ValidateDiskSession(c, disk, &route);
  return s.ok() ? ReadInventoryPage(c, disk, route, cursor, limit, out) : s;
}
Status Service::ReadInventoryPage(const Call& c, const DiskSession& disk, const coordinator::ChunkServerEndpoint& route,
                                  const InventoryCursor& cursor, uint32_t limit, ChunkInventoryPage& out) {
  ChunkInventoryPage page;
  auto s = chunks_.ListReplicaInventory(c, disk, route, cursor, limit, page);
  if (!s.ok()) return s;
  if (!page.Valid(cursor, limit)) return {KYTESTORE_PROTOCOL_ERROR, "inventory cursor or page length differs"};
  out = std::move(page);
  return {};
}
Status Service::GetRepairTopology(const Call& c, uint64_t id, uint16_t slot,
                                  const std::optional<ReplicaRevisions>& known, RepairView& out) {
  return RepairDecision(c, id, slot, nullptr, known, out);
}
Status Service::GetDiskRepairTopology(const Call& c, uint64_t id, const kytestore::ChunkServerTarget& target,
                                      RepairView& out) {
  if (!target.Valid()) return {KYTESTORE_INVALID_ARGUMENT, "repair requires a target node and disk"};
  return RepairDecision(c, id, 0, &target, {}, out);
}
Status Service::WatchInstallation(const Call& c, uint64_t id, const kytestore::ChunkServerTarget& target,
                                  uint64_t old_uid, const ReplicaRevisions& revisions) {
  if (!target.Valid() || !id || !old_uid || !revisions.placement || !revisions.seal)
    return {KYTESTORE_INVALID_ARGUMENT, "unbound repair installation"};
  return Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    const auto* mapped = tx.Get<uint64_t>({Table::Physical, id});
    const auto* row = tx.Get<GroupRecord>({Table::Group, mapped ? *mapped : id});
    if (!row || row->state != GroupState::Sealed) return {KYTESTORE_CONFLICT, "repair target is no longer sealed"};
    auto g = *row;
    const auto& plan = g.chunk.plan;
    const auto unit = std::find_if(plan.replicas.begin(), plan.replicas.end(), [&](const auto& r) {
      return r.target == target && r.unit_chunk_id == id && r.unique_id == old_uid;
    });
    const auto* b = tx.Get<BlobRecord>({Table::Blob, g.blob.low});
    if (!b || b->deleted || plan.blob_start < b->state.first_valid_offset || unit == plan.replicas.end() ||
        g.RetiringBinding(unit->slot) || !g.Revisions().SameTarget(revisions))
      return {KYTESTORE_CONFLICT, "repair decision changed during staging"};
    const auto bit = UINT64_C(1) << unit->slot;
    if (!(g.installation_watches & bit)) {
      g.installation_watches |= bit;
      Enqueue(tx, g, *unit, RepairWork{{id, kytestore::client::RepairKind::WholeChunk}, plan.writer_epoch, true},
              revisions.seal);
      Save(tx, g);
    }
    return {};
  });
}
Status Service::RepairDecision(const Call& c, uint64_t id, uint16_t slot, const kytestore::ChunkServerTarget* target,
                               const std::optional<ReplicaRevisions>& known, RepairView& out) {
  out = {};
  RepairView view;
  auto s = Transact(c, Access::Read, [&](Transaction& tx) -> Status {
    auto* group = tx.Get<uint64_t>({Table::Physical, id});
    auto* g = tx.Get<GroupRecord>({Table::Group, group ? *group : id});
    if (!g || g->state == GroupState::Retired || g->state == GroupState::Detached)
      return {KYTESTORE_NOT_FOUND, "no retained group"};
    if (g->state != GroupState::Sealed) return {KYTESTORE_CONFLICT, "repair requires a sealed group"};
    const auto& p = g->chunk.plan;
    const ReplicaSlot* spare = nullptr;
    if (target) {
      const auto it = std::find_if(p.replicas.begin(), p.replicas.end(), [&](const auto& unit) {
        return unit.unit_chunk_id == id && unit.target == *target;
      });
      if (it != p.replicas.end()) {
        slot = it->slot;
      } else {
        for (const auto& incident : g->incidents)
          if (incident.spare && incident.spare->target == *target && incident.spare->unit_chunk_id == id)
            spare = &*incident.spare;
        if (!spare) return {KYTESTORE_CONFLICT, "disk has no repair assignment for this unit"};
        slot = spare->slot;
      }
    }
    if (slot >= p.replicas.size() || (!spare && id != p.key.chunk_id && id != p.replicas[slot].unit_chunk_id))
      return {KYTESTORE_INVALID_ARGUMENT, "invalid repair target"};
    if (!spare && g->RetiringBinding(slot)) return {KYTESTORE_CONFLICT, "superseded writer binding is pending cleanup"};
    auto* b = tx.Get<BlobRecord>({Table::Blob, g->blob.low});
    if (!b || b->deleted || p.blob_start < b->state.first_valid_offset)
      return {KYTESTORE_NOT_FOUND, "group is outside the retained blob"};
    view.chunk = g->chunk;
    if (spare) {
      view.chunk.plan.replicas[slot] = *spare;
      view.chunk.plan.replicas[slot].unique_id = 0;  // Install into an empty directory entry.
      view.install_missing = true;
    }
    view.chunk.eligible_slots = ReplicaHealthPolicy::ReadableSlots(*g);
    view.revisions = g->Revisions();
    view.unchanged = known && *known == view.revisions;
    for (const auto& r : p.replicas) {
      if (r.slot != slot && (view.chunk.eligible_slots & (uint64_t{1} << r.slot)) && r.unique_id && g->durable[r.slot])
        view.sources.push_back({r.unit_chunk_id, r});
    }
    return {};
  });
  if (s.ok()) out = std::move(view);
  return s;
}

Status Service::AdoptRepair(Transaction& tx, BlobRecord& owner, GroupRecord& g, const ReplicaWorkTarget& target,
                            const RepairWork& repair, const ReplicaObservation* o) {
  const auto i = target.replica.slot;
  auto& bound = g.chunk.plan.replicas[i];
  if (!o || o->slot != i || o->info.disposition != kytestore::ChunkStatus::Sealed ||
      o->info.length != BlobValidation::SealedUnitEnd(g.chunk, i) || o->info.readable_end != o->info.length ||
      o->info.seal_revision != g.chunk.seal_revision)
    return {KYTESTORE_CONFLICT, "invalid repair installation"};
  // Whole-replica installation can replace the local UID. Only the authorized
  // repair ticket may publish that change, conditional on its original instance.
  if (bound.unique_id != target.replica.unique_id ||
      (repair.request.kind == kytestore::client::RepairKind::Pages && o->info.unique_id != bound.unique_id))
    return {KYTESTORE_CONFLICT, "repair target changed"};
  const bool replaced = o->info.unique_id != bound.unique_id;
  if (repair.observe_installation &&
      (!replaced || !(o->info.recovery_flags & KYTESTORE_REPAIR_INSTALLED) || o->info.seal_time != g.chunk.seal_time))
    return {KYTESTORE_CONFLICT, "replacement observation lacks the verified sealed instance"};
  const bool was_readable = ReplicaHealthPolicy::CanReadSlot(g, i);
  bound.unique_id = 0;
  auto status = BindObservation(g, target.replica.target, *o);
  if (!status.ok()) return status;
  const auto bit = UINT64_C(1) << i;
  g.chunk.eligible_slots |= bit;
  if (replaced) g.installation_watches &= ~bit;
  g.repair_revisions[i] = 0;
  if (replaced) {
    ++g.binding_revision;
    CancelInstalls(tx, g);
    // A newly bound UID needs its own inspection if the slot was isolated.
    std::erase_if(g.incidents, [i](const auto& issue) { return issue.slot == i; });
    if (g.isolated_slots & bit) ScheduleCheck(tx, g, i);
  }
  if (replaced || was_readable != ReplicaHealthPolicy::CanReadSlot(g, i))
    PublishReplicaRoutes(tx, owner, g);
  else  // An in-place installation can change donor data under the same UID.
    g.source_revision = g.NextDecision();
  g.durable[i] = true;
  if (g.chunk.uaw) g.chunk.uaw->units[i].unit.unique_id = bound.unique_id;
  return {};
}
}  // namespace kyte::meta
