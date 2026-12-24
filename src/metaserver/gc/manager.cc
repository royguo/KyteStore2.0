#include "metaserver/gc/manager.h"

#include "metaserver/service.h"

namespace kyte::meta {
void GcManager::Sweep(Transaction& tx, uint32_t limit, ReclaimTurn& turn) {
  // Bound fan-out independently of the number of replicas and the size of a single cut.
  const auto groups = std::min<uint32_t>(limit, 4);
  ReclaimPrefix(tx, groups, turn);
  ReclaimDetached(tx, groups, turn);
}

StorePage GcManager::NextReclaimJobs(Transaction& tx, Table table, ReclaimSweep& sweep, size_t limit) {
  StorePage jobs;
  if (sweep.after < sweep.end) jobs = tx.Range({table, sweep.after + 1}, {table, sweep.end, UINT64_MAX}, limit);
  if (jobs.empty()) {
    // Freeze the upper ID for one pass. New arrivals cannot postpone a partially retired Blob on every turn.
    auto last = tx.Keys({table}, {table, UINT64_MAX, UINT64_MAX}, 1, true);
    sweep.end = last.empty() ? 0 : last.front().owner;
    if (sweep.end) jobs = tx.Range({table}, {table, sweep.end, UINT64_MAX}, limit);
  }
  sweep.after = jobs.empty() ? 0 : jobs.back().first.owner;
  return jobs;
}

void GcManager::ReclaimPrefix(Transaction& tx, size_t group_limit, ReclaimTurn& turn) {
  // A single large prefix can fill the whole slice. Spend unused Group slots on the next
  // small Blobs, bounding BOTH marker locks (including empty prefixes) and physical fan-out.
  auto jobs = NextReclaimJobs(tx, Table::Reclaim, turn.prefix, group_limit);
  if (jobs.empty()) return;
  StorePage mappings;
  std::vector<uint64_t> bounds;
  std::vector<StoreKey> finished;
  for (const auto& [job, row] : jobs) {
    const auto end = std::get<uint64_t>(row);
    if (!end) throw StoreFailure{{KYTESTORE_CORRUPTION, "zero prefix reclamation end"}};
    const size_t remaining = group_limit - mappings.size();
    auto part = tx.Range({Table::Mapping, job.owner}, {Table::Mapping, job.owner, end - 1}, remaining + 1);
    if (part.size() <= remaining)
      finished.push_back(job);
    else
      part.pop_back();
    bounds.insert(bounds.end(), part.size(), end);
    for (auto& entry : part) mappings.emplace_back(std::move(entry));
    // NextReclaimJobs read ahead. Resume after the last owner actually visited. A
    // partially processed owner will get another turn after the frozen pass wraps.
    turn.prefix.after = job.owner;
    if (mappings.size() == group_limit) break;
  }

  auto groups = Service::ReadReferencedGroups(tx, mappings);
  for (size_t i = 0; i < groups.size(); ++i) {
    const auto& key = mappings[i].first;
    auto& g = groups[i];
    if (g.blob.high != service_.cluster_id_ || g.blob.low != key.owner || g.chunk.plan.blob_start != key.index ||
        g.state != GroupState::Sealed || g.chunk.mapped_length > bounds[i] - key.index)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "prefix mapping ownership changed"}};
    service_.Retire(tx, g, true);
    tx.Erase(key);
    turn.prefix_bytes += g.chunk.mapped_length;
  }
  for (const auto& job : finished) tx.Erase(job);
  turn.prefix_groups = groups.size();
  turn.progressed = true;
}
void GcManager::ReclaimDetached(Transaction& tx, size_t limit, ReclaimTurn& turn) {
  auto jobs = NextReclaimJobs(tx, Table::Detached, turn.detached, limit);
  if (jobs.empty()) return;
  turn.progressed = true;
  auto groups = Service::ReadReferencedGroups(tx, jobs);
  for (size_t i = 0; i < groups.size(); ++i) {
    const auto& key = jobs[i].first;
    auto& g = groups[i];
    if (g.chunk.plan.key.chunk_id != key.index || g.blob.high != service_.cluster_id_ || g.blob.low != key.owner ||
        g.state != GroupState::Detached)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "detached group identity changed"}};
    service_.Retire(tx, g, true);
    tx.Erase(key);
    turn.detached_bytes += g.chunk.mapped_length;
  }
  turn.detached_groups = groups.size();
}

void Service::Retire(Transaction& tx, GroupRecord& g, bool batch_deletes) {
  if (g.state == GroupState::Retired) return;
  const bool frozen_tail = g.freeze_operation_id && g.state == GroupState::Active;
  g.state = GroupState::Retired;
  MetadataGc::Member(tx, g.blob.low, g.chunk.plan.key.chunk_id, 0);
  MetadataGc::Schedule(tx, Table::Group, g.chunk.plan.key.chunk_id);
  CancelInstalls(tx, g);
  g.incidents.clear();
  const auto revision = g.NextDecision();
  if (frozen_tail) {
    g.chunk.seal_revision = revision;
    g.chunk.seal_time = tx.NowMicros();
    g.chunk.seal_length = 0;
    g.chunk.uaw.reset();
  }
  StorePage tickets;
  uint64_t next_delete = 0;
  if (batch_deletes) {
    const auto deletes = std::ranges::count_if(g.chunk.plan.replicas, [&](const ReplicaSlot& slot) {
      return !g.delete_revisions[slot.slot] && !(slot.unique_id && g.freeze_operation_id && !g.durable[slot.slot]);
    });
    if (deletes) next_delete = ids_.TakeInTransaction(tx, IdKind::Task, deletes);
    tickets.reserve(3 * deletes);
  }
  for (const auto& slot : g.chunk.plan.replicas) {
    const auto i = slot.slot;
    if (g.delete_revisions[i]) continue;  // An existing UID-bound cleanup survives retirement.
    g.delete_revisions[i] = revision;
    if (slot.unique_id && g.freeze_operation_id && !g.durable[i]) {
      // The old unit may be frozen, still writable, or already absent. One
      // UID-bound inspection can finish cleanup in each of those states.
      EnqueueBindingCleanup(tx, g, i, revision);
    } else {
      // A missing UID requires discovery by creation tag. Publish fresh tickets and their two indexes
      // in the same transaction as the retired group, including when a suffix reuses its logical offsets.
      const DeleteWork remove{slot.unique_id ? 0 : g.creation_tag};
      if (batch_deletes)
        StoreWork(tx, {{next_delete++, 0, revision}, g.blob, {g.chunk.plan.key, slot}, remove}, tx.NowMicros(),
                  &tickets);
      else
        Enqueue(tx, g, slot, remove, revision);
    }
  }
  if (!tickets.empty()) tx.InsertNew(std::move(tickets));
  g.verify_task = 0;
  g.verified_tail.reset();
  g.seal_digest.reset();
  g.previous_redo_end.reset();
  g.fences.clear();
  g.fence_tasks.clear();
  Save(tx, g);
}
}  // namespace kyte::meta
