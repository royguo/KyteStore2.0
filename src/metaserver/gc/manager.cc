#include "metaserver/gc/manager.h"

#include "metaserver/gc/ranges.h"
#include "metaserver/service.h"

namespace kyte::meta {
void GcManager::Sweep(Transaction& tx, uint32_t limit, ReclaimTurn& turn) {
  // Bound fan-out independently of the number of replicas and the size of a single cut.
  const auto groups = std::min<uint32_t>(limit, 4);
  ReclaimPrefix(tx, groups, turn);
  ReclaimDetached(tx, groups, turn);
  ReclaimClusters(tx, groups, turn);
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
    // A validly aligned stale marker could still name a whole live Group. Read
    // the authoritative Blob once per job, before expanding any physical work.
    const auto& owner = tx.Required<BlobRecord>({Table::Blob, job.owner});
    const auto& b = owner.state;
    if (job.index || b.blob.high != service_.cluster_id_ || b.blob.low != job.owner ||
        (end == UINT64_MAX ? (!owner.deleted || b.link_count) : end > b.first_valid_offset))
      throw StoreFailure{{KYTESTORE_CORRUPTION, "reclaim marker exceeds Blob authority"}};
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
    // A new Group may already occupy the same absolute offset. Only the old
    // ID is disposable. A still reachable instance must never enter deletion.
    const auto* live = tx.Get<uint64_t>({Table::Mapping, key.owner, g.chunk.plan.blob_start});
    if (live && *live == key.index) throw StoreFailure{{KYTESTORE_CORRUPTION, "detached Group is still mapped"}};
    service_.Retire(tx, g, true);
    tx.Erase(key);
    turn.detached_bytes += g.chunk.mapped_length;
  }
  turn.detached_groups = groups.size();
}

void GcManager::ReclaimClusters(Transaction& tx, size_t limit, ReclaimTurn& turn) {
  for (const auto& [marker, seal] : NextReclaimJobs(tx, Table::PendingTrim, turn.trim, limit)) {
    const auto id = marker.owner;
    const auto* stored = tx.Get<GroupRecord>({Table::Group, id});
    if (!stored || stored->state != GroupState::Sealed) {
      // The mapping may have been detached, or an independent GC pass has already removed it.
      tx.Erase(marker);
      turn.progressed = true;
      continue;
    }
    auto g = *stored;
    auto& c = g.chunk;
    const auto& plan = c.plan;
    if (!id || marker.index || g.blob.high != service_.cluster_id_ || id != plan.key.chunk_id || !c.seal_revision ||
        c.seal_revision != std::get<uint64_t>(seal) ||
        tx.Required<uint64_t>({Table::Mapping, g.blob.low, plan.blob_start}) != id)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid discard marker"}};
    auto projection = DiscardRanges::Clusters(c);
    if (projection.empty() || !DiscardRanges::Covers(projection, c.trim.ranges, c.seal_length))
      throw StoreFailure{{KYTESTORE_CORRUPTION, "non-monotonic discard projection"}};
    if (projection != c.trim.ranges) {
      // Invalidate a stale repair before any CS can punch the new holes.
      c.trim = {g.NextDecision(), std::move(projection)};
      service_.CancelInstalls(tx, g);
      for (const auto& r : plan.replicas) {
        g.repair_revisions.at(r.slot) = 0;
        service_.ScheduleRepair(tx, g, r.slot);
      }
      Service::Save(tx, g);
    }

    bool pending = false;
    for (const auto& r : plan.replicas) {
      if (g.RetiringBinding(r.slot)) continue;
      if (!r.unique_id) {
        pending = true;
        continue;
      }  // Private creation must be confirmed first.
      StoreKey key{Table::TrimProgress, id, r.slot};
      std::span<const DiscardedPages> issued;
      if (const auto* last = tx.Get<TrimProgress>(key)) {
        const auto& prior = tx.Required<TaskRecord>({Table::Work, last->task});
        const auto& work = prior.work;
        if (work.ticket.task_id != last->task || work.Operation() != ReplicaWork::Trim ||
            work.target.chunk != plan.key || work.target.replica.slot != r.slot)
          throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid trim progress binding"}};
        if (work.target.replica == r) {
          if (last->issued == c.trim.ranges) continue;
          if (!prior.Completed()) {
            // A single durable marker absorbs further releases while an immutable claim
            // is running or in backoff. Other replicas can advance independently.
            pending = true;
            continue;
          }
          issued = last->issued;
        }
      }
      auto delta = DiscardRanges::Difference(c.trim.ranges, issued);
      if (delta.empty() || !DiscardRanges::Covers(c.trim.ranges, delta, c.seal_length))
        throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid trim delta"}};
      for (auto r : delta) turn.trim_bytes += r.count * kytestore::protocol::kPageBytes;
      const auto ticket = service_.Enqueue(tx, g, r, TrimDecision{c.trim.revision, std::move(delta)}, c.trim.revision);
      tx.Put(key, TrimProgress{ticket, c.trim.ranges});
      ++turn.trim_batches;
      turn.progressed = true;
    }
    if (!pending) {
      tx.Erase(marker);
      turn.progressed = true;
    }
  }
}

void Service::Retire(Transaction& tx, GroupRecord& g, bool batch_deletes) {
  if (g.state == GroupState::Retired) return;
  const auto group = g.chunk.plan.key.chunk_id;
  if (g.chunk.trim.revision || !g.chunk.discarded.empty() || g.chunk.mapped_length < g.chunk.seal_length)
    tx.Erase({Table::PendingTrim, group});
  if (g.chunk.trim.revision)
    for (const auto& slot : g.chunk.plan.replicas) tx.Erase({Table::TrimProgress, group, slot.slot});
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
