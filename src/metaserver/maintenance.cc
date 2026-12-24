#include <algorithm>

#include "common/log.h"
#include "metaserver/gc/ranges.h"
#include "metaserver/service.h"

namespace kyte::meta {
uint64_t Service::Enqueue(Transaction& tx, const GroupRecord& g, const ReplicaSlot& slot,
                          decltype(ReplicaWork::action) action, uint64_t revision, uint64_t not_before,
                          StorePage* batch) {
  const auto id = ids_.TakeInTransaction(tx, IdKind::Task);
  StoreWork(tx, {{id, 0, revision}, g.blob, {g.chunk.plan.key, slot}, std::move(action)},
            std::max(not_before, tx.NowMicros()), batch);
  return id;
}
void Service::StoreWork(Transaction& tx, ReplicaWork work, uint64_t ready_at, StorePage* batch) {
  tx.SaveTask(nullptr, TaskRecord{std::move(work), ready_at}, batch);
}
void Transaction::SaveTask(const TaskRecord* previous, TaskRecord next, StorePage* upserts,
                           std::vector<StoreKey>* removals) {
  const auto id = next.work.ticket.task_id;
  auto put = [&](StoreKey key, StoreRow value) {
    if (upserts)
      upserts->emplace_back(std::move(key), std::move(value));
    else
      Put(std::move(key), std::move(value));
  };
  if (!DerivedTaskIndexes()) {
    if (!previous) {
      put(MetadataGc::MemberKey(next.work.blob.low, next.work.target.chunk.chunk_id, id), id);
    } else if (previous->Scheduled()) {
      const StoreKey due{Table::Ready, previous->expires, id};
      if (removals)
        removals->push_back(due);
      else
        Erase(due);
    }
    if (next.Scheduled()) put({Table::Ready, next.expires, id}, id);
  }
  put({Table::Work, id}, std::move(next));
}
bool Transaction::CanCollectTask(const TaskRecord& task) const {
  return task.Completed() && (DerivedTaskIndexes() || !Find({Table::Ready, task.expires, task.work.ticket.task_id}));
}
void Transaction::EraseTask(const StoreKey& member, const RemovalIdentity& subject) {
  Erase({Table::Work, subject.task}, subject);
  if (!DerivedTaskIndexes()) Erase(member, subject);
}
bool Service::TaskCurrent(const GroupRecord& g, const ReplicaWork& w) {
  const auto slot = w.target.replica.slot;
  if (w.target.chunk != g.chunk.plan.key || slot >= g.chunk.plan.replicas.size()) return false;
  if (std::holds_alternative<VerifyTailWork>(w.action))
    return g.state == GroupState::Active && g.verify_task == w.ticket.task_id &&
           w.ticket.decision_revision == g.freeze_operation_id;
  if (const auto* cleanup = std::get_if<CleanupWork>(&w.action))
    return (w.target.replica.unique_id || (cleanup->creation_tag && cleanup->creation_tag == g.creation_tag)) &&
           (!SameUnit(w.target.replica, g.chunk.plan.replicas[slot]) ||
            ((g.state == GroupState::Sealed || g.state == GroupState::Retired) &&
             g.delete_revisions[slot] == w.ticket.decision_revision));
  if (auto* install = std::get_if<InstallWork>(&w.action)) {
    const auto it = std::ranges::find(g.incidents, slot, &SlotIncident::slot);
    return g.state == GroupState::Sealed && it != g.incidents.end() && it->task_id == w.ticket.task_id && it->spare &&
           SameUnit(w.target.replica, *it->spare, true) && it->authority == install->authority &&
           g.Revisions().SameTarget(install->authority);
  }
  if (!SameUnit(w.target.replica, g.chunk.plan.replicas[slot], true)) return false;
  if (std::holds_alternative<CheckChunkWork>(w.action)) {
    const auto it = std::ranges::find(g.incidents, slot, &SlotIncident::slot);
    return (g.state == GroupState::Active || g.state == GroupState::Sealed) && it != g.incidents.end() &&
           it->task_id == w.ticket.task_id && !it->spare;
  }
  if (std::holds_alternative<DeleteWork>(w.action))
    return g.state == GroupState::Retired && w.ticket.decision_revision == g.delete_revisions[slot];
  if (auto* fence = std::get_if<FenceWork>(&w.action))
    return g.state == GroupState::Active && g.freeze_operation_id == fence->freeze_operation_id &&
           g.chunk.plan.writer_epoch == fence->writer_epoch && w.ticket.decision_revision == g.freeze_operation_id;
  if (g.state != GroupState::Sealed || g.RetiringBinding(slot)) return false;
  if (std::holds_alternative<SealWork>(w.action)) return w.ticket.decision_revision == g.chunk.seal_revision;
  if (const auto* trim = std::get_if<TrimDecision>(&w.action)) {
    // Never let a ticket and a stale physical projection authorize each other.
    // Recompute coverage from the logical ranges while the Group is locked.
    if (!DiscardRanges::Covers(DiscardRanges::Clusters(g.chunk), trim->ranges, g.chunk.seal_length))
      throw StoreFailure{{KYTESTORE_CORRUPTION, "trim ticket exceeds logical discard coverage"}};
    // A newer byte decision never restores a discarded cluster. Keep earlier immutable
    // tickets valid only on this binding and only for a subset of the current authority.
    return w.ticket.decision_revision == trim->revision && trim->revision && trim->revision <= g.chunk.trim.revision &&
           !trim->ranges.empty() && DiscardRanges::Covers(g.chunk.trim.ranges, trim->ranges, g.chunk.seal_length);
  }
  const auto* repair = std::get_if<RepairWork>(&w.action);
  if (repair && repair->observe_installation)
    return (g.installation_watches & (UINT64_C(1) << slot)) && w.ticket.decision_revision == g.chunk.seal_revision;
  return repair && w.ticket.decision_revision == g.repair_revisions[slot];
}
Status Service::ReportWork(const Call& c, const WorkTicket& ticket, const ReplicaWorkTarget& target,
                           const Status& execution, const WorkEvidence& evidence) {
  return RecordWork(c, ticket, target, execution, evidence, nullptr);
}

Status Service::RecordWork(const Call& c, const WorkTicket& ticket, const ReplicaWorkTarget& target,
                           const Status& execution, const WorkEvidence& evidence, WorkOutcome* outcome) {
  std::shared_ptr<const PlacementPolicy> directory;
  // Coordinator access must finish before taking any catalog locks.
  if (auto* probe = std::get_if<ChunkProbe>(&evidence); execution.ok() && probe && probe->consider_spare)
    placement_.Get(c, 1, directory);
  RouteChange transition = RouteChangeCount;
  uint64_t observed_uid = target.replica.unique_id;
  auto recorded = Transact(c, Access::WorkResult, [&](Transaction& tx) -> Status {
    if (outcome) *outcome = execution.ok() ? Complete : Retry;
    const StoreKey key{Table::Work, ticket.task_id};
    auto* original = tx.Get<TaskRecord>(key);
    if (!original) return {KYTESTORE_NOT_FOUND, "unknown work ticket"};
    auto task = *original;
    auto& w = task.work;
    if (!SameClaim(task, ticket, target)) return {KYTESTORE_CONFLICT, "superseded work ticket or target"};
    if (task.Completed()) return {};
    BlobRecord b;
    if (execution.ok() || w.Operation() == ReplicaWork::VerifyTail || w.Operation() == ReplicaWork::Fence)
      b = tx.Required<BlobRecord>({Table::Blob, w.blob.low});
    auto g = Group(tx, target.chunk.chunk_id);
    if (!TaskCurrent(g, w)) {
      if (!outcome) return {KYTESTORE_CONFLICT, "work decision changed"};
      // A sibling can finish a quorum or replace a binding while this RPC is in flight. Retire only our exact
      // claim, just as the next queue scan would. A foreign generation and malformed evidence remain errors.
      task.state = TaskState::Completed;
      tx.SaveTask(original, std::move(task));
      *outcome = Obsolete;
      return {};
    }
    if (execution.code == KYTESTORE_UNSUPPORTED && w.Operation() == ReplicaWork::Trim) {
      // A non-reclaimable layout cannot benefit from unbounded RPC retries. Keep the
      // negative result in the task ledger for inspection until whole-Group retirement.
      task.state = TaskState::Completed;
      task.last_error = execution.code;
      tx.SaveTask(original, std::move(task));
      LOG(WARNING, "event=trim_unsupported group=%llu task=%llu", (unsigned long long)target.chunk.chunk_id,
          (unsigned long long)ticket.task_id);
      return {};
    }
    if (execution.code == KYTESTORE_CHUNK_FROZEN && w.Operation() == ReplicaWork::Delete && g.freeze_operation_id &&
        g.chunk.seal_revision) {
      // CS can freeze the exact retired UID after its ordinary Delete was scheduled. Transfer this live
      // decision to a token-bound Seal and Delete. Only that task's physical receipt releases the binding.
      EnqueueBindingCleanup(tx, g, target.replica.slot, ticket.decision_revision);
      task.state = TaskState::Completed;
      tx.SaveTask(original, std::move(task));
      return {};
    }
    bool repeat_check = false;
    if (execution.ok() && w.Operation() == ReplicaWork::CheckChunk) {
      const auto* probe = std::get_if<ChunkProbe>(&evidence);
      if (!probe) return {KYTESTORE_CONFLICT, "missing direct inspection result"};
      if (const auto& o = probe->observation;
          o && (o->slot != target.replica.slot || o->info.id != target.replica.unit_chunk_id || !o->info.unique_id ||
                !o->info.disposition.Valid() || o->placement_revision != target.chunk.placement_revision ||
                o->creation_epoch != g.chunk.plan.writer_epoch))
        return {KYTESTORE_CONFLICT, "inspection observation does not identify the requested unit"};
      const auto before = g.isolated_slots;
      repeat_check = !ApplyProbe(tx, b, g, task, *probe, directory.get());
      if (g.isolated_slots != before) transition = (before & (UINT64_C(1) << target.replica.slot)) ? Restore : Isolate;
      if (repeat_check) Save(tx, g);
    }
    if (!execution.ok() || repeat_check) {
      if (!b.deleted && !std::holds_alternative<ResolutionFailed>(evidence) &&
          (w.Operation() == ReplicaWork::Fence || w.Operation() == ReplicaWork::Seal ||
           w.Operation() == ReplicaWork::Repair || w.Operation() == ReplicaWork::Trim) &&
          (execution.code == KYTESTORE_OUTCOME_UNKNOWN || execution.code == KYTESTORE_UNAVAILABLE ||
           execution.code == KYTESTORE_IO_TIMEOUT || execution.code == KYTESTORE_DEADLINE_EXCEEDED ||
           execution.code == KYTESTORE_CRC_FAILED || execution.code == KYTESTORE_SEAL_NEEDS_REPAIR ||
           execution.code == KYTESTORE_IO_ERROR || execution.code == KYTESTORE_NOT_FOUND ||
           execution.code == KYTESTORE_CONFLICT)) {
        if (task.target_failed_since_us)
          ScheduleCheck(tx, g, target.replica.slot, task.target_failed_since_us);
        else
          task.target_failed_since_us = tx.NowMicros();
      }
      if (w.Operation() == ReplicaWork::Install) {
        if (std::holds_alternative<InstallTargetUnavailable>(evidence)) {
          const auto now = tx.NowMicros();
          const bool lost_staging = target.replica.unique_id && execution.code == KYTESTORE_NOT_FOUND;
          if (lost_staging || execution.code == KYTESTORE_NO_SPACE ||
              (task.target_failed_since_us && now >= task.target_failed_since_us &&
               now - task.target_failed_since_us >= options_.missing_chunk_grace_us)) {
            auto issue = std::ranges::find(g.incidents, target.replica.slot, &SlotIncident::slot);
            issue->failed_spare_node = target.replica.target.node_id;
            issue->avoid_until_us = now + std::min(options_.missing_chunk_grace_us, UINT64_MAX - now);
            CancelSpare(tx, g, *issue);
            task.state = TaskState::Completed;
            tx.SaveTask(original, std::move(task));
            Save(tx, g);
            return {};
          }
          if (!task.target_failed_since_us) task.target_failed_since_us = now;
        } else if (execution.code == KYTESTORE_BUSY) {
          task.target_failed_since_us = 0;
        }
      }
      // An uncertain physical result is retried with the same decision, a new claim and the same target.
      const bool inspect = w.Operation() == ReplicaWork::InspectCreation;
      const bool unbound = inspect && (execution.code == KYTESTORE_NOT_FOUND || execution.code == KYTESTORE_CONFLICT);
      task.expires = RetryAt(tx.NowMicros(), ticket.task_id, task.failures,
                             std::min<uint64_t>(options_.claim_lease_us / 2 + 1, 250000),
                             unbound ? ServiceOptions::kUnboundProbeRetryMaxUs : ServiceOptions::kWorkRetryMaxUs);
      if (task.failures < (inspect ? options_.creation_probe_max_attempts : 32U)) ++task.failures;
      task.last_error = execution.code;
      task.claim_owner.clear();  // Reject late results during backoff. Only a committed grant advances generation.
      if (inspect && task.failures >= options_.creation_probe_max_attempts) {
        // Stop dispatching this ticket. The tag and deletion revision still own any late physical Create.
        task.target_failed_since_us = tx.NowMicros();
        task.state = TaskState::AwaitingReconciliation;
        task.expires = 0;
        if (outcome) *outcome = AwaitingReconciliation;
      }
      // Even an entirely partitioned group gets another decision after its writer's final grant expires.
      const bool reconsider = (repeat_check || w.Operation() == ReplicaWork::VerifyTail ||
                               (w.Operation() == ReplicaWork::Fence && (b.deleted || b.private_writer))) &&
                              b.recovering;
      tx.SaveTask(original, std::move(task));
      if (reconsider) FinishRecovery(tx, b);
      return {};
    }
    const auto i = target.replica.slot;
    if (w.Operation() == ReplicaWork::CheckChunk) {
      // ApplyProbe committed the disposition, including any newly staged work.
    } else if (w.Operation() == ReplicaWork::Install) {
      auto status = PublishInstall(tx, b, g, w, std::get_if<ReplicaObservation>(&evidence));
      if (!status.ok()) return status;
      transition = Relocate;
      observed_uid = g.chunk.plan.replicas[target.replica.slot].unique_id;
    } else if (w.Operation() == ReplicaWork::Cleanup) {
      const auto* r = std::get_if<UnitWorkReceipt>(&evidence);
      if (!r || !r->durable || r->decision_revision != ticket.decision_revision || r->target.chunk != target.chunk ||
          !SameUnit(r->target.replica, target.replica))
        return {KYTESTORE_CONFLICT, "missing conditional cleanup receipt"};
      if (g.state == GroupState::Retired && SameUnit(g.chunk.plan.replicas[i], target.replica) &&
          g.delete_revisions[i] == ticket.decision_revision)
        g.delete_revisions[i] = 0;
    } else if (w.Operation() == ReplicaWork::VerifyTail || w.Operation() == ReplicaWork::Fence) {
      auto status = ApplyWriterProof(b, g, w, evidence);
      if (!status.ok()) return status;
    } else if (auto* repair = std::get_if<RepairWork>(&w.action)) {
      auto status = AdoptRepair(tx, b, g, target, *repair, std::get_if<ReplicaObservation>(&evidence));
      if (!status.ok()) return status;
    } else {
      auto status = ApplyUnitReceipt(tx, b, g, w, std::get_if<UnitWorkReceipt>(&evidence));
      if (!status.ok()) return status;
    }
    task.state = TaskState::Completed;
    task.last_error = KYTESTORE_OK;
    tx.SaveTask(original, std::move(task));
    Save(tx, g);
    if (b.pending)
      FinishPending(tx, b);
    else if (b.recovering)
      FinishRecovery(tx, b);
    return {};
  });
  if (recorded.ok() && transition != RouteChangeCount) {
    route_changes_[transition].fetch_add(1, std::memory_order_relaxed);
    const auto name = kRouteChanges[transition];
    LOG(INFO, (kytestore::logging::Fields{observed_uid, target.replica.target.node_id, target.replica.target.disk_id}),
        "MS replica route change=%.*s cluster_id=%llu group=%llu slot=%u unit=%llu task=%llu", int(name.size()),
        name.data(), (unsigned long long)c.cluster_id, (unsigned long long)target.chunk.chunk_id,
        unsigned(target.replica.slot), (unsigned long long)target.replica.unit_chunk_id,
        (unsigned long long)ticket.task_id);
  }
  return recorded;
}
Status Service::ExpireWriterSessions(const Call& c, uint32_t limit) {
  return Transact(c, Access::CatalogMaintenance, [&](Transaction& tx) -> Status {
    ExpireSessions(tx, limit);
    return {};
  });
}

Status Service::Maintain(const Call& c, uint32_t limit) {
  ReclaimTurn turn;
  return Maintain(c, limit, turn, true);
}

Status Service::Maintain(const Call& c, uint32_t limit, ReclaimTurn& turn, bool expire_sessions) {
  if (!limit || limit > 256) return {KYTESTORE_INVALID_ARGUMENT, "invalid maintenance batch size"};
  ReclaimTurn next;
  auto status = Transact(c, Access::CatalogMaintenance, [&](Transaction& tx) -> Status {
    next = {turn.prefix, turn.detached, turn.trim};
    if (expire_sessions) ExpireSessions(tx, limit);
    GcManager(*this).Sweep(tx, limit, next);
    return {};
  });
  // A failed commit publishes neither the cursor nor an apparent reduction in live mappings.
  if (status.ok()) {
    turn = next;
    if (next.progressed) {
      reclaim_turns_.fetch_add(1, std::memory_order_relaxed);
      prefix_groups_.fetch_add(next.prefix_groups, std::memory_order_relaxed);
      detached_groups_.fetch_add(next.detached_groups, std::memory_order_relaxed);
      prefix_bytes_.fetch_add(next.prefix_bytes, std::memory_order_relaxed);
      detached_bytes_.fetch_add(next.detached_bytes, std::memory_order_relaxed);
      trim_batches_.fetch_add(next.trim_batches, std::memory_order_relaxed);
      trim_bytes_.fetch_add(next.trim_bytes, std::memory_order_relaxed);
      if (next.trim_batches)
        LOG_EVERY_N_SECONDS(INFO, 30, "event=ms_gc_trim cluster_id=%llu replica_batches=%llu eligible_bytes=%llu",
                            (unsigned long long)c.cluster_id, (unsigned long long)next.trim_batches,
                            (unsigned long long)next.trim_bytes);
    }
  }
  return status;
}

}  // namespace kyte::meta
