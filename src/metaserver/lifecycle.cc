#include <algorithm>

#include "metaserver/blob_validation.h"
#include "metaserver/frozen_quorum.h"
#include "metaserver/service.h"
#include "protocol/read_sources.h"

namespace kyte::meta {
void Service::DropCandidate(Transaction& tx, BlobRecord& b) {
  if (b.prepared) {
    auto g = Group(tx, b.prepared);
    Retire(tx, g);
    b.prepared = 0;
  }
}
void Service::AppendHealthySeals(Transaction& tx, const GroupRecord& g, uint64_t first_task, StorePage& tickets,
                                 std::vector<GroupSealNotice>* notices) {
  if (notices) notices->push_back({g.chunk.plan.key.chunk_id, first_task, g.chunk.seal_revision, g.chunk.seal_time});
  for (const auto& slot : g.chunk.plan.replicas) {
    SealWork seal{BlobValidation::SealedUnitEnd(g.chunk, slot.slot), g.chunk.seal_time};
    const auto task = first_task + slot.slot;
    // The decision and its ready index commit with the published EOF. Any MS may claim the slot immediately.
    StoreWork(tx, {{task, 0, g.chunk.seal_revision}, g.blob, {g.chunk.plan.key, slot}, std::move(seal)},
              g.chunk.seal_time, &tickets);
  }
}
void Service::Seal(Transaction& tx, BlobRecord& b, uint64_t mapped, std::vector<GroupSealNotice>* notices) {
  auto g = Group(tx, b.active);
  FinalizeActiveGroup(tx, b, g, mapped, notices);
  if (mapped) Save(tx, g);
}
bool Service::CanBatchSeals(const GroupRecord& g) {
  return !g.freeze_operation_id && !g.isolated_slots && g.incidents.empty() &&
         std::ranges::none_of(g.observations, [](const auto& observation) {
           return observation && observation->info.disposition.health != kytestore::ReplicaHealth::Healthy;
         });
}
void Service::FinalizeActiveGroup(Transaction& tx, BlobRecord& b, GroupRecord& g, uint64_t mapped,
                                  std::vector<GroupSealNotice>* notices) {
  if (g.freeze_operation_id) b.last_frozen_group = b.active;
  b.active = 0;
  b.state.sealed_prefix_end = g.chunk.plan.blob_start + mapped;
  if (!mapped) {
    Retire(tx, g);
    return;
  }
  g.MarkSealed(mapped, tx.NowMicros());
  const auto& slots = g.chunk.plan.replicas;
  // A healthy group needs exactly one Seal per slot. Publish every ticket and both indexes in the map transaction.
  // Recovery and damaged slots interleave inspection, Seal and repair tickets in their existing dependency order.
  if (CanBatchSeals(g)) {
    StorePage tickets;
    tickets.reserve(3 * slots.size());
    AppendHealthySeals(tx, g, ids_.TakeInTransaction(tx, IdKind::Task, slots.size()), tickets, notices);
    tx.InsertNew(std::move(tickets));
  } else {
    for (size_t i = 0; i < slots.size(); ++i) {
      const auto& slot = slots[i];
      SealWork seal{BlobValidation::SealedUnitEnd(g.chunk, slot.slot), g.chunk.seal_time,
                    g.freeze_operation_id
                        ? kytestore::ChunkFreezeToken{g.chunk.plan.writer_epoch, g.freeze_operation_id}
                        : kytestore::ChunkFreezeToken{}};
      if (g.freeze_operation_id && !(g.chunk.eligible_slots & (UINT64_C(1) << slot.slot))) {
        seal.admit = true;
        if (!slot.unique_id) seal.creation_tag = g.creation_tag;
        seal.proof = g.seal_digest;
        if (g.verified_tail) {
          const auto& p = g.chunk.plan;
          const auto& cut = *g.chunk.uaw;
          if (slot.role == UnitRole::Data && seal.seal_length > cut.parity_prefix / p.ec.data_units)
            seal.proof = FrozenRange{cut.parity_prefix / p.ec.data_units, g.verified_tail->hashes.at(slot.ordinal)};
          if (slot.role == UnitRole::Redo) {
            seal.redo = ReadTail::From(0, p, cut);
            seal.layout = p.ec;
            seal.proof = FrozenRange{cut.redo_window_start, g.verified_tail->hashes.at(p.ec.data_units + slot.ordinal)};
          }
        }
        const auto& fence = tx.Required<TaskRecord>({Table::Work, g.fence_tasks[slot.slot]});
        ScheduleCheck(tx, g, slot.slot, fence.target_failed_since_us);
      }
      Enqueue(tx, g, slot, std::move(seal), g.chunk.seal_revision);
      // An observation from the active writer becomes actionable at the seal decision.
      ScheduleRepair(tx, g, slot.slot);
    }
  }
  g.verify_task = 0;
  g.verified_tail.reset();
  g.seal_digest.reset();
  g.previous_redo_end.reset();
  g.fences.clear();
  g.fence_tasks.clear();
  tx.Put({Table::Mapping, b.state.blob.low, g.chunk.plan.blob_start}, g.chunk.plan.key.chunk_id);
}
Status Service::RecordChunkTrim(const Mutation& m, uint64_t id, uint64_t revision,
                                std::span<const DiscardedPages> ranges, TrimDecision& out) {
  if (ranges.empty() || ranges.size() > 1024) {
    out = {};
    return {KYTESTORE_INVALID_ARGUMENT, "invalid trim batch"};
  }
  // Chunk IDs and Blob IDs have separate domains. Trim operations use the cluster operation scope.
  return Decide(m, MutationMethod::RecordChunkTrim, 0, Arguments().Add(id).Add(revision).Add(ranges), out,
                [&](Transaction& tx, Change& change) -> Status {
                  const auto* row = tx.Get<GroupRecord>({Table::Group, id});
                  if (!row || row->state == GroupState::Retired || row->state == GroupState::Detached)
                    return {KYTESTORE_NOT_FOUND, "unknown retained chunk"};
                  auto g = *row;
                  if (g.state != GroupState::Sealed || revision != g.chunk.seal_revision)
                    return {KYTESTORE_CONFLICT, "seal decision changed"};
                  BlobRecord b;
                  auto s = Load(tx, g.blob, b);
                  if (!s.ok()) return s;
                  const auto limit = DiscardedPages::InteriorPages(g.chunk.seal_length);
                  auto combined = g.chunk.trim.ranges;
                  for (auto r : ranges) {
                    if (!r.count || r.first >= limit || r.count > limit - r.first)
                      return {KYTESTORE_OUT_OF_RANGE, "trim exceeds sealed interior"};
                    combined.push_back(r);
                  }
                  std::sort(combined.begin(), combined.end(), [](auto a, auto z) { return a.first < z.first; });
                  std::vector<DiscardedPages> merged;
                  for (auto r : combined) {
                    if (merged.empty() || r.first > merged.back().first + merged.back().count)
                      merged.push_back(r);
                    else
                      merged.back().count = std::max(merged.back().count, r.first + r.count - merged.back().first);
                  }
                  if (merged.size() > 1024) return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "too many disjoint trim ranges"};
                  if (merged != g.chunk.trim.ranges) {
                    g.chunk.trim = {g.NextDecision(), std::move(merged)};
                    CancelInstalls(tx, g);
                    ++b.state.map_version;
                    for (const auto& r : g.chunk.plan.replicas) {
                      // UAW parity and redo may still cover retained bytes. Physical discard is best effort.
                      if (r.role == UnitRole::Replica) Enqueue(tx, g, r, g.chunk.trim, g.chunk.trim.revision);
                      g.repair_revisions[r.slot] = 0;
                      ScheduleRepair(tx, g, r.slot);
                    }
                    Save(tx, g);
                    Save(tx, b);
                  }
                  change.value = g.chunk.trim;
                  return {};
                });
}

void Service::ReleaseWriter(Transaction& tx, BlobRecord& b) {
  // The final mapping and adopted EOF are installed before ownership is released, including after takeover.
  b.state.published_end = b.state.sealed_prefix_end;
  tx.Erase({Table::OwnerBlob, b.owner, b.state.blob.low});
  b.owner = 0;
  b.private_writer = false;
  b.reserved_chunk_ids = {};
  b.recovering = false;
}
void Service::BeginFence(Transaction& tx, BlobRecord& b) {
  if (b.recovering) return;
  if (b.private_writer) {
    if (b.staged) {
      // Refill receipts already prove this contiguous prefix. Readers can observe it while the next
      // unfenced group is still being inspected, so publish a distinct routing revision now.
      auto s = ApplyPrivateGroups(tx, b, PrivateGroupUpdate::Publish, nullptr);
      if (!s.ok()) throw StoreFailure{s};
      ++b.state.map_version;
    }
    if (b.active && !b.grants.empty() && b.grants.front() == b.active)
      b.grants.erase(b.grants.begin());  // The already visible tail is now owned by the fence cursor.
    if (!b.active && !b.grants.empty()) FenceNextGrant(tx, b);
  }
  if (!b.active) {
    DropCandidate(tx, b);
    ReleaseWriter(tx, b);
  } else {
    b.recovering = true;
    auto g = Group(tx, b.active);
    g.freeze_operation_id = g.NextDecision();
    g.fences.resize(g.chunk.plan.replicas.size());
    g.fence_tasks.resize(g.fences.size());
    FenceWork fence{b.epoch, g.freeze_operation_id, g.chunk.plan.ec};
    if (b.private_writer) fence.creation_tag = g.creation_tag;
    const auto lease_end = b.private_writer ? tx.Required<SessionRecord>({Table::Session, b.owner}).expires : 0;
    if (!b.deleted && g.chunk.plan.replica_count > 1) fence.digest_from = g.confirmed;
    // A known isolated disk keeps its inspection backoff. Reachable voters get
    // the first physical tickets, including when several MS workers claim concurrently.
    for (bool isolated : {false, true}) {
      for (const auto& slot : g.chunk.plan.replicas) {
        if (bool(g.isolated_slots & (UINT64_C(1) << slot.slot)) != isolated) continue;
        uint64_t due = 0;
        if (isolated) {
          auto issue = std::ranges::find(g.incidents, slot.slot, &SlotIncident::slot);
          if (issue != g.incidents.end()) due = tx.Required<TaskRecord>({Table::Work, issue->task_id}).expires;
        }
        g.fence_tasks[slot.slot] = Enqueue(tx, g, slot, fence, g.freeze_operation_id, std::max(due, lease_end));
      }
    }
    Save(tx, g);
  }
  Save(tx, b);
}
bool Service::RemovalFenced(Transaction& tx, BlobRecord& b, const GroupRecord& group) {
  const StoreKey key{Table::RemovalLease, b.state.blob.low};
  const auto* stored = tx.Get<uint64_t>(key);
  uint64_t cutoff;
  if (stored) {
    cutoff = *stored;
  } else {
    // Capture the last possible grant while the Blob lock excludes a concurrent renewal.
    // Earlier sealed groups and private candidates can start reclaiming before the active writer drains.
    cutoff = tx.Required<SessionRecord>({Table::Session, b.owner}).expires;
    tx.Put(key, cutoff);
    tx.Put({Table::Reclaim, b.state.blob.low}, UINT64_MAX);
    DropCandidate(tx, b);
    Save(tx, b);
  }
  if (tx.NowMicros() < cutoff && !FrozenQuorum::BlocksAppend(group)) return false;
  tx.Erase(key);
  return true;
}
bool Service::Fenced(Transaction& tx, BlobRecord& b, uint64_t& end) {
  if (!b.active) {
    end = b.state.sealed_prefix_end;
    return true;
  }
  auto g = Group(tx, b.active);
  const auto& p = g.chunk.plan;
  if (!g.freeze_operation_id || p.writer_epoch != b.epoch || g.fences.size() != p.replicas.size() ||
      g.fence_tasks.size() != g.fences.size())
    throw StoreFailure{{KYTESTORE_CORRUPTION, "missing active writer recovery tickets"}};
  if (b.deleted) return RemovalFenced(tx, b, g);
  if (b.private_writer) {
    // Give reachable slots their first identity lookup before choosing a quorum. A failed device does not
    // hold up voters on other disks. Its grant remains ineligible until a verified return or replacement.
    for (size_t i = 0; i < g.fences.size(); ++i)
      if (!g.fences[i] && !tx.Required<TaskRecord>({Table::Work, g.fence_tasks[i]}).failures) return false;
  }
  if (b.private_writer && FrozenQuorum::EmptyPrivate(g)) {
    end = p.blob_start;
    return true;
  }
  if (p.replica_type == ReplicaType::EcUaw) {
    if (!RecoverUaw(tx, g)) return false;
  } else {
    uint64_t candidate = 0, eligible = 0;
    Digest digest{};
    bool ready;
    if (p.replica_type == ReplicaType::EcAw) {
      ready = FrozenQuorum::Stripes(g, candidate, eligible);
      if (ready) candidate *= p.ec.stripe_size_bytes;
    } else {
      ready = FrozenQuorum::Replicas(g, candidate, eligible, digest);
    }
    if (!ready || candidate < g.confirmed) {
      if (std::ranges::all_of(g.fences, [](const auto& f) { return f.has_value(); }))
        for (size_t i = 0; i < g.fences.size(); ++i) RecheckFence(tx, g, i, 0, true);
      return false;
    }
    if (p.replica_count > 1 && candidate > g.confirmed) g.seal_digest = FrozenRange{g.confirmed, digest};
    g.confirmed = candidate;
    g.chunk.eligible_slots = eligible;
  }
  end = p.blob_start + g.confirmed;
  Save(tx, g);
  return true;
}
void Service::FinishRecovery(Transaction& tx, BlobRecord& b) {
  // A pending client operation owns its completion record. Otherwise wait for enough frozen replicas or
  // shards to reconstruct a prefix before publishing its end and releasing the writer in the same transaction.
  if (b.pending) {
    FinishPending(tx, b);
    return;
  }
  if (!b.recovering) return;
  uint64_t end;
  if (!Fenced(tx, b, end) || AdvancePrivateFence(tx, b, end)) return;
  if (b.active) Seal(tx, b, end - b.state.sealed_prefix_end);
  DropCandidate(tx, b);
  ReleaseWriter(tx, b);
  ++b.state.map_version;
  Save(tx, b);
}
void Service::FinishPending(Transaction& tx, BlobRecord& b) {
  if (!b.pending) return;
  auto op = tx.Required<OperationRecord>(*b.pending);
  const bool removal = op.method == MutationMethod::UnlinkBlob || op.method == MutationMethod::DeleteBlob ||
                       (op.method == MutationMethod::RenameBlob && b.pending->owner != b.state.blob.low);
  if (removal != b.deleted ||
      (!removal && op.method != MutationMethod::TruncateBlob && op.method != MutationMethod::CloseWriter))
    throw StoreFailure{{KYTESTORE_CORRUPTION, "unexpected pending writer fence"}};
  CompletedOperation done;
  uint64_t end = 0;
  if (!Fenced(tx, b, end) || AdvancePrivateFence(tx, b, end)) return;
  if (b.deleted) {
    if (b.private_writer) RetireGrants(tx, b, b.grants.size());
    if (b.active) {
      auto g = Group(tx, b.active);
      Retire(tx, g);
      b.active = 0;
    }
  } else {
    if (b.active) Seal(tx, b, end - b.state.sealed_prefix_end);
    // Only a pending Truncate owns a target. A Close adopts the verified EOF even if an
    // earlier epoch left a rejected cut in this Blob record.
    if (op.method == MutationMethod::TruncateBlob) {
      if (b.requested_end > end)
        done.status = {KYTESTORE_OUT_OF_RANGE, "truncate exceeds verified EOF"};
      else
        Cut(tx, b, b.requested_end);
    }
    ++b.state.map_version;
    if (done.status.ok()) done.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
  }
  DropCandidate(tx, b);
  ReleaseWriter(tx, b);
  op.state = std::move(done);
  tx.Put(*b.pending, std::move(op));
  b.pending.reset();
  b.requested_end = 0;
  Save(tx, b);
}
bool Service::CanPublishPrivateGroups(Transaction& tx, const BlobRecord& b) {
  if (!b.private_writer || b.deleted || b.pending || b.recovering) return false;
  if (!b.active) return true;
  if (b.staged || b.grants.empty() || b.grants.front() != b.active) return false;
  // A previous Sync can leave a visible tail at the head of the private grant. Lock Blob, Session
  // and that Group in writer order. Later grants are read and locked in batches before publication.
  // An inspection on the visible Group is either observed here or ordered after the writer commits.
  const auto* session = tx.Get<SessionRecord>({Table::Session, b.owner});
  if (!session || session->closed) return false;
  const auto* group = tx.Get<GroupRecord>({Table::Group, b.active});
  return group && group->state == GroupState::Active && group->blob.low == b.state.blob.low &&
         group->blob.high == b.state.blob.high && group->chunk.plan.writer_epoch == b.epoch &&
         !group->staged_progress && !group->verify_task && !group->installation_watches && CanBatchSeals(*group);
}
Status Service::CloseWriter(const Mutation& m, const WriterProgress& w, Decision<AdoptedEnd>& out) {
  return CloseWriter(m, w, out, nullptr);
}
Status Service::CloseHandle(const Mutation& m, const WriterProgress& w, WriterCloseReply& out) {
  out = {};
  auto status = CloseWriter(m, w, out.decision, &out.seals);
  if (!status.ok() || std::holds_alternative<Pending>(out.decision)) out.seals.clear();
  return status;
}
Status Service::CloseWriter(const Mutation& m, const WriterProgress& w, Decision<AdoptedEnd>& out,
                            std::vector<GroupSealNotice>* notices) {
  out = {};
  const auto owner = w.position.owner.session_id;
  auto close_idle = [&](Transaction& tx) {
    // SDK write handles own a session. A shared control session can still have other live Blobs.
    if (notices) tx.CloseIdleSession(owner, tx.Required<SessionRecord>({Table::Session, owner}));
  };
  Change committed;
  auto status = ChangeState(
      m, MutationMethod::CloseWriter, w.position.owner.blob.low, Arguments().Add(w).Add(bool(notices)), committed,
      [&](Transaction& tx, Change& change) -> Status {
        auto* hints = notices ? &change.notices : nullptr;
        BlobRecord b;
        auto key = StoreKey::Operation(w.position.owner.blob.low, m.operation_id);
        const auto* prior = tx.Get<BlobRecord>({Table::Blob, w.position.owner.blob.low});
        if (prior && prior->pending == key) {
          change.pending = true;
          return {};
        }
        auto s = WriterCheck(tx, w.position, b);
        if (!s.ok()) return s;
        if (b.private_writer != w.unpublished.has_value()) return {KYTESTORE_CONFLICT, "writer grant protocol changed"};
        if (b.private_writer) {
          if (w.outcome_unknown) {
            // Publish only the confirmed predecessors. Fence the uncertain group, preserving its last
            // confirmed extent as a floor. Both changes become visible in the same writer decision.
            const auto previous = b.state.sealed_prefix_end;
            s = ApplyPrivateGroups(tx, b, PrivateGroupUpdate::Publish, &w);
            if (!s.ok()) return s;
            if (b.state.sealed_prefix_end != previous) ++b.state.map_version;
            if (w.tail && w.tail->confirmed_length) {
              if (b.grants.empty()) return {KYTESTORE_CONFLICT, "uncertain private tail is missing"};
              auto tail = Group(tx, b.grants.front());
              s = Progress(tail, *w.tail);
              if (!s.ok()) return s;
              Save(tx, tail);
            }
            b.pending = key;
            BeginFence(tx, b);
            change.pending = true;
          } else {
            s = PublishPrivate(tx, b, w, true, 0, hints);
            if (s.ok()) {
              close_idle(tx);
              change.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
            }
          }
          return s;
        }
        // With an unresolved Append, persist the close intent so maintenance can fence the group
        // and finish this same operation after collecting the ChunkServers' observed lengths.
        if (w.outcome_unknown && b.active) {
          if (!w.tail && w.position.map_version != b.state.map_version)
            return {KYTESTORE_CONFLICT, "unbound close refers to an older active-group view"};
          if (w.tail) {
            auto g = Group(tx, b.active);
            s = Progress(g, *w.tail);
            if (!s.ok()) return s;
            Save(tx, g);
          }
          b.pending = key;
          b.requested_end = 0;
          BeginFence(tx, b);
          change.pending = true;
          return {};
        }
        // A clean close can publish the acknowledged prefix and release the lease together.
        s = SetProgress(tx, b, w);
        if (!s.ok()) return s;
        if (b.active) Seal(tx, b, w.tail->confirmed_length, hints);
        DropCandidate(tx, b);
        ReleaseWriter(tx, b);
        close_idle(tx);
        ++b.state.map_version;
        Save(tx, b);
        change.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
        return {};
      },
      {}, {}, notices&& w.HasConfirmedPrivatePrefix() ? CanPublishPrivateGroups : nullptr);
  if (status.ok()) {
    Output(committed, out);
    if (notices && !committed.pending) *notices = std::move(committed.notices);
  }
  return status;
}
Status Service::SyncWriter(const Mutation& m, const WriterProgress& w, uint64_t end, Decision<PublishedEnd>& out) {
  const auto id = w.position.owner.blob;
  return Decide(
      m, MutationMethod::SyncWriter, id.low, Arguments().Add(w).Add(end), out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = WriterCheck(tx, w.position, b);
        if (!s.ok()) return s;
        if (b.private_writer != w.unpublished.has_value()) return {KYTESTORE_CONFLICT, "writer grant protocol changed"};
        if (b.private_writer) {
          s = PublishPrivate(tx, b, w, false, end);
          if (s.ok()) change.value = PublishedEnd{end, b.state.map_version};
          return s;
        }
        s = SetProgress(tx, b, w);
        if (!s.ok()) return s;
        uint64_t eof = b.state.sealed_prefix_end + (w.tail ? w.tail->confirmed_length : 0);
        if (end != eof) return {KYTESTORE_OUT_OF_RANGE, "Sync must match the confirmed writer EOF"};
        // Append receipts bind this contiguous prefix to its units. Device Seal evidence belongs to repair.
        b.state.published_end = std::max(b.state.published_end, end);
        change.value = PublishedEnd{b.state.published_end, b.state.map_version};
        Save(tx, b);
        return {};
      },
      {}, {}, w.HasConfirmedPrivatePrefix() ? CanPublishPrivateGroups : nullptr);
}
Status Service::ConfirmSync(const Call& call, const WriterPosition& position, const std::optional<ChunkKey>& key,
                            uint64_t end, PublishedEnd& out) {
  PublishedEnd result;
  auto s = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    BlobRecord b;
    auto status = WriterCheck(tx, position, b);
    if (!status.ok()) return status;
    // Read fencing, the published group and its certified boundary from one database snapshot.
    if (b.state.published_end != end || end < b.state.sealed_prefix_end || (key ? key->chunk_id : 0) != b.active)
      return {KYTESTORE_CONFLICT, "certified Blob boundary or active group changed"};
    if (key) {
      const auto& g = tx.Required<GroupRecord>({Table::Group, b.active});
      if (g.state != GroupState::Active || g.chunk.plan.key != *key || g.confirmed != end - b.state.sealed_prefix_end)
        return {KYTESTORE_CONFLICT, "certified active tail changed"};
    } else if (end != b.state.sealed_prefix_end) {
      return {KYTESTORE_CONFLICT, "certified sealed boundary changed"};
    }
    result = {end, b.state.map_version};
    return {};
  });
  if (s.ok()) out = result;
  return s;
}
Status Service::ApplyUnitReceipt(Transaction& tx, BlobRecord& b, GroupRecord& g, const ReplicaWork& w,
                                 const UnitWorkReceipt* receipt) {
  const auto& ticket = w.ticket;
  const auto& target = w.target;
  const auto i = target.replica.slot;
  auto& bound = g.chunk.plan.replicas[i];
  if (!ValidReceipt(receipt, ticket, target, bound, std::holds_alternative<DeleteWork>(w.action)))
    return {KYTESTORE_CONFLICT, "missing durable instance receipt"};
  const auto* deletion = std::get_if<DeleteWork>(&w.action);
  if (deletion && !bound.unique_id &&
      (!deletion->creation_tag || deletion->creation_tag != g.creation_tag || receipt->creation_tag != g.creation_tag ||
       receipt->absent))
    return {KYTESTORE_CONFLICT, "missing private creation evidence"};
  if (const auto* seal = std::get_if<SealWork>(&w.action);
      seal && !bound.unique_id && (!seal->admit || !seal->creation_tag || receipt->creation_tag != g.creation_tag))
    return {KYTESTORE_CONFLICT, "unbound Seal lacks authorized creation evidence"};
  if (!receipt->absent) bound.unique_id = receipt->target.replica.unique_id;
  if (deletion) {
    if (deletion->creation_tag) {
      // The private Create may have reached CS before a lost Freeze reply. Bind its observed UID and carry
      // the original recovery decision into cleanup, even when no Freeze receipt reached this slot.
      g.delete_revisions[i] = g.NextDecision();
      if (g.freeze_operation_id)
        EnqueueBindingCleanup(tx, g, i, g.delete_revisions[i]);
      else
        Enqueue(tx, g, bound, DeleteWork{}, g.delete_revisions[i]);
    } else {
      g.delete_revisions[i] = 0;
    }
  }
  if (auto* seal = std::get_if<SealWork>(&w.action)) {
    if (receipt->physical_end != seal->seal_length) return {KYTESTORE_CONFLICT, "wrong durable unit end"};
    ConfirmSeal(g, i, seal->admit);
    if (seal->admit && g.state == GroupState::Sealed) {
      const auto bit = UINT64_C(1) << i;
      auto issue = std::ranges::find(g.incidents, i, &SlotIncident::slot);
      if (issue != g.incidents.end()) {
        CancelSpare(tx, g, *issue, false);
        g.incidents.erase(issue);
      }
      g.observations[i].reset();
      g.chunk.eligible_slots |= bit;
      g.isolated_slots &= ~bit;
      PublishReplicaRoutes(tx, b, g);
    }
  }
  return {};
}
}  // namespace kyte::meta
