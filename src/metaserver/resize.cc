#include <algorithm>

#include "metaserver/service.h"

namespace kyte::meta {
std::vector<GroupRecord> Service::ReadReferencedGroups(Transaction& tx, const StorePage& page) {
  if (page.empty()) return {};
  std::vector<uint64_t> ids;
  ids.reserve(page.size());
  for (const auto& [key, row] : page) ids.push_back(std::get<uint64_t>(row));
  auto groups = tx.ReadGroups(ids);
  if (groups.size() != ids.size()) throw StoreFailure{{KYTESTORE_CORRUPTION, "missing referenced group"}};
  for (size_t i = 0; i < ids.size(); ++i)
    if (groups[i].chunk.plan.key.chunk_id != ids[i])
      throw StoreFailure{{KYTESTORE_CORRUPTION, "group identity disagrees with reference"}};
  return groups;
}
StorePage Service::NextReclaimJobs(Transaction& tx, Table table, ReclaimSweep& sweep, size_t limit) {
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

void Service::ReclaimPrefix(Transaction& tx, size_t group_limit, ReclaimTurn& turn) {
  // A single large prefix can fill the whole slice. Spend unused Group slots on the next
  // small Blobs, bounding BOTH marker locks (including empty prefixes) and physical fan-out.
  auto jobs = NextReclaimJobs(tx, Table::Reclaim, turn.prefix, group_limit);
  if (jobs.empty()) return;
  StorePage mappings;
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
    for (auto& entry : part) mappings.emplace_back(std::move(entry));
    // NextReclaimJobs read ahead. Resume after the last owner actually visited. A
    // partially processed owner will get another turn after the frozen pass wraps.
    turn.prefix.after = job.owner;
    if (mappings.size() == group_limit) break;
  }

  auto groups = ReadReferencedGroups(tx, mappings);
  for (size_t i = 0; i < groups.size(); ++i) {
    const auto& key = mappings[i].first;
    auto& g = groups[i];
    if (g.blob.high != cluster_id_ || g.blob.low != key.owner || g.chunk.plan.blob_start != key.index)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "prefix mapping ownership changed"}};
    Retire(tx, g, true);
    tx.Erase(key);
    turn.prefix_bytes += g.chunk.mapped_length;
  }
  for (const auto& job : finished) tx.Erase(job);
  turn.prefix_groups = groups.size();
  turn.progressed = true;
}
void Service::ReclaimDetached(Transaction& tx, size_t limit, ReclaimTurn& turn) {
  auto jobs = NextReclaimJobs(tx, Table::Detached, turn.detached, limit);
  if (jobs.empty()) return;
  turn.progressed = true;
  auto groups = ReadReferencedGroups(tx, jobs);
  for (size_t i = 0; i < groups.size(); ++i) {
    const auto& key = jobs[i].first;
    auto& g = groups[i];
    if (g.chunk.plan.key.chunk_id != key.index || g.blob.high != cluster_id_ || g.blob.low != key.owner ||
        g.state != GroupState::Detached)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "detached group identity changed"}};
    Retire(tx, g, true);
    tx.Erase(key);
    turn.detached_bytes += g.chunk.mapped_length;
  }
  turn.detached_groups = groups.size();
}
void Service::Cut(Transaction& tx, BlobRecord& b, uint64_t end, RangeRelease* release) {
  // A boundary Group can still supply UAW parity and redo for retained bytes. Clip only its logical mapping.
  const uint64_t id = b.state.blob.low;
  auto prior = tx.Range({Table::Mapping, id}, {Table::Mapping, id, end}, 1, true);
  if (!prior.empty() && prior.front().first.index < end) {
    auto g = Group(tx, std::get<uint64_t>(prior.front().second));
    if (g.chunk.mapped_length > end - g.chunk.plan.blob_start) {
      g.chunk.mapped_length = end - g.chunk.plan.blob_start;
      Save(tx, g);
    }
  }
  // Bind reclamation to the old Group IDs while offsets still name them. A subsequent writer may immediately
  // reuse the offsets. Expanding healthy Groups into per-disk work belongs to bounded background transactions.
  for (;;) {
    auto mappings = tx.Range({Table::Mapping, id, end}, {Table::Mapping, id, UINT64_MAX}, ReadMapBlock::kMaxGroups);
    if (mappings.empty()) break;
    auto groups = ReadReferencedGroups(tx, mappings);
    StorePage jobs;
    std::vector<StoreKey> released;
    released.reserve(mappings.size());
    std::vector<GroupRecord> detached;
    for (size_t i = 0; i < groups.size(); ++i) {
      auto& g = groups[i];
      if ((g.blob.low != id || g.blob.high != b.state.blob.high) || g.state != GroupState::Sealed ||
          g.chunk.plan.blob_start != mappings[i].first.index)
        throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid suffix mapping"}};
      if (release) release->Include(g.chunk.plan);
      if (!g.incidents.empty() || std::ranges::any_of(g.delete_revisions, [](uint64_t r) { return r != 0; })) {
        // Retain the dependency order of replacement installs or existing conditional cleanup.
        Retire(tx, g, true);
      } else {
        g.state = GroupState::Detached;
        const auto group_id = g.chunk.plan.key.chunk_id;
        jobs.emplace_back(StoreKey{Table::Detached, id, group_id}, group_id);
        detached.push_back(std::move(g));
      }
      released.push_back(std::move(mappings[i].first));
    }
    tx.EraseGroupKeys(released, id);
    if (!jobs.empty()) {
      tx.InsertNew(std::move(jobs));
      tx.SaveGroups(std::move(detached));
    }
    if (mappings.size() < ReadMapBlock::kMaxGroups) break;
  }
  b.state.sealed_prefix_end = end;
  b.state.published_end = std::min(b.state.published_end, end);
}
Status Service::GetTailCutGuard(const Call& c, BlobId id, TailCutGuard& out) {
  out = {};
  TailCutGuard observed;
  auto status = Transact(c, Access::Read, [&](Transaction& tx) {
    BlobRecord b;
    auto s = Load(tx, id, b);
    if (s.ok()) observed = {b.state.map_version, b.epoch, b.state.published_end};
    return s;
  });
  if (status.ok()) out = observed;
  return status;
}

Status Service::TruncateBlob(const Mutation& m, BlobId id, uint64_t end, TailCutGuard guard,
                             Decision<AdoptedEnd>& out) {
  ResizeReply<AdoptedEnd> reply;
  auto status = Truncate(m, id, end, guard, reply);
  out = reply.decision;
  return status;
}

Status Service::Truncate(const Mutation& m, BlobId id, uint64_t end, const TailCutAuthority& authority,
                         ResizeReply<AdoptedEnd>& out) {
  out = {};
  const auto* writer = std::get_if<WriterProgress>(&authority);
  const auto guard = writer ? TailCutGuard{} : std::get<TailCutGuard>(authority);
  if (!writer && !guard.map_version) return {KYTESTORE_INVALID_ARGUMENT, "missing tail cut revision"};
  const auto args = Arguments::Truncate(id, end, writer, guard);
  bool inspected = false;
  std::optional<TailBound> observed;
  std::optional<ChunkPlan> probe;
  Change committed;
  auto apply = [&](Transaction& tx, Change& change) -> Status {
    probe.reset();
    BlobRecord b;
    if (writer && (writer->position.owner.blob.high != id.high || writer->position.owner.blob.low != id.low ||
                   writer->outcome_unknown))
      return {KYTESTORE_CONFLICT, "invalid writer surrender"};
    auto s = writer ? WriterCheck(tx, writer->position, b) : Load(tx, id, b);
    if (!s.ok()) return s;
    if (b.state.replica_type == ReplicaType::EcAw && end % b.state.ec.stripe_size_bytes)
      return {KYTESTORE_INVALID_ARGUMENT, "aligned EC truncation requires a stripe boundary"};
    const auto key = StoreKey::Operation(id.low, m.operation_id);
    if (b.pending == key) {
      change.pending = true;
      return {};
    }
    // Decision replay precedes this check. A first arrival may never cut a successor writer's data,
    // even if the new writer has only a private grant and has not yet changed the published revision.
    if (!writer && (guard.map_version != b.state.map_version || guard.writer_epoch != b.epoch ||
                    guard.published_end != b.state.published_end))
      return {KYTESTORE_CONFLICT, "Blob extent or writer changed before detached Truncate"};
    if (b.pending) return {KYTESTORE_BUSY, "another decision is pending"};
    if (end < b.state.first_valid_offset || end > b.state.CapacityEnd())
      return {KYTESTORE_OUT_OF_RANGE, "truncate outside retained range"};
    if (writer) {
      // This SDK has serialized the resize behind its Appends. Validate its exact epoch and receipts, then
      // publish and surrender ownership in the same transaction as the cut. A rejected cut rolls all of it back.
      const auto owner = writer->position.owner;
      if (b.private_writer != writer->unpublished.has_value()) return {KYTESTORE_CONFLICT, "writer grant changed"};
      if (b.private_writer) {
        s = PublishPrivate(tx, b, *writer, true, 0, &change.notices);
      } else {
        s = SetProgress(tx, b, *writer);
        if (s.ok()) {
          if (b.active) Seal(tx, b, writer->tail->confirmed_length, &change.notices);
          DropCandidate(tx, b);
          ReleaseWriter(tx, b);
        }
      }
      if (!s.ok()) return s;
      if (end >= b.state.sealed_prefix_end)
        return {KYTESTORE_OUT_OF_RANGE, "writer surrender requires a shortening cut"};
      tx.CloseIdleSession(owner.session_id, tx.Required<SessionRecord>({Table::Session, owner.session_id}));
    } else {
      if (!b.recovering && b.state.published_end == end && end == b.state.CapacityEnd()) {
        change.value = AdoptedEnd{end, b.state.map_version};
        return {};
      }
      if (b.active || !b.grants.empty()) {
        if (!b.private_writer && b.active && !b.recovering) {
          const auto g = Group(tx, b.active);
          const auto confirmed = g.chunk.plan.blob_start + g.confirmed;
          // A foreign writer may have an unreported suffix. Inspect only this ambiguous boundary, outside SQL.
          if (!inspected && end >= confirmed) {
            probe = g.chunk.plan;
            return {KYTESTORE_BUSY, "inspect foreign writer extent"};
          }
          if (observed && observed->key == g.chunk.plan.key && observed->end >= confirmed) {
            if (end > observed->end) return {KYTESTORE_OUT_OF_RANGE, "truncate exceeds physical extent"};
            if (end == observed->end && end == confirmed) {
              // This writer can continue appending immediately. Consume the cut's guard so a delayed
              // request from the same snapshot cannot fence its next, as yet unpublished Append.
              ++b.state.map_version;
              Save(tx, b);
              change.value = AdoptedEnd{end, b.state.map_version};
              return {};
            }
          }
        }
        b.pending = key;
        b.requested_end = end;
        BeginFence(tx, b);
        Save(tx, b);
        change.pending = true;
        return {};
      }
      if (end > b.state.sealed_prefix_end) return {KYTESTORE_OUT_OF_RANGE, "truncate beyond EOF"};
    }
    if (end != b.state.sealed_prefix_end) {
      DropCandidate(tx, b);
      Cut(tx, b, end, &change.release);
      if (b.owner) ReleaseWriter(tx, b);
      ++b.state.map_version;
      Save(tx, b);
    }
    change.value = AdoptedEnd{end, b.state.map_version};
    return {};
  };
  auto status = ChangeState(m, MutationMethod::TruncateBlob, id.low, args, committed, apply);
  if (status.code == KYTESTORE_BUSY && probe) {
    uint64_t upper = 0;
    if (chunks_.InspectTail(m.call, *probe, upper).ok() && upper <= UINT64_MAX - probe->blob_start)
      observed = TailBound{probe->key, probe->blob_start + upper};
    inspected = true;
    status = ChangeState(m, MutationMethod::TruncateBlob, id.low, args, committed, apply);
  }
  if (status.ok()) {
    Output(committed, out.decision);
    out.release = std::move(committed.release);
    out.seals = std::move(committed.notices);
  }
  return status;
}

Status Service::FTruncateBlob(const Mutation& m, BlobId id, uint64_t before, Decision<RetainedStart>& out) {
  ResizeReply<RetainedStart> reply;
  auto status = FTruncate(m, id, before, reply);
  out = reply.decision;
  return status;
}

Status Service::FTruncate(const Mutation& m, BlobId id, uint64_t before, ResizeReply<RetainedStart>& out) {
  out = {};
  Change committed;
  auto status =
      ChangeState(m, MutationMethod::FTruncateBlob, id.low, Arguments().Add(id).Add(before), committed,
                  [&](Transaction& tx, Change& change) -> Status {
                    BlobRecord b;
                    auto s = Load(tx, id, b);
                    if (!s.ok()) return s;
                    if (b.pending || b.recovering) return {KYTESTORE_BUSY, "another decision is pending"};
                    const auto eof = b.state.sealed_prefix_end + (b.active ? Group(tx, b.active).confirmed : 0);
                    if (before > eof) return {KYTESTORE_OUT_OF_RANGE, "front truncation beyond published EOF"};
                    const auto target = std::max(before, b.state.first_valid_offset);
                    auto rows = tx.Range({Table::Mapping, id.low}, {Table::Mapping, id.low, target}, 2, true);
                    const size_t preceding =
                        b.active && eof > b.state.sealed_prefix_end && target >= b.state.sealed_prefix_end ? 0 : 1;
                    if (rows.size() > preceding) {
                      const auto first = rows[preceding].first.index;
                      if (first > b.state.first_valid_offset) {
                        // The prefix is monotonically released. Bound optional delivery work independently of the cut
                        // size.
                        auto dropped = tx.Range({Table::Mapping, id.low, b.state.first_valid_offset},
                                                {Table::Mapping, id.low, first - 1}, RangeRelease::kGroups);
                        if (!dropped.empty()) {
                          const auto groups = ReadReferencedGroups(tx, dropped);
                          for (size_t i = 0; i < groups.size(); ++i) {
                            const auto& g = groups[i];
                            if (g.state != GroupState::Sealed || g.blob.low != id.low || g.blob.high != id.high ||
                                g.chunk.plan.blob_start != dropped[i].first.index ||
                                g.chunk.mapped_length > first - g.chunk.plan.blob_start)
                              throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid released prefix"}};
                            change.release.Include(g.chunk.plan);
                          }
                        }
                        tx.Put({Table::Reclaim, id.low}, first);
                        b.state.first_valid_offset = first;
                        ++b.state.map_version;
                        Save(tx, b);
                      }
                    }
                    change.value = RetainedStart{b.state.first_valid_offset, b.state.map_version};
                    return {};
                  });
  if (status.ok()) {
    Output(committed, out.decision);
    out.release = std::move(committed.release);
  }
  return status;
}
}  // namespace kyte::meta
