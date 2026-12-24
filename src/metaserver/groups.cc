#include <algorithm>

#include "common/text.h"
#include "metaserver/blob_validation.h"
#include "metaserver/service.h"
#include "protocol/uaw_redo.h"

namespace kyte::meta {
Status Service::ReadPlacement(Transaction& tx, const BlobRecord& b, PlacementInputs& inputs,
                              const std::optional<ChunkKey>& replacement, uint64_t failed_create_slots) {
  if (b.last_frozen_group) {
    const auto& group = tx.Required<GroupRecord>({Table::Group, b.last_frozen_group});
    const auto missing = group.isolated_slots | ~group.chunk.eligible_slots;
    for (const auto& slot : group.chunk.plan.replicas) {
      if (!(missing & (UINT64_C(1) << slot.slot))) continue;
      inputs.avoid.push_back(slot.target);
      auto issue = std::ranges::find(group.incidents, slot.slot, &SlotIncident::slot);
      if (issue != group.incidents.end() && issue->first_failed_us) inputs.failed.push_back(slot.target);
    }
  }
  if (replacement && failed_create_slots) {
    const auto& group = tx.Required<GroupRecord>({Table::Group, replacement->chunk_id});
    // A direct Create failure takes priority over all older placement hints.
    inputs.failed.clear();
    for (const auto& slot : group.chunk.plan.replicas)
      if (failed_create_slots & (UINT64_C(1) << slot.slot)) inputs.failed.push_back(slot.target);
  }
  inputs.slots = BlobValidation::Slots(b.state.replica_type, b.state.ec, b.state.replica_count);
  if (!inputs.slots || inputs.slots > ReadMapInfo::kMaxSlots)
    return {KYTESTORE_CORRUPTION, "invalid stored placement width"};
  inputs.id_count = BlobValidation::IsEc(b.state.replica_type) ? 1 + inputs.slots : 1;
  return {};
}
Status Service::Place(const Mutation& m, BlobId id, const PlacementInputs& inputs,
                      const v2::local::IoDeadline& deadline, GroupPlacement& placement) {
  if (!inputs.slots) return {};
  auto call = m.call;
  call.timeout_us = deadline.Remaining();
  if (!call.timeout_us) return {KYTESTORE_DEADLINE_EXCEEDED, "placement budget expired"};
  std::shared_ptr<const PlacementPolicy> policy;
  auto s = placement_.Get(call, inputs.slots, policy);
  if (!s.ok()) return s;
  s = inputs.Select(*policy, id, m.operation_id, placement.disks);
  if (!s.ok()) return s;
  // Discovery and the ID refill may block. Neither can hold a catalog connection.
  return ids_.WaitNext(IdKind::Chunk, inputs.id_count, deadline, placement.first_id);
}
PreparedChunkGroup Service::Allocate(Transaction& tx, BlobRecord& b, const GroupPlacement& placement,
                                     std::optional<ChunkKey> predecessor, StorePage* grant_rows,
                                     std::optional<uint64_t> replacement_index) {
  ChunkPlan p;
  const bool ec = BlobValidation::IsEc(b.state.replica_type);
  // Replicas share the group ID. Each EC slot also needs a physical ID, including UAW redo slots.
  const uint64_t group_id = placement.first_id;
  const auto& targets = placement.disks;
  // Replacing one placement keeps its position before any already-granted successors.
  p.key = {group_id, replacement_index ? *replacement_index : b.next_index++, 1};
  p.writer_epoch = b.epoch;
  p.blob_start = b.state.sealed_prefix_end;
  p.replica_type = b.state.replica_type;
  p.replica_count = b.state.replica_count;
  if (ec) {
    p.unit_capacity_bytes = options_.unit_capacity;
    p.layout_version = BlobValidation::EcLayoutVersion(p.replica_type);
    p.ec = b.state.ec;
    p.packet_bytes = p.ec.stripe_size_bytes / p.ec.data_units;
    if (p.replica_type == ReplicaType::EcUaw) p.redo_capacity_bytes = options_.redo_capacity;
  }
  p.capacity_bytes =
      std::min(GroupGrantPolicy::PayloadBytes(b.state, options_.unit_capacity), b.state.CapacityEnd() - p.blob_start);
  // A replica can only hold this grant's logical range. Putting a short
  // grant in a full-size thin SPDK Blob would allocate a distant cluster
  // just for the seal footer. Later publication may narrow this range,
  // but never widens a granted plan, even after a front truncation.
  if (!ec) p.unit_capacity_bytes = p.capacity_bytes;
  p.replicas.reserve(targets.size());
  StorePage rows;
  rows.reserve(ec ? targets.size() + 1 : 2);
  for (size_t i = 0; i < targets.size(); ++i) {
    ReplicaSlot slot;
    slot.slot = static_cast<uint16_t>(i);
    slot.ordinal = slot.slot;
    slot.target = {targets[i].node_id, targets[i].disk_id};
    slot.endpoint = targets[i].endpoint;
    slot.unit_chunk_id = p.key.chunk_id;
    if (ec) {
      slot.unit_chunk_id = group_id + i + 1;
      const size_t parity = p.ec.data_units, redo = parity + p.ec.parity_units;
      slot.role = i < parity ? UnitRole::Data : i < redo ? UnitRole::Parity : UnitRole::Redo;
      slot.ordinal = static_cast<uint16_t>(i < parity ? i : i < redo ? i - parity : i - redo);
    }
    if (!grant_rows && (ec || i == 0)) rows.emplace_back(StoreKey{Table::Physical, slot.unit_chunk_id}, group_id);
    p.replicas.push_back(std::move(slot));
  }
  GroupRecord g;
  g.blob = b.state.blob;
  g.chunk.plan = p;
  g.state = GroupState::Prepared;
  g.creation_tag = creation_.Tag(cluster_id_, group_id);
  g.durable.resize(targets.size());
  g.observations.resize(targets.size());
  g.repair_revisions.resize(targets.size());
  g.delete_revisions.resize(targets.size());
  const auto creation_tag = g.creation_tag;
  if (grant_rows) {
    grant_rows->emplace_back(StoreKey{Table::Group, group_id}, std::move(g));
    b.grants.push_back(group_id);
  } else {
    rows.emplace_back(StoreKey{Table::Group, group_id}, std::move(g));
    tx.InsertNew(std::move(rows));
    b.prepared = group_id;
  }
  return {std::move(p), predecessor, creation_tag};
}
std::optional<ChunkKey> Service::Predecessor(Transaction& tx, const BlobRecord& b) {
  if (b.active) return Group(tx, b.active).chunk.plan.key;
  // The first publication advances the map revision. OpenWrite and its matching Commit both hold the Blob row.
  if (b.state.map_version == BlobState::kInitialMapVersion && !b.state.sealed_prefix_end &&
      !b.state.first_valid_offset && (!b.next_index || (b.next_index == 1 && b.prepared)))
    return std::nullopt;
  auto last = tx.Range({Table::Mapping, b.state.blob.low}, {Table::Mapping, b.state.blob.low, UINT64_MAX}, 1, true);
  if (last.empty()) return std::nullopt;
  return Group(tx, std::get<uint64_t>(last.front().second)).chunk.plan.key;
}
Status Service::WriterCheck(Transaction& tx, const WriterPosition& p, BlobRecord& b) const {
  auto s = Load(tx, p.owner.blob, b);
  if (!s.ok()) return s;
  // Sealed replica repair can advance the reader's map during this lease.
  // Each caller separately checks its active ChunkKey or transition predecessor.
  if (!p.owner.session_id || !Live(tx, p.owner.session_id) || b.owner != p.owner.session_id ||
      b.epoch != p.owner.epoch || !p.map_version || p.map_version > b.state.map_version ||
      b.state.sealed_prefix_end != p.sealed_prefix_end)
    return {KYTESTORE_CONFLICT, "writer session, epoch or sealed prefix changed"};
  if (b.recovering || b.pending) return {KYTESTORE_BUSY, "writer is fenced by a pending operation"};
  return {};
}
bool Service::SameUnit(const ReplicaSlot& a, const ReplicaSlot& b, bool allow_unbound) {
  return a.slot == b.slot && a.role == b.role && a.ordinal == b.ordinal && a.target == b.target &&
         a.unit_chunk_id == b.unit_chunk_id && ((allow_unbound && !a.unique_id) || a.unique_id == b.unique_id);
}
Status Service::ValidateUaw(const ChunkPlan& p, const UawProgress& proof, bool durable) {
  const auto length = proof.protected_length;
  const uint64_t stripe = p.ec.stripe_size_bytes;
  const size_t k = p.ec.data_units, formal = k + p.ec.parity_units, count = formal + p.ec.parity_units;
  if (p.replica_type != ReplicaType::EcUaw || p.layout_version != BlobValidation::EcLayoutVersion(p.replica_type) ||
      !stripe || length > p.capacity_bytes || !k || !p.ec.parity_units || stripe != k * p.packet_bytes ||
      proof.units.size() != count || p.replicas.size() != count)
    return {KYTESTORE_CONFLICT, "UAW proof has the wrong layout or extent"};
  const auto tail = length % stripe;
  if (proof.parity_prefix != length - tail || (!proof.version && length) ||
      ((proof.tail_digest == Digest{}) != (tail == 0)))
    return {KYTESTORE_CONFLICT, "UAW parity prefix or unaligned tail digest does not match"};
  if (tail && !protocol::UawRedo::ValidWindow(p.ec, proof.redo_window_start, proof.units[formal].valid_end))
    return {KYTESTORE_CONFLICT, "UAW proof exceeds its redo window bounds"};
  for (size_t i = 0; i < count; ++i) {
    const auto& r = proof.units[i];
    if (!r.unit.unique_id || !SameUnit(p.replicas[i], r.unit, true) || r.group != p.key ||
        r.writer_epoch != p.writer_epoch || r.version > proof.version || (durable && !r.durable))
      return {KYTESTORE_CONFLICT, "UAW evidence belongs to another unit, version or durability level"};
    uint64_t end = proof.parity_prefix / k;
    if (i < k) {
      const uint64_t begin = i * uint64_t(p.packet_bytes);
      if (tail > begin) end += std::min<uint64_t>(tail - begin, p.packet_bytes);
    }
    if (i < formal && (r.valid_end != end || (end && !r.version)))
      return {KYTESTORE_CONFLICT, "formal unit end is inconsistent"};
    // Physical redo ends remain monotonic when a completed stripe retires its logical window.
    if (i >= formal && (r.valid_end > p.redo_capacity_bytes || r.valid_end != proof.units[formal].valid_end ||
                        proof.redo_window_start > r.valid_end || (!tail && proof.redo_window_start != r.valid_end) ||
                        (tail && (r.tail_digest != proof.tail_digest || r.version != proof.version ||
                                  r.valid_end - proof.redo_window_start <
                                      std::min<uint64_t>(tail, p.packet_bytes) + protocol::UawRedo::kBytes))))
      return {KYTESTORE_CONFLICT, "redo units do not protect the same unfinished stripe"};
  }
  return {};
}
Status Service::Progress(GroupRecord& g, const TailProgress& t) {
  auto& p = g.chunk.plan;
  const auto n = t.confirmed_length;
  if (t.key != p.key || n < g.confirmed || n > p.capacity_bytes) return {KYTESTORE_CONFLICT, "invalid continuous end"};
  if (p.replica_type == ReplicaType::EcUaw) {
    if (!t.uaw || !t.receipts.empty() || t.uaw->protected_length != n)
      return {KYTESTORE_CONFLICT, "missing UAW tail evidence"};
    auto s = ValidateUaw(p, *t.uaw, false);
    if (!s.ok()) return s;
    const auto& old = g.chunk.uaw;
    if (old && (t.uaw->version < old->version || (n > g.confirmed && t.uaw->version == old->version) ||
                (n == g.confirmed && (t.uaw->version != old->version || t.uaw->tail_digest != old->tail_digest))))
      return {KYTESTORE_CONFLICT, "conflicting UAW tail version"};
    if (old)
      for (size_t i = 0; i < old->units.size(); ++i) {
        const auto& before = old->units[i];
        const auto& after = t.uaw->units[i];
        if (after.version < before.version || after.valid_end < before.valid_end ||
            (after.version == before.version &&
             (after.valid_end != before.valid_end || after.tail_digest != before.tail_digest)) ||
            t.uaw->redo_window_start < old->redo_window_start)
          return {KYTESTORE_CONFLICT, "physical receipt regressed or changed within one version"};
      }
    g.chunk.uaw = *t.uaw;
    for (size_t i = 0; i < p.replicas.size(); ++i) p.replicas[i].unique_id = t.uaw->units[i].unit.unique_id;
  } else {
    if (p.replica_type == ReplicaType::EcAw && n % p.ec.stripe_size_bytes)
      return {KYTESTORE_CONFLICT, "incomplete aligned stripe"};
    const uint64_t unit_end = BlobValidation::FormalEnd(p, n);
    if (t.uaw || ((n || !t.receipts.empty()) && t.receipts.size() != p.replicas.size()))
      return {KYTESTORE_CONFLICT, "required replica receipts missing"};
    std::vector<bool> seen(p.replicas.size());
    for (const auto& r : t.receipts) {
      const auto& a = r.append;
      const auto& first = t.receipts.front();
      if (r.request_sn != first.request_sn || a.expect_offset != first.append.expect_offset ||
          a.request_length != first.append.request_length)
        return {KYTESTORE_CONFLICT, "replicas confirmed different terminal writes"};
      if (r.slot >= seen.size() || seen[r.slot]) return {KYTESTORE_CONFLICT, "duplicate or unknown receipt slot"};
      seen[r.slot] = true;
      auto& slot = p.replicas[r.slot];
      if (r.writer_epoch != p.writer_epoch || r.placement_revision != p.key.placement_revision || !r.request_sn ||
          !a.server_replied || a.cause_code || !a.unique_id || (slot.unique_id && slot.unique_id != a.unique_id) ||
          a.chunk_id != slot.unit_chunk_id || a.assigned_offset != a.expect_offset || a.expect_offset > unit_end ||
          a.request_length != unit_end - a.expect_offset || (n && !a.request_length) || a.observed_eof != unit_end ||
          (p.replica_type == ReplicaType::EcAw && a.expect_offset % p.packet_bytes) ||
          (n > g.confirmed ? r.request_sn <= g.last_request_sn : r.request_sn < g.last_request_sn) ||
          kytestore::text::CStringView(a.node_id) != slot.target.node_id ||
          kytestore::text::CStringView(a.disk_id) != slot.target.disk_id)
        return {KYTESTORE_CONFLICT, "receipt does not confirm this extent on the planned instance"};
      slot.unique_id = a.unique_id;
    }
    if (!t.receipts.empty()) g.last_request_sn = t.receipts.front().request_sn;
  }
  g.confirmed = n;
  return {};
}
Status Service::SetProgress(Transaction& tx, BlobRecord& b, const WriterProgress& w) {
  if (w.outcome_unknown) return {KYTESTORE_OUTCOME_UNKNOWN, "writer has an unresolved append"};
  if (!b.active && !w.tail) return {};
  if (!b.active || !w.tail) return {KYTESTORE_CONFLICT, "tail plan is missing or stale"};
  auto g = Group(tx, b.active);
  auto s = Progress(g, *w.tail);
  if (s.ok()) Save(tx, g);
  return s;
}
bool Service::CanGrantFirstWriter(Transaction&, const BlobRecord& b) {
  // A never-opened Blob has no predecessor, ownership history or visible map to scan. The new
  // Groups use preallocated identities. OpenWrite locks the Session before attaching the Blob.
  return !b.deleted && !b.epoch && !b.owner && !b.pending && !b.recovering && !b.active && !b.prepared &&
         !b.last_frozen_group && !b.next_index && b.grants.empty() && !b.state.sealed_prefix_end &&
         b.state.map_version == BlobState::kInitialMapVersion;
}
// Grant an epoch only after resolving the previous owner. A private writer can take over an existing
// prefix even when Coordinator has too few targets for the next allocation. Its next Append must obtain a full plan.
Status Service::OpenWrite(const Mutation& m, BlobId id, uint64_t session, Decision<WriteView>& out) {
  if (auto status = ValidateCall(m.call); !status.ok()) return status;
  if (auto status = creation_.Load(store_, m.call); !status.ok()) return status;
  const v2::local::IoDeadline deadline(m.call.timeout_us);
  PlacementInputs inputs;
  PlacementWindow window;
  bool readable_prefix = false, defer_placement = false;
  // Placement and publication run in separate transactions. Start the independent reads in each
  // snapshot and recheck the lease at publication even when placement succeeded.
  const auto load_writer = [&](Transaction& tx, BlobRecord& b) {
    tx.HintWriterInputs(id, session);
    return Load(tx, id, b);
  };
  return Decide(
      m, MutationMethod::OpenWrite, id.low, Arguments().Add(id).Add(session), out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = load_writer(tx, b);
        if (!s.ok()) return s;
        if (!Live(tx, session)) return {KYTESTORE_CONFLICT, "writer session is inactive"};
        if (b.pending) return {KYTESTORE_BUSY, "blob has a pending control decision"};
        if (b.owner) {
          if (!b.recovering && Live(tx, b.owner)) return {KYTESTORE_BUSY, "blob already has a writer"};
          BeginFence(tx, b);
          if (b.owner) {
            change.pending = true;
            return {};
          }
        }
        RetireUnconfirmedBindings(tx, b);
        b.owner = session;
        ++b.epoch;
        tx.Put({Table::OwnerBlob, session, id.low}, id.low);
        WriteView view;
        view.owner = {id, session, b.epoch};
        view.append_offset = b.state.sealed_prefix_end;
        b.private_writer = options_.writer_group_window != 0;
        if (b.private_writer) view.grant.emplace();
        if (view.append_offset < b.state.CapacityEnd() && !defer_placement) {
          if (window.plans.empty()) return {KYTESTORE_BUSY, "placement must be refreshed"};
          auto prior = Predecessor(tx, b);
          if (b.private_writer)
            view.grant = Grant(tx, b, window, prior);
          else
            view.candidate = Allocate(tx, b, window.plans.front(), prior);
        }
        Save(tx, b);
        const auto start = b.state.first_valid_offset;
        s = ReadMap(tx, b, ChunkRange{start, b.state.CapacityEnd() - start}, view.view);
        if (s.ok()) change.value = std::move(view);
        return s;
      },
      [&] {
        auto s = PlaceWindow(m, id, inputs, deadline, window);
        defer_placement = readable_prefix && s.code == KYTESTORE_UNAVAILABLE;
        return defer_placement ? Status{} : s;
      },
      [&](Transaction& tx) -> Status {
        BlobRecord b;
        auto s = load_writer(tx, b);
        if (!s.ok()) return s;
        if (!Live(tx, session) || b.pending || (b.owner && (b.active || !b.grants.empty() || Live(tx, b.owner))) ||
            b.state.sealed_prefix_end == b.state.CapacityEnd())
          return {};
        readable_prefix = options_.writer_group_window && b.state.sealed_prefix_end > b.state.first_valid_offset;
        if (options_.writer_group_window)
          window.size = GroupGrantPolicy::Plan(b.state, b.expected_blob_size_bytes, b.state.sealed_prefix_end,
                                               options_.unit_capacity, options_.writer_group_window);
        return ReadPlacement(tx, b, inputs);
      },
      options_.writer_group_window ? CanGrantFirstWriter : nullptr);
}
Status Service::CheckinChunk(const Call& c, const WriterPosition& p, const TailProgress& t, uint64_t& out) {
  out = 0;
  uint64_t end = 0;
  auto s = Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    BlobRecord b;
    auto status = WriterCheck(tx, p, b);
    if (!status.ok()) return status;
    if (!b.active) return {KYTESTORE_CONFLICT, "no active group"};
    auto g = Group(tx, b.active);
    status = Progress(g, t);
    if (status.ok()) {
      end = g.chunk.plan.blob_start + g.confirmed;
      Save(tx, g);
    }
    return status;
  });
  if (s.ok()) out = end;
  return s;
}
Status Service::PrepareChunkGroup(const Mutation& m, const PrepareChunkGroupRequest& r, PreparedChunkGroup& out) {
  if (auto status = ValidateCall(m.call); !status.ok()) return status;
  if (auto status = creation_.Load(store_, m.call); !status.ok()) return status;
  if (r.private_grant) return ReplaceGrant(m, r, out);
  const auto id = r.position.owner.blob;
  if (r.failed_create_slots && !r.replace_candidate) {
    out = {};
    return {KYTESTORE_INVALID_ARGUMENT, "failed Create slots require a private candidate"};
  }
  const v2::local::IoDeadline deadline(m.call.timeout_us);
  PlacementInputs deferred;
  GroupPlacement placement;
  // A directory refresh can retire this snapshot during selection. Drop the last reference after the
  // transaction releases its locks so destroying a large cluster directory cannot stall catalog writers.
  std::shared_ptr<const PlacementPolicy> snapshot;
  Arguments args;
  args.Add(r.position).Add(r.predecessor).Add(r.replace_candidate).Add(r.failed_create_slots).Add(r.private_grant);
  // A completed transition and its receipt commit together. A replay discards tentative changes.
  // The same transaction validates the authoritative predecessor and registers at most one private successor.
  const Action prepare = [&](Transaction& tx, Change& change) -> Status {
    tx.HintWriterInputs(id, r.position.owner.session_id, r.predecessor, r.replace_candidate);
    BlobRecord b;
    auto s = WriterCheck(tx, r.position, b);
    if (!s.ok()) return s;
    if (b.private_writer) return {KYTESTORE_CONFLICT, "private writer requires its granted placement"};
    if (Predecessor(tx, b) != r.predecessor) return {KYTESTORE_CONFLICT, "predecessor changed"};
    if (b.prepared) {
      const auto& old = tx.Required<GroupRecord>({Table::Group, b.prepared});
      if (!r.replace_candidate) {
        change.value = PreparedChunkGroup{old.chunk.plan, r.predecessor, old.creation_tag};
        return {};
      }
      if (old.chunk.plan.replicas.size() < 64 && (r.failed_create_slots >> old.chunk.plan.replicas.size()))
        return {KYTESTORE_INVALID_ARGUMENT, "failed Create slot outside private placement"};
      if (*r.replace_candidate != old.chunk.plan.key) return {KYTESTORE_CONFLICT, "candidate already changed"};
    } else if (r.replace_candidate) {
      return {KYTESTORE_CONFLICT, "candidate already committed or retired"};
    }
    if (b.state.sealed_prefix_end == b.state.CapacityEnd()) return {KYTESTORE_OUT_OF_RANGE, "blob capacity reached"};
    if (!placement.first_id) {
      PlacementInputs inputs;
      s = ReadPlacement(tx, b, inputs, r.replace_candidate, r.failed_create_slots);
      if (!s.ok()) return s;
      // A healthy group selects from an immutable index. Recovery placement can search for spares and runs outside.
      if (b.active && !b.last_frozen_group && !r.replace_candidate) {
        snapshot = placement_.Cached(inputs.slots);
        if (snapshot) {
          s = inputs.Select(*snapshot, id, m.operation_id, placement.disks);
          if (!s.ok()) return s;
          placement.first_id = ids_.TryNext(IdKind::Chunk, inputs.id_count);
        }
      }
      if (!placement.first_id) {
        deferred = std::move(inputs);
        return {KYTESTORE_CANCELLED, "defer placement until the transaction releases its connection"};
      }
    }
    if (b.prepared) DropCandidate(tx, b);
    change.value = Allocate(tx, b, placement, r.predecessor);
    Save(tx, b);
    return {};
  };
  auto s = Decide(m, MutationMethod::PrepareChunkGroup, id.low, args, out, prepare);
  if (!deferred.slots || s.code != KYTESTORE_CANCELLED) return s;
  snapshot.reset();
  // The local cancellation rolled back the tentative changes. Refill or contact Coordinator with no catalog
  // locks, then replay the same operation and recheck the writer, predecessor and replacement within the original
  // budget.
  s = Place(m, id, deferred, deadline, placement);
  if (!s.ok()) return s;
  auto retry = m;
  retry.call.timeout_us = deadline.Remaining();
  return Decide(retry, MutationMethod::PrepareChunkGroup, id.low, args, out, prepare);
}
// Validate the owner, predecessor and staged slot identities against the prepared group. The transaction
// adopts the old end and publishes the new mapping together so readers cannot observe a gap.
Status Service::CommitChunkGroup(const Mutation& m, const CommitChunkGroupRequest& r, CommittedChunkGroup& out) {
  const auto id = r.writer.position.owner.blob;
  return Decide(m, MutationMethod::CommitChunkGroup, id.low, Arguments().Add(r), out,
                [&](Transaction& tx, Change& change) -> Status {
                  BlobRecord b;
                  auto s = WriterCheck(tx, r.writer.position, b);
                  if (!s.ok()) return s;
                  if (!b.prepared || b.prepared != r.candidate.chunk_id || Predecessor(tx, b) != r.predecessor)
                    return {KYTESTORE_CONFLICT, "candidate or predecessor is stale"};
                  auto g = Group(tx, b.prepared);
                  if (g.chunk.plan.key != r.candidate) return {KYTESTORE_CONFLICT, "candidate placement changed"};
                  s = SetProgress(tx, b, r.writer);
                  if (!s.ok()) return s;
                  uint64_t cut = b.state.sealed_prefix_end, end = cut;
                  Digest digest{};
                  if (b.active) {
                    auto old = Group(tx, b.active);
                    end = old.chunk.plan.blob_start + old.confirmed;
                    cut = end;
                    if (old.chunk.uaw && !r.keep_sealed_tail) {
                      cut = old.chunk.plan.blob_start + old.chunk.uaw->parity_prefix;
                      digest = old.chunk.uaw->tail_digest;
                    }
                  }
                  auto& plan = g.chunk.plan;
                  const auto* proof = std::get_if<UawProgress>(&r.staged);
                  if ((plan.replica_type == ReplicaType::EcUaw) != bool(proof))
                    return {KYTESTORE_CONFLICT, "candidate binding does not match its layout"};
                  if (proof) {
                    if (proof->protected_length != end - cut || proof->tail_digest != digest)
                      return {KYTESTORE_CONFLICT, "staged bytes do not match the adopted suffix"};
                    s = ValidateUaw(plan, *proof, end != cut);
                    if (!s.ok()) return s;
                    for (size_t i = 0; i < plan.replicas.size(); ++i)
                      plan.replicas[i].unique_id = proof->units[i].unit.unique_id;
                    g.chunk.uaw = *proof;
                  } else {
                    const auto& uids = std::get<std::vector<uint64_t>>(r.staged);
                    if (uids.size() != plan.replicas.size() || std::find(uids.begin(), uids.end(), 0) != uids.end())
                      return {KYTESTORE_CONFLICT, "each candidate unit needs its Create UID"};
                    for (size_t i = 0; i < uids.size(); ++i) plan.replicas[i].unique_id = uids[i];
                  }
                  if (b.active) Seal(tx, b, cut - b.state.sealed_prefix_end);
                  g.chunk.plan.blob_start = cut;
                  g.chunk.plan.capacity_bytes = std::min(g.chunk.plan.capacity_bytes, b.state.CapacityEnd() - cut);
                  g.confirmed = end - cut;
                  g.state = GroupState::Active;
                  b.active = b.prepared;
                  b.last_frozen_group = 0;
                  b.prepared = 0;
                  ++b.state.map_version;
                  Save(tx, g);
                  Save(tx, b);
                  change.value = CommittedChunkGroup{g.chunk.plan, cut, end, b.state.map_version};
                  return {};
                });
}
}  // namespace kyte::meta
