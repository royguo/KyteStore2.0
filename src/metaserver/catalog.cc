#include <algorithm>

#include "metaserver/blob_validation.h"
#include "metaserver/replica_health.h"
#include "metaserver/service.h"
#include "protocol/uaw_redo.h"

namespace kyte::meta {
// Only a committed, argument-matched decision can settle an ambiguous Create across MetaServers.
static Status DeliverCreate(const Call& call, uint16_t ns, const OperationState& state, BlobId& out) {
  const auto* done = std::get_if<CompletedOperation>(&state);
  if (!done) return {KYTESTORE_CORRUPTION, "unfinished one-phase CreateBlob receipt"};
  if (done->status.ok()) {
    const auto* id = std::get_if<BlobId>(&done->value);
    if (!id || id->high != call.cluster_id || !BlobValidation::InNamespace(*id, ns))
      return {KYTESTORE_CORRUPTION, "invalid Blob ID in CreateBlob receipt"};
    out = *id;
  }
  if (call.reply_hint) call.reply_hint->execution = control::Execution::OperationDecided;
  return done->status;
}
Status Service::ResolveCreate(const Mutation& m, const kytestore::BlobCreateOptions& options, BlobId& out) try {
  out = {};
  OperationState state;
  auto status =
      QueryOperation(m.call, {m.operation_id, MutationMethod::CreateBlob, {}, Arguments().Add(options).Hash()}, state);
  if (!status.ok()) return status;
  if (std::holds_alternative<OperationNotRecorded>(state))
    return {KYTESTORE_NOT_FOUND, "no committed CreateBlob receipt"};
  return DeliverCreate(m.call, kytestore::ResolveNamespaceId(options.namespace_id), state, out);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, {}};
}
// A committed receipt remains replayable even if this process has exhausted its cache.
Status Service::CreateBlob(const Mutation& m, const kytestore::BlobCreateOptions& o, BlobId& out) try {
  out = {};
  if (auto invalid = ValidateCall(m.call); !invalid.ok()) return invalid;
  if (!m.operation_id.high && !m.operation_id.low) return {KYTESTORE_INVALID_ARGUMENT, "missing operation ID"};
  const v2::local::IoDeadline deadline(m.call.timeout_us);
  const auto ec = BlobValidation::Layout(o.replica_type, o.ec);
  Status validation;
  if (auto code = BlobValidation::ValidateCreate(o, options_.enable_uaw))
    validation = {code, "invalid or unavailable blob creation policy"};
  else if (BlobValidation::IsEc(o.replica_type) &&
           (ec.stripe_size_bytes / ec.data_units > options_.unit_capacity ||
            (o.replica_type == ReplicaType::EcUaw &&
             ec.stripe_size_bytes / ec.data_units + protocol::UawRedo::kBytes > options_.redo_capacity)))
    validation = {KYTESTORE_INVALID_ARGUMENT, "stripe exceeds unit or redo capacity"};

  auto call = m.call;
  const auto ns = kytestore::ResolveNamespaceId(o.namespace_id);
  if (validation.ok()) {
    auto status = RequireNamespace(call, ns);
    if (status.code == KYTESTORE_NAMESPACE_NOT_FOUND)
      validation = std::move(status);
    else if (!status.ok())
      return status;
  }
  constexpr auto method = MutationMethod::CreateBlob;
  const auto digest = Arguments().Add(o).Hash();
  uint64_t id = 0;
  if (validation.ok() && !(id = ids_.TryNext(IdKind::Blob))) {
    // Give a cold allocator time to fill its local range. Only a stalled or exhausted allocator warrants
    // looking up the receipt, so an already committed replay can still finish when new IDs are unavailable.
    constexpr uint64_t kRefillProbeUs = 10'000;
    auto allocation =
        ids_.WaitNext(IdKind::Blob, 1, deadline.Capped(std::min(kRefillProbeUs, deadline.Remaining() / 2)), id);
    if (!allocation.ok()) {
      OperationState known;
      auto lookup = call;
      lookup.timeout_us = deadline.Remaining();
      lookup.reply_hint = nullptr;
      auto resolved = QueryOperation(lookup, {m.operation_id, method, {}, digest}, known);
      if (resolved.ok() && !std::holds_alternative<OperationNotRecorded>(known))
        return DeliverCreate(m.call, ns, known, out);
      if (resolved.code == KYTESTORE_CONFLICT || resolved.code == KYTESTORE_CORRUPTION) return resolved;
      if (allocation.code != KYTESTORE_DEADLINE_EXCEEDED) return allocation;
      allocation = ids_.WaitNext(IdKind::Blob, 1, deadline, id);
      if (!allocation.ok()) return allocation;
    }
  }
  BlobCreateRows rows;
  rows.operation = {StoreKey::Operation(0, m.operation_id),
                    OperationRecord{method, digest, CompletedOperation{validation, {}}}};
  auto& receipt = std::get<OperationRecord>(rows.operation.second);
  if (validation.ok()) {
    if (!id || id > kytestore::kMaxBlobSequence) return {KYTESTORE_CORRUPTION, "invalid allocated Blob sequence"};
    id |= uint64_t{ns} << KYTESTORE_BLOB_SEQUENCE_BITS;
    const BlobId candidate{cluster_id_, id};
    std::get<CompletedOperation>(receipt.state).value = candidate;
    BlobRecord blob;
    blob.state.blob = candidate;
    blob.state.capacity_bytes = o.capacity_bytes;
    blob.expected_blob_size_bytes = std::min(o.expected_blob_size_bytes, o.capacity_bytes);
    blob.state.replica_type = o.replica_type;
    blob.state.replica_count = BlobValidation::ResolveReplicaCount(o.replica_type, o.replica_count);
    blob.state.ec = ec;
    blob.state.map_version = BlobState::kInitialMapVersion;
    blob.state.link_count = 1;
    rows.name = {StoreKey{Table::Name, ns, 0, std::string(o.blob_name)}, id};
    rows.blob = {StoreKey{Table::Blob, id}, std::move(blob)};
    rows.alias = {StoreKey{Table::Alias, id, 0, rows.name.first.name}, id};
    call.timeout_us = deadline.Remaining();
    if (auto published = store_.TryCreateBlob(call, rows)) {
      if (published->ok()) return DeliverCreate(m.call, ns, receipt.state, out);
      return StoreResult(call, std::move(*published));
    }
  }
  // A confirmed collision has committed nothing. Resolve it with the original candidate and time budget.
  call.timeout_us = deadline.Remaining();
  const auto& operation = rows.operation.first;
  auto s = Transact(call, Access::Write, [&](Transaction& tx) -> Status {
    // Claim the operation before the name. The tentative success is invisible until the name, Blob and alias
    // commit with it. An occupied name changes only our own receipt to a durable rejection.
    if (!tx.InsertIfAbsent(operation, receipt)) {
      const auto& old = tx.Required<OperationRecord>(operation);
      if (auto check = old.CheckReplay(method, digest); !check.ok()) return check;
      receipt.state = old.state;
      return {};
    }
    if (!validation.ok()) return {};
    if (!tx.InsertIfAbsent(rows.name.first, rows.name.second)) {
      receipt.state = CompletedOperation{{KYTESTORE_ALREADY_EXISTS, "blob name is occupied"}, {}};
      tx.Put(operation, receipt);
      return {};
    }
    StorePage fresh;
    fresh.reserve(2);
    fresh.push_back(std::move(rows.blob));
    fresh.push_back(std::move(rows.alias));
    tx.InsertNew(std::move(fresh));
    return {};
  });
  return s.ok() ? DeliverCreate(m.call, ns, receipt.state, out) : s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, {}};
}
Status Service::LookupBlobId(const Call& c, std::string_view name, BlobId& out, uint16_t namespace_id) try {
  out = {};
  if (!BlobValidation::ValidName({name.data(), name.size()})) return {KYTESTORE_INVALID_ARGUMENT, "invalid name"};
  if (auto s = ValidateCall(c); !s.ok()) return s;
  const auto ns = kytestore::ResolveNamespaceId(namespace_id);
  auto call = c;
  if (auto status = RequireNamespace(call, ns); !status.ok()) return status;
  std::optional<StoreRow> row;
  auto s = store_.ReadOne(call, {Table::Name, ns, 0, std::string(name)}, row);
  if (!s.ok()) return StoreResult(c, std::move(s));
  if (!row) return {KYTESTORE_NOT_FOUND, "unknown blob name"};
  const auto* id = std::get_if<uint64_t>(&*row);
  if (!id || !BlobValidation::InNamespace({cluster_id_, *id}, ns))
    return {KYTESTORE_CORRUPTION, "invalid name binding"};
  out = {cluster_id_, *id};
  return {};
} catch (const StoreFailure& error) {
  return StoreResult(c, error.status);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, "metadata name lookup allocation failed"};
}
Status Service::HardLinkBlob(const Mutation& m, BlobId id, std::string_view name) {
  std::monostate unused;
  return Decide(m, MutationMethod::HardLinkBlob, id.low, Arguments().Add(id).Add(name), unused,
                [&](Transaction& tx, Change&) -> Status {
                  BlobRecord b;
                  auto s = Load(tx, id, b);
                  if (!s.ok()) return s;
                  if (!BlobValidation::ValidName({name.data(), name.size()}))
                    return {KYTESTORE_INVALID_ARGUMENT, "invalid link name"};
                  StoreKey key{Table::Name, kytestore_blob_namespace_id(id), 0, std::string(name)};
                  if (tx.Find(key)) return {KYTESTORE_ALREADY_EXISTS, "link name is occupied"};
                  if (b.state.link_count == UINT32_MAX) return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "too many names"};
                  tx.Put(key, id.low);
                  tx.Put({Table::Alias, id.low, 0, key.name}, id.low);
                  ++b.state.link_count;
                  Save(tx, b);
                  return {};
                });
}
Status Service::RenameBlob(const Mutation& m, BlobId id, std::string_view old_name, std::string_view new_name,
                           RenameMode mode, Decision<std::monostate>& out) {
  return Decide(
      m, MutationMethod::RenameBlob, id.low, Arguments::Rename(id, old_name, new_name, mode), out,
      [&](Transaction& tx, Change& change) -> Status {
        if (!BlobValidation::ValidRenameMode(mode) || !BlobValidation::ValidName({old_name.data(), old_name.size()}) ||
            !BlobValidation::ValidName({new_name.data(), new_name.size()}))
          return {KYTESTORE_INVALID_ARGUMENT, "invalid rename name or mode"};
        BlobRecord source;
        auto s = Load(tx, id, source);
        if (!s.ok()) return s;
        const auto ns = kytestore_blob_namespace_id(id);
        const StoreKey old{Table::Name, ns, 0, std::string(old_name)}, next{Table::Name, ns, 0, std::string(new_name)};
        const auto* bound = tx.Get<uint64_t>(old);
        if (!bound || *bound != id.low) return {KYTESTORE_CONFLICT, "original name no longer belongs to blob"};
        if (old == next) return {};
        if (const auto* target = tx.Get<uint64_t>(next)) {
          if (mode == RenameMode::NoReplace) return {KYTESTORE_ALREADY_EXISTS, "destination name is occupied"};
          if (*target == id.low) return {};  // Both hard links already name the intended object.
          auto victim = tx.Required<BlobRecord>({Table::Blob, *target});
          if (victim.deleted || !victim.state.link_count)
            throw StoreFailure{{KYTESTORE_CORRUPTION, "destination references a retired Blob"}};
          if (victim.pending) return {KYTESTORE_BUSY, "destination Blob has a pending decision"};
          // The source owns the replay key. The displaced Blob owns its fence and reclamation.
          RemoveBinding(tx, victim, next, StoreKey::Operation(id.low, m.operation_id), change);
        }
        // Both directions move at one commit. A reader can observe either binding at the destination.
        tx.Erase(old, {id.low});
        tx.Erase({Table::Alias, id.low, 0, old.name}, {id.low});
        tx.Put(next, id.low);
        tx.Put({Table::Alias, id.low, 0, next.name}, id.low);
        return {};
      });
}
Status Service::ListBlobs(const Call& c, std::string_view prefix, std::string_view after, uint32_t limit,
                          kytestore::BlobListPage& out, uint16_t namespace_id) {
  out = {};
  if (!BlobValidation::ValidListing(prefix, after, limit))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid listing cursor"};
  // Names occupy one contiguous primary-key range. The inclusive upper bound may fetch one boundary row.
  const auto ns = kytestore::ResolveNamespaceId(namespace_id);
  auto call = c;
  if (auto status = RequireNamespace(call, ns); !status.ok()) return status;
  StoreKey last{Table::Name, ns, 1};
  const auto i = prefix.find_last_not_of(static_cast<char>(0xff));
  if (i != prefix.npos) {
    last.index = 0;
    last.name = prefix.substr(0, i + 1);
    last.name.back() = static_cast<char>(static_cast<unsigned char>(last.name.back()) + 1);
  }
  StoreKey first{Table::Name, ns, 0, std::string(after.empty() ? prefix : after)};
  kytestore::BlobListPage result;
  auto s = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    for (auto& [key, row] : tx.Range(first, last, limit + 1 + size_t(!after.empty()))) {
      if (!key.name.starts_with(prefix)) break;
      if (key.name == after) continue;
      if (result.entries.size() == limit) {
        result.has_more = true;
        break;
      }
      auto id = std::get<uint64_t>(row);
      if (!BlobValidation::InNamespace({cluster_id_, id}, ns))
        return {KYTESTORE_CORRUPTION, "invalid Blob name binding"};
      result.entries.push_back({std::move(key.name), {cluster_id_, id}});
    }
    return {};
  });
  if (s.ok()) out = std::move(result);
  return s;
}
Status Service::ListBlobNames(const Call& c, BlobId id, std::string_view after, uint32_t limit,
                              kytestore::BlobNamePage& out) {
  out = {};
  if (!limit || limit > KYTESTORE_BLOB_NAME_PAGE_MAX ||
      (!after.empty() && !BlobValidation::ValidName({after.data(), after.size()})))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid name page"};
  kytestore::BlobNamePage page;
  auto s = Transact(c, Access::Read, [&](Transaction& tx) -> Status {
    BlobRecord b;
    auto status = Load(tx, id, b);
    if (!status.ok()) return status;
    StoreKey first{Table::Alias, id.low, 0, std::string(after)};
    // The inclusive storage key must also fit a maximum-length cursor. A rename
    // between pages can remove the cursor row, so skip it only if it exists.
    const size_t scan_limit = limit + 1 + size_t(!after.empty());
    for (const auto& [k, row] : tx.Range(first, {Table::Alias, id.low, 1}, scan_limit)) {
      if (k.name == after) continue;
      if (page.names.size() == limit) {
        page.has_more = true;
        break;
      }
      page.names.push_back(k.name);
    }
    return {};
  });
  if (s.ok()) out = std::move(page);
  return s;
}
Status Service::Remove(const Mutation& m, BlobId id, std::optional<std::string_view> name,
                       Decision<std::monostate>& out) {
  const auto args = Arguments::Removal(id, name);
  const auto method = name ? MutationMethod::UnlinkBlob : MutationMethod::DeleteBlob;
  return Decide(m, method, id.low, args, out, [&](Transaction& tx, Change& change) -> Status {
    const auto operation = StoreKey::Operation(id.low, m.operation_id);
    if (const auto* existing = tx.Get<BlobRecord>({Table::Blob, id.low}); existing && existing->pending == operation) {
      change.pending = true;
      return {};
    }
    BlobRecord b;
    auto s = Load(tx, id, b);
    if (!s.ok()) return s;
    if (b.pending) return {KYTESTORE_BUSY, "another blob decision is pending"};
    std::string bound_name;
    if (name) {
      if (!BlobValidation::ValidName({name->data(), name->size()})) return {KYTESTORE_INVALID_ARGUMENT, "invalid name"};
      bound_name = *name;
    } else {
      if (b.state.link_count != 1) return {KYTESTORE_CONFLICT, "delete requires exactly one name"};
      auto aliases = tx.Range({Table::Alias, id.low}, {Table::Alias, id.low, 1}, 2);
      if (aliases.size() != 1)
        throw StoreFailure{
            {KYTESTORE_CORRUPTION, "Blob link count and alias rows disagree"}, int(Table::Alias), id.low};
      bound_name = std::move(aliases.front().first.name);
    }
    const StoreKey key{Table::Name, kytestore_blob_namespace_id(id), 0, bound_name};
    auto* binding = tx.Get<uint64_t>(key);
    if (!binding || *binding != id.low) return {KYTESTORE_CONFLICT, "name no longer belongs to blob"};
    RemoveBinding(tx, b, key, operation, change);
    return {};
  });
}
// Removing a final binding makes the ID unavailable immediately. The durable pending key lets the
// fence worker complete the caller's receipt after a restart, including a cross-Blob replacement.
void Service::RemoveBinding(Transaction& tx, BlobRecord& b, const StoreKey& key, const StoreKey& operation,
                            Change& change) {
  const auto id = b.state.blob;
  tx.Erase(key, {id.low});
  tx.Erase({Table::Alias, id.low, 0, key.name}, {id.low});
  if (!--b.state.link_count) {
    b.deleted = true;
    tx.LogicalRemoval(id.low);
    MetadataGc::Schedule(tx, Table::Blob, id.low);
    ++b.state.map_version;
    if (b.active || !b.grants.empty()) {
      b.pending = operation;
      BeginFence(tx, b);
      change.pending = true;
      change.fence_blob = id.low;
    } else {
      DropCandidate(tx, b);
      tx.Put({Table::Reclaim, id.low}, UINT64_MAX);
      ReleaseWriter(tx, b);
    }
  }
  Save(tx, b);
}
Status Service::UnlinkBlob(const Mutation& m, BlobId id, std::string_view name, Decision<std::monostate>& out) {
  return Remove(m, id, name, out);
}
Status Service::DeleteBlob(const Mutation& m, BlobId id, Decision<std::monostate>& out) {
  return Remove(m, id, std::nullopt, out);
}
Status Service::ReadMap(Transaction& tx, const BlobRecord& b, const ChunkRange& r, ReadView& v) const {
  v = {};
  v.state = b.state;
  const auto id = b.state.blob.low;
  if (b.active) {
    auto g = Group(tx, b.active);
    v.state.open_tail = OpenTail{g.chunk.plan, g.confirmed, g.chunk.uaw, ReplicaHealthPolicy::ReadableSlots(g)};
  }
  if (r.min_map_version > b.state.map_version ||
      (r.cursor && (r.cursor->blob.high != b.state.blob.high || r.cursor->blob.low != id ||
                    r.cursor->map_version != b.state.map_version)))
    return {KYTESTORE_CONFLICT, "stale mapping cursor"};
  if (r.length > UINT64_MAX - r.offset) return {KYTESTORE_OFFSET_OVERFLOW, "range overflow"};
  uint64_t start = r.cursor ? r.cursor->next_offset : r.offset;
  const uint64_t end = r.offset + r.length;
  if (start < b.state.first_valid_offset || start > b.state.CapacityEnd() ||
      (!b.active && start > b.state.sealed_prefix_end))
    return {KYTESTORE_OUT_OF_RANGE, "offset outside readable range"};
  if (start < r.offset || start > end) return {KYTESTORE_INVALID_ARGUMENT, "cursor outside requested range"};
  if (start == end || start >= b.state.sealed_prefix_end) return {};
  // Only a nonzero offset can fall inside an earlier Group. At zero the first forward row
  // must cover the beginning of the Blob, even when later mappings are present.
  StoreKey first{Table::Mapping, id};
  if (start != 0) {
    auto previous = tx.Range(first, {Table::Mapping, id, start}, 1, true);
    if (previous.empty()) return {KYTESTORE_CORRUPTION, "missing mapping"};
    first = previous.front().first;
  }
  const auto rows = tx.Range(first, {Table::Mapping, id, end - 1}, options_.page_size + 1);
  if (rows.empty() || (start == 0 && rows.front().first.index != 0)) return {KYTESTORE_CORRUPTION, "missing mapping"};
  const auto count = std::min<size_t>(rows.size(), options_.page_size);
  std::vector<uint64_t> ids;
  ids.reserve(count);
  for (size_t i = 0; i < count; ++i) ids.push_back(std::get<uint64_t>(rows[i].second));
  auto groups = tx.ReadGroups(ids);
  if (groups.size() != count) return {KYTESTORE_CORRUPTION, "missing sealed groups"};
  for (size_t i = 0; i < count; ++i) {
    const auto offset = rows[i].first.index;
    auto& g = groups[i];
    if (g.state != GroupState::Sealed || g.chunk.plan.key.chunk_id != ids[i] ||
        (g.blob.high != b.state.blob.high || g.blob.low != b.state.blob.low) || g.chunk.plan.blob_start != offset ||
        start < offset || start - offset >= g.chunk.mapped_length || (i && start != offset) ||
        offset > b.state.sealed_prefix_end || g.chunk.mapped_length > b.state.sealed_prefix_end - offset)
      return {KYTESTORE_CORRUPTION, "inconsistent sealed mapping"};
    start = offset + g.chunk.mapped_length;
    g.chunk.eligible_slots = ReplicaHealthPolicy::ReadableSlots(g);
    v.chunks.push_back(std::move(g.chunk));
  }
  if (count < rows.size()) {
    if (start != rows[count].first.index) return {KYTESTORE_CORRUPTION, "gap at mapping cursor"};
    v.next = MapCursor{b.state.blob, b.state.map_version, start};
  }
  if (!v.next && start < std::min(end, b.state.sealed_prefix_end))
    return {KYTESTORE_CORRUPTION, "missing sealed suffix"};
  return {};
}
Status Service::GetChunks(const Call& c, BlobId id, const ChunkRange& r, ReadView& out) {
  out = {};
  ReadView result;
  auto s = Transact(c, Access::ReadMap, [&](Transaction& tx) {
    BlobRecord b;
    auto status = Load(tx, id, b);
    return status.ok() ? ReadMap(tx, b, r, result) : status;
  });
  if (s.ok() || s.code == KYTESTORE_OUT_OF_RANGE) out = std::move(result);
  return s;
}
Status Service::StatBlob(const Call& c, BlobId id, BlobState& out) {
  out = {};
  const v2::local::IoDeadline deadline(c.timeout_us);
  BlobRecord blob;
  const auto hint = active_groups_.Lookup(id);
  if (!hint && store_.PreferPointReads()) {
    if (auto point = TryReadBlob(c, id, blob)) {
      if (!point->ok()) return *point;
      if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "StatBlob point read expired"};
      out = std::move(blob.state);
      return {};
    }
  }
  auto call = c;
  call.timeout_us = deadline.Remaining();
  auto s = Transact(call, Access::Read, [&](Transaction& tx) -> Status {
    if (hint) tx.HintReadGroup(hint);
    if (auto status = Load(tx, id, blob); !status.ok()) return status;
    if (blob.active) {
      auto g = Group(tx, blob.active);
      blob.state.open_tail = OpenTail{g.chunk.plan, g.confirmed, g.chunk.uaw, ReplicaHealthPolicy::ReadableSlots(g)};
    }
    return {};
  });
  if (s.ok()) {
    if (hint || blob.active) active_groups_.Remember(id, blob.active);
    out = std::move(blob.state);
  }
  return s;
}
}  // namespace kyte::meta
