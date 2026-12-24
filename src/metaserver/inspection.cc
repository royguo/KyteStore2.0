#include "common/dashboard.h"
#include "metaserver/blob_usage.h"
#include "metaserver/gc/ranges.h"
#include "metaserver/replica_health.h"
#include "metaserver/service.h"
#include "protocol/blob_inspection.h"
#include "protocol/chunk_format.h"

namespace kyte::meta {
using protocol::BlobInspection;

// Everything here belongs to one read-only catalog snapshot. Keep formatting, topology
// enrichment and HTTP outside the transaction. Never open a handle or probe a physical unit.
struct InspectionPage {
  BlobRecord blob;                       // Includes a deleted record until the collector retires it.
  kytestore::BlobNamespace scope;        // Business namespace, independent of physical cluster identity.
  kytestore::NamespaceUsage usage;       // Same logical and layout estimate used by the SDK.
  std::optional<SessionRecord> session;  // Current owner session, if still present.
  std::vector<std::string> names;        // First bounded page of live aliases in catalog order.
  std::vector<GroupRecord> groups;       // Sealed mappings and any visible active tail on this page.
  std::vector<TaskRecord> tickets;       // Sample of lifecycle tickets, including completed receipts.
  std::vector<uint64_t> retired;         // Retirement anchors in the same bounded member sample.
  uint64_t now = 0;                      // Metastore clock in microseconds, used for lease comparison.
  uint64_t eof = 0;                      // Readable end including the confirmed part of the active tail.
  uint64_t next = 0;                     // Next absolute mapping offset, zero when the page reaches EOF.
  uint64_t reclaim_end = 0;              // Exclusive released prefix. UINT64_MAX denotes final removal.
  uint64_t removal_lease = 0;            // Fence deadline on the metastore clock, zero when absent.
  bool detached = false;                 // At least one unlinked suffix Group remains queued.
  std::string next_work;                 // First record to request on the next membership page.

  std::string Stamp() const { return std::to_string(blob.state.map_version) + "." + std::to_string(eof); }
  Status Read(Transaction&, const BlobInspection&);
  Status Mappings(Transaction&, const BlobInspection&);
  std::string Json() const;
};

static Status BadCatalog() { return {KYTESTORE_CORRUPTION, "inconsistent Blob inspection records"}; }

Status InspectionPage::Mappings(Transaction& tx, const BlobInspection& q) {
  const auto& state = blob.state;
  const auto id = state.blob.low;
  eof = state.sealed_prefix_end;
  if (!state.map_version || state.first_valid_offset > eof || eof > state.CapacityEnd()) return BadCatalog();
  const auto valid = [&](const GroupRecord& g, uint64_t group, GroupState phase) {
    const auto& p = g.chunk.plan;
    return g.blob.high == q.cluster && g.blob.low == id && g.state == phase && p.key.chunk_id == group &&
           ((phase == GroupState::Sealed && g.chunk.Hole()) || BlobValidation::ValidatePlan(p, state).ok()) &&
           g.observations.size() <= p.replicas.size() &&
           (!g.chunk.uaw || g.chunk.uaw->units.size() == p.replicas.size());
  };
  // A check-in can extend EOF without changing map_version. Include both in the
  // continuation token. A fresh lookup is always bound to an ID before paging.
  const GroupRecord* tail = nullptr;
  if (!blob.deleted && blob.active) {
    tail = tx.Get<GroupRecord>({Table::Group, blob.active});
    if (!tail || !valid(*tail, blob.active, GroupState::Active) || tail->chunk.plan.blob_start != eof ||
        tail->confirmed > tail->chunk.plan.capacity_bytes || tail->confirmed > state.CapacityEnd() - eof)
      return BadCatalog();
    eof += tail->confirmed;
  }
  if (!q.stamp.empty() && q.stamp != Stamp()) return {KYTESTORE_CONFLICT, "Blob changed during inspection"};
  if (q.slot) {
    // Use only the current binding from this catalog snapshot. A retained Mapping
    // below the truncation boundary is never a valid observation target.
    const Status moved{KYTESTORE_CONFLICT, "refresh the selected Group"};
    if (blob.deleted || q.offset < state.first_valid_offset || q.offset >= eof) return moved;
    if (q.offset < state.sealed_prefix_end) {
      auto* mapped = tx.Get<uint64_t>({Table::Mapping, id, q.offset});
      if (!mapped || *mapped != q.group) return moved;
      auto* g = tx.Get<GroupRecord>({Table::Group, q.group});
      if (!g || !valid(*g, q.group, GroupState::Sealed) || g->chunk.plan.blob_start != q.offset) return BadCatalog();
      groups.push_back(*g);
    } else {
      if (!tail || blob.active != q.group || q.offset != state.sealed_prefix_end) return moved;
      groups.push_back(*tail);
    }
    const auto& g = groups.front();
    const auto& slots = g.chunk.plan.replicas;
    if (q.binding != g.binding_revision || *q.slot >= slots.size() || !slots[*q.slot].unique_id) return moved;
    return {};
  }
  if (blob.deleted) return {};
  if (!BlobUsage::Estimate(state.first_valid_offset, eof, state.replica_type, state.replica_count, state.ec, usage))
    return BadCatalog();
  const auto offset = std::max(q.offset, state.first_valid_offset);
  if (offset >= eof) return {};
  uint64_t cursor = state.sealed_prefix_end;
  if (offset < cursor) {
    // Seek the one mapping covering the requested byte. A deep jump never walks earlier pages.
    StoreKey first{Table::Mapping, id, state.first_valid_offset};
    if (offset != first.index) {
      auto preceding = tx.Keys(first, {Table::Mapping, id, offset}, 1, true);
      if (preceding.empty()) return BadCatalog();
      first = preceding.front();
    }
    cursor = first.index;
    auto rows = tx.Range(first, {Table::Mapping, id, state.sealed_prefix_end - 1}, BlobInspection::kGroups);
    std::vector<uint64_t> ids;
    for (const auto& row : rows) ids.push_back(std::get<uint64_t>(row.second));
    groups = tx.ReadGroups(ids);
    if (groups.size() != ids.size() || groups.empty()) return BadCatalog();
    for (size_t i = 0; i < groups.size(); ++i) {
      const auto& g = groups[i];
      const auto& c = g.chunk;
      if (!valid(g, ids[i], GroupState::Sealed) || rows[i].first.index != cursor || c.plan.blob_start != cursor ||
          !c.mapped_length || c.mapped_length > c.plan.capacity_bytes ||
          c.mapped_length > state.sealed_prefix_end - cursor || c.mapped_length > c.seal_length)
        return BadCatalog();
      cursor += c.mapped_length;
      if (cursor <= offset) return BadCatalog();
    }
    if (groups.size() < BlobInspection::kGroups && cursor != state.sealed_prefix_end) return BadCatalog();
  }
  if (tail && tail->confirmed && groups.size() < BlobInspection::kGroups) {
    groups.push_back(*tail);
    cursor = eof;
  }
  if (cursor < eof) next = cursor;
  return {};
}

Status InspectionPage::Read(Transaction& tx, const BlobInspection& q) {
  now = tx.NowMicros();
  uint64_t id = 0, high;
  if (q.namespace_id) {
    auto* found = tx.Get<uint64_t>({Table::Name, q.namespace_id, 0, q.key});
    if (!found) return {KYTESTORE_NOT_FOUND};
    id = *found;
    if (!BlobValidation::InNamespace({q.cluster, id}, q.namespace_id)) return BadCatalog();
  } else if (!kytestore::SystemUtil::ParseStorageId(q.key, high, id) || high != q.cluster) {
    return {KYTESTORE_INVALID_ARGUMENT};
  }
  auto* record = tx.Get<BlobRecord>({Table::Blob, id});
  if (!record) return q.namespace_id ? BadCatalog() : Status{KYTESTORE_NOT_FOUND};
  blob = *record;
  const auto& state = blob.state;
  if (state.blob.high != q.cluster || state.blob.low != id || blob.deleted != !state.link_count ||
      (q.namespace_id && blob.deleted))
    return BadCatalog();
  const auto ns = kytestore_blob_namespace_id(state.blob);
  if (ns == KYTESTORE_DEFAULT_NAMESPACE_ID)
    scope = {ns, "default", {}, false};
  else
    scope = tx.Required<kytestore::BlobNamespace>({Table::Namespace, ns});
  if (scope.id != ns) return BadCatalog();
  auto status = Mappings(tx, q);
  if (!status.ok() || q.slot) return status;
  if (blob.owner)
    if (auto* value = tx.Get<SessionRecord>({Table::Session, blob.owner})) session = *value;
  for (auto& k : tx.Keys({Table::Alias, id}, {Table::Alias, id, 1}, BlobInspection::kAliases + 1))
    names.push_back(std::move(k.name));
  if (names.size() != std::min<size_t>(state.link_count, BlobInspection::kAliases + 1)) return BadCatalog();
  if (names.size() > BlobInspection::kAliases) names.pop_back();
  if (auto* n = tx.Get<uint64_t>({Table::Reclaim, id})) reclaim_end = *n;
  if (auto* n = tx.Get<uint64_t>({Table::RemovalLease, id})) removal_lease = *n;
  detached = !tx.Keys({Table::Detached, id}, {Table::Detached, id, UINT64_MAX}, 1).empty();

  // Read the Blob's ordered membership index, never the global work or due queues.
  // Seek the first unseen key, including a possible anchor with task ID zero.
  // GC can erase the key between pages. An inclusive lower bound still reaches
  // its successor, with no dependence on row counts or a long-lived cursor.
  const auto first = MetadataGc::MemberKey(id, q.work_group, q.work_task);
  auto work = tx.Range(first, MetadataGc::MemberKey(id, UINT64_MAX, UINT64_MAX), BlobInspection::kWork + 1);
  if (work.size() > BlobInspection::kWork) {
    const auto& [key, value] = work.back();
    const auto task = std::get<uint64_t>(value);
    if (!key.index || key != MetadataGc::MemberKey(id, key.index, task)) return BadCatalog();
    next_work = std::to_string(key.index) + "." + std::to_string(task);
    work.pop_back();
  }
  for (const auto& [member, row] : work) {
    const auto task = std::get<uint64_t>(row);
    if (member != MetadataGc::MemberKey(id, member.index, task)) return BadCatalog();
    if (!task) {
      retired.push_back(member.index);
      continue;
    }
    const auto& t = tx.Required<TaskRecord>({Table::Work, task});
    if (t.work.ticket.task_id != task || t.work.blob.low != id || t.work.blob.high != q.cluster ||
        t.work.target.chunk.chunk_id != member.index)
      return BadCatalog();
    tickets.push_back(t);
  }
  return {};
}

// Keep IDs and byte positions lossless in JavaScript. Only bounded counts are JSON numbers.
class InspectionJson {
 public:
  static std::string Quote(std::string_view value) { return dashboard::ProcessDashboard::Quote(value); }
  void Object(std::string_view key, const std::string& value) { Field(key, value); }
  void Text(std::string_view key, std::string_view value) { Field(key, Quote(value)); }
  void Number(std::string_view key, uint32_t value) { Field(key, std::to_string(value)); }
  void Decimal(std::string_view key, uint64_t value) { Text(key, std::to_string(value)); }
  void Flag(std::string_view key, bool value) { Field(key, value ? "true" : "false"); }
  template <class Range, class Encode>
  void Array(std::string_view key, const Range& values, Encode encode) {
    std::string array = "[";
    for (const auto& value : values) {
      if (array.size() > 1) array += ',';
      array += encode(value);
    }
    array += ']';
    Field(key, array);
  }
  std::string Finish() { return std::move(body_) + "}"; }

 private:
  void Field(std::string_view key, std::string_view value) {
    if (body_.size() > 1) body_ += ',';
    body_ += Quote(key);
    body_ += ':';
    body_ += value;
  }
  std::string body_ = "{";  // One management object under construction.
};

// Only the explicit single-slot action reaches this function, after the read
// transaction has ended. CheckChunkWork issues GetInfo. No durable ticket,
// health report, repair, or data read is produced by the console.
static std::string ObserveUnit(const BlobInspection& q, const InspectionPage& page, ChunkControlClient& client) {
  const auto& g = page.groups.front();
  const auto& plan = g.chunk.plan;
  const auto& unit = plan.replicas.at(*q.slot);
  ReplicaWork check{{}, g.blob, {plan.key, unit}, CheckChunkWork{plan.writer_epoch, false}};
  WorkEvidence evidence;
  const auto begin = kytestore::SystemUtil::MonotonicMicros();
  auto status = client.ApplyWork({q.cluster, 450'000}, check, evidence);
  const auto* observation = std::get_if<ChunkProbe>(&evidence);
  InspectionJson result;
  result.Text("id", q.key);
  result.Decimal("cluster", q.cluster);
  result.Number("namespace_id", page.scope.id);
  result.Text("stamp", page.Stamp());
  InspectionJson probe;
  probe.Decimal("group", q.group);
  probe.Decimal("binding", q.binding);
  probe.Number("slot", unit.slot);
  probe.Decimal("chunk", unit.unit_chunk_id);
  probe.Decimal("uid", unit.unique_id);
  probe.Decimal("elapsed_us", kytestore::SystemUtil::MonotonicMicros() - begin);
  if (!status.ok()) {
    probe.Text("result", "unconfirmed");
    probe.Text("reason", kytestore_status_label(status.code));
  } else if (!observation || !observation->observation) {
    // An absent unit, unreachable disk or expired route can all produce an empty observation.
    probe.Text("result", "unconfirmed");
    probe.Text("reason", "no_observation");
  } else {
    const auto& seen = *observation->observation;
    const auto& info = seen.info;
    if (seen.slot != unit.slot || seen.placement_revision != plan.key.placement_revision ||
        info.id != unit.unit_chunk_id || info.unique_id != unit.unique_id) {
      probe.Text("result", "changed");
    } else {
      using kytestore::ChunkPhase;
      using kytestore::ReplicaHealth;
      probe.Text("result", "matched");
      const auto& d = info.disposition;
      probe.Text("phase", d.phase == ChunkPhase::Sealed     ? "sealed"
                          : d.phase == ChunkPhase::Unsealed ? "unsealed"
                          : d.phase == ChunkPhase::Frozen   ? "frozen"
                                                            : "deleted");
      probe.Text("health", d.health == ReplicaHealth::Healthy          ? "healthy"
                           : d.health == ReplicaHealth::BrokenReadOnly ? "broken_read_only"
                                                                       : "unavailable");
      probe.Decimal("length", info.length);
      probe.Decimal("readable_end", info.readable_end);
      probe.Decimal("seal_revision", info.seal_revision);
      probe.Decimal("journal_sn", info.chunk_journal_sn);
      probe.Number("damage_ranges", info.damage_range_count);
      probe.Number("damage_reasons", info.damage_reasons);
      probe.Number("recovery_flags", info.recovery_flags);
    }
  }
  result.Object("probe", probe.Finish());
  return result.Finish();
}

static std::string UnitJson(const GroupRecord& g, const ReplicaSlot& unit) {
  InspectionJson json;
  const auto slot = unit.slot;
  const auto& p = g.chunk.plan;
  json.Number("slot", slot);
  json.Text("role", unit.role == UnitRole::Replica  ? "replica"
                    : unit.role == UnitRole::Parity ? "parity"
                    : unit.role == UnitRole::Data   ? "data"
                                                    : "redo");
  json.Number("ordinal", unit.ordinal);
  json.Text("node", unit.target.node_id);
  json.Text("disk", unit.target.disk_id);
  json.Decimal("chunk", unit.unit_chunk_id);
  json.Decimal("uid", unit.unique_id);
  json.Flag("eligible", unit.unique_id && ReplicaHealthPolicy::CanReadSlot(g, slot));
  json.Flag("isolated", g.isolated_slots & (uint64_t{1} << slot));
  json.Flag("durable", slot < g.durable.size() && g.durable[slot]);
  if (g.state == GroupState::Sealed) {
    const auto end = BlobValidation::SealedUnitEnd(g.chunk, slot);
    const auto capacity = unit.role == UnitRole::Redo ? p.redo_capacity_bytes : p.unit_capacity_bytes;
    if (end > capacity || capacity > v2::local::ChunkFormat::kMaxCapacity) throw StoreFailure{BadCatalog()};
    json.Decimal("sealed_end", end);
    // SPDK stores the footer at the last page of the virtual object. In a
    // thin allocation it can occupy a separate cluster beyond the payload.
    const auto span = v2::local::ChunkFormat::StorageBytes(end);
    json.Decimal("storage_span", span);
    json.Decimal("prefix_span", span - v2::local::kPageBytes);
    json.Decimal("capacity_span", v2::local::ChunkFormat::StorageBytes(capacity));
  }
  if (slot < g.observations.size() && g.observations[slot]) {
    const auto& seen = g.observations[slot]->info;
    json.Number("observed_state", seen.Status());
    json.Decimal("readable_end", seen.readable_end);
    json.Number("damage_ranges", seen.damage_range_count);
    json.Number("damage_reasons", seen.damage_reasons);
  }
  for (const auto& incident : g.incidents) {
    if (incident.slot != slot) continue;
    json.Decimal("incident", incident.task_id);
    json.Decimal("failed_us", incident.first_failed_us);
    if (incident.spare) json.Text("spare_disk", incident.spare->target.disk_id);
    break;
  }
  return json.Finish();
}

static std::string GroupJson(const GroupRecord& g) {
  InspectionJson json;
  const auto& c = g.chunk;
  const auto& p = c.plan;
  const bool sealed = g.state == GroupState::Sealed;
  json.Decimal("id", p.key.chunk_id);
  json.Decimal("index", p.key.index);
  json.Decimal("start", p.blob_start);
  json.Decimal("length", sealed ? c.mapped_length : g.confirmed);
  json.Decimal("capacity", p.capacity_bytes);
  json.Decimal("seal_length", c.seal_length);
  json.Decimal("seal_revision", c.seal_revision);
  json.Decimal("trim_revision", c.trim.revision);
  // These values describe the catalog projection, not freed device capacity.
  // Count explicit discards only inside the surviving prefix after a tail cut.
  uint64_t discarded = 0, eligible = 0, scheduled = 0;
  for (auto r : c.discarded)
    if (r.offset < c.mapped_length) discarded += std::min(r.length, c.mapped_length - r.offset);
  for (auto r : DiscardRanges::Clusters(c)) eligible += r.count;
  for (auto r : c.trim.ranges) scheduled += r.count;
  json.Decimal("discarded_bytes", discarded);
  json.Decimal("tail_cut_bytes", sealed && c.seal_length > c.mapped_length ? c.seal_length - c.mapped_length : 0);
  json.Decimal("eligible_clusters", eligible / kytestore::protocol::kReclaimClusterPages);
  json.Decimal("planned_clusters", scheduled / kytestore::protocol::kReclaimClusterPages);
  json.Decimal("placement", p.key.placement_revision);
  json.Decimal("binding", g.binding_revision);
  json.Decimal("epoch", p.writer_epoch);
  json.Text("state", c.Hole() ? "hole" : sealed ? "sealed" : "active");
  json.Array("units", p.replicas, [&](const auto& u) { return UnitJson(g, u); });
  return json.Finish();
}

static std::string WorkJson(const TaskRecord& t) {
  InspectionJson json;
  const auto& w = t.work;
  json.Decimal("id", w.ticket.task_id);
  json.Decimal("group", w.target.chunk.chunk_id);
  json.Decimal("chunk", w.target.replica.unit_chunk_id);
  json.Decimal("uid", w.target.replica.unique_id);
  json.Text("node", w.target.replica.target.node_id);
  json.Text("disk", w.target.replica.target.disk_id);
  json.Decimal("failed_since_us", t.target_failed_since_us);
  json.Number("slot", w.target.replica.slot);
  json.Text("kind", ReplicaWork::kNames.at(w.Operation()));
  json.Text("state", t.Completed()           ? "completed"
                     : !t.Scheduled()        ? "reconcile"
                     : t.claim_owner.empty() ? "queued"
                                             : "claimed");
  json.Decimal("due_us", t.expires);
  json.Number("failures", t.failures);
  json.Text("result", kytestore_status_label(t.last_error));
  return json.Finish();
}

std::string InspectionPage::Json() const {
  const auto& state = blob.state;
  std::string id(KYTESTORE_BLOB_ID_TEXT_SIZE, '0');
  kytestore::SystemUtil::FormatStorageId(state.blob.high, state.blob.low, id.data());
  InspectionJson json;
  json.Text("id", id);
  json.Decimal("cluster", state.blob.high);
  json.Decimal("observed_us", now);
  json.Number("namespace_id", scope.id);
  json.Text("namespace", scope.name);
  json.Flag("namespace_deleted", scope.soft_deleted);
  json.Number("links", state.link_count);
  json.Array("names", names, [](const auto& name) {
    InspectionJson row;
    row.Text("name", name);
    row.Text("hex", BlobInspection::Hex(name));
    return row.Finish();
  });
  json.Flag("deleted", blob.deleted);
  json.Flag("recovering", blob.recovering);
  json.Flag("pending", blob.pending.has_value());
  json.Decimal("map_version", state.map_version);
  json.Text("stamp", Stamp());
  json.Decimal("next", next);
  json.Text("layout", state.replica_type == ReplicaType::Replica ? "replica"
                      : state.replica_type == ReplicaType::EcAw  ? "ec_aw"
                                                                 : "ec_uaw");
  json.Number("copies", state.replica_count);
  json.Number("data", state.ec.data_units);
  json.Number("parity", state.ec.parity_units);
  json.Number("stripe", state.ec.stripe_size_bytes);
  json.Decimal("capacity", state.capacity_bytes);
  json.Decimal("first", state.first_valid_offset);
  json.Decimal("sealed", state.sealed_prefix_end);
  json.Decimal("published", state.published_end);
  json.Decimal("eof", eof);
  json.Decimal("logical", usage.logical_bytes);
  json.Decimal("layout_bytes", usage.physical_bytes);
  json.Decimal("epoch", blob.epoch);
  json.Decimal("active", blob.active);
  json.Decimal("prepared", blob.prepared);
  json.Number("grants", blob.grants.size());
  json.Number("staged", blob.staged);
  json.Decimal("staged_end", blob.staged_end);
  json.Text("writer", !blob.owner               ? "closed"
                      : !session                ? "unknown"
                      : session->closed         ? "closing"
                      : session->expires <= now ? "expired"
                                                : "leased");
  if (session) json.Decimal("lease_end_us", session->expires);
  json.Decimal("reclaim_end", reclaim_end);
  json.Decimal("removal_lease_us", removal_lease);
  json.Flag("detached", detached);
  json.Text("next_work", next_work);
  json.Array("retired", retired, [](uint64_t n) { return InspectionJson::Quote(std::to_string(n)); });
  json.Array("work", tickets, WorkJson);
  json.Array("groups", groups, GroupJson);
  return json.Finish();
}

Status Service::InspectBlob(const BlobInspection& query, std::string& body) try {
  body.clear();
  if (query.cluster != cluster_id_ || !query.Valid()) return {KYTESTORE_INVALID_ARGUMENT};
  if (store_.ForegroundBusy()) return {KYTESTORE_BUSY};
  InspectionPage page;
  // Use the bounded background pool. Discard the entire result on a snapshot
  // conflict, including when the store rejects a successful callback at commit.
  auto status = store_.Background({cluster_id_, 750'000}, false, [&](Transaction& tx) {
    page = {};
    return page.Read(tx, query);
  });
  if (status.ok()) body = query.slot ? ObserveUnit(query, page, chunks_) : page.Json();
  return status;
} catch (const StoreFailure& e) {
  return e.status;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
} catch (const std::exception&) {
  return BadCatalog();
}
}  // namespace kyte::meta
