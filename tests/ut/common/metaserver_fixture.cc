#include "metaserver_fixture.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <stdexcept>
#include <thread>

#include "metaserver/tail_verification.h"
#include "protocol/uaw_redo.h"

namespace kytestore::tests::meta_fixture {
void RequireCatalogSuccess(const Status& status) {
  if (!status.ok()) throw std::runtime_error("catalog " + std::to_string(status.code) + ": " + status.message);
}

void Faults::Once(std::string site, kytestore_status_t code) {
  std::lock_guard lock(mutex_);
  once_[std::move(site)] = code;
}
Status Faults::Check(const char* site) {
  std::lock_guard lock(mutex_);
  if (auto i = once_.find(site); i != once_.end()) {
    auto code = i->second;
    once_.erase(i);
    return {code, site};
  }
#ifdef KYTE_ENABLE_FAULT_INJECTION
  client::Code code;
  if (fault::Inject(site, code)) return {static_cast<kytestore_status_t>(code), site};
#endif
  return {};
}
class MemoryStore::Batch final : public Transaction {
 public:
  Batch(MemoryStore& store, uint64_t cluster_id, bool write)
      : store_(store), cluster_id_(cluster_id), rows_(store.rows_), write_(write), now_(store.now.load()) {}
  Status ReserveIds(IdKind kind, uint64_t count, IdRange& out) override {
    out = {};
    if (!write_ || !count || kind >= IdKind::Count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
    auto key = std::pair{cluster_id_, kind};
    uint64_t high = store_.id_high_[key];
    if (auto it = grants_.find(kind); it != grants_.end()) high = it->second;
    out = IdRange::After(high, count, kind == IdKind::Blob ? kytestore::kMaxBlobSequence : UINT64_MAX);
    if (!out.remaining) return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "ID sequence exhausted"};
    grants_[kind] = out.last;
    return {};
  }
  uint64_t NowMicros() const override { return now_; }
  void HintWriterInputs(BlobId id, uint64_t session, const std::optional<ChunkKey>&,
                        const std::optional<ChunkKey>&) const override {
    if (store_.on_writer_hint) store_.on_writer_hint(id, session, write_);
  }
  std::vector<GroupRecord> ReadGroups(std::span<const uint64_t> ids) const override {
    ++store_.group_read_batches;
    return Transaction::ReadGroups(ids);
  }
  void SaveGroups(std::vector<GroupRecord> groups) override {
    ++store_.group_save_batches;
    Transaction::SaveGroups(std::move(groups));
  }
  bool InsertDecision(const StoreKey& key, const OperationRecord& row) override {
    if (updates_.contains(key) || (!removed_.contains(key) && rows_.contains(key))) return false;
    Put(key, row);
    return true;
  }
  const StoreRow* Find(const StoreKey& k) const override {
    if (k.table == Table::Operation) ++store_.receipt_fetches;
    if (auto i = updates_.find(k); i != updates_.end()) return &i->second;
    if (removed_.contains(k)) return nullptr;
    auto i = rows_.find(k);
    return i == rows_.end() ? nullptr : &i->second;
  }
  StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    if (first.table == Table::Mapping) ++store_.mapping_scans;
    std::map<StoreKey, const StoreRow*> ordered;
    for (auto* source : {static_cast<const std::map<StoreKey, StoreRow>*>(&rows_), &updates_}) {
      for (auto i = source->lower_bound(first); i != source->end() && i->first <= last; ++i)
        if (!removed_.contains(i->first)) ordered[i->first] = &i->second;
    }
    StorePage page;
    auto append = [&](auto begin, auto end) {
      for (auto i = begin; i != end && page.size() < limit; ++i) page.emplace_back(i->first, *i->second);
    };
    if (reverse)
      append(ordered.rbegin(), ordered.rend());
    else
      append(ordered.begin(), ordered.end());
    return page;
  }
  std::vector<StoreKey> Keys(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    if (first.table == Table::Namespace) {
      ++store_.namespace_key_pages;
      if (store_.before_namespace_page) store_.before_namespace_page(first.owner);
    }
    return Transaction::Keys(first, last, limit, reverse);
  }
  void Put(StoreKey k, StoreRow r) override {
    assert(write_);
    removed_.erase(k);
    updates_.insert_or_assign(std::move(k), std::move(r));
  }
  bool RemoveRow(const StoreKey& k) override {
    const bool existed = Find(k) != nullptr;
    assert(write_);
    updates_.erase(k);
    removed_.insert(k);
    return existed;
  }
  void RollbackWrites() override {
    updates_.clear();
    removed_.clear();
    grants_.clear();
  }
  void Commit() {
    for (const auto& [kind, high] : grants_) store_.id_high_[{cluster_id_, kind}] = high;
    for (const auto& k : removed_) rows_.erase(k);
    for (const auto& [k, r] : updates_) rows_.erase(k);
    rows_.merge(updates_);
  }

 private:
  MemoryStore& store_;
  uint64_t cluster_id_;
  std::map<IdKind, uint64_t> grants_;
  std::map<StoreKey, StoreRow>& rows_;
  bool write_;
  uint64_t now_;
  std::map<StoreKey, StoreRow> updates_;
  std::set<StoreKey> removed_;
};
Status MemoryStore::ReserveIds(const Call& call, IdKind kind, uint64_t count, IdRange& out) {
  out = {};
  std::lock_guard lock(mutex_);
  auto status = faults_.Check("ms.ids.before_commit");
  if (!status.ok()) return status;
  Batch tx(*this, call.cluster_id, true);
  IdRange reserved;
  status = tx.ReserveIds(kind, count, reserved);
  if (!status.ok()) return status;
  tx.Commit();
  status = faults_.Check("ms.ids.after_commit");
  if (status.ok()) out = reserved;
  return status;
}
Status MemoryStore::Run(const Call& call, bool write, const std::function<Status(Transaction&)>& fn) {
  return Execute(call, write, false, fn);
}
Status MemoryStore::Background(const Call& call, bool write, const std::function<Status(Transaction&)>& fn) {
  if (auto s = faults_.Check("ms.store.gc_admission"); !s.ok()) return s;
  return Execute(call, write, true, fn);
}
Status MemoryStore::Execute(const Call& call, bool write, bool gc, const std::function<Status(Transaction&)>& fn) {
  auto s = faults_.Check(write ? "ms.store.begin" : "ms.store.read");
  if (!s.ok()) return s;
  std::unique_lock lock(mutex_);
  Batch tx(*this, call.cluster_id, write);
  s = fn(tx);
  if (!s.ok() || !write) return s;
  s = faults_.Check("ms.store.before_commit");
  if (!s.ok()) return s;
  tx.Commit();
  s = faults_.Check("ms.store.after_commit");
  lock.unlock();
  if (s.ok()) tx.TakeRemovalLog().Write(call, gc);
  return s;
}
CoordinatorClient::CoordinatorClient(Faults& faults) : faults_(faults) {
  for (unsigned i = 0; i < 15; ++i) {
    auto suffix = std::to_string(10 + i);
    disks.push_back({"node" + suffix, "disk" + suffix, {"127.0.0.1", static_cast<uint16_t>(2000 + i)}, i + 1});
  }
}
DiskSession CoordinatorClient::SessionFor(const ChunkServerTarget& target) const {
  auto it = std::find_if(disks.begin(), disks.end(),
                         [&](const auto& d) { return d.node_id == target.node_id && d.disk_id == target.disk_id; });
  assert(it != disks.end());
  return {target, it->session};
}
kyte::coordinator::CoordinatorHeartbeatReply CoordinatorClient::Report(const kyte::coordinator::ChunkServerReport&,
                                                                       uint64_t) {
  return {{client::Code::kUnsupported, "MS does not register disks"}};
}
kyte::coordinator::Result CoordinatorClient::Resolve(std::string_view node, std::string_view disk,
                                                     ChunkServerEndpoint& ep, uint64_t, uint64_t* session) const {
  auto result = faults_.Check("ms.coordinator.resolve");
  if (!result.ok()) return {static_cast<client::Code>(result.code), result.message};
  for (const auto& d : disks)
    if (d.node_id == node && d.disk_id == disk) {
      if (d.access == kyte::coordinator::DiskAccess::Offline)
        return {client::Code::kUnavailable, "disk is administratively offline"};
      if (session) *session = d.session;
      ep = d.endpoint;
      return {};
    }
  return {client::Code::kNotFound, "unknown disk"};
}
kyte::coordinator::Result CoordinatorClient::ListDisks(const kyte::coordinator::DiskPage& page,
                                                       std::vector<kyte::coordinator::LiveDisk>& out, uint64_t) const {
  ++list_calls;
  auto s = faults_.Check("ms.coordinator.list");
  if (s.ok() && !page.after_disk_id.empty()) s = faults_.Check("ms.coordinator.list_next");
  if (!s.ok()) return {static_cast<client::Code>(s.code), s.message};
  out.clear();
  for (const auto& d : disks)
    if (d.disk_id > page.after_disk_id && out.size() < page.limit &&
        (page.view != kyte::coordinator::DiskPage::View::Restricted ||
         d.access != kyte::coordinator::DiskAccess::Active) &&
        (d.session || page.view != kyte::coordinator::DiskPage::View::Live))
      out.push_back(d);
  return {};
}
decltype(CommitChunkGroupRequest::staged) ChunkClient::CreateUnits(const PreparedChunkGroup& prepared) {
  const auto& plan = prepared.plan;
  auto empty = Write(plan, "", 0);
  for (const auto& slot : plan.replicas) units.at({slot.unit_chunk_id, slot.slot}).creation_tag = prepared.creation_tag;
  if (empty.uaw) return std::move(*empty.uaw);
  std::vector<uint64_t> bindings;
  for (const auto& unit : plan.replicas) bindings.push_back(units.at({unit.unit_chunk_id, unit.slot}).slot.unique_id);
  return bindings;
}
TailProgress ChunkClient::Write(const ChunkPlan& p, std::string_view bytes, uint64_t version, bool durable) {
  TailProgress t{p.key, bytes.size()};
  const auto content = TailVerification::Hash(bytes);
  uint64_t tail = 0;
  if (p.replica_type == ReplicaType::EcUaw) {
    tail = bytes.size() % (p.ec.stripe_size_bytes);
    t.uaw = UawProgress{version, bytes.size(), bytes.size() - tail};
    if (auto prev = proofs.find(p.key.chunk_id); prev != proofs.end() && prev->second.uaw)
      t.uaw->redo_window_start = prev->second.uaw->units.back().valid_end;
    if (tail) t.uaw->tail_digest = TailVerification::Hash(bytes.substr(bytes.size() - tail));
  }
  for (auto slot : p.replicas) {
    slot.unique_id = slot.unique_id ? slot.unique_id : slot.unit_chunk_id * 16 + slot.slot + 1;
    uint64_t length = p.replica_type == ReplicaType::EcAw ? bytes.size() / p.ec.data_units : bytes.size();
    if (t.uaw) {
      uint64_t begin = uint64_t(slot.ordinal) * p.packet_bytes;
      length = t.uaw->parity_prefix / p.ec.data_units;
      if (slot.role == UnitRole::Data && tail > begin) length += std::min<uint64_t>(tail - begin, p.packet_bytes);
      if (slot.role == UnitRole::Redo)
        length = t.uaw->redo_window_start + (tail ? tail + kyte::protocol::UawRedo::kBytes : 0);
      UnitReceipt r{p.key, slot, p.writer_epoch, version, length, {}, durable};
      if (slot.role == UnitRole::Redo) r.tail_digest = t.uaw->tail_digest;
      t.uaw->units.push_back(r);
    } else if (!bytes.empty()) {
      auto info = client::AppendInfo(slot.unit_chunk_id, 0, length);
      info.assigned_offset = 0;
      info.observed_eof = length;
      info.unique_id = slot.unique_id;
      info.server_replied = 1;
      info.request_tag = version;
      std::memcpy(info.node_id, slot.target.node_id.c_str(), slot.target.node_id.size() + 1);
      std::memcpy(info.disk_id, slot.target.disk_id.c_str(), slot.target.disk_id.size() + 1);
      t.receipts.push_back({info, p.writer_epoch, p.key.placement_revision, version, slot.slot});
    }
    assert(!fenced_creates.contains({slot.unit_chunk_id, slot.slot}));
    auto& unit = units[{slot.unit_chunk_id, slot.slot}];
    assert(!unit.fenced && !unit.seal_revision);
    auto redo_records = std::move(unit.redo_records);
    const auto tag = unit.creation_tag;
    unit = {p.key, slot, length, p.writer_epoch, 0, false, content};
    unit.redo_records = std::move(redo_records);
    unit.creation_tag = tag;
    if (slot.role == UnitRole::Redo && tail)
      unit.redo_records[length] = FrozenRedo{t.uaw->parity_prefix,     version,        t.uaw->redo_window_start,
                                             t.uaw->redo_window_start, uint32_t(tail), t.uaw->tail_digest};
    if (slot.role == UnitRole::Replica)
      unit.data = bytes;
    else if (slot.role == UnitRole::Data) {
      for (size_t offset = slot.ordinal * size_t(p.packet_bytes); offset < bytes.size();
           offset += p.ec.stripe_size_bytes)
        unit.data.append(bytes.substr(offset, p.packet_bytes));
    } else if (slot.role == UnitRole::Parity) {
      for (size_t at = 0; bytes.size() - at >= p.ec.stripe_size_bytes; at += p.ec.stripe_size_bytes)
        unit.data += TailVerification::Parity(bytes.substr(at, p.ec.stripe_size_bytes), p.packet_bytes, p.ec.data_units,
                                              slot.ordinal);
    } else if (slot.role == UnitRole::Redo && tail)
      unit.data = bytes.substr(bytes.size() - tail);
  }
  proofs[p.key.chunk_id] = t;
  return t;
}
Status ChunkClient::InspectTail(const Call&, const ChunkPlan& p, uint64_t& out) {
  auto s = faults_.Check("ms.cs.inspect");
  if (!s.ok()) return s;
  auto i = proofs.find(p.key.chunk_id);
  if (i == proofs.end()) return {KYTESTORE_NOT_FOUND, "no physical instance for the planned tail"};
  out = i->second.confirmed_length;
  return {};
}
Status ChunkClient::FenceTail(const Call&, const FenceRequest& r, FenceReceipt& out) {
  if (offline_disks.contains(r.target.replica.target.disk_id)) return {KYTESTORE_UNAVAILABLE, "disk offline"};
  auto s = faults_.Check("ms.cs.fence");
  if (!s.ok()) return s;
  auto i = units.find({r.target.replica.unit_chunk_id, r.target.replica.slot});
  if (i == units.end()) {
    if (r.target.replica.unique_id) return {KYTESTORE_UNAVAILABLE, "bound instance unavailable"};
    if (!r.writer.creation_tag) fenced_creates.emplace(r.target.replica.unit_chunk_id, r.target.replica.slot);
    out = {};
    out.fence = r;
    out.fence_revision = r.writer.freeze_operation_id;
    out.absent = true;
    return faults_.Check("ms.cs.after_fence");
  }
  auto& unit = i->second;
  if (unit.group != r.target.chunk || unit.epoch != r.writer.writer_epoch ||
      (r.writer.creation_tag && !r.target.replica.unique_id && r.writer.creation_tag != unit.creation_tag) ||
      (r.target.replica.unique_id && unit.slot.unique_id != r.target.replica.unique_id))
    return {KYTESTORE_CONFLICT, "wrong fence target"};
  const ChunkFreezeToken token{r.writer.writer_epoch, r.writer.freeze_operation_id};
  if (unit.fenced && unit.freeze != token) return {KYTESTORE_CONFLICT, "superseded freeze"};
  unit.fenced = true;
  unit.freeze = token;
  out = {};
  out.fence = r;
  out.fence_revision = r.writer.freeze_operation_id;
  out.stable.unique_id = unit.slot.unique_id;
  out.stable.length = unit.length;
  if (r.writer.digest_from && unit.length > *r.writer.digest_from)
    out.content_digest = *r.writer.digest_from == 0 ? unit.digest
                                                    : TailVerification::Hash(std::string_view(unit.data).substr(
                                                          *r.writer.digest_from, unit.length - *r.writer.digest_from));
  out.stable.disposition = ChunkStatus::Frozen;
  out.stable.readable_end = unit.length;
  if (r.writer.redo_end) {
    auto record = unit.redo_records.find(r.writer.redo_end);
    if (record == unit.redo_records.end()) return {KYTESTORE_CORRUPTION, "no matching frozen redo record"};
    out.redo = record->second;
  }
  return faults_.Check("ms.cs.after_fence");
}
Status ChunkClient::ApplyWork(const Call&, const ReplicaWork& w, WorkEvidence& out) {
  if (offline_disks.contains(w.target.replica.target.disk_id)) return {KYTESTORE_UNAVAILABLE, "disk offline"};
  auto s = faults_.Check("ms.cs.apply");
  if (!s.ok()) return s;
  if (const auto* verify = std::get_if<VerifyTailWork>(&w.action)) {
    VerifiedTail result;
    auto read = [&](const ReplicaSlot& slot, uint64_t offset, size_t n, std::string& bytes) -> Status {
      auto it = units.find({slot.unit_chunk_id, slot.slot});
      if (it == units.end() || it->second.slot.unique_id != slot.unique_id || !it->second.fenced)
        return {KYTESTORE_UNAVAILABLE, "missing frozen source"};
      const auto& u = it->second;
      if (slot.role == UnitRole::Redo) {
        const auto visible = verify->cut.protected_end - verify->cut.parity_prefix;
        auto record = u.redo_records.find(verify->cut.redo_end);
        if (record == u.redo_records.end() || record->second.digest != verify->cut.digest || u.data.size() < visible)
          return {KYTESTORE_CRC_FAILED, "wrong fixture redo"};
        bytes = TailVerification::Parity(std::string_view(u.data).substr(0, visible), verify->plan.packet_bytes,
                                         verify->plan.ec.data_units, slot.ordinal);
      } else {
        if (offset + n > u.length || offset + n > u.data.size()) return {KYTESTORE_UNAVAILABLE, "short fixture source"};
        bytes = u.data.substr(offset, n);
      }
      return {};
    };
    auto status = TailVerification::Verify(*verify, kyte::v2::local::IoDeadline(1000000), read, result);
    if (status.ok()) out = std::move(result);
    return status;
  }
  auto i = units.find({w.target.replica.unit_chunk_id, w.target.replica.slot});
  UnitWorkReceipt r{w.target, w.ticket.decision_revision, 0, true};
  if (auto* check = std::get_if<CheckChunkWork>(&w.action)) {
    ChunkProbe probe;
    if (i != units.end() && i->second.slot.target == w.target.replica.target) {
      const auto& unit = i->second;
      auto& o = probe.observation.emplace();
      o = {check->writer_epoch, unit.group.placement_revision, unit.slot.slot};
      o.info.id = unit.slot.unit_chunk_id;
      o.info.unique_id = unit.slot.unique_id;
      o.info.readable_end = o.info.length = unit.length;
      o.info.seal_revision = unit.seal_revision;
      o.info.seal_time = unit.seal_time;
      o.info.freeze = unit.freeze;
      o.info.disposition = unit.seal_revision ? ChunkStatus::Sealed
                           : unit.fenced      ? ChunkStatus::Frozen
                                              : ChunkStatus::Writable;
    }
    out = std::move(probe);
    return {};
  }
  if (const auto* cleanup = std::get_if<CleanupWork>(&w.action)) {
    if (i == units.end() || i->second.slot.target != w.target.replica.target ||
        i->second.slot.unique_id != w.target.replica.unique_id)
      r.absent = true;
    else if (i->second.fenced && !i->second.seal_revision &&
             (!cleanup->final_seal || cleanup->final_seal->freeze != i->second.freeze))
      return {KYTESTORE_CONFLICT, "conditional cleanup has no matching freeze token"};
    else
      units.erase(i);
    out = r;
    return {};
  }
  if (auto* remove = std::get_if<DeleteWork>(&w.action); remove && remove->creation_tag) {
    if (i == units.end()) return {KYTESTORE_NOT_FOUND, "no private unit yet"};
    if (i->second.creation_tag != remove->creation_tag || i->second.group != w.target.chunk)
      return {KYTESTORE_CONFLICT, "private creation tag changed"};
    r.target.replica = i->second.slot;
    r.creation_tag = remove->creation_tag;
    out = r;
    return faults_.Check("ms.cs.after_apply");
  }
  if (i == units.end()) {
    if (!std::holds_alternative<DeleteWork>(w.action)) return {KYTESTORE_UNAVAILABLE, "unit absent"};
    r.absent = true;
  } else {
    auto& unit = i->second;
    if (unit.group != w.target.chunk ||
        (w.target.replica.unique_id && w.target.replica.unique_id != unit.slot.unique_id))
      return {KYTESTORE_CONFLICT, "wrong task target"};
    r.target.replica = unit.slot;
    if (auto* seal = std::get_if<SealWork>(&w.action)) {
      if (unit.fenced && unit.freeze != seal->freeze) return {KYTESTORE_CONFLICT, "final seal requires freeze token"};
      if (!seal->freeze.Empty()) {
        unit.fenced = true;
        unit.freeze = seal->freeze;
      }
      if (seal->proof && !seal->redo && unit.length >= seal->seal_length &&
          TailVerification::Hash(std::string_view(unit.data).substr(
              seal->proof->begin, seal->seal_length - seal->proof->begin)) != seal->proof->digest)
        return {KYTESTORE_CRC_FAILED, "returning fixture source differs from adopted bytes"};
      if (unit.length < seal->seal_length) return {KYTESTORE_SEAL_NEEDS_REPAIR, "short unit"};
      unit.length = seal->seal_length;
      unit.seal_revision = w.ticket.decision_revision;
      unit.seal_time = seal->seal_time;
    }
    r.physical_end = unit.length;
    if (std::holds_alternative<RepairWork>(w.action)) {
      ReplicaObservation observation{unit.epoch, unit.group.placement_revision, unit.slot.slot};
      observation.info.id = unit.slot.unit_chunk_id;
      observation.info.unique_id = unit.slot.unique_id;
      observation.info.readable_end = observation.info.length = unit.length;
      observation.info.seal_revision = unit.seal_revision;
      observation.info.disposition = ChunkStatus::Sealed;
      out = observation;
      return faults_.Check("ms.cs.after_apply");
    }
    if (std::holds_alternative<DeleteWork>(w.action)) {
      if (unit.fenced && !unit.seal_revision) return {KYTESTORE_CHUNK_FROZEN, "finalize frozen chunk first"};
      units.erase(i);
    }
  }
  out = r;
  return faults_.Check("ms.cs.after_apply");
}
ReplicaObservation ChunkClient::Observe(const ReplicaSlot& slot) const {
  const auto& u = units.at({slot.unit_chunk_id, slot.slot});
  ReplicaObservation o{u.epoch, u.group.placement_revision, slot.slot};
  o.info.id = slot.unit_chunk_id;
  o.info.unique_id = u.slot.unique_id;
  o.info.readable_end = o.info.length = u.length;
  o.info.seal_revision = u.seal_revision;
  if (u.seal_revision) o.info.disposition = ChunkStatus::Sealed;
  return o;
}
Status ChunkClient::ListReplicaInventory(const Call&, const DiskSession& disk, const kytestore::ChunkServerEndpoint&,
                                         const InventoryCursor& from, uint32_t limit, ChunkInventoryPage& out) {
  if (auto hook = std::exchange(before_inventory_reply, {})) hook();
  auto s = faults_.Check("ms.cs.inventory");
  if (!s.ok()) return s;
  if (offline_disks.contains(disk.target.disk_id)) return {KYTESTORE_UNAVAILABLE, "disk offline"};
  std::vector<InventoryUnit> all;
  for (const auto& [key, unit] : units) {
    if (unit.slot.target != disk.target) continue;
    kytestore::client::ChunkCreateProfile p;
    if (unit.slot.role != UnitRole::Replica) {
      p.replica_type = ReplicaType::EcUaw;
      p.ec_shard_index = unit.slot.slot;
    }
    all.push_back({key.first, unit.slot.unique_id, unit.creation_tag, p.Flags()});
  }
  auto ceiling = from.incarnation ? from.ceiling : all.size();
  if (from.incarnation && from.incarnation != disk.session_id) return {KYTESTORE_CONFLICT, "mock disk restarted"};
  const auto next = from.position + std::min<uint64_t>(limit, ceiling - from.position);
  out = {{disk.session_id, next, ceiling}};
  for (auto i = from.position; i < std::min<uint64_t>(next, all.size()); ++i) out.units.push_back(all[i]);
  return {};
}
Status ChunkClient::RemoveInventoryUnit(const Call&, const DiskSession& disk, const InventoryUnit& observed) {
  if (offline_disks.contains(disk.target.disk_id)) return {KYTESTORE_UNAVAILABLE, "disk offline"};
  auto s = faults_.Check("ms.cs.inventory_delete");
  if (!s.ok()) return s;
  std::erase_if(units, [&](const auto& pair) {
    const auto& u = pair.second;
    return pair.first.first == observed.id && u.slot.target == disk.target && u.slot.unique_id == observed.uid &&
           u.creation_tag == observed.creation_tag;
  });
  return faults_.Check("ms.cs.inventory_delete_reply");
}
ServiceOptions Fixture::Options() {
  ServiceOptions options;
  // These fixtures exercise the per-Group Prepare/Commit protocol. Private-writer cases select their own limit.
  options.writer_group_window = 0;
  options.unit_capacity = 16384;
  options.session_lease_us = 100000000;
  options.claim_lease_us = 100;
  options.page_size = 2;
  options.enable_uaw = true;
  return options;
}
Fixture::Fixture() : store(faults), coordinator(faults), chunks(faults), options(Options()) { Restart(); }
Fixture::Fixture(MetadataStore& primary, MetadataStore& peer, uint64_t cluster_id) : Fixture() {
  primary_ = &primary;
  peer_ = &peer;
  coordinator.cluster_id = call.cluster_id = cluster_id;
  call.timeout_us = 30000000;
  options.claim_lease_us = 20000;
  Restart();
}
void Fixture::Restart() {
  a = std::make_unique<Service>(call.cluster_id, primary_ ? *primary_ : store, coordinator, chunks, options);
  b = std::make_unique<Service>(call.cluster_id, peer_ ? *peer_ : store, coordinator, chunks, options);
}
Mutation Fixture::Mut() { return {call, {1, ++sequence}}; }
TailCutGuard Fixture::Guard(BlobId id) {
  TailCutGuard guard;
  const auto s = a->GetTailCutGuard(call, id, guard);
  if (!s.ok()) throw std::runtime_error("cannot observe test Blob before truncate: " + s.message);
  return guard;
}

// Create and close one published Replica3 group. Its three seal tickets remain eligible for workers.
BlobId Fixture::SeedSealedGroup(const std::string& name, size_t length) {
  const auto mutate = [&](const auto& action) {
    const auto s = RetryMutation(action);
    if (!s.ok()) throw std::runtime_error(s.message);
  };
  BlobId id;
  mutate([&](const Mutation& op) {
    return a->CreateBlob(op, {std::max<size_t>(65536, length), ReplicaType::Replica, name, {}, 3}, id);
  });
  SessionLease lease;
  mutate([&](const Mutation& op) { return a->CreateSession(op, name, lease); });
  Decision<WriteView> opened;
  mutate([&](const Mutation& op) { return a->OpenWrite(op, id, lease.session_id, opened); });
  const auto& writer = std::get<WriteView>(opened);
  const auto& p = writer.candidate.value();
  WriterPosition pos{writer.owner, writer.view.state.map_version, 0};
  CommittedChunkGroup committed;
  // An aborted catalog transaction can be replayed under its original operation ID. Physical Create and
  // Append already happened exactly once and their evidence must survive that retry.
  const auto units = chunks.CreateUnits(p);
  mutate([&](const Mutation& op) { return a->CommitChunkGroup(op, {{pos, {}}, p.plan.key, {}, units}, committed); });
  pos.map_version = committed.map_version;
  auto proof = chunks.Write(committed.active, std::string(length, 's'));
  Decision<AdoptedEnd> end;
  mutate([&](const Mutation& op) { return a->CloseWriter(op, {pos, proof}, end); });
  return id;
}
void Fixture::ExpireClaims() {
  if (primary_)
    std::this_thread::sleep_for(std::chrono::microseconds(options.claim_lease_us + 1000));
  else
    store.now += options.claim_lease_us + 1;
}
Status Fixture::Pump() {
  ExpireClaims();
  auto status = b->Maintain(call, 16);
  uint32_t processed = 0;
  return status.ok() ? b->ProcessReplicaWork(call, "maintenance", 64, processed) : status;
}
}  // namespace kytestore::tests::meta_fixture
