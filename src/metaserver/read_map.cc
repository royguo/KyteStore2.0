#include <map>

#include "common/io_deadline.h"
#include "metaserver/blob_validation.h"
#include "metaserver/replica_health.h"
#include "metaserver/service.h"

namespace kyte::meta {
class ReadMapBuilder {
 public:
  explicit ReadMapBuilder(BlobReadMap& out) : out_(out) {}

  Status Append(const GroupRecord& group, uint64_t id, uint64_t length, GroupState state, uint64_t limit) {
    const auto& p = group.chunk.plan;
    auto& info = out_.info;
    if (group.state != state || group.blob.high != info.blob.high || group.blob.low != info.blob.low ||
        p.key.chunk_id != id || p.blob_start != info.eof || info.eof > limit || length > limit - info.eof ||
        length > p.capacity_bytes || p.replica_type != info.replica_type || p.replica_count != info.replica_count ||
        !BlobValidation::SameLayout(p.ec, info.ec) || (!group.chunk.Hole() && !BlobValidation::ValidatePlan(p).ok()))
      return {KYTESTORE_CORRUPTION, "inconsistent group in Blob read map"};
    if (!length) return state == GroupState::Active ? Status{} : Status{KYTESTORE_CORRUPTION, "empty sealed mapping"};
    if (out_.blocks.empty() || out_.blocks.back().groups.size() == ReadMapBlock::kMaxGroups) {
      out_.blocks.emplace_back();
      disks_.clear();
    }
    auto& block = out_.blocks.back();
    // When a cached prefix ends mid-block, its targets already occupy the first dictionary
    // indices. Restore them before appending the freshly read tail, including disk/node checks.
    if (disks_.empty() && !block.targets.empty()) {
      for (size_t i = 0; i < block.targets.size(); ++i)
        disks_.emplace(block.targets[i].target.disk_id, static_cast<uint16_t>(i));
    }
    if ((p.replica_type == ReplicaType::EcUaw) != group.chunk.uaw.has_value())
      return {KYTESTORE_CORRUPTION, "protection policy differs from published progress"};
    if (group.chunk.uaw) {
      const auto& proof = *group.chunk.uaw;
      if (proof.units.size() != p.replicas.size() || proof.protected_length < length ||
          proof.parity_prefix > proof.protected_length || proof.parity_prefix % p.ec.stripe_size_bytes ||
          proof.protected_length - proof.parity_prefix >= p.ec.stripe_size_bytes)
        return {KYTESTORE_CORRUPTION, "inconsistent protected tail in read map"};
      if (proof.parity_prefix < proof.protected_length)
        block.tails.push_back(ReadTail::From(uint16_t(block.groups.size()), p, proof));
    }
    block.groups.push_back({p.blob_start, id, ReplicaHealthPolicy::ReadableSlots(group)});
    for (auto r : group.chunk.discarded) {
      if (r.offset >= length) break;  // Bytes clipped by Truncate are outside this snapshot.
      block.discarded.push_back({p.blob_start + r.offset, std::min(r.length, length - r.offset)});
    }
    if (group.chunk.Hole()) {
      block.groups.back().eligible_slots = 0;
      block.chunk_ids.resize(block.chunk_ids.size() + info.Slots());
      block.unique_ids.resize(block.unique_ids.size() + info.Slots());
      block.target_indices.resize(block.target_indices.size() + info.Slots());
    }
    for (const auto& slot : p.replicas) {
      if (!slot.unique_id && (block.groups.back().eligible_slots & (UINT64_C(1) << slot.slot)))
        return {KYTESTORE_CORRUPTION, "published read route has no bound instance"};
      auto [it, inserted] = disks_.try_emplace(slot.target.disk_id, static_cast<uint16_t>(block.targets.size()));
      if (inserted)
        block.targets.push_back({slot.target, slot.endpoint});
      else if (block.targets[it->second].target != slot.target)
        return {KYTESTORE_CORRUPTION, "read map binds a disk to different nodes"};
      block.chunk_ids.push_back(slot.unit_chunk_id);
      block.unique_ids.push_back(slot.unique_id);
      block.target_indices.push_back(it->second);
    }
    info.eof += length;
    return {};
  }

 private:
  BlobReadMap& out_;
  std::map<std::string, uint16_t, std::less<>> disks_;
};

Status Service::OpenRead(const Call& c, BlobId id, BlobReadMap& out) {
  bool unchanged = false;
  return ReadMapIfChanged(c, {id}, out, unchanged);
}

static Status StartMap(const BlobState& b, BlobReadMap& snapshot) {
  snapshot.info = {b.blob, b.capacity_bytes, b.first_valid_offset, b.first_valid_offset, b.map_version, b.replica_type,
                   b.ec,   b.replica_count};
  if (!snapshot.Valid(b.blob) || b.sealed_prefix_end < b.first_valid_offset || b.sealed_prefix_end > b.CapacityEnd())
    return {KYTESTORE_CORRUPTION, "invalid Blob read boundaries"};
  return {};
}

Status Service::ReadMapIfChanged(const Call& c, const ReadMapStamp& cached, BlobReadMap& out, bool& unchanged,
                                 bool bypass_cache) try {
  const auto id = cached.blob;
  unchanged = false;
  BlobReadMap snapshot;
  const v2::local::IoDeadline deadline(c.timeout_us);
  const auto hint = bypass_cache ? 0 : active_groups_.Lookup(id);
  // A guarded SQL statement can validate a caller's stamp or a local sealed map. A cold
  // ordinary open uses a single transaction. No cache lock spans a database call.
  if (!bypass_cache && !hint && store_.PreferPointReads() && (cached.map_version || read_maps_.HasCandidate(id))) {
    BlobRecord point;
    auto probe = c;
    probe.timeout_us = deadline.Remaining();
    if (auto result = TryReadBlob(probe, id, point)) {
      if (!result->ok()) return *result;
      if (auto check = StartMap(point.state, snapshot); !check.ok()) return check;
      if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "checking Blob read map"};
      if (cached.map_version == point.state.map_version && cached.first == point.state.first_valid_offset &&
          cached.eof == point.state.sealed_prefix_end) {
        unchanged = true;
        return {};
      }
      if (read_maps_.Lookup(point, snapshot, ReadMapCache::Mode::Probe)) {
        if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "copying Blob read map"};
        out = std::move(snapshot);
        return {};
      }
    }
  }
  // Discard the probe. Never combine a point read and Group rows from different snapshots.
  auto call = c;
  call.timeout_us = deadline.Remaining();
  bool same = false, publish = false;
  uint64_t started = 0, active = 0;
  ReadMapCache::Pending prefix;
  auto status = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    if (hint) tx.HintReadGroup(hint);
    BlobRecord blob;
    auto s = Load(tx, id, blob);
    if (!s.ok()) return s;
    const auto& b = blob.state;
    active = blob.active;
    if (auto check = StartMap(b, snapshot); !check.ok()) return check;
    // An active tail can grow without a new routing revision. Test its confirmed length in the same
    // repeatable-read snapshot used below so growth, Close or truncation can return the new map in this RPC.
    if (!bypass_cache && cached.map_version == b.map_version && cached.first == b.first_valid_offset &&
        cached.eof >= b.sealed_prefix_end && cached.eof <= b.CapacityEnd()) {
      const auto tail = blob.active ? tx.Required<GroupRecord>({Table::Group, blob.active}).confirmed : 0;
      if (cached.eof - b.sealed_prefix_end == tail) {
        same = true;
        return {};
      }
    }
    // A cache entry can substitute for Mapping and Group reads only after validating the
    // authoritative Blob. A stale entry falls through using this same transaction.
    const auto mode = bypass_cache ? ReadMapCache::Mode::Force : ReadMapCache::Mode::Normal;
    const bool hit = read_maps_.Lookup(blob, snapshot, mode);
    publish = !hit && read_maps_.Enabled() && ReadMapCache::Eligible(blob);
    if (publish) started = kytestore::SystemUtil::MonotonicMicros();
    ReadMapBuilder builder(snapshot);
    while (snapshot.info.eof < b.sealed_prefix_end) {
      if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "reading Blob mapping"};
      auto rows = tx.Range({Table::Mapping, id.low, snapshot.info.eof},
                           {Table::Mapping, id.low, b.sealed_prefix_end - 1}, ReadMapBlock::kMaxGroups);
      if (rows.empty()) return {KYTESTORE_CORRUPTION, "missing sealed mapping"};
      std::vector<uint64_t> ids;
      ids.reserve(rows.size());
      for (const auto& row : rows) ids.push_back(std::get<uint64_t>(row.second));
      const auto groups = tx.ReadGroups(ids);
      if (groups.size() != rows.size()) return {KYTESTORE_CORRUPTION, "missing mapped groups"};
      for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i].first.index != snapshot.info.eof) return {KYTESTORE_CORRUPTION, "gap in sealed mapping"};
        s = builder.Append(groups[i], ids[i], groups[i].chunk.mapped_length, GroupState::Sealed, b.sealed_prefix_end);
        if (!s.ok()) return s;
      }
    }
    if (active) {
      const auto& tail = tx.Required<GroupRecord>({Table::Group, active});
      // The active Group can grow without a new version. Keep only the prefix in the
      // candidate and append the active Group to this caller's response alone.
      if (publish) prefix = read_maps_.Prepare(snapshot, kytestore::SystemUtil::MonotonicMicros() - started);
      return builder.Append(tail, active, tail.confirmed, GroupState::Active, b.CapacityEnd());
    }
    return {};
  });
  if (!status.ok()) return status;
  if (hint || active || bypass_cache) active_groups_.Remember(id, active);
  // The store can reject a successful callback. Publish neither its prefix nor its hint on failure.
  if (publish) {
    if (active)
      read_maps_.Publish(std::move(prefix));
    else
      read_maps_.Publish(snapshot, kytestore::SystemUtil::MonotonicMicros() - started);
  }
  unchanged = same;
  if (!same) out = std::move(snapshot);
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, "copying Blob read map"};
}
}  // namespace kyte::meta
