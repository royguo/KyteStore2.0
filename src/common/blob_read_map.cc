#include <algorithm>

#include "metaserver/blob_validation.h"
#include "protocol/uaw_redo.h"

namespace kyte::meta {
Status BlobValidation::ValidatePlan(const ChunkPlan& p) {
  const bool ec = IsEc(p.replica_type);
  const unsigned k = p.ec.data_units, m = p.ec.parity_units;
  const size_t count = Slots(p.replica_type, p.ec, p.replica_count);
  if (!count || !p.key.chunk_id || !p.writer_epoch || !p.capacity_bytes || !p.unit_capacity_bytes ||
      p.replicas.size() != count ||
      (ec && (!ValidEc(p.ec, p.replica_type) || p.layout_version != EcLayoutVersion(p.replica_type) ||
              !p.packet_bytes || p.ec.stripe_size_bytes != uint64_t(k) * p.packet_bytes)))
    return {KYTESTORE_PROTOCOL_ERROR, "invalid group geometry"};
  for (size_t i = 0; i < count; ++i) {
    const auto& r = p.replicas[i];
    auto role = !ec ? UnitRole::Replica : i < k ? UnitRole::Data : i < k + m ? UnitRole::Parity : UnitRole::Redo;
    size_t ordinal = !ec || i < k ? i : i < k + m ? i - k : i - k - m;
    if (r.slot != i || r.ordinal != ordinal || r.role != role || !r.unit_chunk_id || !r.target.Valid() ||
        r.endpoint.ip.size() > kytestore::ChunkServerEndpoint::kMaxHostBytes)
      return {KYTESTORE_PROTOCOL_ERROR, "invalid physical unit"};
  }
  return {};
}
unsigned ReadMapInfo::Slots() const noexcept { return BlobValidation::Slots(replica_type, ec, replica_count); }

bool BlobReadMap::Valid(BlobId expected) const noexcept {
  const auto slots = info.Slots();
  if (!slots || (BlobValidation::IsEc(info.replica_type) && !BlobValidation::ValidEc(info.ec, info.replica_type)) ||
      !info.map_version || !BlobValidation::ValidId(expected) || info.blob.high != expected.high ||
      info.blob.low != expected.low || !info.ValidRange() || blocks.empty() != (info.first == info.eof))
    return false;
  uint64_t previous = 0;
  bool first = true;
  for (const auto& b : blocks) {
    if (b.groups.empty() || b.groups.size() > ReadMapBlock::kMaxGroups ||
        (&b != &blocks.back() && b.groups.size() != ReadMapBlock::kMaxGroups) ||
        b.chunk_ids.size() != b.groups.size() * slots || b.target_indices.size() != b.chunk_ids.size() ||
        b.unique_ids.size() != b.chunk_ids.size() || b.targets.size() > b.chunk_ids.size())
      return false;
    for (const auto& target : b.targets)
      if (!target.target.Valid() || target.endpoint.ip.size() > kytestore::ChunkServerEndpoint::kMaxHostBytes)
        return false;
    for (const auto& g : b.groups) {
      if (!g.group_id || (first ? g.start != info.first : g.start <= previous) || g.start >= info.eof) return false;
      previous = g.start;
      first = false;
    }
    const auto next = &b + 1;
    if (next != blocks.data() + blocks.size() && next->groups.empty()) return false;
    const auto block_end = next == blocks.data() + blocks.size() ? info.eof : next->groups.front().start;
    auto stop = b.groups.front().start;
    for (const auto& r : b.discarded) {
      if (info.replica_type != ReplicaType::Replica || !r.length || r.offset < stop || r.offset >= block_end ||
          r.length > block_end - r.offset)
        return false;
      stop = r.offset + r.length;
    }
    int last_tail = -1;
    for (const auto& t : b.tails) {
      if (info.replica_type != ReplicaType::EcUaw || t.group_index >= b.groups.size() || t.group_index <= last_tail ||
          !t.placement || !t.epoch || !t.version || t.protected_end <= t.parity_prefix ||
          t.protected_end - t.parity_prefix >= info.ec.stripe_size_bytes ||
          t.parity_prefix % info.ec.stripe_size_bytes ||
          !protocol::UawRedo::ValidWindow(info.ec, t.redo_start, t.redo_end) || t.digest == Digest{})
        return false;
      last_tail = t.group_index;
    }
    for (size_t i = 0; i < b.chunk_ids.size(); ++i) {
      const auto index = i / slots;
      const auto& group = b.groups[index];
      if (!b.chunk_ids[i]) {
        const auto end = index + 1 == b.groups.size() ? block_end : b.groups[index + 1].start;
        auto hole = std::lower_bound(b.discarded.begin(), b.discarded.end(), group.start,
                                     [](auto r, auto start) { return r.offset < start; });
        if (group.eligible_slots || b.unique_ids[i] || hole == b.discarded.end() || hole->offset != group.start ||
            hole->length != end - group.start)
          return false;
      } else if (b.target_indices[i] >= b.targets.size() ||
                 (!b.unique_ids[i] && (group.eligible_slots & (UINT64_C(1) << (i % slots)))))
        return false;
    }
  }
  return true;
}

size_t ReadSlice::Position(kytestore::EcLayout ec, uint64_t local, uint64_t available) noexcept {
  offset = local;
  length = available;
  if (!ec.data_units) return 0;
  const uint32_t packet = ec.stripe_size_bytes / ec.data_units;
  offset = local / ec.stripe_size_bytes * packet + local % packet;
  length = std::min<uint64_t>(length, packet - local % packet);
  return (local % ec.stripe_size_bytes) / packet;
}

bool ReadSlice::Discarded(uint64_t at, uint64_t bytes) const noexcept {
  const uint64_t begin = block ? at : at - group_start;
  const uint64_t n = std::min(bytes, group_end - at);
  auto r = std::lower_bound(discarded.begin(), discarded.end(), begin,
                            [](auto range, auto pos) { return range.offset + range.length <= pos; });
  return n && r != discarded.end() && r->offset < begin + n;
}

ReadSlice BlobReadMap::Locate(uint64_t at, uint64_t length) const {
  if (at < info.first || at >= info.eof) return {};
  // Valid() guarantees strictly increasing starts. Estimate the index for
  // uniform appends, but check both bounds before using it. Early seals and
  // truncations can change the stride anywhere in the map.
  const auto upper = [at](const auto& entries, auto start) {
    if (entries.size() == 1) return entries.end();
    const auto first = start(entries.front());
    const auto guess = (at - first) / (start(entries[1]) - first);
    if (guess < entries.size() && start(entries[guess]) <= at &&
        (guess + 1 == entries.size() || at < start(entries[guess + 1])))
      return entries.begin() + guess + 1;
    return std::upper_bound(entries.begin() + 1, entries.end(), at,
                            [&](uint64_t pos, const auto& entry) { return pos < start(entry); });
  };
  const auto next_block = upper(blocks, [](const ReadMapBlock& b) { return b.groups.front().start; });
  const auto& block = *std::prev(next_block);
  const auto next = upper(block.groups, [](const ReadGroup& g) { return g.start; });
  const auto group = std::prev(next);
  const uint64_t end = next != block.groups.end()   ? next->start
                       : next_block != blocks.end() ? next_block->groups.front().start
                                                    : info.eof;
  ReadSlice slice;
  slice.slot = slice.Position(info.ec, at - group->start, std::min(length, end - at));
  slice.group_start = group->start;
  slice.group_end = end;
  slice.group_id = group->group_id;
  slice.eligible_slots = group->eligible_slots;
  slice.block = &block;
  const auto group_index = group - block.groups.begin();
  slice.base = group_index * info.Slots();
  if (!block.discarded.empty()) [[unlikely]] {
    slice.discarded = block.discarded;
    if (!block.chunk_ids[slice.base]) return slice;  // Explicit hole has no physical source.
  }
  if (!block.tails.empty()) {
    auto t = std::lower_bound(block.tails.begin(), block.tails.end(), group_index,
                              [](const ReadTail& tail, size_t index) { return tail.group_index < index; });
    if (t != block.tails.end() && t->group_index == group_index) slice.tail = *t;
  }
  const auto unit = slice.Source(slice.slot);
  slice.target = &unit.target;
  slice.endpoint = &unit.endpoint;
  slice.chunk_id = unit.id;
  return slice;
}
}  // namespace kyte::meta
