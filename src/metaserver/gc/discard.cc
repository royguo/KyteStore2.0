#include "metaserver/gc/ranges.h"
#include "metaserver/service.h"

namespace kyte::meta {
namespace {
void RegisterTrim(Transaction& tx, const SealedChunk& c) {
  if (!DiscardRanges::Clusters(c).empty()) tx.Put({Table::PendingTrim, c.plan.key.chunk_id}, c.seal_revision);
}
}  // namespace

// Preserve the logical ordinal and extent, but give the empty mapping a fresh identity.
// Physical cleanup remains bound to the old Group, including after an immediate tail rewrite.
void Service::ReplaceWithHole(Transaction& tx, GroupRecord& g) {
  const auto& c = g.chunk;
  GroupRecord hole;
  hole.blob = g.blob;
  hole.chunk.plan = c.plan;
  hole.chunk.plan.key.chunk_id = ids_.TakeInTransaction(tx, IdKind::Chunk);
  hole.chunk.plan.replicas.clear();
  hole.confirmed = c.mapped_length;
  hole.MarkSealed(c.mapped_length, tx.NowMicros());
  hole.chunk.eligible_slots = 0;
  hole.chunk.discarded.push_back({0, c.mapped_length});
  Save(tx, hole);
  tx.Put({Table::Mapping, g.blob.low, c.plan.blob_start}, hole.chunk.plan.key.chunk_id);
  if (!g.incidents.empty() || std::ranges::any_of(g.delete_revisions, [](uint64_t r) { return r != 0; })) {
    Retire(tx, g, true);
  } else {
    g.state = GroupState::Detached;
    Save(tx, g);
    tx.Put({Table::Detached, g.blob.low, c.plan.key.chunk_id}, c.plan.key.chunk_id);
  }
}

void Service::ClipGroup(Transaction& tx, GroupRecord& g, uint64_t keep) {
  auto& c = g.chunk;
  const bool hole = c.Hole();
  c.mapped_length = keep;
  auto& ranges = c.discarded;
  while (!ranges.empty() && ranges.back().offset >= keep) ranges.pop_back();
  if (!ranges.empty()) ranges.back().length = std::min(ranges.back().length, keep - ranges.back().offset);
  if (!hole && DiscardRanges::Full(c)) return ReplaceWithHole(tx, g);
  RegisterTrim(tx, c);
  Save(tx, g);
}

Status Service::DiscardBlob(const Mutation& m, BlobId id, uint64_t version, std::span<const BlobRange> input,
                            Decision<AdoptedEnd>& out) {
  out = {};
  if (!version || input.empty() || input.size() > KYTESTORE_BLOB_DISCARD_MAX_RANGES)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid discard batch"};
  for (auto r : input)
    if (!r.length || r.length > UINT64_MAX - r.offset) return {KYTESTORE_INVALID_ARGUMENT, "invalid discard range"};
  std::vector<BlobRange> ranges(input.begin(), input.end());
  DiscardRanges::Merge(ranges);
  return Decide(m, MutationMethod::DiscardBlob, id.low, Arguments().Add(id).Add(version).Add(input), out,
                [&](Transaction& tx, Change& change) -> Status {
                  BlobRecord b;
                  auto s = Load(tx, id, b);
                  if (!s.ok()) return s;
                  auto& state = b.state;
                  if (version != state.map_version) return {KYTESTORE_CONFLICT, "discard mapping changed"};
                  if (b.pending || b.recovering) return {KYTESTORE_BUSY, "another decision is pending"};
                  if (state.replica_type != ReplicaType::Replica)
                    return {KYTESTORE_UNSUPPORTED, "discard requires replicas"};
                  const uint64_t end = ranges.back().offset + ranges.back().length;
                  if (ranges.front().offset < state.first_valid_offset || end > state.CapacityEnd())
                    return {KYTESTORE_OUT_OF_RANGE, "discard outside retained Blob"};
                  if (end > state.sealed_prefix_end)
                    return b.active || !b.grants.empty() ? Status{KYTESTORE_BUSY, "discard requires sealed Groups"}
                                                         : Status{KYTESTORE_OUT_OF_RANGE, "discard past EOF"};

                  // Walk only the affected Groups. All ranges, map revision and receipt commit together.
                  bool changed = false;
                  size_t i = 0;
                  uint64_t at = ranges[0].offset;
                  for (size_t n = 0; i < ranges.size(); ++n) {
                    if (n == 16) return {KYTESTORE_REQUEST_TOO_LARGE, "discard touches more than 16 Groups"};
                    const auto row = tx.Range({Table::Mapping, id.low}, {Table::Mapping, id.low, at}, 1, true);
                    if (row.empty()) return {KYTESTORE_CORRUPTION, "missing discard mapping"};
                    const auto start = row.front().first.index;
                    const auto key = std::get<uint64_t>(row.front().second);
                    auto g = Group(tx, key);
                    auto& c = g.chunk;
                    if (g.blob.high != id.high || g.blob.low != id.low || g.state != GroupState::Sealed ||
                        c.plan.key.chunk_id != key || c.plan.blob_start != start ||
                        c.plan.replica_type != ReplicaType::Replica || !c.seal_revision ||
                        c.mapped_length > state.sealed_prefix_end - start || at - start >= c.mapped_length ||
                        c.mapped_length > c.seal_length || c.seal_length > c.plan.capacity_bytes)
                      return {KYTESTORE_CORRUPTION, "invalid discard mapping"};
                    const auto stop = start + c.mapped_length;
                    auto merged = c.discarded;
                    while (i < ranges.size() && at < stop) {
                      const auto last = ranges[i].offset + ranges[i].length;
                      merged.push_back({at - start, std::min(stop, last) - at});
                      if (last > stop) {
                        at = stop;
                        break;
                      }
                      if (++i < ranges.size()) at = ranges[i].offset;
                    }
                    DiscardRanges::Merge(merged);
                    if (merged.size() > SealedChunk::kMaxRanges)
                      return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "too many discarded intervals"};
                    if (std::ranges::equal(merged, c.discarded,
                                           [](auto a, auto z) { return a.offset == z.offset && a.length == z.length; }))
                      continue;
                    changed = true;
                    const auto previous = DiscardRanges::Clusters(c);
                    c.discarded = std::move(merged);
                    if (DiscardRanges::Full(c)) {
                      if (b.owner && !b.active && stop == state.sealed_prefix_end)
                        return {KYTESTORE_BUSY, "discard would replace a writer predecessor"};
                      ReplaceWithHole(tx, g);
                    } else {
                      if (previous != DiscardRanges::Clusters(c)) RegisterTrim(tx, c);
                      Save(tx, g);
                    }
                  }
                  if (changed) {
                    ++state.map_version;
                    Save(tx, b);
                  }
                  change.value = AdoptedEnd{state.published_end, state.map_version};
                  return {};
                });
}
}  // namespace kyte::meta
