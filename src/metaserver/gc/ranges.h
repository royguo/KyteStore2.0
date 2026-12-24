#pragma once
#include <algorithm>

#include "metaserver/types.h"

namespace kyte::meta {
// Pure range algebra. Callers validate byte bounds before merging. All endpoints are exclusive.
class DiscardRanges {
 public:
  static void Merge(std::vector<BlobRange>& ranges) {
    std::sort(ranges.begin(), ranges.end(), [](auto a, auto b) { return a.offset < b.offset; });
    size_t count = 0;
    for (auto r : ranges) {
      if (!count || ranges[count - 1].offset + ranges[count - 1].length < r.offset)
        ranges[count++] = r;
      else {
        auto& last = ranges[count - 1];
        last.length = std::max(last.length, r.offset + r.length - last.offset);
      }
    }
    ranges.resize(count);
  }

  static bool Full(const SealedChunk& c) {
    return !c.discarded.empty() && !c.discarded.front().offset && c.discarded.front().length >= c.mapped_length;
  }

  // A tail cut contributes an implicit range. Include it before rounding, so independent
  // cuts and discards on opposite sides of a cluster boundary can complete one another.
  static std::vector<DiscardedPages> Clusters(const SealedChunk& c) {
    using namespace kytestore::protocol;
    std::vector<DiscardedPages> result;
    if (c.Hole() || c.plan.replica_type != ReplicaType::Replica || !c.mapped_length ||
        c.mapped_length > c.seal_length || c.seal_length > c.plan.capacity_bytes)
      return result;
    const auto project = [&](uint64_t start, uint64_t end) {
      const uint64_t first = start / kPayloadBytes + (start % kPayloadBytes != 0);
      const auto last = std::min(end / kPayloadBytes, DiscardedPages::InteriorPages(c.seal_length));
      // Physical page 0 is the Chunk header. Round inward in physical page coordinates.
      constexpr auto pages = kReclaimClusterPages;
      const auto from = (first + pages) / pages * pages;
      const auto to = (last + 1) / pages * pages;
      if (from < to) result.push_back({from - 1, to - from});
    };
    for (auto r : c.discarded) {
      const auto end = r.offset + r.length;
      if (end >= c.mapped_length) {
        project(r.offset, c.seal_length);
        return result;
      }
      project(r.offset, end);
    }
    if (c.mapped_length < c.seal_length) project(c.mapped_length, c.seal_length);
    return result;
  }
};
}  // namespace kyte::meta
