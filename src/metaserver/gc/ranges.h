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

  static bool Covers(std::span<const DiscardedPages> coverage, std::span<const DiscardedPages> ranges, uint64_t seal) {
    const auto limit = DiscardedPages::InteriorPages(seal);
    const auto n = kytestore::protocol::kReclaimClusterPages;
    size_t i = 0;
    uint64_t previous = 0;
    for (const auto r : ranges) {
      if (!r.count || r.first < previous || r.first >= limit || r.count > limit - r.first || (r.first + 1) % n ||
          r.count % n)
        return false;
      while (i < coverage.size() && coverage[i].first + coverage[i].count <= r.first) ++i;
      previous = r.first + r.count;
      if (i == coverage.size() || coverage[i].first > r.first || coverage[i].first + coverage[i].count < previous)
        return false;
    }
    return true;
  }

  // Both inputs are sorted full-cluster projections. Never replay the covered prefixes
  // of a newly joined interval. The output may include a gap between two older runs.
  static std::vector<DiscardedPages> Difference(std::span<const DiscardedPages> current,
                                                std::span<const DiscardedPages> issued) {
    std::vector<DiscardedPages> fresh;
    size_t i = 0;
    for (auto [first, count] : current) {
      const auto end = first + count;
      while (i < issued.size() && issued[i].first < end) {
        auto old = issued[i++];
        if (first < old.first) fresh.push_back({first, old.first - first});
        first = std::max(first, old.first + old.count);
      }
      if (first < end) fresh.push_back({first, end - first});
    }
    return fresh;
  }

  static bool Valid(const SealedChunk& c) {
    if (c.discarded.size() > SealedChunk::kMaxRanges || c.mapped_length > c.seal_length ||
        c.seal_length > c.plan.capacity_bytes)
      return false;
    uint64_t previous = 0;
    for (auto [start, size] : c.discarded) {
      if (!size || (previous && start <= previous) || start >= c.mapped_length || size > c.mapped_length - start)
        return false;
      previous = start + size;
    }
    return true;
  }

  static bool Full(const SealedChunk& c) {
    return !c.discarded.empty() && !c.discarded.front().offset && c.discarded.front().length >= c.mapped_length;
  }

  // A tail cut contributes an implicit range. Include it before rounding, so independent
  // cuts and discards on opposite sides of a cluster boundary can complete one another.
  static std::vector<DiscardedPages> Clusters(const SealedChunk& c) {
    using namespace kytestore::protocol;
    std::vector<DiscardedPages> result;
    if (c.Hole() || c.plan.replica_type != ReplicaType::Replica || !c.mapped_length || !Valid(c)) return result;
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
