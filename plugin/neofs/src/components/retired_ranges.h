#pragma once

#include <algorithm>
#include <cstdint>
#include <span>
#include <vector>

namespace neofs::components {
// Bounded gaps in an append-only address space. Never join across even
// one unretired byte. A large gap may describe physically missing data.
template <size_t Limit, uint64_t PinBytes = UINT64_MAX>
class RetiredRanges {
 public:
  struct Interval {
    uint64_t start = 0;  // Inclusive byte offset.
    uint64_t end = 0;    // Exclusive byte offset.
    uint64_t Size() const { return end - start; }
    bool operator==(const Interval&) const = default;
  };
  std::span<const Interval> Entries() const { return ranges_; }
  bool Intersects(uint64_t start, uint64_t end) const {
    auto it = std::partition_point(ranges_.begin(), ranges_.end(), [start](auto r) { return r.end <= start; });
    return start < end && it != ranges_.end() && it->start < end;
  }
  bool Add(uint64_t start, uint64_t end) {
    if (start >= end) return false;
    // The on-disk decoder and sequential releases normally append in order.
    auto it = ranges_.end();
    if (!ranges_.empty() && ranges_.back().end >= start) {
      it = std::partition_point(ranges_.begin(), ranges_.end(), [start](auto r) { return r.end < start; });
      if (it->end == start) {
        auto next = it + 1;
        if (next != ranges_.end() && next->start < end) return false;
        it->end = end;
        if (next != ranges_.end() && next->start == end) {
          it->end = next->end;
          ranges_.erase(next);
        }
        return true;
      }
      if (it->start < end) return false;
      if (it->start == end) {
        it->start = start;
        return true;
      }
    }
    auto added = ranges_.insert(it, {start, end});
    if (ranges_.size() > Limit) {
      // Keep the newest run on ties. Sequential frees can grow it later.
      auto smallest = added;
      for (auto p = ranges_.begin(); p != ranges_.end(); ++p)
        if (p->Size() < smallest->Size() || (smallest == added && p->Size() == smallest->Size())) smallest = p;
      // A new disjoint run can be forgotten before anyone observes it.
      // Existing protected runs can grow or coalesce, but never disappear.
      ranges_.erase(smallest->Size() >= PinBytes ? added : smallest);
    }
    return true;
  }
  // Skip known gaps at the cursor. Only shorten a sequential read for a
  // large gap, as an extra RPC can cost more than a few skipped bytes.
  Interval Window(uint64_t offset, uint64_t end, uint64_t budget, uint64_t min_gap) const {
    if (offset >= end) return {end, end};
    for (auto r : Entries()) {
      if (offset >= r.end) continue;
      if (offset >= r.start)
        offset = r.end;
      else if (r.Size() >= min_gap) {
        end = r.start;
        break;
      }
    }
    return {offset, offset + std::min(budget, end - offset)};
  }

 private:
  // Clean segments are the common case. The startup audit keeps one set
  // per segment, so avoid reserving the maximum for every catalog row.
  std::vector<Interval> ranges_{};  // Sorted, disjoint and non-touching.
};
}  // namespace neofs::components
