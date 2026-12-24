#pragma once

#include <algorithm>
#include <array>
#include <map>
#include <set>
#include <tuple>

#include "storage/segment.h"

// These decisions consume only the supplied snapshot. The owner performs
// all storage access, measures time, and publishes a plan under its lease.
namespace neofs::gc {
inline constexpr unsigned kCatalogPages = 8;
inline constexpr unsigned kMaxRecords = 128;
inline constexpr unsigned kMaxDead = 32;
inline constexpr unsigned kPublicationBatch = 16;
inline constexpr unsigned kReleaseTurns = 16;
inline constexpr uint64_t kGrowthGraceMs = 3000;

struct DataSegment {
  SegmentId id{};        // Complete Data Blob identity.
  uint64_t end = 0;      // Stored bytes including reverse headers, excluding acknowledged holes.
  uint64_t live = 0;     // Referenced bytes including reverse headers. Must not exceed end.
  bool discard = false;  // A large gap can be reclaimed without reading the rest of this Blob.
};
struct Observation {
  SegmentId id{};      // Last foreground writer sampled for idle detection.
  uint64_t end = 0;    // End offset at the start of this quiet period.
  uint64_t since = 0;  // Sample time in milliseconds on the caller's clock.
};
struct DataWindow {
  Observation writer{};                      // Caller supplies the previous observation, then retains the new one.
  std::array<DataSegment, kMaxDead> dead{};  // Fully obsolete records in catalog order, bounded per turn.
  size_t count = 0;                          // Valid prefix of dead.
  DataSegment candidate{};                   // Lowest live fraction among eligible partial segments.
  size_t partial = 0;                        // Eligible partial segments in this window.
  bool deferred = false;                     // Recheck a growing writer even without further invalidation.
  bool Full() const { return count == dead.size(); }
  SegmentId Victim() const { return count ? SegmentId{} : candidate.id; }
  bool More() const { return Full() || partial > (count ? 0u : 1u); }
};

// Fold a catalog window without retaining each row. Dead segments win over
// copying. For partial segments, maximize obsolete bytes per byte of IO.
// Comparing live/end gives the same ordering without floating point ties.
inline void Consider(DataWindow& out, DataSegment row, SegmentId active, bool force, uint64_t now_ms) {
  if (out.Full()) return;
  if (!row.live) {
    out.dead[out.count++] = row;
    return;
  }
  const auto obsolete = row.end - row.live;
  if (!obsolete || (!row.discard && !force && obsolete < (row.end + 3) / 4)) return;
  if (!force && row.id == active && row.end >= kMaxRangeBytes) {
    auto& seen = out.writer;
    if (seen.id != row.id || seen.end != row.end) seen = {row.id, row.end, now_ms};
    // An adjusted clock must not strand garbage.
    if (now_ms >= seen.since && now_ms - seen.since < kGrowthGraceMs) {
      out.deferred = true;
      return;
    }
  }
  auto& best = out.candidate;
  if (!out.partial || __uint128_t(row.live) * best.end < __uint128_t(best.live) * row.end) best = row;
  ++out.partial;
}

// A natural metadata rotation already covered all retired data. Otherwise
// share one fenced publication until the window drains or the bound is hit.
enum class Publication { Wait, Checkpoint, Covered };
inline Publication Publish(uint64_t pending, bool drained, bool rotated) {
  if (!pending) return Publication::Wait;
  if (rotated) return Publication::Covered;
  return drained || pending >= kPublicationBatch ? Publication::Checkpoint : Publication::Wait;
}

// Sort descriptors only. Append a continuation of the preceding window
// first if it is contiguous. Never move a hole along with its neighbors.
template <class Rows, class Tail>
void OrderRelocations(Rows& rows, const Tail& tail) {
  auto before = [](const auto& a, const auto& b) { return std::tie(a.inode, a.index) < std::tie(b.inode, b.index); };
  if (!std::is_sorted(rows.begin(), rows.end(), before)) std::sort(rows.begin(), rows.end(), before);
  if (tail.length != kMaxFileBytes) return;
  auto first = std::find_if(rows.begin(), rows.end(),
                            [&](const auto& w) { return w.inode == tail.inode && w.index == tail.index + 1; });
  if (first == rows.end() || first == rows.begin()) return;
  auto last = first + 1;
  while (last != rows.end() && last->inode == tail.inode && last->index == (last - 1)->index + 1) ++last;
  std::rotate(rows.begin(), first, last);
}

inline constexpr uint64_t kCopyBudget = 4u << 20;
inline constexpr size_t kPageBudget = 256;
inline constexpr uint64_t kMinSavings = 1u << 20;
inline constexpr unsigned kSparseRatio = 8;
inline bool Rotate(uint64_t tail, uint64_t live, size_t pages) {
  return tail >= (64u << 20) && live <= kCopyBudget && pages <= kPageBudget;
}

struct MetaSegment {
  uint64_t live = 0;  // Reachable bytes stored in this source.
  uint64_t move = 0;  // Cost in bytes including dependent page rewrites.
  size_t pages = 0;   // Upper bound on affected pages.
  uint64_t size = 0;  // Published length in bytes.
};
struct MetaPlan {
  std::set<SegmentId> keep;  // Candidate references. The writer rechecks the post-copy closure before publication.
  uint64_t sparse = 0;       // Optional evacuations in addition to mandatory rollover.
};

// The fits predicate includes the caller's exact stripe framing. Empty keep
// selects a dense rewrite if a segmented checkpoint would exceed capacity.
inline MetaPlan Retain(const std::map<SegmentId, MetaSegment>& usage, uint64_t projected, size_t segments,
                       bool keep_contents, auto fits) {
  MetaPlan result;
  auto& keep = result.keep;
  for (const auto& [id, _] : usage) keep.insert(id);
  if (keep_contents) return result;
  if (!keep.empty() && keep.size() >= segments) {
    auto victim = std::min_element(usage.begin(), usage.end(),
                                   [](const auto& a, const auto& b) { return a.second.move < b.second.move; });
    projected += victim->second.move;
    keep.erase(victim->first);
  }
  if (!fits(projected)) return {};
  std::vector<SegmentId> candidates;
  for (auto id : keep) {
    const auto& u = usage.at(id);
    if (u.live <= u.size / kSparseRatio && u.size - u.live >= kMinSavings) candidates.push_back(id);
  }
  std::sort(candidates.begin(), candidates.end(), [&](SegmentId a, SegmentId b) {
    const auto& x = usage.at(a);
    const auto& y = usage.at(b);
    if (x.size - x.live == y.size - y.live) return a < b;
    return x.size - x.live > y.size - y.live;
  });
  uint64_t bytes = kCopyBudget;
  size_t pages = kPageBudget;
  for (auto id : candidates) {
    const auto& u = usage.at(id);
    if (u.move > bytes || u.pages > pages || !fits(projected + u.move)) continue;
    bytes -= u.move;
    pages -= u.pages;
    projected += u.move;
    keep.erase(id);
    ++result.sparse;
  }
  return result;
}
}  // namespace neofs::gc
