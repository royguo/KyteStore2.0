#include <algorithm>

#include "journal.h"
#include "storage/reads.h"

namespace neofs::test {
size_t RawJournal::Entries(Index::const_iterator it) const {
  if (auto p = dirty_.find(it->first); p != dirty_.end()) return p->second.size();
  if (auto p = deltas_.find(it->first); p != deltas_.end()) return p->second.image.size();
  return it->second.entries;
}
Status RawJournal::VisitBatch(std::span<Index::const_iterator> keys, const Visitor& consume) {
  // A fill in one window could evict a hit needed in the next. Resolve resident pages
  // before any I/O, copying results out while their images are still valid. Keep
  // cursor-ordered scans on Visit, which already checks all hits within one window.
  // A fully resident read needs neither extent sorting nor per-window scratch.
  if (cache_.Bytes() || !deltas_.empty() || !dirty_.empty()) {
    size_t misses = 0;
    for (auto it : keys) {
      const auto& key = it->first;
      if (auto staged = dirty_.find(key); staged != dirty_.end())
        consume(key, staged->second);
      else if (auto resident = GetPage(key, PageAccess::Demand)) {
        ++stats_.page_hits;
        consume(key, resident);
      } else
        keys[misses++] = it;
    }
    keys = keys.first(misses);
  }
  if (keys.empty()) return {};
  // Order the full set before cutting windows so neighboring images can share a read.
  std::sort(keys.begin(), keys.end(), [](const auto& a, const auto& b) {
    return std::tie(a->second.segment, a->second.offset) < std::tie(b->second.segment, b->second.offset);
  });
  return Visit(keys, consume);
}
Status RawJournal::Visit(std::span<const Index::const_iterator> keys, const Visitor& consume, PageAccess access) {
  while (!keys.empty()) {
    auto window = keys.first(std::min<size_t>(config_.read_window, keys.size()));
    keys = keys.subspan(window.size());
    if (window.size() == 1 && access == PageAccess::Demand) {
      Page scratch;
      PageView current;
      const auto& key = window.front()->first;
      auto s = View(key, scratch, current);
      if (!s.ok()) return s;
      consume(key, current);
      continue;
    }
    struct Slot {
      PageView hit;      // Borrowed until the cache is updated after the entire window.
      size_t range = 0;  // Physical extent index within this page's Blob.
      Page decoded;      // Temporary decoded page, admitted to the cache only after all visits.
    };
    std::vector<Slot> slots(window.size());
    std::map<SegmentId, std::vector<size_t>> misses;
    for (size_t i = 0; i < window.size(); ++i) {
      const auto& [key, loc] = *window[i];
      auto& slot = slots[i];
      if (auto changed = dirty_.find(key); changed != dirty_.end())
        slot.hit = changed->second;
      else if (auto resident = GetPage(key, access)) {
        ++stats_.page_hits;
        slot.hit = resident;
      } else {
        ++stats_.page_reads;
        misses[loc.segment].push_back(i);
      }
    }
    auto start = misses.empty() ? 0 : Micros();
    std::vector<SegmentRead> reads;
    reads.reserve(misses.size());
    for (auto& [id, order] : misses) {
      auto at = [&](size_t i) -> const Location& { return window[i]->second; };
      std::sort(order.begin(), order.end(), [&](auto a, auto b) { return at(a).offset < at(b).offset; });
      auto& ranges = reads.emplace_back(Source(id)).ranges;
      ranges.reserve(order.size());
      // A sparse MultiPRead may still dispatch a separate RPC per range. Merge adjacent records
      // explicitly. Always absorb one item header, even when the compact leaf is under 40 bytes.
      for (auto i : order) {
        const auto& loc = window[i]->second;
        if (!ranges.empty()) {
          auto& last = ranges.back();
          auto end = last.offset + last.length;
          if (loc.offset < end) return Corrupt();
          auto gap = loc.offset - end;
          if (gap <= std::max<size_t>(kItemHeader, loc.bytes / 8)) {
            slots[i].range = ranges.size() - 1;
            stats_.gap_bytes += gap;
            last.length += gap + loc.bytes;
            continue;
          }
        }
        slots[i].range = ranges.size();
        ranges.push_back({loc.offset, loc.bytes, nullptr});
      }
      ++stats_.read_calls;
      stats_.read_ranges += ranges.size();
    }
    auto s = ReadSegments(helpers_, config_.read_parallelism, reads);
    if (!s.ok()) return s;
    size_t source = 0;
    for (const auto& [id, order] : misses) {
      const auto& ranges = reads[source++].ranges;
      for (auto i : order) {
        const auto& loc = window[i]->second;
        const auto& range = ranges[slots[i].range];
        auto bytes = std::string_view(*range.out).substr(loc.offset - range.offset, loc.bytes);
        s = CheckPage(window[i]->first, loc, bytes, slots[i].decoded);
        if (!s.ok()) return s;
      }
    }
    if (!misses.empty()) stats_.read_us += Micros() - start;
    // Logical directory order differs from physical extent order. Never expose physical order to a cursor.
    for (size_t i = 0; i < window.size(); ++i) {
      auto& slot = slots[i];
      consume(window[i]->first, slot.hit ? slot.hit : PageView(slot.decoded));
    }
    for (size_t i = 0; i < window.size(); ++i)
      if (!slots[i].hit) Remember(window[i]->first, slots[i].decoded);
  }
  return {};
}
}  // namespace neofs::test
