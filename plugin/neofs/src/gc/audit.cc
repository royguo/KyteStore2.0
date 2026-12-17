#include "gc/cleaner.h"

namespace neofs {
// An optional offline check during owner recovery. Derive liveness directly
// from both address-bearing tables before publishing a head that allows GC.
// The scratch map scales with Data Blobs, never with the number of files.
Status VerifyCatalog(Journal& journal, const Config& config) {
  // Walk the catalog first. Every address must refer to bytes outside its
  // retired ranges, and the exact live budget must be consumed at the end.
  std::map<SegmentId, UsageRecord> totals;
  auto bad = []() { return Error(KYTESTORE_CORRUPTION); };
  auto& pages = journal.Pages();
  for (auto table : {kDataCatalog, kInodes, kExtents}) {
    for (auto it = pages.lower_bound({table, {}}); it != pages.end() && it->first.directory == table; ++it) {
      Page scratch;
      PageView view;
      auto s = journal.View(it->first, scratch, view);
      if (!s.ok()) return s;
      for (auto& [key, row] : view.Rows(scratch)) {
        if (!NumericKey(key.name) || !row.embedded) return bad();
        auto sub = NumberAt(key.name, 9);
        auto& bytes = std::get<std::string>(row.data);
        if (table == kDataCatalog) {
          UsageRecord u;
          if (!u.Decode(bytes) || u.end > config.capacity) return bad();
          SegmentId id{sub, key.rank};
          if (!id.high || !id.low || !totals.emplace(id, u).second) return bad();
          continue;
        }
        if (!Sequence(key.rank) || Sequence(key.rank) >= journal.Next() || IsStriped(key.rank) ||
            static_cast<uint16_t>(key.rank) != config.shard)
          return bad();
        Payload p;
        if (table == kInodes) {
          File f;
          if (sub || !f.Decode(bytes)) return bad();
          if (!f.first.length) continue;
          p = f.first;
        } else if (!sub || sub > INT64_MAX / kMaxFileBytes || !DecodeAddress(bytes, p))
          return bad();
        auto found = totals.find(p.segment);
        if (found == totals.end()) return bad();
        auto& budget = found->second;
        if (p.offset + p.length > budget.end || p.length + kDataHeader > budget.live ||
            budget.gaps.Intersects(p.offset - kDataHeader, p.offset + p.length))
          return bad();
        budget.live -= kDataHeader + p.length;
      }
    }
  }
  for (auto& [_, u] : totals)
    if (u.live) return bad();
  return {};
}
}  // namespace neofs
