#include <cstdio>

#include "gc/cleaner.h"

namespace neofs::gc {
// An optional offline check during owner recovery. Derive liveness directly
// from both address-bearing tables before publishing a head that allows GC.
// The scratch map scales with Data Blobs, never with the number of files.
Status VerifyCatalog(Journal& journal, const Config& config) {
  // Walk the catalog first. Every address must refer to bytes outside its
  // retired ranges, and the exact live budget must be consumed at the end.
  std::map<SegmentId, UsageRecord> totals;
  auto bad = []() { return Error(KYTESTORE_CORRUPTION); };
  auto& pages = journal.Pages();
  // Extents and inodes are in the same ID order. Keep only one inode
  // leaf while checking that runs are disjoint and stop at or below EOF.
  InodeUsage verified;
  Page inodes;
  auto owner = pages.end();
  Inode previous = 0;
  uint64_t end = 0, size = 0;
  for (auto table : {kDataCatalog, kInodes, kExtents}) {
    for (auto it = pages.lower_bound({table, {}}); it != pages.end() && it->first.directory == table; ++it) {
      Page scratch;
      PageView view;
      auto s = journal.View(it->first, scratch, view);
      if (!s.ok()) return s;
      // Looking up an owner below may invalidate a borrowed extent page.
      if (table == kExtents) view.CopyTo(scratch);
      const auto& rows = table == kExtents ? scratch : view.Rows(scratch);
      for (auto& [key, row] : rows) {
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
        FileExtent p;
        if (table == kInodes) {
          File f;
          if (sub || !f.Decode(bytes)) return bad();
          if (f.nlink) {
            ++verified.files;
            verified.bytes += f.size;
          }
          if (!f.first.length) continue;
          p = f.first;
        } else {
          if (previous != key.rank) {
            auto pos = NumberKey(key.rank);
            auto leaf = journal.Range(kInodes, pos);
            if (leaf == pages.end()) return bad();
            if (leaf != owner) {
              owner = leaf;
              inodes = {};
              PageView image;
              s = journal.View(owner->first, inodes, image);
              if (!s.ok()) return s;
              image.CopyTo(inodes);
            }
            auto inode = inodes.find(pos);
            File f;
            if (inode == inodes.end() || !f.Decode(std::get<std::string>(inode->second.data))) return bad();
            previous = key.rank;
            end = f.first.End();
            size = f.size;
          }
          if (!sub || sub < end || !p.Decode(sub, bytes) || !p.Fits(size)) return bad();
          end = p.End();
        }
        auto found = totals.find(p.segment);
        if (found == totals.end()) return bad();
        auto& budget = found->second;
        const auto start = p.offset - kDataHeader;
        if (start + p.Stored() > budget.end || p.Stored() > budget.live ||
            budget.gaps.Intersects(start, start + p.Stored()))
          return bad();
        budget.live -= p.Stored();
      }
    }
  }
  // Full verification already visits every inode. An advisory gauge
  // discrepancy must never block recovery of otherwise valid file data.
  if (verified.files != journal.inodes.files || verified.bytes != journal.inodes.bytes) {
    std::fprintf(stderr, "NeoFS space_rebuild namespace=%u shard=%u recorded_files=%lu verified_files=%lu\n",
                 config.options.namespace_id, config.shard, journal.inodes.files, verified.files);
    journal.inodes = verified;
  }
  for (auto& [_, u] : totals)
    if (u.live) return bad();
  return {};
}
}  // namespace neofs::gc
