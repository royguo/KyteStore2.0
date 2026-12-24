#include "index/extent_index.h"

#include <iterator>
#include <set>

namespace neofs {
static Status InvalidExtent() { return Error(KYTESTORE_CORRUPTION); }

Status ExtentIndex::Seek(Journal& journal, Inode id, const FileExtent& first, uint64_t size, uint64_t start, bool data,
                         uint64_t& result) {
  if (start >= size) return Error(KYTESTORE_NOT_FOUND);
  if (first.block || !first.Fits(size)) return InvalidExtent();
  // Data can start in the middle of an allocated run. For a hole we
  // must continue across logically adjacent runs, even in different Blobs.
  uint64_t cursor = start;
  if (cursor < first.length) {
    if (data) {
      result = cursor;
      return {};
    }
    cursor = first.length;
  }
  // Block zero is always described by the inode. The next indexed run
  // can only start at a block boundary beyond that first extent.
  const uint64_t earliest = std::max<uint64_t>(1, first.End()) * kMaxFileBytes;
  if (!data && (cursor == size || cursor < earliest)) {
    result = cursor;
    return {};
  }

  // Seek straight to the leaf containing the predecessor of the requested
  // block. Hold only one decoded leaf even for a highly fragmented file.
  Tables tables(journal, Tables::Access::Scan);
  uint64_t from = std::max<uint64_t>(1, cursor / kMaxFileBytes), floor = 0;
  std::string value;
  auto prior = tables.Floor(id, from, floor, value);
  if (prior.ok())
    from = floor;
  else if (prior.code != KYTESTORE_NOT_FOUND)
    return prior;
  uint64_t next = first.End();
  for (;;) {
    std::vector<std::pair<uint64_t, std::string>> rows;
    if (auto s = tables.Scan(kExtents, id, from, rows, kMaxBatch); !s.ok()) return s;
    for (auto& [block, bytes] : rows) {
      FileExtent run;
      if (!block || block < next || !run.Decode(block, bytes) || !run.Fits(size)) return InvalidExtent();
      next = run.End();
      const uint64_t begin = block * kMaxFileBytes;
      const uint64_t end = begin + run.length;
      if (end <= cursor) continue;
      if (data || begin > cursor) {
        result = data ? std::max(cursor, begin) : cursor;
        return {};
      }
      cursor = end;
      // A short physical record cannot have a successor inside its block.
      if (cursor == size || cursor % kMaxFileBytes) {
        result = cursor;
        return {};
      }
    }
    if (rows.size() < kMaxBatch) break;
    from = rows.back().first + 1;
  }
  if (data) return Error(KYTESTORE_NOT_FOUND);
  result = cursor;
  return {};
}

Status ExtentIndex::Find(const FileExtent& first, uint64_t block, FileExtent& result) {
  result = {};
  if (first.Contains(block)) {
    result = first;
    return {};
  }
  if (!block) return {};
  uint64_t start;
  std::string bytes;
  auto s = tables_.Floor(id_, block, start, bytes);
  if (s.code == KYTESTORE_NOT_FOUND) return {};
  if (!s.ok()) return s;
  FileExtent candidate;
  if (!start || start < first.End() || !candidate.Decode(start, bytes)) return InvalidExtent();
  if (candidate.Contains(block)) result = candidate;
  return {};
}

Status ExtentIndex::Set(FileExtent& first, const FileExtent& extent) {
  if (extent.block) return tables_.Put(kExtents, id_, extent.block, extent.Encode());
  first = extent;
  return {};
}

Status ExtentIndex::Cut(FileExtent& first, uint64_t begin, uint64_t end, std::vector<FileExtent>& removed) {
  if (begin >= end) return {};
  auto cut = [&](FileExtent old) -> Status {
    const auto left = std::max(begin, old.block);
    const auto right = std::min(end, old.End());
    if (left >= right) return InvalidExtent();
    removed.push_back(old.Slice(left, right));
    Status s;
    if (old.block < left)
      s = Set(first, old.Slice(old.block, left));
    else if (!old.block)
      first = {};
    else
      s = tables_.Drop(kExtents, id_, old.block);
    if (s.ok() && right < old.End()) s = Set(first, old.Slice(right, old.End()));
    return s;
  };

  // A cut beginning inside an extent must include its preceding start.
  // Avoid touching a second page for a replacement wholly inside one run.
  if (begin < first.End()) {
    auto next = first.End();
    auto s = cut(first);
    if (!s.ok()) return s;
    begin = next;
  } else if (begin > first.End()) {
    FileExtent prior;
    auto s = Find(first, begin, prior);
    if (!s.ok()) return s;
    if (prior.length) {
      s = cut(prior);
      if (!s.ok()) return s;
      begin = prior.End();
    }
  }
  if (begin >= end || end <= 1) return {};
  std::vector<std::pair<uint64_t, std::string>> rows;
  auto s = tables_.Scan(kExtents, id_, std::max<uint64_t>(1, begin), rows, SIZE_MAX, end - 1);
  if (!s.ok()) return s;
  for (auto& [start, bytes] : rows) {
    FileExtent old;
    if (start < begin || !old.Decode(start, bytes)) return InvalidExtent();
    s = cut(old);
    if (!s.ok()) return s;
    begin = old.End();
  }
  return {};
}

Status ExtentIndex::Drain(FileExtent& first, uint64_t size, size_t limit, std::vector<FileExtent>& removed,
                          bool& complete) {
  // One long run costs one usage update, regardless of the number of data
  // blocks. Bound scattered catalog reads separately from extent tombstones.
  constexpr size_t kMaxCatalogRows = 64;
  if (!limit || limit == SIZE_MAX || !removed.empty() || first.block || !first.Fits(size)) return InvalidExtent();
  complete = true;
  std::set<SegmentId> sources;
  auto next = first.End();
  if (first.length) {
    removed.push_back(first);
    sources.insert(first.segment);
    first = {};
  }
  std::vector<std::pair<uint64_t, std::string>> rows;
  if (auto s = tables_.Scan(kExtents, id_, 0, rows, limit - removed.size() + 1); !s.ok()) return s;
  for (const auto& [block, bytes] : rows) {
    FileExtent run;
    if (!block || block < next || !run.Decode(block, bytes) || !run.Fits(size)) return InvalidExtent();
    if (removed.size() == limit || (sources.size() == kMaxCatalogRows && !sources.contains(run.segment))) {
      complete = false;
      break;
    }
    sources.insert(run.segment);
    removed.push_back(run);
    next = run.End();
    if (auto s = tables_.Drop(kExtents, id_, block); !s.ok()) return s;
  }
  if (sources.size() > 1) {
    std::vector<Position> keys;
    keys.reserve(sources.size());
    for (auto id : sources) keys.push_back(NumberKey(id.low, id.high));
    return tables_.Prefetch(kDataCatalog, keys);
  }
  return {};
}

Status ExtentIndex::Insert(FileExtent& first, FileExtent incoming, uint64_t old_end,
                           std::optional<uint64_t> append_begin) {
  if (!incoming.length || incoming.block < first.End()) return InvalidExtent();
  if (append_begin) {
    // An aligned publication contains the complete new physical suffix.
    // Place has already joined neighbours within it. The only old record
    // that can touch a new run is the one ending at the old Blob EOF.
    if (incoming.offset < *append_begin + kDataHeader) return InvalidExtent();
    if (!*append_begin || incoming.offset != *append_begin + kDataHeader) return Set(first, incoming);
    old_end = 0;  // Only check for a left neighbour across the publication boundary.
  }
  if (incoming.block) {
    FileExtent left;
    auto s = Find(first, incoming.block - 1, left);
    if (!s.ok()) return s;
    if (left.End() > incoming.block) return InvalidExtent();
    if (left.Merge(incoming)) incoming = left;
  }
  if (incoming.End() < old_end && !(incoming.length % kMaxFileBytes)) {
    std::string bytes;
    auto next = incoming.End();
    auto s = tables_.Get(kExtents, id_, next, bytes);
    if (s.ok()) {
      FileExtent right;
      if (!right.Decode(next, bytes)) return InvalidExtent();
      if (incoming.Merge(right)) {
        s = tables_.Drop(kExtents, id_, next);
        if (!s.ok()) return s;
      }
    } else if (s.code != KYTESTORE_NOT_FOUND)
      return s;
  }
  return Set(first, incoming);
}
}  // namespace neofs
