#include "index/extent_index.h"

#include <iterator>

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
  const auto key = NumberKey(id, cursor / kMaxFileBytes);
  const auto& pages = journal.Pages();
  auto page = pages.upper_bound({kExtents, key});
  if (page != pages.begin() && std::prev(page)->first.directory == kExtents) --page;
  uint64_t next = first.End();
  for (; page != pages.end() && page->first.directory == kExtents && page->first.low.rank <= id; ++page) {
    Page scratch;
    PageView view;
    auto s = journal.View(page->first, scratch, view);
    if (!s.ok()) return s;
    const auto& rows = view.Rows(scratch);
    auto row = rows.upper_bound(key);
    if (row != rows.begin() && std::prev(row)->first.rank == id) --row;
    for (; row != rows.end() && row->first.rank == id; ++row) {
      const auto& [pos, record] = *row;
      const auto* bytes = std::get_if<std::string>(&record.data);
      if (!NumericKey(pos.name) || !bytes || record.inode != kExtents || !record.embedded) return InvalidExtent();
      const auto block = NumberAt(pos.name, 9);
      FileExtent run;
      if (!block || block < next || !run.Decode(block, *bytes) || !run.Fits(size)) return InvalidExtent();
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

Status ExtentIndex::Cut(FileExtent& first, uint64_t begin, uint64_t end, std::vector<FileExtent>& removed,
                        size_t limit) {
  if (begin >= end || !limit) return {};
  auto cut = [&](FileExtent old) -> Status {
    const auto left = std::max(begin, old.block);
    const auto stop = std::min(end, old.End());
    if (left >= stop) return InvalidExtent();
    const auto right = left + std::min<uint64_t>(limit, stop - left);
    removed.push_back(old.Slice(left, right));
    limit -= right - left;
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
  if (!limit || begin >= end || end <= 1) return {};
  std::vector<std::pair<uint64_t, std::string>> rows;
  auto s = tables_.Scan(kExtents, id_, std::max<uint64_t>(1, begin), rows, limit, end - 1);
  if (!s.ok()) return s;
  for (auto& [start, bytes] : rows) {
    FileExtent old;
    if (start < begin || !old.Decode(start, bytes)) return InvalidExtent();
    s = cut(old);
    if (!s.ok() || !limit) return s;
    begin = old.End();
  }
  return {};
}

Status ExtentIndex::Insert(FileExtent& first, FileExtent incoming, uint64_t old_end) {
  if (!incoming.length || incoming.block < first.End()) return InvalidExtent();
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
