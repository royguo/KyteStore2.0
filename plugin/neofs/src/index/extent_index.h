#pragma once

#include "index/extent.h"
#include "index/tables.h"

namespace neofs {
// A single inode's ordered, non-overlapping block ranges. Block zero, when
// allocated, starts the inode-resident extent. All other starts live in
// kExtents. Changes stay private until the caller stages both tables.
class ExtentIndex {
 public:
  ExtentIndex(Tables& tables, Inode id) : tables_(tables), id_(id) {}
  // Walk the committed mappings at a stable FIFO point. The start and
  // result are logical byte offsets, independent of physical fragmentation.
  static Status Seek(Journal& journal, Inode id, const FileExtent& first, uint64_t size, uint64_t start, bool data,
                     uint64_t& result);
  // A hole returns an empty extent. No search is needed inside the first run.
  Status Find(const FileExtent& first, uint64_t block, FileExtent& result);
  // Remove [begin, end) in block units, preserving the untouched sides.
  // Each removed slice retains its exact physical range for GC accounting.
  Status Cut(FileExtent& first, uint64_t begin, uint64_t end, std::vector<FileExtent>& removed);
  // Drain a retired inode by whole extents. The caller stages the inode and
  // usage rows in the same edit. A bounded scan includes one lookahead row.
  Status Drain(FileExtent& first, uint64_t size, size_t limit, std::vector<FileExtent>& removed, bool& complete);
  // Insert into a hole left by Cut or beyond EOF. The old logical end
  // bounds the successor probe so that appends never look ahead.
  Status Insert(FileExtent& first, FileExtent incoming, uint64_t old_end, std::optional<uint64_t> append_begin = {});

 private:
  Status Set(FileExtent& first, const FileExtent& extent);
  Tables& tables_;  // Borrowed private edit or read snapshot for this operation.
  Inode id_;        // Owner of all keys inspected by this instance.
};
}  // namespace neofs
