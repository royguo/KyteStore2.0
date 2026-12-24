#include "inspection/page.h"

#include "index/extent_index.h"
#include "index/files.h"
#include "index/filesystem.h"

namespace neofs::inspection {
static Status Describe(Page& p, Inode id, uint16_t shards, std::string_view bytes, bool directory, FileView& file) {
  if (!ValidDirectory(id, shards) || (id == kRoot ? p.q.shard != 0 : static_cast<uint16_t>(id) != p.q.shard))
    return Error(KYTESTORE_CORRUPTION);
  Item item{id};
  if (directory) {
    Times times;
    if (id != kRoot && !times.DecodeDirectory(bytes)) return Error(KYTESTORE_CORRUPTION);
    auto range = Placement(id, shards);
    item.first_shard = range.At(0);
    item.width = range.Size();
    item.created = times.created;
    if (!IsStriped(id)) item.modified = times.modified;
  } else {
    if (IsStriped(id) || !file.Decode(bytes)) return Error(KYTESTORE_CORRUPTION);
    item.links = file.nlink;
    item.inline_bytes = file.small.size();
    item.size = file.size;
    item.created = file.times.created;
    item.modified = file.times.modified;
  }
  p.items.push_back(item);
  return {};
}

// File.first lives in the inode, subsequent runs in kExtents. A GC move
// may have coalesced two runs since the last page. Seek the predecessor
// before scanning forward so the mapping at the cursor remains visible.
static Status Mappings(Page& p, Tables& t, const FileView& file) {
  if (!file.small.empty() || p.q.after >= file.size) return {};
  const auto block = p.q.after / kMaxFileBytes;
  FileExtent run;
  if (auto s = ExtentIndex(t, p.q.inode).Find(file.first, block, run); !s.ok()) return s;
  if (run.length) {
    if (!run.Fits(file.size)) return Error(KYTESTORE_CORRUPTION);
    p.extents.push_back(run);
  }
  std::vector<std::pair<uint64_t, std::string>> rows;
  if (auto s = t.Scan(kExtents, p.q.inode, block + 1, rows, kPage + 1 - p.extents.size()); !s.ok()) return s;
  for (const auto& [start, value] : rows) {
    if (start < run.End() || !run.Decode(start, value) || !run.Fits(file.size)) return Error(KYTESTORE_CORRUPTION);
    if (p.extents.size() == kPage) {
      p.next = start * kMaxFileBytes;
      break;
    }
    p.extents.push_back(run);
  }
  return {};
}

static Status Read(Journal& journal, uint16_t shards, Page& p) {
  const auto& q = p.q;
  const bool directory = q.view == "directory" || q.view == "directories" || q.view == "children";
  const auto table = directory ? kDirectoryTimes : kInodes;
  FileView file;
  if (q.inode) {
    Tables t(journal, Tables::Access::Scan);
    std::string value;
    if (q.inode != kRoot) {
      if (auto s = t.Get(table, q.inode, 0, value); !s.ok()) return s;
    }
    auto s = Describe(p, q.inode, shards, value, directory, file);
    return s.ok() && !directory ? Mappings(p, t, file) : s;
  }
  // Root is synthetic and has no kDirectoryTimes row.
  if (directory && !q.shard && !q.after) {
    if (auto s = Describe(p, kRoot, shards, {}, true, file); !s.ok()) return s;
  }
  ScanRows rows;
  auto cursor = q.after ? NumberKey(q.after) : Position{};
  if (auto s = journal.Rows().Scan(table, cursor, kPage + 1 - p.items.size(), rows, true); !s.ok()) return s;
  for (const auto& [key, row] : rows) {
    if (p.items.size() == kPage) {
      p.next = p.items.back().id;
      break;
    }
    if (!NumericKey(key.name) || NumberAt(key.name, 9) || !row.embedded || row.inode != table)
      return Error(KYTESTORE_CORRUPTION);
    if (auto s = Describe(p, key.rank, shards, row.data, directory, file); !s.ok()) return s;
  }
  return {};
}
}  // namespace neofs::inspection

namespace neofs {
Status FileSystem::Inspect(inspection::Page& p) {
  if (BlockedByGlobalEdit(Op::Lookup)) return Error(KYTESTORE_BUSY);
  if (!p.q.Valid() || p.q.shard != config_.shard || p.q.view == "path") return Error(KYTESTORE_INVALID_ARGUMENT);
  p.head = journal_.Prefix();
  p.files = journal_.inodes.files;
  p.directories = parents_.Links().size() - (config_.shard != 0);
  p.user_bytes = std::min<__uint128_t>(UINT64_MAX, journal_.inodes.bytes);
  p.meta_bytes = journal_.Counters().storage_bytes;
  p.data_bytes = journal_.Counters().data_storage_bytes;
  return inspection::Read(journal_, config_.options.shard_count, p);
}
}  // namespace neofs
