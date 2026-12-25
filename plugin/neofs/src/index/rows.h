#pragma once

#include <algorithm>
#include <compare>
#include <map>
#include <utility>

#include "codec.h"
#include "components/flat_map.h"
#include "format/advisory_lock.h"
#include "format/records.h"
#include "protocol.h"
#include "storage/segment.h"

namespace neofs {
inline constexpr uint32_t kPageBytes = 8192;
inline constexpr uint32_t kScanRows = 512;  // Maximum metadata rows requested by one scan window.
struct Payload {
  SegmentId segment;  // Data Blob ID from the file extent.
  uint64_t offset;    // Absolute offset of the file bytes after the Data Blob record header.
  uint32_t length;    // Immutable record length in bytes.
  auto operator<=>(const Payload&) const = default;
};
struct Position {
  uint64_t rank = 0;  // Reversed name hash. Ties retain the full component.
  std::string name;   // Raw bytes. Empty only at the beginning of a directory.
  auto operator<=>(const Position&) const = default;
};
struct RowKey {
  Inode directory = 0;  // Parent directory inode or internal table ID.
  Position position;    // Exact key within this directory or table.
  auto operator<=>(const RowKey&) const = default;
};
// Directory rows bind names to inodes. Internal rows carry encoded metadata.
// Only the inode and extent codecs interpret references to Data Blob records.
template <class Bytes>
struct BasicRecord {
  Inode inode;            // Persistent child ID, with its shard in the low 16 bits.
  bool directory;         // Directories have no payload.
  Bytes data;             // Owned or borrowed metadata bytes. Always empty for a name binding.
  bool embedded = false;  // True for a typed internal row, including an empty value.
  size_t Size() const { return data.size(); }
  bool operator==(const BasicRecord&) const = default;
  Entry Describe(const std::string& name) const { return {name, inode, directory, Size()}; }
};
using Record = BasicRecord<std::string>;
using RecordView = BasicRecord<std::string_view>;
inline Record Own(const RecordView& view) {
  return {view.inode, view.directory, std::string(view.data), view.embedded};
}
inline RecordView Borrow(const Record& row) { return {row.inode, row.directory, row.data, row.embedded}; }
// Sequence zero is never issued. These tables cannot be addressed as user directories.
// Internal keys start with a NUL (forbidden in names), followed by two big-endian integers.
enum Table : Inode {
  kInodes = 2,
  kExtents,
  kDataCatalog,
  kTransactions,
  kParentLinks,
  kOpenFiles,
  kRetiredFiles,
  kDirectoryTimes,
  kWritingBlobs,
  // 11 and 12 belong to the tree's parent and occupancy indexes.
  kAttributes = 13,
  kFileLocks = 14,
  kDirectoryActivity = 15
};
// The longest Linux link target needs room for EOF, type, two timestamps
// and a link count. A lock image has its own bound. Leave at least a
// quarter of a page free for its key and the tree's framing.
static_assert(locks::kMaxImageBytes <= 3 * kPageBytes / 4);
inline constexpr size_t MetadataLimit(Inode table) {
  if (table == kFileLocks) return locks::kMaxImageBytes;
  return table == kInodes ? sdk::kMaxSymlinkBytes + 32 : kMaxFileBytes;
}
inline bool Internal(Inode id) {
  return (id >= kInodes && id <= kWritingBlobs) || (id >= kAttributes && id <= kDirectoryActivity);
}
inline bool NumericKey(std::string_view key) { return key.size() == 17 && !key.front(); }
inline uint64_t NumberAt(std::string_view name, size_t start) {
  uint64_t n = 0;
  for (size_t i = start; i < start + 8; ++i) n = (n << 8) | static_cast<unsigned char>(name[i]);
  return n;
}
inline void SetSubkey(std::string& name, uint64_t sub) {
  for (unsigned i = 0; i < 8; i++) name[16 - i] = static_cast<char>(sub >> (i * 8));
}
inline Position NumberKey(uint64_t id, uint64_t sub = 0) {
  std::string name(17, 0);
  for (unsigned i = 0; i < 8; i++) name[8 - i] = static_cast<char>(id >> (i * 8));
  SetSubkey(name, sub);
  return {id, std::move(name)};
}
inline Position Key(std::string name) {
  return {NumericKey(name) ? NumberAt(name, 1) : DirectoryHash(name), std::move(name)};
}

// Scans already arrive in key order. Only a caller's private edits may
// insert or erase a row before it is returned to the filesystem.
using ScanRows = components::FlatMap<Position, Record>;
}  // namespace neofs
