#pragma once

#include <algorithm>
#include <compare>
#include <map>
#include <utility>
#include <variant>

#include "codec.h"
#include "components/flat_map.h"
#include "format/records.h"
#include "protocol.h"
#include "storage/segment.h"

namespace neofs {
inline constexpr uint32_t kPageBytes = 8192;
inline constexpr uint32_t kMaxPageEntries = 512;  // Bound decoded nodes even for long runs of shared prefixes.
inline constexpr uint32_t kItemHeader = 1 + 4;    // Tag and length.
inline constexpr uint32_t kMaxPagePayload = 128u << 10;
// One page must be movable even when the test segment is only 32 KiB.
inline uint32_t PayloadLimit(uint64_t capacity) {
  return std::clamp<uint64_t>(capacity / 8, kMaxFileBytes + kItemHeader, kMaxPagePayload);
}
struct Payload {
  SegmentId segment;  // Blob containing the immutable file bytes. Its cluster ID comes from the directory page.
  uint64_t offset;    // Absolute byte offset. Local payloads always precede the page image.
  uint32_t length;    // Immutable record length in bytes.
  auto operator<=>(const Payload&) const = default;
};
struct Position {
  uint64_t rank = 0;  // Reversed name hash. Ties retain the full component.
  std::string name;   // Raw bytes. Empty only at the beginning of a directory.
  auto operator<=>(const Position&) const = default;
};
struct PageKey {
  Inode directory = 0;  // Parent of every record on the page.
  Position low;         // Inclusive lower bound. Extent leaves track their first surviving start.
  auto operator<=>(const PageKey&) const = default;
};
// An uncommitted field owns its bytes or borrows the input of a staged edit.
// Extent addresses are always copied, so a content read never pins the page.
template <class Bytes>
struct BasicRecord {
  Inode inode;                        // Persistent child ID, with its shard in the low 16 bits.
  bool directory;                     // Directories have no payload.
  std::variant<Bytes, Payload> data;  // Empty or pending bytes, or an immutable extent after commit.
  bool embedded = false;              // Tagged metadata value. Kept inside the leaf, including in redo records.
  uint32_t Size() const {
    if (auto ref = std::get_if<Payload>(&data)) return ref->length;
    return std::get<Bytes>(data).size();
  }
  bool operator==(const BasicRecord&) const = default;
  // Embedded metadata rows are serialized in the page, including small file bytes.
  bool External() const { return !embedded && Size() != 0; }
  Entry Describe(const std::string& name) const { return {name, inode, directory, Size()}; }
};
using Record = BasicRecord<std::string>;
using RecordView = BasicRecord<std::string_view>;
inline Record Own(const RecordView& view) {
  if (auto ref = std::get_if<Payload>(&view.data)) return {view.inode, view.directory, *ref};
  return {view.inode, view.directory, std::string(std::get<std::string_view>(view.data)), view.embedded};
}
inline RecordView Borrow(const Record& row) {
  if (auto ref = std::get_if<Payload>(&row.data)) return {row.inode, row.directory, *ref};
  return {row.inode, row.directory, std::string_view(std::get<std::string>(row.data)), row.embedded};
}
using Page = components::FlatMap<Position, Record>;
using Changes = std::map<PageKey, Page>;

// Sequence zero is never issued. These page domains cannot be addressed as user directories.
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
  kWritingBlobs
};
inline bool Internal(Inode id) { return id >= kInodes && id <= kWritingBlobs; }
inline bool NumericKey(std::string_view key) { return key.size() == 17 && !key.front(); }
inline uint64_t NumberAt(std::string_view name, size_t start) {
  uint64_t n = 0;
  for (size_t i = start; i < start + 8; ++i) n = (n << 8) | static_cast<unsigned char>(name[i]);
  return n;
}
inline Position NumberKey(uint64_t id, uint64_t sub = 0) {
  std::string name(17, 0);
  for (unsigned i = 0; i < 8; i++) {
    name[8 - i] = static_cast<char>(id >> (i * 8));
    name[16 - i] = static_cast<char>(sub >> (i * 8));
  }
  return {id, std::move(name)};
}
inline Position Key(std::string name) {
  return {NumericKey(name) ? NumberAt(name, 1) : DirectoryHash(name), std::move(name)};
}
inline bool DecodeBoundary(std::string_view low, PageKey& key) {
  if (!key.directory) return false;
  if (!low.empty() && !(Internal(key.directory) ? NumericKey(low) : ValidName(low))) return false;
  key.low = low.empty() ? Position{} : Key(std::string(low));
  return true;
}
// Page images and redo entries share one encoding, including exact external content addresses.
size_t NameBytes(std::string_view previous, std::string_view name);
void EncodeName(Encoder& e, std::string_view previous, std::string_view name);
bool DecodeName(Decoder& d, std::string_view previous, Position& out);
size_t RecordBytes(const Record& record);
void EncodeRecord(Encoder& e, const Record& record);
bool DecodeRecord(Decoder& d, RecordView& record, SegmentId segment, uint64_t offset);
inline bool DecodeRecord(Decoder& d, Record& record, SegmentId segment, uint64_t offset) {
  RecordView view{record.inode, false, {}};
  if (!DecodeRecord(d, view, segment, offset)) return false;
  record = Own(view);
  return true;
}
// A negative result excludes a lookup. A positive result always requires exact name equality.
uint64_t NameBits(uint64_t rank, size_t entries);
uint64_t NameFilter(const Page& page);
size_t PageBytes(const PageKey& key, const Page& page);
size_t PayloadBytes(const Page& page);
inline size_t StoredBytes(const PageKey& key, const Page& page) {
  return kItemHeader + PageBytes(key, page) + PayloadBytes(page);
}
std::string EncodePage(const PageKey& key, const Page& page);
bool DecodePage(std::string_view data, PageKey& key, Page& page, SegmentId segment, uint64_t offset);
void Split(PageKey key, Page page, Changes& updates, uint32_t payload_limit);
}  // namespace neofs
