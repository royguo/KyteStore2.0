#pragma once

#include "index/extent_leaf.h"
#include "index/rows.h"

// Original page codec for standalone stripe fixtures.
namespace neofs {
inline constexpr uint32_t kItemHeader = 1 + 4;  // Tag and length.
inline constexpr uint32_t kMaxPagePayload = 128u << 10;
// One page must be movable even when the test segment is only 32 KiB.
inline uint32_t PayloadLimit(uint64_t capacity) {
  return std::clamp<uint64_t>(capacity / 8, kMaxFileBytes + kItemHeader, kMaxPagePayload);
}
// The sequencer owns a private page until Stage. General operations (splits,
// mixed owners and replay) use the original sorted rows. Iterating a numeric
// edit promotes it once and discards its change set, forcing a full diff.
class Page {
 public:
  using Rows = components::FlatMap<Position, Record>;
  Page() = default;
  static Rows ExpandExtents(const ExtentLeaf& leaf);
  explicit Page(Rows rows) : data_(std::move(rows)) {}
  explicit Page(const ExtentLeaf& leaf) : data_(ExtentEdit{leaf}) {}
  const ExtentEdit* Edits() const { return std::get_if<ExtentEdit>(&data_); }
  ExtentEdit* Edits() { return std::get_if<ExtentEdit>(&data_); }
  size_t size() const { return Edits() ? Edits()->Image().size() : std::get<Rows>(data_).size(); }
  bool empty() const { return !size(); }
  auto begin() { return Expand().begin(); }
  auto end() { return Expand().end(); }
  auto begin() const { return std::as_const(Expand()).begin(); }
  auto end() const { return std::as_const(Expand()).end(); }
  auto rbegin() const { return Expand().rbegin(); }
  auto find(const Position& key) { return Expand().find(key); }
  auto find(const Position& key) const { return std::as_const(Expand()).find(key); }
  auto lower_bound(const Position& key) { return Expand().lower_bound(key); }
  auto lower_bound(const Position& key) const { return std::as_const(Expand()).lower_bound(key); }
  auto upper_bound(const Position& key) const { return Expand().upper_bound(key); }
  void reserve(size_t n) { Expand().reserve(n); }
  auto emplace(Position key, Record row) { return Expand().emplace(std::move(key), std::move(row)); }
  Record& operator[](Position key) { return Expand()[std::move(key)]; }
  auto erase(const Position& key) { return Expand().erase(key); }
  void erase(Rows::iterator it) { Expand().erase(it); }
  Page SplitOff(Rows::iterator mid) { return Page(Expand().SplitOff(mid)); }
  bool operator==(const Page& other) const { return Expand() == other.Expand(); }

 private:
  Rows& Expand() const {
    if (auto* rows = std::get_if<Rows>(&data_)) return *rows;
    return Materialize();
  }
  Rows& Materialize() const;
  // Only sequencer-local drafts can hold an ExtentEdit. First generic access
  // replaces it with owned rows. Committed shared cache entries use CompactPage.
  mutable std::variant<Rows, ExtentEdit> data_;
};
using Changes = std::map<PageKey, Page>;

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
void EncodeEmbedded(Encoder& e, Inode id, std::string_view value);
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
void AppendPage(Encoder& e, const PageKey& key, const Page& page);
std::string EncodePage(const PageKey& key, const Page& page);
bool DecodePage(std::string_view data, PageKey& key, Page& page, SegmentId segment, uint64_t offset);
void Split(PageKey key, Page page, Changes& updates, uint32_t payload_limit);
}  // namespace neofs
