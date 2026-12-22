#include "index/page.h"

#include <algorithm>
#include <bit>

#include "codec.h"
#include "components/common_prefix.h"

namespace neofs {
static constexpr size_t kPageHeader = 8 + 1 + 2;
static constexpr uint16_t kDirectoryTag = UINT16_MAX;
static constexpr size_t kExtentBytes = 8 + 5;  // Low Blob ID and 40-bit offset.
static_assert(kNameLimit <= UINT8_MAX && kMaxFileBytes < kDirectoryTag);
static_assert(kPageHeader + 2 + 10 + 2 + 2 * kNameLimit + kExtentBytes <= kPageBytes);
Page::Rows& Page::Materialize() const { return data_.emplace<Rows>(ExpandExtents(Edits()->Image())); }
Page::Rows Page::ExpandExtents(const ExtentLeaf& leaf) {
  Rows rows;
  rows.reserve(leaf.size());
  for (const auto& row : leaf.Rows())
    rows.emplace(NumberKey(leaf.Owner(), row.block), Record{kExtents, false, std::string(row.Value()), true});
  return rows;
}

uint64_t NameBits(uint64_t rank, size_t entries) {
  // Shard routing and hash splits can fix the low and high bits respectively. Mix the whole rank
  // before selecting independent bits. Dense leaves use fewer probes to avoid saturating the filter.
  const auto mixed = (rank ^ (rank >> 29)) * 0x9e3779b97f4a7c15ULL;
  auto bits = uint64_t{1} << (mixed >> 58);
  if (entries <= 40) bits |= uint64_t{1} << ((mixed >> 42) & 63);
  if (entries <= 18) bits |= uint64_t{1} << ((mixed >> 26) & 63);
  return bits;
}
uint64_t NameFilter(const Page& page) {
  if (auto* edit = page.Edits()) return page.empty() ? 0 : NameBits(edit->Image().Owner(), page.size());
  uint64_t filter = 0;
  for (const auto& [pos, record] : page) filter |= NameBits(pos.rank, page.size());
  return filter;
}
// Only adjacent names within this record share bytes. A leaf or delta is always independently decodable.
size_t NameBytes(std::string_view previous, std::string_view name) {
  return 2 + name.size() - components::CommonPrefix(previous, name);
}
void EncodeName(Encoder& e, std::string_view previous, std::string_view name) {
  const auto common = components::CommonPrefix(previous, name);
  e.U8(common);
  e.U8(name.size() - common);
  e.bytes.append(name.substr(common));
}
bool DecodeName(Decoder& d, std::string_view previous, Position& out) {
  const auto common = d.U8();
  const auto suffix = d.U8();
  if (common > previous.size() || common + suffix > kNameLimit) return false;
  std::string name(previous.substr(0, common));
  auto bytes = d.Take(suffix);
  if (bytes.size() != suffix) return false;
  name.append(bytes);
  if ((!ValidName(name) && !NumericKey(name)) || components::CommonPrefix(previous, name) != common) return false;
  out = Key(std::move(name));
  return d.Left() || d.Done();
}
size_t RecordBytes(const Record& record) {
  return Encoder::VarBytes(record.inode) + 2 + (record.External() ? kExtentBytes : record.Size());
}
size_t PageBytes(const PageKey& key, const Page& page) {
  size_t size = kPageHeader + key.low.name.size();
  if (auto* edit = page.Edits()) {
    auto& leaf = edit->Image();
    if (leaf.size()) size += NameBytes(key.low.name, NumberKey(leaf.Owner(), leaf.Rows().front().block).name);
    return size + leaf.BodyBytes();
  }
  std::string_view previous = key.low.name;
  for (const auto& [pos, r] : page) {
    size += NameBytes(previous, pos.name) + RecordBytes(r);
    previous = pos.name;
  }
  return size;
}
size_t PayloadBytes(const Page& page) {
  if (page.Edits()) return 0;
  size_t size = 0;
  for (const auto& [pos, r] : page)
    if (r.External()) size += kItemHeader + r.Size();
  return size;
}
void EncodeEmbedded(Encoder& e, Inode id, std::string_view value) {
  e.VarUInt(id);
  e.U16(value.size() | 0x8000U);
  e.bytes.append(value);
}
void EncodeRecord(Encoder& e, const Record& r) {
  if (r.embedded) return EncodeEmbedded(e, r.inode, std::get<std::string>(r.data));
  e.VarUInt(r.inode);
  e.U16(r.directory ? kDirectoryTag : r.Size());
  if (r.External()) {
    const auto& ref = std::get<Payload>(r.data);
    e.U64(ref.segment.low);
    e.U32(ref.offset);
    e.U8(ref.offset >> 32);
  }
}
bool DecodeRecord(Decoder& d, RecordView& record, SegmentId segment, uint64_t offset) {
  if (record.inode <= kRoot) return false;
  const auto length = d.U16();
  record.directory = length == kDirectoryTag;
  if (record.directory) return d.Left() || d.Done();
  record.embedded = length & 0x8000U;
  if (record.embedded) {
    const auto n = length & 0x7fffU;
    if (n > kMaxFileBytes) return false;
    record.data = d.Take(n);
    return d.Left() || d.Done();
  }
  if (length > kMaxFileBytes) return false;
  if (length) {
    SegmentId source{segment.high, d.U64()};
    uint64_t start = d.U32();
    start |= uint64_t{d.U8()} << 32;
    if (!source.low || start < kItemHeader || (source == segment && (start > offset || length > offset - start)))
      return false;
    record.data = Payload{source, start, length};
  } else {
    record.data = std::string_view{};
  }
  return d.Left() || d.Done();
}
void AppendPage(Encoder& e, const PageKey& key, const Page& page) {
  e.U64(key.directory);
  e.U8(key.low.name.size());
  e.bytes.append(key.low.name);
  e.U16(page.size());
  if (auto* edit = page.Edits()) {
    const auto& leaf = edit->Image();
    const auto& rows = leaf.Rows();
    if (rows.empty()) return;
    // The first record may have an empty or unrelated page boundary.
    auto previous = rows.front().block;
    EncodeName(e, key.low.name, NumberKey(leaf.Owner(), previous).name);
    EncodeEmbedded(e, kExtents, rows.front().Value());
    // All remaining names share the type byte and owner. Emit only the
    // differing big-endian suffix of the block number, exactly as EncodeName.
    for (size_t i = 1; i < rows.size(); ++i) {
      const auto& row = rows[i];
      const auto suffix = 8 - std::countl_zero(previous ^ row.block) / 8;
      e.U8(17 - suffix);
      e.U8(suffix);
      for (int j = suffix; j; --j) e.U8(row.block >> ((j - 1) * 8));
      EncodeEmbedded(e, kExtents, row.Value());
      previous = row.block;
    }
    return;
  }
  std::string_view previous = key.low.name;
  for (const auto& [pos, r] : page) {
    EncodeName(e, previous, pos.name);
    EncodeRecord(e, r);
    previous = pos.name;
  }
}
std::string EncodePage(const PageKey& key, const Page& page) {
  Encoder e;
  e.bytes.reserve(PageBytes(key, page));
  AppendPage(e, key, page);
  return std::move(e.bytes);
}
bool DecodePage(std::string_view data, PageKey& key, Page& page, SegmentId segment, uint64_t offset) {
  if (data.size() > kPageBytes) return false;
  Decoder d(data);
  key.directory = d.U64();
  auto low = d.Take(d.U8());
  if (!DecodeBoundary(low, key)) return false;
  auto n = d.U16();
  if (n > kMaxPageEntries) return false;
  page.reserve(n);
  std::string_view previous = key.low.name;
  for (uint32_t i = 0; i < n; i++) {
    Position pos;
    if (!DecodeName(d, previous, pos) || pos < key.low || (!page.empty() && pos <= page.rbegin()->first)) return false;
    Record record{d.VarUInt(), false, {}};
    if (!DecodeRecord(d, record, segment, offset)) return false;
    auto it = page.emplace(std::move(pos), std::move(record)).first;
    previous = it->first.name;
  }
  return d.Done();
}
// A page owns an interval in reversed-hash order. Partition at the next distinguishing hash bit.
// Equal full hashes can still fill a page. Split those on raw names to keep lookup and resume total.
void Split(PageKey key, Page page, Changes& updates, uint32_t payload_limit) {
  // A cold mutation rewrites the leaf. Limit the amount of unrelated file metadata it must copy.
  // Keep large fanout for directory-only leaves. The on-disk decoder still accepts full pages.
  constexpr size_t kFileLeaf = 1536;
  static_assert(kFileLeaf >= kPageHeader + 2 + 10 + 2 + 2 * kNameLimit + kExtentBytes);
  const auto bytes = PageBytes(key, page);
  if (page.size() <= kMaxPageEntries && bytes <= kPageBytes && PayloadBytes(page) <= payload_limit &&
      (Internal(key.directory) || bytes <= kFileLeaf ||
       std::none_of(page.begin(), page.end(), [](const auto& e) { return !e.second.directory; }))) {
    updates[std::move(key)] = std::move(page);
    return;
  }
  auto first = page.begin()->first.rank;
  auto bit = std::bit_floor(first ^ page.rbegin()->first.rank);
  auto mid = bit ? page.lower_bound({(first & ~(bit - 1)) | bit, {}}) : std::next(page.begin(), page.size() / 2);
  PageKey high{key.directory, mid->first};
  auto right = page.SplitOff(mid);
  Split(std::move(key), std::move(page), updates, payload_limit);
  Split(std::move(high), std::move(right), updates, payload_limit);
}
}  // namespace neofs
