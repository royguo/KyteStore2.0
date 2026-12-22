#pragma once

#include "index/rows.h"

namespace neofs {
// One mapping covers full blocks and at most one short final block. The key
// supplies the first logical block. The Blob still has one GC header per block.
struct FileExtent {
  uint64_t block = 0;   // Zero-based starting block of this inode.
  SegmentId segment{};  // Immutable Data Blob identity.
  uint64_t offset = 0;  // Byte offset of the first payload, after its header.
  uint64_t length = 0;  // Logical bytes, excluding all headers. Zero means absent in memory.

  static FileExtent Single(uint64_t block, Payload p) { return {block, p.segment, p.offset, p.length}; }
  uint64_t Blocks() const { return (length + kMaxFileBytes - 1) / kMaxFileBytes; }
  uint64_t End() const { return block + Blocks(); }
  uint64_t Stored() const { return length + Blocks() * kDataHeader; }
  bool Contains(uint64_t i) const { return i >= block && i < End(); }
  bool Fits(uint64_t size) const { return length <= size && block <= (size - length) / kMaxFileBytes; }
  // The caller first proves that the requested block or nonempty slice lies inside this extent.
  Payload At(uint64_t i) const {
    const auto delta = i - block;
    const auto n = std::min<uint64_t>(kMaxFileBytes, length - delta * kMaxFileBytes);
    return {segment, offset + delta * (kDataHeader + kMaxFileBytes), static_cast<uint32_t>(n)};
  }
  FileExtent Slice(uint64_t begin, uint64_t end) const {
    const auto bytes = std::min(length, (end - block) * kMaxFileBytes) - (begin - block) * kMaxFileBytes;
    return {begin, segment, At(begin).offset, bytes};
  }
  // Only the owning inode can join its rows. A short left record ends in
  // implicit zeroes, which cannot be skipped by linear address arithmetic.
  bool Merge(const FileExtent& right) {
    if (!length || !right.length || length % kMaxFileBytes || End() != right.block || segment != right.segment ||
        offset + Stored() != right.offset)
      return false;
    length += right.length;
    return true;
  }
  std::string Encode() const {
    Encoder e;
    e.U64(segment.high);
    e.U64(segment.low);
    e.U64(offset);
    e.VarUInt(length);
    return std::move(e.bytes);
  }
  bool Decode(uint64_t start, std::string_view bytes) {
    Decoder d(bytes);
    block = start;
    segment = {d.U64(), d.U64()};
    offset = d.U64();
    length = d.VarUInt();
    constexpr auto limit = KYTESTORE_BLOB_MAX_CAPACITY_BYTES;
    return d.Done() && segment.high && segment.low && offset >= kDataHeader && offset <= limit && length &&
           length <= limit && Fits(INT64_MAX) && Stored() <= limit - (offset - kDataHeader);
  }
  bool operator==(const FileExtent&) const = default;
};
}  // namespace neofs
