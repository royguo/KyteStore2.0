#pragma once

#include <vector>

#include "format/back_pointer.h"
#include "format/open.h"
#include "storage/segment.h"

namespace neofs::direct {
// Each descriptor is the exact reverse header of one physical block. Offset
// and length follow from the validated contiguous prefix, including repeats.
struct AlignedBatch {
  static constexpr uint64_t kStride = kMaxFileBytes + kDataHeader;
  // A burst encodes ready writes for CS. The publication carries headers
  // only and can include multiple bursts that share a single MS sync.
  static constexpr size_t kBurstBlocks = (1u << 20) / kMaxFileBytes;
  static constexpr size_t kPublishBlocks = 4 * kBurstBlocks;
  static constexpr uint32_t kTag = 0x02414e44;
  SegmentId id;                     // A replayable SDK stream in this shard.
  uint64_t begin = 0;               // Exclusive end of the preceding batch.
  std::vector<BackPointer> blocks;  // Append order, including overwritten blocks.
  uint64_t published_end = 0;       // MS-confirmed absolute EOF at the sync ordered immediately after these blocks.
  uint64_t End() const { return begin + blocks.size() * kStride; }
  void AppendHeader(Encoder& e, uint64_t end) const {
    e.U32(kTag);
    e.U64(id.high);
    e.U64(id.low);
    e.U64(begin);
    e.U64(end);
  }
  std::string Encode() const {
    Encoder e;
    AppendHeader(e, published_end);
    for (const auto& block : blocks) block.Append(e);
    return std::move(e.bytes);
  }
  // The queue only needs the stream and descriptor count. Inspect the
  // fixed header under its mutex. Decode validates every block outside it.
  static constexpr size_t kHeader = 4 + 4 * 8;
  static bool Inspect(std::string_view data, SegmentId& id, size_t& n) {
    if (data.size() <= kHeader || (data.size() - kHeader) % kDataHeader) return false;
    n = (data.size() - kHeader) / kDataHeader;
    Decoder d(data.substr(0, kHeader));
    if (d.U32() != kTag) return false;
    id = {d.U64(), d.U64()};
    return id.high && id.low && n <= kPublishBlocks;
  }
  bool Decode(std::string_view data, uint64_t capacity, uint16_t shard) {
    size_t n;
    if (!Inspect(data, id, n)) return false;
    Decoder d(data.substr(kHeader - 16, 16));
    begin = d.U64();
    published_end = d.U64();
    if (!d.Done() || begin % kStride || begin > capacity || n * kStride > capacity - begin) return false;
    blocks.resize(n);
    data.remove_prefix(kHeader);
    for (auto& b : blocks) {
      if (!b.Decode(data.substr(0, kDataHeader)) || !b.grant || static_cast<uint16_t>(b.inode) != shard) return false;
      data.remove_prefix(kDataHeader);
    }
    return true;
  }
};
}  // namespace neofs::direct
