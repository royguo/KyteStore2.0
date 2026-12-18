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
  // The wire batch is independent of both the CS append size and the recovery window.
  static constexpr size_t kPublishBlocks = (1u << 20) / kMaxFileBytes;
  static constexpr uint32_t kTag = 0x02414e44;
  SegmentId id;                     // A replayable SDK stream in this shard.
  uint64_t begin = 0;               // Exclusive end of the preceding batch.
  std::vector<BackPointer> blocks;  // Append order, including overwritten blocks.
  uint64_t published_end = 0;       // MS-confirmed absolute EOF at the sync ordered immediately after these blocks.
  uint64_t End() const { return begin + blocks.size() * kStride; }
  std::string Encode() const {
    Encoder e;
    e.U32(kTag);
    e.U64(id.high);
    e.U64(id.low);
    e.U64(begin);
    e.U64(published_end);
    for (const auto& block : blocks) block.Append(e);
    return std::move(e.bytes);
  }
  bool Decode(std::string_view data, uint64_t capacity, uint16_t shard) {
    constexpr size_t header = 4 + 4 * 8;
    if (data.size() <= header || (data.size() - header) % kDataHeader) return false;
    const auto n = (data.size() - header) / kDataHeader;
    Decoder d(data.substr(0, header));
    if (d.U32() != kTag) return false;
    id = {d.U64(), d.U64()};
    begin = d.U64();
    published_end = d.U64();
    if (!id.high || !id.low || !d.Done() || n > kPublishBlocks || begin % kStride || begin > capacity ||
        n * kStride > capacity - begin)
      return false;
    blocks.resize(n);
    data.remove_prefix(header);
    for (auto& b : blocks) {
      if (!b.Decode(data.substr(0, kDataHeader)) || !b.grant || static_cast<uint16_t>(b.inode) != shard) return false;
      data.remove_prefix(kDataHeader);
    }
    return true;
  }
};
}  // namespace neofs::direct
