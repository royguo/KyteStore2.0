#pragma once

#include "codec.h"
#include "format/records.h"
#include "index/placement.h"

namespace neofs {
// In a full block the length is implicit. The block index needs 51 bits
// for signed file offsets. Carry the 47-bit grant in the other 13 bits,
// the length word and two bits of the format tag. GC and extent arithmetic
// keep the same 24-byte stride for ordinary and recoverable records.
inline constexpr uint32_t kAlignedMagic = 0x0344464e;
inline constexpr uint64_t kBlockMask = (uint64_t{1} << 51) - 1;
static_assert(INT64_MAX / kMaxFileBytes == kBlockMask);
struct BackPointer {
  Inode inode = 0;      // Original file identity, independent of the current name.
  uint64_t index = 0;   // Logical file block number.
  uint32_t length = 0;  // Stored data bytes following the header.
  uint64_t grant = 0;   // Sequence of an exclusive writer. Zero denotes an ordinary record.
  void Append(Encoder& e) const;
  bool Decode(std::string_view bytes);
};
inline void BackPointer::Append(Encoder& e) const {
  if (grant) {
    e.U32(kAlignedMagic | static_cast<uint32_t>((grant >> 45) << 30));
    e.U64(inode);
    e.U64(index | ((grant >> 32) << 51));
    e.U32(static_cast<uint32_t>(grant));
    return;
  }
  e.U32(kDataMagic);
  e.U64(inode);
  e.U64(index);
  e.U32(length);
}
inline bool BackPointer::Decode(std::string_view bytes) {
  if (bytes.size() != kDataHeader) return false;
  Decoder d(bytes);
  const auto tag = d.U32();
  if (tag != kDataMagic && (tag & 0x3fffffffu) != kAlignedMagic) return false;
  inode = d.U64();
  index = d.U64();
  length = d.U32();
  grant = 0;
  if (tag != kDataMagic) {
    grant = (uint64_t{tag >> 30} << 45) | ((index >> 51) << 32) | length;
    index &= kBlockMask;
    length = kMaxFileBytes;
    if (!grant || index == kBlockMask) return false;
  }
  return d.Done() && Sequence(inode) && !IsStriped(inode) && length && length <= kMaxFileBytes &&
         index <= INT64_MAX / kMaxFileBytes;
}
}  // namespace neofs
