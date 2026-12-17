#pragma once

#include "codec.h"
#include "format/records.h"
#include "index/placement.h"

namespace neofs {
struct BackPointer {
  Inode inode = 0;      // Original file identity, independent of the current name.
  uint64_t index = 0;   // Logical file block number.
  uint32_t length = 0;  // Stored data bytes following the header.
  void Append(Encoder& e) const;
  bool Decode(std::string_view bytes);
};
inline void BackPointer::Append(Encoder& e) const {
  e.U32(kDataMagic);
  e.U64(inode);
  e.U64(index);
  e.U32(length);
}
inline bool BackPointer::Decode(std::string_view bytes) {
  if (bytes.size() != kDataHeader) return false;
  Decoder d(bytes);
  if (d.U32() != kDataMagic) return false;
  inode = d.U64();
  index = d.U64();
  length = d.U32();
  return d.Done() && Sequence(inode) && !IsStriped(inode) && length && length <= kMaxFileBytes &&
         index <= INT64_MAX / kMaxFileBytes;
}
}  // namespace neofs
