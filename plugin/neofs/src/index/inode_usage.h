#pragma once

#include "codec.h"
#include "index/rows.h"

namespace neofs {
// Shared prefix of every inode encoding. Accounting never decodes the extent
// or copies the inline contents. The zero-link flag also hides staged uploads.
inline bool DecodeFilePrefix(Decoder& d, uint64_t& size, uint8_t& kind) {
  size = d.VarUInt();
  kind = d.U8();
  if (kind & 32) return !size && !(kind & ~(32 | 16 | 8)) && d.Left();
  return size <= INT64_MAX && kind <= 31 && (kind & 15) <= 11 && (kind & 15) != 7 && d.Left();
}

struct InodeUsage {
  __uint128_t bytes = 0;  // Logical length. Sparse files may sum beyond the public 64-bit gauge.
  uint64_t files = 0;     // Distinct linked inodes, not names.

  bool Account(const Record& record, bool adding) {
    if (!record.embedded) return false;
    Decoder d(record.data);
    uint64_t size;
    uint8_t kind;
    if (!DecodeFilePrefix(d, size, kind)) return false;
    if (kind & 4) return true;
    // Unsigned deltas also support subtract-before-add on a private edit.
    if (adding) {
      bytes += size;
      ++files;
    } else {
      bytes -= size;
      --files;
    }
    return true;
  }
  void Merge(const InodeUsage& delta) {
    bytes += delta.bytes;
    files += delta.files;
  }
};
}  // namespace neofs
