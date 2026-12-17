#pragma once

#include "model.h"

namespace neofs {
// Only the lease identity crosses the wire. In particular, a queued
// positioned read neither shares nor retains the SDK's sequential cursor.
struct OpenToken {
  Inode inode = 0;     // Stable identity, including the owning shard.
  uint64_t token = 0;  // Open-file table key. Zero is reserved for uploads.
};

// OpenFile uses the previously zero limit field. Older owners reject a
// nonzero value before making an edit. Access and append are SDK policies.
inline constexpr uint32_t kOpenCreate = 1u << 0;
inline constexpr uint32_t kOpenExclusive = 1u << 1;
inline constexpr uint32_t kOpenTruncate = 1u << 2;
// Replace the name, never truncate the previous inode. Older owners reject this bit.
inline constexpr uint32_t kOpenReplace = 1u << 3;
// Open an existing inode and return the observed EOF with its token.
inline constexpr uint32_t kOpenAtEnd = 1u << 4;
inline constexpr uint32_t kOpenMask = kOpenCreate | kOpenExclusive | kOpenTruncate | kOpenReplace | kOpenAtEnd;

inline bool ValidOpenFlags(uint32_t flags, bool direct) {
  if (flags & kOpenAtEnd) return flags == kOpenAtEnd;
  if (flags & kOpenReplace) return !direct && flags == (kOpenCreate | kOpenReplace);
  return !(flags & ~kOpenMask) && (!(flags & kOpenExclusive) || (flags & kOpenCreate)) &&
         (!direct || !(flags & kOpenCreate));
}
inline uint32_t OpenFlags(const OpenOptions& o) {
  return (o.create ? kOpenCreate : 0) | (o.exclusive ? kOpenExclusive : 0) | (o.truncate ? kOpenTruncate : 0);
}
inline bool ValidOpenOptions(const OpenOptions& o) {
  if (o.access != FileAccess::kReadWrite && o.access != FileAccess::kReadOnly && o.access != FileAccess::kWriteOnly)
    return false;
  return ValidOpenFlags(OpenFlags(o), false) && (o.access != FileAccess::kReadOnly || (!o.truncate && !o.append));
}
}  // namespace neofs
