#pragma once

#include "index/placement.h"
#include "model.h"

namespace neofs {
// Only the lease identity crosses the wire. In particular, a queued
// positioned read neither shares nor retains the SDK's sequential cursor.
struct OpenToken {
  Inode inode = 0;     // Stable identity, including the owning shard.
  uint64_t token = 0;  // Open-file table key. Zero is reserved for uploads.
};

// OpenFile uses the previously zero limit field. Older owners reject a
// new flag before making an edit. Creation exclusivity concerns the name only.
inline constexpr uint32_t kOpenCreate = 1u << 0;
inline constexpr uint32_t kOpenExclusive = 1u << 1;
inline constexpr uint32_t kOpenTruncate = 1u << 2;
// Replace the name, never truncate the previous inode. Older owners reject this bit.
inline constexpr uint32_t kOpenReplace = 1u << 3;
// Open an existing inode and return the observed EOF with its token.
inline constexpr uint32_t kOpenAtEnd = 1u << 4;
// The name owner must preserve the lease mode across inode redirects.
inline constexpr uint32_t kOpenReader = 1u << 5;
inline constexpr uint32_t kOpenSingleWriter = 1u << 6;
// Read-only reopen. The inode owner appends a fixed-size page-cache
// revision to the handle only after the FIFO group has committed.
inline constexpr uint32_t kOpenRevision = 1u << 7;
// A writable mount description pins the inode without excluding a writer.
// Only its original peer may use it to request a separate data lease.
inline constexpr uint32_t kOpenWritePin = 1u << 8;
// Read-only projection. The versioned reply includes the stable inode
// and a revision. POSIX headers are opt-in even on volumes with xattrs.
inline constexpr uint32_t kOpenInfo = 1u << 9;
inline constexpr uint32_t kOpenAttributes = 1u << 10;
// Obtain only the resident inode payload or its first run and a separate
// short-lived mapping proof. Never make Open walk the extent tree.
inline constexpr uint32_t kOpenLayout = 1u << 11;
inline constexpr uint32_t kOpenProjection = kOpenInfo | kOpenAttributes | kOpenLayout;
inline constexpr uint32_t kOpenLeaseMask = kOpenReader | kOpenSingleWriter | kOpenWritePin;
inline constexpr uint32_t kOpenMask =
    kOpenCreate | kOpenExclusive | kOpenTruncate | kOpenReplace | kOpenAtEnd | kOpenLeaseMask | kOpenRevision;

// The existing 64-bit opaque token reserves zero for uploads. Sequences use
// only 47 bits. Untagged tokens, including older opens, are shared writers.
// Ordering places every writer before every reader within one inode's lease range.
inline constexpr uint64_t kSingleWriterToken = uint64_t{1} << 62;
// Ordinary read descriptions live in the owner FIFO until promoted by a lock.
// Sequence zero in this range is an internal zero-link inode marker, never a grant.
inline constexpr uint64_t kReadOnlyPin = uint64_t{1} << 63;
inline constexpr uint64_t kOrphanPin = kReadOnlyPin;
// Keep descriptor pins above the complete writer scan. Like plain readers,
// these keys never authorize a range mutation or a deferred publication.
inline constexpr uint64_t kWritePin = kReadOnlyPin | (uint64_t{1} << 61);
inline bool IsReaderToken(uint64_t token) {
  return (token & ~(kSequenceLimit - 1)) == kReadOnlyPin && token != kOrphanPin;
}
inline bool IsWritePin(uint64_t token) { return (token & ~(kSequenceLimit - 1)) == kWritePin; }
inline uint64_t LeaseTag(uint32_t flags) {
  if (flags & kOpenWritePin) return kWritePin;
  if (flags & kOpenReader) return kReadOnlyPin;
  return flags & kOpenSingleWriter ? kSingleWriterToken : 0;
}
inline bool ValidOpenFlags(uint32_t flags, bool direct) {
  if ((flags & kOpenWritePin) && !(flags & kOpenReader)) return false;
  if (flags & kOpenProjection)
    return (flags & ~(kOpenAttributes | kOpenLayout)) == (kOpenReader | kOpenRevision | kOpenInfo);
  if (flags & kOpenRevision) return flags == (kOpenRevision | kOpenReader);
  if ((flags & kOpenReader) && (flags & (kOpenSingleWriter | kOpenTruncate | kOpenAtEnd | kOpenReplace))) return false;
  flags &= ~kOpenLeaseMask;
  if (flags & kOpenAtEnd) return flags == kOpenAtEnd;
  if (flags & kOpenReplace) return !direct && flags == (kOpenCreate | kOpenReplace);
  return !(flags & ~kOpenMask) && (!(flags & kOpenExclusive) || (flags & kOpenCreate)) &&
         (!direct || !(flags & kOpenCreate));
}
inline uint32_t OpenFlags(const OpenOptions& o) {
  return (o.create ? kOpenCreate : 0) | (o.exclusive ? kOpenExclusive : 0) | (o.truncate ? kOpenTruncate : 0) |
         (o.access == FileAccess::kReadOnly ? kOpenReader : 0) |
         (o.writer_mode == sdk::WriterMode::kExclusive ? kOpenSingleWriter : 0);
}
inline bool ValidOpenOptions(const OpenOptions& o) {
  if (o.access != FileAccess::kReadWrite && o.access != FileAccess::kReadOnly && o.access != FileAccess::kWriteOnly)
    return false;
  if (o.writer_mode != sdk::WriterMode::kShared && o.writer_mode != sdk::WriterMode::kExclusive) return false;
  return ValidOpenFlags(OpenFlags(o), false) && (o.access != FileAccess::kReadOnly || !o.append);
}
}  // namespace neofs
