#pragma once

#include <sys/statvfs.h>

#include <cerrno>
#include <climits>

#include "neofs/sdk/types.h"

namespace neofs::sdk::posix {
// Linux can send GETATTR without fh even for fstat. Never report a
// replacement's attributes. Only search open descriptions on a stale name.
inline int ResolveAttributes(Inode id, int error, FileInfo& out, const auto& files) {
  if (!error && out.inode == id) return 0;
  if (error && error != ENOENT && error != ESTALE) return error;
  for (const auto& [_, file] : files)
    if (file.Id() == id) return file.Stat(out);
  return error ? error : ESTALE;
}

inline struct statvfs Volume(const FilesystemStatus& status) {
  struct statvfs fs {};
  fs.f_bsize = fs.f_frsize = kMaxFileBytes;
  fs.f_namemax = NAME_MAX;
  // Only the soft limit describes the logical capacity. Leave counts
  // unknown (zero) when the filesystem has no configured limit.
  if (status.capacity_bytes && status.remaining_bytes) {
    fs.f_blocks = *status.capacity_bytes / fs.f_frsize + (*status.capacity_bytes % fs.f_frsize != 0);
    fs.f_bavail = fs.f_bfree = *status.remaining_bytes / fs.f_frsize;
  }
  return fs;
}
}  // namespace neofs::sdk::posix
