#pragma once

#include <fuse_lowlevel.h>

#include <unordered_map>

#include "adapters/posix/writers.h"
#include "cached_pages.h"
#include "locks.h"
#include "lookup_cache.h"
#include "metadata_window.h"
#include "neofs/posix/file.h"
#include "read_window.h"
#include "write_window.h"

namespace neofs::mount {
using sdk::DirectoryHandle;
using sdk::FileInfo;
using sdk::Inode;
using sdk::posix::File;

// A lookup is a local reference to a name, not an open SDK lease. The
// directory handles are stable across parent renames. Recheck the inode
// before using a name. Never reconstruct a path from kernel dentries.
struct Node {
  DirectoryHandle parent;     // Containing directory, unused for the root.
  DirectoryHandle directory;  // Child directory for relative operations, empty for regular files.
  Inode parent_id;            // Value reported for "..".
  std::string name;           // Last observed binding under parent.
  uint64_t lookups;           // Successful entry/create replies minus FORGET counts.
  uint64_t readers = 0;       // Linux GETATTR can omit fh for fstat. Do not reuse a name while a reader is pinned.
  // Linux OPEN only carries an inode. If a cached name was rebound,
  // require a fresh path walk after returning ESTALE, even if another
  // LOOKUP of the new name completed in the meantime.
  enum class Binding { Fresh, Cached, Rebound, Retry };
  Binding binding = Binding::Fresh;  // Dispatcher only.
  // A shared lock file may grow between every LOOKUP and OPEN. Retire
  // positive TTLs for its remaining kernel lifetime. Keep the alias
  // barrier above separate: a stale name must still fail an identity check.
  enum class LockAccess { None, Revalidate, Uncached };
  LockAccess locks = LockAccess::None;
  void Granted() {
    DataChanged();
    if (locks == LockAccess::None) locks = binding == Binding::Cached ? LockAccess::Revalidate : LockAccess::Uncached;
  }
  void LookedUp() {
    if (locks == LockAccess::Revalidate) locks = LockAccess::Uncached;
  }
  LookupCache::Ticket retiring{};  // Only present while changing a previously cached name.
  bool NeedsLookup() {
    if (binding != Binding::Rebound && binding != Binding::Retry) return false;
    binding = Binding::Retry;
    return true;
  }
  // OPEN cannot replace i_size. Keep the last published length for the
  // kernel inode, even when its positive dentry expires before OPEN.
  uint64_t published_size = 0;  // Bytes in the most recent reply for this inode.
  // A positioned write can extend EOF, and append/mmap do not report the
  // final length. The dispatcher invalidates before submission, including
  // ambiguous failures. Only a new attribute reply can prove the length.
  void DataChanged() {
    published_size = UINT64_MAX;
    pages = {};
  }
  bool Matches(const FileInfo& info) const {
    return !info.directory && !info.symlink && !info.special.Valid() && published_size == info.size;
  }
  CachedPages pages{};  // Lives until the kernel forgets this inode.
};

struct OpenFile final : File {
  using File::Acquire;
  using File::File;
  using File::Runtime;
  using File::SubmitWrite;
  using File::TryReleaseReader;
  bool first_read = true;       // Only the first READ can confirm a cold open.
  ReadWindow::Count pending{};  // Stable until RELEASE drains the replies for this file.
  // RELEASE may run after close(2) returned, and Linux ignores its status.
  // Keep the first failed submission visible at all barriers, including a
  // second FLUSH from dup/fork. Still drain later submissions on error.
  int WriteResult(int error, bool writeback = false) {
    // A denied grant accepts no bytes. An application can retry it on
    // this same fd. A dirty page has no synchronous caller to notify.
    if (error == EBUSY && !writeback) return error;
    if (error && !write_error) write_error = error;
    return error;
  }
  int Barrier(int error) {
    WriteResult(error, true);
    return write_error;
  }

 private:
  int write_error = 0;  // First write or publication error on this open description.
};

struct Directory {
  sdk::DirectoryStream stream;                 // Opaque SDK cursor and at most one directory page.
  std::optional<sdk::InodeAttributes> fields;  // Held with the pending name across short READDIRPLUS buffers.
  std::optional<FileInfo> pending;             // An entry that did not fit in the last kernel buffer.
  DirectoryHandle identity;  // Keep the parent identity even if the kernel forgets its entry during a scan.
  DirectoryHandle child;     // Identity paired with pending, also retained on a short buffer.
  off_t offset = 0;          // Next synthetic position including "." and "..".
  Inode parent = 0;          // Parent at open time.
};

// Owned by the foreground FUSE session. A single dispatcher owns the tables.
// SDK network IO and lease renewal run on the SDK's existing runtime.
class Mount {
 public:
  explicit Mount(sdk::Client& client, bool immutable = false, bool other_users = false,
                 uint32_t ttl_ms = LookupCache::kDefaultMs, bool profile_dispatch = false, uint32_t trace_requests = 0)
      : client(client),
        other_users(other_users),
        immutable(immutable),
        names(immutable || other_users ? 0 : ttl_ms),
        writers(client),
        writes(client.GetClientStats()),
        reads(client.GetClientStats()),
        metadata(OpenFile::Runtime(client), client.GetClientStats(), profile_dispatch, trace_requests) {}
  double MetadataTTL() const { return immutable ? 60.0 : 0.0; }
  void ConfigureFile(fuse_file_info& fi, bool reuse = false) const {
    // A cold open discards older pages. Both CREATE and OPEN must allow
    // shared read-only mappings, including on an O_RDWR description.
    fi.direct_io = 0;
    fi.keep_cache = immutable || reuse;
  }
  int Run(const char* path);
  static fuse_lowlevel_ops Operations();
  void Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory = {});
  void Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory,
                const DirectoryHandle& containing);
  void Forget(Inode id, uint64_t count);
  int CheckEdit(Inode id);
  void DataChanged(Inode id) {
    if (auto it = nodes.find(id); it != nodes.end()) it->second.DataChanged();
  }
  sdk::Client& client;
  std::unordered_map<Inode, Node> nodes;
  bool inode_attributes = false;  // Volume understands the optional per-inode attributes.
  const bool other_users;         // Explicit Linux allow_other. Kernel mode checks remain mandatory.
  const bool immutable;  // Caller guarantees all publishers leave this dataset unchanged. Forces a read-only mount.
  LookupCache names;     // Kernel TTL and retirement of obsolete bindings.
  uint64_t cached_entries = 0;      // Positive name TTLs issued to Linux.
  uint64_t retirements = 0;         // Obsolete dentries submitted for invalidation.
  uint64_t revalidations = 0;       // OPENs requiring a fresh Linux path walk.
  Locks locks;                      // POSIX close tracking and deferred blocking syscalls.
  sdk::posix::WriterTable writers;  // One data lease per writable inode, outlives all open descriptions.
  WriteWindow writes;               // Distinct inodes can publish concurrently on the shared runtime.
  ReadWindow reads;                 // Admission and shutdown barrier shared by all open files.
  std::unordered_map<uint64_t, OpenFile> files;
  std::unordered_map<uint64_t, Directory> directories;
  uint64_t next_handle = 1;
  uint64_t plus_entries = 0;  // Non-dot entries successfully returned with attributes.
  uint64_t lookups = 0;       // Kernel LOOKUP requests, excluding directory enumeration.
  uint64_t getattr = 0;       // Kernel GETATTR requests, including opened descriptions.
  uint64_t reuse = 0;         // Read-only reopens allowed to retain pages after a matching revision.
  uint64_t cold = 0;          // Read-only opens requiring fresh pages, including first opens.
  uint64_t read_calls = 0;    // Kernel READ requests, including readahead and mmap faults.
  uint64_t read_bytes = 0;    // Total bytes requested by the kernel, before EOF clipping.
  MetadataWindow metadata;    // Drain before destroying any table used by a callback.
};
}  // namespace neofs::mount
