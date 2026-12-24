#pragma once

#include <fuse_lowlevel.h>

#include <unordered_map>

#include "neofs/posix/file.h"
#include "read_window.h"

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
};

struct OpenFile final : File {
  using File::File;
  ReadWindow::Count pending = 0;  // Stable until RELEASE drains the replies for this file.
};

struct Directory {
  sdk::DirectoryStream stream;      // Opaque SDK cursor and at most one directory page.
  std::optional<FileInfo> pending;  // An entry that did not fit in the last kernel buffer.
  DirectoryHandle identity;         // Keep the parent identity even if the kernel forgets its entry during a scan.
  DirectoryHandle child;            // Identity paired with pending, also retained on a short buffer.
  off_t offset = 0;                 // Next synthetic position including "." and "..".
  Inode parent = 0;                 // Parent at open time.
};

// Owned by the foreground FUSE session. A single dispatcher owns the tables.
// SDK network IO and lease renewal run on the SDK's existing runtime.
class Mount {
 public:
  explicit Mount(sdk::Client& client, bool immutable = false)
      : client(client), immutable(immutable), reads(client.GetClientStats()) {}
  double MetadataTTL() const { return immutable ? 60.0 : 0.0; }
  int Run(const char* path);
  static fuse_lowlevel_ops Operations();
  void Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory = {});
  void Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory,
                const DirectoryHandle& containing);
  void Forget(Inode id, uint64_t count);
  int Attributes(Inode id, FileInfo& out);
  sdk::Client& client;
  std::unordered_map<Inode, Node> nodes;
  const bool immutable;  // Caller guarantees all publishers leave this dataset unchanged. Forces a read-only mount.
  ReadWindow reads;      // Admission and shutdown barrier shared by all open files.
  std::unordered_map<uint64_t, OpenFile> files;
  std::unordered_map<uint64_t, Directory> directories;
  uint64_t next_handle = 1;
  uint64_t plus_entries = 0;  // Non-dot entries successfully returned with attributes.
  uint64_t lookups = 0;       // Kernel LOOKUP requests, excluding directory enumeration.
  uint64_t getattr = 0;       // Kernel GETATTR requests, including opened descriptions.
};
}  // namespace neofs::mount
