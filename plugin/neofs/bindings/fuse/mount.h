#pragma once

#include <fuse_lowlevel.h>

#include <unordered_map>

#include "neofs/posix/file.h"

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

struct Directory {
  sdk::DirectoryStream stream;      // Opaque SDK cursor and at most one directory page.
  std::optional<FileInfo> pending;  // An entry that did not fit in the last kernel buffer.
  off_t offset = 0;                 // Next synthetic position including "." and "..".
  Inode parent = 0;                 // Parent at open time.
};

// Owned by the foreground FUSE session. A single dispatcher owns the tables.
// SDK network IO and lease renewal run on the SDK's existing runtime.
class Mount {
 public:
  explicit Mount(sdk::Client& client) : client(client) {}
  int Run(const char* path);
  static fuse_lowlevel_ops Operations();
  void Remember(const FileInfo& info, Inode parent, const DirectoryHandle& directory = {});
  void Forget(Inode id, uint64_t count);
  int Attributes(Inode id, FileInfo& out);
  sdk::Client& client;
  std::unordered_map<Inode, Node> nodes;
  std::unordered_map<uint64_t, File> files;
  std::unordered_map<uint64_t, Directory> directories;
  uint64_t next_handle = 1;
};
}  // namespace neofs::mount
