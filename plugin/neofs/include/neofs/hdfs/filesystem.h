#pragma once

#include <functional>

#include "neofs/hdfs/input_stream.h"
#include "neofs/hdfs/output_stream.h"
#include "neofs/hdfs/types.h"
#include "neofs/sdk/client.h"

namespace neofs::sdk::hdfs {
// Filesystem API for Hadoop-style workloads over a native NeoFS Client.
// Keep the Client alive through all views and streams. Creating a view
// performs no I/O. The working directory is shared with the native client.
class FileSystem {
 public:
  explicit FileSystem(Client& client) : client_(client) {}

  // Filesystem identity, local path operations and defaults.
  Status GetUri(std::string& uri) const;
  Status GetWorkingDirectory(std::string& path) const;
  Status SetWorkingDirectory(std::string_view path) const;
  Status ResolvePath(std::string_view path, std::string& absolute) const;
  Status MakeQualified(std::string_view path, std::string& uri) const;
  uint64_t GetDefaultBlockSize() const;
  uint16_t GetDefaultReplication() const;
  Status GetStatus(FsStatus& status) const;

  // Attributes and directory operations. Pass -1 for an unchanged time.
  // Setting atime is unsupported and fails before changing mtime.
  Status GetFileStatus(std::string_view path, FileStatus& status) const;
  Status Exists(std::string_view path, bool& found) const;
  Status IsFile(std::string_view path, bool& found) const;
  Status IsDirectory(std::string_view path, bool& found) const;
  Status SetTimes(std::string_view path, int64_t mtime_ms, int64_t atime_ms = kTimeUnavailable) const;
  Status Mkdirs(std::string_view path) const;
  // Recursive deletion is paged and can partially succeed. Serialize structural
  // edits. Root and permanent striped directories cannot be deleted.
  Status Delete(std::string_view path, bool recursive) const;
  // An existing directory receives the basename. No destination entry is overwritten.
  Status Rename(std::string_view source, std::string_view destination) const;
  Status GetContentSummary(std::string_view path, ContentSummary& summary) const;
  // Visitors borrow one result per invocation. An error stops the walk.
  using Visitor = std::function<Status(const FileStatus&)>;
  Status ListStatus(std::string_view path, const Visitor& visit) const;
  Status GlobStatus(std::string_view pattern, const Visitor& visit) const;
  // Logical splits for scheduling. No physical hosts, racks or volume IDs are advertised.
  Status GetFileBlockLocations(std::string_view path, uint64_t start, uint64_t length, BlockList& blocks) const;
  using LocatedVisitor = std::function<Status(const LocatedFileStatus&)>;
  Status ListLocatedStatus(std::string_view path, const LocatedVisitor& visit) const;
  Status ListFiles(std::string_view path, bool recursive, const Visitor& visit) const;

  // Exclusive empty-file creation without a stream. The parent must exist.
  Status CreateNewFile(std::string_view path) const;
  // Synchronous. Only shrinking or retaining the current length is permitted.
  Status Truncate(std::string_view path, uint64_t length) const;
  // Explicitly fence even a live exclusive writer. Retry an uncertain result
  // with the same native client and path. Reopen separately after success.
  Status RecoverLease(std::string_view path, bool& recovered) const;
  Status IsFileClosed(std::string_view path, bool& closed) const;

  // Streams. Supply a new or closed output. Open requires an existing file.
  // Create needs an existing parent. Overwrite is opt-in and allocates a fresh inode.
  // Create and Append hold an exclusive writer lease until close or expiry.
  // Incompatible writers return BUSY. Readers remain valid. Replacing a name
  // bound to a foreign inode returns UNSUPPORTED.
  Status Open(std::string_view path, InputStream& stream) const;
  Status Create(std::string_view path, OutputStream& stream) const;
  Status Create(std::string_view path, bool overwrite, OutputStream& stream) const;
  Status Append(std::string_view path, OutputStream& stream) const;

 private:
  Client& client_;  // Owns the connections, worker threads, cwd and lease manager.
};
}  // namespace neofs::sdk::hdfs
