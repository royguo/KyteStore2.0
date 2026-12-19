#pragma once

#include <functional>

#include "neofs/hdfs/input_stream.h"
#include "neofs/hdfs/output_stream.h"
#include "neofs/hdfs/types.h"
#include "neofs/sdk/client.h"

namespace neofs::sdk::hdfs {
using sdk::RenameMode;
// Controls working directory, resolved paths, FileStatus paths and filter arguments.
enum class PathFormat { kQualified, kAbsolute };
using PathFilter = std::function<bool(std::string_view)>;
// Pull one result at a time. EOF is represented by an empty optional.
class StatusIterator {
 public:
  Status Next(std::optional<FileStatus>& out);
  Status Next(std::optional<LocatedFileStatus>& out);

 private:
  friend class FileSystem;
  sdk::StatusIterator cursor_;         // Native path and opaque listing positions.
  PathFilter filter_;                  // Applied to the same path the caller receives.
  const Client* qualifier_ = nullptr;  // Borrowed from the view for URI formatting only.
};
// Filesystem API for Hadoop-style workloads over a native NeoFS Client.
// Keep the Client alive through all views and streams. Creating a view
// performs no I/O. The working directory is shared with the native client.
class FileSystem {
 public:
  explicit FileSystem(Client& client, PathFormat format = PathFormat::kQualified)
      : client_(client), qualifier_(format == PathFormat::kQualified ? &client : nullptr) {}

  // Filesystem identity, local path operations and defaults.
  Status GetScheme(std::string& scheme) const;
  Status GetUri(std::string& uri) const;
  // The filesystem root. NeoFS has no per-user home directories.
  Status GetHomeDirectory(std::string& home) const;
  Status GetWorkingDirectory(std::string& path) const;
  Status SetWorkingDirectory(std::string_view path) const;
  Status ResolvePath(std::string_view path, std::string& absolute) const;
  Status HasPathCapability(std::string_view path, std::string_view capability, bool& supported) const;
  Status MakeQualified(std::string_view path, std::string& uri) const;
  uint64_t GetDefaultBlockSize() const;
  uint16_t GetDefaultReplication() const;
  Status GetStatus(FsStatus& status) const;
  // Logical bytes summed by name, including each hard link. Directories require a walk.
  Status GetUsed(std::string_view path, uint64_t& bytes) const;
  // Same sampled logical usage as GetStatus, counting each linked inode once.
  Status GetUsed(uint64_t& bytes) const;

  // Attributes and directory operations. Pass -1 for an unchanged time.
  // Setting atime is unsupported and fails before changing mtime.
  Status GetFileStatuses(std::span<const std::string> paths, std::vector<FileStatus>& out) const;
  Status GetFileStatus(std::string_view path, FileStatus& status) const;
  Status Exists(std::string_view path, bool& found) const;
  Status IsFile(std::string_view path, bool& found) const;
  Status IsDirectory(std::string_view path, bool& found) const;
  Status SetTimes(std::string_view path, int64_t mtime_ms, int64_t atime_ms = kTimeUnavailable) const;
  Status Mkdir(std::string_view path) const;  // One level. Existing directories succeed.
  Status Mkdirs(std::string_view path) const;
  // Local and striped directories support paged recursive deletion. A partial
  // walk can be resumed on the same tree. The root cannot be removed.
  Status Delete(std::string_view path, bool recursive) const;
  // Only an initially missing target yields success with removed=false.
  Status Delete(std::string_view path, bool recursive, bool& removed) const;
  // An existing directory receives the basename. No destination entry is overwritten.
  Status Rename(std::string_view source, std::string_view destination) const;
  // Missing paths and destination conflicts yield success with renamed=false.
  // All other failures preserve the output, including an uncertain commit.
  Status Rename(std::string_view source, std::string_view destination, bool& renamed) const;
  // Explicit mode uses the exact destination, even when it is a directory.
  Status Rename(std::string_view source, std::string_view destination, RenameMode mode) const;
  Status GetContentSummary(std::string_view path, ContentSummary& summary) const;
  // Visitors borrow one result per invocation. An error stops the walk.
  using Visitor = std::function<Status(const FileStatus&)>;
  Status ListStatus(std::string_view path, const Visitor& visit) const;
  Status ListStatus(std::string_view path, const PathFilter& filter, const Visitor& visit) const;
  Status ListStatus(std::span<const std::string_view> paths, const PathFilter& filter, const Visitor& visit) const;
  Status ListStatusIterator(std::string_view path, StatusIterator& out, uint32_t page_size = 64,
                            PathFilter filter = {}) const;
  Status ListFiles(std::string_view path, bool recursive, StatusIterator& out, uint32_t page_size = 64) const;
  Status GlobStatus(std::string_view pattern, const PathFilter& filter, const Visitor& visit) const;
  Status GlobStatus(std::string_view pattern, const Visitor& visit) const;
  // Logical splits for scheduling. No physical hosts, racks or volume IDs are advertised.
  Status GetFileBlockLocations(std::string_view path, uint64_t start, uint64_t length, BlockList& blocks) const;
  using LocatedVisitor = std::function<Status(const LocatedFileStatus&)>;
  Status GetFileBlockLocations(const FileStatus& file, uint64_t start, uint64_t length, BlockList& blocks) const;
  Status ListLocatedStatus(std::string_view path, const PathFilter& filter, const LocatedVisitor& visit) const;
  Status ListFilesLocated(std::string_view path, bool recursive, const LocatedVisitor& visit) const;
  Status ListLocatedStatus(std::string_view path, const LocatedVisitor& visit) const;
  Status ListFiles(std::string_view path, bool recursive, const Visitor& visit) const;

  // Exclusive empty-file creation, including missing parents. The boolean overload
  // reports an existing name as success with created=false.
  Status CreateNewFile(std::string_view path, bool& created) const;
  Status CreateNewFile(std::string_view path) const;
  // Synchronous. Only shrinking or retaining the current length is permitted.
  Status Truncate(std::string_view path, uint64_t length) const;
  // Explicitly fence even a live exclusive writer. Retry an uncertain result
  // with the same native client and path. Reopen separately after success.
  Status RecoverLease(std::string_view path, bool& recovered) const;
  Status IsFileClosed(std::string_view path, bool& closed) const;

  // Streams. Supply a new or closed output. Open requires an existing file.
  // Create makes missing parents and defaults to overwrite with a fresh inode.
  // Pass false for exclusive creation. CreateNonRecursive defaults to no overwrite.
  // Create and Append hold an exclusive writer lease until close or expiry.
  // Incompatible writers return BUSY. Readers remain valid.
  Status Open(std::string_view path, InputStream& stream) const;
  // Initial sequential hint only. Positioned and large reads retain the native RPC limit.
  Status OpenWithHint(std::string_view path, uint32_t initial_bytes, InputStream& stream) const;
  Status Open(std::string_view path, uint32_t buffer_bytes, InputStream& stream) const;
  Status Create(std::string_view path, OutputStream& stream) const;
  Status Create(std::string_view path, bool overwrite, OutputStream& stream) const;
  Status CreateNonRecursive(std::string_view path, bool overwrite, OutputStream& stream) const;
  Status CreateNonRecursive(std::string_view path, OutputStream& stream) const {
    return CreateNonRecursive(path, false, stream);
  }
  Status Append(std::string_view path, OutputStream& stream) const;

 private:
  Client& client_;           // Owns the connections, worker threads, cwd and lease manager.
  const Client* qualifier_;  // The same client for qualified paths, null for raw absolute paths.
};
}  // namespace neofs::sdk::hdfs
