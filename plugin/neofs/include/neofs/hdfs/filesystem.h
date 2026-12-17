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
  Status SetTimes(std::string_view path, int64_t mtime_ms, int64_t atime_ms = kTimeUnavailable) const;
  Status Mkdirs(std::string_view path) const;
  Status GetContentSummary(std::string_view path, ContentSummary& summary) const;
  // Visitors borrow one result per invocation. An error stops the walk.
  using Visitor = std::function<Status(const FileStatus&)>;
  Status ListStatus(std::string_view path, const Visitor& visit) const;
  Status ListFiles(std::string_view path, bool recursive, const Visitor& visit) const;

  // Streams. Supply a new or closed output. Open requires an existing file.
  // Create requires an existing parent and fails if the name is taken.
  // This is exclusive name creation, without a single-writer guarantee.
  Status Open(std::string_view path, InputStream& stream) const;
  Status Create(std::string_view path, OutputStream& stream) const;

 private:
  Client& client_;  // Owns the connections, worker threads, cwd and lease manager.
};
}  // namespace neofs::sdk::hdfs
