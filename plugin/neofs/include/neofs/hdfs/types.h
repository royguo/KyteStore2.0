#pragma once

#include "neofs/sdk/types.h"

namespace neofs::sdk::hdfs {
// Hadoop-facing attributes. Inodes, shard placement and link accounting
// remain available through Client::Stat on the same filesystem.
struct FileStatus {
  std::string path;                                 // Qualified URI by default, or an absolute path per PathFormat.
  uint64_t length = 0;                              // Logical byte length, zero for a directory.
  bool directory = false;                           // Directories are enumerated only by ListStatus.
  uint64_t block_size = 0;                          // Logical input split hint in bytes, zero for directories.
  uint16_t replication = 0;                         // Configured copies of a file, zero for directories.
  int64_t modification_time_ms = kTimeUnavailable;  // Unix milliseconds, -1 if unavailable.
  int64_t access_time_ms = kTimeUnavailable;        // NeoFS does not track reads.
};

using sdk::BlockList;
using sdk::BlockLocation;
struct LocatedFileStatus {
  FileStatus status;  // Same attributes as ListStatus.
  BlockList blocks;   // Constant-size logical layout computed from the listed length.
};

struct FsStatus {
  std::optional<uint64_t> capacity;   // Total backing space in bytes, if known.
  uint64_t used = 0;                  // Estimated physical bytes used by this filesystem, including replicas.
  std::optional<uint64_t> remaining;  // Available backing bytes, if known.
};

using sdk::ContentSummary;
}  // namespace neofs::sdk::hdfs
