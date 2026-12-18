#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "kytestore/cpp/status.h"

namespace neofs::sdk {
using Status = kytestore::Status;
using Inode = uint64_t;

inline constexpr size_t kMaxPathBytes = 4096;  // Including slashes, excluding any string terminator.
inline constexpr uint32_t kMaxFileBytes =
    4096;  // Whole-file IO bound and extent block size. Ingest supports larger inputs.
inline constexpr uint32_t kMaxRangeBytes = 256u << 10;  // Max bytes in a single positioned or append request.
inline constexpr uint32_t kDefaultRpcMergeFileSizeUpperLimit =
    256u << 10;  // Maximum file size in bytes for RPC merging by default.
inline constexpr uint32_t kMaxRpcMergeFileSizeUpperLimit =
    1u << 20;                                             // Largest configurable per-file RPC merge limit in bytes.
inline constexpr uint32_t kMaxIngestRpcBytes = 4u << 20;  // Payload only, excludes routing and names.
inline constexpr uint32_t kMaxIngestRpcFiles = 256;       // Also bounds a single transaction's directory edits.
inline constexpr uint32_t kMaxList = 512;
inline constexpr uint32_t kMaxBatch = 64;            // Per ordinary mutation RPC.
inline constexpr uint32_t kMaxReadRpcItems = 256;    // Whole files or ranges per owner RPC, up to 1 MiB of data.
inline constexpr uint32_t kMaxLookupRpcItems = 256;  // Names or direct inode IDs per metadata-only lookup RPC.
inline constexpr uint32_t kMaxRenameBatch = 65536;   // Name pairs per RenameMany call, split by the SDK.
inline constexpr uint32_t kMaxReadBatch = 4096;      // Per client lookup or read window.
inline constexpr uint32_t kMaxIngestBatch = 4096;    // Per unordered, create-only ingest window.

struct FilesystemInfo {
  uint64_t cluster_id = 0;     // High half of the immutable superblock Blob ID.
  uint64_t filesystem_id = 0;  // Low half, unique within the cluster.
  uint16_t version = 0;        // On-disk format version.
  uint16_t namespace_id = 0;   // Business namespace holding this filesystem.
  uint16_t shard_count = 0;    // Logical metadata shards, independent of the live NM count.
  uint32_t segments = 0;       // Maximum live segments per shard, excluding temporary GC output.
  uint64_t segment_bytes = 0;  // Maximum bytes per segment including framing.
  uint32_t rpc_merge_filesize_upper_limit =
      kDefaultRpcMergeFileSizeUpperLimit;  // Largest file in bytes eligible for RPC merging, set at mkfs.
  bool operator==(const FilesystemInfo&) const = default;
};

// Estimated usage of the dedicated Blob namespace, including metadata,
// obsolete versions pending GC and open, unlinked files.
struct FilesystemUsage {
  uint64_t logical_bytes = 0;   // Retained Blob bytes before replication.
  uint64_t physical_bytes = 0;  // Estimated allocated bytes including replicas and page rounding.
};

// Logical input split hint for data processing, independent of extent granularity.
inline constexpr uint64_t kDefaultBlockSize = 128ull << 20;
inline constexpr uint16_t kDefaultReplication = 3;
inline constexpr int64_t kTimeUnavailable = -1;

struct FilesystemStatus {
  FilesystemUsage used;                     // Namespace consumption including space awaiting GC.
  std::optional<uint64_t> capacity_bytes;   // Unknown without a namespace quota or backing pool size.
  std::optional<uint64_t> remaining_bytes;  // Unknown when the allocator cannot report available space.
};

struct ContentSummary {
  uint64_t file_count = 0;       // Visible file names, counting each hard link.
  uint64_t directory_count = 0;  // Includes the starting directory.
  uint64_t length = 0;           // Logical file bytes across these names, before replication.
};

struct FileInfo {
  static constexpr int64_t access_time_ms = kTimeUnavailable;  // Reading never updates metadata.
  uint64_t BlockSize() const { return inode && !directory ? kDefaultBlockSize : 0; }
  uint16_t Replication() const { return inode && !directory ? kDefaultReplication : 0; }

  bool IsStriped() const;  // Whether this directory has a fixed distributed layout.
  std::string name;        // Final component, "/" for root, or empty for FStat on an open handle.
  Inode inode = 0;         // Stable across moves, including cross-shard rename. Zero means unset.
  bool directory = false;  // True for directories, false for regular files.
  uint64_t size = 0;       // File length in bytes, zero for directories.
  uint32_t nlink = 0;      // Regular-file names. Zero for directories and handles surviving the last unlink.
  int64_t creation_time_ms = kTimeUnavailable;      // Unix milliseconds. Unavailable on the implicit root.
  int64_t modification_time_ms = kTimeUnavailable;  // Unix milliseconds. Unavailable on striped directories.
  void CopyAttributes(const FileInfo& other) {
    size = other.size;
    nlink = other.nlink;
    creation_time_ms = other.creation_time_ms;
    modification_time_ms = other.modification_time_ms;
  }
};

using Entry = FileInfo;  // A directory listing returns the same attributes as Stat.

// A compact description of whole logical blocks intersecting a byte interval.
// Even an INT64_MAX sparse file has a constant-size description.
struct BlockLocation {
  uint64_t offset = 0;  // Absolute start of the split.
  uint64_t length = 0;  // Bytes up to the next boundary or EOF.
};
struct BlockList {
  uint64_t first = 0;       // Byte offset of the first matching block.
  uint64_t count = 0;       // Matching block count. Zero for directories and empty intervals.
  uint64_t file_size = 0;   // Observed logical EOF in bytes.
  uint64_t block_size = 0;  // Logical split size in bytes. No host information is available.
  std::optional<BlockLocation> At(uint64_t index) const;
  static BlockList ForFile(const FileInfo& file, uint64_t start = 0, uint64_t length = UINT64_MAX);
  static BlockList ForLength(uint64_t size, uint64_t block, uint64_t start, uint64_t length);
};
}  // namespace neofs::sdk
