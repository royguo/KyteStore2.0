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

inline constexpr size_t kMaxPathBytes = 4096;                  // Including slashes, excluding any string terminator.
inline constexpr size_t kMaxSymlinkBytes = kMaxPathBytes - 1;  // Linux PATH_MAX includes the terminating NUL.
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
  uint64_t capacity_bytes = 0;             // Advisory logical file byte limit set at mkfs. Zero means unbounded.
  bool symbolic_links = false;             // The immutable superblock permits typed, inode-resident link targets.
  bool inode_attributes = false;           // Additional per-inode records supported by every owner of this volume.
  bool operator==(const FilesystemInfo&) const = default;
};

// StatFS counts reachable Meta and Data Blobs, including obsolete records
// and open unlinked files. GetStatus uses linked file lengths instead.
struct FilesystemUsage {
  uint64_t logical_bytes = 0;   // Logical bytes in the scope of the calling API.
  uint64_t physical_bytes = 0;  // Estimated allocated bytes including replicas and page rounding.
};

// Logical input split hint for data processing, independent of extent granularity.
inline constexpr uint64_t kDefaultBlockSize = 128ull << 20;
inline constexpr uint16_t kDefaultReplication = 3;
inline constexpr int64_t kTimeUnavailable = -1;

// Periodic reports from the metadata shards. Each byte field is a gauge.
// A missing or expired report is never an assertion that a shard is empty.
struct SpaceUsage {
  uint64_t capacity_bytes = 0;       // Soft user byte target. Zero means unlimited.
  uint64_t user_bytes = 0;           // Sum of distinct linked file lengths. Sparse holes count.
  uint64_t file_count = 0;           // Visible file inodes including empty files.
  uint64_t directory_count = 0;      // Directories including the filesystem root.
  uint64_t meta_bytes = 0;           // Reachable Meta Blob lengths including obsolete records.
  uint64_t data_bytes = 0;           // Published Data Blob bytes less confirmed discards.
  uint64_t meta_physical_bytes = 0;  // Estimated replicated and page-rounded Meta Blob allocation.
  uint64_t data_physical_bytes = 0;  // Estimated replicated and page-rounded Data Blob allocation.
  uint64_t obsolete_data_bytes = 0;  // Unreferenced records in reachable Data Blobs.
  uint64_t pending_gc_bytes = 0;     // Retired Data Blobs waiting for a fenced checkpoint.
  uint64_t oldest_report_ms = 0;     // Age since receipt of the oldest included report, including SDK cache time.
  uint32_t stale_after_ms = 0;       // Age limit applied by the aggregator.
  uint16_t total_shards = 0;         // Formatted shard count.
  uint16_t reported_shards = 0;      // Last known reports including stale ones.
  uint16_t stale_shards = 0;         // Reports older than the configured freshness window on the last query.
  bool Complete() const {
    return total_shards && reported_shards == total_shards && !stale_shards && oldest_report_ms < stale_after_ms;
  }
};

struct FilesystemStatus {
  FilesystemUsage used;                     // User logical bytes and estimated reachable physical bytes.
  std::optional<uint64_t> capacity_bytes;   // Soft logical limit, absent when unlimited.
  std::optional<uint64_t> remaining_bytes;  // Logical headroom floored at zero.
};

struct ContentSummary {
  // Estimate space for visible names using the default replication policy.
  // Sparse regions, unlink, metadata and GC affect actual Blob consumption.
  uint64_t ReplicatedBytes() const {
    return length > UINT64_MAX / kDefaultReplication ? UINT64_MAX : length * kDefaultReplication;
  }
  uint64_t file_count = 0;       // Visible file names, counting each hard link.
  uint64_t directory_count = 0;  // Includes the starting directory.
  uint64_t length = 0;           // Logical file bytes across these names, before replication.
};

struct CreationAttributes {
  uint32_t mode = UINT32_MAX;  // Permission bits, including sticky and set-ID bits. UINT32_MAX omits this field.
  uint32_t uid = UINT32_MAX;   // Numeric user ID. UINT32_MAX keeps the existing or mount default value.
  uint32_t gid = UINT32_MAX;   // Numeric group ID, with the same sentinel.
  bool Empty() const { return mode == UINT32_MAX && uid == UINT32_MAX && gid == UINT32_MAX; }
  bool Complete() const { return mode <= 07777 && uid != UINT32_MAX && gid != UINT32_MAX; }
  bool operator==(const CreationAttributes&) const = default;
};

// Special inodes are namespace objects. Data transport for FIFOs and Unix
// sockets is local to the Linux kernel. Device numbers are metadata only.
enum class NodeKind : uint8_t { kNone, kFifo, kSocket, kBlock, kCharacter };
struct SpecialNode {
  NodeKind kind = NodeKind::kNone;  // Ordinary files, symlinks and directories have kNone.
  uint32_t device = 0;              // 12-bit major followed by 20-bit minor for device nodes.
  bool Valid() const {
    return kind >= NodeKind::kFifo && kind <= NodeKind::kCharacter &&
           (!device || kind == NodeKind::kBlock || kind == NodeKind::kCharacter);
  }
  bool operator==(const SpecialNode&) const = default;
};
struct FileInfo {
  static constexpr int64_t access_time_ms = kTimeUnavailable;  // Reading never updates metadata.
  uint64_t BlockSize() const { return inode && !directory ? kDefaultBlockSize : 0; }
  uint16_t Replication() const { return inode && !directory ? kDefaultReplication : 0; }

  bool IsStriped() const;  // Whether this directory has a fixed distributed layout.
  std::string name;        // Final component, "/" for root, or empty for FStat on an open handle.
  Inode inode = 0;         // Stable across moves, including cross-shard rename. Zero means unset.
  bool directory = false;  // True for directories. Mutually exclusive with symlink.
  uint64_t size = 0;       // File length in bytes, zero for directories.
  uint32_t nlink = 0;      // Regular-file names. Zero for directories and handles surviving the last unlink.
  int64_t creation_time_ms = kTimeUnavailable;      // Unix milliseconds. Unavailable on the implicit root.
  int64_t modification_time_ms = kTimeUnavailable;  // Unix milliseconds. Unavailable on striped directories.
  bool symlink = false;   // The final component is a symbolic link. Size is its target length in bytes.
  SpecialNode special{};  // Node type and device identity for non-data objects.
  void CopyAttributes(const FileInfo& other) {
    special = other.special;
    symlink = other.symlink;
    size = other.size;
    nlink = other.nlink;
    creation_time_ms = other.creation_time_ms;
    modification_time_ms = other.modification_time_ms;
  }
};

struct PathInfo {
  std::string path;  // Absolute path in the client's filesystem.
  FileInfo file;     // Attributes observed for this path.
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
