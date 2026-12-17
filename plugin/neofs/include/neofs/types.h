#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "kytestore/cpp/status.h"

namespace neofs {
using Status = kytestore::Status;
using Inode = uint64_t;
// A lease survives NM process restarts. The opening SDK renews live handles by default.
// Treat the token as opaque and close the handle as soon as it is no longer needed.
inline constexpr uint64_t kFileLeaseMs = 60000;
class FileHandle {
 public:
  Inode inode = 0;     // Stable identity returned by OpenFile. Treat as read-only.
  uint64_t token = 0;  // Opaque lease identity. Copies share the same open and position.

 private:
  friend class Sdk;
  struct State;
  std::shared_ptr<State> state_;  // Per-open SDK state, independent of the wire token.
};

enum class FileAccess { kReadWrite, kReadOnly, kWriteOnly };
enum class SeekWhence { kSet, kCurrent, kEnd, kData, kHole };

// Status flags of one open file description. Creation and truncation
// are one-shot operations and never appear in these flags.
struct FileFlags {
  FileAccess access = FileAccess::kReadWrite;  // Immutable mode chosen at open.
  bool append = false;                         // Shared by descriptors created through Dup.
};

struct OpenOptions {
  FileAccess access = FileAccess::kReadWrite;  // SDK access mode for this open, independent of other opens.
  bool create = false;                         // Create an empty regular file when missing.
  bool exclusive = false;                      // Require create and reject an existing name.
  bool truncate = false;                       // Set the size to zero in the same edit as a writable open.
  bool append = false;  // Sequential Write uses the owner's current EOF. PWrite stays positioned.
};
enum class RenameMode { kNoReplace, kReplace };
// Select how StatMany and whole-file PRead pack owner-local requests. Results always follow the input order.
enum class ReadOrder { kInput, kDirectoryHash };
enum class DirectoryLayout { kLocal, kStriped };

struct DirectoryOptions {
  // Explicit permanent layout across all shards, including on a single-shard filesystem.
  static constexpr uint32_t kAllShards = UINT32_MAX;
  // Fixed at creation. One local shard by default. Wider directories are permanent.
  uint32_t stripe_count = 1;
  bool Valid(uint16_t shards) const { return stripe_count == kAllShards || (stripe_count && stripe_count <= shards); }
};
// An ordering hint for bulk ingest. Use ShardFor to determine placement for any directory.
uint64_t DirectoryHash(std::string_view name);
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

struct ResourceLimits {
  uint32_t cpu_cores = 0;     // Required CPU budget in logical cores for a server or SDK.
  uint64_t memory_bytes = 0;  // Required total budget in bytes for a server or SDK.
};

// Opt in at single-threaded Linux process startup only. Restricts CPU affinity and lowers the
// hard virtual address-space limit for the whole process. Never called implicitly by Sdk::Open.
Status SetProcessLimits(ResourceLimits limits);

// Resolved once at Open. Every queue and dispatcher uses this same plan.
struct ClientSettings {
  ResourceLimits resources{};        // Effective budget after host constraints.
  uint32_t max_lookups_per_rpc = 0;  // Names per owner request.
  uint32_t max_reads_per_rpc = 0;    // Whole files or ranges per owner request.
  uint32_t async_read_depth = 0;     // Running and queued read submissions.
  uint32_t async_read_workers = 0;   // Maximum lazy read queue workers.
  uint32_t ingest_rpc_bytes = 0;     // Default payload limit in bytes before per-call overrides.
  uint32_t ingest_rpc_files = 0;     // Default file count before per-call overrides.
};

struct ClientStats {
  uint64_t read_rpcs = 0;        // Peer sends for positioned reads, whole-file batches and StatMany, including retries.
  uint64_t duplicates = 0;       // Repeated names answered from another slot of the same read window.
  uint64_t rejected = 0;         // Calls rejected at local admission before sending any request.
  uint32_t parallelism = 0;      // Maximum participating threads for one batch, including the caller.
  uint32_t max_calls = 0;        // Maximum number of active foreground calls on this SDK.
  uint64_t work_bytes = 0;       // Budget for in-flight foreground reservations.
  uint64_t create_rpcs = 0;      // Batched creates and stream frame sends, including retries.
  uint64_t peer_rpcs = 0;        // All foreground SDK-to-owner attempts, including redirects and retries.
  uint64_t grouped_reads = 0;    // Point reads grouped by the SDK, including asynchronous handle reads.
  uint64_t read_groups = 0;      // Groups before per-shard routing and deduplication.
  uint64_t queue_rejected = 0;   // Reads refused before dispatch by the SDK queue.
  ClientSettings settings{};     // Effective settings, empty before a successful Open.
  uint64_t async_peer_rpcs = 0;  // Subset of peer_rpcs accepted by the native asynchronous read transport.
};

struct Options {
  std::string coordinator_endpoints;  // Comma-separated Coordinator seed addresses.
  uint16_t namespace_id = 1;          // One filesystem per existing business namespace.
  uint16_t shard_count = 0;           // Zero discovers the formatted count. Nonzero requires an exact match.
  uint32_t ipv4 = 0x7f000001;         // Bind and advertise this IPv4 address in host byte order.
  uint16_t batch_parallelism = 0;     // Zero sizes from the CPU budget. Explicit 1..16 is capped by resources.
  uint16_t port = 0;                  // Local TCP peer port, zero lets the OS select it.
  ResourceLimits resources{};         // Required per SDK. No process-wide changes.
  std::optional<uint32_t> max_lookups_per_rpc = std::nullopt;  // 1..256 names per owner. Omit for automatic sizing.
  std::optional<uint32_t> max_reads_per_rpc =
      std::nullopt;  // 1..256 names or ranges per owner. Omit for automatic sizing.
  std::optional<uint32_t> async_read_depth =
      std::nullopt;                 // 1..4096 queued and running requests. Omit for automatic sizing.
  uint16_t async_read_workers = 0;  // Zero selects automatically. Bound by batch parallelism.
  bool auto_renew_files = true;     // One SDK worker renews active open descriptions, including idle files.
  std::optional<uint32_t> max_calls = std::nullopt;  // Foreground call slots, 1..32 within the work budget.
};

struct FilesystemInfo {
  uint64_t cluster_id = 0;     // High half of the immutable superblock Blob ID.
  uint64_t filesystem_id = 0;  // Low half, unique within the cluster.
  uint16_t version = 0;        // On-disk format version.
  uint16_t namespace_id = 0;   // Business namespace holding this filesystem.
  uint16_t shard_count = 0;    // Physical metadata owners, numbered from zero.
  uint32_t segments = 0;       // Maximum live segments per owner, excluding temporary GC output.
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

  bool IsStriped() const;  // Whether this directory has a permanent distributed layout.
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

// Positioned reads are independent. Results include the full file size
// and the returned bytes (possibly short at EOF) in caller order.
struct RangeInput {
  std::string name;     // Single filename relative to the batch directory.
  uint64_t offset = 0;  // Start in bytes from the beginning of the file.
  uint32_t length = 0;  // Requested bytes before EOF truncation.
};
struct WriteRange {
  uint64_t offset = 0;    // Absolute byte offset in the open file.
  std::string_view data;  // Nonempty borrowed bytes. Keep the buffer stable through MultiPWrite.
};
struct FileInput {
  std::string name;    // One component in the batch's parent directory.
  std::string data{};  // Whole file contents, including embedded NULs.
};

struct IngestOptions {
  std::optional<uint32_t> rpc_buffer_bytes = std::nullopt;   // 256 KiB..4 MiB. Omit to use the SDK budget.
  std::optional<uint32_t> max_files_per_rpc = std::nullopt;  // 1..256 files. Omit to use the SDK budget.
};

// A synchronous pull source. Keep the data stable until IngestFiles returns.
// Each file is requested in order. Different files may run concurrently.
struct FileSource {
  std::string name;   // One component relative to the batch parent.
  uint64_t size = 0;  // Exact byte count. A zero-size source needs no reader.
  std::function<Status(uint64_t, uint32_t, std::string&)> read;  // Offset, exact requested length and output buffer.
};

struct RenameInput {
  std::string name;    // Source component under the common source parent.
  std::string target;  // Destination component under the common destination parent.
};
struct BatchResult {
  Status status;       // Per-item outcome. A rejected name does not cancel its neighbors.
  Entry entry;         // Set for successful lookups, reads and creates (including ingests).
  std::string data{};  // File bytes for successful PRead and MultiPRead items, including embedded NULs.
};

struct ReadResult {
  Status status;     // Final status of one read, including admission and transport errors.
  std::string data;  // Owned bytes, empty on failure or a successful read at EOF.
};
struct ReadBatchResult {
  Status status;                  // Call status. Check each slot even when this is OK.
  std::vector<BatchResult> rows;  // Owned results in input order. Empty if rejected before dispatch.
};
using StatResult = BatchResult;  // StatMany returns only status and entry. The data field stays empty.

struct Listing {
  std::vector<Entry> entries;  // Direct children only, in stripe and hash order.
  std::string next;            // Opaque binary continuation for this directory. Empty at end.
};

struct Stats {
  // Per-owner committed catalogs. StatFS also counts the superblock and
  // orphaned or retired Blobs whose names have not been swept yet.
  FilesystemUsage ReachableUsage() const {
    return {storage_bytes + data_storage_bytes, meta_physical_bytes + data_physical_bytes};
  }
  uint64_t ObsoleteDataBytes() const { return data_storage_bytes - data_live_bytes; }
  uint64_t pages = 0;                  // Live metadata pages across all index types.
  uint64_t tail_bytes = 0;             // Published bytes in the current segment, including obsolete versions.
  uint64_t live_bytes = 0;             // Live metadata, including inline contents and headers.
  uint64_t page_reads = 0;             // Page lookup misses, including inode checks during Data GC.
  uint64_t read_ranges = 0;            // Number of physical extents submitted across demand read calls.
  uint64_t gap_bytes = 0;              // Extra bytes read to join adjacent extents.
  uint64_t read_calls = 0;             // Demand Blob SDK PRead and MultiPRead groups, excluding retries.
  uint64_t page_hits = 0;              // Demand reads satisfied by the cache.
  uint64_t appends = 0;                // Successful journal appends excluding checkpoint outputs.
  uint64_t syncs = 0;                  // Successful journal Sync calls excluding checkpoint outputs.
  uint64_t mutations = 0;              // Committed namespace or file changes, including those folded into a GC.
  uint64_t collections = 0;            // Completed space-driven segment replacements since startup.
  uint64_t copied_bytes = 0;           // Bytes written by space-driven GC, including the triggering change.
  uint64_t replay_bytes = 0;           // Length of the previous head on startup.
  uint64_t segments = 0;               // Published Meta Blob count including the active head.
  uint64_t storage_bytes = 0;          // Bytes in reachable Meta Blobs, before replication.
  uint64_t checkpoint_bytes = 0;       // Bytes written for the current checkpoint, including references.
  uint64_t recovery_page_bytes = 0;    // Additional bytes for directory parents and delta base images.
  uint64_t relocation_read_bytes = 0;  // Page and content read bytes for relocation, including coalescing gaps.
  uint64_t relocated_bytes = 0;     // Previously committed page and content bytes copied during recovery or cleaning.
  uint64_t delta_pages = 0;         // Pages with durable deltas, pinned inside the cache budget.
  uint64_t delta_records = 0;       // Number of delta records in confirmed foreground stripes.
  uint64_t delta_bytes = 0;         // Encoded delta records, including the tag and length.
  uint64_t append_us = 0;           // Time in normal stripe serialization to Blob and Append, in microseconds.
  uint64_t sync_us = 0;             // Normal foreground Blob Sync time, in microseconds.
  uint64_t read_us = 0;             // Demand miss service time including page checks, in microseconds.
  uint64_t recovery_us = 0;         // Startup through publication of a new lease head, in microseconds.
  uint64_t cleaning_us = 0;         // Cumulative foreground rotation time, in microseconds.
  uint64_t content_hits = 0;        // Individual contents returned by the immutable extent cache.
  uint64_t content_ranges = 0;      // Demand extents for out-of-page contents, included in read_ranges.
  uint64_t data_segments = 0;       // Reachable Data Blobs, separate from journal segments.
  uint64_t data_storage_bytes = 0;  // Occupied bytes across reachable Data Blobs.
  uint64_t data_live_bytes = 0;     // Live record bytes including reverse headers.
  uint64_t data_appends = 0;        // Packed Data Blob append calls.
  uint64_t data_syncs = 0;          // Published Data Blob prefixes.
  uint64_t data_bytes = 0;          // Stored Data Blob bytes, including reverse records.
  uint64_t data_gc_bytes = 0;       // Live file bytes relocated during data cleaning.
  uint64_t data_gc_scanned = 0;     // Reverse record bytes inspected during data cleaning.
  uint64_t pending_unlinks = 0;     // Unlinked large files waiting for bounded extent removal.
  uint64_t data_gc_read_bytes = 0;  // Backend bytes fetched while scanning Data Blobs, including read-ahead.
  uint64_t data_gc_skipped = 0;     // Retired bytes skipped via record-aligned ranges.
  uint64_t data_gc_pending = 0;     // Data Blobs logically retired since the last checkpoint.
  uint64_t data_gc_catalog_scans = 0;  // Calls that actually searched the Data Blob catalog.
  uint64_t data_gc_retired = 0;        // Data Blobs removed from the reachable set.
  uint64_t sparse_segments = 0;        // Additional low-utilization segments evacuated on confirmed head switches.
  uint64_t reclaimed_bytes = 0;        // Net decrease in reachable segment bytes during head switches.
  uint64_t meta_physical_bytes = 0;    // Estimated bytes in reachable Meta Blobs after page rounding and replication.
  uint64_t data_physical_bytes = 0;    // Estimated bytes in reachable Data Blobs after page rounding and replication.
  uint64_t data_gc_pending_bytes = 0;  // Logical lengths dropped from the catalog, waiting for a fenced checkpoint.
  uint64_t data_gc_retired_bytes = 0;  // Logical lengths retired at confirmed checkpoints before copy costs.
  uint64_t data_gc_steps = 0;          // Data cleaner turns including empty checks since recovery.
  uint64_t data_gc_errors = 0;         // Failed data cleaner turns since recovery.
  uint64_t data_gc_us = 0;  // Time spent on data scan and staging in microseconds, excluding the durability barrier.
  uint64_t gc_sweep_unlinks = 0;  // Segment names removed after publication, including old heads.
  uint64_t gc_sweep_errors = 0;   // List or unlink failures during best-effort cleanup since backend startup.
  uint64_t appended_bytes = 0;    // Cumulative normal foreground stripes, including frame envelopes.
};

}  // namespace neofs
