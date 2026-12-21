#pragma once

#include <stddef.h>
#include <stdint.h>
#include <sys/uio.h>

#include "kytestore/c/status.h"

// Status values and kytestore_status_label are shared with the Blob SDK.
typedef kytestore_status_t neofs_status_t;
typedef struct neofs_client neofs_client_t;
typedef struct neofs_file neofs_file_t;
typedef struct neofs_dir neofs_dir_t;
typedef struct neofs_stream neofs_stream_t;
typedef struct neofs_position neofs_position_t;
typedef struct neofs_batch neofs_batch_t;
typedef struct neofs_future neofs_future_t;
typedef struct neofs_listing neofs_listing_t;

enum { NEOFS_READ_WRITE, NEOFS_READ_ONLY, NEOFS_WRITE_ONLY };
// OR this flag into writable access to acquire an inode-wide single-writer lease.
enum { NEOFS_EXCLUSIVE_WRITER = 0x80 };
enum { NEOFS_SEEK_SET, NEOFS_SEEK_CURRENT, NEOFS_SEEK_END, NEOFS_SEEK_DATA, NEOFS_SEEK_HOLE };
enum { NEOFS_NO_REPLACE, NEOFS_REPLACE };
enum { NEOFS_INPUT_ORDER, NEOFS_DIRECTORY_HASH };
enum { NEOFS_TIME_UNAVAILABLE = -1, NEOFS_PATH_MAX = 4096, NEOFS_NAME_MAX = 255 };
#define NEOFS_ALL_SHARDS UINT32_MAX
#define NEOFS_AUTO_SHARDS (UINT32_MAX - 1)

typedef struct {
  const void* data;  // Borrowed bytes. May be null for an empty slice.
  size_t size;       // Byte count, including embedded NULs.
} neofs_bytes_t;

typedef struct {
  const char* path;           // Directory path, or null when using a handle.
  const neofs_dir_t* handle;  // Borrowed resolved identity. Supply exactly one of path and handle.
} neofs_parent_t;

typedef struct {
  const char* coordinator_endpoints;  // Comma-separated seeds, borrowed during open.
  uint16_t namespace_id;              // Existing business namespace, default 1.
  uint16_t shard_count;               // Zero discovers the formatted count.
  uint32_t ipv4;                      // Host byte order, defaults to loopback.
  uint16_t batch_parallelism;         // Zero sizes from the CPU budget.
  uint16_t port;                      // Local TCP port, zero selects automatically.
  uint32_t cpu_cores;                 // Required logical CPU budget.
  uint64_t memory_bytes;              // Required memory budget.
  uint32_t max_lookups_per_rpc;       // Zero selects automatic sizing.
  uint32_t max_reads_per_rpc;         // Zero selects automatic sizing.
  uint32_t async_read_depth;          // Zero selects automatic sizing.
  uint16_t async_read_workers;        // Zero selects automatic sizing.
  uint32_t max_calls;                 // Foreground slots, zero selects automatic sizing.
  uint8_t auto_renew_files;           // Enabled by neofs_options_init.
  uint8_t cache_extents;              // Enabled by neofs_options_init. Zero requests owner validation on every read.
} neofs_options_t;

// Zero-initialize for automatic sizing. Override individual fields before open.
// Kept separate from neofs_options_t to preserve the C ABI.
typedef struct {
  uint32_t peer_workers;               // Concurrent Peer handlers on Blob IO workers.
  uint32_t per_peer;                   // Sockets to a single peer in each outbound pool.
  uint32_t max_outbound;               // Socket limit across peers in each outbound pool.
  uint32_t max_inbound;                // Accepted sockets, including idle connections.
  uint32_t blob_io_threads;            // Network threads in the embedded Blob SDK.
  uint32_t blob_max_inflight_rpcs;     // Outstanding physical ChunkServer requests.
  uint32_t blob_connections_per_disk;  // Concurrent data streams to one ChunkServer disk.
} neofs_connection_settings_t;

typedef struct {
  uint8_t access;     // Access mode, optionally ORed with NEOFS_EXCLUSIVE_WRITER.
  uint8_t create;     // Create an empty file if absent.
  uint8_t exclusive;  // Reject existing files when creating.
  uint8_t truncate;   // Truncate a writable file at open.
  uint8_t append;     // Sequential writes append at EOF.
} neofs_open_options_t;

typedef struct {
  uint64_t opaque[4];  // Copy intact for conditional recovery, never use for IO.
} neofs_writer_lease_id_t;
typedef struct {
  uint8_t active;                    // Any live writable open.
  uint8_t exclusive;                 // An exclusive writer can be revoked.
  uint64_t remaining_ms;             // Longest observed remaining lifetime.
  neofs_writer_lease_id_t lease_id;  // Bound to the filesystem, inode and observed grant.
} neofs_writer_lease_info_t;

typedef struct {
  uint8_t access;  // Access mode including the immutable NEOFS_EXCLUSIVE_WRITER flag.
  uint8_t append;  // Current sequential append mode shared by duplicates.
} neofs_file_flags_t;

typedef struct {
  uint64_t cluster_id;                      // Physical KyteStore cluster.
  uint64_t filesystem_id;                   // Superblock identity within the cluster.
  uint16_t version;                         // On-disk format.
  uint16_t namespace_id;                    // Business namespace.
  uint16_t shard_count;                     // Number of metadata owners.
  uint32_t segments;                        // Maximum live metadata segments per owner.
  uint64_t segment_bytes;                   // Segment size in bytes.
  uint32_t rpc_merge_filesize_upper_limit;  // Largest file eligible for RPC merging, bytes.
} neofs_filesystem_info_t;

typedef struct {
  uint64_t logical_bytes;   // Single-copy namespace usage, including pending GC.
  uint64_t physical_bytes;  // Estimated replicated storage.
} neofs_usage_t;

// A missing or stale shard makes this estimate incomplete. Use neofs_get_status
// when incomplete estimates must return KYTESTORE_UNAVAILABLE.
typedef struct {
  uint64_t capacity_bytes;       // Soft user limit, zero if unset.
  uint64_t user_bytes;           // Linked inode lengths including holes.
  uint64_t file_count;           // Distinct linked file inodes.
  uint64_t directory_count;      // Logical directories, including root.
  uint64_t meta_bytes;           // Reachable metadata length.
  uint64_t data_bytes;           // Published data length.
  uint64_t meta_physical_bytes;  // Replicated metadata estimate.
  uint64_t data_physical_bytes;  // Replicated data estimate.
  uint64_t obsolete_data_bytes;  // Unreferenced catalog data.
  uint64_t pending_gc_bytes;     // Retired data waiting for a checkpoint.
  uint64_t oldest_report_ms;     // Age of oldest sample.
  uint32_t stale_after_ms;       // Stale report threshold.
  uint16_t total_shards;         // Expected shard count.
  uint16_t reported_shards;      // Includes stale shards.
  uint16_t stale_shards;         // Expired reports retained in the estimate.
} neofs_space_usage_t;

typedef struct {
  neofs_usage_t used;        // User lengths and reachable physical space.
  uint64_t capacity_bytes;   // UINT64_MAX if unknown.
  uint64_t remaining_bytes;  // UINT64_MAX if unknown.
} neofs_filesystem_status_t;

typedef struct {
  uint64_t file_count;       // File names, including each hard link.
  uint64_t directory_count;  // Includes the starting directory.
  uint64_t length;           // Sum of file lengths before replication, bytes.
} neofs_content_summary_t;

typedef struct {
  char name[NEOFS_NAME_MAX + 1];  // NUL-terminated basename, empty for fstat.
  uint64_t inode;                 // Immutable object identity.
  uint64_t size;                  // Logical bytes.
  uint32_t nlink;                 // Visible regular file names.
  uint8_t directory;              // Nonzero for directories.
  uint8_t striped;                // Nonzero for a distributed directory.
  int64_t creation_time_ms;       // Unix milliseconds, -1 if unavailable.
  int64_t modification_time_ms;   // Unix milliseconds, -1 if unavailable.
  int64_t access_time_ms;         // Always -1. Reads never update metadata.
  uint64_t block_size;            // Logical input split size in bytes.
  uint16_t replication;           // Number of copies for regular files.
} neofs_file_info_t;

typedef neofs_status_t (*neofs_visitor_t)(void* context, const char* path, const neofs_file_info_t* entry);

typedef struct {
  const char* name;     // Component under the batch parent.
  neofs_bytes_t bytes;  // Entire file, borrowed during the call.
} neofs_file_input_t;

typedef struct {
  const char* name;    // One source component.
  const char* target;  // One destination component.
} neofs_rename_input_t;

typedef struct {
  const char* name;  // Component under the batch parent.
  uint64_t offset;   // Logical start in bytes.
  uint32_t length;   // Maximum returned bytes.
} neofs_range_t;

typedef struct {
  uint64_t offset;  // Absolute file byte offset.
  uint32_t length;  // Exact, positive number of bytes to copy.
  void* buffer;     // Writable storage for length bytes. Use disjoint buffers, valid through return.
} neofs_read_range_t;

typedef struct {
  uint64_t first;       // Byte offset of the first matching logical block.
  uint64_t count;       // Number of matching blocks. No physical locations are implied.
  uint64_t file_size;   // Observed logical file size in bytes, zero for an empty result.
  uint64_t block_size;  // Logical split size in bytes, zero for an empty result.
} neofs_block_list_t;

typedef struct {
  uint64_t offset;      // Logical start in bytes.
  neofs_bytes_t bytes;  // Borrowed bytes for this range.
} neofs_write_range_t;

typedef struct {
  uint32_t rpc_buffer_bytes;   // Zero uses SDK defaults.
  uint32_t max_files_per_rpc;  // Zero uses SDK defaults.
} neofs_ingest_options_t;

typedef struct {
  const char* name;  // Destination component.
  uint64_t size;     // Total length in bytes.
  void* context;     // Borrowed for the synchronous ingest.
  // Fill the requested bytes and set written. Short reads fail the item.
  neofs_status_t (*read)(void* context, uint64_t offset, void* buffer, uint32_t length, uint32_t* written);
} neofs_file_source_t;

typedef struct {
  neofs_status_t status;    // Item outcome, independent of the call status.
  neofs_file_info_t entry;  // Attributes when returned by this operation.
  neofs_bytes_t bytes;      // Borrowed until neofs_batch_free.
} neofs_result_t;

typedef struct {
  uint32_t cpu_cores;            // Effective logical CPU budget.
  uint64_t memory_bytes;         // Effective memory budget.
  uint32_t max_lookups_per_rpc;  // Names per owner request.
  uint32_t max_reads_per_rpc;    // Whole files or ranges per owner request.
  uint32_t async_read_depth;     // Running and queued read submissions.
  uint32_t async_read_workers;   // Maximum lazy read queue coroutines.
  uint32_t ingest_rpc_bytes;     // Default payload limit in bytes before per-call overrides.
  uint32_t ingest_rpc_files;     // Default file count before per-call overrides.
} neofs_client_settings_t;

typedef struct {
  uint64_t read_rpcs;       // Peer sends for positioned reads, whole-file batches and StatMany, including retries.
  uint64_t duplicates;      // Repeated names answered from another slot of the same read window.
  uint64_t rejected;        // Calls rejected at local admission before sending any request.
  uint32_t parallelism;     // Maximum concurrent lanes for one batch, including the caller.
  uint32_t max_calls;       // Maximum number of active foreground calls on this SDK.
  uint64_t work_bytes;      // Budget for in-flight foreground reservations.
  uint64_t create_rpcs;     // Batched creates and stream frame sends, including retries.
  uint64_t peer_rpcs;       // All foreground SDK-to-owner attempts, including redirects and retries.
  uint64_t grouped_reads;   // Point reads grouped by the SDK, including asynchronous handle reads.
  uint64_t read_groups;     // Groups before per-shard routing and deduplication.
  uint64_t queue_rejected;  // Reads refused before dispatch by the SDK queue.
  neofs_client_settings_t settings;  // Resolved client parameters.
  uint64_t async_peer_rpcs;          // Subset of peer_rpcs accepted by the native asynchronous read transport.
} neofs_client_stats_t;

typedef struct {
  uint64_t capacity_bytes;  // Resolved byte limit for mappings on this client, zero when disabled.
  uint64_t used_bytes;      // Retained index allocations, excluding file data.
  uint64_t hits;            // Ranges satisfied from the mapping cache.
  uint64_t misses;          // Ranges in batches requiring an owner lookup.
  uint64_t invalidations;   // Shard grants discarded since this client opened.
} neofs_extent_cache_stats_t;

typedef struct {
  uint64_t pages;                  // Live metadata pages across all index types.
  uint64_t tail_bytes;             // Published bytes in the current segment, including obsolete versions.
  uint64_t live_bytes;             // Live metadata, including inline contents and headers.
  uint64_t page_reads;             // Page lookup misses, including inode checks during Data GC.
  uint64_t read_ranges;            // Number of physical extents submitted across demand read calls.
  uint64_t gap_bytes;              // Extra bytes read to join adjacent extents.
  uint64_t read_calls;             // Demand Blob SDK PRead and MultiPRead groups, excluding retries.
  uint64_t page_hits;              // Demand reads satisfied by the cache.
  uint64_t appends;                // Successful journal appends excluding checkpoint outputs.
  uint64_t syncs;                  // Successful journal Sync calls excluding checkpoint outputs.
  uint64_t mutations;              // Committed namespace or file changes, including those folded into a GC.
  uint64_t collections;            // Completed space-driven segment replacements since startup.
  uint64_t copied_bytes;           // Bytes written by space-driven GC, including the triggering change.
  uint64_t replay_bytes;           // Length of the previous head on startup.
  uint64_t segments;               // Published Meta Blob count including the active head.
  uint64_t storage_bytes;          // Bytes in reachable Meta Blobs, before replication.
  uint64_t checkpoint_bytes;       // Bytes written for the current checkpoint, including references.
  uint64_t recovery_page_bytes;    // Additional bytes for directory parents and delta base images.
  uint64_t relocation_read_bytes;  // Page and content read bytes for relocation, including coalescing gaps.
  uint64_t relocated_bytes;        // Previously committed page and content bytes copied during recovery or cleaning.
  uint64_t delta_pages;            // Pages with durable deltas, pinned inside the cache budget.
  uint64_t delta_records;          // Number of delta records in confirmed foreground stripes.
  uint64_t delta_bytes;            // Encoded delta records, including the tag and length.
  uint64_t append_us;              // Time in normal stripe serialization to Blob and Append, in microseconds.
  uint64_t sync_us;                // Normal foreground Blob Sync time, in microseconds.
  uint64_t read_us;                // Demand miss service time including page checks, in microseconds.
  uint64_t recovery_us;            // Startup through publication of a new lease head, in microseconds.
  uint64_t cleaning_us;            // Cumulative foreground rotation time, in microseconds.
  uint64_t content_hits;           // Individual contents returned by the immutable extent cache.
  uint64_t content_ranges;         // Demand extents for out-of-page contents, included in read_ranges.
  uint64_t data_segments;          // Reachable Data Blobs, separate from journal segments.
  uint64_t data_storage_bytes;     // Occupied bytes across reachable Data Blobs.
  uint64_t data_live_bytes;        // Live record bytes including reverse headers.
  uint64_t data_appends;           // Packed Data Blob append calls.
  uint64_t data_syncs;             // Published Data Blob prefixes.
  uint64_t data_bytes;             // Stored Data Blob bytes, including reverse records.
  uint64_t data_gc_bytes;          // Live file bytes relocated during data cleaning.
  uint64_t data_gc_scanned;        // Reverse record bytes inspected during data cleaning.
  uint64_t pending_unlinks;        // Unlinked large files waiting for bounded extent removal.
  uint64_t data_gc_read_bytes;     // Backend bytes fetched while scanning Data Blobs, including read-ahead.
  uint64_t data_gc_skipped;        // Retired bytes skipped via record-aligned ranges.
  uint64_t data_gc_pending;        // Data Blobs logically retired since the last checkpoint.
  uint64_t data_gc_catalog_scans;  // Calls that actually searched the Data Blob catalog.
  uint64_t data_gc_retired;        // Data Blobs removed from the reachable set.
  uint64_t sparse_segments;        // Additional low-utilization segments evacuated on confirmed head switches.
  uint64_t reclaimed_bytes;        // Net decrease in reachable segment bytes during head switches.
  uint64_t meta_physical_bytes;    // Estimated bytes in reachable Meta Blobs after page rounding and replication.
  uint64_t data_physical_bytes;    // Estimated bytes in reachable Data Blobs after page rounding and replication.
  uint64_t data_gc_pending_bytes;  // Logical lengths dropped from the catalog, waiting for a fenced checkpoint.
  uint64_t data_gc_retired_bytes;  // Logical lengths retired at confirmed checkpoints before copy costs.
  uint64_t data_gc_steps;          // Data cleaner turns including empty checks since recovery.
  uint64_t data_gc_errors;         // Failed data cleaner turns since recovery.
  uint64_t data_gc_us;        // Time spent on data scan and staging in microseconds, excluding the durability barrier.
  uint64_t gc_sweep_unlinks;  // Segment names removed after publication, including old heads.
  uint64_t gc_sweep_errors;   // List or unlink failures during best-effort cleanup since backend startup.
  uint64_t appended_bytes;    // Cumulative normal foreground stripes, including frame envelopes.
} neofs_stats_t;
