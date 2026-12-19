#pragma once

#include "neofs/sdk/options.h"

namespace neofs::sdk {
struct ClientStats {
  uint64_t direct_prefetches = 0;      // Successful speculative Data Blob opens.
  uint64_t direct_prefetch_hits = 0;   // Rollovers that consumed an open Blob.
  uint64_t direct_write_bytes = 0;     // Data records appended by the SDK including reverse headers.
  uint64_t direct_metadata_bytes = 0;  // Publish descriptor bytes excluding Peer framing.
  uint64_t direct_appends = 0;         // Confirmed SDK Data Blob appends.
  uint64_t direct_syncs = 0;           // Verified MS length publications.
  uint64_t direct_publishes = 0;       // NM acknowledgments, one per publication group.
  uint64_t direct_errors = 0;          // Groups ending with an error.
  uint64_t direct_append_us = 0;       // Wall microseconds accumulated across SDK appends.
  uint64_t direct_sync_us = 0;         // Wall microseconds in SyncBlobMeta.
  uint64_t direct_publish_us = 0;      // Wall microseconds from publish submission to NM reply.
  uint64_t read_rpcs = 0;        // Peer sends for positioned reads, whole-file batches and StatMany, including retries.
  uint64_t duplicates = 0;       // Repeated names answered from another slot of the same read window.
  uint64_t rejected = 0;         // Calls rejected at local admission before sending any request.
  uint32_t parallelism = 0;      // Maximum participating threads for one batch, including the caller.
  uint32_t max_calls = 0;        // Maximum number of active foreground calls on this SDK.
  uint64_t work_bytes = 0;       // Budget for in-flight foreground reservations.
  uint64_t create_rpcs = 0;      // Batched creates and stream frame sends, including retries.
  uint64_t peer_rpcs = 0;        // All foreground SDK-to-owner attempts, including redirects and retries.
  uint64_t async_writes = 0;     // Accepted PWriteAsync calls.
  uint64_t write_groups = 0;     // Nonempty dispatches of one or more asynchronous writes.
  uint64_t write_rejected = 0;   // Async submissions refused by the queue.
  uint64_t grouped_reads = 0;    // Point reads grouped by the SDK, including asynchronous handle reads.
  uint64_t read_groups = 0;      // Groups before per-shard routing and deduplication.
  uint64_t queue_rejected = 0;   // Reads refused before dispatch by the SDK queue.
  ClientSettings settings{};     // Effective settings, empty before a successful Open.
  uint64_t async_peer_rpcs = 0;  // Subset of peer_rpcs accepted by the native asynchronous read transport.
  uint64_t data_blob_opens = 0;  // Read-only Data Blob open attempts, excluding reused handles.
  uint64_t data_blob_reads = 0;  // SDK PRead or MultiPRead calls, not physical ChunkServer requests.
  uint64_t data_blob_bytes = 0;  // File bytes supplied directly by Blob reads, excluding framing and holes.
  uint64_t data_blob_retries = 0;      // Owner requests replayed after an obsolete physical location.
  uint64_t extent_cache_hits = 0;      // Ranges served without an owner RPC, excluding physical retries.
  uint64_t extent_cache_misses = 0;    // Ranges submitted to the owner, including mixed hit/miss batches.
  uint64_t extent_cache_bytes = 0;     // Index nodes and owned keys. Never includes file contents.
  uint64_t extent_invalidations = 0;   // Shard proofs discarded by this client.
  uint64_t token_heartbeats = 0;       // Reader-only probes and batches renewing open descriptions.
  uint64_t token_renewal_batches = 0;  // Heartbeats that carry open descriptions.
  uint64_t space_queries = 0;          // Requests sent to the owner of shard zero.
  uint64_t space_cache_hits = 0;       // Complete aggregates served from the local cache.
  uint64_t space_failures = 0;         // Transport and protocol failures on refresh.
  uint64_t space_incomplete = 0;       // Replies missing one or more fresh reports.
  uint64_t token_failures = 0;         // Failed probes or renewals.
};

struct Stats {
  // Per-owner committed catalogs. StatFS also counts the superblock and
  // orphaned or retired Blobs whose names have not been swept yet.
  FilesystemUsage ReachableUsage() const {
    return {storage_bytes + data_storage_bytes, meta_physical_bytes + data_physical_bytes};
  }
  uint64_t ObsoleteDataBytes() const { return data_storage_bytes - data_live_bytes; }
  uint64_t file_count = 0;             // Distinct linked file inodes.
  uint64_t directory_count = 0;        // Directory homes including root once on shard zero.
  uint64_t user_bytes = 0;             // Sum of linked file lengths including sparse holes.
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
  uint64_t data_ready = 0;          // Empty, unissued Data Blobs in the shard's reserve.
  uint64_t data_unpublished = 0;    // Granted streams with no published prefix.
  uint64_t data_writing = 0;        // All SDK append grants, including unpublished streams.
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
}  // namespace neofs::sdk
