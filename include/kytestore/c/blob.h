#pragma once

#include <stddef.h>
#include <stdint.h>

#include "kytestore/c/status.h"
#include "kytestore/replica_type.h"
#include "kytestore/transport.h"

#ifdef __cplusplus
extern "C" {
#endif

#if defined(__GNUC__) || defined(__clang__)
#define KYTESTORE_BLOB_API __attribute__((visibility("default")))
#else
#define KYTESTORE_BLOB_API
#endif

typedef struct kytestore_blob_client kytestore_blob_client_t;
typedef struct kytestore_blob_handle kytestore_blob_handle_t;
typedef struct {
  uint64_t high;  // Physical cluster ID returned by the Coordinator.
  uint64_t low;   // Business namespace (upper 16 bits) and cluster-allocated sequence (lower 48 bits).
} kytestore_blob_id_t;
typedef struct {
  uint64_t offset;  // Absolute byte offset in a Blob.
  uint64_t length;  // Nonzero length, exclusive end must fit in uint64_t.
} kytestore_blob_range_t;
#define KYTESTORE_BLOB_DISCARD_MAX_RANGES 256

typedef struct {
  const char* data;  // Borrowed string bytes, which need no NUL terminator.
  size_t size;       // Length in bytes excluding any terminator.
} kytestore_blob_string_view_t;
typedef struct {
  kytestore_status_t code;        // Primary operation status, zero on success.
  kytestore_status_t cause_code;  // Underlying cause when the primary status wraps another failure.
} kytestore_blob_status_t;

enum {
  KYTESTORE_BLOB_SEQUENCE_BITS = 48,           // Low bits in the cluster-local word of a Blob ID.
  KYTESTORE_DEFAULT_NAMESPACE_ID = 1,          // Built-in business namespace in every physical cluster.
  KYTESTORE_NAMESPACE_NAME_MAX = 255,          // Name length in bytes.
  KYTESTORE_NAMESPACE_DESCRIPTION_MAX = 1024,  // Optional description length in bytes.
  KYTESTORE_NAMESPACE_PAGE_MAX = 64,           // Maximum registry entries in one response.
  KYTESTORE_BLOB_NAME_MAX_BYTES = 1024,        // Bytes in the full name, excluding the terminating NUL.
  KYTESTORE_BLOB_NAME_PAGE_MAX = 256,
  KYTESTORE_BLOB_DEFAULT_UNLINK_CONCURRENCY = 8,
  KYTESTORE_BLOB_MAX_UNLINK_CONCURRENCY = 64,
  KYTESTORE_BLOB_ID_TEXT_SIZE = 32,
  KYTESTORE_BLOB_DEFAULT_TIMEOUT_MS = 30000,
  KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS = 300,
  KYTESTORE_BLOB_DEFAULT_EC_APPEND_BATCH_BYTES = 1U << 20,
  KYTESTORE_BLOB_DEFAULT_READ_SOURCE_TIMEOUT_MS = 500,
  KYTESTORE_BLOB_DEFAULT_READ_SOURCE_COOLDOWN_MS = 5000,
  KYTESTORE_BLOB_DEFAULT_IO_THREADS = 2,
  KYTESTORE_BLOB_MAX_IO_THREADS = 64,
  KYTESTORE_BLOB_DEFAULT_CONNECTIONS_PER_DISK = 8,  // Fallback without a CPU budget.
  KYTESTORE_BLOB_DEFAULT_CONNECTION_IDLE_TIMEOUT_MS = 1000,
  KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS = 128,
  KYTESTORE_BLOB_MAX_INFLIGHT_RPCS = 65536,
  // Largest useful per-disk setting. Any larger positive hint is clipped to the SDK-wide RPC depth.
  KYTESTORE_BLOB_MAX_CONNECTIONS_PER_DISK = KYTESTORE_BLOB_MAX_INFLIGHT_RPCS,
  KYTESTORE_BLOB_MAX_READ_RANGES = 128,  // Maximum number of descriptors in one MultiPRead.
  KYTESTORE_BLOB_DEFAULT_REPLICA_COUNT = 3,
  KYTESTORE_BLOB_MAX_GROUP_UNITS = 64
};
// Select whether a rename may atomically replace an occupied destination.
enum { KYTESTORE_BLOB_RENAME_NO_REPLACE = 0, KYTESTORE_BLOB_RENAME_REPLACE_EXISTING = 1 };

enum {
  KYTESTORE_BLOB_READ_ONLY = 0,         // Deliver independent reads as they complete.
  KYTESTORE_BLOB_APPEND = 1,            // Serialize all operations and callbacks.
  KYTESTORE_BLOB_READ_ONLY_ORDERED = 2  // Execute reads concurrently and deliver callbacks in submission order.
};
#define KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES (UINT64_C(512) << 20)
#define KYTESTORE_BLOB_MAX_CAPACITY_BYTES (UINT64_C(128) << 30)

typedef struct {
  kytestore_blob_string_view_t coordinator_endpoints;  // Comma-separated Coordinator seeds for discovery.
  uint32_t request_timeout_ms;                         // Zero selects the default for a control-plane call.
  uint32_t read_source_timeout_ms;   // Maximum time for one physical read attempt, including connection setup.
  uint32_t read_source_cooldown_ms;  // Read-source and disk retry interval in ms across handles. Zero uses the default.
  uint64_t max_memory_bytes;         // Managed bytes excluding data stacks and sockets. Zero uses the default.
  uint32_t io_threads;               // Photon threads after the control reservation. Zero selects automatic sizing.
  uint32_t
      max_inflight_rpcs;  // All disks share this CS RPC limit. Zero sizes it automatically (128 without cpu_budget).
} kytestore_blob_sdk_options_t;

typedef struct {
  uint32_t read_timeout_ms;   // End-to-end PRead and MultiPRead budget. Zero selects 300 milliseconds.
  uint32_t write_timeout_ms;  // Append admission and transmission budget. Zero selects 300 milliseconds.
  // Concurrent RPC lane ceiling per disk. Zero selects automatic sizing. Each lane can cache one socket per RTC.
  uint32_t connections_per_disk;
  // Logical Blob bytes to combine across full EC stripes in one group. Zero selects 1 MiB.
  // A limit smaller than two stripes sends each stripe separately. A single stripe is never split by this limit.
  uint32_t max_ec_append_batch_bytes;
} kytestore_blob_io_options_t;

#define KYTESTORE_BLOB_DEFAULT_CACHE_BLOCK_BYTES (8U << 20)
typedef enum { KYTESTORE_BLOB_CACHE_LRU = 0 } kytestore_blob_cache_policy_t;
typedef struct {
  kytestore_blob_string_view_t directory;  // Local SSD directory, borrowed only during initialization.
  uint64_t capacity_bytes;                 // Limit on cached data and checksum pages per SDK. Zero disables caching.
  uint32_t block_bytes;                    // Logical Chunk bytes per eviction file. Zero selects 8 MiB.
  kytestore_blob_cache_policy_t policy;    // Eviction order. Zero selects least recently used block files.
} kytestore_blob_cache_options_t;
typedef struct {
  uint64_t capacity_bytes;                 // Inclusive range: 1 through KYTESTORE_BLOB_MAX_CAPACITY_BYTES.
  uint16_t replica_type;                   // Protection scheme selected at creation.
  kytestore_blob_string_view_t blob_name;  // Required, byte-exact, with no embedded NUL.
  kytestore_ec_layout_t ec;                // Data rows, parity rows and stripe size for EC modes.
  uint16_t replica_count;                  // Replica: 1..64, or zero for the default of three. EC requires zero.
  uint64_t expected_blob_size_bytes;       // Estimated retained bytes. Zero uses 4 GiB. Capacity always bounds writes.
  uint16_t namespace_id;                   // Registered business namespace. Zero selects the default (ID 1).
} kytestore_blob_create_options_t;
typedef struct {
  uint64_t capacity_bytes;      // Capacity in retained logical bytes.
  uint64_t used_size_bytes;     // Absolute published EOF in bytes.
  uint64_t first_valid_offset;  // Absolute first retained byte.
  uint32_t link_count;          // Number of current names.
  uint16_t replica_type;        // Protection scheme set at creation.
  kytestore_ec_layout_t ec;     // Stripe geometry for EC modes.
  uint16_t replica_count;       // Configured copies for replication, zero for EC.
} kytestore_blob_stat_t;
typedef struct {
  uint16_t size;                                 // Name length in bytes excluding the terminator.
  char data[KYTESTORE_BLOB_NAME_MAX_BYTES + 1];  // Owned bytes followed by NUL.
} kytestore_blob_name_entry_t;
// Zero-initialize for a full scan using the default page size and concurrency.
typedef struct {
  uint32_t page_size;                       // Names per List, 1..256. Zero selects 256.
  uint32_t concurrency;                     // Maximum parallel unlinks, 1..64. Zero selects 8.
  uint32_t max_pages;                       // Stop after this many pages. Zero scans until completion or an error.
  kytestore_blob_string_view_t after_name;  // Exclusive cursor under the same prefix. Empty starts at its beginning.
  // Optional synchronous admission check after each nonempty List and before its first unlink.
  // A non-OK result stops the scan without unlinking that page. This check is not atomic with removal.
  kytestore_blob_status_t (*check_page)(void* context);
  void* context;  // Borrowed by check_page until the call returns.
} kytestore_blob_unlink_options_t;

typedef struct {
  uint64_t unlinked;  // Bindings successfully removed by this call, including aliases.
  uint64_t missing;   // Listed bindings confirmed absent after a concurrent removal.
  uint64_t failed;    // Bindings for which removal failed or could not be confirmed.
  kytestore_blob_name_entry_t
      next_after;    // Last contiguous success before a failure or page limit. Empty on completion.
  uint8_t has_more;  // Nonzero when the scan stopped early. Revalidate ownership before resuming.
} kytestore_blob_unlink_result_t;

typedef struct {
  kytestore_blob_name_entry_t name;  // Owned Blob name in byte order.
  kytestore_blob_id_t id;            // Blob bound to this name in the page snapshot.
} kytestore_blob_binding_t;
typedef struct {
  uint64_t offset;  // Absolute starting byte offset, UINT64_MAX on failure.
  uint64_t length;  // Acknowledged payload bytes, zero on failure.
} kytestore_blob_append_result_t;
typedef struct {
  uint64_t offset;                 // Absolute Blob offset, including for a zero-length read.
  void* buffer;                    // Caller-owned writable destination, which may be NULL when length is zero.
  size_t length;                   // Requested bytes; the sum across the batch may be at most 64 MiB.
  size_t bytes_read;               // Valid prefix length on completion. Zero on failure.
  kytestore_blob_status_t status;  // Final status of this range, including its underlying cause.
} kytestore_blob_read_range_t;
// Blob handle callbacks may run inline or on a shared SDK request worker.
// Return promptly. Blocking or long CPU work can delay unrelated handles and SDK instances in this process.
// Hand expensive work to the application's executor and retain any buffers that work will use.
typedef struct {
  void (*done)(void* context,
               kytestore_blob_status_t status);  // Final callback. Required on explicit _async calls.
  void* context;                                 // Caller-owned object passed unchanged to the callback.
} kytestore_blob_completion_t;

typedef struct {
  uint16_t id;                                                // Permanent identifier in the physical cluster.
  uint8_t soft_deleted;                                       // An existing ID remains usable after soft deletion.
  char name[KYTESTORE_NAMESPACE_NAME_MAX + 1];                // Owned, NUL-terminated display identifier.
  char description[KYTESTORE_NAMESPACE_DESCRIPTION_MAX + 1];  // Owned, NUL-terminated user text.
} kytestore_namespace_t;

// Approximate point-in-time usage of all distinct Blobs in one business namespace.
typedef struct {
  uint64_t logical_bytes;   // Retained logical data bytes counted once, regardless of aliases or replication.
  uint64_t physical_bytes;  // Occupied storage bytes including replicas, parity and allocation overhead.
} kytestore_namespace_usage_t;
static inline uint16_t kytestore_blob_namespace_id(kytestore_blob_id_t id) {
  return (uint16_t)(id.low >> KYTESTORE_BLOB_SEQUENCE_BITS);
}

// A Blob ID has two nonzero words. The canonical text has 32 lowercase hex
// digits, cluster ID first, with leading zeros. Conversion works before init.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_id_format(kytestore_blob_id_t id,
                                                                    char text[KYTESTORE_BLOB_ID_TEXT_SIZE + 1]);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_id_parse(kytestore_blob_string_view_t text,
                                                                   kytestore_blob_id_t* id);

// Initialize per-instance options and choose which protocol to try first for CS data connections.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init_with_transport(
    kytestore_blob_sdk_options_t options, kytestore_blob_io_options_t io, kytestore_blob_cache_options_t cache,
    kytestore_transport_protocol_t transport_protocol, kytestore_blob_client_t** client);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init_with_rdma_params(
    kytestore_blob_sdk_options_t options, kytestore_blob_io_options_t io, kytestore_blob_cache_options_t cache,
    kytestore_transport_protocol_t transport_protocol, kytestore_rdma_params_t params,
    kytestore_blob_client_t** client);
// CPU budget for the shared Photon workers. Control and data RPCs share the pool.
// Zero defaults to two Photon workers. io_threads overrides the count within budget.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init_with_resources(
    kytestore_blob_sdk_options_t options, kytestore_blob_io_options_t io, kytestore_blob_cache_options_t cache,
    kytestore_transport_protocol_t transport_protocol, kytestore_rdma_params_t params, uint32_t cpu_budget,
    kytestore_blob_client_t** client);
// Same resource policy with an explicit idle timeout for CS data lanes and their additional RTC sockets.
// A zero timeout selects the default (1000 ms). Only idle resources are reclaimed.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init_with_connection_pool(
    kytestore_blob_sdk_options_t options, kytestore_blob_io_options_t io, kytestore_blob_cache_options_t cache,
    kytestore_transport_protocol_t transport_protocol, kytestore_rdma_params_t params, uint32_t cpu_budget,
    uint32_t connection_idle_timeout_ms, kytestore_blob_client_t** client);
// Discover a live RDMA disk, negotiate a fresh data lane and keep it for this SDK. Optional output describes that lane.
// Requires RDMA. A fallback TCP connection cannot satisfy an explicit probe.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_probe_and_set_params(kytestore_blob_client_t* client,
                                                                               kytestore_rdma_qp_info_t* applied);

// Initialize an empty client slot. The client owns its copy of the Coordinator seeds
// and attempts to reserve its operation-ID range. An offline SDK retries before mutation.
// The client must outlive its handles. Initialize each output handle slot to NULL.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init(kytestore_blob_sdk_options_t options,
                                                                      kytestore_blob_client_t** client);
// Read one YAML file. Only coordinator-endpoints is required. The path is borrowed for this call.
// A missing file returns NOT_FOUND and invalid configuration returns INVALID_ARGUMENT.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init_from_file(kytestore_blob_string_view_t path,
                                                                                kytestore_blob_client_t** client);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init_with_io_options(kytestore_blob_sdk_options_t,
                                                                                      kytestore_blob_io_options_t,
                                                                                      kytestore_blob_client_t**);
// Configure an ephemeral local SSD cache shared by the handles of this client.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_client_init_with_cache_options(kytestore_blob_sdk_options_t,
                                                                                         kytestore_blob_io_options_t,
                                                                                         kytestore_blob_cache_options_t,
                                                                                         kytestore_blob_client_t**);
// Immutable, redacted startup settings in UTF-8 JSON. Query with NULL and zero for the size including NUL.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_config_json(kytestore_blob_client_t*, char* buffer,
                                                                      size_t capacity, size_t* required);
// OpenMetrics text for this client. Required size includes the terminating NUL.
#define KYTESTORE_BLOB_METRICS_TEXT_CAPACITY 8192U
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_metrics_text(kytestore_blob_client_t*, char* buffer,
                                                                       size_t capacity, size_t* required);
KYTESTORE_BLOB_API void kytestore_blob_client_release(kytestore_blob_client_t* client);
KYTESTORE_BLOB_API void kytestore_blob_handle_release(kytestore_blob_handle_t* handle);

// Registry mutations use a permanent nonzero ID. Both the ID and current name are unique in the cluster.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_namespace_create(kytestore_blob_client_t*, uint16_t id,
                                                                           kytestore_blob_string_view_t name,
                                                                           kytestore_blob_string_view_t description);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_namespace_rename(kytestore_blob_client_t*, uint16_t id,
                                                                           kytestore_blob_string_view_t name);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_namespace_soft_delete(kytestore_blob_client_t*, uint16_t id);
// Local estimate from a published extent and resolved redundancy settings. No RPC. Errors preserve usage.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_estimate_usage(const kytestore_blob_stat_t* stat,
                                                                         kytestore_namespace_usage_t* usage);
// Zero selects the default namespace. Aggregates successive catalog pages under one deadline.
// Concurrent changes may cross page boundaries. Excludes uncommitted bytes and unlinked objects pending GC.
// Physical bytes include estimated page rounding and redundancy, excluding repairs. Errors preserve usage.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_namespace_usage(kytestore_blob_client_t*, uint16_t id,
                                                                          kytestore_namespace_usage_t* usage);
// Return live and soft-deleted entries after the exclusive ID cursor. Supply limit slots (1..64).
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_namespace_list(kytestore_blob_client_t*, uint16_t after_id,
                                                                         uint32_t limit, kytestore_namespace_t* entries,
                                                                         uint32_t* count, uint8_t* has_more);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_lookup_id_in_namespace(kytestore_blob_client_t*,
                                                                                 uint16_t namespace_id,
                                                                                 kytestore_blob_string_view_t name,
                                                                                 kytestore_blob_id_t* id);

// Create claims the first name exclusively. An object's names share its ID,
// contents and writer. Unlinking its last name retires it. Delete requires a
// single remaining name. The name becomes reusable when retirement commits.
// Success on final removal confirms that any active writer was fenced. An
// expired wait returns OutcomeUnknown. Physical reclamation runs asynchronously.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_create(kytestore_blob_client_t*,
                                                                 kytestore_blob_create_options_t options,
                                                                 kytestore_blob_id_t* id);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_lookup_id(kytestore_blob_client_t*,
                                                                    kytestore_blob_string_view_t name,
                                                                    kytestore_blob_id_t* id);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_hard_link(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                                    kytestore_blob_string_view_t new_name);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_rename(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                                 kytestore_blob_string_view_t old_name,
                                                                 kytestore_blob_string_view_t new_name);
// The short rename entry point uses NO_REPLACE. REPLACE_EXISTING moves the supplied source binding
// onto a new or occupied name. Two names already bound to this ID remain intact in replacement mode.
// A final-link displacement fences the old writer before success, with the new binding visible at commit.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_rename_with_mode(kytestore_blob_client_t*,
                                                                           kytestore_blob_id_t id,
                                                                           kytestore_blob_string_view_t old_name,
                                                                           kytestore_blob_string_view_t new_name,
                                                                           uint32_t mode);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_unlink(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                                 kytestore_blob_string_view_t name);
// Supply limit name slots (1..256). An empty cursor starts enumeration. Each
// page is in byte order, strictly after the cursor. On error count and has_more are zero.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_list_names(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                                     kytestore_blob_string_view_t after_name,
                                                                     uint32_t limit, kytestore_blob_name_entry_t* names,
                                                                     uint32_t* count, uint8_t* has_more);
// Unlink exact (ID, name) pairs under a nonempty byte prefix in an explicit, nonzero namespace.
// NULL options select defaults. Result is required and reports partial progress even on failure.
// Each page has its own snapshot. This operation is not atomic. Keep writers quiescent for a full purge.
// On an unlink failure the current page can complete out of order. No subsequent page is started.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_unlink_by_prefix(
    kytestore_blob_client_t* client, uint16_t namespace_id, kytestore_blob_string_view_t prefix,
    const kytestore_blob_unlink_options_t* options, kytestore_blob_unlink_result_t* result);

// List live name bindings in the default business namespace. Empty prefix matches all names. An optional
// exclusive cursor must share the prefix. Caller supplies limit slots (1..256). Each page reads its own snapshot.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_list(kytestore_blob_client_t*,
                                                               kytestore_blob_string_view_t prefix,
                                                               kytestore_blob_string_view_t after_name, uint32_t limit,
                                                               kytestore_blob_binding_t* entries, uint32_t* count,
                                                               uint8_t* has_more);
// List bindings in one registered namespace. Zero selects default. Keep this ID for every page of the listing.
KYTESTORE_BLOB_API kytestore_blob_status_t
kytestore_blob_list_in_namespace(kytestore_blob_client_t*, uint16_t namespace_id, kytestore_blob_string_view_t prefix,
                                 kytestore_blob_string_view_t after_name, uint32_t limit,
                                 kytestore_blob_binding_t* entries, uint32_t* count, uint8_t* has_more);

KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_open(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                               uint32_t mode, kytestore_blob_handle_t** empty_handle);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_stat(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                               kytestore_blob_stat_t* stat);
// Shorten EOF within [first_valid_offset, EOF]. EC_AW requires a stripe boundary. A shorter cut retires the writer.
// Success makes the new boundary visible through MS. Physical reclamation proceeds asynchronously.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_truncate(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                                   uint64_t new_length);
// Release whole Chunks before the target and its predecessor. On success the
// output is the actual retained start. Released bytes replenish logical capacity.
// EOF and the writer's cursor keep their original absolute positions. MS commits the boundary before returning.
// Only complete, released Groups are eligible for asynchronous physical deletion.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_ftruncate(kytestore_blob_client_t*, kytestore_blob_id_t id,
                                                                    uint64_t before_offset,
                                                                    uint64_t* first_valid_offset);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_delete(kytestore_blob_client_t*, kytestore_blob_id_t id);

// A null callback waits for the final status. Otherwise OK admits the request
// and calls done exactly once, possibly inline. Rejection never calls done.
// Callbacks on a handle never overlap. READ_ONLY delivers completed batches as they become ready.
// READ_ONLY_ORDERED and APPEND deliver callbacks in submission order. Close drains earlier callbacks
// in every mode. Hand off long-running callback work so the next completion can proceed.
// Keep buffers, outputs and context alive through completion. On failure Append
// sets {UINT64_MAX, 0} and PRead reports zero valid bytes. Append never replays data. Issued writes wait for
// receipts until the send deadline plus min(write budget, 500 ms). Partial or unconfirmed writes return
// OUTCOME_UNKNOWN. Dependent queued appends return CANCELLED with the original failure in cause_code.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_append(kytestore_blob_handle_t*, const void* data,
                                                                 size_t length, kytestore_blob_append_result_t* result,
                                                                 kytestore_blob_completion_t);
// Zero inherits the SDK default. The timer includes time spent in the handle and disk queues.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_append_with_timeout(kytestore_blob_handle_t*,
                                                                              const void* data, size_t length,
                                                                              kytestore_blob_append_result_t* result,
                                                                              uint32_t timeout_ms,
                                                                              kytestore_blob_completion_t);
// A read handle refreshes its map once when the requested range extends past cached EOF.
// It returns the available prefix up to the published EOF, zero bytes at EOF, or OutOfRange
// for a start outside the retained range. An empty read beyond EOF also checks its offset.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_pread(kytestore_blob_handle_t*, uint64_t offset, void* buffer,
                                                                size_t length, size_t* bytes_read,
                                                                kytestore_blob_completion_t);
// Zero inherits the SDK default. The timer includes time spent in the handle and disk queues.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_pread_with_timeout(kytestore_blob_handle_t*, uint64_t offset,
                                                                             void* buffer, size_t length,
                                                                             size_t* bytes_read, uint32_t timeout_ms,
                                                                             kytestore_blob_completion_t);
// Read independent offsets from one handle view. Source intervals may overlap. Destinations must be disjoint
// from each other and the descriptors. Keep both alive through the single batch completion. An empty batch is valid.
// Admission errors leave descriptors untouched. On completion each range follows PRead EOF semantics. The overall
// result is the first error in input order. Only buffers of successful ranges contain valid output.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_multipread(kytestore_blob_handle_t*,
                                                                     kytestore_blob_read_range_t* ranges, size_t count,
                                                                     kytestore_blob_completion_t);
// Zero inherits the SDK default. The timer includes time spent in the handle and disk queues.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_multipread_with_timeout(kytestore_blob_handle_t*,
                                                                                  kytestore_blob_read_range_t* ranges,
                                                                                  size_t count, uint32_t timeout_ms,
                                                                                  kytestore_blob_completion_t);
// Publish the writer's confirmed prefix through MS, in handle FIFO order. Return its absolute EOF, or zero on
// failure. This keeps the writer open and does not flush devices. An unresolved Append returns OUTCOME_UNKNOWN.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_sync_meta(kytestore_blob_handle_t*, uint64_t* published_end);
// Both _async functions require a non-null done callback. OK admits one completion, possibly inline. Rejection
// delivers none. Keep published_end and the callback context alive until completion. Check each Append separately.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_sync_meta_async(kytestore_blob_handle_t*,
                                                                          uint64_t* published_end,
                                                                          kytestore_blob_completion_t);
// A successful writer Close publishes EOF and releases the lease at MS. Physical Seal continues asynchronously.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_close(kytestore_blob_handle_t*);
// Admission rejects subsequent I/O, then drains earlier callbacks. An overlapping async close returns BUSY.
// Retry a failed close on the same handle. Releasing the wrapper after submission leaves the admitted work alive
// but gives up the ability to retry. Closing an empty or already closed handle succeeds.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_close_async(kytestore_blob_handle_t*,
                                                                      kytestore_blob_completion_t);

// Atomically discard up to 256 byte ranges in up to 16 sealed replicated Groups.
// Stop using old snapshots before reclamation. EOF and the append offset do not change.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_discard(kytestore_blob_client_t*, kytestore_blob_id_t,
                                                                  const kytestore_blob_range_t*, size_t count);

#ifdef __cplusplus
}
#endif
