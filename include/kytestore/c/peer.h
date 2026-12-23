#pragma once
#include "kytestore/c/topology.h"

#ifdef __cplusplus
extern "C" {
#endif
enum { KYTESTORE_PEER_DEFAULT_MESSAGE_BYTES = 1u << 20 };
typedef struct kytestore_peer kytestore_peer_t;
typedef struct kytestore_peer_reply kytestore_peer_reply_t;
// Preferred writers and optional per-member declarations from one cached CO revision.
// Initialize with zeros and release with kytestore_blob_peer_placement_free.
// Pass zero for the first revision. On a revision hit both arrays stay empty.
// Only peers with background routes support this locally cached view.
typedef struct {
  uint64_t revision;
  size_t shard_count;
  const kytestore_topology_member_t* writers;
  size_t position_count;
  const kytestore_topology_position_t* positions;
} kytestore_peer_placement_view_t;
// Publish only for this registration. Replays are idempotent. This declaration
// grants no storage authority and does not release a preferred reservation.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_publish_position(kytestore_peer_t*, uint16_t shard_id,
                                                                                uint64_t epoch, uint8_t state);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_cached_placement(kytestore_peer_t*,
                                                                                uint64_t known_revision,
                                                                                kytestore_peer_placement_view_t*);
KYTESTORE_BLOB_API void kytestore_blob_peer_placement_free(kytestore_peer_placement_view_t*);
typedef struct {
  uint32_t advertise_ipv4;     // Required host-order IPv4 address reachable by other SDKs.
  uint32_t bind_ipv4;          // Local host-order address. Zero listens on all IPv4 interfaces.
  uint16_t port;               // Local TCP port. Zero asks the OS for a free port.
  uint8_t read_only;           // One registers a shared reader, zero an exclusive writer.
  uint32_t lease_ms;           // Coordinator membership lifetime. Default 9000 ms, minimum 150 ms.
  uint32_t idle_ms;            // Inbound and outbound idle socket retention. Default 30000 ms.
  uint32_t timeout_ms;         // Per-call budget including discovery, connection and response. Default 1000 ms.
  uint32_t route_cache_ms;     // Maximum reuse, capped by lease. Default two renewal periods in background or 1000 ms.
  uint32_t max_outbound;       // Pooled sockets across all destinations. Default 32.
  uint32_t max_per_peer;       // Concurrent sockets to one SDK. Default two, bounded by max_outbound.
  uint32_t max_inbound;        // Admitted inbound sockets including idle connections. Default 64.
  uint32_t workers;            // Inbound limit. Zero selects four native handlers or a runtime-derived limit.
  uint32_t max_message_bytes;  // Maximum request or response size. Default 1 MiB, hard limit 16 MiB.
} kytestore_peer_options_t;
typedef struct {
  uint64_t sdk_id;              // Coordinator-assigned identity within the group. Zero for a closed instance.
  uint16_t shard_id;            // Lowest configured shard.
  uint16_t port;                // Actual bound TCP port.
  uint32_t pooled_outbound;     // Idle and in-use sockets reserved against the outbound cap.
  uint64_t connections_opened;  // Successful outbound TCP connects since opening this instance.
} kytestore_peer_info_t;
// Separate from peer_info so existing C and JNI callers retain the original ABI.
typedef struct {
  uint32_t connections;       // Admitted inbound sockets including idle sockets.
  uint32_t limit;             // Maximum concurrent socket exchanges.
  uint32_t active;            // Running or suspended exchanges.
  uint32_t peak;              // Peak concurrent exchanges since Open.
  uint32_t callback_threads;  // Native isolation workers, zero for cooperative callbacks.
  uint64_t dispatched;        // One exchange may drain several ready frames.
  uint64_t throttled;         // Admission saturation events. A saturated exchange need not fail.
  uint64_t rejected;          // Connection or scheduling failures before dispatch.
} kytestore_peer_ingress_t;
typedef struct {
  const char* data;  // SDK-owned response, may contain any bytes. Release with peer_bytes_free.
  size_t size;       // Response length in bytes.
} kytestore_peer_bytes_t;
// The completion owns the response, including when it transfers the bytes to another thread.
// Call peer_bytes_free once after consuming it. This callback must not block or close its peer.
typedef void (*kytestore_peer_done_t)(void* context, kytestore_blob_status_t status, kytestore_peer_bytes_t response);
typedef struct {
  void* context;               // Caller state retained through the completion.
  kytestore_peer_done_t done;  // Required. Invoked once on successful submission.
} kytestore_peer_completion_t;
typedef struct {
  void* context;                     // Caller storage used only during the synchronous call.
  char* (*allocate)(void*, size_t);  // Supply writable space for the entire nonempty reply, or return NULL.
} kytestore_peer_sink_t;
// The callback may run concurrently. Input and reply sink are valid only during this invocation.
// Copy a response into the sink before returning. An error status discards response bytes.
typedef kytestore_blob_status_t (*kytestore_peer_handler_t)(void* context, uint64_t source_sdk_id,
                                                            kytestore_blob_string_view_t request,
                                                            kytestore_peer_reply_t* reply);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_reply_set(kytestore_peer_reply_t*,
                                                                         kytestore_blob_string_view_t);
// Transfer a response without copying. On success release(context) runs once after last use,
// even if the handler fails or the connection breaks. On rejection the handler retains ownership.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_reply_take(kytestore_peer_reply_t*,
                                                                          kytestore_blob_string_view_t,
                                                                          void (*release)(void*), void* context);
// Validate local settings before committing a plugin's durable configuration.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_validate_options(kytestore_peer_options_t);
// Pass a nonempty shard set. Set background to 1 to warm the directory on open and refresh
// during membership renewal. Missing or expired background routes return UNAVAILABLE immediately.
// Ordinary inbound handlers have dedicated threads. The Photon runtime runs outbound completion callbacks.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_open(
    kytestore_blob_client_t*, kytestore_topology_scope_t, kytestore_peer_options_t, kytestore_shard_placement_t,
    uint8_t background, kytestore_peer_handler_t, void* context, kytestore_peer_t**);
// Background routing with listener, async TCP and membership running on this SDK's IO workers.
// Handlers and completions must not block a worker or close their own peer. No on-demand resolver.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_open_on_runtime(
    kytestore_blob_client_t*, kytestore_topology_scope_t, kytestore_peer_options_t, kytestore_shard_placement_t,
    kytestore_peer_handler_t, void* context, kytestore_peer_t**);
// Read a nonempty range of shard writers from one local background snapshot without an RPC.
// sdk_ids[i] receives the writer of first_shard + i, or zero for a vacant shard. No failover is implied.
// On-demand peers return UNSUPPORTED. Errors, including expired snapshots, leave all outputs unchanged.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_cached_writers(kytestore_peer_t*, uint16_t first_shard,
                                                                              uint64_t* sdk_ids, size_t count);
// As above, with the registered writer and placement flags from the same snapshot. Vacancies return zeroed members.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_cached_writer_members(
    kytestore_peer_t*, uint16_t first_shard, kytestore_topology_member_t* writers, size_t count);
// Copy the complete background snapshot, including readers and shard masks, without contacting Coordinator.
// Pass a zeroed output and release it with kytestore_blob_topology_snapshot_free.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_cached_topology(kytestore_peer_t*,
                                                                               kytestore_topology_snapshot_t*);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_call(kytestore_peer_t*, uint64_t destination_sdk_id,
                                                                    kytestore_blob_string_view_t request,
                                                                    kytestore_peer_bytes_t* response);
// Receive into caller storage. Discard any partially filled buffer on failure.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_call_into(kytestore_peer_t*, uint64_t destination_sdk_id,
                                                                         kytestore_blob_string_view_t request,
                                                                         kytestore_peer_sink_t);
// Request bytes must be stable until done. OK transfers completion responsibility to the SDK.
// A rejected submission never calls done. The callback may run before this function returns.
// Deadlines include queueing and discovery. A lost reply after transmission is OUTCOME_UNKNOWN.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_call_async(kytestore_peer_t*,
                                                                          uint64_t destination_sdk_id,
                                                                          kytestore_blob_string_view_t request,
                                                                          kytestore_peer_completion_t);
// Irreversibly stop heartbeats, route refresh and peer traffic without waiting for callbacks.
// An in-flight renewal can still commit. The registration expires naturally unless closed first.
// Safe from a handler. The owner must still close the handle after draining its callers.
KYTESTORE_BLOB_API void kytestore_blob_peer_stop_heartbeat(kytestore_peer_t*);
KYTESTORE_BLOB_API kytestore_peer_ingress_t kytestore_blob_peer_ingress(kytestore_peer_t*);
KYTESTORE_BLOB_API kytestore_peer_info_t kytestore_blob_peer_info(kytestore_peer_t*);
KYTESTORE_BLOB_API void kytestore_blob_peer_bytes_free(kytestore_peer_bytes_t*);
// Stop admitting calls and wait for all application calls to return before closing. Close drains accepted asynchronous
// calls. Call outside handlers and completions.
KYTESTORE_BLOB_API void kytestore_blob_peer_close(kytestore_peer_t*);
#ifdef __cplusplus
}
#endif
