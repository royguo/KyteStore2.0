#pragma once
#include "kytestore/c/topology.h"

#ifdef __cplusplus
extern "C" {
#endif
typedef struct kytestore_peer kytestore_peer_t;
typedef struct kytestore_peer_reply kytestore_peer_reply_t;
typedef struct {
  uint32_t advertise_ipv4;     // Required host-order IPv4 address reachable by other SDKs.
  uint32_t bind_ipv4;          // Local host-order address. Zero listens on all IPv4 interfaces.
  uint16_t port;               // Local TCP port. Zero asks the OS for a free port.
  uint8_t read_only;           // One excludes this SDK from shard writer election.
  uint32_t lease_ms;           // RS membership lifetime. Default 9000 ms, minimum 150 ms.
  uint32_t idle_ms;            // Inbound and outbound idle socket retention. Default 30000 ms.
  uint32_t timeout_ms;         // Per-call budget including discovery, connection and response. Default 1000 ms.
  uint32_t route_cache_ms;     // Maximum reuse time for a route snapshot. Default 1000 ms, capped by the lease.
  uint32_t max_outbound;       // Pooled sockets across all destinations. Default 32.
  uint32_t max_per_peer;       // Concurrent sockets to one SDK. Default two, bounded by max_outbound.
  uint32_t max_inbound;        // Admitted inbound sockets including idle connections. Default 64.
  uint32_t workers;            // Concurrent inbound handlers. Default four, bounded by max_inbound.
  uint32_t max_message_bytes;  // Maximum request or response size. Default 1 MiB, hard limit 16 MiB.
} kytestore_peer_options_t;
typedef struct {
  uint64_t sdk_id;              // RS-assigned identity within the group. Zero for a closed instance.
  uint16_t shard_id;            // RS-assigned shard.
  uint16_t port;                // Actual bound TCP port.
  uint32_t pooled_outbound;     // Idle and in-use sockets reserved against the outbound cap.
  uint64_t connections_opened;  // Successful outbound TCP connects since opening this instance.
} kytestore_peer_info_t;
typedef struct {
  const char* data;  // SDK-owned response, may contain any bytes. Release with peer_bytes_free.
  size_t size;       // Response length in bytes.
} kytestore_peer_bytes_t;
// The callback may run concurrently. Input and reply sink are valid only during this invocation.
// Copy a response into the sink before returning. An error status discards response bytes.
typedef kytestore_blob_status_t (*kytestore_peer_handler_t)(void* context, uint64_t source_sdk_id,
                                                            kytestore_blob_string_view_t request,
                                                            kytestore_peer_reply_t* reply);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_reply_set(kytestore_peer_reply_t*,
                                                                         kytestore_blob_string_view_t);
// Validate local settings before committing a plugin's durable configuration.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_validate_options(kytestore_peer_options_t);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_open(kytestore_blob_client_t*,
                                                                    kytestore_topology_scope_t,
                                                                    kytestore_peer_options_t, kytestore_peer_handler_t,
                                                                    void* context, kytestore_peer_t**);
// Join and warm the directory before returning. Refresh on a dedicated thread. Neither sending nor
// accepting a peer request waits for RS. A missing or expired route signals refresh and returns UNAVAILABLE.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_open_background(kytestore_blob_client_t*,
                                                                               kytestore_topology_scope_t,
                                                                               kytestore_peer_options_t,
                                                                               kytestore_peer_handler_t, void* context,
                                                                               kytestore_peer_t**);
// Same lifetime as peer_open. Set background to 1 for a warmed, periodically refreshed directory.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_open_with_placement(
    kytestore_blob_client_t*, kytestore_topology_scope_t, kytestore_peer_options_t, kytestore_shard_placement_t,
    uint8_t background, kytestore_peer_handler_t, void* context, kytestore_peer_t**);
// Read a nonempty range of shard writers from one local background snapshot without an RPC.
// sdk_ids[i] receives the writer of first_shard + i, or zero for a vacant shard. No failover is implied.
// On-demand peers return UNSUPPORTED. Errors, including expired snapshots, leave all outputs unchanged.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_cached_writers(kytestore_peer_t*, uint16_t first_shard,
                                                                              uint64_t* sdk_ids, size_t count);
// As above, with the elected writer and placement flags from the same snapshot. Vacancies return zeroed members.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_cached_writer_members(
    kytestore_peer_t*, uint16_t first_shard, kytestore_topology_member_t* writers, size_t count);
// Copy the complete background snapshot, including readers and shard masks, without contacting RS.
// Pass a zeroed output and release it with kytestore_blob_topology_snapshot_free.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_cached_topology(kytestore_peer_t*,
                                                                               kytestore_topology_snapshot_t*);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_peer_call(kytestore_peer_t*, uint64_t destination_sdk_id,
                                                                    kytestore_blob_string_view_t request,
                                                                    kytestore_peer_bytes_t* response);
KYTESTORE_BLOB_API kytestore_peer_info_t kytestore_blob_peer_info(kytestore_peer_t*);
KYTESTORE_BLOB_API void kytestore_blob_peer_bytes_free(kytestore_peer_bytes_t*);
// Stop admitting calls and wait for all application calls to return before closing. Call outside handlers.
KYTESTORE_BLOB_API void kytestore_blob_peer_close(kytestore_peer_t*);
#ifdef __cplusplus
}
#endif
