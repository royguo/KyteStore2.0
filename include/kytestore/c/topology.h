#pragma once
#include "kytestore/c/blob.h"

#ifdef __cplusplus
extern "C" {
#endif
typedef struct {
  uint16_t namespace_id;               // Business namespace, zero selects default.
  kytestore_blob_string_view_t group;  // Plugin instance directory, 1..128 bytes without control characters.
  uint16_t shard_count;                // Immutable configured shard count, 1..65535.
} kytestore_topology_scope_t;
typedef struct {
  const uint16_t* shard_ids;  // Borrowed for join only. Distinct zero-based roles, in any order.
  size_t count;               // Required number of IDs, 1..shard_count.
  uint8_t capabilities;       // Opaque plugin-defined service flags. Zero advertises no extra capabilities.
} kytestore_shard_placement_t;
typedef struct {
  uint64_t sdk_id;       // Coordinator-assigned identity within this namespace and group.
  uint32_t ipv4;         // Advertised IPv4 address as a host-order integer.
  uint16_t port;         // Advertised TCP listener port.
  uint16_t shard_id;     // Lowest registered shard, or the exact shard in a writer lookup.
  uint8_t read_only;     // One for a shared reader, zero for the exclusive writer.
  uint8_t capabilities;  // Advertised by the plugin. Coordinator never interprets these bits.
} kytestore_topology_member_t;
// Optional serving state, distinct from the immutable preferred placement.
// Epochs are supplied by the plugin's authority. A higher epoch may restore
// eligibility. At one epoch transitions only advance in the order below.
enum {
  KYTESTORE_POSITION_READY = 1,     // Serving at this epoch.
  KYTESTORE_POSITION_RELEASED = 2,  // Eligible candidate without a serving claim.
  KYTESTORE_POSITION_WITHDRAWN = 3  // Ineligible for this position, even as a temporary owner.
};
typedef struct {
  uint64_t sdk_id;    // Member making this declaration, including temporary positions.
  uint64_t epoch;     // Nonzero generation, ordered within a position.
  uint16_t shard_id;  // Logical position in this topology group.
  uint8_t state;      // One of KYTESTORE_POSITION_*.
} kytestore_topology_position_t;

typedef struct {
  char incarnation[33];   // Opaque registration attempt, initialized by the SDK. Start with a zeroed ticket.
  uint64_t sdk_id;        // Assigned by Coordinator on the first successful join.
  uint64_t sequence;      // Last acknowledged renewal. Serialize calls on this ticket.
  uint16_t shard_id;      // Lowest configured shard for this membership.
  uint32_t remaining_ms;  // Remaining lease at Coordinator when the reply was produced, rounded down.
} kytestore_topology_ticket_t;
typedef struct {
  size_t count;                                // Number of live members in this single Coordinator snapshot.
  const kytestore_topology_member_t* members;  // Borrowed until snapshot_free. Entries are ordered by SDK ID.
  // Parallel to members, borrowed until snapshot_free. An empty mask means only member.shard_id.
  const kytestore_blob_string_view_t* shard_masks;  // Otherwise bit (i % 8) of byte (i / 8) selects shard i.
} kytestore_topology_snapshot_t;

// Registration is all-or-nothing. A live writer on any requested shard rejects the entire writer set.
// Placement is immutable for the lifetime of the ticket and included in replay checks.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_topology_join(
    kytestore_blob_client_t*, kytestore_topology_scope_t, uint32_t ipv4, uint16_t port, uint8_t read_only,
    uint32_t ttl_ms, kytestore_shard_placement_t placement, kytestore_topology_ticket_t*);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_topology_renew(kytestore_blob_client_t*,
                                                                         kytestore_topology_scope_t,
                                                                         kytestore_topology_ticket_t*);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_topology_leave(kytestore_blob_client_t*,
                                                                         kytestore_topology_scope_t,
                                                                         const kytestore_topology_ticket_t*);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_topology_list(kytestore_blob_client_t*,
                                                                        kytestore_topology_scope_t,
                                                                        kytestore_topology_snapshot_t*);
KYTESTORE_BLOB_API void kytestore_blob_topology_snapshot_free(kytestore_topology_snapshot_t*);
#ifdef __cplusplus
}
#endif
