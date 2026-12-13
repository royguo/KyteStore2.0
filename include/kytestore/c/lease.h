#pragma once
#include "kytestore/c/blob.h"

#ifdef __cplusplus
extern "C" {
#endif
enum {
  KYTESTORE_LEASE_MAX_TTL_MS = 86400000,
  KYTESTORE_LEASE_HEAD_BATCH_MAX = 1024,
  KYTESTORE_LEASE_RENEW_BATCH_MAX = 256
};

typedef enum {
  KYTESTORE_LEASE_ACQUIRE = 1,
  KYTESTORE_LEASE_RENEW,
  KYTESTORE_LEASE_RELEASE,
  KYTESTORE_LEASE_PUBLISH
} kytestore_lease_action_t;

typedef struct {
  uint64_t owner;            // Caller-selected nonzero owner identity, zero when unheld.
  uint64_t fence;            // Monotonic generation for this (namespace, resource), retained after release.
  uint64_t expires_us;       // Absolute expiry on the metastore clock, in microseconds.
  kytestore_blob_id_t head;  // Last Blob pointer published under this lock, zero before first publication.
} kytestore_lease_state_t;

typedef struct {
  kytestore_blob_string_view_t resource;  // Distinct resource name borrowed through the call.
  uint64_t owner;                         // Nonzero identity recorded by acquisition.
  uint64_t fence;                         // Live generation of this resource.
} kytestore_lease_renewal_t;

typedef struct {
  kytestore_status_t code;        // OK or CONFLICT for this resource, independent of other entries.
  kytestore_lease_state_t state;  // Confirmed lease on success, zero on conflict.
} kytestore_lease_renewal_result_t;

// Renew 1..KYTESTORE_LEASE_RENEW_BATCH_MAX distinct resources in one namespace with a common TTL.
// timeout_ms caps all RPC attempts combined and must be positive. On overall success check each
// result in input order. On RPC failure results are untouched and the caller must retain old deadlines.
// Serialize renewals per resource, including single and batch calls through the same SDK.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_batch_renew_leases(
    kytestore_blob_client_t* client, uint16_t namespace_id, const kytestore_lease_renewal_t* requests, size_t count,
    uint32_t ttl_ms, uint32_t timeout_ms, kytestore_lease_renewal_result_t* results);

// Acquire with fence zero. Renew, release and publish require the exact live owner and fence.
// Acquire and renew take a TTL in milliseconds (1..86400000). Publish only changes the guarded head.
// Serialize renewals through one SDK instance per grant. The first renewal binds its SDK issuer.
// Transport retries replay the same heartbeat without extending the lease again. Each new public call
// starts a new heartbeat. Release and reacquire to switch issuers.
KYTESTORE_BLOB_API kytestore_blob_status_t
kytestore_blob_change_lease(kytestore_blob_client_t* client, uint16_t namespace_id,
                            kytestore_blob_string_view_t resource, kytestore_lease_action_t action, uint64_t owner,
                            uint64_t fence, uint32_t ttl_ms, kytestore_blob_id_t head, kytestore_lease_state_t* result);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_inspect_lease(kytestore_blob_client_t* client,
                                                                        uint16_t namespace_id,
                                                                        kytestore_blob_string_view_t resource,
                                                                        kytestore_lease_state_t* result);
// Read one snapshot of 1..KYTESTORE_LEASE_HEAD_BATCH_MAX strictly increasing IDs, without binding them.
// Unbound and unpublished slots return zero. Published pointers survive grant expiry. On failure results are unchanged.
// No file referenced by a returned pointer is pinned by this call.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_inspect_lease_heads(kytestore_blob_client_t* client,
                                                                              uint16_t namespace_id,
                                                                              kytestore_blob_string_view_t directory,
                                                                              const uint64_t* ids, size_t count,
                                                                              kytestore_blob_id_t* results);
// A directory contains independent persistent head IDs. Bind a sorted, unique batch to one live grant
// by passing a zero next_head. A conflicting live grant makes the entire batch BUSY. A binding lasts
// until the parent expires or is released. Rebinding preserves the last published pointer for each ID.
// A nonzero next_head publishes to exactly one already bound ID under the same owner and fence.
// On success write count heads in caller order to results. Unpublished IDs return zero.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_change_lease_heads(
    kytestore_blob_client_t* client, uint16_t namespace_id, kytestore_blob_string_view_t resource, uint64_t owner,
    uint64_t fence, kytestore_blob_string_view_t directory, const uint64_t* ids, size_t count,
    kytestore_blob_id_t next_head, kytestore_blob_id_t* results);
#ifdef __cplusplus
}
#endif
