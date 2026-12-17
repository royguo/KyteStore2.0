#pragma once

#include "protocol/topology/types.h"

namespace kytestore::blob::topology_api {
// A nonzero revision requests conditional routes on the same membership grant.
// A zero reply revision is still a successful renewal, with no route freshness guarantee.
kytestore_blob_status_t Renew(kytestore_blob_client_t*, kytestore_topology_scope_t, kytestore_topology_ticket_t*,
                              uint64_t known_revision, uint64_t budget_us, kyte::coordinator::topology::Reply&);
}  // namespace kytestore::blob::topology_api
