#pragma once

#include "kytestore/config/registry.h"
#include "kytestore/cpp/sdk.h"
#include "kytestore/tree/storage.h"

namespace kytestore::tree {
struct BlobOptions {
  uint32_t lease_ms = 30000;  // Exclusive tree lease. Refreshed on the supplied SDK's runtime every third of the TTL.
  uint16_t replicas = 3;      // Replica count for new page segments and the manifest plus WAL.
  void Register(config::Registry& registry);
};

// The (namespace ID, name) pair identifies one tree. Reserve its kytetree.<name>.
// prefix for this adapter. Names contain 1..96 ASCII letters, digits, '-' or '_'.
// Release the store and all snapshots to relinquish the lease before another open.
Status OpenBlobStorage(std::shared_ptr<const Sdk> sdk, uint16_t namespace_id, std::string_view name,
                       const BlobOptions& options, std::shared_ptr<Storage>& out);
}  // namespace kytestore::tree
