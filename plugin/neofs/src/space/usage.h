#pragma once

#include <algorithm>

#include "neofs/sdk/types.h"

namespace neofs::space {
using sdk::SpaceUsage;

inline uint64_t Add(uint64_t a, uint64_t b) { return a + std::min(UINT64_MAX - a, b); }
// The two gauges cover disjoint sets. An obsolete record still belongs to
// a reachable Blob. Pending bytes have already left the catalog and await
// head publication. Neither measures the remaining work on the devices.
inline uint64_t Backlog(const SpaceUsage& u) { return Add(u.obsolete_data_bytes, u.pending_gc_bytes); }
inline uint64_t Physical(const SpaceUsage& u) { return Add(u.meta_physical_bytes, u.data_physical_bytes); }

// Keep the caller's output intact until every shard has a fresh report.
// A namespace EOF scan would count punched holes again, even after restart.
inline sdk::Status Reachable(const SpaceUsage& u, sdk::FilesystemUsage& out) {
  if (!u.Complete()) return {KYTESTORE_UNAVAILABLE, "NeoFS space reports are missing or stale"};
  out = {Add(u.meta_bytes, u.data_bytes), Physical(u)};
  return {};
}

inline bool OverCapacity(const SpaceUsage& u) {
  return u.Complete() && u.capacity_bytes && u.user_bytes > u.capacity_bytes;
}
}  // namespace neofs::space
