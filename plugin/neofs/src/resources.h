#pragma once
#include "kytestore/cpp/sdk.h"
#include "neofs/types.h"

namespace neofs {
inline constexpr uint64_t kMiB = 1ull << 20;
struct Resources {
  uint32_t cores;        // CPU sizing input after applying system constraints.
  uint64_t bytes;        // Managed budget, excluding caller-owned results after return.
  uint32_t parallelism;  // Participating threads per operation.
  uint32_t workers;      // Inbound Peer workers, also bounding the shard queue.
  uint32_t max_calls;    // Concurrent SDK calls admitted across caller threads.
  uint64_t work_bytes;   // Capacity for active SDK reservations.

  ClientSettings client{};  // Effective SDK settings. Empty for a server.
  void ConfigureBlob(kytestore::SdkOptions& opts) const;
};
ResourceLimits AvailableResources();
Status SizeResources(const Options& options, ResourceLimits available, bool server, Resources& out);
}  // namespace neofs
