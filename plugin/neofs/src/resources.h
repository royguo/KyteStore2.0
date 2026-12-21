#pragma once
#include "kytestore/cpp/peer.h"
#include "kytestore/cpp/sdk.h"
#include "model.h"

namespace neofs {
inline constexpr uint64_t kMiB = 1ull << 20;
inline constexpr uint64_t kMinSdkBytes = 64 * kMiB;
inline constexpr uint64_t kExtentCacheDivisor = 8;  // Fraction of effective SDK memory for automatic sizing.
struct Resources {
  uint32_t cores;        // CPU sizing input after applying system constraints.
  uint64_t bytes;        // Managed budget, excluding caller-owned results after return.
  uint32_t parallelism;  // Concurrent lanes per operation, including the caller.
  uint32_t max_calls;    // Concurrent SDK calls admitted across caller threads.
  uint64_t work_bytes;   // Capacity for active SDK reservations.
  bool server;           // Only a metadata server can register as a shard owner.

  sdk::ConnectionSettings connections{};  // One resolved set of limits for both transports.
  ClientSettings client{};                // Effective SDK settings. Empty for a server.
  uint32_t blob_cpu_budget = 0;           // Shared Blob worker ceiling. NM also configures a smaller worker pool.
  kytestore::PeerOptions MakePeerOptions(const Options& options) const;
  void ConfigureBlob(kytestore::SdkOptions& opts) const;
};
ResourceLimits AvailableResources();
Status SizeResources(const Options& options, ResourceLimits available, bool server, Resources& out);
}  // namespace neofs
