#pragma once

#include <algorithm>
#include <cstdint>

#include "neofs/sdk/options.h"

namespace neofs::sdk::internal {
// A reader can park behind one slow range in a Blob gather. Reserve enough
// work for independent gathers without turning every request into an RPC.
// These are sizing targets only. Dispatch never waits for more submissions.
inline constexpr uint32_t kReadsPerGather = 16;

constexpr uint32_t AutomaticReaders(const ClientSettings& settings, uint32_t io_threads) {
  const auto depth = settings.async_read_depth;
  const auto group = std::clamp(settings.max_reads_per_rpc, 1u, 64u);
  // A small configured RPC width or a deep queue can justify more than
  // one coroutine per IO thread. The runtime and call limits apply next.
  const auto readers = std::max(2u, depth / group);
  // Splitting a shallow queue further costs CPU per range. Keep larger
  // gathers on small budgets, and use spare cores to overlap slow ranges.
  if (settings.resources.cpu_cores <= 4) return readers;
  return std::max(readers, std::min({16u, io_threads, depth / kReadsPerGather}));
}

constexpr uint32_t SmallHandleBatch(const ClientSettings& settings) {
  const auto workers = settings.async_read_workers;
  if (workers < 4) return settings.max_reads_per_rpc;
  const auto share = std::clamp(settings.async_read_depth / workers, kReadsPerGather, 2 * kReadsPerGather);
  return std::min(settings.max_reads_per_rpc, share);
}
}  // namespace neofs::sdk::internal
