#pragma once
#include <algorithm>
#include <limits>
#include <optional>

#include "index/rows.h"
#include "resources.h"
#include "storage/segment.h"

namespace neofs {
// Startup-only tuning. Neither the host budget nor these values belong to the superblock.
struct ServerTuning {
  std::optional<uint32_t> cache_pages;  // 8 KiB units. Explicit zero disables cache and new deltas.
};

// Resolve explicit overrides only after applying inherited limits. Keep the
// geometry, lease durations and durability policy independent of host size.
inline Status SizeServer(Config& c, const ServerTuning& tuning, ResourceLimits available, Resources& out) {
  Resources r;
  if (auto s = SizeResources(c.options, available, true, r); !s.ok()) return s;
  const auto pages =
      tuning.cache_pages.value_or(std::min<uint64_t>(r.bytes / 8 / kPageBytes, std::numeric_limits<uint32_t>::max()));
  if (pages * uint64_t{kPageBytes} > r.bytes / 4)
    return {KYTESTORE_INVALID_ARGUMENT, "--cache-pages exceeds one quarter of the memory budget"};
  // One eighth for retained pages by default. Foreground buffers are transient.
  // Size the queued payload and its item bound together while preserving the
  // protocol limit of each individual request.
  c.cache_pages = pages;
  c.read_parallelism = r.parallelism;
  c.read_window = std::min<uint64_t>(kMaxBatch, r.bytes / (16 * kMiB));
  c.read_group_items = std::min<uint64_t>(kMaxReadGroupItems, r.bytes / (4 * kMiB));
  c.commit_bytes = std::min<uint64_t>(kMaxIngestRpcBytes, r.bytes / (256 * kMaxRangeBytes) * kMaxRangeBytes);
  c.commit_items = std::clamp<uint32_t>(c.commit_bytes / kPageBytes, kMaxBatch, kMaxCommitItems);
  out = r;
  return {};
}
}  // namespace neofs
