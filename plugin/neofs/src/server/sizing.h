#pragma once
#include <algorithm>
#include <limits>
#include <optional>

#include "index/page.h"
#include "resources.h"
#include "storage/segment.h"

namespace neofs {
// Startup-only tuning. Neither the host budget nor these values belong to the superblock.
struct ServerTuning {
  std::optional<uint32_t> cache_pages;       // 8 KiB units. Explicit zero disables cache and new deltas.
  std::optional<uint32_t> peer_workers;      // Inbound Peer workers, including the FIFO leader.
  std::optional<uint32_t> read_parallelism;  // Concurrent segment reads in a single gather.
  std::optional<uint32_t> read_window;       // Physical ranges per segment gather.
  std::optional<uint32_t> read_group_items;  // Whole files per owner read group.
  std::optional<uint32_t> commit_items;      // Queued creates or aligned write ranges per publication.
  std::optional<uint32_t> commit_bytes;      // Maximum payload bytes combined across queued writes.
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
  r.workers = tuning.peer_workers.value_or(r.workers);
  r.parallelism = tuning.read_parallelism.value_or(r.parallelism);
  if (!r.workers || r.workers > 16 || r.workers > r.bytes / (32 * kMiB))
    return {KYTESTORE_INVALID_ARGUMENT, "--peer-workers requires 1..16 workers and 32 MiB per worker"};
  if (!r.parallelism || r.parallelism > std::min(r.cores, 16u))
    return {KYTESTORE_INVALID_ARGUMENT, "--read-parallelism requires 1..16 lanes within the CPU budget"};

  // One eighth for retained pages by default. Foreground buffers are transient.
  // Size the queued payload and its item bound together while preserving the
  // protocol limit of each individual request.
  c.cache_pages = pages;
  c.read_parallelism = r.parallelism;
  c.read_window = tuning.read_window.value_or(std::min<uint64_t>(kMaxBatch, r.bytes / (16 * kMiB)));
  c.read_group_items = tuning.read_group_items.value_or(std::min<uint64_t>(kMaxReadGroupItems, r.bytes / (4 * kMiB)));
  c.commit_bytes = tuning.commit_bytes.value_or(
      std::min<uint64_t>(kMaxIngestRpcBytes, r.bytes / (256 * kMaxRangeBytes) * kMaxRangeBytes));
  c.commit_items =
      tuning.commit_items.value_or(std::clamp<uint32_t>(c.commit_bytes / kPageBytes, kMaxBatch, kMaxCommitItems));
  out = r;
  return {};
}
}  // namespace neofs
