#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>

#include "protocol/chunk_pages.h"
#include "protocol/rtc_route.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
// Disk-wide startup defaults used by both the server and the offline workload.
// No CPU discovery, disk access or state changes. Placement reserves the cores
// later and must fail if another process has taken a requested physical core.
struct DiskResources {
  // These bound automatic sizing only. Explicit counts and persisted layouts use the wire limits.
  static constexpr unsigned kMaxAutoPartitions = 12;
  static constexpr unsigned kMaxAutoWorkers = 6;
  static_assert(kMaxAutoPartitions <= kytestore::wire::RtcRoute::kMaxPartitions);
  static_assert(kMaxAutoWorkers <= kytestore::wire::RtcRoute::kMaxWorkers);

  static unsigned Workers(unsigned cpus, uint64_t memory_mib, unsigned partitions, unsigned helpers = 1) {
    const auto reserved = std::max(1U, helpers);
    const auto budget = cpus > reserved ? cpus - reserved : 1U;
    const auto count = partitions ? partitions : kMaxAutoPartitions;
    // Leave room for buffers, metadata and coroutine stacks on small hosts.
    return std::min<uint64_t>({budget, count, kMaxAutoWorkers, std::max<uint64_t>(1, memory_mib / 1024)});
  }
  static unsigned DefaultMemoryMiB(unsigned workers) {
    // The benchmark can start with only an RTC count. Round up to whole GiB.
    return std::bit_ceil(std::max(2U, (4 * workers + 2) / 3)) * 1024;
  }
  static unsigned SpdkMiB(unsigned workers, uint64_t memory_mib) {
    const auto target = std::clamp(256U * workers, 512U, 4096U);
    return std::min<uint64_t>(target, std::max<uint64_t>(memory_mib / 4, 256));
  }
  static unsigned DmaMiB(unsigned spdk_mib) { return std::max(128U, spdk_mib / 2); }
  static unsigned Depth(unsigned workers, uint64_t memory_mib, unsigned spdk_mib, unsigned batch_pages) {
    if (!workers || !batch_pages) return 0;
    // Start at 32 slots per RTC for small machines. Shared NVMe queues
    // saturated near 20 per RTC at higher counts. Keep both warm pools
    // within 1/16 of the runtime each and split slots evenly among owners.
    const auto desired = std::max(std::clamp(32U * workers, 64U, 96U), 20U * workers);
    const auto slots = (uint64_t(spdk_mib) << 16) / (uint64_t(batch_pages) * kytestore::protocol::kPageBytes);
    const auto depth = std::min<uint64_t>({desired, SpdkChunkOptions::kMaxIoDepth, memory_mib / 32, slots});
    return depth - depth % workers;
  }
  static uint64_t Inflight(unsigned depth) { return std::max<uint64_t>(64, uint64_t(depth) * 8); }
  static bool UsesSpdkAio(ChunkIoEngine engine) {
    return engine == ChunkIoEngine::Automatic || engine == ChunkIoEngine::SpdkAio;
  }
};
}  // namespace kyte::v2::local
