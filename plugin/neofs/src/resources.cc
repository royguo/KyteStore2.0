#include "resources.h"

#include <dirent.h>
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <sched.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <fstream>

namespace neofs {
static bool SingleThreaded() {
  auto* dir = opendir("/proc/self/task");
  if (!dir) return false;
  unsigned count = 0;
  while (auto* entry = readdir(dir))
    if (entry->d_name[0] != '.') ++count;
  closedir(dir);
  return count == 1;
}

Status sdk::SetProcessLimits(ResourceLimits limits) {
  if (!limits.cpu_cores && !limits.memory_bytes) return {};
  if (limits.memory_bytes && limits.memory_bytes < 256 * kMiB)
    return {KYTESTORE_INVALID_ARGUMENT, "NeoFS process limit needs at least 256 MiB of address space"};
  if (!SingleThreaded()) return {KYTESTORE_BUSY, "set process limits before starting any threads"};
  struct rlimit space {};
  if (limits.memory_bytes) {
    if (getrlimit(RLIMIT_AS, &space)) return {KYTESTORE_IO_ERROR, "cannot read RLIMIT_AS"};
    space.rlim_cur = space.rlim_max = std::min<rlim_t>(space.rlim_cur, limits.memory_bytes);
    std::ifstream usage("/proc/self/statm");
    uint64_t pages = 0;
    if (!(usage >> pages) || space.rlim_cur <= pages * sysconf(_SC_PAGESIZE) + 64 * kMiB)
      return {KYTESTORE_OUT_OF_MEMORY, "address space too small for process and runtime"};
  }
  cpu_set_t initial, selected;
  if (limits.cpu_cores) {
    if (sched_getaffinity(0, sizeof(initial), &initial)) return {KYTESTORE_IO_ERROR, "cannot read CPU affinity"};
    CPU_ZERO(&selected);
    // Start where Linux placed this process. Co-located owners should not all
    // be forced onto the first CPU of their inherited affinity mask.
    int start = std::max(0, sched_getcpu());
    uint32_t count = 0;
    for (int offset = 0; offset < CPU_SETSIZE && count < limits.cpu_cores; ++offset) {
      int i = (start + offset) % CPU_SETSIZE;
      if (CPU_ISSET(i, &initial)) {
        CPU_SET(i, &selected);
        ++count;
      }
    }
    if (sched_setaffinity(0, sizeof(selected), &selected)) return {KYTESTORE_IO_ERROR, "cannot restrict CPU affinity"};
  }
  if (limits.memory_bytes && setrlimit(RLIMIT_AS, &space)) {
    if (limits.cpu_cores) sched_setaffinity(0, sizeof(initial), &initial);
    return {KYTESTORE_IO_ERROR, "cannot lower RLIMIT_AS"};
  }
#if defined(__GLIBC__)
  // A glibc thread arena can reserve 64 MiB of virtual space even for tiny
  // allocations. Cap arenas only when the host explicitly opts into RLIMIT_AS.
  if (limits.memory_bytes)
    mallopt(M_ARENA_MAX, static_cast<int>(std::clamp<uint64_t>(space.rlim_cur / (256 * kMiB), 1, 8)));
#endif
  return {};
}

ResourceLimits AvailableResources() {
  // The kernel enforces inherited limits. Use visible cgroup v2 bounds as extra sizing hints.
  cpu_set_t set;
  uint32_t cpus = sched_getaffinity(0, sizeof(set), &set) == 0 ? CPU_COUNT(&set) : 1;
  struct rlimit space {};
  uint64_t bytes = getrlimit(RLIMIT_AS, &space) == 0 ? space.rlim_cur : RLIM_INFINITY;
  uint64_t quota, period, ram;
  if (std::ifstream("/sys/fs/cgroup/cpu.max") >> quota >> period && period)
    cpus = std::min<uint64_t>(cpus, std::max<uint64_t>(1, quota / period));
  if (std::ifstream("/sys/fs/cgroup/memory.max") >> ram) bytes = std::min(bytes, ram);
  return {cpus, bytes};
}

Status SizeResources(const Options& options, ResourceLimits available, bool server, Resources& out) {
  const auto limits = options.resources;
  if (!limits.cpu_cores || !limits.memory_bytes)
    return {KYTESTORE_INVALID_ARGUMENT, server ? "specify both --cpus and --memory-mib"
                                               : "set both resources.cpu_cores and resources.memory_bytes"};
  const auto cores = std::min(available.cpu_cores, limits.cpu_cores);
  const auto total = std::min(available.memory_bytes, limits.memory_bytes);
  // The owner must be able to publish after opening the cluster connections.
  // With RLIMIT_AS at 256 MiB the initial discovery can succeed, then fail to
  // reserve a Photon stack on the first replicated write.
  if (!cores || total < (server ? 512 * kMiB : kMinSdkBytes))
    return {KYTESTORE_INVALID_ARGUMENT,
            server ? "NM requires one CPU and at least 512 MiB" : "SDK requires one CPU and at least 64 MiB"};
  uint64_t bytes = total, cache = 0;
  if (!server && options.cache_extents) {
    const auto automatic = total / kExtentCacheDivisor;
    cache = options.extent_cache_capacity_bytes ? options.extent_cache_capacity_bytes : automatic;
    if (cache > automatic) {
      // Keep the minimum SDK's non-cache allocations intact, even under a
      // host limit smaller than the configured memory. Check before subtracting.
      constexpr auto minimum = kMinSdkBytes - kMinSdkBytes / kExtentCacheDivisor;
      if (cache > total - minimum)
        return {KYTESTORE_INVALID_ARGUMENT, "extent_cache_capacity_bytes must leave at least 56 MiB of SDK memory"};
      // The normal plan spends 7/8 outside the index. Scale every IO limit
      // using the same base without multiplying a user-provided byte count.
      const auto remaining = total - cache;
      bytes = remaining + remaining / (kExtentCacheDivisor - 1);
    }
  }
  // Limit the shared pool by both CPU and native stack headroom. Calls can wait
  // for I/O, so more callers than compute lanes may be active at a time.
  const uint32_t ceiling = std::min<uint64_t>({cores, 16, bytes / (16 * kMiB)});
  const uint32_t workers = server ? std::min<uint64_t>({16, ceiling * 4, bytes / (64 * kMiB)}) : 1u;
  Resources plan{cores,    total, std::min(ceiling, server ? 4u : 8u), workers, std::clamp(ceiling * 8, 16u, 32u),
                 bytes / 2};
  if (!server) {
    if (options.batch_parallelism > 16 || options.async_read_workers > 16)
      return {KYTESTORE_INVALID_ARGUMENT, "SDK worker limits must be in 0..16"};
    if (options.batch_parallelism) plan.parallelism = std::min<uint32_t>(ceiling, options.batch_parallelism);
    plan.max_calls = options.max_calls.value_or(plan.max_calls);
    if (!plan.max_calls || plan.max_calls > 32 || plan.max_calls > plan.work_bytes / kMiB)
      return {KYTESTORE_INVALID_ARGUMENT, "max_calls exceeds the SDK budget or is outside 1..32"};
    auto& c = plan.client;
    c.resources = {cores, total};
    c.extent_cache_capacity_bytes = cache;
    // A 128 MiB, four-core SDK keeps the 128-range / 256-name defaults.
    // Batch widths depend on buffer space. The depth also scales with CPU.
    const uint32_t width = std::min<uint64_t>(bytes / kMiB, kMaxReadRpcItems);
    c.max_reads_per_rpc = options.max_reads_per_rpc.value_or(width);
    c.max_lookups_per_rpc = options.max_lookups_per_rpc.value_or(std::min(kMaxLookupRpcItems, 2 * width));
    c.async_read_depth = options.async_read_depth.value_or(std::min<uint64_t>(ceiling * 64, bytes / (256 * 1024)));
    c.async_read_workers = std::min<uint32_t>({plan.parallelism, plan.max_calls, c.async_read_depth,
                                               options.async_read_workers ? options.async_read_workers : 2u});
    if (!c.max_reads_per_rpc || c.max_reads_per_rpc > kMaxReadRpcItems || !c.max_lookups_per_rpc ||
        c.max_lookups_per_rpc > kMaxLookupRpcItems || !c.async_read_depth || c.async_read_depth > kMaxReadBatch)
      return {KYTESTORE_INVALID_ARGUMENT, "read and lookup RPC widths must be in 1..256 and read depth in 1..4096"};
    c.ingest_rpc_bytes = std::min<uint64_t>(kMaxIngestRpcBytes, bytes / (32 * kMaxRangeBytes) * kMaxRangeBytes);
    c.ingest_rpc_files = std::min(kMaxIngestRpcFiles, 2 * width);
  }
  out = plan;
  return {};
}
void Resources::ConfigureBlob(kytestore::SdkOptions& opts) const {
  // Blob gets one quarter of the same sizing base as foreground work.
  opts.max_memory_bytes = work_bytes / 2;
  // The same gather can run on either the SDK or the owner. Allow both
  // the same budget for a MultiPRead including replica failover.
  opts.read_timeout_ms = 1500;
  // Two typical 8 MiB native stacks exhaust a 16 MiB Blob budget before
  // the superblock read. Leave room for connections and read buffers.
  opts.io_threads = std::min(cores, opts.max_memory_bytes < 24 * kMiB ? 1u : 2u);
  opts.max_inflight_rpcs = std::min(cores, 4u) * 32;
}
}  // namespace neofs
