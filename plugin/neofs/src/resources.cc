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

#include "protocol.h"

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

// Per-call fanout and the number of independent calls are separate budgets.
// Consumers start only when BatchQueue can actually dispatch work. Leave room
// for synchronous calls during mixed workloads and avoid allocating a stack
// per request waiting for a disk. Manual lane counts share the same hard caps.
static Status SizeQueues(const kytestore::BlobSdkRuntime::Plan& runtime, Resources& plan) {
  auto& c = plan.client;
  const auto calls = plan.max_calls;
  const auto window = calls > 4 ? calls - 2 : 2u;
  const auto write_share = std::max(1u, window / 3);
  const auto io = plan.connections.blob_max_inflight_rpcs;
  // Preserve aggregation on shallow queues. Extra consumers would split
  // small random reads before MultiPRead can combine them. Never wait to fill a batch.
  const auto group = std::min(c.max_reads_per_rpc, 64u);
  const auto automatic_reads =
      std::min({window - write_share, 2 * runtime.io_threads, std::max(2u, c.async_read_depth / group)});
  const auto automatic_writes = std::min(write_share, std::max(2u, runtime.io_threads));
  auto& readers = c.async_read_workers;
  auto& writers = c.async_write_workers;
  readers = std::min({readers ? readers : automatic_reads, c.async_read_depth, calls, io});
  writers = std::min({writers ? writers : automatic_writes, c.async_write_depth, calls, io});
  // Count parked coroutines as well as running ones. Otherwise a workload
  // touching many shards first can permanently exhaust the quota before
  // the other queue is opened. Leave one slot for transient batch helpers.
  constexpr uint32_t fixed = 3;           // Token renewal, writer timer and one helper.
  constexpr uint32_t min_publishers = 2;  // A stalled shard must not block all publication.
  if (runtime.plugin_task_limit < fixed + min_publishers + 2)
    return {KYTESTORE_INVALID_ARGUMENT, "Blob runtime needs room for both queues, publication and timers"};
  const auto lanes_left = runtime.plugin_task_limit - fixed;
  while (readers + writers + min_publishers > lanes_left) {
    if (readers > writers)
      --readers;
    else
      --writers;
  }
  plan.client.publication_workers =
      std::min(std::clamp(plan.parallelism, min_publishers, 8u), lanes_left - readers - writers);
  return {};
}

// Use the memory left for IO after any oversized extent cache. Derive dependent
// limits from the selected worker and admission counts, including overrides.
// Socket limits are lazy pool capacities, never a preallocation per shard.
static Status SizeConnections(const sdk::ConnectionSettings& requested, uint32_t lanes, Resources& plan) {
  constexpr uint32_t kMaxSockets = 4096;  // Peer runtime limit per pool.
  auto& c = plan.connections;
  c = requested;
  const auto mib = plan.work_bytes / (kMiB / 2);
  if (!c.peer_workers) {
    // SDKs register as read-only peers and never execute namespace edits.
    // Handlers park on shard queues and storage. Keep enough frames in
    // flight to form durable groups while earlier groups publish to MS.
    c.peer_workers = plan.server ? std::min<uint64_t>({16, lanes * 8, mib / 64}) : 1;
    if (c.max_inbound) c.peer_workers = std::min(c.peer_workers, c.max_inbound);
  }
  if (c.peer_workers > std::min<uint64_t>(16, mib / 32))
    return {KYTESTORE_INVALID_ARGUMENT, "peer_workers requires 1..16 workers and 32 MiB per worker"};
  if (!c.max_inbound) c.max_inbound = 16 * c.peer_workers;
  if (c.max_inbound < c.peer_workers || c.max_inbound > kMaxSockets)
    return {KYTESTORE_INVALID_ARGUMENT, "max_inbound must cover peer_workers and cannot exceed 4096"};

  // Each NM worker can hold one synchronous participant call to the same
  // owner. Maintenance can finish a previous decision concurrently. On the
  // client, admitted callers and shared helpers can overlap token renewal.
  if (!c.per_peer) {
    c.per_peer = plan.server ? c.peer_workers + 1 : plan.max_calls + plan.parallelism;
    if (c.max_outbound) c.per_peer = std::min(c.per_peer, c.max_outbound);
  }
  if (!c.max_outbound) c.max_outbound = std::max(c.per_peer, lanes * 32);
  if (c.per_peer > c.max_outbound || c.max_outbound > kMaxSockets)
    return {KYTESTORE_INVALID_ARGUMENT, "per_peer must fit max_outbound and both must be at most 4096"};

  const auto blob_mib = plan.work_bytes / (2 * kMiB);
  if (c.blob_connections_per_disk > KYTESTORE_BLOB_MAX_CONNECTIONS_PER_DISK ||
      (c.blob_max_inflight_rpcs && c.blob_connections_per_disk > c.blob_max_inflight_rpcs))
    return {KYTESTORE_INVALID_ARGUMENT, "blob_connections_per_disk must fit blob_max_inflight_rpcs (maximum 65536)"};
  if (plan.server && !c.blob_io_threads) {
    // NM keeps a smaller event loop pool for metadata. Blob owns the RPC
    // budget for both clients, including explicitly limited NM deployments.
    c.blob_io_threads = std::min<uint64_t>({lanes, std::max(2u, (lanes + 1) / 2), 4, blob_mib / 12});
    if (c.blob_max_inflight_rpcs) c.blob_io_threads = std::min(c.blob_io_threads, c.blob_max_inflight_rpcs);
  }
  plan.blob_cpu_budget = plan.cores;
  kytestore::SdkOptions opts;
  plan.ConfigureBlob(opts);
  kytestore::BlobSdkRuntime::Plan runtime{};
  if (!kytestore::Sdk::PlanRuntime(opts, runtime).ok())
    return {KYTESTORE_INVALID_ARGUMENT, "Blob worker or RPC budget exceeds the SDK limits"};
  c.blob_io_threads = runtime.io_threads;
  // A per-disk override is also a minimum for an unspecified total.
  c.blob_max_inflight_rpcs = std::max(runtime.max_inflight_rpcs, c.blob_connections_per_disk);
  if (plan.server) {
    if (!c.blob_connections_per_disk)
      c.blob_connections_per_disk = std::min<uint64_t>({lanes * 4, 32, blob_mib / 4, c.blob_max_inflight_rpcs});
    return {};
  }
  if (!c.blob_connections_per_disk) c.blob_connections_per_disk = runtime.connections_per_disk;
  return SizeQueues(runtime, plan);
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
  Resources plan{cores,     total, std::min(ceiling, server ? 4u : 8u), std::clamp(ceiling * 8, 16u, 32u),
                 bytes / 2, server};
  if (!server) {
    if (options.batch_parallelism > 16 || options.async_read_workers > 32 || options.async_write_workers > 32)
      return {KYTESTORE_INVALID_ARGUMENT, "batch parallelism must be in 0..16 and queue workers in 0..32"};
    if (options.batch_parallelism) plan.parallelism = std::min<uint32_t>(ceiling, options.batch_parallelism);
    plan.max_calls = options.max_calls.value_or(plan.max_calls);
    if (!plan.max_calls || plan.max_calls > 32 || plan.max_calls > plan.work_bytes / kMiB)
      return {KYTESTORE_INVALID_ARGUMENT, "max_calls exceeds the SDK budget or is outside 1..32"};
    auto& c = plan.client;
    c.resources = {cores, total};
    c.extent_cache_capacity_bytes = cache;
    c.streams = options.streams;
    auto& streams = c.streams;
    if (!streams.write_buffer_bytes || streams.write_buffer_bytes > kMaxRangeBytes ||
        streams.write_buffer_bytes % kMaxFileBytes || streams.read_ahead_bytes > kMaxRangeBytes)
      return {KYTESTORE_INVALID_ARGUMENT, "invalid read-ahead window or unaligned write buffer"};
    // Retained windows are charged lazily to the existing work pool.
    // Even full buffers must leave half of that pool for foreground RPCs.
    const auto stream_limit = plan.work_bytes / 2;
    const auto automatic = std::min<uint64_t>(64 * kMiB, stream_limit / 2);
    auto read = streams.read_budget_bytes.value_or(automatic);
    auto write = streams.write_budget_bytes.value_or(automatic);
    if (read > stream_limit || write > stream_limit)
      return {KYTESTORE_INVALID_ARGUMENT, "stream buffers exceed SDK memory budget"};
    if (!streams.read_budget_bytes) read = std::min(read, stream_limit - write);
    if (!streams.write_budget_bytes) write = std::min(write, stream_limit - read);
    if (read > stream_limit - write)
      return {KYTESTORE_INVALID_ARGUMENT, "combined stream buffers exceed SDK memory budget"};
    streams.read_budget_bytes = read;
    streams.write_budget_bytes = write;
    // A 128 MiB, four-core SDK keeps the 128-range / 256-name defaults.
    // Batch widths depend on buffer space. The depth also scales with CPU.
    const uint32_t width = std::min<uint64_t>(bytes / kMiB, kMaxReadRpcItems);
    c.max_reads_per_rpc = options.max_reads_per_rpc.value_or(width);
    c.max_lookups_per_rpc = options.max_lookups_per_rpc.value_or(std::min(kMaxLookupRpcItems, 2 * width));
    const uint32_t depth = std::min<uint64_t>(ceiling * 64, bytes / kMaxRangeBytes);
    c.async_read_depth = options.async_read_depth.value_or(depth);
    c.async_write_depth = options.async_write_depth.value_or(depth);
    if (!c.async_write_depth || c.async_write_depth > 4096)
      return {KYTESTORE_INVALID_ARGUMENT, "async_write_depth must be in 1..4096"};
    c.async_write_workers = options.async_write_workers;
    c.async_read_workers = options.async_read_workers;
    if (!c.max_reads_per_rpc || c.max_reads_per_rpc > kMaxReadRpcItems || !c.max_lookups_per_rpc ||
        c.max_lookups_per_rpc > kMaxLookupRpcItems || !c.async_read_depth || c.async_read_depth > kMaxReadBatch)
      return {KYTESTORE_INVALID_ARGUMENT, "read and lookup RPC widths must be in 1..256 and read depth in 1..4096"};
    c.ingest_rpc_bytes = std::min<uint64_t>(kMaxIngestRpcBytes, bytes / (32 * kMaxRangeBytes) * kMaxRangeBytes);
    c.ingest_rpc_files = std::min(kMaxIngestRpcFiles, 2 * width);
  }
  if (auto s = SizeConnections(options.connections, ceiling, plan); !s.ok()) return s;
  if (!server) plan.client.connections = plan.connections;
  out = plan;
  return {};
}

kytestore::PeerOptions Resources::MakePeerOptions(const Options& o) const {
  kytestore::PeerOptions p{};
  p.advertise_ipv4 = p.bind_ipv4 = o.ipv4;
  p.port = o.port;
  p.read_only = !server;
  p.timeout_ms = kTimeoutMs;
  p.workers = connections.peer_workers;
  p.max_inbound = connections.max_inbound;
  p.max_outbound = connections.max_outbound;
  p.max_per_peer = connections.per_peer;
  p.max_message_bytes = kMessageBytes;
  // Keep the Peer default so route validation and membership renewal share a heartbeat.
  return p;
}

void Resources::ConfigureBlob(kytestore::SdkOptions& opts) const {
  // Blob gets one quarter of the same sizing base as foreground work.
  opts.max_memory_bytes = work_bytes / 2;
  opts.cpu_budget = blob_cpu_budget;
  // The same gather can run on either the SDK or the owner. Allow both
  // the same budget for a MultiPRead including replica failover.
  opts.read_timeout_ms = 1500;
  // A direct 4 MiB upload may need a new Chunk Group and three CS receipts.
  // Leave room for placement without extending the NM fencing deadline.
  if (!server) opts.write_timeout_ms = 3000;
  opts.io_threads = connections.blob_io_threads;
  opts.max_inflight_rpcs = connections.blob_max_inflight_rpcs;
  opts.connections_per_disk = connections.blob_connections_per_disk;
}
}  // namespace neofs
