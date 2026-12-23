#include "resources.h"

#include "kytestore/config/peer.h"
#include "kytestore/cpp/process_limits.h"

namespace kytestore::kitecache {
ResourceLimits AvailableResources() {
  const auto host = kytestore::process::Available();
  return {host.cpu_cores, host.memory_bytes, 0};
}

SdkOptions BlobOptions(std::string_view endpoints, const ResourcePlan& plan) {
  SdkOptions blob{endpoints};
  blob.cpu_budget = plan.blob.io_threads;
  blob.max_memory_bytes = plan.blob.max_memory_bytes;
  blob.max_inflight_rpcs = plan.blob.max_inflight_rpcs;
  return blob;
}

static Status SizePeer(const PeerOptions& input, ResourcePlan& plan) {
  auto peer = config::ResolvePeer(input, true);
  // Reserve independent room for requests originating here and for serving other members.
  // Count both a request and reply for each slot. Physical CS permits belong to Blob, never
  // to a waiting peer, so forwarding cycles cannot consume the credits needed for storage.
  const auto frames = plan.work_bytes / 4 / peer.max_message_bytes;
  if (!frames) return {KYTESTORE_INVALID_ARGUMENT, "peer message limit exceeds the KiteCache work budget"};
  const auto depth = plan.blob.max_inflight_rpcs;
  const auto cpu = plan.limits.cpu_cores;
  const uint32_t available = std::max<int64_t>(1, int64_t(cpu) - plan.blob.io_threads - plan.compaction_threads);
  const auto handlers = std::min<uint64_t>({32, peer.max_inbound, frames, depth, uint64_t(available) * 4});
  if (input.workers > handlers)
    return {KYTESTORE_INVALID_ARGUMENT, "peer workers exceed available CPU, memory or RPC capacity"};
  if (!input.workers) peer.workers = handlers;
  plan.max_calls = std::min<uint64_t>({frames, uint64_t(cpu) * 8, depth});
  // Outbound sockets are used exclusively by synchronous exchanges. Size for a hot owner
  // while keeping the socket pool lazy. A manually smaller pool can reject earlier.
  if (!input.max_outbound) peer.max_outbound = std::min(plan.max_calls, 4096u);
  if (!input.max_per_peer) peer.max_per_peer = std::min({peer.max_outbound, plan.max_calls, 2 * peer.workers});
  if (peer.max_per_peer > peer.max_outbound || peer.max_outbound > plan.max_calls)
    return {KYTESTORE_INVALID_ARGUMENT, "peer connection limits exceed the originating call budget"};
  plan.peer = peer;
  return {};
}

Status SizeResources(KiteCacheOptions& options, ResourceLimits host, const BlobSdkRuntime::Plan* borrowed,
                     ResourcePlan& out) {
  ResourcePlan plan;
  const auto& requested = options.resources;
  const auto cpu = std::min(requested.cpu_cores, host.cpu_cores);
  const auto bytes = std::min(requested.memory_bytes, host.memory_bytes);
  if (!cpu || bytes < 64 * kMiB || bytes > SIZE_MAX / 4)
    return {KYTESTORE_INVALID_ARGUMENT, "KiteCache needs at least one CPU and 64 MiB of managed memory"};
  if (requested.max_inflight_rpcs > KYTESTORE_BLOB_MAX_INFLIGHT_RPCS)
    return {KYTESTORE_INVALID_ARGUMENT, "max_inflight_rpcs exceeds the Blob SDK limit"};
  plan.limits = {cpu, bytes, requested.max_inflight_rpcs};
  plan.work_bytes = std::min<uint64_t>(bytes / 8, 256 * kMiB);
  const bool writer = !options.run_as_read_follower;
  // Reserve compute for the engine before planning the managed Photon pool. On small hosts
  // one CPU must time-share IO, foreground work and the single compaction needed for progress.
  if (writer) {
    plan.compaction_threads = options.compaction_threads ? options.compaction_threads : std::clamp(cpu / 4, 1u, 128u);
    if (plan.compaction_threads > std::max(1u, cpu - 1))
      return {KYTESTORE_INVALID_ARGUMENT, "compaction_threads leaves no CPU for the Blob runtime"};
  }
  if (borrowed) {
    plan.blob = *borrowed;
    if (requested.max_inflight_rpcs && borrowed->max_inflight_rpcs > requested.max_inflight_rpcs)
      return {KYTESTORE_INVALID_ARGUMENT, "existing SDK exceeds max_inflight_rpcs"};
    if (borrowed->io_threads > cpu || !borrowed->io_threads || !borrowed->max_inflight_rpcs)
      return {KYTESTORE_INVALID_ARGUMENT, "existing SDK workers exceed the CPU budget"};
    const auto room = std::max(1u, cpu - borrowed->io_threads);
    if (writer && options.compaction_threads > room)
      return {KYTESTORE_INVALID_ARGUMENT, "compaction_threads and existing SDK exceed the CPU budget"};
    plan.compaction_threads = std::min(plan.compaction_threads, room);
  } else {
    auto& blob = plan.blob;
    const auto remaining_cpu = cpu - plan.compaction_threads;
    blob.io_threads = std::max(1u, remaining_cpu / 2 + remaining_cpu % 2);
    blob.max_memory_bytes = std::max(32 * kMiB, bytes / 4);
    blob.max_inflight_rpcs = requested.max_inflight_rpcs;
    auto s = Sdk::PlanRuntime(BlobOptions({}, plan), blob);
    if (!s.ok()) return {KYTESTORE_INVALID_ARGUMENT, "invalid Blob SDK worker or RPC budget"};
  }
  plan.limits.max_inflight_rpcs = plan.blob.max_inflight_rpcs;
  if (plan.blob.max_memory_bytes > bytes - plan.work_bytes - 4 * kMiB)
    return {KYTESTORE_INVALID_ARGUMENT, "Blob SDK leaves less than 4 MiB for RocksDB after reserving work buffers"};
  const auto remaining = bytes - plan.work_bytes - plan.blob.max_memory_bytes;
  plan.rocksdb_bytes = options.max_memory_bytes ? options.max_memory_bytes : remaining;
  if (plan.rocksdb_bytes > remaining || plan.rocksdb_bytes < 4 * kMiB)
    return {KYTESTORE_INVALID_ARGUMENT, "RocksDB max_memory_bytes does not fit the remaining memory budget"};
  if (writer) {
    plan.memtable_bytes = options.memtable_bytes ? options.memtable_bytes : AutomaticMemtable(plan.rocksdb_bytes);
    if (plan.memtable_bytes > plan.rocksdb_bytes / 2)
      return {KYTESTORE_INVALID_ARGUMENT, "memtable_bytes exceeds half of the RocksDB budget"};
  }
  auto s = SizePeer(options.peer, plan);
  if (!s.ok()) return s;
  // Only publish a complete plan. Shards consume these settings without recomputing them.
  options.resources = plan.limits;
  options.max_memory_bytes = plan.rocksdb_bytes;
  options.compaction_threads = plan.compaction_threads;
  options.memtable_bytes = plan.memtable_bytes;
  options.peer = plan.peer;
  out = plan;
  return {};
}
}  // namespace kytestore::kitecache
