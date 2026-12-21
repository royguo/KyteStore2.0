#pragma once

#include "neofs/sdk/types.h"

namespace neofs::sdk {
struct ResourceLimits {
  uint32_t cpu_cores = 0;     // Required CPU budget in logical cores for a server or SDK.
  uint64_t memory_bytes = 0;  // Required total budget in bytes for a server or SDK.
};

// Opt in at single-threaded Linux process startup only. Restricts CPU affinity and lowers the
// hard virtual address-space limit for the whole process. Never called implicitly by Client::Open.
Status SetProcessLimits(ResourceLimits limits);

// Zero requests automatic sizing for that field. Positive values override the
// initial plan. Incompatible explicit limits are rejected before connecting.
struct ConnectionSettings {
  uint32_t peer_workers = 0;               // Concurrent Peer handlers. The client uses Blob IO coroutines.
  uint32_t per_peer = 0;                   // Concurrent outbound sockets to one peer in each transport pool.
  uint32_t max_outbound = 0;               // Outbound socket limit across peers in each transport pool.
  uint32_t max_inbound = 0;                // Accepted Peer sockets, including idle connections.
  uint32_t blob_io_threads = 0;            // Network threads in the embedded Blob SDK.
  uint32_t blob_max_inflight_rpcs = 0;     // Outstanding physical ChunkServer requests in the embedded SDK.
  uint32_t blob_connections_per_disk = 0;  // Concurrent data streams to one ChunkServer disk.
};

// Per-client stream policy. A zero budget disables the corresponding buffering.
struct StreamOptions {
  uint32_t read_ahead_bytes = 64 << 10;          // Sequential window after two reads. Zero disables speculative growth.
  uint32_t write_buffer_bytes = kMaxRangeBytes;  // Buffered output target, a positive extent-block multiple.
  std::optional<uint64_t> read_budget_bytes =
      std::nullopt;  // Retained input bytes across streams. Automatic if omitted.
  std::optional<uint64_t> write_budget_bytes =
      std::nullopt;  // Retained output bytes across streams. Automatic if omitted.
};

// Resolved once at Open. Every queue and dispatcher uses this same plan.
struct ClientSettings {
  ResourceLimits resources{};                // Effective budget after host constraints.
  uint32_t max_lookups_per_rpc = 0;          // Names per owner request.
  uint32_t max_reads_per_rpc = 0;            // Whole files or ranges per owner request.
  uint32_t async_read_depth = 0;             // Running and queued read submissions.
  uint32_t async_read_workers = 0;           // Maximum resident read coroutines on the shared Blob workers.
  uint32_t async_write_depth = 0;            // Maximum accepted PWriteAsync calls, queued and running.
  uint32_t async_write_workers = 0;          // Write coroutines dispatching independent inode shards.
  uint32_t publication_workers = 0;          // Concurrent shard publishers on the same Blob IO workers.
  uint32_t ingest_rpc_bytes = 0;             // Default payload limit in bytes before per-call overrides.
  uint32_t ingest_rpc_files = 0;             // Default file count before per-call overrides.
  uint64_t extent_cache_capacity_bytes = 0;  // Effective SDK-wide limit for retained mappings. Zero when disabled.
  ConnectionSettings connections{};          // Effective Peer and Blob connection limits.
  StreamOptions streams{};                   // Effective per-stream targets and client-wide byte budgets.
};

struct Options {
  std::string coordinator_endpoints;  // Comma-separated Coordinator seed addresses.
  uint16_t namespace_id = 1;          // One filesystem per existing business namespace.
  uint16_t shard_count = 0;           // Zero discovers the formatted count. Nonzero requires an exact match.
  uint32_t ipv4 = 0x7f000001;         // Bind and advertise this IPv4 address in host byte order.
  uint16_t batch_parallelism = 0;     // Zero sizes from the CPU budget. Explicit 1..16 is capped by resources.
  uint16_t port = 0;                  // Local TCP peer port, zero lets the OS select it.
  ResourceLimits resources{};         // Required per SDK. No process-wide changes.
  std::optional<uint32_t> max_lookups_per_rpc = std::nullopt;  // 1..256 names per owner. Omit for automatic sizing.
  std::optional<uint32_t> max_reads_per_rpc =
      std::nullopt;  // 1..256 names or ranges per owner. Omit for automatic sizing.
  std::optional<uint32_t> async_read_depth =
      std::nullopt;                 // 1..4096 queued and running requests. Omit for automatic sizing.
  uint16_t async_read_workers = 0;  // Read coroutines. Zero selects up to two within the shared task budget.
  bool auto_renew_files = true;     // One SDK coroutine renews active open descriptions, including idle files.
  std::optional<uint32_t> max_calls = std::nullopt;  // Foreground call slots, 1..32 within the work budget.
  bool cache_extents = true;  // Pull-based coherence. Disable for an owner lookup on every positioned read.
  // Zero selects 1/8 of the effective SDK budget. Larger overrides leave at least
  // 56 MiB for IO and runtime state. Ignored if cache_extents is false.
  uint64_t extent_cache_capacity_bytes = 0;
  ConnectionSettings connections{};                          // Optional overrides for this SDK instance.
  std::optional<uint32_t> async_write_depth = std::nullopt;  // 1..4096 jobs. The input byte budget still applies.
  uint16_t async_write_workers = 0;  // Write coroutines. Zero selects up to two within the shared task budget.
  StreamOptions streams{};           // Shared by native, HDFS, C and Java streams.
};
}  // namespace neofs::sdk
