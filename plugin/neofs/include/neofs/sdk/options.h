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

// Resolved once at Open. Every queue and dispatcher uses this same plan.
struct ClientSettings {
  ResourceLimits resources{};                // Effective budget after host constraints.
  uint32_t max_lookups_per_rpc = 0;          // Names per owner request.
  uint32_t max_reads_per_rpc = 0;            // Whole files or ranges per owner request.
  uint32_t async_read_depth = 0;             // Running and queued read submissions.
  uint32_t async_read_workers = 0;           // Maximum lazy read queue workers.
  uint32_t ingest_rpc_bytes = 0;             // Default payload limit in bytes before per-call overrides.
  uint32_t ingest_rpc_files = 0;             // Default file count before per-call overrides.
  uint64_t extent_cache_capacity_bytes = 0;  // Effective SDK-wide limit for retained mappings. Zero when disabled.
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
  uint16_t async_read_workers = 0;  // Zero selects automatically. Bound by batch parallelism.
  bool auto_renew_files = true;     // One SDK worker renews active open descriptions, including idle files.
  std::optional<uint32_t> max_calls = std::nullopt;  // Foreground call slots, 1..32 within the work budget.
  bool cache_extents = true;  // Pull-based coherence. Disable for an owner lookup on every positioned read.
  // Zero selects 1/8 of the effective SDK budget. Larger overrides leave at least
  // 56 MiB for IO and runtime state. Ignored if cache_extents is false.
  uint64_t extent_cache_capacity_bytes = 0;
};
}  // namespace neofs::sdk
