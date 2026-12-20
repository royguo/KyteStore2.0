#pragma once

#include "service/chunkserver_runner.h"

namespace kytestore::bench::cs {
struct Options {
  std::string directory;            // Caller-owned empty parent of a private run directory.
  std::string operation = "pread";  // Random reads of sealed Chunks or one sequential append pass.
  unsigned cpus = 0;                // CPU budget including one helper, inferred from RTCs when omitted.
  unsigned rtc = 1;                 // Number of independent storage owners on this disk.
  unsigned partitions = 0;          // Stable hash buckets, derived from rtc when omitted.
  unsigned chunks = 4;              // Distinct Chunks prepared per partition.
  unsigned chunk_mib = 16;          // Logical capacity in MiB per Chunk.
  unsigned bytes = 4096;            // Logical bytes in one measured operation.
  unsigned concurrency = 0;         // Total outstanding callers across owners, zero uses the workload default.
  unsigned warmup_ms = 0;           // Untimed random read interval in milliseconds.
  unsigned duration_ms = 0;         // Timed read interval. Zero for fixed-size workloads.
  unsigned iterations = 0;          // Fixed reads per caller, zero selects elapsed time.
  uint64_t seed = 1;                // Reproducible offset and content seed.
  unsigned depth = 0;               // Total device I/O slots shared across owners.
  unsigned memory = 0;              // Process budget in MiB including SPDK and DMA.
  unsigned spdk = 0;                // SPDK memory in MiB shared across the disk.
  unsigned dma = 0;                 // Request DMA budget in MiB divided across RTCs.
  bool interrupts = true;           // Use event-driven SPDK AIO completions.
  uint64_t Capacity() const { return uint64_t(chunk_mib) << 20; }
  uint64_t WorkingSet() const { return partitions * chunks * Capacity(); }
  unsigned Callers(unsigned owner) const { return concurrency / rtc + (owner < concurrency % rtc); }
  unsigned Targets(unsigned owner) const { return (partitions / rtc + (owner < partitions % rtc)) * chunks; }
};

std::string MeasureLocal(const Options&, const kyte::v2::local::ChunkServerHost::Dispatch&);
}  // namespace kytestore::bench::cs
