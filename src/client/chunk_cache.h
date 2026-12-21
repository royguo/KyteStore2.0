#pragma once

#include <sys/uio.h>

#include <span>
#include <string_view>

#include "common/memory/instance_budget.h"
#include "kytestore/c/blob.h"
#include "kytestore/c/client.h"

struct kytestore_io_pool;
struct kytestore_chunk_cache;
namespace kytestore::client {
struct CacheSource {
  uint64_t cluster;       // Cluster word of the Blob ID.
  uint64_t blob;          // Namespace and sequence word of the Blob ID.
  uint64_t chunk;         // Physical Chunk ID selected by the read planner.
  uint64_t uid;           // Expected on-disk incarnation of this Chunk.
  uint64_t revision;      // Published routing revision that authorized the read.
  std::string_view node;  // Bound node identity, borrowed for this call.
  std::string_view disk;  // Bound disk identity, borrowed for this call.
};
struct CacheRun {
  size_t bytes;   // Contiguous Chunk bytes with the same possible residency.
  bool resident;  // The requested pages exist and still require local checksum verification.
};
struct CacheStats {
  uint64_t used;       // Reserved SSD bytes, including checksum pages.
  uint64_t files;      // Number of indexed block files.
  uint64_t hits;       // Bytes supplied to the planner by fully verified local runs.
  uint64_t evictions;  // Block files removed to reclaim capacity.
  uint64_t errors;     // Local I/O or checksum failures.
};
}  // namespace kytestore::client

// Private SDK-to-Client boundary. The scheduler, aligned buffers and Photon stay inside the Client DSO.
extern "C" {
// The first worker of the supplied Blob pool owns cache state and must support libaio.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_cache_create_on(kytestore_io_pool*,
                                                                        kytestore_blob_cache_options_t,
                                                                        kytestore::memory::InstanceBudget&,
                                                                        kytestore_chunk_cache**);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_cache_create(kytestore_blob_cache_options_t,
                                                                     kytestore::memory::InstanceBudget&,
                                                                     kytestore_chunk_cache**);
KYTESTORE_CLIENT_API void kytestore_chunk_cache_destroy(kytestore_chunk_cache*);
KYTESTORE_CLIENT_API kytestore::client::CacheRun kytestore_chunk_cache_probe(kytestore_chunk_cache*,
                                                                             const kytestore::client::CacheSource&,
                                                                             uint64_t offset, size_t bytes);
KYTESTORE_CLIENT_API bool kytestore_chunk_cache_transfer(kytestore_chunk_cache*, const kytestore::client::CacheSource&,
                                                         uint64_t offset, std::span<const iovec>, size_t buffer_offset,
                                                         size_t bytes, bool fill, uint64_t timeout_us);
KYTESTORE_CLIENT_API kytestore::client::CacheStats kytestore_chunk_cache_stats(kytestore_chunk_cache*);
// Admitted local read and fill windows, including queued and still-running SSD I/O.
KYTESTORE_CLIENT_API uint32_t kytestore_chunk_cache_inflight(const kytestore_chunk_cache*);
}
