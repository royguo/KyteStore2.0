#pragma once
#include "chunkserver/metadata_budget.h"
#include "service/chunkserver_config.h"
#include "service/partition/resources.h"
#include "service/store_identity.h"

namespace kyte::v2::local {
// Persistent hash domain, independent of the number of mount-time RTCs.
// All images are thin files on the same filesystem, sharing one disk budget.
struct DiskLayout {
  mutable MetadataBudget::Shared metadata;
  static constexpr const char* kFile = "partitions.v1";
  static std::string Image(const std::string& base, unsigned p) {
    return p ? base + ".part-" + std::to_string(p) : base;
  }
  static unsigned Derive(uint64_t bytes, unsigned gib) {
    // Count complete sizing units only. A small disk still has one store, and all
    // partitions share the disk budget including any remaining space.
    const uint64_t target = uint64_t(std::max(gib, ChunkServerConfig::kMinPartitionGiB)) << 30;
    return std::clamp<uint64_t>(bytes / target, 1, DiskResources::kMaxAutoPartitions);
  }
  // Clamp derived controls once, after discovering both the allowed CPUs and the disk layout.
  static Result Inspect(ChunkServerConfig&, unsigned available_workers = kytestore::wire::RtcRoute::kMaxWorkers);
  Result Mount(const ChunkServerConfig&, DiskMetadataDirectory&);
  Result Open(unsigned number, ChunkServerConfig&, DiskMetadataDirectory&) const;
  static PhotonChunkServerOptions Rpc(const PhotonChunkServerOptions&, unsigned index);

 private:
  std::vector<std::string> ids;
  std::string owner;
};
}  // namespace kyte::v2::local
