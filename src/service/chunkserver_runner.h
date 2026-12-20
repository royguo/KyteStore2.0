#pragma once
#include "chunkserver/local_chunk.h"
#include "service/chunkserver_config.h"

namespace kyte::v2::local {
class DiskMetadataDirectory;
class RepairTopologyClient;
struct MembershipClients;
class ChunkServerHost {
 public:
  using BackendFactory = Result(const ChunkServerConfig&, DiskMetadataDirectory&, MetadataBudget&,
                                std::unique_ptr<ChunkFS>&);
  // Owns parsing, preflight, placement, memory, Photon and service lifecycle.
  static int Main(int argc, char** argv, BackendFactory& factory, RepairTopologyClient* topology = nullptr,
                  MembershipClients* membership = nullptr);

 private:
  static Result Run(const ChunkServerConfig&, BackendFactory&, RepairTopologyClient*, MembershipClients&,
                    dashboard::ProcessDashboard&);
  static Result Serve(const ChunkServerConfig&, ChunkFS&, class PhotonChunkJournal&, MemoryLocalKV&,
                      const std::string& node_id, const std::string& disk_id, uint64_t generation,
                      RepairTopologyClient*, MembershipClients&, dashboard::ProcessDashboard&, class PartitionRuntime*,
                      const DiskMetadataDirectory&);
  static int Report(const Result&);
};
class ChunkFSFactory {
 public:
  static Result Open(const ChunkServerConfig&, DiskMetadataDirectory&, MetadataBudget&, std::unique_ptr<ChunkFS>&);
};
}  // namespace kyte::v2::local
