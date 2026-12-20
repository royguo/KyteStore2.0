#pragma once
#include <functional>
#include <span>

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
  // Offline callers can launch a whole phase on an owner after recovery and
  // before any listener or registration. Store pointers are indexed by partition,
  // null on foreign owners and valid only inside the synchronous callback.
  using OwnerTask = std::function<Result(std::span<LocalChunkStore* const>)>;
  using Dispatch = std::function<Result(unsigned, const OwnerTask&)>;
  using Offline = std::function<Result(const ChunkServerConfig&, const Dispatch&)>;
  static bool StopRequested() noexcept;
  // Owns parsing, preflight, placement, memory, Photon and service lifecycle.
  static int Main(int argc, char** argv, BackendFactory& factory, RepairTopologyClient* topology = nullptr,
                  MembershipClients* membership = nullptr, const Offline& offline = {});

 private:
  static Result Run(const ChunkServerConfig&, BackendFactory&, RepairTopologyClient*, MembershipClients&,
                    dashboard::ProcessDashboard&, const Offline&);
  static Result Serve(const ChunkServerConfig&, ChunkFS&, class PhotonChunkJournal&, MemoryLocalKV&,
                      const std::string& node_id, const std::string& disk_id, uint64_t generation,
                      RepairTopologyClient*, MembershipClients&, dashboard::ProcessDashboard&, class PartitionRuntime*,
                      const DiskMetadataDirectory&, const Offline&);
  static int Report(const Result&);
};
class ChunkFSFactory {
 public:
  static Result Open(const ChunkServerConfig&, DiskMetadataDirectory&, MetadataBudget&, std::unique_ptr<ChunkFS>&);
};
}  // namespace kyte::v2::local
