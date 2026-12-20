#pragma once
#include "service/chunkserver_runner.h"
#include "service/partition/layout.h"
#include "transport/photon_chunk.h"

namespace kyte::v2::local {
// Lives within the host's listener lifetime. The caller owns RTC 0 and the
// first mounted store, so SPDK process teardown is always last.
class PartitionRuntime {
 public:
  PartitionRuntime(const ChunkServerConfig&, const DiskLayout&, ChunkServerHost::BackendFactory&);
  ~PartitionRuntime();
  Result Start(PhotonChunkServer&, LocalChunkStore&, ChunkRepairer*, ChunkServerMembership&);
  Result RefreshBacking();
  Result Invoke(unsigned owner, const ChunkServerHost::OwnerTask& task);
  Result Update(const ChunkServerConfig&);
  bool Healthy() const;
  void Stop();

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kyte::v2::local
