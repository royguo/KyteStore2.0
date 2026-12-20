#pragma once
#include <photon/net/socket.h>

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "chunkserver/chunk_types.h"
#include "chunkserver/local_chunk.h"
#include "chunkserver/rtc_events.h"
#include "client/chunkserver_client.h"
#include "protocol/chunk_rpc.h"
#include "service/admission.h"
#include "service/chunkserver_options.h"
#include "service/metrics_types.h"
namespace kyte::v2::local {
// Bounded, versioned Chunk RPC over Photon data streams.
class PhotonChunkServer {
 public:
  explicit PhotonChunkServer(LocalChunkStore& store, PhotonChunkServerOptions options = {});
  ~PhotonChunkServer();
  struct PendingBind {
    std::unique_ptr<photon::net::ISocketStream> socket;
    kytestore::wire::Header request;
  };
  struct Routing {
    kytestore::wire::RtcRoute route;
    struct Partition {
      LocalChunkStore* store = nullptr;
      class ChunkRepairer* repairer = nullptr;
    };
    std::vector<Partition> local;  // No foreign pointers for unowned partitions.
    std::function<void(unsigned, PendingBind)> bind;
    std::function<Result(const kytestore::protocol::InventoryCursor&, uint32_t,
                         kytestore::protocol::ChunkInventoryPage&)>
        inventory;
    std::function<void(RpcMetricsSnapshot&)> aggregate;
    std::function<void(kyte::AdmissionSnapshot*, RpcAdmissionStats*)> account;
  };
  Result Configure(Routing);
  void AcceptBound(PendingBind);
  void SetRepairer(class ChunkRepairer* repairer);
  void SetMembership(class ChunkServerMembership* membership);
  Result Start(uint16_t port = 0);
  Result StartListener(uint16_t port = 0);  // Host registers InspectRequests with its scheduler.
  Result InspectRequests();
  // Stop listening and disconnect clients before waiting for storage completions.
  void CloseConnections();
  void Stop();
  uint16_t port() const;       // Bound TCP data port, zero if disabled.
  uint16_t rdma_port() const;  // Bound RDMA data port, zero if disabled.
  // Owner-only, synchronous configuration transactions. In-flight work is never cancelled.
  const PhotonChunkServerOptions& Options() const;
  void UpdateRpcTuning(const PhotonChunkServerOptions&);
  kyte::AdmissionConfig GetAdmissionConfig() const;
  Result UpdateAdmissionConfig(const kyte::AdmissionConfig& config);
  kyte::AdmissionSnapshot GetAdmissionSnapshot() const;
  RpcAdmissionStats GetRpcAdmissionStats() const;
  RpcConnectionStats GetConnectionStats() const;
  // Queue-only consumers can skip filesystem capacity sampling on the RTC owner.
  RpcMetricsSnapshot GetMetricsSnapshot(bool include_disk_allocation = true) const;
  const std::vector<RtcEvent>& CaptureRtcEvents();

 private:
  Result StartImpl(uint16_t port, bool embedded_watchdog);
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
// Source compatibility for existing demos/tests; new internal code uses the
// independent ChunkServerClient header, and user applications use kytestore::Sdk.
using PhotonChunkClient = kytestore::client::ChunkServerClient;
}  // namespace kyte::v2::local
