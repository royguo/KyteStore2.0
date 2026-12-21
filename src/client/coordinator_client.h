#pragma once
#include <atomic>

#include "client/control_endpoint_pool.h"
#include "coordinator/membership.h"
#include "protocol/native_control.h"

namespace kyte::coordinator {
namespace resources {
struct Request;
struct Reply;
}  // namespace resources
namespace topology {
struct Request;
struct Reply;
}  // namespace topology
struct CoordinatorCall;
using CoordinatorTransport = Result (*)(const ChunkServerEndpoint&, CoordinatorCall&);
Result NativeCoordinatorTransport(const ChunkServerEndpoint&, CoordinatorCall&);
// Available from kyte_coordinator_client_photon on a Photon owner thread.
Result PhotonCoordinatorTransport(const ChunkServerEndpoint&, CoordinatorCall&);

// A call has a bounded deadline. The owner schedules subsequent heartbeats even if every Coordinator is offline.
class CoordinatorClient final : public CoordinatorService {
 public:
  explicit CoordinatorClient(std::vector<ChunkServerEndpoint> endpoints,
                             CoordinatorTransport transport = NativeCoordinatorTransport,
                             control::RetryOptions options = {}, protocol::ControlExchange topology = nullptr);
  Result Discover(ServiceDirectory&, uint64_t timeout_us = UINT64_MAX) const override;
  Result Discover(ServiceDirectory&, control::RetryBudget&) const override;
  Result PluginTopology(topology::Request&, topology::Reply&, uint64_t timeout_us) const;
  Result ResourceTopology(resources::Request&, resources::Reply&, uint64_t timeout_us) const;
  Result PublishMeta(const ControlServiceReport&) override;
  CoordinatorHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint&, uint64_t timeout_us = UINT64_MAX,
                 uint64_t* session = nullptr) const override;
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t timeout_us = UINT64_MAX) const override;
  CoordinatorHeartbeatReply ManageDisk(const DiskPolicyRequest&, uint64_t timeout_us = LeasePolicy::kRpcTimeoutUs);
  uint64_t cluster_id() const noexcept override { return cluster_id_.load(); }
  control::RetryStats Stats() const { return peers_.Stats(); }

 private:
  struct Exchange;
  void Run(Exchange&, control::RetryBudget&) const;
  mutable control::ControlEndpointPool peers_;
  const CoordinatorTransport transport_;
  const protocol::ControlExchange topology_;  // Optional transport for multi-frame topology exchanges.
  const Result configuration_;
  mutable std::atomic<uint64_t> cluster_id_{0};
};
}  // namespace kyte::coordinator
