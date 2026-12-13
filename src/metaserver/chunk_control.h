#pragma once
#include "client/coordinator_client.h"
#include "common/io_deadline.h"
#include "control_disks.h"
#include "kytestore/chunk_sdk.h"
#include "metaserver/store.h"

namespace kyte::meta {
// The physical maintenance adapter only acknowledges effects that a CS proves
// for the exact local instance selected by the metadata decision.
class ChunkControl final : public ChunkControlClient {
 public:
  ChunkControl(coordinator::CoordinatorClient& coordinators, std::string seeds, unsigned depth)
      : coordinators_(coordinators), disks_(coordinators, std::move(seeds), depth) {}
  void ConnectionMetrics(protocol::OpenMetricsCounters& out) const override { disks_.Metrics(out); }
  Status SealBatch(const Call&, const ReplicaSlot&, std::span<const kytestore::protocol::DiskSeal>, uint64_t&) override;
  Status ApplyWork(const Call&, const ReplicaWork&, WorkEvidence&) override;
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t& upper_bound) override;
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override;
  Status RemoveInventoryUnit(const Call&, const DiskSession&, const InventoryUnit&) override;
  Status ListReplicaInventory(const Call&, const DiskSession&, const kytestore::ChunkServerEndpoint&,
                              const InventoryCursor&, uint32_t, ChunkInventoryPage&) override;

 private:
  static bool EndpointUnavailable(const kytestore::client::Result&);
  Status VerifyTail(const Call&, const ReplicaWork&, const VerifyTailWork&, WorkEvidence&);
  Status InspectBinding(const Call&, const ReplicaWork&, const v2::local::IoDeadline&, WorkEvidence&);
  static Status ReplicaDigest(kytestore::ChunkSdk&, uint64_t id, uint64_t uid, uint64_t begin, uint64_t end, Digest&);
  coordinator::CoordinatorClient& coordinators_;
  ControlDisks disks_;
};
}  // namespace kyte::meta
