#pragma once

#include "kytestore/cpp/sdk.h"
#include "storage/segment.h"
#include "storage/shard_leases.h"

namespace neofs {
class BlobBackend final : public LeasedBackend {
 public:
  BlobBackend(const kytestore::Sdk& sdk, ShardLeases& leases, const Config& config);
  ~BlobBackend() override;
  Status Acquire(uint64_t owner) override;
  bool Live() const override;
  // Invalidate the exact watched grant. A late renewal cannot rearm it.
  void Invalidate() {
    if (token_) token_->expires = 0;
  }
  uint64_t Fence() const { return grant_.fence; }
  uint64_t PhysicalBytes(uint64_t length) const override;
  SweepStats Sweeps() const override { return sweeps_; }
  Status Previous(std::unique_ptr<Segment>& out) override;
  Status Open(SegmentId id, std::unique_ptr<Segment>& out) override;
  bool SupportsDiscard() const override { return true; }
  Status DiscardData(SegmentId id, const std::vector<kytestore::BlobRange>& ranges) override;
  Status RecoverData(SegmentId id, std::unique_ptr<Segment>& out) override;
  Status Create(std::unique_ptr<Segment>& out) override;
  Status CreateData(std::unique_ptr<Segment>& out) override { return Allocate(true, out); }

 private:
  Status PublishHead(Segment& segment, const std::set<SegmentId>& retained) override;
  Status CommitHead(Segment& segment, const std::set<SegmentId>& retained);
  Status Allocate(bool data, std::unique_ptr<Segment>& out);
  void Sweep(const std::set<SegmentId>& retained);
  const kytestore::Sdk& sdk_;        // Outlives all segment handles and heartbeats.
  SweepStats sweeps_;                // Accessed only on the owner FIFO after a head switch.
  Config config_;                    // Namespace, partition, segment geometry and lease duration.
  std::string resource_;             // MS lease resource scoped by business namespace.
  std::string prefix_;               // Reserved segment names for this shard.
  kytestore_lease_state_t grant_{};  // Immutable after acquire. Each renewal uses the same identity.
  kytestore::BlobId head_{};         // Last confirmed published segment.
  uint64_t serial_ = 0;              // Segment creation sequence local to this fence.
  ShardLeases& leases_;              // One batch heartbeat shared by all shards of this NM.
  ShardLeases::Token token_;         // Unique to this MS grant, invalidated before release.
};
}  // namespace neofs
