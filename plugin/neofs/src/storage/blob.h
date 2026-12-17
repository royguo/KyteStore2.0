#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>

#include "kytestore/cpp/sdk.h"
#include "storage/segment.h"

namespace neofs {
class BlobBackend final : public LeasedBackend {
 public:
  BlobBackend(const kytestore::Sdk& sdk, const Config& config);
  ~BlobBackend() override;
  Status Acquire(uint64_t owner) override;
  bool Live() const override;
  uint64_t PhysicalBytes(uint64_t length) const override;
  SweepStats Sweeps() const override { return sweeps_; }
  Status Previous(std::unique_ptr<Segment>& out) override;
  Status Open(SegmentId id, std::unique_ptr<Segment>& out) override;
  Status Create(std::unique_ptr<Segment>& out) override { return Allocate(false, out); }
  Status CreateData(std::unique_ptr<Segment>& out) override { return Allocate(true, out); }

 private:
  Status PublishHead(Segment& segment, const std::set<SegmentId>& retained) override;
  Status Allocate(bool data, std::unique_ptr<Segment>& out);
  void Heartbeat();
  void Sweep(const std::set<SegmentId>& retained);
  const kytestore::Sdk& sdk_;         // Outlives all segment handles and heartbeats.
  SweepStats sweeps_;                 // Accessed only on the owner FIFO after a head switch.
  Config config_;                     // Namespace, partition, segment geometry and lease duration.
  std::string resource_;              // MS lease resource scoped by business namespace.
  std::string prefix_;                // Reserved segment names for this shard.
  kytestore_lease_state_t grant_{};   // Immutable after acquire. Each renewal uses the same identity.
  kytestore::BlobId head_{};          // Last confirmed published segment.
  uint64_t serial_ = 0;               // Segment creation sequence local to this fence.
  std::atomic<int64_t> deadline_{0};  // Local conservative expiry in steady-clock milliseconds.
  std::mutex mutex_;                  // Protects shutdown of the renewal thread.
  std::condition_variable wake_;      // Allows immediate shutdown rather than waiting for a renewal.
  bool stop_ = false;                 // Set after the last caller has drained.
  std::thread renewer_;               // Sole renewal issuer for this grant.
};
}  // namespace neofs
