#pragma once

#include <map>

#include "format/aligned_batch.h"

namespace neofs::bench {
// Delays apply only to measured Meta Blob calls. Keep Data Blob preparation,
// initial file population and recovery independent of the delay under test.
struct Delays {
  uint32_t append_us = 0;  // Additional time per Meta Blob append, in microseconds.
  uint32_t sync_us = 0;    // Additional time per Meta Blob synchronization, in microseconds.
};

// Persist actual journal bytes across Service instances. Only the 4 KiB user
// payload is implicit. Its reverse header and physical stride remain real.
class MemoryStorage final : public LeasedBackend {
 public:
  explicit MemoryStorage(uint16_t shard) : shard_(shard) {}
  Status Acquire(uint64_t) override { return {}; }
  bool Live() const override { return true; }
  Status Previous(std::unique_ptr<Segment>& out) override;
  Status Open(SegmentId id, std::unique_ptr<Segment>& out) override;
  Status Create(std::unique_ptr<Segment>& out) override;
  Status CreateData(std::unique_ptr<Segment>& out) override;
  Status PublishHead(Segment&, const std::set<SegmentId>&) override;
  enum class Fault { None, Append, LostSync };
  void FailOnce(Fault fault) { fault_ = fault; }
  void Timing(Delays delay) { delay_ = delay; }

 private:
  struct Object;
  class Handle;
  Status New(bool data, std::unique_ptr<Segment>& out);
  uint16_t shard_;             // Included in the synthetic object identity.
  uint64_t next_ = 0;          // Last issued object sequence, never reused after a restart.
  SegmentId head_;             // Only a published checkpoint selects a new head.
  Fault fault_ = Fault::None;  // Consumed by one journal operation in the validation phase.
  Delays delay_;               // Changed between measured windows with no outstanding handles in use.
  std::map<SegmentId, std::shared_ptr<Object>> objects_;  // Includes uncommitted checkpoint candidates.
};
}  // namespace neofs::bench
