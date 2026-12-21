#pragma once
#include <array>

#include "blob_executor.h"
#include "blob_recovery_read_planner.h"
#include "blob_runtime.h"
#include "sdk/runtime/blob_condition.h"

namespace kytestore::blob {
// All data reachable by a late donor reply belongs to this batch or its runtime.
class BlobReadBatch : public std::enable_shared_from_this<BlobReadBatch> {
 public:
  struct Input : BlobRecoveryReadPlanner::Source {
    ChunkServerTarget target;              // Expected stable disk identity.
    ChunkServerEndpoint endpoint;          // Source network address.
    uint64_t chunk;                        // Physical Chunk ID.
    uint64_t uid;                          // Expected source incarnation.
    memory::InstanceBudget::Lease charge;  // Memory reserved for this source attempt.
  };
  struct Reply {
    size_t index = 0;      // Index of the corresponding source task.
    Status status;         // Final status of that source read.
    std::string bytes;     // Returned source payload.
    bool cooling = false;  // Source was under cooldown.
  };
  BlobReadBatch(std::shared_ptr<BlobRuntime> runtime, BlobId blob, const kyte::meta::ReadSlice& slice, EcLayout ec,
                bool tail, bool probe, memory::InstanceBudget::Lease charge, std::shared_ptr<BlobRpcSlots> slots)
      : runtime_(std::move(runtime)),
        slots_(std::move(slots)),
        charge_(std::move(charge)),
        blob_(blob),
        group_(slice.group_id),
        ec_(ec),
        tail_(tail ? slice.tail : std::nullopt),
        deadline_(BlobDeadline::Current()),
        probe_(probe) {}
  void Add(const kyte::meta::ReadSlice&, BlobRecoveryReadPlanner::Source);
  const Input& Source(size_t i) const { return inputs_[i]; }
  // The coordinator supplies a nonempty subset of still-unsubmitted physical slots from this batch.
  unsigned SubmitPreferred(uint64_t choices);
  bool Next(Reply&, uint64_t max_wait_us);
  void Finish();

 private:
  void Submit(size_t i);
  void Run(size_t i);
  void Complete(Reply);
  Status Fetch(const Input&, std::string&, bool& cooling);
  std::shared_ptr<BlobRuntime> runtime_;
  std::shared_ptr<BlobRpcSlots> slots_;
  memory::InstanceBudget::Lease charge_;
  BlobId blob_;
  uint64_t group_;
  EcLayout ec_;
  std::optional<kyte::meta::ReadTail> tail_;
  BlobDeadline::Deadline deadline_;
  bool probe_;
  std::vector<Input> inputs_;
  size_t preferred_ = 0;  // Coordinator-only cursor past the submitted prefix in connection-affinity order.
  std::mutex mutex_;
  BlobCondition ready_;
  std::array<Reply, kyte::meta::ReadMapInfo::kMaxSlots> replies_;
  size_t written_ = 0, read_ = 0;
  bool finished_ = false;
};
}  // namespace kytestore::blob
