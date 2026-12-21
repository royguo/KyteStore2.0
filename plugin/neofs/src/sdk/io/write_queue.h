#pragma once

#include <atomic>
#include <future>
#include <memory>
#include <span>

#include "components/batch_queue.h"
#include "neofs/sdk.h"
#include "protocol.h"
#include "sdk/runtime/queue_workers.h"

namespace neofs::sdk::internal {
// Shared by duplicate handles. The descriptor mutex orders admission
// against a barrier. Completion never takes that mutex, so a waiting
// CloseFile cannot deadlock a worker or lose a dropped future's error.
class PendingWrites {
 public:
  void Begin() { ++pending_; }
  void Finish(kytestore_status_t code) {
    kytestore_status_t expected = KYTESTORE_OK;
    if (code != KYTESTORE_OK) failure_.compare_exchange_strong(expected, code);
    if (--pending_ == 0) {
      std::lock_guard lock(mutex_);
      if (drained_) drained_->notify_all();
    }
  }
  Status Wait() {
    if (pending_.load()) {
      std::unique_lock lock(mutex_);
      if (!drained_) drained_.emplace();
      drained_->wait(lock, [this] { return !pending_.load(); });
    }
    const auto code = failure_.exchange(KYTESTORE_OK);
    return code == KYTESTORE_OK ? Status{} : Error(code);
  }

 private:
  std::mutex mutex_;                                       // Serializes registering a waiter with the last completion.
  std::optional<kytestore::BlobSdkCondition> drained_;     // Allocated only for a barrier that encounters pending IO.
  std::atomic<uint32_t> pending_{0};                       // Accepted submissions without a final append result.
  std::atomic<kytestore_status_t> failure_{KYTESTORE_OK};  // First failure since the last barrier.
};

class WriteQueue {
 public:
  using Send = std::function<Status(OpenToken, std::span<const WriteRange>)>;
  // A refusal (nullopt) is allowed only before any byte could have been appended.
  using Burst = std::function<std::optional<Status>(std::span<const Request>)>;
  WriteQueue(kytestore::BlobSdkRuntime, const ClientStats&, Send, Burst = {});
  size_t WorkersStarted() { return queue_.WorkersStarted(); }
  void Statistics(ClientStats& out) const;
  std::future<Status> Submit(OpenToken, uint64_t, std::string_view, std::shared_ptr<PendingWrites>,
                             std::shared_ptr<void>);
  static std::future<Status> Failure(Status);

 private:
  struct Job {
    std::optional<uint32_t> key;             // Inode shard, including shard zero.
    uint64_t weight;                         // Owned input bytes plus queue and completion overhead.
    OpenToken handle;                        // Immutable identity at admission.
    uint64_t offset;                         // Absolute file byte offset.
    std::string data;                        // Detached from caller memory until the CS append finishes.
    std::shared_ptr<PendingWrites> pending;  // Aliases the open description.
    std::shared_ptr<void> renewal;           // Pin the Writer Token even if the caller drops its last handle.
    std::promise<Status> completion;         // One future per caller, even in a group.
    Status result;                           // Staged while the queue still charges this job.
    void Finish(Status status) { result = std::move(status); }
    void Publish();
  };
  using Queue = components::BatchQueue<Job, QueueWorkers>;
  size_t Select(Queue::Iterator, Queue::Iterator) const;
  void Run(Queue::Group&);
  Burst burst_;  // Optional fast path for ready writes to one active shard stream.
  Send send_;    // Borrows the inode client, which outlives the draining queue.
  std::atomic<uint64_t> accepted_{0}, groups_{0}, rejected_{0};  // Admission and dispatch totals.
  Queue queue_;                                                  // Destroy and join before releasing send_.
};
}  // namespace neofs::sdk::internal
