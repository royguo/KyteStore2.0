#pragma once

#include <atomic>
#include <future>
#include <memory>
#include <span>

#include "components/batch_queue.h"
#include "neofs/sdk.h"
#include "protocol.h"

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
    if (--pending_ == 0) pending_.notify_all();
  }
  Status Wait() {
    while (auto n = pending_.load()) pending_.wait(n);
    const auto code = failure_.exchange(KYTESTORE_OK);
    return code == KYTESTORE_OK ? Status{} : Error(code);
  }

 private:
  std::atomic<uint32_t> pending_{0};                       // Accepted submissions without a final append result.
  std::atomic<kytestore_status_t> failure_{KYTESTORE_OK};  // First failure since the last barrier.
};

class WriteQueue {
 public:
  using Send = std::function<Status(OpenToken, std::span<const WriteRange>)>;
  WriteQueue(const ClientStats&, Send);
  void Statistics(ClientStats&) const;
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
    void Publish();
  };
  using Queue = components::BatchQueue<Job>;
  static size_t Select(Queue::Iterator, Queue::Iterator);
  void Run(Queue::Group&);
  Send send_;  // Borrows the inode client, which outlives the draining queue.
  std::atomic<uint64_t> accepted_{0}, groups_{0}, rejected_{0};  // Admission and dispatch totals.
  Queue queue_;                                                  // Destroy and join before releasing send_.
};
}  // namespace neofs::sdk::internal
