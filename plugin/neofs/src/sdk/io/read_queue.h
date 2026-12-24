#pragma once
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <variant>

#include "components/batch_queue.h"
#include "neofs/sdk.h"
#include "sdk/rpc/inode_client.h"
#include "sdk/rpc/read_rpc.h"
#include "sdk/runtime/queue_workers.h"

namespace neofs::sdk::internal {
// A directory path must survive submission, but can only be resolved once the worker runs.
// Never share a resolved path across groups: a rename in another SDK may have rebound it.
class ReadQueue {
 public:
  using Resolve = std::function<Status(DirectoryRef, Inode&)>;

  // A suspended peer RPC occupies a group slot without occupying its
  // worker. Give independent owners room to run concurrently, plus a slot
  // for a subsequent batch. Bound speculative dispatch to retain batching.
  static unsigned InFlight(const ClientStats& limits, uint16_t shards) {
    const auto slots = std::min({4u, unsigned{shards} + 1, limits.parallelism});
    return std::min(
        {std::max(slots, limits.settings.async_read_workers), limits.max_calls, limits.settings.async_read_depth});
  }
  ReadQueue(kytestore::BlobSdkRuntime runtime, const InodeClient& ops, const ClientStats& limits, uint16_t shards,
            Resolve resolve);
  size_t WorkersStarted() { return queue_.WorkersStarted(); }
  void Statistics(ClientStats& out) const;
  std::future<ReadResult> Point(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length,
                                bool whole);
  ReadResult WaitPoint(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length, bool whole);
  ReadResult WaitHandle(OpenToken handle, uint64_t offset, uint32_t length);
  std::future<ReadResult> Handle(OpenToken handle, uint64_t offset, uint32_t length);
  void Handle(OpenToken handle, uint64_t offset, uint32_t length, Client::ReadCallback done);
  std::future<ReadBatchResult> Files(DirectoryRef parent, const std::vector<std::string>& names, ReadOrder order);
  std::future<ReadBatchResult> Ranges(DirectoryRef parent, const std::vector<RangeInput>& ranges);

  template <typename Result = ReadResult>
  static std::future<Result> Failure(kytestore_status_t code) {
    std::promise<Result> done;
    auto future = done.get_future();
    done.set_value(Result{Status{code, {}}, {}});
    return future;
  }

 private:
  enum class Kind { File, Range, Handle, Files, Ranges };
  // Synchronous readers are already waiting. Publish to their stack without a
  // separately allocated future, and release the mutex before they can return.
  struct Waiter {
    std::mutex mutex;  // Covers completion and destruction of the wait state.
    std::variant<std::condition_variable, kytestore::BlobSdkCondition> wake;  // Native callers need no heap event.
    std::optional<ReadResult> row;  // Empty until Publish, including on admission failure.
  };
  struct Job {
    explicit Job(Kind type) : kind(type) {}
    Kind kind;                                          // Combine only points of the same kind and owner.
    bool single_only = false;                           // A handle retry for an owner without batch support.
    std::variant<std::string, DirectoryHandle> parent;  // Owned absolute directory or stable directory identity.
    RangeInput point;                                   // One named read or the extent of an open handle.
    OpenToken handle;                                   // Opaque lease, copied for Handle only.
    std::vector<std::string> names;                     // Complete-file window, in caller order.
    std::vector<RangeInput> ranges;                     // Explicit extent window, in caller order.
    ReadOrder order = ReadOrder::kInput;                // Whole-file window packing.
    uint64_t weight = 0;                                // Input reservation including the request, path and promise.
    std::variant<Waiter*, std::promise<ReadResult>, std::promise<ReadBatchResult>, Client::ReadCallback>
        completion;                 // A blocking caller, owned promise or completion callback.
    std::optional<uint32_t> key;    // Single known shard, or the shared key for unresolved and multi-shard reads.
    std::unique_ptr<ReadRpc> rpc;   // Only the first job owns a suspended group.
    Status status;                  // Final status staged until admission has been released.
    std::string data;               // Staged point result.
    std::vector<BatchResult> rows;  // Staged batch result.
    void Publish();
    bool Batch() const { return kind == Kind::Files || kind == Kind::Ranges; }
    void Finish(Status status, std::string data = {}, std::vector<BatchResult> rows = {});
  };
  using Queue = components::BatchQueue<Job, QueueWorkers>;
  ReadResult Wait(Job&& job, DirectoryRef parent, uint64_t bytes);
  void Enqueue(Job&& job, DirectoryRef parent, uint64_t bytes);
  template <typename Result>
  std::future<Result> Submit(Job&& job, DirectoryRef parent, uint64_t bytes);
  uint32_t SchedulingKey(const Job& job, DirectoryRef parent) const;
  size_t Select(Queue::Iterator it, Queue::Iterator end) const;
  void Run(Queue::Group& jobs);
  void Execute(Queue::Group& jobs);
  void Complete(Queue::Group& jobs);
  void Launch(Queue::Group& jobs, Request request, uint16_t shard, uint64_t bytes);
  void LaunchHandles(Queue::Group& jobs);
  bool LaunchBatch(Queue::Group& jobs, Inode parent);
  static void Distribute(Queue::Group&, Status, std::vector<BatchResult>);
  kytestore::BlobSdkRuntime runtime_;  // Select the wait primitive before publishing the job.
  const InodeClient& ops_;             // Outlives the queue and all worker RPCs.
  Resolve resolve_;                    // Checks handle identity and resolves a path once per compatible group.
  const uint16_t shards_;              // Formatted shard count, also the key for requests covering multiple shards.
  const uint16_t small_batch_;         // Fair share for short asynchronous handle reads.
  const uint32_t limit_;               // Maximum point reads to gather for one RPC.
  std::atomic<uint64_t> grouped_{0};   // Point submissions sharing a group.
  std::atomic<uint64_t> groups_{0};    // Multi-submission groups dispatched.
  std::atomic<uint64_t> rejected_{0};  // Admission failures before any path lookup.
  Queue queue_;                        // Destroy first, while all other state is still valid.
};
}  // namespace neofs::sdk::internal
