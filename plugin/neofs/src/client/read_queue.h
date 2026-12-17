#pragma once

#include <atomic>
#include <functional>
#include <future>
#include <optional>
#include <variant>

#include "client/inode_client.h"
#include "components/batch_queue.h"
#include "neofs/sdk.h"

namespace neofs::client {
// A directory path must survive submission, but can only be resolved once the worker runs.
// Never share a resolved path across groups: a rename in another SDK may have rebound it.
class ReadQueue {
 public:
  using Resolve = std::function<Status(DirectoryRef, Inode&)>;
  ReadQueue(const InodeClient& ops, const Options& options, const ClientStats& limits, uint16_t shards,
            Resolve resolve);
  void Statistics(ClientStats& out) const;
  std::future<ReadResult> Point(DirectoryRef parent, std::string_view name, uint64_t offset, uint32_t length,
                                bool whole);
  std::future<ReadResult> Handle(FileHandle handle, uint64_t offset, uint32_t length);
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
  struct Job {
    explicit Job(Kind type) : kind(type) {}
    Kind kind;  // The exact read contract. Only File and Range can combine with their own kind.
    std::variant<std::string, DirectoryHandle> parent;  // Owned absolute directory or stable directory identity.
    RangeInput point;                                   // One named read or the extent of an open handle.
    FileHandle handle;                                  // Opaque lease, copied for Handle only.
    std::vector<std::string> names;                     // Complete-file window, in caller order.
    std::vector<RangeInput> ranges;                     // Explicit extent window, in caller order.
    ReadOrder order = ReadOrder::kInput;                // Whole-file window packing.
    uint64_t weight = 0;                                // Input reservation including the request, path and promise.
    std::variant<std::monostate, std::promise<ReadResult>, std::promise<ReadBatchResult>>
        completion;                 // One future per submission.
    std::optional<uint32_t> key;    // Single known shard, or the shared key for unresolved and multi-shard reads.
    Status status;                  // Final status staged until admission has been released.
    std::string data;               // Staged point result.
    std::vector<BatchResult> rows;  // Staged batch result.
    void Publish();
    bool Batch() const { return kind == Kind::Files || kind == Kind::Ranges; }
    void Finish(Status status, std::string data = {}, std::vector<BatchResult> rows = {});
  };
  using Queue = components::BatchQueue<Job>;
  template <typename Result>
  std::future<Result> Submit(Job&& job, DirectoryRef parent, uint64_t bytes);
  uint32_t SchedulingKey(const Job& job, DirectoryRef parent) const;
  size_t Select(Queue::Iterator it, Queue::Iterator end) const;
  void Run(Queue::Group& jobs);
  void Execute(Queue::Group& jobs);
  const InodeClient& ops_;             // Outlives the queue and all worker RPCs.
  Resolve resolve_;                    // Checks handle identity and resolves a path once per compatible group.
  const uint16_t shards_;              // Formatted shard count, also the key for requests covering multiple shards.
  uint32_t limit_;                     // Maximum named submissions to gather before owner routing.
  std::atomic<uint64_t> grouped_{0};   // Point submissions sharing a group.
  std::atomic<uint64_t> groups_{0};    // Multi-submission groups dispatched.
  std::atomic<uint64_t> rejected_{0};  // Admission failures before any path lookup.
  Queue queue_;                        // Destroy first, while all other state is still valid.
};
}  // namespace neofs::client
