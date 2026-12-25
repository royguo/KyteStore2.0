#pragma once

#include <fuse_lowlevel.h>

#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <vector>

#include "dispatch_profile.h"
#include "kytestore/cpp/runtime.h"
#include "neofs/sdk/directory.h"
#include "neofs/sdk/statistics.h"

namespace neofs::mount {
// Only an unsent GETATTR for a known directory can share an observation.
// name borrows the request buffer and is compared only on the dispatcher.
struct DirectoryBinding {
  sdk::DirectoryHandle parent;
  fuse_ino_t parent_id;
  std::string_view name;
  bool operator==(const DirectoryBinding&) const = default;
};

// A request remains live until its single terminal reply. The dispatcher
// copies borrowed libfuse inputs and owns all mount tables. Runtime workers
// may only touch the SDK and their own request, never those tables.
class MetadataRequest {
 public:
  explicit MetadataRequest(fuse_req_t req, fuse_ino_t inode = 0) : req(req), inode(inode) {}
  virtual ~MetadataRequest() = default;
  virtual DispatchProfile::Op Operation() const { return inode ? DispatchProfile::kGetattr : DispatchProfile::kLookup; }
  virtual int Execute() = 0;                             // SDK coroutine.
  virtual void Reply(fuse_req_t target, int error) = 0;  // Mount dispatcher, including startup failures.
  // Only opt in if reply effects are confined to a known inode and handle.
  virtual bool IndependentReply() const { return false; }
  virtual std::optional<DirectoryBinding> Directory() const { return {}; }
  const fuse_req_t req;    // Retained by libfuse until reply.
  const fuse_ino_t inode;  // Ordering key for an open or attribute query. Zero for unbound names.

 private:
  friend class MetadataWindow;
  std::vector<fuse_req_t> followers_;             // Separate kernel replies for one directory observation.
  int result_ = 0;                                // Positive errno on failure.
  std::unique_ptr<DispatchProfile::Job> timing_;  // Only on profiled mounts, published with ready_.
  bool ready_ = false;                            // Published under mutex_ after the last SDK access.
};

// Run independent RPCs concurrently. Retire in order for the same inode
// (including hard links) and across unbound LOOKUPs. An old GETATTR must
// never publish an obsolete EOF after a reopen.
class MetadataWindow {
 public:
  // One copied request, including the name and an optional unopened fd.
  // Deferred entries have no RPC, coroutine, payload or directory followers.
  static constexpr size_t kDeferredBytes = 2048;
  MetadataWindow(kytestore::BlobSdkRuntime runtime, const sdk::ClientStats& stats, bool profile = false,
                 uint32_t trace_requests = 0);
  DispatchProfile* Profile() const { return profile_.get(); }
  ~MetadataWindow();
  void Submit(std::unique_ptr<MetadataRequest> request);
  bool Staged() const { return staged_ != nullptr; }
  void Flush();
  // An unrelated request may reply directly, e.g. a read-only FLUSH.
  // Even an endless stream of these must not postpone a staged query.
  void EndDispatch(uint64_t before) {
    if (submitted_ == before) Flush();
  }
  uint64_t Wakeups() const { return wakeups_; }  // Sample after Drain on the dispatcher.
  uint64_t Bypassed() const { return bypassed_; }
  uint64_t Merged() const { return merged_; }
  int Fd() const { return wake_; }
  // The pending suffix and completed replies waiting for their turn share
  // one storage allowance. Never charge an SDK slot twice for either.
  bool Full() const { return retained_ == limit_ + deferred_limit_; }
  size_t RetainedPeak() const { return retained_peak_; }
  bool Pending() const { return !queue_.empty(); }
  void Collect(DispatchProfile::Phase reason = DispatchProfile::kNotification);
  void Wait(fuse_ino_t inode);
  void Drain();
  size_t Limit() const { return limit_; }
  size_t DeferredLimit() const { return deferred_limit_; }
  size_t DeferredPeak() const { return deferred_peak_; }
  uint64_t Deferred() const { return deferred_total_; }
  size_t Peak() const { return peak_; }
  uint64_t Submitted() const { return submitted_; }
  uint64_t Rejected() const { return rejected_; }

 private:
  void Refill();
  size_t NextReply() const;
  void Post(MetadataRequest* job);
  void Complete(MetadataRequest* request, kytestore_status_t status) noexcept;
  kytestore::BlobSdkRuntime runtime_;         // Borrow the client's existing pool.
  const size_t limit_;                        // Bounded by SDK call admission and async queue depth.
  const size_t deferred_limit_;               // Max unposted requests from the mount's share of SDK work memory.
  std::unique_ptr<DispatchProfile> profile_;  // Optional totals, reported after all asynchronous replies.
  const int wake_;                            // Polled together with /dev/fuse, single consumer.
  std::mutex mutex_;                          // Only completion publication. Never held during RPC or FUSE replies.
  std::deque<std::unique_ptr<MetadataRequest>> queue_;  // Sole owner, touched only by the dispatcher.
  // One receive order for Wait, Drain and publication. The last deferred_
  // jobs have no Worker yet. Advancing this boundary needs no allocation.
  size_t deferred_ = 0;                // Unposted suffix length.
  size_t deferred_peak_ = 0;           // Max unposted suffix observed on this mount.
  uint64_t deferred_total_ = 0;        // Requests that had to wait for an execution slot.
  bool notified_ = false;              // One outstanding eventfd write covers all completions until Collect.
  uint64_t wakeups_ = 0;               // Successful writes, protected by mutex_ while jobs are outstanding.
  MetadataRequest* staged_ = nullptr;  // Unsent tail only. Sealed before a blocking wait or any other operation.
  size_t retained_ = 0;                // All accepted kernel requests, including followers and delayed replies.
  size_t retained_peak_ = 0;           // Max kernel requests between acceptance and reply.
  size_t active_ = 0;                  // Slots reserved for the SDK, released independently of ordered publication.
  size_t completed_ = 0;               // Slot credits published by workers under mutex_ since the last collection.
  uint64_t bypassed_ = 0;              // Independent replies that avoided a blocked head.
  uint64_t merged_ = 0;                // Directory observations avoided on this mount.
  size_t peak_ = 0;                    // Maximum charged active slots. Excludes deferred requests.
  uint64_t submitted_ = 0;             // Metadata submissions on this mount.
  uint64_t rejected_ = 0;              // Runtime refused admission before starting.
};
}  // namespace neofs::mount
