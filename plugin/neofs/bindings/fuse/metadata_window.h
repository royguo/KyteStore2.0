#pragma once

#include <fuse_lowlevel.h>

#include <deque>
#include <memory>
#include <mutex>

#include "kytestore/cpp/runtime.h"
#include "neofs/sdk/statistics.h"

namespace neofs::mount {
// A request remains live until its single terminal reply. The dispatcher
// copies borrowed libfuse inputs and owns all mount tables. Runtime workers
// may only touch the SDK and their own request, never those tables.
class MetadataRequest {
 public:
  explicit MetadataRequest(fuse_req_t req, fuse_ino_t inode = 0) : req(req), inode(inode) {}
  virtual ~MetadataRequest() = default;
  virtual int Execute() = 0;          // SDK coroutine.
  virtual void Reply(int error) = 0;  // Mount dispatcher, including startup failures.
  const fuse_req_t req;               // Retained by libfuse until reply.
  const fuse_ino_t inode;             // Ordering key for an open or attribute query. Zero for unbound names.

 private:
  friend class MetadataWindow;
  int result_ = 0;      // Positive errno on failure.
  bool ready_ = false;  // Published under mutex_ after the last SDK access.
};

// Run independent RPCs concurrently, then retire a ready FIFO prefix. In
// particular an old GETATTR must not publish an obsolete EOF after a reopen.
// There is no batching timer or worker thread owned by the mount.
class MetadataWindow {
 public:
  MetadataWindow(kytestore::BlobSdkRuntime runtime, const sdk::ClientStats& stats);
  ~MetadataWindow();
  void Submit(std::unique_ptr<MetadataRequest> request);
  int Fd() const { return wake_; }
  bool Pending() const { return !queue_.empty(); }
  void Collect();
  void Wait(fuse_ino_t inode);
  void Drain();
  size_t Limit() const { return limit_; }
  size_t Peak() const { return peak_; }
  uint64_t Submitted() const { return submitted_; }
  uint64_t Rejected() const { return rejected_; }

 private:
  void Complete(MetadataRequest* request, kytestore_status_t status) noexcept;
  kytestore::BlobSdkRuntime runtime_;  // Borrow the client's existing pool.
  const size_t limit_;                 // Bounded by SDK call admission and async queue depth.
  const int wake_;                     // Polled together with /dev/fuse, single consumer.
  std::mutex mutex_;                   // Only completion publication. Never held during RPC or FUSE replies.
  std::deque<std::unique_ptr<MetadataRequest>> queue_;  // Sole owner, touched only by the dispatcher.
  size_t peak_ = 0;         // Maximum retained requests, including completed replies waiting in order.
  uint64_t submitted_ = 0;  // Metadata submissions on this mount.
  uint64_t rejected_ = 0;   // Runtime refused admission before starting.
};
}  // namespace neofs::mount
