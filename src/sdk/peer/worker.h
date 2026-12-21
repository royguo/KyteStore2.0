#pragma once
#include <sys/epoll.h>

#include <functional>
#include <thread>

#include "sdk/peer/wire.h"
#include "sdk/runtime/blob_condition.h"

namespace kytestore::blob {
struct BlobRuntime;
namespace peer {
// A single-owner service loop. Start and Join are serialized by its owner.
// Framework loops charge coroutine stacks to BlobRuntime independently of
// user job admission. Native threads isolate potentially blocking handlers
// and provide the fallback in builds without Photon.
class Worker {
 public:
  Status Start(BlobRuntime*, std::function<void()>, uint32_t ingress = UINT32_MAX);
  bool Joinable() const { return native_.joinable() || submitted_; }
  void Join() noexcept;
  static int Poll(int fd, epoll_event*, int count, int timeout_ms);

 private:
  std::thread native_;      // Used only when no runtime is supplied.
  std::mutex mutex_;        // Protects the two transitions below.
  BlobCondition changed_;   // Startup and drain can both run on an SDK worker.
  bool submitted_ = false;  // A callback is owed, even when creating the coroutine failed.
  bool ready_ = false;      // The loop can accept requests.
  bool finished_ = false;   // Last access to the peer has completed.
};
}  // namespace peer
}  // namespace kytestore::blob
