#include "sdk/peer/worker.h"

#include "sdk/core/blob_runtime.h"

namespace kytestore::blob::peer {
Status Worker::Start(BlobRuntime* runtime, std::function<void()> run) {
  if (!runtime) {
    native_ = std::thread(std::move(run));
    return {};
  }
  // A successful enqueue alone does not promise a consumer. Report failed
  // stack allocation before publishing the peer or accepting any async calls.
  auto code = runtime->scheduler.Post(runtime->shared_from_this(), kytestore_io_group::kPlugin,
                                      [this, run = std::move(run)](bool started) noexcept {
                                        if (started) {
                                          {
                                            std::lock_guard lock(mutex_);
                                            ready_ = true;
                                            changed_.notify_all();
                                          }
                                          run();
                                        }
                                        std::lock_guard lock(mutex_);
                                        finished_ = true;
                                        changed_.notify_all();
                                      });
  if (code) return {code, 0};
  submitted_ = true;
  std::unique_lock lock(mutex_);
  changed_.wait(lock, [this] { return ready_ || finished_; });
  return {ready_ ? KYTESTORE_OK : KYTESTORE_OUT_OF_MEMORY, 0};
}
void Worker::Join() noexcept {
  if (native_.joinable()) native_.join();
  if (submitted_) {
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [this] { return finished_; });
    submitted_ = false;
  }
}

int Worker::Poll(int fd, epoll_event* events, int count, int timeout_ms) {
#ifdef KYTE_BLOB_DATA_CLIENT
  if (kytestore_io_current()) {
    // An epoll descriptor is itself pollable. Keep pipeline ownership and
    // ONESHOT session dispatch intact, but never block the enclosing Photon loop.
    // A queued event needs no nested epoll registration. Yield once per
    // batch so busy peers cannot delay lease timers on the same loop.
    int ready = epoll_wait(fd, events, count, 0);
    if (ready || !timeout_ms) {
      if (ready >= 0) kytestore_io_wait_fd(fd, false, 0);
      return ready;
    }
    const auto us = timeout_ms < 0 ? UINT64_MAX : uint64_t(timeout_ms) * 1000;
    if (kytestore_io_wait_fd(fd, false, us) < 0) return -1;
    timeout_ms = 0;
  }
#endif
  return epoll_wait(fd, events, count, timeout_ms);
}
}  // namespace kytestore::blob::peer
