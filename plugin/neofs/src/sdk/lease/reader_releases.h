#pragma once

#include <algorithm>
#include <array>
#include <cstdio>
#include <functional>
#include <mutex>
#include <span>

#include "format/open.h"
#include "kytestore/cpp/runtime.h"

namespace neofs::sdk::internal {
// A Linux RELEASE has no caller waiting for an acknowledgement. Keep at most
// one window queued behind one sending window and retire the helper when idle.
// FUSE drains reads before submitting, so no job retains the file description.
class ReaderReleases {
 public:
  using Send = std::function<Status(uint16_t, std::span<const OpenToken>)>;
  ReaderReleases(kytestore::BlobSdkRuntime runtime, Send send) : runtime_(std::move(runtime)), send_(std::move(send)) {}
  ~ReaderReleases() {
    std::unique_lock lock(mutex_);
    idle_.wait(lock, [this] { return !running_; });
  }

  // A refusal leaves ownership with the caller, which can still close normally.
  bool Submit(OpenToken h) {
    if (!IsReaderToken(h.token)) return false;
    std::unique_lock lock(mutex_, std::try_to_lock);
    if (!lock || size_ == pending_.size()) return false;
    if (!running_) {
      auto s = runtime_.Post([this](auto code) noexcept { Drain(code); });
      if (!s.ok()) return false;
      running_ = true;
    }
    pending_[size_++] = h;
    return true;
  }

 private:
  void Drain(kytestore_status_t startup) noexcept {
    std::array<OpenToken, kMaxBatch> batch;
    std::unique_lock lock(mutex_);
    while (size_) {
      // Snapshot only tokens already waiting. Never block a caller while
      // discovering an owner or waiting for that owner's FIFO.
      std::copy_n(pending_.begin(), size_, batch.begin());
      std::span<OpenToken> ready(batch.data(), size_);
      size_ = 0;
      lock.unlock();
      auto shard = [](OpenToken h) { return static_cast<uint16_t>(h.inode); };
      std::sort(ready.begin(), ready.end(), [&](auto a, auto b) { return shard(a) < shard(b); });
      while (!ready.empty()) {
        const auto owner = shard(ready.front());
        size_t n = 1;
        while (n < ready.size() && shard(ready[n]) == owner) ++n;
        auto code = startup;
        try {
          if (!code) code = send_(owner, ready.first(n)).code;
        } catch (...) {
          code = KYTESTORE_INTERNAL;
        }
        // A lost reply may already have retired these tokens. Do not replay
        // or retain a registration. Unacknowledged memory grants expire on NM.
        if (code)
          std::fprintf(stderr, "NeoFS reader release shard=%u count=%zu status=%d, relying on lease expiry\n", owner, n,
                       code);
        ready = ready.subspan(n);
      }
      lock.lock();
    }
    running_ = false;
    idle_.notify_all();
  }

  kytestore::BlobSdkRuntime runtime_;         // Reuse the SDK's transient task budget.
  Send send_;                                 // Borrow the peer only while the queue is alive.
  std::mutex mutex_;                          // Protect admission and the single consumer handoff.
  kytestore::BlobSdkCondition idle_;          // Shutdown drains accepted work before peer teardown.
  std::array<OpenToken, kMaxBatch> pending_;  // Immutable grant identities, no application buffers.
  size_t size_ = 0;                           // Entries waiting to be sent across all shards.
  bool running_ = false;                      // One accepted or executing runtime task.
};
}  // namespace neofs::sdk::internal
