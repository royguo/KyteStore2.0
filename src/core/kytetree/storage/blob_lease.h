#pragma once

#include <atomic>
#include <chrono>

#include "kytestore/tree/blob.h"

namespace kytestore::tree::blob {
// Use a conservative local deadline starting before the RPC. Never renew a
// session after a gap. A later owner receives a unique fence and writes to
// fresh Blobs even when the old SDK session is still alive.
class Lease {
 public:
  Lease(std::shared_ptr<const Sdk> client, uint16_t ns, std::string resource, uint32_t ttl)
      : sdk(std::move(client)), ns(ns), resource(std::move(resource)), ttl_(ttl) {}
  Lease(const Lease&) = delete;
  ~Lease() {
    if (started_) {
      cancel_.Signal();
      done_.Wait();
    }
    if (grant_.fence) sdk->ReleaseLease(ns, resource, grant_);
  }
  Status Start() {
    BlobSdkRuntime runtime;
    if (auto s = sdk->GetRuntime(runtime); !s.ok()) return s;
    // Acquire always rejects a live holder, even the same owner. MS issues
    // a unique monotonically increasing fence for every successful open.
    const auto start = Now();
    kytestore_lease_state_t candidate{};
    if (auto s = sdk->AcquireLease(ns, resource, 1, ttl_, candidate); !s.ok()) return s;
    if (candidate.owner != 1 || !candidate.fence) return {KYTESTORE_PROTOCOL_ERROR, "invalid lease grant"};
    grant_ = candidate;
    expires_ = start + ttl_;
    if (!Live()) return Lost();
    auto s = runtime.Post([this, done = done_](kytestore_status_t code) noexcept {
      if (!code) Refresh();
      expires_ = 0;
      done.Signal();
    });
    started_ = s.ok();
    return s;
  }
  bool Live() const noexcept {
    const auto deadline = expires_.load();
    return deadline && Now() < deadline;
  }
  static Status Lost() { return {KYTESTORE_UNAVAILABLE, "KyteTree Blob lease lost, reopen the tree"}; }
  uint64_t Fence() const { return grant_.fence; }
  Status Current(BlobId& id) const {
    kytestore_lease_state_t state{};
    if (auto s = sdk->InspectLease(ns, resource, state); !s.ok()) return s;
    if (!Live() || state.owner != grant_.owner || state.fence != grant_.fence) return Lost();
    id = state.head;
    return {};
  }
  Status Publish(BlobId id) const {
    if (!Live()) return Lost();
    return sdk->PublishLeaseHead(ns, resource, grant_, id);
  }

  const std::shared_ptr<const Sdk> sdk;  // Kept alive through release, including while snapshots survive.
  const uint16_t ns;                     // Tree's Blob namespace.
  const std::string resource;            // Also the root of the reserved object names.

 private:
  static int64_t Now() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
  }
  void Refresh() {
    auto state = grant_;
    while (cancel_.WaitFor(std::chrono::milliseconds(ttl_ / 3)).code == KYTESTORE_DEADLINE_EXCEEDED) {
      const auto start = Now();
      if (!Live() || !sdk->RenewLease(ns, resource, ttl_, state).ok() || !Live() || state.fence != grant_.fence ||
          state.owner != grant_.owner)
        break;
      expires_ = start + ttl_;
    }
  }

  const uint32_t ttl_;               // Milliseconds per acquisition or renewal.
  kytestore_lease_state_t grant_{};  // Immutable credentials after successful acquisition.
  std::atomic<int64_t> expires_{0};  // Steady clock milliseconds, zero permanently closes admission.
  BlobSdkEvent cancel_, done_;       // Interruptible timer and completion of the sole renewal coroutine.
  bool started_ = false;             // Join only a successfully submitted job.
};
}  // namespace kytestore::tree::blob
