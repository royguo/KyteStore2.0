#pragma once

#include <photon/thread/thread.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <type_traits>

#include "common/photon_memory.h"
#include "transport/photon_request_context.h"

namespace kyte::v2::local {
// Only the owning RTC enters this pool. A request borrows idle fibers, never queues behind another
// request. Keeping the caller in the work loop also guarantees progress under stack budget pressure.
class RtcReadHelpers {
 public:
  static constexpr size_t kPerOwner = 16;
  static constexpr size_t kPerRequest = 4;  // Includes the requesting connection.

  RtcReadHelpers() = default;
  RtcReadHelpers(const RtcReadHelpers&) = delete;
  ~RtcReadHelpers() { assert(live_ == 0); }

  template <class Execute>
  void Run(size_t count, kytestore::tracing::Context& context, Execute execute) {
    static_assert(std::is_nothrow_invocable_v<Execute&, size_t>);
    if (count < 2) {
      if (count) execute(0);
      return;
    }
    // The request owns the callable, trace context and pinned pages until every borrower returns.
    Work work{context, count, &execute, [](void* f, size_t i) noexcept { (*static_cast<Execute*>(f))(i); }};
    const size_t wanted = std::min(count, kPerRequest) - 1;
    for (auto& slot : slots_) {
      if (slot.work) continue;
      if (!slot.live) {
        const auto stack = RuntimeDefaults::MaintenanceFiberStack(PhotonMemory::StackBytes());
        if (!PhotonMemory::Create([this, worker = &slot] { Serve(*worker); }, stack)) break;
        slot.live = true;
        ++live_;
      }
      slot.work = &work;
      slot.wake.notify_one();
      if (++work.pending == wanted) break;
    }
    work.Drive();
    // A socket shutdown or a timeout cannot release the range array while an IO still borrows it.
    while (work.pending) work.returned.wait_no_lock();
  }

  // Called after all connections have drained. Idle stacks remain charged until this point or expiry.
  void Drain() {
    for (auto& slot : slots_) {
      assert(!slot.work);
      if (slot.live) slot.wake.notify_one();
    }
    while (live_) photon::thread_yield();
  }
  size_t Live() const { return live_; }

 private:
  struct Work {
    kytestore::tracing::Context& context;     // Borrowed from the connection running this request.
    size_t count;                             // Independent physical reads prepared for this request.
    void* argument;                           // Address of the caller's execution function.
    void (*execute)(void*, size_t) noexcept;  // Executes one range by index.
    size_t next = 0;                          // Next unclaimed job, advanced before cooperative IO waits.
    size_t pending = 0;                       // Outstanding helpers, excluding the connection.
    photon::condition_variable returned;      // Signals that the last helper has released this work.
    void Drive() {
      while (next < count) execute(argument, next++);
    }
  };
  struct Slot {
    Work* work = nullptr;             // Set only while this fiber borrows a request.
    bool live = false;                // A fiber owns this slot, either working or waiting for reuse.
    photon::condition_variable wake;  // Wake for new work or shutdown.
  };
  void Serve(Slot& slot) {
    do {
      auto& work = *slot.work;
      try {
        kytestore::tracing::PhotonContextScope scope(work.context);
        work.Drive();
      } catch (const std::bad_alloc&) {
        // No job was claimed if the context could not be installed.
      }
      slot.work = nullptr;
      if (!--work.pending) work.returned.notify_one();
      slot.wake.wait_no_lock(RpcConnectionResources::kCacheLifetimeUs);
    } while (slot.work);
    slot.live = false;
    --live_;
  }

  std::array<Slot, kPerOwner> slots_{};  // Bounded RTC-local slots, lazily allocated stacks.
  size_t live_ = 0;                      // Number of fibers to drain before destroying this owner.
};
}  // namespace kyte::v2::local
