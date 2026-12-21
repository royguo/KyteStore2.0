#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>

#include "kytestore/c/runtime.h"
#include "kytestore/cpp/status.h"

namespace kytestore {
// Copies share one latched notification. An external application thread may also signal or wait.
class BlobSdkEvent {
 public:
  BlobSdkEvent() : event_(kytestore_blob_event_create(), kytestore_blob_event_release) {
    if (!event_) throw std::bad_alloc();
  }
  void Signal() const noexcept { kytestore_blob_event_signal(event_.get()); }
  Status Wait() const noexcept { return {kytestore_blob_event_wait(event_.get(), UINT64_MAX), {}}; }
  Status WaitFor(std::chrono::microseconds timeout) const noexcept {
    if (timeout.count() < 0) return {KYTESTORE_INVALID_ARGUMENT, {}};
    return {kytestore_blob_event_wait(event_.get(), static_cast<uint64_t>(timeout.count())), {}};
  }

 private:
  std::shared_ptr<kytestore_blob_event_t> event_;  // Shared by waiters and signalers until their last release.
};

// Reusable condition for application threads and plugins on Photon. Protect the predicate
// with the same mutex on both sides. A notification is a hint, so recheck after every wake.
class BlobSdkCondition {
 public:
  BlobSdkCondition() : event_(kytestore_blob_event_create(), kytestore_blob_event_release) {
    if (!event_) throw std::bad_alloc();
  }
  template <class Predicate>
  void wait(std::unique_lock<std::mutex>& lock, Predicate ready) {
    while (!ready()) {
      auto before = kytestore_blob_event_sequence(event_.get());
      lock.unlock();
      kytestore_blob_event_wait_after(event_.get(), before);
      lock.lock();
    }
  }
  // Reconsider the protected state after a notification or deadline. Taking
  // the sequence before releasing the predicate mutex covers an early wake.
  void wait_until(std::unique_lock<std::mutex>& lock, std::chrono::steady_clock::time_point until) {
    using Clock = std::chrono::steady_clock;
    const auto now = Clock::now();
    if (until <= now) return;
    auto before = kytestore_blob_event_sequence(event_.get());
    lock.unlock();
    auto delay = until == Clock::time_point::max()
                     ? UINT64_MAX
                     : static_cast<uint64_t>(std::chrono::ceil<std::chrono::microseconds>(until - now).count());
    kytestore_blob_event_timed_wait_after(event_.get(), before, delay);
    lock.lock();
  }
  void notify_all() noexcept { kytestore_blob_event_signal(event_.get()); }

 private:
  std::unique_ptr<kytestore_blob_event_t, decltype(&kytestore_blob_event_release)>
      event_;  // One allocation per condition.
};

// Copyable reference to an initialized SDK's workers. A reference or an accepted job retains
// the pool. Plugins own their resources and must drain jobs before unloading or closing them.
class BlobSdkRuntime {
 public:
  using Plan = kytestore_blob_runtime_plan_t;
  using Stats = kytestore_blob_runtime_stats_t;
  static constexpr uint32_t kAnyWorker = UINT32_MAX;
  uint32_t CurrentWorker() const noexcept { return kytestore_blob_runtime_worker(runtime_.get()); }
  Status GetStats(Stats& stats) const noexcept { return {kytestore_blob_runtime_stats(runtime_.get(), &stats), {}}; }

  // The callable receives the coroutine startup status exactly once on acceptance. Capture owned state
  // by value. Nested work on this pool stays on the current worker. Only ingress can select a different one.
  template <class F>
  Status Post(F&& job, uint32_t worker = kAnyWorker) const {
    using Task = std::decay_t<F>;
    static_assert(std::is_nothrow_invocable_v<Task&, kytestore_status_t>);
    if (!runtime_) return {KYTESTORE_CLOSED, {}};
    auto* task = new (std::nothrow) Task(std::forward<F>(job));
    if (!task) return {KYTESTORE_OUT_OF_MEMORY, {}};
    auto run = [](void* ptr, kytestore_blob_status_t status) noexcept {
      std::unique_ptr<Task> owned(static_cast<Task*>(ptr));
      (*owned)(status.code);
    };
    const auto code = kytestore_blob_runtime_post(runtime_.get(), worker, {run, task});
    if (code) delete task;
    return {code, {}};
  }

  // The delay starts at submission. Signaling cancel before expiry wakes the coroutine with CANCELLED.
  // Use a separate event for each timer or share one cancellation event across a plugin.
  template <class F>
  Status PostAfter(std::chrono::microseconds delay, BlobSdkEvent cancel, F&& job, uint32_t worker = kAnyWorker) const {
    static_assert(std::is_nothrow_invocable_v<std::decay_t<F>&, kytestore_status_t>);
    using Clock = std::chrono::steady_clock;
    const auto now = Clock::now();
    if (delay.count() < 0 ||
        delay > std::chrono::duration_cast<std::chrono::microseconds>(Clock::time_point::max() - now))
      return {KYTESTORE_INVALID_ARGUMENT, {}};
    return Post(
        [due = now + delay, cancel = std::move(cancel),
         job = std::forward<F>(job)](kytestore_status_t code) mutable noexcept {
          if (!code) {
            const auto left = std::chrono::ceil<std::chrono::microseconds>(due - Clock::now());
            code = cancel.WaitFor(left.count() > 0 ? left : std::chrono::microseconds::zero()).code;
            if (code == KYTESTORE_OK)
              code = KYTESTORE_CANCELLED;
            else if (code == KYTESTORE_DEADLINE_EXCEEDED)
              code = KYTESTORE_OK;
          }
          job(code);
        },
        worker);
  }

 private:
  friend class Sdk;
  std::shared_ptr<kytestore_blob_runtime_t> runtime_;  // Strong owner of the SDK's shared executor.
};
}  // namespace kytestore
