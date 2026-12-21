#include "components/fanout.h"

#include <algorithm>
#include <optional>

namespace neofs::components {
void FanoutGroup::OnCaller(const std::function<void()>& pull) {
  if (caller_ == std::this_thread::get_id()) {
    // Service queued helpers before entering another potentially long call.
    // Only drain the current queue so repeated requests cannot starve the caller.
    Drain(false);
    return pull();
  }
  Pull request{pull, {}, {}};
  {
    std::lock_guard lock(mutex_);
    pulls_.push_back(&request);
    changed_.notify_all();
  }
  request.done.Wait();
  if (request.error) std::rethrow_exception(request.error);
}

void FanoutGroup::Leave(std::exception_ptr error) {
  std::lock_guard lock(mutex_);
  if (error && !error_) error_ = std::move(error);
  if (!--pending_) changed_.notify_all();
}

void FanoutGroup::Drain(bool wait) {
  std::unique_lock lock(mutex_);
  auto queued = pulls_.size();
  while (wait || queued) {
    if (!wait) --queued;
    if (wait) changed_.wait(lock, [&] { return !pending_ || !pulls_.empty(); });
    if (pulls_.empty()) break;
    auto* request = pulls_.front();
    pulls_.pop_front();
    lock.unlock();
    try {
      request->run();
    } catch (...) {
      request->error = std::current_exception();
    }
    // The helper may destroy its stack frame as soon as Signal wakes it.
    auto done = request->done;
    done.Signal();
    lock.lock();
  }
  if (wait && error_) std::rethrow_exception(error_);
}

void Fanout::Run(size_t count, size_t limit, const std::function<void(size_t)>& invoke,
                 const std::function<bool()>& reserve_helper, FanoutGroup* caller_group) const {
  auto serial = [&] {
    for (size_t i = 0; i < count; ++i) invoke(i);
  };
  if (count <= 1 || limit <= 1 || !state_) return serial();
  // No caller waits for a spare helper. Nested calls can always run inline.
  auto busy = state_->busy.load(std::memory_order_relaxed);
  size_t helpers;
  do {
    if (busy >= limit - 1) return serial();
    helpers = std::min(count - 1, limit - 1 - busy);
  } while (!state_->busy.compare_exchange_weak(busy, busy + helpers, std::memory_order_relaxed));
  struct Reservation {
    std::atomic<size_t>& busy;  // Returned on all exits, including a throwing budget callback.
    size_t helpers;             // Total speculative reservation.
    void Keep(size_t n) {
      if (helpers > n) busy.fetch_sub(helpers - n, std::memory_order_relaxed);
      helpers = n;
    }
    ~Reservation() { Keep(0); }
  } reservation{state_->busy, helpers};

  // Reserve frames on the caller before any helper can observe its inputs.
  if (reserve_helper) {
    size_t admitted = 0;
    while (admitted < helpers && reserve_helper()) ++admitted;
    reservation.Keep(admitted);
    helpers = admitted;
    if (!helpers) return serial();
  }
  std::optional<FanoutGroup> local;
  auto& group = caller_group ? *caller_group : local.emplace();
  group.pending_ += helpers;
  std::atomic<size_t> next{1};
  auto work = [&](bool caller) noexcept {
    try {
      if (caller) invoke(0);
      for (;;) {
        auto i = next.fetch_add(1, std::memory_order_relaxed);
        if (i >= count) break;
        invoke(i);
      }
    } catch (...) {
      return group.Leave(std::current_exception());
    }
    group.Leave({});
  };
  for (size_t i = 0; i < helpers; ++i) {
    auto status = state_->runtime.Post([&](auto code) noexcept {
      if (code)
        group.Leave({});
      else
        work(false);
    });
    // A refusal or a failed coroutine start consumes no index. The caller
    // and accepted helpers drain the entire plan even at the stack quota.
    if (!status.ok()) {
      reservation.Keep(i);
      for (; i < helpers; ++i) group.Leave({});
      break;
    }
  }
  work(true);
  group.Drain(true);
}
}  // namespace neofs::components
