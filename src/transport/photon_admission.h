#pragma once

#include <photon/thread/thread.h>

#include <algorithm>
#include <cstdint>

#include "common/admission/adaptive.h"
#include "common/system_util.h"

namespace kytestore::admission {

// Owned by one Photon event loop. Callers reserve capacity without yielding
// after Wait returns and notify after completion. The departing queue head
// wakes its successor even if the subsequent hard reservation fails.
class PhotonAdmission {
 public:
  enum class Result { Ready, Waited, Busy, Stopped };
  struct Capacity {
    uint64_t limit = 0;   // Maximum concurrent operations on the constrained resource, zero disables the bound.
    uint64_t active = 0;  // Reservations held through response completion.
  };
  struct Request {
    uint64_t bytes;                      // Conservative hard admission reservation in bytes.
    uint64_t remaining_us;               // RPC deadline remaining when the header was validated.
    bool control;                        // Control operations bypass the adaptive data window.
    const Capacity* resource = nullptr;  // Optional, independent control resource.
  };
  static constexpr uint64_t kMaxWaitUs = 20000;
  static constexpr uint64_t kMaxQueue = 256;

  const Snapshot& stats() const { return limit_.stats(); }
  void Reset() {
    limit_.Reset();
    for (auto* lane : {&control_, &limited_, &data_})
      for (auto* w = lane->head; w; w = w->next) w->ready.notify_one();
  }
  void Notify() {
    // Control requests may use the reserved slot. A blocked data request
    // cannot prevent an Info or Create from reaching it.
    if (control_.head) control_.head->ready.notify_one();
    if (limited_.head) limited_.head->ready.notify_one();
    if (data_.head) data_.head->ready.notify_one();
  }
  // Read the active counters by reference. They may change during a suspension.
  template <class Sample>
  Result Wait(const Mode& mode, const bool& stopping, const uint64_t& active, const uint64_t& used,
              const uint64_t& hard_count, const uint64_t& hard_bytes, Request request, Sample&& sample) {
    const auto [bytes, remaining_us, control, resource] = request;
    if (stopping) return Result::Stopped;
    if (mode == Mode::Off || bytes > hard_bytes) return Result::Ready;
    auto& s = limit_.stats();
    auto& lane = resource ? limited_ : control ? control_ : data_;
    const auto start = SystemUtil::MonotonicMicros();
    auto fits = [&](uint64_t now) {
      if (resource && resource->limit && resource->active >= resource->limit) return false;
      if (control) return active < hard_count && used <= hard_bytes - bytes;
      if (limit_.Due(now)) limit_.Sample(now, hard_count, hard_bytes, sample());
      limit_.Demand(active + 1);
      // A single legal large RPC must make progress even when its conservative
      // payload reservation is larger than the recommended DMA window.
      return active < s.limit && (!used || (used < s.bytes && bytes <= s.bytes - used));
    };
    if (fits(start) && !lane.head) return Result::Ready;
    ++s.would_wait;
    if (mode == Mode::Observe) return Result::Ready;
    const auto budget = std::min(kMaxWaitUs, remaining_us / 4);
    if (!budget || s.queued >= kMaxQueue || s.queued_bytes > hard_bytes - bytes) {
      ++s.overflow;
      return Result::Busy;
    }

    // The ticket belongs to the handler stack. Waiting holds no payload,
    // writer mutex, admission ticket or DMA buffer.
    Waiter w;
    w.previous = lane.tail;
    (lane.tail ? lane.tail->next : lane.head) = &w;
    lane.tail = &w;
    ++s.waits;
    ++s.queued;
    s.queued_bytes += bytes;
    Result result = Result::Busy;
    auto now = start;
    while (now - start < budget) {
      const auto rc = w.ready.wait_no_lock(budget - (now - start));
      now = SystemUtil::MonotonicMicros();
      if (stopping) {
        result = Result::Stopped;
        break;
      }
      if (rc || now - start >= budget) break;
      if (mode != Mode::Auto || bytes > hard_bytes || (lane.head == &w && fits(now))) {
        result = Result::Waited;
        break;
      }
    }
    (w.previous ? w.previous->next : lane.head) = w.next;
    (w.next ? w.next->previous : lane.tail) = w.previous;
    --s.queued;
    s.queued_bytes -= bytes;
    s.wait_us += now - start;
    if (result == Result::Busy) ++s.expired;
    // A timeout or a configuration change must not strand the next waiter.
    if (!w.previous) Notify();
    return result;
  }

 private:
  struct Waiter {
    photon::condition_variable ready;  // Individual wakeup keeps the queue FIFO.
    Waiter* previous = nullptr;        // Older waiter, if present.
    Waiter* next = nullptr;            // Younger waiter, if present.
  };
  struct Lane {
    Waiter* head = nullptr;  // Oldest suspended request.
    Waiter* tail = nullptr;  // Newest suspended request.
  };
  AdaptiveLimit limit_;  // Sampled feedback and shared queue accounting.
  Lane limited_;         // Waiting for an operation-specific resource must not delay other control traffic.
  Lane control_;         // Bypasses the soft limit but honors hard admission.
  Lane data_;            // Subject to the adaptive limit.
};
}  // namespace kytestore::admission
