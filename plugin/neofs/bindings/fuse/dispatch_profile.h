#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>

#include "request_trace.h"

namespace neofs::mount {
// Optional mount-lifetime totals. The dispatcher alone folds completed
// metadata jobs into the report. Only asynchronous READ replies are concurrent.
class DispatchProfile {
 public:
  using Tick = uint64_t;  // Monotonic nanoseconds, comparable across workers.
  static Tick Now() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }
  enum Phase { kPoll, kReceive, kProcess, kCollect, kNotification, kCapacity, kInode, kDrain, kReply, kPhases };
  enum Op { kLookup, kGetattr, kOpen, kRelease, kOps };
  struct Total {
    uint64_t count = 0;  // Invocations including unsuccessful receives.
    Tick ns = 0;         // Exclusive dispatcher wall time, including descheduling.
  };
  // A process callback can collect completions while waiting for admission.
  // Charge each nested interval once. A null profile never reads the clock.
  class Scope {
   public:
    Scope(DispatchProfile* profile, Phase phase) noexcept : profile_(profile), phase_(phase) {
      if (profile_) {
        start_ = Now();
        previous_ = profile_->accounted_;
      }
    }
    Scope(const Scope&) = delete;
    Scope& operator=(const Scope&) = delete;
    ~Scope() {
      if (profile_) {
        auto elapsed = Now() - start_;
        auto& total = profile_->phases[phase_];
        ++total.count;
        total.ns += elapsed - (profile_->accounted_ - previous_);
        profile_->accounted_ = previous_ + elapsed;
      }
    }

   private:
    DispatchProfile* profile_;  // Null for the normal uninstrumented path.
    Phase phase_;               // Stage being charged on this thread.
    Tick start_;                // Beginning of the inclusive interval.
    Tick previous_;             // Already accounted time before nested stages.
  };
  struct Job {
    Tick submit = Now();                   // Entered the metadata window, before capacity checks.
    Tick post = 0;                         // Immediately before submission to BlobSdkRuntime.
    Tick start = 0;                        // Worker started, or inline rejection.
    Tick ready = 0;                        // Result published under the window mutex.
    Tick retire = 0;                       // Dispatcher selected this job for reply.
    RequestTrace::Request* row = nullptr;  // Capture slot for this request, if enabled.
  };
  struct Metadata {
    uint64_t jobs = 0;     // One per observation, even if it serves several requests.
    uint64_t replies = 0;  // All kernel requests including followers.
    Tick submit = 0;       // Admission, staging and work done while waiting for a slot.
    Tick queue = 0;        // Post to callback start.
    Tick execute = 0;      // SDK operation including RPC and completion publication.
    Tick ready = 0;        // Publication to selection, including ordering constraints.
    Tick ordered = 0;      // Lower bound on the portion of ready spent waiting for predecessors.
    Tick reply = 0;        // Installing mount state and replying to all followers.
  };
  explicit DispatchProfile(uint32_t count = 0) : trace(count ? std::make_unique<RequestTrace>(count) : nullptr) {}
  std::unique_ptr<RequestTrace> trace;  // Optional bounded request stream, reported after draining.
  void Record(Op op, const Job& job, bool independent, size_t replies, Tick end) noexcept;
  void Read(Tick submit, Tick callback, Tick end) noexcept;
  void Report(FILE* output) const noexcept;  // After draining reads and metadata.

  std::array<Total, kPhases> phases{};    // Exclusive dispatcher intervals.
  std::array<Metadata, kOps> metadata{};  // Per-job latencies can overlap across requests.

 private:
  Tick accounted_ = 0;              // Sum of exclusive dispatcher intervals.
  Tick prior_ready_ = 0;            // Latest readiness of a retired job.
  Tick name_ready_ = 0;             // Latest readiness of a retired unbound LOOKUP.
  std::atomic<uint64_t> reads_{0};  // READ callbacks, before dropping their file pins.
  std::atomic<Tick> data_{0};       // ReadAsync through callback entry.
  std::atomic<Tick> reply_{0};      // Kernel READ replies on the completing thread.
};
}  // namespace neofs::mount
