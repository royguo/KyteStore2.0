#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>

namespace kyte::meta {
// A pressure hint affects scheduling only. A fast disk cannot clear a slower disk's
// sample. Even a lost session ages out without a per-disk map or a metastore scan.
class GcPressure {
 public:
  static constexpr uint64_t kHoldUs = 30'000'000;
  void Observe(unsigned free_percent, uint64_t now_us) noexcept {
    for (size_t i = 0; i < levels_.size(); ++i) {
      if (free_percent <= levels_[i]) {
        auto& stamp = latest_[i];
        auto old = stamp.load(std::memory_order_relaxed);
        while (old < now_us && !stamp.compare_exchange_weak(old, now_us, std::memory_order_relaxed)) {
        }
        return;
      }
    }
  }
  unsigned Interval(unsigned normal, uint64_t now_us) const noexcept {
    for (size_t i = 0; i < levels_.size(); ++i) {
      const auto t = latest_[i].load(std::memory_order_relaxed);
      if (t && now_us >= t && now_us - t < kHoldUs) return std::min(normal, seconds_[i]);
    }
    return normal;
  }

 private:
  static constexpr std::array<unsigned, 3> levels_{10, 20, 30};  // Inclusive free-space thresholds in percent.
  static constexpr std::array<unsigned, 3> seconds_{1, 3, 6};    // Corresponding maximum idle intervals.
  std::array<std::atomic<uint64_t>, 3> latest_{};  // Last accepted heartbeat at each level, monotonic microseconds.
};

// Re-evaluate idle deadlines as pressure changes. A busy turn has a separate
// budgeted continuation; a newly registered marker never wakes this worker.
class GcTimer {
 public:
  using Clock = std::chrono::steady_clock;
  using Time = Clock::time_point;
  using Millis = std::chrono::milliseconds;
  explicit GcTimer(Time start) : last_(start) {}
  void Finish(Time now, Millis resume = {}) {
    last_ = now;
    resume_ = resume;
  }
  Millis Remaining(Time now, std::chrono::seconds idle) const {
    const auto due = last_ + (resume_.count() ? resume_ : Millis(idle));
    return due > now ? std::chrono::ceil<Millis>(due - now) : Millis::zero();
  }

 private:
  Time last_;        // Completion of the last bounded transaction.
  Millis resume_{};  // Nonzero only while draining or retrying a previous scan.
};
}  // namespace kyte::meta
