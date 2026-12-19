#pragma once

#include <algorithm>
#include <cstdint>
#include <string_view>

namespace kytestore::admission {

enum class Mode { Off, Observe, Auto };
inline std::string_view Name(Mode mode) {
  if (mode == Mode::Auto) return "auto";
  return mode == Mode::Observe ? "observe" : "off";
}

struct Load {
  uint64_t depth = 0;                // Usable backend concurrency, zero if unknown.
  uint64_t wait_us = 0;              // Oldest request waiting for a resource or for the owner to run.
  uint64_t byte_budget = 0;          // Backend request pool size, zero if unknown.
  uint64_t allocation_failures = 0;  // Cumulative failures to obtain memory or DMA.
  bool memory_high = false;          // Working set is close to a hard limit.
};

struct Snapshot {
  uint64_t limit = 0;         // Current recommendation for concurrent data requests.
  uint64_t bytes = 0;         // Current recommendation for reserved payload bytes.
  uint64_t increases = 0;     // Growth steps when demand approached the window.
  uint64_t decreases = 0;     // Reductions due to sustained pressure.
  uint64_t would_wait = 0;    // Requests over the recommended window at arrival.
  uint64_t queued = 0;        // Number of suspended fibers.
  uint64_t queued_bytes = 0;  // Logical bytes represented by suspended fibers.
  uint64_t waits = 0;         // Requests that actually entered the queue.
  uint64_t wait_us = 0;       // Aggregate time spent in the queue.
  uint64_t overflow = 0;      // Requests rejected at the queue bounds.
  uint64_t expired = 0;       // Requests whose queue time ran out.
};

// Owned by one event loop. No timers or OS probes per request. Observe and
// enforce use the same feedback, including after an idle period.
class AdaptiveLimit {
 public:
  static constexpr uint64_t kIntervalUs = 20000;
  bool Due(uint64_t now) const { return now >= next_; }
  void Reset() {
    next_ = peak_ = pressure_ = 0;
    stats_.limit = stats_.bytes = 0;
  }
  void Demand(uint64_t active) { peak_ = std::max(peak_, active); }
  void Sample(uint64_t now, uint64_t hard_count, uint64_t hard_bytes, const Load& load) {
    // Keep one admission available for control traffic if the operator allows it.
    const auto ceiling = hard_count > 1 ? hard_count - 1 : 1;
    const auto depth = std::clamp<uint64_t>(load.depth ? load.depth : 32, 1, ceiling);
    auto& limit = stats_.limit;
    stats_.bytes = load.byte_budget ? std::min(hard_bytes, load.byte_budget) : hard_bytes;
    if (!limit || now > next_ + 10 * kIntervalUs) {
      limit = std::min(ceiling, std::max<uint64_t>(8, depth * 2));
      pressure_ = 0;
    } else {
      // Ignore a single delayed poll. A failed allocation is already a hard signal.
      const bool failed = load.allocation_failures > failures_;
      const bool stalled = load.wait_us >= 1000 || load.memory_high;
      pressure_ = stalled ? pressure_ + 1 : 0;
      if (failed || pressure_ >= 2) {
        const auto floor = failed || load.memory_high ? 1 : depth;
        auto reduced = std::max(floor, limit - (limit + 3) / 4);
        if (reduced < limit) {
          limit = reduced;
          ++stats_.decreases;
        }
        pressure_ = 0;
      } else if (!stalled && peak_ >= limit - limit / 8 && limit < ceiling) {
        limit = std::min(ceiling, limit + std::max<uint64_t>(1, limit / 8));
        ++stats_.increases;
      }
    }
    failures_ = load.allocation_failures;
    peak_ = 0;
    next_ = now + kIntervalUs;
  }
  Snapshot& stats() { return stats_; }
  const Snapshot& stats() const { return stats_; }

 private:
  Snapshot stats_;         // Recommendations and lifetime counters.
  uint64_t next_ = 0;      // Start of next sampling interval.
  uint64_t peak_ = 0;      // Highest concurrent demand in this interval.
  uint64_t pressure_ = 0;  // Consecutive samples with excessive queueing.
  uint64_t failures_ = 0;  // Last allocation counter sample.
};
}  // namespace kytestore::admission
