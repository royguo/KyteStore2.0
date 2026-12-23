#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>

namespace neofs::components {
// One FIFO owns this clock. Deadlines use Unix milliseconds on disk. While
// mounted, advance by elapsed time even if the host clock is set backwards.
// Keep the projection across same-owner journal recovery. A different host
// still needs synchronized time and must acquire its own MS fence.
class LeaseClock {
 public:
  uint64_t Observe(uint64_t wall, uint64_t elapsed) {
    if (!initialized_ || wall > epoch_ + (elapsed - base_)) {
      epoch_ = wall;
      base_ = elapsed;
      initialized_ = true;
    }
    return epoch_ + (elapsed - base_);
  }

  uint64_t Now() {
    using namespace std::chrono;
    const auto elapsed = duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
    const auto wall = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    return Observe(std::max<int64_t>(0, wall), elapsed);
  }

 private:
  uint64_t epoch_ = 0;        // Highest observed wall time relative to the steady clock.
  uint64_t base_ = 0;         // Steady sample corresponding to epoch_.
  bool initialized_ = false;  // Zero is a valid test epoch.
};
}  // namespace neofs::components
