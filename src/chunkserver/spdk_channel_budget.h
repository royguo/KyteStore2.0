#pragma once

#include <algorithm>
#include <cstdint>

namespace kyte::v2::local {
// SPDK reserves both an accel and a bdev iobuf cache per SPDK thread.
// Keep at least half of each process pool available for active I/O and
// transient channels. A partition reuses its owner's SPDK thread.
struct SpdkChannelBudget {
  static constexpr uint32_t kSmall = 1024;  // Small iobuf entries per process.
  static constexpr uint32_t kLarge = 128;   // Large iobuf entries per process.
  static constexpr uint32_t kIo = 1024;     // bdev I/O descriptors per process.

  explicit constexpr SpdkChannelBudget(unsigned workers)
      : small(kSmall / std::max(1U, workers) / 4),
        large(kLarge / std::max(1U, workers) / 4),
        io(std::min(64U, kIo / std::max(1U, workers) / 2)) {}

  uint32_t small;  // Maximum small entries cached by each module on one RTC.
  uint32_t large;  // Maximum large entries per module and RTC. Zero disables caching.
  uint32_t io;     // Maximum descriptors cached by the bdev layer on one RTC.
};
}  // namespace kyte::v2::local
