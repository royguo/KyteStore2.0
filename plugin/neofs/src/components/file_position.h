#pragma once

#include <cstdint>

namespace neofs::components {
// A file position is a nonnegative signed 64-bit byte offset. Avoid
// negating INT64_MIN and do not modify the caller's output on failure.
inline bool ShiftPosition(uint64_t base, int64_t displacement, uint64_t& out) {
  if (base > INT64_MAX) return false;
  if (displacement < 0) {
    const auto distance = uint64_t(-(displacement + 1)) + 1;
    if (distance > base) return false;
    out = base - distance;
  } else {
    if (uint64_t(displacement) > INT64_MAX - base) return false;
    out = base + displacement;
  }
  return true;
}
}  // namespace neofs::components
