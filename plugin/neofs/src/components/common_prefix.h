#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace neofs::components {
// Compare complete words only. A shared 8-byte prefix is common for numeric
// keys. memcpy permits unaligned subviews without reading past either end.
inline size_t CommonPrefix(std::string_view a, std::string_view b) {
  const auto size = std::min(a.size(), b.size());
  size_t pos = 0;
  while (size - pos >= sizeof(uint64_t)) {
    uint64_t x, y;
    std::memcpy(&x, a.data() + pos, sizeof(x));
    std::memcpy(&y, b.data() + pos, sizeof(y));
    if (x != y) {
      if constexpr (std::endian::native == std::endian::little) return pos + std::countr_zero(x ^ y) / 8;
      if constexpr (std::endian::native == std::endian::big) return pos + std::countl_zero(x ^ y) / 8;
      break;
    }
    pos += sizeof(x);
  }
  while (pos < size && a[pos] == b[pos]) ++pos;
  return pos;
}
}  // namespace neofs::components
