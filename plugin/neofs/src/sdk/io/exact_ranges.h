#pragma once

#include <algorithm>
#include <numeric>

#include "sdk/io/ranges.h"

namespace neofs::sdk::internal {
// One input may span multiple native read ranges. Keep parts contiguous in the
// plan and collect them only after every RPC has drained.
struct ExactReads {
  struct Part {
    size_t index;     // Original caller slot.
    uint64_t offset;  // Absolute file offset.
    uint32_t length;  // Payload bytes in this owner request.
  };
  std::vector<Part> parts;  // In increasing file offset order.
  size_t bytes = 0;         // Sum of all requested lengths, before admission.

  // A scattered request can occupy an entire RPC while a single slow
  // extent finishes. Let the existing dispatcher overlap smaller groups.
  size_t BatchLimit(size_t configured) const {
    constexpr size_t sparse = 128;
    if (configured <= sparse || parts.size() <= sparse) return configured;
    const auto span = parts.back().offset + parts.back().length - parts.front().offset;
    return span > 4 * bytes ? sparse : configured;
  }

  static Status Build(std::span<const ReadRange> input, ExactReads& out) {
    if (input.empty() || input.size() > kMaxReadBatch) return Error(KYTESTORE_INVALID_ARGUMENT);
    std::vector<size_t> order(input.size());
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](size_t a, size_t b) { return input[a].offset < input[b].offset; });
    ExactReads result;
    result.parts.reserve(input.size());
    uint64_t end = 0;
    for (auto index : order) {
      auto [offset, length] = input[index];
      if (!length || offset < end || offset > INT64_MAX - length) return Error(KYTESTORE_INVALID_ARGUMENT);
      if ((result.bytes += length) > kMaxReadBatch * kMaxFileBytes) return Error(KYTESTORE_REQUEST_TOO_LARGE);
      end = offset + length;
      while (offset < end) {
        const auto n = static_cast<uint32_t>(std::min<uint64_t>(kMaxRangeBytes, end - offset));
        result.parts.push_back({index, offset, n});
        offset += n;
      }
    }
    out = std::move(result);
    return {};
  }
};
}  // namespace neofs::sdk::internal
