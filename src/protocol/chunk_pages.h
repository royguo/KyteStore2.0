#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "client/result.h"

namespace kytestore::protocol {
// The data page stores CRC32C, payload length and write sequence before its payload.
inline constexpr std::size_t kPageBytes = 4096;
inline constexpr std::size_t kPageWriteSeqOffset = sizeof(uint32_t) + sizeof(uint16_t);
inline constexpr std::size_t kHeaderBytes = kPageWriteSeqOffset + sizeof(uint64_t);
inline constexpr std::size_t kPayloadBytes = kPageBytes - kHeaderBytes;

// The header occupies physical page zero. Managed reclamation excludes both it and
// the final data page, which is needed to recover the sealed length.
inline constexpr uint64_t kReclaimClusterBytes = 1ULL << 20;
inline constexpr uint64_t kReclaimClusterPages = kReclaimClusterBytes / kPageBytes;
struct DiscardedPages {
  uint64_t first = 0;  // First complete data-page index discarded.
  uint64_t count = 0;  // Number of consecutive discarded pages.
  bool operator==(const DiscardedPages&) const = default;

  // The last data page anchors the sealed extent, even when its payload is full.
  static constexpr uint64_t InteriorPages(uint64_t eof) noexcept { return eof ? (eof - 1) / kPayloadBytes : 0; }

  // Accept logical bytes. Check the original range before dropping its partial pages.
  static client::Result FromBytes(uint64_t offset, uint64_t length, uint64_t eof, DiscardedPages& pages) {
    pages = {};
    auto result = client::ValidateRange(offset, length);
    if (!result.ok()) return result;
    if (offset > eof || length > eof - offset)
      return {client::Code::kOutOfRange, "discard exceeds sealed chunk length"};
    const uint64_t first = offset / kPayloadBytes + (offset % kPayloadBytes != 0);
    const uint64_t end = std::min<uint64_t>((offset + length) / kPayloadBytes, InteriorPages(eof));
    if (first < end) pages = {first, end - first};
    return {};
  }
};
}  // namespace kytestore::protocol
