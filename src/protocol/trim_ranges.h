#pragma once
#include <span>
#include <vector>

#include "protocol/chunk_pages.h"
#include "protocol/chunk_rpc.h"

namespace kytestore::wire {
// Offset counts 16-byte (first, count) pairs. The frame CRC binds the UID, length
// and every pair. A receipt acknowledges the entire immutable batch.
struct TrimFrame {
  using Pair = std::array<unsigned char, 16>;
  // Subtracting an earlier projection may split each of its runs at most once.
  static constexpr size_t kMaxRanges = 2050;
  static bool Header(uint64_t uid, uint64_t count, uint64_t size) {
    return uid && count && count <= kMaxRanges && size == count * sizeof(Pair);
  }
  static std::vector<Pair> Encode(std::span<const kytestore_page_range_t> pages) {
    std::vector<Pair> body(pages.size());
    for (size_t i = 0; i < pages.size(); ++i) {
      FrameCodec::Encode(body[i], 0, pages[i].first);
      FrameCodec::Encode(body[i], 1, pages[i].count);
    }
    return body;
  }
  static std::vector<protocol::DiscardedPages> Decode(std::span<const Pair> body) {
    std::vector<protocol::DiscardedPages> pages;
    pages.reserve(body.size());
    for (const auto& pair : body) pages.push_back({FrameCodec::Decode(pair, 0), FrameCodec::Decode(pair, 1)});
    return pages;
  }
};
}  // namespace kytestore::wire
