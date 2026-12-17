#pragma once

#include "format/back_pointer.h"
#include "gc/policy.h"

namespace neofs::gc {
inline constexpr size_t kScanBytes = kMaxRecords * (kMaxFileBytes + kDataHeader);

struct RecordWindow {
  std::array<BackPointer, kMaxRecords> rows;  // Complete reverse headers in source order. No payload copies.
  size_t count = 0;                           // Number of validated headers with complete payloads.
  size_t runs = 0;                            // Consecutive inode runs, used to size the page gather.
  std::span<const BackPointer> Records() const { return std::span(rows).first(count); }
};

// A read can end in a partial record. Keep that suffix for the next read.
// Reject an invalid header or a window that cannot make forward progress.
inline bool ParseWindow(std::string_view bytes, uint16_t shard, RecordWindow& window) {
  window.count = window.runs = 0;
  while (window.count < kMaxRecords && bytes.size() >= kDataHeader) {
    auto& p = window.rows[window.count];
    if (!p.Decode(bytes.substr(0, kDataHeader)) || static_cast<uint16_t>(p.inode) != shard) return false;
    if (kDataHeader + p.length > bytes.size()) break;
    if (!window.count || p.inode != window.rows[window.count - 1].inode) ++window.runs;
    ++window.count;
    bytes.remove_prefix(kDataHeader + p.length);
  }
  return window.count != 0;
}
}  // namespace neofs::gc
