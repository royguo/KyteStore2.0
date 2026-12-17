#pragma once

#include "components/retired_ranges.h"
#include "index/page.h"

namespace neofs {
// Only bytes in complete, committed records contribute to live. The journal
// publishes both this accounting and the corresponding file mappings.
struct UsageRecord {
  uint64_t end = 0;   // Exclusive physical end of complete records.
  uint64_t live = 0;  // Referenced record bytes, including back pointers.
  static constexpr size_t kMaxGaps = 64;
  static constexpr size_t kSmallGaps = 4;
  static constexpr uint64_t kMinSeek = 64u << 10;
  components::RetiredRanges<kMaxGaps> gaps{};  // Fully invalidated, record-aligned byte ranges. May be incomplete.
  std::string Encode() const;
  bool Decode(std::string_view bytes);
};

// Accumulate changes against the private table images. Publish only after
// admission. Recovery rebuilds the same gauges while checking reachability.
struct CatalogDelta {
  int64_t blobs = 0;     // Catalog rows added minus rows retired.
  int64_t bytes = 0;     // Change in the sum of published Blob lengths.
  int64_t physical = 0;  // Page-rounded replicated allocation delta of catalog entries.
  int64_t live = 0;      // Change in referenced record bytes.
  int64_t retired = 0;   // Change in the pending large-unlink queue.

  bool Account(const Record& record, int sign, const auto& layout) {
    UsageRecord usage;
    if (!record.embedded || !usage.Decode(std::get<std::string>(record.data))) return false;
    blobs += sign;
    bytes += sign * static_cast<int64_t>(usage.end);
    physical += sign * static_cast<int64_t>(layout.PhysicalBytes(usage.end));
    live += sign * static_cast<int64_t>(usage.live);
    return true;
  }
  void Apply(Stats& stats) const {
    stats.data_segments += blobs;
    stats.data_storage_bytes += bytes;
    stats.data_physical_bytes += physical;
    stats.data_live_bytes += live;
    stats.pending_unlinks += retired;
  }
};
}  // namespace neofs
