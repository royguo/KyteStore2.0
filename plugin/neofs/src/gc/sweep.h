#pragma once

#include <charconv>
#include <set>
#include <string_view>

#include "kytestore/c/blob.h"
#include "storage/segment.h"

namespace neofs::gc {
// Created only after PublishLeaseHead confirms the new checkpoint. Views
// are borrowed for one sweep under the writer's grant. Unknown names and
// any same-fence allocation at or beyond the checkpoint are protected.
struct Sweep {
  std::string_view prefix;              // Exact shard segment prefix including its trailing period.
  SegmentId head;                       // Newly confirmed metadata head.
  uint64_t fence;                       // Fence that published head.
  uint64_t serial;                      // Allocation sequence of head within this fence.
  const std::set<SegmentId>& retained;  // Complete transitive closure of referenced Meta and Data Blobs.

  bool CanUnlink(SegmentId id, std::string_view name) const {
    if (!head.high || !head.low || !fence || !serial || prefix.empty() || !name.starts_with(prefix) || !id.low ||
        id.high != head.high || id == head || retained.contains(id) ||
        kytestore_blob_namespace_id({id.high, id.low}) != kytestore_blob_namespace_id({head.high, head.low}))
      return false;
    auto suffix = name.substr(prefix.size());
    if (suffix.ends_with(".data")) suffix.remove_suffix(5);
    const auto dot = suffix.find('.');
    auto parse = [](std::string_view s, uint64_t& n) {
      if (s.empty() || s.front() == '0') return false;
      auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), n);
      return ec == std::errc{} && end == s.data() + s.size();
    };
    uint64_t generation = 0, sequence = 0;
    return dot != suffix.npos && parse(suffix.substr(0, dot), generation) && parse(suffix.substr(dot + 1), sequence) &&
           (generation < fence || (generation == fence && sequence < serial));
  }
};
}  // namespace neofs::gc
