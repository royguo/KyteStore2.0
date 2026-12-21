#pragma once

#include "components/fanout.h"
#include "storage/segment.h"

namespace neofs {
// A wave contains at most one read for each handle. Its owner pins every segment
// until all tasks join. Workers touch only their own handle, buffers and status.
struct SegmentRead {
  explicit SegmentRead(Segment& source) : segment(source) {}
  Segment& segment;                  // Borrowed from the active shard, never opened per request.
  std::vector<Extent> ranges;        // Physically ordered descriptors. Targets bound on dispatch.
  std::vector<std::string> buffers;  // Own the returned extents until the sequencer finishes.
  Status status;                     // Published to the sequencer by the worker join.
  size_t items = 0;                  // Number of caller positions covered, including duplicates.
};

inline Status ReadSegments(const components::Fanout& helpers, size_t parallelism, std::span<SegmentRead> reads) {
  // Verify adjacent distinct sources before starting any task. Both planners sort by segment.
  for (size_t i = 1; i < reads.size(); ++i)
    if (reads[i - 1].segment.Id() >= reads[i].segment.Id()) return {KYTESTORE_INTERNAL, "unordered segment reads"};
  auto run = [&](size_t i) {
    auto& read = reads[i];
    read.buffers.resize(read.ranges.size());
    for (size_t j = 0; j < read.ranges.size(); ++j) read.ranges[j].out = &read.buffers[j];
    read.status = read.segment.Gather(read.ranges);
  };
  if (reads.size() == 1)
    run(0);
  else
    helpers.Run(reads.size(), parallelism, run);
  // Never mask damage on a sibling segment with a retryable error on an earlier one.
  for (const auto& read : reads)
    if (read.status.code == KYTESTORE_CORRUPTION || read.status.code == KYTESTORE_CRC_FAILED ||
        read.status.code == KYTESTORE_INTERNAL)
      return read.status;
  for (const auto& read : reads)
    if (!read.status.ok()) return read.status;
  return {};
}
}  // namespace neofs
