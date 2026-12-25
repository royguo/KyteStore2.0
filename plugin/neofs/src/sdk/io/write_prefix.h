#pragma once

#include <algorithm>

#include "format/aligned_batch.h"
#include "protocol.h"

namespace neofs::sdk::internal {
// Select only the ready prefix of a shard FIFO. Count physical blocks,
// not callers. A later non-overlapping write must never skip a conflict.
template <class Queue>
size_t WritePrefix(const Queue& queue, uint64_t segment_bytes) {
  const bool deferred = queue.front()->blocks != 0;
  size_t remaining =
      deferred ? std::min<uint64_t>(kMaxBatch, segment_bytes / direct::AlignedBatch::kStride) : kMaxBatch;
  size_t count = 0;
  for (const auto* job : queue) {
    const auto& r = job->req;
    const size_t blocks = deferred ? job->blocks : 1;
    if (!blocks || blocks > remaining || (!deferred && job->blocks) || r.op != Op::PWrite || !r.direct || !r.token ||
        !r.batch.empty() || r.destination % kMaxFileBytes || r.Bytes().size() != blocks * kMaxFileBytes)
      break;
    for (size_t i = 0; i < count; ++i) {
      const auto& prior = queue[i]->req;
      if (prior.parent != r.parent) continue;
      const auto a = prior.destination, b = r.destination;
      if (a <= b ? b - a < prior.Bytes().size() : a - b < r.Bytes().size()) return count;
    }
    ++count;
    remaining -= blocks;
    if (!remaining) break;
  }
  return std::max<size_t>(1, count);
}
}  // namespace neofs::sdk::internal
