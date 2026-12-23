#pragma once

#include "format/aligned_batch.h"

namespace neofs::sdk::internal {
// Pending and sealed descriptors form one consecutive Blob prefix. Keep
// the original 8 MiB payload budget even if a sync now covers more blocks.
// The independent receipt limit also bounds a stream of tiny timed flushes.
inline constexpr size_t kMaxFlights = 8;
inline constexpr uint64_t kUnpublishedBytes = (8u << 20) / kMaxFileBytes * direct::AlignedBatch::kStride;
constexpr bool PublicationFull(size_t receipts, uint64_t first, uint64_t next) {
  return receipts >= kMaxFlights || next - first > kUnpublishedBytes;
}

// The first receipt is mandatory. Only append already confirmed neighbors
// from its own stream. An unrelated shard has an independent FIFO.
template <class Iterator>
size_t ConfirmedPrefix(Iterator first, Iterator last) {
  const auto& head = *first->flight;
  const auto& start = head.batch;
  size_t count = 1, blocks = start.blocks.size();
  if (blocks >= direct::AlignedBatch::kPublishBlocks) return 1;
  auto end = start.End();
  for (auto it = first; ++it != last;) {
    if (it->key != first->key) continue;
    const auto& flight = *it->flight;
    const auto& b = flight.batch;
    if (b.id != start.id || b.begin != end || b.blocks.empty() ||
        blocks + b.blocks.size() > direct::AlignedBatch::kPublishBlocks || (count == 1 && !head.sync.Confirmed(end)) ||
        !flight.sync.Confirmed(b.End()))
      break;
    end = b.End();
    blocks += b.blocks.size();
    ++count;
  }
  return count;
}
}  // namespace neofs::sdk::internal
