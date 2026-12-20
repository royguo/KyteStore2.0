#pragma once
#include <cstdint>

#include "protocol/chunk_rpc.h"

namespace kytestore::wire {
// BindTarget: optional versioned TCP capability in the otherwise unused UniqueId
// request word and Offset response word. The normal frame CRC covers both.
struct RtcRoute {
  static constexpr unsigned kMaxWorkers = 64;
  static constexpr unsigned kMaxPartitions = 256;
  static constexpr uint64_t kVersion = 0x4b59520200000000ULL;
  unsigned workers = 1;     // Zero for discovery.
  unsigned index = 0;       // Destination RTC, fixed at bind.
  unsigned partitions = 1;  // Fixed on-disk hash domain, independent of CPU count.
  uint64_t Encode() const { return kVersion | uint64_t(partitions) << 16 | uint64_t(workers) << 8 | index; }
  static bool Decode(uint64_t word, RtcRoute& out) {
    if ((word & ~0xffffffffULL) != kVersion) return false;
    RtcRoute r{unsigned(word >> 8) & 255, unsigned(word & 255), unsigned(word >> 16) & 65535};
    if (r.workers > kMaxWorkers || r.partitions > kMaxPartitions ||
        (!r.workers ? r.index || r.partitions : r.index >= r.workers || r.partitions < r.workers))
      return false;
    out = r;
    return true;
  }
  static bool Data(Operation op) {
    return op == Operation::Read || op == Operation::MultiReadChunk || op == Operation::Append;
  }
  unsigned Partition(uint64_t id) const { return ForChunk(id, partitions); }
  unsigned Owner(Operation op, uint64_t id) const {
    return op == Operation::Inventory || workers <= 1 ? 0 : Partition(id) % workers;
  }
  // A single Chunk stays on one RTC, even if its physical incarnation changes.
  static unsigned ForChunk(uint64_t id, unsigned count) {
    if (count <= 1 || !id) return 0;
    id ^= id >> 33;
    id *= 0xff51afd7ed558ccdULL;
    id ^= id >> 33;
    id *= 0xc4ceb9fe1a85ec53ULL;
    id ^= id >> 33;
    return id % count;
  }
};
}  // namespace kytestore::wire
