#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "kytestore/c/io_limits.h"
#include "kytestore/chunk_options.h"

namespace kytestore::blob {
class BlobWritePlanner {
 public:
  // Only an explicit pre-admission rejection has neither a disk incarnation nor an observed EOF.
  // Never replay an unknown outcome, including a lost response whose underlying cause was Busy.
  // Five delays, 1..16 ms, cap the extra wait on a saturated target at 31 ms per column.
  static constexpr uint64_t AdmissionBackoffUs(kytestore_status_t code, const kytestore_append_info_t& reply,
                                               unsigned attempt) {
    if (code != KYTESTORE_BUSY || !reply.server_replied || reply.cause_code || reply.unique_id ||
        reply.observed_eof != UINT64_MAX || reply.assigned_offset != UINT64_MAX || attempt >= 5)
      return 0;
    return 1000ULL << attempt;
  }
  // Select complete stripes already available in this Append and group. One also selects the regular tail path.
  static constexpr unsigned Stripes(uint64_t group_bytes, uint32_t stripe_bytes, uint32_t packet_bytes,
                                    uint32_t batch_bytes, size_t cached_tail, uint64_t group_eof) noexcept {
    const auto available = std::min<uint64_t>(group_bytes, batch_bytes);
    if (cached_tail || !stripe_bytes || available < 2ULL * stripe_bytes || !packet_bytes ||
        packet_bytes > KYTESTORE_CHUNK_IO_LIMIT / 2 || group_eof % stripe_bytes)
      return 1;
    // Each stripe adds one scatter segment and one packet to each column's physical Append.
    return std::min<uint64_t>(
        {available / stripe_bytes, ChunkSdkOptions::kMaxAppendBatch, KYTESTORE_CHUNK_IO_LIMIT / packet_bytes});
  }
};
}  // namespace kytestore::blob
