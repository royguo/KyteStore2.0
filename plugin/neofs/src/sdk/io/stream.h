#pragma once

#include <optional>

#include "sdk/io/ranges.h"

namespace neofs::sdk::internal {
// Per-RPC checks cannot detect a handoff between two successful slices.
// Keep the result private until all slices share one READY grant. Never
// replay the operation here: a failure may come from a writer flush.
inline Status ReadUnderGrant(auto fence, auto read) {
  const auto before = fence();
  if (!before) return Error(KYTESTORE_UNAVAILABLE);
  auto s = read();
  if (!s.ok()) return s;
  return before == fence() ? Status{} : Error(KYTESTORE_UNAVAILABLE);
}

// Only read bytes the caller requested. Combine up to one reply of
// full-sized slices. Preserve an explicitly smaller stream buffer and
// downgrade to point IO when the owner lacks handle batches.
template <typename Read, typename Batch>
Status ReadStream(OpenToken key, uint64_t start, size_t length, std::string& out, uint32_t limit, size_t slots,
                  Read read, Batch batch) {
  if (!limit) return Error(KYTESTORE_INVALID_ARGUMENT);
  limit = std::min(limit, kMaxRangeBytes);
  if (length <= limit) return read(start, length, out);
  if (start > INT64_MAX || length > INT64_MAX - start) return Error(KYTESTORE_INVALID_ARGUMENT);
  slots = limit < kMaxRangeBytes ? 1 : std::min<size_t>(slots, kRangeReplyBytes / kMaxRangeBytes);
  std::string result;
  // Commit to the caller only after a complete read or clean short EOF.
  // Never reserve the full length of an untrusted request up front.
  while (result.size() < length) {
    const auto pos = start + result.size();
    const auto left = length - result.size();
    if (slots < 2 || left <= limit) {
      const auto n = std::min<size_t>(left, limit);
      std::string part;
      auto s = read(pos, n, part);
      if (!s.ok()) return s;
      result.append(part);
      if (part.size() < n) break;
      continue;
    }
    Request req{Op::ReadRanges};
    req.direct = req.handle_ranges = true;
    const auto handle = EncodeHandle(key);
    const auto bytes = std::min(left, slots * limit);
    req.batch.reserve((bytes + limit - 1) / limit);
    for (size_t i = 0; i < bytes; i += limit)
      req.batch.emplace_back(handle, RangeSpec(pos + i, std::min<size_t>(limit, bytes - i)));
    Reply reply;
    // An empty result means local admission declined the larger
    // reservation before dispatch. A real BUSY from the owner is final.
    std::optional<Status> sent = batch(req, bytes, reply);
    if (!sent || sent->code == KYTESTORE_UNSUPPORTED) {
      slots = 1;
      continue;
    }
    if (!sent->ok()) return *sent;
    auto s = CheckHandleRanges(req, reply);
    if (!s.ok()) return s;
    const auto before = result.size();
    const auto size = reply.results.front().entry.size;
    if (!before && size > pos) result.reserve(std::min<uint64_t>(size - pos, bytes));
    for (const auto& row : reply.results) {
      if (!row.status.ok()) return row.status;
      // These slices are from a single inode in one owner FIFO group.
      if (row.entry.size != size) return Error(KYTESTORE_PROTOCOL_ERROR);
      result.append(row.data);
    }
    if (result.size() - before < bytes) break;
  }
  out.swap(result);
  return {};
}
}  // namespace neofs::sdk::internal
