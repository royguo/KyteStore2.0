#pragma once
#include <atomic>
#include <functional>

#include "codec.h"
#include "components/batch_index.h"
#include "sdk/io/lookup.h"

namespace neofs::sdk::internal {
// Validate a direct read before publishing the bytes or advancing a
// sequential position. An owner can return a short read, never a redirect.
inline bool ValidHandleRead(const Request& request, const Reply& reply) {
  return reply.entries.empty() && reply.results.empty() && !reply.more && reply.data.size() <= request.limit &&
         request.destination <= INT64_MAX - reply.data.size();
}

// The owner observed the position and EOF together. Check both before
// changing the shared cursor. Only a hole can be located exactly at EOF.
inline Status DecodeSeekResult(std::string_view bytes, uint64_t offset, SeekWhence whence, uint64_t& result) {
  Decoder d(bytes);
  const auto found = d.U64(), end = d.U64();
  if (!d.Done() || found < offset || end > INT64_MAX || offset >= end || found > end ||
      (found == end && whence == SeekWhence::kData))
    return Error(KYTESTORE_PROTOCOL_ERROR);
  result = found;
  return {};
}

// The response is positional, including failed and repeated opens. Check
// the original request descriptors so that no name lookup or redirect can
// accidentally substitute a new inode after unlink or replacement.
inline Status CheckHandleRanges(const Request& request, const Reply& reply) {
  if (reply.results.size() != request.batch.size() || !reply.entries.empty() || !reply.data.empty() || reply.more)
    return Error(KYTESTORE_PROTOCOL_ERROR);
  for (size_t i = 0; i < reply.results.size(); ++i) {
    const auto& row = reply.results[i];
    if (!row.status.ok()) continue;  // DecodeReply already requires an empty error row.
    const auto& input = request.batch[i];
    OpenToken handle;
    uint64_t offset;
    uint32_t length;
    if (!DecodeHandle(input.name, handle) || handle.inode != row.entry.inode ||
        !DecodeRangeSpec(input.data, offset, length) || !ValidRangeReply(row, offset, length))
      return Error(KYTESTORE_PROTOCOL_ERROR);
  }
  return {};
}

// Repeated requests still consume separate caller-owned output slots.
inline Status RangeBudget(std::span<const RangeInput> ranges, size_t& bytes) {
  bytes = 0;
  if (ranges.empty() || ranges.size() > kMaxReadBatch) return Error(KYTESTORE_INVALID_ARGUMENT);
  for (const auto& r : ranges) {
    if (!ValidName(r.name) || r.offset > INT64_MAX) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (r.length > kMaxRangeBytes || (bytes += r.length) > kMaxReadBatch * kMaxFileBytes)
      return Error(KYTESTORE_REQUEST_TOO_LARGE);
  }
  return {};
}
inline Status RangeBudget(Inode parent, uint16_t shards, std::span<const RangeInput> ranges, size_t& bytes) {
  if (!shards || !ValidDirectory(parent, shards)) return Error(KYTESTORE_INVALID_ARGUMENT);
  return RangeBudget(ranges, bytes);
}
// The caller validates the complete window and acquires its budget first.
// Duplicate requests share a result only when all three fields agree.
inline Status ReadRanges(Dispatcher& batches, Inode parent, uint16_t shards, std::span<const RangeInput> ranges,
                         std::vector<BatchResult>& out, std::atomic<uint64_t>& duplicates, size_t limit, auto call) {
  Plan plan;
  components::BatchIndex unique(ranges.size());
  std::vector<std::pair<size_t, size_t>> copies;
  for (size_t i = 0; i < ranges.size(); ++i) {
    auto& r = ranges[i];
    auto hash = std::hash<std::string_view>{}(r.name);
    hash ^= r.offset + (hash << 6) + (hash >> 2);
    hash ^= r.length + (hash << 6) + (hash >> 2);
    auto row = unique.First(hash, [&](size_t j) {
      const auto& prior = ranges[j];
      return r.offset == prior.offset && r.length == prior.length && r.name == prior.name;
    });
    if (row != i)
      copies.emplace_back(i, row);
    else
      plan.Add(Route(parent, r.name, shards), i);
  }
  duplicates += copies.size();
  auto groups = plan.Split(limit, kRangeReplyBytes, [&](size_t i) { return ranges[i].length; });
  if (groups.empty()) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  std::vector<BatchResult> ordered(ranges.size());
  auto result = batches.Read(
      groups,
      [&](const auto& part) {
        Request r{Op::ReadRanges, parent};
        r.batch.reserve(part.indices.size());
        for (auto i : part.indices) r.batch.push_back({ranges[i].name, RangeSpec(ranges[i].offset, ranges[i].length)});
        return r;
      },
      call,
      [&](const auto& part, Request&, Status s, Reply& reply) {
        if (s.ok() && reply.results.size() != part.indices.size()) s = Error(KYTESTORE_PROTOCOL_ERROR);
        for (size_t i = 0; s.ok() && i < part.indices.size(); ++i) {
          const auto& item = reply.results[i];
          if (!item.status.ok()) continue;
          const auto& spec = ranges[part.indices[i]];
          if (!ValidRangeReply(item, spec.offset, spec.length)) s = Error(KYTESTORE_PROTOCOL_ERROR);
        }
        for (size_t i = 0; i < part.indices.size(); ++i) {
          auto pos = part.indices[i];
          if (!s.ok())
            ordered[pos].status = s;
          else {
            ordered[pos] = std::move(reply.results[i]);
            if (ordered[pos].status.ok()) ordered[pos].entry.name = ranges[pos].name;
          }
        }
        return s;
      });
  if (shards > 1) {
    auto done = CompleteReads(Op::ReadRanges, batches, groups, limit, ordered, call, ranges);
    if (result.ok()) result = std::move(done);
  }
  for (auto [to, from] : copies) ordered[to] = ordered[from];
  out = std::move(ordered);
  return result;
}
}  // namespace neofs::sdk::internal
