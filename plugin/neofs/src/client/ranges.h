#pragma once
#include <atomic>
#include <tuple>

#include "client/batch.h"

namespace neofs::client {
// Repeated requests still consume separate caller-owned output slots.
inline Status RangeBudget(Inode parent, uint16_t shards, std::span<const RangeInput> ranges, size_t& bytes) {
  bytes = 0;
  if (!shards || !ValidDirectory(parent, shards) || ranges.empty() || ranges.size() > kMaxReadBatch)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  for (const auto& r : ranges) {
    if (!ValidName(r.name) || r.offset > INT64_MAX) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (r.length > kMaxRangeBytes || (bytes += r.length) > kMaxReadBatch * kMaxFileBytes)
      return Error(KYTESTORE_REQUEST_TOO_LARGE);
  }
  return {};
}
// The caller validates the complete window and acquires its budget first.
// Duplicate requests share a result only when all three fields agree.
inline Status ReadRanges(Dispatcher& batches, Inode parent, uint16_t shards, std::span<const RangeInput> ranges,
                         std::vector<BatchResult>& out, std::atomic<uint64_t>& duplicates, auto call) {
  Plan plan;
  std::map<std::tuple<std::string_view, uint64_t, uint32_t>, size_t> unique;
  std::vector<std::pair<size_t, size_t>> copies;
  for (size_t i = 0; i < ranges.size(); ++i) {
    auto& r = ranges[i];
    auto [row, added] = unique.try_emplace({r.name, r.offset, r.length}, i);
    if (!added)
      copies.emplace_back(i, row->second);
    else
      plan.Add(Route(parent, r.name, shards), i);
  }
  duplicates += copies.size();
  auto groups = plan.Split(kMaxBatch, kRangeReplyBytes, [&](size_t i) { return ranges[i].length; });
  if (groups.empty()) return Error(KYTESTORE_REQUEST_TOO_LARGE);
  std::vector<BatchResult> ordered(ranges.size());
  auto result = batches.Run(groups, [&](const auto& part) {
    Request r{Op::ReadRanges, parent};
    r.batch.reserve(part.indices.size());
    for (auto i : part.indices) r.batch.push_back({ranges[i].name, RangeSpec(ranges[i].offset, ranges[i].length)});
    Reply reply;
    auto s = call(part.key, r, reply);
    if (s.ok() && reply.results.size() != part.indices.size()) s = Error(KYTESTORE_PROTOCOL_ERROR);
    for (size_t i = 0; s.ok() && i < part.indices.size(); ++i) {
      const auto& item = reply.results[i];
      if (!item.status.ok()) continue;
      const auto& spec = ranges[part.indices[i]];
      auto size = item.entry.size;
      auto expected = spec.offset >= size ? 0 : std::min<uint64_t>(spec.length, size - spec.offset);
      if (!item.entry.inode || item.entry.directory || item.data.size() != expected)
        s = Error(KYTESTORE_PROTOCOL_ERROR);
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
  for (auto [to, from] : copies) ordered[to] = ordered[from];
  out = std::move(ordered);
  return result;
}
}  // namespace neofs::client
