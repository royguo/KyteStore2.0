#pragma once

#include "sdk/io/batch.h"

namespace neofs::sdk::internal {
inline bool ValidRangeReply(const BatchResult& item, uint64_t offset, uint32_t length) {
  const auto size = item.entry.size;
  const auto expected = offset >= size ? 0 : std::min<uint64_t>(length, size - offset);
  return item.entry.inode && !item.entry.directory && item.data.size() == expected;
}

// The namespace owner has resolved these regular files to stable IDs. Validate
// every attribute before replacing a single slot with an inode owner's reply.
inline Request Inodes(Op op, std::span<const size_t> slots, auto entry, auto range) {
  Request direct{op, entry(slots.front()).inode};
  direct.direct = true;
  direct.batch.reserve(slots.size());
  for (auto i : slots) {
    Encoder e;
    e.U64(entry(i).inode);
    if (entry(i).directory) e.U8(1);
    direct.batch.push_back({std::move(e.bytes), range(i)});
  }
  return direct;
}
inline Status CheckInodes(const Request& direct, std::span<const size_t> slots, auto entry, const Reply& reply) {
  const auto op = direct.op;
  if (reply.results.size() != slots.size()) return Error(KYTESTORE_PROTOCOL_ERROR);
  for (size_t i = 0; i < slots.size(); ++i) {
    const auto& item = reply.results[i];
    if (!item.status.ok()) continue;
    if (item.entry.inode != entry(slots[i]).inode || item.entry.directory != entry(slots[i]).directory ||
        (op == Op::Lookup && !item.data.empty()) || (op == Op::Read && item.entry.size != item.data.size()))
      return Error(KYTESTORE_PROTOCOL_ERROR);
    if (op == Op::ReadRanges) {
      uint64_t offset;
      uint32_t length;
      if (!DecodeRangeSpec(direct.batch[i].data, offset, length) || !ValidRangeReply(item, offset, length))
        return Error(KYTESTORE_PROTOCOL_ERROR);
    }
  }
  return {};
}

inline Status FetchInodes(Op op, std::span<const size_t> slots, auto entry, auto range, auto send, Reply& reply) {
  auto direct = Inodes(op, slots, entry, range);
  auto s = send(direct, reply);
  return s.ok() ? CheckInodes(direct, slots, entry, reply) : s;
}

// All name RPCs have drained. Gather moved files across the entire unique-name
// window, including partial successes. A failed owner must never leave a zero-size
// placeholder looking successful. Copy duplicate results only after this pass.
inline Status CompleteReads(Op op, Dispatcher& workers, std::span<const Plan::Part> groups, size_t limit,
                            std::span<BatchResult> rows, auto send, std::span<const RangeInput> ranges = {}) {
  if (op == Op::ReadRanges && ranges.size() != rows.size()) return Error(KYTESTORE_INVALID_ARGUMENT);
  Plan owners;
  bool foreign = false;
  for (const auto& group : groups) {
    for (auto i : group.indices) {
      const auto& row = rows[i];
      auto home = static_cast<uint16_t>(row.entry.inode);
      if (row.status.ok() && (!row.entry.directory || op == Op::Lookup) && home != group.key) {
        owners.Add(home, i);
        foreign = true;
      }
    }
  }
  if (!foreign) return {};
  // Inode table keys are ordered by number. Keep adjacent rows in one frame when possible.
  owners.SortSplitGroups(limit, [&](size_t a, size_t b) { return rows[a].entry.inode < rows[b].entry.inode; });
  const bool positioned = op == Op::ReadRanges;
  const auto parts = positioned ? owners.Split(limit, kRangeReplyBytes, [&](size_t i) { return ranges[i].length; })
                                : owners.Split(limit);
  auto entry = [&](size_t i) -> const Entry& { return rows[i].entry; };
  auto range = [&](size_t i) { return positioned ? RangeSpec(ranges[i].offset, ranges[i].length) : std::string{}; };
  return workers.Read(
      parts, [&](const auto& part) { return Inodes(op, part.indices, entry, range); }, send,
      [&](const Plan::Part& part, Request& direct, Status s, Reply& reply) {
        if (s.ok()) s = CheckInodes(direct, part.indices, entry, reply);
        for (size_t i = 0; i < part.indices.size(); ++i) {
          auto& target = rows[part.indices[i]];
          if (!s.ok())
            target = {s, {}, {}};
          else if (!reply.results[i].status.ok())
            target = std::move(reply.results[i]);
          else {
            target.entry.CopyAttributes(reply.results[i].entry);
            target.data = std::move(reply.results[i].data);
          }
        }
        return s;
      });
}
}  // namespace neofs::sdk::internal
