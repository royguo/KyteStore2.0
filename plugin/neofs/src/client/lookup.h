#pragma once

#include "client/batch.h"

namespace neofs::client {
// The namespace owner has resolved these regular files to stable IDs. Validate
// every attribute before replacing a single slot with an inode owner's reply.
inline Status FetchInodes(Op op, std::span<const size_t> slots, auto entry, auto range, auto send, Reply& reply) {
  Request direct{op, entry(slots.front()).inode};
  direct.direct = true;
  direct.batch.reserve(slots.size());
  for (auto i : slots) {
    Encoder e;
    e.U64(entry(i).inode);
    direct.batch.push_back({std::move(e.bytes), range(i)});
  }
  auto s = send(direct, reply);
  if (!s.ok()) return s;
  if (reply.results.size() != slots.size()) return Error(KYTESTORE_PROTOCOL_ERROR);
  for (size_t i = 0; i < slots.size(); ++i) {
    const auto& item = reply.results[i];
    if (item.status.ok() &&
        (item.entry.inode != entry(slots[i]).inode || item.entry.directory || (op == Op::Lookup && !item.data.empty())))
      return Error(KYTESTORE_PROTOCOL_ERROR);
  }
  return {};
}

// All name RPCs have drained. Gather moved files across the entire unique-name
// window, including partial successes. A failed owner must never leave a zero-size
// placeholder looking successful. Copy duplicate results only after this pass.
inline Status CompleteLookups(Dispatcher& workers, std::span<const Plan::Part> groups, size_t limit,
                              std::span<BatchResult> rows, auto send) {
  Plan owners;
  bool foreign = false;
  for (const auto& group : groups) {
    for (auto i : group.indices) {
      const auto& row = rows[i];
      auto home = static_cast<uint16_t>(row.entry.inode);
      if (row.status.ok() && !row.entry.directory && home != group.key) {
        owners.Add(home, i);
        foreign = true;
      }
    }
  }
  if (!foreign) return {};
  // Inode table keys are ordered by number. Keep adjacent rows in one frame when possible.
  owners.SortSplitGroups(limit, [&](size_t a, size_t b) { return rows[a].entry.inode < rows[b].entry.inode; });
  const auto parts = owners.Split(limit);
  return workers.Run(parts, [&](const Plan::Part& part) {
    Reply reply;
    auto s = FetchInodes(
        Op::Lookup, part.indices, [&](size_t i) -> const Entry& { return rows[i].entry; },
        [](size_t) { return std::string{}; }, [&](const Request& req, Reply& out) { return send(part.key, req, out); },
        reply);
    for (size_t i = 0; i < part.indices.size(); ++i) {
      auto& target = rows[part.indices[i]];
      if (!s.ok())
        target = {s, {}, {}};
      else if (!reply.results[i].status.ok())
        target = std::move(reply.results[i]);
      else
        target.entry.size = reply.results[i].entry.size;
    }
    return s;
  });
}
}  // namespace neofs::client
