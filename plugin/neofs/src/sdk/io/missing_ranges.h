#pragma once

#include <algorithm>

#include "protocol.h"

namespace neofs::sdk::internal {
// One async group of independent positioned reads. Keep each row whole.
// In particular a partly cached row must never mix physical revisions.
struct MissingRanges {
  std::vector<uint16_t> rows;  // Request positions in the smaller owner lookup.

  Request Select(const Request& all) const {
    Request result{Op::ReadRanges};
    result.direct = result.handle_ranges = true;
    result.batch.reserve(rows.size());
    for (auto i : rows) result.batch.push_back(all.batch[i]);
    return result;
  }

  // Valid only when both snapshots identify the same NM head AND offset.
  // A newer head, an inline reply or incomplete proof requires a fresh read
  // of the entire group, including its original handle checks.
  Status Join(Reply& local, Reply& remote) const {
    if (remote.results.size() != rows.size() || !remote.entries.empty() || !remote.data.empty() || remote.more)
      return Error(KYTESTORE_PROTOCOL_ERROR);
    if (local.mapping_proof.empty() || remote.mapping_proof != local.mapping_proof) return Error(KYTESTORE_CONFLICT);
    for (size_t i = 0; i < rows.size(); ++i)
      if (rows[i] >= local.results.size() || (i && rows[i] <= rows[i - 1])) return Error(KYTESTORE_PROTOCOL_ERROR);
    for (auto& x : remote.extents) {
      if (x.row >= rows.size()) return Error(KYTESTORE_PROTOCOL_ERROR);
      x.row = rows[x.row];
    }
    for (size_t i = 0; i < rows.size(); ++i) local.results[rows[i]] = std::move(remote.results[i]);
    remote.results = std::move(local.results);
    auto before = remote.extents.size();
    remote.extents.insert(remote.extents.end(), local.extents.begin(), local.extents.end());
    std::inplace_merge(remote.extents.begin(), remote.extents.begin() + before, remote.extents.end(),
                       [](const auto& a, const auto& b) { return a.row < b.row; });
    return {};
  }
};
}  // namespace neofs::sdk::internal
