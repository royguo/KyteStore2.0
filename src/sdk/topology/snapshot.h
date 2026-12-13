#pragma once
#include <algorithm>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "kytestore/c/topology.h"

namespace kytestore::blob::topology_api {
// Keep one ownership contract for direct Coordinator lists and copies of immutable peer routes.
inline void Export(const std::vector<kytestore_topology_member_t>& rows, const std::vector<std::string>& bitmaps,
                   kytestore_topology_snapshot_t* snapshot) {
  if (rows.empty()) return;
  auto members = std::make_unique<kytestore_topology_member_t[]>(rows.size());
  std::copy(rows.begin(), rows.end(), members.get());
  auto masks = std::make_unique<kytestore_blob_string_view_t[]>(rows.size());
  size_t bytes = 0;
  for (const auto& mask : bitmaps) bytes += mask.size();
  auto storage = std::make_unique<char[]>(bytes);
  size_t offset = 0;
  for (size_t i = 0; i < bitmaps.size(); ++i) {
    const auto& mask = bitmaps[i];
    masks[i] = {storage.get() + offset, mask.size()};
    std::memcpy(storage.get() + offset, mask.data(), mask.size());
    offset += mask.size();
  }
  *snapshot = {rows.size(), members.release(), masks.release()};
  storage.release();  // All masks share one allocation owned by the first view.
}
}  // namespace kytestore::blob::topology_api
