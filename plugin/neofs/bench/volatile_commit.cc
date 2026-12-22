// Linked exclusively into neofs_nm_index_trial. The guarded local
// backend (volatile_head.cc) cannot publish a persistent shard head.
#include "storage/tree/index.h"

namespace neofs::metadata {
Status Index::Commit(uint64_t, InodeUsage, uint32_t mutations) {
  if (group_.Changes().empty()) return {};
  // Retain the immutable overlay instead of serializing a WAL frame.
  // Never evict a dirty leaf in this non-recoverable diagnostic.
  kytestore::tree::ReadView pending;
  if (auto s = Visible(pending); !s.ok()) return s;
  const auto budget = uint64_t(config_.cache_pages) * kPageBytes - ContentBudget(config_);
  if (pending.DirtyBytes() > budget) return Error(KYTESTORE_NO_SPACE);
  group_ = {};
  applied_ = pending_bytes_ = 0;
  catalog_.clear();
  stream_changes_.clear();
  stats_.mutations += mutations;
  return {};
}
}  // namespace neofs::metadata
