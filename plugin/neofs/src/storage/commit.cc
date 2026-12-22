#include "storage/tree/index.h"

namespace neofs::metadata {
Status Index::Commit(uint64_t next, InodeUsage usage, uint32_t mutations) {
  if (group_.Changes().empty()) return {};
  Encoder e;
  e.U64(next);
  e.U64(usage.files);
  e.U64(usage.bytes);
  e.U64(usage.bytes >> 64);
  group_.Put(std::string(1, kState), std::move(e.bytes));
  // A pre-commit checkpoint must protect BOTH states. A retired SDK
  // grant can already have left the volatile manager at this point.
  store_->Protect(catalog_, stream_changes_);
  view_.reset();
  if (stats_.tail_bytes + pending_bytes_ + 128 > config_.capacity) {
    if (auto s = tree_->Checkpoint(); !s.ok()) return s;
    if (stats_.tail_bytes + pending_bytes_ + 128 > config_.capacity) return Error(KYTESTORE_NO_SPACE);
  }
  if (auto s = tree_->Commit(group_); !s.ok()) return s;
  group_ = {};
  applied_ = pending_bytes_ = 0;
  catalog_.clear();
  stream_changes_.clear();
  stats_.mutations += mutations;
  Observe();
  return {};
}
}  // namespace neofs::metadata
