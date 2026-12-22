#include "storage/journal.h"

namespace neofs {
Status Journal::Recover(Parents& parents, PublishedPrefix expected, std::function<Status()> verify) {
  if (!config_.read_window || config_.read_window > kMaxBatch || !config_.segments || config_.segments > kMaxSegments ||
      config_.capacity < 32768 || config_.capacity > KYTESTORE_BLOB_MAX_CAPACITY_BYTES)
    return Error(KYTESTORE_INVALID_ARGUMENT);
  auto start = Micros();
  std::unique_ptr<Segment> previous;
  if (auto s = backend_.Previous(previous); !s.ok()) return s;
  if (expected.head.low && (!previous || previous->Id() != expected.head || previous->Size() < expected.length))
    return Corrupt();
  rows_ = std::make_unique<metadata::Index>(config_, backend_, stats_, blobs, std::move(previous));
  if (auto s = rows_->Open(parents, next_, inodes, expected.length); !s.ok()) return s;
  if (verify)
    if (auto s = verify(); !s.ok()) return s;
  if (auto s = rows_->Activate(); !s.ok()) return s;
  stats_.recovery_us = Micros() - start;
  return {};
}

Status Journal::Commit(uint32_t mutations, WriteGroup* data) {
  // A recoverable metadata frame must never reference an unpublished data tail.
  if (data) {
    if (auto s = data->Wait(); !s.ok()) return s;
  }
  return Rows().Commit(next_, inodes, mutations);
}
}  // namespace neofs
