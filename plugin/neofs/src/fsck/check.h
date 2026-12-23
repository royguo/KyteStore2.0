#pragma once

#include <memory>
#include <set>

#include "storage/segment.h"

namespace neofs::fsck {
// All inputs are read-only. An active owner must return BUSY. The fence
// detects a mount and release even if it published exactly the same head.
struct Anchor {
  uint64_t fence = 0;
  SegmentId head;
  uint64_t length = 0;  // Entire published EOF, including the WAL.
  bool operator==(const Anchor&) const = default;
};
class Source {
 public:
  virtual ~Source() = default;
  // Record fence and head before checking the referenced Blob, including on Stat errors.
  virtual Status Inspect(uint16_t shard, Anchor& out) = 0;
  virtual Status Inventory(uint16_t shard, std::set<SegmentId>& out) = 0;
  virtual Status Open(SegmentId id, std::unique_ptr<Segment>& reader) = 0;
};

enum class Result { Clean, Corrupt, Incomplete, RecoveryRequired };
struct Report {
  Result result = Result::Incomplete;
  Status status;
  const char* stage = "inspect";
  uint16_t shard = 0;
  Inode inode = 0;  // First failure only. Never log path components or payloads.
  SegmentId blob;
  uint64_t offset = 0;
  uint64_t checked = 0, files = 0, directories = 1, names = 0, extents = 0, records = 0;
  uint64_t meta_blobs = 0, data_blobs = 0, streams = 0, unpublished_records = 0;
  uint64_t transactions = 0, retired = 0, counter_drift = 0, candidates = 0;
  SegmentId candidate;  // First unreachable allocation, possibly a preallocation. Never delete it.
  uint64_t scratch_segments = 0;
};

// Bound the cross-shard link census independently of the per-shard page cache.
// Insufficient budget is an incomplete scan, never a partial success.
Report Check(Source&, Config, uint64_t max_inodes);
}  // namespace neofs::fsck
