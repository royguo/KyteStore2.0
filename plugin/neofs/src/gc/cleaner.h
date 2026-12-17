#pragma once
#include "index/files.h"

namespace neofs {
Status VerifyCatalog(Journal&, const Config&);

// The cursor is only a hint. Reopening the shard may revisit old records.
// Exact forward addresses protect against both replay and intervening writes.
class Cleaner {
 public:
  Status Step(const Config&, Journal&, DataLog&, bool force, uint64_t now_ms);
  Status AfterCommit(Journal&, bool rotated);
  bool More() const { return victim_.low || cursor_.rank || !cursor_.name.empty() || another_; }

 private:
  Status Pick(Journal&, bool force, SegmentId active, uint64_t now_ms);
  bool Growing(SegmentId id, uint64_t end, uint64_t now_ms);
  Status Move(const Config&, Tables&, DataLog&, std::string_view, uint64_t& scanned, uint64_t& copied);
  SegmentId growing_{};          // Only the current writer can grow, never a sealed victim.
  uint64_t high_water_ = 0;      // Committed end when the growing Blob was last considered.
  uint64_t observed_ms_ = 0;     // An unchanged end can be reclaimed on an idle tick.
  SegmentId victim_{};           // Closed Data Blob, owned exclusively by this shard.
  uint64_t offset_ = 0;          // First unchecked reverse record.
  std::vector<SegmentId> dead_;  // Drop a bounded group of fully dead segments per publication.
  Position cursor_;              // Resume catalog scans without pinning the directory.
  uint64_t observed_ = 0;        // Invalidation count at the beginning of this catalog pass.
  bool clean_ = false;           // Last full pass observed no candidates. Discarded on recovery.
  bool found_ = false;           // An earlier window of the current catalog pass found a candidate.
  bool another_ = false;         // Several eligible victims in this window can share a checkpoint.
  bool flush_ = false;           // No work left in this pass, drain any pending retirements.
  uint64_t buffered_at_ = 0;     // Offset of immutable read-ahead in the current sealed victim.
  std::string buffer_;           // At most one GC read. Reverse addresses are revalidated on every visit.
  uint32_t retiring_ = 0;        // Catalog removal awaits a fenced checkpoint.
};
}  // namespace neofs
