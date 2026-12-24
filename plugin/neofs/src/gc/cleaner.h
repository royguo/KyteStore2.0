#pragma once

#include "format/reader_proof.h"
#include "gc/policy.h"
#include "index/files.h"

namespace neofs::gc {
Status VerifyCatalog(Journal&, const Config&);

// Owned by the shard FIFO. All fields are disposable hints. A restart can
// resume at zero because every relocation checks its exact forward address.
struct DiscardPlan {
  std::vector<kytestore::BlobRange> ranges;  // Exact, immutable intervals from this victim's checkpoint.
  uint64_t bytes = 0;        // Union length of these disjoint intervals, including previously confirmed holes.
  uint64_t selected_ms = 0;  // Monotonic time of the maintenance turn that selected these intervals.
  bool published = false;    // Only AfterCommit can authorize the destructive RPC.
};
struct Scan {
  Observation writer{};      // Last observed growth of the foreground writer.
  Position cursor;           // Next catalog window, empty at the start of a pass.
  uint64_t observed = 0;     // Invalidation epoch at the start of this pass.
  bool clean = false;        // Completed an empty pass in this epoch.
  bool found = false;        // Any candidate or deferred writer in this pass.
  bool another = false;      // Several eligible victims can share a checkpoint.
  SegmentId victim{};        // One sealed Data Blob selected for discard or relocation.
  uint64_t retry_ms = 0;     // Resume range submissions after an MS failure at the normal maintenance cadence.
  DiscardPlan discard;       // Empty on the ordinary relocation path.
  uint64_t offset = 0;       // Next reverse record to inspect.
  uint64_t buffered_at = 0;  // Source offset of immutable read-ahead.
  std::string buffer;        // At most one bounded window from this victim.
  bool More() const { return victim.low || cursor.rank || !cursor.name.empty() || another; }
};
struct Retirements {
  uint64_t blobs = 0;  // Count of dropped catalog rows covered by the same barrier.
  uint64_t bytes = 0;  // Remaining stored bytes including obsolete records.
};
struct Progress {
  Scan scan;                    // Replaceable position and read cache.
  Retirements staged;           // In the private edit, awaiting journal durability.
  uint64_t staged_discard = 0;  // Newly acknowledged bytes pending this turn's WAL commit.
  Retirements pending;          // Durable, awaiting a fenced checkpoint. Recovery sweeps from the new head.
  bool flush = false;           // End of a pass or the last candidate in a window.
};

// Step borrows the owner's storage for a single turn. AfterCommit must also
// run on ordinary rotations, which can publish pending retirements for free.
Status Step(Progress&, const Config&, Journal&, DataLog&, bool force, uint64_t now_ms, ChangedInodes* moved);
Status AfterCommit(Progress&, Journal&, bool rotated);
}  // namespace neofs::gc
