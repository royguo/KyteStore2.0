#pragma once

#include <array>
#include <optional>
#include <span>
#include <vector>

#include "chunkserver/io/read_merge_planner.h"
#include "chunkserver/local_chunk.h"
#include "protocol/multi_read_chunk.h"

namespace kyte::v2::local {
// One validated sparse read on one owner. Run each job exactly once, join, then Finish before inspecting results.
// The generation pin ends at Finish. The allocation and tail snapshots remain live through the last reply byte.
class BatchReader {
  using Frame = kytestore::wire::MultiReadFrame;
  using Run = ReadMergePlanner::Run;

 public:
  struct Stats {
    size_t saved_ios = 0;      // Independent commands minus planned commands, before any retries.
    size_t shared_pages = 0;   // Repeated physical pages eliminated across logical ranges.
    size_t hole_pages = 0;     // Extra physical pages in the plan, excluded from all replies.
    size_t split_retries = 0;  // Merged commands retried once on smaller constituent intervals.
  };
  static size_t Workspace(size_t count, size_t bytes, const ReadMergeOptions& options);
  Result Prepare(LocalChunkStore& store, uint64_t id, uint64_t uid, std::span<const Frame::Range> ranges,
                 const ReadMergeOptions& options, IoTrace* trace, IoDeadline deadline);
  size_t Jobs() const { return runs_.size() + ranges_.size() - merged_; }
  void Execute(size_t job) noexcept;
  void Finish();
  Code Status(size_t i) const { return ranges_state_[i].code; }
  size_t Pages(size_t i) const { return ranges_state_[i].count; }
  std::string_view Payload(size_t i, size_t page) const;
  const Stats& Counters() const { return stats_; }

 private:
  struct RangeState {
    size_t first = 0;                       // Index into the unique page list for a planned range.
    size_t count = 0;                       // Physical pages intersecting this logical range.
    Code code = Code::kInternal;            // Published after IO, sequence and generation checks.
    LocalChunkStore::ReadPagesLoan loan{};  // Optional DMA slice for an independent range.
    ChunkBuffer buffer;                     // Independent read result, including any mutable tail snapshot.
  };
  struct Location {
    size_t position;     // Physical page position in arena_, including padding at DMA block boundaries.
    size_t retry_group;  // Original range index, or kMaxRanges + page index for a shared boundary page.
    Code code;           // IO and physical page validation result shared by every consumer.
  };
  void Plan(const ReadMergeOptions& options);
  Result Allocate();
  LocalChunkStore::ReadPagesLoan Slice(size_t offset, size_t count);
  Result Submit(size_t begin, size_t count);
  void Complete(size_t begin, size_t end, Result result);
  void ReadRun(Run run);
  Code VerifyRange(size_t i);

  LocalChunkStore* store_ = nullptr;             // Storage owner, borrowed for the IO phase.
  uint64_t id_ = 0, uid_ = 0;                    // Chunk and required incarnation from the validated request.
  std::span<const Frame::Range> ranges_;         // Caller-owned sorted non-overlapping intervals until send completes.
  IoTrace* trace_ = nullptr;                     // Optional per-request counters on the same scheduler.
  IoDeadline deadline_;                          // Original deadline, shared by all commands and retries.
  ChunkState state_;                             // Snapshot of the incarnation used for historical pages.
  std::optional<LocalChunkStore::ReadPin> pin_;  // Prevent reclamation across cooperative waits.
  size_t merged_ = 0;                // Length of the eligible prefix. All later ranges use the ordinary read path.
  std::vector<uint64_t> pages_;      // Sorted unique physical page numbers within the pinned object.
  std::vector<Location> locations_;  // One destination and validation result per requested page.
  std::vector<Run> runs_;            // Non-overlapping commands over the unique page list.
  Stats stats_;                      // Aggregated by the owner after all cooperative jobs have joined.
  ChunkBuffer arena_;                // Owns all page slices, including gaps that never enter the response.
  std::array<RangeState, Frame::kMaxRanges> ranges_state_;  // Indexed in original request order.
};
}  // namespace kyte::v2::local
