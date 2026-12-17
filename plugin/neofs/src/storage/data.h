#pragma once

#include "components/segmented_cache.h"
#include "index/extent.h"
#include "index/tables.h"
#include "storage/usage.h"

namespace neofs {
struct BackPointer {
  Inode inode = 0;      // Original file identity, independent of the current name.
  uint64_t index = 0;   // Logical file block number.
  uint32_t length = 0;  // Stored data bytes following the header.
  void Append(Encoder& e) const;
  bool Decode(std::string_view bytes);
};
class DataLog {
 public:
  DataLog(const Config& config, Backend& backend, Journal& journal)
      : config_(config), backend_(backend), journal_(journal) {}
  // A rejected mutation can only roll back its own unsent suffix.
  enum class Stream { Foreground, Relocation };
  struct Mark {
    Stream stream;     // Only the selected writer can have an uncommitted suffix.
    size_t retained;   // Already queued cache entries for the last writer.
    size_t writers;    // Number of current and pending output handles.
    size_t bytes;      // Original buffered suffix on the final handle.
    BackPointer tail;  // Restore the previous layout hint with the unsent bytes.
  };
  BackPointer Tail(Stream stream) const;
  Mark Save(Stream stream = Stream::Foreground) const;
  void Rollback(Mark mark);
  struct Pending {
    Inode inode;             // Stable identity for reverse scanning.
    uint64_t index;          // Logical block.
    std::string_view bytes;  // Caller owns the input through AppendMany.
    Payload* address;        // Receives the new address before the inode is admitted.
    bool replaces = false;   // Address also holds the prior immutable record on entry.
  };
  Status AppendMany(Tables&, std::span<const Pending>, Stream = Stream::Foreground);
  Status Append(Tables& t, Inode id, uint64_t index, std::string_view bytes, Payload& ref);
  Status ReleaseMany(Tables& t, std::span<const FileExtent> refs);
  Status Read(std::span<ContentRead> requests);
  Status StartFlush(WriteGroup& writes);
  void Committed();
  Status Reader(SegmentId id, Segment*& source);
  uint64_t Invalidations() const { return invalidations_; }
  void Seal(SegmentId id);
  SegmentId Active() const;
  void Evict(SegmentId id) { readers_.Erase(id); }

 private:
  Status OpenReader(SegmentId id, Segment*& source);
  Status Gather(std::span<ContentRead> requests);
  struct HandleCost {
    uint64_t operator()(SegmentId, const std::unique_ptr<Segment>&) const { return 0; }
  };
  struct Output {
    std::unique_ptr<Segment> segment;  // One writer per Data Blob.
    std::vector<Payload> retained;     // Only equal-sized replacements of cached data. No bytes before Sync.
    BackPointer tail;                  // Last physical record on this handle. Never used to resolve an address.
    Encoder buffer;                    // Not sent until the entire metadata mutation is admitted.
  };
  uint64_t invalidations_ = 0;  // In-memory scan hint. A rolled-back edit may provoke one extra scan.
  const Config& config_;        // Immutable owner geometry.
  Backend& backend_;            // Shared with the meta log under the same lease.
  Journal& journal_;            // Shared request gatherer and cache.
  // A survivor has outlived the garbage around it. Give such records
  // their own append stream so short-lived imports cannot drag them
  // through repeated collection. Both streams share one metadata commit.
  std::array<std::vector<Output>, 2> streams_;
  Output* Writer(SegmentId id);
  // The bounded request group pins its own sources. Between groups retain
  // at most config_.segments handles, ordered by reuse, not physical Blob ID.
  components::SegmentedCache<SegmentId, std::unique_ptr<Segment>, HandleCost, false> readers_{UINT64_MAX};
};
}  // namespace neofs
