#pragma once
#include <folly/container/F14Set.h>

#include <optional>

#include "storage/journal.h"
#include "storage/usage.h"

namespace neofs {
// A sequencer-local view of one mutation. Keep original intervals until the last
// change, then split once and admit the entire write set through Journal::Stage.
class Tables {
 public:
  // Short reads only need matching rows. Long scans reuse a decoded extent
  // leaf across consecutive blocks. Only an edit may publish a page.
  enum class Access { Edit, Point, Scan };
  explicit Tables(Journal& j, Access access = Access::Edit, uint64_t now = 0)
      : journal_(j), access_(access), now_(now) {}
  uint64_t EditTime() const { return now_; }
  // Decode a single row without expanding a cached leaf. No borrow escapes the call.
  Status Find(Inode table, const Position& key, Record& row);
  Status Fetch(Inode table, const Position& key, const Record*& out);
  Status Set(Inode table, Position key, std::optional<Record> record);
  Status Get(Table table, uint64_t id, uint64_t offset, std::string& value);
  // Extent leaves route by the first surviving subkey. Return the start
  // alongside the value so that the caller can reject holes after a run.
  Status Floor(Inode id, uint64_t block, uint64_t& start, std::string& value);
  Status PrefetchFloors(std::span<const Position> keys);
  Status Put(Table table, uint64_t id, uint64_t offset, std::string value);
  Status Drop(Table table, uint64_t id, uint64_t offset = 0);
  Status Scan(Table table, uint64_t id, uint64_t from, std::vector<std::pair<uint64_t, std::string>>& rows,
              size_t limit = SIZE_MAX, uint64_t through = UINT64_MAX);
  // Gather the primary keys and any other tables' keys together. Edits
  // copy each original leaf once even if several names map to it.
  Status Prefetch(Inode table, std::span<const Position> keys, std::span<const PageKey> extra = {});
  Status Stage(uint64_t capacity, bool preview = false);
  void RevokeOnStage(folly::F14ValueSet<Inode>& writers, Inode id) {
    writers_ = &writers;
    revoked_.push_back(id);
  }

 private:
  struct Leaf {
    Page rows;           // Copy of the visible records in one interval.
    bool dirty = false;  // Dirty leaves are admitted as a unit.
  };
  bool Selective(Inode table) const {
    return access_ == Access::Point || (access_ == Access::Scan && table != kExtents);
  }
  Status Select(Inode table, std::span<const Position> keys, std::span<const PageKey> extra);
  Status Load(Inode table, const Position& key, Leaf*& leaf);
  folly::F14ValueSet<Inode>* writers_ = nullptr;  // Borrowed exclusive membership hint for the current edit.
  std::vector<Inode> revoked_;                    // Erased only after durable-row changes pass admission.
  InodeUsage inodes_;                             // Previous and new sizes of edited inodes, published on admission.
  CatalogDelta usage_;                            // Discarded with the private edit on error or preview.
  Journal& journal_;                              // Borrowed for the duration of a sequential operation.
  Access access_;                                 // Stable throughout the owner's read or edit.
  uint64_t now_;  // One Unix millisecond sample per foreground edit, never taken during replay.
  std::map<PageKey, std::optional<Record>> selected_;  // Exact point results, including holes.
  struct FloorRow {
    uint64_t start = 0;  // Matched block number. Zero denotes a miss, as block zero lives in the inode.
    std::string value;   // Encoded extent owned until the read finishes.
  };
  std::map<PageKey, FloorRow> floors_;  // Requested positions, scoped to a single point-read batch.
  std::map<PageKey, Leaf> leaves_;      // Private images, indexed by original boundaries.
};
}  // namespace neofs
