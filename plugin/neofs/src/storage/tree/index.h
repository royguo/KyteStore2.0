#pragma once

#include <functional>
#include <optional>

#include "index/inode_usage.h"
#include "index/parents.h"
#include "kytestore/tree/tree.h"
#include "storage/tree/store.h"

namespace neofs::metadata {
// Values stay in the existing file/extent codecs. Numeric keys have one
// type byte followed by two big-endian numbers. Names keep their full bytes
// after the (parent, reversed hash) tuple, so collisions remain distinct.
// Reserve a bounded fraction for immutable Data Blob reads. Very small
// experimental owners still have room for one hot data block.
inline uint64_t ContentBudget(const Config& config) {
  return config.cache_pages ? std::max<uint64_t>(kPageBytes, uint64_t(config.cache_pages) * kPageBytes / 8) : 0;
}
using Edits = std::map<RowKey, std::optional<Record>>;
using Edges = std::map<RowKey, bool>;  // Touched names and whether their original target was a directory.
using Results = kytestore::tree::ReadView::Results;
class Index {
 public:
  Index(const Config& config, Backend& backend, Stats& stats, DataBlobManager& grants,
        std::unique_ptr<Segment> previous);
  Status Open(Parents& parents, uint64_t& next, InodeUsage& usage, uint64_t confirmed);
  Status Activate();
  // Offline traversal includes names whose parent is missing. A walk from root would skip them.
  Status VisitBindings(const std::function<Status(Inode, const Record&)>& visit) const;
  Status Lookup(Inode table, const Position& pos, Record& out);
  Status Probe(std::span<const RowKey> keys, std::vector<std::optional<Record>>& out);
  Status Floors(std::span<const Position> keys, Results& out);
  Status Scan(Inode table, const Position& begin, size_t limit, ScanRows& rows, bool exclusive = false,
              const Position* through = nullptr);
  uint64_t Subdirectories(Inode parent) const {
    auto it = subdirectories_.find(parent);
    return it == subdirectories_.end() ? 0 : it->second;
  }
  Status Stage(const Edits& edits, const Edges& directories, const std::map<Inode, int64_t>& names, bool preview);
  // Only Write runs on the WAL coroutine. The FIFO owns every other
  // method, including staging the following group against the private root.
  using Frame = kytestore::tree::PreparedCommit;
  // With an output frame, the caller must Write and Complete a nonempty
  // frame before exposing the result. The index-only trial completes inline.
  // Even a group with no row edits must publish a reserved token range.
  void ReserveSequence() { reserve_sequence_ = true; }
  Status Commit(uint64_t next, InodeUsage usage, uint32_t mutations, Frame* prepared = nullptr);
  Status Write(Frame frame) { return tree_->CommitPrepared(std::move(frame)); }
  void Complete(uint32_t mutations);
  Status Checkpoint();
  SegmentId Head() const { return store_->Head(); }
  kytestore::tree::Statistics Usage() const { return tree_->Stats(); }

 private:
  void ClearGroup();
  Status Visible(kytestore::tree::ReadView&);
  Status Rebuild(Parents& parents, uint64_t next);
  void Observe();
  // Only parents with subdirectories occupy space. Reconstructed from
  // the directory edge scan already needed to rebuild parent pointers.
  folly::F14ValueMap<Inode, uint64_t> subdirectories_;
  const Config& config_;                           // Borrowed until the owning journal closes.
  Stats& stats_;                                   // Shared with the storage adapter on the same FIFO.
  DataBlobManager& grants_;                        // Restored before authorizing any cleanup.
  std::shared_ptr<Store> store_;                   // One fenced backend for this shard.
  std::unique_ptr<kytestore::tree::Tree> tree_;    // Sole metadata WAL and page directory.
  kytestore::tree::WriteBatch group_;              // Successful edits awaiting one data barrier.
  std::optional<kytestore::tree::ReadView> view_;  // Lazily constructed when another operation follows a Stage.
  bool reserve_sequence_ = false;                  // Clear only after the frame has been accepted.
  size_t applied_ = 0;                             // Number of pending edits reflected in view_.
  size_t pending_bytes_ = 0;                       // Admission estimate before changing grouped state.
  std::map<SegmentId, bool> catalog_;              // Deletes take effect only after a confirmed commit.
  static constexpr char kState = 0;                // Allocator high watermark and logical usage.
  static constexpr char kRemote = 12;              // Nonzero directory entry counts for remote striped parents.
  static constexpr char kEdge = 11;                // Local directory bindings, separate from remote parent links.
  std::map<SegmentId, bool> stream_changes_;       // Grant transitions held through pre-commit checkpoints.
};
}  // namespace neofs::metadata
