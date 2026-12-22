#pragma once

#include <map>

#include "kytestore/tree/storage.h"
#include "storage/data_blob_manager.h"

namespace neofs::metadata {
// The NM already has an MS fence and a Data Blob reachability set. A
// standalone Blob tree would have a second lease and a second sweep domain.
// All methods run on the owning shard FIFO, including checkpoint IO.
class Store final : public kytestore::tree::Storage {
 public:
  Store(const Config& config, Backend& backend, Stats& stats, DataBlobManager& grants,
        std::unique_ptr<Segment> previous)
      : config_(config), backend_(backend), stats_(stats), grants_(grants), head_(std::move(previous)) {}
  Status Load(std::string&, std::string&, std::vector<uint64_t>&) override;
  Status Read(std::span<Range>) override;
  Status Commit(std::string_view) override;
  Status Append(uint64_t, std::string_view, bool) override;
  Status Publish(std::string_view, uint64_t) override;
  Status TrimTail(uint64_t) override;
  Status Remove(uint64_t) override;
  bool OwnsStore() const noexcept override { return backend_.OwnsShard(); }
  void RequirePrefix(uint64_t bytes) { confirmed_ = bytes; }
  Status Activate();
  // Keep both sides of a catalog transition through a possible pre-WAL
  // checkpoint. Release removals only at the durable frame boundary.
  void Protect(const std::map<SegmentId, bool>& catalog, const std::map<SegmentId, bool>& changes);

  SegmentId Head() const { return head_->Id(); }
  uint64_t PhysicalBytes(uint64_t bytes) const { return backend_.PhysicalBytes(bytes); }
  std::set<SegmentId> streams;  // Stream rows remain pinned through a pre-commit checkpoint.
  std::set<SegmentId> data;     // Durable catalog and stream rows plus additions staged for the next WAL barrier.

 private:
  std::vector<SegmentId> drop_data_, drop_streams_;  // Retired by the next confirmed WAL frame.
  struct Part {
    uint64_t begin;                    // Offset within the logical checkpoint generation.
    std::unique_ptr<Segment> segment;  // Immutable after the final Sync.
  };
  Status Switch(std::string_view, std::string_view);
  const Config& config_;                               // Same identity and capacity checks as the shard superblock.
  Backend& backend_;                                   // Sole publisher of the fenced head.
  Stats& stats_;                                       // Owned by the sequencer.
  DataBlobManager& grants_;                            // Includes unpublished and preallocated data.
  std::unique_ptr<Segment> head_;                      // Header, mapping, tree manifest, then contiguous WAL frames.
  std::map<uint64_t, std::vector<Part>> generations_;  // One logical generation may span several Blobs.
  std::string manifest_, suffix_;  // Retained only during recovery, before the first safe publication.
  uint64_t confirmed_ = 0;         // Same-lease witness in the original head, never eligible for tail repair.
  uint64_t wal_bytes_ = 0;         // Confirmed suffix of the active head.
  uint64_t built_ = 0;             // Physical metadata written towards the next checkpoint.
  bool active_ = false;            // No MS publication or reclamation until catalog validation completes.
};
}  // namespace neofs::metadata
