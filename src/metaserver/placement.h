#pragma once

#include <span>

#include "coordinator/membership.h"
#include "metaserver/placement_options.h"
#include "metaserver/types.h"

namespace kyte::meta {
struct GroupPlacement {
  std::vector<coordinator::LiveDisk>
      disks;              // Ordered targets for the replica, data, parity or redo slots of one Group.
  uint64_t first_id = 0;  // First reserved Chunk ID. The service assigns it after selecting the targets.
};

// An immutable index over a validated directory with one row per disk ID.
// Selection has no clock, I/O or shared RNG.
class PlacementPolicy {
 public:
  explicit PlacementPolicy(std::vector<coordinator::LiveDisk> disks);
  static uint64_t Seed(BlobId blob, OperationId operation) noexcept;
  Status Select(size_t width, uint64_t seed, std::vector<coordinator::LiveDisk>& out,
                std::span<const kytestore::ChunkServerTarget> avoid = {},
                std::span<const kytestore::ChunkServerTarget> failed = {}) const;
  // Select all targets for one private grant against this snapshot. Numeric Chunk IDs remain owned by the caller.
  Status SelectWindow(size_t width, BlobId blob, OperationId operation, std::span<GroupPlacement> plans,
                      const GrantPlacementOptions& options, std::span<const kytestore::ChunkServerTarget> avoid = {},
                      std::span<const kytestore::ChunkServerTarget> failed = {}) const;
  const coordinator::LiveDisk* Spare(std::span<const std::string_view> occupied_nodes, uint64_t seed) const;
  bool HasOfflineDisks() const noexcept { return !offline_.empty(); }
  bool IsOffline(std::string_view disk_id) const;
  std::span<const std::pair<std::string, uint64_t>> OfflineDisks() const { return offline_; }
  const Digest& OfflineGeneration() const { return offline_generation_; }
  size_t DiskCount() const noexcept { return disks_.size(); }
  size_t NodeCount() const noexcept { return node_ends_.size(); }

 private:
  static void CompleteFromPool(std::vector<coordinator::LiveDisk>& group, size_t width,
                               std::span<const coordinator::LiveDisk> pool, size_t& next, uint64_t seed);
  void PreferAvailable(std::vector<coordinator::LiveDisk>&, std::span<const kytestore::ChunkServerTarget>,
                       uint64_t seed) const;
  std::vector<std::pair<std::string, uint64_t>> offline_;  // Stable disk ID and policy revision, sorted by ID.
  Digest offline_generation_{};  // Identifies the restriction set across MS replicas and restarts.
  std::vector<coordinator::LiveDisk> disks_;
  // Each half-open interval between successive ends belongs to one node.
  std::vector<size_t> node_ends_;
};
}  // namespace kyte::meta
