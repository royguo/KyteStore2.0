#pragma once
#include <algorithm>

#include "client/chunk_profile.h"
#include "coordinator/membership.h"
#include "metaserver/group_claim_policy.h"
#include "metaserver/placement_options.h"
#include "metaserver/types.h"

namespace kyte::meta {
struct ServiceOptions {
  uint64_t session_lease_us = 60000000;  // Writer session lifetime in microseconds.
  uint64_t claim_lease_us = 30'000'000;  // Base lease in microseconds. Each confirmed grant adds one base interval.
  uint64_t unit_capacity =
      kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes;  // Default usable bytes in one physical Chunk.
  uint64_t redo_capacity =
      kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes;  // Maximum bytes available to one redo Chunk.
  uint32_t writer_group_window = GroupGrant::kMaxWindow;  // Upper bound on adaptive grants. Zero publishes each Group.
  GrantPlacementOptions grant_placement;                  // Placement preferences shared by private writer grants.
  uint32_t page_size = 64;                                // Default number of entries in a metadata page.
  bool enable_uaw = true;                                 // Allow EC_UAW allocations.
  uint64_t missing_chunk_grace_us = 60'000'000;  // Minimum failure duration before spare replacement in microseconds.
  uint64_t placement_refresh_us = 5'000'000;     // Interval between placement-directory refreshes in microseconds.
  uint64_t id_batch_size =
      1'000'000;  // IDs per background refill. A wider contiguous request raises that refill's size.
  uint64_t id_low_watermark = 100'000;               // Remaining IDs that trigger prefetch. Zero refills on exhaustion.
  static constexpr size_t kMaxWorkOwnerBytes = 255;  // Maximum encoded bytes of an MS worker incarnation.
  static constexpr unsigned kPressureClaimIntervalMs = 250;  // Minimum time between claims under foreground pressure.
  static constexpr uint32_t kMaxWorkClaim = 256;  // Maximum tickets in one physical claim transaction and local page.
  static constexpr unsigned kPressureClaimTickets = 32;  // Maximum tickets per claim while the foreground pool is busy.
  static constexpr unsigned kPhysicalPerDisk = 2;  // Concurrent maintenance calls admitted per healthy target disk.
  static constexpr unsigned kPhysicalStackBytes = 256U << 10;  // Photon stack reserved for one scheduling lane.
  static constexpr unsigned kMaxCachedDisks = 128;             // Maximum bound disk clients held for reuse on one MS.
  static constexpr unsigned kDefaultPhysicalInflight = 128;    // Default outstanding physical RPC packets per MS.
  static constexpr unsigned kMaxPhysicalInflight = kMaxCachedDisks * kPhysicalPerDisk;
  unsigned physical_max_inflight = kDefaultPhysicalInflight;  // Operator limit across all target disks.
  unsigned physical_claim_workers =
      GroupClaimPolicy::kDefaultWorkers;  // Independent SQL claim and receipt pairs sharing one physical RPC budget.
  unsigned ClaimWorkers() const noexcept { return std::min(physical_claim_workers, PhysicalDepth()); }
  static constexpr uint64_t kMaxPlacementRefreshUs = 60'000'000;
  static constexpr uint64_t kWorkRetryMaxUs = 30'000'000;
  static constexpr uint64_t kUnboundProbeRetryMaxUs = 1'800'000'000;
  static constexpr size_t kOfflineScanPageGroups = 64;
  static constexpr uint64_t kOfflineScanPagePauseUs = 100'000;
  static constexpr uint64_t kOfflineScanRepeatUs = 600'000'000;  // Revisit private grants published after a sweep.
  uint32_t inventory_interval_seconds =
      86400;  // Seconds between disk walks. Zero pauses automatic inventory for catalog recovery.
  uint32_t creation_probe_max_attempts = 10;  // Failed executions before a retired unbound unit awaits inventory.
  constexpr uint64_t PlacementWalkBudgetUs() const noexcept {
    return std::max(coordinator::LeasePolicy::kRpcTimeoutUs, 2 * placement_refresh_us);
  }
  uint64_t read_map_cache_bytes = 16ULL << 20;  // Per-MS sealed map budget in bytes. Zero disables caching.
  // Embedded builds without Photon use at most 32 native workers.
  unsigned PhysicalDepth() const noexcept;
  bool Valid() const;
};

}  // namespace kyte::meta
