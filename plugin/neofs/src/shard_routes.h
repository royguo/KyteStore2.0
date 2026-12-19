#pragma once

#include <chrono>
#include <mutex>

#include "components/shard_assignment.h"
#include "protocol.h"

namespace neofs {
inline constexpr uint8_t kSpaceReports = 1u << 5;  // Shard zero accepts versioned space reports and queries.
inline constexpr uint8_t kTakeover = 1u << 4;      // This NM accepts vacant shards in addition to its registered set.

// All routable endpoints come from one CO writer snapshot. The computed target
// is only a candidate. The NM still needs an exclusive MS grant and recovery.
class ShardMap {
 public:
  Status Load(const kytestore::PeerConnection& peer, uint16_t count);
  const kytestore::TopologyMember& Owner(uint16_t shard) const { return members_[assignment_.source[shard]]; }
  bool Preferred(uint16_t shard) const { return members_[shard].sdk_id != 0; }
  uint16_t Nodes() const { return assignment_.nodes; }

 private:
  std::vector<kytestore::TopologyMember> members_;  // Preferred writers by logical shard. No SDK readers.
  components::ShardAssignment assignment_;          // Index into the same immutable snapshot.
};

class ShardRoutes {
 public:
  explicit ShardRoutes(const kytestore::PeerConnection& peer) : peer_(peer) {}
  void SetCount(uint16_t count) { count_ = count; }
  Status Member(uint16_t shard, kytestore::TopologyMember& member) const;
  Status Owner(uint16_t shard, uint64_t& id) const;
  Status Width(uint16_t& count) const;

 private:
  using Clock = std::chrono::steady_clock;
  Status RefreshLocked() const;
  const kytestore::PeerConnection& peer_;  // Borrowed for the lifetime of this routing table.
  uint16_t count_ = 0;                     // Immutable after connecting to the filesystem.
  mutable std::mutex mutex_;               // Only for vacancies and mkdir. Primary lookups stay O(1).
  mutable ShardMap placement_;             // Populated from local CO snapshots, never a foreground RPC.
  mutable Clock::time_point refresh_{};    // Upper bound on extra staleness of the computed backup map.
};
}  // namespace neofs
