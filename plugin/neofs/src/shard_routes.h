#pragma once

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
  void Build(std::span<const kytestore::TopologyMember> members,
             std::span<const kytestore_topology_position_t> positions, uint64_t revision);
  uint64_t Registered(uint16_t shard) const { return members_[shard].sdk_id; }
  const kytestore::TopologyMember& Owner(uint16_t shard) const {
    auto src = assignment_.source[shard];
    return src == components::ShardAssignment::kBlocked ? empty_ : members_[src];
  }
  bool Preferred(uint16_t shard) const { return Registered(shard) && assignment_.source[shard] == shard; }
  uint64_t Epoch(uint16_t shard) const { return epochs_[shard]; }
  uint16_t Nodes() const { return assignment_.nodes; }

 private:
  uint64_t revision_ = 0;
  kytestore::TopologyMember empty_{};
  std::vector<uint64_t> epochs_;                    // Zero during election or replay. A ready epoch is the MS fence.
  std::vector<kytestore::TopologyMember> members_;  // Preferred writers by logical shard. No SDK readers.
  components::ShardAssignment assignment_;          // Index into the same immutable snapshot.
};

class ShardRoutes {
 public:
  explicit ShardRoutes(const kytestore::PeerConnection& peer) : peer_(peer) {}
  void SetCount(uint16_t count) { count_ = count; }
  // Only mount/recovery may use a candidate. All data traffic requires READY.
  Status Candidate(uint16_t shard, uint64_t& id) const;
  Status Member(uint16_t shard, kytestore::TopologyMember& member, uint64_t* epoch = nullptr) const;
  Status Owner(uint16_t shard, uint64_t& id, uint64_t* epoch = nullptr) const;
  Status Epoch(uint16_t shard, uint64_t& epoch) const {
    uint64_t id;
    return Owner(shard, id, &epoch);
  }
  bool Matches(uint16_t shard, uint64_t epoch) const {
    uint64_t current;
    return epoch && Epoch(shard, current).ok() && current == epoch;
  }
  Status Width(uint16_t& count) const;

 private:
  Status RefreshLocked() const;
  const kytestore::PeerConnection& peer_;  // Borrowed for the lifetime of this routing table.
  uint16_t count_ = 0;                     // Immutable after connecting to the filesystem.
  mutable std::mutex mutex_;               // One immutable placement per CO revision.
  mutable ShardMap placement_;             // Populated from local CO snapshots, never a foreground RPC.
};
}  // namespace neofs
