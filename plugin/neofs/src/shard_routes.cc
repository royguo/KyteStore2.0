#include "shard_routes.h"

namespace neofs {
Status ShardMap::Load(const kytestore::PeerConnection& peer, uint16_t count) {
  kytestore::PeerPlacementView view;
  auto s = peer.CachedPlacement(revision_, view);
  if (!s.ok()) return s;
  if (view.revision == revision_ && revision_) return {};
  if (!view.revision || view.shard_count != count) return Error(KYTESTORE_PROTOCOL_ERROR);
  Build({view.writers, count}, {view.positions, view.position_count}, view.revision);
  return {};
}

void ShardMap::Build(std::span<const kytestore::TopologyMember> members,
                     std::span<const kytestore_topology_position_t> positions, uint64_t revision) {
  components::Withdrawals blocked;
  for (const auto& p : positions)
    if (p.state == KYTESTORE_POSITION_WITHDRAWN) blocked.emplace(p.sdk_id, p.shard_id);
  std::vector<components::ShardMember> slots;
  slots.reserve(members.size());
  for (const auto& m : members) slots.push_back({m.sdk_id, (m.capabilities & kTakeover) != 0});
  assignment_ = components::AssignShards(slots, blocked);
  members_.assign(members.begin(), members.end());
  epochs_.assign(members.size(), 0);
  // Candidate and readiness must come from the very same snapshot. Never
  // route to a previous grant just because its peer is elected again.
  std::vector<uint64_t> latest(members.size());
  for (const auto& p : positions) {
    auto id = p.shard_id;
    if (p.epoch < latest[id]) continue;
    const bool ready = p.epoch > latest[id] && p.state == KYTESTORE_POSITION_READY && p.sdk_id == Owner(id).sdk_id;
    epochs_[id] = ready ? p.epoch : 0;
    latest[id] = p.epoch;
  }
  revision_ = revision;
}
Status ShardRoutes::RefreshLocked() const { return placement_.Load(peer_, count_); }
Status ShardRoutes::Candidate(uint16_t shard, uint64_t& id) const {
  if (shard >= count_) return Error(KYTESTORE_OUT_OF_RANGE);
  std::lock_guard lock(mutex_);
  auto s = RefreshLocked();
  if (s.ok()) id = placement_.Owner(shard).sdk_id;
  return s;
}
Status ShardRoutes::Member(uint16_t shard, kytestore::TopologyMember& member, uint64_t* epoch) const {
  if (shard >= count_) return Error(KYTESTORE_OUT_OF_RANGE);
  std::lock_guard lock(mutex_);
  auto s = RefreshLocked();
  if (!s.ok()) return s;
  if (placement_.Owner(shard).sdk_id && !placement_.Epoch(shard)) return Error(KYTESTORE_UNAVAILABLE);
  member = placement_.Owner(shard);
  member.shard_id = shard;
  if (epoch) *epoch = placement_.Epoch(shard);
  return {};
}
Status ShardRoutes::Owner(uint16_t shard, uint64_t& id, uint64_t* epoch) const {
  kytestore::TopologyMember member{};
  auto s = Member(shard, member, epoch);
  if (!s.ok()) return s;
  if (!member.sdk_id) return Error(KYTESTORE_NOT_FOUND);
  id = member.sdk_id;
  return {};
}
Status ShardRoutes::Width(uint16_t& count) const {
  std::lock_guard lock(mutex_);
  auto s = RefreshLocked();
  if (!s.ok()) return s;
  if (!placement_.Nodes()) return Error(KYTESTORE_UNAVAILABLE);
  count = placement_.Nodes();
  return {};
}
}  // namespace neofs
