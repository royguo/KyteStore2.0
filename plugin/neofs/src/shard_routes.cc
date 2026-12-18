#include "shard_routes.h"

namespace neofs {
Status ShardMap::Load(const kytestore::PeerConnection& peer, uint16_t count) {
  std::vector<kytestore::TopologyMember> members(count);
  auto s = peer.CachedWriterMembers(0, members.data(), count);
  if (!s.ok()) return s;
  std::vector<components::ShardMember> slots;
  slots.reserve(count);
  for (const auto& m : members) slots.push_back({m.sdk_id, (m.capabilities & kTakeover) != 0});
  assignment_ = components::AssignShards(slots);
  members_ = std::move(members);
  return {};
}
Status ShardRoutes::RefreshLocked() const {
  const auto now = Clock::now();
  if (now < refresh_) return {};
  auto s = placement_.Load(peer_, count_);
  if (s.ok()) refresh_ = now + std::chrono::milliseconds(250);
  return s;
}
Status ShardRoutes::Member(uint16_t shard, kytestore::TopologyMember& member) const {
  auto s = peer_.CachedWriterMembers(shard, &member, 1);
  if (!s.ok() || member.sdk_id) return s;
  std::lock_guard lock(mutex_);
  s = RefreshLocked();
  if (!s.ok()) return s;
  member = placement_.Owner(shard);
  member.shard_id = shard;
  return {};
}
Status ShardRoutes::Owner(uint16_t shard, uint64_t& id) const {
  kytestore::TopologyMember member{};
  auto s = Member(shard, member);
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
