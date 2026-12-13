#include "shard/read_routes.h"

namespace kytestore::kitecache {
void ReadRoutes::Add(const TopologyMember& member, const std::vector<uint16_t>& roles) {
  for (auto role : roles) scoped_.at(role).push_back(member.sdk_id);
}

uint64_t ReadRoutes::Choose(uint16_t role, uint64_t writer, uint64_t turn) const {
  if (role >= scoped_.size()) return 0;
  const auto& readers = scoped_[role];
  const auto count = readers.size() + (writer != 0);
  if (!count) return 0;
  const auto slot = turn % count;
  return slot < readers.size() ? readers[slot] : writer;
}
}  // namespace kytestore::kitecache
