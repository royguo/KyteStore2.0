#include "shard/read_routes.h"

#include <algorithm>

namespace kytestore::kitecache {
void ReadRoutes::Add(const TopologyMember& member, const std::vector<uint16_t>& roles) {
  if (!member.read_only || !(member.capabilities & kPublishedReader)) return;
  if (!member.pinned) {
    all_.push_back(member.sdk_id);
    return;
  }
  for (auto role : roles) scoped_[role].push_back(member.sdk_id);
  if (!member.shard_only) volunteers_.push_back(member.sdk_id);
}

void ReadRoutes::Finish(uint64_t self) {
  const bool everywhere = std::binary_search(all_.begin(), all_.end(), self);
  local_.reserve(scoped_.size());
  size_t next = 0;
  for (auto& readers : scoped_) {
    // Distribute only gaps, independently of how many fixed roles a volunteer has registered.
    if (readers.empty() && all_.empty() && !volunteers_.empty())
      readers.push_back(volunteers_[next++ % volunteers_.size()]);
    local_.push_back(everywhere || std::binary_search(readers.begin(), readers.end(), self));
  }
  volunteers_.clear();
}

uint64_t ReadRoutes::Choose(uint16_t role, uint64_t writer, uint64_t turn) const {
  if (role >= scoped_.size()) return 0;
  const auto& readers = scoped_[role];
  const auto count = readers.size() + all_.size() + (writer != 0);
  if (!count) return 0;
  size_t slot = turn % count;
  if (slot < readers.size()) return readers[slot];
  slot -= readers.size();
  return slot < all_.size() ? all_[slot] : writer;
}
}  // namespace kytestore::kitecache
