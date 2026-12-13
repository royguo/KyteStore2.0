#pragma once
#include <cstdint>
#include <vector>

#include "kytestore/cpp/topology.h"

namespace kytestore::kitecache {
// A nonlocal read rotates among exactly the registered readers and the writer for one shard.
class ReadRoutes {
 public:
  explicit ReadRoutes(size_t shards = 0) : scoped_(shards) {}
  void Add(const TopologyMember&, const std::vector<uint16_t>& roles);
  uint64_t Choose(uint16_t role, uint64_t writer, uint64_t turn) const;

 private:
  std::vector<std::vector<uint64_t>> scoped_;  // One entry for each explicit subscription.
};
}  // namespace kytestore::kitecache
