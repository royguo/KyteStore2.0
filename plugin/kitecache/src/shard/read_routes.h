#pragma once
#include <cstdint>
#include <vector>

#include "kytestore/cpp/topology.h"

namespace kytestore::kitecache {
// Only KiteCache interprets this membership bit. A read-only proxy cannot serve another peer.
inline constexpr uint8_t kPublishedReader = 1;

// Construct once per placement snapshot, in SDK ID order. Read coverage is independent of writer
// election. A reader covering an empty subscription never acquires a grant or modifies the RS map.
class ReadRoutes {
 public:
  explicit ReadRoutes(size_t shards = 0) : scoped_(shards) {}
  void Add(const TopologyMember&, const std::vector<uint16_t>& roles);
  void Finish(uint64_t self);
  bool Local(uint16_t role) const { return role < local_.size() && local_[role]; }
  // writer is the effective owner of the bucket, including a temporary write takeover.
  uint64_t Choose(uint16_t role, uint64_t writer, uint64_t turn) const;

 private:
  std::vector<std::vector<uint64_t>> scoped_;  // Fixed subscriptions plus at most one volunteer per empty shard.
  std::vector<uint64_t> all_;                  // All-shard readers stored once, even for 65,535 shards.
  std::vector<uint64_t> volunteers_;           // One entry per SDK willing to cover extra read work.
  std::vector<bool> local_;                    // Effective subscriptions used by both admission and the refresh worker.
};
}  // namespace kytestore::kitecache
