#pragma once

#include "kytestore/kitecache/kitecache.h"
#include "shard/read_routes.h"

namespace kytestore::kitecache {
// A read-only index over a single SDK membership snapshot. No bucket state lives in Coordinator.
class Plan {
 public:
  void Install(const TopologySnapshot&, uint16_t shards);
  bool Ready() const { return !writers_.empty(); }
  // Number of buckets assigned to a shard, including the remainder of an uneven split.
  static uint32_t StripeSize(uint16_t role, uint16_t shards, uint32_t buckets);
  // Enumerate only this stripe. The final increment can exceed the 32-bit bucket range.
  static std::vector<uint32_t> Stripe(uint16_t role, uint16_t shards, uint32_t buckets);
  uint64_t Writer(uint16_t role) const { return role < writers_.size() ? writers_[role] : 0; }
  const ReadRoutes& Readers() const { return readers_; }

 private:
  ReadRoutes readers_;             // Shared read subscriptions by shard.
  std::vector<uint64_t> writers_;  // Exclusive writer SDK per shard, zero when vacant.
};
}  // namespace kytestore::kitecache
