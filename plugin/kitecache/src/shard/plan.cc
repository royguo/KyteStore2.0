#include "shard/plan.h"

namespace kytestore::kitecache {
uint32_t KiteCache::BucketForKey(std::string_view key, uint32_t count) {
  if (!count) return UINT32_MAX;
  uint64_t hash = 14695981039346656037ULL;
  for (unsigned char byte : key) hash = (hash ^ byte) * 1099511628211ULL;
  return hash % count;
}

void Plan::Install(const TopologySnapshot& members, uint16_t shards) {
  writers_.assign(shards, 0);
  readers_ = ReadRoutes(shards);
  for (const auto& m : members.Members()) {
    const auto roles = members.Shards(m.sdk_id);
    if (m.read_only) {
      readers_.Add(m, roles);
    } else {
      for (auto id : roles) writers_.at(id) = m.sdk_id;
    }
  }
}

uint32_t Plan::StripeSize(uint16_t role, uint16_t shards, uint32_t buckets) {
  if (role >= shards || role >= buckets) return 0;
  return 1 + (buckets - 1 - role) / shards;
}

std::vector<uint32_t> Plan::Stripe(uint16_t role, uint16_t shards, uint32_t buckets) {
  std::vector<uint32_t> stripe;
  const auto count = StripeSize(role, shards, buckets);
  if (!count) return stripe;
  stripe.reserve(count);
  for (uint64_t id = role; id < buckets; id += shards) stripe.push_back(static_cast<uint32_t>(id));
  return stripe;
}

}  // namespace kytestore::kitecache
