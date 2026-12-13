#pragma once
#include <map>

#include "kytestore/cpp/resource_topology.h"
#include "kytestore/kitecache/kitecache.h"
#include "shard/read_routes.h"

namespace kytestore::kitecache {
// RS stores only exceptions to the immutable modulo assignment. Unassigned IDs retain their original role.
// The plugin alone chooses a temporary owner when a logical shard has no writer.
class Plan {
 public:
  static Status Move(const KiteCacheOptions&, const ResourceTopology&, uint64_t expected, std::string_view request_id,
                     const std::vector<BucketMove>&, uint64_t& committed);
  Status Load(const KiteCacheOptions&, const ResourceTopology&);
  uint64_t Revision() const { return revision_; }
  // Build the fallback table from a single election snapshot. A zero ID means a vacant shard.
  void Place(const std::vector<TopologyMember>& writers);
  void Install(const TopologySnapshot&, uint16_t shards, uint64_t self);
  bool Ready() const { return !writers_.empty(); }
  bool CanSendWrites(uint64_t sdk, uint16_t primary) const;
  uint64_t Writer(uint16_t role) const { return role < writers_.size() ? writers_[role] : 0; }
  const ReadRoutes& Readers() const { return readers_; }
  uint16_t Assigned(uint32_t bucket, uint16_t shards) const;
  uint16_t Route(uint32_t bucket, uint16_t shards) const;
  std::vector<uint32_t> Select(const KiteCacheOptions&, uint16_t shard) const;

 private:
  ReadRoutes readers_;                      // All readers for each logical assignment, independent of write takeover.
  std::vector<uint64_t> writers_;           // Elected SDK IDs indexed by role. Zero denotes a vacancy.
  std::map<uint64_t, uint16_t> senders_;    // Live writable SDKs and their first registered role, including standbys.
  uint64_t revision_ = 0;                   // Committed override map revision, zero before the first change.
  std::map<uint32_t, uint16_t> overrides_;  // Sparse logical bucket to assigned shard, excluding temporary fallback.
  std::vector<uint16_t> takeover_;          // Elected writers accepting extra work, sorted by shard ID.
  uint16_t vacancy_count_ = 0;              // Vacancies per modulo cycle. Live shard-only writers are not vacancies.
  std::vector<uint16_t> vacant_;            // Rank among vacant shards by shard ID. UINT16_MAX denotes an active shard.
};
}  // namespace kytestore::kitecache
