#pragma once
#include <vector>

#include "client/result.h"
#include "kytestore/c/topology.h"

namespace kyte::root::topology {
inline constexpr size_t kMaxMembers = UINT16_MAX;
inline constexpr uint32_t kMaxLeaseMs = 86400000;
using kytestore::client::Code;
using kytestore::client::Result;
using Member = kytestore_topology_member_t;
// A placement is an attribute of this live membership. Consumers choose how to assign their own resources.
inline bool ValidRole(uint8_t read_only, uint8_t pinned, uint8_t shard_only) {
  return read_only <= 1 && pinned <= 1 && shard_only <= 1;
}
inline size_t MaskBytes(uint16_t shards) { return (size_t(shards) + 7) / 8; }
bool ValidPlacement(uint16_t shards, uint8_t read_only, kytestore_shard_placement_t placement);
bool ValidMask(const Member&, uint16_t shards, std::string_view mask);
template <class F>
void EachShard(const Member& m, std::string_view mask, F emit) {
  if (mask.empty()) return emit(m.shard_id);
  for (size_t i = 0; i < mask.size(); ++i) {
    if (!mask[i]) continue;
    for (unsigned bit = 0; bit < 8; ++bit)
      if (static_cast<uint8_t>(mask[i]) & (1u << bit)) emit(static_cast<uint16_t>(8 * i + bit));
  }
}
enum class Op : uint8_t { Join, Renew, Leave, List };
struct Request {
  Result Validate() const;
  Op op{};                  // Directory operation.
  uint64_t cluster = 0;     // Expected physical cluster obtained through RS discovery.
  uint16_t ns = 0;          // Business namespace within the cluster.
  std::string group;        // Plugin-selected, byte-exact instance scope.
  uint16_t shards = 0;      // Required immutable shard count.
  std::string incarnation;  // SDK-generated stable join identity and membership credential.
  Member member{};          // Address and role on join, assigned ID on subsequent requests.
  uint32_t ttl_ms = 0;      // Membership lifetime on join, in milliseconds.
  std::string mask{};       // Multi-shard joins only. Bit i identifies shard i, low bit first.
  uint64_t sequence = 0;    // Consecutive renewal number, zero for other operations.
};
struct Reply {
  Member member{};                 // Assigned member for join and renew.
  uint32_t remaining_ms = 0;       // Time remaining at the authoritative store clock.
  std::vector<std::string> masks;  // One optional shard bitmap for each member returned by List.
  std::vector<Member> members;     // Ordered live membership for a single snapshot.
};
}  // namespace kyte::root::topology
