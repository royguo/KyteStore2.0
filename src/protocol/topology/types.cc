#include "protocol/topology/types.h"

#include <algorithm>
#include <bitset>

#include "common/system_util.h"

namespace kyte::root::topology {
using kytestore::SystemUtil;
bool ValidPlacement(uint16_t shards, uint8_t read_only, kytestore_shard_placement_t p) {
  if (!ValidRole(read_only, p.count != 0, p.shard_only) || p.count > shards || (p.count && !p.shard_ids)) return false;
  if (p.count <= 1) return !p.count || p.shard_ids[0] < shards;
  std::bitset<UINT16_MAX> used;
  for (size_t i = 0; i < p.count; ++i) {
    const auto id = p.shard_ids[i];
    if (id >= shards || used[id]) return false;
    used.set(id);
  }
  return true;
}

bool ValidMask(const Member& m, uint16_t shards, std::string_view mask) {
  if (m.shard_id >= shards || !ValidRole(m.read_only, m.pinned, m.shard_only)) return false;
  if (mask.empty()) return true;
  if (!m.pinned || mask.size() != MaskBytes(shards)) return false;
  uint16_t first = UINT16_MAX, last = 0;
  EachShard(m, mask, [&](uint16_t id) {
    first = std::min(first, id);
    last = id;
  });
  return first == m.shard_id && last > first && last < shards;
}

Result Request::Validate() const {
  if (!cluster || !ns || !shards || group.empty() || group.size() > 128 ||
      std::any_of(group.begin(), group.end(), [](unsigned char c) { return c < 32 || c == 127; }))
    return {Code::kInvalidArgument, "invalid topology scope"};
  if (op != Op::Join && !mask.empty()) return {Code::kInvalidArgument, "unexpected placement"};
  if (op == Op::List) return {};
  uint64_t high, low;
  if (!SystemUtil::ParseStorageId(incarnation, high, low) || !(high || low))
    return {Code::kInvalidArgument, "invalid registration incarnation"};
  if (op == Op::Join) {
    if (member.sdk_id || !member.ipv4 || !member.port || !ttl_ms || ttl_ms > kMaxLeaseMs || sequence ||
        (!member.pinned && member.shard_id) || !ValidMask(member, shards, mask))
      return {Code::kInvalidArgument, "invalid member or TTL"};
  } else if (!member.sdk_id || (op == Op::Renew && !sequence) || (op != Op::Renew && op != Op::Leave)) {
    return {Code::kInvalidArgument, "invalid membership ticket"};
  }
  return {};
}

}  // namespace kyte::root::topology
