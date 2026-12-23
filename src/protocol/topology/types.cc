#include "protocol/topology/types.h"

#include <algorithm>
#include <bitset>

#include "common/system_util.h"

namespace kyte::coordinator::topology {
using kytestore::SystemUtil;
bool ValidPlacement(uint16_t shards, uint8_t read_only, kytestore_shard_placement_t p) {
  if (read_only > 1 || !p.count || p.count > shards || !p.shard_ids) return false;
  if (p.count == 1) return p.shard_ids[0] < shards;
  std::bitset<UINT16_MAX> used;
  for (size_t i = 0; i < p.count; ++i) {
    const auto id = p.shard_ids[i];
    if (id >= shards || used[id]) return false;
    used.set(id);
  }
  return true;
}

bool ValidMask(const Member& m, uint16_t shards, std::string_view mask) {
  if (m.shard_id >= shards || m.read_only > 1) return false;
  if (mask.empty()) return true;
  if (mask.size() != MaskBytes(shards)) return false;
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
  if (known_revision && op != Op::Renew) return {Code::kInvalidArgument, "unexpected topology revision"};
  if (op != Op::Join && !mask.empty()) return {Code::kInvalidArgument, "unexpected placement"};
  if (op != Op::PositionUpdate && position_state) return {Code::kInvalidArgument, "unexpected position"};
  if (op == Op::List) return {};
  uint64_t high, low;
  if (!SystemUtil::ParseStorageId(incarnation, high, low) || !(high || low))
    return {Code::kInvalidArgument, "invalid registration incarnation"};
  if (op == Op::PositionUpdate) {
    if (!member.sdk_id || !sequence || member.shard_id >= shards || position_state < KYTESTORE_POSITION_READY ||
        position_state > KYTESTORE_POSITION_WITHDRAWN || member.read_only || member.ipv4 || member.port ||
        member.capabilities || ttl_ms)
      return {Code::kInvalidArgument, "invalid position update"};
    return {};
  }
  if (op == Op::Join) {
    if (member.sdk_id || !member.ipv4 || !member.port || !ttl_ms || ttl_ms > kMaxLeaseMs || sequence ||
        !ValidMask(member, shards, mask))
      return {Code::kInvalidArgument, "invalid member or TTL"};
  } else if (!member.sdk_id || (op == Op::Renew && !sequence) || (op != Op::Renew && op != Op::Leave)) {
    return {Code::kInvalidArgument, "invalid membership ticket"};
  }
  return {};
}

}  // namespace kyte::coordinator::topology
