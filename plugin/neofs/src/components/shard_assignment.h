#pragma once

#include <compare>
#include <cstddef>
#include <cstdint>
#include <map>
#include <set>
#include <span>
#include <vector>

namespace neofs::components {
// Compute the same temporary owners independently from one ordered membership
// snapshot. A preferred owner always wins. Only vacancies can be reassigned.
// Ties use the first preferred shard, independent of registration order.
struct ShardMember {
  uint64_t id = 0;        // Live process identity, zero for an unoccupied slot.
  bool takeover = false;  // Eligible to adopt a vacant slot.
};
struct ShardAssignment {
  std::vector<uint16_t> source;  // Preferred slot supplying the endpoint for each shard. Unassigned slots map to self.
  uint16_t nodes = 0;            // Distinct live processes, excluding clients and holes.
};
inline ShardAssignment AssignShards(std::span<const ShardMember> slots) {
  ShardAssignment result;
  result.source.resize(slots.size());
  struct Load {
    size_t shards;   // Number of preferred and already assigned temporary shards.
    uint16_t first;  // Lowest preferred slot. Stable tie-break across registrations.
    auto operator<=>(const Load&) const = default;
  };
  std::map<uint64_t, Load> loads;
  for (size_t i = 0; i < slots.size(); ++i) {
    result.source[i] = i;
    if (!slots[i].id) continue;
    auto& load = loads.try_emplace(slots[i].id, Load{0, static_cast<uint16_t>(i)}).first->second;
    ++load.shards;
  }
  result.nodes = loads.size();
  std::set<Load> eligible;
  for (const auto& item : loads) {
    const auto& load = item.second;
    if (slots[load.first].takeover) eligible.insert(load);
  }
  for (size_t i = 0; i < slots.size() && !eligible.empty(); ++i) {
    if (slots[i].id) continue;
    auto lightest = eligible.extract(eligible.begin());
    result.source[i] = lightest.value().first;
    ++lightest.value().shards;
    eligible.insert(std::move(lightest));
  }
  return result;
}
}  // namespace neofs::components
