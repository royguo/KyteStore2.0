#pragma once

#include <cstdint>
#include <string>

namespace neofs {
inline std::string ShardResource(uint16_t shard) { return "neofs.shard." + std::to_string(shard); }
inline std::string SegmentPrefix(uint16_t shard) { return ShardResource(shard) + ".segment."; }
}  // namespace neofs
