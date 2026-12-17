#pragma once

#include "components/shard_range.h"
#include "neofs/types.h"

namespace neofs {
inline constexpr Inode kRoot = 1;
inline constexpr Inode kStriped = Inode{1} << 63;
inline bool IsStriped(Inode directory) { return directory == kRoot || (directory & kStriped); }
inline constexpr Inode kSequenceLimit = Inode{1} << 47;
inline Inode Sequence(Inode id) { return (id & ~kStriped) >> 16; }
inline bool ValidDirectory(Inode id, uint16_t count) {
  return count && (id == kRoot || (Sequence(id) != 0 && static_cast<uint16_t>(id) < count));
}

// A striped inode embeds an immutable width in its sequence modulo (shards - 1).
// Choose the first unused sequence with the requested residue. This skips at most
// shards - 2 numbers per striped mkdir, never per file, with one durable high-water mark.
// A one-owner filesystem also supports the explicit permanent all-owner layout.
inline Inode StripedSequence(Inode next, uint16_t shards, uint16_t width) {
  if (shards <= 2) return next;
  const unsigned period = shards - 1;
  const unsigned residue = width - 2;
  return next + (residue + period - ((next - 1) % period)) % period;
}

inline components::ShardRange Placement(Inode dir, uint16_t shards) {
  if (!IsStriped(dir)) return {shards, static_cast<uint16_t>(dir), 1};
  if (dir == kRoot || shards <= 2) return {shards, 0, shards};
  const uint16_t width = 2 + (Sequence(dir) - 1) % (shards - 1);
  if (width == shards) return {shards, 0, shards};
  // Siblings under one local parent share the same home. Mix the entire inode
  // so that narrow directories do not all use the first few physical shards.
  uint64_t h = (dir ^ (dir >> 30)) * 0xbf58476d1ce4e5b9ULL;
  h = (h ^ (h >> 27)) * 0x94d049bb133111ebULL;
  const auto first = static_cast<uint16_t>((h ^ (h >> 31)) % shards);
  return {shards, first, width};
}

inline uint16_t RouteRank(Inode parent, uint64_t rank, uint16_t shards) {
  return Placement(parent, shards).ForHash(rank);
}
}  // namespace neofs
