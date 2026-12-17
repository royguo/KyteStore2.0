#pragma once
#include <set>

#include "protocol.h"

namespace neofs {
// Only cross-owner namespace edits need coordination. File data and extent
// ownership never follow a name. Shard zero persists one decision at a time.
enum class Phase : uint32_t { Inspect = 1, Parent, Prepare, Apply, Release, LoadDecision, SaveDecision };
enum class Decision : uint8_t { Idle, Preparing, Committed };
struct Move {
  uint64_t serial = 0;              // Monotonic, durable across coordinator restarts.
  Decision state = Decision::Idle;  // Recovery aborts Preparing and redoes Committed.
  Request edit{};                   // One rename, replace or unlink, bounded by two component names.
  Inode source = 0;                 // Stable inode captured before prepare and verified under lock.
  Inode target = 0;                 // Expected victim. Zero means the destination must be absent.
  bool directory = false;           // Both existing entries must have this type.
  std::string Encode() const;
  bool Decode(std::string_view bytes, uint16_t count);
  std::set<uint16_t> Participants(uint16_t count) const;
};
Request Command(Phase phase, std::string bytes = {}, uint64_t serial = 0);
bool ValidMove(const Request& edit, uint16_t count);
}  // namespace neofs
