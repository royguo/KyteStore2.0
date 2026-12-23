#pragma once
#include <set>

#include "protocol.h"

namespace neofs {
// Cross-owner edits and resumable recursive cleanup use coordination. File data and extent
// ownership never follow a name. The top byte of each serial identifies its
// durable slot on shard zero. Slot zero serializes cycle checks. Independent
// removals use bounded, concurrently recoverable slots with no per-ID tombstones.
inline constexpr size_t kEditSlots = 17;
inline constexpr uint64_t kEditSerialMask = (uint64_t{1} << 56) - 1;
inline constexpr size_t EditSlot(uint64_t serial) { return serial >> 56; }
// Row families in the durable transaction table.
inline constexpr uint64_t kParticipant = 1, kDecision = 2, kFrozen = 3;
inline bool Removal(Op op) { return op == Op::Rmdir || op == Op::Unlink || op == Op::FreezeDirectory; }
enum class Phase : uint32_t { Inspect = 1, Parent, Prepare, Apply, Release, LoadDecision, SaveDecision };
enum class Decision : uint8_t { Idle, Preparing, Committed };
struct NamespaceEdit {
  uint64_t serial = 0;              // Monotonic, durable across coordinator restarts.
  Decision state = Decision::Idle;  // Recovery aborts Preparing and redoes Committed.
  Request edit{};                   // One link, move, replacement, removal or freeze.
  Inode source = 0;                 // Stable inode captured before prepare and verified under lock.
  Inode target = 0;                 // Expected victim. Zero means the destination must be absent.
  bool directory = false;           // Both existing entries must have this type.
  Inode VictimDirectory() const { return !directory ? 0 : IsRename(edit.op) ? target : source; }
  bool Scoped() const { return Removal(edit.op) || VictimDirectory(); }
  std::string Encode() const;
  bool Decode(std::string_view bytes, uint16_t count);
  bool Participates(uint16_t shard, uint16_t count) const;
  std::set<uint16_t> Participants(uint16_t count) const;
};
Request Command(Phase phase, std::string bytes = {}, uint64_t serial = 0);
bool ValidNamespaceEdit(const Request& edit, uint16_t count);
}  // namespace neofs
