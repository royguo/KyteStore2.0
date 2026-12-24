#pragma once

#include <array>
#include <functional>
#include <optional>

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
enum class Phase : uint32_t { Inspect = 1, Parent, Prepare, Apply, Release, LoadDecision, SaveDecision };
enum class Decision : uint8_t { Idle, Preparing, Committed };
Request Command(Phase phase, std::string bytes = {}, uint64_t serial = 0);

namespace transaction {
using Exchange = std::function<Status(uint16_t, const Request&, Reply&)>;
// Routing hint for retries. Only the durable decision determines replay.
struct Binding {
  Inode parent;      // Parent captured before Prepare.
  std::string name;  // Exact binding, never a hash used as identity.
  bool operator==(const Binding&) const = default;
};
using Pending = std::array<std::optional<Binding>, kEditSlots>;
}  // namespace transaction
}  // namespace neofs
