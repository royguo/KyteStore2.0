#pragma once

#include <cstdint>

namespace neofs::sdk {
enum class LockType : uint8_t { kUnlock, kRead, kWrite };
// Record locks identify a process within one client. Whole-file BSD locks
// identify the open description and never conflict with record locks.
struct AdvisoryLock {
  LockType type = LockType::kUnlock;  // Read locks are shared. Write locks are exclusive.
  bool whole_file = false;            // BSD lock, independent of POSIX byte ranges.
  uint64_t owner = 0;                 // Opaque process owner supplied by the kernel. Ignored for BSD.
  uint64_t first = 0;                 // First byte, inclusive.
  uint64_t last = INT64_MAX;          // Inclusive. INT64_MAX includes all future growth.
  uint32_t pid = 0;                   // Informational holder PID, not an owner identity.
  bool operator==(const AdvisoryLock&) const = default;
};
}  // namespace neofs::sdk
