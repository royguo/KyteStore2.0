#pragma once
#include <sched.h>

#include <array>

#include "service/cpu/topology.h"

namespace kyte::v2::local::cpu {
struct Request {
  int owner = -1;                     // Explicit logical RTC CPU, -1 selects automatically.
  int numa = -1;                      // Preferred NUMA node, -1 uses device locality.
  std::span<const unsigned> helpers;  // Explicit logical IDs for background work, empty selects automatically.
  bool smt = false;                   // Permit two opted-in RTCs on distinct logical CPUs of one core.
  unsigned count = 1;                 // Total RTCs including the first disk owner.
  bool up_to = false;                 // Preview only. An automatic budget may fit fewer workers, never zero.
};

enum class Use { Free, Helper, Rtc };
using Occupancy = std::array<Use, CPU_SETSIZE>;  // Indexed by Linux logical CPU ID.

struct Placement {
  int owner = -1;                 // Logical CPU bound to RTC 0, the disk owner.
  int node = -1;                  // Actual NUMA node of the disk owner.
  std::vector<unsigned> helpers;  // Logical CPU mask shared by background threads.
  bool sibling_busy = false;      // Another opted-in RTC held a sibling at allocation time.
  std::vector<unsigned> workers;  // RTC order, with the disk owner first.

  // Stateless policy. No affinity changes, lock acquisition or device discovery.
  static Result Plan(const Topology&, const Request&, const Occupancy&, Placement&);
};
}  // namespace kyte::v2::local::cpu
