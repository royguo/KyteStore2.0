#pragma once

#include <array>
#include <mutex>

#include "protocol/topology/types.h"

namespace kyte::coordinator {
class CoordinatorStore;
namespace topology {
// One cache per Coordinator store. A new store, an evicted entry or a missed
// deadline only requires another read-only snapshot of the registration group.
class RouteCache {
 public:
  void Attach(CoordinatorStore&, const Request&, Reply& renewal);

 private:
  struct Slot {
    std::mutex mutex;   // One refresh per slot. Other renewals can complete without waiting for a scan.
    std::string scope;  // Full namespace and group key. Hash collisions cannot mix snapshots.
    Reply snapshot;     // Last complete List with its authoritative observation and earliest expiry.
  };
  std::array<Slot, 16> slots_;  // Bound the number of retained groups independently of registration churn.
};
}  // namespace topology
}  // namespace kyte::coordinator
