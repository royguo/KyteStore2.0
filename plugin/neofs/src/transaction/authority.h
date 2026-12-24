#pragma once

#include <mutex>

#include "protocol.h"

namespace neofs::transaction {
// A participant can see a gap between two READY positions. A previously
// confirmed grant can disprove a claim during that gap but can never grant
// access on its own. Only an exact match in a current route may proceed.
class CoordinatorFence {
 public:
  Status Check(uint64_t sender, uint64_t source, const Status& route, uint64_t owner, uint64_t epoch) {
    if (!sender || !source) return Error(KYTESTORE_INVALID_ARGUMENT);
    // The caller resolved the route before entering this short section.
    // Never advance the fence from the peer's unverified source field.
    std::lock_guard lock(mutex_);
    if (route.ok() && owner && epoch > confirmed_) {
      confirmed_ = epoch;
      peer_ = owner;
    }
    if (source < confirmed_ || (source == confirmed_ && sender != peer_)) return Error(KYTESTORE_INVALID_ARGUMENT);
    if (!route.ok() || source != epoch || sender != owner) return Error(KYTESTORE_UNAVAILABLE);
    return {};
  }

 private:
  std::mutex mutex_;        // Protects the pair below across Peer workers. No RPC or FIFO wait under it.
  uint64_t confirmed_ = 0;  // Highest READY grant for shard zero seen on this NM.
  uint64_t peer_ = 0;       // SDK ID of that grant's unique owner.
};
}  // namespace neofs::transaction
