#pragma once

#include <cstddef>
#include <set>

#include "kytestore/c/status.h"

namespace neofs {
// This set belongs to one Peer registration. CO placement changes can move
// a healthy temporary assignment, but cannot clear a terminal local failure.
// The manager is the sole writer. Metrics copy the set under the table lock.
class ShardIsolation {
 public:
  // Only a failure attributable to a particular grant or journal is local.
  // A shared renewal failure or a lost CO identity bypasses this policy.
  static bool Local(kytestore_status_t code) {
    switch (code) {
      case KYTESTORE_OK:  // Grant expired independently of any FIFO job.
      case KYTESTORE_CLOSED:
      case KYTESTORE_CONFLICT:
      case KYTESTORE_BUSY:
      case KYTESTORE_UNAVAILABLE:
      case KYTESTORE_IO_TIMEOUT:
      case KYTESTORE_DEADLINE_EXCEEDED:
      case KYTESTORE_OUTCOME_UNKNOWN:
      case KYTESTORE_NO_SPACE:
      case KYTESTORE_IO_ERROR:
      case KYTESTORE_CRC_FAILED:
      case KYTESTORE_CORRUPTION:
      case KYTESTORE_OFFSET_MISMATCH:
      case KYTESTORE_CHUNK_BROKEN:
      case KYTESTORE_CHUNK_DELETED:
        return true;
      default:
        return false;
    }
  }

  bool Block(uint16_t shard) { return blocked_.insert(shard).second; }
  bool Blocked(uint16_t shard) const { return blocked_.contains(shard); }
  const std::set<uint16_t>& BlockedShards() const { return blocked_; }
  bool StopNode(size_t healthy) const { return !healthy && !blocked_.empty(); }

 private:
  std::set<uint16_t> blocked_;  // Only failed IDs, never per-IO state.
};
}  // namespace neofs
