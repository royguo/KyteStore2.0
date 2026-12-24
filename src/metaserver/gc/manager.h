#pragma once

#include "metaserver/store.h"

namespace kyte::meta {
class Service;

// One catalog worker owns this volatile cursor. Restarting at zero rediscovers all durable work.
struct ReclaimSweep {
  uint64_t after = 0;  // Last visited Blob ID in this queue. Zero starts a sweep.
  uint64_t end = 0;    // Highest eligible Blob ID when this pass began. Zero opens a new pass.
};

struct ReclaimTurn {
  ReclaimSweep prefix;           // Position in the queue of released Blob prefixes.
  ReclaimSweep detached;         // Independent position in the queue of detached Groups.
  ReclaimSweep trim;             // Independent cursor over Groups with full clusters pending.
  uint32_t trim_batches = 0;     // Immutable per-instance work tickets issued this turn.
  uint64_t trim_bytes = 0;       // Eligible physical cluster bytes, counting replicas.
  bool progressed = false;       // The last committed turn consumed a marker or retired a Group.
  uint32_t prefix_groups = 0;    // Released mappings retired in this transaction.
  uint32_t detached_groups = 0;  // Detached suffix Groups retired in this transaction.
  uint64_t prefix_bytes = 0;     // Released logical bytes before protection, excluding in-Group cuts.
  uint64_t detached_bytes = 0;   // Formerly mapped suffix bytes before protection.
};

// Expand durable logical releases into the shared physical queue. The caller owns
// the transaction, retries and cursor publication. No disk RPC may run in a sweep.
class GcManager {
 public:
  explicit GcManager(Service& service) : service_(service) {}
  void Sweep(Transaction&, uint32_t limit, ReclaimTurn&);

 private:
  void ReclaimClusters(Transaction&, size_t limit, ReclaimTurn&);
  void ReclaimDetached(Transaction&, size_t limit, ReclaimTurn&);
  void ReclaimPrefix(Transaction&, size_t limit, ReclaimTurn&);
  static StorePage NextReclaimJobs(Transaction&, Table, ReclaimSweep&, size_t limit);
  Service& service_;  // Owns task identity and the transactional lifecycle helpers.
};
}  // namespace kyte::meta
