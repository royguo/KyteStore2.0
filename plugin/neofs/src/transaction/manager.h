#pragma once

#include <atomic>
#include <mutex>

#include "components/fanout.h"
#include "index/namespace_plan.h"

namespace neofs::transaction {
// One instance per coordinator grant. Exchange enters the local durable FIFO
// or calls the authenticated peer using that same grant. No thread or log is
// owned here. Both foreground and maintenance run the same recovery path.
class TransactionManager {
 public:
  TransactionManager(uint16_t count, uint32_t parallelism, components::Fanout helpers, Exchange exchange,
                     const Pending& recovered);
  // Failed admission is safe to retry at the transport. Once admitted the
  // outcome must be encoded as a business reply, even on a failed RPC.
  Status Execute(const NamespacePlan& plan, Status& outcome);
  Status Recover();

 private:
  Status Drive(size_t slot, const NamespacePlan* plan);
  Status Save(const NamespaceEdit&);
  Status Finish(NamespaceEdit&);
  Status Broadcast(const NamespaceEdit&, Phase, uint32_t admission = 0);
  // Decision ownership crosses RPC and journal waits. A second coroutine
  // on the same OS thread must be able to try the slot without reentering
  // a native mutex. Contention is reported before the first participant.
  struct SlotGate {
    bool try_lock() noexcept { return !busy.test_and_set(std::memory_order_acquire); }
    void unlock() noexcept { busy.clear(std::memory_order_release); }
    std::atomic_flag busy{};  // Protects one pending binding through release.
  };
  struct CoordinatorSlot {
    SlotGate gate;  // Try only, never park a peer behind another edit.
    // Source name of an unresolved decision, cleared only after durable release.
    std::optional<Binding> pending;
  };
  std::array<CoordinatorSlot, kEditSlots> edits_;  // Slot zero orders moves, the others serve concurrent removals.
  const uint16_t count_;                           // Shards in this filesystem.
  const uint32_t parallelism_;                     // Participant fanout limit from the shared runtime.
  components::Fanout helpers_;                     // Borrows the process-wide allocation.
  Exchange send_;                                  // Local FIFO and peer commands bound to this grant.
};
}  // namespace neofs::transaction
