#pragma once

#include <cstddef>
#include <cstdint>

namespace kytestore::rpc {
// Snapshot of one eligible dispatcher in an existing resource pool. Queue estimates
// influence placement only. Admission and socket ownership remain with the dispatcher.
struct DispatcherLoad {
  enum State { Cold, Connecting, Ready };
  State state;      // No connection, binding in progress, or ready to dispatch.
  size_t requests;  // Outstanding work, including callers waiting for the binding.
  size_t permits;   // Concurrent RPCs before the ready queue starts growing.
};

// The caller supplies a nonempty set of interchangeable dispatchers. Ordered work
// bypasses this selection. Never divert an available permit to wait for a batch.
template <class Inspect>
uint32_t SelectDispatcher(uint32_t count, uint32_t home, size_t queue_limit, Inspect inspect) {
  uint32_t best = count, cold = count, pending = count;
  size_t load = SIZE_MAX, waiting = SIZE_MAX;
  for (uint32_t i = 0; i < count; ++i) {
    const auto slot = inspect(i);
    if (slot.state == DispatcherLoad::Cold) {
      if (cold == count) cold = i;
    } else if (slot.state == DispatcherLoad::Connecting) {
      if (slot.requests < waiting) {
        pending = i;
        waiting = slot.requests;
      }
    } else {
      if (slot.requests < slot.permits) return i;
      if (slot.requests < load) {
        best = i;
        load = slot.requests;
      }
    }
  }
  if (best == count && pending == count) return home;
  // Share the first bind and allow one speculative expansion under normal load.
  // Once a pending bind would overflow on wakeup, use another budgeted dispatcher.
  if (load >= queue_limit && pending < count) {
    if (waiting >= queue_limit && cold < count) return cold;
    if (waiting < load) return pending;
  }
  return pending == count && cold < count ? cold : best;
}
}  // namespace kytestore::rpc
