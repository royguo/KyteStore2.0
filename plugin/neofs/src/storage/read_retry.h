#pragma once

#include <chrono>

#include "kytestore/cpp/runtime.h"
#include "model.h"

namespace neofs {
// Both the owner and the SDK can retry the same immutable bytes after a
// transient failure. Leave missing locations and integrity to the caller.
inline Status RetryImmutableRead(auto attempt) {
  for (unsigned i = 0;; ++i) {
    auto s = attempt();
    if (s.ok() || i == 2) return s;
    // CS protects an entire chunk during trim, including live neighbors.
    // All replicas can be busy at once. Keep the same two retries and the
    // exact address, allowing a longer drain only for a plain BUSY result.
    const bool busy = s.code == KYTESTORE_BUSY && !s.cause_code;
    if (!busy && s.code != KYTESTORE_IO_TIMEOUT && s.code != KYTESTORE_UNAVAILABLE &&
        s.code != KYTESTORE_DEADLINE_EXCEEDED)
      return s;
    // A helper may share its only Photon worker with the IO it is waiting for.
    kytestore::BlobSdkEvent{}.WaitFor(std::chrono::milliseconds((busy ? 8u : 1u) << i));
  }
}
}  // namespace neofs
