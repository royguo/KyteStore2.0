#pragma once

#include <chrono>

#include "kytestore/cpp/runtime.h"
#include "model.h"

namespace neofs {
// Both the owner and the SDK can retry the same immutable bytes after a
// transport failure. Leave missing locations and integrity to the caller.
inline Status RetryImmutableRead(auto attempt) {
  for (unsigned i = 0;; ++i) {
    auto s = attempt();
    if (i == 2 ||
        (s.code != KYTESTORE_IO_TIMEOUT && s.code != KYTESTORE_UNAVAILABLE && s.code != KYTESTORE_DEADLINE_EXCEEDED))
      return s;
    // A helper may share its only Photon worker with the IO it is waiting for.
    kytestore::BlobSdkEvent{}.WaitFor(std::chrono::milliseconds(1u << i));
  }
}
}  // namespace neofs
