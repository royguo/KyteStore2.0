#pragma once

#include <chrono>

#include "neofs/sdk.h"

namespace neofs::test {
// The new owner can be ready before an existing SDK refreshes its CO routes.
// Probe only GetStats. Never replay an upload or retry a failed data assertion.
inline sdk::Status WaitForOwner(auto probe, auto now, auto sleep) {
  const auto deadline = now() + std::chrono::seconds(9);
  for (;;) {
    auto status = probe();
    if (status.code != KYTESTORE_UNAVAILABLE || now() >= deadline) return status;
    sleep(std::chrono::milliseconds(100));
  }
}
}  // namespace neofs::test
