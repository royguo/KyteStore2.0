#pragma once

#include <chrono>

#include "neofs/sdk/types.h"

namespace neofs::sdk::internal {
// Concurrent checkpoint cleanup can freeze a directory or remove a listed
// child. Retries start from an empty count. Never retry a missing root or
// replay a caller-supplied visitor with side effects.
inline Status ReadSummary(ContentSummary& out, auto&& walk, auto&& pause) {
  for (unsigned attempt = 0;; ++attempt) {
    ContentSummary next{};
    auto s = walk(next);
    if (s.ok()) {
      out = next;
      return {};
    }
    const bool missing_child = s.code == KYTESTORE_NOT_FOUND && next.directory_count != 0;
    if (attempt == 3 || (!missing_child && s.code != KYTESTORE_BUSY)) return s;
    pause(std::chrono::milliseconds(10 << attempt));
  }
}
}  // namespace neofs::sdk::internal
