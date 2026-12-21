#pragma once
#include <chrono>
#include <cstdio>

#include "kytestore/cpp/runtime.h"

namespace neofs {
// CO may exhaust its own retries on a transaction abort during concurrent
// joins. Only BUSY caused by CONFLICT confirms a rejected attempt. A plain
// CONFLICT can mean a live owner, and a timeout can hide a committed join.
// The Peer API tears down the failed listener before returning to us.
inline kytestore::Status RegisterPeer(uint16_t ns, auto open, auto wait) {
  for (unsigned i = 0;; ++i) {
    auto s = open();
    if (s.ok()) return s;
    const bool aborted = s.code == KYTESTORE_BUSY && s.cause_code == KYTESTORE_CONFLICT;
    const unsigned delay = aborted && i < 4 ? 10u << i : 0;
    std::fprintf(stderr, "NeoFS startup namespace=%u stage=peer_open attempt=%u status=%d cause=%d retry_ms=%u\n", ns,
                 i + 1, s.code, s.cause_code, delay);
    if (!delay) return s;
    wait(std::chrono::milliseconds(delay));
  }
}
inline kytestore::Status RegisterPeer(uint16_t ns, auto open) {
  // NM opens the peer on a runtime worker. A CO conflict must leave that
  // worker available to finish unrelated Blob requests during backoff.
  return RegisterPeer(ns, open, [](auto delay) { kytestore::BlobSdkEvent{}.WaitFor(delay); });
}
}  // namespace neofs
