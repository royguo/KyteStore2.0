#pragma once
#include <chrono>

#include "protocol.h"

namespace neofs::sdk::internal {
// UNAVAILABLE from the route cache or the peer transport means the request
// has not entered the owner FIFO. Reply decoding must stay outside this loop.
// A lost response may hide a committed mutation and is never safe to replay.
inline Status Dispatch(auto resolve, auto send, auto wait, bool retry = false) {
  for (unsigned attempt = 0;; ++attempt) {
    uint64_t owner = 0;
    // An async attempt may already have missed the local route cache. Consume
    // its first retry interval here, away from the peer I/O thread.
    auto s = !attempt && retry ? Error(KYTESTORE_UNAVAILABLE) : resolve(owner);
    if (s.code == KYTESTORE_NOT_FOUND) return Error(KYTESTORE_UNAVAILABLE);  // Known vacant shard.
    if (s.ok()) s = send(owner);
    if (s.code != KYTESTORE_UNAVAILABLE || attempt == 11) return s;
    // Cover one background route refresh interval. The first six waits
    // total 315 ms. Cap later waits so a busy directory cannot spin.
    wait(std::chrono::milliseconds(attempt < 6 ? 5u << attempt : 240u));
  }
}
}  // namespace neofs::sdk::internal
