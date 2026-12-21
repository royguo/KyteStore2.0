#pragma once
#include <chrono>

#include "protocol.h"

namespace neofs::sdk::internal {
// UNAVAILABLE from the route cache or the peer transport means the request
// has not started execution on the owner. Reply decoding must stay outside this loop.
// A lost response may hide a committed mutation and is never safe to replay.
inline Status Dispatch(auto resolve, auto send, auto wait, bool retry = false) {
  for (unsigned attempt = 0;; ++attempt) {
    uint64_t owner = 0;
    // An async attempt may already have missed the local route cache. Consume
    // its first retry interval here, outside the Peer completion callback.
    auto s = !attempt && retry ? Error(KYTESTORE_UNAVAILABLE) : resolve(owner);
    if (s.code == KYTESTORE_NOT_FOUND) return Error(KYTESTORE_UNAVAILABLE);  // Known vacant shard.
    if (s.ok()) s = send(owner);
    if (s.code != KYTESTORE_UNAVAILABLE || attempt == 11) return s;
    // Allow a background refresh to race these retries. The total wait
    // of 1,515 ms can end before the next membership heartbeat.
    wait(std::chrono::milliseconds(attempt < 6 ? 5u << attempt : 240u));
  }
}
}  // namespace neofs::sdk::internal
