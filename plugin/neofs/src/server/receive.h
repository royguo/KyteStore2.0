#pragma once

#include "protocol.h"
#include "server/telemetry.h"

namespace neofs {
// Common boundary after Peer admission. Look up the shard from the wire, not
// from a caller hint. Keep its reference alive across any suspension in Handle.
// Only a participant command needs the identity of the namespace coordinator.
inline Status ReceiveShard(uint64_t sender, std::string_view frame, uint16_t count, Telemetry& telemetry, auto&& lookup,
                           auto&& coordinator, auto&& dispatch) {
  uint16_t id;
  if (!RequestShard(frame, count, id)) {
    telemetry.malformed.fetch_add(1, std::memory_order_relaxed);
    return Error(KYTESTORE_PROTOCOL_ERROR);
  }
  auto local = lookup(id);
  if (!local) {
    ++telemetry.unmounted;
    return Error(KYTESTORE_UNAVAILABLE);
  }
  const bool trusted = IsParticipantCommand(frame);
  if (trusted) {
    auto s = coordinator(sender);
    if (!s.ok()) return s;
  }
  return dispatch(id, local->service, trusted);
}
}  // namespace neofs
