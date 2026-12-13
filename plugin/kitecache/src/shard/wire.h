#pragma once
#include "kytestore/kitecache/kitecache.h"
#include "operation.h"

namespace kytestore::kitecache {
// PeerConnection scopes the frame by cluster, namespace, group and SDK IDs. The owner also checks
// the placement revision and recomputes the bucket from the binary key before accessing local data.
struct Forwarded {
  uint16_t source_shard;  // First registered role of the sending SDK, including standby writers.
  uint32_t bucket;        // Zero-based bucket selected at the origin.
  uint64_t revision;      // RS assignment revision paired with the origin's route.
  Request request;        // Views into the request body, valid through dispatch only.

  uint8_t age = 0;  // Hop count. Only the origin (zero) can emit a request and the receiver must see one.

  Status Encode(const KiteCacheOptions&, std::string& bytes) const;
  static Status Decode(const KiteCacheOptions&, std::string_view bytes, Forwarded& result);
  // Only the receiver's pre-admission routing check may return this pair. No storage call has run.
  static Status Moved() { return {KYTESTORE_BUSY, "cache route changed", KYTESTORE_CONFLICT}; }
  static bool IsMoved(const Status& s) { return s.code == KYTESTORE_BUSY && s.cause_code == KYTESTORE_CONFLICT; }
  static Status Complete(const Request&, Status, std::string& reply, std::string& output);
};
}  // namespace kytestore::kitecache
