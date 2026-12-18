#pragma once

#include <algorithm>

#include "kytestore/c/lease.h"
#include "model.h"

namespace neofs {
// A backend serialization abort is distinct from an active owner's BUSY.
// Only retry the former. A timeout or missing receipt may already have
// changed ownership. Never turn a failed renewal into a new acquisition.
inline Status RetryLeaseTransaction(uint64_t owner, auto wait, auto request) {
  for (unsigned attempt = 0;; ++attempt) {
    auto s = request();
    if (s.code != KYTESTORE_BUSY || s.cause_code != KYTESTORE_CONFLICT || attempt == 3) return s;
    wait((10u << attempt) + owner % 7);
  }
}

// Only an explicit BUSY on renewal permits another attempt. A stale owner/fence
// returns CONFLICT. A retry can neither acquire a lease nor publish a new head.
struct Renewal {
  kytestore_status_t code;  // Final status, including locally rejected late successes.
  int64_t deadline;         // Conservative steady-clock deadline in ms, zero on failure.
  unsigned attempts;        // Calls made to MS.
};

inline kytestore_status_t RenewalStatus(const kytestore_lease_state_t& grant,
                                        const kytestore_lease_renewal_result_t& reply) {
  if (reply.code) return reply.code;
  if (reply.state.owner != grant.owner || reply.state.fence != grant.fence) return KYTESTORE_CONFLICT;
  return KYTESTORE_OK;
}
inline Renewal RenewBefore(uint64_t owner, int64_t expires, uint32_t ttl_ms, auto now, auto wait, auto renew) {
  unsigned attempts = 0;
  unsigned backoff = 10;
  for (;;) {
    auto start = now();
    if (start >= expires) return {KYTESTORE_UNAVAILABLE, 0, attempts};
    ++attempts;
    auto status = renew();
    auto end = now();
    if (end >= expires || end >= start + ttl_ms) return {KYTESTORE_UNAVAILABLE, 0, attempts};
    if (status.ok()) {
      return {KYTESTORE_OK, start + ttl_ms, attempts};
    }
    if (status.code != KYTESTORE_BUSY) return {status.code, 0, attempts};
    // A burst of serialization conflicts can outlast the first few backoffs.
    // Spend only the existing lease. Bound the retry rate even for a long TTL.
    const auto delay = static_cast<int64_t>(backoff + owner % 7);
    if (delay >= expires - end) return {KYTESTORE_BUSY, 0, attempts};
    if (!wait(delay)) return {KYTESTORE_UNAVAILABLE, 0, attempts};
    backoff = std::min(240u, backoff * 2);
  }
}
}  // namespace neofs
