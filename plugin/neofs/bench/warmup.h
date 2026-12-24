#pragma once

#include "neofs/sdk.h"

namespace neofs::sdk::bench {
// A fresh cluster can admit file operations before the first space report
// from every owner reaches shard zero. Wait only during benchmark setup.
// Transport failures and an incomplete sample at the deadline remain errors.
inline Status InitialSpaceReports(auto sample, auto wait) {
  for (;;) {
    SpaceUsage usage;
    auto s = sample(usage);
    if (!s.ok() || usage.Complete()) return s;
    if (!wait()) return {KYTESTORE_UNAVAILABLE, "incomplete initial NeoFS space reports"};
  }
}
}  // namespace neofs::sdk::bench
