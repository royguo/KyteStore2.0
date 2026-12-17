#pragma once

#include "kytestore/cpp/sdk.h"
#include "neofs/types.h"

namespace neofs {
// A fresh, unpublished checkpoint may hit an unavailable placement before any
// data is accepted. Give the same handle one chance to replace its failed
// candidate. A published segment always starts with a nonempty checkpoint.
// Ambiguous results and active tails are never replayed, even after a timeout.
inline Status AppendAt(uint64_t offset, size_t length, auto append) {
  kytestore::BlobAppendResult result{};
  auto s = append(result);
  if (!offset && s.code == KYTESTORE_UNAVAILABLE && !s.cause_code) {
    result = {};
    s = append(result);
  }
  if (!s.ok()) return s;
  if (result.offset != offset || result.length != length) return Error(KYTESTORE_OFFSET_MISMATCH);
  return {};
}
}  // namespace neofs
