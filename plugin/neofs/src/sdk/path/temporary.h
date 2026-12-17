#pragma once

#include <array>

#include "sdk/path/path.h"

namespace neofs::sdk::internal {
using TempSuffix = std::array<unsigned char, 6>;

// Create is the existence test. Only an explicit name collision permits
// another attempt. A lost reply must expose the one name to reconcile.
inline Status CreateTemporary(std::string& path, auto random, auto create) {
  if (!path.ends_with("XXXXXX") || !ValidPath(path)) return Error(KYTESTORE_INVALID_ARGUMENT);
  constexpr std::string_view alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_";
  static_assert(alphabet.size() == 64);
  auto candidate = path;
  for (unsigned attempt = 0; attempt < 128; ++attempt) {
    TempSuffix bytes;
    auto s = random(bytes);
    if (!s.ok()) return s;
    for (size_t i = 0; i < bytes.size(); ++i) candidate[candidate.size() - bytes.size() + i] = alphabet[bytes[i] & 63];
    s = create(std::string_view(candidate));
    if (s.code == KYTESTORE_ALREADY_EXISTS) continue;
    if (s.ok() || s.code == KYTESTORE_OUTCOME_UNKNOWN) path.swap(candidate);
    return s;
  }
  return Error(KYTESTORE_ALREADY_EXISTS);
}
}  // namespace neofs::sdk::internal
