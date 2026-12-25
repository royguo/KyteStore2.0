#pragma once

#include "index/upload.h"

namespace neofs {
// A versioned internal marker cannot decode as an expiring user lease.
inline constexpr std::string_view kOrphanValue = "ORP1";
// The owner and the offline checker decode the same wire image. Only
// exclusive writers and writable descriptor pins carry a peer. Token zero holds an upload instead.
inline Status Expiration(std::string_view bytes, uint64_t& deadline, bool ingest = false, uint64_t* owner = nullptr) {
  if (ingest) {
    UploadBinding binding;
    if (!binding.Decode(bytes)) return Error(KYTESTORE_CORRUPTION);
    deadline = binding.until;
    return {};
  }
  Decoder d(bytes);
  deadline = d.U64();
  if (bytes.size() == 16) {
    auto peer = d.U64();
    if (!peer) return Error(KYTESTORE_CORRUPTION);
    if (owner) *owner = peer;
  }
  return deadline && d.Done() ? Status{} : Error(KYTESTORE_CORRUPTION);
}
inline std::string Deadline(uint64_t now, uint64_t peer = 0) {
  Encoder e;
  e.U64(now + kFileLeaseMs);
  if (peer) e.U64(peer);
  return std::move(e.bytes);
}
}  // namespace neofs
