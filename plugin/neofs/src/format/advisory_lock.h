#pragma once

#include "codec.h"
#include "neofs/sdk/advisory_lock.h"

namespace neofs::locks {
using sdk::AdvisoryLock;
using sdk::LockType;

// One row includes a version byte, a two-byte count and fixed-width grants.
// Leave space for a parent plus 100 processes sharing the same inode.
inline constexpr size_t kMaxGrants = 128;
inline constexpr size_t kMaxImageBytes = 3 + kMaxGrants * (8 + 8 + 30);

inline bool Valid(const AdvisoryLock& l) {
  return l.type <= LockType::kWrite && l.first <= l.last && l.last <= INT64_MAX && l.pid <= INT32_MAX &&
         (!l.whole_file || (!l.owner && !l.first && l.last == INT64_MAX));
}
inline void Write(Encoder& e, const AdvisoryLock& l) {
  e.U8(static_cast<uint8_t>(l.type));
  e.U8(l.whole_file);
  e.U64(l.owner);
  e.U64(l.first);
  e.U64(l.last);
  e.U32(l.pid);
}
inline std::string Encode(const AdvisoryLock& l) {
  Encoder e;
  Write(e, l);
  return std::move(e.bytes);
}
inline bool Read(Decoder& d, AdvisoryLock& l) {
  l.type = static_cast<LockType>(d.U8());
  auto whole = d.U8();
  l.whole_file = whole;
  l.owner = d.U64();
  l.first = d.U64();
  l.last = d.U64();
  l.pid = d.U32();
  return whole <= 1 && Valid(l);
}
inline bool Decode(std::string_view data, AdvisoryLock& l) {
  Decoder d(data);
  return Read(d, l) && d.Done();
}
}  // namespace neofs::locks
