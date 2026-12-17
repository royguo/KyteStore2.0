#pragma once

#include "index/placement.h"
#include "index/tables.h"

namespace neofs {
// Times belong to the logical object. Relocation, link changes and replay
// must preserve them even when they rewrite the entire inode.
struct Times {
  uint64_t created = 0;   // Inode creation, Unix milliseconds.
  uint64_t modified = 0;  // Last content edit or explicit SetTimes, Unix milliseconds.
  static Times New(uint64_t now) { return {now, now}; }
  void Encode(Encoder& e) const {
    e.VarUInt(created);
    if (created != modified) e.VarUInt(modified);
  }
  bool Decode(Decoder& d, bool distinct) {
    created = d.VarUInt();
    modified = distinct ? d.VarUInt() : created;
    return created <= INT64_MAX && modified <= INT64_MAX && (!distinct || created != modified);
  }
  void Describe(Entry& entry) const {
    entry.creation_time_ms = created;
    entry.modification_time_ms =
        (entry.directory && IsStriped(entry.inode)) ? kTimeUnavailable : static_cast<int64_t>(modified);
  }
  // A coordinated move previews capacity before the commit decision.
  // The directory row size must remain constant if the time changes
  // between Prepare and Apply, including during failover.
  std::string EncodeDirectory() const {
    Encoder e;
    e.U64(created);
    e.U64(modified);
    return std::move(e.bytes);
  }
  bool DecodeDirectory(std::string_view value) {
    Decoder d(value);
    created = d.U64();
    modified = d.U64();
    return d.Done() && created <= INT64_MAX && modified <= INT64_MAX;
  }
};

inline Status UpdateDirectoryTime(Tables& t, Inode id, uint64_t modified) {
  std::string old;
  auto s = t.Get(kDirectoryTimes, id, 0, old);
  if (!s.ok()) return s;
  Times times;
  if (!times.DecodeDirectory(old)) return Error(KYTESTORE_CORRUPTION);
  times.modified = modified;
  return t.Put(kDirectoryTimes, id, 0, times.EncodeDirectory());
}
}  // namespace neofs
