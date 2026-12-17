#pragma once

#include "codec.h"
#include "protocol.h"

namespace neofs {
// Token zero is a temporary upload, never a user handle. Resumption and
// expiry must reject the same malformed records before editing an inode.
struct UploadBinding {
  uint64_t until = 0;  // Absolute expiry time in milliseconds.
  Inode parent = 0;    // Stable directory ID across owner restart.
  uint64_t size = 0;   // Total advertised size, not the acknowledged prefix.
  std::string name;    // Install only this component in the last edit.
  std::string Encode() const {
    Encoder e;
    e.U64(until);
    e.U64(parent);
    e.U64(size);
    e.String(name);
    return std::move(e.bytes);
  }
  bool Decode(std::string_view value) {
    Decoder d(value);
    until = d.U64();
    parent = d.U64();
    size = d.U64();
    name = d.String(kNameLimit);
    return d.Done() && until && parent && size > kMaxRangeBytes && size <= INT64_MAX && ValidName(name);
  }
};
}  // namespace neofs
