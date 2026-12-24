#pragma once

#include "index/placement.h"
#include "index/rows.h"

namespace neofs::metadata {
inline constexpr char kName = 32;  // User bindings follow the numeric tables and recovery indexes.
inline Status TakeRecord(Inode table, std::string& bytes, Record& out) {
  if (Internal(table)) {
    if (bytes.size() > MetadataLimit(table)) return Corrupt();
    out = {table, false, std::move(bytes), true};
    return {};
  }
  Decoder d(bytes);
  const auto id = d.U64();
  const auto directory = d.U8();
  if (!Sequence(id) || directory > 1 || (!directory && IsStriped(id)) || !d.Done()) return Corrupt();
  out = {id, bool(directory), {}};
  return {};
}
}  // namespace neofs::metadata
