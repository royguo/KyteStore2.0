#pragma once
#include <span>

#include "protocol/topology/types.h"

namespace kyte::coordinator::topology {
// Same fixed-width encoding for one store page and the optional List suffix.
// Keep this separate from the C ABI's platform-dependent padding.
struct Positions {
  static constexpr size_t kBytes = 19;
  static std::string Encode(std::span<const Position> rows) {
    std::string data;
    data.reserve(rows.size() * kBytes);
    auto put = [&](uint64_t value, unsigned bytes) {
      for (unsigned i = 0; i < bytes; ++i) data.push_back(static_cast<char>(value >> (8 * i)));
    };
    for (auto& row : rows) {
      put(row.sdk_id, 8);
      put(row.epoch, 8);
      put(row.shard_id, 2);
      put(row.state, 1);
    }
    return data;
  }
  static bool Decode(std::string_view data, uint16_t shards, std::span<Position> rows) {
    if (rows.size() > kMaxPositions || data.size() != rows.size() * kBytes) return false;
    auto get = [&](unsigned bytes) {
      uint64_t v = 0;
      for (unsigned i = 0; i < bytes; ++i) v |= uint64_t(static_cast<unsigned char>(data[i])) << (8 * i);
      data.remove_prefix(bytes);
      return v;
    };
    Position last{};
    for (auto& row : rows) {
      row = {get(8), get(8), static_cast<uint16_t>(get(2)), static_cast<uint8_t>(get(1))};
      if (!row.sdk_id || !row.epoch || row.shard_id >= shards || row.state < KYTESTORE_POSITION_READY ||
          row.state > KYTESTORE_POSITION_WITHDRAWN || row.sdk_id < last.sdk_id ||
          (row.sdk_id == last.sdk_id && row.shard_id <= last.shard_id))
        return false;
      last = row;
    }
    return true;
  }
};
}  // namespace kyte::coordinator::topology
