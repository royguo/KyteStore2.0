#pragma once

#include <algorithm>
#include <optional>
#include <vector>

#include "model.h"

namespace neofs {
struct NodeOptions {
  std::vector<uint16_t> preferred;   // Exclusive CO writer slots, sorted before registration. Defaults to shard zero.
  std::optional<uint16_t> index;     // Zero-based NM index for an interleaved deployment. Requires nodes.
  std::optional<uint16_t> nodes;     // Planned process count for preferred slots only, independent of live membership.
  uint32_t space_report_ms = 60000;  // Absolute shard gauge period. Stale after three periods.
  uint32_t metrics_ip = 0x7f000001;  // IPv4 host order. Management network only.
  uint16_t metrics_port = 0;         // Zero disables the HTTP endpoint.
  uint32_t trace_every = 0;          // Emit one metadata RPC trace every N requests. Zero disables.
  bool inspection = false;           // Opt in to metadata inspection on the management port.
  bool takeover = true;              // Serve vacant slots until their preferred NM returns.

  // Before mounting, check only the constraints independent of remote geometry.
  Status Validate(uint16_t shards = UINT16_MAX) const {
    if (inspection && !metrics_port) return {KYTESTORE_INVALID_ARGUMENT, "--inspect=on requires --metrics-port"};
    if ((index || nodes) && (!index || !nodes || *index >= *nodes || *nodes > shards || !preferred.empty()))
      return {KYTESTORE_INVALID_ARGUMENT, "use --nm-id < --nm-count <= formatted shards, without --shard"};
    if (!shards || (!preferred.empty() && preferred.back() >= shards))
      return {KYTESTORE_INVALID_ARGUMENT, "preferred shard outside the formatted range"};
    return {};
  }
  Status Resolve(uint16_t shards) {
    if (auto s = Validate(shards); !s.ok()) return s;
    if (index) {
      // A directory occupies consecutive logical shards. With a multiple
      // of N shards, any N consecutive IDs span all preferred NMs, even at wrap.
      for (unsigned id = *index; id < shards; id += *nodes) preferred.push_back(id);
    }
    if (preferred.empty()) preferred.push_back(0);
    return {};
  }

  uint32_t CachePages(uint32_t total, uint16_t shards, bool primary) const {
    // Keep active delta budgets stable. Reserve up to one quarter of the
    // process cache for temporary shards even if every other NM fails.
    const auto other = shards - preferred.size();
    const auto spare = other && takeover ? total / 4 / other : 0;
    return primary ? (total - spare * other) / preferred.size() : spare;
  }
};
}  // namespace neofs
