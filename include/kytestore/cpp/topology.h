#pragma once
#include <algorithm>
#include <vector>

#include "kytestore/c/topology.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore {
struct ShardPlacement {
  std::vector<uint16_t> shard_ids;  // Distinct zero-based roles. Empty selects automatic assignment.
  bool shard_only = false;          // Decline work outside the registered roles.
  uint8_t capabilities = 0;         // Application-defined bits, immutable for this registration.
  kytestore_shard_placement_t Native() const { return {shard_ids.data(), shard_ids.size(), shard_only, capabilities}; }
};
using TopologyTicket = kytestore_topology_ticket_t;
using TopologyMember = kytestore_topology_member_t;
struct TopologyScope {
  uint16_t namespace_id;  // Zero selects the default business namespace.
  std::string group;      // Plugin-selected instance directory.
  uint16_t shard_count;   // Required, immutable for the lifetime of the directory.
  kytestore_topology_scope_t Native() const { return {namespace_id, detail::BlobView(group), shard_count}; }
};
namespace blob::peer {
class Runtime;
}
class TopologySnapshot {
 public:
  const std::vector<TopologyMember>& Members() const { return members_; }
  const TopologyMember* Find(uint64_t id) const {
    auto it =
        std::lower_bound(members_.begin(), members_.end(), id, [](const auto& m, uint64_t n) { return m.sdk_id < n; });
    return it != members_.end() && it->sdk_id == id ? &*it : nullptr;
  }
  const TopologyMember* Writer(uint16_t shard) const {
    return shard < writers_.size() && writers_[shard].sdk_id ? &writers_[shard] : nullptr;
  }
  // One SDK ID identifies one endpoint even when it participates in several independent elections.
  std::vector<uint16_t> Shards(uint64_t sdk_id) const {
    std::vector<uint16_t> result;
    if (const auto* m = Find(sdk_id)) ForEachShard(m - members_.data(), [&](uint16_t id) { result.push_back(id); });
    return result;
  }

 private:
  friend class PluginTopology;
  friend class PeerConnection;
  // Consume an owned C snapshot without disturbing the caller's last valid view on failure.
  Status Import(uint16_t shards, kytestore_topology_snapshot_t& raw) {
    Status status;
    try {
      TopologySnapshot next;
      next.Assign(shards, raw);
      *this = std::move(next);
    } catch (const std::bad_alloc&) {
      status = detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
    }
    kytestore_blob_topology_snapshot_free(&raw);
    return status;
  }
  friend class blob::peer::Runtime;
  template <typename F>
  void ForEachShard(size_t index, F emit) const {
    const auto& mask = masks_[index];
    if (mask.empty()) return emit(members_[index].shard_id);
    for (size_t i = 0; i < mask.size(); ++i) {
      if (!mask[i]) continue;
      for (unsigned bit = 0; bit < 8; ++bit)
        if (static_cast<uint8_t>(mask[i]) & (1u << bit)) emit(static_cast<uint16_t>(8 * i + bit));
    }
  }
  void Elect(uint16_t shards) {
    writers_.resize(shards);
    for (size_t i = 0; i < members_.size(); ++i) {
      const auto& m = members_[i];
      if (m.read_only) continue;
      ForEachShard(i, [&](uint16_t id) {
        if (!writers_[id].sdk_id) {
          writers_[id] = m;
          writers_[id].shard_id = id;
        }
      });
    }
  }
  void Assign(uint16_t shards, const kytestore_topology_snapshot_t& raw) {
    if (raw.count) members_.assign(raw.members, raw.members + raw.count);
    masks_.resize(raw.count);
    for (size_t i = 0; i < raw.count; ++i)
      if (raw.shard_masks[i].size) masks_[i].assign(raw.shard_masks[i].data, raw.shard_masks[i].size);
    Elect(shards);
  }
  std::vector<TopologyMember> members_;  // One row per live SDK, in registration order.
  std::vector<std::string> masks_;       // Optional shard bitmap for each member, in the same order.
  std::vector<TopologyMember> writers_;  // Elected member per shard, zero SDK ID for a vacancy.
};
class PluginTopology {
 public:
  PluginTopology(const Sdk& sdk, TopologyScope scope) : client_(sdk.NativeHandle()), scope_(std::move(scope)) {}
  Status Join(uint32_t ipv4, uint16_t port, bool read_only, uint32_t ttl_ms, TopologyTicket& ticket,
              const ShardPlacement& placement = {}) const {
    return detail::BlobStatus(kytestore_blob_topology_join_with_placement(
        client_, scope_.Native(), ipv4, port, read_only, ttl_ms, placement.Native(), &ticket));
  }
  Status Renew(TopologyTicket& t) const {
    return detail::BlobStatus(kytestore_blob_topology_renew(client_, scope_.Native(), &t));
  }
  Status Leave(const TopologyTicket& t) const {
    return detail::BlobStatus(kytestore_blob_topology_leave(client_, scope_.Native(), &t));
  }
  Status List(TopologySnapshot& result) const {
    kytestore_topology_snapshot_t raw{};
    auto s = detail::BlobStatus(kytestore_blob_topology_list(client_, scope_.Native(), &raw));
    return s.ok() ? result.Import(scope_.shard_count, raw) : s;
  }

 private:
  kytestore_blob_client_t* client_;  // Borrowed, the Blob SDK must outlive this facade.
  TopologyScope scope_;              // Namespace-local plugin directory.
};
}  // namespace kytestore
