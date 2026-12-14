#pragma once

#include <span>

#include "coordinator/membership.h"
#include "protocol/control_frame.h"

namespace kyte::coordinator {
// One request and one reply per TCP connection. Frames are bounded and zero padded.
class CoordinatorWire : public protocol::ControlFrame {
 public:
  struct Request {
    enum Op { Report, Resolve, List, Discover, PublishMeta, Policy, Inventory } op{};  // Membership request selector.
    ChunkServerReport report;                                                          // ChunkServer heartbeat payload.
    uint64_t session = 0;             // Registration session used by this request.
    InventoryPage inventory{};        // Operator directory cursor, independent of placement and SDK routing.
    DiskPage page{};                  // Disk page cursor and bound.
    uint64_t cluster_id = 0;          // Expected physical cluster ID. Zero bootstraps Discover or Inventory.
    ControlServiceReport meta{};      // MetaServer publication payload.
    DiskPolicyRequest disk_policy{};  // Operator request for an identity-checked disk policy.
    ChunkServerEndpoint after{};      // Exclusive service endpoint cursor.
  };
  struct Reply {
    CoordinatorHeartbeatReply heartbeat;  // Membership status, session and lease evidence.
    ChunkServerEndpoint endpoint;         // Resolved service endpoint.
    size_t count = 0;                     // Number of returned directory entries.
    uint64_t cluster_id = 0;              // Cluster served by this Coordinator.
  };
  static std::span<char> PageBytes(std::span<Frame> frames) {
    return {reinterpret_cast<char*>(frames.data()), frames.size_bytes()};
  }
  static Result Encode(const Request&, Frame&);
  static Result Decode(const Frame&, Request&);
  static void EncodeInventoryReply(const Result&, uint64_t cluster_id, size_t count, Frame&);
  // Bootstrap the cluster on the first page. Later pages must match the pinned ID.
  static Result DecodeInventoryReply(const Frame&, uint64_t& cluster_id, size_t limit, size_t& count);
  static void Encode(const InventoryEntry&, Frame&);
  static Result Decode(const Frame&, std::string_view role, InventoryEntry&);
  static void Encode(const LiveDisk&, Frame&);
  static Result Decode(const Frame&, LiveDisk&);
  static void Encode(const ChunkServerEndpoint&, Frame&);
  static Result Decode(const Frame&, ChunkServerEndpoint&);
  static void Encode(const Reply&, Frame&);
  static Result Decode(const Frame&, Reply&);

 private:
  static constexpr std::string_view kPrefix = "KRS9";
};
}  // namespace kyte::coordinator
