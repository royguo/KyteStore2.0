#pragma once
#include "coordinator/membership.h"
#include "protocol/control_frame.h"

namespace kyte::protocol {
// An MS acknowledges receipt of the CS observation; the Coordinator owns the lease.
struct MetaHeartbeat {
  std::string node_id;          // Stable identity of the reporting node.
  std::string disk_id;          // Stable identity of its disk.
  uint64_t session = 0;         // Current Coordinator registration session.
  uint64_t cluster_id = 0;      // Cluster discovered through Coordinator.
  uint64_t free_percent = 100;  // Physical free space, a volatile GC scheduling hint only.
};
class MetaHeartbeatWire : public ControlFrame {
 public:
  static coordinator::Result Encode(const MetaHeartbeat&, Frame&);
  static coordinator::Result Decode(const Frame&, MetaHeartbeat&);
  static void Reply(uint64_t cluster_id, uint64_t session, const coordinator::Result&, Frame&);
  static coordinator::Result CheckReply(uint64_t cluster_id, uint64_t session, const Frame&, bool* verified = nullptr);

 private:
  static constexpr std::string_view kPrefix = "KMS4";
};
}  // namespace kyte::protocol
