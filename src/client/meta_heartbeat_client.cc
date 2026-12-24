#include "photon_control_stream.h"
#include "protocol/meta_heartbeat.h"
#include "service/chunkserver_membership.h"

namespace kyte::v2::local {
Result NetworkMetaServerClient::Heartbeat(std::string_view node, std::string_view disk, uint64_t session,
                                          unsigned free_percent) {
  protocol::MetaHeartbeatWire::Frame request{}, reply{};
  auto budget = peers_.Budget(MembershipOptions::kRpcTimeoutUs);
  coordinator::ServiceDirectory view;
  auto result = coordinators_.Discover(view, budget);
  if (!result.ok()) return result;
  result = protocol::MetaHeartbeatWire::Encode(
      {std::string(node), std::string(disk), session, view.cluster_id, free_percent}, request);
  if (!result.ok()) return result;
  peers_.ReplaceEndpoints(view.metaservers);
  return peers_.Call(
      budget, control::Replay::IdempotentMutation,
      [&](const ChunkServerEndpoint& peer, const IoDeadline& deadline) -> control::AttemptResult {
        protocol::PhotonControlStream conn(deadline);
        if (!conn.Connect(peer))
          return control::AttemptResult::Transport({Code::kUnavailable, "MS connection failed"}, false);
        if (!conn.Send(request) || !conn.Receive(reply))
          return control::AttemptResult::Transport({Code::kUnavailable, "incomplete MS heartbeat exchange"}, true);
        bool verified;
        auto status = protocol::MetaHeartbeatWire::CheckReply(view.cluster_id, session, reply, &verified);
        if (!verified) return control::AttemptResult::Transport(std::move(status), true);
        return {std::move(status)};
      });
}
}  // namespace kyte::v2::local
