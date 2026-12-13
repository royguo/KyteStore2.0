#include "coordinator_call.h"
#include "photon_control_stream.h"

namespace kyte::coordinator {
Result PhotonCoordinatorTransport(const ChunkServerEndpoint& target, CoordinatorCall& call) {
  protocol::PhotonControlStream conn(call.deadline);
  if (!conn.Connect(target)) return {Code::kUnavailable, "Coordinator connection failed"};
  call.submitted = true;
  if (!conn.Send(call.frame)) return {Code::kUnavailable, "Coordinator send failed"};
  return call.Receive([&](auto& data) { return conn.Receive(data); });
}
}  // namespace kyte::coordinator
