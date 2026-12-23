#include "coordinator/topology/rpc.h"

#include "protocol/control_socket.h"
#include "protocol/topology/positions.h"
namespace kyte::coordinator::topology {
void Serve(int fd, const Wire::Frame& frame, CoordinatorStore* store, uint64_t cluster,
           const v2::local::IoDeadline& deadline) {
  Request req;
  Reply reply;
  Result s;
  if (!Wire::Decode(frame, req))
    s = {Code::kProtocolError, "invalid plugin topology frame"};
  else if (!req.mask.empty() && !protocol::ControlSocket::Transfer(fd, req.mask, false, deadline))
    return;
  else if (req.cluster != cluster)
    s = {Code::kClusterMismatch};
  else if (!store) {
    s = {Code::kUnavailable};
    s.control_hint.scope = control::FailureScope::Endpoint;
  } else if ((s = req.Validate()).ok()) {
    try {
      s = store->PluginTopology(req, reply);
    } catch (const std::bad_alloc&) {
      s = {Code::kOutOfMemory};
    }
  }
  if (s.ok() && req.known_revision) {
    try {
      store->AttachRoutes(req, reply);
    } catch (const std::bad_alloc&) {
      // Send the authoritative renewal even when snapshot materialization fails.
      reply.members.clear();
      reply.masks.clear();
      reply.positions.clear();
      reply.revision = 0;
    }
  }
  if (reply.members.size() != reply.masks.size()) s = {Code::kInternal};
  std::string positions;
  if (s.ok() && !reply.positions.empty()) {
    try {
      positions = Positions::Encode(reply.positions);
    } catch (const std::bad_alloc&) {
      s = {Code::kOutOfMemory};
    }
  }
  if (!s.ok()) reply = {};
  Wire::Frame response;
  Wire::Encode(s, cluster, reply, response);
  if (!protocol::ControlSocket::Transfer(fd, response, true, deadline)) return;
  for (size_t i = 0; i < reply.members.size(); ++i) {
    auto& mask = reply.masks[i];
    Wire::EncodeMember(reply.members[i], response, mask.size());
    if (!protocol::ControlSocket::Transfer(fd, response, true, deadline)) return;
    if (!mask.empty() && !protocol::ControlSocket::Transfer(fd, mask, true, deadline)) return;
  }
  if (!positions.empty()) protocol::ControlSocket::Transfer(fd, positions, true, deadline);
}
}  // namespace kyte::coordinator::topology
