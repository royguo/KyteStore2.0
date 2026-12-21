#include "client/coordinator_client.h"
#include "protocol/control_socket.h"
#include "protocol/native_control.h"
#include "protocol/topology/resource_wire.h"

namespace kyte::coordinator {
Result CoordinatorClient::ResourceTopology(resources::Request& r, resources::Reply& out, uint64_t timeout) const {
  if (!configuration_.ok()) return configuration_;
  auto budget = peers_.Budget(timeout);
  if (!cluster_id()) {
    ServiceDirectory view;
    if (auto s = Discover(view, budget); !s.ok()) return s;
  }
  r.cluster = cluster_id();
  if (auto s = r.Validate(); !s.ok()) return s;
  auto body = r.EncodeChanges();
  resources::Wire::Frame frame;
  resources::Wire::Encode(r, body.size(), frame);
  return peers_.Call(budget, r.id.empty() ? control::Replay::ReadOnly : control::Replay::IdempotentMutation,
                     [&](const ChunkServerEndpoint& ep, const control::Deadline& limit) -> control::AttemptResult {
                       bool submitted = false;
                       Result status;
                       resources::Reply reply;
                       auto sent = (topology_ ? topology_ : protocol::NativeControl::Exchange)(
                           ep, frame, limit, submitted, [&](protocol::ControlChannel fd) -> Result {
                             resources::Wire::Frame response;
                             if (!protocol::ControlSocket::Transfer(fd, body, true, limit) ||
                                 !protocol::ControlSocket::Transfer(fd, response, false, limit))
                               return {Code::kUnavailable};
                             size_t bytes = 0;
                             if (!resources::Wire::Decode(response, r.cluster, status, reply, bytes))
                               return {Code::kProtocolError};
                             if (!status.ok()) return {};
                             if (!r.id.empty()) {
                               if (bytes || reply.more || r.revision == UINT64_MAX || reply.revision != r.revision + 1)
                                 return {Code::kProtocolError};
                               return {};
                             }
                             std::string page(bytes, 0);
                             if (!protocol::ControlSocket::Transfer(fd, page, false, limit))
                               return {Code::kUnavailable};
                             return resources::Wire::DecodePage(page, r, reply) ? Result{}
                                                                                : Result{Code::kProtocolError};
                           });
                       if (!sent.ok()) return control::AttemptResult::Transport(sent, submitted);
                       if (status.ok()) out = std::move(reply);
                       return {std::move(status)};
                     });
}
}  // namespace kyte::coordinator
