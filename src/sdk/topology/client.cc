#include <bitset>

#include "client/coordinator_client.h"
#include "protocol/control_socket.h"
#include "protocol/native_control.h"
#include "protocol/topology/wire.h"

namespace kyte::coordinator {
Result CoordinatorClient::PluginTopology(topology::Request& r, topology::Reply& out, uint64_t timeout) const {
  if (!configuration_.ok()) return configuration_;
  auto budget = peers_.Budget(timeout);
  if (!cluster_id()) {
    ServiceDirectory view;
    if (auto s = Discover(view, budget); !s.ok()) return s;
  }
  r.cluster = cluster_id();
  if (auto s = r.Validate(); !s.ok()) return s;
  topology::Wire::Frame request;
  topology::Wire::Encode(r, request);
  return peers_.Call(budget,
                     r.op == topology::Op::List ? control::Replay::ReadOnly : control::Replay::IdempotentMutation,
                     [&](const ChunkServerEndpoint& ep, const control::Deadline& limit) -> control::AttemptResult {
                       bool submitted = false;
                       Result business;
                       topology::Reply reply;
                       const auto sent = (topology_ ? topology_ : protocol::NativeControl::Exchange)(
                           ep, request, limit, submitted, [&](protocol::ControlChannel fd) -> Result {
                             topology::Wire::Frame frame;
                             size_t count = 0;
                             if (!r.mask.empty() && !protocol::ControlSocket::Transfer(fd, r.mask, true, limit))
                               return {Code::kUnavailable};
                             if (!protocol::ControlSocket::Transfer(fd, frame, false, limit))
                               return {Code::kUnavailable};
                             if (!topology::Wire::Decode(frame, r.cluster, business, reply, count))
                               return {Code::kProtocolError};
                             if (!business.ok() || (r.op != topology::Op::List && !r.known_revision)) {
                               if (count || reply.revision) return {Code::kProtocolError};
                             } else if (r.op == topology::Op::List) {
                               if (!reply.revision) return {Code::kProtocolError};
                             } else if (bool(count) != (reply.revision && reply.revision != r.known_revision)) {
                               // Revision zero means that the renewal succeeded without proving route freshness.
                               return {Code::kProtocolError};
                             }
                             std::bitset<UINT16_MAX> writers;
                             reply.members.reserve(count);
                             reply.masks.reserve(count);
                             for (size_t i = 0; i < count; ++i) {
                               topology::Member member{};
                               if (!protocol::ControlSocket::Transfer(fd, frame, false, limit))
                                 return {Code::kUnavailable};
                               size_t bytes = 0;
                               if (!topology::Wire::DecodeMember(frame, member, bytes) ||
                                   (bytes && bytes != topology::MaskBytes(r.shards)) ||
                                   (i && member.sdk_id <= reply.members.back().sdk_id))
                                 return {Code::kProtocolError};
                               auto& mask = reply.masks.emplace_back(bytes, 0);
                               if (bytes && !protocol::ControlSocket::Transfer(fd, mask, false, limit))
                                 return {Code::kUnavailable};
                               if (!topology::ValidMask(member, r.shards, mask)) return {Code::kProtocolError};
                               if (!member.read_only) {
                                 bool duplicate = false;
                                 topology::EachShard(member, mask, [&](uint16_t id) {
                                   duplicate |= writers[id];
                                   writers.set(id);
                                 });
                                 if (duplicate) return {Code::kProtocolError};
                               }
                               reply.members.push_back(member);
                             }
                             if (business.ok() && (r.op == topology::Op::Join || r.op == topology::Op::Renew) &&
                                 (!reply.member.sdk_id || reply.member.shard_id >= r.shards ||
                                  (r.op == topology::Op::Join && reply.member.shard_id != r.member.shard_id) ||
                                  (r.op == topology::Op::Renew && reply.member.sdk_id != r.member.sdk_id)))
                               return {Code::kProtocolError};
                             return {};
                           });
                       if (!sent.ok()) return control::AttemptResult::Transport(sent, submitted);
                       if (business.ok()) out = std::move(reply);
                       return {std::move(business)};
                     });
}
}  // namespace kyte::coordinator
