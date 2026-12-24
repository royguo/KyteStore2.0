#include "blob_rpc.h"
#include "common/fault_injection.h"
#include "common/system_util.h"
#include "metaserver/metaserver.h"
#include "protocol/control_socket.h"
#include "protocol/meta_catalog.h"
#include "protocol/meta_heartbeat.h"

namespace kyte::v2 {
void MetaServer::Handle(int fd) {
  protocol::ControlFrame::Frame frame{};
  local::IoDeadline deadline(coordinator::LeasePolicy::kRpcTimeoutUs);
  if (!protocol::ControlSocket::Transfer(fd, frame, false, deadline)) return;
  auto* service = ready_.load();
  const uint64_t cluster_id = service ? cluster_id_ : 0;
  if (protocol::MetaIoWire::Matches(frame)) {
    meta::BlobRpc::Serve(fd, frame, service, cluster_id, deadline, rpc_metrics_);
    return;
  }
  if (protocol::MetaCatalogWire::Matches(frame)) {
    using Wire = protocol::MetaCatalogWire;
    Wire::Request req;
    Wire::Reply reply{cluster_id};
    Wire::NameBuffer name;
    const auto body = Wire::NameBody(frame, name);
    if (!protocol::ControlSocket::Transfer(fd, body, false, deadline)) return;
    reply.status = Wire::Decode(frame, body, req);
    if (reply.status.ok()) {
      reply = meta::BlobRpc::Catalog(req, service, cluster_id, deadline, rpc_metrics_);
    }
#ifdef KYTE_ENABLE_FAULT_INJECTION
    coordinator::Code injected;
    if (reply.status.ok() && req.op == Wire::Op::Create &&
        kytestore::fault::Inject("ms.catalog.drop_create_reply", injected))
      return;
    if (req.op == Wire::Op::ResolveCreate && kytestore::fault::Inject("ms.catalog.drop_resolve_create_reply", injected))
      return;
#endif
    Wire::Encode(reply, frame);
  } else {
    protocol::MetaHeartbeat beat;
    auto status = protocol::MetaHeartbeatWire::Decode(frame, beat);
    if (status.ok()) {
      if (!service) {
        status.code = coordinator::Code::kUnavailable;
        status.control_hint.scope = control::FailureScope::Endpoint;
      } else if (cluster_id != beat.cluster_id)
        status.code = coordinator::Code::kClusterMismatch;
      else {
        auto accepted = service->Heartbeat({cluster_id, deadline.Remaining(), 0, &status.control_hint},
                                           {{beat.node_id, beat.disk_id}, beat.session});
        if (accepted.ok()) service->Pressure().Observe(beat.free_percent, kytestore::SystemUtil::MonotonicMicros());
        status.code = static_cast<coordinator::Code>(accepted.code);
        status.cause = static_cast<coordinator::Code>(accepted.cause_code);
      }
    }
    protocol::MetaHeartbeatWire::Reply(cluster_id, beat.session, status, frame);
  }
  protocol::ControlSocket::Transfer(fd, frame, true, deadline);
}
}  // namespace kyte::v2
