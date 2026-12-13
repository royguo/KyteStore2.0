#include "coordinator/topology/rpc.h"
#include "protocol/control_socket.h"
namespace kyte::coordinator::resources {
void Serve(int fd, const Wire::Frame& frame, CoordinatorStore* store, uint64_t cluster,
           const v2::local::IoDeadline& deadline) {
  Request r;
  Reply out;
  Result s;
  std::string body;
  try {
    size_t bytes = 0;
    if (!Wire::Decode(frame, r, bytes))
      s = {Code::kProtocolError};
    else {
      body.resize(bytes);
      if (!protocol::ControlSocket::Transfer(fd, body, false, deadline)) return;
      if (!Wire::DecodeChanges(body, r))
        s = {Code::kProtocolError};
      else if (r.cluster != cluster)
        s = {Code::kClusterMismatch};
      else if (!store) {
        s = {Code::kUnavailable};
        s.control_hint.scope = control::FailureScope::Endpoint;
      } else if ((s = r.Validate()).ok())
        s = store->ResourceTopology(r, out);
    }
    if (s.ok()) body = Wire::EncodePage(out);
  } catch (const std::bad_alloc&) {
    s = {Code::kOutOfMemory};
  } catch (const std::exception&) {
    s = {Code::kInternal};
  }
  if (!s.ok()) {
    out = {};
    body.clear();
  }
  Wire::Frame response;
  Wire::Encode(s, cluster, out, body.size(), response);
  if (protocol::ControlSocket::Transfer(fd, response, true, deadline))
    protocol::ControlSocket::Transfer(fd, body, true, deadline);
}
}  // namespace kyte::coordinator::resources
