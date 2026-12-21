#include "blob_control.h"

#include "client/coordinator_call.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include "client/sdk_runtime.h"
#endif

namespace kytestore::blob {
using client::Code;
using client::Result;
using kyte::protocol::ControlChannel;
using kyte::protocol::ControlSocket;

Result BlobControl::Exchange(const ChunkServerEndpoint& target, const kyte::protocol::ControlFrame::Frame& request,
                             const kyte::v2::local::IoDeadline& deadline, bool& submitted,
                             const kyte::protocol::ControlReceiver& receive) {
#ifdef KYTE_BLOB_DATA_CLIENT
  if (kytestore_io_current()) {
    submitted = false;
    if (deadline.Expired()) return {Code::kDeadlineExceeded};
    Result result;
    auto send = [&](ControlChannel channel) {
      // Once a frame may have reached the server, the existing operation
      // identity and replay policy decide whether the attempt can be retried.
      submitted = true;
      auto frame = request;
      result = ControlSocket::Transfer(channel, frame, true, deadline)
                   ? receive(channel)
                   : Result{Code::kUnavailable, "control frame send failed"};
    };
    if (!kytestore_io_control(
            target.ip.c_str(), target.port, deadline.ExpiresUs(),
            [](void* p, void* stream, kytestore_io_transfer io) {
              (*static_cast<decltype(send)*>(p))({stream, io});
            },
            &send))
      return {Code::kUnavailable, "control connection failed"};
    return result;
  }
#endif
  return kyte::protocol::NativeControl::Exchange(target, request, deadline, submitted, receive);
}

Result BlobControl::Coordinator(const ChunkServerEndpoint& target, kyte::coordinator::CoordinatorCall& call) {
  return Exchange(target, call.frame, call.deadline, call.submitted, [&](ControlChannel channel) {
    return call.Receive([&](auto& data) { return ControlSocket::Transfer(channel, data, false, call.deadline); });
  });
}
}  // namespace kytestore::blob
