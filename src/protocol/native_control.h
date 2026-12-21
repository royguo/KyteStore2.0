#pragma once
#include <functional>

#include "common/io_deadline.h"
#include "coordinator/membership.h"
#include "protocol/control_socket.h"

namespace kyte::protocol {
using ControlReceiver = std::function<coordinator::Result(ControlChannel)>;
using ControlExchange = coordinator::Result (*)(const coordinator::ChunkServerEndpoint&, const ControlFrame::Frame&,
                                                const v2::local::IoDeadline&, bool&, const ControlReceiver&);
class NativeControl {
 public:
  static coordinator::Result Exchange(const coordinator::ChunkServerEndpoint& endpoint,
                                      const ControlFrame::Frame& frame, const v2::local::IoDeadline& deadline,
                                      bool& submitted, const ControlReceiver& receive) {
    return Send(endpoint, frame, deadline, submitted, receive);
  }
  static coordinator::Result Send(const coordinator::ChunkServerEndpoint&, const ControlFrame::Frame&,
                                  const v2::local::IoDeadline&, bool& submitted,
                                  const std::function<coordinator::Result(int)>& receive);
};
}  // namespace kyte::protocol
