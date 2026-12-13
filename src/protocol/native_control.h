#pragma once
#include <functional>

#include "common/io_deadline.h"
#include "coordinator/membership.h"
#include "protocol/control_frame.h"

namespace kyte::protocol {
class NativeControl {
 public:
  static coordinator::Result Send(const coordinator::ChunkServerEndpoint&, const ControlFrame::Frame&,
                                  const v2::local::IoDeadline&, bool& submitted,
                                  const std::function<coordinator::Result(int)>& receive);
};
}  // namespace kyte::protocol
