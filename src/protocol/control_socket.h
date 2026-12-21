#pragma once
#include <span>

#include "common/io_deadline.h"
#include "protocol/control_frame.h"

namespace kyte::protocol {
// Borrowed for a single request. Socket users keep their native descriptor.
// A runtime transport supplies a bounded transfer with the same absolute deadline.
struct ControlChannel {
  using Transfer = bool (*)(void*, char*, size_t, bool);
  ControlChannel(int descriptor) : fd(descriptor) {}
  ControlChannel(void* stream, Transfer io) : context(stream), transfer(io) {}
  int fd = -1;                  // Borrowed native socket.
  void* context = nullptr;      // Private stream owned by the transport.
  Transfer transfer = nullptr;  // Read or write the entire buffer, including short transfers.
};
class ControlSocket {
 public:
  static bool Transfer(ControlChannel channel, std::span<char>, bool send_frame, const v2::local::IoDeadline&);
};
}  // namespace kyte::protocol
