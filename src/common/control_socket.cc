#include "protocol/control_socket.h"

#include <poll.h>
#include <sys/socket.h>

#include <cerrno>

namespace kyte::protocol {
bool ControlSocket::Transfer(ControlChannel channel, std::span<char> frame, bool send_frame,
                             const v2::local::IoDeadline& deadline) {
  if (frame.empty()) return true;
  if (channel.transfer) return channel.transfer(channel.context, frame.data(), frame.size(), send_frame);
  const int fd = channel.fd;
  size_t done = 0;
  while (done < frame.size()) {
    auto remaining = deadline.Remaining();
    if (!remaining) return false;
    pollfd event{fd, static_cast<short>(send_frame ? POLLOUT : POLLIN), 0};
    const timespec timeout{static_cast<time_t>(remaining / 1'000'000), static_cast<long>(remaining % 1'000'000) * 1000};
    int ready = ::ppoll(&event, 1, remaining == UINT64_MAX ? nullptr : &timeout, nullptr);
    if (ready < 0 && errno == EINTR) continue;
    if (ready <= 0) return false;
    auto n = send_frame ? ::send(fd, frame.data() + done, frame.size() - done, MSG_DONTWAIT | MSG_NOSIGNAL)
                        : ::recv(fd, frame.data() + done, frame.size() - done, MSG_DONTWAIT);
    if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
    if (n <= 0) return false;
    done += static_cast<size_t>(n);
  }
  return true;
}
}  // namespace kyte::protocol
