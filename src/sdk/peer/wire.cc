#include "sdk/peer/wire.h"

#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <unistd.h>

#include "protocol/frame_number.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include "client/sdk_runtime.h"
#endif

namespace kytestore::blob::peer {
void Wire::EncodeRequest(Frame& frame, const Message& m) {
  EncodeFields(frame, "KPP1", {m.cluster, uint64_t(m.ns), m.group, m.source, m.destination, m.id, uint64_t(m.size)});
}
bool Wire::DecodeRequest(const Frame& frame, Message& m) {
  Fields f;
  if (Split(frame, f) != 8 || f[0] != "KPP1" || !kyte::protocol::ParseFrameNumber(f[1], m.cluster) ||
      !kyte::protocol::ParseFrameNumber(f[2], m.ns) || f[3].empty() ||
      !kyte::protocol::ParseFrameNumber(f[4], m.source) || !m.source ||
      !kyte::protocol::ParseFrameNumber(f[5], m.destination) || !m.destination ||
      !kyte::protocol::ParseFrameNumber(f[6], m.id) || !m.id || !kyte::protocol::ParseFrameNumber(f[7], m.size))
    return false;
  m.group = f[3];
  return true;
}
void Wire::EncodeResponse(Frame& f, uint64_t id, Status s, size_t bytes) {
  EncodeFields(f, "KPA1", {id, uint64_t(s.code), uint64_t(s.cause_code), uint64_t(bytes)});
}
bool Wire::DecodeResponse(const Frame& f, uint64_t expected, Status& s, uint32_t& bytes) {
  Fields fields;
  uint64_t id;
  return Split(f, fields) == 5 && fields[0] == "KPA1" && kyte::protocol::ParseFrameNumber(fields[1], id) &&
         id == expected && kyte::protocol::ParseFrameNumber(fields[2], s.code) && client::IsValidCode(s.code) &&
         kyte::protocol::ParseFrameNumber(fields[3], s.cause_code) && client::IsValidCode(s.cause_code) &&
         kyte::protocol::ParseFrameNumber(fields[4], bytes) && (!s.code || !bytes);
}
Socket::~Socket() {
  if (fd >= 0) ::close(fd);
}
void Socket::LowLatency(int fd) {
  int on = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
}
// A peer may send only a fraction of the header and then stall. Never
// enter the blocking control transport from a managed IO coroutine.
static bool FinishTransfer(int fd, std::span<char> bytes, bool send, const Deadline& d) {
  if (bytes.empty()) return true;
#ifdef KYTE_BLOB_DATA_CLIENT
  if (kytestore_io_current()) {
    while (!bytes.empty()) {
      if (d.Expired()) return false;
      auto n = send ? ::send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL | MSG_DONTWAIT)
                    : ::recv(fd, bytes.data(), bytes.size(), MSG_DONTWAIT);
      if (n > 0) {
        bytes = bytes.subspan(n);
        continue;
      }
      if (!n) return false;
      if (errno == EINTR) continue;
      if (errno != EAGAIN) return false;
      const auto ready = kytestore_io_wait_fd(fd, send, d.Remaining());
      if (ready < 0 && errno == EINTR) continue;
      if (ready <= 0) return false;
    }
    return true;
  }
#endif
  return Transfer::Transfer(fd, bytes, send, d);
}
// In the common case the whole frame fits in the socket buffer. A short write
// resumes exactly where sendmsg stopped, even in the middle of the header.
bool Socket::Write(int fd, const Wire::Frame& header, std::string_view body, const Deadline& d) {
  if (d.Expired()) return false;
  iovec parts[]{{const_cast<char*>(header.data()), header.size()}, {const_cast<char*>(body.data()), body.size()}};
  msghdr message{};
  message.msg_iov = parts;
  message.msg_iovlen = body.empty() ? 1 : 2;
  auto n = ::sendmsg(fd, &message, MSG_NOSIGNAL | MSG_DONTWAIT);
  if (n < 0 && errno != EINTR && errno != EAGAIN) return false;
  size_t sent = n > 0 ? size_t(n) : 0;
  if (sent == header.size() + body.size()) return true;
  if (sent < header.size() &&
      !FinishTransfer(fd, {const_cast<char*>(header.data()) + sent, header.size() - sent}, true, d))
    return false;
  body.remove_prefix(sent > header.size() ? sent - header.size() : 0);
  return FinishTransfer(fd, {const_cast<char*>(body.data()), body.size()}, true, d);
}
bool Socket::Read(int fd, std::span<char> bytes, const Deadline& d) {
  if (bytes.empty()) return true;
  if (d.Expired()) return false;
  auto n = ::recv(fd, bytes.data(), bytes.size(), MSG_DONTWAIT);
  if (n == 0 || (n < 0 && errno != EINTR && errno != EAGAIN)) return false;
  return FinishTransfer(fd, bytes.subspan(n > 0 ? n : 0), false, d);
}
bool Socket::Connected(int fd) {
  int error = 0;
  socklen_t n = sizeof(error);
  return !getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &n) && !error;
}
Status Socket::Start(const Member& m, Socket& s, bool& connecting) {
  connecting = false;
  s.fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
  if (s.fd < 0) return {KYTESTORE_UNAVAILABLE, 0};
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(m.port);
  addr.sin_addr.s_addr = htonl(m.ipv4);
  LowLatency(s.fd);
  if (::connect(s.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) return {};
  if (errno != EINPROGRESS) return {KYTESTORE_UNAVAILABLE, 0};
  connecting = true;
  return {};
}
Status Socket::Connect(const Member& m, const Deadline& deadline, Socket& s) {
  bool connecting;
  if (auto status = Start(m, s, connecting); status.code || !connecting) return status;
  for (;;) {
    auto left = deadline.Remaining();
    if (!left) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    pollfd event{s.fd, POLLOUT, 0};
    timespec wait{static_cast<time_t>(left / 1000000), static_cast<long>(left % 1000000 * 1000)};
    int ready;
#ifdef KYTE_BLOB_DATA_CLIENT
    if (kytestore_io_current())
      ready = kytestore_io_wait_fd(s.fd, true, left);
    else
#endif
      ready = ::ppoll(&event, 1, &wait, nullptr);
    if (ready < 0 && errno == EINTR) continue;
    if (!ready) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    if (ready < 0 || !Connected(s.fd)) return {KYTESTORE_UNAVAILABLE, 0};
    return {};
  }
}
}  // namespace kytestore::blob::peer
