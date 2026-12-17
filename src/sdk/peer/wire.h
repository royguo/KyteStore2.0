#pragma once
#include "kytestore/c/peer.h"
#include "protocol/control_frame.h"
#include "protocol/control_socket.h"

namespace kytestore::blob::peer {
using Status = kytestore_blob_status_t;
using Member = kytestore_topology_member_t;
using Options = kytestore_peer_options_t;
using Deadline = kyte::v2::local::IoDeadline;
using Transfer = kyte::protocol::ControlSocket;
struct Message {
  uint64_t cluster = 0;      // Physical cluster ID.
  uint16_t ns = 0;           // Business namespace.
  std::string_view group;    // Plugin directory, borrowed from the request frame.
  uint64_t source = 0;       // Sending member's SDK ID.
  uint64_t destination = 0;  // Receiving member's SDK ID.
  uint64_t id = 0;           // Correlates one request and response on this socket.
  uint32_t size = 0;         // Byte length following the fixed header.
};
class Wire : public kyte::protocol::ControlFrame {
 public:
  static void EncodeRequest(Frame&, const Message&);
  static bool DecodeRequest(const Frame&, Message&);
  static void EncodeResponse(Frame&, uint64_t id, Status, size_t bytes);
  static bool DecodeResponse(const Frame&, uint64_t expected, Status&, uint32_t& bytes);
};
class Socket {
 public:
  explicit Socket(int descriptor = -1) : fd(descriptor) {}
  ~Socket();
  Socket(const Socket&) = delete;
  Socket& operator=(const Socket&) = delete;
  static void LowLatency(int fd);
  // Start a nonblocking connect. Complete with SO_ERROR on writable readiness.
  static Status Start(const Member&, Socket&, bool& connecting);
  static bool Connected(int fd);
  static bool Write(int fd, const Wire::Frame&, std::string_view, const Deadline&);
  static bool Read(int fd, std::span<char>, const Deadline&);
  static Status Connect(const Member&, const Deadline&, Socket&);
  int fd;  // Owned Linux socket or epoll file descriptor.
};
}  // namespace kytestore::blob::peer
