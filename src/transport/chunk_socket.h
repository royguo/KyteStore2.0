#pragma once

#include <photon/net/socket.h>
#include <poll.h>

#include <functional>
#include <memory>

#include "kytestore/chunk_options.h"
#include "transport/rdma/protocol.h"
#include "transport/rdma/queue_pair.h"
#ifdef KYTE_ENABLE_RDMA
#include "transport/rdma/socket.h"
#endif

namespace kytestore::wire {
class ChunkWireTrace;
struct ChunkStream {
  using Socket = photon::net::ISocketStream;
  ChunkStream(Socket* s, TransportProtocol kind = TransportProtocol::kTCP) : stream(s), transport(kind) {}
  operator Socket*() const { return stream; }
  Socket* operator->() const { return stream; }
  // Only the server-side TCP bind can transfer ownership, before the first request.
  std::unique_ptr<Socket>* custody = nullptr;
  Socket* stream;                  // Borrowed socket owned by the client lane or server connection pool.
  TransportProtocol transport;     // Actual transport selected when the stream connected.
  ChunkWireTrace* wire = nullptr;  // Borrowed only for the duration of a detailed physical data RPC.
};

// Both factories produce Photon byte streams on the current RTC owner. Only the TCP
// implementation exposes a kernel socket to poll, sendmsg and the NOFILE guard.
struct ChunkSocket {
  static constexpr size_t kRdmaBufferBytes = rdma::kRegisteredBytes;
  static const char* Name(TransportProtocol kind) { return kind == TransportProtocol::kTCP ? "TCP" : "RDMA"; }
  static photon::net::ISocketClient* Client(TransportProtocol kind, kytestore_rdma_params_t params = {}) {
    if (kind == TransportProtocol::kTCP) return photon::net::new_tcp_socket_client();
#ifdef KYTE_ENABLE_RDMA
    return rdma::NewClient(params);
#else
    errno = EOPNOTSUPP;
    return nullptr;
#endif
  }
  static photon::net::ISocketServer* Server(TransportProtocol kind, std::function<bool()> has_room = {},
                                            size_t budget = SIZE_MAX, rdma::QueuePairOptions options = {}) {
    if (kind == TransportProtocol::kTCP) return photon::net::new_tcp_socket_server();
#ifdef KYTE_ENABLE_RDMA
    return rdma::NewServer(std::move(has_room), budget, options);
#else
    errno = EOPNOTSUPP;
    return nullptr;
#endif
  }
  static bool IdleDisconnected(TransportProtocol kind, photon::net::ISocketStream* stream) {
    pollfd peer{stream->get_underlay_fd(), POLLIN, 0};
#ifdef KYTE_ENABLE_RDMA
    if (kind == TransportProtocol::kRDMA) return rdma::Disconnected(stream);
#endif
    return kind == TransportProtocol::kTCP && ::poll(&peer, 1, 0) > 0;
  }
};
}  // namespace kytestore::wire
