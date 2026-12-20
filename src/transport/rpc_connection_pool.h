#pragma once

#include <photon/net/socket.h>
#include <photon/thread/thread.h>

#include <functional>
#include <list>
#include <memory>

#include "service/metrics_types.h"
#include "transport/chunk_socket.h"

namespace kyte::v2::local {
// All operations run on the CS storage owner. One handler serves a bound socket until it disconnects.
class RpcConnectionPool {
 public:
  using Stream = photon::net::ISocketStream;
  using Connection = kytestore::wire::ChunkStream;
  RpcConnectionPool(RpcConnectionResources resources, std::function<void(Connection)> serve);
  // When a different RTC validated the bind, only acknowledge it after this
  // pool owns a handler, a descriptor slot and the memory needed to serve.
  using OnReady = std::function<bool(Connection)>;
  bool Accept(std::unique_ptr<Stream> stream,
              kytestore::TransportProtocol transport = kytestore::TransportProtocol::kTCP, OnReady ready = {});
  bool HasRdmaBufferCapacity() const {
    return rdma_connections_ < resources_.rdma_buffer_budget_bytes / kytestore::wire::ChunkSocket::kRdmaBufferBytes;
  }
  bool RecordAcceptError(int error);
  void Start() { stopping_ = false; }
  void Close();
  bool Empty() const { return active_.empty() && idle_.empty(); }
  RpcConnectionStats Stats() const;

 private:
  struct Handler {
    std::unique_ptr<Stream> stream;  // Current peer, destroyed when its serving loop exits.
    kytestore::TransportProtocol transport = kytestore::TransportProtocol::kTCP;  // Transport of the active stream.
    OnReady on_ready;
    photon::condition_variable ready;  // Owner-local wakeup on reuse, pressure or shutdown.
  };
  using Handlers = std::list<Handler>;
  void Run(Handlers::iterator handler);
  void WakeIdle();

  const RpcConnectionResources resources_;
  std::function<void(Connection)> serve_;
  size_t rdma_connections_ = 0;  // Active streams charged against the registered buffer budget.
  Handlers active_, idle_;
  RpcConnectionStats stats_;
  bool stopping_ = false;
};
}  // namespace kyte::v2::local
