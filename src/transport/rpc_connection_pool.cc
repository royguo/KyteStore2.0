#include "transport/rpc_connection_pool.h"

#include <cerrno>

#include "common/photon_memory.h"

namespace kyte::v2::local {
RpcConnectionPool::RpcConnectionPool(RpcConnectionResources resources, std::function<void(Connection)> serve)
    : resources_(resources), serve_(std::move(serve)) {}

bool RpcConnectionPool::RecordAcceptError(int error) {
  if (error == EMFILE || error == ENFILE) {
    ++stats_.fd_rejections;
    return true;
  }
  if (error == ENOMEM || error == ENOBUFS) {
    ++stats_.memory_rejections;
    WakeIdle();
    return true;
  }
  return false;
}

bool RpcConnectionPool::Accept(std::unique_ptr<Stream> stream, kytestore::TransportProtocol transport,
                               OnReady ready) try {
  if (stopping_) return false;
  const bool rdma = transport == kytestore::TransportProtocol::kRDMA;
  if (rdma && !HasRdmaBufferCapacity()) {
    RecordAcceptError(ENOMEM);
    return false;
  }
  const int fd = stream->get_underlay_fd();
  if (!rdma && (fd < 0 || uint64_t(fd) >= resources_.fd_ceiling)) {
    RecordAcceptError(EMFILE);
    return false;
  }
  if (active_.size() >= resources_.max_connections) {
    ++stats_.count_rejections;
    return false;
  }
  const bool reused = !idle_.empty();
  if (reused)
    active_.splice(active_.begin(), idle_, idle_.begin());
  else
    active_.emplace_front();

  auto handler = active_.begin();
  handler->stream = std::move(stream);
  handler->transport = transport;
  handler->on_ready = std::move(ready);
  if (rdma) ++rdma_connections_;
  if (reused) {
    ++stats_.reused;
    if (rdma) ++stats_.rdma_accepted;
    handler->ready.notify_one();
  } else {
    // Register the socket before starting the fiber so a concurrent Stop owns even its pending handshake.
    try {
      if (PhotonMemory::CreateConnection([this, handler] { Run(handler); }, resources_.stack_bytes)) {
        ++stats_.created;
        if (rdma) ++stats_.rdma_accepted;
        return true;
      }
    } catch (...) {
      if (rdma) --rdma_connections_;
      active_.erase(handler);
      throw;
    }
    if (rdma) --rdma_connections_;
    active_.erase(handler);
    RecordAcceptError(ENOMEM);
    return false;
  }
  return true;
} catch (const std::bad_alloc&) {
  RecordAcceptError(ENOMEM);
  return false;
}

void RpcConnectionPool::Run(Handlers::iterator handler) {
  for (;;) {
    Connection connection(handler->stream.get(), handler->transport);
    connection.custody = &handler->stream;
    bool ready = !stopping_;
    if (handler->on_ready) {
      try {
        ready = ready && handler->on_ready(connection);
      } catch (...) {
        ready = false;
      }
      handler->on_ready = {};
    }
    if (ready) serve_(connection);
    if (handler->transport == kytestore::TransportProtocol::kRDMA) --rdma_connections_;
    // Serve has released every request, trace and replica view. Only the handler and its stack are reusable.
    handler->stream.reset();
    if (stopping_ || idle_.size() >= RpcConnectionResources::kMaxCachedBytes / resources_.stack_bytes) {
      active_.erase(handler);
      return;
    }
    idle_.splice(idle_.begin(), active_, handler);
    handler->ready.wait_no_lock(RpcConnectionResources::kCacheLifetimeUs);
    if (!handler->stream) {
      idle_.erase(handler);
      return;
    }
  }
}

void RpcConnectionPool::WakeIdle() {
  for (auto& handler : idle_) handler.ready.notify_one();
}

void RpcConnectionPool::Close() {
  stopping_ = true;
  for (auto& handler : active_)
    if (handler.stream) handler.stream->shutdown(ShutdownHow::ReadWrite);
  WakeIdle();
}

RpcConnectionStats RpcConnectionPool::Stats() const {
  auto result = stats_;
  result.active = active_.size();
  result.rdma_active = rdma_connections_;
  result.cached_bytes = idle_.size() * resources_.stack_bytes;
  result.stack_bytes = result.cached_bytes + result.active * resources_.stack_bytes;
  result.socket_bytes = (result.active - result.rdma_active) * RpcConnectionResources::kSocketBytes +
                        result.rdma_active * kytestore::wire::ChunkSocket::kRdmaBufferBytes;
  result.limit = resources_.max_connections;
  return result;
}
}  // namespace kyte::v2::local
