#pragma once

#include <cstdint>
#include <memory>
#include <mutex>

#include "kytestore/cpp/status.h"

namespace kytestore::kitecache {
class KiteCache;

// Optional HTTP GET /metrics listener for a trusted management network. It provides no TLS or authentication.
// Only IPv4 loopback and private network addresses are accepted, for both the listener and its clients.
class MetricsEndpoint {
 public:
  MetricsEndpoint();
  ~MetricsEndpoint();
  MetricsEndpoint(const MetricsEndpoint&) = delete;
  MetricsEndpoint& operator=(const MetricsEndpoint&) = delete;

  // Both address and port are in host byte order. Use 0x7f000001 for loopback and port zero for an ephemeral port.
  // The cache is borrowed. Stop and drain the listener before closing, reopening or destroying the cache.
  Status Start(const KiteCache& cache, uint32_t bind_ipv4, uint16_t port);
  uint16_t Port() const;  // Bound port, or zero while stopped.
  void Stop();            // Idempotent. Interrupts incomplete requests and joins the serving thread.

 private:
  struct Listener;
  mutable std::mutex mutex_;            // Serializes Start, Stop and Port. The serving thread never takes it.
  std::unique_ptr<Listener> listener_;  // Null until Start binds a socket and launches its worker.
};
}  // namespace kytestore::kitecache
