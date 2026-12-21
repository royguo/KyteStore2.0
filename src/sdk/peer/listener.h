#pragma once
#include <atomic>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>

#include "sdk/peer/worker.h"

namespace kytestore::blob::peer {
// One-shot readiness lets all idle sockets share a bounded set of handler threads.
class Listener {
 public:
  using Handler = std::function<bool(int)>;
  ~Listener() { Stop(); }
  Status Start(const Options&, Handler, BlobRuntime* = nullptr);
  // Refuse new connections and interrupt I/O, including when called by a handler.
  void Interrupt() noexcept;
  void Stop() noexcept;
  uint16_t Port() const { return port_; }
  // A handler can rearm the session after Sweep samples the clock but before it acquires the map lock.
  static constexpr bool IdleExpired(uint64_t now, uint64_t idle_since, uint32_t idle_ms) {
    return now >= idle_since && now - idle_since >= idle_ms;
  }

 private:
  struct Session {
    explicit Session(int fd) : socket(fd) {}
    Socket socket;            // Stable until the final worker reference is released.
    uint64_t idle_since = 0;  // Local monotonic milliseconds when last armed.
    bool busy = false;        // One worker exclusively owns the current exchange.
  };
  struct Receiver {
    Worker worker;     // One request handler at a time.
    Socket alias{-1};  // Distinct poll descriptor per coroutine, shared readiness queue.
  };
  void Serve(int poller) noexcept;
  void Accept();
  void Ready(uint64_t);
  void Sweep();
  bool Arm(int op, int fd, uint64_t key, uint32_t flags);
  Socket socket_, poller_;                                 // Listening socket and readiness queue.
  uint16_t port_ = 0;                                      // Actual bound port.
  Options options_{};                                      // Validated limits.
  Handler handler_;                                        // Processes one request on a socket.
  std::atomic<bool> stop_{false};                          // Reject new work during close.
  std::deque<Receiver> workers_;                           // Fixed number of receive/dispatch workers.
  std::mutex mutex_;                                       // Protects the session map and sweep schedule.
  std::map<uint64_t, std::shared_ptr<Session>> sessions_;  // Key survives fd reuse and identifies late readiness.
  uint64_t next_ = 1;                                      // Zero is reserved for the listening socket.
  uint64_t sweep_at_ = 0;                                  // Next idle expiry scan in monotonic milliseconds.
};
}  // namespace kytestore::blob::peer
