#pragma once
#include <condition_variable>
#include <list>
#include <map>
#include <thread>

#include "sdk/peer/pool.h"
#include "sdk/peer/worker.h"

namespace kytestore::blob::peer {
class Runtime;

// The reactor alone touches active pipelines. Native peers start it on demand.
// A channel belongs exclusively to the reactor until all its frames drain.
class Async {
 public:
  explicit Async(Runtime& owner) : owner_(owner) {}
  Status Start(BlobRuntime* runtime = nullptr);
  Status Submit(const Member&, Message, std::string_view, Deadline, kytestore_peer_completion_t);
  void Interrupt() noexcept;
  void Join() noexcept;

 private:
  static constexpr size_t kDepth = 16;  // Maximum outstanding frames per socket, including partial sends.
  struct Call {
    Member target;                           // Snapshot of the endpoint. Zero ID requires on-demand discovery.
    Message message;                         // Immutable routing identity and wire request ID.
    std::string_view body;                   // Caller loan through completion.
    Deadline deadline;                       // Starts at submission, before route discovery.
    kytestore_peer_completion_t completion;  // Exactly one notification per admitted call.
    Status status{};                         // Local discovery failure or remote response status.
    size_t sent = 0;                         // Header and body bytes accepted by TCP.
    Wire::Frame header;                      // Encoded once before the first send.
  };
  using Queue = std::list<Call>;
  struct Pipeline {
    std::shared_ptr<Pool::Channel> channel;  // Counts against both pool limits, including during connect.
    Queue calls;                             // The listener serves one request at a time per socket, in wire order.
    bool connecting = false;                 // Wait for SO_ERROR before the first send.
    bool writable = false;                   // EPOLLOUT is armed while connecting or under backpressure.
    bool dirty = false;                      // New requests arrived in this iteration.
    Wire::Frame header;                      // Partial reply header for the oldest request.
    uint64_t expiry = UINT64_MAX;            // Earliest deadline in this stream, in monotonic microseconds.
    size_t received = 0;                     // Header plus payload bytes for that reply.
    uint32_t length = 0;                     // Validated payload size in bytes.
    std::unique_ptr<char[]> response;        // Transferred directly to the callback on success.
  };
  using Active = std::map<uint64_t, Pipeline>;
  void Wake() const;
  void Discover() noexcept;
  void Run() noexcept;
  void Attach(Queue&);
  void Finish(Queue&, Status, kytestore_peer_bytes_t = {});
  void Release(Pipeline&, bool keep);
  void Retire(Active::iterator, kytestore_status_t);
  kytestore_status_t Send(Pipeline&);
  kytestore_status_t Receive(Pipeline&);
  kytestore_status_t Advance(uint64_t, Pipeline&, uint32_t);
  Runtime& owner_;                    // Owns routes and pool through Join.
  std::mutex mutex_;                  // Protects admission and queue handoffs, never held across callbacks.
  std::condition_variable lookup_;    // Resolver wakeup on a cold on-demand route.
  std::atomic<bool> stopped_{false};  // Terminal even before the first submission.
  std::atomic<size_t> count_{0};      // All admitted calls, including unresolved and partially sent.
  Queue unresolved_, ready_;          // Waiting for discovery or ready to enter a pipeline.
  Socket poller_, wake_;              // epoll and nonblocking eventfd, live through thread shutdown.
  Worker io_;                         // Shared or native reactor.
  std::thread resolver_;              // The optional resolver isolates Coordinator latency from TCP progress.
  Active active_;                     // I/O thread only. Registration IDs protect against descriptor reuse.
  uint64_t next_ = 1;                 // ID zero is reserved for wake_.
};
}  // namespace kytestore::blob::peer
