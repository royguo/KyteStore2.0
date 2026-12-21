#pragma once
#include <atomic>
#include <memory>
#include <mutex>
#include <tuple>
#include <vector>

#include "sdk/peer/wire.h"
namespace kytestore::blob::peer {
class Pool {
 public:
  explicit Pool(const Options& options) : options_(options) {}
  Status Call(const Member&, Message, std::string_view, const Deadline&, kytestore_peer_sink_t);
  void Stop() noexcept;
  void Sweep();
  void Inspect(kytestore_peer_info_t&);

 private:
  friend class Async;
  // Each pool belongs to one topology group. A newly registered endpoint must not inherit
  // a connection or a partial write that belonged to another incarnation of the member.
  static auto Destination(const Member& member) { return std::tuple{member.sdk_id, member.ipv4, member.port}; }
  struct Channel {
    Member member{};          // Destination identity and endpoint when dialed.
    Socket socket;            // Shared by successive requests, exclusively borrowed for a call.
    bool busy = true;         // Operation in progress (including dialing).
    uint64_t idle_since = 0;  // Last return to the pool in local monotonic milliseconds.
  };
  std::shared_ptr<Channel> Checkout(const Member&);
  void Release(const std::shared_ptr<Channel>&, bool keep);
  uint64_t NextId() {
    auto id = sequence_.fetch_add(1, std::memory_order_relaxed);
    return id ? id : sequence_.fetch_add(1, std::memory_order_relaxed);
  }
  Status Exchange(Channel&, Message, std::string_view, const Deadline&, kytestore_peer_sink_t, bool& keep);
  const Options options_;  // Independent peer connection and payload limits.
  std::mutex mutex_;
  bool stopped_ = false;  // Protected by mutex_. Withdrawn peers cannot dial or retain idle sockets.
  std::vector<std::shared_ptr<Channel>> channels_;  // All reserved slots, including sockets being opened.
  std::atomic<uint64_t> opened_{0};                 // Number of successful TCP connects.
  std::atomic<uint64_t> sequence_{1};               // Request IDs used to match responses.
};
}  // namespace kytestore::blob::peer
