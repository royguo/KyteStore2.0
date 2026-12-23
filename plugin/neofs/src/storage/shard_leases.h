#pragma once

#include <atomic>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <span>

#include "components/runtime_loop.h"
#include "kytestore/cpp/sdk.h"
#include "storage/renewal.h"

namespace neofs {
// One heartbeat for the entire NM, independent of replay, GC and peer workers.
// A pending batch retains only immutable grant identities and deadlines. It
// cannot keep a journal open or update a replacement grant for the same shard.
class ShardLeases {
 public:
  struct Grant {
    Grant(uint16_t id, const std::string& name, const kytestore_lease_state_t& token, int64_t deadline)
        : shard(id), resource(name), state(token), expires(deadline) {}
    uint16_t shard;                 // Logical partition for diagnostics and lookup.
    std::string resource;           // MS resource in this filesystem's namespace.
    kytestore_lease_state_t state;  // Identity at acquisition. Head publication is separate.
    std::atomic<int64_t> expires;   // Conservative steady-clock deadline, zero after retirement.
    bool Live() const { return Now() < expires.load(); }
  };
  using Token = std::shared_ptr<Grant>;
  ShardLeases(const kytestore::Sdk& sdk, uint16_t ns, uint32_t ttl_ms);
  ~ShardLeases();
  static int64_t Now();
  // A failed RPC has no trustworthy per-shard outcomes. Stop the registration
  // even if it also owns grants in a different renewal batch.
  kytestore_status_t Failure() const { return failure_.load(); }
  Token Watch(uint16_t shard, const std::string& resource, const kytestore_lease_state_t& grant, int64_t deadline);

 private:
  void Run();
  bool Wait(std::unique_lock<std::mutex>& lock, std::chrono::steady_clock::time_point deadline);
  void Refresh(std::span<const Token> tokens);
  const kytestore::Sdk& sdk_;         // Process-wide SDK outlives the heartbeat.
  const uint16_t ns_;                 // Shared business namespace.
  const uint32_t ttl_ms_;             // Common MS TTL required for batched renewal.
  std::mutex mutex_;                  // Protects the registry and shutdown, never held over MS RPC.
  kytestore::BlobSdkCondition wake_;  // Interrupts periodic waits and serialization backoff.
  std::atomic<kytestore_status_t> failure_{KYTESTORE_OK};  // Sticky across subsequent batches.
  bool stopped_ = false;                                   // No further renewal attempts during shutdown.
  std::map<uint16_t, std::weak_ptr<Grant>> grants_;        // At most one current incarnation per shard.
  components::RuntimeLoop worker_;  // Sole renewal issuer, including while a newly acquired shard recovers.
};
}  // namespace neofs
