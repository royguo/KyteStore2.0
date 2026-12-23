#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <span>
#include <string>

#include "kytestore/kitecache/kitecache.h"
#include "operation.h"

namespace kytestore::kitecache {
// One instance belongs to one open cache. Grant changes never reset its counters.
// Only the scraper formats strings. Request completion records one bin and one duration.
class Metrics {
 public:
  using Clock = std::chrono::steady_clock;
  struct Gauges {
    bool active_writer = false;             // All of this SDK's writer grants are live together.
    uint64_t owned_buckets = 0;             // Number installed across the grants, zero for inactive writers.
    bool follower = false;                  // Opened as a read-only follower.
    uint64_t follower_views = 0;            // Local snapshots, including confirmed empty heads.
    uint64_t oldest_check_age_ms = 0;       // Age of the oldest local check in ms. Ignored without views.
    uint16_t shard_count = 0;               // Total shards configured for the namespace.
    uint32_t bucket_count = 0;              // Total buckets striped across the namespace's shards.
    std::span<const uint16_t> shard_ids{};  // Sorted, distinct configured IDs, borrowed for this scrape only.
    uint64_t blob_reserved_bytes = 0;       // SDK memory in use, shared with other handles on a borrowed SDK.
    uint32_t blob_rpcs = 0;                 // Physical CS requests currently consuming slots on the SDK.
    uint32_t peak_blob_rpcs = 0;            // Largest simultaneous physical CS request count since SDK startup.
    ResourcePlan plan{};                    // A snapshot of the effective local budget.
    uint32_t calls = 0;                     // Currently admitted application operations.
    uint64_t rejected = 0;                  // Local call window rejections since initialization.
    uint64_t cache_bytes = 0;               // Shared RocksDB cache charge including MemTable reservations.
    uint64_t memtable_bytes = 0;            // Writer MemTable bytes, already charged to the shared cache.
  };

  enum class Event : uint8_t {
    kStarted,
    kStopped,
    kGrantAcquired,
    kGrantReleased,
    kRefreshFailed,
    kForwardFailed,
    kCleanupFailed,
    kPublishFailed,
    kGrantFailed,
    kMaintenanceFailed,
    kEvictionFailed,
    kHeadReplaced,
    kQuarantined,
    kRebuilt,
    kRenewFailed
  };

  explicit Metrics(std::FILE* log = stderr) noexcept : log_(log) {}
  // Set once during Start before publishing this instance or launching any worker.
  void Identify(uint16_t ns, uint64_t sdk_id, uint16_t shard_id) noexcept;
  void Complete(Operation op, kytestore_status_t code, Clock::time_point started, bool miss = false,
                Clock::time_point finished = Clock::now()) noexcept;
  void Forwarded() noexcept { forwarded_.fetch_add(1, std::memory_order_relaxed); }
  void Fallback() noexcept { fallbacks_.fetch_add(1, std::memory_order_relaxed); }
  void Refreshed(bool changed, kytestore_status_t code) noexcept;
  void FollowerCounters(uint64_t& changed, uint64_t& unchanged, uint64_t& errors, uint64_t& fallbacks) const noexcept;
  void Acquired() noexcept;
  // One terminal event per writer, including the actual failed grant even on multi-shard instances.
  void WriterStopped(uint16_t shard, uint64_t fence, size_t grants, const char* reason, const Status&, uint32_t ttl_ms,
                     uint64_t elapsed_ms, const char* step) noexcept;
  // Fixed event names and numeric codes only. Never accept application data or status text.
  void Log(Event, kytestore_status_t code = KYTESTORE_OK, Clock::time_point now = Clock::now(),
           uint32_t bucket = UINT32_MAX) noexcept;
  Status Render(Gauges, const EvictionStats&, const HouseCleanerStats&, std::string& out) const noexcept;

 private:
  using Counter = std::atomic<uint64_t>;
  static_assert(Counter::is_always_lock_free);
  static constexpr size_t kOperations = static_cast<size_t>(Operation::Touch);
  static constexpr size_t kEvents = static_cast<size_t>(Event::kRenewFailed) + 1;
  // Upper bounds in microseconds. The trailing, implicit overflow bucket is +Inf.
  static constexpr std::array<uint64_t, 20> kBoundsUs{1,      5,      10,     25,      50,      100,     250,
                                                      500,    1000,   2500,   5000,    10000,   25000,   50000,
                                                      100000, 250000, 500000, 1000000, 5000000, 10000000};
  struct alignas(64) Requests {
    // Each completion increments just one noncumulative bin, indexed by latency and then ok/miss/error.
    std::array<std::array<Counter, 3>, kBoundsUs.size() + 1> bins{};
    Counter nanos{0};  // Cumulative duration of this operation in nanoseconds.
  };
  std::array<Requests, kOperations> requests_{};  // Operation numbers start at one.
  std::array<Counter, 3> refreshes_{};            // Changed, unchanged and failed refreshes, respectively.
  Counter fallbacks_{0};                          // Follower reads routed to the writer.
  Counter forwarded_{0};                          // All outbound KV forwarding attempts, including retries.
  Counter acquisitions_{0};                       // Grants installed for service.
  Counter losses_{0};                             // Involuntary losses of previously installed grants.
  uint16_t ns_ = 0;                               // Business namespace from the open configuration.
  uint64_t sdk_ = 0;                              // Peer ID assigned at registration.
  uint16_t shard_ = 0;                            // First configured ID, retained as the process series label.
  std::FILE* const log_;                          // Borrowed stream for events, null disables emission.
  std::array<Counter, kEvents> next_log_{};       // Earliest steady-clock millisecond per throttled event.
};
}  // namespace kytestore::kitecache
