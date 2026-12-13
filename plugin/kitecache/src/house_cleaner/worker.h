#pragma once

#include <atomic>
#include <chrono>
#include <map>

#include "kytestore/cpp/sdk.h"
#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
class Bucket;
class Ownership;
class RemoteFiles;

// The shard control thread runs both publication and cleanup. Only counters cross thread boundaries.
// Each new grant creates fresh cursors. A continuation always lists again against the current live set.
class HouseCleaner {
 public:
  using Clock = std::chrono::steady_clock;
  using Time = Clock::time_point;
  struct Sweep {
    std::string after;       // Last successfully visited name. Empty starts at the beginning of this bucket.
    Time due = Time::max();  // Next idle check, independent of local RocksDB notifications.
    Time retry{};            // Suppress repeated metadata failures until this time.
    bool requested = false;  // A new event during pagination requires another pass, without starving later pages.
    bool Begin(Time now, Time follow_up);
    void Finish(Time now, uint32_t interval_ms, bool success, std::string next);
  };

  explicit HouseCleaner(const HouseCleanerOptions& options) : options_(options) {}
  HouseCleanerStats Stats() const { return {scans_.load(), pages_.load(), unlinked_.load(), failures_.load()}; }
  void Start(Time now) {
    next_ = 0;
    follow_up_ = now + std::chrono::milliseconds(options_.startup_delay_ms);
  }
  // No previous grant's due time may be adopted by a pre-admission directory drain.
  void Retire() { follow_up_ = Time::max(); }
  bool Begin(Sweep& sweep, Time now) {
    if (!sweep.Begin(now, follow_up_)) return false;
    if (sweep.after.empty()) ++scans_;
    return true;
  }
  // Before a new grant admits any writes, only unpublished slots may purge a whole prefix.
  Status RecoverOrphans(RemoteFiles&, const Ownership&, const std::atomic<bool>& stopping, const BlobListPage* initial);
  bool Visit(Sweep&, RemoteFiles&, const Ownership&, bool unopened, Time now);
  void Round(const std::map<uint32_t, std::unique_ptr<Bucket>>&, const Ownership&, const std::atomic<bool>& stopping);

 private:
  Time follow_up_ = Time::max();       // Earliest idle check under this grant. Round limits stagger large sets.
  const HouseCleanerOptions options_;  // Local limits shared by all bucket scans.
  uint32_t next_ = 0;                  // Round-robin starting bucket ID.
  std::atomic<uint64_t> scans_{0};     // Started scans since this cache was opened.
  std::atomic<uint64_t> pages_{0};     // Completed pages across the local writer's grants.
  std::atomic<uint64_t> unlinked_{0};  // Logical name removals, independent of physical space reclamation.
  std::atomic<uint64_t> failures_{0};  // Failed attempts that need a fresh listing.
};
}  // namespace kytestore::kitecache
