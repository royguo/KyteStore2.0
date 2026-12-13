#pragma once
#include <atomic>
#include <chrono>

#include "bucket/publisher.h"
#include "operation.h"

namespace kytestore::kitecache {

struct EvictionVisit {
  Reclaimed removed;     // Committed expiry and LRU victims for this visit.
  bool visited = false;  // True only when the local RocksDB is open.
};

// Private RocksDB and eviction budget for a single member of the active shard snapshot.
// One shard controller owns the grant, file lifecycle and maintenance thread for all its buckets.
class Bucket {
 public:
  Bucket(const Sdk&, const KiteCacheOptions&, const std::string& identity, uint32_t id, Ownership&,
         const BucketResources&, Metrics&);
  uint32_t Id() const { return publisher_.BucketId(); }
  Status Prepare(bool clean, HouseCleaner&);
  // The controller calls this outside admission, after restore or after all foreground operations have drained.
  void Drain(HouseCleaner& cleaner) {
    if (store_ && !retry_restore_) publisher_.Drain(cleaner);
  }
  // A foreground Put returns BUSY internally when it needs admission by the worker. Only the
  // worker supplies a victim counter and may commit a pressure Put with its required removals.
  Status Apply(Operation, std::string_view key, std::string_view value, uint64_t ttl_ms, std::string& result,
               Reclaimed* victims = nullptr);
  Status Maintain(std::atomic<bool>& canceled, EvictionVisit& visit);
  Status Flush(bool manual, bool periodic = false);
  Status Usage(BucketUsage&);
  Status RecoverOrphans(HouseCleaner& cleaner, const std::atomic<bool>& stopping, const BlobListPage* initial) {
    return publisher_.RecoverOrphans(cleaner, stopping, initial);
  }
  bool Collect(HouseCleaner&, HouseCleaner::Time);

 private:
  Status CheckData(Status);
  Status Reopen();
  using Clock = std::chrono::steady_clock;
  Clock::time_point next_delete_flush_{};  // Coalesce requests to persist cold deletes on the shard thread.
  KiteCacheOptions options_;          // This bucket's share of total capacity and the common local engine settings.
  Ownership& ownership_;              // One shard grant covers the entire lifetime of this bucket.
  const BucketResources& resources_;  // Shard-wide RocksDB budget, shared across private stores.
  Publisher publisher_;               // Bound to this bucket's persistent slot.
  std::atomic<bool> dirty_{false};    // An application mutation may need publication on the next timer tick.
  std::atomic<bool> retry_restore_{false};  // Keep an unreachable head closed while the controller retries it.
  std::mutex local_;  // Serializes KV operations and protects lazy creation and revision sampling.
  std::unique_ptr<BucketStore>
      store_;  // Pinned by local_ during KV calls. Only the shard controller may replace a damaged DB.
};
}  // namespace kytestore::kitecache
