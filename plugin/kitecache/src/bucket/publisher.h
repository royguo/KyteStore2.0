#pragma once
#include "bucket/files.h"
#include "house_cleaner/worker.h"
#include "monitoring/metrics.h"
#include "shard/ownership.h"

namespace kytestore::kitecache {
// The shard serializes recovery, manual barriers, native publications and GC on its control mutex.
// Publication does not hold the KV mutex while waiting for a flush or a head update.
class Publisher {
 public:
  Publisher(const Sdk&, const KiteCacheOptions&, const std::string& identity, uint32_t bucket, Ownership&,
            const BucketResources&, Metrics&);
  Status Open(const KiteCacheOptions&, const BucketResources&, bool clean, std::unique_ptr<BucketStore>&);
  Status Publish(BucketStore&, std::mutex& local, bool manual);
  Status RecoverOrphans(HouseCleaner& cleaner, const std::atomic<bool>& stopping, const BlobListPage* initial) {
    return cleaner.RecoverOrphans(files_, ownership_, stopping, initial);
  }
  void Drain(HouseCleaner&);
  bool Collect(HouseCleaner&, HouseCleaner::Time now, bool unopened);
  uint32_t BucketId() const { return files_.BucketId(); }
  NamespaceUsage Usage() const { return files_.Usage(); }
  bool Pending();
  bool RecoveryPending() const;
  void Quarantine(kytestore_status_t);
  // After draining the engine, return true only if an empty replacement is already required.
  bool BeginRecovery();
  void Restored();
  void RequestFlush();

 private:
  class Events;
  const std::shared_ptr<Events> events_;  // Only notifies the worker. RocksDB can retain it during destruction.
  const uint32_t bucket_;                 // Persistent head slot, independent of the current shard.
  Ownership& ownership_;                  // Current grant. Renewals run independently of transfers.
  Metrics& metrics_;                      // Process-local events shared by all buckets in this shard.
  HouseCleaner::Sweep sweep_;             // Per-grant cursor for event, startup and idle file scans.
  FailedRead check_;                      // Failed immutable range retained across retries of the same published head.
  RemoteFiles files_;                     // Last confirmed directory and immutable objects.
};
}  // namespace kytestore::kitecache
