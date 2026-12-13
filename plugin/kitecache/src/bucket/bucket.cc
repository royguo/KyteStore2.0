#include "bucket/bucket.h"

#include "bucket/recovery.h"

namespace kytestore::kitecache {
Bucket::Bucket(const Sdk& sdk, const KiteCacheOptions& o, const std::string& identity, uint32_t id,
               Ownership& ownership, const BucketResources& resources, Metrics& metrics)
    : options_(o),
      ownership_(ownership),
      resources_(resources),
      publisher_(sdk, o, identity, id, ownership, resources, metrics) {
  // Remainder bytes belong to the lowest IDs.
  options_.capacity_bytes = o.capacity_bytes / o.bucket_count + (id < o.capacity_bytes % o.bucket_count);
}

Status Bucket::Prepare(bool clean, HouseCleaner& cleaner) {
  auto s = publisher_.Open(options_, resources_, clean, store_);
  if (s.ok()) Drain(cleaner);
  // An unavailable input during multi-bucket activation must not prevent unrelated buckets from
  // serving. Keep this slot bound and retry the authoritative head without bootstrapping a new DB.
  if (!clean && options_.bucket_count > 1 && RetryRestore(s) && ownership_.Live(Id())) {
    retry_restore_ = true;
    return {};
  }
  return s;
}

Status Bucket::CheckData(Status s) {
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND && store_) store_->ReleaseCursor();
  // Only native data errors qualify. NOT_FOUND on this path is an ordinary cache miss.
  if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_CRC_FAILED) {
    publisher_.Quarantine(s.code);
  }
  if (publisher_.RecoveryPending()) return {KYTESTORE_UNAVAILABLE, "bucket recovery pending", s.code};
  return s;
}

Status Bucket::Apply(Operation op, std::string_view key, std::string_view value, uint64_t ttl, std::string& result,
                     Reclaimed* victims) {
  std::lock_guard lock(local_);
  if (!ownership_.Live(Id())) return {KYTESTORE_CONFLICT};
  if (retry_restore_ || publisher_.RecoveryPending()) return {KYTESTORE_UNAVAILABLE, "bucket recovery pending"};
  try {
    Status s;
    if (!store_) {
      if (op == Operation::Exist) {
        result = "0";
        return {};
      }
      if (op == Operation::Delete) return {};
      if (op != Operation::Put) return {KYTESTORE_NOT_FOUND};
      s = publisher_.Open(options_, resources_, false, store_);
      if (!s.ok()) return s;
    }
    // The shard owns the temporary result until it rechecks the grant after this call.
    switch (op) {
      case Operation::Put:
        s = store_->Put(key, value, ttl, victims);
        break;
      case Operation::Get:
        s = store_->Get(key, result);
        break;
      case Operation::Delete:
        s = store_->Delete(key);
        break;
      case Operation::Exist: {
        bool found = false;
        s = store_->Exist(key, found);
        if (s.ok()) result = found ? "1" : "0";
        break;
      }
      case Operation::Touch:
        s = store_->Touch(key, ttl);
        break;
    }
    if (options_.publish_interval_ms && s.ok() && op != Operation::Get && op != Operation::Exist)
      dirty_.store(true, std::memory_order_relaxed);
    return CheckData(std::move(s));
  } catch (const std::bad_alloc&) {
    ownership_.Revoke(Id(), KYTESTORE_OUT_OF_MEMORY);
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}

Status Bucket::Maintain(std::atomic<bool>& canceled, EvictionVisit& visit) try {
  std::lock_guard lock(local_);
  if (!store_ || canceled || !ownership_.Live(Id()) || publisher_.RecoveryPending()) return {};
  visit.visited = true;
  auto s = store_->Sweep(options_.eviction, visit.removed);
  if (!s.ok()) return CheckData(std::move(s));
  if (options_.publish_interval_ms && visit.removed.Count()) dirty_.store(true, std::memory_order_relaxed);
  // A cold bucket may never fill a MemTable after losing its last key. Ask the publisher to
  // flush both CFs together. The engine owns all physical merges, including delete-heavy files.
  if (store_->HasDeletes() && Clock::now() >= next_delete_flush_) {
    publisher_.RequestFlush();
    next_delete_flush_ = Clock::now() + std::chrono::milliseconds(options_.eviction.delete_flush_interval_ms);
  }
  return {};
} catch (const std::bad_alloc&) {
  ownership_.Revoke(Id(), KYTESTORE_OUT_OF_MEMORY);
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Bucket::Usage(BucketUsage& result) {
  std::lock_guard lock(local_);
  if (!ownership_.Live(Id())) return {KYTESTORE_CONFLICT};
  if (retry_restore_ || publisher_.RecoveryPending()) return {KYTESTORE_UNAVAILABLE, "bucket recovery pending"};
  BucketUsage next;
  if (store_) {
    auto s = store_->UserWrittenBytes(next.user_written_bytes);
    if (!s.ok()) return CheckData(std::move(s));
    auto published = publisher_.Usage();
    next.logical_bytes = published.logical_bytes;
    next.physical_bytes = published.physical_bytes;
  }
  if (!ownership_.Live(Id())) return {KYTESTORE_CONFLICT};
  result = next;
  return {};
}

bool Bucket::Collect(HouseCleaner& cleaner, HouseCleaner::Time now) {
  std::unique_lock lock(local_);
  if (retry_restore_ || publisher_.RecoveryPending()) return false;
  // An unopened slot may be swept only while the first Put is excluded. Once open, even a
  // zero head can have live private outputs. The controller pins the DB while filtering those.
  const bool unopened = !store_;
  if (!unopened) lock.unlock();
  return publisher_.Collect(cleaner, now, unopened);
}

Status Bucket::Reopen() {
  // Drain only this bucket. Quarantine stays set across failed attempts, so a racing Put cannot
  // bootstrap an unpublished empty DB. Other buckets retain their RocksDB handles and shard fence.
  std::unique_ptr<BucketStore> old;
  {
    std::lock_guard lock(local_);
    old = std::move(store_);
  }
  old.reset();  // Join compaction and release file readers outside the foreground mutex.
  if (!ownership_.Live(Id())) return {KYTESTORE_CONFLICT};
  const bool replace = publisher_.BeginRecovery();
  std::unique_ptr<BucketStore> next;
  auto s = publisher_.Open(options_, resources_, replace, next);
  if (!s.ok()) return s;
  std::lock_guard lock(local_);
  if (!ownership_.Live(Id())) return {KYTESTORE_CONFLICT};
  store_ = std::move(next);
  next_delete_flush_ = {};
  if (replace) ++resources_.rebuilds;
  publisher_.Restored();
  retry_restore_ = false;
  return {};
}

Status Bucket::Flush(bool manual, bool periodic) try {
  if (retry_restore_) return Reopen();
  // A timer observes visible mutations only. A Get promotion alone never forces out a tiny policy SST.
  // Clear before sampling the write revision so a concurrent mutation remains pending for the next tick.
  if (options_.publish_interval_ms && (manual || periodic) && dirty_.exchange(false, std::memory_order_relaxed))
    manual = true;
  if (!manual && !publisher_.Pending()) return {};
  if (publisher_.RecoveryPending()) {
    auto s = Reopen();
    if (s.ok() && manual)
      return {KYTESTORE_CORRUPTION, "recovered bucket during flush, unpublished writes may be lost"};
    return s;
  }
  BucketStore* db;
  {
    std::lock_guard lock(local_);
    db = store_.get();
  }
  return db ? publisher_.Publish(*db, local_, manual) : Status{};
} catch (const std::bad_alloc&) {
  ownership_.Revoke(Id(), KYTESTORE_OUT_OF_MEMORY);
  return {KYTESTORE_OUT_OF_MEMORY};
}
}  // namespace kytestore::kitecache
