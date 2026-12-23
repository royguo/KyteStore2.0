#pragma once

#include <rocksdb/db.h>
#include <rocksdb/env.h>
#include <rocksdb/table.h>

#include <atomic>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "bucket/ttl.h"
#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
struct FileDirectory;
Status EngineStatus(const engine::Status&);
std::shared_ptr<engine::FileSystem> MemoryFiles();
inline constexpr size_t kFragmentBytes = 1u << 20;
inline constexpr std::string_view kBucketPath = "/db";
inline constexpr std::string_view kPolicyPath = "/policy";  // Virtual CF path, never a host filesystem location.

struct BucketResources {
  explicit BucketResources(uint64_t bytes, uint32_t compaction_threads = 1);
  uint64_t CacheUsage() const;
  uint64_t MemtableUsage() const;
  std::shared_ptr<engine::ConcurrentTaskLimiter> limiter;  // One background job budget across both CFs and all buckets.
  std::shared_ptr<std::atomic<uint64_t>> compactions;      // Successful jobs, including those in previous grants.
  mutable std::atomic<uint64_t> rebuilds{0};               // Successful loss recovery across owned buckets and grants.
  std::shared_ptr<engine::Cache> blocks;                   // Shared LRU for blocks, pinned values and MemTable charges.
  std::shared_ptr<engine::WriteBufferManager> buffers;     // One soft write budget across all local DBs.
};

struct Reclaimed {
  uint64_t expired = 0;  // Removed expiry index entries, including data already discarded by the filter.
  uint64_t lru = 0;      // Removed live entries in increasing rank order.
  uint64_t Count() const { return expired + lru; }
};

// Each writer grant or published view owns a private in-memory control directory. Writers serialize
// foreground calls. Published views open just the immutable data CF and keep their iterators per call.
class BucketStore {
 public:
  static constexpr size_t kData = 0;
  static constexpr size_t kPolicy = 1;

  explicit BucketStore(uint64_t capacity, BucketClock clock = BucketNowMs);
  ~BucketStore();
  Status Prepare(std::shared_ptr<engine::FileSystem> fs = {});
  Status Open(std::shared_ptr<engine::EventListener> listener = {}, bool restored = false,
              const KiteCacheOptions& local = {}, const BucketResources* shared = nullptr, bool verify_inputs = false);
  Status Flush();
  bool Changed() const { return revision_ != published_; }
  // Sample under the local KV mutex. DB::Flush and native file capture may then run alongside new KV calls.
  uint64_t BeginFlush() {
    cursor_.reset();
    deleted_ = false;
    return revision_;
  }
  void Published(uint64_t revision) { published_ = revision; }
  Status CheckPut(std::string_view key, std::string_view value) const;
  // Only the worker (or a standalone engine) supplies a victim budget. A foreground Put
  // returns BUSY before any mutation if its net growth requires reclamation.
  Status Put(std::string_view key, std::string_view value, uint64_t ttl_ms, Reclaimed* removed);
  Status Put(std::string_view key, std::string_view value, uint64_t ttl_ms) {
    Reclaimed victims;
    return Put(key, value, ttl_ms, &victims);
  }
  Status UserWrittenBytes(uint64_t& bytes) const;
  Status Sweep(const EvictionOptions&, Reclaimed& removed);
  bool HasDeletes() const { return deleted_; }
  void ReleaseCursor() { cursor_.reset(); }  // Allow the engine to retire inputs pinned by the last foreground read.
  Status Get(std::string_view key, std::string& value);
  Status Exist(std::string_view key, bool& found);
  Status Delete(std::string_view key);
  Status Touch(std::string_view key, uint64_t ttl_ms);

 private:
  friend class RemoteFiles;
  friend class PublishedView;
  friend struct BucketStoreTest;
  // Transient state for a single operation. Only RocksDB retains per-key metadata.
  struct Policy {
    uint64_t rank = 0;      // Zero denotes an absent key.
    uint64_t deadline = 0;  // Unix milliseconds, zero for permanent keys.
    uint32_t bytes = 0;     // Original key and value length combined, excluding TTL and engine overhead.
  };
  static engine::BlockBasedTableOptions BlockTable(const BucketResources&);
  Status OpenSecondary(const BucketResources& shared, const FileDirectory&);
  Status CatchUp(const FileDirectory&);
  Status VerifySecondary(const FileDirectory&) const;
  // A null value asks only for existence. Only absent or expired keys return NOT_FOUND.
  Status ReadOnly(std::string_view key, std::string* value) const;
  Status Match(std::string_view row, std::string_view target, size_t key_size, uint64_t& deadline) const;
  Status RecoverCharge(uint32_t minimum);
  static void ConfigureCompaction(const KiteCacheOptions&, const BucketResources&, engine::ColumnFamilyOptions& data,
                                  engine::ColumnFamilyOptions& policy);
  Status VerifyInputs() const;
  Status RecoverPolicy();
  Status Lookup(std::string_view key, Policy& p) const;
  Status StagePolicy(engine::WriteBatch& batch, std::string_view key, Policy old, Policy next);
  Status Promote(std::string_view key, Policy old);
  Status Retire(engine::WriteBatch&, std::string_view key, Policy old, Policy next, uint64_t& budget);
  struct ReclaimGoal {
    std::optional<std::string_view> replacing;  // Exclude the exact pending Put key, which can itself be empty.
    uint64_t trigger;                           // Start LRU reclamation above this many bytes after expiry.
    uint64_t target;                            // Desired remaining bytes, including any headroom for a pending Put.
    uint64_t max_keys;                          // Periodic batch budget. A pending Put needs a single atomic decision.
  };
  Status Evict(engine::WriteBatch&, const ReclaimGoal&, uint64_t now, uint64_t& budget, Reclaimed&);
  Status Seek(std::string_view key, uint64_t& deadline);
  Status ReadValue(std::string_view key, Policy& entry, std::string_view& value);
  Status Commit(engine::WriteBatch& batch, bool data_changed, std::optional<uint64_t> charge = std::nullopt);
  static std::string Path() { return std::string(kBucketPath); }

  const BucketClock clock_;           // Unix time in milliseconds, also sampled by compactions.
  const uint64_t capacity_;           // Local admission limit for key and value bytes without metadata.
  std::unique_ptr<engine::Env> env_;  // Private virtual filesystem. Outlives the DB and all its file handles.
  engine::WriteOptions writes_;       // The local WAL is disabled. Recovery reads published native files.
  engine::Options options_;           // Writer atomic flush covers both column families.
  std::unique_ptr<engine::DB> db_;    // Owns the opened column families through handle destruction.
  std::vector<engine::ColumnFamilyHandle*> handles_;  // Data CF first. Only writers open the policy CF.
  std::unique_ptr<engine::Iterator> cursor_;          // Valid only until the next data mutation or flush.
  bool cursor_mru_ = false;  // The pinned data row was promoted by the last successful read at this position.
  uint64_t latest_ = 0;      // Largest rank allocated in this open DB. Recovered with one ordered seek.
  uint64_t charged_ = 0;     // Policy total including expired keys awaiting the next sweep.
  bool trimming_ = false;    // A periodic batch reached its limit before reaching the low watermark.
  bool deleted_ = false;     // Cold deletes awaiting a background flush request.
  uint64_t revision_ = 0;    // Local data and policy changes awaiting publication.
  uint64_t published_ = 0;   // Last local revision covered by a confirmed explicit publication.
};
}  // namespace kytestore::kitecache
