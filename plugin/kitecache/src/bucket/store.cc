#include "bucket/store.h"

#include <rocksdb/cache.h>
#include <rocksdb/concurrent_task_limiter.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/table.h>
#include <rocksdb/write_batch.h>
#include <rocksdb/write_buffer_manager.h>

#include <algorithm>

namespace kytestore::kitecache {
static uint64_t Deadline(uint64_t now, uint64_t ttl_ms) {
  return ttl_ms ? now + std::min(ttl_ms, UINT64_MAX - now) : 0;
}

Status EngineStatus(const engine::Status& s) {
  if (s.ok()) return {};
  if (s.IsInvalidArgument()) return {KYTESTORE_INVALID_ARGUMENT, s.ToString()};
  if (s.IsNoSpace()) return {KYTESTORE_NO_SPACE, s.ToString()};
  if (s.IsBusy()) return {KYTESTORE_BUSY, s.ToString()};
  if (s.IsTimedOut()) return {KYTESTORE_UNAVAILABLE, s.ToString()};
  auto code = s.IsNotFound() ? KYTESTORE_NOT_FOUND : s.IsCorruption() ? KYTESTORE_CORRUPTION : KYTESTORE_IO_ERROR;
  return {code, s.ToString()};
}

BucketStore::BucketStore(uint64_t capacity, BucketClock clock) : clock_(clock), capacity_(capacity) {}

BucketStore::~BucketStore() {
  cursor_.reset();
  if (db_) {
    for (auto* h : handles_) db_->DestroyColumnFamilyHandle(h).PermitUncheckedError();
    db_.reset();
  }
}

std::shared_ptr<engine::FileSystem> MemoryFiles() {
  std::unique_ptr<engine::Env> memory(engine::NewMemEnv(engine::Env::Default()));
  return memory->GetFileSystem();
}

Status BucketStore::Prepare(std::shared_ptr<engine::FileSystem> fs) {
  if (env_) return {};
  // KiteCache openers provide the Blob filesystem. Isolated engine tests may use a private memory DB.
  env_ = engine::NewCompositeEnv(fs ? fs : MemoryFiles());
  options_.env = env_.get();
  auto status = env_->CreateDir(Path());
  if (status.ok()) status = env_->CreateDir(std::string(kPolicyPath));
  return EngineStatus(status);
}

BucketResources::BucketResources(uint64_t bytes, uint32_t compaction_threads)
    : limiter(engine::NewConcurrentTaskLimiter("kitecache", compaction_threads)),
      compactions(std::make_shared<std::atomic<uint64_t>>(0)) {
  engine::LRUCacheOptions options;
  options.capacity = bytes;
  blocks = options.MakeSharedCache();
  buffers = std::make_shared<engine::WriteBufferManager>(bytes / 2, blocks);
}

static engine::BlockBasedTableOptions BlockTable(const BucketResources& shared) {
  engine::BlockBasedTableOptions table;
  table.block_cache = shared.blocks;
  table.cache_index_and_filter_blocks = true;
  return table;
}

Status BucketStore::Open(std::shared_ptr<engine::EventListener> listener, bool restored, const KiteCacheOptions& local,
                         const BucketResources* shared, bool verify_inputs) {
  auto ready = Prepare();
  if (!ready.ok()) return ready;
  if (listener) options_.listeners.push_back(std::move(listener));
  writes_.disableWAL = true;
  options_.atomic_flush = true;
  // Validate the policy tail and its byte counter before scheduling any work on a recovered DB.
  options_.disable_auto_compactions = restored;
  // The shard publisher drives DB::Resume on a failed remote write and retries the publication.
  options_.max_bgerror_resume_count = 0;
  options_.info_log_level = engine::WARN_LEVEL;
  options_.max_log_file_size = 256u << 10;
  options_.keep_log_file_num = 2;
  options_.create_if_missing = options_.create_missing_column_families = !restored;
  options_.max_manifest_file_size = 4u << 20;
  options_.compression =
      local.compression == Compression::kSnappy ? engine::kSnappyCompression : engine::kNoCompression;
  options_.num_levels = static_cast<int>(local.num_levels);
  // Reserve flush workers separately. RocksDB normally assigns one quarter of the job budget to flushes.
  // Its shared LOW pool can grow for another writer. The per-writer limiter still bounds this SDK.
  const auto threads = static_cast<int>(local.compaction_threads);
  options_.max_background_jobs = threads + std::max(1, threads / 3);
  env_->IncBackgroundThreadsIfNeeded(threads, engine::Env::LOW);
  options_.compaction_readahead_size = kFragmentBytes;
  options_.paranoid_checks = true;
  options_.avoid_flush_during_shutdown = true;
  options_.write_buffer_size = local.memtable_bytes;
  options_.target_file_size_base = local.sst_bytes;
  options_.max_bytes_for_level_base = local.sst_bytes * local.l0_file_trigger;

  // Reserve MemTable memory against the same LRU as blocks, indexes and separated values. Start flushing
  // at half the budget, leaving room for hot reads. Pinned data and in-flight writes can exceed the target.
  std::unique_ptr<BucketResources> single;
  if (!shared) {
    single = std::make_unique<BucketResources>(local.max_memory_bytes, local.compaction_threads);
    shared = single.get();
  }
  // Backpressure comes from the per-CF buffer limit. Waiting here for all pinned MemTables to be freed
  // can deadlock a policy promotion while its data iterator still owns the row being returned.
  options_.max_write_buffer_number = 2;
  options_.write_buffer_manager = shared->buffers;
  auto table = BlockTable(*shared);
  options_.table_factory.reset(engine::NewBlockBasedTableFactory(table));
  engine::ColumnFamilyOptions data(options_);
  data.compaction_filter_factory = MakeTtlFilterFactory(clock_);
  data.enable_blob_files = local.blob_threshold_bytes != 0;
  data.min_blob_size = local.blob_threshold_bytes;
  data.blob_file_size = options_.target_file_size_base;
  data.blob_compression_type = options_.compression;
  data.enable_blob_garbage_collection = true;
  // Limit relocation of still-live values on overlapping L0 compactions. Revisit old files with heavy garbage.
  data.blob_garbage_collection_age_cutoff = 0.10;
  data.blob_garbage_collection_force_threshold = 0.75;
  data.blob_cache = shared->blocks;

  // Policy has exact K/ point lookups and small ordered records. Keep these inline even at a one-byte threshold.
  engine::ColumnFamilyOptions policy(options_);
  // A dedicated virtual CF path lets the filesystem choose protection before the first streamed
  // fragment, for both flush and compaction. No upstream RocksDB hooks or filename heuristics.
  policy.cf_paths.emplace_back(std::string(kPolicyPath), UINT64_MAX);
  ConfigureCompaction(local, *shared, data, policy);
  table.filter_policy.reset(engine::NewBloomFilterPolicy(10));
  policy.table_factory.reset(engine::NewBlockBasedTableFactory(table));
  std::vector<engine::ColumnFamilyDescriptor> columns{{engine::kDefaultColumnFamilyName, data}, {"policy", policy}};
  auto s = engine::DB::Open(options_, Path(), columns, &handles_, &db_);
  if (!s.ok()) return EngineStatus(s);
  if (!restored) return {};
  // Keep compaction disabled until the last published inputs have passed any required checks.
  if (verify_inputs) {
    auto checked = VerifyInputs();
    if (!checked.ok()) return checked;
  }
  auto recovered = RecoverPolicy();
  if (!recovered.ok()) return recovered;
  return EngineStatus(db_->EnableAutoCompaction(handles_));
}

// A retired input can disappear after the reader sampled its head. Only a successful iterator
// seek can prove absence. Never translate a missing file into a negative cache result.
static Status ViewError(const engine::Status& status) {
  if (status.ok()) return {KYTESTORE_CORRUPTION, "missing cache value"};
  if (status.IsNotFound()) return {KYTESTORE_IO_ERROR, status.ToString(), KYTESTORE_NOT_FOUND};
  return EngineStatus(status);
}

Status BucketStore::OpenReadOnly(const BucketResources& shared) {
  // The caller has already restored CURRENT, MANIFEST and immutable native inputs in a private Env.
  // Explicitly open only the data CF. Recovery must never create a DB or touch a writer's policy.
  if (!env_ || db_) return {KYTESTORE_INVALID_ARGUMENT, "expected a prepared cache view"};
  // A writer may use more levels than this process's local settings. Readers never compact.
  options_.num_levels = kMaxLevels;
  options_.paranoid_checks = true;
  options_.enable_blob_files = true;
  options_.blob_cache = shared.blocks;
  options_.table_factory.reset(engine::NewBlockBasedTableFactory(BlockTable(shared)));
  std::vector<engine::ColumnFamilyDescriptor> columns{{engine::kDefaultColumnFamilyName, options_}};
  auto s = engine::DB::OpenForReadOnly(options_, Path(), columns, &handles_, &db_);
  return s.ok() ? Status{} : ViewError(s);
}

Status BucketStore::ReadOnly(std::string_view key, std::string* value) const {
  if (!db_) return {KYTESTORE_CLOSED};
  if (key.size() >= BucketKey::kWithDeadline) return {KYTESTORE_NOT_FOUND};
  engine::ReadOptions options;
  options.allow_unprepared_value = true;
  std::unique_ptr<engine::Iterator> cursor(db_->NewIterator(options, handles_[kData]));
  const auto target = BucketKey::SeekKey(key);
  cursor->Seek(target);
  if (!cursor->Valid()) {
    auto s = cursor->status();
    return s.ok() ? Status{KYTESTORE_NOT_FOUND} : ViewError(s);
  }
  uint64_t deadline;
  auto s = Match(cursor->key().ToStringView(), target, key.size(), deadline);
  if (!s.ok() || !value) return s;
  if (!cursor->PrepareValue()) return ViewError(cursor->status());
  // A cold separated value can take a network round trip. Sample the deadline again before delivery.
  auto next = cursor->value().ToString();
  if (deadline && clock_() >= deadline) return {KYTESTORE_NOT_FOUND};
  value->swap(next);
  return {};
}

Status BucketStore::VerifyInputs() const {
  // Only used after a native compaction error with no failed Blob read to pinpoint its source.
  // VerifyChecksum covers SSTs in both CFs. BlobDB record checksums require reading live values.
  engine::ReadOptions read;
  read.fill_cache = false;
  read.verify_checksums = true;
  auto s = db_->VerifyChecksum(read);
  if (!s.ok()) return EngineStatus(s);
  engine::ColumnFamilyMetaData data;
  db_->GetColumnFamilyMetaData(handles_[kData], &data);
  if (!data.blob_file_count) return {};
  read.allow_unprepared_value = false;
  std::unique_ptr<engine::Iterator> it(db_->NewIterator(read, handles_[kData]));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    // The iterator materializes the referenced value before reporting a valid position.
  }
  return EngineStatus(it->status());
}

Status BucketStore::Flush() {
  auto ready = db_->Resume();
  if (!ready.ok()) return EngineStatus(ready);
  engine::FlushOptions options;
  options.wait = true;
  return EngineStatus(db_->Flush(options, handles_));
}

Status BucketStore::CheckPut(std::string_view key, std::string_view value) const {
  // Allow adding a deadline later. Reserve space for the RocksDB sequence/type trailer and length varints.
  constexpr size_t kMaxBytes = UINT32_MAX - BucketKey::kMaxSuffix - 8 - 2 * 5;
  if (key.size() >= BucketKey::kWithDeadline || key.size() > kMaxBytes || value.size() > kMaxBytes - key.size() ||
      std::count(key.begin(), key.end(), '\0') > static_cast<int64_t>(kMaxBytes - key.size() - value.size()))
    return {KYTESTORE_REQUEST_TOO_LARGE, "RocksDB key or value exceeds its record format"};
  if (key.size() + value.size() > capacity_) return {KYTESTORE_NO_SPACE, "entry exceeds bucket capacity"};
  return {};
}

Status BucketStore::Put(std::string_view key, std::string_view value, uint64_t ttl_ms, Reclaimed* removed) {
  auto s = CheckPut(key, value);
  if (!s.ok()) return s;
  Policy old;
  s = Lookup(key, old);
  if (!s.ok()) return s;
  const auto now = clock_();
  if (latest_ == UINT64_MAX) return {KYTESTORE_NO_SPACE, "bucket access sequence exhausted"};
  const auto cost = static_cast<uint32_t>(key.size() + value.size());
  const Policy next{latest_ + 1, Deadline(now, ttl_ms), cost};
  auto budget = charged_;
  engine::WriteBatch batch;
  // The iterator used for eviction still sees the old binding. Exclude it from the victim set.
  if (old.rank) {
    s = Retire(batch, key, old, next, budget);
  } else {
    s = StagePolicy(batch, key, {}, next);
  }
  if (!s.ok()) return s;
  Reclaimed victims;
  if (budget > capacity_ - cost) {
    if (!removed) return {KYTESTORE_BUSY};
    s = Evict(batch, {key, capacity_ - cost, capacity_ - cost, UINT64_MAX}, now, budget, victims);
    if (!s.ok()) return s;
  }
  auto put = batch.Put(handles_[kData], BucketKey::Encode(key, next.deadline), value);
  if (!put.ok()) return EngineStatus(put);
  s = Commit(batch, true, budget + cost);
  if (s.ok()) {
    if (removed) *removed = victims;
    if (victims.Count()) deleted_ = true;
    latest_ = next.rank;
  }
  return s;
}

Status BucketStore::Seek(std::string_view key, uint64_t& deadline) {
  if (key.size() >= BucketKey::kWithDeadline) return {KYTESTORE_NOT_FOUND};
  if (!cursor_) {
    engine::ReadOptions options;
    options.allow_unprepared_value = true;
    cursor_.reset(db_->NewIterator(options, handles_[kData]));
    cursor_mru_ = false;
  }
  const auto target = BucketKey::SeekKey(key);
  // Consecutive MRU hits reuse the pinned row. Every data mutation drops the iterator.
  if (!cursor_mru_ || !cursor_->Valid() || !cursor_->key().ToStringView().starts_with(target)) {
    cursor_mru_ = false;
    cursor_->Seek(target);
  }
  if (!cursor_->Valid()) {
    auto s = cursor_->status();
    return s.ok() ? Status{KYTESTORE_NOT_FOUND} : EngineStatus(s);
  }
  return Match(cursor_->key().ToStringView(), target, key.size(), deadline);
}

Status BucketStore::Match(std::string_view row, std::string_view target, size_t key_size, uint64_t& deadline) const {
  if (!row.starts_with(target)) return {KYTESTORE_NOT_FOUND};
  uint32_t length;
  if (!BucketKey::Parse(row, length, deadline) || length != key_size ||
      row.size() != target.size() + (deadline ? 12 : 4))
    return {KYTESTORE_CORRUPTION, "invalid cache key footer"};
  if (deadline && clock_() >= deadline) return {KYTESTORE_NOT_FOUND};
  return {};
}

Status BucketStore::ReadValue(std::string_view key, Policy& entry, std::string_view& value) {
  uint64_t deadline;
  auto s = Seek(key, deadline);
  if (!s.ok()) return s;
  if (cursor_mru_) {
    entry = {latest_, deadline, static_cast<uint32_t>(key.size() + cursor_->value().size())};
  } else {
    s = Lookup(key, entry);
    if (!s.ok()) return s;
    if (!entry.rank || entry.deadline != deadline) return {KYTESTORE_CORRUPTION, "cache policy differs from data"};
    if (!cursor_->PrepareValue()) return EngineStatus(cursor_->status());
  }
  value = cursor_->value().ToStringView();
  if (entry.bytes != key.size() + value.size()) return {KYTESTORE_CORRUPTION, "incorrect cache entry size"};
  if (deadline && clock_() >= deadline) return {KYTESTORE_NOT_FOUND};
  return {};
}

Status BucketStore::Get(std::string_view key, std::string& value) {
  Policy entry;
  std::string_view data;
  auto s = ReadValue(key, entry, data);
  if (s.ok()) s = Promote(key, entry);
  if (s.ok()) {
    cursor_mru_ = true;
    value.assign(data);
  }
  return s;
}

Status BucketStore::Exist(std::string_view key, bool& found) {
  uint64_t deadline;
  auto s = Seek(key, deadline);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  found = s.ok();
  return {};
}

Status BucketStore::Delete(std::string_view key) {
  Policy old;
  auto s = Lookup(key, old);
  if (!s.ok() || !old.rank) return s;
  engine::WriteBatch batch;
  auto budget = charged_;
  s = Retire(batch, key, old, {}, budget);
  if (s.ok()) s = Commit(batch, true, budget);
  if (s.ok()) deleted_ = true;
  return s;
}

Status BucketStore::Touch(std::string_view key, uint64_t ttl_ms) {
  const auto now = clock_();
  Policy old;
  std::string_view value;
  auto s = ReadValue(key, old, value);
  if (!s.ok()) return s;
  const Policy next{latest_ + 1, Deadline(now, ttl_ms), old.bytes};
  if (next.deadline == old.deadline) return Promote(key, old);
  if (!next.rank) return {KYTESTORE_NO_SPACE, "bucket access sequence exhausted"};
  engine::WriteBatch batch;
  auto d = batch.Delete(handles_[kData], cursor_->key());
  if (d.ok()) d = batch.Put(handles_[kData], BucketKey::Encode(key, next.deadline), value);
  if (!d.ok()) return EngineStatus(d);
  s = StagePolicy(batch, key, old, next);
  if (s.ok()) s = Commit(batch, true);
  if (s.ok()) latest_ = next.rank;
  return s;
}
}  // namespace kytestore::kitecache
