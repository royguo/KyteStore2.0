#include <algorithm>
#include <array>

#include "bucket/files.h"
#include "bucket/store.h"

namespace kytestore::kitecache {
// A retired input can disappear after the reader sampled its head. Only a successful iterator
// seek can prove absence. Never translate a missing file into a negative cache result.
static Status ViewError(const engine::Status& status) {
  if (status.ok()) return {KYTESTORE_CORRUPTION, "missing cache value"};
  if (status.IsNotFound()) return {KYTESTORE_IO_ERROR, status.ToString(), KYTESTORE_NOT_FOUND};
  return EngineStatus(status);
}

Status BucketStore::OpenSecondary(const BucketResources& shared, const FileDirectory& directory) {
  // The caller has restored CURRENT, MANIFEST and the immutable file bindings in a private Env.
  // Explicitly open only the data CF. Recovery must never create a DB or touch a writer's policy.
  if (!env_ || db_) return {KYTESTORE_INVALID_ARGUMENT, "expected a prepared secondary"};
  // A writer may use more levels than this process's local settings. Readers never compact.
  options_.num_levels = kMaxLevels;
  options_.paranoid_checks = true;
  options_.enable_blob_files = true;
  options_.blob_cache = shared.blocks;
  options_.table_factory.reset(engine::NewBlockBasedTableFactory(BlockTable(shared)));
  std::vector<engine::ColumnFamilyDescriptor> columns{{engine::kDefaultColumnFamilyName, options_}};
  // The secondary's log directory also lives in the private memory Env. Only our worker tails the MANIFEST.
  options_.max_open_files = -1;
  options_.skip_stats_update_on_db_open = true;
  const std::string local = "/secondary";
  auto s = env_->CreateDir(local);
  if (s.ok()) s = engine::DB::OpenAsSecondary(options_, Path(), local, columns, &handles_, &db_);
  return s.ok() ? VerifySecondary(directory) : ViewError(s);
}

Status BucketStore::CatchUp(const FileDirectory& directory) {
  // Keep the same file object. The secondary holds an open sequential reader at the previous EOF.
  // A restarted writer can reuse both MANIFEST names and SST numbers. Never concatenate unrelated logs.
  const auto path = Path() + "/" + directory.current;
  uint64_t size = 0;
  auto s = env_->GetFileSize(path, &size);
  if (!s.ok()) return ViewError(s);
  if (size > directory.manifest.size()) return {KYTESTORE_CONFLICT, "published MANIFEST was truncated"};
  std::unique_ptr<engine::RandomAccessFile> existing;
  s = env_->NewRandomAccessFile(path, &existing, {});
  if (!s.ok()) return ViewError(s);
  const std::string_view published(directory.manifest);
  // Compare the committed prefix in memory without allocating a second full MANIFEST per refresh.
  std::array<char, 16384> buffer;
  for (size_t offset = 0; offset < size;) {
    engine::Slice old;
    const size_t n = std::min<size_t>(buffer.size(), size - offset);
    s = existing->Read(offset, n, &old, buffer.data());
    if (!s.ok()) return ViewError(s);
    if (old.ToStringView() != published.substr(offset, n))
      return {KYTESTORE_CONFLICT, "published MANIFEST replaced its committed prefix"};
    offset += n;
  }
  if (directory.manifest.size() > size) {
    std::unique_ptr<engine::WritableFile> file;
    s = env_->ReopenWritableFile(path, &file, {});
    if (s.ok()) s = file->Append(engine::Slice(published.substr(size)));
    if (s.ok()) s = file->Close();
    if (!s.ok()) return ViewError(s);
  }
  s = db_->TryCatchUpWithPrimary();
  return s.ok() ? VerifySecondary(directory) : ViewError(s);
}

Status BucketStore::VerifySecondary(const FileDirectory& directory) const {
  // RocksDB can successfully recover an earlier point if a referenced SST has vanished. Confirm the
  // entire Data CF before acknowledging the sampled head. All sizes below are in-memory metadata.
  engine::ColumnFamilyMetaData meta;
  db_->GetColumnFamilyMetaData(handles_[kData], &meta);
  size_t expected = 0;
  for (const auto& [name, ref] : directory.entries)
    if (!ref.policy) ++expected;
  const auto present = [&](const std::string& name, uint64_t bytes) {
    auto it = directory.entries.find(name);
    return it != directory.entries.end() && !it->second.policy && it->second.bytes == bytes;
  };
  if (meta.file_count + meta.blob_file_count != expected)
    return {KYTESTORE_IO_ERROR, "secondary did not install the published file set"};
  for (const auto& level : meta.levels)
    for (const auto& table : level.files)
      if (!present(table.relative_filename, table.size))
        return {KYTESTORE_IO_ERROR, "secondary SST differs from the published directory"};
  for (const auto& blob : meta.blob_files) {
    const auto& name = blob.blob_file_name;
    if (!present(name.substr(name.rfind('/') + 1), blob.blob_file_size))
      return {KYTESTORE_IO_ERROR, "secondary value file differs from the published directory"};
  }
  return {};
}

Status BucketStore::ReadOnly(std::string_view key, std::string* value) const {
  if (!db_) return {KYTESTORE_CLOSED};
  if (key.size() >= BucketKey::kWithDeadline) return {KYTESTORE_NOT_FOUND};
  engine::ReadOptions options;
  options.allow_unprepared_value = true;
  // SeekKey ends in two zero bytes. Its successor bounds every TTL suffix for this exact binary key.
  // Prepare before Seek so the secondary can exclude disjoint L0 files using MANIFEST key ranges.
  const auto target = BucketKey::SeekKey(key);
  auto limit = target;
  ++limit.back();
  engine::Slice upper(limit);
  options.iterate_upper_bound = &upper;
  engine::MultiScanArgs ranges(engine::BytewiseComparator());
  ranges.insert(target, upper);
  std::unique_ptr<engine::Iterator> cursor(db_->NewIterator(options, handles_[kData]));
  cursor->Prepare(ranges);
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
}  // namespace kytestore::kitecache
