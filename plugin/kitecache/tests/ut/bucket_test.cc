#include <rocksdb/advanced_cache.h>
#include <rocksdb/concurrent_task_limiter.h>
#include <rocksdb/listener.h>
#include <rocksdb/statistics.h>
#include <rocksdb/table.h>
#include <rocksdb/write_buffer_manager.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <random>
#include <thread>

#include "bucket/files.h"
#include "shard/ownership.h"
#include "shard/plan.h"
#include "suites.h"

namespace kytestore::kitecache {
struct BucketStoreTest {
  static engine::DB& Native(BucketStore& store) { return *store.db_; }
  // Reopen a copy containing only the native files that the remote directory carries.
  static FileDirectory CopyFiles(BucketStore& from, BucketStore& to, bool data_only, std::string_view corrupt_value,
                                 bool append = false) {
    FileDirectory directory;
    assert(from.Flush().ok() && to.Prepare().ok());
    bool injected = false;
    auto& native = Native(from);
    assert(native.DisableFileDeletions().ok());
    engine::LiveFilesStorageInfoOptions options;
    options.wal_size_for_flush = UINT64_MAX;
    std::vector<engine::LiveFileStorageInfo> live;
    assert(native.GetLiveFilesStorageInfo(options, &live).ok());
    for (const auto& file : live) {
      if (data_only && file.directory == kPolicyPath) continue;
      const auto dest = file.directory + "/" + file.relative_filename;
      if (file.file_type == engine::kCurrentFile) {
        if (!append) assert(engine::WriteStringToFile(to.env_.get(), file.replacement_contents, dest).ok());
      } else if (file.file_type == engine::kTableFile || file.file_type == engine::kBlobFile ||
                 file.file_type == engine::kDescriptorFile) {
        std::string contents;
        assert(
            engine::ReadFileToString(from.env_.get(), file.directory + "/" + file.relative_filename, &contents).ok());
        assert(contents.size() >= file.size);
        contents.resize(file.size);
        if (file.file_type == engine::kDescriptorFile) {
          directory.current = file.relative_filename;
          directory.manifest = contents;
        } else {
          directory.entries[file.relative_filename].bytes = file.size;
        }
        // Damage only payload bytes. File lengths, footer and directory must stay valid.
        if (!corrupt_value.empty()) {
          auto at = contents.find(corrupt_value);
          if (at != std::string::npos) {
            assert(!injected);
            contents[at] ^= 1;
            injected = true;
          }
        }
        // The sequential MANIFEST reader is already open. Only BucketStore::CatchUp can advance its EOF.
        if (!append || !to.env_->FileExists(dest).ok())
          assert(engine::WriteStringToFile(to.env_.get(), contents, dest).ok());
      }
    }
    assert(native.EnableFileDeletions().ok());
    assert(injected == !corrupt_value.empty());
    return directory;
  }
  static Status Reopen(BucketStore& from, BucketStore& to, const KiteCacheOptions& local = {},
                       bool verify_inputs = false, std::string_view corrupt_value = {}) {
    CopyFiles(from, to, /*data_only=*/false, corrupt_value);
    return to.Open({}, true, local, nullptr, verify_inputs);
  }
  static Status OpenView(BucketStore& from, BucketStore& to, const BucketResources& shared,
                         std::string_view corrupt_value = {}) {
    const auto directory = CopyFiles(from, to, /*data_only=*/true, corrupt_value);
    auto s = to.OpenSecondary(shared, directory);
    if (s.ok()) assert(to.handles_.size() == 1);
    return s;
  }
  static Status OpenRetiredView(BucketStore& from, BucketStore& to, const BucketResources& shared) {
    const auto directory = CopyFiles(from, to, /*data_only=*/true, {});
    std::vector<std::string> names;
    assert(to.env_->GetChildren(to.Path(), &names).ok());
    auto table = std::find_if(names.begin(), names.end(), [](const auto& name) { return name.ends_with(".sst"); });
    assert(table != names.end() && to.env_->DeleteFile(to.Path() + "/" + *table).ok());
    return to.OpenSecondary(shared, directory);
  }
  static void RemoveInput(BucketStore& store, const std::string& name) {
    assert(store.env_->DeleteFile(store.Path() + "/" + name).ok());
  }
  static Status CatchUp(BucketStore& to, const FileDirectory& next) { return to.CatchUp(next); }
  static Status ReadView(const BucketStore& view, std::string_view key, std::string* value = nullptr) {
    return view.ReadOnly(key, value);
  }
  static engine::ColumnFamilyHandle* PolicyCF(BucketStore& store) { return store.handles_[BucketStore::kPolicy]; }
  static void CheckFamilies(BucketStore& store, bool flushed) {
    assert(store.handles_.size() == 2 && store.db_->GetDBOptions().atomic_flush);
    for (auto* h : store.handles_) {
      uint64_t entries;
      assert(store.db_->GetIntProperty(h, engine::DB::Properties::kNumEntriesActiveMemTable, &entries));
      assert(flushed ? !entries : entries > 0);
      if (flushed) {
        engine::ColumnFamilyMetaData meta;
        store.db_->GetColumnFamilyMetaData(h, &meta);
        assert(meta.file_count > 0);
      }
    }
  }
  static void BreakPolicy(BucketStore& store) { assert(store.db_->Delete(store.writes_, PolicyCF(store), "K/c").ok()); }
  // Verify both directions directly in the native CF, independently of the KiteCache API.
  static std::vector<std::string> Order(BucketStore& store) {
    auto* cf = PolicyCF(store);
    std::unique_ptr<engine::Iterator> it(store.db_->NewIterator({}, cf));
    std::vector<std::string> result;
    size_t keys = 0, expiring = 0, deadlines = 0;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const auto row = it->key().ToStringView();
      if (row == "B/bytes") {
        assert(it->value().size() == 8);
      } else if (row.starts_with("K/")) {
        ++keys;
        const auto v = it->value().ToStringView();
        assert(v.size() == 12 || v.size() == 20);
        if (v.size() == 20) {
          std::string empty;
          assert(store.db_->Get({}, cf, std::string("E/").append(v.substr(12)).append(row.substr(2)), &empty).ok());
          assert(empty.empty());
          ++expiring;
        }
      } else if (row.starts_with("E/")) {
        ++deadlines;
      } else {
        assert(row.starts_with("L/") && row.size() == 10);
        result.push_back(it->value().ToString());
        std::string rank;
        assert(store.db_->Get({}, cf, "K/" + result.back(), &rank).ok());
        assert(rank.substr(0, 8) == row.substr(2));
      }
    }
    assert(it->status().ok() && keys == result.size() && deadlines == expiring);
    return result;
  }
};
}  // namespace kytestore::kitecache

using kytestore::kitecache::BucketKey;
using kytestore::kitecache::BucketStore;
using kytestore::kitecache::BucketStoreTest;
namespace engine = kytestore::kitecache::engine;

static std::atomic<uint64_t> now_ms;
static uint64_t NowMs() { return now_ms.load(); }

static void TestFileDirectory() {
  using kytestore::kitecache::FileDirectory;
  FileDirectory dir, decoded;
  dir.entries = {{"000009.sst", {1, 400, false, {7, 8}}},
                 {"000011.sst", {2, 500, true, {7, 9}}},
                 {"000012.blob", {3, 8192, false, {7, 10}}}};
  dir.current = "MANIFEST-000004";
  dir.manifest = std::string("m\0n", 3);
  std::string bytes;
  assert(dir.Encode("id/0", bytes).ok());
  assert(decoded.Decode("id/0", bytes).ok() && decoded.entries == dir.entries && decoded.current == dir.current &&
         decoded.manifest == dir.manifest);
  assert(decoded.Decode("id/1", bytes).code == KYTESTORE_CORRUPTION);
  for (size_t i = 0; i <= bytes.size() - dir.manifest.size(); ++i)
    assert(decoded.Decode("id/0", std::string_view(bytes).substr(0, i)).code == KYTESTORE_CORRUPTION);
  for (const auto& part : {"000009.sst", "000012.blob", "MANIFEST-000004"}) {
    auto corrupt = bytes;
    corrupt[bytes.find(part)] = '/';
    assert(decoded.Decode("id/0", corrupt).code == KYTESTORE_CORRUPTION);
  }
  auto duplicate = bytes;
  duplicate.replace(bytes.find("000011.sst"), 10, "000009.sst");
  assert(decoded.Decode("id/0", duplicate).code == KYTESTORE_CORRUPTION);
  duplicate = bytes;
  duplicate[bytes.find("000011.sst") + 10 + 7] = 1;
  assert(decoded.Decode("id/0", duplicate).code == KYTESTORE_CORRUPTION);
  for (const auto* file : {"../table.sst", "../1.blob", ".blob", "1.blob.sst", "123.db", "00.blob/"}) {
    dir.entries.emplace(file, FileDirectory::Entry{4, 500, false, {7, 11}});
    assert(dir.Encode("id/0", bytes).code == KYTESTORE_CORRUPTION);
    dir.entries.erase(file);
  }
  dir.entries.clear();
  assert(dir.Encode("id/0", bytes).ok() && decoded.Decode("id/0", bytes).ok() && decoded.entries.empty());
}

static bool Exists(BucketStore& db, std::string_view key) {
  bool found;
  assert(db.Exist(key, found).ok());
  return found;
}

static void TestEvictionAndRecovery() {
  now_ms = 5;
  BucketStore db(8, NowMs);
  assert(db.Open().ok());
  std::string out = "untouched";
  assert(db.Put("a", "11", 0).ok() && db.Put("b", "22", 0).ok());
  assert(db.Get("a", out).ok() && out == "11");
  assert(db.Put("c", "33", 0).ok());
  assert(Exists(db, "a") && !Exists(db, "b") && Exists(db, "c"));  // c evicts the coldest key.
  assert(db.Put("a", "large-value", 0).code == KYTESTORE_NO_SPACE && db.Get("a", out).ok() && out == "11");
  assert(db.Touch("a", 5).ok());
  now_ms = 9;
  assert(db.Get("a", out).ok());
  now_ms = 10;
  assert(!Exists(db, "a") && db.Touch("a", 0).code == KYTESTORE_NOT_FOUND);
  assert(db.Put("d", "44", 0).ok() && Exists(db, "c"));  // Expired MRU reclaimed before a live LRU.
  assert(db.Touch("c", 91).ok());
  now_ms = 100;
  assert(db.Touch("c", 0).ok());
  now_ms = 102;
  assert(Exists(db, "c"));
  assert(db.Delete("c").ok() && db.Delete("c").ok());
  assert(db.Put("", "", 0).ok() && db.Get("", out).ok() && out.empty());
  assert(db.Put(std::string_view("b\0", 2), std::string_view("\0x", 2), 0).ok());
  assert(db.Put("t", "", 999).ok());
  BucketStore recovered(8, NowMs);
  assert(BucketStoreTest::Reopen(db, recovered).ok());
  assert(recovered.Get(std::string_view("b\0", 2), out).ok() && out == std::string("\0x", 2));
  assert(Exists(recovered, "t") && !Exists(recovered, "c"));
  now_ms = 1101;
  assert(!Exists(recovered, "t") && recovered.Put("x", "1", 0).ok() && recovered.Flush().ok());

  BucketStore too_small(1, NowMs);
  assert(BucketStoreTest::Reopen(db, too_small).code == KYTESTORE_CORRUPTION);
  BucketStore empty(1), empty_copy(1);
  assert(empty.Open().ok() && BucketStoreTest::Reopen(empty, empty_copy).ok() && !Exists(empty_copy, ""));
}

static void Compact(engine::DB& db) {
  assert(db.Flush({}).ok());
  engine::CompactRangeOptions options;
  options.bottommost_level_compaction = engine::BottommostLevelCompaction::kForce;
  assert(db.CompactRange(options, nullptr, nullptr).ok());
}

static void TestTtlCompaction() {
  now_ms = 100;
  BucketStore db(4 << 20, NowMs);
  assert(db.Open().ok());
  auto& native = BucketStoreTest::Native(db);
  std::string out;
  const std::string binary("D\0T\xff", 4), payload(1 << 20, 'x');
  assert(db.Put("", "", 20).ok());
  assert(db.Put(binary, payload, 20).ok());
  assert(db.Put("shorten", "old", 5000).ok());
  assert(db.Put("replace", "persistent", 0).ok());
  assert(db.Put("extend", "live", 20).ok());
  assert(db.Put("clear", "live", 20).ok());
  assert(db.Put("same", "old", 20).ok());
  assert(db.Put("del", "old", 5000).ok());
  assert(db.Put("max", "live", UINT64_MAX).ok());
  Compact(native);  // Older versions in a different SST.
  assert(db.Put("replace", "new", 20).ok());
  assert(db.Put("shorten", "new", 20).ok());
  assert(db.Put("same", "new", 20).ok());
  assert(db.Delete("del").ok());
  assert(db.Touch("clear", 0).ok());
  assert(db.Touch("extend", 80).ok());
  assert(native.Flush({}).ok());
  now_ms = 119;
  assert(db.Get("shorten", out).ok() && out == "new");
  assert(db.Get("same", out).ok() && out == "new");
  assert(db.Get(binary, out).ok() && out == payload);
  now_ms = 120;
  assert(native.Get({}, BucketKey::Encode(binary, 120), &out).ok() && out == payload);
  assert(!Exists(db, binary) && db.Get(binary, out).code == KYTESTORE_NOT_FOUND);
  assert(db.Touch(binary, 30).code == KYTESTORE_NOT_FOUND);
  Compact(native);
  for (const auto& key : {binary, std::string(), std::string("same"), std::string("replace"), std::string("shorten")}) {
    assert(native.Get({}, BucketKey::Encode(key, 120), &out).IsNotFound());
    assert(!Exists(db, key) && db.Get(key, out).code == KYTESTORE_NOT_FOUND);
  }
  assert(native.Get({}, BucketKey::Encode("replace", 0), &out).IsNotFound());
  assert(native.Get({}, BucketKey::Encode("shorten", 5100), &out).IsNotFound());
  assert(native.Get({}, BucketKey::Encode("del", 5100), &out).IsNotFound());
  assert(db.Get("clear", out).ok() && out == "live");
  assert(db.Get("extend", out).ok() && out == "live");
  assert(db.Get("max", out).ok() && out == "live");
  assert(db.Put(binary, "new", 0).ok() && db.Put("extend", "permanent", 0).ok());
  now_ms = UINT64_MAX;
  Compact(native);
  assert(!Exists(db, "max") && db.Get(binary, out).ok() && out == "new");
  BucketStore restored(4 << 20, NowMs);
  assert(BucketStoreTest::Reopen(db, restored).ok());
  assert(restored.Get("clear", out).ok() && out == "live");
  assert(restored.Get("extend", out).ok() && out == "permanent");
  assert(restored.Get(binary, out).ok() && out == "new");
  assert(!Exists(restored, "del") && !Exists(restored, "shorten") && !Exists(restored, "replace"));
}

static uint64_t AdvancingClock() { return now_ms.fetch_add(1); }

static void TestExpiryDuringRead() {
  now_ms = 10;
  BucketStore db(128, AdvancingClock);
  assert(db.Open().ok());
  std::string result = "untouched";
  // The lookup starts one millisecond before the deadline and finishes exactly at it.
  assert(db.Put("k", "secret", 2).ok());
  assert(db.Get("k", result).code == KYTESTORE_NOT_FOUND && result == "untouched");
  assert(db.Put("k", "other", 2).ok());
  assert(db.Touch("k", 0).code == KYTESTORE_NOT_FOUND && !Exists(db, "k"));
}

static void TestReadOnlyViews() {
  using kytestore::kitecache::BucketResources;
  using kytestore::kitecache::KiteCacheOptions;
  KiteCacheOptions options;
  options.compression = kytestore::kitecache::Compression::kNone;
  options.blob_threshold_bytes = 1024;
  BucketResources shared(4u << 20);
  BucketStore writer(1u << 20, NowMs), view(0, NowMs), crossing(0, AdvancingClock);
  const std::string binary("a\0", 2), large(8192, 'z');
  now_ms = 100;
  assert(writer.Open({}, false, options).ok());
  assert(writer.Put("", "", 0).ok() && writer.Put("a", "inline", 0).ok() && writer.Put(binary, large, 10).ok());
  std::string out = "untouched";
  assert(BucketStoreTest::ReadView(view, binary, &out).code == KYTESTORE_CLOSED && out == "untouched");
  assert(BucketStoreTest::OpenView(writer, view, shared).ok());
  auto& native = BucketStoreTest::Native(view);
  const auto sequence = native.GetLatestSequenceNumber();
  const auto data = native.GetOptions();
  assert(data.num_levels == kytestore::kitecache::kMaxLevels && data.blob_cache == shared.blocks);
  engine::ColumnFamilyMetaData meta;
  native.GetColumnFamilyMetaData(&meta);
  assert(meta.blob_file_count == 1);
  assert(native.Put({}, "a", "rejected").IsNotSupported());

  // No policy files are present. All readers share one immutable DB, but never a mutable cursor.
  std::barrier start(4);
  std::vector<std::thread> readers;
  for (int i = 0; i < 4; ++i) {
    readers.emplace_back([&] {
      std::string result;
      start.arrive_and_wait();
      for (int j = 0; j < 32; ++j) {
        assert(BucketStoreTest::ReadView(view, binary).ok());
        assert(BucketStoreTest::ReadView(view, binary, &result).ok() && result == large);
        assert(BucketStoreTest::ReadView(view, "a", &result).ok() && result == "inline");
        assert(BucketStoreTest::ReadView(view, "absent", &result).code == KYTESTORE_NOT_FOUND && result == "inline");
        assert(BucketStoreTest::ReadView(view, "", &result).ok() && result.empty());
      }
    });
  }
  for (auto& reader : readers) reader.join();
  assert(!view.Changed() && native.GetLatestSequenceNumber() == sequence);

  // The index still proves existence without fetching a separated value. A bad value must
  // surface as an input error, never a KV miss. Use a cold cache to force a checksum check.
  BucketResources cold(4u << 20);
  BucketStore damaged(0, NowMs);
  assert(BucketStoreTest::OpenView(writer, damaged, cold, large).ok());
  assert(BucketStoreTest::ReadView(damaged, binary).ok());
  assert(BucketStoreTest::ReadView(damaged, binary, &out).code == KYTESTORE_CORRUPTION && out == "untouched");

  // A retired SST may be discovered at open or at the first seek, depending on native file preloading.
  BucketStore retired(0, NowMs);
  auto missing = BucketStoreTest::OpenRetiredView(writer, retired, cold);
  if (missing.ok()) missing = BucketStoreTest::ReadView(retired, "a", &out);
  assert(!missing.ok() && missing.code != KYTESTORE_NOT_FOUND && out == "untouched");

  assert(BucketStoreTest::OpenView(writer, crossing, shared).ok());
  now_ms = 109;
  assert(BucketStoreTest::ReadView(view, binary).ok());
  assert(BucketStoreTest::ReadView(crossing, binary, &out).code == KYTESTORE_NOT_FOUND && out == "untouched");
  now_ms = 110;
  assert(BucketStoreTest::ReadView(view, binary).code == KYTESTORE_NOT_FOUND);
  assert(BucketStoreTest::ReadView(view, binary, &out).code == KYTESTORE_NOT_FOUND && out == "untouched");
  assert(BucketStoreTest::ReadView(view, "a", &out).ok() && out == "inline");

  // A new publication installs an independent view. Calls holding the old one can still finish.
  BucketStore replaced(0, NowMs);
  assert(writer.Put("a", "new", 0).ok() && BucketStoreTest::OpenView(writer, replaced, shared).ok());
  assert(BucketStoreTest::ReadView(replaced, "a", &out).ok() && out == "new");
  assert(BucketStoreTest::ReadView(view, "a", &out).ok() && out == "inline");
}

static void TestSecondaryCatchUp() {
  using kytestore::kitecache::BucketResources;
  using kytestore::kitecache::KiteCacheOptions;
  BucketResources shared(8u << 20);
  KiteCacheOptions options;
  options.l0_file_trigger = 32;
  options.blob_threshold_bytes = 1024;
  BucketStore writer(1u << 20, NowMs), reader(0, NowMs);
  now_ms = 100;
  const std::string binary("a\0", 2), separated(8192, 'z');
  assert(writer.Open({}, false, options).ok());
  assert(writer.Put("a", "old", 100).ok() && writer.Put(binary, separated, 0).ok());
  // The largest key also appears in the MANIFEST. Exercise a prefix spanning several reads.
  const std::string long_key(24u << 10, 'z');
  assert(writer.Put(long_key, "edge", 0).ok());
  assert(BucketStoreTest::OpenView(writer, reader, shared).ok());
  auto& native = BucketStoreTest::Native(reader);
  const auto before = native.GetLatestSequenceNumber();
  assert(writer.Delete(binary).ok() && writer.Put("a", "new", 0).ok());
  assert(writer.Put("another", separated, 50).ok());
  auto next = BucketStoreTest::CopyFiles(writer, reader, true, {}, true);
  std::string out;
  assert(BucketStoreTest::ReadView(reader, "a", &out).ok() && out == "old");
  assert(BucketStoreTest::CatchUp(reader, next).ok() && native.GetLatestSequenceNumber() > before);
  assert(BucketStoreTest::ReadView(reader, long_key, &out).ok() && out == "edge");
  assert(BucketStoreTest::ReadView(reader, "a", &out).ok() && out == "new");
  assert(BucketStoreTest::ReadView(reader, binary, &out).code == KYTESTORE_NOT_FOUND && out == "new");
  assert(BucketStoreTest::ReadView(reader, "another", &out).ok() && out == separated);
  assert(BucketStoreTest::CatchUp(reader, next).ok());
  now_ms = 150;
  assert(BucketStoreTest::ReadView(reader, "another").code == KYTESTORE_NOT_FOUND);

  // A reused filename with a truncated or rewritten prefix must take the independent reopen path.
  auto wrong = next;
  wrong.manifest.pop_back();
  assert(BucketStoreTest::CatchUp(reader, wrong).code == KYTESTORE_CONFLICT);
  wrong = next;
  wrong.manifest.front() ^= 1;
  assert(BucketStoreTest::CatchUp(reader, wrong).code == KYTESTORE_CONFLICT);

  // A successful engine status alone must never confirm a partial or different publication.
  wrong = next;
  ++wrong.entries.begin()->second.bytes;
  assert(BucketStoreTest::CatchUp(reader, wrong).code == KYTESTORE_IO_ERROR);
  wrong = next;
  wrong.entries.erase(wrong.entries.begin());
  assert(BucketStoreTest::CatchUp(reader, wrong).code == KYTESTORE_IO_ERROR);
  wrong = next;
  wrong.entries["001999.sst"].bytes = 1234;
  assert(BucketStoreTest::CatchUp(reader, wrong).code == KYTESTORE_IO_ERROR);

  // Lose a real incoming SST while the previous version is still readable. A partial recovery
  // must fail the refresh even if RocksDB can serve the older value from a different SST.
  assert(writer.Put("a", "latest", 0).ok());
  auto advanced = BucketStoreTest::CopyFiles(writer, reader, true, {}, true);
  const auto incoming = std::find_if(advanced.entries.begin(), advanced.entries.end(), [&](const auto& entry) {
    return entry.first.ends_with(".sst") && !next.entries.contains(entry.first);
  });
  assert(incoming != advanced.entries.end());
  BucketStoreTest::RemoveInput(reader, incoming->first);
  const auto lost = BucketStoreTest::CatchUp(reader, advanced);
  assert(lost.code == KYTESTORE_IO_ERROR || lost.code == KYTESTORE_CORRUPTION);
}

static void TestSeparatedValues() {
  // Exercise the public BlobDB callback independently of the bucket configuration.
  auto env = std::unique_ptr<engine::Env>(engine::NewMemEnv(engine::Env::Default()));
  engine::Options options;
  options.env = env.get();
  options.create_if_missing = true;
  options.enable_blob_files = true;
  options.min_blob_size = 1;
  options.disable_auto_compactions = true;
  options.statistics = engine::CreateDBStatistics();
  options.compaction_filter_factory = kytestore::kitecache::MakeTtlFilterFactory(NowMs);
  std::unique_ptr<engine::DB> db;
  assert(engine::DB::Open(options, "/separated", &db).ok());
  now_ms = 99;
  const std::string value(4096, 'v');
  for (const auto* key : {"a", "b"}) {
    assert(db->Put({}, BucketKey::Encode(key, 100), value).ok());
    assert(db->Put({}, BucketKey::Encode(key, 101), value).ok());
    assert(db->Flush({}).ok());
  }
  uint64_t files = 0;
  assert(db->GetIntProperty(engine::DB::Properties::kNumBlobFiles, &files) && files > 0);
  now_ms = 100;
  assert(options.statistics->Reset().ok());
  Compact(*db);
  assert(options.statistics->getTickerCount(engine::COMPACTION_KEY_DROP_USER) == 2);
  assert(options.statistics->getTickerCount(engine::BLOB_DB_BLOB_FILE_BYTES_READ) == 0);
  std::string out;
  for (const auto* key : {"a", "b"}) {
    assert(db->Get({}, BucketKey::Encode(key, 100), &out).IsNotFound());
    assert(db->Get({}, BucketKey::Encode(key, 101), &out).ok() && out == value);
  }
  assert(options.statistics->getTickerCount(engine::BLOB_DB_BLOB_FILE_BYTES_READ) > 0);
}

static void TestCompactionInputChecks() {
  const std::string value(8192, 'z');
  for (auto threshold : {0u, 4096u}) {
    kytestore::kitecache::KiteCacheOptions options;
    options.compression = kytestore::kitecache::Compression::kNone;
    options.blob_threshold_bytes = threshold;
    BucketStore source(1 << 20), healthy(1 << 20), damaged(1 << 20);
    assert(source.Open({}, false, options).ok());
    assert(source.Put("key", value, 0).ok());
    assert(BucketStoreTest::Reopen(source, healthy, options, true).ok());
    std::string result;
    assert(healthy.Get("key", result).ok() && result == value);
    // The same bad value can live inside a data SST or in a separate BlobDB record.
    assert(BucketStoreTest::Reopen(source, damaged, options, true, value).code == KYTESTORE_CORRUPTION);
  }
}

static void TestBucketEngineOptions() {
  kytestore::kitecache::KiteCacheOptions local;
  local.memtable_bytes = 128u << 10;
  local.max_memory_bytes = 8u << 20;
  local.blob_threshold_bytes = 4096;
  local.compaction_threads = 3;
  local.sst_bytes = 2u << 20;
  local.num_levels = 5;
  BucketStore db(32u << 20, NowMs);
  assert(db.Open({}, false, local).ok());
  auto& native = BucketStoreTest::Native(db);
  const auto data = native.GetOptions();
  const auto policy = native.GetOptions(BucketStoreTest::PolicyCF(db));
  for (const auto* cf : {&data, &policy}) {
    assert(cf->num_levels == 5 && cf->target_file_size_base == local.sst_bytes);
    assert(cf->compression == engine::kSnappyCompression);
    assert(!cf->disable_auto_compactions && !cf->periodic_compaction_seconds && !cf->ttl);
    assert(cf->compaction_style == engine::kCompactionStyleLevel && cf->compaction_pri == engine::kMinOverlappingRatio);
    assert(cf->level0_file_num_compaction_trigger == local.l0_file_trigger);
    assert(cf->compaction_thread_limiter && cf->compaction_thread_limiter == data.compaction_thread_limiter);
  }
  assert(native.GetEnv()->GetBackgroundThreads(engine::Env::LOW) >= 3);
  assert(data.blob_compression_type == engine::kSnappyCompression && data.blob_file_size == local.sst_bytes);
  assert(data.enable_blob_files && data.enable_blob_garbage_collection &&
         data.min_blob_size == local.blob_threshold_bytes);
  assert(!policy.enable_blob_files && data.write_buffer_size == local.memtable_bytes &&
         policy.write_buffer_size == local.memtable_bytes);
  assert(data.write_buffer_manager && data.write_buffer_manager == policy.write_buffer_manager);
  assert(data.write_buffer_manager->buffer_size() == local.max_memory_bytes / 2 &&
         data.write_buffer_manager->cost_to_cache());
  const auto* data_table = data.table_factory->GetOptions<engine::BlockBasedTableOptions>();
  const auto* policy_table = policy.table_factory->GetOptions<engine::BlockBasedTableOptions>();
  assert(data_table && policy_table && policy_table->filter_policy);
  assert(data_table->block_cache == data.blob_cache && policy_table->block_cache == data.blob_cache &&
         data.blob_cache->GetCapacity() == local.max_memory_bytes);
  const std::string small(4095, 's'), edge(4096, 'e'), large(4097, 'l');
  assert(db.Put("s", small, 0).ok() && db.Put("e", edge, 0).ok() && db.Put("l", large, 0).ok());
  assert(db.Flush().ok());
  engine::ColumnFamilyMetaData meta;
  native.GetColumnFamilyMetaData(&meta);
  assert(meta.blob_files.size() == 1 && meta.blob_files[0].total_blob_count == 2);
  native.GetColumnFamilyMetaData(BucketStoreTest::PolicyCF(db), &meta);
  assert(meta.blob_file_count == 0);
  local.blob_threshold_bytes = 0;
  local.compression = kytestore::kitecache::Compression::kNone;
  BucketStore inline_only(32u << 20, NowMs);
  assert(BucketStoreTest::Reopen(db, inline_only, local).ok());
  assert(!BucketStoreTest::Native(inline_only).GetOptions().enable_blob_files);
  assert(BucketStoreTest::Native(inline_only).GetOptions().compression == engine::kNoCompression);
  std::string out;
  for (auto* value : {&small, &edge, &large}) {
    assert(inline_only.Get(value->substr(0, 1), out).ok() && out == *value);
  }
  assert(inline_only.Put("new", large, 0).ok() && inline_only.Flush().ok());
  BucketStoreTest::Native(inline_only).GetColumnFamilyMetaData(&meta);
  assert(meta.blob_files.size() == 1 && meta.blob_files[0].total_blob_count == 2);
}

static void TestUserBytes() {
  now_ms = 15;
  BucketStore db(8, NowMs);
  assert(db.Open().ok());
  auto& native = BucketStoreTest::Native(db);
  const auto defaults = native.GetOptions();
  assert(defaults.num_levels == 4 && defaults.write_buffer_size == (128u << 20));
  assert(defaults.target_file_size_base == (128u << 20) && defaults.compression == engine::kSnappyCompression);
  uint64_t used = 123;
  assert(db.UserWrittenBytes(used).ok() && !used);
  const std::string key("a\0", 2);
  assert(db.Put(key, "123456", 0).ok() && db.UserWrittenBytes(used).ok() && used == 8);
  assert(db.Put(key, "1234567", 0).code == KYTESTORE_NO_SPACE && db.UserWrittenBytes(used).ok() && used == 8);
  assert(db.Put("new", "1", 0, nullptr).code == KYTESTORE_BUSY);
  assert(db.Put(key, "z", 5, nullptr).ok() && db.Put("", "", 0).ok());
  assert(db.UserWrittenBytes(used).ok() && used == 3);
  std::string value;
  assert(db.Get(key, value).ok() && db.Touch(key, 10).ok());
  assert(db.Delete("absent").ok() && db.UserWrittenBytes(used).ok() && used == 3);
  now_ms = 25;
  assert(db.UserWrittenBytes(used).ok() && !used);
  // A partial sweep is optional. An expired entry cannot block a full-capacity replacement.
  assert(db.Put("b", "1234567", 0).ok());
  BucketStore restored(8, NowMs);
  assert(BucketStoreTest::Reopen(db, restored).ok() && restored.UserWrittenBytes(used).ok() && used == 8);
  assert(restored.Delete("b").ok() && restored.UserWrittenBytes(used).ok() && !used);

  BucketStore damaged(8, NowMs);
  assert(native.Put({}, BucketStoreTest::PolicyCF(db), "B/bytes", "bad").ok());
  assert(BucketStoreTest::Reopen(db, damaged).code == KYTESTORE_CORRUPTION);
}

static void TestWriteBufferPressure() {
  kytestore::kitecache::KiteCacheOptions local;
  local.memtable_bytes = 2u << 20;
  local.max_memory_bytes = 4u << 20;
  BucketStore db(16u << 20);
  assert(db.Open({}, false, local).ok());
  std::string large((3u << 20) + 7, 'z'), out;
  for (unsigned i = 0; i < 3; ++i) {
    assert(db.Put("s", "value", 0).ok() && db.Put("big", large, 0).ok());
    // A single oversized MemTable must not stall a policy-only write that pins that table.
    if (i % 2) assert(db.Touch("s", 0).ok());
    assert(db.Get("s", out).ok() && out == "value");
    assert(db.Get("big", out).ok() && out == large);
  }
  assert(db.Flush().ok() && db.Get("big", out).ok() && out == large);
}

static void TestBlobBudgetAndExpiry() {
  now_ms = 10;
  const std::string value(32768, 'x');
  const size_t capacity = 2 * (value.size() + 1);
  BucketStore db(capacity, NowMs), restored(capacity, NowMs), again(capacity, NowMs);
  assert(db.Open().ok() && db.Put("a", value, 0).ok() && db.Put("b", value, 0).ok());
  assert(BucketStoreTest::Reopen(db, restored).ok());
  // The tiny SST alone fits easily. Accounting for live .blob files must force eviction on the first new Put.
  std::string out;
  assert(restored.Get("a", out).ok() && out == value);
  assert(restored.Put("c", value, 10).ok());
  assert(!Exists(restored, "b") && Exists(restored, "a") && Exists(restored, "c"));
  assert(restored.Touch("a", 100).ok() && restored.Flush().ok());
  now_ms = 21;
  Compact(BucketStoreTest::Native(restored));
  assert(BucketStoreTest::Reopen(restored, again).ok());
  assert(again.Get("a", out).ok() && out == value && !Exists(again, "c"));
  assert(again.Put("d", value, 0).ok() && Exists(again, "a"));
  assert(again.Delete("a").ok() && !Exists(again, "a") && Exists(again, "d"));
}

static void TestBinarySeek() {
  now_ms = 10;
  BucketStore db(4096, NowMs);
  assert(db.Open().ok());
  const std::vector<std::string> keys{"",
                                      std::string("\0", 1),
                                      std::string("\0\xff", 2),
                                      "a",
                                      std::string("a\0", 2),
                                      std::string("a\0\0", 3),
                                      "aa",
                                      "ab",
                                      "\xff"};
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto& key = keys[i];
    assert(db.Put(key, std::to_string(i), i % 2 ? 90 : 0).ok());
  }
  auto& native = BucketStoreTest::Native(db);
  std::unique_ptr<engine::Iterator> scan(native.NewIterator({}));
  std::string out;
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto& key = keys[i];
    assert(Exists(db, key) && db.Get(key, out).ok() && out == std::to_string(i));
    const auto prefix = BucketKey::Prefix(key);
    scan->Seek(prefix);
    for (size_t j = i; j < keys.size() && keys[j].starts_with(key); ++j) {
      assert(scan->Valid() && scan->key().ToStringView().starts_with(prefix));
      uint64_t deadline;
      std::string decoded;
      assert(BucketKey::Decode(scan->key().ToStringView(), decoded, deadline) && decoded == keys[j]);
      assert(deadline == (j % 2 ? 100 : 0));
      scan->Next();
    }
    assert(scan->status().ok() && (!scan->Valid() || !scan->key().ToStringView().starts_with(prefix)));
  }
  scan.reset();
  assert(db.Delete("a").ok() && !Exists(db, "a") && db.Get("a", out).code == KYTESTORE_NOT_FOUND);
  assert(db.Get(keys[4], out).ok() && out == "4");
  assert(db.Put("a", "fresh", 0).ok() && db.Get("a", out).ok() && out == "fresh");
  assert(db.Put("a", "latest", 1).ok() && db.Get("a", out).ok() && out == "latest");
  now_ms = 11;
  assert(!Exists(db, "a") && Exists(db, "aa"));
  auto malformed = BucketKey::Encode("x", 0);
  malformed.back() = 2;
  uint64_t deadline;
  assert(!BucketKey::Decode(malformed, out, deadline));
  assert(!BucketKey::Decode("bad", out, deadline));
  malformed = BucketKey::Encode(std::string_view("\0", 1), 100);
  malformed[1] = 'x';
  assert(!BucketKey::Decode(malformed, out, deadline));
}

static void TestPolicyRecovery() {
  BucketStore db(8);
  assert(db.Open().ok() && db.Put("a", "11", 0).ok() && db.Put("b", "22", 0).ok());
  BucketStoreTest::CheckFamilies(db, false);
  const auto barrier = db.BeginFlush();
  assert(db.Changed() && db.Flush().ok());
  db.Published(barrier);
  assert(!db.Changed());
  BucketStoreTest::CheckFamilies(db, true);
  std::string out;
  assert(db.Get("b", out).ok() && !db.Changed());  // A repeated MRU hit does not update policy.
  assert(db.Get("a", out).ok() && out == "11" && db.Changed());
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"b", "a"}));
  BucketStore recovered(8);
  assert(BucketStoreTest::Reopen(db, recovered).ok() && !recovered.Changed());
  assert(BucketStoreTest::Order(recovered) == std::vector<std::string>({"b", "a"}));
  assert(db.Put("c", "33", 0).ok() && Exists(db, "a") && !Exists(db, "b"));
  assert(recovered.Put("c", "33", 0).ok() && Exists(recovered, "a") && !Exists(recovered, "b"));
  BucketStoreTest::BreakPolicy(db);
  BucketStore damaged(8);
  assert(BucketStoreTest::Reopen(db, damaged).code == KYTESTORE_CORRUPTION);
  out = "unchanged";
  assert(db.Get("c", out).code == KYTESTORE_CORRUPTION && out == "unchanged");
}

static void TestCursorReuse() {
  now_ms = 10;
  BucketStore db(64, NowMs);
  std::string out;
  assert(db.Open().ok() && db.Put("a", "first", 2).ok() && db.Put("aa", "second", 0).ok());
  assert(db.Get("a", out).ok() && out == "first");
  assert(db.Get("a", out).ok() && out == "first");
  assert(db.Get("aa", out).ok() && out == "second");
  assert(db.Get("a", out).ok() && out == "first");
  now_ms = 12;
  assert(db.Get("a", out).code == KYTESTORE_NOT_FOUND && !Exists(db, "a"));
  assert(db.Put("a", "fresh", 0).ok() && db.Get("a", out).ok() && out == "fresh");
  assert(db.Flush().ok() && db.Get("a", out).ok() && out == "fresh");
  assert(db.Delete("a").ok() && db.Get("a", out).code == KYTESTORE_NOT_FOUND);
  assert(db.Get("aa", out).ok() && out == "second");
}

static void TestPolicyFailures() {
  BucketStore db(8);
  assert(db.Open().ok() && db.Put("a", "11", 0).ok() && db.Put("b", "22", 0).ok());
  auto& native = BucketStoreTest::Native(db);
  auto* policy = BucketStoreTest::PolicyCF(db);
  assert(native.Put({}, policy, "K/b", "short").ok());
  // Both a and b would need to be evicted. The error on the second victim must leave the first one intact.
  assert(db.Put("c", "12345", 0).code == KYTESTORE_CORRUPTION);
  assert(Exists(db, "a") && Exists(db, "b") && !Exists(db, "c"));
  std::string value = "sentinel";
  assert(db.Get("b", value).code == KYTESTORE_CORRUPTION && value == "sentinel");
  BucketStore damaged(8);
  assert(BucketStoreTest::Reopen(db, damaged).code == KYTESTORE_CORRUPTION);

  BucketStore high(32), restored(32);
  assert(high.Open().ok() && high.Put("a", "1", 0).ok());
  auto& engine_db = BucketStoreTest::Native(high);
  policy = BucketStoreTest::PolicyCF(high);
  std::string max_rank(8, '\xff');
  assert(engine_db.Put({}, policy, "K/a", max_rank + std::string("\0\0\0\2", 4)).ok());
  assert(engine_db.Put({}, policy, "L/" + max_rank, "a").ok());
  assert(BucketStoreTest::Reopen(high, restored).ok());
  assert(restored.Put("a", "2", 0).code == KYTESTORE_NO_SPACE);
  assert(restored.Touch("a", 10).code == KYTESTORE_NO_SPACE);
  assert(restored.Get("a", value).ok() && value == "1");
}

static void TestFilteredExpiryAndPressure() {
  now_ms = 10;
  BucketStore db(10, NowMs);
  assert(db.Open().ok());
  assert(db.Put("a", "11", 0).ok() && db.Put("b", "22", 2).ok() && db.Put("c", "33", 2).ok());
  auto& native = BucketStoreTest::Native(db);
  assert(db.Flush().ok());
  now_ms = 12;
  Compact(native);
  std::string out;
  assert(native.Get({}, BucketKey::Encode("b", 12), &out).IsNotFound());
  assert(db.Put("d", "123456", 0).ok());
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"a", "d"}));
  // Replacing a cold key must never select that same key again as a victim.
  assert(db.Put("a", "1234", 0).ok());
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"a"}));
  assert(db.Put("b", "22", 10).ok() && db.Touch("b", 30).ok());
  assert(db.Touch("b", 0).ok() && db.Put("b", "33", 0).ok());
  now_ms = 50;
  assert(db.Get("b", out).ok() && out == "33");
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"a", "b"}));
}

static void TestOverwriteHeadroom() {
  BucketStore db(100);
  assert(db.Open().ok() && db.Put("hot", "1", 0).ok() && db.Put("cold", "2", 0).ok());
  for (unsigned i = 0; i < 50; ++i) assert(db.Put("hot", "3", 0).ok());
  // Historical overwrites do not consume space. Fill the exact capacity before adding one more key.
  assert(db.Put("big", std::string(88, 'v'), 0).ok());
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"cold", "hot", "big"}));
  assert(db.Put("x", "v", 0).ok());
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"hot", "big", "x"}));
}

static void TestPolicyModel(uint64_t threshold) {
  kytestore::kitecache::KiteCacheOptions local;
  local.blob_threshold_bytes = threshold;
  // The reference uses a tiny ordered vector with eager expiry, independent of all RocksDB key encodings.
  struct Record {
    std::string key;    // Binary user key.
    std::string value;  // Current user payload.
    uint64_t deadline;  // Expiration in milliseconds on the injected clock, zero means permanent.
    uint64_t Size() const { return key.size() + value.size(); }
  };
  constexpr uint64_t capacity = 96;
  std::mt19937 random(711);
  std::vector<Record> model;
  std::vector<std::string> keys{"", "K/", "L/", "E/", std::string("a\0", 2), "a", std::string("\0", 1)};
  for (int i = 0; i < 12; ++i) keys.push_back(std::string(1, static_cast<char>(i + 250)));
  now_ms = 100;
  auto db = std::make_unique<BucketStore>(capacity, NowMs);
  assert(db->Open({}, false, local).ok());
  for (unsigned n = 0; n < 2500; ++n) {
    now_ms += random() % 3;
    std::erase_if(model, [](const Record& r) { return r.deadline && r.deadline <= now_ms; });
    const auto& key = keys[random() % keys.size()];
    auto pos = std::find_if(model.begin(), model.end(), [&](const Record& r) { return r.key == key; });
    const uint64_t ttl = random() % 3 == 0 ? 1 + random() % 48 : 0;
    const uint64_t deadline = ttl ? now_ms + ttl : 0;
    unsigned op = random() % 6;
    if (op < 2) {
      Record next{key, std::string(random() % 35, static_cast<char>(random())), deadline};
      assert(db->Put(key, next.value, ttl).ok());
      if (pos != model.end()) model.erase(pos);
      uint64_t used = next.Size();
      for (const auto& e : model) used += e.Size();
      while (used > capacity) {
        used -= model.front().Size();
        model.erase(model.begin());
      }
      model.push_back(next);
    } else if (op == 2) {
      assert(db->Delete(key).ok());
      if (pos != model.end()) model.erase(pos);
    } else if (op == 3) {
      assert(Exists(*db, key) == (pos != model.end()));
    } else {
      std::string out = "untouched";
      const auto s = op == 4 ? db->Touch(key, ttl) : db->Get(key, out);
      if (pos == model.end()) {
        assert(s.code == KYTESTORE_NOT_FOUND && out == "untouched");
      } else {
        assert(s.ok());
        if (op == 4)
          pos->deadline = deadline;
        else
          assert(out == pos->value);
        std::rotate(pos, std::next(pos), model.end());
      }
    }
    if (n % 223 == 0) {
      Compact(BucketStoreTest::Native(*db));
      auto reopened = std::make_unique<BucketStore>(capacity, NowMs);
      assert(BucketStoreTest::Reopen(*db, *reopened, local).ok());
      db = std::move(reopened);
    }
    if (n % 11 == 0 || n == 2499) {
      uint64_t expected = 0, actual = 0;
      for (const auto& item : model) expected += item.Size();
      assert(db->UserWrittenBytes(actual).ok() && actual == expected);
      auto order = BucketStoreTest::Order(*db);
      std::erase_if(order, [&](const std::string& k) { return !Exists(*db, k); });
      assert(order.size() == model.size());
      for (size_t i = 0; i < order.size(); ++i) assert(order[i] == model[i].key);
      for (const auto& k : keys) assert(Exists(*db, k) == (std::find(order.begin(), order.end(), k) != order.end()));
    }
  }
}

static void TestBucketPlacement() {
  using kytestore::kitecache::Plan;
  assert(Plan::Stripe(0, 0, 7).empty());
  assert(Plan::Stripe(5, 5, 30).empty());
  assert(Plan::Stripe(4, 5, 4).empty());
  for (uint16_t shards = 1; shards <= 32; ++shards) {
    for (uint32_t buckets : {1u, 8u, 31u, 128u, 1025u}) {
      std::vector<unsigned> visits(buckets);
      for (uint16_t role = 0; role < shards; ++role) {
        auto ids = Plan::Stripe(role, shards, buckets);
        assert(ids.size() == buckets / shards + (role < buckets % shards));
        for (auto id : ids) {
          assert(id < buckets && id % shards == role);
          assert(++visits[id] == 1);
        }
      }
      for (auto count : visits) assert(count == 1);
    }
  }
  auto last = Plan::Stripe(UINT16_MAX - 1, UINT16_MAX, UINT32_MAX);
  assert(last.size() == 65537 && last.front() == UINT16_MAX - 1 && last.back() == UINT32_MAX - 1);
}

static void TestEvictionBatches() {
  using kytestore::kitecache::EvictionOptions;
  using kytestore::kitecache::Reclaimed;
  now_ms = 10;
  EvictionOptions config;
  config.keys_per_batch = 1;
  config.high_watermark_percent = 80;
  config.low_watermark_percent = 40;
  BucketStore db(15, NowMs);
  Reclaimed result;
  assert(db.Open().ok() && db.Sweep(config, result).ok() && !result.Count());
  for (auto key : {"a", "b", "c", "d"}) assert(db.Put(key, "12", 0).ok());
  std::string value;
  assert(db.Get("a", value).ok());
  assert(db.Put("", "123", 5).ok());  // The empty user key is distinct from no pending Put.
  now_ms = 15;
  assert(db.Sweep(config, result).ok() && result.expired == 1 && !result.lru);
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"b", "c", "d", "a"}));
  assert(db.Sweep(config, result).ok() && result.lru == 1 && !Exists(db, "b"));
  // Occupancy is now below the high watermark. Continue toward low and honor a new promotion.
  assert(db.Get("c", value).ok());
  assert(db.Sweep(config, result).ok() && result.lru == 1 && !Exists(db, "d"));
  assert(db.Sweep(config, result).ok() && !result.Count());
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"a", "c"}));
  assert(db.Put("b", "12", 4).ok() && db.Touch("b", 10).ok());
  now_ms = 19;
  assert(db.Sweep(config, result).ok() && !result.Count() && Exists(db, "b"));
  now_ms = 25;
  assert(db.Flush().ok());
  Compact(BucketStoreTest::Native(db));  // Expiry may already have removed data from an SST.
  assert(db.Sweep(config, result).ok() && result.expired == 1 && !result.lru);
  assert(BucketStoreTest::Order(db) == std::vector<std::string>({"a", "c"}));

  // A damaged second deadline must not leave a committed prefix or incorrect counters.
  BucketStore broken(100, NowMs);
  assert(broken.Open().ok() && broken.Put("a", "x", 1).ok() && broken.Put("b", "y", 2).ok());
  auto* policy = BucketStoreTest::PolicyCF(broken);
  auto& native = BucketStoreTest::Native(broken);
  std::string saved;
  assert(native.Get({}, policy, "K/b", &saved).ok() && native.Put({}, policy, "K/b", "bad").ok());
  now_ms = 27;
  config.keys_per_batch = 8;
  assert(broken.Sweep(config, result).code == KYTESTORE_CORRUPTION && !result.Count());
  assert(native.Get({}, BucketKey::Encode("a", 26), &value).ok() && value == "x");
  assert(native.Put({}, policy, "K/b", saved).ok());
  assert(broken.Sweep(config, result).ok() && result.expired == 2 && BucketStoreTest::Order(broken).empty());

  // Replacing the same key repeatedly must not trigger a spurious high watermark.
  BucketStore hot(100, NowMs);
  assert(hot.Open().ok() && hot.Put("", "v", 0).ok());
  for (int i = 0; i < 30; ++i) assert(hot.Put("hot", "v", 0).ok());
  config.high_watermark_percent = 50;
  assert(hot.Sweep(config, result).ok() && !result.Count() && Exists(hot, "") && Exists(hot, "hot"));
  // An uneven split can give a bucket zero bytes. An empty record still has a TTL and a policy row.
  BucketStore zero(0, NowMs);
  assert(zero.Open().ok() && zero.Put("", "", 1).ok());
  assert(zero.Put("", "x", 0).code == KYTESTORE_NO_SPACE);
  assert(zero.Sweep(config, result).ok() && !result.Count());
  ++now_ms;
  assert(zero.Sweep(config, result).ok() && result.expired == 1 && BucketStoreTest::Order(zero).empty());
  BucketStore huge(UINT64_MAX, NowMs);
  assert(huge.Open().ok() && huge.Put("a", "y", 0).ok() && huge.Sweep(config, result).ok() && !result.Count());
}

// Block the first job at the real RocksDB callback until the writer's budget is occupied.
// Only policy has enough L0 files, so two simultaneous jobs must come from different DBs.
class CompactionProbe final : public engine::EventListener {
 public:
  CompactionProbe(const kytestore::kitecache::BucketResources& shared, int limit)
      : limiter_(shared.limiter), limit_(limit) {}
  void OnCompactionBegin(engine::DB*, const engine::CompactionJobInfo&) override {
    std::unique_lock lock(mutex_);
    auto active = limiter_->GetOutstandingTask();
    assert(active >= 1 && active <= limit_);
    ++started_;
    if (started_ == limit_) assert(active == limit_);
    ready_.notify_all();
    assert(ready_.wait_for(lock, std::chrono::seconds(5), [&] { return started_ >= limit_; }));
  }
  int Started() {
    std::lock_guard lock(mutex_);
    return started_;
  }

 private:
  const std::shared_ptr<engine::ConcurrentTaskLimiter> limiter_;  // Writer-wide RocksDB job budget.
  const int limit_;                // Number of different buckets that can compact concurrently in this test.
  std::mutex mutex_;               // Protects the callback counter.
  std::condition_variable ready_;  // Releases blocked jobs once the configured parallelism is reached.
  int started_ = 0;                // Total automatic jobs that reached the callback.
};

static void TestWriterCompactionThreads() {
  for (int limit : {1, 2}) {
    kytestore::kitecache::KiteCacheOptions options;
    options.l0_file_trigger = 3;
    options.compaction_threads = limit;
    kytestore::kitecache::BucketResources shared(options.max_memory_bytes, options.compaction_threads);
    auto probe = std::make_shared<CompactionProbe>(shared, limit);
    BucketStore first(1024, NowMs), second(1024, NowMs);
    for (auto* bucket : {&first, &second}) {
      assert(bucket->Open(probe, false, options, &shared).ok());
      assert(bucket->Put("a", "1", 0).ok() && bucket->Put("b", "2", 0).ok() && bucket->Flush().ok());
      std::string value;
      for (const auto* key : {"a", "b"}) assert(bucket->Get(key, value).ok() && bucket->Flush().ok());
    }
    engine::WaitForCompactOptions wait;
    wait.timeout = std::chrono::seconds(10);
    for (auto* bucket : {&first, &second}) assert(BucketStoreTest::Native(*bucket).WaitForCompact(wait).ok());
    assert(probe->Started() == 2 && !shared.limiter->GetOutstandingTask());
  }
}

static void TestAutomaticCompaction() {
  kytestore::kitecache::KiteCacheOptions options;
  options.l0_file_trigger = 3;
  kytestore::kitecache::BucketResources budget(options.max_memory_bytes, 1);
  now_ms = 100;
  BucketStore db(1 << 20, NowMs), other(1 << 20, NowMs);
  assert(db.Open({}, false, options, &budget).ok() && other.Open({}, false, options, &budget).ok());
  auto& native = BucketStoreTest::Native(db);
  auto* policy = BucketStoreTest::PolicyCF(db);
  auto* data = native.DefaultColumnFamily();
  assert(native.GetOptions().compaction_thread_limiter ==
         BucketStoreTest::Native(other).GetOptions().compaction_thread_limiter);
  engine::WaitForCompactOptions wait;
  wait.timeout = std::chrono::seconds(5);
  const auto files = [&](auto* cf) {
    engine::ColumnFamilyMetaData meta;
    native.GetColumnFamilyMetaData(cf, &meta);
    return meta.levels.at(0).files.size();
  };
  // Every write overlaps the previous key range. Compaction starts at the configured L0 threshold.
  for (int n = 0; n < 3; ++n) {
    assert(db.Put("a", std::to_string(n), 0).ok() && db.Put("b", "b", 0).ok());
    assert(db.Flush().ok() && native.WaitForCompact(wait).ok());
    if (n < 2) assert(files(data) == n + 1 && files(policy) == n + 1);
  }
  assert(!files(data) && !files(policy));
  engine::ColumnFamilyMetaData before, after;
  native.GetColumnFamilyMetaData(data, &before);
  std::string value;
  for (const auto* key : {"a", "b", "a"}) assert(db.Get(key, value).ok() && db.Flush().ok());
  assert(value == "2" && native.WaitForCompact(wait).ok() && !files(policy));
  native.GetColumnFamilyMetaData(data, &after);
  assert(before.file_count == 1 && after.file_count == 1);
  for (size_t i = 0; i < before.levels.size(); ++i) {
    const auto& level = before.levels[i];
    if (!level.files.empty()) assert(level.files[0].file_number == after.levels[i].files.at(0).file_number);
  }
  // A partial eviction keeps B/bytes. That one Put must not prevent cleanup of both tombstones.
  assert(db.Delete("a").ok() && db.Flush().ok() && native.WaitForCompact(wait).ok());
  assert(!files(data) && !files(policy) && Exists(db, "b"));
  // Pure deletion tables can trigger native compaction well below the normal L0 threshold.
  assert(db.Delete("b").ok() && db.HasDeletes());
  db.BeginFlush();
  assert(!db.HasDeletes() && db.Flush().ok() && native.WaitForCompact(wait).ok());
  for (auto* cf : {data, policy}) {
    engine::ColumnFamilyMetaData meta;
    native.GetColumnFamilyMetaData(cf, &meta);
    assert(meta.file_count == 0);
  }
  BucketStore empty(1 << 20, NowMs);
  assert(BucketStoreTest::Reopen(db, empty).ok() && !Exists(empty, "a") && !Exists(empty, "b"));
}

// Regression for a metadata-only L0 move of two files spanning the same one user key.
// It used to leave the old separated value and its tombstone indefinitely in a cold bucket.
static void TestLastKeyReclamation() {
  kytestore::kitecache::KiteCacheOptions options;
  options.blob_threshold_bytes = 1;
  options.l0_file_trigger = 100;
  now_ms = 10;
  BucketStore db(1 << 20, NowMs);
  assert(db.Open({}, false, options).ok() && db.Put("only", "payload", 1).ok() && db.Flush().ok());
  auto& native = BucketStoreTest::Native(db);
  engine::ColumnFamilyMetaData meta;
  native.GetColumnFamilyMetaData(&meta);
  assert(meta.blob_file_count == 1 && meta.file_count == 1);
  now_ms = 11;
  kytestore::kitecache::Reclaimed removed;
  assert(db.Sweep(options.eviction, removed).ok() && removed.expired == 1);
  assert(db.Flush().ok());
  engine::WaitForCompactOptions wait;
  wait.timeout = std::chrono::seconds(5);
  assert(native.WaitForCompact(wait).ok());
  native.GetColumnFamilyMetaData(&meta);
  assert(!meta.blob_file_count && !meta.file_count);
  native.GetColumnFamilyMetaData(BucketStoreTest::PolicyCF(db), &meta);
  assert(!meta.file_count);
}

static void TestLeaseWindow() {
  kytestore::kitecache::LeaseWindow lease(9000);
  assert(!lease.Live(0));
  lease.Begin(1000);
  assert(lease.Live(8999) && !lease.Live(9000));
  assert(!lease.Extend(6000, 9001));
  lease.Begin(1000);
  assert(lease.Extend(4000, 5000));
  assert(lease.Live(11999) && !lease.Live(12000));
  lease.Begin(1000);
  // Late success cannot reopen the old grant, even if nobody observed its expiration yet.
  assert(!lease.Extend(4000, 9000) && !lease.Live(9001));
  lease.Begin(10000);
  lease.Revoke();
  assert(!lease.Extend(12000, 12100) && !lease.Live(12101));
}

static void TestConcurrentBarrier() {
  BucketStore db(256);
  assert(db.Open().ok() && db.Put("key", "old", 0).ok());
  const auto before = db.BeginFlush();
  assert(db.Flush().ok());
  assert(db.Put("key", "new", 0).ok());
  db.Published(before);
  assert(db.Changed());
  const auto after = db.BeginFlush();
  assert(db.Flush().ok());
  db.Published(after);
  assert(!db.Changed());
}

void kytestore::kitecache::tests::BucketTests() {
  TestLeaseWindow();
  TestBucketPlacement();
  TestEvictionBatches();
  TestWriterCompactionThreads();
  TestAutomaticCompaction();
  TestLastKeyReclamation();
  TestConcurrentBarrier();
  TestFileDirectory();
  TestEvictionAndRecovery();
  TestTtlCompaction();
  TestExpiryDuringRead();
  TestReadOnlyViews();
  TestSecondaryCatchUp();
  TestSeparatedValues();
  TestBinarySeek();
  TestPolicyRecovery();
  TestCursorReuse();
  TestPolicyFailures();
  TestFilteredExpiryAndPressure();
  TestOverwriteHeadroom();
  TestPolicyModel(0);
  TestPolicyModel(1);
  TestBucketEngineOptions();
  TestCompactionInputChecks();
  TestUserBytes();
  TestWriteBufferPressure();
  TestBlobBudgetAndExpiry();
  std::cout << "PASS atomic two-CF flush, binary Seek, bidirectional policy, TTL compaction and native file recovery\n";
}
