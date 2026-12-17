#include "files.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <limits>
#include <mutex>

namespace kytestore_rocksdb {
using rocksdb::FileOptions;
using rocksdb::IODebugContext;
using rocksdb::IOOptions;
using rocksdb::Slice;

static constexpr size_t kMaxIo = 64U << 20;

class Reader {
 public:
  Reader(Catalog& catalog, kytestore::BlobId id) : catalog_(catalog), id_(id) {}
  IOStatus Open() {
    return ToIO(catalog_.sdk().OpenBlob(id_, kytestore::BlobOpenMode::ReadOnly, handle_), "open reader");
  }
  IOStatus Size(uint64_t* size) const {
    kytestore::BlobStat stat;
    auto s = ToIO(catalog_.sdk().StatBlob(id_, stat), "stat reader");
    if (s.ok()) *size = stat.used_size_bytes;
    return s;
  }
  IOStatus Read(uint64_t offset, size_t n, Slice* result, char* scratch, const SecondaryWal* wal = nullptr,
                std::chrono::microseconds timeout = {}) const {
    *result = {};
    if (n && !scratch) return IOStatus::InvalidArgument("missing read buffer");
    size_t total = 0;
    while (total < n) {
      const size_t bytes = std::min(n - total, kMaxIo);
      size_t count = 0;
      auto s = wal && !total ? ReadWal(offset, scratch, bytes, count, *wal, timeout)
                             : handle_.PRead(offset, scratch + total, bytes, count);
      if (s.code == KYTESTORE_OUT_OF_RANGE) {
        uint64_t end = 0;
        auto stat = Size(&end);
        if (!stat.ok()) return stat;
        if (offset >= end) break;
      }
      if (!s.ok()) return ToIO(s, "pread");
      total += count;
      if (count < bytes) break;
      offset += count;
    }
    *result = Slice(scratch, total);
    return IOStatus::OK();
  }
  IOStatus MultiRead(rocksdb::FSReadRequest* requests, size_t count) const {
    std::array<kytestore::BlobReadRange, KYTESTORE_BLOB_MAX_READ_RANGES> ranges;
    constexpr auto untouched = std::numeric_limits<size_t>::max();
    const auto* first = requests;
    while (count) {
      size_t batch = 0, bytes = 0;
      while (batch < count && batch < ranges.size() && requests[batch].len <= kMaxIo - bytes) {
        auto& r = requests[batch];
        ranges[batch++] = {r.offset, r.scratch, r.len, untouched, {}};
        bytes += r.len;
      }
      if (batch == 0) {
        // One range may itself exceed the SDK request limit.
        auto& r = requests[0];
        r.status = Read(r.offset, r.len, &r.result, r.scratch);
        batch = 1;
      } else {
        auto overall = handle_.MultiPRead(ranges.data(), batch);
        // A global error makes RocksDB discard every result, including those from completed batches.
        const bool rejected = !overall.ok() && ranges[0].bytes_read == untouched;
        if (rejected && requests == first) return ToIO(overall, "MultiPRead admission");
        for (size_t i = 0; i < batch; ++i) {
          auto& r = requests[i];
          const auto& range = ranges[i];
          r.result = {};
          if (rejected) {
            r.status = ToIO(overall, "MultiPRead admission");
            continue;
          }
          r.status = ToIO({range.status.code, {}, range.status.cause_code}, "MultiPRead range");
          if (r.status.ok())
            r.result = Slice(r.scratch, range.bytes_read);
          else if (range.status.code == KYTESTORE_OUT_OF_RANGE)
            r.status = Read(r.offset, r.len, &r.result, r.scratch);
        }
      }
      requests += batch;
      count -= batch;
    }
    return IOStatus::OK();
  }

 private:
  kytestore::Status ReadWal(uint64_t offset, char* dst, size_t bytes, size_t& count, const SecondaryWal& wal,
                            std::chrono::microseconds timeout) const {
    using namespace std::chrono;
    // The SDK interprets zero as a fresh default budget. Only issue attempts with a whole millisecond left.
    auto budget = milliseconds(KYTESTORE_BLOB_DEFAULT_IO_TIMEOUT_MS);
    if (timeout > microseconds::zero()) budget = std::min(budget, duration_cast<milliseconds>(timeout));
    if (!budget.count()) return {KYTESTORE_IO_TIMEOUT, {}};
    const auto deadline = steady_clock::now() + budget;
    auto status = handle_.PRead(offset, dst, bytes, count, static_cast<uint32_t>(budget.count()));
    if (status.code != KYTESTORE_IO_TIMEOUT || count || !wal.CanRetry()) return status;
    const auto left = duration_cast<milliseconds>(deadline - steady_clock::now());
    if (left.count() <= 0) return status;
    return handle_.PRead(offset, dst, bytes, count, static_cast<uint32_t>(left.count()));
  }

  Catalog& catalog_;              // Owned by the database until it closes all upstream file handles.
  kytestore::BlobId id_;          // Immutable file generation, retained across compaction.
  kytestore::BlobHandle handle_;  // Refreshes its published EOF for growing WAL and MANIFEST files.
};

class RandomFile final : public rocksdb::FSRandomAccessFile {
 public:
  Reader reader;
  RandomFile(Catalog& c, kytestore::BlobId id) : reader(c, id) {}
  IOStatus Read(uint64_t off, size_t n, const IOOptions&, Slice* result, char* dst, IODebugContext*) const override {
    return reader.Read(off, n, result, dst);
  }
  IOStatus MultiRead(rocksdb::FSReadRequest* requests, size_t count, const IOOptions&, IODebugContext*) override {
    return reader.MultiRead(requests, count);
  }
};

class SequentialFile final : public rocksdb::FSSequentialFile {
 public:
  Reader reader;
  SequentialFile(Catalog& c, kytestore::BlobId id, std::shared_ptr<SecondaryWal> wal)
      : reader(c, id), wal_(std::move(wal)) {}
  ~SequentialFile() override {
    if (wal_) wal_->Retire(this);
  }
  IOStatus Read(size_t n, const IOOptions& options, Slice* result, char* dst, IODebugContext*) override {
    auto s = reader.Read(offset_, n, result, dst, wal_.get(), options.timeout);
    if (s.ok()) {
      offset_ += result->size();
    } else if (wal_) {
      wal_->Failed(this, s);
    }
    return s;
  }
  IOStatus Skip(uint64_t n) override {
    uint64_t end = 0;
    auto s = reader.Size(&end);
    if (s.ok() && end > offset_) offset_ += std::min(n, end - offset_);
    return s;
  }

 private:
  std::shared_ptr<SecondaryWal> wal_;  // Non-null only for a numbered WAL opened during Secondary replay.
  uint64_t offset_ = 0;                // Next byte for sequential reads and skips.
};

IOStatus OpenSequential(Catalog& c, kytestore::BlobId id, std::unique_ptr<rocksdb::FSSequentialFile>* out,
                        std::shared_ptr<SecondaryWal> wal) {
  auto f = std::make_unique<SequentialFile>(c, id, std::move(wal));
  auto s = f->reader.Open();
  if (s.ok()) *out = std::move(f);
  return s;
}
IOStatus OpenRandom(Catalog& c, kytestore::BlobId id, std::unique_ptr<rocksdb::FSRandomAccessFile>* out) {
  auto f = std::make_unique<RandomFile>(c, id);
  auto s = f->reader.Open();
  if (s.ok()) *out = std::move(f);
  return s;
}

class Writer final : public rocksdb::FSWritableFile {
 public:
  Writer(Catalog& catalog, kytestore::BlobId id, const FileOptions& options)
      : FSWritableFile(options), catalog_(catalog), id_(id) {}
  IOStatus Open() {
    auto s = catalog_.sdk().OpenBlob(id_, kytestore::BlobOpenMode::Append, handle_);
    // A recovered writer can adopt a different EOF from an earlier Stat. Start at its authoritative position.
    if (s.ok()) s = handle_.SyncBlobMeta(end_);
    return ToIO(s, "open writer and obtain EOF");
  }
  IOStatus Append(const Slice& bytes, const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutex_);
    if (!failure_.ok()) return failure_;
    if (closed_) return IOStatus::IOError("append on closed file");
    std::string_view remaining(bytes.data(), bytes.size());
    while (!remaining.empty()) {
      auto part = remaining.substr(0, kMaxIo);
      kytestore::BlobAppendResult receipt{};
      auto s = handle_.Append(part, receipt);
      // An ambiguous receipt may already have written bytes. Latch the error across Flush, Sync and Close.
      if (!s.ok()) return failure_ = ToIO(s, "append");
      if (receipt.offset != end_ || receipt.length != part.size())
        return failure_ = IOStatus::Corruption("append receipt");
      end_ += receipt.length;
      remaining.remove_prefix(part.size());
    }
    return IOStatus::OK();
  }
  IOStatus Flush(const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutex_);
    if (!failure_.ok()) return failure_;
    if (closed_) return IOStatus::IOError("flush on closed file");
    uint64_t published = 0;
    auto s = handle_.SyncBlobMeta(published);
    if (!s.ok()) return failure_ = ToIO(s, "publish EOF");
    if (published != end_) return failure_ = IOStatus::Corruption("published EOF differs from acknowledged EOF");
    return IOStatus::OK();
  }
  IOStatus Sync(const IOOptions& opts, IODebugContext* dbg) override { return Flush(opts, dbg); }
  bool IsSyncThreadSafe() const override { return true; }
  uint64_t GetFileSize(const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutex_);
    return end_;
  }
  IOStatus Close(const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutex_);
    if (closed_) return failure_;
    closed_ = true;
    if (failure_.ok()) failure_ = ToIO(handle_.Close(), "close writer");
    return failure_;
  }
  IOStatus Truncate(uint64_t size, const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutex_);
    if (!failure_.ok()) return failure_;
    if (closed_ || size > end_) return IOStatus::InvalidArgument("truncate outside current writer");
    if (size == end_) return IOStatus::OK();
    auto s = handle_.Close();
    if (s.ok()) s = catalog_.sdk().TruncateBlob(id_, size);
    if (!s.ok()) return failure_ = ToIO(s, "truncate writer");
    handle_ = {};
    failure_ = Open();
    return failure_;
  }

 private:
  Catalog& catalog_;              // Shared namespace of this writer.
  kytestore::BlobId id_;          // Generation used when reopening a truncated file.
  kytestore::BlobHandle handle_;  // Exclusive append lease for this Blob.
  std::mutex mutex_;              // Orders concurrent RocksDB SyncWAL with file writes.
  uint64_t end_ = 0;              // Acknowledged absolute end of file.
  bool closed_ = false;           // Only the first close releases the SDK lease.
  IOStatus failure_;              // First I/O failure, including an unresolved append.
};

IOStatus OpenWriter(Catalog& c, kytestore::BlobId id, const FileOptions& options,
                    std::unique_ptr<rocksdb::FSWritableFile>* out) {
  auto file = std::make_unique<Writer>(c, id, options);
  auto s = file->Open();
  if (s.ok()) *out = std::move(file);
  return s;
}
}  // namespace kytestore_rocksdb
