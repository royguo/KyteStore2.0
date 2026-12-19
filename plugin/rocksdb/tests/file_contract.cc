#include <algorithm>
#include <array>
#include <chrono>
#include <stdexcept>
#include <thread>

#include "files.h"
#include "registration.h"

namespace kytestore_rocksdb::test {
// Link-time C ABI stubs control file responses, byte counts and timeout consumption without a disk.
struct Trace {
  kytestore_status_t append_status = KYTESTORE_OK;  // Inject a rejected or unconfirmed append.
  bool wrong_offset = false;                        // Return a malformed successful receipt.
  size_t reject_batch = 0;                          // One-based batch to reject before admission. Zero accepts all.
  int appends = 0;                                  // Actual append calls reaching the ABI.
  int syncs = 0;                                    // Includes the authoritative EOF lookup on writer open.
  int closes = 0;                                   // Count confirmed writer closes.
  bool exhaust_budget = false;                      // Spend the entire requested timeout before returning an error.
  unsigned timeouts = 0;                            // Number of upcoming PReads to fail.
  size_t partial = 0;                               // Bytes returned alongside a simulated timeout.
  std::vector<uint64_t> offsets;                    // Byte offset of every PRead attempt.
  std::vector<uint32_t> budgets;                    // Per-attempt SDK timeouts in milliseconds.
  std::vector<size_t> batches;                      // Descriptor counts submitted in order.
};
static Trace trace;
static void Require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}

extern "C" kytestore_blob_status_t __wrap_kytestore_blob_open(kytestore_blob_client_t*, kytestore_blob_id_t, uint32_t,
                                                              kytestore_blob_handle_t** handle) {
  *handle = reinterpret_cast<kytestore_blob_handle_t*>(&trace);
  return {};
}
extern "C" void __wrap_kytestore_blob_handle_release(kytestore_blob_handle_t*) {}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_sync_meta(kytestore_blob_handle_t*, uint64_t* end) {
  ++trace.syncs;
  *end = 0;
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_close(kytestore_blob_handle_t*) {
  ++trace.closes;
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_append_with_timeout(kytestore_blob_handle_t*, const void*,
                                                                             size_t size,
                                                                             kytestore_blob_append_result_t* receipt,
                                                                             uint32_t, kytestore_blob_completion_t) {
  ++trace.appends;
  *receipt = {trace.wrong_offset ? 1u : 0u, size};
  return {trace.append_status, trace.append_status == KYTESTORE_OK ? KYTESTORE_OK : KYTESTORE_IO_TIMEOUT};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_stat(kytestore_blob_client_t*, kytestore_blob_id_t,
                                                              kytestore_blob_stat_t* stat) {
  stat->used_size_bytes = 256;
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_pread_with_timeout(kytestore_blob_handle_t*, uint64_t offset,
                                                                            void* buffer, size_t len, size_t* done,
                                                                            uint32_t timeout,
                                                                            kytestore_blob_completion_t) {
  trace.offsets.push_back(offset);
  trace.budgets.push_back(timeout);
  if (trace.timeouts) {
    --trace.timeouts;
    if (trace.exhaust_budget) std::this_thread::sleep_for(std::chrono::milliseconds(timeout));
    *done = std::min(len, trace.partial);
    return {KYTESTORE_IO_TIMEOUT, {}};
  }
  *done = 0;
  if (offset > 256) return {KYTESTORE_OUT_OF_RANGE, {}};
  if (offset == 13) return {KYTESTORE_CRC_FAILED, {}};
  *done = std::min<uint64_t>(len, 256 - offset);
  std::fill_n(static_cast<char*>(buffer), *done, 'R');
  return {};
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_multipread_with_timeout(kytestore_blob_handle_t* h,
                                                                                 kytestore_blob_read_range_t* ranges,
                                                                                 size_t count, uint32_t timeout,
                                                                                 kytestore_blob_completion_t cb) {
  trace.batches.push_back(count);
  if (trace.batches.size() == trace.reject_batch) return {KYTESTORE_INVALID_ARGUMENT, {}};
  kytestore_blob_status_t overall{};
  for (size_t i = 0; i < count; ++i) {
    auto& r = ranges[i];
    r.status = __wrap_kytestore_blob_pread_with_timeout(h, r.offset, r.buffer, r.length, &r.bytes_read, timeout, cb);
    if (!overall.code && r.status.code) overall = r.status;
  }
  return overall;
}

static void WriterFailures() {
  for (bool malformed : {false, true}) {
    trace = {};
    Catalog catalog;
    std::unique_ptr<rocksdb::FSWritableFile> writer;
    Require(OpenWriter(catalog, {1, 1}, {}, &writer).ok(), "open");
    trace.wrong_offset = malformed;
    trace.append_status = malformed ? KYTESTORE_OK : KYTESTORE_OUTCOME_UNKNOWN;
    auto s = writer->Append("record", {}, nullptr);
    Require(malformed ? s.IsCorruption() : s.IsIOError(), "receipt failure");
    Require(!writer->Append("record", {}, nullptr).ok() && !writer->Flush({}, nullptr).ok() &&
                !writer->Sync({}, nullptr).ok() && !writer->Close({}, nullptr).ok(),
            "poisoned writer");
    Require(trace.appends == 1 && trace.syncs == 1 && trace.closes == 0, "ambiguous record replayed or published");
  }
}

static void ReaderBoundaries() {
  trace = {};
  Catalog catalog;
  std::unique_ptr<rocksdb::FSRandomAccessFile> reader;
  Require(OpenRandom(catalog, {1, 2}, &reader).ok(), "open reader");
  std::vector<rocksdb::FSReadRequest> req(130);
  std::vector<char> data(req.size(), 'X');
  for (size_t i = 0; i < req.size(); ++i) {
    req[i].offset = i;
    req[i].len = 1;
    req[i].scratch = &data[i];
  }
  req[129].offset = 300;
  Require(reader->MultiRead(req.data(), req.size(), {}, nullptr).ok(), "batched read");
  Require(trace.batches == std::vector<size_t>{128, 2}, "batch split");
  Require(req[13].status.IsCorruption() && req[13].result.empty(), "failed range");
  Require(req[129].status.ok() && req[129].result.empty(), "read beyond EOF");
  Require(req[128].status.ok() && req[128].result.ToString() == "R", "successful neighbouring range");
  trace.batches.clear();
  trace.reject_batch = 2;
  std::fill(data.begin(), data.end(), 'X');
  Require(reader->MultiRead(req.data(), req.size(), {}, nullptr).ok(), "late rejection hid completed reads");
  Require(trace.batches == std::vector<size_t>{128, 2}, "unexpected retry of rejected batch");
  Require(req[13].status.IsCorruption() && req[13].result.empty(), "lost earlier checksum error");
  Require(req[127].status.ok() && req[127].result.ToString() == "R", "lost earlier successful read");
  for (size_t i : {128, 129}) {
    Require(req[i].status.IsInvalidArgument() && req[i].result.empty() && data[i] == 'X', "stale rejected range");
  }
  trace.batches.clear();
  trace.reject_batch = 1;
  Require(reader->MultiRead(req.data(), 1, {}, nullptr).IsInvalidArgument(), "admission failure");

  std::unique_ptr<rocksdb::FSSequentialFile> sequence;
  Require(OpenSequential(catalog, {1, 2}, &sequence).ok(), "open sequential reader");
  Require(sequence->Skip(UINT64_MAX).ok(), "skip past EOF");
  rocksdb::Slice result;
  Require(sequence->Read(1, {}, &result, data.data(), nullptr).ok() && result.empty(), "skip stops at EOF");
}
static void SecondaryWalReplay() {
  trace = {};
  Catalog catalog;
  auto wal = std::make_shared<SecondaryWal>();
  std::unique_ptr<rocksdb::FSSequentialFile> first, second;
  std::array<char, 16> data{};
  rocksdb::Slice bytes;
  rocksdb::IOOptions options;
  options.timeout = std::chrono::milliseconds(200);
  auto read = [&](auto& file) { return file->Read(data.size(), options, &bytes, data.data(), nullptr); };
  {
    SecondaryWal::Replay open(*wal, SecondaryWal::Phase::Open);
    Require(wal->Replaying() && !wal->CanRetry(), "opening phase");
    Require(OpenSequential(catalog, {1, 1}, &first, wal).ok(), "open WAL");
    Require(read(first).ok() && bytes.size() == data.size() && trace.offsets.size() == 1, "healthy WAL read");
    Require(open.Result({}).ok(), "healthy open failed");
  }
  Require(!wal->Replaying(), "replay outlived open");
  {
    SecondaryWal::Replay replay(*wal, SecondaryWal::Phase::CatchUp);
    std::thread observer([&] { Require(!wal->Replaying() && !wal->CanRetry(), "unrelated inspector joined replay"); });
    observer.join();
    trace.timeouts = 1;
    Require(read(first).ok() && bytes.size() == data.size(), "one timeout should recover");
    Require(trace.offsets == std::vector<uint64_t>{0, 16, 16}, "WAL retry moved the offset");
    Require(trace.budgets[1] == 200 && trace.budgets[2] > 0 && trace.budgets[2] <= 200, "retry reset the budget");
    Require(replay.Result({}).ok(), "transient failure latched");
  }
  {
    SecondaryWal::Replay replay(*wal, SecondaryWal::Phase::CatchUp);
    trace.timeouts = 3;
    Require(read(first).IsIOError() && bytes.empty() && trace.timeouts == 1, "more than one retry");
    Require(trace.offsets[3] == 32 && trace.offsets[4] == 32, "retried at another offset");
    Require(replay.Result({}).IsIOError(), "hidden terminal failure");
    Require(replay.Result(rocksdb::Status::Corruption("MANIFEST")).IsCorruption(), "lost native error");
  }
  {
    SecondaryWal::Replay replay(*wal, SecondaryWal::Phase::CatchUp);
    Require(replay.Result({}).IsIOError(), "old reader still failed");
    Require(OpenSequential(catalog, {1, 2}, &second, wal).ok(), "open second WAL");
    trace.partial = 1;
    const auto attempts = trace.offsets.size();
    Require(read(second).IsIOError() && trace.offsets.size() == attempts + 1, "retried a partial result");
    first.reset();
  }
  {
    SecondaryWal::Replay replay(*wal, SecondaryWal::Phase::CatchUp);
    Require(replay.Result({}).IsIOError(), "retiring one reader cleared the other");
    second.reset();
    Require(replay.Result({}).ok(), "obsolete reader blocked recovery");
  }
}

static void SecondaryWalBoundaries() {
  trace = {};
  Catalog catalog;
  auto wal = std::make_shared<SecondaryWal>();
  std::unique_ptr<rocksdb::FSSequentialFile> file;
  std::array<char, 8> data{};
  rocksdb::Slice bytes;
  auto read = [&](const rocksdb::IOOptions& options = {}) {
    return file->Read(data.size(), options, &bytes, data.data(), nullptr);
  };
  {
    SecondaryWal::Replay open(*wal, SecondaryWal::Phase::Open);
    Require(OpenSequential(catalog, {1, 1}, &file, wal).ok(), "open WAL");
    trace.timeouts = 1;
    Require(read().IsIOError() && trace.offsets.size() == 1, "initial read was retried");
    file.reset();
    Require(open.Result({}).IsIOError(), "reader destruction masked an error during open");
  }
  {
    SecondaryWal::Replay replay(*wal, SecondaryWal::Phase::CatchUp);
    Require(OpenSequential(catalog, {1, 2}, &file, wal).ok(), "open next WAL");
    rocksdb::IOOptions short_read;
    short_read.timeout = std::chrono::microseconds(999);
    Require(read(short_read).IsIOError() && trace.offsets.size() == 1, "zero budget selected SDK default");
    file.reset();
  }
  {
    SecondaryWal::Replay replay(*wal, SecondaryWal::Phase::CatchUp);
    Require(OpenSequential(catalog, {1, 6}, &file, wal).ok(), "open slow WAL");
    trace.exhaust_budget = true;
    trace.timeouts = 1;
    rocksdb::IOOptions slow;
    slow.timeout = std::chrono::milliseconds(2);
    Require(read(slow).IsIOError() && trace.offsets.size() == 2 && trace.budgets.back() == 2, "retry after deadline");
    file.reset();
    trace = {};
  }
  {
    SecondaryWal::Replay replay(*wal, SecondaryWal::Phase::CatchUp);
    Require(OpenSequential(catalog, {1, 3}, &file, wal).ok(), "open clean WAL");
    Require(file->Skip(256).ok() && read().ok() && bytes.empty(), "normal EOF failed");
    Require(replay.Result({}).ok() && trace.offsets.size() == 1, "retried or latched normal EOF");
    Require(OpenSequential(catalog, {1, 4}, &file).ok(), "open ordinary file");
    trace.timeouts = 1;
    Require(read().IsIOError() && trace.offsets.size() == 2 && replay.Result({}).ok(), "ordinary file affected WAL");
    Require(OpenSequential(catalog, {1, 5}, &file, wal).ok() && file->Skip(13).ok(), "position WAL");
    Require(read().IsCorruption() && trace.offsets.size() == 3 && replay.Result({}).IsCorruption(), "CRC was retried");
  }
}
}  // namespace kytestore_rocksdb::test

int main() {
  kytestore_rocksdb::OpenOptions options;
  options.mode = kytestore_rocksdb::Mode::Primary;
  const auto config = kytestore_rocksdb::ConfigJson(options, 1024);
  if (config.find(R"("name":"namespace-id","value":"1")") == config.npos ||
      config.find(R"("name":"manifest-roll-bytes","value":"1024")") == config.npos ||
      config.find(R"("name":"mode","value":"primary")") == config.npos)
    throw std::runtime_error("incorrect configuration snapshot");
  kytestore_rocksdb::test::WriterFailures();
  kytestore_rocksdb::test::ReaderBoundaries();
  kytestore_rocksdb::test::SecondaryWalReplay();
  kytestore_rocksdb::test::SecondaryWalBoundaries();
}
