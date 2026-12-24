#include "chunkserver/io/batch_reader.h"

#include <cassert>
#include <iostream>

#include "protocol/chunk_format.h"
#include "ut/common/memory_chunk_fs.h"

namespace kytestore::tests::batch_reader {
using namespace kyte::v2::local;
using Range = kytestore::wire::MultiReadFrame::Range;
using Command = std::pair<uint64_t, size_t>;
constexpr size_t k = kPayloadBytes;

class Disk final : public storage_fixture::MemoryFS {
 public:
  size_t limit = 64;                  // Maximum pages per physical submission.
  uint64_t unreadable = UINT64_MAX;   // Return EIO for any command that intersects this physical page.
  Code reject = Code::kOk;            // Error to return before copying pages.
  bool device = false;                // Whether confirmed EIO fences the object on this backend.
  bool busy_once = false;             // Fail only the speculative allocation.
  std::vector<Command> commands;      // Physical page start and page count in submission order.
  std::function<void()> during_read;  // One action during the first submission.
  std::function<void()> during_trim;  // Issue sparse reads under a live Trim guard.
  bool refuse_trim = false;           // Reject Trim after exercising contention in the backend.
  size_t BatchPages() const override { return limit; }
  bool DeviceFailure(Code code) const override { return device && IsDeviceIoError(code); }
  Result AcquireBuffer(uint64_t offset, size_t length, ChunkBuffer& out, IoTrace* trace) override {
    if (std::exchange(busy_once, false)) return {Code::kBusy, {}};
    return ChunkFS::AcquireBuffer(offset, length, out, trace);
  }
  Result ReadPages(ChunkObjectKey id, uint64_t index, std::span<Page> pages, IoTrace* trace,
                   IoDeadline deadline) override {
    commands.emplace_back(index, pages.size());
    if (auto hook = std::exchange(during_read, {})) hook();
    if (reject != Code::kOk) return {reject, {}};
    if (unreadable >= index && unreadable - index < pages.size()) return {Code::kIoError, "page EIO"};
    return ChunkFS::ReadPages(id, index, pages, trace, deadline);
  }
  Result Seal(ChunkObjectKey, uint64_t, uint64_t, uint64_t) override { return {}; }
  Result Trim(ChunkObjectKey id, uint64_t offset, uint64_t length) override {
    if (auto hook = std::exchange(during_trim, {})) hook();
    if (refuse_trim) return {Code::kUnsupported, "injected backend refusal"};
    for (size_t i = 0; i < length; i += kPageBytes) chunks.at(id).at((offset + i) / kPageBytes) = {};
    return {};
  }
};

class Fixture {
 public:
  Disk disk;                    // Backend retaining original pages for fault injection.
  LocalChunkStore store{disk};  // Owner of the test Chunk.
  uint64_t uid = 0;             // Required incarnation of Chunk 1.
  std::string data;             // Deterministic oracle for every returned slice.
  explicit Fixture(size_t n = 12 * k) : data(n, '\0') {
    for (size_t i = 0; i < n; ++i) data[i] = char((31 * i + i / k) % 251);
    assert(store.Create(1, {}, &uid).ok());
    assert(store.Append(1, uid, 0, data).ok());
    disk.commands.clear();
  }
  Page& At(size_t i) { return disk.chunks.begin()->second.at(i); }
  void Run(BatchReader& batch, std::span<const Range> ranges, ReadMergeOptions options = {}, IoDeadline deadline = {}) {
    assert(batch.Prepare(store, 1, uid, ranges, options, nullptr, deadline).ok());
    for (size_t job = 0; job < batch.Jobs(); ++job) batch.Execute(job);
    batch.Finish();
    for (size_t i = 0; i < ranges.size(); ++i) {
      if (batch.Status(i) != Code::kOk) continue;
      std::string output;
      for (size_t j = 0; j < batch.Pages(i); ++j) output += batch.Payload(i, j);
      assert(output == data.substr(ranges[i].offset, ranges[i].length));
    }
  }
};

static void SharedBoundary() {
  Fixture f;
  const Range ranges[] = {{2, 3}, {k - 1, 2}, {k + 9, 7}, {2 * k, 5}};
  BatchReader batch;
  f.Run(batch, ranges);
  for (size_t i = 0; i < std::size(ranges); ++i) assert(batch.Status(i) == Code::kOk);
  assert(f.disk.commands == std::vector<Command>({{0, 3}}));
  assert(batch.Counters().shared_pages == 2 && batch.Counters().saved_ios == 3);
  assert(batch.Payload(0, 0).data() + k - 3 == batch.Payload(1, 0).data());
  f.At(1)[kHeaderBytes] ^= std::byte{1};
  BatchReader damaged;
  f.Run(damaged, ranges);
  assert(damaged.Status(0) == Code::kOk && damaged.Status(3) == Code::kOk);
  assert(damaged.Status(1) == Code::kCrcFailed && damaged.Status(2) == Code::kCrcFailed);
  // A subsequent read on a fenced replica still uses its individual readable-page checks.
  BatchReader retry;
  f.Run(retry, ranges);
  assert(retry.Counters().saved_ios == 0 && retry.Status(0) == Code::kOk && retry.Status(1) == Code::kCrcFailed);
}

constexpr Range kGap[] = {{9, 2 * k - 10}, {3 * k + 1, 2 * k - 3}};
static void HolesAndRetry() {
  Fixture f;
  f.disk.device = true;
  f.At(2)[kHeaderBytes] ^= std::byte{1};
  BatchReader batch;
  f.Run(batch, kGap);
  assert(batch.Status(0) == Code::kOk && batch.Status(1) == Code::kOk);
  assert(batch.Counters().hole_pages == 1 && f.disk.commands == std::vector<Command>({{0, 5}}));
  f.disk.commands.clear();
  f.disk.unreadable = 2;
  BatchReader retry;
  f.Run(retry, kGap);
  assert(retry.Status(0) == Code::kOk && retry.Status(1) == Code::kOk);
  assert(retry.Counters().split_retries == 1);
  assert(f.disk.commands == std::vector<Command>({{0, 5}, {0, 2}, {3, 2}}));
  assert(f.store.Append(1, f.uid, f.data.size(), "ok").ok());
  f.disk.device = false;
  f.disk.unreadable = 3;
  f.disk.commands.clear();
  const Range separate[] = {kGap[0], kGap[1], {9 * k, k}};
  BatchReader partial;
  f.Run(partial, separate);
  assert(partial.Status(0) == Code::kOk && partial.Status(1) == Code::kIoError && partial.Status(2) == Code::kOk);
  assert(f.disk.commands == std::vector<Command>({{0, 5}, {0, 2}, {3, 2}, {9, 1}}));
  for (Code code : {Code::kBusy, Code::kIoTimeout, Code::kDeadlineExceeded, Code::kOutOfMemory}) {
    f.disk.commands.clear();
    f.disk.reject = code;
    BatchReader error;
    f.Run(error, kGap);
    assert(error.Status(0) == code && error.Status(1) == code);
    assert(!error.Counters().split_retries && f.disk.commands.size() == 1);
  }
}

static void SharedPageRetry() {
  // Page 0 belongs only to the first range. If it fails, page 1 must still serve the second range.
  Fixture f;
  f.disk.unreadable = 0;
  const Range ranges[] = {{0, k + 1}, {k + 1, k}};
  BatchReader batch;
  f.Run(batch, ranges);
  assert(batch.Status(0) == Code::kIoError && batch.Status(1) == Code::kOk);
  assert(f.disk.commands == std::vector<Command>({{0, 3}, {0, 1}, {1, 1}, {2, 1}}));
  assert(batch.Counters().split_retries == 1);
}

static void BoundsAndFallback() {
  Fixture f;
  for (ReadMergeOptions options :
       {ReadMergeOptions{0}, ReadMergeOptions{4 * kPageBytes}, ReadMergeOptions{64 * kPageBytes, 19},
        ReadMergeOptions{64 * kPageBytes, 20, 1}, ReadMergeOptions{64 * kPageBytes, 0}}) {
    f.disk.commands.clear();
    BatchReader batch;
    f.Run(batch, kGap, options);
    assert(batch.Status(0) == Code::kOk && batch.Status(1) == Code::kOk);
    assert(f.disk.commands == std::vector<Command>({{0, 2}, {3, 2}}));
  }
  f.disk.commands.clear();
  f.disk.busy_once = true;
  BatchReader fallback;
  f.Run(fallback, kGap);
  assert(!fallback.Counters().hole_pages && f.disk.commands == std::vector<Command>({{0, 2}, {3, 2}}));
  f.disk.commands.clear();
  BatchReader wrong_uid;
  assert(wrong_uid.Prepare(f.store, 1, f.uid + 1, kGap, {}, nullptr, {}).ok());
  assert(!wrong_uid.Jobs() && wrong_uid.Status(0) == Code::kConflict && wrong_uid.Status(1) == Code::kConflict);
  BatchReader expired;
  f.Run(expired, kGap, {}, IoDeadline::Until(0));
  assert(expired.Status(0) == Code::kDeadlineExceeded && expired.Status(1) == Code::kDeadlineExceeded);
  assert(f.disk.commands.empty());
}

static void SnapshotAndTrim() {
  Fixture f(8 * k + 13);
  const Range items[] = {kGap[0], kGap[1], {8 * k, 13}, {11 * k, 3}};
  f.disk.during_read = [&] { assert(f.store.Append(1, f.uid, f.data.size(), "extra").ok()); };
  BatchReader batch;
  f.Run(batch, items);
  assert(batch.Status(0) == Code::kOk && batch.Status(1) == Code::kOk && batch.Status(2) == Code::kOk);
  assert(batch.Status(3) == Code::kReadPastEnd && batch.Counters().saved_ios == 1);
  struct Journal final : ChunkLifecycle {
    Result Persist(uint64_t, ChunkState& state) override {
      ++state.chunk_journal_sn;
      return {};
    }
  } journal;
  f.store.SetLifecycle(&journal);
  assert(f.store.Seal(1, f.uid, 1234).ok());
  f.disk.during_read = [&] { assert(f.store.Trim(1, f.uid, 2 * k, k).code == Code::kConflict); };
  BatchReader pinned;
  f.Run(pinned, kGap);
  assert(pinned.Status(0) == Code::kOk && pinned.Status(1) == Code::kOk);
  const auto aborted = f.store.GetTrimReadMetrics();
  assert(aborted.guards == 1 && !aborted.active && !aborted.blocked_ranges && aborted.guard_us == aborted.drain_us);
  f.disk.during_trim = [&] {
    // Adjacent intervals qualify for a single lookup, while independent reads each call Load.
    const Range ranges[] = {{0, k}, {k, k}, {3 * k, k}};
    for (bool merge : {true, false}) {
      BatchReader busy;
      ReadMergeOptions options;
      if (!merge) options.max_bytes = 0;
      f.Run(busy, ranges, options);
      for (size_t i = 0; i < std::size(ranges); ++i) assert(busy.Status(i) == Code::kBusy);
      assert(f.store.GetTrimReadMetrics().blocked_ranges == (merge ? 3 : 6));
    }
  };
  assert(f.store.Trim(1, f.uid, 2 * k, k).ok());
  const auto completed = f.store.GetTrimReadMetrics();
  assert(completed.guards == 2 && completed.blocked_ranges == 6 && completed.contended.count == 1);
  f.disk.refuse_trim = true;
  f.disk.during_trim = [&] {
    std::string out;
    assert(f.store.Read(1, 0, 1, out).code == Code::kBusy);
  };
  assert(f.store.Trim(1, f.uid, 2 * k, k).code == Code::kUnsupported);
  const auto refused = f.store.GetTrimReadMetrics();
  assert(!refused.active && !refused.oldest_us && refused.guards == 3);
  assert(refused.blocked_ranges == 7 && refused.contended.count == 2 && refused.drain_us == aborted.drain_us);
  BatchReader trimmed;
  f.Run(trimmed, kGap);
  assert(trimmed.Status(0) == Code::kOk && trimmed.Status(1) == Code::kOk);
  const Range discarded[] = {{k, k}, {2 * k, k}, {3 * k, k}};
  BatchReader requested;
  f.Run(requested, discarded);
  assert(requested.Status(0) == Code::kOk && requested.Status(1) != Code::kOk && requested.Status(2) == Code::kOk);
  ChunkState state;
  assert(f.store.Stat(1, state).ok() && state.status == ChunkStatus::Sealed);
}

static void SequenceBoundaries() {
  Fixture f;
  ChunkFormat::EncodePage(1, f.uid, 1, k, UINT64_MAX, f.At(1));
  const Range adjacent[] = {{0, 2 * k}, {2 * k, k}};
  BatchReader separate;
  f.Run(separate, adjacent);
  assert(separate.Jobs() == 1 && separate.Status(0) == Code::kOk && separate.Status(1) == Code::kOk);
  f.disk.limit = 2;
  // Page 1 now has a greater SN than page 2. These now belong to the same range across two commands.
  const Range across[] = {{0, 1}, {1, 3 * k - 1}, {3 * k, k}};
  BatchReader together;
  f.Run(together, across);
  assert(together.Jobs() == 2 && together.Status(0) == Code::kOk && together.Status(1) == Code::kInvalidPage);
}

int Entry(int, char**) {
  SharedBoundary();
  HolesAndRetry();
  SharedPageRetry();
  BoundsAndFallback();
  SnapshotAndTrim();
  SequenceBoundaries();
  std::cout << "PASS historical page sharing, sparse IO isolation, tail pins, trim and sequence boundaries\n";
  return 0;
}
}  // namespace kytestore::tests::batch_reader
