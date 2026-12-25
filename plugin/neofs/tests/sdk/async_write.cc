#include <chrono>
#include <future>
#include <stdexcept>

#include "../check.h"
#include "components/runtime_loop.h"
#include "components/timed_worker.h"
#include "resources.h"
#include "runtime.h"
#include "sdk/io/blob_io.h"
#include "sdk/io/publish_window.h"
#include "sdk/io/write_prefix.h"
#include "sdk/io/write_queue.h"

namespace neofs::test {
using namespace std::chrono_literals;
using sdk::internal::PendingWrites;
using sdk::internal::WriteQueue;

static void AlignedWritePrefix() {
  using sdk::internal::WritePrefix;
  struct Job {
    Request req{Op::PWrite};
    size_t blocks = 16;
  };
  constexpr auto segment = 256 * direct::AlignedBatch::kStride;
  std::array<Job, 5> rows;
  std::array<Job*, 5> queue;
  for (size_t i = 0; i < rows.size(); ++i) {
    queue[i] = &rows[i];
    auto& r = rows[i].req;
    r.direct = true;
    r.token = kSingleWriterToken | 1;
    r.destination = i * (64 << 10);
    r.data.resize(64 << 10);
  }
  CHECK(WritePrefix(queue, segment) == 4);
  CHECK(WritePrefix(queue, 47 * direct::AlignedBatch::kStride) == 2);
  auto& third = rows[2].req;
  third.destination = kMaxFileBytes;
  CHECK(WritePrefix(queue, segment) == 2);
  third.parent++;
  CHECK(WritePrefix(queue, segment) == 4);
  rows[0].req.destination = 80 << 10;
  CHECK(WritePrefix(queue, segment) == 1);
  rows[0].req.destination = 0;
  rows[1].blocks = 0;
  CHECK(WritePrefix(queue, segment) == 1);
  rows[0].blocks = 0;
  CHECK(WritePrefix(queue, segment) == 1);
  for (auto& row : rows) row.req.data.resize(kMaxFileBytes);
  CHECK(WritePrefix(queue, segment) == 2);
  rows[1].req.destination++;
  CHECK(WritePrefix(queue, segment) == 1);
}

// Exercise the same selection used under BatchQueue's scheduling mutex.
// Other shards can interleave. A pending or rejected receipt, a hole or a
// stream change terminates the prefix without skipping later work.
static void PublicationPrefix() {
  struct Receipt {
    uint64_t end;
    bool Confirmed(uint64_t expected) const { return end == expected; }
  };
  struct Flight {
    direct::AlignedBatch batch;
    Receipt sync;
  };
  struct Delivery {
    uint16_t key;
    Flight* flight;
  };
  Flight a{}, b{}, c{};
  uint64_t start = 0;
  for (auto* f : {&a, &b, &c}) {
    f->batch.id = {1, 2};
    f->batch.begin = start;
    f->batch.blocks.resize(2);
    f->sync.end = start = f->batch.End();
  }
  std::array<Delivery, 4> queue{{{0, &a}, {1, &a}, {0, &b}, {0, &c}}};
  auto count = [&] { return sdk::internal::ConfirmedPrefix(queue.begin(), queue.end()); };
  CHECK(count() == 3);
  a.sync.end = 0;
  CHECK(count() == 1);
  a.sync.end = a.batch.End();
  b.sync.end++;
  CHECK(count() == 1);
  b.sync.end--;
  b.batch.begin++;
  CHECK(count() == 1);
  b.batch.begin--;
  c.batch.id.low++;
  CHECK(count() == 2);
  c.batch.id.low--;
  c.batch.blocks.resize(direct::AlignedBatch::kPublishBlocks - 4);
  c.sync.end = c.batch.End();
  CHECK(count() == 3);
  c.batch.blocks.emplace_back();
  c.sync.end = c.batch.End();
  CHECK(count() == 2);

  // Four full, confirmed flights can share a receipt. Never wait for a
  // fifth, skip an unconfirmed middle flight or cross a stream rotation.
  using Batch = direct::AlignedBatch;
  static_assert(Batch::kBurstBlocks == 256 && Batch::kPublishBlocks == 1024);
  using sdk::internal::PublicationFull;
  constexpr uint64_t origin = 97 * Batch::kStride;
  constexpr uint64_t end = origin + 2 * Batch::kPublishBlocks * Batch::kStride;
  // The limit applies to the span, not the absolute Blob offset. Two
  // large syncs can fill it, as can eight single-block receipts.
  static_assert(!PublicationFull(2, origin, end));
  static_assert(PublicationFull(2, origin, end + Batch::kStride));
  static_assert(PublicationFull(8, origin, origin + 9 * Batch::kStride));
  static_assert(!PublicationFull(7, origin, origin + 8 * Batch::kStride));
  // Collecting one short receipt can still leave no room for a burst.
  constexpr uint64_t next = end + 2 * Batch::kStride;
  static_assert(PublicationFull(3, origin + Batch::kStride, next));
  static_assert(!PublicationFull(2, origin + 2 * Batch::kStride, next));
  std::array<Flight, 5> full{};
  std::array<Delivery, 5> ordered{};
  uint64_t offset = 0;
  for (size_t i = 0; i < full.size(); ++i) {
    auto& flight = full[i];
    ordered[i] = {1, &flight};
    flight.batch.id = {1, 7};
    flight.batch.begin = offset;
    flight.batch.blocks.resize(Batch::kBurstBlocks);
    flight.sync.end = offset = flight.batch.End();
  }
  auto prefix = [&] { return sdk::internal::ConfirmedPrefix(ordered.begin(), ordered.end()); };
  CHECK(prefix() == 4);
  full[2].sync.end = 0;
  CHECK(prefix() == 2);
  full[2].sync.end = full[2].batch.End();
  full[3].batch.id.low++;
  CHECK(prefix() == 3);
}

// Complete in reverse order. The submitter must issue the whole window
// before waiting, drain accepted outputs on refusal, and never retry a suffix.
static void ClosedCachedWriter() {
  using namespace sdk::internal;
  const std::string_view slice[] = {"-after"};
  size_t calls = 0;
  auto send = [&](uint64_t begin, bool retry) {
    auto s = AppendOrdered(begin, slice, [&](auto bytes, auto& result, auto& callback) {
      if (!calls++) {
        callback.Done(Error(KYTESTORE_CLOSED));
      } else {
        result.offset = begin;
        result.length = bytes.size();
        callback.Done({});
      }
      return Status{};
    });
    return OrdinaryAppendStatus(std::move(s), begin, retry);
  };
  auto first = send(645289, false);
  CHECK(first.code == KYTESTORE_CONFLICT && first.cause_code == KYTESTORE_CLOSED);
  OK(send(0, true));
  CHECK(calls == 2);
  CHECK(OrdinaryAppendStatus(Error(KYTESTORE_CLOSED), 0, false).code == KYTESTORE_CLOSED);
  CHECK(OrdinaryAppendStatus(Error(KYTESTORE_CLOSED), 36, true).code == KYTESTORE_CLOSED);
  for (auto code : {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_DEADLINE_EXCEEDED, KYTESTORE_IO_TIMEOUT, KYTESTORE_UNAVAILABLE,
                    KYTESTORE_CRC_FAILED, KYTESTORE_NO_SPACE})
    CHECK(OrdinaryAppendStatus(Error(code), 36, false).code == code);
  CHECK(OrdinaryAppendStatus({KYTESTORE_CLOSED, {}, KYTESTORE_IO_ERROR}, 36, false).code == KYTESTORE_CLOSED);
}

static void AppendReceipts() {
  using sdk::internal::AppendOrdered;
  std::array<std::string_view, 4> rows{"a", "bc", "def", "ghij"};
  for (unsigned fault = 0; fault <= 4; ++fault) {
    std::array<kytestore::BlobCompletion*, 4> callbacks{};
    size_t n = 0, end = 0;
    auto s = AppendOrdered(0, rows, [&](auto bytes, auto& out, auto& done) -> Status {
      size_t i = n++;
      CHECK(bytes == rows[i]);
      if (fault == 1 && i == 1) {
        callbacks.front()->Done({});
        return Error(KYTESTORE_BUSY);
      }
      callbacks[i] = &done;
      out.offset = end + (fault == 2 && i == 1);
      out.length = bytes.size() - (fault == 3 && i == 2);
      end += bytes.size();
      if (n == rows.size())
        for (size_t k = n; k-- > 0;) callbacks[k]->Done(fault == 4 && k == 0 ? Error(KYTESTORE_UNAVAILABLE) : Status{});
      return {};
    });
    CHECK(n == (fault == 1 ? 2 : 4));
    CHECK(s.code == (fault ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_OK));
    CHECK(s.cause_code == (fault == 0   ? KYTESTORE_OK
                           : fault == 1 ? KYTESTORE_BUSY
                           : fault == 4 ? KYTESTORE_UNAVAILABLE
                                        : KYTESTORE_OFFSET_MISMATCH));
  }
  int attempts = 0;
  OK(AppendOrdered(0, {rows.data(), 1}, [&](auto, auto& out, auto& done) -> Status {
    if (++attempts == 1) return Error(KYTESTORE_UNAVAILABLE);
    out.offset = 0;
    out.length = 1;
    done.Done({});
    return {};
  }));
  CHECK(attempts == 2);
  // Accepted callbacks can outlive a later submission error.
  auto runtime = OneWorker();
  std::atomic<bool> delivered = false;
  unsigned submitted = 0;
  auto rc = AppendOrdered(100, rows, [&](auto, auto& result, auto& done) -> Status {
    if (++submitted == 2) return Error(KYTESTORE_BUSY);
    return runtime.Post([&](auto code) noexcept {
      CHECK(!code);
      result.offset = 100;
      result.length = 1;
      delivered = true;
      done.Done({});
    });
  });
  CHECK(rc.code == KYTESTORE_OUTCOME_UNKNOWN && rc.cause_code == KYTESTORE_BUSY && delivered);
}

// A CS can cross its write watermark between two ordered appends. The
// caller may retry a rejected window only if nothing was accepted.
static void AppendWatermark() {
  using sdk::internal::AppendOrdered;
  const std::array<std::string_view, 3> rows{"a", "bc", "def"};
  for (size_t fail_at : {0u, 1u, 2u}) {
    size_t submitted = 0;
    uint64_t offset = 101;
    auto status = AppendOrdered(offset, rows, [&](auto bytes, auto& receipt, auto& done) -> Status {
      CHECK(submitted < rows.size() && bytes == rows[submitted]);
      if (submitted++ == fail_at) return Error(KYTESTORE_NO_SPACE);
      receipt.offset = offset;
      receipt.length = bytes.size();
      offset += bytes.size();
      done.Done({});
      return {};
    });
    CHECK(submitted == fail_at + 1);
    CHECK(status.code == (fail_at ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_NO_SPACE));
    if (fail_at) CHECK(status.cause_code == KYTESTORE_NO_SPACE);
  }
  // Preserve an ambiguous completion from Blob, even if later requests
  // complete first. Do not replace the underlying capacity error.
  std::array<kytestore::BlobCompletion*, 3> callbacks{};
  size_t submitted = 0;
  auto status = AppendOrdered(0, rows, [&](auto, auto& receipt, auto& done) -> Status {
    CHECK(submitted < callbacks.size());
    if (!submitted) receipt.length = 1;
    callbacks[submitted++] = &done;
    if (submitted == callbacks.size()) {
      callbacks[2]->Done(Error(KYTESTORE_NO_SPACE));
      callbacks[1]->Done(Status{KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_NO_SPACE});
      callbacks[0]->Done({});
    }
    return {};
  });
  CHECK(submitted == rows.size() && status.code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(status.cause_code == KYTESTORE_NO_SPACE);
}

static ClientStats Limits() {
  ClientStats limits;
  limits.work_bytes = 16 << 20;
  limits.settings.async_write_workers = 2;
  limits.settings.async_write_depth = 64;
  return limits;
}

static void Closed() {
  Client c;
  CHECK(c.PWriteAsync({}, 0, "data").get().code == KYTESTORE_CLOSED);
  Options options;
  options.resources = {4, 128 << 20};
  Resources r;
  OK(SizeResources(options, options.resources, false, r));
  CHECK(r.client.async_write_workers == 2 && r.client.async_write_depth == 256);
  for (auto depth : {0u, 4097u}) {
    options.async_write_depth = depth;
    CHECK(SizeResources(options, options.resources, false, r).code == KYTESTORE_INVALID_ARGUMENT);
  }
  options.async_write_depth = 1;
  OK(SizeResources(options, options.resources, false, r));
  CHECK(r.client.async_write_workers == 1);
  options.async_write_workers = 33;
  CHECK(SizeResources(options, options.resources, false, r).code == KYTESTORE_INVALID_ARGUMENT);
}

// Hold shard zero in an append. Two pending overwrites must stay ordered,
// but an independent shard must finish even when the first queue is full.
static void OrderAndBackpressure() {
  auto limits = Limits();
  limits.settings.async_write_depth = 4;
  OpenToken a{1ull << 16, kSingleWriterToken | 7}, b{(1ull << 16) | 1, kSingleWriterToken | 8};
  auto pending = std::make_shared<PendingWrites>();
  std::promise<void> entered;
  kytestore::BlobSdkEvent release;
  int calls = 0;
  WriteQueue q(OneWorker(), limits, [&](OpenToken file, std::span<const WriteRange> rows) -> Status {
    if (file.token == b.token) return {};
    if (++calls == 1) {
      entered.set_value();
      OK(release.WaitFor(3s));
    } else if (calls == 3) {
      CHECK(rows.size() == 1 && rows[0].offset == 4 && rows[0].data == "patch");
    } else {
      CHECK(rows.size() == 2 && rows[0].offset == 0 && rows[1].offset == 0);
      CHECK(rows[0].data.front() == 'b' && rows[1].data.front() == 'c');
    }
    return {};
  });
  std::string block(kMaxFileBytes, 'a');
  auto first = q.Submit(a, 0, block, pending, {});
  entered.get_future().wait();
  block[0] = 'b';
  auto next = q.Submit(a, 0, block, pending, {});
  block[0] = 'c';
  auto last = q.Submit(a, 0, block, pending, {});
  block[0] = 'd';
  CHECK(next.wait_for(0ms) == std::future_status::timeout);
  OK(q.Submit(b, 0, block, pending, {}).get());
  auto other = q.Submit(a, 4, "patch", pending, {});
  CHECK(q.Submit(a, 8, "x", pending, {}).get().code == KYTESTORE_BUSY);
  auto barrier = std::async(std::launch::async, [pending] { return pending->Wait(); });
  CHECK(barrier.wait_for(0ms) == std::future_status::timeout);
  release.Signal();
  OK(first.get());
  OK(next.get());
  OK(last.get());
  OK(other.get());
  OK(barrier.get());
  CHECK(calls == 3);
  q.Statistics(limits);
  CHECK(limits.async_writes == 5 && limits.write_groups == 4 && limits.write_rejected == 1);
}

// All four consumers can park on one Photon worker. A fifth key must
// wait in the queue, while repeated writes to the first key keep their order.
static void GrowOnDemand() {
  auto limits = Limits();
  limits.settings.async_write_workers = 4;
  auto pending = std::make_shared<PendingWrites>();
  auto runtime = OneWorker();
  std::atomic<unsigned> running{};
  kytestore::BlobSdkEvent release;
  std::array<kytestore::BlobSdkEvent, 4> started;
  std::vector<std::future<Status>> results;
  WriteQueue q(runtime, limits, [&](OpenToken file, std::span<const WriteRange>) -> Status {
    CHECK(runtime.CurrentWorker() == 0);
    auto n = ++running;
    CHECK(n <= 4);
    auto shard = static_cast<uint16_t>(file.inode);
    if (shard < started.size()) started[shard].Signal();
    OK(release.WaitFor(5s));
    --running;
    return {};
  });
  CHECK(q.WorkersStarted() == 0);
  auto push = [&](unsigned shard) {
    results.push_back(q.Submit({(1ull << 16) + shard, kSingleWriterToken | (shard + 1)}, 0, "x", pending, {}));
  };
  for (unsigned shard = 0; shard < started.size(); ++shard) {
    push(shard);
    OK(started[shard].WaitFor(5s));
    if (!shard) push(0);
    CHECK(q.WorkersStarted() == shard + 1);
  }
  push(4);
  CHECK(running == 4 && q.WorkersStarted() == 4 && results.back().wait_for(0ms) == std::future_status::timeout);
  release.Signal();
  for (auto& result : results) OK(result.get());
  OK(pending->Wait());
}

static void Timer() {
  components::TimerQueue<components::RuntimeLoop> worker(2, OneWorker());
  std::promise<void> fired;
  auto done = fired.get_future();
  CHECK(worker.Post([] { CHECK(false); }, 1h));
  CHECK(worker.Post([&] { fired.set_value(); }));
  CHECK(done.wait_for(3s) == std::future_status::ready);
  CHECK(worker.Post([] { CHECK(false); }, 2h));
  CHECK(!worker.Post([] { CHECK(false); }));
  worker.Stop();
  CHECK(!worker.Post([] { CHECK(false); }));
}
// Collect interleaved files without crossing the first partial overwrite.
// An attempted window is never replayed. A preflight refusal falls back
// to separate, ordered calls with independent results.
static void ShardWindow() {
  for (bool decline : {false, true}) {
    auto pending = std::make_shared<PendingWrites>();
    kytestore::BlobSdkEvent entered, release;
    OpenToken a{1ull << 16, kSingleWriterToken | 5}, b{2ull << 16, kSingleWriterToken | 6};
    size_t calls = 0, windows = 0;
    WriteQueue q(
        OneWorker(), Limits(),
        [&](OpenToken file, auto ranges) -> Status {
          ++calls;
          if (calls == 1) {
            entered.Signal();
            OK(release.WaitFor(3s));
          } else if (ranges.front().data.size() == 1)
            CHECK(ranges.front().data == "!" && ranges.size() == 1);
          else {
            CHECK(decline && ranges.size() == 1);
            CHECK(file.inode == (calls % 2 ? b.inode : a.inode));
          }
          return {};
        },
        [&](std::span<const Request> rows) -> std::optional<Status> {
          ++windows;
          CHECK(rows.size() == 4);
          for (size_t i = 0; i < rows.size(); ++i) {
            CHECK(rows[i].parent == (i % 2 ? b.inode : a.inode));
            CHECK(rows[i].Bytes().front() == 'a' + static_cast<int>(i));
          }
          if (decline) return std::nullopt;
          return Error(KYTESTORE_OUTCOME_UNKNOWN);
        });
    auto start = q.Submit(a, 0, "go", pending, {});
    OK(entered.WaitFor(3s));
    std::vector<std::future<Status>> writes;
    for (unsigned i = 0; i < 4; ++i)
      writes.push_back(q.Submit(i % 2 ? b : a, 0, std::string(kMaxRangeBytes, 'a' + i), pending, {}));
    auto last = q.Submit(a, 5, "!", pending, {});
    release.Signal();
    OK(start.get());
    for (auto& w : writes) CHECK(w.get().code == (decline ? KYTESTORE_OK : KYTESTORE_OUTCOME_UNKNOWN));
    OK(last.get());
    CHECK(windows == 1 && calls == (decline ? 6 : 2));
    CHECK(pending->Wait().code == (decline ? KYTESTORE_OK : KYTESTORE_OUTCOME_UNKNOWN));
  }
}

static void DroppedFuture() {
  auto stats = Limits();
  auto pending = std::make_shared<PendingWrites>();
  std::future<Status> last;
  {
    WriteQueue q(OneWorker(), stats,
                 [](OpenToken, std::span<const WriteRange>) -> Status { throw std::runtime_error("lost"); });
    CHECK(q.Submit({}, INT64_MAX, "x", pending, {}).get().code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(q.Submit({}, 0, std::string(kMaxRangeBytes + 1, 'x'), pending, {}).get().code == KYTESTORE_REQUEST_TOO_LARGE);
    q.Submit({}, 0, "unobserved", pending, {});
    last = q.Submit({}, 0, "pending", pending, {});
  }
  CHECK(last.get().code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(pending->Wait().code == KYTESTORE_OUTCOME_UNKNOWN);
  OK(pending->Wait());
  stats.work_bytes = 64;
  WriteQueue full(OneWorker(), stats, [](OpenToken, auto) -> Status {
    CHECK(false);
    return {};
  });
  CHECK(full.Submit({}, 0, "no space", pending, {}).get().code == KYTESTORE_BUSY);
  OK(pending->Wait());
}
}  // namespace neofs::test

int main() {
  neofs::test::AlignedWritePrefix();
  neofs::test::PublicationPrefix();
  neofs::test::ClosedCachedWriter();
  neofs::test::AppendReceipts();
  neofs::test::AppendWatermark();
  neofs::test::ShardWindow();
  neofs::test::Closed();
  neofs::test::Timer();
  neofs::test::GrowOnDemand();
  neofs::test::OrderAndBackpressure();
  neofs::test::DroppedFuture();
}
