#include <algorithm>
#include <atomic>
#include <barrier>
#include <numeric>
#include <random>
#include <thread>

#include "memory.h"
#include "sdk/runtime.h"
#include "storage/reads.h"
#include "storage/renewal.h"

namespace neofs::test {
static void SerializationRetry() {
  const Status aborted{KYTESTORE_BUSY, {}, KYTESTORE_CONFLICT};
  unsigned attempts = 0;
  uint64_t delay = 0;
  auto wait = [&](uint64_t ms) { delay += ms; };
  OK(RetryLeaseTransaction(8, wait, [&] { return ++attempts < 3 ? aborted : Status{}; }));
  CHECK(attempts == 3 && delay == 32);
  attempts = delay = 0;
  auto s = RetryLeaseTransaction(7, wait, [&] {
    ++attempts;
    return aborted;
  });
  CHECK(s.code == KYTESTORE_BUSY && s.cause_code == KYTESTORE_CONFLICT && attempts == 4 && delay == 70);
  for (auto status : {Error(KYTESTORE_BUSY), Error(KYTESTORE_CONFLICT), Error(KYTESTORE_DEADLINE_EXCEEDED),
                      Status{KYTESTORE_OUTCOME_UNKNOWN, {}, KYTESTORE_CONFLICT}}) {
    attempts = delay = 0;
    auto result = RetryLeaseTransaction(13, wait, [&] {
      ++attempts;
      return status;
    });
    CHECK(attempts == 1 && !delay && result.code == status.code);
  }
}
// Adapt scripted single-row RPCs to the same batch deadline and per-row validation as NM.
static Renewal RenewGrant(const kytestore_lease_state_t& grant, int64_t expires, uint32_t ttl_ms, auto now, auto wait,
                          auto renew) {
  kytestore_lease_renewal_result_t row{};
  auto result = RenewBefore(grant.owner, expires, ttl_ms, now, wait, [&] {
    row.state = grant;
    return renew(row.state);
  });
  if (!result.code) {
    result.code = RenewalStatus(grant, row);
    if (result.code) result.deadline = 0;
  }
  return result;
}
static void RenewalBackoff() {
  kytestore_lease_state_t grant{};
  grant.owner = 7;
  grant.fence = 9;
  int64_t clock = 0;
  auto run = [&](int64_t expires, auto action) {
    clock = 0;
    return RenewGrant(
        grant, expires, 3000, [&] { return clock; },
        [&](int64_t delay) {
          clock += delay;
          return true;
        },
        action);
  };
  auto busy = [](auto&) { return Error(KYTESTORE_BUSY); };
  auto result = run(200, [&](auto& state) {
    CHECK(state.owner == 7 && state.fence == 9);
    if (clock < 30) return busy(state);
    clock += 4;
    return Status{};
  });
  CHECK(result.code == KYTESTORE_OK && result.attempts == 3 && result.deadline == 3030);
  // A contended ingest run exhausted four attempts well before the old lease expired.
  result = run(200, [&](auto& state) {
    CHECK(state.owner == 7 && state.fence == 9);
    if (clock >= 150) return Status{};
    ++state.fence;  // A BUSY reply cannot change the identity of the next request.
    return busy(state);
  });
  CHECK(result.code == KYTESTORE_OK && result.attempts == 5 && result.deadline == 3150);
  result = run(200, busy);
  CHECK(result.code == KYTESTORE_BUSY && result.attempts == 5 && !result.deadline && clock == 150);
  result = run(10000, busy);
  CHECK(result.code == KYTESTORE_BUSY && !result.deadline && clock >= 9750 && clock < 10000 && result.attempts < 50);
  clock = 0;
  result = RenewGrant(
      grant, 200, 3000, [&] { return clock; }, [](int64_t) { return false; }, busy);
  CHECK(result.code == KYTESTORE_UNAVAILABLE && result.attempts == 1 && !result.deadline);
  result = run(200, [&](auto& state) {
    if (clock < 150) return busy(state);
    clock = 200;
    return Status{};
  });
  CHECK(result.code == KYTESTORE_UNAVAILABLE && result.attempts == 5 && !result.deadline);
  result = run(10, busy);
  CHECK(result.attempts == 1 && !result.deadline && !clock);
  result = run(0, busy);
  CHECK(!result.attempts && !result.deadline);
  for (auto code : {KYTESTORE_CONFLICT, KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_UNAVAILABLE}) {
    result = run(200, [&](auto&) { return Error(code); });
    CHECK(result.code == code && result.attempts == 1 && !result.deadline);
  }
  result = run(200, [&](auto& state) {
    if (!clock) return busy(state);
    ++state.fence;
    return Status{};
  });
  CHECK(result.code == KYTESTORE_CONFLICT && result.attempts == 2 && !result.deadline);
  result = run(200, [&](auto&) {
    clock = 200;
    return Status{};
  });
  CHECK(result.code == KYTESTORE_UNAVAILABLE && !result.deadline);
  result = RenewGrant(
      grant, 240, 3000, [&] { return clock; },
      [&](int64_t) {
        clock = 250;
        return true;
      },
      busy);
  CHECK(result.attempts == 1 && !result.deadline);
}

// The barrier makes overlap observable independently of elapsed time or scheduler order.
class SynchronizedSegment final : public Segment {
 public:
  explicit SynchronizedSegment(uint64_t id) : id_(id) {}
  SegmentId Id() const override { return {1, id_}; }
  uint64_t Size() const override { return 32; }
  Status Append(std::string_view) override { return Error(KYTESTORE_INTERNAL); }
  Status Sync() override { return Error(KYTESTORE_INTERNAL); }
  Status ReadOnce(uint64_t, size_t length, std::string& out) override {
    ++calls;
    thread = std::this_thread::get_id();
    if (before) before();
    if (failure) return Error(failure);
    out.assign(length, static_cast<char>(id_));
    return {};
  }
  unsigned calls = 0;                         // Calls completed on this handle, checked only after join.
  std::function<void()> before;               // Optional gate for measuring overlap before completion.
  std::thread::id thread;                     // Last executing worker.
  kytestore_status_t failure = KYTESTORE_OK;  // Per-segment injected error.
 private:
  uint64_t id_;  // Unique object number.
};

// Park every helper in the first shard. Concurrent owners must finish on
// their callers using the same process-wide limit, even when remounted.
static void SharedJournalWorkers() {
  using namespace std::chrono_literals;
  auto runtime = OneWorker();
  components::Fanout helpers(runtime);
  constexpr unsigned shards = 16;
  constexpr unsigned lanes = 4;
  kytestore::BlobSdkEvent parked, resume;
  std::atomic<unsigned> arrived{0};
  auto read = [&](unsigned shard, bool hold) {
    Config c;
    c.options.shard_count = shards;
    c.shard = shard;
    c.read_parallelism = lanes;
    Memory backend;
    Journal journal(c, backend, helpers);
    std::map<SegmentId, Segment*> data;
    std::vector<SynchronizedSegment> handles;
    std::vector<ContentRead> requests;
    std::array<std::string, lanes> out;
    auto caller = std::this_thread::get_id();
    handles.reserve(lanes);
    for (unsigned i = 0; i < lanes; ++i) {
      auto& handle = handles.emplace_back(shard * lanes + i + 1);
      handle.before = [&] {
        if (!hold) {
          CHECK(caller == std::this_thread::get_id());
          return;
        }
        if (caller != std::this_thread::get_id()) CHECK(runtime.CurrentWorker() == 0);
        if (++arrived == lanes) parked.Signal();
        OK(resume.WaitFor(10s));
      };
      requests.push_back({{handle.Id(), 0, 4}, &out[i]});
      data.emplace(handle.Id(), &handle);
    }
    OK(journal.ReadContents(requests, data));
    for (unsigned i = 0; i < lanes; ++i) {
      CHECK(out[i] == std::string(4, char(shard * lanes + i + 1)));
      CHECK(handles[i].calls == 1);
    }
  };
  std::thread first(read, 0, true);
  OK(parked.WaitFor(5s));
  std::vector<std::thread> callers;
  for (unsigned id = 1; id < shards; ++id)
    callers.emplace_back([&, id] {
      for (unsigned pass = 0; pass < 4; ++pass) read(id, false);
    });
  for (auto& caller : callers) caller.join();
  kytestore::BlobSdkRuntime::Stats stats{};
  OK(runtime.GetStats(stats));
  CHECK(stats.plugin_tasks == lanes - 1 && !stats.plugin_completed && !stats.plugin_rejected);
  resume.Signal();
  first.join();
  // A replacement owner reuses all slots. One Photon worker must advance
  // all three helpers while the caller holds its own read.
  arrived = 0;
  parked = {};
  resume = {};
  std::thread replacement(read, shards - 1, true);
  OK(parked.WaitFor(5s));
  resume.Signal();
  replacement.join();
}

static void ParallelSegments() {
  std::barrier barrier(2);
  components::Fanout pool(OneWorker());
  SynchronizedSegment left(1), right(2);
  left.before = right.before = [&] { barrier.arrive_and_wait(); };
  SegmentRead reads[] = {SegmentRead(left), SegmentRead(right)};
  for (auto& read : reads) read.ranges.push_back({0, 4, nullptr});
  OK(ReadSegments(pool, 2, reads));
  CHECK(left.thread != right.thread && left.calls == 1 && right.calls == 1);
  CHECK(reads[0].buffers[0] == std::string(4, char(1)) && reads[1].buffers[0] == std::string(4, char(2)));
  left.before = right.before = {};
  SegmentRead duplicate[] = {SegmentRead(left), SegmentRead(left)};
  CHECK(ReadSegments(pool, 2, duplicate).code == KYTESTORE_INTERNAL && left.calls == 1);
  left.failure = KYTESTORE_IO_ERROR;
  right.failure = KYTESTORE_NOT_FOUND;
  CHECK(ReadSegments(pool, 2, reads).code == KYTESTORE_CORRUPTION);
  CHECK(left.calls == 2 && right.calls == 2);
  left.failure = right.failure = KYTESTORE_OK;
  OK(ReadSegments(pool, 1, reads));
  CHECK(left.thread == right.thread && left.thread == std::this_thread::get_id());
}

// Cache entries include the segment identity. A returned copy survives eviction.
static void ReuseContentBuffers() {
  ContentCache cache;
  std::string copy, check;
  auto ref = [](uint64_t offset, uint32_t size) { return Payload{{1, 2}, offset, size}; };
  auto a = ref(5, 4096), b = ref(4106, 4096), c = ref(8207, 4096);
  cache.Put(a, std::string(4096, 'a'), 4096);
  CHECK(!cache.Bytes() && !cache.Get(a, copy));
  cache.Put(a, std::string(4096, 'a'), 8192);
  auto unit = cache.Bytes();
  CHECK(unit > 4096 && unit < 8192);
  cache.Put(a, std::string(4096, 'a'), 2 * unit);
  cache.Put(b, std::string(4096, 'b'), 2 * unit);
  CHECK(cache.Get(a, copy));
  cache.Put(c, std::string(4096, 'c'), 2 * unit);
  CHECK(!cache.Get(b, check));
  CHECK(cache.Get(c, check) && check == std::string(4096, 'c'));
  CHECK(cache.Get(a, check) && check == std::string(4096, 'a'));
  auto other = a;
  other.segment.low = 3;
  cache.Put(other, std::string(4096, 'd'), 2 * unit);
  CHECK(!cache.Get(c, check) && cache.Get(other, check) && check == std::string(4096, 'd'));
  cache.Trim(unit);
  CHECK(!cache.Get(a, check) && copy == std::string(4096, 'a'));
  cache.Put(c, std::string(4096, 'e'), unit);
  CHECK(!cache.Get(other, check));
  CHECK(cache.Get(c, check) && check == std::string(4096, 'e'));
  auto short_file = ref(10000, 240);
  cache.Put(short_file, "bad", unit);
  CHECK(!cache.Get(short_file, check));
  cache.Put(short_file, std::string(240, 's'), unit);
  CHECK(!cache.Get(c, check) && cache.Get(short_file, check) && check == std::string(240, 's'));
  cache.Trim(0);
  CHECK(!cache.Get(short_file, check));
}

// Keep an independent oracle through cache pressure, repeated checkpoints
// and a cold remount. No physical page count or grouping is part of the API.
static void TreeStorage() {
  Config c;
  c.cache_pages = 16;
  c.capacity = 65536;
  c.segments = 2;
  c.read_window = 1;
  Memory disk;
  constexpr unsigned count = 128;
  std::array<std::string, count> expected;
  std::mt19937 random(7631);
  for (unsigned pass = 0; pass < 4; ++pass) {
    c.cache_pages = pass == 3 ? 0 : 16;
    c.pack_on_open = pass == 2;
    c.deltas = pass % 2 == 0;
    FileSystem fs(c, disk);
    OK(fs.Open());
    if (pass) {
      for (unsigned i = 0; i < count; ++i) CHECK(Run(fs, {Op::Read, kRoot, std::to_string(i)}).data == expected[i]);
      CHECK(fs.Usage().pages + fs.Usage().contents <= uint64_t(c.cache_pages) * kPageBytes);
    }
    if (pass == 3) break;
    const auto head = disk.active;
    std::array<unsigned, count> order;
    std::iota(order.begin(), order.end(), 0);
    std::shuffle(order.begin(), order.end(), random);
    for (auto i : order) {
      expected[i].assign(480 + (i % 32), char(i + pass));
      Run(fs, {pass ? Op::Write : Op::Create, kRoot, std::to_string(i), 0, expected[i]});
      CHECK(fs.Usage().Total() <= uint64_t(c.cache_pages) * kPageBytes);
      CHECK(fs.Prefix().length <= c.capacity);
    }
    CHECK(fs.Counters().collections && disk.active != head);
    CHECK(fs.Counters().syncs == count && fs.Counters().appends == count);
  }
}

// Confirmed generations cannot be discarded on an unreadable page. A
// failed remount must leave an authoritative head for the next attempt.
static void TreePageFailure() {
  Config c;
  c.cache_pages = 0;
  c.verify_on_open = true;
  Memory disk;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    Run(fs, {Op::Create, kRoot, "stable", 0, "data"});
  }
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
  }
  auto head = disk.active;
  auto page = std::find_if(disk.objects.begin(), disk.objects.end(), [&](auto& p) { return p.first != head; });
  CHECK(page != disk.objects.end());
  const auto id = page->first;
  const auto original = page->second;
  auto reject = [&](kytestore_status_t code) {
    FileSystem next(c, disk);
    CHECK(next.Open().code == code && disk.active == head);
  };
  disk.faults.damaged = original.get();
  reject(KYTESTORE_CRC_FAILED);
  disk.faults = {};
  disk.objects.erase(id);
  reject(KYTESTORE_CORRUPTION);
  disk.objects[id] = std::make_shared<std::string>(*original + "x");
  reject(KYTESTORE_CORRUPTION);
  disk.objects[id] = original;
  disk.faults.read_timeouts = 3;
  reject(KYTESTORE_IO_TIMEOUT);
  disk.faults.read_timeouts = 2;
  FileSystem recovered(c, disk);
  OK(recovered.Open());
  CHECK(Run(recovered, {Op::Read, kRoot, "stable"}).data == "data");
}

static void ValidateHead() {
  Config c;
  Memory disk;
  PublishedPrefix prefix;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    Run(fs, {Op::Create, kRoot, "a"});
    prefix = fs.Prefix();
  }
  const auto bytes = *disk.head;
  for (uint64_t cut : {uint64_t(0), uint64_t(1), prefix.length - 1}) {
    *disk.head = bytes.substr(0, cut);
    FileSystem fs(c, disk);
    CHECK(fs.Open(prefix).code == KYTESTORE_CORRUPTION);
    CHECK(disk.active == prefix.head);
  }
  *disk.head = bytes;
  auto other = prefix;
  ++other.head.low;
  FileSystem wrong(c, disk);
  CHECK(wrong.Open(other).code == KYTESTORE_CORRUPTION);
  for (auto settings :
       {Config{.options = {.namespace_id = 42, .shard_count = 1}}, Config{.options = {.shard_count = 2}}}) {
    FileSystem fs(settings, disk);
    CHECK(fs.Open().code == KYTESTORE_CONFLICT);
  }
  CHECK(*disk.head == bytes && disk.active == prefix.head);
  FileSystem recovered(c, disk);
  OK(recovered.Open(prefix));
  Run(recovered, {Op::Lookup, kRoot, "a"});
}

// A metadata checkpoint can outlive the owner that appended the payload.
// A failed head switch must not collect a shared Data Blob or duplicate it.
static void RestoreForeignData() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  std::string bytes(kMaxFileBytes, 'v');
  {
    FileSystem writer(c, disk);
    OK(writer.Open());
    Run(writer, {Op::Create, kRoot, "old", 0, bytes});
    Run(writer, {Op::Rename, kRoot, "old", kRoot, "new"});
  }
  CHECK(disk.data_ids.size() == 1);
  const auto id = disk.data_ids.front();
  const auto image = disk.objects.at(id);
  const auto old = disk.active;
  c.pack_on_open = true;
  disk.faults.fail_publish = true;
  FileSystem failed(c, disk);
  CHECK(failed.Open().code == KYTESTORE_CONFLICT);
  CHECK(disk.active == old && disk.objects.at(id) == image);
  disk.faults = {};
  for (unsigned pass = 0; pass < 3; ++pass) {
    FileSystem next(c, disk);
    OK(next.Open());
    Run(next, {Op::Lookup, kRoot, "old"}, KYTESTORE_NOT_FOUND);
    CHECK(Run(next, {Op::Read, kRoot, "new"}).data == bytes);
    CHECK(!next.Counters().data_appends && disk.objects.at(id) == image);
    CHECK(!disk.objects.contains(old));
  }
}

}  // namespace neofs::test

int main() {
  using namespace neofs::test;
  SerializationRetry();
  RenewalBackoff();
  SharedJournalWorkers();
  ParallelSegments();
  ReuseContentBuffers();
  TreeStorage();
  TreePageFailure();
  ValidateHead();
  RestoreForeignData();
  std::puts("NeoFS KyteTree storage, data references and renewal checks passed");
}
