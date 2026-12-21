#include <algorithm>
#include <atomic>
#include <barrier>
#include <numeric>
#include <random>
#include <thread>

#include "index/delta.h"
#include "index/probe.h"
#include "memory.h"
#include "sdk/runtime.h"
#include "storage/reads.h"
#include "storage/renewal.h"

namespace neofs::test {
static void Framing() {
  Config config;
  Faults faults;
  SegmentId frozen{};
  auto bytes = std::make_shared<std::string>();
  MemorySegment segment({1, 1}, bytes, faults, frozen);
  for (auto kind : {Frame::Last, Frame::Commit}) {
    const auto start = segment.Size();
    Stripe stripe(config, 2, segment);
    const std::string payload(kMaxFileBytes, '\0');
    stripe.Reserve(kFixed + 2 * (kItemHeader + payload.size()));
    const auto first = stripe.AddPayload(payload);
    const auto* address = stripe.Contents(first).data();
    const auto second = stripe.AddPayload(payload);
    CHECK(first.offset == start + kFixed + kItemHeader);
    CHECK(second.offset == first.offset + payload.size() + kItemHeader);
    OK(stripe.Flush(segment, kind));
    OK(segment.Sync());
    CHECK(stripe.Contents(first).data() == address && stripe.Contents(second) == payload);
    // Construct the v21 frame independently, including a nonzero append offset.
    Encoder body, header;
    body.U8(static_cast<uint8_t>(kind));
    body.U16(config.options.namespace_id);
    body.U16(config.shard);
    body.U16(config.options.shard_count);
    body.U64(2);
    body.U64(0);  // Distinct files.
    body.U64(0);  // Low user bytes.
    body.U64(0);  // High user bytes.
    for (int i = 0; i < 2; ++i) {
      body.U8(static_cast<uint8_t>(Item::Payload));
      body.String(payload);
    }
    header.U32(0x1553464e);
    header.U32(kHeader + body.bytes.size());
    header.U64(start);
    CHECK(bytes->substr(start) == header.bytes + body.bytes);
    CHECK(stripe.Flush(segment, kind).code == KYTESTORE_INTERNAL);
  }
}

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
    OK(journal.ReadContents(requests, true, &data));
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

// Keep metadata reused by point lookups when a list scan is larger than the entire budget.
static void ScanResistance() {
  Config c;
  c.cache_pages = 8;
  c.capacity = 8u << 20;
  c.deltas = false;
  Memory disk;
  RawIndex db(c, disk);
  OK(db.Open());
  auto build = [&](std::string name, unsigned count) {
    Inode dir = Run(db, {Op::Mkdir, kRoot, name}).entries.at(0).inode;
    for (unsigned i = 0; i < count; i += kMaxBatch) {
      Request create{Op::Create, dir};
      for (unsigned j = i; j < i + kMaxBatch; ++j)
        create.batch.push_back({"sample-" + std::to_string(j), std::string(48, 'x')});
      for (const auto& item : Run(db, create).results) OK(item.status);
    }
    return dir;
  };
  auto small = build("hot", 512);
  auto large = build("scan", 2048);
  auto lookup = [&] {
    for (unsigned j = 0; j < 512; ++j) {
      auto name = "sample-" + std::to_string(j);
      CHECK(Run(db, {Op::Lookup, small, name}).entries.at(0).name == name);
    }
  };
  lookup();
  lookup();
  Request list{Op::List, large, "", 0, "", kMaxList};
  size_t seen = 0;
  for (;;) {
    auto result = Run(db, list);
    seen += result.entries.size();
    if (!result.more) break;
    list.name = result.entries.back().name;
  }
  CHECK(seen == 2048);
  auto after = db.Counters();
  lookup();
  CHECK(db.Counters().page_reads == after.page_reads);
  Run(db, {Op::Write, small, "sample-5", 0, "new"});
  CHECK(Run(db, {Op::Read, small, "sample-5"}).data == "new");
  Run(db, {Op::Unlink, small, "sample-5"});
  Run(db, {Op::Lookup, small, "sample-5"}, KYTESTORE_NOT_FOUND);
}

// A working set larger than both one physical gather and the cache must still reuse
// the pages resident at the start of each lookup, even when those pages sort last.
static void MultiWindowReuse() {
  Config config;
  config.cache_pages = 1;
  config.read_window = 1;
  config.deltas = false;
  Memory disk;
  RawIndex db(config, disk);
  OK(db.Open());
  Request lookup{Op::Lookup};
  for (unsigned i = 0; i < 1024; i += kMaxBatch) {
    Request create{Op::Create};
    for (unsigned j = i; j < i + kMaxBatch; ++j) {
      auto name = "multi-window-" + std::to_string(j);
      create.batch.push_back({name, std::string(100, 'm')});
      if (j % 16 == 0) lookup.batch.push_back({name});
    }
    for (const auto& item : Run(db, create).results) OK(item.status);
  }
  CHECK(lookup.batch.size() == kMaxBatch);
  auto first = Run(db, lookup);
  auto before = db.Counters();
  auto second = Run(db, lookup);
  auto after = db.Counters();
  CHECK(after.page_hits > before.page_hits && after.page_reads > before.page_reads);
  for (size_t i = 0; i < kMaxBatch; ++i) {
    OK(second.results[i].status);
    CHECK(second.results[i].entry.inode == first.results[i].entry.inode);
    CHECK(second.results[i].entry.name == lookup.batch[i].name);
  }
}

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

static void PageCacheBudget() {
  PageCache cache(8192);
  auto key = [](Inode id) { return PageKey{id, Key(std::string(255, char('a' + id % 20)))}; };
  auto put = [&](Inode id, size_t count = 1) {
    Page page;
    for (size_t i = 0; i < count; ++i)
      page.emplace(Key("entry" + std::to_string(i)), Record{id + 2, false, Payload{{1, 1}, 100, 8}});
    return cache.Put(key(id), CompactPage(page));
  };
  CHECK(put(1));
  auto unit = cache.Bytes();
  CHECK(unit > 255);
  cache.Resize(4 * unit);
  for (int i = 2; i <= 4; ++i) CHECK(put(i));
  CHECK(cache.Bytes() == 4 * unit && !cache.ProtectedBytes());
  CHECK(cache.Get(key(1), false) && !cache.ProtectedBytes());
  auto old = cache.Peek(key(1));
  CHECK(put(5) && !cache.Peek(key(1)) && cache.Peek(key(5)) == old);
  for (int i = 2; i <= 5; ++i) CHECK(cache.Get(key(i)));
  CHECK(cache.ProtectedBytes() == 3 * unit);
  CHECK(put(6, 2) && !cache.Peek(key(2)) && !cache.Peek(key(3)) && cache.Bytes() <= 4 * unit);
  RecordView row;
  CHECK(cache.Peek(key(6))->Find(Key("entry1"), row) && row.inode == 8);
  cache.Resize(2 * unit);
  CHECK(cache.Bytes() <= 2 * unit && cache.ProtectedBytes() <= 3 * unit / 2);
  cache.Erase(key(5));
  CHECK(!cache.Peek(key(5)));
  CHECK(!put(4, 100) && !cache.Peek(key(4)));
  cache.Resize(0);
  CHECK(!cache.Bytes() && !cache.ProtectedBytes());
  cache.Resize(unit);
  CHECK(put(1) && cache.Get(key(1)) && !cache.ProtectedBytes());
  cache.Clear();
  CHECK(!cache.Bytes() && !cache.Peek(key(1)));
}

static void CompactRecords() {
  Page original;
  for (uint64_t i = 1; i <= 128; ++i) {
    auto name = std::string(251, 'a') + std::to_string(i);
    Record record{i + 1, i % 3 == 0, std::string{}};
    if (i % 3 == 1) record.data = Payload{{9, i}, 128, 1};
    if (i % 3 == 2) record.data = Payload{{9, i}, (1ULL << 36) + i, 4096};
    original.emplace(Key(name), std::move(record));
  }
  CompactPage compact(original);
  Page decoded;
  compact.Expand(decoded);
  CHECK(original == decoded);
  for (const auto& [key, value] : original) {
    RecordView row;
    CHECK(compact.Find(key, row) && Own(row) == value);
    CHECK(!compact.Find({key.rank, key.name + "z"}, row));
    // Resume both on a live record and on an absent cursor between records.
    for (const auto& cursor : {key, Key(key.name + "z")}) {
      for (size_t limit : {1, 7, 8, 9, 128}) {
        std::vector<Entry> a, b;
        bool more = PageView(original).AppendAfter(cursor, limit, a);
        CHECK(more == PageView(&compact).AppendAfter(cursor, limit, b));
        CHECK(a.size() == b.size());
        for (size_t i = 0; i < a.size(); ++i) {
          CHECK(a[i].name == b[i].name && a[i].inode == b[i].inode);
          CHECK(a[i].size == b[i].size && a[i].directory == b[i].directory);
        }
      }
    }
  }
  // The encoded image fits on disk. Restart keys push it beyond a one-unit cache.
  Config config;
  config.cache_pages = 1;
  config.deltas = false;
  Memory disk;
  RawIndex db(config, disk);
  OK(db.Open());
  for (unsigned i = 0; i < 256; ++i) Run(db, {Op::Mkdir, kRoot, std::string(250, 'p') + std::to_string(i)});
  auto reads = db.Counters().page_reads;
  for (int i = 0; i < 2; ++i) CHECK(Run(db, {Op::Lookup, kRoot, std::string(250, 'p') + "10"}).entries.at(0).directory);
  CHECK(db.Counters().page_reads == reads + 2);
}

static void FirstReadAfterReplay() {
  for (bool redo : {false, true}) {
    Config c;
    c.deltas = redo;
    c.cache_pages = 32;
    Memory disk;
    {
      RawIndex db(c, disk);
      OK(db.Open());
      Request create{Op::Create};
      for (int i = 0; i < 64; ++i) create.batch.push_back({std::to_string(i), std::string(kMaxFileBytes, 'x')});
      Run(db, create);
      Run(db, {Op::Write, kRoot, "1", 0, std::string(kMaxFileBytes, 'y')});
      Run(db, {Op::Rename, kRoot, "2", kRoot, "moved"});
      Run(db, {Op::Unlink, kRoot, "3"});
    }
    RawIndex recovered(c, disk);
    disk.faults.reads = 0;
    OK(recovered.Open());
    CHECK(disk.faults.reads == 1);
    CHECK(Run(recovered, {Op::Read, kRoot, "1"}).data == std::string(kMaxFileBytes, 'y'));
    CHECK(Run(recovered, {Op::Read, kRoot, "moved"}).data == std::string(kMaxFileBytes, 'x'));
    Run(recovered, {Op::Lookup, kRoot, "2"}, KYTESTORE_NOT_FOUND);
    Run(recovered, {Op::Lookup, kRoot, "3"}, KYTESTORE_NOT_FOUND);
    CHECK(recovered.Counters().page_reads == 0 && disk.faults.reads == 3);
    // Only references to the old segment are stored in this head. Do not prefetch it on restart.
    RawIndex again(c, disk);
    disk.faults.reads = 0;
    OK(again.Open());
    CHECK(disk.faults.reads == 1);
    CHECK(Run(again, {Op::Read, kRoot, "1"}).data == std::string(kMaxFileBytes, 'y'));
  }
}

static void ColdCollection() {
  Config c;
  c.cache_pages = 0;
  c.segments = 1;
  c.read_window = 2;
  Memory disk;
  Request create{Op::Create}, read{Op::Read};
  for (int i = 0; i < 64; ++i) {
    create.batch.push_back({std::to_string(i), std::string(kMaxFileBytes, char(i))});
    read.batch.push_back({std::to_string(i)});
  }
  {
    RawIndex db(c, disk);
    OK(db.Open());
    Run(db, create);
    CHECK(db.Counters().pages >= 3);
  }
  for (int pass = 0; pass < 3; ++pass) {
    disk.faults.reads = 0;
    RawIndex recovered(c, disk);
    OK(recovered.Open());
    // Sequential replay, one span of page images and one run of contiguous payloads.
    CHECK(disk.faults.reads == 3);
    auto result = Run(recovered, read);
    for (size_t i = 0; i < read.batch.size(); ++i) CHECK(result.results[i].data == create.batch[i].data);
  }
}

// Force two full relocation batches and a partial tail. Every leaf has a different parent
// and a distinct external payload, so early reuse of a decoded page is observable on replay.
static void MultiBatchCheckpoint() {
  Config c;
  c.cache_pages = 0;
  c.segments = 1;
  Memory disk;
  std::vector<Inode> directories, files;
  constexpr size_t count = 2 * kMaxBatch + 3;
  const auto payload = [](size_t i) { return std::string(kMaxFileBytes, static_cast<char>(i)); };
  {
    RawIndex db(c, disk);
    OK(db.Open());
    for (size_t i = 0; i < count; ++i) {
      auto id = Run(db, {Op::Mkdir, kRoot, std::to_string(i)}).entries.at(0).inode;
      directories.push_back(id);
      files.push_back(Run(db, {Op::Create, id, "item", 0, payload(i)}).entries.at(0).inode);
    }
  }
  {
    Parents parents(c.shard);
    Journal journal(c, disk);
    OK(journal.Recover(parents, {}));
    CHECK(journal.Metrics().relocated_bytes >= count * kMaxFileBytes);
    CHECK(parents.Links().size() == count + 1);
    std::vector<PageKey> keys;
    for (auto dir : directories) {
      CHECK(parents.ParentOf(dir) == kRoot);
      keys.push_back({dir, Key("item")});
      keys.push_back({dir, Key("missing")});
      keys.push_back({dir, Key("item")});
    }
    // Force the first input page to move when the cold gather sorts by physical offset.
    std::reverse(keys.begin(), keys.end());
    auto verify = [&](size_t length) {
      std::vector<unsigned> visits(length);
      OK(ProbeRows(
          journal, length, [&](size_t i) -> const PageKey& { return keys.at(i); },
          [&](size_t i, const RecordView* row) {
            CHECK(++visits.at(i) == 1);
            if (i % 3 == 1) {
              CHECK(!row);
            } else {
              CHECK(row && row->inode == files.at(count - 1 - i / 3) && row->Size() == kMaxFileBytes);
            }
          }));
      for (auto n : visits) CHECK(n == 1);
    };
    verify(3);  // A single page with a duplicate hit and a miss.
    verify(keys.size());
  }
  RawIndex recovered(c, disk);
  OK(recovered.Open());
  for (size_t i = 0; i < count; ++i) CHECK(Run(recovered, {Op::Read, directories[i], "item"}).data == payload(i));
}

static void CompactCodec() {
  for (uint64_t value : std::array<uint64_t, 8>{0, 1, 127, 128, 16383, 16384, UINT64_MAX >> 1, UINT64_MAX}) {
    Encoder e;
    e.VarUInt(value);
    Decoder d(e.bytes);
    CHECK(e.bytes.size() == Encoder::VarBytes(value) && d.VarUInt() == value && d.Done());
    for (size_t n = 0; n < e.bytes.size(); ++n) {
      Decoder cut(std::string_view(e.bytes).substr(0, n));
      cut.VarUInt();
      CHECK(!cut.Done());
    }
  }
  for (auto malformed : {std::string("\x80\x00", 2), std::string(9, char(255)) + char(2), std::string(10, char(128))}) {
    Decoder d(malformed);
    d.VarUInt();
    CHECK(!d.Done());
  }
  const SegmentId id{1, 7};
  const uint64_t offset = (uint64_t{1} << 36) + 123;
  std::string prefix(kNameLimit - 1, char(255));
  Page page;
  page.emplace(Key(prefix + "a"), Record{2, false, std::string{}});
  page.emplace(Key(prefix + "b"), Record{UINT64_MAX, false, Payload{id, offset, 1}});
  page.emplace(Key(prefix + "c"), Record{3, true, ""});
  PageKey key{kRoot, page.begin()->first};
  auto image = EncodePage(key, page);
  CHECK(image.size() == PageBytes(key, page));
  auto valid = [&](std::string_view input, uint64_t end) {
    PageKey decoded;
    Page copy;
    if (!DecodePage(input, decoded, copy, id, end)) return false;
    CHECK(copy == page && decoded == key);
    return true;
  };
  auto end = offset + 1;
  CHECK(valid(image, end));
  for (size_t n = 0; n < image.size(); ++n) CHECK(!valid(std::string_view(image).substr(0, n), end));
  CHECK(!valid(image, end - 1));
  CHECK(!valid(image + 'x', end));
  Decoder badPrefix("\x03\x01x");
  Position result;
  CHECK(!DecodeName(badPrefix, "ab", result));
  Decoder redundant(
      "\x01\x02"
      "bc");
  CHECK(!DecodeName(redundant, "ab", result));
}

// A first delta can refer to an image far outside the current sequential read window.
static void ReplayAcrossWindows() {
  Config c;
  c.capacity = 16u << 20;
  c.cache_pages = 256;
  Memory disk;
  Inode child;
  {
    RawIndex db(c, disk);
    OK(db.Open());
    child = Run(db, {Op::Mkdir, kRoot, "sub"}).entries.front().inode;
    Run(db, {Op::Create, child, "early", 0, "old"});
    for (int i = 0; i < 12; ++i) {
      Request create{Op::Create};
      for (int j = 0; j < 64; ++j)
        create.batch.push_back({std::to_string(i * 64 + j), std::string(kMaxFileBytes, char(j))});
      Run(db, create);
    }
    auto before = db.Counters();
    CHECK(before.tail_bytes > 3 * kStripeBytes);
    Run(db, {Op::Write, child, "early", 0, "new"});
    CHECK(db.Counters().delta_records > before.delta_records);
  }
  c.cache_pages = 0;
  c.deltas = false;
  RawIndex recovered(c, disk);
  OK(recovered.Open());
  CHECK(Run(recovered, {Op::Read, child, "early"}).data == "new");
  CHECK(Run(recovered, {Op::Read, kRoot, "767"}).data == std::string(kMaxFileBytes, char(63)));
  CHECK(recovered.Counters().recovery_page_bytes == 0);
}

// A changed page can be the only live reference to a different file's contents in the old head.
static void DirtyDependencies() {
  Config c;
  c.capacity = 65536;
  c.segments = 3;
  c.cache_pages = 2;
  Memory disk;
  std::string latest(1500, 'a');
  {
    RawIndex writer(c, disk);
    OK(writer.Open());
    Request create{Op::Create};
    for (unsigned i = 0; i < 4; ++i) create.batch.push_back({std::to_string(i), std::string(1500, 'a' + i)});
    for (auto& r : Run(writer, create).results) OK(r.status);
    CHECK(writer.Counters().pages == 1);
    auto source = disk.active;
    for (unsigned i = 0; i < 130; ++i) {
      latest[0] = static_cast<char>(i);
      Run(writer, {Op::Write, kRoot, "0", 0, latest});
    }
    auto stats = writer.Counters();
    CHECK(stats.collections >= 3);
    CHECK(stats.relocation_read_bytes == 0);
    CHECK(stats.copied_bytes < 2000 * stats.collections);
    CHECK(disk.objects.contains(source));
    for (unsigned i = 1; i < 4; ++i)
      CHECK(Run(writer, {Op::Read, kRoot, std::to_string(i)}).data == std::string(1500, 'a' + i));
  }
  RawIndex recovered(c, disk);
  OK(recovered.Open());
  CHECK(Run(recovered, {Op::Read, kRoot, "0"}).data == latest);
  for (unsigned i = 1; i < 4; ++i)
    CHECK(Run(recovered, {Op::Read, kRoot, std::to_string(i)}).data == std::string(1500, 'a' + i));
}

// Exercise payload moves, transitions between empty and nonempty files, and negative filters on stale bases.
static void ExternalRedo() {
  Config c;
  c.capacity = 4u << 20;
  c.cache_pages = 16;
  Memory disk;
  std::string a(kMaxFileBytes, 'a'), b(kMaxFileBytes, 'b');
  uint64_t live;
  {
    RawIndex db(c, disk);
    OK(db.Open());
    Request create{Op::Create};
    for (unsigned i = 0; i < 16; ++i) create.batch.push_back({std::to_string(i), a});
    for (const auto& item : Run(db, create).results) OK(item.status);
    auto before = db.Counters();
    Run(db, {Op::Write, kRoot, "0", 0, b});
    Run(db, {Op::Write, kRoot, "1", 0, "tiny"});
    Run(db, {Op::Rename, kRoot, "0", kRoot, "moved"});
    Run(db, {Op::Unlink, kRoot, "3"});
    Run(db, {Op::Create, kRoot, "later", 0, b});
    const auto& now = db.Counters();
    CHECK(now.delta_records - before.delta_records == 5 && now.delta_pages == 1);
    CHECK(now.appended_bytes - before.appended_bytes < 2 * kMaxFileBytes + 512);
    CHECK(now.content_ranges == 0);
    CHECK(Run(db, {Op::Read, kRoot, "later"}).data == b);
    CHECK(Run(db, {Op::Read, kRoot, "moved"}).data == b);
    live = now.live_bytes;
  }
  c.cache_pages = 0;
  c.deltas = false;
  RawIndex again(c, disk);
  OK(again.Open());
  CHECK(again.Counters().live_bytes == live && !again.Counters().delta_pages);
  CHECK(again.Counters().recovery_page_bytes == 0);
  CHECK(Run(again, {Op::Read, kRoot, "moved"}).data == b);
  CHECK(Run(again, {Op::Read, kRoot, "later"}).data == b);
  CHECK(Run(again, {Op::Read, kRoot, "1"}).data == "tiny");
  CHECK(Run(again, {Op::Read, kRoot, "2"}).data == a);
  Run(again, {Op::Lookup, kRoot, "3"}, KYTESTORE_NOT_FOUND);
  Run(again, {Op::Lookup, kRoot, "0"}, KYTESTORE_NOT_FOUND);

  Page before, after;
  const auto pos = Key("target");
  after.emplace(pos, Record{1ull << 16, false, Payload{{1, 2}, 100, 700}});
  const PageKey key{kRoot, {}};
  DeltaPlan plan(CompactPage(before), after);
  auto patch = plan.Encode(key);
  CHECK(patch.size() == plan.Bytes(key));
  for (auto offset : {799u, 800u}) {
    Decoder d(patch);
    PageKey target;
    CHECK(DeltaKey(d, target) && target == key);
    Page copy;
    CHECK(ApplyDelta(d, target, copy, {1, 2}, offset) == (offset == 800));
  }
  for (size_t i = 1; i < patch.size(); ++i) {
    Decoder cut(std::string_view(patch).substr(0, i));
    PageKey target;
    Page copy;
    CHECK(!DeltaKey(cut, target) || !ApplyDelta(cut, target, copy, {1, 2}, 800));
  }
}
static void FilterMiss() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  Page page;
  Request create{Op::Create};
  for (unsigned i = 0; i < 14; i++) {
    auto name = std::to_string(i);
    page.emplace(Key(name), Record{(uint64_t{i} + 1) << 16, false, std::string{}});
    create.batch.push_back({name, ""});
  }
  auto mask = NameFilter(page);
  std::string miss, collision;
  for (unsigned i = 0; i < 5000 && (miss.empty() || collision.empty()); ++i) {
    auto key = Key("negative-" + std::to_string(i));
    auto bits = NameBits(key.rank, page.size());
    ((mask & bits) == bits ? collision : miss) = key.name;
  }
  CHECK(!miss.empty() && !collision.empty());
  {
    RawIndex d(c, disk);
    OK(d.Open());
    Run(d, create);
  }
  RawIndex d(c, disk);
  OK(d.Open());
  auto before = d.Counters().page_reads;
  for (auto op : {Op::Read, Op::Lookup, Op::Write, Op::Unlink}) {
    Run(d, {op, kRoot, miss}, KYTESTORE_NOT_FOUND);
    Request req{op};
    req.batch = {{miss}, {miss}};
    auto reply = Run(d, req);
    for (auto& result : reply.results) CHECK(result.status.code == KYTESTORE_NOT_FOUND);
  }
  CHECK(before == d.Counters().page_reads);
  Run(d, {Op::Lookup, kRoot, collision}, KYTESTORE_NOT_FOUND);
  CHECK(before + 1 == d.Counters().page_reads);
  Reply staged;
  OK(d.Apply({Op::Create, kRoot, miss, 0, "new"}, staged));
  CHECK(Run(d, {Op::Read, kRoot, miss}).data == "new");
  OK(d.Commit(1));
  Request batch{Op::Read};
  batch.batch = {{miss}, {collision}, {"1"}};
  auto r = Run(d, batch);
  CHECK(r.results[0].data == "new" && r.results[1].status.code == KYTESTORE_NOT_FOUND);
  OK(r.results[2].status);
}

static void ContentIntegrity() {
  Config c;
  Memory disk;
  RawIndex d(c, disk);
  OK(d.Open());
  std::string small, large(1, 'b'), maximum(kMaxFileBytes, 'd');
  Request write{Op::Create};
  write.batch = {{"empty", small}, {"first", large}, {"last", maximum}};
  Run(d, write);
  auto original = d.Counters();
  CHECK(original.pages == 1 && original.appends == 1 && original.syncs == 1);
  Run(d, {Op::Rename, kRoot, "first", kRoot, "other"});
  CHECK(d.Counters().appended_bytes - original.appended_bytes < 1024);
  CHECK(d.Counters().content_ranges == 0);
  Request read{Op::Read};
  read.batch = {{"last"}, {"empty"}, {"other"}, {"other"}, {"missing"}};
  auto values = Run(d, read);
  CHECK(values.results[0].data == maximum && values.results[1].data == small);
  CHECK(values.results[2].data == large && values.results[3].data == large);
  CHECK(values.results[4].status.code == KYTESTORE_NOT_FOUND);
  CHECK(d.Counters().content_ranges == 0 && d.Counters().content_hits == 3);
  auto sealed = disk.head;
  auto at = sealed->find(maximum);
  CHECK(at != std::string::npos);
  RawIndex db(c, disk);
  OK(db.Open());
  CHECK(db.Counters().recovery_page_bytes == 0);
  // A damaged payload in a referenced Blob must not poison unrelated metadata or return silently.
  disk.faults.damaged = sealed.get();
  disk.faults.bad_offset = at;
  CHECK(Run(db, {Op::Lookup, kRoot, "last"}).entries[0].size == maximum.size());
  CHECK(Run(db, {Op::List, kRoot, "", 0, "", 10}).entries.size() == 3);
  CHECK(Run(db, {Op::Read, kRoot, "empty"}).data == small);
  CHECK(db.Counters().content_ranges == 0);
  Run(db, {Op::Read, kRoot, "last"}, KYTESTORE_CRC_FAILED);
  Run(db, read, KYTESTORE_CRC_FAILED);
  CHECK(Run(db, {Op::Read, kRoot, "other"}).data == large);
  Config pack = c;
  pack.pack_on_open = true;
  auto old = disk.active;
  RawIndex rejected(pack, disk);
  CHECK(rejected.Open().code == KYTESTORE_CRC_FAILED && disk.active == old);
  disk.faults.damaged = nullptr;
  disk.faults.read_timeouts = 2;
  CHECK(Run(db, {Op::Read, kRoot, "last"}).data == maximum);
  // Move a page from a sealed Blob, then change a value between empty and nonempty.
  Run(db, {Op::Write, kRoot, "other", 0, small});
  CHECK(Run(db, {Op::Read, kRoot, "last"}).data == maximum);
  Run(db, {Op::Write, kRoot, "empty", 0, large});
  RawIndex packed(pack, disk);
  OK(packed.Open());
  CHECK(disk.objects.size() == 1);
  CHECK(Run(packed, {Op::Read, kRoot, "other"}).data == small);
  CHECK(Run(packed, {Op::Read, kRoot, "empty"}).data == large);
  CHECK(Run(packed, {Op::Read, kRoot, "last"}).data == maximum);
  auto pristine = *disk.head;
  Run(packed, {Op::Write, kRoot, "last", 0, large});
  const auto complete = *disk.head;
  for (size_t n = pristine.size() + 1; n < complete.size(); n += 13) {
    Memory clone;
    clone.next = disk.next;
    clone.active = disk.active;
    clone.objects[clone.active] = clone.head = std::make_shared<std::string>(complete.substr(0, n));
    RawIndex partial(c, clone);
    OK(partial.Open());
    CHECK(Run(partial, {Op::Read, kRoot, "last"}).data == maximum);
  }
}

static void SparseCollection() {
  Config c;
  c.capacity = 4u << 20;
  Memory disk;
  RawIndex store(c, disk);
  OK(store.Open());
  std::string current(kMaxFileBytes, 'x');
  Run(store, {Op::Create, kRoot, "file", 0, current});
  for (unsigned i = 0; i < 300; i++) {
    current[0] = static_cast<char>(i);
    Run(store, {Op::Write, kRoot, "file", 0, current});
  }
  auto live = store.Counters().live_bytes;
  const auto before = store.Counters().storage_bytes;
  CHECK(before > (1u << 20) && before > live * 100);
  auto old = disk.active;
  disk.faults.fail_publish = true;
  RawIndex failed(c, disk);
  CHECK(failed.Open().code == KYTESTORE_CONFLICT && disk.active == old);
  CHECK(!failed.Counters().reclaimed_bytes && !failed.Counters().sparse_segments);
  disk.faults = {};
  RawIndex compact(c, disk);
  OK(compact.Open());
  const auto& stats = compact.Counters();
  CHECK(stats.sparse_segments == 1 && stats.segments == 1 && disk.objects.size() == 1);
  CHECK(stats.reclaimed_bytes == before - stats.storage_bytes && stats.storage_bytes == live + kFixed);
  CHECK(Run(compact, {Op::Read, kRoot, "file"}).data == current);
  RawIndex normal(c, disk);
  OK(normal.Open());
  CHECK(normal.Counters().sparse_segments == 0 && normal.Counters().segments == 2);
  CHECK(Run(normal, {Op::Read, kRoot, "file"}).data == current);
  Stats decoded;
  CHECK(DecodeStats(EncodeStats(stats), decoded));
  CHECK(decoded.sparse_segments == 1 && decoded.reclaimed_bytes == stats.reclaimed_bytes &&
        decoded.content_ranges == 1);
}

// A page may be the last reference to a Blob containing only file bytes. Moving, losing or reclaiming
// the old metadata must never silently drop that dependency.
static void ContentOnlySource() {
  Config c;
  c.cache_pages = 1;
  c.read_window = 1;
  c.segments = 4;
  Memory disk;
  RawIndex first(c, disk);
  OK(first.Open());
  const std::string a(kMaxFileBytes, 'A'), b(kMaxFileBytes, 'B');
  Run(first, {Op::Create, kRoot, "original", 0, a});
  auto source = disk.active;
  RawIndex second(c, disk);
  OK(second.Open());
  Run(second, {Op::Rename, kRoot, "original", kRoot, "kept"});
  Run(second, {Op::Create, kRoot, "local", 0, b});
  CHECK(second.Counters().appended_bytes < b.size() + 512);
  RawIndex third(c, disk);
  OK(third.Open());
  CHECK(disk.objects.contains(source) && disk.objects.size() == 3);
  CHECK(!third.Counters().relocated_bytes);
  auto before = disk.active;
  Memory missing = disk;
  missing.objects.erase(source);
  RawIndex broken(c, missing);
  CHECK(!broken.Open().ok() && missing.active == before);
  Request read{Op::Read};
  read.batch = {{"local"}, {"kept"}, {"local"}, {"kept"}};
  auto got = Run(third, read);
  CHECK(got.results[0].data == b && got.results[1].data == a);
  CHECK(got.results[2].data == b && got.results[3].data == a);
  CHECK(third.Counters().content_ranges == 2);
  // One cache unit cannot simultaneously hold both 4096-byte files and metadata.
  CHECK(Run(third, {Op::Read, kRoot, "local"}).data == b);
  CHECK(Run(third, {Op::Read, kRoot, "kept"}).data == a);
  CHECK(third.Counters().content_ranges >= 3);
  Run(third, {Op::Unlink, kRoot, "kept"});
  disk.faults.fail_publish = true;
  RawIndex denied(c, disk);
  CHECK(denied.Open().code == KYTESTORE_CONFLICT && disk.active == before && disk.objects.contains(source));
  disk.faults = {};
  RawIndex last(c, disk);
  OK(last.Open());
  CHECK(!disk.objects.contains(source));
  CHECK(Run(last, {Op::Read, kRoot, "local"}).data == b);
  Run(last, {Op::Lookup, kRoot, "kept"}, KYTESTORE_NOT_FOUND);
}

static void ScatteredUpdates() {
  Config c;
  c.capacity = 64ull << 20;
  c.cache_pages = 4;
  c.segments = 4;
  Memory disk;
  constexpr int files = 1536;
  std::vector<std::string> values(files, std::string(kMaxFileBytes, 'x'));
  {
    RawIndex store(c, disk);
    OK(store.Open());
    for (int start = 0; start < files; start += kMaxBatch) {
      Request create{Op::Create};
      for (unsigned i = start; i < start + kMaxBatch; i++) create.batch.push_back({std::to_string(i), values[i]});
      for (const auto& item : Run(store, create).results) OK(item.status);
    }
    CHECK(store.Counters().pages < files / 10);
  }
  std::vector<int> keys(files);
  std::iota(keys.begin(), keys.end(), 0);
  std::mt19937 rng(108);
  for (int epoch = 0; epoch < 4; epoch++) {
    RawIndex db(c, disk);
    OK(db.Open());
    for (int turn = 0; turn < 2; turn++) {
      auto before = db.Counters();
      Request req{Op::Write};
      std::shuffle(keys.begin(), keys.end(), rng);
      for (unsigned i = 0; i < kMaxBatch; ++i) {
        auto& value = values[keys[i]];
        value.assign(kMaxFileBytes, static_cast<char>('A' + 2 * epoch + turn));
        req.batch.push_back({std::to_string(keys[i]), value});
      }
      for (const auto& item : Run(db, req).results) OK(item.status);
      auto s = db.Counters();
      CHECK(s.appended_bytes - before.appended_bytes < 384 * 1024 && s.collections == 0);
      CHECK(s.appends == before.appends + 1 && s.syncs == before.syncs + 1 && !s.content_ranges);
    }
  }
  RawIndex verify(c, disk);
  OK(verify.Open());
  for (int i = 0; i < files; i++) CHECK(Run(verify, {Op::Read, kRoot, std::to_string(i)}).data == values[i]);
}

// A tiny live set can otherwise leave gigabytes of overwritten history to replay on takeover.
static void BoundHotReplay() {
  Config c;
  c.capacity = 256u << 20;
  Memory disk;
  RawIndex owner(c, disk);
  OK(owner.Open());
  Request update{Op::Create};
  for (unsigned i = 0; i < 16; ++i) update.batch.push_back({std::to_string(i), std::string(kMaxFileBytes, '0')});
  for (unsigned round = 0; round < 1100 && !owner.Counters().collections; ++round) {
    for (auto& input : update.batch) input.data[0] = static_cast<char>(round);
    for (const auto& item : Run(owner, update).results) OK(item.status);
    update.op = Op::Write;
  }
  const auto& s = owner.Counters();
  CHECK(s.collections == 1 && s.reclaimed_bytes > (63u << 20));
  CHECK(s.segments == 1 && s.tail_bytes < (128u << 10));
  RawIndex takeover(c, disk);
  OK(takeover.Open());
  CHECK(takeover.Counters().replay_bytes == s.tail_bytes);
  for (const auto& input : update.batch) CHECK(Run(takeover, {Op::Read, kRoot, input.name}).data == input.data);
}

static void ReferenceBounds() {
  PageKey key{kRoot, {}};
  Page p;
  p.emplace(Key("x"), Record{Inode{1} << 16, false, Payload{{1, 2}, 100, 700}});
  auto image = EncodePage(key, p);
  PageKey decoded;
  Page bad;
  CHECK(!DecodePage(image, decoded, bad, {1, 2}, 799));
  Page good;
  CHECK(DecodePage(image, decoded, good, {1, 2}, 800));
  Location loc{{1, 3}, 100, static_cast<uint32_t>(image.size()), false, 1};
  loc.DescribeContents(p);
  CHECK(loc.LocalBytes() == 0 && loc.SourcesUsed().size() == 1 && loc.SourcesUsed().front().second == 705);
  CHECK(loc.MovingBytes({{1, 3}, {1, 2}}) == 0);
  CHECK(loc.MovingBytes({{1, 2}}) == image.size() + kItemHeader);
  CHECK(loc.MovingBytes({{1, 3}}) == loc.Stored());
  Encoder e;
  e.U64(kRoot);
  e.String("");
  e.U64(1);
  e.U64(3);
  auto offset = e.bytes.size();
  e.U64(100);
  e.U32(loc.bytes);
  e.U8(0);
  e.U16(1);
  e.U32(705);
  e.U64(NameFilter(p));
  e.U8(1);
  e.U64(2);
  e.U32(705);
  auto valid = [&]() {
    Decoder d(e.bytes);
    Location ref;
    return DecodeReference(d, decoded, ref) && d.Done();
  };
  CHECK(valid());
  // A segment can be larger than 4 GiB. Preserve an offset of 64 GiB plus 100 through the resident index.
  e.bytes[offset + 4] = 16;
  Decoder large(e.bytes);
  Location address;
  CHECK(DecodeReference(large, decoded, address) && large.Done() && address.offset == (uint64_t{64} << 30) + 100);
  e.bytes[offset + 4] = 0;
  // Invalid high bits cannot be truncated into valid offsets, lengths, flags, counts or payloads.
  for (auto index : {offset + 5, offset + 10, offset + 12, offset + 14, offset + 18}) {
    const auto original = e.bytes[index];
    e.bytes[index] = static_cast<char>(0x80);
    CHECK(!valid());
    e.bytes[index] = original;
  }
  e.bytes[e.bytes.size() - 4]++;
  CHECK(!valid());
  e.bytes[e.bytes.size() - 4]--;
  e.bytes[e.bytes.size() - 12] = 3;
  CHECK(!valid());
  e.bytes[e.bytes.size() - 12] = 2;
  e.bytes.pop_back();
  CHECK(!valid());
}
}  // namespace neofs::test

int main() {
  neofs::test::Framing();
  neofs::test::SerializationRetry();
  neofs::test::RenewalBackoff();
  neofs::test::ParallelSegments();
  neofs::test::SharedJournalWorkers();
  neofs::test::ReuseContentBuffers();
  neofs::test::PageCacheBudget();
  neofs::test::CompactRecords();
  neofs::test::ScanResistance();
  neofs::test::MultiWindowReuse();
  neofs::test::FirstReadAfterReplay();
  neofs::test::ColdCollection();
  neofs::test::MultiBatchCheckpoint();
  neofs::test::CompactCodec();
  neofs::test::ReplayAcrossWindows();
  neofs::test::ExternalRedo();
  neofs::test::FilterMiss();
  neofs::test::DirtyDependencies();
  neofs::test::ContentIntegrity();
  neofs::test::SparseCollection();
  neofs::test::ContentOnlySource();
  neofs::test::ScatteredUpdates();
  neofs::test::ReferenceBounds();
  neofs::test::BoundHotReplay();
  std::puts("NeoFS external contents, recovery, reachability and cleaning passed");
}
