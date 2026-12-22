#include "index/filesystem.h"

#include <algorithm>
#include <random>

#include "memory.h"
#include "server/request_group.h"

namespace neofs::test {
static void StorageObservation() {
  Stats state, result;
  unsigned calls = 0;
  auto sample = [&](Stats& out) { out = state; };
  auto rotate = [&]() {
    switch (++calls) {
      case 1:
        ++state.collections;
        break;
      case 2:
        ++state.appends;
        break;
      case 3:
        ++state.data_appends;
        break;
      case 4:
        ++state.data_gc_retired;
        break;
      default:
        return true;
    }
    ++state.tail_bytes;
    return false;
  };
  CHECK(CheckStableStorage(result, sample, rotate));
  CHECK(calls == 5 && result.tail_bytes == 4);
  // Do not hide a stable mismatch or loop forever under continuous rotation.
  CHECK(!CheckStableStorage(result, sample, [&] { return ++calls > 6; }));
  CHECK(calls == 6);
  bool refilled = false;
  CHECK(CheckStableStorage(result, sample, [&] {
    if (refilled) return true;
    refilled = true;
    ++state.data_ready;
    return false;
  }));
  CHECK(result.data_ready == 1);
  CHECK(!CheckStableStorage(result, sample, [&] {
    ++state.collections;
    return true;
  }));
  CHECK(state.collections == 9);
}
static Reply RequestFile(FileSystem& fs, Request request, kytestore_status_t code = KYTESTORE_OK) {
  Reply result;
  Request wire{};
  CHECK(DecodeRequest(EncodeRequest(request), wire));
  fs.Attach(wire);
  auto s = fs.Apply(wire, result);
  if (s.code != code) std::fprintf(stderr, "op=%u status=%u expected=%u\n", unsigned(wire.op), s.code, code);
  CHECK(s.code == code);
  if (s.ok() && Mutates(request.op)) OK(fs.Commit(1));
  Reply actual;
  OK(DecodeReply(EncodeReply(result, KYTESTORE_OK), actual, BatchLimit(request.op)));
  return actual;
}
// Shrink the replacement owner's memory until it must checkpoint in the
// middle of replay. Only a completely validated prefix may become the head.
static void TreeRecoveryBoundary() {
  Memory disk;
  Config c;
  c.options.namespace_id = 12;
  PublishedPrefix good;
  const std::string data(900, 'd');
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    for (unsigned group = 0; group < 4; ++group) {
      Request add{Op::Create};
      for (unsigned i = 0; i < 64; ++i) add.batch.push_back({std::to_string(group * 64 + i), data});
      auto result = RequestFile(fs, add);
      CHECK(result.results.size() == 64);
      for (auto& item : result.results) OK(item.status);
    }
    good = fs.Prefix();
    RequestFile(fs, {Op::Create, kRoot, "last", 0, "incomplete"});
  }
  auto active = disk.active;
  CHECK(good.head == active && good.length < disk.head->size());
  c.cache_pages = 0;
  auto reject = [&](Config settings, PublishedPrefix prefix, kytestore_status_t code) {
    FileSystem fs(settings, disk);
    CHECK(fs.Open(prefix).code == code);
    CHECK(disk.active == active && disk.objects.contains(active));
  };
  auto other = c;
  ++other.options.namespace_id;
  reject(other, {}, KYTESTORE_CONFLICT);
  auto page = disk.objects.extract(disk.objects.begin());
  CHECK(page.key() != active);
  reject(c, {}, KYTESTORE_CORRUPTION);
  disk.objects.insert(std::move(page));

  auto before = disk.next;
  disk.head->back() ^= 1;
  reject(c, {}, KYTESTORE_CORRUPTION);
  CHECK(disk.next > before);  // Temporary replay segments have no published reference.
  disk.head->pop_back();
  reject(c, {active, disk.head->size()}, KYTESTORE_CORRUPTION);
  FileSystem recovered(c, disk);
  OK(recovered.Open(good));
  CHECK(disk.active != active && !disk.objects.contains(active));
  for (unsigned i = 0; i < 256; ++i) CHECK(RequestFile(recovered, {Op::Read, kRoot, std::to_string(i)}).data == data);
  RequestFile(recovered, {Op::Lookup, kRoot, "last"}, KYTESTORE_NOT_FOUND);
  RequestFile(recovered, {Op::Create, kRoot, "last", 0, "complete"});
  FileSystem next(c, disk);
  OK(next.Open());
  CHECK(RequestFile(next, {Op::Read, kRoot, "last"}).data == "complete");
}

// A logical checkpoint generation can span more Blobs than the count
// used to trigger a repack. Exercise offset mapping after several sweeps.
static void MultiBlobTree() {
  Config c;
  c.capacity = 32768;
  c.segments = 2;
  c.pack_on_open = true;
  c.cache_pages = 8;
  Memory disk;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    for (unsigned r = 0; r < 16; ++r) {
      Request add{Op::Create};
      for (unsigned i = 0; i < 16; ++i) add.batch.push_back({std::to_string(r * 16 + i), std::string(700, char(r))});
      auto result = RequestFile(fs, add);
      CHECK(result.results.size() == 16);
      for (auto& item : result.results) OK(item.status);
    }
  }
  for (unsigned pass = 0; pass < 3; ++pass) {
    FileSystem fs(c, disk);
    OK(fs.Open());
    CHECK(fs.Counters().segments > c.segments && disk.data_ids.empty());
    for (const auto& [id, bytes] : disk.objects) CHECK(bytes->size() <= c.capacity);
    for (unsigned i = 0; i < 256; ++i)
      CHECK(RequestFile(fs, {Op::Read, kRoot, std::to_string(i)}).data == std::string(700, char(i / 16)));
  }
}

static void DirectoryBarrier() {
  Config c;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  RequestFile(fs, {Op::CheckDirectory, kRoot});
  auto id = RequestFile(fs, {Op::Mkdir, kRoot, "sync"}).entries.front().inode;
  auto before = fs.Counters();
  RequestFile(fs, {Op::CheckDirectory, id});
  CHECK(fs.Counters().syncs == before.syncs && fs.Counters().appends == before.appends);
  RequestFile(fs, {Op::Rmdir, kRoot, "sync"});
  RequestFile(fs, {Op::CheckDirectory, id}, KYTESTORE_NOT_FOUND);
  OK(Validate({Op::CheckDirectory, kRoot}, 1, 2));
  CHECK(!Validate({Op::CheckDirectory, id}, 1, 2).ok());
  CHECK(!Validate({Op::CheckDirectory, kRoot, "name"}, 0, 2).ok());
  CHECK(!Validate({Op::CheckDirectory, kRoot, {}, 0, "data"}, 0, 2).ok());
  const Inode stripe = kStriped | (Inode{1} << 16);
  for (uint16_t i = 0; i < 5; ++i)
    CHECK(Validate({Op::CheckDirectory, stripe}, i, 5).ok() == (i == 0 || Placement(stripe, 5).Contains(i)));
}
// A remote name is persisted only as a parent link on this shard. A missing
// local parent must still be detected even when the child owns no pages.
// Only successfully committed names prove a remote striped parent exists
// on restart. An empty stripe has to go back to the home owner.
static void RecoverRemoteStripe() {
  Memory disk;
  Config c;
  c.options.shard_count = 2;
  c.cache_pages = 0;
  constexpr auto parent = kStriped | (Inode{7} << 16) | 1;
  std::string a = "first", b = "second";
  while (Route(parent, a, 2) != c.shard) a += 'x';
  while (Route(parent, b, 2) != c.shard) b += 'y';
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    CHECK(!fs.Confirmed(parent));
    fs.Remember(parent);
    for (auto name : {a, b}) {
      Request create{Op::Create, parent, name, 0, "one"};
      Reply out;
      fs.Attach(create);
      OK(fs.Apply(create, out));
    }
    // Both mutations share the same atomic WAL record.
    OK(fs.Commit(2));
  }
  for (auto name : {b, a}) {
    FileSystem fs(c, disk);
    OK(fs.Open());
    CHECK(fs.Confirmed(parent));
    CHECK(RequestFile(fs, {Op::Read, parent, name}).data == "one");
    RequestFile(fs, {Op::Unlink, parent, name});
  }
  FileSystem fs(c, disk);
  OK(fs.Open());
  CHECK(!fs.Confirmed(parent));
  RequestFile(fs, {Op::Lookup, parent, a}, KYTESTORE_NOT_FOUND);
}

static void RecoverParentLinks() {
  Config c;
  c.options.shard_count = 2;
  const Inode child = Inode{1} << 16;
  for (uint16_t shard : {0, 1}) {
    Memory disk;
    const Inode parent = (Inode{2} << 16) | shard;
    {
      Journal journal(c, disk);
      Parents parents(0);
      OK(journal.Recover(parents, {}));
      Tables t(journal);
      Encoder e;
      e.U64(parent);
      OK(t.Put(kParentLinks, child, 0, std::move(e.bytes)));
      OK(t.Stage(c.capacity));
      journal.AdvanceTo(3);
      OK(journal.Commit(1));
    }
    Journal replay(c, disk);
    Parents parents(0);
    auto s = replay.Recover(parents, {});
    if (shard == 0) {
      CHECK(s.code == KYTESTORE_CORRUPTION);
    } else {
      OK(s);
      CHECK(parents.ParentOf(child) == parent);
    }
  }
}
static void MetadataOnlyLookup() {
  for (unsigned pages : {0, 16}) {
    Config c;
    c.cache_pages = pages;
    c.inlined_filesize_upper_limit = 1024;
    Memory disk;
    FileSystem fs(c, disk);
    OK(fs.Open());
    for (unsigned size : {0u, 1024u, 1025u, kMaxFileBytes}) {
      const auto name = std::to_string(size);
      auto id = RequestFile(fs, {Op::Create, kRoot, name, 0, std::string(size, 'x')}).entries.at(0).inode;
      auto before = fs.Counters();
      Request direct{Op::Lookup, id, name};
      direct.direct = true;
      for (const auto& r : {Request{Op::Lookup, kRoot, name}, direct}) {
        auto hit = RequestFile(fs, r);
        CHECK(hit.entries.size() == 1 && hit.entries[0].size == size && hit.entries[0].inode == id && hit.data.empty());
      }
      Request batch{Op::Lookup, kRoot};
      batch.batch = {{name}, {"missing"}};
      auto hits = RequestFile(fs, batch).results;
      CHECK(hits.size() == 2 && hits[0].status.ok() && hits[0].entry.size == size && hits[0].data.empty());
      CHECK(hits[1].status.code == KYTESTORE_NOT_FOUND && !hits[1].entry.inode);
      CHECK(fs.Counters().content_ranges == before.content_ranges && fs.Counters().content_hits == before.content_hits);
      RequestFile(fs, {Op::OpenFile, kRoot, name});
      RequestFile(fs, {Op::Unlink, kRoot, name});
      RequestFile(fs, direct, KYTESTORE_NOT_FOUND);
      RequestFile(fs, {Op::Lookup, kRoot, name}, KYTESTORE_NOT_FOUND);
    }
  }
}
// Name-based point and batch requests share one physical gather when they meet in the owner FIFO.
// Keep per-caller replies separate even for a duplicate, an absent name and a directory.
static void GroupedWholeFiles() {
  Config c;
  c.cache_pages = 0;
  c.read_group_items = kMaxReadGroupItems;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  Request create{Op::Create};
  for (unsigned i = 0; i < kMaxReadRpcItems; ++i)
    create.batch.push_back({std::to_string(i), std::string(kMaxFileBytes, static_cast<char>(i))});
  auto made = RequestFile(fs, create);
  for (const auto& row : made.results) OK(row.status);
  RequestFile(fs, {Op::Mkdir, kRoot, "child"});

  Job first, batch, missing, last, writer;
  first.request = {Op::Read, kRoot, "0"};
  batch.request = {Op::Read};
  batch.request.batch = {{"1"}, {"child"}, {"0"}};
  missing.request = {Op::Read, kRoot, "absent"};
  last.request = {Op::Read, kRoot, "2"};
  writer.request = {Op::Write, kRoot, "0", 0, "new"};
  std::array<Job*, 6> jobs{&first, &batch, &missing, &last, &writer, &first};
  std::deque<Job*> queue(jobs.begin(), jobs.end());
  auto count = [&](uint32_t target, size_t expected) {
    GroupPolicy group(kMaxBatch, kMaxIngestRpcBytes, target);
    CHECK(group.Count(queue) == expected);
    CHECK(CompatiblePrefix(jobs, target) == expected);
  };
  count(1, 1);
  count(3, 1);
  count(4, 2);
  count(6, 4);
  count(kMaxReadGroupItems, 4);
  uint32_t mutations = 0;
  const auto before = fs.Counters().content_ranges;
  OK(ApplyGroup(fs, std::span(jobs).first(4), mutations));
  CHECK(!mutations && fs.Counters().content_ranges == before + 1);
  CHECK(first.code == KYTESTORE_OK && first.reply.data == create.batch[0].data);
  CHECK(last.code == KYTESTORE_OK && last.reply.data == create.batch[2].data);
  CHECK(missing.code == KYTESTORE_NOT_FOUND && missing.reply.data.empty());
  CHECK(batch.reply.results.size() == 3 && batch.reply.results[0].data == create.batch[1].data);
  CHECK(batch.reply.results[1].status.code == KYTESTORE_INVALID_ARGUMENT && batch.reply.results[1].data.empty());
  CHECK(batch.reply.results[2].data == first.reply.data);

  // The queue may combine two full frames. A smaller target still admits a valid frame on its own.
  Job left, right;
  left.request.op = right.request.op = Op::Read;
  for (const auto& file : create.batch) left.request.batch.push_back({file.name});
  right.request.batch = left.request.batch;
  std::reverse(right.request.batch.begin(), right.request.batch.end());
  jobs = {&left, &right, &last, &writer, &first, &missing};
  queue.assign(jobs.begin(), jobs.end());
  count(1, 1);
  count(kDefaultReadGroupItems, 1);
  count(kMaxReadGroupItems, 2);
  OK(ApplyGroup(fs, std::span(jobs).first(2), mutations));
  for (auto* job : {&left, &right}) {
    Reply decoded;
    auto wire = EncodeReply(job->reply, job->code);
    CHECK(wire.size() <= kMessageBytes);
    OK(DecodeReply(wire, decoded, BatchLimit(Op::Read)));
    CHECK(decoded.results.size() == kMaxReadRpcItems);
    for (size_t i = 0; i < decoded.results.size(); ++i) {
      const auto idx = job == &left ? i : kMaxReadRpcItems - 1 - i;
      const auto& result = decoded.results[i];
      OK(result.status);
      CHECK(result.entry.inode == made.results[idx].entry.inode && result.data == create.batch[idx].data);
    }
  }
}
static void ScanOverCachedBlocks() {
  Config c;
  Memory disk;
  const size_t block = kMaxFileBytes;
  std::string bytes;
  for (unsigned i = 0; i < 64; ++i) bytes += std::string(block, char(i));
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    RequestFile(fs, {Op::Create, kRoot, "scan"});
    RequestFile(fs, {Op::Append, kRoot, "scan", 0, bytes});
  }
  for (unsigned step : {8u, 2u, 1u}) {
    FileSystem fs(c, disk);
    OK(fs.Open());
    auto read = [&](size_t pos, uint32_t n) {
      auto response = RequestFile(fs, {Op::PRead, kRoot, "scan", pos, "", n});
      CHECK(response.data == bytes.substr(pos, n));
    };
    for (unsigned i = 0; i < 64; i += step) read(i * block, block);
    const auto before = fs.Counters();
    read(13, bytes.size() - 32);
    const auto after = fs.Counters();
    // Sparse cache hits inside a scan are cheaper to re-read. A hot
    // prefix, a mostly hot scan and a fully cached scan retain their hits.
    CHECK(after.content_ranges - before.content_ranges == (step == 8 ? 1 : step == 2 ? 32 : 0));
    CHECK(after.content_hits - before.content_hits == (step == 8 ? 1 : 64 / step));
    // Scans must neither admit cold blocks nor evict existing random data.
    read(8 * block, block);
    CHECK(fs.Counters().content_ranges == after.content_ranges);
    if (step > 1) {
      read(7 * block, block);
      CHECK(fs.Counters().content_ranges == after.content_ranges + 1);
    }
  }
}

static void HotDataReader() {
  Config c;
  c.capacity = 65536;
  c.segments = 2;
  c.cache_pages = 0;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  for (unsigned i = 0; i < 6; ++i) {
    auto name = std::to_string(i);
    RequestFile(fs, {Op::Create, kRoot, name});
    RequestFile(fs, {Op::Append, kRoot, name, 0, std::string(15 * kMaxFileBytes, char(i))});
  }
  CHECK(disk.data_ids.size() == 6);
  disk.watched = disk.data_ids[0];
  auto verify = [&](unsigned i) {
    auto data = RequestFile(fs, {Op::PRead, kRoot, std::to_string(i), 0, "", 4096}).data;
    CHECK(data == std::string(4096, char(i)));
  };
  for (unsigned i = 1; i < 5; ++i) {
    verify(0);
    verify(i);
  }
  verify(0);
  CHECK(disk.opens == 1);
  // A gather can pin more sources than the idle budget.
  std::array<Request, 5> requests;
  std::array<const Request*, 5> jobs;
  for (unsigned i = 0; i < jobs.size(); ++i) {
    requests[i] = {Op::PRead, kRoot, std::to_string(i), 0, "", 4096};
    jobs[i] = &requests[i];
  }
  Reply group;
  OK(fs.ReadGroup(jobs, group));
  for (unsigned i = 0; i < jobs.size(); ++i) {
    OK(group.results.at(i).status);
    CHECK(group.results[i].data == std::string(4096, char(i)));
  }
  // Eviction after the gather restored the handle budget.
  verify(1);
  verify(2);
  verify(0);
  CHECK(disk.opens == 2);
}
static void GroupedRanges() {
  Memory disk;
  Config c;
  c.cache_pages = 0;
  FileSystem fs(c, disk);
  OK(fs.Open());
  std::string bytes(3 * kMaxFileBytes, 'a');
  for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = static_cast<char>(i % 241);
  auto id = RequestFile(fs, {Op::Create, kRoot, "f"}).entries[0].inode;
  RequestFile(fs, {Op::PWrite, kRoot, "f", 0, bytes});
  Job a, b, cross, missing, barrier;
  a.request = {Op::PRead, kRoot, "f", 100, "", 2000};
  b.request = {Op::PRead, kRoot, "f", 4090, "", 100};
  cross.request = {Op::PRead, kRoot, "f", 8000, "", kMaxRangeBytes};
  missing.request = {Op::PRead, kRoot, "missing", 0, "", 1};
  barrier.request = {Op::PWrite, kRoot, "f", 0, "x"};
  std::array<Job*, 5> group{&a, &b, &missing, &cross, &barrier};
  GroupPolicy policy;
  CHECK(policy.Count({group.begin(), group.end()}) == 4 && CompatiblePrefix(group) == 4);
  uint32_t mutations = 0;
  auto reads = fs.Counters().content_ranges;
  OK(ApplyGroup(fs, std::span(group).first(4), mutations));
  CHECK(!mutations && fs.Counters().content_ranges - reads == 1);
  CHECK(a.reply.data == bytes.substr(100, 2000) && b.reply.data == bytes.substr(4090, 100));
  CHECK(cross.reply.data == bytes.substr(8000));
  CHECK(missing.code == KYTESTORE_NOT_FOUND && missing.reply.data.empty());

  auto result = RequestFile(fs, {Op::OpenFile, kRoot, "f"}).data;
  Decoder d(result);
  CHECK(d.U64() == id);
  auto token = d.U64();
  RequestFile(fs, {Op::Unlink, kRoot, "f"});
  Job live, closed;
  live.request = {Op::PRead, id, "_", 100, "", 2000};
  live.request.direct = true;
  live.request.token = token;
  closed.request = live.request;
  ++closed.request.token;
  std::array<Job*, 3> handles{&live, &closed, &a};
  CHECK(CompatiblePrefix(handles) == 2);
  OK(ApplyGroup(fs, std::span(handles).first(2), mutations));
  CHECK(live.reply.data == bytes.substr(100, 2000));
  CHECK(closed.code == KYTESTORE_CLOSED && closed.reply.data.empty());
  std::array<Job*, 5> large{&cross, &cross, &cross, &cross, &cross};
  CHECK(policy.Count({large.begin(), large.end()}) == 4 && CompatiblePrefix(large) == 4);
  // The same two differently clipped slices must also work on a cache hit.
  Memory warm;
  Config cached;
  FileSystem hot(cached, warm);
  OK(hot.Open());
  RequestFile(hot, {Op::Create, kRoot, "f"});
  RequestFile(hot, {Op::PWrite, kRoot, "f", 0, bytes});
  std::array<Job*, 2> slices{&a, &b};
  for (int round = 0; round < 2; ++round) {
    a.reply = {};
    b.reply = {};
    OK(ApplyGroup(hot, slices, mutations));
    CHECK(a.reply.data == bytes.substr(100, 2000) && b.reply.data == bytes.substr(4090, 100));
  }
  CHECK(hot.Counters().content_ranges == 1 && hot.Counters().content_hits >= 3);
}
static void Ranges(uint32_t threshold) {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  c.inlined_filesize_upper_limit = threshold;
  c.capacity = 1 << 20;
  auto fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  std::string bytes;
  RequestFile(*fs, {Op::Create, kRoot, "f"});
  std::mt19937 rng(42);
  for (unsigned k = 0; k < 350; ++k) {
    auto offset = rng() % 55000;
    std::string value(rng() % 12000, char(1 + k % 200));
    if (k % 9 == 0) {
      RequestFile(*fs, {Op::Truncate, kRoot, "f", offset});
      bytes.resize(offset);
    } else if (k % 3 == 0) {
      auto r = RequestFile(*fs, {Op::Append, kRoot, "f", 0, value});
      Decoder d(r.data);
      CHECK(d.U64() == bytes.size() && d.Done());
      bytes += value;
    } else {
      RequestFile(*fs, {Op::PWrite, kRoot, "f", offset, value});
      if (!value.empty()) {
        bytes.resize(std::max<size_t>(bytes.size(), offset + value.size()));
        bytes.replace(offset, value.size(), value);
      }
    }
    if (k % 53 == 31) {
      fs = std::make_unique<FileSystem>(c, disk);
      OK(fs->Open());
    }
    auto all = RequestFile(*fs, {Op::PRead, kRoot, "f", 0, "", kMaxRangeBytes});
    CHECK(all.data == bytes);
    CHECK(RequestFile(*fs, {Op::Lookup, kRoot, "f"}).entries[0].size == bytes.size());
  }
  uint64_t large = (1ULL << 36) + 4093;
  RequestFile(*fs, {Op::PWrite, kRoot, "f", large, "abcdefgh"});
  CHECK(RequestFile(*fs, {Op::Lookup, kRoot, "f"}).entries[0].size == large + 8);
  CHECK(RequestFile(*fs, {Op::PRead, kRoot, "f", large - 3, "", 14}).data == std::string(3, 0) + "abcdefgh");
  RequestFile(*fs, {Op::Truncate, kRoot, "f", large + 2});
  RequestFile(*fs, {Op::Truncate, kRoot, "f", large + 15});
  CHECK(RequestFile(*fs, {Op::PRead, kRoot, "f", large, "", 25}).data == "ab" + std::string(13, 0));
  RequestFile(*fs, {Op::PWrite, kRoot, "f", INT64_MAX, "x"}, KYTESTORE_INVALID_ARGUMENT);
  RequestFile(*fs, {Op::Read, kRoot, "f"}, KYTESTORE_REQUEST_TOO_LARGE);
  RequestFile(*fs, {Op::Truncate, kRoot, "f", 0});
  CHECK(RequestFile(*fs, {Op::Read, kRoot, "f"}).data.empty());
}
static void Cleaning() {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  c.capacity = 2 << 20;
  auto fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  const auto first = SegmentId{1, disk.next + 1};
  std::string block(kMaxRangeBytes, 'p');
  RequestFile(*fs, {Op::Create, kRoot, "a"});
  RequestFile(*fs, {Op::PWrite, kRoot, "a", 0, block});
  RequestFile(*fs, {Op::Append, kRoot, "a", 0, block});
  RequestFile(*fs, {Op::Append, kRoot, "a", 0, block});
  RequestFile(*fs, {Op::PWrite, kRoot, "a", 0, std::string(140000, 'w')});
  CHECK(disk.objects.contains(first));
  RequestFile(*fs, {Op::Maintain, kRoot, "", 0, "", 1});
  CHECK(fs->Counters().data_gc_bytes && disk.objects.contains(first));
  // A new overwrite and a concurrent truncate invalidate records beyond the cursor.
  RequestFile(*fs, {Op::PWrite, kRoot, "a", 690000, "new"});
  RequestFile(*fs, {Op::Truncate, kRoot, "a", 730000});
  fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  for (int n = 0; n < 6 && disk.objects.contains(first); n++) RequestFile(*fs, {Op::Maintain, kRoot, "", 0, "", 1});
  CHECK(!disk.objects.contains(first));
  CHECK(fs->Counters().data_gc_retired == 1);
  FileSystem next(c, disk);
  OK(next.Open());
  auto want = block + block + block;
  want.resize(730000);
  want.replace(690000, 3, "new");
  want.replace(0, 140000, 140000, 'w');
  for (size_t offset = 0; offset < want.size(); offset += kMaxRangeBytes)
    CHECK(RequestFile(next, {Op::PRead, kRoot, "a", offset, "", kMaxRangeBytes}).data ==
          want.substr(offset, kMaxRangeBytes));
  RequestFile(next, {Op::Unlink, kRoot, "a"});
  auto scans = next.Counters().data_gc_scanned;
  for (int i = 0; i < 6; ++i) RequestFile(next, {Op::Maintain});
  CHECK(next.Counters().data_gc_scanned == scans && next.Counters().data_gc_retired);
}
static void GcFailure() {
  for (int mode = 0; mode < 4; ++mode) {
    Memory disk;
    Config c;
    c.verify_on_open = true;
    FileSystem fs(c, disk);
    OK(fs.Open());
    auto first = SegmentId{1, disk.next + 1};
    std::string data(2048, 'w');
    for (auto name : {"a", "b"}) RequestFile(fs, {Op::Create, kRoot, name, 0, data});
    RequestFile(fs, {Op::Unlink, kRoot, "b"});
    if (mode < 2) {
      auto& bytes = *disk.objects.at(first);
      if (mode) {
        disk.faults.damaged = &bytes;
        disk.faults.bad_offset = kDataHeader;
      } else
        bytes.at(0) ^= 1;
      RequestFile(fs, {Op::Maintain}, mode ? KYTESTORE_CRC_FAILED : KYTESTORE_CORRUPTION);
      if (!mode) bytes.at(0) ^= 1;
      disk.faults.damaged = nullptr;
    } else {
      disk.faults.lose_reply = mode == 2;
      disk.faults.fail_publish = mode == 3;
      Reply r;
      OK(fs.Apply({Op::Maintain}, r));
      CHECK(!fs.Commit(1).ok());
      disk.faults = {};
    }
    CHECK(disk.objects.contains(first));
    FileSystem next(c, disk);
    OK(next.Open());
    CHECK(RequestFile(next, {Op::Read, kRoot, "a"}).data == data);
    RequestFile(next, {Op::Read, kRoot, "b"}, KYTESTORE_NOT_FOUND);
  }
}
static void OverwriteBatch() {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  std::string full(kMaxFileBytes, 'a');
  std::string final(kMaxFileBytes, 'b');
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    RequestFile(fs, {Op::Create, kRoot, "one", 0, full});
    RequestFile(fs, {Op::Append, kRoot, "one", 0, full});
    RequestFile(fs, {Op::Create, kRoot, "two", 0, "small"});
    RequestFile(fs, {Op::Mkdir, kRoot, "dir"});
    Request batch{Op::Write};
    batch.batch = {{"one", full}, {"missing", full}, {"two", final}, {"one", "end"}, {"dir", full}};
    auto before = fs.Counters();
    auto result = RequestFile(fs, batch);
    for (auto i : {0, 2, 3}) OK(result.results.at(i).status);
    CHECK(result.results.at(1).status.code == KYTESTORE_NOT_FOUND);
    CHECK(result.results.at(4).status.code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(fs.Counters().data_bytes - before.data_bytes == full.size() + kDataHeader);
    CHECK(fs.Counters().data_live_bytes == full.size() + kDataHeader);
    CHECK(fs.Counters().content_ranges == before.content_ranges);
  }
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  CHECK(RequestFile(reopened, {Op::Read, kRoot, "one"}).data == "end");
  CHECK(RequestFile(reopened, {Op::Read, kRoot, "two"}).data == final);
  RequestFile(reopened, {Op::Lookup, kRoot, "missing"}, KYTESTORE_NOT_FOUND);
}
static void MoveFilesBetweenDirectories() {
  Config c;
  c.cache_pages = 0;
  c.verify_on_open = true;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  auto a = RequestFile(fs, {Op::Mkdir, kRoot, "a"}).entries.at(0).inode;
  auto b = RequestFile(fs, {Op::Mkdir, kRoot, "b"}).entries.at(0).inode;
  RequestFile(fs, {Op::Create, b, "taken", 0, "original"});
  Request create{Op::Create, a};
  Request move{Op::Rename, a, "", b};
  for (size_t i = 0; i < kMaxBatch - 4; ++i) {
    auto name = "f-" + std::to_string(i);
    create.batch.push_back({name, i ? name : std::string(kMaxFileBytes, 'x')});
    move.batch.push_back({name, name});
  }
  create.batch.push_back({"stay", "left"});
  auto files = RequestFile(fs, create).results;
  move.batch.insert(move.batch.end(), {{"stay", "taken"}, {"stay", "f-0"}, {"f-1", "missing"}, {"absent", "none"}});
  // Reopen on a packed checkpoint. Damage the actual name leaf in the
  // immutable page Blob, not the active WAL that no lookup should read.
  c.pack_on_open = true;
  FileSystem cold(c, disk);
  OK(cold.Open());
  auto before = cold.Counters();
  disk.faults.damaged = disk.objects.at({1, disk.active.low - 1}).get();
  disk.faults.bad_offset = disk.faults.damaged->size() - 1;
  RequestFile(cold, move, KYTESTORE_CRC_FAILED);
  disk.faults.damaged = nullptr;
  CHECK(cold.Counters().appends == before.appends);
  before = cold.Counters();
  auto moved = RequestFile(cold, move);
  CHECK(moved.results.size() == kMaxBatch);
  for (size_t i = 0; i < kMaxBatch - 4; ++i) OK(moved.results[i].status);
  CHECK(moved.results[kMaxBatch - 4].status.code == KYTESTORE_ALREADY_EXISTS);
  CHECK(moved.results[kMaxBatch - 3].status.code == KYTESTORE_ALREADY_EXISTS);
  CHECK(moved.results[kMaxBatch - 2].status.code == KYTESTORE_NOT_FOUND);
  CHECK(moved.results.back().status.code == KYTESTORE_NOT_FOUND);
  // Names and timestamps share one gather. The cold writer may reload
  // the base once when this batch forces its delta to consolidate.
  auto after = cold.Counters();
  CHECK(after.read_calls <= before.read_calls + 2 && after.page_reads > before.page_reads &&
        after.page_reads <= before.page_reads + 3);
  CHECK(after.syncs == before.syncs + 1 && after.appends == before.appends + 1);
  CHECK(after.data_appends == before.data_appends && after.content_ranges == before.content_ranges);
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  for (size_t i = 0; i < kMaxBatch - 4; ++i) {
    const auto& item = create.batch[i];
    RequestFile(reopened, {Op::Lookup, a, item.name}, KYTESTORE_NOT_FOUND);
    CHECK(RequestFile(reopened, {Op::Lookup, b, item.name}).entries.at(0).inode == files[i].entry.inode);
    CHECK(RequestFile(reopened, {Op::Read, b, item.name}).data == item.data);
  }
  CHECK(RequestFile(reopened, {Op::Read, a, "stay"}).data == "left");
  CHECK(RequestFile(reopened, {Op::Read, b, "taken"}).data == "original");
}

static void MoveFilesAtCapacity() {
  Config c;
  c.capacity = 32768;
  c.segments = 1;
  c.verify_on_open = true;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  auto dst = RequestFile(fs, {Op::Mkdir, kRoot, "dst"}).entries.at(0).inode;
  Request create{Op::Create, kRoot};
  Request move{Op::Rename, kRoot, "", dst};
  // Grow the keys without a common prefix. The initial files fit in one
  // segment, but all the long destination names together exceed it.
  for (unsigned i = 0; i < kMaxBatch; ++i) {
    auto key = std::to_string(i);
    create.batch.push_back({std::string(128, char('a' + i % 26)) + key, std::string(64, char(i))});
    move.batch.push_back({create.batch.back().name, std::string(250, char('0' + i)) + key});
  }
  auto files = RequestFile(fs, create).results;
  auto results = RequestFile(fs, move).results;
  CHECK(results.size() == kMaxBatch);
  FileSystem recovered(c, disk);
  OK(recovered.Open());
  unsigned accepted = 0;
  for (size_t i = 0; i < results.size(); ++i) {
    const auto& item = move.batch[i];
    bool moved = results[i].status.ok();
    if (moved)
      ++accepted;
    else
      CHECK(results[i].status.code == KYTESTORE_NO_SPACE);
    auto file = RequestFile(recovered, {Op::Lookup, moved ? dst : kRoot, moved ? item.data : item.name});
    CHECK(file.entries.at(0).inode == files.at(i).entry.inode);
    RequestFile(recovered, {Op::Lookup, moved ? kRoot : dst, moved ? item.name : item.data}, KYTESTORE_NOT_FOUND);
  }
  CHECK(accepted > 0 && accepted < results.size());
}

static void MoveDirectoryInFileBatch() {
  Config c;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  auto dst = RequestFile(fs, {Op::Mkdir, kRoot, "dst"}).entries.at(0).inode;
  auto dir = RequestFile(fs, {Op::Mkdir, kRoot, "dir"}).entries.at(0).inode;
  RequestFile(fs, {Op::Create, kRoot, "first", 0, "before"});
  RequestFile(fs, {Op::Create, kRoot, "last", 0, "after"});
  Request move{Op::Rename, kRoot, "", dst};
  move.batch = {{"first", "a"}, {"dir", "moved"}, {"dst", "cycle"}, {"last", "b"}};
  auto moved = RequestFile(fs, move);
  CHECK(moved.results.size() == 4);
  for (auto i : {0, 1, 3}) OK(moved.results[i].status);
  CHECK(moved.results[2].status.code == KYTESTORE_INVALID_ARGUMENT);
  // The ordered path must have installed the new parent before the next
  // request checks whether moving the destination under its child is legal.
  RequestFile(fs, {Op::Rename, kRoot, "dst", dir, "cycle"}, KYTESTORE_INVALID_ARGUMENT);
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  CHECK(RequestFile(reopened, {Op::Lookup, dst, "moved"}).entries.at(0).inode == dir);
  CHECK(RequestFile(reopened, {Op::Read, dst, "a"}).data == "before");
  CHECK(RequestFile(reopened, {Op::Read, dst, "b"}).data == "after");
  RequestFile(reopened, {Op::Rename, kRoot, "dst", dir, "cycle"}, KYTESTORE_INVALID_ARGUMENT);
}

static void OrderedNames() {
  Memory disk;
  Config c;
  c.cache_pages = 0;
  FileSystem fs(c, disk);
  OK(fs.Open());
  auto id = RequestFile(fs, {Op::Create, kRoot, "a", 0, std::string(4096, 'x')}).entries.at(0).inode;
  auto dir = RequestFile(fs, {Op::Mkdir, kRoot, "dir"}).entries.at(0).inode;
  Request batch{Op::Rename, kRoot, "", kRoot};
  batch.batch = {{"a", "b"}, {"a", "c"}, {"dir", "b"}, {"dir", "dir"}, {"b", "c"}, {"dir", "a"}};
  const auto before = fs.Counters();
  auto result = RequestFile(fs, batch);
  CHECK(result.results.size() == batch.batch.size());
  CHECK(result.results[1].status.code == KYTESTORE_NOT_FOUND);
  CHECK(result.results[2].status.code == KYTESTORE_ALREADY_EXISTS);
  for (unsigned i : {0u, 3u, 4u, 5u}) OK(result.results[i].status);
  CHECK(fs.Counters().page_reads <= before.page_reads + 1);
  CHECK(fs.Counters().data_appends == before.data_appends && fs.Counters().content_ranges == before.content_ranges);
  FileSystem next(c, disk);
  OK(next.Open());
  CHECK(RequestFile(next, {Op::Lookup, kRoot, "c"}).entries[0].inode == id);
  CHECK(RequestFile(next, {Op::Lookup, kRoot, "a"}).entries[0].inode == dir);
  RequestFile(next, {Op::Lookup, kRoot, "b"}, KYTESTORE_NOT_FOUND);
  RequestFile(next, {Op::Lookup, kRoot, "dir"}, KYTESTORE_NOT_FOUND);
  RequestFile(next, {Op::Create, kRoot, "other", 0, "lost"});
  batch.op = Op::Replace;
  batch.batch = {{"c", "other"}, {"other", "a"}};
  result = RequestFile(next, batch);
  OK(result.results[0].status);
  CHECK(result.results[1].status.code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(RequestFile(next, {Op::Lookup, kRoot, "other"}).entries[0].inode == id);
}
static void BatchedOverwrite() {
  Config c;
  c.cache_pages = 0;
  c.verify_on_open = true;
  Memory disk;
  std::string expected(32 * kMaxFileBytes, 'a');
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    RequestFile(fs, {Op::Create, kRoot, "f"});
    RequestFile(fs, {Op::PWrite, kRoot, "f", 0, expected});
    CHECK(!fs.Counters().content_ranges);
    auto& bytes = *disk.objects.at(disk.data_ids.front());
    auto before = fs.Counters();
    auto patch = Request{Op::PWrite, kRoot, "f", 1, std::string(expected.size() - 2, 'z')};
    disk.faults.damaged = &bytes;
    disk.faults.bad_offset = bytes.size() - 1;
    RequestFile(fs, patch, KYTESTORE_CRC_FAILED);
    disk.faults.damaged = nullptr;
    CHECK(fs.Counters().data_bytes == before.data_bytes && fs.Counters().data_live_bytes == before.data_live_bytes);
    CHECK(RequestFile(fs, {Op::PRead, kRoot, "f", 0, "", kMaxRangeBytes}).data == expected);
    before = fs.Counters();
    RequestFile(fs, patch);
    expected.replace(1, patch.data.size(), patch.data);
    const auto& after = fs.Counters();
    CHECK(after.content_ranges == before.content_ranges + 2);
    // Both boundaries share one data gather in addition to the cold metadata reads.
    CHECK(after.read_calls - before.read_calls == after.page_reads - before.page_reads + 1);
    CHECK(after.data_live_bytes == before.data_live_bytes && after.data_appends == before.data_appends + 1);
  }
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  CHECK(RequestFile(reopened, {Op::PRead, kRoot, "f", 0, "", kMaxRangeBytes}).data == expected);
}
static void ColdHandleGroup() {
  Config c;
  c.cache_pages = 0;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  std::array<Request, 8> reads;
  std::array<const Request*, 8> jobs;
  for (unsigned i = 0; i < reads.size(); ++i) {
    auto name = std::to_string(i);
    RequestFile(fs, {Op::Create, kRoot, name, 0, name});
    auto handle = RequestFile(fs, {Op::OpenFile, kRoot, name}).data;
    Decoder d(handle);
    auto& r = reads[i];
    r = {Op::PRead, d.U64(), "_", 0, "", 1};
    r.token = d.U64();
    r.direct = true;
    jobs[i] = &r;
  }
  const auto before_single = fs.Counters().read_calls;
  CHECK(RequestFile(fs, reads.front()).data == "0");
  CHECK(fs.Counters().read_calls <= before_single + 1);
  ++reads.back().token;
  auto before = fs.Counters();
  Reply out;
  OK(fs.ReadGroup(jobs, out));
  CHECK(fs.Counters().page_reads <= before.page_reads + 2 && fs.Counters().read_calls <= before.read_calls + 1);
  for (unsigned i = 0; i + 1 < reads.size(); ++i) CHECK(out.results.at(i).data == std::to_string(i));
  CHECK(out.results.back().status.code == KYTESTORE_CLOSED && out.results.back().data.empty());
}
static void ColdStatisticsAndRenewal() {
  Memory disk;
  Config c;
  c.cache_pages = 0;
  constexpr auto stored = kMaxFileBytes + kDataHeader;
  auto check = [](FileSystem& fs, uint64_t live, uint64_t total) {
    const auto reads = fs.Counters().read_calls;
    Stats stats;
    for (unsigned i = 0; i < 3; ++i) {
      CHECK(DecodeStats(RequestFile(fs, {Op::Stats}).data, stats));
      CHECK(stats.data_segments == (total ? 1 : 0) && stats.data_live_bytes == live &&
            stats.data_storage_bytes == total);
    }
    CHECK(fs.Counters().read_calls == reads);
  };
  Request renew{Op::RenewFile, kRoot, "_"};
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    check(fs, 0, 0);
    std::string data(kMaxFileBytes, 'x');
    RequestFile(fs, {Op::Create, kRoot, "cold", 0, data});
    check(fs, stored, stored);
    RequestFile(fs, {Op::Write, kRoot, "cold", 0, data});
    check(fs, stored, 2 * stored);
    auto handle = RequestFile(fs, {Op::OpenFile, kRoot, "cold"}).data;
    Decoder d(handle);
    renew.direct = true;
    renew.parent = d.U64();
    renew.token = d.U64();
    CHECK(renew.token && d.Done());
    RequestFile(fs, {Op::Unlink, kRoot, "cold"});
  }
  FileSystem next(c, disk);
  OK(next.Open());
  check(next, stored, 2 * stored);
  auto reads = next.Counters().page_reads;
  RequestFile(next, renew);
  CHECK(next.Counters().page_reads == reads + 1);
  auto close = renew;
  close.op = Op::CloseFile;
  RequestFile(next, close);
  RequestFile(next, renew, KYTESTORE_CLOSED);
  check(next, 0, 2 * stored);
  RequestFile(next, {Op::Maintain});
  check(next, 0, 0);
}
static void OpenEdits() {
  Memory disk;
  Config config;
  config.verify_on_open = true;
  config.cache_pages = 0;
  uint64_t now = 400000;
  auto reopen = [&] {
    auto fs = std::make_unique<FileSystem>(config, disk, [&] { return now; });
    OK(fs->Open());
    return fs;
  };
  auto fs = reopen();
  Request request{Op::OpenFile, kRoot, "new"};
  request.limit = kOpenTruncate;
  RequestFile(*fs, request, KYTESTORE_NOT_FOUND);
  for (uint32_t flags : {kOpenExclusive, kOpenMask + 1, UINT32_MAX}) {
    request.limit = flags;
    CHECK(Validate(request, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  }
  request.limit = kOpenCreate | kOpenExclusive;
  OpenToken first, other;
  CHECK(DecodeHandle(RequestFile(*fs, request).data, first));
  CHECK(first.inode && first.token);
  Request stat{Op::Lookup, first.inode, "_"};
  stat.token = first.token;
  CHECK(Validate(stat, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  stat.direct = true;
  auto invalid = stat;
  invalid.op = Op::OpenFile;
  invalid.token = 0;
  invalid.limit = kOpenCreate;
  CHECK(Validate(invalid, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  invalid.limit = kOpenTruncate;
  OK(Validate(invalid, 0, 1));
  invalid.op = Op::RenewFile;
  invalid.token = first.token;
  CHECK(Validate(invalid, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  fs = reopen();
  auto info = RequestFile(*fs, stat).entries.at(0);
  CHECK(info.inode == first.inode && info.size == 0);
  std::string external(kMaxFileBytes, 'x');
  RequestFile(*fs, {Op::Write, kRoot, "new", 0, external});
  request.limit |= kOpenTruncate;
  RequestFile(*fs, request, KYTESTORE_ALREADY_EXISTS);
  request.limit = kOpenCreate;
  CHECK(DecodeHandle(RequestFile(*fs, request).data, other));
  CHECK(other.inode == first.inode && other.token != first.token);
  CHECK(RequestFile(*fs, stat).entries.at(0).size == external.size());
  CHECK(RequestFile(*fs, {Op::Read, kRoot, "new"}).data == external);
  request.limit = kOpenTruncate;
  CHECK(DecodeHandle(RequestFile(*fs, request).data, other));
  CHECK(other.inode == first.inode);
  RequestFile(*fs, {Op::Unlink, kRoot, "new"});
  RequestFile(*fs, {Op::Create, kRoot, "new", 0, "different"});
  fs = reopen();
  info = RequestFile(*fs, stat).entries.at(0);
  CHECK(info.inode == first.inode && info.size == 0);
  now += kFileLeaseMs;
  RequestFile(*fs, stat, KYTESTORE_CLOSED);
  RequestFile(*fs, {Op::Maintain});
  CHECK(RequestFile(*fs, {Op::Read, kRoot, "new"}).data == "different");
}

static void Handles() {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  uint64_t now = 120000;
  auto open = [&]() {
    auto fs = std::make_unique<FileSystem>(c, disk, [&] { return now; });
    OK(fs->Open());
    return fs;
  };
  auto fs = open();
  auto id = RequestFile(*fs, {Op::Create, kRoot, "f", 0, std::string(2048, 'x')}).entries[0].inode;
  auto handle = [&]() {
    auto data = RequestFile(*fs, {Op::OpenFile, kRoot, "f"}).data;
    Decoder d(data);
    CHECK(d.U64() == id);
    Request h{Op::PRead, id, "_", 0, "", 128};
    h.direct = true;
    h.token = d.U64();
    CHECK(h.token && d.Done());
    return h;
  };
  auto a = handle(), b = handle();
  CHECK(a.token != b.token);
  RequestFile(*fs, {Op::Unlink, kRoot, "f"});
  RequestFile(*fs, {Op::Create, kRoot, "f", 0, "new inode"});
  fs = open();
  CHECK(RequestFile(*fs, a).data == std::string(128, 'x'));
  Request write = a;
  write.op = Op::PWrite;
  write.limit = 0;
  write.data = "hello";
  RequestFile(*fs, write);
  CHECK(RequestFile(*fs, b).data.starts_with("hello"));
  CHECK(RequestFile(*fs, {Op::Read, kRoot, "f"}).data == "new inode");
  now += kFileLeaseMs - 1;
  Request renew = b;
  renew.op = Op::RenewFile;
  renew.limit = 0;
  RequestFile(*fs, renew);
  now += 2;
  RequestFile(*fs, a, KYTESTORE_CLOSED);
  {
    // Same inode and range, different tokens. A replacement at the old path
    // must never satisfy either open, including after owner recovery.
    Request group{Op::ReadRanges};
    group.direct = group.handle_ranges = true;
    group.batch = {{EncodeHandle({id, a.token}), RangeSpec(0, 5)},
                   {EncodeHandle({id, b.token}), RangeSpec(0, 5)},
                   {EncodeHandle({id, b.token}), RangeSpec(2046, 5)},
                   {EncodeHandle({id, b.token}), RangeSpec(2048, 5)}};
    Request wire;
    CHECK(DecodePeerRequest(EncodeRequest(group), wire));
    Reply result, decoded;
    fs->Attach(wire);
    OK(fs->Apply(wire, result));
    OK(DecodeReply(EncodeReply(result, KYTESTORE_OK), decoded, kMaxReadRpcItems, true));
    CHECK(decoded.results.size() == 4);
    const auto& rows = decoded.results;
    CHECK(rows[0].status.code == KYTESTORE_CLOSED && rows[0].data.empty() && !rows[0].entry.inode);
    CHECK(rows[1].status.ok() && rows[1].entry.inode == id && rows[1].data == "hello");
    CHECK(rows[2].status.ok() && rows[2].data == "xx");
    CHECK(rows[3].status.ok() && rows[3].data.empty());
  }
  RequestFile(*fs, {Op::Maintain});
  CHECK(RequestFile(*fs, b).data.starts_with("hello"));
  fs = open();
  Request close = b;
  close.op = Op::CloseFile;
  close.limit = 0;
  RequestFile(*fs, close);
  RequestFile(*fs, b, KYTESTORE_CLOSED);
  RequestFile(*fs, {Op::Maintain});
  CHECK(fs->Counters().data_gc_retired);
  id = RequestFile(*fs, {Op::Lookup, kRoot, "f"}).entries[0].inode;
  auto expired = handle();
  RequestFile(*fs, {Op::Unlink, kRoot, "f"});
  now += kFileLeaseMs;
  fs = open();
  RequestFile(*fs, {Op::Maintain});
  RequestFile(*fs, expired, KYTESTORE_CLOSED);
  expired.token = 0;
  RequestFile(*fs, expired, KYTESTORE_NOT_FOUND);
}
static void AuditBeforeSweep(bool overlap) {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  FileSystem fs(c, disk);
  OK(fs.Open());
  auto id = SegmentId{1, disk.next + 1};
  RequestFile(fs, {Op::Create, kRoot, "data", 0, std::string(2048, 'x')});
  // A syntactically valid usage record can still be wrong.
  // Inject the inconsistent catalog row through Tables and forbid a new publication.
  {
    Journal journal(c, disk);
    Parents parents(0);
    OK(journal.Recover(parents, {}));
    Tables t(journal);
    UsageRecord usage{2048 + kDataHeader, 0};
    if (overlap) {
      usage.live = usage.end;
      usage.end *= 2;
      CHECK(usage.gaps.Add(0, usage.live));
    }
    // A transaction preview must never change the gauges. The real edit
    // below may be admitted only once, against the original live count.
    {
      const auto before = journal.Counters();
      Tables preview(journal);
      OK(preview.Put(kDataCatalog, id.low, id.high, usage.Encode()));
      OK(preview.Put(kRetiredFiles, 65536, 0, "preview"));
      OK(preview.Stage(c.capacity, true));
      CHECK(before.data_segments == journal.Counters().data_segments);
      CHECK(before.data_live_bytes == journal.Counters().data_live_bytes);
      CHECK(before.data_storage_bytes == journal.Counters().data_storage_bytes);
      CHECK(before.pending_unlinks == journal.Counters().pending_unlinks);
    }
    OK(t.Put(kDataCatalog, id.low, id.high, usage.Encode()));
    OK(t.Stage(c.capacity));
    CHECK(journal.Counters().data_live_bytes == usage.live && journal.Counters().data_storage_bytes == usage.end);
    OK(journal.Commit(1));
  }
  auto before = disk.active;
  FileSystem next(c, disk);
  CHECK(next.Open().code == KYTESTORE_CORRUPTION);
  CHECK(disk.active == before && disk.objects.contains(id));
}
static void BatchRetirement() {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  c.capacity = 32768;
  c.segments = 3;
  FileSystem fs(c, disk);
  OK(fs.Open());
  Request create{Op::Create}, remove{Op::Unlink};
  for (int i = 0; i < 64; ++i) {
    create.batch.push_back({std::to_string(i), std::string(4096, char(i))});
    remove.batch.push_back({std::to_string(i)});
  }
  RequestFile(fs, create);
  auto blobs = fs.Counters().data_appends;
  CHECK(blobs == 10 && blobs > c.segments);
  FileSystem reopened(c, disk);
  OK(reopened.Open());
  Request read{Op::Read};
  read.batch = remove.batch;
  auto result = RequestFile(reopened, read);
  for (int i = 0; i < 64; ++i) CHECK(result.results[i].data == create.batch[i].data);
  RequestFile(reopened, remove);
  auto collections = reopened.Counters().collections;
  RequestFile(reopened, {Op::Maintain});
  CHECK(reopened.Counters().data_gc_retired == blobs);
  CHECK(!reopened.Counters().data_gc_scanned);
  CHECK(reopened.Counters().collections == collections + 1);
  FileSystem final(c, disk);
  OK(final.Open());
  Stats stats;
  CHECK(DecodeStats(RequestFile(final, {Op::Stats}).data, stats));
  CHECK(!stats.data_segments && !stats.data_storage_bytes && !stats.data_live_bytes);
}
// Reuse the same names, stop writing and drain the dead catalog across the
// 32-Blob retirement limit. Hold a real open reference across a restart and
// verify that neither GC nor name reuse exposes a different inode's bytes.
static void Churn() {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  c.capacity = 32768;
  c.segments = 8;
  for (unsigned epoch = 1; epoch <= 10; ++epoch) {
    FileSystem fs(c, disk);
    OK(fs.Open());
    const auto open_name = std::string("0");
    uint64_t token = 0;
    Inode id = 0;
    for (unsigned group = 0; group < 4; ++group) {
      Request create{Op::Create}, remove{Op::Unlink};
      for (unsigned j = 0; j < 64; ++j) {
        auto name = std::to_string(64 * group + j);
        create.batch.push_back({name, std::string(4096, char(epoch + group))});
        remove.batch.push_back({name});
      }
      for (auto& item : RequestFile(fs, create).results) OK(item.status);
      if (!group) {
        auto handle = RequestFile(fs, {Op::OpenFile, kRoot, open_name}).data;
        Decoder d(handle);
        id = d.U64();
        token = d.U64();
        CHECK(d.Done() && token && id);
      }
      for (auto& item : RequestFile(fs, remove).results) OK(item.status);
    }
    RequestFile(fs, {Op::Maintain});
    CHECK(fs.Counters().data_gc_retired == 32 && !fs.Counters().data_gc_scanned);
    FileSystem next(c, disk);
    OK(next.Open());
    RequestFile(next, {Op::Create, kRoot, open_name, 0, "new"});
    for (unsigned i = 0; i < 4; ++i) RequestFile(next, {Op::Maintain});
    Request read{Op::PRead, id, "_", 0, "", 4096};
    read.direct = true;
    read.token = token;
    CHECK(RequestFile(next, read).data == std::string(4096, char(epoch)));
    CHECK(RequestFile(next, {Op::Read, kRoot, open_name}).data == "new");
    read.op = Op::CloseFile;
    read.limit = 0;
    RequestFile(next, read);
    RequestFile(next, {Op::Unlink, kRoot, open_name});
    for (unsigned i = 0; i < 4; ++i) RequestFile(next, {Op::Maintain});
    Stats stats;
    CHECK(DecodeStats(RequestFile(next, {Op::Stats}).data, stats));
    CHECK(!stats.data_segments && !stats.data_storage_bytes && !stats.data_live_bytes);
    CHECK(!disk.data_ids.empty());
    for (auto segment : disk.data_ids) CHECK(!disk.objects.contains(segment));
    disk.data_ids.clear();
  }
}
static void Ingest() {
  Memory disk;
  FileSystem fs({}, disk);
  OK(fs.Open());
  Request batch{Op::Create};
  for (unsigned i = 0; i < 128; ++i) batch.batch.push_back({std::to_string(i), std::string(1024, 'z')});
  auto out = RequestFile(fs, batch);
  CHECK(out.results.size() == 128);
  CHECK(!fs.Counters().data_appends);
  for (auto& r : batch.batch) {
    r.name += "x";
    r.data.push_back('!');
  }
  RequestFile(fs, batch);
  CHECK(fs.Counters().data_appends == 1 && fs.Counters().data_syncs == 1 && fs.Counters().syncs == 2);
  for (unsigned pass = 0; pass < 2; ++pass) {
    FileSystem reopened({}, disk);
    OK(reopened.Open());
    for (auto& item : batch.batch) {
      CHECK(RequestFile(reopened, {Op::Read, kRoot, item.name}).data == item.data);
    }
  }
}
// Preserve per-request results when independent full ingest RPCs share one publication.
static void SharedIngestCommit() {
  Memory disk;
  const std::string first(4096, 'a'), second(4096, 'b');
  constexpr auto files = kMaxIngestRpcFiles;
  {
    FileSystem fs({}, disk);
    OK(fs.Open());
    Request a{Op::Create}, b{Op::Create};
    for (unsigned i = 0; i < files; ++i) {
      a.batch.push_back({std::to_string(i), first});
      b.batch.push_back({std::to_string(files - 1 + i), second});
    }
    Reply one, two;
    OK(fs.Apply(a, one));
    OK(fs.Apply(b, two));
    CHECK(one.results.size() == files && two.results.size() == files);
    for (auto& r : one.results) CHECK(r.status.ok());
    CHECK(two.results.front().status.code == KYTESTORE_ALREADY_EXISTS);
    for (unsigned i = 1; i < files; ++i) CHECK(two.results[i].status.ok());
    CHECK(!fs.Counters().data_appends && !fs.Counters().syncs);
    OK(fs.Commit(2 * files - 1));
    CHECK(fs.Counters().data_appends == 1 && fs.Counters().data_syncs == 1 && fs.Counters().syncs == 1);
  }
  FileSystem reopened({}, disk);
  OK(reopened.Open());
  CHECK(RequestFile(reopened, {Op::Read, kRoot, std::to_string(files - 1)}).data == first);
  CHECK(RequestFile(reopened, {Op::Read, kRoot, std::to_string(2 * files - 2)}).data == second);
  RequestFile(reopened, {Op::Lookup, kRoot, std::to_string(2 * files - 1)}, KYTESTORE_NOT_FOUND);
}

// Defer CS work until the sequencer joins it. No metadata append is safe before every data receipt,
// even when the preceding head is recovered from its tail by another process.
static void DataBarriers() {
  enum class Fault { None, Admission, Append, Publication, Metadata };
  for (auto fault : {Fault::None, Fault::Admission, Fault::Append, Fault::Publication, Fault::Metadata}) {
    Config c;
    c.capacity = 32768;  // Seven 4 KiB records per Data Blob, including back pointers.
    c.verify_on_open = true;
    Memory disk;
    Request input{Op::Create};
    for (size_t i = 0; i < 18; ++i)
      input.batch.push_back({std::to_string(i), std::string(4096, static_cast<char>('a' + i))});
    {
      FileSystem fs(c, disk);
      OK(fs.Open());
      RequestFile(fs, {Op::Create, kRoot, "previous", 0, "kept"});
      const auto before = *disk.head;
      Reply reply;
      OK(fs.Apply(input, reply));
      CHECK(disk.data_ids.size() == 3);
      size_t admitted = 0, finished = 0, meta = 0;
      disk.faults.start_data = [&](SegmentId id, bool terminal) {
        CHECK(id == disk.data_ids.at(admitted) && terminal == (admitted < 2));
        CHECK(admitted - finished < 2);
        if (fault == Fault::Admission && admitted == 1) return Error(KYTESTORE_BUSY);
        ++admitted;
        return Status{};
      };
      disk.faults.before_append = [&](SegmentId id, uint64_t) {
        if (id == disk.active) {
          ++meta;
          CHECK(finished == 3 && admitted == 3);
          return fault == Fault::Metadata ? Error(KYTESTORE_IO_ERROR) : Status{};
        }
        CHECK(id == disk.data_ids.at(finished));
        if (fault != Fault::Admission && !finished) CHECK(admitted == 2);
        ++finished;
        return fault == Fault::Append && finished == 1 ? Error(KYTESTORE_IO_ERROR) : Status{};
      };
      disk.faults.after_sync = [&] {
        return fault == Fault::Publication && finished == 2 ? Error(KYTESTORE_OUTCOME_UNKNOWN) : Status{};
      };
      auto s = fs.Commit(input.batch.size());
      CHECK(s.ok() == (fault == Fault::None));
      CHECK(finished == admitted);
      CHECK(meta == (fault == Fault::None || fault == Fault::Metadata));
      if (!s.ok()) CHECK(*disk.head == before);
      if (fault == Fault::Publication) CHECK(s.code == KYTESTORE_OUTCOME_UNKNOWN);
      disk.faults = {};
    }
    FileSystem recovered(c, disk);
    OK(recovered.Open());
    CHECK(RequestFile(recovered, {Op::Read, kRoot, "previous"}).data == "kept");
    for (const auto& item : input.batch) {
      if (fault == Fault::None)
        CHECK(RequestFile(recovered, {Op::Read, kRoot, item.name}).data == item.data);
      else
        RequestFile(recovered, {Op::Lookup, kRoot, item.name}, KYTESTORE_NOT_FOUND);
    }
  }
}

// A large inline batch plus one external record forces the replacement checkpoint path.
// Even the first checkpoint part must wait for the external Data Blob's publication.
static void IngestCheckpoint() {
  for (bool lose_receipt : {false, true}) {
    Memory disk;
    const std::string external(4096, 'x');
    {
      Config config;
      config.cache_pages = 8;  // Force a checkpoint after this oversized group.
      FileSystem fs(config, disk);
      OK(fs.Open());
      const auto head = disk.active;
      for (unsigned i = 0; i < kMaxCommitItems; i += kMaxIngestRpcFiles) {
        Request batch{Op::Create};
        for (unsigned j = 0; j < kMaxIngestRpcFiles; ++j)
          batch.batch.push_back({std::to_string(i + j), i + j ? std::string(1024, 'v') : external});
        Reply result;
        OK(fs.Apply(batch, result));
        for (auto& r : result.results) CHECK(r.status.ok());
      }
      CHECK(disk.data_ids.size() == 1);
      bool published = false;
      unsigned wal = 0, parts = 0;
      disk.faults.start_data = [](SegmentId, bool) { return Status{}; };
      disk.faults.before_append = [&](SegmentId id, uint64_t) {
        if (id != disk.data_ids.front()) {
          CHECK(published && !lose_receipt);
          if (id == head) {
            CHECK(parts == 0);
            ++wal;
          } else {
            CHECK(wal > 0);
            ++parts;
          }
        }
        return Status{};
      };
      disk.faults.after_sync = [&] {
        published = true;
        return lose_receipt ? Error(KYTESTORE_OUTCOME_UNKNOWN) : Status{};
      };
      auto s = fs.Commit(kMaxCommitItems);
      CHECK(published);
      if (lose_receipt)
        CHECK(s.code == KYTESTORE_OUTCOME_UNKNOWN && !wal && !parts && disk.active == head);
      else
        CHECK(s.ok() && wal && parts >= 2 && disk.active != head);
      disk.faults = {};
    }
    FileSystem reopened({}, disk);
    OK(reopened.Open());
    if (lose_receipt)
      RequestFile(reopened, {Op::Lookup, kRoot, "0"}, KYTESTORE_NOT_FOUND);
    else
      CHECK(RequestFile(reopened, {Op::Read, kRoot, "0"}).data == external);
  }
}

static void CachedOverwrite() {
  for (auto pages : {0u, 32u}) {
    Config c;
    c.cache_pages = pages;
    Memory disk;
    std::string a(kMaxFileBytes, 'a'), b(kMaxFileBytes, 'b');
    {
      FileSystem fs(c, disk);
      OK(fs.Open());
      for (auto name : {"cold", "hot"}) RequestFile(fs, {Op::Create, kRoot, name, 0, a});
      CHECK(RequestFile(fs, {Op::Read, kRoot, "hot"}).data == a);
      auto reads = fs.Counters().content_ranges;
      Request overwrite{Op::Write, kRoot};
      overwrite.batch = {{"cold", b}, {"hot", b}};
      auto result = RequestFile(fs, overwrite);
      CHECK(result.results.size() == 2 && result.results.front().status.ok() && result.results.back().status.ok());
      CHECK(RequestFile(fs, {Op::Read, kRoot, "hot"}).data == b);
      CHECK(fs.Counters().content_ranges == reads + !pages);
      reads = fs.Counters().content_ranges;
      CHECK(RequestFile(fs, {Op::Read, kRoot, "cold"}).data == b);
      CHECK(fs.Counters().content_ranges == reads + 1);
      RequestFile(fs, {Op::PWrite, kRoot, "hot", 5, "x"});
      b[5] = 'x';
      reads = fs.Counters().content_ranges;
      CHECK(RequestFile(fs, {Op::Read, kRoot, "hot"}).data == b);
      CHECK(fs.Counters().content_ranges == reads + !pages);
      auto usage = fs.Usage();
      CHECK(usage.pages + usage.contents <= pages * uint64_t{kPageBytes});
      // Even in cold mode the WAL has a bounded, non-evictable working set.
      CHECK(usage.Total() <= std::max(8u, pages) * uint64_t{kPageBytes});
      disk.faults.append_error = Error(KYTESTORE_IO_ERROR);
      Reply out;
      OK(fs.Apply({Op::Write, kRoot, "hot", 0, a}, out));
      CHECK(!fs.Commit(1).ok());
    }
    FileSystem next(c, disk);
    OK(next.Open());
    CHECK(RequestFile(next, {Op::Read, kRoot, "hot"}).data == b);
  }
}
static void CacheRollback() {
  Config c;
  Memory disk;
  Journal journal(c, disk);
  Parents parents(0);
  OK(journal.Recover(parents, {}));
  DataLog data(c, disk, journal);
  Tables accepted(journal);
  std::string old(4096, 'a'), bytes(4096, 'b');
  auto stage = [&](Tables& edit, uint64_t offset) {
    Payload address{{7, 1}, offset, 4096};
    journal.CacheContent(address, old);
    DataLog::Pending item{65536, 0, bytes, &address, true};
    OK(data.AppendMany(edit, {&item, 1}));
    CHECK(!journal.Usage().contents);
    return address;
  };
  auto first = stage(accepted, 32);
  auto mark = data.Save();
  auto rejected = accepted;
  auto second = stage(rejected, 4160);
  data.Rollback(mark);
  WriteGroup writes;
  OK(data.StartFlush(writes));
  OK(writes.Wait());
  data.Committed();
  // Keep the prefix and remove all references to the rejected tail.
  CHECK(!journal.ForgetContent(second));
  CHECK(journal.ForgetContent(first));
}
static void GapBudget() {
  UsageRecord row{1u << 24, 1u << 23};
  CHECK(row.Encode().size() == 16);
  for (unsigned i = 0; i < 64; ++i) {
    auto start = uint64_t{i} << 17;
    CHECK(row.gaps.Add(start, start + (i % 8 ? 4096 : 65536)));
  }
  auto bytes = row.Encode();
  UsageRecord decoded;
  CHECK(decoded.Decode(bytes) && decoded.live == row.live);
  auto entries = decoded.gaps.Entries();
  CHECK(entries.size() == 12 && entries.back().start == (63u << 17));
  for (unsigned i = 0; i < 8; ++i) CHECK(entries[i].Size() == 65536 && entries[i].start == (i << 20));
  Encoder e;
  e.U64(row.end);
  e.U64(row.live);
  for (unsigned i = 0; i < 65; ++i) {
    e.VarUInt(i * 8192);
    e.VarUInt(4096);
  }
  CHECK(!decoded.Decode(e.bytes));
}
}  // namespace neofs::test
int main() {
  neofs::test::StorageObservation();
  neofs::test::TreeRecoveryBoundary();
  neofs::test::MultiBlobTree();
  neofs::test::DirectoryBarrier();
  neofs::test::RecoverParentLinks();
  neofs::test::RecoverRemoteStripe();
  neofs::test::MetadataOnlyLookup();
  neofs::test::CachedOverwrite();
  neofs::test::CacheRollback();
  neofs::test::GapBudget();
  neofs::test::AuditBeforeSweep(false);
  neofs::test::AuditBeforeSweep(true);
  neofs::test::BatchRetirement();
  neofs::test::OverwriteBatch();
  neofs::test::OrderedNames();
  neofs::test::MoveFilesBetweenDirectories();
  neofs::test::MoveDirectoryInFileBatch();
  neofs::test::MoveFilesAtCapacity();
  neofs::test::BatchedOverwrite();
  neofs::test::ColdHandleGroup();
  neofs::test::ColdStatisticsAndRenewal();
  neofs::test::OpenEdits();
  neofs::test::Handles();
  neofs::test::Ingest();
  neofs::test::SharedIngestCommit();
  neofs::test::DataBarriers();
  neofs::test::IngestCheckpoint();
  neofs::test::Churn();
  neofs::test::Cleaning();
  neofs::test::GcFailure();
  neofs::test::GroupedWholeFiles();
  neofs::test::HotDataReader();
  neofs::test::ScanOverCachedBlocks();
  neofs::test::GroupedRanges();
  neofs::test::Ranges(1024);
  neofs::test::Ranges(0);
}
