// Exercise the durable index through the owner and inject exact physical
// positions separately for cross-page joins that an append stream rarely sees.
#include "index/extent_index.h"

#include <random>

#include "index/filesystem.h"
#include "memory.h"
#include "server/request_group.h"

namespace neofs::test {
static constexpr uint64_t kBlock = kMaxFileBytes;
static constexpr uint64_t kStride = kBlock + kDataHeader;

static FileExtent RunAt(uint64_t block, uint64_t bytes) {
  return {block, {1, 42}, kDataHeader + block * kStride, bytes};
}

static void Arithmetic() {
  FileExtent e = RunAt(7, 3 * kBlock);
  auto original = e;
  auto next = RunAt(10, kBlock + 9);
  ++next.segment.low;
  CHECK(!e.Merge(next));
  --next.segment.low;
  ++next.offset;
  CHECK(!e.Merge(next));
  --next.offset;
  ++next.block;
  CHECK(!e.Merge(next));
  --next.block;
  CHECK(e == original && e.Merge(next));
  CHECK(e.Blocks() == 5 && e.End() == 12 && e.Stored() == 4 * kStride + kDataHeader + 9);
  CHECK(e.Slice(7, 10) == original && e.Slice(10, 12) == next && e.At(11).length == 9);
  auto after = RunAt(12, 1);
  after.offset = e.offset + e.Stored();
  CHECK(!e.Merge(after));
  FileExtent decoded;
  auto large = RunAt(1, (uint64_t{5} << 30) + 13);
  CHECK(decoded.Decode(1, large.Encode()) && decoded == large);
  CHECK(decoded.At(decoded.End() - 1).offset == large.offset + (large.Blocks() - 1) * kStride);
  CHECK(!decoded.Decode(1, large.Encode() + "x"));
  CHECK(!decoded.Decode(UINT64_MAX, large.Encode()));
  CHECK(!decoded.Decode(1, RunAt(1, 0).Encode()));
  CHECK(!decoded.Decode(1, RunAt(1, UINT64_MAX).Encode()));
  large.offset = KYTESTORE_BLOB_MAX_CAPACITY_BYTES - large.length;
  CHECK(!decoded.Decode(1, large.Encode()));  // The record headers also consume space.
}

// Validate the lookahead before staging a prefix. A malformed next row
// must not let a previous extent release an overlapping physical range.
static void DrainBounds() {
  Config c;
  Memory disk;
  Journal journal(c, disk);
  Parents parents(0);
  OK(journal.Recover(parents, {}));
  constexpr Inode id = 19ULL << 16;
  constexpr Inode neighbor = 20ULL << 16;
  journal.AdvanceTo(50);
  for (uint64_t block : {0, 1, 4, 5}) {
    Tables edit(journal);
    auto row = RunAt(block, kBlock);
    OK(edit.Put(kExtents, id, block, row.Encode()));
    OK(edit.Put(kExtents, neighbor, block, row.Encode()));
    FileExtent first = RunAt(0, 2 * kBlock);
    std::vector<FileExtent> removed;
    bool complete = false;
    ExtentIndex index(edit, id);
    auto s = index.Drain(first, 5 * kBlock, 1, removed, complete);
    if (block != 4) {
      CHECK(s.code == KYTESTORE_CORRUPTION);  // Reserved key, overlap or beyond EOF.
      continue;
    }
    OK(s);
    CHECK(!complete && !first.length && removed.size() == 1 && removed[0] == RunAt(0, 2 * kBlock));
    removed.clear();
    OK(index.Drain(first, 5 * kBlock, 1, removed, complete));
    CHECK(complete && removed.size() == 1 && removed[0] == row);
    std::string bytes;
    OK(edit.Get(kExtents, neighbor, block, bytes));
    CHECK(bytes == row.Encode());
  }
}

static Reply Execute(FileSystem& fs, const Request& request) {
  Reply out;
  fs.Attach(request);
  OK(fs.Apply(request, out));
  if (Mutates(request.op)) OK(fs.Commit(1));
  return out;
}

// Only the first surviving record of an append may extend the previous
// publication. A skipped physical block must never become visible.
static void AppendBoundary() {
  Config c;
  Memory disk;
  Journal journal(c, disk);
  Parents parents(0);
  OK(journal.Recover(parents, {}));
  journal.AdvanceTo(50);
  constexpr Inode id = 19ULL << 16;
  FileExtent first;
  Tables edit(journal);
  ExtentIndex index(edit, id);
  OK(index.Insert(first, RunAt(0, 3 * kBlock), 0, 0));
  OK(index.Insert(first, RunAt(3, 2 * kBlock), 5, 3 * kStride));
  CHECK(first == RunAt(0, 5 * kBlock));
  FileExtent repeated = RunAt(6, kBlock);
  repeated.block = 5;
  OK(index.Insert(first, repeated, 5, 5 * kStride));
  CHECK(first == RunAt(0, 5 * kBlock));
  FileExtent found;
  OK(index.Find(first, 5, found));
  CHECK(found == repeated);
  auto invalid = RunAt(7, kBlock);
  CHECK(index.Insert(first, invalid, 7, 8 * kStride).code == KYTESTORE_CORRUPTION);
  OK(edit.Stage(c.capacity));
  OK(journal.Commit(1));
  Tables next(journal);
  ExtentIndex suffix(next, id);
  auto last = RunAt(7, 3 * kBlock);
  last.block = 6;
  OK(suffix.Insert(first, last, 6, 7 * kStride));
  OK(suffix.Find(first, 8, found));
  CHECK(found.block == 5 && found.Blocks() == 4 && found.offset == repeated.offset);
}

static void SeekHoles(bool cold) {
  Config c;
  c.cache_pages = cold ? 0 : 64;
  c.verify_on_open = true;
  Memory disk;
  uint64_t now = 10;
  Request query{Op::SeekExtent, kRoot, "_"};
  query.direct = true;
  auto probe = [&](FileSystem& fs, uint32_t mode, uint64_t offset, uint64_t expected, uint64_t size) {
    query.destination = offset;
    query.limit = mode;
    const auto reads = fs.Counters().content_ranges;
    const auto syncs = fs.Counters().syncs;
    Reply reply;
    auto status = fs.Apply(query, reply);
    CHECK(fs.Counters().content_ranges == reads && fs.Counters().syncs == syncs);
    if (expected == UINT64_MAX) {
      CHECK(status.code == KYTESTORE_NOT_FOUND && reply.data.empty());
    } else {
      OK(status);
      Decoder d(reply.data);
      CHECK(d.U64() == expected && d.U64() == size && d.Done());
    }
  };
  constexpr uint64_t gap = 1ULL << 40;
  {
    FileSystem fs(c, disk, [&] { return now; });
    OK(fs.Open());
    Execute(fs, {Op::Create, kRoot, "a", 0, "abc"});
    Execute(fs, {Op::Create, kRoot, "b"});
    OpenToken token;
    CHECK(DecodeHandle(Execute(fs, {Op::OpenFile, kRoot, "a"}).data, token));
    query.parent = token.inode;
    query.token = token.token;
    probe(fs, kSeekData, 1, 1, 3);
    probe(fs, kSeekHole, 0, 3, 3);
    probe(fs, kSeekHole, 3, UINT64_MAX, 3);
    probe(fs, kSeekData, 4, UINT64_MAX, 3);
    Execute(fs, {Op::Truncate, kRoot, "a", 0});
    probe(fs, kSeekHole, 0, UINT64_MAX, 0);
    // Materialize the last representable byte. The leading zero padding
    // in its allocated block counts as data, and EOF still fits the cursor.
    constexpr uint64_t last = (uint64_t{INT64_MAX} / kBlock) * kBlock;
    Execute(fs, {Op::PWrite, kRoot, "a", INT64_MAX - 1, "!"});
    probe(fs, kSeekData, 0, last, INT64_MAX);
    probe(fs, kSeekHole, last - 1, last - 1, INT64_MAX);
    probe(fs, kSeekHole, last, INT64_MAX, INT64_MAX);
    probe(fs, kSeekData, INT64_MAX, UINT64_MAX, INT64_MAX);
    Execute(fs, {Op::Truncate, kRoot, "a", gap + 31});
    probe(fs, kSeekHole, 1, 1, gap + 31);
    probe(fs, kSeekData, 0, UINT64_MAX, gap + 31);
    Execute(fs, {Op::PWrite, kRoot, "a", gap, "xyz"});
    probe(fs, kSeekData, 1, gap, gap + 31);
    probe(fs, kSeekHole, gap, gap + 3, gap + 31);
    probe(fs, kSeekData, gap + 4, UINT64_MAX, gap + 31);

    // Force different physical runs and multiple leaves with no logical
    // gap. Explicit zero bytes are still data. The last record is short.
    constexpr uint64_t n = 196;
    const std::string block(kBlock, 0);
    for (unsigned i = 0; i < n; ++i) {
      Execute(fs, {Op::PWrite, kRoot, "a", i * kBlock, block});
      Execute(fs, {Op::PWrite, kRoot, "b", i * kBlock, "b"});
    }
    Execute(fs, {Op::PWrite, kRoot, "a", n * kBlock, "tail"});
    for (auto i : {0u, 1u, 74u, 170u}) {
      probe(fs, kSeekHole, i * kBlock + 1, n * kBlock + 4, gap + 31);
      probe(fs, kSeekData, i * kBlock + 1, i * kBlock + 1, gap + 31);
    }
    probe(fs, kSeekData, n * kBlock + 4, gap, gap + 31);
    probe(fs, kSeekHole, n * kBlock + 5, n * kBlock + 5, gap + 31);
    Execute(fs, {Op::Unlink, kRoot, "a"});
  }
  FileSystem fs(c, disk, [&] { return now; });
  OK(fs.Open());
  probe(fs, kSeekData, gap - 1, gap, gap + 31);
  probe(fs, kSeekHole, gap + 1, gap + 3, gap + 31);
  // The token is mandatory and cannot be used for a different owner.
  Request decoded;
  CHECK(!Mutates(query.op) && DecodePeerRequest(EncodeRequest(query), decoded));
  OK(Validate(decoded, 0, 2));
  CHECK(Validate(decoded, 1, 2).code == KYTESTORE_INVALID_ARGUMENT);
  for (unsigned i = 0; i < 7; ++i) {
    auto bad = query;
    if (i == 0) bad.direct = false;
    if (i == 1) bad.token = 0;
    if (i == 2) bad.destination = UINT64_MAX;
    if (i == 3) bad.limit = 0;
    if (i == 4) bad.name = "a";
    if (i == 5) bad.data = "x";
    if (i == 6) bad.batch.emplace_back("z");
    CHECK(Validate(bad, 0, 1).code == KYTESTORE_INVALID_ARGUMENT);
  }
  now += kFileLeaseMs;
  Reply reply;
  CHECK(fs.Apply(query, reply).code == KYTESTORE_CLOSED);
}

static std::vector<FileExtent> Mappings(Config c, Memory& disk, Inode id) {
  Journal journal(c, disk);
  Parents parents(0);
  OK(journal.Recover(parents, {}));
  Tables tables(journal);
  std::string bytes;
  OK(tables.Get(kInodes, id, 0, bytes));
  File file;
  CHECK(file.Decode(bytes));
  std::vector<FileExtent> ranges;
  if (file.first.length) ranges.push_back(file.first);
  std::vector<std::pair<uint64_t, std::string>> rows;
  OK(tables.Scan(kExtents, id, 1, rows));
  for (auto& [key, value] : rows) CHECK(ranges.emplace_back().Decode(key, value));
  return ranges;
}

// Exercise the owner queue with real borrowed Peer frames. The B requests
// arrive out of logical order. Append receipts for A still follow FIFO.
static void QueuedWrites() {
  Config c;
  c.verify_on_open = true;
  Memory disk;
  Inode a, b;
  std::string left, right(8 * kBlock, 0);
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    a = Execute(fs, {Op::Create, kRoot, "a"}).entries.front().inode;
    b = Execute(fs, {Op::Create, kRoot, "b"}).entries.front().inode;
    Execute(fs, {Op::Truncate, kRoot, "b", right.size()});
    OpenToken handle{};
    CHECK(DecodeHandle(Execute(fs, {Op::OpenFile, kRoot, "a"}).data, handle));
    std::array<Job, 16> jobs;
    std::array<Job*, 16> queue;
    std::array<std::string, 16> frames;
    for (unsigned i = 0; i < queue.size(); ++i) {
      auto pos = ((i / 2) ^ 1u) * kBlock;
      std::string bytes(kBlock, char(i + 1));
      Request r{Op::Append, kRoot, "a", 0, bytes};
      if (i % 2) {
        r = {Op::PWrite, kRoot, "b", pos, bytes};
        right.replace(pos, kBlock, bytes);
      } else {
        left += bytes;
        if (i % 4 == 0) {
          r.direct = true;
          r.parent = handle.inode;
          r.token = handle.token;
        }
      }
      frames[i] = EncodeRequest(r);
      auto& decoded = jobs[i].request;
      CHECK(DecodePeerRequest(frames[i], decoded) && decoded.data.empty() && decoded.Bytes() == bytes);
      CHECK(EncodeRequest(decoded) == frames[i]);
      queue[i] = &jobs[i];
    }
    CHECK(GroupPolicy(kMaxBatch, kBlock * 4).Count({queue.begin(), queue.end()}) == 4);
    CHECK(WritePrefix(queue) == queue.size());
    bool staged = false;
    OK(TryQueuedWrites(fs, queue, staged));
    CHECK(staged);
    for (size_t i = 0; i < queue.size(); ++i) {
      CHECK(jobs[i].code == KYTESTORE_OK);
      if (i % 2)
        CHECK(jobs[i].reply.data.empty());
      else {
        Decoder d(jobs[i].reply.data);
        CHECK(d.U64() == i / 2 * kBlock && d.Done());
      }
    }
    OK(fs.Commit(queue.size()));
  }
  CHECK(Mappings(c, disk, a).size() == 1 && Mappings(c, disk, b).size() == 1);
  FileSystem fs(c, disk);
  OK(fs.Open());
  CHECK(Execute(fs, {Op::PRead, kRoot, "a", 0, "", kMaxRangeBytes}).data == left);
  CHECK(Execute(fs, {Op::PRead, kRoot, "b", 0, "", kMaxRangeBytes}).data == right);

  // Replacement, gaps, and EOF growth share the original file image.
  Job x, y, z;
  x.request = {Op::PWrite, kRoot, "a", 5 * kBlock, std::string(kBlock, 'x')};
  y.request = {Op::PWrite, kRoot, "a", kBlock, std::string(2 * kBlock, 'y')};
  z.request = {Op::Append, kRoot, "a", 0, std::string(kBlock, 'z')};
  std::array<Job*, 3> updates{&x, &y, &z};
  bool staged = false;
  OK(TryQueuedWrites(fs, updates, staged));
  CHECK(staged && Decoder(z.reply.data).U64() == left.size());
  OK(fs.Commit(3));
  left.replace(5 * kBlock, kBlock, x.request.data);
  left.replace(kBlock, 2 * kBlock, y.request.data);
  left += z.request.data;
  CHECK(Execute(fs, {Op::PRead, kRoot, "a", 0, "", kMaxRangeBytes}).data == left);
}

// Only one request per file is outstanding here. Joining the last file
// of one turn to the first of the next is the only available coalescing.
static void AcrossCommits() {
  Config c;
  c.verify_on_open = true;
  Memory disk;
  Inode a, b;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    a = Execute(fs, {Op::Create, kRoot, "a"}).entries.front().inode;
    b = Execute(fs, {Op::Create, kRoot, "b"}).entries.front().inode;
    for (unsigned n = 0; n < 8; ++n) {
      Job x, y;
      x.request = {Op::Append, kRoot, "a", 0, std::string(kBlock, char(n))};
      y.request = {Op::Append, kRoot, "b", 0, std::string(kBlock, char(n + 100))};
      std::array<Job*, 2> jobs{&x, &y};
      CHECK(WritePrefix(jobs) == 2);
      bool staged = false;
      OK(TryQueuedWrites(fs, jobs, staged));
      CHECK(staged && Decoder(x.reply.data).U64() == n * kBlock && Decoder(y.reply.data).U64() == n * kBlock);
      OK(fs.Commit(2));
    }
  }
  CHECK(Mappings(c, disk, a).size() + Mappings(c, disk, b).size() == 9);
  FileSystem recovered(c, disk);
  OK(recovered.Open());
  for (unsigned i = 0; i < 8; ++i) {
    CHECK(Execute(recovered, {Op::PRead, kRoot, "a", i * kBlock, "", kBlock}).data == std::string(kBlock, char(i)));
    CHECK(Execute(recovered, {Op::PRead, kRoot, "b", i * kBlock, "", kBlock}).data ==
          std::string(kBlock, char(i + 100)));
  }
}

// The first edit of the commit is still buffered. A later set of queued
// writes needs a second Blob and fails after filling the original suffix.
static void AllocationFailure() {
  Config c;
  c.capacity = kMaxRangeBytes;
  c.verify_on_open = true;
  Memory disk;
  std::string saved(kBlock, 'p');
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    Execute(fs, {Op::Create, kRoot, "a"});
    Execute(fs, {Op::Create, kRoot, "b"});
    Reply first;
    OK(fs.Apply({Op::Append, kRoot, "a", 0, saved}, first));
    CHECK(disk.data_ids.size() == 1);
    disk.faults.create_data_error = Error(KYTESTORE_IO_ERROR);
    Job x, y;
    x.request = {Op::Append, kRoot, "a", 0, std::string(kBlock, 'x')};
    y.request = {Op::Append, kRoot, "b", 0, std::string(kMaxRangeBytes, 'y')};
    std::array<Job*, 2> queue{&x, &y};
    bool staged = true;
    CHECK(TryQueuedWrites(fs, queue, staged).code == KYTESTORE_IO_ERROR);
    CHECK(!staged && x.reply.data.empty() && y.reply.data.empty() && disk.faults.create_data_error.ok());
    OK(fs.Commit(1));
    CHECK(fs.Counters().data_live_bytes == kStride && disk.objects.at(disk.data_ids.front())->size() == kStride);
    OK(TryQueuedWrites(fs, queue, staged));
    CHECK(staged && Decoder(x.reply.data).U64() == kBlock && Decoder(y.reply.data).U64() == 0);
    OK(fs.Commit(2));
  }
  FileSystem fs(c, disk);
  OK(fs.Open());
  CHECK(Execute(fs, {Op::PRead, kRoot, "a", 0, "", kMaxRangeBytes}).data == saved + std::string(kBlock, 'x'));
  CHECK(Execute(fs, {Op::PRead, kRoot, "b", 0, "", kMaxRangeBytes}).data == std::string(kMaxRangeBytes, 'y'));
}

// A single publication can cover multiple disjoint runs, a hole and an
// exact overwrite. Check retained data by physical IO counts and by replay.
static void RepeatedRanges() {
  for (auto pages : {0u, 64u}) {
    Memory disk;
    Config c;
    c.verify_on_open = true;
    c.cache_pages = pages;
    const std::string hot(kBlock, 'a'), second(kBlock, 'b'), last(kBlock, 'c'), cold(kBlock, 'd');
    const auto read = [](FileSystem& fs, unsigned index) {
      return Execute(fs, {Op::PRead, kRoot, "f", index * kBlock, {}, kBlock}).data;
    };
    {
      FileSystem fs(c, disk);
      OK(fs.Open());
      Execute(fs, {Op::Create, kRoot, "f"});
      Execute(fs, {Op::PWrite, kRoot, "f", 0, hot + hot + hot});
      CHECK(read(fs, 0) == hot && read(fs, 2) == hot);
      const auto before = fs.Counters();
      Job a, b, x, y;
      a.request = {Op::PWrite, kRoot, "f", 2 * kBlock, second};
      b.request = {Op::PWrite, kRoot, "f", 0, second};
      x.request = {Op::PWrite, kRoot, "f", 4 * kBlock, cold};
      y.request = {Op::PWrite, kRoot, "f", 2 * kBlock, last};
      std::array<Job*, 4> group{&a, &b, &x, &y};
      bool staged = false;
      OK(TryQueuedWrites(fs, group, staged));
      CHECK(staged);
      OK(fs.Commit(group.size()));
      CHECK(fs.Counters().data_bytes == before.data_bytes + 3 * kStride);
      CHECK(fs.Counters().data_live_bytes == 4 * kStride);
      CHECK(fs.Counters().content_ranges == before.content_ranges);
      CHECK(read(fs, 0) == second && read(fs, 2) == last);
      CHECK(fs.Counters().content_ranges == before.content_ranges + (pages ? 0 : 2));
      CHECK(read(fs, 1) == hot && read(fs, 3) == std::string(kBlock, 0) && read(fs, 4) == cold);
      // A rejected second group must never populate the cache with its proposed contents.
      y.request.data = hot;
      OK(TryQueuedWrites(fs, group, staged));
      CHECK(staged);
      disk.faults.append_error = Error(KYTESTORE_IO_ERROR);
      CHECK(!fs.Commit(group.size()).ok());
    }
    FileSystem replay(c, disk);
    OK(replay.Open());
    CHECK(read(replay, 0) == second && read(replay, 2) == last && read(replay, 4) == cold);
    CHECK(read(replay, 1) == hot && read(replay, 3) == std::string(kBlock, 0));
  }
}

static void QueueBarriers() {
  Config c;
  Memory disk;
  uint64_t now = 1;
  FileSystem fs(c, disk, [&] { return now; });
  OK(fs.Open());
  Execute(fs, {Op::Create, kRoot, "a"});
  OpenToken handle{};
  CHECK(DecodeHandle(Execute(fs, {Op::OpenFile, kRoot, "a"}).data, handle));
  Job a, b, barrier;
  std::array<Job*, 4> queue{&a, &b, &barrier, &a};
  a.request = {Op::Append, kRoot, "a", 0, std::string(kBlock, 'a')};
  b.request = {Op::PWrite, kRoot, "a", 0, std::string(kBlock, 'b')};
  for (auto op : {Op::Read, Op::PRead, Op::Truncate, Op::CloseFile, Op::Rename, Op::Unlink, Op::Ingest, Op::Maintain}) {
    barrier.request = {op, kRoot, "a"};
    CHECK(WritePrefix(queue) == 2);
  }
  barrier.request = {Op::Append, kRoot, "a", 0, "short"};
  CHECK(WritePrefix(queue) == 2);
  auto decline = [&] {
    bool staged = true;
    OK(TryQueuedWrites(fs, std::span(queue).first(2), staged));
    CHECK(!staged && disk.data_ids.empty() && a.reply.data.empty() && b.reply.data.empty());
  };
  decline();  // Both would write block zero.
  b.request.name = "absent";
  decline();
  b.request = a.request;
  b.request.direct = true;
  b.request.parent = handle.inode;
  b.request.token = handle.token;
  now += kFileLeaseMs;
  decline();
  Execute(fs, a.request);
  Reply result;
  CHECK(fs.Apply(b.request, result).code == KYTESTORE_CLOSED);
  CHECK(Execute(fs, {Op::PRead, kRoot, "a", 0, "", kMaxRangeBytes}).data == a.request.data);
}

static void Contiguous(bool ingest) {
  Config c;
  c.verify_on_open = true;
  c.deltas = false;
  c.cache_pages = 0;
  Memory disk;
  std::string bytes;
  for (unsigned i = 0; i < 512; ++i) bytes += std::string(kBlock, char(i % 251));
  Inode id = 0;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    if (ingest) {
      for (size_t offset = 0; offset < bytes.size(); offset += kLegacyUploadBytes) {
        Request chunk{Op::Ingest, kRoot, "f", offset, bytes.substr(offset, kLegacyUploadBytes)};
        chunk.token = id;
        chunk.input_size = bytes.size();
        id = Execute(fs, chunk).entries.at(0).inode;
      }
    } else {
      id = Execute(fs, {Op::Create, kRoot, "f"}).entries.at(0).inode;
      for (size_t offset = 0; offset < bytes.size(); offset += kBlock)
        Execute(fs, {Op::Append, kRoot, "f", 0, bytes.substr(offset, kBlock)});
    }
    CHECK(fs.Counters().data_live_bytes == 512 * kStride);
  }
  auto all = Mappings(c, disk, id);
  CHECK(all.size() == 1 && all.front().block == 0 && all.front().length == bytes.size());
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    std::mt19937 random(42);
    for (unsigned i = 0; i < 100; ++i) {
      Request read{Op::PRead, id, "_", (random() % 512) * kBlock + 17, "", 30};
      read.direct = true;
      auto before = disk.faults.reads;
      CHECK(Execute(fs, read).data == bytes.substr(read.destination, 30));
      CHECK(disk.faults.reads == before + 2);  // One inode page and one data record with empty caches.
    }
    Execute(fs, {Op::PWrite, kRoot, "f", 100 * kBlock, std::string(kBlock, 'x')});
    bytes.replace(100 * kBlock, kBlock, kBlock, 'x');
    CHECK(fs.Counters().data_live_bytes == 512 * kStride);
  }
  auto split = Mappings(c, disk, id);
  CHECK(split.size() == 3 && split[0] == all[0].Slice(0, 100) && split[2] == all[0].Slice(101, 512));
  CHECK(split[1].block == 100 && split[1].length == kBlock && split[1].offset != all[0].At(100).offset);
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    CHECK(Execute(fs, {Op::PRead, kRoot, "f", 100 * kBlock - 13, "", 8192}).data ==
          bytes.substr(100 * kBlock - 13, 8192));
    Execute(fs, {Op::Truncate, kRoot, "f", 350 * kBlock + 9});
    bytes.resize(350 * kBlock + 9);
    Execute(fs, {Op::Truncate, kRoot, "f", 512 * kBlock});
    bytes.resize(512 * kBlock, 0);
    for (int i = 0; i < 10; ++i) Execute(fs, {Op::Maintain, kRoot, "", 0, "", 1});
    CHECK(fs.Counters().data_gc_retired && fs.Counters().data_live_bytes == 350 * kStride + kDataHeader + 9);
  }
  FileSystem recovered(c, disk);
  OK(recovered.Open());
  for (size_t at = 0; at < bytes.size(); at += kMaxRangeBytes)
    CHECK(Execute(recovered, {Op::PRead, kRoot, "f", at, "", kMaxRangeBytes}).data == bytes.substr(at, kMaxRangeBytes));
}

// Another file's payload always breaks physical adjacency. Consecutive
// appends to the same file can still extend its last non-inode mapping.
static void Interleaved() {
  Config c;
  c.verify_on_open = true;
  c.capacity = 4u << 20;
  c.cache_pages = 8;
  Memory disk;
  Inode id;
  constexpr unsigned pairs = 285;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    id = Execute(fs, {Op::Create, kRoot, "a"}).entries.front().inode;
    Execute(fs, {Op::Create, kRoot, "b"});
    for (unsigned i = 0; i < pairs; ++i) {
      Execute(fs, {Op::Append, kRoot, "a", 0, std::string(kBlock, 'a')});
      Execute(fs, {Op::Append, kRoot, "a", 0, std::string(kBlock, char(i + 1))});
      Execute(fs, {Op::Append, kRoot, "b", 0, std::string(kBlock, 'b')});
    }
  }
  auto runs = Mappings(c, disk, id);
  CHECK(runs.size() == pairs);
  for (unsigned i = 0; i < pairs; ++i) {
    CHECK(runs[i].block == i * 2 && runs[i].Blocks() == 2);
    CHECK(runs[i].offset == i * 3 * kStride + kDataHeader);
  }
  FileSystem fs(c, disk);
  OK(fs.Open());
  Request batch{Op::ReadRanges, kRoot};
  for (unsigned i = 0; i < pairs; ++i) {
    batch.batch.push_back({"a", RangeSpec((2 * i + 1) * kBlock, 19)});
    if (batch.batch.size() < kMaxReadRpcItems && i + 1 < pairs) continue;
    auto reply = Execute(fs, batch);
    CHECK(reply.results.size() == batch.batch.size());
    auto index = i + 1 - batch.batch.size();
    for (const auto& result : reply.results) {
      OK(result.status);
      CHECK(result.data == std::string(19, char(++index)));
    }
    batch.batch.clear();
  }
  // Truncate removes starts across leaves. The unaligned tail is
  // rewritten exactly once, and an extension must not revive the suffix.
  Execute(fs, {Op::Truncate, kRoot, "a", kBlock + 5});
  Execute(fs, {Op::Truncate, kRoot, "a", pairs * 2 * kBlock});
  CHECK(Execute(fs, {Op::PRead, kRoot, "a", kBlock, "", 16}).data == std::string(5, 1) + std::string(11, 0));
  CHECK(Execute(fs, {Op::PRead, kRoot, "a", 401 * kBlock, "", 16}).data == std::string(16, 0));
  CHECK(Execute(fs, {Op::PRead, kRoot, "b", 243 * kBlock, "", 16}).data == std::string(16, 'b'));
}

// Two surviving files are interleaved with a third, then one is
// overwritten before cleaning. Exercise both sorting and continuation
// across more than one scan without reading any extra source data.
static void RepackSurvivors() {
  Config c;
  c.verify_on_open = true;
  c.capacity = 4u << 20;
  Memory disk;
  constexpr unsigned blocks = 192;
  Inode a, b;
  std::string expected;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    a = Execute(fs, {Op::Create, kRoot, "a"}).entries.front().inode;
    b = Execute(fs, {Op::Create, kRoot, "b"}).entries.front().inode;
    Execute(fs, {Op::Create, kRoot, "trash"});
    for (unsigned i = 0; i < blocks; ++i) {
      std::string data(kBlock, char(i));
      expected += data;
      Execute(fs, {Op::Append, kRoot, "a", 0, data});
      Execute(fs, {Op::Append, kRoot, "b", 0, std::string(kBlock, 'b')});
      Execute(fs, {Op::Append, kRoot, "trash", 0, data});
    }
    Execute(fs, {Op::PWrite, kRoot, "a", 11 * kBlock, std::string(kBlock, 'X')});
    expected.replace(11 * kBlock, kBlock, kBlock, 'X');
    Execute(fs, {Op::Unlink, kRoot, "trash"});
    for (int i = 0; i < 16; ++i) Execute(fs, {Op::Maintain, kRoot, "", 0, "", 1});
    CHECK(fs.Counters().data_gc_retired == 1);
    CHECK(fs.Counters().data_live_bytes == 2 * blocks * kStride);
  }
  // The hole and late replacement can split a run. A scan boundary
  // should not split both files when the previous tail can continue.
  CHECK(Mappings(c, disk, a).size() + Mappings(c, disk, b).size() <= 8);
  FileSystem recovered(c, disk);
  OK(recovered.Open());
  for (size_t at = 0; at < expected.size(); at += kMaxRangeBytes) {
    CHECK(Execute(recovered, {Op::PRead, kRoot, "a", at, "", kMaxRangeBytes}).data ==
          expected.substr(at, kMaxRangeBytes));
    CHECK(Execute(recovered, {Op::PRead, kRoot, "b", at, "", kMaxRangeBytes}).data == std::string(kMaxRangeBytes, 'b'));
  }
}

// Reassigning the final mapping to a wrong block keeps total physical
// usage correct. Verification must also check logical overlap and EOF.
static void BadCoverage(uint64_t start) {
  Config c;
  c.verify_on_open = true;
  Memory disk;
  Inode id;
  {
    FileSystem fs(c, disk);
    OK(fs.Open());
    id = Execute(fs, {Op::Create, kRoot, "f"}).entries.front().inode;
    Execute(fs, {Op::Append, kRoot, "f", 0, std::string(3 * kBlock, 'z')});
  }
  {
    Journal journal(c, disk);
    Parents parents(0);
    OK(journal.Recover(parents, {}));
    Tables edit(journal);
    std::string bytes;
    OK(edit.Get(kInodes, id, 0, bytes));
    File file;
    CHECK(file.Decode(bytes));
    OK(edit.Put(kExtents, id, start, file.first.Slice(2, 3).Encode()));
    file.first = file.first.Slice(0, 2);
    OK(edit.Put(kInodes, id, 0, file.Encode()));
    OK(edit.Stage(c.capacity));
    OK(journal.Commit(1));
  }
  auto head = disk.active;
  FileSystem fs(c, disk);
  CHECK(fs.Open().code == KYTESTORE_CORRUPTION);
  CHECK(disk.active == head && disk.objects.contains(disk.data_ids.at(0)));
}

// Join the last row on one leaf to the first on the next, then search in
// the former right leaf's interval before and after a journal replay.
static void AcrossLeaves(bool cache) {
  Config c;
  c.cache_pages = cache ? 256 : 0;
  c.deltas = cache;
  Memory disk;
  constexpr Inode id = 19ULL << 16;
  FileExtent first;
  uint64_t fence = 0;
  auto check = [&](Journal& journal) {
    for (auto mode : {Tables::Access::Point, Tables::Access::Scan, Tables::Access::Edit}) {
      Tables view(journal, mode);
      std::vector<Position> keys;
      for (uint64_t i = 1; i < 1601; ++i) keys.push_back(NumberKey(id, i));
      std::shuffle(keys.begin(), keys.end(), std::mt19937(98));
      keys.push_back(NumberKey(id + 65536, fence));
      OK(view.PrefetchFloors(keys));
      for (auto& key : keys) {
        auto block = NumberAt(key.name, 9);
        FileExtent result;
        OK(ExtentIndex(view, key.rank).Find(first, block, result));
        const bool bridge = block >= fence - 4 && block < fence + 2;
        const bool present = key.rank == id && (bridge || (block - 1) % 4 < 2);
        CHECK(bool(result.length) == present);
        if (present) {
          CHECK(result.At(block).offset == block * kStride + kDataHeader);
          CHECK(result.Blocks() == (bridge ? 6 : 2));
        }
      }
    }
  };
  {
    Journal journal(c, disk);
    Parents parents(0);
    OK(journal.Recover(parents, {}));
    journal.AdvanceTo(50);
    Tables create(journal);
    ExtentIndex index(create, id);
    for (uint64_t i = 1; i < 1601; i += 4) OK(index.Insert(first, RunAt(i, 2 * kBlock), 0));
    OK(create.Stage(c.capacity));
    OK(journal.Commit(1));
    OK(journal.Checkpoint());
    CHECK(journal.Counters().pages > 1);
    // The 1,600 probes below span every separator, including a bridge
    // deleted and reinserted in the same private edit.
    fence = 801;
    Tables edit(journal);
    ExtentIndex join(edit, id);
    OK(join.Insert(first, RunAt(fence - 2, 2 * kBlock), 1601));
    FileExtent result;
    OK(join.Find(first, fence + 1, result));
    CHECK(result == RunAt(fence - 4, 6 * kBlock));
    OK(edit.Stage(c.capacity));
    OK(journal.Commit(1));
    check(journal);
  }
  Journal replay(c, disk);
  Parents parents(0);
  OK(replay.Recover(parents, {}));
  check(replay);
}
}  // namespace neofs::test

int main() {
  neofs::test::Arithmetic();
  neofs::test::DrainBounds();
  neofs::test::AppendBoundary();
  neofs::test::QueuedWrites();
  neofs::test::QueueBarriers();
  neofs::test::RepeatedRanges();
  neofs::test::AcrossCommits();
  neofs::test::AllocationFailure();
  neofs::test::BadCoverage(1);
  neofs::test::BadCoverage(3);
  neofs::test::Interleaved();
  neofs::test::RepackSurvivors();
  for (bool flag : {false, true}) {
    neofs::test::SeekHoles(flag);
    neofs::test::Contiguous(flag);
    neofs::test::AcrossLeaves(flag);
  }
}
