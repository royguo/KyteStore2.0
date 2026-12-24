#include "format/direct.h"

#include <random>

#include "format/aligned_batch.h"
#include "index/filesystem.h"
#include "memory.h"

namespace neofs::test {
namespace {
constexpr uint64_t peer = 91;
constexpr uint64_t length = kMaxFileBytes + kDataHeader;
Reply Execute(FileSystem& fs, Request r, int expected = KYTESTORE_OK, uint64_t from = peer) {
  Request received;
  CHECK(DecodeRequest(EncodeRequest(r), received));
  received.sender = from;
  fs.Attach(received);
  Reply reply;
  auto s = fs.Apply(received, reply);
  if (s.code != expected) std::fprintf(stderr, "direct op=%d expected=%d got=%d\n", int(r.op), expected, int(s.code));
  CHECK(s.code == expected);
  if (s.ok() && Mutates(r.op)) OK(fs.Commit(1));
  return reply;
}
direct::Transfer Allocate(FileSystem& fs) {
  auto reply = Execute(fs, {Op::AllocateData});
  Decoder d(reply.data);
  CHECK(d.U32() == direct::kVersion);
  SegmentId id{d.U64(), d.U64()};
  direct::Transfer t;
  t.op = Op::Create;
  auto& r = t.rows.emplace_back();
  r.name = "key";
  r.inode = d.U64() << 16;
  r.slices.push_back({0, kMaxFileBytes});
  t.parts.push_back({id, 0, length});
  CHECK(d.U32() == kMaxInlinedFileSize && d.Done());
  return t;
}
void Persist(Memory& disk, const direct::Transfer& t, char c) {
  Encoder e;
  BackPointer{t.rows.front().inode, 0, kMaxFileBytes}.Append(e);
  e.bytes.append(kMaxFileBytes, c);
  *disk.objects.at(t.parts.front().id) += e.bytes;
}
Request Publish(const direct::Transfer& t) { return {Op::PublishData, kRoot, "", 0, t.Encode()}; }
void BlobPool() {
  Memory disk;
  Config config;
  {
    Memory backend;
    FileSystem fs(config, backend);
    OK(fs.Open());
    Allocate(fs);
    Reply result;
    OK(fs.Apply({Op::Maintain}, result));
    OK(fs.Commit(0));
    Stats stats;
    CHECK(DecodeStats(Execute(fs, {Op::Stats}).data, stats));
    CHECK(stats.data_ready == 1 && stats.data_unpublished == 1 && stats.data_writing == 1);
    CHECK(!stats.data_segments && !stats.data_storage_bytes && backend.data_ids.size() == 2);
  }
  DataBlobManager manager;
  SegmentId first, next;
  OK(manager.Refill(disk, 1));
  CHECK(disk.data_ids.empty());
  disk.faults.create_data_error = Error(KYTESTORE_UNAVAILABLE);
  CHECK(!manager.Allocate(disk, 2, peer, 1, 2, first).ok());
  CHECK(manager.writing.empty());
  OK(manager.Allocate(disk, 3, peer, 1, 2, first));
  disk.faults.create_data_error = Error(KYTESTORE_NO_SPACE);
  CHECK(!manager.Refill(disk, 4).ok() && !manager.Ready());
  for (int i = 0; i < 10; ++i) OK(manager.Refill(disk, 5));
  CHECK(manager.Ready() == DataBlobManager::kPoolSize);
  std::set<SegmentId> pinned;
  manager.Retain(pinned);
  CHECK(pinned.size() == disk.data_ids.size() && pinned.contains(first));
  disk.faults.create_data_error = Error(KYTESTORE_UNAVAILABLE);
  OK(manager.Allocate(disk, 6, peer, 2, 4, next));
  CHECK(pinned.contains(next) && next != first && !disk.faults.create_data_error.ok());
  CHECK(!manager.Release(first, peer + 1));
  CHECK(manager.Release(first, peer) && !manager.Release(first, peer));
  CHECK(!manager.Expire(kFileLeaseMs + 5));
  CHECK(manager.Expire(kFileLeaseMs + 6) && !manager.Ready());
  pinned.clear();
  manager.Retain(pinned);
  CHECK(pinned.empty());
}
static OpenToken Exclusive(FileSystem& fs, const std::string& name) {
  OpenToken handle;
  auto r = Execute(fs, {Op::OpenFile, kRoot, name, 0, {}, kOpenCreate | kOpenSingleWriter});
  CHECK(DecodeHandle(r.data, handle));
  return handle;
}

static direct::AlignedBatch NewStream(FileSystem& fs) {
  auto r = Execute(fs, {Op::AllocateData, kRoot, "", 0, "", kDeferred});
  Decoder d(r.data);
  CHECK(d.U32() == direct::kVersion);
  return {{d.U64(), d.U64()}, 0, {}};
}

static void WriteBlock(Memory& disk, direct::AlignedBatch& batch, OpenToken h, uint64_t index, char c) {
  Encoder encoder;
  BackPointer block{h.inode, index, kMaxFileBytes, h.token & ~kSingleWriterToken};
  block.Append(encoder);
  encoder.bytes.append(kMaxFileBytes, c);
  *disk.objects.at(batch.id) += encoder.bytes;
  batch.blocks.push_back(block);
  batch.published_end = batch.End();
}

static Request CommitBatch(const direct::AlignedBatch& b) {
  return {Op::PublishData, kRoot, "", 0, b.Encode(), kDeferred};
}

static Request ReleaseBatch(const direct::AlignedBatch& b) {
  Encoder e;
  e.U32(direct::kVersion);
  e.U64(b.id.high);
  e.U64(b.id.low);
  return {Op::ReleaseData, kRoot, "", 0, std::move(e.bytes), kDeferred};
}

static Request Admit(const direct::AlignedBatch& batch, OpenToken file) {
  auto r = ReleaseBatch(batch);
  r.op = Op::InspectData;
  Encoder e;
  e.U64(file.inode);
  e.U64(file.token);
  r.data += e.bytes;
  return r;
}

// Expiration is a one-way decision. A time correction before the next
// maintenance sweep must not make a closed lease usable again.
static void LeaseClockRollback() {
  components::LeaseClock projected;
  CHECK(projected.Observe(100000, 100) == 100000);
  CHECK(projected.Observe(500, 200) == 100100);
  CHECK(projected.Observe(500, 200 + kFileLeaseMs) == 100100 + kFileLeaseMs);
  CHECK(projected.Observe(900000, 70000) == 900000);
  CHECK(projected.Observe(5, 70001) == 900001);
  Config cfg;
  Memory disk;
  uint64_t now = 100000;
  FileSystem fs(cfg, disk, [&] { return now; });
  OK(fs.Open());
  const auto file = Exclusive(fs, "clock");
  Request renew{Op::RenewFile, file.inode, "_"};
  renew.direct = true;
  renew.token = file.token;
  Request write{Op::PWrite, file.inode, "_", 0, "late"};
  write.direct = true;
  write.token = file.token;
  const auto stream = NewStream(fs);
  Execute(fs, Admit(stream, file));
  now += kFileLeaseMs;
  Execute(fs, renew, KYTESTORE_CLOSED);
  Execute(fs, Admit(stream, file), KYTESTORE_CONFLICT);
  now -= kFileLeaseMs;
  Execute(fs, renew, KYTESTORE_CLOSED);
  Execute(fs, write, KYTESTORE_CLOSED);
  Execute(fs, Admit(stream, file), KYTESTORE_CONFLICT);
  CHECK(Execute(fs, {Op::Read, kRoot, "clock"}).data.empty());
  Execute(fs, ReleaseBatch(stream));
  const auto replacement = Exclusive(fs, "clock");
  CHECK(replacement.token != file.token);
  Execute(fs, renew, KYTESTORE_CLOSED);
  Execute(fs, write, KYTESTORE_CLOSED);
}

static void RevokedWriter() {
  Config config;
  Memory disk;
  FileSystem owner(config, disk);
  OK(owner.Open());
  auto old = Exclusive(owner, "key");
  Execute(owner, {Op::RecoverLease, kRoot, "key", old.inode, EncodeGrant(old.token & ~kSingleWriterToken)},
          KYTESTORE_OK, peer + 1);
  auto current = Exclusive(owner, "key");
  auto batch = NewStream(owner);
  Execute(owner, Admit(batch, old), KYTESTORE_CLOSED);
  Execute(owner, Admit(batch, current), KYTESTORE_CONFLICT, peer + 1);
  auto broken = Admit(batch, current);
  broken.data.pop_back();
  Execute(owner, broken, KYTESTORE_INVALID_ARGUMENT);
  Execute(owner, Admit(batch, current));
  Execute(owner, {Op::RecoverLease, kRoot, "key", current.inode, EncodeGrant(current.token & ~kSingleWriterToken)},
          KYTESTORE_BUSY, peer + 1);
  Execute(owner, Admit(batch, current), KYTESTORE_CONFLICT);
  Execute(owner, ReleaseBatch(batch));
}

// A live SDK stream can have a large fully superseded prefix. Keep the
// stream intact until the writer has explicitly published its last offset.
static void DiscardAfterRelease() {
  Config c;
  Memory disk;
  FileSystem fs(c, disk);
  OK(fs.Open());
  auto file = Exclusive(fs, "growing");
  auto batch = NewStream(fs);
  unsigned calls = 0;
  disk.faults.discard = [&](SegmentId id, const Faults::Ranges& ranges) {
    CHECK(id == batch.id && ranges.size() == 1);
    CHECK(ranges[0].offset == 0 && ranges[0].length == 1024 * length);
    disk.faults.holes[id] = ranges;
    ++calls;
    return Status{};
  };
  for (unsigned i = 0; i < 1024 + 64; ++i) {
    WriteBlock(disk, batch, file, i % 64, i >= 1024 ? 'z' : 'a');
    if (batch.blocks.size() == 64) {
      Execute(fs, CommitBatch(batch));
      batch.begin = batch.End();
      batch.blocks.clear();
    }
  }
  for (int i = 0; i < 4; ++i) Execute(fs, {Op::Maintain});
  CHECK(!calls && fs.Counters().data_live_bytes == 64 * length);
  Execute(fs, ReleaseBatch(batch));
  for (int i = 0; i < 4; ++i) Execute(fs, {Op::Maintain});
  CHECK(calls == 1 && fs.Counters().data_storage_bytes == 64 * length);
  CHECK(Execute(fs, {Op::PRead, kRoot, "growing", 0, "", kMaxRangeBytes}).data == std::string(kMaxRangeBytes, 'z'));
}

static void Aligned() {
  for (uint64_t sequence :
       std::array<uint64_t, 5>{1, UINT32_MAX, uint64_t{1} << 32, uint64_t{1} << 45, kSequenceLimit - 1}) {
    BackPointer b{(kSequenceLimit - 1) << 16, kBlockMask - 1, kMaxFileBytes, sequence}, decoded;
    Encoder e;
    b.Append(e);
    CHECK(e.bytes.size() == kDataHeader && decoded.Decode(e.bytes));
    CHECK(decoded.inode == b.inode && decoded.index == b.index && decoded.grant == sequence &&
          decoded.length == kMaxFileBytes);
    e.bytes.pop_back();
    CHECK(!decoded.Decode(e.bytes));
  }
  Config config;
  Memory disk;
  FileSystem fs(config, disk);
  OK(fs.Open());
  auto a = Exclusive(fs, "a"), b = Exclusive(fs, "b");
  auto batch = NewStream(fs);
  Execute(fs, CommitBatch(batch), KYTESTORE_INVALID_ARGUMENT);
  WriteBlock(disk, batch, a, 0, 'a');
  WriteBlock(disk, batch, b, 0, 'b');
  WriteBlock(disk, batch, a, 0, 'z');
  auto bad = batch;
  bad.begin += length;
  Execute(fs, CommitBatch(bad), KYTESTORE_CONFLICT);
  bad.begin = 1;
  Execute(fs, CommitBatch(bad), KYTESTORE_INVALID_ARGUMENT);
  bad = batch;
  --bad.published_end;
  Execute(fs, CommitBatch(bad), KYTESTORE_OFFSET_MISMATCH);
  bad = batch;
  bad.blocks.pop_back();
  Execute(fs, CommitBatch(bad), KYTESTORE_OFFSET_MISMATCH);
  bad = batch;
  bad.blocks[1].grant++;
  Execute(fs, CommitBatch(bad), KYTESTORE_CLOSED);
  Execute(fs, ReleaseBatch(batch), KYTESTORE_OFFSET_MISMATCH);
  Execute(fs, CommitBatch(batch), KYTESTORE_CONFLICT, peer + 1);
  CHECK(Execute(fs, {Op::Read, kRoot, "a"}).data.empty());
  disk.watched = batch.id;
  const auto opens = disk.opens;
  Execute(fs, CommitBatch(batch));
  Execute(fs, CommitBatch(batch));
  CHECK(disk.opens == opens);
  Execute(fs, CommitBatch(bad), KYTESTORE_CONFLICT);
  CHECK(Execute(fs, {Op::Read, kRoot, "a"}).data == std::string(kMaxFileBytes, 'z'));
  CHECK(Execute(fs, {Op::Read, kRoot, "b"}).data == std::string(kMaxFileBytes, 'b'));
  CHECK(fs.Counters().data_storage_bytes == 3 * length && fs.Counters().data_live_bytes == 2 * length);
  batch.begin = batch.End();
  batch.blocks.clear();
  WriteBlock(disk, batch, b, 0, 'n');
  Execute(fs, CommitBatch(batch));
  CHECK(Execute(fs, {Op::Read, kRoot, "b"}).data == std::string(kMaxFileBytes, 'n'));
  CHECK(fs.Counters().data_storage_bytes == 4 * length && fs.Counters().data_live_bytes == 2 * length);
  Execute(fs, ReleaseBatch(batch));
  Execute(fs, ReleaseBatch(batch));
  Execute(fs, CommitBatch(batch), KYTESTORE_CONFLICT);
}

// One publication overwrites disjoint runs from two Blobs, including
// block zero. A repeated offset retires the old mapping only once.
static void ScatteredRetirement() {
  Config config;
  Memory disk;
  std::string expected(12 * kMaxFileBytes, 0);
  auto verify = [&](FileSystem& fs) {
    for (size_t off = 0; off < expected.size(); off += kMaxFileBytes) {
      auto read = Execute(fs, {Op::PRead, kRoot, "sparse", off, {}, kMaxFileBytes});
      CHECK(read.data == expected.substr(off, kMaxFileBytes));
    }
    CHECK(fs.Counters().data_live_bytes == 9 * length);
  };
  {
    FileSystem fs(config, disk);
    OK(fs.Open());
    auto writer = Exclusive(fs, "sparse");
    auto publish = [&](std::initializer_list<unsigned> offsets, char c) {
      auto batch = NewStream(fs);
      for (auto i : offsets) {
        WriteBlock(disk, batch, writer, i, c);
        expected.replace(i * kMaxFileBytes, kMaxFileBytes, kMaxFileBytes, c++);
      }
      Execute(fs, CommitBatch(batch));
      Execute(fs, CommitBatch(batch));
      Execute(fs, ReleaseBatch(batch));
    };
    publish({0, 1, 2, 3, 4, 6, 7, 11}, 'a');
    publish({1, 4, 8}, 'l');
    publish({8, 4, 0, 2, 6, 1, 4}, 'p');
    verify(fs);
    CHECK(fs.Counters().data_storage_bytes == 18 * length);
  }
  FileSystem recovered(config, disk);
  OK(recovered.Open());
  verify(recovered);
}

// The preimage for a sparse batch may contain one long extent, many
// singleton rows, and holes on either side of the inode-resident extent.
// Use an independent block oracle, including duplicates across publications.
static void RandomReplacements() {
  Config config;
  config.cache_pages = 16;
  Memory disk;
  constexpr size_t blocks = 1537;
  std::array<char, blocks> expected{};
  auto verify = [&](FileSystem& fs) {
    for (size_t i = 0; i < blocks; ++i) {
      auto r = Execute(fs, {Op::PRead, kRoot, "target", i * kMaxFileBytes, {}, kMaxFileBytes});
      CHECK(r.data == std::string(kMaxFileBytes, expected[i]));
    }
    const auto live = blocks - std::count(expected.begin(), expected.end(), 0);
    CHECK(fs.Counters().data_live_bytes == live * length);
  };
  {
    FileSystem fs(config, disk);
    OK(fs.Open());
    auto writer = Exclusive(fs, "target");
    std::mt19937_64 rng(7289);
    auto batch = NewStream(fs);
    for (size_t pass = 0; pass < 9; ++pass) {
      auto put = [&](size_t i) {
        expected[i] = static_cast<char>(1 + rng() % 126);
        WriteBlock(disk, batch, writer, i, expected[i]);
      };
      if (!pass) {
        for (size_t i = 0; i < 512; ++i) put(i);
        put(blocks - 1);
      } else {
        put(0);
        put(blocks - 1);
        for (size_t i = 0; i < 288; ++i) put(rng() % (blocks - 1));
        put(0);
      }
      Execute(fs, CommitBatch(batch));
      Execute(fs, CommitBatch(batch));
      if (pass == 1 || pass == 8) verify(fs);
      batch.begin = batch.End();
      batch.blocks.clear();
    }
    Execute(fs, ReleaseBatch(batch));
  }
  FileSystem recovered(config, disk);
  OK(recovered.Open());
  verify(recovered);
}

// MS can already expose a longer prefix while the first NM RPC is queued.
static void PipelinedPrefixes() {
  Config config;
  Memory disk;
  FileSystem fs(config, disk);
  OK(fs.Open());
  auto writer = Exclusive(fs, "file");
  auto first = NewStream(fs);
  for (size_t i = 0; i < direct::AlignedBatch::kPublishBlocks; ++i) WriteBlock(disk, first, writer, i, 'a');
  direct::AlignedBatch second{first.id, first.End(), {}};
  WriteBlock(disk, second, writer, 0, 'b');
  auto oversized = first;
  oversized.blocks.push_back(second.blocks.front());
  oversized.published_end = second.End();
  Execute(fs, CommitBatch(oversized), KYTESTORE_INVALID_ARGUMENT);
  Execute(fs, CommitBatch(second), KYTESTORE_CONFLICT);
  disk.watched = first.id;
  const auto opened = disk.opens;
  Execute(fs, CommitBatch(first));
  Execute(fs, CommitBatch(first));
  Execute(fs, CommitBatch(second));
  Execute(fs, CommitBatch(first), KYTESTORE_CONFLICT);
  CHECK(disk.opens == opened);
  Execute(fs, ReleaseBatch(second));
  CHECK(disk.opens > opened);
  CHECK(Execute(fs, {Op::PRead, kRoot, "file", 0, {}, kMaxFileBytes}).data == std::string(kMaxFileBytes, 'b'));
}

static void RestartAligned(bool prefix, bool lose_ack) {
  Config cfg;
  cfg.verify_on_open = true;
  Memory disk;
  uint64_t now = 1000;
  OpenToken file, other;
  direct::AlignedBatch batch;
  {
    FileSystem owner(cfg, disk, [&] { return now; });
    OK(owner.Open());
    file = Exclusive(owner, "first");
    other = Exclusive(owner, "second");
    batch = NewStream(owner);
    if (prefix) {
      WriteBlock(disk, batch, file, 0, 'a');
      Execute(owner, CommitBatch(batch));
      batch.begin = batch.End();
      batch.blocks.clear();
    }
    WriteBlock(disk, batch, other, 0, 'x');
    WriteBlock(disk, batch, file, 0, 'b');
    WriteBlock(disk, batch, file, 0, 'c');
    // Crash during allocation, before an empty stream can open at MS.
    NewStream(owner);
    Execute(owner, Admit(batch, file));
  }
  now += kFileLeaseMs + 1;
  if (lose_ack) {
    // The first Sync installs the replacement head, the next commits
    // the replayed prefix. Lose its reply and restart the NM again.
    int writes = 0;
    disk.faults.after_sync = [&] { return ++writes == 2 ? Error(KYTESTORE_OUTCOME_UNKNOWN) : Status{}; };
    FileSystem failed(cfg, disk, [&] { return now; });
    CHECK(failed.Open().code == KYTESTORE_OUTCOME_UNKNOWN);
    disk.faults.after_sync = {};
  }
  for (int round = 0; round < 2; ++round) {
    FileSystem owner(cfg, disk, [&] { return now; });
    OK(owner.Open());
    Stats stats;
    CHECK(DecodeStats(Execute(owner, {Op::Stats}).data, stats));
    CHECK(!stats.data_writing && stats.data_segments == 1 && stats.data_live_bytes == 2 * length);
    CHECK(stats.data_storage_bytes == batch.End());
    CHECK(Execute(owner, {Op::Read, kRoot, "first"}).data == std::string(kMaxFileBytes, 'c'));
    CHECK(Execute(owner, {Op::Read, kRoot, "second"}).data == std::string(kMaxFileBytes, 'x'));
    Execute(owner, CommitBatch(batch), KYTESTORE_CONFLICT);
    Execute(owner, Admit(batch, file), KYTESTORE_CONFLICT);
  }
}

static void FencedTail() {
  Config cfg;
  Memory disk;
  uint64_t now = 100;
  FileSystem owner(cfg, disk, [&] { return now; });
  OK(owner.Open());
  auto file = Exclusive(owner, "file");
  auto batch = NewStream(owner);
  WriteBlock(disk, batch, file, 0, 'a');
  disk.faults.busy_data = batch.id;
  Request recover{Op::RecoverLease, kRoot, "file", file.inode, EncodeGrant(file.token & ~kSingleWriterToken)};
  Execute(owner, recover, KYTESTORE_BUSY, peer + 1);
  now += kFileLeaseMs + 1;
  Request reopen{Op::OpenFile, kRoot, "file", 0, {}, kOpenSingleWriter};
  Execute(owner, reopen, KYTESTORE_BUSY, peer + 1);
  auto maintain = [&] {
    Reply result;
    OK(owner.Apply({Op::Maintain}, result));
    OK(owner.Commit(0));
  };
  maintain();
  Execute(owner, reopen, KYTESTORE_BUSY, peer + 1);
  disk.faults.busy_data = {};
  now += 1001;
  maintain();
  maintain();
  Execute(owner, reopen, KYTESTORE_OK, peer + 1);
  Execute(owner, CommitBatch(batch), KYTESTORE_CONFLICT);
  CHECK(Execute(owner, {Op::Read, kRoot, "file"}).data == std::string(kMaxFileBytes, 'a'));
}

// The first stream stays busy for longer than the backoff between every
// turn. Recovery must still replay the second stream across two batches.
static void IndependentTails() {
  Config cfg;
  Memory disk;
  uint64_t now = 1000;
  {
    FileSystem owner(cfg, disk, [&] { return now; });
    OK(owner.Open());
    auto a = Exclusive(owner, "a"), b = Exclusive(owner, "b");
    auto blocked = NewStream(owner), available = NewStream(owner);
    WriteBlock(disk, blocked, a, 0, 'A');
    for (unsigned i = 0; i < kMaxBatch; i++) WriteBlock(disk, available, b, 0, 'B');
    WriteBlock(disk, available, b, 0, 'C');
    disk.faults.busy_data = blocked.id;
  }
  FileSystem owner(cfg, disk, [&] { return now; });
  OK(owner.Open());
  auto step = [&] {
    now += 1500;
    Reply result;
    OK(owner.Apply({Op::Maintain}, result));
    OK(owner.Commit(0));
    return Execute(owner, {Op::Read, kRoot, "b"}).data;
  };
  CHECK(step() == std::string(kMaxFileBytes, 'B'));
  CHECK(step() == std::string(kMaxFileBytes, 'C'));
  CHECK(Execute(owner, {Op::Read, kRoot, "a"}).data.empty());
  disk.faults.busy_data = {};
  step();
  step();
  CHECK(Execute(owner, {Op::Read, kRoot, "a"}).data == std::string(kMaxFileBytes, 'A'));
}

// A burst spans several replay turns. Damage beyond an already recovered
// prefix must never let a later retry skip records or reapply old overwrites.
static void InterruptedTail() {
  for (bool space : {false, true}) {
    Config cfg;
    cfg.verify_on_open = true;
    Memory disk;
    direct::AlignedBatch stream;
    {
      FileSystem fs(cfg, disk);
      OK(fs.Open());
      auto file = Exclusive(fs, "tail");
      stream = NewStream(fs);
      WriteBlock(disk, stream, file, 0, 'a');
      Execute(fs, CommitBatch(stream));
      for (unsigned i = 0; i < kMaxBatch; ++i) WriteBlock(disk, stream, file, 0, 'b');
      WriteBlock(disk, stream, file, 0, 'c');
    }
    auto image = disk.objects.at(stream.id);
    const auto snapshot = *image;
    const auto ack = (1 + kMaxBatch) * length;
    if (space) {
      // Allow the activation checkpoint and one replay group, then run
      // out of space in the WAL for the second group.
      unsigned frames = 0;
      disk.faults.before_append = [&, frames](SegmentId id, uint64_t offset) mutable {
        if (id == disk.active && offset && ++frames == 2) return Error(KYTESTORE_NO_SPACE);
        return Status{};
      };
    } else {
      disk.faults.damaged = image.get();
      disk.faults.bad_offset = ack;
    }
    {
      FileSystem fs(cfg, disk);
      auto s = fs.Open();
      if (space) {
        CHECK(s.code == KYTESTORE_OUTCOME_UNKNOWN && s.cause_code == KYTESTORE_NO_SPACE);
      } else {
        CHECK(s.code == KYTESTORE_CRC_FAILED);
      }
      CHECK(disk.objects.contains(stream.id) && *image == snapshot);
    }
    disk.faults.before_append = {};
    disk.faults.damaged = nullptr;
    for (int reboot = 0; reboot < 2; ++reboot) {
      FileSystem fs(cfg, disk);
      OK(fs.Open());
      CHECK(Execute(fs, {Op::Read, kRoot, "tail"}).data == std::string(kMaxFileBytes, 'c'));
      Stats usage;
      CHECK(DecodeStats(Execute(fs, {Op::Stats}).data, usage));
      CHECK(usage.data_live_bytes == length && !usage.data_writing && usage.data_storage_bytes == snapshot.size());
    }
  }
}

static void DamagedTail() {
  for (int fault : {0, 1, 2, 3}) {
    Config cfg;
    Memory disk;
    direct::AlignedBatch batch;
    {
      FileSystem owner(cfg, disk);
      OK(owner.Open());
      auto token = Exclusive(owner, "test");
      batch = NewStream(owner);
      if (fault == 2) token.token++;
      WriteBlock(disk, batch, token, 0, 'x');
      std::string& bytes = *disk.objects.at(batch.id);
      if (fault == 0) bytes.pop_back();
      if (fault == 1) bytes[0] ^= 1;
      if (fault == 3) {
        Execute(owner, CommitBatch(batch));
        bytes.clear();
      }
    }
    FileSystem owner(cfg, disk);
    auto s = owner.Open();
    CHECK(s.code == (fault == 2 ? KYTESTORE_CLOSED : KYTESTORE_CORRUPTION));
    CHECK(disk.objects.contains(batch.id));
  }
}

void Publication() {
  Config config;
  Memory disk;
  uint64_t now = 1000;
  direct::Transfer t;
  {
    FileSystem fs(config, disk, [&] { return now; });
    OK(fs.Open());
    Execute(fs, {Op::AllocateData}, KYTESTORE_INVALID_ARGUMENT, 0);
    t = Allocate(fs);
    auto r = Publish(t);
    CHECK(r.data.size() < 160 && Mutates(r.op) && ChangesReadView(r.op, 0));
    Execute(fs, r, KYTESTORE_OFFSET_MISMATCH);
    Execute(fs, {Op::Lookup, kRoot, "key"}, KYTESTORE_NOT_FOUND);
    Persist(disk, t, 'a');
    Execute(fs, r, KYTESTORE_CONFLICT, peer + 1);
    auto broken = r;
    broken.data.pop_back();
    Execute(fs, broken, KYTESTORE_INVALID_ARGUMENT);
    auto forged = t;
    forged.rows[0].inode += 1ull << 16;
    Execute(fs, Publish(forged), KYTESTORE_CONFLICT);
    forged = t;
    forged.rows[0].slices[0].size--;
    Execute(fs, Publish(forged), KYTESTORE_INVALID_ARGUMENT);
    auto out = Execute(fs, r);
    CHECK(out.entries.front().inode == t.rows.front().inode);
    Execute(fs, r, KYTESTORE_CONFLICT);
    OpenToken h;
    CHECK(DecodeHandle(Execute(fs, {Op::OpenFile, kRoot, "key", 0, {}, kOpenSingleWriter}).data, h));
    Request close{Op::CloseFile, h.inode, "_"};
    close.direct = true;
    close.token = h.token;
    Execute(fs, close);
    t.op = Op::PWrite;
    t.rows[0].name.clear();
    t.rows[0].token = h.token;
    t.parts[0].begin = length;
    t.parts[0].end = 2 * length;
    Persist(disk, t, 'b');
    auto rejected = Execute(fs, Publish(t));
    CHECK(rejected.results.size() == 1 && rejected.results[0].status.code == KYTESTORE_CLOSED);
    CHECK(Execute(fs, {Op::Read, kRoot, "key"}).data == std::string(kMaxFileBytes, 'a'));
    // The bytes of the rejected overwrite are garbage but remain accounted.
    CHECK(fs.Counters().data_bytes == 2 * length);
    auto stale = Allocate(fs);
    Persist(disk, stale, 'x');
    now += kFileLeaseMs;
    Execute(fs, Publish(stale), KYTESTORE_CONFLICT);
    t = Allocate(fs);
    Persist(disk, t, 'z');
  }
  FileSystem recovered(config, disk, [&] { return now; });
  OK(recovered.Open());
  Execute(recovered, Publish(t), KYTESTORE_CONFLICT);
  CHECK(Execute(recovered, {Op::Read, kRoot, "key"}).data == std::string(kMaxFileBytes, 'a'));
}
void CompareBeforePublish() {
  Memory disk;
  Config config;
  FileSystem fs(config, disk);
  OK(fs.Open());
  auto t = Allocate(fs);
  Persist(disk, t, 'a');
  Execute(fs, Publish(t));
  auto& row = t.rows.front();
  t.op = Op::PWrite;
  row.slices = {{10, 3}};
  auto part = t.parts.front();
  t.parts.clear();
  Execute(fs, {Op::InspectData, kRoot, "", 0, t.Encode()}, KYTESTORE_INVALID_ARGUMENT);
  OpenToken handle;
  CHECK(DecodeHandle(Execute(fs, {Op::OpenFile, kRoot, "key"}).data, handle));
  row.name.clear();
  row.token = handle.token;
  auto plan = Execute(fs, {Op::InspectData, kRoot, "", 0, t.Encode()});
  Decoder d(plan.data);
  CHECK(d.U64() == row.inode && row.basis.Decode(d) && d.Done());
  CHECK(row.basis.edges.size() == 1 && row.basis.edges.at(0).id == part.id);
  // A concurrent writer replaces the original block between Inspect and Publish.
  Execute(fs, {Op::PWrite, kRoot, "key", 11, "x"});
  t.parts = {{part.id, length, length * 2}};
  Persist(disk, t, 'b');
  auto rejected = Execute(fs, Publish(t));
  CHECK(rejected.results.size() == 1 && rejected.results[0].status.code == KYTESTORE_CONFLICT);
  std::string expected(kMaxFileBytes, 'a');
  expected[11] = 'x';
  CHECK(Execute(fs, {Op::Read, kRoot, "key"}).data == expected);
}
void BatchRecovery(bool durable) {
  Memory disk;
  Config config;
  {
    FileSystem fs(config, disk);
    OK(fs.Open());
    auto t = Allocate(fs);
    t.op = Op::Write;
    t.many = true;
    t.rows.resize(2);
    t.parts[0].end = 2 * length;
    Encoder data;
    for (size_t i = 0; i < 2; i++) {
      auto& row = t.rows[i];
      row.name = i ? "right" : "left";
      row.inode = Execute(fs, {Op::Create, kRoot, row.name, 0, "old"}).entries[0].inode;
      row.slices = {{0, kMaxFileBytes}};
      BackPointer{row.inode, 0, kMaxFileBytes}.Append(data);
      data.bytes.append(kMaxFileBytes, 'a' + i);
    }
    *disk.objects.at(t.parts[0].id) = std::move(data.bytes);
    auto r = Publish(t);
    r.sender = peer;
    Reply result;
    fs.Attach(r);
    OK(fs.Apply(r, result));
    CHECK(result.results.size() == 2 && result.results[0].status.ok() && result.results[1].status.ok());
    // A failed metadata sync leaves neither replacement visible. A lost
    // receipt after sync leaves both visible, even though the caller failed.
    disk.faults.fail_sync = !durable;
    disk.faults.lose_sync = durable;
    CHECK(!fs.Commit(1).ok());
  }
  disk.faults.fail_sync = false;
  disk.faults.lose_sync = false;
  FileSystem recovered(config, disk);
  OK(recovered.Open());
  for (size_t i = 0; i < 2; i++) {
    auto out = Execute(recovered, {Op::Read, kRoot, i ? "right" : "left"});
    CHECK(out.data == (durable ? std::string(kMaxFileBytes, 'a' + i) : "old"));
  }
}
void Bounds() {
  direct::Row row;
  direct::Transfer t;
  row.slices = {{0, kMaxFileBytes}};
  CHECK(t.Inspect(row, true) && !t.Inspect(row, false));
  t.many = true;
  CHECK(!t.Inspect(row, true));
  t.op = Op::Write;
  CHECK(!t.Inspect(row, true));
  row.slices = {{4090, 15}, {4091, 5}, {4096, 100}};
  direct::Layout blocks;
  uint64_t end = 0;
  CHECK(direct::Plan(Op::PWrite, row, blocks, end));
  CHECK(end == 4196 && blocks.size() == 2 && blocks[0].length == 4096 && blocks[1].length == 100);
  row.basis.size = INT64_MAX;
  CHECK(!direct::Plan(Op::Append, row, blocks, end));
  row.basis.edges[5] = {};
  CHECK(!direct::Plan(Op::PWrite, row, blocks, end));
}
}  // namespace
}  // namespace neofs::test

int main() {
  neofs::test::BlobPool();
  neofs::test::Aligned();
  neofs::test::DiscardAfterRelease();
  neofs::test::ScatteredRetirement();
  neofs::test::RandomReplacements();
  neofs::test::PipelinedPrefixes();
  for (bool prefix : {false, true})
    for (bool lost : {false, true}) neofs::test::RestartAligned(prefix, lost);
  neofs::test::LeaseClockRollback();
  neofs::test::RevokedWriter();
  neofs::test::FencedTail();
  neofs::test::IndependentTails();
  neofs::test::InterruptedTail();
  neofs::test::DamagedTail();
  neofs::test::Publication();
  neofs::test::CompareBeforePublish();
  neofs::test::Bounds();
  neofs::test::BatchRecovery(false);
  neofs::test::BatchRecovery(true);
}
