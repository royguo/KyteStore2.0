#include <unistd.h>

#include <fstream>
#include <stdexcept>
#include <thread>

#include "index/filesystem.h"
#include "memory.h"
#include "sdk/io/batch.h"
#include "sdk/runtime.h"
#include "server/request_group.h"

namespace neofs::test {
namespace {
constexpr auto kChunk = kMaxRangeBytes;
struct Owner {
  Config config;                   // Cold checks run on each simulated takeover.
  Memory disk;                     // Only synced bytes survive.
  uint64_t now = 9000;             // Milliseconds since the model's epoch.
  std::unique_ptr<FileSystem> fs;  // The current lease owner.
  explicit Owner(uint64_t capacity = 1u << 20) {
    config.verify_on_open = true;
    config.capacity = capacity;
    Reopen();
  }
  void Reopen() {
    fs.reset();
    fs = std::make_unique<FileSystem>(config, disk, [&] { return now; });
    OK(fs->Open());
  }
  Status Apply(const Request& input, Reply& reply) {
    Request r{};
    CHECK(DecodeRequest(EncodeRequest(input), r));
    fs->Attach(r);
    auto s = fs->Apply(r, reply);
    if (s.ok() && Mutates(r.op)) s = fs->Commit(1);
    return s;
  }
  Reply Run(const Request& input, kytestore_status_t expected = KYTESTORE_OK) {
    Reply out;
    auto s = Apply(input, out);
    if (s.code != expected)
      std::fprintf(stderr, "ingest op=%u status=%d expected=%d\n", unsigned(input.op), s.code, expected);
    CHECK(s.code == expected);
    return out;
  }
  void Expire() {
    now += kFileLeaseMs;
    for (int i = 0; i < 12; ++i) Run({Op::Maintain, kRoot, "", 0, "", 1});
    Reopen();
  }
};
Request Chunk(std::string name, Inode id, uint64_t offset, uint64_t total, char fill) {
  Request r{Op::Ingest, kRoot, std::move(name), offset, std::string(std::min<uint64_t>(total - offset, kChunk), fill)};
  r.token = id;
  r.input_size = total;
  return r;
}
void HiddenAndAtomic() {
  Owner owner;
  const size_t length = 2 * kChunk + 5;
  auto begin = Chunk("large", 0, 0, length, 'a');
  const auto id = owner.Run(begin).entries.at(0).inode;
  owner.Reopen();
  CHECK(owner.Run({Op::List, kRoot, "", 0, "", 100}).entries.empty());
  owner.Run({Op::Lookup, kRoot, "large"}, KYTESTORE_NOT_FOUND);
  Request guess{Op::PRead, id, "_", 0, "", 128};
  guess.direct = true;
  owner.Run(guess, KYTESTORE_NOT_FOUND);
  auto middle = Chunk("large", id, kChunk, length, 'b');
  auto last = Chunk("large", id, 2 * kChunk, length, 'c');
  owner.Run(last, KYTESTORE_OFFSET_MISMATCH);
  owner.Run(Chunk("impostor", id, kChunk, length, 'x'), KYTESTORE_CONFLICT);
  owner.Run(Chunk("large", id, kChunk, length + 1, 'x'), KYTESTORE_CONFLICT);
  owner.now += kFileLeaseMs - 1;
  owner.Run(middle);
  owner.Run(middle, KYTESTORE_OFFSET_MISMATCH);
  owner.Reopen();
  owner.now += 4;
  owner.Run({Op::Lookup, kRoot, "large"}, KYTESTORE_NOT_FOUND);
  CHECK(owner.Run(last).entries.at(0).size == length);
  owner.Run(last, KYTESTORE_CLOSED);
  owner.Run(begin, KYTESTORE_ALREADY_EXISTS);
  owner.Expire();
  CHECK(owner.Run({Op::PRead, kRoot, "large", kChunk - 2, "", 4}).data == "aabb");
  CHECK(owner.Run({Op::PRead, kRoot, "large", 2 * kChunk - 2, "", 10}).data == "bbccccc");
  auto invalid = middle;
  invalid.data.pop_back();
  owner.Run(invalid, KYTESTORE_INVALID_ARGUMENT);
  invalid = middle;
  invalid.token = 0;
  owner.Run(invalid, KYTESTORE_INVALID_ARGUMENT);
  invalid = middle;
  invalid.destination += 2;
  owner.Run(invalid, KYTESTORE_INVALID_ARGUMENT);
}
void RaceAndExpire() {
  Owner owner;
  const uint64_t n = kChunk + 1;
  auto first = owner.Run(Chunk("x", 0, 0, n, 'a')).entries[0].inode;
  auto second = owner.Run(Chunk("x", 0, 0, n, 'b')).entries[0].inode;
  CHECK(first != second);
  owner.Run(Chunk("x", second, kChunk, n, 'c'));
  owner.Run(Chunk("x", first, kChunk, n, 'a'), KYTESTORE_ALREADY_EXISTS);
  auto aborted = owner.Run(Chunk("aborted", 0, 0, n, 'z')).entries[0].inode;
  owner.now += kFileLeaseMs;
  owner.Run(Chunk("aborted", aborted, kChunk, n, 'y'), KYTESTORE_CLOSED);
  owner.Expire();
  CHECK(owner.Run({Op::PRead, kRoot, "x", kChunk - 2, "", 8}).data == "bbc");
  owner.Run({Op::Lookup, kRoot, "aborted"}, KYTESTORE_NOT_FOUND);
  Stats stats;
  CHECK(DecodeStats(owner.Run({Op::Stats}).data, stats));
  CHECK(stats.data_live_bytes == n + (1 + kChunk / kMaxFileBytes) * kDataHeader);
  owner.Run({Op::Unlink, kRoot, "x"});
  owner.Expire();
  for (auto id : owner.disk.data_ids) CHECK(!owner.disk.objects.contains(id));
}
void LostFinalReply() {
  for (int fail : {1, 2}) {
    Owner owner;
    auto id = owner.Run(Chunk("a", 0, 0, kChunk + 1, 'x')).entries[0].inode;
    unsigned syncs = 0;
    owner.disk.faults.after_sync = [&] {
      return ++syncs == unsigned(fail) ? Error(KYTESTORE_OUTCOME_UNKNOWN) : Status{};
    };
    owner.Run(Chunk("a", id, kChunk, kChunk + 1, 'y'), KYTESTORE_OUTCOME_UNKNOWN);
    owner.disk.faults = {};
    owner.Reopen();
    owner.Expire();
    if (fail == 1) {
      owner.Run({Op::Lookup, kRoot, "a"}, KYTESTORE_NOT_FOUND);
      for (auto seg : owner.disk.data_ids) CHECK(!owner.disk.objects.contains(seg));
    } else {
      CHECK(owner.Run({Op::PRead, kRoot, "a", kChunk - 2, "", 8}).data == "xxy");
    }
  }
}
void UploadLimits() {
  sdk::internal::Dispatcher dispatch(1);
  for (bool wide : {false, true}) {
    kytestore::TopologyMember member{};
    member.sdk_id = 42;
    member.capabilities = wide ? kLargeUpload : kHandleRangesV1;
    std::vector<FileSource> sources{{"wide", 2 * kUploadBytes + 11, [](uint64_t, uint32_t n, std::string& out) {
                                       CHECK(n <= kChunk);
                                       out.assign(n, 'w');
                                       return Status{};
                                     }}};
    std::vector<BatchResult> results;
    size_t calls = 0;
    uint64_t at = 0;
    auto sender = [&](uint16_t, Op op, const std::string& frame, Reply& r) {
      ++calls;
      uint64_t owner = 0;
      OK(sdk::internal::UploadOwner(member, frame, owner));
      Request decoded{};
      CHECK(owner == 42 && op == Op::Ingest && DecodePeerRequest(frame, decoded));
      CHECK(decoded.data.empty() && decoded.destination == at &&
            decoded.Bytes().size() <= (wide ? kUploadBytes : kLegacyUploadBytes));
      CHECK(EncodeRequest(decoded) == frame);
      OK(Validate(decoded, 0, 1));
      at += decoded.Bytes().size();
      if (decoded.Bytes().size() > kLegacyUploadBytes) {
        auto replacement = member;
        replacement.capabilities = kHandleRangesV1;
        CHECK(sdk::internal::UploadOwner(replacement, frame, owner).code == KYTESTORE_UNSUPPORTED);
      }
      CHECK(DecodeRequest(frame, decoded) && !decoded.frame.data() && !decoded.data.empty());
      r.entries.push_back({"wide", 65536, false, at});
      return Status{};
    };
    OK(dispatch.Ingest(kRoot, 1, sources, results, sender, {}, kDefaultRpcMergeFileSizeUpperLimit, kUploadBytes, {},
                       [&](uint16_t) { return wide; }));
    CHECK(at == sources.front().size && calls == (wide ? 3 : 9));
  }
  Request oversized{Op::Ingest, kRoot, "too-big", 0, std::string(kUploadBytes + 1, 'a')};
  oversized.input_size = oversized.data.size();
  CHECK(!Validate(oversized, 0, 1).ok());
  Request decoded{};
  auto wire = EncodeRequest(oversized);
  CHECK(!DecodePeerRequest(wire, decoded));
  std::array<Job, 2> jobs;
  std::array<std::string, 2> frames;
  for (size_t i = 0; i < jobs.size(); ++i) {
    oversized.data.resize(i ? kChunk : kUploadBytes);
    oversized.input_size = oversized.data.size();
    frames[i] = EncodeRequest(oversized);
    CHECK(DecodePeerRequest(frames[i], jobs[i].request));
  }
  CHECK(GroupPolicy().Count({&jobs[0], &jobs[1]}) == 1);
}

void PackedTransfer() {
  for (uint32_t stride : {kChunk, 2 * kChunk, kLegacyUploadBytes, kUploadBytes}) {
    for (uint64_t size : {kChunk + 1u, kUploadBytes, 2 * kUploadBytes + 7u}) {
      Owner owner;
      sdk::internal::Dispatcher dispatch(1);
      uint64_t seen = 0;
      std::vector<FileSource> sources{{"input", size, [&](uint64_t p, uint32_t n, std::string& data) {
                                         CHECK(seen == p && n <= kChunk && p + n <= size);
                                         data.assign(n, char(1 + p / kChunk));
                                         seen += n;
                                         return Status{};
                                       }}};
      unsigned calls = 0;
      std::vector<BatchResult> out;
      auto send = [&](uint16_t, Op op, const std::string& wire, Reply& reply) {
        Request r{};
        CHECK(DecodeRequest(wire, r) && op == Op::Ingest && r.op == op);
        CHECK(wire == EncodeRequest(r) && wire.size() <= kMessageBytes);
        CHECK(r.destination == uint64_t(calls) * stride && r.data.size() <= stride);
        owner.Run({Op::Lookup, kRoot, "input"}, KYTESTORE_NOT_FOUND);
        ++calls;
        return owner.Apply(r, reply);
      };
      OK(dispatch.Ingest(kRoot, 1, sources, out, send, {.rpc_buffer_bytes = stride}));
      CHECK(out.size() == 1 && out[0].status.ok() && calls == (size + stride - 1) / stride && seen == size);
      owner.Reopen();
      for (uint64_t p = 0; p < size; p += kChunk)
        CHECK(owner.Run({Op::PRead, kRoot, "input", p, "", kChunk}).data ==
              std::string(std::min<uint64_t>(size - p, kChunk), char(1 + p / kChunk)));
    }
  }
  std::array<Job, 5> streams;
  std::deque<Job*> queue;
  for (auto& job : streams) {
    job.request = {Op::Ingest, kRoot, "x", 0, std::string(kLegacyUploadBytes, 'x')};
    queue.push_back(&job);
  }
  CHECK(GroupPolicy().Count(queue) == 4);
}
void MixedDispatch() {
  Owner owner;
  sdk::internal::Dispatcher dispatch(1);
  unsigned calls = 0;
  auto send = [&](uint16_t shard, Op op, const std::string& wire, Reply& response) {
    Request r{};
    ++calls;
    CHECK(shard == 0 && DecodeRequest(wire, r) && op == r.op);
    if (op == Op::Ingest) owner.Run({Op::Lookup, kRoot, r.name}, KYTESTORE_NOT_FOUND);
    Reply reply;
    auto s = owner.Apply(r, reply);
    if (s.ok()) s = DecodeReply(EncodeReply(reply, s.code), response, BatchLimit(op));
    return s;
  };
  std::vector<BatchResult> out;
  std::vector<FileInput> files{{"a", "small"},
                               {"b", std::string(17001, 'b')},
                               {"c", std::string(82345, 'c')},
                               {"d", std::string(3 * kChunk + 1, 'd')},
                               {"e", ""}};
  OK(dispatch.Ingest(kRoot, 1, Sources(files), out, send));
  CHECK(out.size() == 5 && calls <= 6);
  owner.Reopen();
  for (size_t i = 0; i < out.size(); ++i) {
    OK(out[i].status);
    CHECK(out[i].entry.size == files[i].data.size() && out[i].entry.name == files[i].name);
    for (size_t p = 0; p < files[i].data.size(); p += kChunk)
      CHECK(owner.Run({Op::PRead, kRoot, files[i].name, p, "", kChunk}).data == files[i].data.substr(p, kChunk));
  }
  auto generate = [](uint64_t offset, uint32_t n, std::string& data) {
    data.assign(n, offset ? 'v' : 'w');
    return Status{};
  };
  std::vector<FileSource> sources{
      {"big", kChunk + 2, generate},
      {"ok", 7500, generate},
      {"empty", 0, {}},
      {"short", kChunk + 2,
       [](uint64_t p, uint32_t n, std::string& out) {
         out.assign(n - (p ? 1 : 0), 'x');
         return Status{};
       }},
      {"failed", 1, [](uint64_t, uint32_t, std::string&) -> Status { throw std::runtime_error("failure"); }}};
  OK(dispatch.Ingest(kRoot, 1, sources, out, send));
  CHECK(out.size() == 5);
  for (unsigned i = 0; i < 3; ++i) OK(out[i].status);
  for (unsigned i = 3; i < 5; ++i) CHECK(out[i].status.code == KYTESTORE_IO_ERROR);
  owner.Expire();
  CHECK(owner.Run({Op::PRead, kRoot, "big", kChunk - 2, "", 4}).data == "wwvv");
  owner.Run({Op::Lookup, kRoot, "short"}, KYTESTORE_NOT_FOUND);
  owner.Run({Op::Lookup, kRoot, "failed"}, KYTESTORE_NOT_FOUND);
  auto before = calls;
  sources.push_back(sources[0]);
  CHECK(dispatch.Ingest(kRoot, 1, sources, out, send).code == KYTESTORE_INVALID_ARGUMENT);
  CHECK(calls == before && out.size() == 5);
  sources.pop_back();
  sources[0].name = "malformed";
  sources.resize(1);
  auto wrong = [](uint16_t, Op, const std::string&, Reply& r) {
    r.entries.push_back({"other", 65536, false, kChunk});
    return Status{};
  };
  CHECK(dispatch.Ingest(kRoot, 1, sources, out, wrong).code == KYTESTORE_OUTCOME_UNKNOWN);
  CHECK(out.size() == 1 && out[0].status.code == KYTESTORE_OUTCOME_UNKNOWN && !out[0].entry.inode);
}
Stats Get(Owner& owner) {
  Stats x;
  CHECK(DecodeStats(owner.Run({Op::Stats}).data, x));
  return x;
}
void LargeUnlink() {
  for (bool durable : {false, true}) {
    Owner owner;
    owner.Run({Op::Create, kRoot, "a"});
    for (unsigned i = 0; i < 14; ++i) owner.Run({Op::Append, kRoot, "a", 0, std::string(kChunk, 'a' + i)});
    auto opened = owner.Run({Op::OpenFile, kRoot, "a"}).data;
    Decoder d(opened);
    auto id = d.U64();
    Request handle{Op::PRead, id, "_", 12 * kChunk, "", 7};
    handle.direct = true;
    handle.token = d.U64();
    auto before = Get(owner);
    owner.Run({Op::Unlink, kRoot, "a"});
    CHECK(!Get(owner).pending_unlinks);
    owner.Run({Op::Create, kRoot, "a", 0, "replacement"});
    CHECK(owner.Run(handle).data == "mmmmmmm");
    handle.op = Op::CloseFile;
    handle.destination = handle.limit = 0;
    owner.Run(handle);
    auto queued = Get(owner);
    CHECK(queued.pending_unlinks == 1 && before.data_live_bytes == queued.data_live_bytes);
    owner.Reopen();
    owner.disk.faults.lose_sync = durable;
    owner.disk.faults.fail_sync = !durable;
    Reply ignored;
    CHECK(!owner.Apply({Op::Maintain}, ignored).ok());
    owner.disk.faults = {};
    owner.Reopen();
    auto after = Get(owner);
    // All four extents fit in a single edit. An unacknowledged sync can
    // leave the whole edit durable, never just a subset of the mappings.
    CHECK(after.pending_unlinks == (durable ? 0u : 1u));
    CHECK(after.data_live_bytes == (durable ? 0 : queued.data_live_bytes));
    owner.Expire();
    CHECK(!Get(owner).pending_unlinks && !Get(owner).data_live_bytes);
    for (auto seg : owner.disk.data_ids) CHECK(!owner.disk.objects.contains(seg));
    CHECK(owner.Run({Op::Read, kRoot, "a"}).data == "replacement");
  }
  Owner orphan;
  const auto total = 9 * kChunk;
  Inode id = 0;
  for (unsigned i = 0; i < 8; ++i) id = orphan.Run(Chunk("abandoned", id, i * kChunk, total, 'z')).entries[0].inode;
  orphan.Reopen();
  orphan.Expire();
  CHECK(!Get(orphan).data_live_bytes && !Get(orphan).pending_unlinks);
  for (auto seg : orphan.disk.data_ids) CHECK(!orphan.disk.objects.contains(seg));
}
void PartialVictims() {
  gc::Activity activity;
  Memory disk;
  disk.ObserveGC(activity);
  Config c;
  constexpr uint64_t packed = kChunk + (kChunk / kMaxFileBytes) * kDataHeader;
  c.capacity = 2 * packed;
  c.verify_on_open = true;
  auto fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  auto run = [&](Request req) {
    Reply out;
    fs->Attach(req);
    OK(fs->Apply(req, out));
    if (Mutates(req.op)) OK(fs->Commit(1));
    return out;
  };
  constexpr unsigned n = 10;
  for (unsigned i = 0; i < 2 * n; ++i) {
    auto name = std::to_string(i);
    run({Op::Create, kRoot, name});
    run({Op::Append, kRoot, name, 0, std::string(kChunk, static_cast<char>(i))});
  }
  for (unsigned i = 0; i < 2 * n; i += 2) run({Op::Unlink, kRoot, std::to_string(i)});
  CHECK(disk.data_ids.size() == n);
  auto checkpoints = fs->Counters().collections;
  for (unsigned i = 0; i < n; ++i) {
    run({Op::Maintain});
    if (i == 0) {
      CHECK(fs->Counters().data_gc_pending == 1);
      CHECK(!activity.retired_bytes);
      CHECK(fs->Counters().data_gc_pending_bytes == packed * 2 && !fs->Counters().data_gc_retired_bytes);
      CHECK(disk.objects.contains(disk.data_ids.front()));
    }
  }
  auto st = fs->Counters();
  CHECK(st.data_gc_skipped == n * packed && st.data_gc_read_bytes == n * packed);
  CHECK(st.data_gc_retired == n && !st.data_gc_pending && st.collections == checkpoints + 1);
  CHECK(!st.data_gc_pending_bytes && st.data_gc_retired_bytes == n * 2 * packed);
  CHECK(activity.retired_bytes == st.data_gc_retired_bytes);
  CHECK(st.data_gc_steps == n && !st.data_gc_errors && st.ObsoleteDataBytes() == 0);
  CHECK(st.data_physical_bytes == st.data_storage_bytes && st.meta_physical_bytes == st.storage_bytes);
  for (unsigned i = 0; i < n; ++i) CHECK(!disk.objects.contains(disk.data_ids[i]));
  run({Op::Maintain});
  auto scans = fs->Counters().data_gc_catalog_scans;
  for (unsigned i = 0; i < 16; ++i) run({Op::Maintain});
  CHECK(fs->Counters().data_gc_catalog_scans == scans);
  fs.reset();
  fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  for (unsigned i = 1; i < 2 * n; i += 2) {
    CHECK(run({Op::PRead, kRoot, std::to_string(i), 0, "", kChunk}).data == std::string(kChunk, static_cast<char>(i)));
    run({Op::Unlink, kRoot, std::to_string(i)});
  }
  run({Op::Maintain});
  for (auto seg : disk.data_ids) CHECK(!disk.objects.contains(seg));
}
// A long contiguous run and a sparse tail with a short last record must
// cost exactly one WAL edit. A different inode in the same Blob must survive.
void WholeRuns() {
  Owner owner(16u << 20);
  owner.Run({Op::Create, kRoot, "victim"});
  for (unsigned i = 0; i < 24; ++i) owner.Run({Op::Append, kRoot, "victim", 0, std::string(kChunk, 'a')});
  owner.Run({Op::Create, kRoot, "keep", 0, std::string(kMaxFileBytes, 'b')});
  owner.Run({Op::PWrite, kRoot, "victim", (1ull << 38) + 11, "tail"});
  owner.Run({Op::Unlink, kRoot, "victim"});
  auto before = Get(owner);
  CHECK(before.pending_unlinks == 1 && before.data_segments == 1);
  owner.Run({Op::Maintain});
  auto after = Get(owner);
  CHECK(!after.pending_unlinks && after.syncs == before.syncs + 1);
  CHECK(after.data_live_bytes == kMaxFileBytes + kDataHeader);
  CHECK(!after.data_gc_read_bytes && !after.data_gc_bytes && after.data_syncs == before.data_syncs);
  owner.Reopen();
  owner.Run({Op::Maintain, kRoot, "", 0, "", 1});
  owner.Reopen();
  CHECK(owner.Run({Op::Read, kRoot, "keep"}).data == std::string(kMaxFileBytes, 'b'));
  owner.Run({Op::Lookup, kRoot, "victim"}, KYTESTORE_NOT_FOUND);
}

// Sparse, unmergeable runs exercise the exact batch boundary, both with
// and without an inode-resident prefix. Crash before or after WAL durability.
void FragmentedRetirement() {
  constexpr uint64_t stride = kMaxFileBytes + kDataHeader;
  for (unsigned count : {255, 256, 257, 513}) {
    for (bool durable : {false, true}) {
      Owner owner(8u << 20);
      owner.Run({Op::Create, kRoot, "f"});
      for (unsigned i = 0; i < count; ++i)
        owner.Run({Op::PWrite, kRoot, "f", (2 * i + (count & 1)) * kMaxFileBytes, std::string(kMaxFileBytes, 'x')});
      owner.Run({Op::Unlink, kRoot, "f"});
      owner.Run({Op::Create, kRoot, "f", 0, std::string(kMaxFileBytes, 'y')});
      owner.disk.faults.fail_sync = !durable;
      owner.disk.faults.lose_sync = durable;
      Reply ignored;
      CHECK(!owner.Apply({Op::Maintain}, ignored).ok());
      owner.disk.faults = {};
      owner.Reopen();
      auto left = durable ? count - std::min(256u, count) : count;
      for (;;) {
        auto stats = Get(owner);
        CHECK(stats.pending_unlinks == (left ? 1u : 0u));
        CHECK(stats.data_live_bytes == (left + 1) * stride);
        CHECK(owner.Run({Op::Read, kRoot, "f"}).data == std::string(kMaxFileBytes, 'y'));
        if (!left) break;
        owner.Run({Op::Maintain});
        owner.Reopen();
        left -= std::min(256u, left);
      }
    }
  }
}

// Even a few extent keys may touch many cold catalog rows. The last source
// stays reachable across a restart after the first bounded edit.
void ManySourceBlobs() {
  constexpr uint64_t packed = 8 * (kMaxFileBytes + kDataHeader);
  Owner owner(packed);
  owner.Run({Op::Create, kRoot, "runs"});
  for (unsigned i = 0; i < 65; ++i) owner.Run({Op::Append, kRoot, "runs", 0, std::string(8 * kMaxFileBytes, 'r')});
  CHECK(Get(owner).data_segments == 65);
  owner.Run({Op::Unlink, kRoot, "runs"});
  owner.Run({Op::Maintain});
  owner.Reopen();
  CHECK(Get(owner).pending_unlinks == 1 && Get(owner).data_live_bytes == packed);
  owner.Run({Op::Maintain});
  CHECK(!Get(owner).pending_unlinks && !Get(owner).data_live_bytes);
  for (int i = 0; i < 4; ++i) owner.Run({Op::Maintain});
  CHECK(!Get(owner).data_segments && !Get(owner).data_gc_read_bytes);
}

// Pause GC after reading the first window, then queue a file in the next
// window. The fairness turn must not copy it or retire the shared source.
void RetireDuringScan() {
  Owner owner(8u << 20);
  for (unsigned i = 0; i < gc::kReleaseTurns; ++i) {
    auto name = std::to_string(i);
    owner.Run({Op::Create, kRoot, name});
    owner.Run({Op::Truncate, kRoot, name, 3 * (1u << 20)});
  }
  owner.Run({Op::Create, kRoot, "pin"});
  for (int i = 0; i < 3; ++i) owner.Run({Op::Append, kRoot, "pin", 0, std::string(kChunk, 'a' + i)});
  owner.Run({Op::Create, kRoot, "victim"});
  for (int i = 0; i < 5; ++i) owner.Run({Op::Append, kRoot, "victim", 0, std::string(kChunk, 'z')});
  owner.Run({Op::Create, kRoot, "hole", 0, std::string(kMaxFileBytes, 'd')});
  owner.Run({Op::Unlink, kRoot, "hole"});
  OpenToken h;
  CHECK(DecodeHandle(owner.Run({Op::OpenFile, kRoot, "pin"}).data, h));
  owner.Run({Op::Unlink, kRoot, "pin"});
  // An unlinked but open file remains movable and readable.
  owner.Run({Op::Maintain, kRoot, "", 0, "", 1});
  auto moved = Get(owner).data_gc_bytes;
  CHECK(moved == gc::kMaxRecords * kMaxFileBytes);
  for (unsigned i = 0; i < gc::kReleaseTurns; ++i) owner.Run({Op::Unlink, kRoot, std::to_string(i)});
  owner.Run({Op::Unlink, kRoot, "victim"});
  owner.Run({Op::Create, kRoot, "victim", 0, "replacement"});
  for (unsigned i = 0; i < gc::kReleaseTurns; ++i) owner.Run({Op::Maintain});
  auto before = Get(owner);
  CHECK(before.pending_unlinks == 1);
  owner.Run({Op::Maintain});
  auto held = Get(owner);
  CHECK(held.pending_unlinks == 1 && held.data_gc_bytes == moved && held.data_live_bytes == before.data_live_bytes);
  CHECK(held.data_gc_read_bytes > before.data_gc_read_bytes);
  owner.Reopen();
  for (int i = 0; i < 6; ++i) owner.Run({Op::Maintain, kRoot, "", 0, "", 1});
  owner.Reopen();
  CHECK(!Get(owner).pending_unlinks && Get(owner).data_live_bytes == 192 * (kMaxFileBytes + kDataHeader));
  CHECK(owner.Run({Op::Read, kRoot, "victim"}).data == "replacement");
  Request read{Op::PRead, h.inode, "_", 0, "", kChunk};
  read.direct = true;
  read.token = h.token;
  for (unsigned i = 0; i < 3; ++i) {
    read.destination = i * kChunk;
    CHECK(owner.Run(read).data == std::string(kChunk, 'a' + i));
  }
  read.op = Op::CloseFile;
  read.destination = read.limit = 0;
  owner.Run(read);
  CHECK(!Get(owner).data_live_bytes);
}

void UnlinkBacklog() {
  Owner owner;
  // Each file now fits in one edit. Keep a genuine backlog across the
  // reserved cleaner turn, with unrelated whole Blobs ready to unlink.
  constexpr auto count = gc::kReleaseTurns + 4;
  for (unsigned i = 0; i < count; ++i) {
    auto name = std::to_string(i);
    owner.Run({Op::Create, kRoot, name});
    for (unsigned block = 0; block < 5; ++block)
      owner.Run({Op::Append, kRoot, name, 0, std::string(kChunk, char(i + 1))});
    owner.Run({Op::Unlink, kRoot, name});
  }
  CHECK(Get(owner).pending_unlinks == count);
  for (unsigned i = 0; i <= gc::kReleaseTurns; ++i) CHECK(owner.Run({Op::Maintain}).data == "more");
  auto busy = Get(owner);
  CHECK(busy.pending_unlinks == 4 && busy.data_gc_retired + busy.data_gc_pending > 0);
  CHECK(!busy.data_gc_bytes);
  owner.Reopen();
  for (unsigned i = 0; i < 64; ++i) owner.Run({Op::Maintain});
  auto done = Get(owner);
  CHECK(!done.pending_unlinks && !done.data_gc_pending && !done.data_segments);
  for (auto id : owner.disk.data_ids) CHECK(!owner.disk.objects.contains(id));
}
void GrowingVictim() {
  for (unsigned mode = 0; mode < 4; ++mode) {
    Owner owner;
    auto put = [&](std::string name) {
      owner.Run({Op::Create, kRoot, name});
      owner.Run({Op::Append, kRoot, name, 0, std::string(kChunk, 'x')});
    };
    put("a");
    put("b");
    auto victim = owner.disk.data_ids.front();
    owner.Run({Op::Unlink, kRoot, "b"});
    CHECK(owner.Run({Op::Maintain}).data.empty());
    owner.now += 2999;
    owner.Run({Op::Maintain});
    CHECK(!Get(owner).data_gc_read_bytes && owner.disk.objects.contains(victim));
    if (mode == 0) {
      // A subsequent append extends the grace interval. Deleting all
      // survivors must bypass the interval without reading the source.
      put("c");
      owner.now += 5;
      owner.Run({Op::Maintain});
      CHECK(!Get(owner).data_gc_read_bytes);
      owner.Run({Op::Unlink, kRoot, "a"});
      owner.Run({Op::Unlink, kRoot, "c"});
      owner.Run({Op::Maintain});
      CHECK(!Get(owner).data_gc_read_bytes);
    } else {
      if (mode == 1) owner.now += 1;
      if (mode == 2) owner.now = 1;
      owner.Run({Op::Maintain, kRoot, "", 0, "", mode == 3 ? 1u : 0u});
      CHECK(Get(owner).data_gc_bytes == kChunk);
      CHECK(owner.Run({Op::PRead, kRoot, "a", 0, "", kChunk}).data == std::string(kChunk, 'x'));
    }
    CHECK(!owner.disk.objects.contains(victim));
  }
}
void PackingLimits() {
  sdk::internal::Dispatcher dispatch(1);
  const auto generate = [](uint64_t at, uint32_t n, std::string& bytes) {
    CHECK(n && n <= kChunk);
    bytes.assign(n, static_cast<char>('a' + at / kChunk));
    return Status{};
  };
  std::vector<FileSource> inputs;
  for (unsigned n = 0; n < 64; ++n) inputs.push_back({std::to_string(n), 65536, generate});
  std::vector<BatchResult> out(1);
  out.front().data = "unchanged";
  unsigned calls = 0;
  size_t largest = 0;
  auto send = [&](uint16_t shard, Op op, const std::string& wire, Reply& reply) {
    Request r{};
    CHECK(shard == 0 && op == Op::Create && wire.size() <= kMessageBytes && DecodeRequest(wire, r));
    OK(Validate(r, 0, 1));
    CHECK(wire == EncodeRequest(r));
    ++calls;
    size_t bytes = 0;
    for (auto& file : r.batch) {
      BatchResult item;
      item.entry = {file.name, Inode{2} << 16, false, file.data.size()};
      reply.results.push_back(std::move(item));
      bytes += file.data.size();
      for (size_t i = 0; i < file.data.size(); ++i) CHECK(file.data[i] == char('a' + i / kChunk));
    }
    largest = std::max(largest, bytes);
    return Status{};
  };
  for (auto tuning : {IngestOptions{0}, IngestOptions{kChunk - 1}, IngestOptions{kMaxIngestRpcBytes + 1},
                      IngestOptions{kChunk, 0}, IngestOptions{kChunk, kMaxIngestRpcFiles + 1}}) {
    CHECK(dispatch.Ingest(kRoot, 1, inputs, out, send, tuning).code == KYTESTORE_INVALID_ARGUMENT);
    CHECK(!calls && out.size() == 1 && out.front().data == "unchanged");
  }
  for (auto budget : {kChunk, kChunk + 1, 4 * kChunk, kMaxIngestRpcBytes}) {
    calls = 0;
    largest = 0;
    OK(dispatch.Ingest(kRoot, 1, inputs, out, send, {budget}));
    const auto files_per_rpc = budget / 65536;
    CHECK(calls == (inputs.size() + files_per_rpc - 1) / files_per_rpc && largest <= budget);
    CHECK(out.size() == inputs.size());
    for (size_t i = 0; i < out.size(); ++i) CHECK(out[i].status.ok() && out[i].entry.name == inputs[i].name);
  }
  calls = 0;
  OK(dispatch.Ingest(kRoot, 1, inputs, out, send, {kMaxIngestRpcBytes, 3}));
  CHECK(calls == 22);
  // An error on a later pull cannot leave an encoded prefix or disturb a neighbor.
  inputs = {{"ok", kMaxRpcMergeFileSizeUpperLimit, generate},
            {"bad", kChunk + 1,
             [&](uint64_t at, uint32_t n, std::string& b) {
               if (at) return Error(KYTESTORE_IO_ERROR);
               return generate(at, n, b);
             }},
            {"empty", 0, {}},
            {"short", 3, [](uint64_t, uint32_t, std::string& b) {
               b = "xx";
               return Status{};
             }}};
  calls = 0;
  OK(dispatch.Ingest(kRoot, 1, inputs, out, send, {kMaxIngestRpcBytes}, kMaxRpcMergeFileSizeUpperLimit));
  CHECK(calls == 1 && out.size() == 4 && out[0].status.ok() && out[2].status.ok());
  CHECK(out[1].status.code == KYTESTORE_IO_ERROR && out[3].status.code == KYTESTORE_IO_ERROR);
  inputs = {inputs[1], inputs[3]};
  OK(dispatch.Ingest(kRoot, 1, inputs, out, send, {kMaxIngestRpcBytes}, kMaxRpcMergeFileSizeUpperLimit));
  CHECK(calls == 1 && out.size() == 2 && !out[0].status.ok() && !out[1].status.ok());
}

// The per-file RPC limit controls dispatch. A merged file still uses its own
// Data Blob record above the inline limit. Leave space for record headers.
void FourKiBIngest() {
  Owner owner(8u << 20);
  CHECK(owner.config.rpc_merge_filesize_upper_limit == 256u << 10);
  CHECK(owner.config.inlined_filesize_upper_limit == 1024);
  sdk::internal::Dispatcher dispatcher(1);
  std::vector<FileInput> rows;
  for (size_t i = 0; i < 257; ++i) rows.push_back({std::to_string(i), std::string(4096, char(i))});
  std::vector<BatchResult> out;
  std::vector<size_t> sizes;
  auto send = [&](uint16_t shard, Op op, const std::string& wire, Reply& reply) {
    Request req{};
    CHECK(shard == 0 && op == Op::Create && DecodeRequest(wire, req));
    OK(Validate(req, 0, 1));
    sizes.push_back(req.batch.size());
    return owner.Apply(req, reply);
  };
  auto before = Get(owner);
  OK(dispatcher.Ingest(kRoot, 1, Sources(rows), out, send));
  CHECK(sizes == (std::vector<size_t>{256, 1}));
  CHECK(out.size() == rows.size());
  for (const auto& result : out) OK(result.status);
  auto after = Get(owner);
  CHECK(after.data_appends - before.data_appends == 2 && after.data_syncs - before.data_syncs == 2);
  CHECK(after.syncs - before.syncs == 2);
  CHECK(after.data_bytes - before.data_bytes == rows.size() * (4096 + kDataHeader));

  // Both fit the same RPC. Only the file above 1 KiB needs a Data Blob record.
  rows = {{"at-limit", std::string(1024, 'a')}, {"over-limit", std::string(1025, 'b')}};
  sizes.clear();
  OK(dispatcher.Ingest(kRoot, 1, Sources(rows), out, send));
  CHECK(sizes.size() == 1 && sizes.front() == 2);
  CHECK(Get(owner).data_bytes - after.data_bytes == 1025 + kDataHeader);
  owner.Reopen();
  for (auto& file : rows) CHECK(owner.Run({Op::Read, kRoot, file.name}).data == file.data);
  for (size_t i : {0, 128, 255, 256})
    CHECK(owner.Run({Op::Read, kRoot, std::to_string(i)}).data == std::string(4096, char(i)));
}

void Thresholds() {
  // A low threshold can select one final upload below the 256 KiB continuation unit.
  // Conversely a large threshold must still obey a smaller caller-selected window.
  Owner owner;
  sdk::internal::Dispatcher dispatcher(1);
  std::vector<BatchResult> out;
  for (unsigned round = 0; round < 2; ++round) {
    auto limit = round ? kMaxRpcMergeFileSizeUpperLimit : kMaxFileBytes;
    auto cut = std::min(limit, kChunk);
    std::string suffix = std::to_string(round);
    std::vector<FileInput> rows{{"exact" + suffix, std::string(cut, 'x')},
                                {"above" + suffix, std::string(cut + 1, 'y')},
                                {"empty" + suffix, ""}};
    unsigned bulk = 0, uploads = 0;
    auto send = [&](uint16_t, Op op, const std::string& wire, Reply& reply) {
      Request req{};
      CHECK(DecodeRequest(wire, req));
      OK(Validate(req, 0, 1));
      if (op == Op::Create) {
        ++bulk;
        for (const auto& item : req.batch) CHECK(item.data.size() <= cut);
      } else {
        ++uploads;
        CHECK(op == Op::Ingest && req.name == rows[1].name && req.data.size() <= kChunk);
      }
      return owner.Apply(req, reply);
    };
    OK(dispatcher.Ingest(kRoot, 1, Sources(rows), out, send, {kChunk}, limit));
    CHECK(bulk >= 1 && uploads == 1 + round && out.size() == 3);
    owner.Reopen();
    for (size_t i = 0; i < rows.size(); ++i) {
      OK(out[i].status);
      for (size_t off = 0; off < rows[i].data.size(); off += kChunk)
        CHECK(owner.Run({Op::PRead, kRoot, rows[i].name, off, "", kChunk}).data == rows[i].data.substr(off, kChunk));
    }
  }
}

void SharedAdmission() {
  sdk::internal::Dispatcher dispatcher(4, OneWorker());
  std::vector<FileInput> rows;
  for (unsigned i = 0; i < 20; ++i) rows.push_back({std::to_string(i), std::string(8192, char(i))});
  std::vector<BatchResult> out(1);
  out[0].data = "untouched";
  auto caller = std::this_thread::get_id();
  unsigned calls = 0;
  auto send = [&](uint16_t, Op op, const std::string& wire, Reply& reply) {
    CHECK(std::this_thread::get_id() == caller && op == Op::Create);
    ++calls;
    Request r{};
    CHECK(DecodePeerRequest(wire, r) && r.batch.size() == 2);
    reply.results.resize(2);
    for (auto& result : reply.results) result.entry = {"", Inode{2} << 16, false, 8192};
    return Status{};
  };
  for (bool allow : {false, true}) {
    unsigned requests = 0;
    auto reserve = [&](uint64_t payload) {
      CHECK(payload == 16384);
      return ++requests == 1 && allow;
    };
    auto status = dispatcher.Ingest(kRoot, 1, Sources(rows), out, send, {kMaxIngestRpcBytes, 2},
                                    kDefaultRpcMergeFileSizeUpperLimit, kUploadBytes, reserve);
    if (!allow) {
      CHECK(status.code == KYTESTORE_BUSY && !calls && requests == 1 && out.size() == 1 && out[0].data == "untouched");
    } else {
      OK(status);
      CHECK(calls == 10 && requests == 2 && out.size() == rows.size());
      for (auto& item : out) OK(item.status);
    }
  }
}

void BorrowedInputs() {
  Owner owner;
  Job first, second;
  uint32_t mutations = 0;
  std::string expected(11943, 'a');
  expected[19] = 0;
  {
    Request r{Op::Create};
    r.batch = {{"payload", expected}, {"empty", ""}};
    auto a = EncodeRequest(r);
    r.batch = {{"tiny", "hello"}};
    auto b = EncodeRequest(r);
    CHECK(DecodePeerRequest(a, first.request) && DecodePeerRequest(b, second.request));
    CHECK(first.request.batch.front().data.empty() && first.request.batch.front().Bytes() == expected);
    CHECK(EncodeRequest(first.request) == a && EncodeRequest(second.request) == b);
    std::array<Job*, 2> jobs{&first, &second};
    CHECK(CompatiblePrefix(jobs) == 2);
    OK(ApplyGroup(*owner.fs, jobs, mutations));
    CHECK(mutations == 3 && first.reply.results[0].entry.size == expected.size());
    // Staging must have copied all retained bytes before either Peer frame is released.
    a.assign(a.size(), 'z');
    b.assign(b.size(), 'z');
  }
  OK(owner.fs->Commit(mutations));
  owner.Reopen();
  CHECK(owner.Run({Op::PRead, kRoot, "payload", 0, "", kChunk}).data == expected);
  CHECK(owner.Run({Op::Read, kRoot, "tiny"}).data == "hello");
  CHECK(owner.Run({Op::Read, kRoot, "empty"}).data.empty());
}

void LocalChanges() {
  // Replace a regular file between plan and read. A stale path must not silently ingest new bytes.
  char tmp[] = "/tmp/neofs-input-XXXXXX";
  CHECK(mkdtemp(tmp));
  std::string root(tmp);
  std::vector<std::string> paths{root + "/a", root + "/b", root + "/c"};
  for (auto& p : paths) {
    std::ofstream file(p);
    file << "test";
    CHECK(file.good());
  }
  std::vector<sdk::internal::LocalFile> local;
  OK(sdk::internal::InspectLocal(paths, local));
  CHECK(truncate(paths[0].c_str(), 1) == 0);
  CHECK(rename(paths[2].c_str(), paths[1].c_str()) == 0);
  CHECK(mkfifo(paths[2].c_str(), 0600) == 0);
  sdk::internal::Dispatcher dispatcher(1);
  std::vector<BatchResult> out;
  auto reject = [](uint16_t, Op, const std::string&, Reply&) {
    CHECK(false);
    return Status{};
  };
  OK(dispatcher.Ingest(kRoot, 1, local, out, reject));
  CHECK(out.size() == 3);
  for (auto& row : out) CHECK(row.status.code == KYTESTORE_IO_ERROR);
  for (auto& p : paths) CHECK(unlink(p.c_str()) == 0);
  CHECK(rmdir(root.c_str()) == 0);
}

void IngestGroupLimits() {
  Job a, b, tiny, other;
  a.request.op = b.request.op = tiny.request.op = Op::Create;
  a.request.batch.resize(kCreateItems);
  b.request.batch.resize(kCreateItems);
  tiny.request.batch.resize(1);
  const Config defaults;
  GroupPolicy groups(defaults.commit_items, defaults.commit_bytes);
  std::deque<Job*> queue{&a, &b, &tiny};
  CHECK(groups.Count(queue) == 2);
  CHECK(GroupPolicy(kMaxBatch).Count(queue) == 1);
  CHECK(GroupPolicy(kMaxCommitItems).Count(queue) == 3);
  std::array<Job*, 2> admitted{&a, &b};
  CHECK(CompatiblePrefix(admitted) == 1);  // Preserve independent request validation and rollback.
  b.request.parent = 65536;
  CHECK(groups.Count(queue) == 1);
  b.request.parent = kRoot;
  for (auto op : {Op::Read, Op::Maintain, Op::Write, Op::Ingest}) {
    other.request.op = op;
    CHECK(groups.Count({&a, &other, &b}) == 1);
  }
  other.request.op = Op::Create;
  CHECK(groups.Count({&a, &other, &b}) == 1);
  a.request.op = b.request.op = Op::Write;
  a.request.batch.resize(kMaxBatch);
  b.request.batch.resize(kMaxBatch);
  CHECK(groups.Count({&a, &b, &a}) == 2);
  a.request.op = b.request.op = Op::Create;
  for (auto& item : a.request.batch) item.data.resize(4096);
  for (auto& item : b.request.batch) item.data.resize(4096);
  CHECK(GroupPolicy(kMaxCommitItems, 2 * kMaxBatch * 4096 - 1).Count({&a, &b}) == 1);
  CHECK(GroupPolicy(kMaxCommitItems, 2 * kMaxBatch * 4096).Count({&a, &b}) == 2);
}

void GroupBytes() {
  Job a, b;
  a.request = {Op::Create};
  a.request.batch.push_back({"a", std::string(kChunk, 'a')});
  b.request = {Op::Create, kRoot, "b", 0, "b"};
  std::array<Job*, 2> group{&a, &b};
  CHECK(CompatiblePrefix(group) == 2);
  CHECK(GroupPolicy(kMaxBatch, kChunk).Count({&a, &b}) == 1);
  CHECK(GroupPolicy(kMaxBatch, kChunk + 1).Count({&a, &b}) == 2);
  a.request.batch.clear();
  for (unsigned i = 0; i < kCreateBytes / kMaxRpcMergeFileSizeUpperLimit; ++i)
    a.request.batch.push_back({std::to_string(i), std::string(kMaxRpcMergeFileSizeUpperLimit, 'x')});
  CHECK(CompatiblePrefix(group) == 1);
  std::deque<Job*> queue{&a, &b};
  CHECK(GroupPolicy().Count(queue) == 1);
}
}  // namespace
}  // namespace neofs::test
int main() {
  using namespace neofs::test;
  HiddenAndAtomic();
  RaceAndExpire();
  LostFinalReply();
  UploadLimits();
  PackedTransfer();
  MixedDispatch();
  WholeRuns();
  FragmentedRetirement();
  ManySourceBlobs();
  RetireDuringScan();
  UnlinkBacklog();
  GrowingVictim();
  GroupBytes();
  IngestGroupLimits();
  PackingLimits();
  FourKiBIngest();
  Thresholds();
  LocalChanges();
  BorrowedInputs();
  SharedAdmission();
  LargeUnlink();
  PartialVictims();
}
