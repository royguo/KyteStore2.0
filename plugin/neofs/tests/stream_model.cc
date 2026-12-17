// Reproducible logical I/O counters for long sequential files and fragmented
// GC sources. Wall times include the in-process backend and byte verification.
#include <array>
#include <chrono>
#include <random>

#include "chaos/restart.h"
#include "index/filesystem.h"
#include "memory.h"

namespace neofs::test {
namespace {
using Clock = std::chrono::steady_clock;
static void OwnerRefresh() {
  using namespace std::chrono_literals;
  Clock::time_point t{};
  auto now = [&] { return t; };
  auto pause = [&](auto delay) { t += delay; };
  auto unavailable = [] { return Error(KYTESTORE_UNAVAILABLE); };
  // NM starts just after the previous heartbeat. A fixed two-second wait loses this race.
  OK(WaitForOwner([&] { return t.time_since_epoch() < 3s ? unavailable() : Status{}; }, now, pause));
  CHECK(t.time_since_epoch() == 3s);
  CHECK(WaitForOwner([] { return Error(KYTESTORE_PROTOCOL_ERROR); }, now, pause).code == KYTESTORE_PROTOCOL_ERROR);
  CHECK(t.time_since_epoch() == 3s);
  CHECK(WaitForOwner(unavailable, now, pause).code == KYTESTORE_UNAVAILABLE);
  CHECK(t.time_since_epoch() == 12s);
}
uint64_t Elapsed(Clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
}
// One stable file is adjacent to a succession of disposable ranges.
// Force each collection to remove the effect of the 3 second grace interval.
void Survivor() {
  Memory disk;
  Config c;
  c.capacity = 1u << 20;
  c.verify_on_open = true;
  auto fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  auto run = [&](Request r) {
    Reply reply;
    fs->Attach(r);
    OK(fs->Apply(r, reply));
    if (Mutates(r.op)) OK(fs->Commit(1));
    return reply;
  };
  auto put = [&](std::string name, char fill) {
    run({Op::Create, kRoot, name});
    run({Op::Append, kRoot, name, 0, std::string(kMaxRangeBytes, fill)});
  };
  put("anchor", 'a');
  for (unsigned i = 0; i < 12; ++i) {
    put("temp", char(i));
    CHECK(run({Op::PRead, kRoot, "temp", 0, "", kMaxRangeBytes}).data == std::string(kMaxRangeBytes, char(i)));
    run({Op::Unlink, kRoot, "temp"});
    run({Op::Maintain, kRoot, "", 0, "", 1});
    CHECK(run({Op::PRead, kRoot, "anchor", 0, "", kMaxRangeBytes}).data == std::string(kMaxRangeBytes, 'a'));
  }
  auto s = fs->Counters();
  CHECK(s.data_gc_retired == 12);
  CHECK(s.data_gc_bytes == kMaxRangeBytes);
  CHECK(s.data_gc_read_bytes == kMaxRangeBytes + kDataHeader * (kMaxRangeBytes / kMaxFileBytes));
  std::printf("survivor_rounds=12 copied=%lu scanned=%lu fetched=%lu retired=%lu\n", s.data_gc_bytes, s.data_gc_scanned,
              s.data_gc_read_bytes, s.data_gc_retired);
  fs.reset();
  fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  CHECK(run({Op::PRead, kRoot, "anchor", 0, "", kMaxRangeBytes}).data == std::string(kMaxRangeBytes, 'a'));
  run({Op::Unlink, kRoot, "anchor"});
  run({Op::Maintain});
  for (auto id : disk.data_ids) CHECK(!disk.objects.contains(id));
}
// Delete alternating files in a permuted order. Restarting before the
// first GC step rules out any benefit from a process-local range index.
void Fragmented() {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  c.cache_pages = 0;
  auto fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  auto run = [&](Request r) {
    Reply reply;
    fs->Attach(r);
    OK(fs->Apply(r, reply));
    if (Mutates(r.op)) OK(fs->Commit(1));
    return reply;
  };
  constexpr uint64_t size = 64u << 10;
  constexpr unsigned count = 128;
  for (unsigned i = 0; i < count; ++i) {
    run({Op::Create, kRoot, std::to_string(i)});
    run({Op::Append, kRoot, std::to_string(i), 0, std::string(size, char(i))});
  }
  for (unsigned i = 0; i < count; i += 2) run({Op::Unlink, kRoot, std::to_string((i * 37) % count)});
  fs.reset();
  fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  for (unsigned i = 0; i < count && !fs->Counters().data_gc_retired; ++i) run({Op::Maintain, kRoot, "", 0, "", 1});
  auto stats = fs->Counters();
  CHECK(stats.data_gc_retired == 1 && stats.data_gc_bytes == count / 2 * size);
  CHECK(stats.data_gc_read_bytes == count / 2 * (size + size / kMaxFileBytes * kDataHeader));
  fs.reset();
  fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  for (unsigned i = 1; i < count; i += 2)
    CHECK(run({Op::PRead, kRoot, std::to_string(i), 0, "", size}).data == std::string(size, char(i)));
}
void Measure(unsigned chunks, bool cold, unsigned probes) {
  Memory disk;
  Config c;
  c.verify_on_open = true;
  c.cache_pages = cold ? 0 : 8192;
  c.capacity = 128u << 20;
  auto fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  auto run = [&](Request r) {
    Reply out;
    fs->Attach(r);
    OK(fs->Apply(r, out));
    if (Mutates(r.op)) OK(fs->Commit(1));
    return out;
  };
  auto load = [&](unsigned n, unsigned chunk) {
    return std::string(kMaxRangeBytes, static_cast<char>(n * 37 + chunk));
  };
  auto start = Clock::now();
  for (unsigned n = 0; n < 4; ++n) {
    run({Op::Create, kRoot, std::to_string(n)});
    for (unsigned i = 0; i < chunks; ++i) {
      auto reply = run({Op::Append, kRoot, std::to_string(n), 0, load(n, i)});
      Decoder d(reply.data);
      CHECK(d.U64() == i * kMaxRangeBytes && d.Done());
    }
  }
  auto ingest_us = Elapsed(start);
  auto ingest_meta = fs->Counters().appended_bytes;
  auto read = [&](unsigned n) {
    for (unsigned i = 0; i < chunks; ++i)
      CHECK(run({Op::PRead, kRoot, std::to_string(n), kMaxRangeBytes * i, "", kMaxRangeBytes}).data == load(n, i));
  };
  start = Clock::now();
  for (unsigned n = 0; n < 4; ++n) read(n);
  auto read_us = Elapsed(start);
  if (probes) {
    // Same offsets for one serial lookup and for each 16-way FIFO gather.
    // Run just before deletion so all extents still exist.
    for (unsigned size : {1u, 16u}) {
      std::mt19937 rng(6109);
      auto before = fs->Counters();
      auto begin = Clock::now();
      auto actual = 0u;
      for (unsigned j = 0; j < probes; j += size) {
        std::array<Request, 16> requests;
        std::array<const Request*, 16> jobs;
        std::array<char, 16> fill;
        for (unsigned i = 0; i < size; ++i) {
          unsigned n = rng() % 4, part = rng() % chunks;
          fill[i] = static_cast<char>(37 * n + part);
          uint64_t p = part * kMaxRangeBytes + (rng() % (kMaxRangeBytes / 4096)) * 4096;
          requests[i] = {Op::PRead, kRoot, std::to_string(n), p, "", 4096};
          jobs[i] = &requests[i];
        }
        if (size == 1) {
          CHECK(run(requests[0]).data == std::string(4096, fill[0]));
        } else {
          Reply group;
          OK(fs->ReadGroup({jobs.data(), size}, group));
          CHECK(group.results.size() == size);
          for (unsigned i = 0; i < size; ++i) {
            OK(group.results[i].status);
            CHECK(group.results[i].data == std::string(4096, fill[i]));
          }
        }
        actual += size;
      }
      auto usec = Elapsed(begin);
      auto after = fs->Counters();
      std::printf("random_4k=%u cold=%u group=%u us=%lu page_reads=%lu content_ranges=%lu hits=%lu\n", actual,
                  unsigned(cold), size, usec, after.page_reads - before.page_reads,
                  after.content_ranges - before.content_ranges, after.content_hits - before.content_hits);
    }
  }
  start = Clock::now();
  for (unsigned n : {1u, 2u}) run({Op::Unlink, kRoot, std::to_string(n)});
  auto erase_us = Elapsed(start);
  fs.reset();
  fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  const auto begin = fs->Counters();
  auto physical = disk.faults.read_bytes;
  start = Clock::now();
  unsigned steps = 0;
  while (!fs->Counters().data_gc_retired) {
    CHECK(++steps < chunks * 12 + 20);
    run({Op::Maintain, kRoot, "", 0, "", 1});
  }
  auto gc_us = Elapsed(start);
  const auto end = fs->Counters();
  auto physical_bytes = disk.faults.read_bytes - physical;
  CHECK(end.data_gc_bytes == uint64_t{chunks} * kMaxRangeBytes * 2);
  CHECK(!disk.objects.contains(disk.data_ids.at(0)));
  fs.reset();
  fs = std::make_unique<FileSystem>(c, disk);
  OK(fs->Open());
  read(0);
  read(3);
  std::printf(
      "chunks=%u cold=%u ingest_us=%lu meta_bytes=%lu read_us=%lu erase_us=%lu gc_us=%lu "
      "gc_steps=%u gc_backend_read=%lu gc_scan=%lu gc_copy=%lu gc_syncs=%lu gc_meta=%lu\n",
      chunks, unsigned(cold), ingest_us, ingest_meta, read_us, erase_us, gc_us, steps, physical_bytes,
      end.data_gc_scanned, end.data_gc_bytes, end.syncs - begin.syncs, end.appended_bytes - begin.appended_bytes);
}
}  // namespace
}  // namespace neofs::test
int main(int argc, char**) {
  neofs::test::OwnerRefresh();
  neofs::test::Survivor();
  neofs::test::Fragmented();
  for (bool cold : {false, true}) neofs::test::Measure(argc > 1 ? 32 : 3, cold, argc > 2 ? 2048 : 0);
}
