// A remote producer pauses at an acknowledged chunk boundary. The harness can
// kill the producer or restart its owner without injecting a test RPC.
#include <poll.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <random>
#include <thread>

#include "../check.h"
#include "format/records.h"
#include "restart.h"

namespace neofs::test {
namespace {
constexpr uint64_t kSize = (4u << 20) + 17;
constexpr char kAnchor[] = "anchor";
constexpr char kOrphan[] = "abandoned";
using Clock = std::chrono::steady_clock;

std::string Pattern(unsigned id, uint64_t pos, uint32_t n) {
  std::string data(n, '\0');
  for (unsigned i = 0; i < n; ++i) {
    const auto x = pos + i;
    data[i] = static_cast<char>(id * 37u + x + (x >> 8) + (x >> 16) * 23 + (x >> 20) * 47);
  }
  return data;
}
static void WaitForRoute(Client& sdk, uint16_t shard) {
  Stats stats;
  OK(WaitForOwner([&] { return sdk.GetStats(shard, stats); }, Clock::now,
                  [](auto delay) { std::this_thread::sleep_for(delay); }));
}
void Missing(Client& sdk, const std::string& name) {
  Entry e;
  CHECK(sdk.Stat("/", name, e).code == KYTESTORE_NOT_FOUND);
}
void Verify(Client& sdk, const std::string& name, unsigned id, uint64_t size, FileHandle* handle = nullptr) {
  std::string out;
  for (uint64_t p = 0; p <= size; p += kMaxRangeBytes) {
    if (handle) {
      auto read = sdk.PReadAsync(*handle, p, kMaxRangeBytes).get();
      OK(read.status);
      out = std::move(read.data);
    } else {
      OK(sdk.PRead("/", name, p, kMaxRangeBytes, out));
    }
    CHECK(out == Pattern(id, p, std::min<uint64_t>(size - p, kMaxRangeBytes)));
  }
}
void Pause(Client& sdk, const std::string& name) {
  uint16_t shard;
  OK(sdk.ShardFor("/", name, shard));
  FileSource src{name, kSize, [&](uint64_t p, uint32_t n, std::string& out) {
                   if (p == (2u << 20)) {
                     Missing(sdk, name);
                     std::printf("paused %u\n", shard);
                     std::fflush(stdout);
                     CHECK(std::getchar() == '\n');
                     WaitForRoute(sdk, shard);
                     Missing(sdk, name);
                   }
                   out = Pattern(0, p, n);
                   return Status{};
                 }};
  std::vector<BatchResult> result;
  // Force a confirmed prefix before the producer is paused at 2 MiB.
  OK(sdk.IngestFiles("/", {src}, result, {.rpc_buffer_bytes = 1u << 20}));
  CHECK(result.size() == 1);
  OK(result.front().status);
  CHECK(name == kAnchor);
  Verify(sdk, name, 0, kSize);
}
// Drop the owner while multiple sources on the same shard are active.
// Reconcile every name after fencing, then retry only the missing items.
void Interrupt(Client& sdk) {
  std::vector<FileSource> sources;
  bool injecting = true;
  for (unsigned n = 0; sources.size() < 8; ++n) {
    auto name = "flight-" + std::to_string(n);
    uint16_t shard;
    OK(sdk.ShardFor("/", name, shard));
    if (shard != 1) continue;
    unsigned index = sources.size();
    auto size = index == 0 ? (2u << 20) + 1 : ((1u + index) << 20) + 13;
    sources.push_back({name, size, [&, index](uint64_t p, uint32_t count, std::string& out) {
                         if (injecting && !index && p == (2u << 20)) {
                           std::printf("paused 1\n");
                           std::fflush(stdout);
                           CHECK(std::getchar() == '\n');
                         }
                         out = Pattern(index + 100, p, count);
                         return Status{};
                       }});
  }
  std::vector<BatchResult> results;
  auto failed = sdk.IngestFiles("/", sources, results, {.rpc_buffer_bytes = 1u << 20});
  CHECK(!failed.ok() && results.size() == sources.size());
  CHECK(std::getchar() == '\n');  // The replacement has recovered the fenced head.
  WaitForRoute(sdk, 1);
  injecting = false;
  std::vector<FileSource> missing;
  unsigned unknown = 0, confirmed = 0;
  for (unsigned i = 0; i < sources.size(); ++i) {
    auto& src = sources[i];
    auto& result = results[i];
    auto code = result.status.code;
    CHECK(result.status.ok() || code == KYTESTORE_OUTCOME_UNKNOWN || code == KYTESTORE_UNAVAILABLE ||
          code == KYTESTORE_IO_ERROR || code == KYTESTORE_BUSY || code == KYTESTORE_CLOSED ||
          code == KYTESTORE_IO_TIMEOUT || code == KYTESTORE_DEADLINE_EXCEEDED);
    unknown += code == KYTESTORE_OUTCOME_UNKNOWN;
    confirmed += result.status.ok();
    Entry entry;
    auto lookup = sdk.Stat("/", src.name, entry);
    if (lookup.code == KYTESTORE_NOT_FOUND) {
      CHECK(!result.status.ok());
      missing.push_back(src);
    } else {
      OK(lookup);
      CHECK(entry.size == src.size);
      if (result.status.ok()) CHECK(entry.inode == result.entry.inode);
      Verify(sdk, src.name, i + 100, src.size);
    }
  }
  CHECK(!missing.empty());
  OK(sdk.IngestFiles("/", missing, results));
  CHECK(results.size() == missing.size());
  for (auto& item : results) OK(item.status);
  for (unsigned i = 0; i < sources.size(); ++i) {
    Verify(sdk, sources[i].name, i + 100, sources[i].size);
    OK(sdk.Unlink("/", sources[i].name));
  }
  std::printf("reconciled %zu %u %u %zu\n", sources.size(), confirmed, unknown, missing.size());
}
void Mixed(Client& sdk, unsigned rounds) {
  std::atomic<bool> done{false};
  std::atomic<uint64_t> reads = 0;
  uint64_t checked_ranges = 0;
  std::thread batch_reader([&] {
    std::mt19937 rng(7534);
    while (!done.load()) {
      std::vector<RangeInput> input;
      for (unsigned i = 0; i < 31; ++i) input.push_back({kAnchor, rng() % kSize, 4096});
      input.push_back(input.front());
      input.push_back({kOrphan, 0, 4096});
      auto read = sdk.MultiPReadAsync("/", input).get();
      OK(read.status);
      const auto& out = read.rows;
      CHECK(out.size() == input.size() && out.back().status.code == KYTESTORE_NOT_FOUND);
      for (unsigned i = 0; i < 32; ++i) {
        OK(out[i].status);
        auto p = input[i].offset;
        CHECK(out[i].entry.size == kSize && out[i].data == Pattern(0, p, std::min<uint64_t>(4096, kSize - p)));
      }
      checked_ranges += 32;
    }
  });
  std::array<std::thread, 2> readers;
  for (unsigned i = 0; i < readers.size(); ++i)
    readers[i] = std::thread([&, i] {
      std::mt19937 rand(103 + i);
      std::string out;
      while (!done.load()) {
        auto p = rand() % kSize;
        const uint32_t n = i ? 4096 : kMaxRangeBytes;
        OK(sdk.PRead("/", kAnchor, p, n, out));
        CHECK(out == Pattern(0, p, std::min<uint64_t>(n, kSize - p)));
        ++reads;
      }
    });
  uint64_t total = 0;
  constexpr uint32_t sizes[] = {1024, 32768, 262157, 2097159, 1048581, 321, 4194304};
  for (unsigned r = 0; r < rounds; ++r) {
    std::vector<FileSource> src;
    std::vector<std::string> names;
    for (unsigned i = 0; i < std::size(sizes); ++i) {
      auto id = r * std::size(sizes) + i + 1;
      names.push_back("temp-" + std::to_string(i));
      src.push_back({names.back(), sizes[i], [id](uint64_t p, uint32_t n, std::string& out) {
                       out = Pattern(id, p, n);
                       return Status{};
                     }});
      total += sizes[i];
    }
    std::vector<BatchResult> result;
    OK(sdk.IngestFiles("/", src, result));
    CHECK(result.size() == src.size());
    for (unsigned i = 0; i < src.size(); ++i) {
      OK(result[i].status);
      CHECK(result[i].entry.size == sizes[i]);
      Verify(sdk, names[i], r * std::size(sizes) + i + 1, sizes[i]);
    }
    FileHandle h, reader;
    OK(sdk.OpenFile("/", names[3], h));
    // This large inode has only a volatile pin. Force the last unlink to
    // protect it while the reaper and cleaner process its neighbors.
    OK(sdk.OpenFile("/", names[4], reader, {.access = FileAccess::kReadOnly}));
    OK(sdk.UnlinkMany("/", names, result));
    CHECK(result.size() == src.size());
    for (auto& row : result) OK(row.status);
    Entry replacement;
    OK(sdk.CreateFile("/", names[4], replacement, "new"));
    CHECK(replacement.inode != reader.inode);
    const auto id = r * std::size(sizes) + 4;
    Verify(sdk, names[3], id, sizes[3], &h);
    FileInfo info;
    OK(sdk.FStat(h, info));
    CHECK(info.inode == h.inode && info.size == sizes[3]);
    uint64_t pos;
    OK(sdk.Seek(h, -31, SeekWhence::kEnd, pos));
    std::string tail;
    OK(sdk.Read(h, 64, tail));
    CHECK(tail == Pattern(id, sizes[3] - 31, 31));
    OK(sdk.Tell(h, pos));
    CHECK(pos == sizes[3]);
    // The inode is still open after unlink. Exercise overlapping updates
    // across a block boundary while other clients read and GC can run.
    const WriteRange edits[]{{4095, "abc"}, {4096, "xy"}, {sizes[3] - 1, "!"}};
    OK(sdk.MultiPWrite(h, edits));
    FileHandle retained;
    OK(sdk.Dup(h, retained));
    OK(sdk.CloseFile(h));
    OK(sdk.Seek(retained, 4095, SeekWhence::kData, pos));
    CHECK(pos == 4095);
    OK(sdk.Seek(retained, 0, SeekWhence::kHole, pos));
    CHECK(pos == sizes[3]);
    std::array<char, 5> bytes{};
    const iovec parts[]{{bytes.data(), 1}, {bytes.data() + 1, 4}};
    uint32_t n;
    OK(sdk.PReadV(retained, 4094, parts, n));
    CHECK(n == 5 && std::string(bytes.data(), n) == Pattern(id, 4094, 1) + "axy" + Pattern(id, 4098, 1));
    OK(sdk.Seek(retained, -2, SeekWhence::kEnd, pos));
    OK(sdk.ReadV(retained, parts, n));
    CHECK(n == 2 && std::string(bytes.data(), n) == Pattern(id, sizes[3] - 2, 1) + "!" && bytes[2] == 'x');
    OK(sdk.FSync(retained));
    OK(sdk.CloseFile(retained));
    OK(sdk.FStat(reader, info));
    CHECK(info.inode == reader.inode && !info.nlink && info.size == sizes[4]);
    Verify(sdk, names[4], id + 1, sizes[4], &reader);
    OK(sdk.CloseFile(reader));
    CHECK(sdk.PReadAsync(reader, 0, 1).get().status.code == KYTESTORE_CLOSED);
    std::string current;
    OK(sdk.ReadFile("/", names[4], current));
    CHECK(current == "new");
    OK(sdk.Unlink("/", names[4]));
  }
  done = true;
  for (auto& t : readers) t.join();
  batch_reader.join();
  CHECK(reads > 0 && checked_ranges > 0);
  std::printf("range-checks %lu\n", checked_ranges);
  std::printf("mix %lu %lu\n", total, reads.load());
}
constexpr char kRetire[] = "retire";
constexpr char kAlias[] = "retire-alias";
constexpr char kSurvivor[] = "surviving-link";

// Sparse writes deliberately prevent coalescing. Hold the last handle across
// unlink and name reuse. Stop the owner only after a *partial* committed edit.
void InterruptReap(Client& sdk) {
  constexpr uint64_t runs = 4096;
  constexpr uint64_t stride = 2 * kMaxFileBytes;
  const std::string block(kMaxFileBytes, 'v');
  uint16_t shard;
  OK(sdk.ShardFor("/", kRetire, shard));
  Entry old, replacement;
  OK(sdk.CreateFile("/", kRetire, old));
  FileHandle h;
  OK(sdk.OpenFile("/", kRetire, h));
  for (uint64_t base = 0; base < runs; base += kMaxBatch) {
    std::array<WriteRange, kMaxBatch> writes;
    for (size_t i = 0; i < writes.size(); ++i) writes[i] = {(base + i) * stride, block};
    OK(sdk.MultiPWrite(h, writes));
  }
  OK(sdk.FSync(h));
  OK(sdk.Link("/", kAnchor, "/", kSurvivor));
  OK(sdk.Link("/", kRetire, "/", kAlias));
  OK(sdk.Unlink("/", kRetire));
  OK(sdk.CreateFile("/", kRetire, replacement, Pattern(7, 0, kMaxFileBytes)));
  CHECK(replacement.inode != old.inode);
  OK(sdk.Unlink("/", kAlias));
  std::string out;
  OK(sdk.PRead(h, (runs - 1) * stride, kMaxFileBytes, out));
  CHECK(out == block);
  Stats before;
  OK(sdk.GetStats(shard, before));
  CHECK(!before.pending_unlinks);
  OK(sdk.CloseFile(h));
  const auto deadline = Clock::now() + std::chrono::seconds(30);
  while (Clock::now() < deadline) {
    Stats current;
    OK(sdk.GetStats(shard, current));
    if (current.pending_unlinks == 1 && current.data_live_bytes < before.data_live_bytes) {
      const auto released = before.data_live_bytes - current.data_live_bytes;
      CHECK(released < runs * (kMaxFileBytes + kDataHeader));
      std::printf("paused %u %lu\n", shard, released);
      std::fflush(stdout);
      // A missed crash is a failed test. No client mutation can finish GC.
      std::getchar();
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  CHECK(false);
}

void CheckSurvivors(Client& sdk) {
  Missing(sdk, kAlias);
  Entry anchor, link;
  OK(sdk.Stat("/", kAnchor, anchor));
  OK(sdk.Stat("/", kSurvivor, link));
  CHECK(anchor.inode == link.inode && anchor.nlink == 2 && link.nlink == 2);
  Verify(sdk, kSurvivor, 0, kSize);
  Verify(sdk, kRetire, 7, kMaxFileBytes);
}

void VerifySurvivors(Client& sdk) {
  CheckSurvivors(sdk);
  // Keep both sentinels alive until the former owner's queue has drained.
  const auto deadline = Clock::now() + std::chrono::seconds(30);
  for (uint16_t shard : {0, 1}) {
    for (;;) {
      Stats s;
      OK(sdk.GetStats(shard, s));
      if (!s.pending_unlinks) break;
      CHECK(Clock::now() < deadline);
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }
  CheckSurvivors(sdk);
  OK(sdk.Unlink("/", kSurvivor));
  OK(sdk.Unlink("/", kRetire));
}

// One sealed, replicated Data Blob. Truncating on a record boundary
// leaves the surviving half on its original physical addresses.
void SparseBlob(Client& sdk, std::string_view mode) {
  constexpr uint64_t keep = 16u << 20;
  constexpr auto kept = (keep / kMaxFileBytes) * (kMaxFileBytes + kDataHeader);
  constexpr unsigned seed = 24;
  constexpr auto name = "discard-target";
  uint16_t shard;
  OK(sdk.ShardFor("/", name, shard));
  Stats s;
  if (mode == "discard-seed") {
    FileSource file{name, 2 * keep, [](uint64_t p, uint32_t n, std::string& out) {
                      out = Pattern(seed, p, n);
                      return Status{};
                    }};
    std::vector<BatchResult> results;
    OK(sdk.IngestFiles("/", {file}, results));
    CHECK(results.size() == 1);
    OK(results[0].status);
    OK(sdk.GetStats(shard, s));
    CHECK(s.data_segments == 1 && s.data_live_bytes == 2 * kept);
    Verify(sdk, name, seed, 2 * keep);
    // Keep the SDK alive until the driver kills the producer. A normal
    // destructor releases its Data Blob and eliminates the grant window.
    std::puts("seeded");
    std::fflush(stdout);
    pollfd stop{0, POLLIN, 0};
    CHECK(poll(&stop, 1, 30000) > 0);
    return;
  }
  if (mode == "discard-watch") {
    // Keep a different SDK's pre-truncate handle hot at the exact boundary
    // until the driver has observed the final CS trim guard close.
    FileHandle h;
    OK(sdk.OpenFile("/", name, h));
    const auto offset = keep - kMaxFileBytes;
    auto expected = Pattern(seed, offset, kMaxFileBytes);
    unsigned reads = 0;
    pollfd stop{0, POLLIN, 0};
    for (;;) {
      std::string data;
      OK(sdk.PRead(h, offset, kMaxFileBytes, data));
      CHECK(data == expected);
      if (!reads++) {
        std::puts("watching");
        std::fflush(stdout);
      }
      int ready = poll(&stop, 1, 5);
      CHECK(ready >= 0);
      if (ready) break;
    }
    OK(sdk.CloseFile(h));
    std::printf("verified %u\n", reads);
    return;
  }
  if (mode == "discard-cut") {
    FileHandle h;
    OK(sdk.OpenFile("/", name, h));
    Verify(sdk, name, seed, 2 * keep, &h);
    OK(sdk.Truncate("/", name, keep));
    auto deadline = Clock::now() + std::chrono::seconds(95);
    for (;;) {
      OK(sdk.GetStats(shard, s));
      CHECK(!s.data_gc_bytes && !s.data_gc_read_bytes && s.data_live_bytes == kept);
      if (s.data_storage_bytes == kept) break;
      CHECK(Clock::now() < deadline);
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    Verify(sdk, name, seed, keep, &h);
    OK(sdk.CloseFile(h));
  }
  OK(sdk.GetStats(shard, s));
  CHECK(s.data_segments == 1 && s.data_live_bytes == kept && s.data_storage_bytes == kept);
  Verify(sdk, name, seed, keep);
  // The namespace EOF stays at the old length. Both APIs must use a
  // complete post-discard NM sample, even after both owners restarted.
  auto deadline = Clock::now() + std::chrono::seconds(15);
  SpaceUsage space;
  for (;;) {
    OK(sdk.GetSpaceUsage(space, 0));
    if (space.Complete() && space.user_bytes == keep && space.data_bytes == kept) break;
    CHECK(Clock::now() < deadline);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  CHECK(!space.obsolete_data_bytes && !space.pending_gc_bytes);
  FilesystemUsage usage;
  OK(sdk.StatFS(usage));
  // Compare the same sample, even if another reporting turn ran during StatFS.
  OK(sdk.GetSpaceUsage(space));
  CHECK(usage.logical_bytes == kept + space.meta_bytes);
  CHECK(usage.physical_bytes == space.data_physical_bytes + space.meta_physical_bytes);
  FilesystemStatus status;
  OK(sdk.GetStatus(status));
  CHECK(status.used.logical_bytes == keep && status.used.physical_bytes == usage.physical_bytes);
}
void Drain(Client& sdk, bool cold) {
  auto started = Clock::now();
  auto until = started + std::chrono::seconds(cold ? 5 : 180);
  unsigned attempt = 0;
  for (;;) {
    uint64_t live = 0, storage = 0, pending = 0, skipped = 0, fetched = 0, copied = 0;
    for (uint16_t shard : {0, 1}) {
      Stats s;
      OK(sdk.GetStats(shard, s));
      live += s.data_live_bytes;
      storage += s.data_storage_bytes;
      pending += s.pending_unlinks + s.data_gc_pending;
      skipped += s.data_gc_skipped;
      fetched += s.data_gc_read_bytes;
      copied += s.data_gc_bytes;
    }
    Missing(sdk, kOrphan);
    const auto expected = kSize + ((kSize + kMaxFileBytes - 1) / kMaxFileBytes) * kDataHeader;
    bool ready = live == expected && !pending && storage >= live && storage * 3 <= 4 * live;
    if (ready || attempt++ % 5 == 0) {
      auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - started).count();
      std::printf("drain %lu %lu %lu %lu %lu %lu %ld\n", live, storage, pending, skipped, fetched, copied,
                  static_cast<long>(ms));
      std::fflush(stdout);
    }
    if (ready) break;
    CHECK(Clock::now() < until);
    std::this_thread::sleep_for(std::chrono::seconds(1));
  }
  Listing list;
  OK(sdk.ListFiles("/", {}, 32, list));
  CHECK(list.entries.size() == 1 && list.entries[0].name == kAnchor && list.entries[0].size == kSize);
  Verify(sdk, kAnchor, 0, kSize);
}
}  // namespace
int Streams(int argc, char** argv) {
  CHECK(argc == 5);
  if (std::string_view(argv[4]) == "limited") OK(SetProcessLimits({2, 1ull << 30}));
  Client sdk;
  Options opts;
  opts.resources = {4, 128ull << 20};
  opts.coordinator_endpoints = argv[1];
  opts.shard_count = 2;
  OK(sdk.Open(opts));
  std::string mode = argv[2];
  if (mode == "discard-seed" || mode == "discard-cut" || mode == "discard-verify" || mode == "discard-watch")
    SparseBlob(sdk, mode);
  else if (mode == "abandon")
    Pause(sdk, kOrphan);
  else if (mode == "resume")
    Pause(sdk, kAnchor);
  else if (mode == "interrupt")
    Interrupt(sdk);
  else if (mode == "mix")
    Mixed(sdk, std::stoul(argv[3]));
  else if (mode == "retire")
    InterruptReap(sdk);
  else if (mode == "survivors") {
    VerifySurvivors(sdk);
    Drain(sdk, false);
  } else if (mode == "drain" || mode == "verify")
    Drain(sdk, mode == "verify");
  else
    CHECK(false);
  return 0;
}
}  // namespace neofs::test
int main(int argc, char** argv) { return neofs::test::Streams(argc, argv); }
