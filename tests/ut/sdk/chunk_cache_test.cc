#include "client/chunk_cache.h"

#include <fcntl.h>
#include <sys/inotify.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cassert>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"
#include "sdk/core/blob_cached_read.h"
#include "ut/common/blob_peer_fixture.h"

namespace kytestore::tests::sdk_chunk_cache {
using namespace std::chrono_literals;
namespace fs = std::filesystem;
using client::CacheSource;
using Cache = std::unique_ptr<kytestore_chunk_cache, decltype(&kytestore_chunk_cache_destroy)>;

template <class F>
static void Wait(F condition, std::chrono::seconds timeout = 5s) {
  const auto until = std::chrono::steady_clock::now() + timeout;
  while (!condition()) {
    assert(std::chrono::steady_clock::now() < until);
    std::this_thread::sleep_for(1ms);
  }
}
static Cache Open(const fs::path& dir, uint64_t capacity, uint32_t block, memory::InstanceBudget& budget) {
  kytestore_chunk_cache* cache = nullptr;
  const auto& name = dir.native();
  assert(kytestore_chunk_cache_create({{name.data(), name.size()}, capacity, block}, budget, &cache) == KYTESTORE_OK);
  return Cache(cache, kytestore_chunk_cache_destroy);
}
template <class F>
static void VerifyWarm(Sdk& sdk, const blob_peer::BlobPeers& peers, F read) {
  // Give an asynchronous fill time to publish. Reads while its file is pinned can fall back
  // to CS and enqueue more work on a slow test disk.
  Wait(
      [&] {
        std::string metrics;
        assert(sdk.GetMetricsText(metrics).ok());
        if (metrics.find("kytestore_sdk_chunk_cache_inflight 0\n") == std::string::npos) return false;
        const auto before = peers.DiskReads();
        read();
        return peers.DiskReads() == before;
      },
      30s);
}

static void GapBudget() {
  constexpr size_t page = 4096;
  constexpr uint64_t local_us = 10, network_us = 30'000;
  uint64_t clock = 0;
  std::vector<std::pair<size_t, size_t>> remote;
  const auto local = [&](size_t at, size_t, uint64_t budget) {
    assert(budget >= local_us);
    clock += local_us;
    return client::CacheRun{page, (at / page) % 2 == 1};
  };
  const auto fetch = [&](size_t at, size_t size) -> Status {
    clock += network_us;
    remote.emplace_back(at, size);
    return {};
  };
  const auto now = [&] { return clock; };
  assert(blob::BlobCachedRead::Gaps(4 * page, 4 * local_us, local, fetch, now).ok());
  assert((remote == decltype(remote){{0, page}, {2 * page, page}}));
  remote.clear();
  assert(blob::BlobCachedRead::Gaps(4 * page, 2 * local_us, local, fetch, now).ok());
  assert((remote == decltype(remote){{0, page}, {2 * page, 2 * page}}));
  remote.clear();
  assert(blob::BlobCachedRead::Gaps(4 * page, 0, local, fetch, now).ok());
  assert((remote == decltype(remote){{0, 4 * page}}));
  remote.clear();
  // Filling a miss pins the same SSD file for writing. Verify all three hot pages before the first fill.
  const auto shared_file = [&](size_t at, size_t bytes, uint64_t budget) {
    auto run = local(at, bytes, budget);
    if (!remote.empty()) run.resident = false;
    return run;
  };
  assert(blob::BlobCachedRead::Gaps(6 * page, 6 * local_us, shared_file, fetch, now).ok());
  assert((remote == decltype(remote){{0, page}, {2 * page, page}, {4 * page, page}}));
  remote.clear();
  assert(blob::BlobCachedRead::Gaps(256 * page, 256 * local_us, local, fetch, now).ok());
  assert(remote.size() == 128);
  for (size_t i = 0; i < remote.size(); ++i) assert(remote[i].first == 2 * i * page && remote[i].second == page);
  // A failed gap propagates its status and suppresses all later RPCs for this read.
  remote.clear();
  auto fail = [&](size_t at, size_t bytes) -> Status {
    remote.emplace_back(at, bytes);
    return {KYTESTORE_IO_ERROR, {}};
  };
  assert(blob::BlobCachedRead::Gaps(6 * page, 6 * local_us, local, fail, now).code == KYTESTORE_IO_ERROR);
  assert((remote == decltype(remote){{0, page}}));
}

static void FileLifecycle(const fs::path& root) {
  constexpr size_t page = 4096, block = 8U << 20;
  memory::InstanceBudget budget(64U << 20);
  CacheSource src{7, (uint64_t{11} << 48) | 1, 42, 100, 1, "node-a", "disk-a"};
  auto cache = Open(root, 4 * page, 0, budget);
  auto session = fs::directory_iterator(root / "kytestore-chunk-cache-v1")->path();
  auto dir = session / "11" / "42";
  auto transfer = [&](const CacheSource& source, uint64_t offset, std::string& data, bool fill) {
    iovec v{data.data(), data.size()};
    return kytestore_chunk_cache_transfer(cache.get(), source, offset, {&v, 1}, 0, data.size(), fill, 1'000'000);
  };
  std::string a(page, 'a'), b(page, 'b'), c(page, 'c'), out(page, '?');
  auto fill = [&](const CacheSource& source, uint64_t offset, std::string& data) {
    assert(transfer(source, offset, data, true));
    Wait([&] { return kytestore_chunk_cache_probe(cache.get(), source, offset, data.size()).resident; });
  };
  fill(src, 0, a);
  fill(src, block, b);
  assert(fs::exists(dir / "0.cache") && fs::exists(dir / "1.cache"));
  assert(kytestore_chunk_cache_stats(cache.get()).used == 4 * page);
  assert(transfer(src, 0, out, false) && out == a);  // Promote A before introducing C.
  fill(src, 2 * block, c);
  assert(fs::exists(dir / "0.cache") && !fs::exists(dir / "1.cache") && fs::exists(dir / "2.cache"));
  assert(kytestore_chunk_cache_stats(cache.get()).evictions == 1);
  assert(!kytestore_chunk_cache_probe(cache.get(), src, page, page).resident);

  auto other = src;
  other.blob = (uint64_t{12} << 48) | 1;
  assert(!kytestore_chunk_cache_probe(cache.get(), other, 0, page).resident);
  fill(other, 0, b);
  assert(fs::exists(session / "12" / "42" / "0.cache"));
  assert(transfer(other, 0, out, false) && out == b);
  for (auto i = 0; i < 5; ++i) {
    auto changed = other;
    switch (i) {
      case 0:
        ++changed.uid;
        break;
      case 1:
        ++changed.revision;
        break;
      case 2:
        ++changed.cluster;
        break;
      case 3:
        changed.disk = "disk-b";
        break;
      case 4:
        ++changed.blob;
        break;
    }
    assert(!kytestore_chunk_cache_probe(cache.get(), changed, 0, page).resident);
  }
  ++other.uid;
  std::string tail = "new seven";
  fill(other, 100, tail);
  std::string part(3, '?');
  assert(transfer(other, 101, part, false) && part == tail.substr(1, 3));
  assert(!transfer(other, 99, part, false));  // Unwritten bytes cannot become valid via alignment padding.
  // Successive partial reads must retain contiguous verified bytes even if the remote later disappears.
  std::string suffix = " more";
  assert(transfer(other, 100 + tail.size(), suffix, true));
  Wait([&] {
    std::string got(suffix.size(), '?');
    return transfer(other, 100 + tail.size(), got, false) && got == suffix;
  });
  std::string joined(tail.size() + suffix.size(), '?');
  assert(transfer(other, 100, joined, false) && joined == tail + suffix);
  std::string prefix = "a new ";
  assert(transfer(other, 98, prefix, true));
  Wait([&] {
    std::string got(prefix.size(), '?');
    return transfer(other, 98, got, false) && got == prefix;
  });
  std::string with_prefix(joined.size() + 2, '?');
  assert(transfer(other, 98, with_prefix, false) && with_prefix == "a " + joined);
  // Separate intervals never authorize the gap between them.
  std::string distant = "far", gap(20, '?');
  assert(transfer(other, 180, distant, true));
  Wait([&] {
    std::string got(distant.size(), '?');
    return transfer(other, 180, got, false) && got == distant;
  });
  assert(!transfer(other, 170, gap, false));
  // A new partial fill must not reauthenticate preexisting bytes from a damaged local page.
  const auto errors = kytestore_chunk_cache_stats(cache.get()).errors;
  int fd = open((session / "12" / "42" / "0.cache").c_str(), O_RDWR);
  assert(fd >= 0 && pwrite(fd, "!", 1, page + 180) == 1 && fsync(fd) == 0 && close(fd) == 0);
  assert(transfer(other, 183, suffix, true));
  Wait([&] { return kytestore_chunk_cache_stats(cache.get()).errors > errors; });
  assert(!transfer(other, 180, distant, false));
  fill(other, 180, distant);
  assert(transfer(other, 180, part, false) && part == distant);
  auto sibling = Open(root, 8 * page, page, budget);
  assert(fs::exists(session) && !kytestore_chunk_cache_probe(sibling.get(), other, 100, 3).resident);
  sibling.reset();
  cache.reset();
  assert(!fs::exists(session) && budget.Used() == 0);
  auto abandoned = root / "kytestore-chunk-cache-v1" / "run-ABC123";
  fs::create_directories(abandoned / "12" / "42");
  std::ofstream(abandoned / "12" / "42" / "0.cache") << "discard";
  auto interrupted = abandoned / ".retired" / "run-FED321" / "11" / "43";
  fs::create_directories(interrupted);
  std::ofstream(interrupted / "0.cache") << "interrupted cleanup";
  std::ofstream(root / "keep") << "unrelated";
  // The entire orphan leaves the shared parent before recursive cleanup. Observe the kernel's
  // move notification so the check is independent of filesystem speed and thread timing.
  int events = inotify_init1(IN_CLOEXEC | IN_NONBLOCK);
  assert(events >= 0 && inotify_add_watch(events, abandoned.c_str(), IN_MOVE_SELF | IN_DELETE_SELF) >= 0);
  cache = Open(root, 8 * page, page, budget);
  inotify_event event;
  assert(read(events, &event, sizeof(event)) == sizeof(event) && (event.mask & IN_MOVE_SELF));
  assert(close(events) == 0);
  assert(!fs::exists(abandoned) && fs::exists(root / "keep"));
  assert(!kytestore_chunk_cache_probe(cache.get(), other, 100, 3).resident);
}

static void SparseAllocation(const fs::path& root) {
  constexpr size_t mib = 1U << 20, page = 4096;
  memory::InstanceBudget budget(64 * mib);
  auto cache = Open(root, 16 * mib, 0, budget);
  CacheSource src{7, (uint64_t{11} << 48) | 1, 42, 100, 1, "n", "d"};
  std::string payload(4 * mib, 'x');
  iovec v{payload.data(), payload.size()};
  // The sparse-file contract checks physical allocation and complete readback. It is independent
  // of host scheduling speed. Exercise deadline rejection deterministically before admitting work.
  constexpr auto budget_us = std::chrono::duration_cast<std::chrono::microseconds>(30s).count();
  assert(!kytestore_chunk_cache_transfer(cache.get(), src, 4 * mib, {&v, 1}, 0, payload.size(), true, 0));
  assert(!kytestore_chunk_cache_inflight(cache.get()) && !kytestore_chunk_cache_stats(cache.get()).used);
  assert(kytestore_chunk_cache_transfer(cache.get(), src, 4 * mib, {&v, 1}, 0, payload.size(), true, budget_us));
  // A 4 MiB asynchronous fill serializes sixteen windows against the same SSD file.
  Wait(
      [&] {
        auto run = kytestore_chunk_cache_probe(cache.get(), src, 4 * mib, payload.size());
        return run.resident && run.bytes == payload.size() &&
               kytestore_chunk_cache_stats(cache.get()).used == 4 * mib + 2 * page;
      },
      30s);
  auto path = fs::directory_iterator(root / "kytestore-chunk-cache-v1")->path() / "11" / "42" / "0.cache";
  struct stat st {};
  assert(stat(path.c_str(), &st) == 0 && st.st_size == 8 * mib + 4 * page);
  assert(uint64_t(st.st_blocks) * 512 < 5 * mib);
  assert(!kytestore_chunk_cache_probe(cache.get(), src, 0, page).resident);
  std::string check(4 * mib, 0);
  iovec dst{check.data(), check.size()};
  assert(!kytestore_chunk_cache_transfer(cache.get(), src, 4 * mib, {&dst, 1}, 0, check.size(), false, 0));
  assert(!kytestore_chunk_cache_stats(cache.get()).hits && check == std::string(check.size(), 0));
  assert(kytestore_chunk_cache_transfer(cache.get(), src, 4 * mib, {&dst, 1}, 0, check.size(), false, budget_us));
  assert(check == payload);
}

static void HitAccounting(const fs::path& root) {
  constexpr size_t window = 256U << 10;
  memory::InstanceBudget budget(64U << 20);
  auto cache = Open(root, 2U << 20, 0, budget);
  CacheSource source{7, (uint64_t{11} << 48) | 9, 42, 100, 1, "n", "d"};
  std::string bytes(window + 16, 'x');
  iovec buffer{bytes.data(), bytes.size()};
  auto transfer = [&](size_t n, bool fill) {
    return kytestore_chunk_cache_transfer(cache.get(), source, 0, {&buffer, 1}, 0, n, fill, 2'000'000);
  };
  assert(transfer(window + 8, true));
  Wait([&] { return !kytestore_chunk_cache_inflight(cache.get()); }, 30s);
  const auto run = kytestore_chunk_cache_probe(cache.get(), source, 0, bytes.size());
  assert(run.resident && run.bytes == bytes.size());
  // The second window's present page has only eight verified bytes. The planner must fall
  // back for the whole run, including the first window that the worker read successfully.
  assert(!transfer(bytes.size(), false));
  assert(kytestore_chunk_cache_stats(cache.get()).hits == 0);
  assert(transfer(window + 8, false));
  assert(kytestore_chunk_cache_stats(cache.get()).hits == window + 8);

  std::array<char, 4> tail{'!', 'a', 'b', 'c'};
  iovec short_parts[]{{tail.data(), 2}, {nullptr, 0}, {tail.data() + 2, 2}};
  const size_t offset = 2 * window;
  // Only three bytes follow the skipped sentinel. A short scatter list must never publish a fourth byte.
  assert(!kytestore_chunk_cache_transfer(cache.get(), source, offset, short_parts, 1, 4, true, 2'000'000));
  assert(!kytestore_chunk_cache_probe(cache.get(), source, offset, 4).resident);
  assert(kytestore_chunk_cache_transfer(cache.get(), source, offset, short_parts, 1, 3, true, 2'000'000));
  Wait([&] { return !kytestore_chunk_cache_inflight(cache.get()); });
  tail = {'!', '?', '?', '?'};
  assert(kytestore_chunk_cache_transfer(cache.get(), source, offset, short_parts, 1, 3, false, 2'000'000));
  assert((tail == std::array<char, 4>{'!', 'a', 'b', 'c'}));
}
static void PublicReads(const fs::path& root) {
  constexpr size_t page = 4096;
  std::string data(8 * page, 'a');
  for (size_t i = 0; i < data.size(); ++i) data[i] = char((i * 31 + i / page) % 239);
  blob_peer::BlobPeers peers(blob_peer::Fault::Healthy, data);
  std::string seeds = peers.CoordinatorAddress();
  auto file = root / "sdk.yml";
  fs::create_directories(root);
  std::ofstream(file) << "coordinator-endpoints: " << seeds << "\nchunk-cache-dir: " << root.string()
                      << "\ncpu-budget: 2\nchunk-cache-policy: lru\nchunk-cache-capacity-bytes: "
                         "262144\nchunk-cache-block-bytes: 8192\n";
  Sdk sdk;
  assert(sdk.InitializeFromFile(file.string()).ok());
  BlobHandle handle;
  assert(sdk.OpenBlob(blob_peer::BlobPeers::kId, BlobOpenMode::ReadOnly, handle).ok());
  std::string out(4 * page, '?');
  auto read = [&](size_t at, size_t n) {
    size_t got = 0;
    assert(handle.PRead(at, out.data(), n, got).ok() && got == n);
    assert(std::string_view(out).substr(0, n) == std::string_view(data).substr(at, n));
  };
  read(0, out.size());
  assert(peers.DiskReads() == 1);  // One planner RPC spanning two cold cache files.
  auto cache_root = root / "kytestore-chunk-cache-v1";
  auto path = fs::directory_iterator(cache_root)->path() / "1" / "1";
  VerifyWarm(sdk, peers, [&] { read(0, out.size()); });
  assert(fs::exists(path / "0.cache") && fs::exists(path / "1.cache"));
  BlobHandle second;
  assert(sdk.OpenBlob(blob_peer::BlobPeers::kId, BlobOpenMode::ReadOnly, second).ok());
  std::array<char, 100> a{}, b{};
  BlobReadRange ranges[]{{page - 20, a.data(), a.size()}, {2 * page - 40, b.data(), b.size()}};
  VerifyWarm(sdk, peers, [&] {
    assert(second.MultiPRead(ranges, 2).ok() && ranges[0].bytes_read == a.size() && ranges[1].bytes_read == b.size());
  });
  assert(std::string_view(a.data(), a.size()) == std::string_view(data).substr(page - 20, a.size()));
  assert(std::string_view(b.data(), b.size()) == std::string_view(data).substr(2 * page - 40, b.size()));
  // Alter a data page without updating its tag. Only the affected file must be fetched again.
  const auto before = peers.DiskReads();
  int fd = open((path / "0.cache").c_str(), O_RDWR);
  assert(fd >= 0 && pwrite(fd, "!", 1, page) == 1 && fsync(fd) == 0 && close(fd) == 0);
  read(0, out.size());
  assert(peers.DiskReads() == before + 1);
  std::string metrics;
  assert(sdk.GetMetricsText(metrics).ok());
  assert(metrics.find("kytestore_sdk_chunk_cache_errors_total 1\n") != std::string::npos);
  const auto requests = peers.DiskReads();
  size_t got = 42;
  assert(!handle.PRead(data.size() + 1, out.data(), 1, got).ok() && !got && peers.DiskReads() == requests);
  Sdk invalid;
  SdkOptions options;
  options.coordinator_endpoints = seeds;
  options.chunk_cache_dir = root.native();
  options.chunk_cache_capacity_bytes = 1U << 20;
  options.chunk_cache_block_bytes = 4097;
  assert(invalid.Initialize(options).code == KYTESTORE_INVALID_ARGUMENT);
}

static void RefreshCachedView(const fs::path& root) {
  constexpr size_t page = 4096;
  constexpr uint64_t base = KYTESTORE_BLOB_MAX_CAPACITY_BYTES;
  std::string data(2 * page, 'a');
  for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<char>(i % 119);
  blob_peer::BlobPeers peers(blob_peer::Fault::MultiReadNewMap, data);
  const auto seeds = peers.CoordinatorAddress();
  SdkOptions options{seeds};
  options.cpu_budget = 1;  // Fills and data RPCs must progress on the same event loop.
  options.chunk_cache_dir = root.native();
  options.chunk_cache_capacity_bytes = 1U << 20;
  options.read_timeout_ms = 3000;
  Sdk sdk;
  BlobHandle handle;
  assert(sdk.Initialize(options).ok() && sdk.OpenBlob(blob_peer::BlobPeers::kId, BlobOpenMode::ReadOnly, handle).ok());

  std::string startup;
  assert(sdk.GetMetricsText(startup).ok() && startup.find("kytestore_sdk_blob_worker_threads 1\n") != startup.npos);
  // Cache the first page in the old view. The disk reports a conflict on the adjacent page
  // and the next MS lookup changes both the map revision and the underlying Chunk UID.
  std::string prefix(page, '?');
  size_t got = 0;
  VerifyWarm(sdk, peers, [&] {
    assert(handle.PRead(base, prefix.data(), prefix.size(), got).ok() && got == page && prefix == data.substr(0, page));
  });
  const auto maps = peers.ReadMapRequests();
  std::array<char, 64> output{};
  BlobReadRange ranges[]{{base + page - 32, output.data(), 32}, {base + page, output.data() + 32, 32}};
  assert(handle.MultiPRead(ranges, 2).ok() && ranges[0].bytes_read == 32 && ranges[1].bytes_read == 32);
  assert(peers.ReadMapRequests() == maps + 1 && peers.Hits() > 0);
  for (size_t i = 0; i < output.size(); ++i) assert(output[i] == (data[page - 32 + i] ^ 0x55));
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  GapBudget();
  FileLifecycle(fs::path(argv[1]) / "lifecycle");
  SparseAllocation(fs::path(argv[1]) / "sparse");
  HitAccounting(fs::path(argv[1]) / "accounting");
  PublicReads(fs::path(argv[1]) / "public");
  RefreshCachedView(fs::path(argv[1]) / "refresh");
  return 0;
}
}  // namespace kytestore::tests::sdk_chunk_cache
